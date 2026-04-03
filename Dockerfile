# ── Stage 1: Build dependencies ─────────────────────────────────────────
FROM ubuntu:22.04 AS builder

ENV DEBIAN_FRONTEND=noninteractive

# Install build tools and GStreamer dev packages (dynamic — plugins need .so loading)
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential cmake pkg-config git ca-certificates \
    nasm yasm \
    libssl-dev zlib1g-dev \
    libglib2.0-dev librtmp-dev \
    libgstreamer1.0-dev libgstreamer-plugins-base1.0-dev \
    gstreamer1.0-plugins-base gstreamer1.0-plugins-good \
    gstreamer1.0-plugins-bad gstreamer1.0-libav \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /deps

# ── Build FFmpeg (static, minimal — only what we actually use) ──────────
RUN git clone --depth 1 --branch n6.1.2 https://github.com/FFmpeg/FFmpeg.git && \
    cd FFmpeg && \
    ./configure --prefix=/usr/local \
    --enable-static --disable-shared \
    --disable-programs --disable-doc \
    --enable-gpl \
    --disable-everything \
    --enable-demuxer=rtsp,flv,mpegts,mov \
    --enable-decoder=h264,hevc \
    --enable-parser=h264,hevc \
    --enable-protocol=tcp,udp,rtmp,file,http,https \
    --enable-muxer=null \
    --enable-bsf=h264_mp4toannexb,hevc_mp4toannexb && \
    make -j"$(nproc)" && make install && \
    cd .. && rm -rf FFmpeg

# ── Build librdkafka (static) ───────────────────────────────────────────
RUN git clone --depth 1 --branch v2.3.0 https://github.com/confluentinc/librdkafka.git && \
    cd librdkafka && \
    ./configure --prefix=/usr/local \
    --enable-static --disable-sasl --enable-ssl \
    --enable-zlib --disable-zstd --disable-lz4-ext && \
    make -j"$(nproc)" && make install && \
    cd .. && rm -rf librdkafka

# ── Build our media_server ──────────────────────────────────────────────
WORKDIR /build
COPY CMakeLists.txt .
COPY config.h config.cpp main.cpp ./
COPY core/ core/

ENV PKG_CONFIG_PATH=/usr/local/lib/pkgconfig:/usr/local/lib/x86_64-linux-gnu/pkgconfig

RUN cmake -B out -DCMAKE_BUILD_TYPE=MinSizeRel \
    -DCMAKE_EXE_LINKER_FLAGS="-static-libgcc -static-libstdc++" \
    && cmake --build out -j"$(nproc)"

# Collect all shared library deps + GStreamer plugins into /runtime
# Filter out libs already present in distroless/cc-debian12
RUN mkdir -p /runtime/lib /runtime/gst-plugins && \
    # Copy direct shared lib dependencies (exclude base libs from distroless)
    ldd out/media_server | grep '=>' | awk '{print $3}' | sort -u | \
    grep -v -E 'libc\.so|libm\.so|libdl\.so|librt\.so|libpthread\.so|libstdc\+\+\.so|libgcc_s\.so|ld-linux' | \
    while read lib; do \
    [ -f "$lib" ] && cp -L "$lib" /runtime/lib/; \
    done && \
    # Copy GStreamer plugin .so files (only the ones we need)
    for plugin in libgstcoreelements libgstapp libgstvideorate libgstvideoconvert \
    libgstvideoscale libgsttypefindfunctions libgstplayback libgsttcp \
    libgstrtsp libgstrtp libgstrtpmanager libgstudp \
    libgstrtmp libgstflv libgstjpeg libgstvideoparsersbad libgstlibav; do \
    find /usr/lib -name "${plugin}.so" -exec cp -L {} /runtime/gst-plugins/ \; 2>/dev/null; \
    done && \
    # Copy GStreamer plugin dependencies (exclude base libs)
    for plugin_so in /runtime/gst-plugins/*.so; do \
    ldd "$plugin_so" 2>/dev/null | grep '=>' | awk '{print $3}' | sort -u | \
    grep -v -E 'libc\.so|libm\.so|libdl\.so|librt\.so|libpthread\.so|libstdc\+\+\.so|libgcc_s\.so|ld-linux' | \
    while read lib; do \
    [ -f "$lib" ] && [ ! -f "/runtime/lib/$(basename $lib)" ] && cp -L "$lib" /runtime/lib/; \
    done; \
    done && \
    # Strip all binaries and shared libraries (20-30% size reduction)
    strip --strip-unneeded /runtime/lib/*.so 2>/dev/null || true && \
    strip --strip-unneeded /runtime/gst-plugins/*.so 2>/dev/null || true && \
    strip /runtime/media_server 2>/dev/null || true && \
    cp out/media_server /runtime/ && \
    # Copy gst-plugin-scanner so GStreamer can introspect plugins at runtime
    mkdir -p /runtime/gst-scanner && \
    cp -L $(find /usr/lib -name gst-plugin-scanner -type f 2>/dev/null | head -1) /runtime/gst-scanner/ 2>/dev/null || true

# ── Stage 2: Distroless runtime ─────────────────────────────────────────
FROM gcr.io/distroless/cc-debian12

# Copy shared libs, GStreamer plugins, scanner, and the binary
COPY --from=builder /runtime/lib/ /usr/lib/
COPY --from=builder /runtime/gst-plugins/ /usr/lib/x86_64-linux-gnu/gstreamer-1.0/
COPY --from=builder /runtime/gst-scanner/gst-plugin-scanner /usr/lib/x86_64-linux-gnu/gstreamer1.0/gstreamer-1.0/gst-plugin-scanner
COPY --from=builder /runtime/media_server /app/media_server

WORKDIR /app

ENV GST_PLUGIN_PATH=/usr/lib/x86_64-linux-gnu/gstreamer-1.0
ENV GST_PLUGIN_SCANNER=/usr/lib/x86_64-linux-gnu/gstreamer1.0/gstreamer-1.0/gst-plugin-scanner

# Mount envs.json at runtime: docker run -v ./envs.json:/app/envs.json ...
ENTRYPOINT ["/app/media_server"]
