# C++ Media Server Optimization Roadmap

This plan outlines the steps required to optimize the C++ `media_server` application to be highly performant, clean up Python-esque anti-patterns, and drastically reduce the Docker container size while preserving the exact logical flow of the original Python code.

## User Review Required

Please review the proposed architectural and performance fixes. If acceptable, approve this plan so we can begin coding.

## Proposed Changes

### Phase 1: High-Priority Performance Bottlenecks
- **Kafka Producer Synchronous Blocking (Critical):** Remove the `producer_->flush(10000)` call from `KafkaProducerHandler::produce_data()`. This forces synchronous network round-trips for every message. Removing this immediately enables asynchronous batching.
- **Zero-Copy GStreamer to Kafka Transfer:** In `ServerHandler::new_sample`, bypass the intermediate `std::string value` copy of the JPEG buffer. Pass the `mapinfo.data` directly to `librdkafka` with `RK_MSG_COPY` to halve the memory bandwidth.
- **Timestamp String Allocations:** Refactor `utc_timestamp()` and caching of `title_case(SERVICE_NAME)`. String manipulation inside the `new_sample` loop is expensive. We will precompute fixed keys and use efficient formatting.

### Phase 2: Architectural Cleansing
- **Configuration Parsing (`config.cpp`):** Refactor `load_config_from_json()` to parse `envs.json` purely internally without relying on OS-level `environ` iteration and `setenv()`/`unsetenv()`. This removes threading hazards and matches modern C++ principles rather than emulating Python's `os.environ`.
- **Kafka Handler Hierarchy:** Break the inheritance where `KafkaProducerHandler` derives from `KafkaConsumerHandler`. Extract common connection logic into a shared base class (`KafkaBaseHandler`) or completely decouple them.
- **Modern Memory Management:** Replace raw raw pointers (`producer_`, `producer_conf_`) in the Handler classes with `std::unique_ptr` for automatic cleanup and leak prevention.
- **Const-Correctness:** Remove `const_cast<char*>` in `produce` in favor of casting to `const void*`.

### Phase 3: Docker & Deployment Optimization
- **Double FFmpeg Inclusion:** Modify the `Dockerfile.cpp` logic. Currently, it dynamically builds static FFmpeg from source, but also relies on `apt` for `gstreamer1.0-libav`, pulling in Ubuntu's huge system-wide dynamic FFmpeg libraries via `ldd`. We will streamline this.
- **`ldd` Blind Copy Fix:** Explicitly filter out base libraries (`libc`, `libstdc++`, etc.) to prevent overriding the ones already optimally packed inside the `distroless/cc-debian12` image.
- **Binary Stripping (`strip`):** Apply `strip --strip-unneeded` on the final binary and plugins in the build stage, which removes debug symbols and shrinks typical C++ binaries footprint by ~20-30%.
- **CMake O-Flags Compilation:** Update `CMakeLists.txt` or the `Dockerfile.cpp` to use `-DCMAKE_BUILD_TYPE=MinSizeRel` (optimizes for size) and enable Link Time Optimization (`-flto`).

## Open Questions

- Do you have a specific size target for the Docker container? 
- For Phase 2, is there any reason (e.g. legacy scripts expecting it) that `config.cpp` MUST modify the container's environment variables (`setenv`/`unsetenv`) instead of just reading from the `envs.json` natively?

## Verification Plan

### Automated/Local Tests
- Run the code locally or in the container.
- Trace Kafka throughput to ensure latency drops significantly after `flush` removal.

### Manual Verification
- Check the final Docker image size (`docker images`) after applying the optimization steps.
- Deploy the container and view logs to confirm identical functionality with lower memory and CPU pressure.
