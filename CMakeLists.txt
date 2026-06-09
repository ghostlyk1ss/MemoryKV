cmake_minimum_required(VERSION 3.10)
project(MemoryKV VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
find_package(Threads REQUIRED)

# ── Header-only library target ──────────────────────────────
add_library(memorykv INTERFACE)
target_include_directories(memorykv INTERFACE ${CMAKE_SOURCE_DIR})
target_link_libraries(memorykv INTERFACE Threads::Threads)

# ── Executables ─────────────────────────────────────────────
add_executable(memory_kv main.cpp)
target_link_libraries(memory_kv PRIVATE memorykv)

add_executable(memory_kv_1shard main_1shard.cpp)
target_link_libraries(memory_kv_1shard PRIVATE memorykv)

add_executable(benchmark benchmark.cpp)
target_link_libraries(benchmark PRIVATE memorykv)

add_executable(kv_server server.cpp)
target_link_libraries(kv_server PRIVATE memorykv)

# ── Tests ───────────────────────────────────────────────────
add_executable(test_kv test_kv.cpp)
target_link_libraries(test_kv PRIVATE memorykv)

# Convenience: ctest integration
enable_testing()
add_test(NAME test_kv COMMAND test_kv)

# ── Sentinel ─────────────────────────────────────────────────
add_executable(memory_kv_sentinel sentinel_main.cpp)
target_link_libraries(memory_kv_sentinel PRIVATE memorykv)
