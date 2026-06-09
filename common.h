// ============================================================
// common.h — 共享工具函数
// ============================================================
#pragma once
#include <chrono>

inline long long current_time_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch()).count();
}
