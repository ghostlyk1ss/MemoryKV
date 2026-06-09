// ============================================================
// sentinel_main.cpp — Sentinel 故障转移进程入口
// ============================================================
#include "sentinel.h"

static Sentinel* g_sentinel = nullptr;

static void signal_handler(int) {
    if (g_sentinel) g_sentinel->stop();
}

int main(int argc, char** argv) {
    if (argc < 6 || std::string(argv[1]) == "--help" || std::string(argv[1]) == "-h") {
        std::cout << R"(MemoryKV Sentinel — 自动故障转移

用法: memory_kv_sentinel --monitor <name> <host> <port> <quorum> [选项]

选项:
  --monitor NAME HOST PORT QUORUM  监控的主节点
  --known-slave HOST:PORT          已知的从节点地址（可重复）
  --down-after MS                  判定故障的毫秒数 (默认: 5000)
  -h, --help                       显示帮助

示例:
  # 启动主节点
  ./memory_kv --port 6379
  # 启动从节点
  ./memory_kv --port 6380 --slaveof 127.0.0.1:6379
  # 启动 Sentinel 监控
  ./memory_kv_sentinel --monitor mymaster 127.0.0.1 6379 1 \\
      --known-slave 127.0.0.1:6380

功能:
  - 定期 PING 主节点，检测故障
  - 自动发现从节点（通过 INFO replication）
  - 主节点故障时自动选主、提升、重新配置从节点
)";
        return 0;
    }

    auto* sentinel = Sentinel::from_args(argc, argv);
    g_sentinel = sentinel;

    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    sentinel->start();
    std::cout << "[SENTINEL] 已停止" << std::endl;
    delete sentinel;
    return 0;
}
