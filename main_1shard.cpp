#include "kv_server.h"

int main(int argc, char** argv) {
    Config cfg;
    cfg.shard_count = 1;              // 单分片（全局锁模式）
    cfg.port = 6380;                  // 默认不同端口，避免冲突
    cfg.load_file("memorykv.conf");   // 配置文件（可覆盖以上默认值）
    cfg.parse_args(argc, argv);       // 命令行最高优先级

    KVServer server(cfg);
    server.start();
    return 0;
}
