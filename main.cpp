#include "kv_server.h"

int main(int argc, char** argv) {
    Config cfg;
    cfg.load_file("memorykv.conf");   // 优先级最低
    cfg.parse_args(argc, argv);       // 命令行覆盖

    KVServer server(cfg);
    server.start();
    return 0;
}
