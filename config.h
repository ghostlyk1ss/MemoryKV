// ============================================================
// config.h — 配置系统
//
// 支持三级优先级（后覆盖前）：
//   1. 内置默认值
//   2. 配置文件 (key=value, 每行一个)
//   3. 命令行参数 (--key value)
//
// 用法：
//   Config cfg;
//   cfg.load_file("memorykv.conf");
//   cfg.parse_args(argc, argv);
//   KVServer server(cfg);
// ============================================================
#pragma once
#include <string>
#include <unordered_map>
#include <iostream>
#include <fstream>
#include <sstream>
#include <cstdlib>
#include <algorithm>
#include <cctype>

struct Config {
    // ── 网络 ──
    int port           = 6379;

    // ── 存储引擎 ──
    int shard_count    = 128;
    int max_level      = 18;      // SkipList 最大层数

    // ── 并发 ──
    int thread_pool_size = 8;

    // ── AOF 持久化 ──
    int aof_flush_interval_ms = 1000;   // 刷新间隔（毫秒）
    int aof_max_batch          = 1000;   // 积压多少条强制刷新

    // ── 杂项 ──
    bool quiet         = false;  // 静默模式（减少 stdout 输出）

    // ── 复制 ──
    std::string slaveof_host;
    int slaveof_port   = 0;      // 0 = 不作为从节点

    // ── 内存管理 ──
    long long max_memory = 0;            // 0 = 不限制（单位：字节）
    std::string eviction_policy = "noeviction";  // noeviction | allkeys-lru | allkeys-random

    // ── 集群 ──
    int cluster_port = 0;                // 0 = 不启用集群模式

    // ════════════════════════════════════════════════════════
    //  命令行解析
    // ════════════════════════════════════════════════════════
    void parse_args(int argc, char** argv) {
        for (int i = 1; i < argc; ++i) {
            std::string arg = argv[i];
            if ((arg == "--port" || arg == "-p") && i + 1 < argc) {
                port = std::stoi(argv[++i]);
            } else if ((arg == "--shards" || arg == "-s") && i + 1 < argc) {
                shard_count = std::stoi(argv[++i]);
            } else if ((arg == "--level") && i + 1 < argc) {
                max_level = std::stoi(argv[++i]);
            } else if ((arg == "--threads" || arg == "-t") && i + 1 < argc) {
                thread_pool_size = std::stoi(argv[++i]);
            } else if ((arg == "--aof-interval") && i + 1 < argc) {
                aof_flush_interval_ms = std::stoi(argv[++i]);
            } else if ((arg == "--aof-batch") && i + 1 < argc) {
                aof_max_batch = std::stoi(argv[++i]);
            } else if (arg == "--quiet" || arg == "-q") {
                quiet = true;
            } else if (arg == "--slaveof" && i + 1 < argc) {
                std::string spec = argv[++i];
                size_t colon = spec.find(':');
                if (colon != std::string::npos) {
                    slaveof_host = spec.substr(0, colon);
                    slaveof_port = std::stoi(spec.substr(colon + 1));
                }
            } else if (arg == "--max-memory" && i + 1 < argc) {
                max_memory = parse_memory_size(argv[++i]);
            } else if (arg == "--eviction-policy" && i + 1 < argc) {
                eviction_policy = argv[++i];
            } else if (arg == "--cluster-port" && i + 1 < argc) {
                cluster_port = std::stoi(argv[++i]);
            } else if (arg == "--help" || arg == "-h") {
                print_help();
                std::exit(0);
            } else {
                std::cerr << "未知参数: " << arg << " (--help 查看帮助)\n";
            }
        }
    }

    // ════════════════════════════════════════════════════════
    //  配置文件加载（key=value 格式）
    // ════════════════════════════════════════════════════════
    void load_file(const std::string& path) {
        std::ifstream f(path);
        if (!f.is_open()) return;  // 配置文件不存在 = 无操作

        std::string line;
        while (std::getline(f, line)) {
            // 去除首尾空白
            size_t start = line.find_first_not_of(" \t\r");
            if (start == std::string::npos) continue;
            size_t end = line.find_last_not_of(" \t\r");
            line = line.substr(start, end - start + 1);

            // 跳过注释和空行
            if (line.empty() || line[0] == '#') continue;

            size_t eq = line.find('=');
            if (eq == std::string::npos) continue;

            std::string key = line.substr(0, eq);
            std::string val = line.substr(eq + 1);

            // 去除 key 和 val 两侧空白
            key.erase(0, key.find_first_not_of(" \t"));
            key.erase(key.find_last_not_of(" \t") + 1);
            val.erase(0, val.find_first_not_of(" \t"));
            val.erase(val.find_last_not_of(" \t") + 1);

            apply(key, val);
        }
    }

    // ════════════════════════════════════════════════════════
    //  打印
    // ════════════════════════════════════════════════════════
    void print() const {
        std::cout << "═══════════ MemoryKV 配置 ═══════════\n";
        std::cout << "  port:                  " << port << "\n";
        std::cout << "  shard_count:           " << shard_count << "\n";
        std::cout << "  max_level:             " << max_level << "\n";
        std::cout << "  thread_pool_size:      " << thread_pool_size << "\n";
        std::cout << "  aof_flush_interval_ms: " << aof_flush_interval_ms << "\n";
        std::cout << "  aof_max_batch:         " << aof_max_batch << "\n";
        std::cout << "  quiet:                 " << (quiet ? "yes" : "no") << "\n";
        if (slaveof_port > 0) {
            std::cout << "  slaveof:               " << slaveof_host << ":" << slaveof_port << "\n";
        }
        std::cout << "  max_memory:            " << max_memory << " (0=unlimited)\n";
        std::cout << "  eviction_policy:       " << eviction_policy << "\n";
        std::cout << "══════════════════════════════════════\n";
    }

    static void print_help() {
        std::cout << R"(MemoryKV — Redis-compatible in-memory KV store

用法: memory_kv [选项]

选项:
  -p, --port PORT          监听端口 (默认: 6379)
  -s, --shards N           分段锁分片数 (默认: 128)
  -t, --threads N          线程池大小 (默认: 8)
  --level N                SkipList 最大层级 (默认: 18)
  --aof-interval MS        AOF 刷新间隔/毫秒 (默认: 1000)
  --aof-batch N            AOF 强制刷新批大小 (默认: 1000)
  --slaveof HOST:PORT      作为从节点连接到主节点
  -q, --quiet              静默模式
  -h, --help               显示帮助

支持配置文件: memorykv.conf (key=value 格式)
命令行参数覆盖配置文件中的值
)";
    }

private:
    void apply(const std::string& key, const std::string& val) {
        if (key == "port")              port = std::stoi(val);
        else if (key == "shard_count")  shard_count = std::stoi(val);
        else if (key == "max_level")    max_level = std::stoi(val);
        else if (key == "thread_pool_size") thread_pool_size = std::stoi(val);
        else if (key == "aof_flush_interval_ms") aof_flush_interval_ms = std::stoi(val);
        else if (key == "aof_max_batch") aof_max_batch = std::stoi(val);
        else if (key == "quiet")        quiet = (val == "true" || val == "1");
        else if (key == "max_memory")   max_memory = parse_memory_size(val);
        else if (key == "eviction_policy") eviction_policy = val;
        else if (key == "cluster_port") cluster_port = std::stoi(val);
        else if (key == "slaveof") {
            size_t colon = val.find(':');
            if (colon != std::string::npos) {
                slaveof_host = val.substr(0, colon);
                slaveof_port = std::stoi(val.substr(colon + 1));
            }
        }
    }

    // 解析内存大小："100mb" → 104857600, "1gb" → 1073741824, "1048576" → 1048576
    static long long parse_memory_size(const std::string& s) {
        if (s.empty()) return 0;
        std::string num = s;
        long long mult = 1;
        // 转为小写比较
        std::string lower = s;
        std::transform(lower.begin(), lower.end(), lower.begin(), ::tolower);
        if (lower.size() >= 2) {
            std::string suffix = lower.substr(lower.size() - 2);
            if (suffix == "kb") { mult = 1024LL; num = s.substr(0, s.size() - 2); }
            else if (suffix == "mb") { mult = 1024LL * 1024; num = s.substr(0, s.size() - 2); }
            else if (suffix == "gb") { mult = 1024LL * 1024 * 1024; num = s.substr(0, s.size() - 2); }
            else {
                suffix = lower.substr(lower.size() - 1);
                if (suffix == "k") { mult = 1024LL; num = s.substr(0, s.size() - 1); }
                else if (suffix == "m") { mult = 1024LL * 1024; num = s.substr(0, s.size() - 1); }
                else if (suffix == "g") { mult = 1024LL * 1024 * 1024; num = s.substr(0, s.size() - 1); }
            }
        }
        return std::stoll(num) * mult;
    }
};
