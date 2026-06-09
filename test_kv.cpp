// ============================================================
// test_kv.cpp — 自包含单元测试（无外部依赖）
// 编译: g++ -std=c++17 -pthread test_kv.cpp -o test_kv && ./test_kv
// ============================================================
#include "skiplist.h"
#include "sharded_skiplist.h"
#include "config.h"
#include "metrics.h"
#include <iostream>
#include <cstring>
#include <cassert>
#include <chrono>
#include <thread>

// ── 简易测试框架 ────────────────────────────────────────────
static int g_passed = 0, g_failed = 0;
#define TEST(name) do { std::cout << "  [TEST] " << name << " ... "; } while(0)
#define PASS() do { std::cout << "PASSED\n"; g_passed++; } while(0)
#define FAIL(msg) do { std::cout << "FAILED: " << msg << "\n"; g_failed++; } while(0)
#define CHECK(cond, msg) do { if (!(cond)) { FAIL(msg); return; } } while(0)

// ════════════════════════════════════════════════════════════
//  测试 1: SkipList 基本 CRUD
// ════════════════════════════════════════════════════════════
void test_basic_crud() {
    TEST("SkipList insert / search / delete");
    SkipList<std::string, std::string> sl(16);

    CHECK(sl.size() == 0, "初始 size 应为 0");

    sl.insert_element("name", "Alice");
    CHECK(sl.size() == 1, "插入后 size 应为 1");

    sl.insert_element("name", "Bob");  // 更新
    CHECK(sl.size() == 1, "更新不应增加 size");

    std::string val;
    CHECK(sl.get_value("name", val) && val == "Bob", "get_value 应返回更新后的值");

    CHECK(sl.search_element("name"), "search_element 应找到存在的 key");
    CHECK(!sl.search_element("nobody"), "search_element 应找不到不存在的 key");

    CHECK(sl.delete_element("name"), "delete_element 应成功");
    CHECK(sl.size() == 0, "删除后 size 应为 0");
    CHECK(!sl.delete_element("name"), "重复删除应返回 false");

    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 2: TTL 过期
// ════════════════════════════════════════════════════════════
void test_ttl_expiry() {
    TEST("SkipList TTL 过期");
    SkipList<std::string, std::string> sl(16);

    // 插入 100ms TTL
    sl.insert_element("temp", "data", 100);
    CHECK(sl.size() == 1, "TTL key 应计入 size");

    std::string val;
    CHECK(sl.get_value("temp", val) && val == "data", "未过期时应能读取");

    // 等待过期
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    // 惰性删除：search 返回 false
    CHECK(!sl.search_element("temp"), "过期后 search 应返回 false");
    CHECK(!sl.get_value("temp", val), "过期后 get_value 应返回 false");

    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 3: ShardedSkipList Hash 分片路由
// ════════════════════════════════════════════════════════════
void test_sharding() {
    TEST("ShardedSkipList 分片路由");
    ShardedSkipList ssl(16, 8);  // 8 分片

    CHECK(ssl.size() == 0, "初始 size 应为 0");
    CHECK(ssl.shard_count() == 8, "分片数应为 8");

    for (int i = 0; i < 1000; ++i) {
        ssl.insert_element("key_" + std::to_string(i), "val_" + std::to_string(i));
    }
    CHECK(ssl.size() == 1000, "插入 1000 条后 size 应为 1000");

    // 验证路由一致性：同一个 key 始终命中同一分片
    std::string v1, v2;
    CHECK(ssl.get_value("key_42", v1) && v1 == "val_42", "读取 key_42");
    ssl.insert_element("key_42", "updated");
    CHECK(ssl.get_value("key_42", v2) && v2 == "updated", "更新 key_42 应在同一分片");
    CHECK(ssl.size() == 1000, "更新不改变 size");

    // 删除
    CHECK(ssl.delete_element("key_42"), "删除 key_42");
    CHECK(ssl.size() == 999, "删除后 size 应为 999");

    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 4: RESP 解析 — 正常命令
// ════════════════════════════════════════════════════════════

// 前向声明（从 kv_server.h）
static std::vector<std::string> parse_one_resp(const std::string& req) {
    std::vector<std::string> args;
    if (req.empty() || req[0] != '*') return args;
    size_t pos = req.find("\r\n");
    if (pos == std::string::npos) return args;
    int num_args = std::stoi(req.substr(1, pos - 1));
    pos += 2;
    for (int i = 0; i < num_args; ++i) {
        if (pos >= req.length() || req[pos] != '$') return args;
        size_t next_rn = req.find("\r\n", pos);
        if (next_rn == std::string::npos) return args;
        int len = std::stoi(req.substr(pos + 1, next_rn - pos - 1));
        pos = next_rn + 2;
        if (pos + len + 2 > req.length()) return args;
        args.push_back(req.substr(pos, len));
        pos += len + 2;
    }
    return args;
}

static size_t extract_commands(const std::string& buf,
                                std::vector<std::string>& commands) {
    size_t pos = 0;
    while (pos < buf.size()) {
        if (buf[pos] != '*') break;
        size_t rn = buf.find("\r\n", pos);
        if (rn == std::string::npos) break;
        int num_args;
        try { num_args = std::stoi(buf.substr(pos + 1, rn - pos - 1)); }
        catch (...) { break; }
        size_t cmd_end = rn + 2;
        bool complete = true;
        for (int j = 0; j < num_args; ++j) {
            if (cmd_end >= buf.size() || buf[cmd_end] != '$') { complete = false; break; }
            size_t len_rn = buf.find("\r\n", cmd_end);
            if (len_rn == std::string::npos) { complete = false; break; }
            int arg_len;
            try { arg_len = std::stoi(buf.substr(cmd_end + 1, len_rn - cmd_end - 1)); }
            catch (...) { complete = false; break; }
            cmd_end = len_rn + 2 + arg_len + 2;
            if (cmd_end > buf.size()) { complete = false; break; }
        }
        if (!complete) break;
        commands.push_back(buf.substr(pos, cmd_end - pos));
        pos = cmd_end;
    }
    return pos;
}

void test_resp_normal() {
    TEST("RESP 正常解析 SET key val");
    std::string req = "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
    auto args = parse_one_resp(req);
    CHECK(args.size() == 3, "参数数量");
    CHECK(args[0] == "SET", "cmd");
    CHECK(args[1] == "key", "key");
    CHECK(args[2] == "value", "value");
    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 5: RESP 解析 — 半包（不完整命令）
// ════════════════════════════════════════════════════════════
void test_resp_partial() {
    TEST("RESP 半包处理（extract_commands 拦截）");

    // 只收到不完整命令
    std::string partial = "*3\r\n$3\r\nSET\r\n$3\r\nke";
    std::vector<std::string> cmds;
    size_t consumed = extract_commands(partial, cmds);
    CHECK(cmds.empty() && consumed == 0, "extract_commands 半包应消费 0 字节");

    // parse_one_resp 直接调用时可能返回部分结果，
    // 但生产路径中 extract_commands 先全量校验，不会传入半包

    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 6: RESP 解析 — 粘包（多条命令）
// ════════════════════════════════════════════════════════════
void test_resp_pipeline() {
    TEST("RESP 粘包提取（Pipelining）");

    std::string bulk =
        "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n"
        "*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n"
        "*2\r\n$3\r\nGET\r\n$1\r\na\r\n";

    std::vector<std::string> cmds;
    size_t consumed = extract_commands(bulk, cmds);
    CHECK(cmds.size() == 3, "应提取 3 条命令");
    CHECK(consumed == bulk.size(), "应消费所有数据");

    auto a1 = parse_one_resp(cmds[0]);
    CHECK(a1.size() == 3 && a1[0] == "SET" && a1[1] == "a", "cmd 1: SET a 1");

    auto a2 = parse_one_resp(cmds[1]);
    CHECK(a2.size() == 3 && a2[1] == "b", "cmd 2: SET b 2");

    auto a3 = parse_one_resp(cmds[2]);
    CHECK(a3.size() == 2 && a3[0] == "GET" && a3[1] == "a", "cmd 3: GET a");

    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 7: RESP 解析 — 粘包 + 半包混合
// ════════════════════════════════════════════════════════════
void test_resp_mixed() {
    TEST("RESP 粘包+半包混合（模拟 TCP 分段）");

    // 第 1 次 recv: 一个完整命令 + 半个命令
    std::string buf = "*3\r\n$3\r\nSET\r\n$1\r\nx\r\n$1\r\n1\r\n*3\r\n$3\r\nSE";

    std::vector<std::string> cmds;
    size_t consumed = extract_commands(buf, cmds);
    CHECK(cmds.size() == 1, "只提取 1 条完整命令");
    CHECK(consumed < buf.size(), "未消费全部数据");

    // 模拟保留尾巴，追加第 2 次 recv 的数据
    std::string remainder = buf.substr(consumed);
    remainder += "T\r\n$1\r\ny\r\n$1\r\n2\r\n";

    cmds.clear();
    consumed = extract_commands(remainder, cmds);
    CHECK(cmds.size() >= 1, "追加后提取剩余命令");
    CHECK(consumed == remainder.size(), "全部消费");

    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 8: SkipList 并发安全（基本烟雾测试）
// ════════════════════════════════════════════════════════════
void test_concurrent() {
    TEST("SkipList 并发读写（烟雾测试）");
    SkipList<std::string, std::string> sl(16);

    const int N = 1000;
    std::thread writer([&]() {
        for (int i = 0; i < N; ++i) {
            sl.insert_element("k" + std::to_string(i), "v" + std::to_string(i));
        }
    });

    std::thread reader([&]() {
        for (int i = 0; i < N * 2; ++i) {
            std::string val;
            sl.get_value("k" + std::to_string(i % N), val);
        }
    });

    writer.join();
    reader.join();

    CHECK(sl.size() == N, "并发写入后 size 应正确");
    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 9: get_ttl / set_expire
// ════════════════════════════════════════════════════════════
void test_ttl_methods() {
    TEST("SkipList get_ttl / set_expire");
    SkipList<std::string, std::string> sl(16);

    sl.insert_element("perm", "v");                        // 永不过期
    sl.insert_element("temp", "v", 5000);                  // 5 秒后过期

    CHECK(sl.get_ttl("perm") == -1, "永不过期返回 -1");
    CHECK(sl.get_ttl("temp") > 0, "有 TTL 返回剩余秒数");
    CHECK(sl.get_ttl("ghost") == -2, "不存在的 key 返回 -2");

    // set_expire
    CHECK(sl.set_expire("perm", 10), "set_expire 成功");
    CHECK(sl.get_ttl("perm") > 0 && sl.get_ttl("perm") <= 10,
          "set_expire 后 TTL 更新");

    CHECK(!sl.set_expire("ghost", 10), "不存在的 key set_expire 失败");

    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 10: keys / clear_all
// ════════════════════════════════════════════════════════════
void test_keys_clear() {
    TEST("SkipList keys / clear_all");
    SkipList<std::string, std::string> sl(16);

    sl.insert_element("a", "1");
    sl.insert_element("b", "2");
    sl.insert_element("c", "3", 100);  // TTL key

    auto k = sl.keys();
    CHECK(k.size() == 3, "keys 返回所有未过期 key");

    sl.clear_all();
    CHECK(sl.size() == 0, "clear_all 后 size=0");
    CHECK(sl.keys().empty(), "clear_all 后 keys 为空");

    // 重新插入验证结构完整
    sl.insert_element("new", "val");
    CHECK(sl.size() == 1, "clear 后可重新插入");
    std::string v;
    CHECK(sl.get_value("new", v) && v == "val", "clear 后读写正常");

    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 12: ShardedSkipList 新方法
// ════════════════════════════════════════════════════════════
void test_sharded_new_methods() {
    TEST("ShardedSkipList TTL/keys/clear");

    ShardedSkipList ssl(16, 4);
    ssl.insert_element("k1", "v1");
    ssl.insert_element("k2", "v2", 10000);

    CHECK(ssl.get_ttl("k1") == -1, "永不过期");
    CHECK(ssl.get_ttl("k2") > 0, "有 TTL");
    CHECK(ssl.set_expire("k1", 5), "set_expire 跨分片");

    auto keys = ssl.keys();
    CHECK(keys.size() == 2, "跨分片收集 key");

    ssl.clear_all();
    CHECK(ssl.size() == 0, "跨分片清空");

    PASS();
}
// ════════════════════════════════════════════════════════════
void test_config_defaults() {
    TEST("Config 默认值");
    Config cfg;
    CHECK(cfg.port == 6379, "默认端口");
    CHECK(cfg.shard_count == 128, "默认分片数");
    CHECK(cfg.max_level == 18, "默认最大层级");
    CHECK(cfg.thread_pool_size == 8, "默认线程池大小");
    CHECK(cfg.aof_flush_interval_ms == 1000, "默认 AOF 刷新间隔");
    CHECK(cfg.aof_max_batch == 1000, "默认 AOF 批大小");
    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 10: Config 命令行解析
// ════════════════════════════════════════════════════════════
void test_config_cli() {
    TEST("Config 命令行解析");

    const char* fake_argv[] = {
        "memory_kv",
        "--port", "1234",
        "--shards", "64",
        "--threads", "4",
        "--aof-interval", "500",
        "-q"
    };
    int fake_argc = sizeof(fake_argv) / sizeof(fake_argv[0]);

    Config cfg;
    cfg.parse_args(fake_argc, const_cast<char**>(fake_argv));

    CHECK(cfg.port == 1234, "端口被覆盖");
    CHECK(cfg.shard_count == 64, "分片数被覆盖");
    CHECK(cfg.thread_pool_size == 4, "线程池大小被覆盖");
    CHECK(cfg.aof_flush_interval_ms == 500, "AOF 间隔被覆盖");
    CHECK(cfg.quiet == true, "quiet 标志被设置");
    CHECK(cfg.max_level == 18, "未设置的保持默认");
    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 11: Config 配置文件加载
// ════════════════════════════════════════════════════════════
void test_config_file() {
    TEST("Config 配置文件加载");

    // 写入临时配置文件
    {
        std::ofstream f("/tmp/test_memorykv.conf");
        f << "# 测试配置\n";
        f << "port=9000\n";
        f << "shard_count=32\n";
        f << "  quiet = true  \n";  // 含空白
        f << "ignored_line_without_equals\n";
        f << "\n";  // 空行
    }

    Config cfg;
    cfg.load_file("/tmp/test_memorykv.conf");

    CHECK(cfg.port == 9000, "端口从文件加载");
    CHECK(cfg.shard_count == 32, "分片数从文件加载");
    CHECK(cfg.quiet == true, "quiet 从文件加载");
    CHECK(cfg.thread_pool_size == 8, "未在文件中的保持默认");

    // 命令行覆盖文件
    const char* fake_argv[] = {"memory_kv", "--port", "7777"};
    cfg.parse_args(3, const_cast<char**>(fake_argv));
    CHECK(cfg.port == 7777, "命令行覆盖文件中的端口");

    std::remove("/tmp/test_memorykv.conf");
    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 15: Metrics 命令计数 / QPS / 慢日志
// ════════════════════════════════════════════════════════════
void test_metrics_basic() {
    TEST("Metrics 命令计数");
    Metrics m;
    CHECK(m.get_total_commands() == 0, "初始为 0");
    CHECK(m.get_qps() == 0, "初始 QPS 为 0");

    m.record_command("SET", 100, "SET key val");
    m.record_command("GET", 200, "GET key");
    m.record_command("SET", 50, "SET k2 v2");

    CHECK(m.get_total_commands() == 3, "记录 3 条命令");
    CHECK(m.get_cmd("SET") == 2, "SET 计数 = 2");
    CHECK(m.get_cmd("GET") == 1, "GET 计数 = 1");
    CHECK(m.get_cmd("DEL") == 0, "DEL 计数 = 0");

    PASS();
}

void test_metrics_slowlog() {
    TEST("Metrics 慢日志");
    Metrics m;
    m.slowlog_threshold_us = 1000;  // 1ms 阈值

    // 低于阈值：不记录
    m.record_command("GET", 500, "GET fast");
    CHECK(m.slowlog_len() == 0, "低于阈值不记录");

    // 高于阈值：记录
    m.record_command("SET", 5000, "SET bigkey hugeval");
    m.record_command("KEYS", 15000, "KEYS *");
    CHECK(m.slowlog_len() == 2, "2 条慢查询");

    auto entries = m.slowlog_get(10);
    CHECK(entries.size() == 2, "slowlog_get 返回 2 条");
    CHECK(entries[0].latency_us == 5000, "按时间排序");
    CHECK(entries[1].latency_us == 15000, "第二条");
    CHECK(entries[1].command == "KEYS *", "命令文本保存");

    m.slowlog_reset();
    CHECK(m.slowlog_len() == 0, "reset 清空");

    PASS();
}

void test_metrics_connections() {
    TEST("Metrics 连接计数");
    Metrics m;
    CHECK(m.get_active_connections() == 0, "初始 0 连接");

    m.conn_accept();
    m.conn_accept();
    CHECK(m.get_active_connections() == 2, "accept 2 连接");
    CHECK(m.get_total_connections() == 2, "总连接数 2");

    m.conn_close();
    CHECK(m.get_active_connections() == 1, "close 后 1 连接");
    CHECK(m.get_total_connections() == 2, "总连接数不变");

    PASS();
}

// ════════════════════════════════════════════════════════════
//  测试 18: 事务 — ShardedSkipList 锁/解锁 基本 API
// ════════════════════════════════════════════════════════════
void test_txn_lock_unlock() {
    TEST("事务 lock_shard / unlock_shard 基本 API");
    ShardedSkipList ssl(16, 4);
    int s1 = ssl.shard_for("key_a");
    int s2 = ssl.shard_for("key_b");
    ssl.lock_shard(s1);
    ssl.unlock_shard(s1);
    std::vector<int> shards = {s1, s2};
    std::sort(shards.begin(), shards.end());
    for (int s : shards) ssl.lock_shard(s);
    for (auto it = shards.rbegin(); it != shards.rend(); ++it) ssl.unlock_shard(*it);
    PASS();
}

void test_txn_basic_ops() {
    TEST("事务 txn_insert / txn_get / txn_delete");
    ShardedSkipList ssl(16, 4);
    int s = ssl.shard_for("txn_key");
    ssl.lock_shard(s);
    int r = ssl.txn_insert_element("txn_key", "txn_val", 0);
    CHECK(r == 0, "txn_insert 新 key 返回 0");
    std::string val;
    CHECK(ssl.txn_get_value("txn_key", val), "txn_get_value 成功");
    CHECK(val == "txn_val", "值正确");
    r = ssl.txn_insert_element("txn_key", "updated", 0);
    CHECK(r == 1, "txn_insert 覆盖返回 1");
    CHECK(ssl.txn_get_value("txn_key", val) && val == "updated", "覆盖后值更新");
    CHECK(ssl.txn_delete_element("txn_key"), "删除成功");
    CHECK(!ssl.txn_get_value("txn_key", val), "删除后读取失败");
    ssl.unlock_shard(s);
    CHECK(!ssl.get_value("txn_key", val), "锁外也为空");
    PASS();
}

void test_txn_expire() {
    TEST("事务 txn_set_expire / txn_get_ttl");
    ShardedSkipList ssl(16, 4);
    int s = ssl.shard_for("eperm");
    ssl.lock_shard(s);
    ssl.txn_insert_element("eperm", "v", 0);
    CHECK(ssl.txn_get_ttl("eperm") == -1, "永不过期");
    long long expire_at = current_time_ms() + 50000;
    CHECK(ssl.txn_set_expire("eperm", expire_at), "set_expire 成功");
    CHECK(ssl.txn_get_ttl("eperm") > 0, "TTL > 0");
    CHECK(ssl.txn_set_expire("eperm", 0), "取消过期");
    CHECK(ssl.txn_get_ttl("eperm") == -1, "取消后永不过期");
    ssl.unlock_shard(s);
    PASS();
}

void test_txn_cross_shard() {
    TEST("事务 跨分片原子性");
    ShardedSkipList ssl(16, 4);
    int s1 = -1, s2 = -1;
    for (int i = 0; i < 100; ++i) {
        int si = ssl.shard_for("cross_" + std::to_string(i));
        if (s1 < 0) s1 = si;
        else if (si != s1) { s2 = si; break; }
    }
    CHECK(s2 >= 0, "找到两个不同分片");
    std::vector<int> shards = {s1, s2};
    std::sort(shards.begin(), shards.end());
    for (int s : shards) ssl.lock_shard(s);
    ssl.txn_insert_element("cross_a", "val_a", 0);
    ssl.txn_insert_element("cross_b", "val_b", 0);
    std::string v;
    CHECK(ssl.txn_get_value("cross_a", v) && v == "val_a", "shard A 可见");
    CHECK(ssl.txn_get_value("cross_b", v) && v == "val_b", "shard B 可见");
    for (auto it = shards.rbegin(); it != shards.rend(); ++it) ssl.unlock_shard(*it);
    CHECK(ssl.get_value("cross_a", v) && v == "val_a", "锁外 A 可见");
    CHECK(ssl.get_value("cross_b", v) && v == "val_b", "锁外 B 可见");
    PASS();
}

void test_txn_memory() {
    TEST("事务 内存统计");
    ShardedSkipList ssl(16, 4);
    size_t before = ssl.used_memory();
    int s = ssl.shard_for("memtest");
    ssl.lock_shard(s);
    ssl.txn_insert_element("memtest", "memory_value", 0);
    ssl.txn_update_memory_add("memtest", "memory_value");
    ssl.unlock_shard(s);
    size_t after = ssl.used_memory();
    CHECK(after > before, "插入后内存增加");
    ssl.lock_shard(s);
    ssl.txn_delete_element("memtest");
    ssl.txn_update_memory_sub("memtest", "memory_value");
    ssl.unlock_shard(s);
    CHECK(ssl.used_memory() <= before, "删除后内存恢复");
    PASS();
}

// ════════════════════════════════════════════════════════════
//  main
// ════════════════════════════════════════════════════════════
int main() {
    std::cout << "═══════════════════════════════════════════\n";
    std::cout << "  MemoryKV 单元测试\n";
    std::cout << "═══════════════════════════════════════════\n\n";

    test_basic_crud();
    test_ttl_expiry();
    test_sharding();
    test_resp_normal();
    test_resp_partial();
    test_resp_pipeline();
    test_resp_mixed();
    test_concurrent();
    test_ttl_methods();
    test_keys_clear();
    test_sharded_new_methods();
    test_config_defaults();
    test_config_cli();
    test_config_file();
    test_metrics_basic();
    test_metrics_slowlog();
    test_metrics_connections();
    test_txn_lock_unlock();
    test_txn_basic_ops();
    test_txn_expire();
    test_txn_cross_shard();
    test_txn_memory();

    std::cout << "\n═══════════════════════════════════════════\n";
    std::cout << "  通过: " << g_passed << " / " << (g_passed + g_failed) << "\n";
    std::cout << "  失败: " << g_failed << "\n";
    std::cout << "═══════════════════════════════════════════\n";

    return g_failed > 0 ? 1 : 0;
}
