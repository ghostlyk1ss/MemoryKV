// ============================================================
// metrics.h — 监控指标（QPS / 慢日志 / 连接计数）
//
// 所有计数器使用 std::atomic，线程安全。
// QPS 使用 60 秒滑动窗口环形缓冲区。
// 慢日志使用固定大小环形缓冲区（默认 128 条）。
// ============================================================
#pragma once
#include <atomic>
#include <mutex>
#include <vector>
#include <string>
#include <chrono>
#include <deque>
#include <sstream>
#include <cstring>
#include "common.h"

// ── 慢日志条目 ─────────────────────────────────────────────
struct SlowLogEntry {
    long long id;
    long long timestamp_ms;
    long long latency_us;
    std::string command;       // 原始命令文本（如 "SET key val"）
    std::string client_ip;     // 客户端地址（简化：留空或填 "127.0.0.1"）
};

// ── 监控指标收集器 ─────────────────────────────────────────
class Metrics {
public:
    // 可配置参数
    int slowlog_max_len    = 128;        // 慢日志最大条数
    int slowlog_threshold_us = 10000;    // 慢查询阈值（微秒），默认 10ms
    int qps_window_seconds = 60;         // QPS 滑动窗口秒数

private:
    // ── 原子计数器 ──
    std::atomic<long long> total_commands{0};
    std::atomic<long long> total_connections{0};
    std::atomic<int>       active_connections{0};
    std::atomic<long long> peak_qps{0};

    // ── 按命令类型统计 ──
    std::atomic<long long> cmd_set{0};
    std::atomic<long long> cmd_get{0};
    std::atomic<long long> cmd_del{0};
    std::atomic<long long> cmd_exists{0};
    std::atomic<long long> cmd_ttl{0};
    std::atomic<long long> cmd_expire{0};
    std::atomic<long long> cmd_keys{0};
    std::atomic<long long> cmd_flushdb{0};
    std::atomic<long long> cmd_dbsize{0};
    std::atomic<long long> cmd_ping{0};
    std::atomic<long long> cmd_incr{0};
    std::atomic<long long> cmd_decr{0};
    std::atomic<long long> cmd_mset{0};
    std::atomic<long long> cmd_mget{0};
    std::atomic<long long> cmd_append{0};

    // ── QPS 滑动窗口 ──
    // 每 1 秒一个桶，共 qps_window_seconds 个桶
    std::mutex qps_mtx;
    std::vector<long long> qps_buckets;
    int qps_current_bucket = 0;
    long long qps_last_rotate_ms = 0;

    // ── 慢日志 ──
    std::mutex slowlog_mtx;
    std::deque<SlowLogEntry> slowlog;
    long long slowlog_next_id = 0;

    // ── 启动时间 ──
    long long start_time_ms = 0;

    // ── QPS 桶轮转 ──
    void rotate_if_needed() {
        long long now = current_time_ms();
        if (qps_last_rotate_ms == 0) {
            qps_last_rotate_ms = now;
            return;
        }
        long long elapsed = now - qps_last_rotate_ms;
        int rotations = (int)(elapsed / 1000);
        if (rotations <= 0) return;

        std::lock_guard<std::mutex> lock(qps_mtx);
        // 把跳过的秒清零
        for (int r = 0; r < rotations && r < qps_window_seconds; ++r) {
            qps_current_bucket = (qps_current_bucket + 1) % qps_window_seconds;
            qps_buckets[qps_current_bucket] = 0;
        }
        qps_last_rotate_ms = now;
    }

public:
    Metrics(int window_sec = 60)
        : qps_window_seconds(window_sec)
        , qps_buckets(window_sec, 0)
    {
        start_time_ms = current_time_ms();
        qps_last_rotate_ms = start_time_ms;
    }

    // ════════════════════════════════════════════════════════
    //  命令计数
    // ════════════════════════════════════════════════════════

    void record_command(const std::string& cmd, long long latency_us,
                        const std::string& raw_cmd = "",
                        const std::string& client_ip = "") {
        total_commands++;
        rotate_if_needed();

        // QPS 桶 +1
        {
            std::lock_guard<std::mutex> lock(qps_mtx);
            qps_buckets[qps_current_bucket]++;
        }

        // 更新峰值 QPS
        long long current_qps = get_qps();
        long long expected = peak_qps.load();
        while (current_qps > expected &&
               !peak_qps.compare_exchange_weak(expected, current_qps)) {
            expected = peak_qps.load();
        }

        // 按命令类型计数
        if (cmd == "SET")      cmd_set++;
        else if (cmd == "GET")      cmd_get++;
        else if (cmd == "DEL")      cmd_del++;
        else if (cmd == "EXISTS")   cmd_exists++;
        else if (cmd == "TTL")      cmd_ttl++;
        else if (cmd == "EXPIRE")   cmd_expire++;
        else if (cmd == "KEYS")     cmd_keys++;
        else if (cmd == "FLUSHDB")  cmd_flushdb++;
        else if (cmd == "DBSIZE")   cmd_dbsize++;
        else if (cmd == "PING")     cmd_ping++;
        else if (cmd == "INCR" || cmd == "INCRBY") cmd_incr++;
        else if (cmd == "DECR" || cmd == "DECRBY") cmd_decr++;
        else if (cmd == "MSET")     cmd_mset++;
        else if (cmd == "MGET")     cmd_mget++;
        else if (cmd == "APPEND")   cmd_append++;

        // 慢日志
        if (latency_us >= slowlog_threshold_us && !raw_cmd.empty()) {
            std::lock_guard<std::mutex> lock(slowlog_mtx);
            SlowLogEntry entry;
            entry.id = slowlog_next_id++;
            entry.timestamp_ms = current_time_ms();
            entry.latency_us = latency_us;
            entry.command = raw_cmd;
            entry.client_ip = client_ip;
            slowlog.push_back(entry);
            while ((int)slowlog.size() > slowlog_max_len) {
                slowlog.pop_front();
            }
        }
    }

    // ════════════════════════════════════════════════════════
    //  连接计数
    // ════════════════════════════════════════════════════════

    void conn_accept()  { total_connections++; active_connections++; }
    void conn_close()   { active_connections--; }

    // ════════════════════════════════════════════════════════
    //  查询接口
    // ════════════════════════════════════════════════════════

    long long get_total_commands()      const { return total_commands; }
    long long get_total_connections()   const { return total_connections; }
    int      get_active_connections()   const { return active_connections; }
    long long get_peak_qps()            const { return peak_qps; }

    long long get_uptime_seconds() const {
        return (current_time_ms() - start_time_ms) / 1000;
    }

    long long get_qps() {
        std::lock_guard<std::mutex> lock(qps_mtx);
        long long sum = 0;
        int count = 0;
        for (int i = 0; i < qps_window_seconds; ++i) {
            // 只统计最近 N 秒中有数据的桶（忽略太老的全 0 桶）
            int idx = (qps_current_bucket - i + qps_window_seconds) % qps_window_seconds;
            if (qps_buckets[idx] > 0) count++;
            sum += qps_buckets[idx];
            if (count >= 5) break; // 只看最近 5 个有数据的桶
        }
        return count > 0 ? sum / count : 0;
    }

    // ── 慢日志操作 ──

    int slowlog_len() {
        std::lock_guard<std::mutex> lock(slowlog_mtx);
        return (int)slowlog.size();
    }

    std::vector<SlowLogEntry> slowlog_get(int count = 10) {
        std::lock_guard<std::mutex> lock(slowlog_mtx);
        std::vector<SlowLogEntry> result;
        int start = std::max(0, (int)slowlog.size() - count);
        for (int i = start; i < (int)slowlog.size(); ++i) {
            result.push_back(slowlog[i]);
        }
        return result;
    }

    void slowlog_reset() {
        std::lock_guard<std::mutex> lock(slowlog_mtx);
        slowlog.clear();
    }

    // ── 按命令类型查询 ──
    long long get_cmd(const std::string& cmd) const {
        if (cmd == "SET")      return cmd_set;
        if (cmd == "GET")      return cmd_get;
        if (cmd == "DEL")      return cmd_del;
        if (cmd == "EXISTS")   return cmd_exists;
        if (cmd == "TTL")      return cmd_ttl;
        if (cmd == "EXPIRE")   return cmd_expire;
        if (cmd == "KEYS")     return cmd_keys;
        if (cmd == "FLUSHDB")  return cmd_flushdb;
        if (cmd == "DBSIZE")   return cmd_dbsize;
        if (cmd == "PING")     return cmd_ping;
        if (cmd == "INCR" || cmd == "INCRBY") return cmd_incr;
        if (cmd == "DECR" || cmd == "DECRBY") return cmd_decr;
        if (cmd == "MSET")     return cmd_mset;
        if (cmd == "MGET")     return cmd_mget;
        if (cmd == "APPEND")   return cmd_append;
        return 0;
    }

    // ════════════════════════════════════════════════════════
    //  INFO 输出（Redis 兼容格式）
    // ════════════════════════════════════════════════════════

    std::string generate_info(int db_keys = 0) {
        std::ostringstream ss;

        ss << "# Server\r\n";
        ss << "redis_version:6.0.0-memorykv\r\n";
        ss << "uptime_in_seconds:" << get_uptime_seconds() << "\r\n";
        ss << "uptime_in_days:" << (get_uptime_seconds() / 86400) << "\r\n";

        ss << "# Clients\r\n";
        ss << "connected_clients:" << active_connections << "\r\n";

        ss << "# Stats\r\n";
        ss << "total_connections_received:" << total_connections << "\r\n";
        ss << "total_commands_processed:" << total_commands << "\r\n";
        ss << "instantaneous_ops_per_sec:" << get_qps() << "\r\n";
        ss << "peak_ops_per_sec:" << peak_qps << "\r\n";

        // 按命令统计
        ss << "cmd_set:" << cmd_set << "\r\n";
        ss << "cmd_get:" << cmd_get << "\r\n";
        ss << "cmd_del:" << cmd_del << "\r\n";
        ss << "cmd_exists:" << cmd_exists << "\r\n";
        ss << "cmd_ttl:" << cmd_ttl << "\r\n";
        ss << "cmd_expire:" << cmd_expire << "\r\n";
        ss << "cmd_keys:" << cmd_keys << "\r\n";
        ss << "cmd_flushdb:" << cmd_flushdb << "\r\n";
        ss << "cmd_dbsize:" << cmd_dbsize << "\r\n";
        ss << "cmd_ping:" << cmd_ping << "\r\n";
        ss << "cmd_incr:" << cmd_incr << "\r\n";
        ss << "cmd_decr:" << cmd_decr << "\r\n";
        ss << "cmd_mset:" << cmd_mset << "\r\n";
        ss << "cmd_mget:" << cmd_mget << "\r\n";
        ss << "cmd_append:" << cmd_append << "\r\n";

        ss << "# Keyspace\r\n";
        ss << "db0:keys=" << db_keys << "\r\n";

        ss << "# Slowlog\r\n";
        ss << "slowlog_len:" << slowlog_len() << "\r\n";
        ss << "slowlog_threshold_us:" << slowlog_threshold_us << "\r\n";
        ss << "slowlog_max_len:" << slowlog_max_len << "\r\n";

        return ss.str();
    }
};
