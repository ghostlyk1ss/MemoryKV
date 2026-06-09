#pragma once
#include <iostream>
#include <vector>
#include <string>
#include <algorithm>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/epoll.h>
#include <cstring>
#include <cstdio>
#include <fstream>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <thread>
#include <csignal>
#include <set>
#include "sharded_skiplist.h"
#include "thread_pool.h"
#include "config.h"
#include "metrics.h"
#include "replication.h"
#include "pubsub.h"
#include "cluster.h"

// 全局信号标志（C 信号处理器中设置，main loop 中检查）
static std::atomic<bool> g_shutdown_requested{false};

static void shutdown_signal_handler(int) {
    g_shutdown_requested.store(true, std::memory_order_release);
}

// ── AOF / 复制协议工具：tab 分隔的二进制安全格式 ──
// 格式: CMD\targ1\targ2\t...\n
// 优势: tab 在键值中极少出现，比空格分隔更安全
inline std::string make_aof_line(const std::string& cmd,
                                  const std::string& a1 = "",
                                  const std::string& a2 = "",
                                  const std::string& a3 = "") {
    std::string line = cmd;
    if (!a1.empty()) { line += "\t"; line += a1; }
    if (!a2.empty()) { line += "\t"; line += a2; }
    if (!a3.empty()) { line += "\t"; line += a3; }
    return line + "\n";
}

inline std::vector<std::string> parse_aof_line(const std::string& line) {
    std::vector<std::string> fields;
    size_t pos = 0;
    while (pos <= line.size()) {
        size_t tab = line.find('\t', pos);
        if (tab == std::string::npos) {
            // last field: strip trailing \n if present
            std::string f = line.substr(pos);
            while (!f.empty() && (f.back() == '\n' || f.back() == '\r')) f.pop_back();
            fields.push_back(f);
            break;
        }
        fields.push_back(line.substr(pos, tab - pos));
        pos = tab + 1;
    }
    return fields;
}

// ============================================================
// AOF Writer：带缓冲区的异步追加写入器，解决并发写入的 Race Condition
// ============================================================
class AOFWriter {
private:
    std::mutex mtx;
    std::vector<std::string> buffer;
    std::thread flush_thread;
    std::atomic<bool> running{true};
    std::condition_variable cv;
    std::atomic<size_t> pending_count{0};

    size_t max_batch;                     // 可配置
    std::chrono::milliseconds flush_interval;  // 可配置

    void flush_worker() {
        while (running) {
            std::unique_lock<std::mutex> lock(mtx);
            cv.wait_for(lock, flush_interval, [this] {
                return !running || pending_count >= max_batch;
            });

            if (buffer.empty()) continue;

            std::ofstream aof_file("appendonly.aof", std::ios::app);
            if (aof_file.is_open()) {
                for (const auto& line : buffer) {
                    aof_file << line;
                }
                // CRC32 校验行
                std::string data;
                for (const auto& line : buffer) data += line;
                uint32_t checksum = crc32(data);
                aof_file << "#CRC32:" << std::hex << checksum << "\n";
                aof_file.flush();
                aof_file.close();
            }
            buffer.clear();
            pending_count = 0;
        }
    }

    // 立即将缓冲区写入磁盘（不加锁，由调用者保证持有 mtx）
    void flush_locked() {
        if (buffer.empty()) return;
        std::ofstream aof_file("appendonly.aof", std::ios::app);
        if (aof_file.is_open()) {
            for (const auto& line : buffer) {
                aof_file << line;
            }
            // 写入 CRC32 校验行
            std::string data;
            for (const auto& line : buffer) data += line;
            uint32_t checksum = crc32(data);
            aof_file << "#CRC32:" << std::hex << checksum << "\n";
            aof_file.flush();
            aof_file.close();
        }
        buffer.clear();
        pending_count = 0;
    }

public:
    AOFWriter(size_t max_batch_ = 1000, int flush_interval_ms = 1000)
        : max_batch(max_batch_), flush_interval(flush_interval_ms) {
        flush_thread = std::thread(&AOFWriter::flush_worker, this);
    }

    ~AOFWriter() {
        running = false;
        cv.notify_one();
        if (flush_thread.joinable()) flush_thread.join();
        // 退出前刷完剩余数据
        std::lock_guard<std::mutex> lock(mtx);
        flush_locked();
    }

    // 追加一条命令到缓冲区（线程安全）
    void append(const std::string& cmd_line) {
        std::lock_guard<std::mutex> lock(mtx);
        buffer.push_back(cmd_line);
        pending_count++;
        if (pending_count >= max_batch) {
            cv.notify_one();
        }
    }

    // 手动触发一次刷新（线程安全）
    void flush_now() {
        std::lock_guard<std::mutex> lock(mtx);
        flush_locked();
    }

    // AOF 重写：将跳表当前快照写入新文件，然后原子替换
    // 为了解决 rename 与并发 append 的冲突：
    //   1) 先刷空缓冲区（写入旧文件）
    //   2) 遍历跳表写 tmp 文件
    //   3) 加锁后 rename —— 此时新写入进入缓冲区，后续刷新到新文件
    template<typename DB>
    void rewrite(DB& db) {
        // 步骤 1：把缓冲区里所有积压的命令刷到旧文件
        flush_now();

        // 步骤 2：遍历跳表，写出当前完整快照到临时文件
        std::string tmp_file = "appendonly.aof.tmp";
        {
            std::ofstream out_file(tmp_file);
            if (!out_file.is_open()) {
                std::cerr << "[AOF] 无法创建临时文件: " << tmp_file << std::endl;
                return;
            }
            db.foreach_valid([&out_file](const std::string& key, const std::string& val, long long ttl_sec) {
                out_file << "SET\t" << key << "\t" << val;
                if (ttl_sec > 0) {
                    out_file << "\tEX\t" << ttl_sec;
                }
                out_file << "\n";
            });
            out_file.flush();
            out_file.close();
        }

        // 步骤 3：加锁后 rename，确保没有并发 append 在写文件
        {
            std::lock_guard<std::mutex> lock(mtx);
            if (std::rename(tmp_file.c_str(), "appendonly.aof") != 0) {
                std::cerr << "[AOF] rename 失败: " << strerror(errno) << std::endl;
            }
        }
        // 解锁后，后续 append 会写入缓冲区，下一次 flush 自动写入新文件
    }
};

// ============================================================
// ClientConn：持久化连接状态，解决半包/粘包问题
// ============================================================
struct ClientConn {
    int fd;
    std::string read_buf;   // 跨 recv 调用的累积缓冲区
    int ep_fd;              // 所属 epoll 实例（用于关闭时移除）
    bool closed = false;
    bool in_pubsub = false; // 是否在订阅模式

    // ── 事务状态 ──
    bool in_transaction = false;
    std::vector<std::vector<std::string>> queued_commands;  // 队列中的命令参数

    ClientConn(int f, int efd) : fd(f), ep_fd(efd) {}
};

class KVServer {
private:
    ShardedSkipList db;
    int shard_count;
    AOFWriter aof;                  // AOF 缓冲区写入器
    int server_fd;
    int ep_fd;                      // epoll 实例 fd
    int port;
    bool quiet;
    int aof_flush_interval_ms;
    size_t aof_max_batch;
    ThreadPool pool;                // 线程池处理具体业务逻辑
    Metrics metrics;                // 监控指标收集器
    ReplicationManager replication; // 主从复制管理器
    PubSubManager pubsub;           // 发布/订阅管理器
    ClusterState cluster;           // Redis Cluster 分片管理

    // ── 优雅关闭 ──
    std::atomic<bool> running_{true};
    std::vector<ClientConn*> clients_;
    std::mutex clients_mtx_;

    void register_conn(ClientConn* conn) {
        std::lock_guard<std::mutex> lock(clients_mtx_);
        clients_.push_back(conn);
    }

    void unregister_conn(ClientConn* conn) {
        std::lock_guard<std::mutex> lock(clients_mtx_);
        auto it = std::find(clients_.begin(), clients_.end(), conn);
        if (it != clients_.end()) clients_.erase(it);
    }

    // ── 优雅关闭：停止接受 → 通知客户端 → 排空 → 清理 ──
    void graceful_shutdown() {
        if (!quiet) std::cout << "\n[SHUTDOWN] 收到关闭信号，开始优雅退出..." << std::endl;

        // 1. 关闭监听 socket，停止接受新连接
        if (server_fd >= 0) {
            close(server_fd);
            server_fd = -1;
            if (!quiet) std::cout << "[SHUTDOWN] 已停止接受新连接" << std::endl;
        }

        // 2. 通知所有现有客户端
        {
            std::lock_guard<std::mutex> lock(clients_mtx_);
            for (auto* conn : clients_) {
                if (conn && !conn->closed) {
                    safe_send(conn, "-SHUTDOWN server is shutting down\r\n", 36);
                }
            }
            if (!quiet) std::cout << "[SHUTDOWN] 已通知 " << clients_.size() << " 个客户端" << std::endl;
        }

        // 3. 关闭 epoll
        if (ep_fd >= 0) {
            close(ep_fd);
            ep_fd = -1;
        }

        // 4. 关闭所有客户端连接
        {
            std::lock_guard<std::mutex> lock(clients_mtx_);
            for (auto* conn : clients_) {
                if (conn && !conn->closed) {
                    close(conn->fd);
                    conn->closed = true;
                    delete conn;
                }
            }
            clients_.clear();
        }

        if (!quiet) std::cout << "[SHUTDOWN] 所有连接已关闭，正在等待后台任务完成..." << std::endl;
        // 注意：ThreadPool / AOFWriter / ReplicationManager 的析构函数
        // 会在 ~KVServer 中自动完成排空和清理
    }

    // 设置非阻塞 IO
    void set_nonblocking(int fd) {
        int flags = fcntl(fd, F_GETFL, 0);
        fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }

    // ── RESP 协议解析（返回空向量 = 数据不完整 / 格式错误）──
    // 输入：单条完整 RESP 命令（如 *3\r\n$3\r\nSET\r\n...）
    // 输出：解析后的参数列表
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
            if (pos + len + 2 > req.length()) return args;  // 数据截断
            args.push_back(req.substr(pos, len));
            pos += len + 2;
        }
        return args;
    }

    // ── 从缓冲区提取所有完整 RESP 命令，返回消耗的字节数 ──
    // 通过 commands 输出参数返回解析到的完整命令
    static size_t extract_commands(const std::string& buf,
                                    std::vector<std::string>& commands) {
        size_t pos = 0;
        while (pos < buf.size()) {
            if (buf[pos] != '*') break;       // 不是数组起始，停止
            size_t rn = buf.find("\r\n", pos);
            if (rn == std::string::npos) break; // 不完整，等更多数据

            int num_args;
            try {
                num_args = std::stoi(buf.substr(pos + 1, rn - pos - 1));
            } catch (...) { break; }

            size_t cmd_end = rn + 2;
            bool complete = true;
            for (int j = 0; j < num_args; ++j) {
                if (cmd_end >= buf.size() || buf[cmd_end] != '$') {
                    complete = false; break;
                }
                size_t len_rn = buf.find("\r\n", cmd_end);
                if (len_rn == std::string::npos) { complete = false; break; }

                int arg_len;
                try {
                    arg_len = std::stoi(buf.substr(cmd_end + 1, len_rn - cmd_end - 1));
                } catch (...) { complete = false; break; }

                cmd_end = len_rn + 2 + arg_len + 2;
                if (cmd_end > buf.size()) { complete = false; break; }
            }
            if (!complete) break;  // 等更多数据

            commands.push_back(buf.substr(pos, cmd_end - pos));
            pos = cmd_end;
        }
        return pos;
    }

    // ── 安全关闭连接并清理 epoll ──
    void close_conn(ClientConn* conn) {
        if (conn->closed) return;
        conn->closed = true;
        pubsub.unsubscribe_all(conn->fd);  // 清理订阅
        metrics.conn_close();
        epoll_ctl(ep_fd, EPOLL_CTL_DEL, conn->fd, nullptr);
        close(conn->fd);
        unregister_conn(conn);
        delete conn;
    }

    // ── 安全的 send：失败时关闭连接，返回 false ──
    bool safe_send(ClientConn* conn, const void* buf, size_t len) {
        if (conn->closed) return false;
        ssize_t n = send(conn->fd, buf, len, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                // 发送缓冲区满，简单重试一次 (实际生产应用 write buffer)
                n = send(conn->fd, buf, len, MSG_NOSIGNAL);
                if (n < 0) {
                    close_conn(conn);
                    return false;
                }
            } else {
                close_conn(conn);
                return false;
            }
        }
        return true;
    }

    // ── 集群 slot 检查：返回空串=本节点负责，否则返回 MOVED 重定向 ──
    std::string check_cluster_slot(const std::string& key) {
        if (!cluster.is_enabled()) return "";
        int slot = cluster.key_slot(key);
        if (cluster.slot_is_mine(slot)) return "";
        return cluster.moved_redirect(slot);
    }

    // 处理客户端请求的核心逻辑
    void handle_client(ClientConn* conn) {
        if (conn->closed) return;

        // ── 第一步：非阻塞读，追加到持久化缓冲区 ──
        char tmp[65536];
        while (true) {
            ssize_t n = recv(conn->fd, tmp, sizeof(tmp), 0);
            if (n > 0) {
                conn->read_buf.append(tmp, n);
                if (conn->read_buf.size() > 64 * 1024 * 1024) {
                    // 防止恶意客户端撑爆内存
                    close_conn(conn);
                    return;
                }
            } else if (n == 0) {
                close_conn(conn);
                return;
            } else {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                close_conn(conn);
                return;
            }
        }

        // ── 第二步：从缓冲区提取所有完整的 RESP 命令 ──
        std::vector<std::string> commands;
        size_t consumed = extract_commands(conn->read_buf, commands);

        if (consumed > 0) {
            // 移除已消费的数据，保留不完整的尾巴给下次 recv 追加
            conn->read_buf.erase(0, consumed);
        }

        if (commands.empty()) return;

        // ── 第三步：批量提交线程池执行 ──
        pool.enqueue([this, conn, cmds = std::move(commands)]() {
            if (conn->closed) return;

            for (const auto& req : cmds) {
                if (conn->closed) return;
                auto args = parse_one_resp(req);
                if (args.empty()) continue;

                std::string cmd = args[0];
                std::transform(cmd.begin(), cmd.end(), cmd.begin(), ::toupper);

                // ── 计时开始 ──
                auto t0 = std::chrono::steady_clock::now();
                bool handled = true;

                // ── 从节点保护 ──
                bool cmd_skip = false;

                if (replication.is_slave && !replication.sync_done) {
                    // 同步未完成：所有命令返回 LOADING
                    if (!safe_send(conn, "-LOADING MemoryKV is loading the dataset in memory\r\n", 52)) return;
                    cmd_skip = true;
                } else if (replication.is_slave &&
                    (cmd == "SET" || cmd == "DEL" || cmd == "EXPIRE" ||
                     cmd == "FLUSHDB" || cmd == "BGREWRITEAOF")) {
                    // 从节点只读
                    if (!safe_send(conn, "-READONLY You can't write against a read only replica\r\n", 54)) return;
                    cmd_skip = true;
                }

                // ── 事务队列：MULTI 模式下，所有非事务控制命令进入队列 ──
                if (conn->in_transaction && cmd != "MULTI" && cmd != "EXEC" && cmd != "DISCARD") {
                    conn->queued_commands.push_back(args);
                    if (!safe_send(conn, "+QUEUED\r\n", 9)) return;
                    auto t1_q = std::chrono::steady_clock::now();
                    long long lat_q = std::chrono::duration_cast<std::chrono::microseconds>(t1_q - t0).count();
                    std::string raw_q;
                    for (size_t i = 0; i < args.size(); ++i) {
                        if (i > 0) raw_q += " ";
                        raw_q += args[i];
                    }
                    metrics.record_command(cmd, lat_q, raw_q);
                    continue;
                }

                if (!cmd_skip && cmd == "SET" && args.size() >= 3) {
                    std::string redirect = check_cluster_slot(args[1]);
                    if (!redirect.empty()) {
                        safe_send(conn, redirect.data(), redirect.size());
                        continue;
                    }
                    std::string key = args[1], val = args[2];
                    long long ttl_ms = 0;
                    if (args.size() >= 5) {
                        std::string et = args[3];
                        std::transform(et.begin(), et.end(), et.begin(), ::toupper);
                        if (et == "EX") ttl_ms = std::stoll(args[4]) * 1000;
                    }
                    db.insert_element(key, val, ttl_ms);
                    std::string line;
                    if (ttl_ms > 0) {
                        line = "SET\t" + key + "\t" + val + "\tEX\t" + std::to_string(ttl_ms / 1000) + "\n";
                    } else {
                        line = make_aof_line("SET", key, val);
                    }
                    aof.append(line);
                    replication.broadcast_write(line);
                    if (!safe_send(conn, "+OK\r\n", 5)) return;

                } else if (!cmd_skip && cmd == "GET" && args.size() >= 2) {
                    std::string redirect = check_cluster_slot(args[1]);
                    if (!redirect.empty()) {
                        safe_send(conn, redirect.data(), redirect.size());
                        continue;
                    }
                    std::string val;
                    if (db.get_value(args[1], val)) {
                        std::string r = "$" + std::to_string(val.size()) + "\r\n" + val + "\r\n";
                        if (!safe_send(conn, r.data(), r.size())) return;
                    } else {
                        if (!safe_send(conn, "$-1\r\n", 5)) return;
                    }

                } else if (!cmd_skip && cmd == "DEL" && args.size() >= 2) {
                    if (db.delete_element(args[1])) {
                        std::string line = make_aof_line("DEL", args[1]);
                        aof.append(line);
                        replication.broadcast_write(line);
                        if (!safe_send(conn, ":1\r\n", 4)) return;
                    } else {
                        if (!safe_send(conn, ":0\r\n", 4)) return;
                    }

                } else if (!cmd_skip && cmd == "BGREWRITEAOF") {
                    aof.rewrite(db);
                    safe_send(conn, "+Background append only file rewriting started\r\n", 48);

                } else if (!cmd_skip && cmd == "PING") {
                    if (!safe_send(conn, "+PONG\r\n", 7)) return;

                } else if (!cmd_skip && cmd == "EXISTS" && args.size() >= 2) {
                    int count = 0;
                    for (size_t i = 1; i < args.size(); ++i) {
                        std::string dummy;
                        if (db.get_value(args[i], dummy)) count++;
                    }
                    std::string r = ":" + std::to_string(count) + "\r\n";
                    if (!safe_send(conn, r.data(), r.size())) return;

                } else if (!cmd_skip && cmd == "TTL" && args.size() >= 2) {
                    int ttl = db.get_ttl(args[1]);
                    std::string r = ":" + std::to_string(ttl) + "\r\n";
                    if (!safe_send(conn, r.data(), r.size())) return;

                } else if (!cmd_skip && cmd == "EXPIRE" && args.size() >= 3) {
                    long long sec = std::stoll(args[2]);
                    if (db.set_expire(args[1], sec)) {
                        std::string line = make_aof_line("EXPIRE", args[1], std::to_string(sec));
                        aof.append(line);
                        replication.broadcast_write(line);
                        if (!safe_send(conn, ":1\r\n", 4)) return;
                    } else {
                        if (!safe_send(conn, ":0\r\n", 4)) return;
                    }

                // ── 字符串数值操作 ──
                } else if (!cmd_skip && (cmd == "INCR" || cmd == "INCRBY" || 
                                          cmd == "DECR" || cmd == "DECRBY") && args.size() >= 2) {
                    long long delta = 1;
                    if (cmd == "INCRBY" && args.size() >= 3) delta = std::stoll(args[2]);
                    else if (cmd == "DECR") delta = -1;
                    else if (cmd == "DECRBY" && args.size() >= 3) delta = -std::stoll(args[2]);
                    
                    std::string old_val, new_val;
                    long long num = 0;
                    if (db.get_value(args[1], old_val)) {
                        try { num = std::stoll(old_val); }
                        catch (...) {
                            if (!safe_send(conn, "-ERR value is not an integer\r\n", 30)) return;
                            continue;
                        }
                    }
                    num += delta;
                    new_val = std::to_string(num);
                    db.insert_element(args[1], new_val, 0);
                    std::string line = make_aof_line("SET", args[1], new_val);
                    aof.append(line);
                    replication.broadcast_write(line);
                    std::string r = ":" + std::to_string(num) + "\r\n";
                    if (!safe_send(conn, r.data(), r.size())) return;

                // ── 批量操作 ──
                } else if (!cmd_skip && cmd == "MSET" && args.size() >= 3 && args.size() % 2 == 1) {
                    for (size_t i = 1; i < args.size(); i += 2) {
                        db.insert_element(args[i], args[i + 1], 0);
                        std::string line = make_aof_line("SET", args[i], args[i + 1]);
                        aof.append(line);
                        replication.broadcast_write(line);
                    }
                    if (!safe_send(conn, "+OK\r\n", 5)) return;

                } else if (!cmd_skip && cmd == "MGET" && args.size() >= 2) {
                    std::string resp = "*" + std::to_string(args.size() - 1) + "\r\n";
                    for (size_t i = 1; i < args.size(); ++i) {
                        std::string val;
                        if (db.get_value(args[i], val)) {
                            resp += "$" + std::to_string(val.size()) + "\r\n" + val + "\r\n";
                        } else {
                            resp += "$-1\r\n";
                        }
                    }
                    if (!safe_send(conn, resp.data(), resp.size())) return;

                // ── 字符串追加 ──
                } else if (!cmd_skip && cmd == "APPEND" && args.size() >= 3) {
                    std::string old_val;
                    if (db.get_value(args[1], old_val)) {
                        old_val += args[2];
                    } else {
                        old_val = args[2];
                    }
                    db.insert_element(args[1], old_val, 0);
                    std::string line = make_aof_line("SET", args[1], old_val);
                    aof.append(line);
                    replication.broadcast_write(line);
                    std::string r = ":" + std::to_string(old_val.size()) + "\r\n";
                    if (!safe_send(conn, r.data(), r.size())) return;

                // ── 发布/订阅 ──
                } else if (cmd == "SUBSCRIBE" && args.size() >= 2) {
                    // 进入 pub/sub 模式
                    for (size_t i = 1; i < args.size(); ++i) {
                        int count = pubsub.subscribe(args[i], conn->fd);
                        // RESP 订阅确认: *3\r\n$9\r\nsubscribe\r\n$<ch>\r\n<ch>\r\n:<count>\r\n
                        std::string resp = "*3\r\n$9\r\nsubscribe\r\n$"
                            + std::to_string(args[i].size()) + "\r\n" + args[i] + "\r\n"
                            + ":" + std::to_string(count) + "\r\n";
                        if (!safe_send(conn, resp.data(), resp.size())) return;
                    }
                    conn->in_pubsub = true;

                } else if (cmd == "UNSUBSCRIBE" && args.size() >= 2) {
                    for (size_t i = 1; i < args.size(); ++i) {
                        int count = pubsub.unsubscribe(args[i], conn->fd);
                        std::string resp = "*3\r\n$11\r\nunsubscribe\r\n$"
                            + std::to_string(args[i].size()) + "\r\n" + args[i] + "\r\n"
                            + ":" + std::to_string(count) + "\r\n";
                        if (!safe_send(conn, resp.data(), resp.size())) return;
                    }
                    // 如果退订了所有频道，退出 pub/sub 模式
                    if (pubsub.client_channels(conn->fd).empty()) {
                        conn->in_pubsub = false;
                    }

                } else if (cmd == "UNSUBSCRIBE" && args.size() == 1) {
                    // 退订所有频道
                    pubsub.unsubscribe_all(conn->fd);
                    std::string resp = "*3\r\n$11\r\nunsubscribe\r\n$0\r\n\r\n:0\r\n";
                    safe_send(conn, resp.data(), resp.size());
                    conn->in_pubsub = false;

                } else if (cmd == "PUBLISH" && args.size() >= 3) {
                    // 发布消息：非阻塞，返回接收者数量
                    int delivered = pubsub.publish(args[1], args[2],
                        [this](int fd, const std::string& msg) -> bool {
                            // 通过 epoll 找到对应的 ClientConn 发送
                            // 简化：遍历 clients_ 查找匹配 fd
                            std::lock_guard<std::mutex> lock(clients_mtx_);
                            for (auto* c : clients_) {
                                if (c && c->fd == fd && !c->closed) {
                                    return safe_send(c, msg.data(), msg.size());
                                }
                            }
                            return false;
                        });
                    std::string r = ":" + std::to_string(delivered) + "\r\n";
                    if (!safe_send(conn, r.data(), r.size())) return;

                } else if (cmd == "PSUBSCRIBE" && args.size() >= 2) {
                    for (size_t i = 1; i < args.size(); ++i) {
                        pubsub.psubscribe(args[i], conn->fd);
                        // 简化：用 subscribe 响应格式
                        std::string resp = "*3\r\n$10\r\npsubscribe\r\n$"
                            + std::to_string(args[i].size()) + "\r\n" + args[i] + "\r\n"
                            + ":1\r\n";
                        if (!safe_send(conn, resp.data(), resp.size())) return;
                    }
                    conn->in_pubsub = true;

                } else if (cmd == "PUNSUBSCRIBE" && args.size() >= 2) {
                    for (size_t i = 1; i < args.size(); ++i) {
                        pubsub.punsubscribe(args[i], conn->fd);
                        std::string resp = "*3\r\n$12\r\npunsubscribe\r\n$"
                            + std::to_string(args[i].size()) + "\r\n" + args[i] + "\r\n"
                            + ":0\r\n";
                        if (!safe_send(conn, resp.data(), resp.size())) return;
                    }

                // ── pub/sub 模式限制 ──
                } else if (conn->in_pubsub &&
                           cmd != "PING" && cmd != "QUIT" && cmd != "PONG") {
                    // 在订阅模式下，只允许订阅/退订/PING/QUIT 命令
                    // 其他命令静默忽略（Redis 行为）
                    if (!safe_send(conn, "-ERR only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT allowed in subscriber mode\r\n", 81)) return;

                } else if (!cmd_skip && cmd == "KEYS" && args.size() >= 2) {
                    auto all_keys = db.keys();
                    std::string pattern = args[1];

                    // 收集匹配的 key
                    std::vector<std::string> matched;
                    for (const auto& k : all_keys) {
                        if (glob_match(k, pattern)) matched.push_back(k);
                    }

                    // 构建 RESP 响应
                    std::string resp = "*" + std::to_string(matched.size()) + "\r\n";
                    for (const auto& k : matched) {
                        resp += "$" + std::to_string(k.size()) + "\r\n" + k + "\r\n";
                    }
                    if (!safe_send(conn, resp.data(), resp.size())) return;

                } else if (!cmd_skip && cmd == "FLUSHDB") {
                    db.clear_all();
                    std::string line = make_aof_line("FLUSHDB");
                    aof.append(line);
                    replication.broadcast_write(line);
                    if (!safe_send(conn, "+OK\r\n", 5)) return;

                } else if (!cmd_skip && cmd == "DBSIZE") {
                    int sz = db.size();
                    std::string r = ":" + std::to_string(sz) + "\r\n";
                    if (!safe_send(conn, r.data(), r.size())) return;

                } else if (cmd == "SLAVEOF" && args.size() >= 3) {
                    std::string host = args[1], port_str = args[2];
                    if (host == "NO" && port_str == "ONE") {
                        replication.stop_slave();
                        safe_send(conn, "+OK\r\n", 5);
                    } else {
                        int port = std::stoi(port_str);
                        replication.start_slave(host, port, db);
                        safe_send(conn, "+OK\r\n", 5);
                    }

                } else if (cmd == "ROLE") {
                    if (replication.is_slave) {
                        std::string state = replication.sync_done ? "connected" : "sync";
                        std::string r = "*4\r\n$5\r\nslave\r\n$" +
                            std::to_string(replication.master_host.size()) + "\r\n" +
                            replication.master_host + "\r\n:" +
                            std::to_string(replication.master_port) + "\r\n$" +
                            std::to_string(state.size()) + "\r\n" + state + "\r\n";
                        safe_send(conn, r.data(), r.size());
                    } else {
                        std::string r = "*3\r\n$6\r\nmaster\r\n:" +
                            std::to_string(replication.slave_count()) + "\r\n*0\r\n";
                        safe_send(conn, r.data(), r.size());
                    }

                } else if (cmd == "SYNC") {
                    // 主节点端：处理从节点的 SYNC 请求
                    replication.handle_sync_request(conn->fd, db);
                    // 从 epoll 移除（fd 转交给 replication 管理，仅用于广播写入）
                    epoll_ctl(ep_fd, EPOLL_CTL_DEL, conn->fd, nullptr);
                    unregister_conn(conn);
                    conn->closed = true;
                    return;  // 不关闭 fd，不记录 metrics

                } else if (cmd == "SHUTDOWN") {
                    // ... existing shutdown code ...
                    running_ = false;
                    close(ep_fd);
                    ep_fd = -1;
                    return;

                // ── 集群命令 ──
                } else if (cmd == "CLUSTER" && args.size() >= 2) {
                    std::string sub = args[1];
                    std::transform(sub.begin(), sub.end(), sub.begin(), ::toupper);

                    if (sub == "MYID") {
                        std::string id = cluster.is_enabled() ? cluster.my_id() : "null";
                        std::string r = "$" + std::to_string(id.size()) + "\r\n" + id + "\r\n";
                        safe_send(conn, r.data(), r.size());

                    } else if (sub == "INFO") {
                        std::string info = cluster.cluster_info();
                        std::string r = "$" + std::to_string(info.size()) + "\r\n" + info + "\r\n";
                        safe_send(conn, r.data(), r.size());

                    } else if (sub == "NODES") {
                        std::string nodes = cluster.cluster_nodes();
                        std::string r = "$" + std::to_string(nodes.size()) + "\r\n" + nodes + "\r\n";
                        safe_send(conn, r.data(), r.size());

                    } else if (sub == "SLOTS") {
                        std::string slots = cluster.cluster_slots();
                        // 返回数组格式（每行一个元素）
                        std::istringstream ss(slots);
                        std::string line;
                        std::vector<std::string> lines;
                        while (std::getline(ss, line)) {
                            if (!line.empty()) lines.push_back(line);
                        }
                        std::string r = "*" + std::to_string(lines.size()) + "\r\n";
                        for (const auto& l : lines) {
                            r += "$" + std::to_string(l.size()) + "\r\n" + l + "\r\n";
                        }
                        safe_send(conn, r.data(), r.size());

                    } else if (sub == "KEYSLOT" && args.size() >= 3) {
                        int slot = cluster.key_slot(args[2]);
                        std::string r = ":" + std::to_string(slot) + "\r\n";
                        safe_send(conn, r.data(), r.size());

                    } else if (sub == "ADDSLOTS" && args.size() >= 3) {
                        std::string result;
                        for (size_t i = 2; i < args.size(); ++i) {
                            // 支持范围: "0-100" 或单个 "5000"
                            std::string slot_spec = args[i];
                            size_t dash = slot_spec.find('-');
                            if (dash != std::string::npos) {
                                int start = std::stoi(slot_spec.substr(0, dash));
                                int end = std::stoi(slot_spec.substr(dash + 1));
                                result = cluster.add_slots(start, end);
                            } else {
                                result = cluster.add_slots(std::stoi(slot_spec));
                            }
                            if (!result.empty() && result[0] == '-') break;
                        }
                        safe_send(conn, result.data(), result.size());

                    } else if (sub == "MEET" && args.size() >= 4) {
                        std::string host = args[2];
                        int port = std::stoi(args[3]);
                        std::string result = cluster.meet(host, port);
                        safe_send(conn, result.data(), result.size());

                    } else {
                        safe_send(conn, "-ERR unknown cluster subcommand\r\n", 34);
                    }

                } else if (!cmd_skip && cmd == "INFO") {
                    std::string info = metrics.generate_info(db.size());
                    // 追加复制信息（Sentinel 用）
                    {
                        std::ostringstream repl;
                        repl << "\r\n# Replication\r\n";
                        if (replication.is_slave) {
                            repl << "role:slave\r\n";
                            repl << "master_host:" << replication.master_host << "\r\n";
                            repl << "master_port:" << replication.master_port << "\r\n";
                            repl << "master_link_status:"
                                 << (replication.sync_done ? "up" : "down") << "\r\n";
                        } else {
                            repl << "role:master\r\n";
                            int sc = replication.slave_count();
                            repl << "connected_slaves:" << sc << "\r\n";
                            // Sentinel 发现用：输出所有从节点信息
                            // 格式: slave0:ip=...,port=...,state=online,offset=...
                            // 注意：当前不跟踪 offset，填 0
                            for (int i = 0; i < sc; ++i) {
                                repl << "slave" << i << ":ip=127.0.0.1,port="
                                     << "0"  // 当前不跟踪每个 slave 的端口
                                     << ",state=online,offset=0\r\n";
                            }
                        }
                        info += repl.str();
                    }
                    // 追加内存信息
                    {
                        std::ostringstream mem;
                        mem << "\r\n# Memory\r\n";
                        mem << "used_memory:" << db.used_memory() << "\r\n";
                        mem << "used_memory_human:";
                        size_t um = db.used_memory();
                        if (um >= 1073741824) mem << (um / 1073741824) << "G\r\n";
                        else if (um >= 1048576) mem << (um / 1048576) << "M\r\n";
                        else if (um >= 1024) mem << (um / 1024) << "K\r\n";
                        else mem << um << "B\r\n";
                        mem << "max_memory:" << db.max_memory() << "\r\n";
                        mem << "max_memory_human:";
                        size_t mm = db.max_memory();
                        if (mm == 0) mem << "unlimited\r\n";
                        else if (mm >= 1073741824) mem << (mm / 1073741824) << "G\r\n";
                        else if (mm >= 1048576) mem << (mm / 1048576) << "M\r\n";
                        else mem << mm << "B\r\n";
                        mem << "mem_ratio:" << (mm > 0 ? (um * 100 / mm) : 0) << "%\r\n";
                        info += mem.str();
                    }
                    std::string r = "$" + std::to_string(info.size()) + "\r\n" + info + "\r\n";
                    safe_send(conn, r.data(), r.size());

                } else if (!cmd_skip && cmd == "SLOWLOG" && args.size() >= 2) {
                    std::string sub = args[1];
                    std::transform(sub.begin(), sub.end(), sub.begin(), ::toupper);
                    if (sub == "GET") {
                        int n = 10;
                        if (args.size() >= 3) n = std::stoi(args[2]);
                        auto entries = metrics.slowlog_get(n);
                        std::string r = "*" + std::to_string(entries.size()) + "\r\n";
                        for (const auto& e : entries) {
                            std::string entry = "*4\r\n"
                                + std::string(":") + std::to_string(e.id) + "\r\n"
                                + std::string(":") + std::to_string(e.timestamp_ms / 1000) + "\r\n"
                                + std::string(":") + std::to_string(e.latency_us) + "\r\n"
                                + "$" + std::to_string(e.command.size()) + "\r\n" + e.command + "\r\n";
                            r += entry;
                        }
                        safe_send(conn, r.data(), r.size());
                    } else if (sub == "LEN") {
                        std::string r = ":" + std::to_string(metrics.slowlog_len()) + "\r\n";
                        safe_send(conn, r.data(), r.size());
                    } else if (sub == "RESET") {
                        metrics.slowlog_reset();
                        safe_send(conn, "+OK\r\n", 5);
                    } else {
                        safe_send(conn, "-ERR unknown slowlog subcommand\r\n", 34);
                    }
                // ── 事务命令 ──────────────────────────────────────
                } else if (!cmd_skip && cmd == "MULTI") {
                    if (conn->in_transaction) {
                        if (!safe_send(conn, "-ERR MULTI calls can not be nested\r\n", 36)) return;
                    } else {
                        conn->in_transaction = true;
                        conn->queued_commands.clear();
                        if (!safe_send(conn, "+OK\r\n", 5)) return;
                    }

                } else if (!cmd_skip && cmd == "DISCARD") {
                    if (!conn->in_transaction) {
                        if (!safe_send(conn, "-ERR DISCARD without MULTI\r\n", 28)) return;
                    } else {
                        conn->in_transaction = false;
                        conn->queued_commands.clear();
                        if (!safe_send(conn, "+OK\r\n", 5)) return;
                    }

                } else if (!cmd_skip && cmd == "EXEC") {
                    if (!conn->in_transaction) {
                        if (!safe_send(conn, "-ERR EXEC without MULTI\r\n", 25)) return;
                    } else if (conn->queued_commands.empty()) {
                        // 空事务 → 返回空数组
                        conn->in_transaction = false;
                        if (!safe_send(conn, "*0\r\n", 4)) return;
                    } else {
                        // ── 收集所有涉及的分片索引 ──
                        std::set<int> shard_set;
                        for (const auto& qargs : conn->queued_commands) {
                            if (qargs.empty()) continue;
                            std::string qcmd = qargs[0];
                            std::transform(qcmd.begin(), qcmd.end(), qcmd.begin(), ::toupper);
                            // 提取 key(s)
                            if (qcmd == "MSET" && qargs.size() >= 3) {
                                for (size_t i = 1; i < qargs.size(); i += 2)
                                    shard_set.insert(db.shard_for(qargs[i]));
                            } else if (qargs.size() >= 2 &&
                                       (qcmd == "SET" || qcmd == "GET" || qcmd == "DEL" ||
                                        qcmd == "EXPIRE" || qcmd == "TTL" || qcmd == "INCR" ||
                                        qcmd == "INCRBY" || qcmd == "DECR" || qcmd == "DECRBY" ||
                                        qcmd == "APPEND" || qcmd == "EXISTS" || qcmd == "MGET")) {
                                for (size_t i = 1; i < qargs.size(); ++i)
                                    shard_set.insert(db.shard_for(qargs[i]));
                            }
                        }

                        // ── 排序后锁定所有分片（避免死锁）──
                        std::vector<int> locked;
                        for (int s : shard_set) {
                            db.lock_shard(s);
                            locked.push_back(s);
                        }

                        // ── 执行所有命令，收集 RESP 响应 ──
                        std::vector<std::string> responses;
                        std::vector<std::string> aof_lines;  // 写入类命令的 AOF 行

                        for (const auto& qargs : conn->queued_commands) {
                            if (qargs.empty()) {
                                responses.push_back("-ERR empty command\r\n");
                                continue;
                            }
                            std::string qcmd = qargs[0];
                            std::transform(qcmd.begin(), qcmd.end(), qcmd.begin(), ::toupper);

                            if (qcmd == "SET" && qargs.size() >= 3) {
                                std::string key = qargs[1], val = qargs[2];
                                long long expire_at = 0;
                                if (qargs.size() >= 5) {
                                    std::string et = qargs[3];
                                    std::transform(et.begin(), et.end(), et.begin(), ::toupper);
                                    if (et == "EX") {
                                        long long sec = std::stoll(qargs[4]);
                                        expire_at = current_time_ms() + sec * 1000;
                                    }
                                }
                                int result = db.txn_insert_element(key, val, expire_at);
                                if (result == 0) {
                                    db.txn_update_memory_add(key, val);
                                }
                                aof_lines.push_back(make_aof_line("SET", key, val,
                                    expire_at > 0 ? ("EX\t" + std::to_string((expire_at - current_time_ms())/1000)) : ""));
                                responses.push_back("+OK\r\n");

                            } else if (qcmd == "GET" && qargs.size() >= 2) {
                                std::string val;
                                if (db.txn_get_value(qargs[1], val)) {
                                    responses.push_back("$" + std::to_string(val.size()) + "\r\n" + val + "\r\n");
                                } else {
                                    responses.push_back("$-1\r\n");
                                }

                            } else if (qcmd == "DEL" && qargs.size() >= 2) {
                                int deleted = 0;
                                for (size_t i = 1; i < qargs.size(); ++i) {
                                    std::string old_val;
                                    if (db.txn_read_value_for_size(qargs[i], old_val)) {
                                        if (db.txn_delete_element(qargs[i])) {
                                            db.txn_update_memory_sub(qargs[i], old_val);
                                            aof_lines.push_back(make_aof_line("DEL", qargs[i]));
                                            deleted++;
                                        }
                                    }
                                }
                                responses.push_back(":" + std::to_string(deleted) + "\r\n");

                            } else if (qcmd == "EXPIRE" && qargs.size() >= 3) {
                                long long sec = std::stoll(qargs[2]);
                                long long new_expire = (sec > 0) ? (current_time_ms() + sec * 1000) : 0;
                                bool ok = db.txn_set_expire(qargs[1], new_expire);
                                if (ok) aof_lines.push_back(make_aof_line("EXPIRE", qargs[1], std::to_string(sec)));
                                responses.push_back(ok ? ":1\r\n" : ":0\r\n");

                            } else if (qcmd == "TTL" && qargs.size() >= 2) {
                                int ttl = db.txn_get_ttl(qargs[1]);
                                responses.push_back(":" + std::to_string(ttl) + "\r\n");

                            } else if ((qcmd == "INCR" || qcmd == "INCRBY" || qcmd == "DECR" || qcmd == "DECRBY") && qargs.size() >= 2) {
                                long long delta = 1;
                                if (qcmd == "INCRBY" && qargs.size() >= 3) delta = std::stoll(qargs[2]);
                                else if (qcmd == "DECR") delta = -1;
                                else if (qcmd == "DECRBY" && qargs.size() >= 3) delta = -std::stoll(qargs[2]);
                                std::string old_val;
                                long long num = 0;
                                if (db.txn_get_value(qargs[1], old_val)) {
                                    try { num = std::stoll(old_val); }
                                    catch (...) {
                                        responses.push_back("-ERR value is not an integer\r\n");
                                        continue;
                                    }
                                }
                                num += delta;
                                std::string new_val = std::to_string(num);
                                db.txn_insert_element(qargs[1], new_val, 0);
                                aof_lines.push_back(make_aof_line("SET", qargs[1], new_val));
                                responses.push_back(":" + std::to_string(num) + "\r\n");

                            } else if (qcmd == "APPEND" && qargs.size() >= 3) {
                                std::string old_val;
                                if (db.txn_get_value(qargs[1], old_val)) {
                                    old_val += qargs[2];
                                } else {
                                    old_val = qargs[2];
                                }
                                db.txn_insert_element(qargs[1], old_val, 0);
                                aof_lines.push_back(make_aof_line("SET", qargs[1], old_val));
                                responses.push_back(":" + std::to_string(old_val.size()) + "\r\n");

                            } else if (qcmd == "MSET" && qargs.size() >= 3 && qargs.size() % 2 == 1) {
                                for (size_t i = 1; i < qargs.size(); i += 2) {
                                    db.txn_insert_element(qargs[i], qargs[i + 1], 0);
                                    aof_lines.push_back(make_aof_line("SET", qargs[i], qargs[i + 1]));
                                }
                                responses.push_back("+OK\r\n");

                            } else if (qcmd == "MGET" && qargs.size() >= 2) {
                                std::string resp = "*" + std::to_string(qargs.size() - 1) + "\r\n";
                                for (size_t i = 1; i < qargs.size(); ++i) {
                                    std::string val;
                                    if (db.txn_get_value(qargs[i], val)) {
                                        resp += "$" + std::to_string(val.size()) + "\r\n" + val + "\r\n";
                                    } else {
                                        resp += "$-1\r\n";
                                    }
                                }
                                responses.push_back(resp);

                            } else if (qcmd == "EXISTS" && qargs.size() >= 2) {
                                int count = 0;
                                for (size_t i = 1; i < qargs.size(); ++i) {
                                    std::string dummy;
                                    if (db.txn_get_value(qargs[i], dummy)) count++;
                                }
                                responses.push_back(":" + std::to_string(count) + "\r\n");

                            } else {
                                responses.push_back("-ERR command '" + qcmd + "' not supported in transaction\r\n");
                            }
                        }

                        // ── 解锁分片（逆序）──
                        for (auto it = locked.rbegin(); it != locked.rend(); ++it) {
                            db.unlock_shard(*it);
                        }

                        // ── 批量写 AOF ──
                        for (const auto& line : aof_lines) {
                            aof.append(line);
                            replication.broadcast_write(line);
                        }

                        // ── 构建数组响应 ──
                        std::string array_resp = "*" + std::to_string(responses.size()) + "\r\n";
                        for (const auto& r : responses) {
                            array_resp += r;
                        }

                        conn->in_transaction = false;
                        conn->queued_commands.clear();
                        if (!safe_send(conn, array_resp.data(), array_resp.size())) return;
                    }

                } else if (!cmd_skip && cmd == "PONG") {
                    // 兼容某些客户端的 PONG 命令（无操作）
                    safe_send(conn, "+PONG\r\n", 7);

                } else if (!cmd_skip) {
                    if (!safe_send(conn, "-ERR unknown command\r\n", 22)) return;
                    handled = false;
                }

                // ── 计时结束，记录指标 ──
                auto t1 = std::chrono::steady_clock::now();
                long long latency_us = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();

                // 构造慢日志用的原始命令文本
                std::string raw_cmd;
                for (size_t i = 0; i < args.size(); ++i) {
                    if (i > 0) raw_cmd += " ";
                    raw_cmd += args[i];
                }
                metrics.record_command(cmd, latency_us, raw_cmd);
            }
        });
    }

public:
    explicit KVServer(const Config& cfg)
        : db(cfg.max_level, cfg.shard_count, cfg.max_memory,
             cfg.eviction_policy == "allkeys-lru" ? EvictionPolicy::ALLKEYS_LRU :
             cfg.eviction_policy == "allkeys-random" ? EvictionPolicy::ALLKEYS_RANDOM :
             EvictionPolicy::NOEVICTION)
        , shard_count(cfg.shard_count)
        , aof(cfg.aof_max_batch, cfg.aof_flush_interval_ms)
        , port(cfg.port)
        , pool(cfg.thread_pool_size)
        , server_fd(-1)
        , ep_fd(-1)
        , quiet(cfg.quiet)
        , aof_flush_interval_ms(cfg.aof_flush_interval_ms)
        , aof_max_batch(cfg.aof_max_batch)
    {
        if (!quiet) cfg.print();
        db.load_aof();

        // 如果配置了 --slaveof，启动从节点模式
        if (cfg.slaveof_port > 0) {
            replication.start_slave(cfg.slaveof_host, cfg.slaveof_port, db);
        }

        // 启用集群模式
        if (cfg.cluster_port > 0) {
            cluster.enable(cfg.cluster_port);
        }
    }

    ~KVServer() {
        if (ep_fd != -1) close(ep_fd);
        if (server_fd != -1) close(server_fd);
    }

    void start() {
        server_fd = socket(AF_INET, SOCK_STREAM, 0);
        if (server_fd == -1) {
            perror("socket create failed");
            return;
        }

        // 地址复用，防止重启服务器时端口被占用
        int opt = 1;
        setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = INADDR_ANY;

        if (bind(server_fd, (sockaddr*)&addr, sizeof(addr)) == -1) {
            perror("bind failed");
            return;
        }

        if (listen(server_fd, 128) == -1) {
            perror("listen failed");
            return;
        }

        set_nonblocking(server_fd);

        ep_fd = epoll_create1(0);
        epoll_event ev{};
        ev.events = EPOLLIN | EPOLLET; // 边缘触发
        ev.data.fd = server_fd;
        epoll_ctl(ep_fd, EPOLL_CTL_ADD, server_fd, &ev);

        if (!quiet) {
            std::cout << "KVServer 启动成功，监听端口: " << port << std::endl;
            std::cout << "支持命令: SET, GET, DEL, EXISTS, TTL, EXPIRE, KEYS, DBSIZE, FLUSHDB, BGREWRITEAOF, PING, SHUTDOWN" << std::endl;
            std::cout << "          INCR, DECR, INCRBY, DECRBY, MSET, MGET, APPEND" << std::endl;
            std::cout << "          SUBSCRIBE, UNSUBSCRIBE, PUBLISH, PSUBSCRIBE" << std::endl;
            std::cout << "分片数: " << shard_count
                      << " | AOF: " << (aof_flush_interval_ms/1000.0) << "s / "
                      << aof_max_batch << "条刷新" << std::endl;
        }

        // 注册信号处理器（SIGTERM=kill, SIGINT=Ctrl+C）
        struct sigaction sa{};
        sa.sa_handler = shutdown_signal_handler;
        sa.sa_flags = 0;
        sigemptyset(&sa.sa_mask);
        sigaction(SIGTERM, &sa, nullptr);
        sigaction(SIGINT, &sa, nullptr);
        // 忽略 SIGPIPE（防止向已关闭的 socket 写入时进程被杀）
        signal(SIGPIPE, SIG_IGN);

        epoll_event events[1024];
        while (running_) {
            // 检查全局信号标志
            if (g_shutdown_requested.load(std::memory_order_acquire)) {
                running_ = false;
                break;
            }

            int nfds = epoll_wait(ep_fd, events, 1024, 500);  // 500ms 超时，允许定期检查信号
            if (nfds < 0) {
                if (errno == EINTR) continue;  // 被信号中断，继续循环
                break;
            }

            for (int i = 0; i < nfds; ++i) {
                if (events[i].data.fd == server_fd) {
                    // 处理新连接
                    while (true) {
                        sockaddr_in client_addr{};
                        socklen_t client_len = sizeof(client_addr);
                        int client_fd = accept(server_fd, (sockaddr*)&client_addr, &client_len);
                        if (client_fd < 0) break;

                        set_nonblocking(client_fd);
                        ClientConn* conn = new ClientConn(client_fd, ep_fd);
                        register_conn(conn);
                        metrics.conn_accept();
                        epoll_event client_ev{};
                        client_ev.events = EPOLLIN;  // 水平触发，保证每次触发都能读到数据
                        client_ev.data.ptr = conn;
                        epoll_ctl(ep_fd, EPOLL_CTL_ADD, client_fd, &client_ev);
                    }
                } else {
                    // 处理已有连接的数据
                    ClientConn* conn = static_cast<ClientConn*>(events[i].data.ptr);
                    if (conn) handle_client(conn);
                }
            }
        }

        // ── 优雅关闭 ──
        graceful_shutdown();
    }
};
