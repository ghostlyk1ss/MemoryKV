// ============================================================
// replication.h — 主从复制
//
// 协议（类 Redis 2.8）：
//   1. Slave → Master: SYNC
//   2. Master → Slave: +FULLRESYNC <run_id> 0
//   3. Master → Slave: $<len>\r\n<snapshot>\r\n  (快照: 每行一条 AOF 命令)
//   4. [流式] Master → Slave: 实时 RESP 写命令
//
// 从节点为只读：拒绝 SET/DEL/EXPIRE/FLUSHDB/BGREWRITEAOF
// ============================================================
#pragma once
#include <iostream>
#include <string>
#include <vector>
#include <mutex>
#include <atomic>
#include <thread>
#include <sstream>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <cstring>
#include <fcntl.h>
#include <random>
#include "common.h"

// ════════════════════════════════════════════════════════════
//  ReplicationManager — 统一管理主/从两种角色
// ════════════════════════════════════════════════════════════
class ReplicationManager {
public:
    std::string run_id;
    bool is_slave = false;
    std::atomic<bool> sync_done{false};
    std::atomic<bool> slave_running{false};

private:
    // ── Master 状态 ──
    std::mutex slaves_mtx;
    std::vector<int> slave_fds;

    // ── Slave 状态 ──
public:
    std::string master_host;
    int master_port = 0;
    int master_fd = -1;
    std::thread slave_thread;

    // ── 生成唯一 Run ID ──
    static std::string generate_run_id() {
        static const char hex[] = "0123456789abcdef";
        std::string id(40, '0');
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_int_distribution<> dis(0, 15);
        for (int i = 0; i < 40; ++i) id[i] = hex[dis(gen)];
        return id;
    }

    // ── 非阻塞连接 ──
    static int connect_to(const std::string& host, int port) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) return -1;

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        hostent* he = gethostbyname(host.c_str());
        if (he) memcpy(&addr.sin_addr, he->h_addr_list[0], he->h_length);
        else addr.sin_addr.s_addr = inet_addr(host.c_str());

        if (connect(fd, (sockaddr*)&addr, sizeof(addr)) < 0) {
            close(fd);
            return -1;
        }
        return fd;
    }

    // ── 安全读写 ──
    static bool write_all(int fd, const void* buf, size_t len) {
        size_t sent = 0;
        while (sent < len) {
            ssize_t n = send(fd, (const char*)buf + sent, len - sent, MSG_NOSIGNAL);
            if (n <= 0) return false;
            sent += n;
        }
        return true;
    }

    static bool read_all(int fd, void* buf, size_t len) {
        size_t received = 0;
        while (received < len) {
            ssize_t n = recv(fd, (char*)buf + received, len - received, 0);
            if (n <= 0) return false;
            received += n;
        }
        return true;
    }

    // ── 读取一行（以 \n 结尾） ──
    static bool read_line(int fd, std::string& line) {
        line.clear();
        char c;
        while (true) {
            ssize_t n = recv(fd, &c, 1, 0);
            if (n <= 0) return false;
            if (c == '\n') break;
            if (c != '\r') line += c;
        }
        return true;
    }

public:
    // ════════════════════════════════════════════════════════
    //  初始化
    // ════════════════════════════════════════════════════════

    ReplicationManager() {
        run_id = generate_run_id();
    }

    // ════════════════════════════════════════════════════════
    //  Master 端
    // ════════════════════════════════════════════════════════

    void add_slave(int fd) {
        std::lock_guard<std::mutex> lock(slaves_mtx);
        slave_fds.push_back(fd);
    }

    void remove_slave(int fd) {
        std::lock_guard<std::mutex> lock(slaves_mtx);
        for (auto it = slave_fds.begin(); it != slave_fds.end(); ++it) {
            if (*it == fd) { slave_fds.erase(it); break; }
        }
    }

    int slave_count() {
        std::lock_guard<std::mutex> lock(slaves_mtx);
        return (int)slave_fds.size();
    }

    // 广播写命令到所有从节点
    void broadcast_write(const std::string& cmd_line) {
        std::lock_guard<std::mutex> lock(slaves_mtx);
        auto it = slave_fds.begin();
        while (it != slave_fds.end()) {
            if (!write_all(*it, cmd_line.data(), cmd_line.size())) {
                close(*it);
                it = slave_fds.erase(it);
            } else {
                ++it;
            }
        }
    }

    // 处理 SYNC 请求（在专用线程中执行）
    template<typename DB>
    void handle_sync_request(int fd, DB& db) {
        // 1. 发送 FULLRESYNC 响应
        std::string response = "+FULLRESYNC " + run_id + " 0\r\n";
        if (!write_all(fd, response.data(), response.size())) {
            close(fd);
            remove_slave(fd);
            return;
        }

        // 2. 生成快照（tab 分隔格式，值可含空格）
        std::ostringstream snap;
        db.foreach_valid([&snap](const std::string& key, const std::string& val, long long ttl_sec) {
            snap << "SET\t" << key << "\t" << val;
            if (ttl_sec > 0) snap << "\tEX\t" << ttl_sec;
            snap << "\n";
        });
        std::string snap_data = snap.str();
        std::string header = "$" + std::to_string(snap_data.size()) + "\r\n";

        // 3. 发送快照
        if (!write_all(fd, header.data(), header.size()) ||
            !write_all(fd, snap_data.data(), snap_data.size())) {
            close(fd);
            remove_slave(fd);
            return;
        }

        // 4. 将该 fd 加入 slave 列表，后续写命令自动广播
        // （SYNC 请求的连接就是后续流式复制的连接）
        // 注意：不要重复添加。handle_sync_request 调用前 fd 已在 epoll，但未在 slave_fds。
        // 流式模式：此后通过 broadcast_write 发送增量命令
        add_slave(fd);

        // 进入持久流式模式：此 fd 不再由 epoll 管理，
        // 仅由 broadcast_write 写入。从节点负责读取。
    }

    // ════════════════════════════════════════════════════════
    //  Slave 端
    // ════════════════════════════════════════════════════════

    void start_slave(const std::string& host, int port, ShardedSkipList& db) {
        if (slave_running) return;
        master_host = host;
        master_port = port;
        is_slave = true;
        slave_running = true;
        slave_thread = std::thread([this, &db]() { slave_loop(db); });
    }

    void stop_slave() {
        slave_running = false;
        if (master_fd >= 0) {
            shutdown(master_fd, SHUT_RDWR);
            close(master_fd);
            master_fd = -1;
        }
        if (slave_thread.joinable()) slave_thread.join();
        is_slave = false;
        sync_done = false;
    }

private:
    template<typename DB>
    void slave_loop(DB& db) {
        sync_done = false;

        // 1. 连接主节点
        master_fd = connect_to(master_host, master_port);
        if (master_fd < 0) {
            std::cerr << "[REPL] 连接主节点失败 " << master_host << ":" << master_port << std::endl;
            slave_running = false;
            return;
        }
        std::cout << "[REPL] 已连接到主节点 " << master_host << ":" << master_port << std::endl;

        // 2. 发送 SYNC (RESP格式: *1\r\n$4\r\nSYNC\r\n)
        const char* sync_cmd = "*1\r\n$4\r\nSYNC\r\n";
        if (!write_all(master_fd, sync_cmd, 14)) {
            std::cerr << "[REPL] SYNC 发送失败" << std::endl;
            close(master_fd); master_fd = -1; slave_running = false; return;
        }
        std::cerr << "[REPL] SYNC 已发送，等待响应..." << std::endl;

        // 3. 读取 +FULLRESYNC 响应
        std::string line;
        std::cerr << "[REPL] 等待 FULLRESYNC..." << std::endl;
        if (!read_line(master_fd, line)) {
            std::cerr << "[REPL] 读取 FULLRESYNC 失败" << std::endl;
            close(master_fd); master_fd = -1; slave_running = false; return;
        }
        std::cerr << "[REPL] FULLRESYNC: " << line << std::endl;

        // 4. 读取快照长度
        if (!read_line(master_fd, line) || line.empty() || line[0] != '$') {
            std::cerr << "[REPL] 读取快照长度失败: " << line << std::endl;
            close(master_fd); master_fd = -1; slave_running = false; return;
        }
        size_t snap_len = std::stoull(line.substr(1));

        // 5. 读取快照数据
        std::string snap_data(snap_len, '\0');
        if (!read_all(master_fd, &snap_data[0], snap_len)) {
            std::cerr << "[REPL] 读取快照数据失败" << std::endl;
            close(master_fd); master_fd = -1; slave_running = false; return;
        }

        // 6. 应用快照
        std::cout << "[REPL] 加载快照 (" << snap_len << " bytes)..." << std::endl;
        std::istringstream snap_stream(snap_data);
        std::string cmd_line;
        int applied = 0;
        while (std::getline(snap_stream, cmd_line)) {
            if (cmd_line.empty()) continue;
            apply_command(db, cmd_line);
            applied++;
        }
        std::cout << "[REPL] 快照加载完成 (" << applied << " 条)" << std::endl;

        sync_done = true;

        // 7. 流式复制：循环读取增量命令
        std::cout << "[REPL] 进入流式复制模式" << std::endl;
        while (slave_running) {
            if (!read_line(master_fd, cmd_line)) {
                std::cerr << "[REPL] 主节点连接断开" << std::endl;
                break;
            }
            if (!cmd_line.empty()) {
                apply_command(db, cmd_line);
            }
        }

        close(master_fd);
        master_fd = -1;
        slave_running = false;
    }

    template<typename DB>
    static void apply_command(DB& db, const std::string& line) {
        // tab 分隔解析：CMD\targ1\targ2\t...
        std::vector<std::string> f;
        size_t pos = 0;
        while (pos <= line.size()) {
            size_t tab = line.find('\t', pos);
            if (tab == std::string::npos) {
                std::string last = line.substr(pos);
                while (!last.empty() && (last.back() == '\n' || last.back() == '\r'))
                    last.pop_back();
                f.push_back(last);
                break;
            }
            f.push_back(line.substr(pos, tab - pos));
            pos = tab + 1;
        }
        if (f.empty()) return;

        if (f[0] == "SET" && f.size() >= 3) {
            long long ttl_ms = 0;
            if (f.size() >= 5 && (f[3] == "EX" || f[3] == "ex")) {
                ttl_ms = std::stoll(f[4]) * 1000;
            }
            db.insert_element(f[1], f[2], ttl_ms);
        } else if (f[0] == "DEL" && f.size() >= 2) {
            db.delete_element(f[1]);
        } else if (f[0] == "EXPIRE" && f.size() >= 3) {
            db.set_expire(f[1], std::stoll(f[2]));
        } else if (f[0] == "FLUSHDB") {
            db.clear_all();
        }
    }

public:
    ~ReplicationManager() {
        if (slave_running) stop_slave();
    }
};
