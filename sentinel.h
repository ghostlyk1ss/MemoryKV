// ============================================================
// sentinel.h — Sentinel 自动故障转移
//
// 用法: ./memory_kv_sentinel --monitor <name> <host> <port> <quorum>
//
// 功能:
//   1. 定期 PING 主节点，检测故障
//   2. 通过 INFO replication 发现从节点
//   3. 主节点故障时，自动选主 + 提升 + 重新配置从节点
//   4. 持续监控新主节点
// ============================================================
#pragma once
#include <iostream>
#include <string>
#include <vector>
#include <map>
#include <thread>
#include <chrono>
#include <atomic>
#include <mutex>
#include <sstream>
#include <algorithm>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <unistd.h>
#include <cstring>
#include <csignal>

// ── 简单 TCP 客户端 ──
struct TcpClient {
    int fd = -1;
    
    bool connect(const std::string& host, int port, int timeout_ms = 2000) {
        fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) return false;

        // 设置超时
        struct timeval tv{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        hostent* he = gethostbyname(host.c_str());
        if (he) memcpy(&addr.sin_addr, he->h_addr_list[0], he->h_length);
        else addr.sin_addr.s_addr = inet_addr(host.c_str());

        if (::connect(fd, (sockaddr*)&addr, sizeof(addr)) < 0) {
            close(fd); fd = -1; return false;
        }
        return true;
    }

    bool send_cmd(const std::string& cmd) {
        if (fd < 0) return false;
        return ::send(fd, cmd.data(), cmd.size(), MSG_NOSIGNAL) == (ssize_t)cmd.size();
    }

    std::string recv_response(int timeout_ms = 1000) {
        if (fd < 0) return "";
        char buf[65536];
        struct timeval tv{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        ssize_t n = ::recv(fd, buf, sizeof(buf) - 1, 0);
        if (n <= 0) return "";
        buf[n] = '\0';
        return std::string(buf, n);
    }

    void disconnect() {
        if (fd >= 0) { close(fd); fd = -1; }
    }

    ~TcpClient() { disconnect(); }
};

// ── Redis 命令构造 ──
inline std::string build_resp(const std::vector<std::string>& args) {
    std::string cmd = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& a : args) {
        cmd += "$" + std::to_string(a.size()) + "\r\n" + a + "\r\n";
    }
    return cmd;
}

// ── RESP 简单解析：从批量回复中提取文本 ──
inline std::string resp_bulk_text(const std::string& resp, size_t& pos) {
    if (pos >= resp.size() || resp[pos] != '$') return "";
    pos++;
    size_t rn = resp.find("\r\n", pos);
    if (rn == std::string::npos) return "";
    int len = std::stoi(resp.substr(pos, rn - pos));
    pos = rn + 2;
    if (len == -1) return "";  // null bulk
    std::string val = resp.substr(pos, len);
    pos += len + 2;
    return val;
}

// ── 从 INFO replication 输出中提取 slave 信息 ──
struct SlaveInfo {
    std::string host;
    int port = 0;
    std::string state;  // "online" / "offline"
    long long offset = 0;
};

inline std::vector<SlaveInfo> parse_slaves_from_info(const std::string& info) {
    std::vector<SlaveInfo> slaves;
    std::istringstream ss(info);
    std::string line;
    while (std::getline(ss, line)) {
        // 清理 \r
        while (!line.empty() && line.back() == '\r') line.pop_back();
        if (line.rfind("slave", 0) != 0) continue;  // 不以 "slave" 开头
        
        // 格式: slave0:ip=127.0.0.1,port=6380,state=online,offset=1234
        SlaveInfo si;
        auto extract = [&](const std::string& key) -> std::string {
            size_t p = line.find(key + "=");
            if (p == std::string::npos) return "";
            p += key.size() + 1;
            size_t end = line.find(',', p);
            if (end == std::string::npos) end = line.size();
            return line.substr(p, end - p);
        };
        si.host = extract("ip");
        std::string port_str = extract("port");
        si.port = port_str.empty() ? 0 : std::stoi(port_str);
        si.state = extract("state");
        std::string off_str = extract("offset");
        si.offset = off_str.empty() ? 0 : std::stoll(off_str);
        
        if (si.port > 0) slaves.push_back(si);
    }
    return slaves;
}

// ════════════════════════════════════════════════════════════
// Sentinel — 主节点监控与自动故障转移
// ════════════════════════════════════════════════════════════
class Sentinel {
public:
    struct MonitorConfig {
        std::string name;       // 主节点名称（如 "mymaster"）
        std::string host;
        int port = 6379;
        int quorum = 1;
        int down_after_ms = 5000;    // 多少毫秒无响应判定为 SDOWN
        int failover_timeout_ms = 30000;
        int parallel_syncs = 1;
    };

private:
        MonitorConfig cfg_;
        std::atomic<bool> running_{true};
        
        // 运行时状态
        std::string current_master_host_;
        int current_master_port_ = 0;
        std::vector<SlaveInfo> known_slaves_;
        std::vector<std::pair<std::string, int>> configured_slaves_;  // 用户配置的从节点
        bool is_failover_in_progress_ = false;
        std::mutex state_mtx_;
        
        int fail_count_ = 0;

    // ── 执行 Redis 命令并获取响应 ──
    std::string execute(const std::string& host, int port, 
                        const std::vector<std::string>& args, int timeout_ms = 2000) {
        TcpClient cli;
        if (!cli.connect(host, port, timeout_ms)) return "";
        std::string cmd = build_resp(args);
        if (!cli.send_cmd(cmd)) return "";
        return cli.recv_response(timeout_ms);
    }

    // ── PING 检查 ──
    bool ping(const std::string& host, int port, int timeout_ms = 1000) {
        auto resp = execute(host, port, {"PING"}, timeout_ms);
        return resp.find("PONG") != std::string::npos;
    }

    // ── 发现从节点（通过 PING 验证配置的从节点） ──
    void discover_slaves() {
        std::lock_guard<std::mutex> lock(state_mtx_);
        known_slaves_.clear();
        for (const auto& [host, port] : configured_slaves_) {
            if (ping(host, port, 500)) {
                SlaveInfo si;
                si.host = host;
                si.port = port;
                si.state = "online";
                si.offset = 0;
                known_slaves_.push_back(si);
                std::cout << "[SENTINEL] 从节点 " << host << ":" << port << " 在线" << std::endl;
            } else {
                std::cout << "[SENTINEL] 从节点 " << host << ":" << port << " 无响应" << std::endl;
            }
        }
    }

    // ── 选择最佳从节点（第一个在线且 offset 最大的） ──
    SlaveInfo select_best_slave() {
        std::lock_guard<std::mutex> lock(state_mtx_);
        SlaveInfo best;
        bool found = false;
        for (const auto& s : known_slaves_) {
            if (s.state == "online" && (!found || s.offset >= best.offset)) {
                best = s;
                found = true;
            }
        }
        return best;
    }

    // ── 执行故障转移 ──
    bool execute_failover() {
        if (is_failover_in_progress_) return false;
        is_failover_in_progress_ = true;

        std::cout << "\n[SENTINEL] ═══════════════════════════════" << std::endl;
        std::cout << "[SENTINEL] 主节点 " << cfg_.name 
                  << " (" << current_master_host_ << ":" << current_master_port_ 
                  << ") 判定为故障" << std::endl;
        std::cout << "[SENTINEL] 开始故障转移..." << std::endl;

        // 1. 选择最佳从节点
        auto best = select_best_slave();
        if (best.port == 0) {
            std::cerr << "[SENTINEL] 错误: 没有可用的从节点提升为主节点 "
                      << "(known=" << known_slaves_.size() << ")" << std::endl;
            is_failover_in_progress_ = false;
            return false;
        }
        std::cout << "[SENTINEL] 选中从节点 " << best.host << ":" << best.port 
                  << " (offset=" << best.offset << ") 作为新主节点" << std::endl;

        // 2. 提升从节点为主节点
        auto resp = execute(best.host, best.port, {"SLAVEOF", "NO", "ONE"});
        std::cout << "[SENTINEL] SLAVEOF NO ONE → " 
                  << (resp.find("OK") != std::string::npos ? "OK" : "FAILED") << std::endl;
        
        // 等待提升完成
        std::this_thread::sleep_for(std::chrono::milliseconds(500));

        // 3. 重新配置其他从节点
        int reconfigured = 0;
        {
            std::lock_guard<std::mutex> lock(state_mtx_);
            for (const auto& s : known_slaves_) {
                if (s.port == best.port) continue;
                auto r = execute(s.host, s.port, 
                                {"SLAVEOF", best.host, std::to_string(best.port)});
                if (r.find("OK") != std::string::npos) reconfigured++;
            }
        }
        std::cout << "[SENTINEL] 重新配置了 " << reconfigured << " 个从节点" << std::endl;

        // 4. 更新当前主节点地址
        {
            std::lock_guard<std::mutex> lock(state_mtx_);
            current_master_host_ = best.host;
            current_master_port_ = best.port;
            fail_count_ = 0;
        }
        
        std::cout << "[SENTINEL] 故障转移完成！新主节点: " 
                  << best.host << ":" << best.port << std::endl;
        std::cout << "[SENTINEL] ═══════════════════════════════\n" << std::endl;

        is_failover_in_progress_ = false;
        return true;
    }

    // ── 主监控循环 ──
    void monitor_loop() {
        // 初始化：连接主节点
        current_master_host_ = cfg_.host;
        current_master_port_ = cfg_.port;
        
        std::cout << "[SENTINEL] 开始监控 " << cfg_.name 
                  << " (" << current_master_host_ << ":" << current_master_port_ 
                  << "), quorum=" << cfg_.quorum 
                  << ", known-slaves=" << configured_slaves_.size() << std::endl;

        while (running_) {
            // 1. PING 主节点
            bool alive = ping(current_master_host_, current_master_port_, 
                              cfg_.down_after_ms / 2);
            
            if (alive) {
                if (fail_count_ > 0) {
                    std::cout << "[SENTINEL] 主节点恢复响应" << std::endl;
                }
                fail_count_ = 0;

                // 发现从节点
                discover_slaves();
                {
                    std::lock_guard<std::mutex> lock(state_mtx_);
                    if (!known_slaves_.empty()) {
                        std::cout << "[SENTINEL] 发现 " << known_slaves_.size() 
                                  << " 个从节点" << std::endl;
                    }
                }
            } else {
                fail_count_++;
                std::cout << "[SENTINEL] 主节点无响应 (" << fail_count_ 
                          << "/" << (cfg_.down_after_ms / 1000) << "s)" << std::endl;
            }

            // 2. 判定 SDOWN (单哨兵视为 ODOWN)
            if (fail_count_ >= cfg_.down_after_ms / 1000) {
                std::cout << "[SENTINEL] 主节点判定为 SDOWN" << std::endl;
                
                // 再确认一次
                std::this_thread::sleep_for(std::chrono::milliseconds(1000));
                if (!ping(current_master_host_, current_master_port_, 2000)) {
                    std::cout << "[SENTINEL] 确认主节点故障，触发故障转移" << std::endl;
                    if (!execute_failover()) {
                        std::cerr << "[SENTINEL] 故障转移失败，等待重试..." << std::endl;
                        fail_count_ = 0;
                    }
                } else {
                    fail_count_ = 0;
                }
            }

            // 每 1 秒检查一次
            std::this_thread::sleep_for(std::chrono::milliseconds(1000));
        }
    }

public:
    explicit Sentinel(const MonitorConfig& cfg) : cfg_(cfg) {}

    void start() {
        monitor_loop();
    }

    void stop() {
        running_ = false;
    }

    // ── 命令行解析 ──
    static Sentinel* from_args(int argc, char** argv) {
        MonitorConfig cfg;
        std::vector<std::pair<std::string, int>> slaves;
        for (int i = 1; i < argc; ++i) {
            std::string arg = argv[i];
            if (arg == "--monitor" && i + 4 < argc) {
                cfg.name = argv[++i];
                cfg.host = argv[++i];
                cfg.port = std::stoi(argv[++i]);
                cfg.quorum = std::stoi(argv[++i]);
            } else if (arg == "--down-after" && i + 1 < argc) {
                cfg.down_after_ms = std::stoi(argv[++i]);
            } else if (arg == "--known-slave" && i + 1 < argc) {
                std::string spec = argv[++i];
                size_t colon = spec.find(':');
                if (colon != std::string::npos) {
                    slaves.push_back({spec.substr(0, colon), 
                                     std::stoi(spec.substr(colon + 1))});
                }
            }
        }
        auto* s = new Sentinel(cfg);
        s->configured_slaves_ = slaves;
        return s;
    }
};
