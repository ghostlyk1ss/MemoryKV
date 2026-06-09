// ============================================================
// benchmark.cpp — epoll 并发压测工具
// 用法: ./benchmark [connections] [ops] [host] [port] [get/set]
// ============================================================
#include <iostream>
#include <vector>
#include <string>
#include <cstring>
#include <chrono>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/epoll.h>
#include <netdb.h>

static constexpr int MAX_EVENTS = 1024;
static constexpr int BATCH_SIZE = 50;  // 每批发送 50 条，收完再发下一批

struct Conn {
    int fd = -1;
    int total;
    int sent = 0;
    int recved = 0;
    int errors = 0;
    int idx;  // 连接编号
};

int connect_server(const std::string& host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    hostent* he = gethostbyname(host.c_str());
    if (he) memcpy(&addr.sin_addr, he->h_addr_list[0], he->h_length);
    else addr.sin_addr.s_addr = inet_addr(host.c_str());
    if (connect(fd, (sockaddr*)&addr, sizeof(addr)) < 0) { close(fd); return -1; }
    return fd;
}

std::string make_resp_set(const std::string& key, const std::string& val) {
    return "*3\r\n$3\r\nSET\r\n$" + std::to_string(key.size()) + "\r\n" + key + "\r\n$"
         + std::to_string(val.size()) + "\r\n" + val + "\r\n";
}

std::string make_resp_get(const std::string& key) {
    return "*2\r\n$3\r\nGET\r\n$" + std::to_string(key.size()) + "\r\n" + key + "\r\n";
}

struct BenchmarkResult {
    long long elapsed_ms;
    long long total_ops;
    double qps;
    int errors;
};

BenchmarkResult run_benchmark(int num_conns, int ops_per_conn,
                              const std::string& host, int port,
                              bool use_get = false,
                              int batch = BATCH_SIZE) {
    // 建连
    std::vector<Conn> conns(num_conns);
    for (int i = 0; i < num_conns; ++i) {
        conns[i].fd = connect_server(host, port);
        conns[i].total = ops_per_conn;
        conns[i].idx = i;
        if (conns[i].fd < 0) {
            std::cerr << "连接失败 " << i << std::endl;
            continue;
        }

        // 非阻塞
        int flags = fcntl(conns[i].fd, F_GETFL, 0);
        fcntl(conns[i].fd, F_SETFL, flags | O_NONBLOCK);
    }

    long long total_ops = (long long)num_conns * ops_per_conn;
    long long completed = 0;
    int errors = 0;

    auto start_time = std::chrono::steady_clock::now();

    int ep_fd = epoll_create1(0);
    if (ep_fd < 0) { perror("epoll_create"); return {}; }

    // 所有连接注册 epoll
    for (Conn& c : conns) {
        if (c.fd < 0) continue;
        epoll_event ev{};
        ev.events = EPOLLOUT | EPOLLIN;
        ev.data.ptr = &c;
        epoll_ctl(ep_fd, EPOLL_CTL_ADD, c.fd, &ev);
    }

    int active_conns = 0;
    for (auto& c : conns) if (c.fd >= 0) active_conns++;

    epoll_event events[MAX_EVENTS];
    char buf[65536];
    bool all_done = false;

    while (!all_done) {
        int nfds = epoll_wait(ep_fd, events, MAX_EVENTS, 2000);
        if (nfds < 0) { if (errno == EINTR) continue; break; }
        if (nfds == 0) { /* timeout — 检查进度 */ }

        for (int i = 0; i < nfds; ++i) {
            Conn* c = (Conn*)events[i].data.ptr;
            if (!c || c->fd < 0) continue;

            // 可写：发送一批命令
            if (events[i].events & EPOLLOUT) {
                int batch_end = std::min(c->sent + batch, c->total);
                std::string bulk;
                for (int k = c->sent; k < batch_end; ++k) {
                    std::string key = "k" + std::to_string(k) + "_c" + std::to_string(c->idx);
                    bulk += use_get ? make_resp_get(key) : make_resp_set(key, "v");
                }
                int n = write(c->fd, bulk.data(), bulk.size());
                if (n > 0) c->sent = batch_end;
                else if (n < 0 && errno != EAGAIN) { c->errors++; close(c->fd); c->fd = -1; }
            }

            // 可读：收响应
            if ((events[i].events & EPOLLIN) && c->fd >= 0) {
                int n = read(c->fd, buf, sizeof(buf) - 1);
                if (n > 0) {
                    // 统计 +OK 和 :N 的数量
                    buf[n] = '\0';
                    for (int p = 0; p < n; ++p) {
                        if (buf[p] == '+' || buf[p] == ':') c->recved++;
                        else if (buf[p] == '$') c->recved++;  // 批量回复
                        else if (buf[p] == '-') c->errors++;
                    }
                } else if (n == 0) {
                    close(c->fd); c->fd = -1;
                } else if (n < 0 && errno != EAGAIN) {
                    close(c->fd); c->fd = -1;
                }
            }
        }

        // 检查完成状态
        completed = 0;
        errors = 0;
        all_done = true;
        int done_cnt = 0;
        for (auto& c : conns) {
            completed += c.recved;
            errors += c.errors;
            if (c.fd < 0 || c.recved >= c.total) done_cnt++;
            else all_done = false;

            // 一批发完了但还没发完，切回可写继续发
            if (c.fd >= 0 && c.sent < c.total) {
                epoll_event mod{};
                mod.events = EPOLLOUT | EPOLLIN;
                mod.data.ptr = &c;
                epoll_ctl(ep_fd, EPOLL_CTL_MOD, c.fd, &mod);
            }
        }

        auto now = std::chrono::steady_clock::now();
        auto elapsed_s = std::chrono::duration_cast<std::chrono::seconds>(now - start_time).count();
        if (elapsed_s > 120) {
            std::cerr << "超时! " << completed << "/" << total_ops
                      << " (done=" << done_cnt << "/" << active_conns << ")\n";
            break;
        }
    }

    auto end_time = std::chrono::steady_clock::now();
    long long elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();

    for (auto& c : conns) if (c.fd >= 0) close(c.fd);
    close(ep_fd);

    double qps = elapsed_ms > 0 ? (double)completed / elapsed_ms * 1000.0 : 0;
    return {elapsed_ms, completed, qps, errors};
}

int main(int argc, char** argv) {
    int num_conns = 16;
    int ops_per_conn = 5000;
    std::string host = "127.0.0.1";
    int port = 6379;
    bool use_get = false;
    int batch = BATCH_SIZE;

    if (argc > 1) num_conns = std::stoi(argv[1]);
    if (argc > 2) ops_per_conn = std::stoi(argv[2]);
    if (argc > 3) host = argv[3];
    if (argc > 4) port = std::stoi(argv[4]);
    if (argc > 5) use_get = (std::string(argv[5]) == "get");
    if (argc > 6) batch = std::stoi(argv[6]);

    long long total = (long long)num_conns * ops_per_conn;

    std::cout << "═══════════════════════════════════════════\n";
    std::cout << "  MemoryKV 压测\n";
    std::cout << "  连接数:      " << num_conns << "\n";
    std::cout << "  每连接操作:  " << ops_per_conn << "\n";
    std::cout << "  总操作数:    " << total << "\n";
    std::cout << "  操作类型:    " << (use_get ? "GET" : "SET") << "\n";
    std::cout << "  批大小:      " << batch << "\n";
    std::cout << "  目标:        " << host << ":" << port << "\n";
    std::cout << "═══════════════════════════════════════════\n";

    auto result = run_benchmark(num_conns, ops_per_conn, host, port, use_get, batch);

    std::cout << "  耗时:        " << result.elapsed_ms << " ms\n";
    std::cout << "  完成:        " << result.total_ops << " / " << total << "\n";
    std::cout << "  错误:        " << result.errors << "\n";
    std::cout << "  QPS:         " << (long long)result.qps << " ops/s\n";

    return result.errors > 0 ? 1 : 0;
}
