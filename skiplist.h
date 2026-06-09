#pragma once
#include <iostream>
#include <vector>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <shared_mutex>
#include <mutex> 
#include <chrono>
#include <sstream>
#include <queue>
#include <thread>
#include "common.h"
#include <climits>
#include <atomic>
#include <condition_variable>

struct ReviveNode {
    long longexpire_time;
    std::string key;

    // 小根堆比较逻辑：时间越小优先级越高
    bool operator>(const ReviveNode& other) const{
        return longexpire_time > other.longexpire_time;
    }
};
// current_time_ms() 定义在 common.h

template<typename K, typename V>
class Node {
public:
    K key;
    V value;
    int node_level;
    long long expire_at; // 0 表示永不过期，否则为过期的绝对毫秒时间戳
    std::vector<Node<K, V>*> forward;

    Node(K k, V v, int level, long long expire = 0) 
        : key(k), value(v), node_level(level), expire_at(expire), access_time(current_time_ms()) {
        this->forward.resize(level + 1, nullptr);
    }

    // 检查是否已过期
    bool is_expired() const {
        if (expire_at == 0) return false;
        return current_time_ms() > expire_at;
    }

    // LRU 淘汰用：记录最近一次访问时间
    long long access_time;

    void touch() { access_time = current_time_ms(); }
};

template <typename K, typename V>
class SkipList {
public:   // mtx 和 _impl 方法需要被 ShardedSkipList 的事务 API 访问
    int max_level;
    int current_level;
    Node<K, V>* header;
    int element_count;
    std::shared_mutex mtx;
    std::priority_queue<ReviveNode, std::vector<ReviveNode>, std::greater<ReviveNode>> _m_heap;
    std::mutex _heap_mtx;
    std::atomic<bool> stop_expire_{false};
    std::thread expire_thread_;
    std::mutex expire_cv_mtx_;
    std::condition_variable expire_cv_;
    void active_expire_check() {
        while (!stop_expire_.load(std::memory_order_acquire)) {
            long long now = current_time_ms();
            std::vector<std::string> keys_to_del;

            // 1. 先从堆里找出所有过期的 Key
            {
                std::lock_guard<std::mutex> h_lock(_heap_mtx);
                while (!_m_heap.empty() && _m_heap.top().longexpire_time <= now) {
                    keys_to_del.push_back(_m_heap.top().key);
                    _m_heap.pop();
                }
            }

            // 2. 释放堆锁后，统一执行删除，防止死锁
            for (const auto& key : keys_to_del) {
                if (delete_element(key)) {
                    std::cout << "[主动清理] Key: " << key << " 已过期移除" << std::endl;
                }
            }
            // 用条件变量等待，支持快速唤醒（配合 stop 时 notify）
            std::unique_lock<std::mutex> cv_lock(expire_cv_mtx_);
            expire_cv_.wait_for(cv_lock, std::chrono::milliseconds(2000));
        }
    }
public:
    SkipList(int max_level) : max_level(max_level), current_level(0), element_count(0) {
        K k{}; 
        V v{};
        header = new Node<K, V>(k, v, max_level);
        srand(time(0));
        expire_thread_ = std::thread(&SkipList<K, V>::active_expire_check, this);
    }

    ~SkipList() {
        stop_expire_.store(true, std::memory_order_release);
        expire_cv_.notify_one();  // 唤醒等待中的过期线程
        if (expire_thread_.joinable()) expire_thread_.join();
        Node<K, V>* current = header;
        while (current) {
            Node<K, V>* next = current->forward[0]; 
            delete current;
            current = next;
        }
    }
    int get_random_level() {
        int k = 1;
        while (rand() % 2 && k < max_level) k++;
        return k;
    }

    // ── 无锁内部实现（调用者负责持有 mtx 写锁）──
    int _insert_impl(K key, V value, long long expire_at = 0) {
        Node<K, V>* current = header;
        std::vector<Node<K, V>*> update(max_level + 1, nullptr);

        for (int i = current_level; i >= 0; i--) {
            while (current->forward[i] != nullptr && current->forward[i]->key < key) {
                current = current->forward[i];
            }
            update[i] = current;
        }

        current = current->forward[0];

        if (current != nullptr && current->key == key) {
            current->value = value;
            current->expire_at = expire_at; // 更新过期时间
            return 1;
        }
       
        int random_level = get_random_level();
        if (random_level > current_level) {
            for (int i = current_level + 1; i < random_level + 1; i++) {
                    update[i] = header;
                }
            current_level = random_level;
        }
        
        Node<K, V>* insert_node = new Node<K, V>(key, value, random_level, expire_at);
        for (int i = 0; i <= random_level; i++) {
            insert_node->forward[i] = update[i]->forward[i];
            update[i]->forward[i] = insert_node;
        }
        element_count++;
        return 0;
    }

    // 增加 expire_ms 参数，默认 0 为永不过期
    int insert_element(K key, V value, long long expire_ms = 0) {
        long long expire_at = 0;
        if (expire_ms > 0) {
            expire_at = current_time_ms() + expire_ms;
            std::lock_guard<std::mutex> h_lock(_heap_mtx);
            _m_heap.push({expire_at, key});
        }
        std::unique_lock<std::shared_mutex> u_lock(mtx);
        return _insert_impl(key, value, expire_at);
    }

    bool search_element(K key) {
        std::shared_lock<std::shared_mutex> s_lock(mtx);
        Node<K, V>* current = header;

        for (int i = current_level; i >= 0; i--) {
            while (current->forward[i] && current->forward[i]->key < key) {
                current = current->forward[i];
            }
        }

        current = current->forward[0];

        // 检查是否存在且未过期
        if (current && current->key == key) {
            if (current->is_expired()) {
                std::cout << "Key: " << key << " 已过期" << std::endl;
                return false;
            }
            std::cout << "找到 Key: " << key << ", Value: " << current->value << std::endl;
            return true;
        }

        std::cout << "未找到 Key: " << key << std::endl;
        return false;
    }

    // ── 无锁内部实现（调用者负责持有 mtx 读锁）──
    bool _get_impl(K key, V& out_value) {
        Node<K, V>* current = header;
        for (int i = current_level; i >= 0; i--) {
            while (current->forward[i] != nullptr && current->forward[i]->key < key) {
                current = current->forward[i];
            }
        }
        current = current->forward[0];
        if (current != nullptr && current->key == key) {
            if (current->is_expired()) return false; // 惰性删除判断
            current->touch();  // 更新 LRU 访问时间
            out_value = current->value;
            return true;
        }
        return false;
    }

    bool get_value(K key, V& out_value) {
        std::shared_lock<std::shared_mutex> s_lock(mtx);
        return _get_impl(key, out_value);
    }

    // 后台清理或手动调用，清除所有过期节点
    void clear_expired_nodes() {
        std::unique_lock<std::shared_mutex> u_lock(mtx);
        Node<K, V>* current = header->forward[0];
        while (current != nullptr) {
            if (current->is_expired()) {
                K key_to_del = current->key;
                current = current->forward[0];
                u_lock.unlock(); // delete_element 内部会加锁，先释放
                delete_element(key_to_del);
                u_lock.lock();
            } else {
                current = current->forward[0];
            }
        }
    }

    void display_list() {
        std::shared_lock<std::shared_mutex> s_lock(mtx);
        std::cout << "\n***** Skip List (TTL Aware) *****" << std::endl;
        for (int i = 0; i <= current_level; i++) {
            Node<K, V>* node = header->forward[i];
            std::cout << "Level " << i << ": ";
            while (node != nullptr) {
                std::cout << node->key << ":" << node->value;
                if (node->is_expired()) std::cout << "(EXPIRED)";
                std::cout << " ";
                node = node->forward[i];
            }
            std::cout << std::endl;
        }
    }

    void dump_file() {
        std::shared_lock<std::shared_mutex> s_lock(mtx);
        std::ofstream out_file("dump.txt");
        Node<K, V> *node = this->header->forward[0]; 
        if (!out_file.is_open()) return;

        while (node != nullptr) {
            // 持久化时记录绝对过期时间戳
            out_file << node->key << ":" << node->value << ":" << node->expire_at << "\n";
            node = node->forward[0];
        }
        out_file.close();
    } 

    void load_file() {
        std::ifstream in_file("dump.txt");
        if (!in_file.is_open()) return;

        std::string line;
        while (getline(in_file, line)) {
            std::stringstream ss(line);
            std::string key, value, expire_str;
            if (std::getline(ss, key, ':') && std::getline(ss, value, ':') && std::getline(ss, expire_str)) {
                long long expire_at = std::stoll(expire_str);
                // 如果已过期则不加载
                if (expire_at != 0 && current_time_ms() > expire_at) continue;
                
                // 计算剩余 TTL 传入 insert
                long long remaining = (expire_at == 0) ? 0 : (expire_at - current_time_ms());
                insert_element(key, value, remaining > 0 ? remaining : 0);
            }
        }
        in_file.close();
    }

    // ── 无锁内部实现（调用者负责持有 mtx 写锁）──
    bool _delete_impl(K key) {
        Node<K, V> *current = header;
        std::vector<Node<K, V>*> update(max_level + 1, nullptr);
        for (int i = current_level; i >= 0; i--) {
            while (current->forward[i] != nullptr && current->forward[i]->key < key) {
                current = current->forward[i];
            }
            update[i] = current;
        }

        current = current->forward[0];

        if (current != nullptr && current->key == key) {
            for (int i = 0; i <= current_level; i++) {
                if (update[i]->forward[i] != current) break;
                update[i]->forward[i] = current->forward[i];
            }

            while (current_level > 0 && header->forward[current_level] == nullptr) {
                current_level--;
            }

            delete current;
            element_count--;
            return true;
        }
        return false;
    }

    bool delete_element(K key) {
        std::unique_lock<std::shared_mutex> u_lock(mtx);
        return _delete_impl(key);
    }

    // 遍历所有有效节点（未过期），回调 fn(key, value, ttl_sec)
    template<typename Func>
    void foreach_valid(Func fn) {
        std::shared_lock<std::shared_mutex> s_lock(mtx);
        Node<K, V>* node = header->forward[0];
        while (node != nullptr) {
            if (!node->is_expired()) {
                long long remaining = (node->expire_at > 0) ? (node->expire_at - current_time_ms()) / 1000 : 0;
                fn(node->key, node->value, remaining > 0 ? remaining : 0);
            }
            node = node->forward[0];
        }
    }

    // 线程安全的元素计数（已过滤过期节点）
    int size() {
        std::shared_lock<std::shared_mutex> s_lock(mtx);
        return element_count;
    }

    // ── get_ttl：返回剩余存活秒数 ──
    //  -1: key 存在且永不过期
    //  -2: key 不存在或已过期
    // >=0: 剩余秒数
    // ── 无锁内部实现（调用者负责持有 mtx 读锁）──
    int _get_ttl_impl(K key) {
        Node<K, V>* current = header;
        for (int i = current_level; i >= 0; i--) {
            while (current->forward[i] && current->forward[i]->key < key)
                current = current->forward[i];
        }
        current = current->forward[0];
        if (current == nullptr || current->key != key) return -2;
        if (current->is_expired()) return -2;

        if (current->expire_at == 0) return -1;
        long long remaining = (current->expire_at - current_time_ms()) / 1000;
        return remaining > 0 ? (int)remaining : 0;
    }

    int get_ttl(K key) {
        std::shared_lock<std::shared_mutex> s_lock(mtx);
        return _get_ttl_impl(key);
    }

    // ── set_expire：为已有 key 设 TTL ──
    //  返回 true=成功, false=key 不存在
    // ── 无锁内部实现（调用者负责持有 mtx 写锁）──
    //  注意：heap_push 参数由调用者处理（用于事务中批量管理）
    bool _set_expire_impl(K key, long long new_expire) {
        Node<K, V>* current = header;
        for (int i = current_level; i >= 0; i--) {
            while (current->forward[i] && current->forward[i]->key < key)
                current = current->forward[i];
        }
        current = current->forward[0];
        if (current == nullptr || current->key != key) return false;
        if (current->is_expired()) return false;

        current->expire_at = new_expire;
        return true;
    }

    bool set_expire(K key, long long seconds) {
        std::unique_lock<std::shared_mutex> u_lock(mtx);
        // 先用 _impl 修改 expire_at
        if (!_set_expire_impl(key, (seconds > 0) ? (current_time_ms() + seconds * 1000) : 0))
            return false;
        // 然后更新堆（在锁外也可以，但这里统一在锁内做）
        if (seconds > 0) {
            long long new_expire = current_time_ms() + seconds * 1000;
            std::lock_guard<std::mutex> h_lock(_heap_mtx);
            _m_heap.push({new_expire, key});
        }
        return true;
    }

    // ── keys：收集所有未过期 key ──
    std::vector<K> keys() {
        std::shared_lock<std::shared_mutex> s_lock(mtx);
        std::vector<K> result;
        result.reserve(element_count);
        Node<K, V>* node = header->forward[0];
        while (node != nullptr) {
            if (!node->is_expired()) result.push_back(node->key);
            node = node->forward[0];
        }
        return result;
    }

    // ── clear_all：清空所有数据 ──
    void clear_all() {
        std::unique_lock<std::shared_mutex> u_lock(mtx);
        Node<K, V>* node = header->forward[0];
        while (node != nullptr) {
            Node<K, V>* next = node->forward[0];
            delete node;
            node = next;
        }
        // 重建 header 的 forward 数组
        for (int i = 0; i <= max_level; i++) header->forward[i] = nullptr;
        current_level = 0;
        element_count = 0;
        // 清空过期堆
        {
            std::lock_guard<std::mutex> h_lock(_heap_mtx);
            _m_heap = std::priority_queue<ReviveNode, std::vector<ReviveNode>,
                                          std::greater<ReviveNode>>();
        }
    }

    // ── LRU 淘汰：找出本分片中最久未访问的 key ──
    // 返回 {key, access_time}，如无数据返回 {"", LLONG_MAX}
    struct LruCandidate { K key; long long access_time; };
    LruCandidate find_lru_candidate() {
        std::shared_lock<std::shared_mutex> s_lock(mtx);
        LruCandidate best = { K{}, LLONG_MAX };
        Node<K, V>* node = header->forward[0];
        while (node != nullptr) {
            if (!node->is_expired() && node->access_time < best.access_time) {
                best.key = node->key;
                best.access_time = node->access_time;
            }
            node = node->forward[0];
        }
        return best;
    }

    // ── 估算 key+value 占用的近似内存 ──
    static constexpr size_t PER_KEY_OVERHEAD = 128;  // Node + forward指针 + 堆开销
    size_t estimate_memory() {
        size_t total = 0;
        std::shared_lock<std::shared_mutex> s_lock(mtx);
        Node<K, V>* node = header->forward[0];
        while (node != nullptr) {
            if (!node->is_expired()) {
                total += node->key.size() + node->value.size() + PER_KEY_OVERHEAD;
            }
            node = node->forward[0];
        }
        return total;
    }

    void load_aof() {
        std::ifstream aof_file("appendonly.aof");
        if (!aof_file.is_open()) return;
        std::string line;
        while (std::getline(aof_file, line)) {
            // tab 分隔解析
            std::vector<std::string> f;
            size_t pos = 0;
            while (pos <= line.size()) {
                size_t tab = line.find('\t', pos);
                if (tab == std::string::npos) {
                    f.push_back(line.substr(pos));
                    break;
                }
                f.push_back(line.substr(pos, tab - pos));
                pos = tab + 1;
            }
            if (f.empty()) continue;

            if (f[0] == "SET" && f.size() >= 3) {
                long long expire_ms = 0;
                if (f.size() >= 5 && (f[3] == "EX" || f[3] == "ex")) {
                    expire_ms = std::stoll(f[4]) * 1000;
                }
                insert_element(f[1], f[2], expire_ms);
            } else if (f[0] == "DEL" && f.size() >= 2) {
                delete_element(f[1]);
            } else if (f[0] == "EXPIRE" && f.size() >= 3) {
                set_expire(f[1], std::stoll(f[2]));
            } else if (f[0] == "FLUSHDB") {
                clear_all();
            }
        }
        aof_file.close();
    }

};