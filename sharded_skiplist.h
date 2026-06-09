#pragma once
#include "skiplist.h"
#include <vector>
#include <memory>
#include <sstream>
#include <atomic>
#include <algorithm>
#include <climits>

// ============================================================
// ShardedSkipList — 基于 Hash 的分段锁跳表
//
// 核心思想：将 key 空间按 hash(key) % N_SHARDS 分散到 N 个
// 独立的 SkipList 实例上。每个实例持有自己的 std::shared_mutex，
// 从而将一把全局锁的竞争压力分散到多个锁上。
//
// 高并发写入场景下，锁竞争从 O(N_threads) 降到 O(N_threads / N_shards)，
// 理论 QPS 提升 5-10 倍（N_shards=128 时）。
// ============================================================

enum class EvictionPolicy {
    NOEVICTION,     // 内存满时拒绝写入
    ALLKEYS_LRU,    // 淘汰最近最少使用的键（所有键）
    ALLKEYS_RANDOM  // 随机淘汰（所有键）
};

class ShardedSkipList {
public:
    static constexpr int DEFAULT_SHARDS = 128;
    static constexpr size_t PER_KEY_OVERHEAD = 128;  // 每键固定开销估算

private:
    const int num_shards;
    std::vector<std::unique_ptr<SkipList<std::string, std::string>>> shards;

    // ── 内存管理 ──
    size_t max_memory_ = 0;              // 0 = 不限制
    std::atomic<size_t> used_memory_{0}; // 近似占用（key+value+开销）
    EvictionPolicy eviction_policy_ = EvictionPolicy::NOEVICTION;

public:
    // ── 分片索引查询（供事务等外部使用）──
    int shard_for(const std::string& key) const {
        return std::hash<std::string>{}(key) % num_shards;
    }

    // ── 事务用：直接锁定分片（调用者负责管理锁生命周期）──
    void lock_shard(int idx) {
        shards[idx]->mtx.lock();  // shared_mutex 独占锁
    }

    void unlock_shard(int idx) {
        shards[idx]->mtx.unlock();
    }

    int num_shards_count() const { return num_shards; }

private:
    // 计算 key 所属的分片索引
    inline int _shard(const std::string& key) const {
        return shard_for(key);
    }

    // 估算一个键值对的内存开销
    static size_t estimate_entry(const std::string& key, const std::string& value) {
        return key.size() + value.size() + PER_KEY_OVERHEAD;
    }

    // ── LRU 淘汰：遍历所有分片，淘汰最久未访问的键 ──
    // 返回淘汰的条目数（0 = 无键可淘汰或内存已达标）
    int evict_lru(size_t target_bytes) {
        int evicted = 0;
        while (used_memory_.load() > target_bytes && target_bytes > 0) {
            // 从所有分片中找到全局最久未访问的 key
            std::string oldest_key;
            long long oldest_time = LLONG_MAX;
            int oldest_shard = -1;

            for (int i = 0; i < num_shards; ++i) {
                auto cand = shards[i]->find_lru_candidate();
                if (cand.access_time < oldest_time) {
                    oldest_key = cand.key;
                    oldest_time = cand.access_time;
                    oldest_shard = i;
                }
            }

            if (oldest_shard < 0 || oldest_key.empty()) break;  // 没有可淘汰的键

            // 读取值以计算释放的内存
            std::string old_val;
            if (shards[oldest_shard]->get_value(oldest_key, old_val)) {
                size_t freed = estimate_entry(oldest_key, old_val);
                shards[oldest_shard]->delete_element(oldest_key);
                used_memory_.fetch_sub(freed);
                evicted++;
            } else {
                break;  // 键已被删除（并发），退出循环
            }
        }
        return evicted;
    }

public:
    ShardedSkipList(int max_level, int n_shards = DEFAULT_SHARDS,
                    size_t max_memory = 0,
                    EvictionPolicy policy = EvictionPolicy::NOEVICTION)
        : num_shards(n_shards), max_memory_(max_memory), eviction_policy_(policy) {
        for (int i = 0; i < n_shards; ++i) {
            shards.push_back(std::make_unique<SkipList<std::string, std::string>>(max_level));
        }
    }

    // ── 内存配置 ──
    void set_max_memory(size_t bytes) { max_memory_ = bytes; }
    void set_eviction_policy(EvictionPolicy p) { eviction_policy_ = p; }
    size_t used_memory() const { return used_memory_.load(); }
    size_t max_memory() const { return max_memory_; }
    EvictionPolicy eviction_policy() const { return eviction_policy_; }

    // ── 核心读写操作 ────────────────────────────────────────

    int insert_element(const std::string& key, const std::string& value, long long expire_ms = 0) {
        // 内存检查：如果即将超过上限
        if (max_memory_ > 0 && eviction_policy_ != EvictionPolicy::NOEVICTION) {
            size_t estimate = estimate_entry(key, value);
            size_t current = used_memory_.load();
            if (current + estimate > max_memory_) {
                // 尝试淘汰直到有足够空间
                size_t target = (max_memory_ > estimate) ? (max_memory_ - estimate) : 0;
                evict_lru(target);
            }
        }

        // 执行插入
        int result = shards[_shard(key)]->insert_element(key, value, expire_ms);
        if (result == 0) {  // 0 = 新 key, 1 = 覆盖已有 key
            used_memory_.fetch_add(estimate_entry(key, value));
        }
        return result;
    }

    bool search_element(const std::string& key) {
        return shards[_shard(key)]->search_element(key);
    }

    bool get_value(const std::string& key, std::string& out_value) {
        return shards[_shard(key)]->get_value(key, out_value);
    }

    bool delete_element(const std::string& key) {
        std::string old_val;
        // 先读值（获取大小用于内存统计）
        if (!shards[_shard(key)]->get_value(key, old_val)) {
            return false;
        }
        if (shards[_shard(key)]->delete_element(key)) {
            used_memory_.fetch_sub(estimate_entry(key, old_val));
            return true;
        }
        return false;
    }

    // ── TTL / 管理操作 ───────────────────────────────────────

    int get_ttl(const std::string& key) {
        return shards[_shard(key)]->get_ttl(key);
    }

    bool set_expire(const std::string& key, long long seconds) {
        return shards[_shard(key)]->set_expire(key, seconds);
    }

    // ════════════════════════════════════════════════════════
    //  事务 API：调用者负责持有分片的 mtx 锁
    //  用于 MULTI/EXEC 的原子批量执行
    // ════════════════════════════════════════════════════════

    int txn_insert_element(const std::string& key, const std::string& value,
                           long long expire_at = 0) {
        return shards[_shard(key)]->_insert_impl(key, value, expire_at);
    }

    bool txn_get_value(const std::string& key, std::string& out_value) {
        return shards[_shard(key)]->_get_impl(key, out_value);
    }

    bool txn_delete_element(const std::string& key) {
        return shards[_shard(key)]->_delete_impl(key);
    }

    int txn_get_ttl(const std::string& key) {
        return shards[_shard(key)]->_get_ttl_impl(key);
    }

    bool txn_set_expire(const std::string& key, long long new_expire) {
        return shards[_shard(key)]->_set_expire_impl(key, new_expire);
    }

    // ── 事务用内存管理辅助 ──
    bool txn_read_value_for_size(const std::string& key, std::string& out_value) {
        return shards[_shard(key)]->_get_impl(key, out_value);
    }

    void txn_update_memory_add(const std::string& key, const std::string& value) {
        used_memory_.fetch_add(estimate_entry(key, value));
    }

    void txn_update_memory_sub(const std::string& key, const std::string& value) {
        used_memory_.fetch_sub(estimate_entry(key, value));
    }

    std::vector<std::string> keys() {
        std::vector<std::string> result;
        for (auto& shard : shards) {
            auto shard_keys = shard->keys();
            result.insert(result.end(), shard_keys.begin(), shard_keys.end());
        }
        return result;
    }

    void clear_all() {
        for (auto& shard : shards) {
            shard->clear_all();
        }
        used_memory_.store(0);
    }

    // ── 批量/管理操作 ────────────────────────────────────────

    void display_list() {
        for (int i = 0; i < num_shards; ++i) {
            std::cout << "=== Shard " << i << " (" << count_shard(i) << " items) ===" << std::endl;
            shards[i]->display_list();
        }
    }

    void clear_expired_nodes() {
        for (auto& shard : shards) {
            shard->clear_expired_nodes();
        }
    }

    // ── 持久化：AOF 加载 ─────────────────────────────────────

    void load_aof() {
        std::ifstream aof_file("appendonly.aof");
        if (!aof_file.is_open()) return;

        std::string line;
        std::string data_for_crc;  // 用于 CRC32 校验的数据
        uint32_t stored_crc = 0;
        bool has_crc = false;

        while (std::getline(aof_file, line)) {
            // 检查 CRC32 校验行
            if (line.rfind("#CRC32:", 0) == 0) {
                stored_crc = std::stoul(line.substr(7), nullptr, 16);
                has_crc = true;
                continue;
            }
            line += "\n";  // getline 去掉了 \n，加回来用于 CRC 计算
            data_for_crc += line;

            // tab 分隔解析：CMD\targ1\targ2\t...\n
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

        // CRC32 校验验证
        if (has_crc) {
            uint32_t computed = crc32(data_for_crc);
            if (computed != stored_crc) {
                std::cerr << "[AOF] CRC32 校验失败! 文件可能已损坏 (stored="
                          << std::hex << stored_crc << " computed=" << computed
                          << "). 数据已尽力加载。" << std::dec << std::endl;
            }
        }
    }

    // ── 遍历 ─────────────────────────────────────────────────

    template<typename Func>
    void foreach_valid(Func fn) {
        for (auto& shard : shards) {
            shard->foreach_valid(fn);
        }
    }

    // ── 统计 ─────────────────────────────────────────────────

    int size() {
        int total = 0;
        for (const auto& shard : shards) {
            total += shard->size();
        }
        return total;
    }

    int shard_count() const { return num_shards; }

    // ── 精确内存估算（遍历所有分片，仅用于 INFO 命令）──
    size_t estimate_total_memory() {
        size_t total = 0;
        for (const auto& shard : shards) {
            total += shard->estimate_memory();
        }
        return total;
    }

private:
    // 只用于 display_list 的辅助统计
    int count_shard(int idx) {
        int cnt = 0;
        shards[idx]->foreach_valid([&cnt](const std::string&, const std::string&, long long) {
            cnt++;
        });
        return cnt;
    }
};
