#pragma once
#include "skiplist.h"
#include <vector>
#include <memory>
#include <sstream>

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
class ShardedSkipList {
public:
    static constexpr int DEFAULT_SHARDS = 128;

private:
    const int num_shards;
    std::vector<std::unique_ptr<SkipList<std::string, std::string>>> shards;

    // 计算 key 所属的分片索引
    inline int _shard(const std::string& key) const {
        return std::hash<std::string>{}(key) % num_shards;
    }

public:
    ShardedSkipList(int max_level, int n_shards = DEFAULT_SHARDS)
        : num_shards(n_shards) {
        for (int i = 0; i < n_shards; ++i) {
            shards.push_back(std::make_unique<SkipList<std::string, std::string>>(max_level));
        }
    }

    // ── 核心读写操作 ────────────────────────────────────────

    int insert_element(const std::string& key, const std::string& value, long long expire_ms = 0) {
        return shards[_shard(key)]->insert_element(key, value, expire_ms);
    }

    bool search_element(const std::string& key) {
        return shards[_shard(key)]->search_element(key);
    }

    bool get_value(const std::string& key, std::string& out_value) {
        return shards[_shard(key)]->get_value(key, out_value);
    }

    bool delete_element(const std::string& key) {
        return shards[_shard(key)]->delete_element(key);
    }

    // ── TTL / 管理操作 ───────────────────────────────────────

    int get_ttl(const std::string& key) {
        return shards[_shard(key)]->get_ttl(key);
    }

    bool set_expire(const std::string& key, long long seconds) {
        return shards[_shard(key)]->set_expire(key, seconds);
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
    // 统一读文件，按 hash 路由到对应分片（避免每个分片独立读文件导致数据错乱）

    void load_aof() {
        std::ifstream aof_file("appendonly.aof");
        if (!aof_file.is_open()) return;

        std::string line;
        while (std::getline(aof_file, line)) {
            std::stringstream ss(line);
            std::string cmd, key, value, ex_tag;
            long long sec;
            ss >> cmd >> key >> value;
            if (cmd == "SET") {
                if (ss >> ex_tag >> sec && (ex_tag == "EX" || ex_tag == "ex")) {
                    insert_element(key, value, sec * 1000);
                } else {
                    insert_element(key, value, 0);
                }
            } else if (cmd == "DEL") {
                delete_element(key);
            } else if (cmd == "EXPIRE" && ss >> sec) {
                set_expire(key, sec);
            } else if (cmd == "FLUSHDB") {
                clear_all();
            }
        }
        aof_file.close();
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
