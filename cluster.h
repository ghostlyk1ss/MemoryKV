// ============================================================
// cluster.h — Redis Cluster 分片支持
//
// 16384 个 hash slot，CRC16 路由，MOVED 重定向
//
// 命令:
//   CLUSTER MYID                      — 返回本节点 ID
//   CLUSTER INFO                      — 集群状态
//   CLUSTER NODES                     — 节点列表
//   CLUSTER KEYSLOT key               — 计算 key 所属 slot
//   CLUSTER ADDSLOTS slot [slot ...]  — 分配 slot（支持范围: start-end）
//   CLUSTER MEET host port            — 加入集群
//   CLUSTER SLOTS                     — slot 分布
// ============================================================
#pragma once
#include <iostream>
#include <string>
#include <vector>
#include <array>
#include <mutex>
#include <sstream>
#include <random>
#include <cstdint>

// ════════════════════════════════════════════════════════════
//  CRC16 (XMODEM) — Redis Cluster 使用的哈希函数
// ════════════════════════════════════════════════════════════
inline uint16_t crc16(const std::string& data) {
    static const uint16_t table[256] = {
        0x0000,0x1021,0x2042,0x3063,0x4084,0x50A5,0x60C6,0x70E7,
        0x8108,0x9129,0xA14A,0xB16B,0xC18C,0xD1AD,0xE1CE,0xF1EF,
        0x1231,0x0210,0x3273,0x2252,0x52B5,0x4294,0x72F7,0x62D6,
        0x9339,0x8318,0xB37B,0xA35A,0xD3BD,0xC39C,0xF3FF,0xE3DE,
        0x2462,0x3443,0x0420,0x1401,0x64E6,0x74C7,0x44A4,0x5485,
        0xA56A,0xB54B,0x8528,0x9509,0xE5EE,0xF5CF,0xC5AC,0xD58D,
        0x3653,0x2672,0x1611,0x0630,0x76D7,0x66F6,0x5695,0x46B4,
        0xB75B,0xA77A,0x9719,0x8738,0xF7DF,0xE7FE,0xD79D,0xC7BC,
        0x48C4,0x58E5,0x6886,0x78A7,0x0840,0x1861,0x2802,0x3823,
        0xC9CC,0xD9ED,0xE98E,0xF9AF,0x8948,0x9969,0xA90A,0xB92B,
        0x5AF5,0x4AD4,0x7AB7,0x6A96,0x1A71,0x0A50,0x3A33,0x2A12,
        0xDBFD,0xCBDC,0xFBBF,0xEB9E,0x9B79,0x8B58,0xBB3B,0xAB1A,
        0x6CA6,0x7C87,0x4CE4,0x5CC5,0x2C22,0x3C03,0x0C60,0x1C41,
        0xEDAE,0xFD8F,0xCDEC,0xDDCD,0xAD2A,0xBD0B,0x8D68,0x9D49,
        0x7E97,0x6EB6,0x5ED5,0x4EF4,0x3E13,0x2E32,0x1E51,0x0E70,
        0xFF9F,0xEFBE,0xDFDD,0xCFFC,0xBF1B,0xAF3A,0x9F59,0x8F78,
        0x9188,0x81A9,0xB1CA,0xA1EB,0xD10C,0xC12D,0xF14E,0xE16F,
        0x1080,0x00A1,0x30C2,0x20E3,0x5004,0x4025,0x7046,0x6067,
        0x83B9,0x9398,0xA3FB,0xB3DA,0xC33D,0xD31C,0xE37F,0xF35E,
        0x02B1,0x1290,0x22F3,0x32D2,0x4235,0x5214,0x6277,0x7256,
        0xB5EA,0xA5CB,0x95A8,0x8589,0xF56E,0xE54F,0xD52C,0xC50D,
        0x34E2,0x24C3,0x14A0,0x0481,0x7466,0x6447,0x5424,0x4405,
        0xA7DB,0xB7FA,0x8799,0x97B8,0xE75F,0xF77E,0xC71D,0xD73C,
        0x26D3,0x36F2,0x0691,0x16B0,0x6657,0x7676,0x4615,0x5634,
        0xD94C,0xC96D,0xF90E,0xE92F,0x99C8,0x89E9,0xB98A,0xA9AB,
        0x5844,0x4865,0x7806,0x6827,0x18C0,0x08E1,0x3882,0x28A3,
        0xCB7D,0xDB5C,0xEB3F,0xFB1E,0x8BF9,0x9BD8,0xABBB,0xBB9A,
        0x4A75,0x5A54,0x6A37,0x7A16,0x0AF1,0x1AD0,0x2AB3,0x3A92,
        0xFD2E,0xED0F,0xDD6C,0xCD4D,0xBDAA,0xAD8B,0x9DE8,0x8DC9,
        0x7C26,0x6C07,0x5C64,0x4C45,0x3CA2,0x2C83,0x1CE0,0x0CC1,
        0xEF1F,0xFF3E,0xCF5D,0xDF7C,0xAF9B,0xBFBA,0x8FD9,0x9FF8,
        0x6E17,0x7E36,0x4E55,0x5E74,0x2E93,0x3EB2,0x0ED1,0x1EF0
    };
    uint16_t crc = 0;
    for (unsigned char c : data) {
        crc = (crc << 8) ^ table[((crc >> 8) ^ c) & 0xFF];
    }
    return crc;
}

// ════════════════════════════════════════════════════════════
//  提取 hash tag（{...} 中的部分）
//  例: "user:{123}:name" → "123"
// ============================================================
inline std::string extract_hash_tag(const std::string& key) {
    size_t start = key.find('{');
    if (start == std::string::npos) return key;
    size_t end = key.find('}', start + 1);
    if (end == std::string::npos) return key;
    if (end == start + 1) return key;  // empty {}
    return key.substr(start + 1, end - start - 1);
}

// ════════════════════════════════════════════════════════════
//  ClusterState — 集群状态管理
// ════════════════════════════════════════════════════════════
class ClusterState {
public:
    static constexpr int SLOT_COUNT = 16384;

    struct Node {
        std::string id;          // 40-char hex
        std::string host;
        int port = 0;
        bool is_myself = false;
    };

private:
    std::string my_id_;
    int my_port_ = 0;
    bool cluster_enabled_ = false;

    // slot → node_id 映射 (-1 = 未分配)
    std::array<int, SLOT_COUNT> slot_owners_{};
    
    // 所有已知节点
    std::vector<Node> nodes_;
    int my_index_ = -1;

    mutable std::mutex mtx_;

    // 生成 40-char hex ID
    static std::string generate_id() {
        static const char hex[] = "0123456789abcdef";
        std::string id(40, '0');
        std::random_device rd;
        std::mt19937 gen(rd());
        std::uniform_int_distribution<> dis(0, 15);
        for (int i = 0; i < 40; ++i) id[i] = hex[dis(gen)];
        return id;
    }

    int find_node(const std::string& id) const {
        for (size_t i = 0; i < nodes_.size(); ++i) {
            if (nodes_[i].id == id) return (int)i;
        }
        return -1;
    }

public:
    ClusterState() {
        my_id_ = generate_id();
        std::fill(slot_owners_.begin(), slot_owners_.end(), -1);
    }

    // ── 初始化 ──
    void enable(int port) {
        cluster_enabled_ = true;
        my_port_ = port;
        Node self;
        self.id = my_id_;
        self.host = "127.0.0.1";
        self.port = port;
        self.is_myself = true;
        nodes_.push_back(self);
        my_index_ = 0;
    }

    bool is_enabled() const { return cluster_enabled_; }
    const std::string& my_id() const { return my_id_; }
    int my_port() const { return my_port_; }

    // ── Key → Slot 路由 ──
    int key_slot(const std::string& key) const {
        std::string tag = extract_hash_tag(key);
        return crc16(tag) % SLOT_COUNT;
    }

    // ── Slot → 节点查询 ──
    // 返回该 slot 所属节点的 "host:port"，空串表示未分配或本节点
    std::string slot_target(int slot) const {
        std::lock_guard<std::mutex> lock(mtx_);
        if (slot < 0 || slot >= SLOT_COUNT) return "";
        int owner = slot_owners_[slot];
        if (owner < 0 || owner == my_index_) return "";
        return nodes_[owner].host + ":" + std::to_string(nodes_[owner].port);
    }

    bool slot_is_mine(int slot) const {
        std::lock_guard<std::mutex> lock(mtx_);
        return slot >= 0 && slot < SLOT_COUNT && slot_owners_[slot] == my_index_;
    }

    // ── CLUSTER 命令 ──

    // ADDSLOTS start end — 分配连续 slot 范围
    std::string add_slots(int start, int end = -1) {
        if (end < 0) end = start;
        std::lock_guard<std::mutex> lock(mtx_);
        for (int s = start; s <= end; ++s) {
            if (s >= SLOT_COUNT) return "-ERR Invalid slot range\r\n";
            if (slot_owners_[s] != -1) {
                return "-ERR Slot " + std::to_string(s) + " is already busy\r\n";
            }
        }
        for (int s = start; s <= end; ++s) {
            slot_owners_[s] = my_index_;
        }
        return "+OK\r\n";
    }

    // ADDSLOTS 批量（Redis 风格：CLUSTER ADDSLOTS 0 1 2 ...）
    std::string add_slots_bulk(const std::vector<int>& slots) {
        for (int s : slots) {
            auto r = add_slots(s);
            if (r[0] == '-') return r;
        }
        return "+OK\r\n";
    }

    // MEET host port — 加入已知节点
    std::string meet(const std::string& host, int port) {
        std::lock_guard<std::mutex> lock(mtx_);
        for (const auto& n : nodes_) {
            if (n.host == host && n.port == port) return "+OK\r\n";
        }
        Node node;
        node.id = generate_id();
        node.host = host;
        node.port = port;
        nodes_.push_back(node);
        return "+OK\r\n";
    }

    // NODES — 输出所有已知节点
    std::string cluster_nodes() const {
        std::lock_guard<std::mutex> lock(mtx_);
        std::ostringstream ss;
        for (const auto& n : nodes_) {
            ss << n.id << " " << n.host << ":" << n.port << " ";
            ss << (n.is_myself ? "myself,master" : "master") << " - 0 ";
            
            // 列出该节点的 slot
            bool first = true;
            for (int s = 0; s < SLOT_COUNT; ++s) {
                int idx = find_node(n.id);
                if (idx >= 0 && slot_owners_[s] == idx) {
                    if (!first) ss << " ";
                    first = false;
                    // 输出连续范围: start-end
                    int range_end = s;
                    while (range_end + 1 < SLOT_COUNT && slot_owners_[range_end + 1] == idx) {
                        range_end++;
                    }
                    if (s == range_end) ss << s;
                    else ss << s << "-" << range_end;
                    s = range_end;
                }
            }
            ss << "\n";
        }
        return ss.str();
    }

    // INFO — 集群状态摘要
    std::string cluster_info() const {
        std::lock_guard<std::mutex> lock(mtx_);
        std::ostringstream ss;
        ss << "cluster_state:ok\r\n";
        ss << "cluster_slots_assigned:";
        int assigned = 0;
        for (int s = 0; s < SLOT_COUNT; ++s) {
            if (slot_owners_[s] >= 0) assigned++;
        }
        ss << assigned << "\r\n";
        ss << "cluster_slots_ok:" << assigned << "\r\n";
        ss << "cluster_slots_pfail:0\r\n";
        ss << "cluster_slots_fail:0\r\n";
        ss << "cluster_known_nodes:" << nodes_.size() << "\r\n";
        ss << "cluster_size:" << nodes_.size() << "\r\n";
        ss << "cluster_my_epoch:0\r\n";
        return ss.str();
    }

    // SLOTS — slot 分布（用于 redis-cli CLUSTER SLOTS）
    std::string cluster_slots() const {
        std::lock_guard<std::mutex> lock(mtx_);
        std::ostringstream ss;
        for (int s = 0; s < SLOT_COUNT; ) {
            int owner = slot_owners_[s];
            if (owner < 0) { s++; continue; }
            int end = s;
            while (end + 1 < SLOT_COUNT && slot_owners_[end + 1] == owner) end++;
            
            // 输出: start end [host port id]
            ss << s << " " << end << " "
               << nodes_[owner].host << " " << nodes_[owner].port << " "
               << nodes_[owner].id << "\n";
            s = end + 1;
        }
        return ss.str();
    }

    // ── MOVED 重定向响应 ──
    std::string moved_redirect(int slot) const {
        std::string target = slot_target(slot);
        if (target.empty()) {
            // slot 未分配 → CLUSTERDOWN
            return "-CLUSTERDOWN The cluster is down. Slot " + std::to_string(slot) + " not served.\r\n";
        }
        return "-MOVED " + std::to_string(slot) + " " + target + "\r\n";
    }

    // ── 节点计数 ──
    int node_count() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return (int)nodes_.size();
    }
};
