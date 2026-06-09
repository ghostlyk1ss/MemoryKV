// ============================================================
// pubsub.h — 发布/订阅消息系统
//
// 支持:
//   SUBSCRIBE channel [...]    — 订阅频道
//   UNSUBSCRIBE [channel ...]  — 退订（无参数=退订所有）
//   PUBLISH channel message    — 发布消息
//   PSUBSCRIBE pattern [...]   — 模式订阅（glob 匹配）
//   PUNSUBSCRIBE [pattern ...] — 退订模式
//
// 连接进入 pub/sub 模式后，只能使用上述命令 + PING + QUIT
// ============================================================
#pragma once
#include <iostream>
#include <string>
#include <vector>
#include <unordered_map>
#include <unordered_set>
#include <mutex>
#include <algorithm>

// ── Glob 模式匹配（支持 *, ?, [abc], [a-z]） ──
inline bool glob_match(const std::string& str, const std::string& pattern,
                       size_t si = 0, size_t pi = 0) {
    while (pi < pattern.size()) {
        char pc = pattern[pi];
        if (pc == '*') {
            while (pi < pattern.size() && pattern[pi] == '*') pi++;
            if (pi == pattern.size()) return true;
            for (size_t i = si; i <= str.size(); ++i) {
                if (glob_match(str, pattern, i, pi)) return true;
            }
            return false;
        }
        if (pc == '?') {
            if (si >= str.size()) return false;
            si++; pi++; continue;
        }
        if (pc == '[') {
            if (si >= str.size()) return false;
            pi++;
            bool negate = false;
            if (pi < pattern.size() && pattern[pi] == '^') { negate = true; pi++; }
            if (pi < pattern.size() && pattern[pi] == ']') { pi++; }
            bool matched = false;
            while (pi < pattern.size() && pattern[pi] != ']') {
                char range_start = pattern[pi++];
                char range_end = range_start;
                if (pi < pattern.size() && pattern[pi] == '-' && pi + 1 < pattern.size() && pattern[pi + 1] != ']') {
                    pi++; range_end = pattern[pi++];
                }
                if (str[si] >= range_start && str[si] <= range_end) {
                    matched = true;
                    while (pi < pattern.size() && pattern[pi] != ']') {
                        if (pattern[pi] == '-' && pi + 1 < pattern.size() && pattern[pi + 1] != ']') pi += 2;
                        else pi++;
                    }
                    break;
                }
            }
            if (pi < pattern.size() && pattern[pi] == ']') pi++;
            if (negate ? matched : !matched) return false;
            si++; continue;
        }
        if (pc == '\\' && pi + 1 < pattern.size()) {
            pi++; pc = pattern[pi];
        }
        if (si >= str.size() || str[si] != pc) return false;
        si++; pi++;
    }
    return si == str.size();
}

class PubSubManager {
public:
    // ── 订阅频道 ──
    // 返回该频道当前订阅者数量
    int subscribe(const std::string& channel, int client_fd) {
        std::lock_guard<std::mutex> lock(mtx_);
        auto& subs = channels_[channel];
        if (std::find(subs.begin(), subs.end(), client_fd) == subs.end()) {
            subs.push_back(client_fd);
        }
        return (int)subs.size();
    }

    // ── 退订频道 ──
    // 返回该频道剩余订阅者数量（0 表示已清除）
    int unsubscribe(const std::string& channel, int client_fd) {
        std::lock_guard<std::mutex> lock(mtx_);
        auto it = channels_.find(channel);
        if (it == channels_.end()) return 0;
        auto& subs = it->second;
        subs.erase(std::remove(subs.begin(), subs.end(), client_fd), subs.end());
        if (subs.empty()) {
            channels_.erase(it);
            return 0;
        }
        return (int)subs.size();
    }

    // ── 退订所有频道 ──
    void unsubscribe_all(int client_fd) {
        std::lock_guard<std::mutex> lock(mtx_);
        for (auto it = channels_.begin(); it != channels_.end(); ) {
            auto& subs = it->second;
            subs.erase(std::remove(subs.begin(), subs.end(), client_fd), subs.end());
            if (subs.empty()) {
                it = channels_.erase(it);
            } else {
                ++it;
            }
        }
        // 同时清理模式订阅
        patterns_.erase(
            std::remove_if(patterns_.begin(), patterns_.end(),
                          [client_fd](const auto& p) { return p.second == client_fd; }),
            patterns_.end());
    }

    // ── 模式订阅 ──
    void psubscribe(const std::string& pattern, int client_fd) {
        std::lock_guard<std::mutex> lock(mtx_);
        patterns_.push_back({pattern, client_fd});
    }

    // ── 退订模式 ──
    void punsubscribe(const std::string& pattern, int client_fd) {
        std::lock_guard<std::mutex> lock(mtx_);
        patterns_.erase(
            std::remove_if(patterns_.begin(), patterns_.end(),
                          [&](const auto& p) { 
                              return p.first == pattern && p.second == client_fd; 
                          }),
            patterns_.end());
    }

    // ── 获取客户端的频道列表 ──
    std::vector<std::string> client_channels(int client_fd) {
        std::lock_guard<std::mutex> lock(mtx_);
        std::vector<std::string> result;
        for (const auto& [ch, subs] : channels_) {
            if (std::find(subs.begin(), subs.end(), client_fd) != subs.end()) {
                result.push_back(ch);
            }
        }
        return result;
    }

    // ── 发布消息 ──
    // 返回收到消息的订阅者数量
    // send_fn: 发送 RESP 消息到指定 fd
    int publish(const std::string& channel, const std::string& message,
                std::function<bool(int, const std::string&)> send_fn) {
        int delivered = 0;
        std::lock_guard<std::mutex> lock(mtx_);

        // 1. 精确频道匹配
        auto it = channels_.find(channel);
        if (it != channels_.end()) {
            std::string resp = build_message_resp("message", channel, message);
            for (int fd : it->second) {
                if (send_fn(fd, resp)) delivered++;
            }
        }

        // 2. 模式匹配
        for (const auto& [pattern, fd] : patterns_) {
            if (glob_match(channel, pattern)) {
                std::string resp = build_message_resp("pmessage", pattern, channel, message);
                if (send_fn(fd, resp)) delivered++;
            }
        }

        return delivered;
    }

private:
    // channel → subscriber fds
    std::unordered_map<std::string, std::vector<int>> channels_;
    // pattern → subscriber fd (一个 pattern 可以被多个 fd 订阅)
    std::vector<std::pair<std::string, int>> patterns_;
    std::mutex mtx_;

    // 构建 RESP 消息格式: *3\r\n$<type_len>\r\n<type>\r\n$<ch_len>\r\n<ch>\r\n$<msg_len>\r\n<msg>\r\n
    static std::string build_message_resp(const std::string& type,
                                           const std::string& channel,
                                           const std::string& message) {
        std::string resp = "*3\r\n";
        resp += "$" + std::to_string(type.size()) + "\r\n" + type + "\r\n";
        resp += "$" + std::to_string(channel.size()) + "\r\n" + channel + "\r\n";
        resp += "$" + std::to_string(message.size()) + "\r\n" + message + "\r\n";
        return resp;
    }

    // pmessage 格式: *4\r\n... + pattern
    static std::string build_message_resp(const std::string& type,
                                           const std::string& pattern,
                                           const std::string& channel,
                                           const std::string& message) {
        std::string resp = "*4\r\n";
        resp += "$" + std::to_string(type.size()) + "\r\n" + type + "\r\n";
        resp += "$" + std::to_string(pattern.size()) + "\r\n" + pattern + "\r\n";
        resp += "$" + std::to_string(channel.size()) + "\r\n" + channel + "\r\n";
        resp += "$" + std::to_string(message.size()) + "\r\n" + message + "\r\n";
        return resp;
    }
};
