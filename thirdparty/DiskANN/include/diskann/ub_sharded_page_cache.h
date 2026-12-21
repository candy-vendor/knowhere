// ub_sharded_page_cache.h —— P3-C 64 桶分片共享 LRU 页缓存（带 pin/unpin 淘汰保护）
#pragma once
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <list>
#include <mutex>
#include <unordered_map>
namespace diskann {
namespace ubpq {
class ShardedPageCache {
  public:
    static constexpr size_t kShards = 64;     // 必须为 2 的幂
    static constexpr size_t kMaxProbe = 64;   // 淘汰时最多扫描 LRU 头部多少个节点
    struct PageEntry {
        uint64_t page_id = 0;
        uint8_t* data = nullptr;
        std::atomic<int32_t> pin_cnt{0};      // >0 时禁止被 LRU 驱逐
        std::list<PageEntry*>::iterator lru_it;
    };
    ShardedPageCache() = default;
    ~ShardedPageCache() {
        if (enabled_) {
            uint64_t hits = 0, misses = 0, inserts = 0, evicts = 0, skips = 0;
            size_t resident = 0;
            for (size_t i = 0; i < kShards; ++i) {
                std::lock_guard<std::mutex> lk(shards_[i].mtx);
                hits += shards_[i].hits;
                misses += shards_[i].misses;
                inserts += shards_[i].inserts;
                evicts += shards_[i].evicts;
                skips += shards_[i].skips;
                resident += shards_[i].map.size();
            }
            uint64_t total = hits + misses;
            if (total > 0) {
                fprintf(stderr,
                        "[ub-page-cache] stats: hits=%llu misses=%llu (hit_rate=%.1f%%) "
                        "inserts=%llu evicts=%llu skips=%llu resident=%zu pages (%.1f MiB)\n",
                        (unsigned long long)hits, (unsigned long long)misses,
                        100.0 * (double)hits / (double)total,
                        (unsigned long long)inserts, (unsigned long long)evicts,
                        (unsigned long long)skips, resident,
                        (double)(resident * page_size_) / 1048576.0);
            }
        }
        clear_all();
    }
    ShardedPageCache(const ShardedPageCache&) = delete;
    ShardedPageCache& operator=(const ShardedPageCache&) = delete;
    void init(size_t total_bytes, size_t page_size) {
        clear_all();
        if (total_bytes < page_size || page_size == 0) {
            enabled_ = false;
            return;
        }
        page_size_ = page_size;
        size_t total_pages = total_bytes / page_size;
        size_t base_cap = total_pages / kShards;
        size_t rem = total_pages % kShards;
        for (size_t i = 0; i < kShards; ++i) {
            std::lock_guard<std::mutex> lk(shards_[i].mtx);
            shards_[i].cap = base_cap + (i < rem ? 1 : 0);
            if (shards_[i].cap > 0) {
                shards_[i].map.reserve(shards_[i].cap * 2);
            }
        }
        enabled_ = (total_pages > 0);
        if (enabled_) {
            fprintf(stderr,
                    "[ub-page-cache] enabled: budget=%.2f MiB page_size=%zu total_pages=%zu shards=%zu\n",
                    (double)total_bytes / 1048576.0, page_size_, total_pages, kShards);
        }
    }
    bool enabled() const { return enabled_; }
    // 查询命中：加 pin 并移到 LRU 尾部，返回缓存页指针；未命中返回 nullptr
    uint8_t* get_and_pin(uint64_t page_id, PageEntry** out_entry) {
        if (!enabled_) return nullptr;
        Shard& s = shards_[page_id & (kShards - 1)];
        std::lock_guard<std::mutex> lk(s.mtx);
        auto it = s.map.find(page_id);
        if (it == s.map.end()) {
            s.misses++;
            return nullptr;
        }
        PageEntry* e = it->second;
        e->pin_cnt.fetch_add(1, std::memory_order_relaxed);
        s.lru.splice(s.lru.end(), s.lru, e->lru_it);
        s.hits++;
        *out_entry = e;
        return e->data;
    }
    // 读完后回填缓存（无需保持 pin，供 read_pq_vectors_done 调用）
    bool insert(uint64_t page_id, const uint8_t* src_data) {
        if (!enabled_ || src_data == nullptr) return false;
        Shard& s = shards_[page_id & (kShards - 1)];
        std::lock_guard<std::mutex> lk(s.mtx);        if (s.cap == 0) return false;
        auto it = s.map.find(page_id);
        if (it != s.map.end()) {
            // 并发线程已提前写入同页，刷新 LRU 即可
            s.lru.splice(s.lru.end(), s.lru, it->second->lru_it);
            return true;
        }
        PageEntry* e = acquire_entry_locked(s);
        if (e == nullptr) {
            s.skips++;
            return false;
        }
        std::memcpy(e->data, src_data, page_size_);
        e->page_id = page_id;        e->pin_cnt.store(0, std::memory_order_relaxed);
        s.lru.push_back(e);
        e->lru_it = std::prev(s.lru.end());
        s.map[page_id] = e;
        s.inserts++;
        return true;
    }
    // 回填并保持 pin=1（为 P4 在算距离前直接共享缓存页预留）
    uint8_t* insert_and_pin(uint64_t page_id, const uint8_t* src_data, PageEntry** out_entry) {
        if (!enabled_ || src_data == nullptr) return nullptr;
        Shard& s = shards_[page_id & (kShards - 1)];
        std::lock_guard<std::mutex> lk(s.mtx);
        if (s.cap == 0) return nullptr;
        auto it = s.map.find(page_id);
        if (it != s.map.end()) {
            PageEntry* e = it->second;
            e->pin_cnt.fetch_add(1, std::memory_order_relaxed);
            s.lru.splice(s.lru.end(), s.lru, e->lru_it);
            *out_entry = e;
            return e->data;
        }
        PageEntry* e = acquire_entry_locked(s);
        if (e == nullptr) {
            s.skips++;            return nullptr;
        }
        std::memcpy(e->data, src_data, page_size_);
        e->page_id = page_id;
        e->pin_cnt.store(1, std::memory_order_relaxed);
        s.lru.push_back(e);
        e->lru_it = std::prev(s.lru.end());
        s.map[page_id] = e;
        s.inserts++;
        *out_entry = e;
        return e->data;
    }
    // 无锁释放引用计数（与淘汰时的 acquire 负载同步，保证读完后才允许覆写）
    static void unpin(PageEntry* e) {
        if (e != nullptr) {
            e->pin_cnt.fetch_sub(1, std::memory_order_release);
        }
    }
  private:
    struct alignas(64) Shard {
        std::mutex mtx;
        size_t cap = 0;
        std::list<PageEntry*> lru;
        std::unordered_map<uint64_t, PageEntry*> map;
        uint64_t hits = 0;
        uint64_t misses = 0;
        uint64_t inserts = 0;
        uint64_t evicts = 0;
        uint64_t skips = 0;
    };
    PageEntry* acquire_entry_locked(Shard& s) {
        if (s.map.size() < s.cap) {
            void* buf = nullptr;
            if (posix_memalign(&buf, 4096, page_size_) != 0 || buf == nullptr) {
                return nullptr;
            }
            auto* e = new PageEntry();
            e->data = static_cast<uint8_t*>(buf);
            return e;
        }
        size_t probed = 0;
        for (auto it = s.lru.begin(); it != s.lru.end() && probed < kMaxProbe; ++it, ++probed) {
            PageEntry* e = *it;
            if (e->pin_cnt.load(std::memory_order_acquire) == 0) {
                s.map.erase(e->page_id);
                s.lru.erase(it);
                s.evicts++;
                return e;  // 复用旧 PageEntry 和对齐内存，零堆分配
            }
        }
        return nullptr;  // 桶头部均处于 pin 状态，跳过本次入缓存防阻塞
    }
    void clear_all() {
        for (size_t i = 0; i < kShards; ++i) {
            std::lock_guard<std::mutex> lk(shards_[i].mtx);
            for (PageEntry* e : shards_[i].lru) {
                if (e->data) std::free(e->data);
                delete e;
            }
            shards_[i].lru.clear();
            shards_[i].map.clear();
            shards_[i].cap = 0;
            shards_[i].hits = 0;
            shards_[i].misses = 0;
            shards_[i].inserts = 0;
            shards_[i].evicts = 0;
            shards_[i].skips = 0;
        }
        enabled_ = false;
    }
    Shard shards_[kShards];
    size_t page_size_ = 4096;
    bool enabled_ = false;};
}  // namespace ubpq
}  // namespace diskann