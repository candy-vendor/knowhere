// ub_pq_remote.h —— PQ 码文件分片：把落在对方区间的扇区通过 UB 取回
//
// 环境变量（不设 = 关闭）：
//   KNOWHERE_UB_PQ_SHM / _BEGIN_OFFSET / _END_OFFSET / _SIZE_MB

#pragma once

#include <dlfcn.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <thread>
#include <tuple>
#include <map>
#include <vector>

namespace diskann {
namespace ubpq {

struct alignas(4096) Slot {
    alignas(64) std::atomic<uint64_t> req_seq;
    alignas(64) std::atomic<uint64_t> done_seq;
    uint64_t offset;
    uint64_t len;
    uint64_t status;
    uint64_t reserved;
    alignas(64) std::atomic<uint32_t> busy;
    uint32_t pad[15];
    alignas(4096) uint8_t data[4096];
};

struct alignas(4096) Hdr {
    alignas(64) std::atomic<uint64_t> ready;
    uint64_t file_sectors;
    uint32_t num_slots;
    uint32_t magic;
};

static const uint32_t kMagic = 0x5542494F;  // "UBIO"

class Remote {
  public:
    static Remote* get() {
        static Remote inst;
        return inst.ok_ ? &inst : nullptr;
    }

    bool is_local(uint64_t offset, uint64_t len) const {
        return offset >= begin_ && (offset + len) <= end_;
    }

    int fetch(const std::vector<std::tuple<uint64_t, uint32_t, uint8_t*>>& reqs) {
        // cover-dedup：按起始偏移分组，每组只读一次（取组内最大长度），再分发给各目标
        struct Dst { uint8_t* p; uint32_t len; };
        std::map<uint64_t, std::pair<uint32_t, std::vector<Dst>>> groups;
        for (const auto& r : reqs) {
            uint64_t off = std::get<0>(r);
            uint32_t len = std::get<1>(r);
            uint8_t* dst = std::get<2>(r);
            uint32_t done = 0;
            while (done < len) {
                uint32_t n = std::min<uint32_t>(4096, len - done);
                auto& g = groups[off + done];
                if (n > g.first) g.first = n;
                g.second.push_back({dst + done, n});
                done += n;
            }
        }

        constexpr size_t kRound = 128;
        std::vector<Chunk> batch;
        batch.reserve(kRound);
        for (auto& kv : groups) {
            Chunk c;
            c.off = kv.first;
            c.len = kv.second.first;
            for (auto& d : kv.second.second) c.dsts.push_back({d.p, d.len});
            batch.push_back(std::move(c));
            if (batch.size() == kRound) {
                if (do_round(batch) != 0) return -1;
                batch.clear();
            }
        }
        if (!batch.empty() && do_round(batch) != 0) return -1;
        return 0;
    }

  private:
    struct DstPtr { uint8_t* p; uint32_t len; };
    struct Chunk {
        uint64_t off;
        uint32_t len;
        std::vector<DstPtr> dsts;
    };
    struct Pending { Slot* slot; uint64_t seq; uint32_t len; };

    int do_round(const std::vector<Chunk>& chunks) {
        std::vector<Pending> pending;
        pending.reserve(chunks.size());

        struct Guard {
            std::vector<Pending>& p;
            size_t released = 0;
            ~Guard() {
                for (size_t i = released; i < p.size(); ++i)
                    p[i].slot->busy.store(0, std::memory_order_release);
            }
        } guard{pending};

        for (size_t i = 0; i < chunks.size(); ++i) {
            const Chunk& c = chunks[i];
            Slot* s = claim();
            if (s == nullptr) {
                fprintf(stderr, "[ub-pq] claim slot timeout (nslots=%u)\n", nslots_);
                return -1;
            }
            s->offset = c.off;
            s->len = c.len;
            uint64_t sq = ++seq_;
            s->req_seq.store(sq, std::memory_order_release);
            pending.push_back({s, sq, c.len});
        }

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        for (size_t i = 0; i < pending.size(); ++i) {
            Pending& p = pending[i];
            while (p.slot->done_seq.load(std::memory_order_acquire) != p.seq) {
                if (std::chrono::steady_clock::now() > deadline) {
                    fprintf(stderr, "[ub-pq] timeout seq=%llu off=%llu\n",
                            (unsigned long long)p.seq,
                            (unsigned long long)p.slot->offset);
                    return -1;
                }
                std::this_thread::yield();
            }
            if (p.slot->status != 0) {
                fprintf(stderr, "[ub-pq] server read failed: off=%llu status=%llu\n",
                        (unsigned long long)p.slot->offset,
                        (unsigned long long)p.slot->status);
                return -1;
            }
            for (auto& d : chunks[i].dsts) {
                memcpy(d.p, p.slot->data, d.len);
            }
            p.slot->busy.store(0, std::memory_order_release);
            guard.released++;
        }
        return 0;
    }

    Slot* slot_at(uint32_t i) const {
        return reinterpret_cast<Slot*>(reinterpret_cast<char*>(hdr_) + 4096) + i;
    }

    Slot* claim() {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        for (;;) {
            uint32_t i = next_.fetch_add(1, std::memory_order_relaxed) % nslots_;
            Slot* s = slot_at(i);
            uint32_t expected = 0;
            if (!s->busy.compare_exchange_strong(expected, 1, std::memory_order_acq_rel)) {
                if (std::chrono::steady_clock::now() > deadline) return nullptr;
                continue;
            }
            if (s->req_seq.load(std::memory_order_acquire) !=
                s->done_seq.load(std::memory_order_acquire)) {
                s->busy.store(0, std::memory_order_release);
                if (std::chrono::steady_clock::now() > deadline) return nullptr;
                std::this_thread::yield();
                continue;
            }
            return s;
        }
    }

    void init() {
        const char* shm = getenv("KNOWHERE_UB_PQ_SHM");
        const char* b = getenv("KNOWHERE_UB_PQ_BEGIN_OFFSET");
        const char* e = getenv("KNOWHERE_UB_PQ_END_OFFSET");
        if (shm == nullptr || b == nullptr || e == nullptr) return;

        const char* sz = getenv("KNOWHERE_UB_PQ_SIZE_MB");
        size_t size = static_cast<size_t>(sz ? atoll(sz) : 4) * 1024UL * 1024UL;
        begin_ = strtoull(b, nullptr, 10);
        end_ = strtoull(e, nullptr, 10);
        if (end_ <= begin_) {
            fprintf(stderr, "[ub-pq] invalid range [%llu, %llu)\n",
                    (unsigned long long)begin_, (unsigned long long)end_);
            return;
        }

        void* lib = dlopen("libubsm_sdk.so", RTLD_NOW);
        if (lib == nullptr) {
            fprintf(stderr, "[ub-pq] dlopen failed: %s\n", dlerror());
            return;
        }
        auto map_fn = reinterpret_cast<int (*)(void*, size_t, int, int, const char*, size_t, void**)>(
            dlsym(lib, "ubsmem_shmem_map"));
        if (map_fn == nullptr) {
            fprintf(stderr, "[ub-pq] dlsym(map) failed\n");
            return;
        }

        void* base = nullptr;
        int rc = map_fn(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, shm, 0, &base);
        if (rc != 0 || base == nullptr) {
            fprintf(stderr, "[ub-pq] map('%s') failed rc=%d\n", shm, rc);
            return;
        }
        hdr_ = static_cast<Hdr*>(base);

        for (int i = 0; i < 3000; ++i) {
            if (hdr_->ready.load(std::memory_order_acquire) == 1 &&
                hdr_->magic == kMagic && hdr_->num_slots > 0) break;
            if (i == 2999) {
                fprintf(stderr, "[ub-pq] server not ready on '%s'\n", shm);
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        nslots_ = hdr_->num_slots;
        ok_ = true;
        fprintf(stderr, "[ub-pq] remote enabled: shm='%s' size=%zuMB slots=%u local_bytes=[%llu, %llu)\n",
                shm, size >> 20, nslots_, (unsigned long long)begin_, (unsigned long long)end_);
    }

    bool ok_ = false;
    uint64_t begin_ = 0;
    uint64_t end_ = 0;
    Hdr* hdr_ = nullptr;
    uint32_t nslots_ = 0;
    std::atomic<uint64_t> seq_{0};
    std::atomic<uint32_t> next_{0};

  public:
    Remote() { init(); }
};

}  // namespace ubpq
}  // namespace diskann
