// ub_pq_remote.h —— v3 自适应槽大小 + SQ 无锁环形队列版 PQ 远程客户端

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
#include <map>
#include <thread>
#include <tuple>
#include <vector>

#include "diskann/ub_ring_proto.h"

namespace diskann {
namespace ubpq {

using Slot = ubproto::Slot;
using RingHdr = ubproto::RingHdr;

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
        struct Dst { uint8_t* p; uint32_t len; };
        std::map<uint64_t, std::pair<uint32_t, std::vector<Dst>>> groups;
        for (const auto& r : reqs) {
            uint64_t off = std::get<0>(r);
            uint32_t len = std::get<1>(r);
            uint8_t* dst = std::get<2>(r);
            uint32_t done = 0;
            while (done < len) {
                uint32_t n = std::min<uint32_t>(slot_data_size_, len - done);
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
            uint32_t sid = 0;
            Slot* s = claim(&sid);
            if (s == nullptr) {
                fprintf(stderr, "[ub-pq-v3] claim slot timeout (nslots=%u)\n", nslots_);
                return -1;
            }
            s->offset = c.off;
            s->len = c.len;
            uint64_t sq = ++seq_;
            s->req_seq.store(sq, std::memory_order_release);
            ubproto::sq_publish(hdr_, sid);  // ★ 发布到 SQ 环
            pending.push_back({s, sq, c.len});
        }

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        for (size_t i = 0; i < pending.size(); ++i) {
            Pending& p = pending[i];
            while (p.slot->done_seq.load(std::memory_order_acquire) != p.seq) {
                if (std::chrono::steady_clock::now() > deadline) {
                    fprintf(stderr, "[ub-pq-v3] timeout seq=%llu off=%llu\n",
                            (unsigned long long)p.seq,
                            (unsigned long long)p.slot->offset);
                    return -1;
                }
                std::this_thread::yield();
            }
            if (p.slot->status != 0) {
                fprintf(stderr, "[ub-pq-v3] server read failed: off=%llu status=%d\n",
                        (unsigned long long)p.slot->offset, p.slot->status);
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

    Slot* claim(uint32_t* out_sid) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        for (;;) {
            static thread_local uint32_t tl_next = 0; uint32_t i = (tl_next++) % nslots_;
            Slot* s = ubproto::slot_at(hdr_, i);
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
            *out_sid = i;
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
            fprintf(stderr, "[ub-pq-v3] invalid range [%llu, %llu)\n",
                    (unsigned long long)begin_, (unsigned long long)end_);
            return;
        }

        void* lib = dlopen("libubsm_sdk.so", RTLD_NOW);
        if (lib == nullptr) {
            fprintf(stderr, "[ub-pq-v3] dlopen failed: %s\n", dlerror());
            return;
        }
        auto map_fn = reinterpret_cast<int (*)(void*, size_t, int, int, const char*, size_t, void**)>(
            dlsym(lib, "ubsmem_shmem_map"));
        if (map_fn == nullptr) {
            fprintf(stderr, "[ub-pq-v3] dlsym(map) failed\n");
            return;
        }

        void* base = nullptr;
        int rc = map_fn(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, shm, 0, &base);
        if (rc != 0 || base == nullptr) {
            fprintf(stderr, "[ub-pq-v3] map('%s') failed rc=%d\n", shm, rc);
            return;
        }
        hdr_ = static_cast<RingHdr*>(base);

        for (int i = 0; i < 3000; ++i) {
            if (hdr_->ready.load(std::memory_order_acquire) == 1 &&
                hdr_->magic == ubproto::kMagic && hdr_->num_slots > 0) break;
            if (i == 2999) {
                fprintf(stderr, "[ub-pq-v3] server not ready or magic mismatch on '%s' (magic=0x%x)\n",
                        shm, hdr_->magic);
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        nslots_ = hdr_->num_slots;
        slot_data_size_ = hdr_->slot_data_size;
        ok_ = true;
        fprintf(stderr, "[ub-pq-v3] remote enabled: shm='%s' size=%zuMB slots=%u slot_data=%u local_bytes=[%llu, %llu)\n",
                shm, size >> 20, nslots_, slot_data_size_,
                (unsigned long long)begin_, (unsigned long long)end_);
    }

    bool ok_ = false;
    uint64_t begin_ = 0;
    uint64_t end_ = 0;
    RingHdr* hdr_ = nullptr;
    uint32_t nslots_ = 0;
    uint32_t slot_data_size_ = 4096;
    std::atomic<uint64_t> seq_{0};
    std::atomic<uint32_t> next_{0};

  public:
    Remote() { init(); }
};

}  // namespace ubpq
}  // namespace diskann
