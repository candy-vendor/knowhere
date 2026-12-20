// ub_pq_remote.h —— P2-B 乱序增量收割 (poll_async) 版 PQ 远程客户端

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
#include <utility>
#include <vector>

#include "diskann/ub_ring_proto.h"

namespace diskann {
namespace ubpq {

using Slot = ubproto::Slot;
using RingHdr = ubproto::RingHdr;

class Remote {
  public:
    struct DstPtr { uint8_t* p; uint32_t len; uint32_t req_idx; };
    struct Chunk {
        uint64_t off;
        uint32_t len;
        std::vector<DstPtr> dsts;
    };
    struct Pending { Slot* slot; uint64_t seq; size_t chunk_idx; };

    struct AsyncHandle {
        std::vector<Chunk> all_chunks;
        size_t next_base = 0;
        std::vector<Pending> inflight;
        std::vector<uint32_t> req_vec_idx;
        std::vector<uint32_t> req_rem;

        void clear() {
            all_chunks.clear();
            next_base = 0;
            inflight.clear();
            req_vec_idx.clear();
            req_rem.clear();
        }
        bool empty() const { return inflight.empty() && next_base >= all_chunks.size(); }
    };

    static Remote* get() {
        static Remote inst;
        return inst.ok_ ? &inst : nullptr;
    }

    bool is_local(uint64_t offset, uint64_t len) const {
        return offset >= begin_ && (offset + len) <= end_;
    }

    int submit_async(const std::vector<std::tuple<uint64_t, uint32_t, uint8_t*>>& reqs,
                     const std::vector<std::pair<uint32_t, uint8_t*>>& done_list,
                     AsyncHandle& h) {
        h.clear();
        if (reqs.empty()) return 0;

        h.req_vec_idx.resize(reqs.size());
        h.req_rem.assign(reqs.size(), 0);
        for (size_t i = 0; i < reqs.size(); ++i) {
            h.req_vec_idx[i] = (i < done_list.size()) ? done_list[i].first : (uint32_t)i;
        }

        std::map<uint64_t, std::pair<uint32_t, std::vector<DstPtr>>> groups;
        for (size_t r_i = 0; r_i < reqs.size(); ++r_i) {
            uint64_t off = std::get<0>(reqs[r_i]);
            uint32_t len = std::get<1>(reqs[r_i]);
            uint8_t* dst = std::get<2>(reqs[r_i]);
            uint32_t done = 0;
            while (done < len) {
                uint32_t n = std::min<uint32_t>(slot_data_size_, len - done);
                auto& g = groups[off + done];
                if (n > g.first) g.first = n;
                g.second.push_back({dst + done, n, (uint32_t)r_i});
                h.req_rem[r_i]++;
                done += n;
            }
        }

        h.all_chunks.reserve(groups.size());
        for (auto& kv : groups) {
            Chunk c;
            c.off = kv.first;
            c.len = kv.second.first;
            c.dsts = std::move(kv.second.second);
            h.all_chunks.push_back(std::move(c));
        }

        return top_up_inflight(h);
    }

    // ★ P2-B 乱序增量收割：只要完成 >= min_ready 个向量就立刻返回，且完成一个立刻释放一个槽的 busy=0
    int poll_async(AsyncHandle& h, uint32_t min_ready, std::vector<uint32_t>& out_ready_vecs) {
        out_ready_vecs.clear();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);

        while (out_ready_vecs.size() < min_ready && !h.empty()) {
            if (h.inflight.size() < kRound && h.next_base < h.all_chunks.size()) {
                if (top_up_inflight(h) != 0) return -1;
            }

            size_t i = 0;
            bool made_progress = false;
            while (i < h.inflight.size()) {
                Pending& p = h.inflight[i];
                if (p.slot->done_seq.load(std::memory_order_acquire) == p.seq) {
                    if (p.slot->status != 0) {
                        fprintf(stderr, "[ub-pq-v3] server read failed: off=%llu status=%d\n",
                                (unsigned long long)p.slot->offset, p.slot->status);
                        cancel_async(h);
                        return -1;
                    }
                    for (const auto& d : h.all_chunks[p.chunk_idx].dsts) {
                        memcpy(d.p, p.slot->data, d.len);
                        if (--h.req_rem[d.req_idx] == 0) {
                            out_ready_vecs.push_back(h.req_vec_idx[d.req_idx]);
                        }
                    }
                    // 完成即刻释放槽位，不等本批其他慢请求
                    p.slot->busy.store(0, std::memory_order_release);
                    h.inflight[i] = h.inflight.back();
                    h.inflight.pop_back();
                    made_progress = true;
                } else {
                    ++i;
                }
            }

            if (out_ready_vecs.size() < min_ready && !h.empty()) {
                if (std::chrono::steady_clock::now() > deadline) {
                    fprintf(stderr, "[ub-pq-v3] poll_async timeout (inflight=%zu)\n", h.inflight.size());
                    cancel_async(h);
                    return -1;
                }
                if (!made_progress) std::this_thread::yield();
            }
        }

        if (h.empty()) h.clear();
        return 0;
    }

    int wait_async(AsyncHandle& h) {
        std::vector<uint32_t> dummy;
        while (!h.empty()) {
            if (poll_async(h, (uint32_t)h.req_vec_idx.size(), dummy) != 0) return -1;
        }
        return 0;
    }

    void cancel_async(AsyncHandle& h) {
        for (auto& p : h.inflight) {
            p.slot->busy.store(0, std::memory_order_release);
        }
        h.clear();
    }

    int fetch(const std::vector<std::tuple<uint64_t, uint32_t, uint8_t*>>& reqs) {
        AsyncHandle h;
        std::vector<std::pair<uint32_t, uint8_t*>> dummy;
        if (submit_async(reqs, dummy, h) != 0) return -1;
        return wait_async(h);
    }

  private:
    static constexpr size_t kRound = 128;

    int top_up_inflight(AsyncHandle& h) {
        while (h.inflight.size() < kRound && h.next_base < h.all_chunks.size()) {
            size_t cidx = h.next_base;
            const Chunk& c = h.all_chunks[cidx];
            uint32_t sid = 0;
            Slot* s = claim(&sid);
            if (s == nullptr) {
                fprintf(stderr, "[ub-pq-v3] claim slot timeout (nslots=%u)\n", nslots_);
                cancel_async(h);
                return -1;
            }
            s->offset = c.off;
            s->len = c.len;
            uint64_t sq = ++seq_;
            s->req_seq.store(sq, std::memory_order_release);
            ubproto::sq_publish(hdr_, sid);
            h.inflight.push_back({s, sq, cidx});
            h.next_base++;
        }
        return 0;
    }

    Slot* claim(uint32_t* out_sid) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        static thread_local uint32_t tl_next = 0;
        for (;;) {
            uint32_t i = (tl_next++) % nslots_;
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
        if (end_ <= begin_) return;

        void* lib = dlopen("libubsm_sdk.so", RTLD_NOW);
        if (lib == nullptr) return;
        auto map_fn = reinterpret_cast<int (*)(void*, size_t, int, int, const char*, size_t, void**)>(
            dlsym(lib, "ubsmem_shmem_map"));
        if (map_fn == nullptr) return;

        void* base = nullptr;
        int rc = map_fn(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, shm, 0, &base);
        if (rc != 0 || base == nullptr) return;
        hdr_ = static_cast<RingHdr*>(base);

        for (int i = 0; i < 3000; ++i) {
            if (hdr_->ready.load(std::memory_order_acquire) == 1 &&
                hdr_->magic == ubproto::kMagic && hdr_->num_slots > 0) break;
            if (i == 2999) return;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        nslots_ = hdr_->num_slots;
        slot_data_size_ = hdr_->slot_data_size;
        ok_ = true;
        fprintf(stderr, "[ub-pq-v3] poll_async enabled: shm='%s' slots=%u slot_data=%u local=[%llu, %llu)\n",
                shm, nslots_, slot_data_size_, (unsigned long long)begin_, (unsigned long long)end_);
    }

    bool ok_ = false;
    uint64_t begin_ = 0;
    uint64_t end_ = 0;
    RingHdr* hdr_ = nullptr;
    uint32_t nslots_ = 0;
    uint32_t slot_data_size_ = 4096;
    std::atomic<uint64_t> seq_{0};

  public:
    Remote() { init(); }
};

}  // namespace ubpq
}  // namespace diskann
