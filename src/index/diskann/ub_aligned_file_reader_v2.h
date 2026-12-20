// ub_aligned_file_reader_v2.h —— v3 自适应槽大小 + SQ 无锁环形队列版索引 Reader

#pragma once

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <dlfcn.h>
#include <fcntl.h>
#include <libaio.h>
#include <sys/mman.h>
#include <sys/types.h>
#include <unistd.h>

#include "diskann/aligned_file_reader.h"
#include "diskann/aio_context_pool.h"
#include "index/diskann/ub_ring_proto.h"

class UbAlignedFileReader : public AlignedFileReader {
 public:
    using Slot = ubproto::Slot;
    using RingHdr = ubproto::RingHdr;

    UbAlignedFileReader(const std::string& shm_name, size_t size) : shm_name_(shm_name), size_(size) {
        ctx_pool_ = AioContextPool::GetGlobalAioPool();
        if (size_ < ubproto::kSlotOff + sizeof(Slot)) {
            throw std::runtime_error("UbAlignedFileReader: shared memory too small for v3 protocol");
        }
        if (!load_lib()) {
            throw std::runtime_error("UbAlignedFileReader: cannot load libubsm_sdk.so");
        }
        unsigned char opts[64] = {0};
        if (p_init_attr_) {
            p_init_attr_(opts);
        }
        int r = p_initialize_(opts);
        if (r != 0) {
            fprintf(stderr, "[ub-reader] ubsmem_initialize ret=%d\n", r);
            throw std::runtime_error("UbAlignedFileReader: ubsmem_initialize failed");
        }
        r = p_map_(nullptr, size_, PROT_READ | PROT_WRITE, MAP_SHARED, shm_name_.c_str(), 0, &base_);
        if (r != 0) {
            fprintf(stderr, "[ub-reader] ubsmem_shmem_map(%s) ret=%d\n", shm_name_.c_str(), r);
            throw std::runtime_error("UbAlignedFileReader: shmem_map failed");
        }
        hdr_ = reinterpret_cast<RingHdr*>(base_);

        setup_local_range();

        fprintf(stderr, "[ub-reader-v3] mapped '%s' %zu MB, waiting for server...\n",
                shm_name_.c_str(), size_ >> 20);
    }

    ~UbAlignedFileReader() override {
        uint64_t total = local_reads_ + remote_reads_;
        if (total > 0) {
            fprintf(stderr,
                    "[ub-reader] reads: local=%llu remote=%llu (%.1f%% remote), "
                    "bytes: local=%.1f MiB remote=%.1f MiB\n",
                    (unsigned long long)local_reads_, (unsigned long long)remote_reads_,
                    total ? 100.0 * (double)remote_reads_ / (double)total : 0.0,
                    (double)local_bytes_ / 1048576.0, (double)remote_bytes_ / 1048576.0);
        }
        if (local_fd_ >= 0) {
            ::close(local_fd_);
        }
        if (base_ && p_unmap_) {
            p_unmap_(base_, size_);
        }
        if (dl_) {
            dlclose(dl_);
        }
    }

    IOContext get_ctx() override { return ctx_pool_->pop(); }
    void put_ctx(IOContext ctx) override { ctx_pool_->push(ctx); }

    void open(const std::string&) override {
        int wait = 0;
        while (hdr_->ready.load(std::memory_order_acquire) == 0) {
            usleep(10 * 1000);
            if (++wait > 3000) {
                throw std::runtime_error("UbAlignedFileReader: server not ready");
            }
        }
        if (hdr_->magic != ubproto::kMagic) {
            fprintf(stderr, "[ub-reader-v3] magic mismatch: got 0x%x, expected 0x%x\n",
                    hdr_->magic, ubproto::kMagic);
            throw std::runtime_error("UbAlignedFileReader: bad magic, protocol mismatch");
        }
        nslots_ = hdr_->num_slots;
        slot_data_size_ = hdr_->slot_data_size;
        fprintf(stderr, "[ub-reader-v3] server ready, slots=%u, slot_data=%u, file_size=%llu\n",
                nslots_, slot_data_size_, (unsigned long long)hdr_->file_size);
    }

    void close() override {}

    void read(std::vector<AlignedRead>& reqs, IOContext&, bool) override {
        struct Pending {
            Slot* slot;
            uint64_t seq;
            uint8_t* dst;
            size_t len;
        };
        std::vector<Pending> pending;
        pending.reserve(reqs.size() * 2);
        std::vector<AlignedRead> remote;
        remote.reserve(reqs.size());
        std::vector<AlignedRead> locals;
        locals.reserve(reqs.size());

        for (auto& r : reqs) {
            if (is_local(r.offset, r.len)) {
                locals.push_back(r);
            } else {
                remote.push_back(r);
            }
        }

        // 按服务端自适应的 slot_data_size_ 展开远程切片（128维=4KB，1024维=8KB）
        struct RemoteChunk { uint64_t off; size_t len; uint8_t* dst; };
        std::vector<RemoteChunk> rchunks;
        rchunks.reserve(remote.size() * 2);
        for (auto& r : remote) {
            size_t done = 0;
            while (done < r.len) {
                size_t n = (r.len - done) > slot_data_size_ ? slot_data_size_ : (size_t)(r.len - done);
                rchunks.push_back({r.offset + done, n, static_cast<uint8_t*>(r.buf) + done});
                done += n;
            }
        }

        auto drain_pending = [&]() {
            for (size_t i = 0; i < pending.size(); ++i) {
                auto& p = pending[i];
                while (p.slot->done_seq.load(std::memory_order_acquire) != p.seq) {
                }
                if (p.slot->status != 0) {
                    for (size_t j = i; j < pending.size(); ++j) {
                        pending[j].slot->busy.store(0, std::memory_order_release);
                    }
                    pending.clear();
                    throw std::runtime_error("UbAlignedFileReader: server read failed");
                }
                memcpy(p.dst, p.slot->data, p.len);
                p.slot->busy.store(0, std::memory_order_release);
                served_.fetch_add(1, std::memory_order_relaxed);
                ++remote_reads_;
                remote_bytes_ += p.len;
            }
            pending.clear();
        };

        static constexpr size_t kRemoteRound = 64;
        bool local_done = locals.empty();
        for (size_t base = 0; base < rchunks.size(); base += kRemoteRound) {
            size_t cnt = std::min(kRemoteRound, rchunks.size() - base);
            for (size_t i = 0; i < cnt; ++i) {
                const auto& c = rchunks[base + i];
                uint32_t sid = 0;
                Slot* s = claim_slot(&sid);
                s->offset = c.off;
                s->len = (uint32_t)c.len;
                uint64_t seq = ++seq_;
                s->req_seq.store(seq, std::memory_order_release);
                ubproto::sq_publish(hdr_, sid);  // ★ 发布到 SQ 无锁环形队列
                pending.push_back({s, seq, c.dst, c.len});
            }
            if (!local_done) {
                do_local_batch(locals);
                local_reads_ += locals.size();
                for (auto& r : locals) local_bytes_ += r.len;
                local_done = true;
            }
            drain_pending();
        }

        if (!local_done) {
            do_local_batch(locals);
            local_reads_ += locals.size();
            for (auto& r : locals) local_bytes_ += r.len;
        }
    }

    void get_submitted_req(io_context_t&, size_t) override {}
    void submit_req(io_context_t&, std::vector<AlignedRead>&) override {}

    uint64_t served() const { return served_.load(std::memory_order_relaxed); }

 private:
    uint64_t map_off(uint64_t x) const {
        if (local_hdr_ != 0 && x < local_hdr_) return x;
        return x - local_map_begin_ + local_hdr_;
    }

    void setup_local_range() {
        const char* file = std::getenv("KNOWHERE_UB_LOCAL_FILE");
        const char* begin = std::getenv("KNOWHERE_UB_LOCAL_BEGIN");
        const char* end = std::getenv("KNOWHERE_UB_LOCAL_END");
        const char* direct = std::getenv("KNOWHERE_UB_LOCAL_DIRECT");
        const char* mb = std::getenv("KNOWHERE_UB_LOCAL_MAP_BEGIN");
        const char* hd = std::getenv("KNOWHERE_UB_LOCAL_HDR");

        fprintf(stderr, "[ub-reader] local cfg: file='%s' begin='%s' end='%s' direct='%s'\n",
                file ? file : "(null)", begin ? begin : "(null)",
                end ? end : "(null)", direct ? direct : "(null)");
        fprintf(stderr, "[ub-reader] impl: V3-RING-POOL (SQ Ring + AioContextPool)\n");

        local_begin_ = begin ? strtoull(begin, nullptr, 10) : 0;
        local_end_ = end ? strtoull(end, nullptr, 10) : 0;
        local_map_begin_ = mb ? strtoull(mb, nullptr, 10) : 0;
        local_hdr_ = hd ? strtoull(hd, nullptr, 10) : 0;

        bool want_direct = !((direct != nullptr) && (std::string(direct) == "0"));

        if (file == nullptr || file[0] == '\0' || local_end_ <= local_begin_) {
            fprintf(stderr, "[ub-reader] local read DISABLED (all reads go remote)\n");
            return;
        }

        if (want_direct) {
            local_fd_ = ::open(file, O_RDONLY | O_DIRECT);
            if (local_fd_ >= 0) {
                direct_ = true;
            } else {
                fprintf(stderr, "[ub-reader] O_DIRECT open failed (%s), fallback to buffered\n",
                        strerror(errno));
            }
        }
        if (local_fd_ < 0) {
            local_fd_ = ::open(file, O_RDONLY);
            direct_ = false;
        }
        if (local_fd_ < 0) {
            fprintf(stderr, "[ub-reader] open(%s) failed: %s\n", file, strerror(errno));
            throw std::runtime_error("UbAlignedFileReader: cannot open local index file");
        }

        fprintf(stderr, "[ub-reader] local read ENABLED: file=%s range=[%llu, %llu) mode=%s\n",
                file, (unsigned long long)local_begin_, (unsigned long long)local_end_,
                direct_ ? "O_DIRECT" : "buffered");
    }

    bool is_local(uint64_t offset, uint64_t len) const {
        if (local_fd_ < 0) return false;
        if (local_hdr_ != 0 && offset + len <= local_hdr_) return true;
        return offset >= local_begin_ && (offset + len) <= local_end_;
    }

    struct LocalChunk { uint64_t off; size_t len; uint8_t* dst; };
    struct LocalBuf {
        std::vector<void*> pool;
        std::vector<LocalChunk> chunks;
        std::vector<struct iocb> iocbs;
        std::vector<struct iocb*> ptrs;
        std::vector<struct io_event> evts;
        std::vector<uint8_t> direct_flags;
    };

    static LocalBuf& local_buf() {
        static thread_local LocalBuf b;
        return b;
    }

    void ensure_bufs(LocalBuf& b, size_t n) {
        while (b.pool.size() < n) {
            void* p = nullptr;
            if (posix_memalign(&p, 4096, 16384) != 0) {
                throw std::runtime_error("UbAlignedFileReader: local buffer alloc failed");
            }
            b.pool.push_back(p);
        }
    }

    void do_local_batch(std::vector<AlignedRead>& locals) {
        if (!direct_) {
            for (auto& r : locals) {
                ssize_t got = pread(local_fd_, r.buf, r.len, static_cast<off_t>(map_off(r.offset)));
                if (got != static_cast<ssize_t>(r.len)) {
                    throw std::runtime_error("UbAlignedFileReader: local read failed");
                }
            }
            return;
        }

        LocalBuf& lb = local_buf();
        std::vector<LocalChunk>& chunks = lb.chunks;
        chunks.clear();
        for (auto& r : locals) {
            size_t done = 0;
            while (done < r.len) {
                size_t n = (r.len - done) > slot_data_size_ ? slot_data_size_ : (size_t)(r.len - done);
                chunks.push_back({r.offset + done, n, static_cast<uint8_t*>(r.buf) + done});
                done += n;
            }
        }
        if (chunks.empty()) return;

        static thread_local io_context_t tls_ctx = 0;
        if (tls_ctx == 0) {
            tls_ctx = ctx_pool_->pop();
        }
        io_context_t ctx = tls_ctx;
        if (ctx == nullptr) {
            for (auto& c : chunks) {
                ssize_t got = pread(local_fd_, c.dst, c.len, static_cast<off_t>(map_off(c.off)));
                if (got != static_cast<ssize_t>(c.len)) {
                    throw std::runtime_error("UbAlignedFileReader: local sync read failed");
                }
            }
            return;
        }

        static constexpr size_t kMaxBatch = 64;
        if (lb.iocbs.size() < kMaxBatch) {
            lb.iocbs.resize(kMaxBatch);
            lb.ptrs.resize(kMaxBatch);
            lb.evts.resize(kMaxBatch);
            lb.direct_flags.resize(kMaxBatch);
        }

        for (size_t base = 0; base < chunks.size(); base += kMaxBatch) {
            size_t n = std::min(kMaxBatch, chunks.size() - base);
            ensure_bufs(lb, n);

            for (size_t k = 0; k < n; ++k) {
                const LocalChunk& c = chunks[base + k];
                bool direct = ((reinterpret_cast<uintptr_t>(c.dst) & 0xFFFu) == 0);
                lb.direct_flags[k] = direct ? 1 : 0;
                void* buf = direct ? static_cast<void*>(c.dst) : lb.pool[k];
                io_prep_pread(&lb.iocbs[k], local_fd_, buf, c.len, static_cast<long long>(map_off(c.off)));
                lb.iocbs[k].data = (void*)(uintptr_t)k;
                lb.ptrs[k] = &lb.iocbs[k];
            }

            long submitted = io_submit(ctx, static_cast<long>(n), lb.ptrs.data());
            if (submitted != static_cast<long>(n)) {
                throw std::runtime_error("UbAlignedFileReader: local io_submit failed");
            }
            long got = io_getevents(ctx, static_cast<long>(n), static_cast<long>(n), lb.evts.data(), nullptr);
            if (got != static_cast<long>(n)) {
                throw std::runtime_error("UbAlignedFileReader: local io_getevents failed");
            }

            for (size_t k = 0; k < static_cast<size_t>(got); ++k) {
                uint32_t idx = static_cast<uint32_t>(reinterpret_cast<uintptr_t>(lb.evts[k].data));
                const LocalChunk& c = chunks[base + idx];
                long res = static_cast<long>(lb.evts[k].res);
                if (res != static_cast<long>(c.len)) {
                    throw std::runtime_error("UbAlignedFileReader: local read failed");
                }
                if (lb.direct_flags[idx] == 0) {
                    memcpy(c.dst, lb.pool[idx], c.len);
                }
            }
        }
    }

    Slot* claim_slot(uint32_t* out_sid) {
        for (;;) {
            static thread_local uint32_t tl_next = 0; uint32_t idx = (tl_next++) % nslots_;
            Slot* s = ubproto::slot_at(hdr_, idx);
            uint32_t expected = 0;
            if (!s->busy.compare_exchange_strong(expected, 1, std::memory_order_acq_rel)) {
                continue;
            }
            if (s->req_seq.load(std::memory_order_acquire) !=
                s->done_seq.load(std::memory_order_acquire)) {
                s->busy.store(0, std::memory_order_release);
                std::this_thread::yield();
                continue;
            }
            *out_sid = idx;
            return s;
        }
    }

    bool load_lib() {
        dl_ = dlopen("libubsm_sdk.so", RTLD_NOW);
        if (!dl_) dl_ = dlopen("libubsm_sdk.so.1", RTLD_NOW);
        if (!dl_) return false;
        p_map_ = (int (*)(void*, size_t, int, int, const char*, off_t, void**))dlsym(dl_, "ubsmem_shmem_map");
        p_unmap_ = (int (*)(void*, size_t))dlsym(dl_, "ubsmem_shmem_unmap");
        p_initialize_ = (int (*)(const void*))dlsym(dl_, "ubsmem_initialize");
        p_init_attr_ = (int (*)(void*))dlsym(dl_, "ubsmem_init_attributes");
        return p_map_ && p_unmap_ && p_initialize_ && p_init_attr_;
    }

    std::string shm_name_;
    size_t size_;
    std::shared_ptr<AioContextPool> ctx_pool_;

    void* dl_ = nullptr;
    void* base_ = nullptr;
    RingHdr* hdr_ = nullptr;
    uint32_t nslots_ = 256;
    uint32_t slot_data_size_ = 4096;

    int local_fd_ = -1;
    uint64_t local_begin_ = 0;
    uint64_t local_end_ = 0;
    uint64_t local_map_begin_ = 0;
    uint64_t local_hdr_ = 0;
    bool direct_ = false;

    std::atomic<uint32_t> next_{0};
    std::atomic<uint64_t> seq_{0};
    std::atomic<uint64_t> served_{0};
    std::atomic<uint64_t> local_reads_{0};
    std::atomic<uint64_t> remote_reads_{0};
    std::atomic<uint64_t> local_bytes_{0};
    std::atomic<uint64_t> remote_bytes_{0};

    int (*p_map_)(void*, size_t, int, int, const char*, off_t, void**) = nullptr;
    int (*p_unmap_)(void*, size_t) = nullptr;
    int (*p_initialize_)(const void*) = nullptr;
    int (*p_init_attr_)(void*) = nullptr;
};
