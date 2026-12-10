// ub_aligned_file_reader.h — 把 DiskANN/AISAQ 的扇区读取改走 UB 共享内存（v2：多槽批量）
//
// 与 ub_io_server.cc 配套使用：
//   A 侧（本类）：把 AlignedRead 拆成 4KB 请求，写入空闲槽，批量提交后统一等待
//   B 侧（ub_io_server）：轮询所有槽，libaio 并行读盘，填数据并置完成标志
//
// 启用方式（环境变量）：
//   KNOWHERE_UB_SHM=io_shm        共享对象名
//   KNOWHERE_UB_SIZE_MB=4         共享对象大小（MB）
//   KNOWHERE_UB_LOCAL_FILE=<path> 本地索引文件（不设则全部走远程，等同原 v2）
//   KNOWHERE_UB_LOCAL_BEGIN=<byte> 本地区间起点（默认 0）
//   KNOWHERE_UB_LOCAL_END=<byte>   本地区间终点，开区间（默认 0 = 不启用本地读）
//   KNOWHERE_UB_LOCAL_DIRECT=0     关掉本地 O_DIRECT（默认开启，仅调试用）
//
// 注意：本文件的 Hdr/Slot 布局必须和 ub_io_server.cc 完全一致。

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

class UbAlignedFileReader : public AlignedFileReader {
 public:
    static constexpr uint32_t kSlots = 256;
    static constexpr uint32_t kSlotData = 4096;
    static constexpr uint32_t kMagic = 0x5542494F;  // "UBIO"

    struct alignas(4096) Slot {
        alignas(64) std::atomic<uint64_t> req_seq;
        alignas(64) std::atomic<uint64_t> done_seq;
        uint64_t offset;
        uint64_t len;
        uint64_t status;
        uint64_t reserved;
        alignas(64) std::atomic<uint32_t> busy;   // 0=空闲 1=被占用
        uint32_t pad[15];
        alignas(4096) uint8_t data[kSlotData];
    };

    struct alignas(4096) Hdr {
        alignas(64) std::atomic<uint64_t> ready;
        uint64_t file_sectors;
        uint32_t num_slots;
        uint32_t magic;
        Slot slots[kSlots];
    };

    UbAlignedFileReader(const std::string& shm_name, size_t size) : shm_name_(shm_name), size_(size) {
        ctx_pool_ = AioContextPool::GetGlobalAioPool();
        if (size_ < sizeof(Hdr)) {
            throw std::runtime_error("UbAlignedFileReader: shared memory too small for v2 protocol");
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
        hdr_ = reinterpret_cast<Hdr*>(base_);

        // 本地半区：打开本地文件、确定区间（不设环境变量则关闭，行为同原 v2）
        setup_local_range();

        fprintf(stderr, "[ub-reader] mapped '%s' %zu MB, waiting for server...\n",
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
            ::close(local_fd_);   // 用 :: 避免被成员 close() 遮蔽
        }
        if (base_ && p_unmap_) {
            p_unmap_(base_, size_);
        }
        if (dl_) {
            dlclose(dl_);
        }
    }

    // 与 LinuxAlignedFileReader 一致：从全局 aio 上下文池取/还。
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
        if (hdr_->magic != kMagic) {
            throw std::runtime_error("UbAlignedFileReader: bad magic, protocol mismatch");
        }
        fprintf(stderr, "[ub-reader] server ready, slots=%u, file_sectors=%llu\n",
                hdr_->num_slots, (unsigned long long)hdr_->file_sectors);
    }

    void close() override {}

    // 先按偏移分流（本地 / 远程），远程部分仍是"全部提交后统一等待"。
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
        // ① 先提交远程请求（只写槽，不等待）—— B 立刻开始读盘
        for (auto& r : remote) {
            size_t done = 0;
            while (done < r.len) {
                size_t n = (r.len - done) > kSlotData ? kSlotData : (size_t)(r.len - done);
                Slot* s = claim_slot();
                s->offset = r.offset + done;
                s->len = n;
                uint64_t seq = ++seq_;
                s->req_seq.store(seq, std::memory_order_release);
                pending.push_back({s, seq, static_cast<uint8_t*>(r.buf) + done, n});
                done += n;
            }
        }

        // ② 再做本地批量读 —— 与远程的磁盘读并行
        if (!locals.empty()) {
            do_local_batch(locals);
            local_reads_ += locals.size();
            for (auto& r : locals) {
                local_bytes_ += r.len;
            }
        }

        for (auto& p : pending) {
            while (p.slot->done_seq.load(std::memory_order_acquire) != p.seq) {
                // 自旋等待该槽完成
            }
            if (p.slot->status != 0) {
                p.slot->busy.store(0, std::memory_order_release);   // 出错也要释放槽
                throw std::runtime_error("UbAlignedFileReader: server read failed");
            }
            memcpy(p.dst, p.slot->data, p.len);
            p.slot->busy.store(0, std::memory_order_release);
            served_.fetch_add(1, std::memory_order_relaxed);
            ++remote_reads_;
            remote_bytes_ += p.len;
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

    // 读取环境变量，打开本地文件，确定本地区间
    void setup_local_range() {
        const char* file = std::getenv("KNOWHERE_UB_LOCAL_FILE");
        const char* begin = std::getenv("KNOWHERE_UB_LOCAL_BEGIN");
        const char* end = std::getenv("KNOWHERE_UB_LOCAL_END");
        const char* direct = std::getenv("KNOWHERE_UB_LOCAL_DIRECT");

        fprintf(stderr, "[ub-reader] local cfg: file='%s' begin='%s' end='%s' direct='%s'\n",
                file ? file : "(null)", begin ? begin : "(null)",
                end ? end : "(null)", direct ? direct : "(null)");
        fprintf(stderr, "[ub-reader] impl: BATCH-POOL (io_submit via AioContextPool)\n");

        local_begin_ = begin ? strtoull(begin, nullptr, 10) : 0;
        local_end_ = end ? strtoull(end, nullptr, 10) : 0;
        const char* mb = std::getenv("KNOWHERE_UB_LOCAL_MAP_BEGIN");
        const char* hd = std::getenv("KNOWHERE_UB_LOCAL_HDR");
        local_map_begin_ = mb ? strtoull(mb, nullptr, 10) : 0;
        local_hdr_ = hd ? strtoull(hd, nullptr, 10) : 0;

        // 默认与 DiskANN 的 LinuxAlignedFileReader 一致：O_DIRECT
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
        if (local_fd_ < 0) {
            return false;
        }
        if (local_hdr_ != 0 && offset + len <= local_hdr_) return true;
        return offset >= local_begin_ && (offset + len) <= local_end_;
    }

    // 线程本地的对齐缓冲与临时容器（复用，避免每次 read() 都分配）
    struct LocalChunk {
        uint64_t off;
        size_t len;
        uint8_t* dst;
    };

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
            if (posix_memalign(&p, 4096, 2 * kSlotData) != 0) {
                throw std::runtime_error("UbAlignedFileReader: local buffer alloc failed");
            }
            b.pool.push_back(p);
        }
    }

    // 本地批量读：向 AioContextPool 借上下文，一次 io_submit 提交一批
    void do_local_batch(std::vector<AlignedRead>& locals) {
        if (!direct_) {
            for (auto& r : locals) {
                ssize_t got = pread(local_fd_, r.buf, r.len, static_cast<off_t>(map_off(r.offset)));
                if (got != static_cast<ssize_t>(r.len)) {
                    fprintf(stderr, "[ub-reader] local pread failed: off=%llu len=%llu got=%zd\n",
                            (unsigned long long)r.offset, (unsigned long long)r.len, got);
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
                size_t n = (r.len - done) > kSlotData ? kSlotData : (size_t)(r.len - done);
                chunks.push_back({r.offset + done, n, static_cast<uint8_t*>(r.buf) + done});
                done += n;
            }
        }
        if (chunks.empty()) {
            return;
        }

        // 每线程只借一次上下文（不归还），避免每次 read() 都加锁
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
        std::vector<struct iocb>& iocbs = lb.iocbs;
        std::vector<struct iocb*>& ptrs = lb.ptrs;
        std::vector<struct io_event>& evts = lb.evts;
        std::vector<uint8_t>& direct_flags = lb.direct_flags;

        for (size_t base = 0; base < chunks.size(); base += kMaxBatch) {
            size_t n = std::min(kMaxBatch, chunks.size() - base);
            ensure_bufs(lb, n);

            bool aligned = true;
            for (size_t k = 0; k < n; ++k) {
                const LocalChunk& c = chunks[base + k];
                if ((c.off & 0xFFFu) != 0 || (c.len & 0xFFFu) != 0) {
                    aligned = false;
                    break;
                }
            }

            if (!aligned) {
                // 罕见：偏移或长度不是 4KB 倍数 → 读对齐块再裁剪
                for (size_t k = 0; k < n; ++k) {
                    const LocalChunk& c = chunks[base + k];
                    uint64_t blk_off = c.off & ~0xFFFULL;
                    size_t delta = static_cast<size_t>(c.off - blk_off);
                    size_t need = delta + c.len;
                    size_t blk_len = (need + 0xFFFu) & ~0xFFFu;
                    if (blk_len > 2 * kSlotData) {
                        blk_len = 2 * kSlotData;
                    }
                    ssize_t got = pread(local_fd_, lb.pool[k], blk_len, static_cast<off_t>(map_off(blk_off)));
                    if (got != static_cast<ssize_t>(blk_len)) {
                        fprintf(stderr, "[ub-reader] local aligned pread failed: off=%llu len=%zu got=%zd\n",
                                (unsigned long long)blk_off, blk_len, got);
                        throw std::runtime_error("UbAlignedFileReader: local aligned read failed");
                    }
                    memcpy(c.dst, static_cast<uint8_t*>(lb.pool[k]) + delta, c.len);
                }
                continue;
            }

            for (size_t k = 0; k < n; ++k) {
                const LocalChunk& c = chunks[base + k];
                bool direct = ((reinterpret_cast<uintptr_t>(c.dst) & 0xFFFu) == 0);
                direct_flags[k] = direct ? 1 : 0;
                void* buf = direct ? static_cast<void*>(c.dst) : lb.pool[k];
                io_prep_pread(&iocbs[k], local_fd_, buf, c.len, static_cast<long long>(map_off(c.off)));
                iocbs[k].data = (void*)(uintptr_t)k;
                ptrs[k] = &iocbs[k];
            }

            long submitted = io_submit(ctx, static_cast<long>(n), ptrs.data());
            if (submitted != static_cast<long>(n)) {
                fprintf(stderr, "[ub-reader] local io_submit returned %ld of %zu\n", submitted, n);
                throw std::runtime_error("UbAlignedFileReader: local io_submit failed");
            }
            long got = io_getevents(ctx, static_cast<long>(n), static_cast<long>(n),
                                    evts.data(), nullptr);
            if (got != static_cast<long>(n)) {
                fprintf(stderr, "[ub-reader] local io_getevents returned %ld of %zu\n", got, n);
                throw std::runtime_error("UbAlignedFileReader: local io_getevents failed");
            }

            for (size_t k = 0; k < static_cast<size_t>(got); ++k) {
                uint32_t idx = static_cast<uint32_t>(reinterpret_cast<uintptr_t>(evts[k].data));
                const LocalChunk& c = chunks[base + idx];
                long res = static_cast<long>(evts[k].res);
                if (res != static_cast<long>(c.len)) {
                    fprintf(stderr, "[ub-reader] local read failed: off=%llu len=%zu res=%ld\n",
                            (unsigned long long)c.off, c.len, res);
                    throw std::runtime_error("UbAlignedFileReader: local read failed");
                }
                if (direct_flags[idx] == 0) {
                    memcpy(c.dst, lb.pool[idx], c.len);
                }
            }
        }
    }

    // 取一个空闲槽：CAS 原子占位，避免两个线程抢到同一个槽
    Slot* claim_slot() {
        for (;;) {
            uint32_t idx = next_.fetch_add(1, std::memory_order_relaxed) % kSlots;
            Slot& s = hdr_->slots[idx];
            uint32_t expected = 0;
            if (!s.busy.compare_exchange_strong(expected, 1, std::memory_order_acq_rel)) {
                continue;  // 被别人占了
            }
            if (s.req_seq.load(std::memory_order_acquire) !=
                s.done_seq.load(std::memory_order_acquire)) {
                s.busy.store(0, std::memory_order_release);  // 还在等完成，跳过
                std::this_thread::yield();
                continue;
            }
            return &s;
        }
    }

    bool load_lib() {
        dl_ = dlopen("libubsm_sdk.so", RTLD_NOW);
        if (!dl_) {
            dl_ = dlopen("libubsm_sdk.so.1", RTLD_NOW);
        }
        if (!dl_) {
            return false;
        }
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
    Hdr* hdr_ = nullptr;

    // 本地半区
    int local_fd_ = -1;
    uint64_t local_begin_ = 0;
    uint64_t local_end_ = 0;
    uint64_t local_map_begin_ = 0;   // 分片在全局空间里的起点
    uint64_t local_hdr_ = 0;         // 文件开头保留的头部字节数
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
