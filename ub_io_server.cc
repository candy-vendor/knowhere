// ub_io_server.cc — v2 服务端：多槽 + libaio 批量并行读
//
// 用法：ub_io_server <shm_name> <size_mb> <index_file>
// 编译：g++ -O2 -std=c++17 -o ub_io_server ub_io_server.cc \
//         -I/usr/local/ubs_mem/include -L/usr/local/ubs_mem/lib \
//         -Wl,-rpath,/usr/local/ubs_mem/lib -lubsm_sdk -laio

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cstdint>
#include <string>
#include <vector>
#include <atomic>
#include <thread>
#include <chrono>
#include <fcntl.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <libaio.h>

#include <stdbool.h>
#include <ubs_mem.h>

static const uint32_t kSlots = 256;
static const uint32_t kSlotData = 4096;
static const uint32_t kMagic = 0x5542494F;  // "UBIO"
static const uint64_t kBatchPrint = 1000;

struct alignas(4096) Slot {
    alignas(64) std::atomic<uint64_t> req_seq;
    alignas(64) std::atomic<uint64_t> done_seq;
    uint64_t offset;
    uint64_t len;
    uint64_t status;
    uint64_t reserved;
    alignas(64) std::atomic<uint32_t> busy;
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

static void die(const char* what, int ret) {
    fprintf(stderr, "[FAIL] %s ret=%d\n", what, ret);
    exit(1);
}

int main(int argc, char** argv) {
    if (argc < 4) {
        fprintf(stderr, "usage: %s <shm_name> <size_mb> <index_file>\n", argv[0]);
        return 1;
    }
    const char* shm = argv[1];
    size_t size = (size_t)atoll(argv[2]) * 1024UL * 1024UL;
    const char* path = argv[3];

    if (size < sizeof(Hdr)) {
        fprintf(stderr, "shm too small: need at least %zu bytes\n", sizeof(Hdr));
        return 1;
    }

    const char* direct_env = std::getenv("UB_DIRECT");
    bool want_direct = (direct_env != nullptr) && (std::string(direct_env) == "1");
    int fd = -1;
    bool direct = false;
    if (want_direct) {
        fd = open(path, O_RDONLY | O_DIRECT);
        if (fd >= 0) {
            direct = true;
        } else {
            fprintf(stderr, "[warn] O_DIRECT open failed, fallback to buffered\n");
        }
    }
    if (fd < 0) {
        fd = open(path, O_RDONLY);
        direct = false;
    }
    if (fd < 0) { perror(path); return 1; }

    struct stat st;
    if (fstat(fd, &st) != 0) { perror("fstat"); return 1; }
    uint64_t file_size = (uint64_t)st.st_size;

    uint64_t base_off = 0;
    if (const char* b = std::getenv("UB_BASE_OFFSET")) {
        base_off = strtoull(b, nullptr, 10);
    }

    ubsmem_options_t opts;
    int r = ubsmem_init_attributes(&opts);
    if (r) die("ubsmem_init_attributes", r);
    r = ubsmem_initialize(&opts);
    if (r) die("ubsmem_initialize", r);
    ubsmem_set_logger_level(3);

    void* base = nullptr;
    r = ubsmem_shmem_map(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, shm, 0, &base);
    if (r != UBSM_OK) die("ubsmem_shmem_map", r);

    Hdr* h = static_cast<Hdr*>(base);

    // 先申请 aio 上下文：失败时不能把 ready 置 1
    io_context_t ctx = 0;
    if (io_setup(kSlots, &ctx) != 0) {
        perror("io_setup");
        h->ready.store(0, std::memory_order_release);
        return 1;
    }

    h->magic = kMagic;
    h->num_slots = kSlots;
    h->file_sectors = file_size / kSlotData;
    for (uint32_t i = 0; i < kSlots; ++i) {
        h->slots[i].req_seq.store(0, std::memory_order_relaxed);
        h->slots[i].done_seq.store(0, std::memory_order_relaxed);
        h->slots[i].status = 0;
    }
    h->ready.store(1, std::memory_order_release);

    printf("[server] ready: shm=%s slots=%u file=%s size=%llu base=%llu direct=%d\n",
           shm, kSlots, path, (unsigned long long)file_size,
           (unsigned long long)base_off, (int)direct);
    fflush(stdout);

    std::vector<struct iocb> iocbs(kSlots);
    std::vector<struct iocb*> iocb_ptrs(kSlots);
    std::vector<struct io_event> events(kSlots);

    // O_DIRECT 不能直接写进 UB 共享内存映射（EFAULT），用本地对齐缓冲中转
    std::vector<void*> bounce(kSlots, nullptr);
    for (uint32_t i = 0; i < kSlots; ++i) {
        if (posix_memalign(&bounce[i], 4096, kSlotData) != 0) {
            fprintf(stderr, "posix_memalign failed\n");
            return 1;
        }
    }
    uint64_t served = 0, bytes = 0, fail_log = 0;

    for (;;) {
        uint32_t n = 0;
        for (uint32_t i = 0; i < kSlots; ++i) {
            Slot& s = h->slots[i];
            uint64_t rq = s.req_seq.load(std::memory_order_acquire);
            if (rq != s.done_seq.load(std::memory_order_relaxed)) {
                uint64_t len = s.len;
                if (len > kSlotData) len = kSlotData;
                io_prep_pread(&iocbs[n], fd, bounce[i], len, (long long)(s.offset - base_off));
                iocbs[n].data = (void*)(uintptr_t)i;
                iocb_ptrs[n] = &iocbs[n];
                s.len = len;
                s.reserved = rq;
                ++n;
            }
        }

        if (n == 0) {
            std::this_thread::sleep_for(std::chrono::microseconds(50));
            continue;
        }

        int submitted = io_submit(ctx, (long)n, iocb_ptrs.data());
        if (submitted <= 0) {
            if (fail_log < 10) {
                ++fail_log;
                fprintf(stderr, "[server] io_submit returned %d (errno=%s)\n",
                        submitted, strerror(submitted < 0 ? -submitted : EAGAIN));
            }
            std::this_thread::sleep_for(std::chrono::microseconds(100));
            continue;
        }

        int got = io_getevents(ctx, submitted, submitted, events.data(), nullptr);
        if (got < 0) { perror("io_getevents"); continue; }

        for (int k = 0; k < got; ++k) {
            uint32_t idx = (uint32_t)(uintptr_t)events[k].data;
            Slot& s = h->slots[idx];
            long res = (long)events[k].res;
            s.status = (res == (long)s.len) ? 0 : (uint64_t)(-1);
            if (res == (long)s.len) {
                memcpy(s.data, bounce[idx], s.len);
            }
            if (res != (long)s.len && fail_log < 10) {
                ++fail_log;
                fprintf(stderr, "[server] read fail: off=%llu len=%llu res=%ld (%s)\n",
                        (unsigned long long)s.offset, (unsigned long long)s.len, res,
                        res < 0 ? strerror((int)-res) : "short read");
            }
            s.done_seq.store(s.reserved, std::memory_order_release);
            ++served;
            bytes += (res > 0) ? (uint64_t)res : 0;
        }

        if (served >= kBatchPrint && (served % kBatchPrint) == 0) {
            fprintf(stderr, "[server] served %llu requests, %.1f MiB read\n",
                    (unsigned long long)served, bytes / 1048576.0);
        }
    }
    return 0;
}
