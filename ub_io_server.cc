// ub_io_server.cc —— 多槽 + 多线程 libaio 批量读
//   UB_SLOTS   槽总数（默认 256）
//   UB_THREADS 服务线程数（默认 1）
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

static const uint32_t kSlotData = 4096;
static const uint32_t kMagic = 0x5542494F;
static const uint64_t kBatchPrint = 10000;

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
};

static Slot* slot_at(Hdr* h, uint32_t i) {
    return reinterpret_cast<Slot*>(reinterpret_cast<char*>(h) + 4096) + i;
}

static void die(const char* what, int ret) {
    fprintf(stderr, "[FAIL] %s ret=%d\n", what, ret);
    exit(1);
}

static int g_fd = -1;
static uint64_t g_base_off = 0;
static uint64_t g_hdr = 0;

static uint64_t map_off(uint64_t x) {
    if (g_hdr != 0 && x < g_hdr) return x;
    return x - g_base_off + g_hdr;
}

static void worker(Hdr* h, uint32_t lo, uint32_t cnt, io_context_t ctx, uint32_t tid) {
    std::vector<struct iocb> iocbs(cnt);
    std::vector<struct iocb*> iocb_ptrs(cnt);
    std::vector<struct io_event> events(cnt);
    std::vector<void*> bounce(cnt, nullptr);
    for (uint32_t i = 0; i < cnt; ++i) {
        if (posix_memalign(&bounce[i], 4096, kSlotData) != 0) {
            fprintf(stderr, "[t%u] posix_memalign failed\n", tid);
            return;
        }
    }
    uint64_t served = 0, bytes = 0, fail_log = 0;
    std::vector<uint8_t> inflight(cnt, 0);
    uint32_t inflight_cnt = 0;

    for (;;) {
        uint32_t n = 0;
        for (uint32_t i = 0; i < cnt; ++i) {
            if (inflight[i]) continue;
            Slot* s = slot_at(h, lo + i);
            uint64_t rq = s->req_seq.load(std::memory_order_acquire);
            if (rq != s->done_seq.load(std::memory_order_relaxed)) {
                uint64_t len = s->len;
                if (len > kSlotData) len = kSlotData;
                io_prep_pread(&iocbs[n], g_fd, bounce[i], len, (long long)map_off(s->offset));
                iocbs[n].data = (void*)(uintptr_t)(lo + i);
                iocb_ptrs[n] = &iocbs[n];
                s->len = len;
                s->reserved = rq;
                ++n;
            }
        }

        if (n > 0) {
            int submitted = io_submit(ctx, (long)n, iocb_ptrs.data());
            if (submitted > 0) {
                for (int k = 0; k < submitted; ++k) {
                    uint32_t slot = (uint32_t)(uintptr_t)iocbs[k].data;
                    inflight[slot - lo] = 1;
                    ++inflight_cnt;
                }
            } else if (fail_log < 10) {
                ++fail_log;
                fprintf(stderr, "[t%u] io_submit %d\n", tid, submitted);
            }
        }

        if (inflight_cnt == 0) {
            std::this_thread::sleep_for(std::chrono::microseconds(50));
            continue;
        }

        int got = io_getevents(ctx, 1, (int)inflight_cnt, events.data(), nullptr);
        if (got < 0) { perror("io_getevents"); continue; }

        for (int k = 0; k < got; ++k) {
            uint32_t idx = (uint32_t)(uintptr_t)events[k].data;
            Slot* s = slot_at(h, idx);
            long res = (long)events[k].res;
            if (res >= 0) {
                if (res > 0) memcpy(s->data, bounce[idx - lo], (size_t)res);
                if ((uint64_t)res < s->len) memset(s->data + res, 0, s->len - (uint64_t)res);
                s->status = 0;
            } else {
                s->status = (uint64_t)(-1);
                if (fail_log < 10) { ++fail_log; fprintf(stderr, "[t%u] read fail res=%ld\n", tid, res); }
            }
            s->done_seq.store(s->reserved, std::memory_order_release);
            inflight[idx - lo] = 0;
            --inflight_cnt;
            ++served;
            bytes += (res > 0) ? (uint64_t)res : 0;
        }

        if (served >= kBatchPrint && (served % kBatchPrint) == 0) {
            fprintf(stderr, "[t%u] served %llu, %.1f MiB\n", tid,
                    (unsigned long long)served, bytes / 1048576.0);
        }
    }
}

int main(int argc, char** argv) {
    if (argc < 4) {
        fprintf(stderr, "usage: %s <shm> <size_mb> <file>  (env UB_SLOTS/UB_THREADS)\n", argv[0]);
        return 1;
    }
    const char* shm = argv[1];
    size_t size = (size_t)atoll(argv[2]) * 1024UL * 1024UL;
    const char* path = argv[3];

    uint32_t nslots = 256, nthreads = 1;
    if (const char* s = std::getenv("UB_SLOTS")) nslots = (uint32_t)atoi(s);
    if (const char* t = std::getenv("UB_THREADS")) nthreads = (uint32_t)atoi(t);
    if (nslots == 0) nslots = 256;
    if (nthreads == 0) nthreads = 1;
    if (nthreads > nslots) nthreads = nslots;

    size_t need = 4096 + (size_t)nslots * sizeof(Slot);
    if (size < need) {
        fprintf(stderr, "shm too small: need %zu for %u slots\n", need, nslots);
        return 1;
    }

    const char* direct_env = std::getenv("UB_DIRECT");
    bool want_direct = (direct_env != nullptr) && (std::string(direct_env) == "1");
    int fd = -1;
    bool direct = false;
    if (want_direct) {
        fd = open(path, O_RDONLY | O_DIRECT);
        if (fd >= 0) direct = true;
        else fprintf(stderr, "[warn] O_DIRECT failed, buffered\n");
    }
    if (fd < 0) { fd = open(path, O_RDONLY); direct = false; }
    if (fd < 0) { perror(path); return 1; }
    g_fd = fd;

    struct stat st;
    if (fstat(fd, &st) != 0) { perror("fstat"); return 1; }
    uint64_t file_size = (uint64_t)st.st_size;

    if (const char* b = std::getenv("UB_BASE_OFFSET")) g_base_off = strtoull(b, nullptr, 10);
    if (const char* h = std::getenv("UB_HDR")) g_hdr = strtoull(h, nullptr, 10);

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

    uint32_t per = (nslots + nthreads - 1) / nthreads;
    std::vector<io_context_t> ctxs(nthreads, 0);
    for (uint32_t t = 0; t < nthreads; ++t) {
        uint32_t lo = t * per;
        uint32_t hi = std::min(nslots, lo + per);
        uint32_t cnt = hi > lo ? hi - lo : 0;
        if (cnt == 0) continue;
        if (io_setup(cnt, &ctxs[t]) != 0) {
            perror("io_setup");
            h->ready.store(0, std::memory_order_release);
            return 1;
        }
    }

    h->magic = kMagic;
    h->num_slots = nslots;
    h->file_sectors = file_size / kSlotData;
    for (uint32_t i = 0; i < nslots; ++i) {
        Slot* s = slot_at(h, i);
        s->req_seq.store(0, std::memory_order_relaxed);
        s->done_seq.store(0, std::memory_order_relaxed);
        s->status = 0;
    }
    h->ready.store(1, std::memory_order_release);

    printf("[server] ready: shm=%s slots=%u threads=%u file=%s size=%llu base=%llu direct=%d\n",
           shm, nslots, nthreads, path, (unsigned long long)file_size,
           (unsigned long long)g_base_off, (int)direct);
    fflush(stdout);

    std::vector<std::thread> ts;
    for (uint32_t t = 0; t < nthreads; ++t) {
        uint32_t lo = t * per;
        uint32_t hi = std::min(nslots, lo + per);
        uint32_t cnt = hi > lo ? hi - lo : 0;
        if (cnt == 0) continue;
        ts.emplace_back(worker, h, lo, cnt, ctxs[t], t);
    }
    for (auto& th : ts) th.join();
    return 0;
}
