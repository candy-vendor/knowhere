// ub_io_server_v3.cc —— 自适应槽大小 + SQ 无锁环形队列服务端
//
// 自动识别文件类型决定 slot_data_size：
//   - 若设置环境变量 UB_SLOT_DATA，则按指定值（4096 的倍数）
//   - 否则自动探测文件前 48 字节：若为 DiskANN 索引头 (nr=11, nc=1)，
//     读取 max_node_len 并按 4096 向上取整（128 维 -> 4096，1024 维 -> 8192）
//   - 其它文件（如 PQ 压缩文件）默认使用 4096

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cstdint>
#include <string>
#include <vector>
#include <atomic>
#include <thread>
#include <chrono>
#include <algorithm>
#include <fcntl.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <libaio.h>
#include <stdbool.h>
#include <ubs_mem.h>

#include "/work/src/index/diskann/ub_ring_proto.h"

using ubproto::RingHdr;
using ubproto::Slot;
using ubproto::kMagic;

static const uint64_t kBatchPrint = 10000;
static int g_fd = -1;
static uint64_t g_base_off = 0;
static uint64_t g_hdr = 0;

static inline uint64_t map_off(uint64_t x) {
    if (g_hdr != 0 && x < g_hdr) return x;
    return x - g_base_off + g_hdr;
}

static void die(const char* what, int ret) {
    fprintf(stderr, "[FAIL] %s ret=%d\n", what, ret);
    exit(1);
}

// 自动嗅探文件的最优单槽数据区大小（4096 的整数倍）
static uint32_t detect_slot_data_size(const char* path) {
    if (const char* env_s = std::getenv("UB_SLOT_DATA")) {
        uint32_t v = (uint32_t)atoi(env_s);
        if (v >= 4096 && (v % 4096) == 0 && v <= ubproto::kMaxSlotData) return v;
    }
    int fd = open(path, O_RDONLY);
    if (fd >= 0) {
        uint8_t buf[64] = {0};
        ssize_t n = pread(fd, buf, sizeof(buf), 0);
        close(fd);
        if (n >= 48) {
            uint32_t nr = 0, nc = 0;
            uint64_t max_node_len = 0;
            memcpy(&nr, buf + 0, 4);
            memcpy(&nc, buf + 4, 4);
            memcpy(&max_node_len, buf + 32, 8);
            // DiskANN 索引文件元数据特征：nr == 11 && nc == 1
            if (nr == 11 && nc == 1 && max_node_len > 0 && max_node_len <= ubproto::kMaxSlotData) {
                uint32_t aligned = (uint32_t)(((max_node_len + 4095) / 4096) * 4096);
                return std::max<uint32_t>(4096, aligned);
            }
        }
    }
    return ubproto::kDefaultData;  // 默认 4096
}

static void worker(RingHdr* h, uint32_t max_batch, io_context_t ctx, uint32_t tid) {
    const uint32_t slot_data_cap = h->slot_data_size;
    std::vector<struct iocb> iocbs(max_batch);
    std::vector<struct iocb*> iocb_ptrs(max_batch);
    std::vector<struct io_event> events(max_batch);
    std::vector<void*> bounce(max_batch, nullptr);
    for (uint32_t i = 0; i < max_batch; ++i) {
        if (posix_memalign(&bounce[i], 4096, slot_data_cap) != 0) {
            fprintf(stderr, "[t%u] posix_memalign failed\n", tid);
            return;
        }
    }

    std::vector<uint32_t> free_b(max_batch);
    for (uint32_t i = 0; i < max_batch; ++i) free_b[i] = max_batch - 1 - i;
    std::vector<uint32_t> b_to_slot(max_batch, 0);

    uint32_t inflight_cnt = 0;
    uint64_t served = 0, bytes = 0, fail_log = 0;

    for (;;) {
        uint32_t n = 0;
        while (!free_b.empty()) {
            uint32_t sid = 0;
            if (!ubproto::sq_try_pop_worker(h, tid, &sid)) break;

            Slot* s = ubproto::slot_at(h, sid);
            uint64_t rq = s->req_seq.load(std::memory_order_acquire);
            uint32_t len = std::min<uint32_t>(s->len, slot_data_cap);
            s->len = len;
            s->reserved = rq;

            uint32_t b_idx = free_b.back();
            free_b.pop_back();
            b_to_slot[b_idx] = sid;

            io_prep_pread(&iocbs[n], g_fd, bounce[b_idx], len, (long long)map_off(s->offset));
            iocbs[n].data = (void*)(uintptr_t)b_idx;
            iocb_ptrs[n] = &iocbs[n];
            ++n;
        }

        if (n > 0) {
            int submitted = io_submit(ctx, (long)n, iocb_ptrs.data());
            if (submitted > 0) {
                inflight_cnt += (uint32_t)submitted;
                for (int k = submitted; k < (int)n; ++k) {
                    uint32_t b_idx = (uint32_t)(uintptr_t)iocb_ptrs[k]->data;
                    uint32_t sid = b_to_slot[b_idx];
                    free_b.push_back(b_idx);
                    ubproto::sq_publish(h, sid);
                }
            } else {
                for (uint32_t k = 0; k < n; ++k) {
                    uint32_t b_idx = (uint32_t)(uintptr_t)iocb_ptrs[k]->data;
                    uint32_t sid = b_to_slot[b_idx];
                    free_b.push_back(b_idx);
                    ubproto::sq_publish(h, sid);
                }
                if (fail_log < 10) {
                    ++fail_log;
                    fprintf(stderr, "[t%u] io_submit err=%d\n", tid, submitted);
                }
            }
        }

        if (inflight_cnt == 0) {
            std::this_thread::sleep_for(std::chrono::microseconds(20));
            continue;
        }

        int got = io_getevents(ctx, 1, (int)inflight_cnt, events.data(), nullptr);
        if (got < 0) { perror("io_getevents"); continue; }

        for (int k = 0; k < got; ++k) {
            uint32_t b_idx = (uint32_t)(uintptr_t)events[k].data;
            uint32_t sid = b_to_slot[b_idx];
            Slot* s = ubproto::slot_at(h, sid);
            long res = (long)events[k].res;

            if (res >= 0) {
                if (res > 0) memcpy(s->data, bounce[b_idx], (size_t)res);
                if ((uint32_t)res < s->len) memset(s->data + res, 0, s->len - (uint32_t)res);
                s->status = 0;
            } else {
                s->status = -1;
                if (fail_log < 10) {
                    ++fail_log;
                    fprintf(stderr, "[t%u] read fail off=%llu len=%u res=%ld\n",
                            tid, (unsigned long long)s->offset, s->len, res);
                }
            }
            s->done_seq.store(s->reserved, std::memory_order_release);
            free_b.push_back(b_idx);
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
        fprintf(stderr, "usage: %s <shm> <size_mb> <file> (env UB_SLOTS/UB_THREADS/UB_SLOT_DATA/UB_DIRECT/UB_BASE_OFFSET/UB_HDR)\n", argv[0]);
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
    if (nthreads > 30) nthreads = 30;

    uint32_t slot_data_size = detect_slot_data_size(path);
    size_t need = ubproto::required_shm_bytes(nslots, slot_data_size);
    if (size < need) {
        fprintf(stderr, "[v3] shm too small: have %.2f MiB, need %.2f MiB for %u slots (slot_data=%u)\n",
                size / 1048576.0, need / 1048576.0, nslots, slot_data_size);
        return 1;
    }

    const char* direct_env = std::getenv("UB_DIRECT");
    bool want_direct = (direct_env != nullptr) && (std::string(direct_env) == "1");
    int fd = -1;
    bool direct = false;
    if (want_direct) {
        fd = open(path, O_RDONLY | O_DIRECT);
        if (fd >= 0) direct = true;
        else fprintf(stderr, "[warn] O_DIRECT failed, fallback buffered\n");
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

    RingHdr* h = static_cast<RingHdr*>(base);

    uint32_t batch_per_thread = std::min<uint32_t>(128, std::max<uint32_t>(32, nslots / nthreads));
    std::vector<io_context_t> ctxs(nthreads, 0);
    for (uint32_t t = 0; t < nthreads; ++t) {
        if (io_setup(batch_per_thread, &ctxs[t]) != 0) {
            perror("io_setup");
            h->ready.store(0, std::memory_order_release);
            return 1;
        }
    }

    h->ready.store(0, std::memory_order_relaxed);
    h->file_size = file_size;
    h->num_slots = nslots;
    h->num_workers = nthreads;
    h->magic = kMagic;
    h->slot_data_size = slot_data_size;
    h->slot_stride = 4096 + slot_data_size;
    h->flags = 0;
    for (uint32_t w = 0; w < 30; ++w) {
        h->qmeta[w].tail.store(0, std::memory_order_relaxed);
        h->qmeta[w].head = 0;
        std::atomic<uint32_t>* sub = ubproto::sub_ring_at(h, w);
        for (uint32_t i = 0; i < ubproto::kSubRingCap; ++i) {
            sub[i].store(0, std::memory_order_relaxed);
        }
    }
    for (uint32_t i = 0; i < nslots; ++i) {
        Slot* s = ubproto::slot_at(h, i);
        s->req_seq.store(0, std::memory_order_relaxed);
        s->done_seq.store(0, std::memory_order_relaxed);
        s->busy.store(0, std::memory_order_relaxed);
        s->status = 0;
    }
    h->ready.store(1, std::memory_order_release);

    printf("[server-v3] ready: shm=%s slots=%u threads=%u slot_data=%u stride=%u need=%.2fMiB file=%s size=%llu base=%llu hdr=%llu direct=%d\n",
           shm, nslots, nthreads, h->slot_data_size, h->slot_stride,
           need / 1048576.0, path, (unsigned long long)file_size,
           (unsigned long long)g_base_off, (unsigned long long)g_hdr, (int)direct);
    fflush(stdout);

    std::vector<std::thread> ts;
    for (uint32_t t = 0; t < nthreads; ++t) {
        ts.emplace_back(worker, h, batch_per_thread, ctxs[t], t);
    }
    for (auto& th : ts) th.join();
    return 0;
}
