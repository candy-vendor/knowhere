// ub_ring_proto.h —— UB 共享内存 I/O 协议 v3.1（自适应槽大小 + 分片单消费者无锁 SQ 环）

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>

namespace ubproto {

static constexpr uint32_t kMagic        = 0x55425234;  // "UBR4"
static constexpr uint32_t kDefaultData  = 4096;
static constexpr uint32_t kMaxSlotData  = 65536;
static constexpr uint32_t kMaxWorkers   = 32;          // 最大支持 32 个服务端工作线程各自独占队列
static constexpr uint32_t kSubRingCap   = 512;         // 每个工作线程的队列容量（32 * 512 = 16384）
static constexpr uint32_t kSubRingMask  = kSubRingCap - 1;
static constexpr size_t   kSlotOff      = 4096 + kMaxWorkers * kSubRingCap * sizeof(uint32_t); // 69632 (68KB)

// 单个分片队列游标（独占 2 个 64B cache line，彻底隔离不同工作线程）
struct alignas(64) WorkerRingMeta {
    alignas(64) std::atomic<uint64_t> tail;  // 客户端 fetch_add
    alignas(64) uint64_t head;               // ★ 服务端单线程独占消费，无需 atomic CAS！
};

struct alignas(4096) Slot {
    alignas(64) std::atomic<uint64_t> req_seq;
    alignas(64) std::atomic<uint64_t> done_seq;
    alignas(64) std::atomic<uint32_t> busy;
    uint32_t client_id;
    uint64_t offset;
    uint32_t len;
    int32_t  status;
    uint64_t reserved;
    uint64_t tag;
    uint8_t  pad[4096 - 64 * 3 - 40];
    alignas(4096) uint8_t data[4096];
};

static_assert(offsetof(Slot, data) == 4096, "Slot::data must start at offset 4096");

struct alignas(4096) RingHdr {
    alignas(64) std::atomic<uint64_t> ready;
    uint64_t file_size;
    uint32_t num_slots;
    uint32_t num_workers;     // 服务端实际启动的工作线程数（1..32）
    uint32_t magic;
    uint32_t slot_data_size;
    uint32_t slot_stride;
    uint32_t flags;

    // 32 个工作线程各自独立的头尾游标（32 * 128B = 4096B，刚好放满 RingHdr 剩余空间或紧随其后）
    WorkerRingMeta qmeta[30]; // 前 64B 为 Hdr 基本信息，后 30 * 128B = 3840B 放 30 个队列元数据
};

static_assert(sizeof(RingHdr) == 4096, "RingHdr must be 4096 bytes");

// 第 wid 号工作线程的环形数组首地址（每个环 512 个 atomic<uint32_t>，值 0=空，>0 为 sid+1）
inline std::atomic<uint32_t>* sub_ring_at(RingHdr* h, uint32_t wid) {
    return reinterpret_cast<std::atomic<uint32_t>*>(
        reinterpret_cast<char*>(h) + 4096 + static_cast<size_t>(wid) * kSubRingCap * sizeof(uint32_t));
}

inline Slot* slot_at(RingHdr* h, uint32_t i) {
    return reinterpret_cast<Slot*>(
        reinterpret_cast<char*>(h) + kSlotOff + static_cast<size_t>(i) * h->slot_stride);
}

inline size_t required_shm_bytes(uint32_t nslots, uint32_t slot_data_size) {
    size_t stride = 4096 + static_cast<size_t>(slot_data_size);
    return kSlotOff + static_cast<size_t>(nslots) * stride;
}

// 客户端发布：按 sid % num_workers 路由到对应工作线程的子环，单次原子写 (sid + 1)
inline void sq_publish(RingHdr* h, uint32_t slot_id) {
    uint32_t wid = slot_id % h->num_workers;
    std::atomic<uint32_t>* ring = sub_ring_at(h, wid);
    uint64_t pos = h->qmeta[wid].tail.fetch_add(1, std::memory_order_relaxed);
    std::atomic<uint32_t>& cell = ring[pos & kSubRingMask];
    while (cell.load(std::memory_order_acquire) != 0) {
        std::this_thread::yield();
    }
    cell.store(slot_id + 1, std::memory_order_release);
}

// 服务端第 wid 号工作线程专属消费：零 CAS 争用，单次读取 + 清零
inline bool sq_try_pop_worker(RingHdr* h, uint32_t wid, uint32_t* out_slot_id) {
    std::atomic<uint32_t>* ring = sub_ring_at(h, wid);
    uint64_t head = h->qmeta[wid].head;
    std::atomic<uint32_t>& cell = ring[head & kSubRingMask];
    uint32_t val = cell.load(std::memory_order_acquire);
    if (val == 0) return false;
    *out_slot_id = val - 1;
    cell.store(0, std::memory_order_release);
    h->qmeta[wid].head = head + 1;
    return true;
}

}  // namespace ubproto
