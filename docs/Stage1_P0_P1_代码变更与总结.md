# 第一阶段（P0′ + P1）代码变更与实验总结

## 一、阶段目标与达成结果
- **P0′（基线摸底与除虫）**：验证 1024 维索引与 PQ 物理布局公式（`chunks=512`，`max_node_len=4356B -> 8192B`）；定位并修复小 `PQ_CACHE_SIZE` 在图 BFS `level: 3` 的槽耗尽自死锁 Bug 与原版 DiskANN 每 129 个缓存向量漏读 1 个的 Bug。
- **P1（协议层 v3.1 升级）**：将 v2 全表扫槽协议升级为 **自适应槽大小（4096B/8192B 自动嗅探）+ 分片单消费者无锁 SQ 环（Per-Worker Sharded Ring）+ 客户端 thread_local 选槽**。
- **性能提升**：128 线程无缓存下，A 节点吞吐从 v2 的 `384.6 VPS` 提升至 **`507.7 VPS`（+32.0%）**，B 节点（带 10MB 热点缓存）达 **`479.8 VPS`**，召回率 `0.9183 / 0.9222` 零损失。

---

## 二、新增文件清单（2 个）

### 1. `src/index/diskann/ub_ring_proto.h`（及 `thirdparty/DiskANN/include/diskann/ub_ring_proto.h`）
- **作用**：客户端与服务端共享的 v3.1 协议头文件（魔数 `0x55425234 "UBR4"`）。
- **核心设计**：
  - `RingHdr`：位于偏移 `[0, 4096)`，记录动态 `slot_data_size`、`slot_stride = 4096 + slot_data_size`、`num_workers` 及 30 个工作线程独立的头尾游标 `WorkerRingMeta qmeta[30]`（每个游标独占 64B cache line）。
  - 子环数组 `sub_ring_at(h, wid)`：位于偏移 `[4096, 69632)`，每个工作线程独占 512 个 `atomic<uint32_t>` 环槽。
  - `Slot` 数组：位于偏移 `69632` 起，按运行时步长 `slot_stride` 寻址，头部固定 4096B，数据区 `data` 按 `slot_data_size` 自适应（128 维/PQ 为 4096B，1024 维为 8192B）。
  - `sq_publish(h, slot_id)`：客户端按 `wid = slot_id % h->num_workers` 路由到对应子环，`tail.fetch_add(1)` 抢位后单次原子写入 `slot_id + 1`（0 表示空）。
  - `sq_try_pop_worker(h, wid, &slot_id)`：服务端第 `wid` 号线程专属消费函数，无需 CAS 抢头指针，读取后清零并推进 `head++`，彻底消除跨 UB 原子 CAS 风暴。

### 2. `ub_io_server_v3.cc`（编译为 `ub_io_server_v3`）
- **作用**：v3.1 多线程异步 I/O 服务端。
- **核心设计**：
  - `detect_slot_data_size(path)`：启动时自动预读文件前 48 字节，若检测到 DiskANN 索引头 (`nr==11 && nc==1`)，则按 `max_node_len` 向上取整至 4096 倍数自动设置 `slot_data_size`（可通过环境变量 `UB_SLOT_DATA` 覆盖）。
  - `worker()`：通过 `sq_try_pop_worker` O(1) 取出待处理 `sid`，使用 `free_b` 索引栈动态绑定本地 `bounce` 对齐缓冲区与槽号 `b_to_slot[b_idx] = sid`，调用 `io_submit` 批量提交，`io_getevents(ctx, 1, ...)` 非屏障收割后 `memcpy` 回填（短读自动补 0）并发布 `done_seq`。

---

## 三、修改文件清单（3 个）

### 1. `src/index/diskann/ub_aligned_file_reader_v2.h`
- 接入 `ub_ring_proto.h`，`open()` 时从 `RingHdr` 动态获取 `nslots_` 与 `slot_data_size_`。
- `read()` 中增加 `kRemoteRound = 64` 分轮提交与 `drain_pending()` 收割机制，防止单次请求数（如 BFS 阶段 `block_size=1024`）超过总槽数导致自死锁。
- 每次提交槽请求后调用 `ubproto::sq_publish(hdr_, sid)`。
- `claim_slot()` 中将全局原子 `next_.fetch_add` 替换为 `static thread_local uint32_t tl_next`，消除多线程选槽争用。

### 2. `thirdparty/DiskANN/include/diskann/ub_pq_remote.h`
- 接入 `ub_ring_proto.h`，`init()` 时从 `RingHdr` 动态获取 `nslots_` 与 `slot_data_size_`。
- `do_round()` 提交时调用 `ubproto::sq_publish(hdr_, sid)`。
- `claim()` 中将全局 `next_.fetch_add` 替换为 `thread_local tl_next`。

### 3. `thirdparty/DiskANN/src/pq_flash_aisaq_index.cpp`
- **位置 1（第 831~845 行）**：修复 `aisaq_load_pq_cache()` BFS 模式每满 `max_vec_read_size (128)` 刷盘重置 `count = 0` 时漏掉当前 `iter` 向量的 Bug。
- **位置 2（第 982 行）**：支持 `KNOWHERE_UB_SHARD_SIZE` 环境变量覆盖分片后的索引文件尺寸校验。

### 4. 其它保留的基礎修改（前期已完成）
- `src/index/diskann/diskann_aisaq.cc`：根据 `KNOWHERE_UB_SHM` 选择 `UbAlignedFileReader`。
- `thirdparty/DiskANN/src/aisaq_pq_reader.cpp`：支持 `ubpq_map_off` 本地偏移映射、`KNOWHERE_UB_PQ_SHARD_SIZE` 尺寸校验及远程 PQ 分流。
- `benchmark/hdf5/benchmark_float_qps.cpp`：支持 `NO_REBUILD=1` 跳过建图。
