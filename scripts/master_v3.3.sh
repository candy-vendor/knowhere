#!/bin/bash
set -u
B_HOST=${B_HOST:-192.168.41.52}
SSH_KEY=${SSH_KEY:-/home/DiskANN_v1/id_ed25519}
CT_A=${CT_A:-knowhere-ubs-a}
CT_B=${CT_B:-knowhere-ubs-b}
THREADS=${THREADS:-128}
SLS=${SLS:-100}
PQ_CACHE_SIZE=${PQ_CACHE_SIZE:-0}
PQ_READ_PAGE_CACHE_SIZE=${PQ_READ_PAGE_CACHE_SIZE:-0}
PAGE_CACHE_MB=${KNOWHERE_UB_PAGE_CACHE_MB:-32}
UB_ASYNC=${KNOWHERE_UB_ASYNC:-1}
NUMA_NODE=${NUMA_NODE:-0}
DATASET_A=${DATASET_A:-siftA-128-euclidean}
DATASET_B=${DATASET_B:-siftB-128-euclidean}
IDX_MB=4
PQ_MB=20
STAMP=$(date +%m%d_%H%M%S)
LOG=/home/DiskANN_v1/logs/run_p3_$STAMP
mkdir -p "$LOG" 

read -r SZ SPLIT_IDX PQSZ SPLIT_PQ < <(
    docker exec "$CT_A" bash -lc '
        IDX=/work/bench_rearrange/diskann_test/l2_index/l2_disk.index
        PQ=/work/bench_rearrange/diskann_test/l2_index/l2_pq_compressed_rearranged.bin
        
        SZ=$(stat -c %s "${IDX}.full.bak")
        SPLIT_IDX=$(( 4096 + ((SZ - 4096) / 4096 / 2) * 4096 ))
        PQSZ=$(stat -c %s "${PQ}.full.bak")
        SPLIT_PQ=$(( 4096 + ((PQSZ - 4096) / 4096 / 2) * 4096 ))
        echo "$SZ $SPLIT_IDX $PQSZ $SPLIT_PQ"
    '
)
B_IDX_SHARD=$(( 4096 + SZ - SPLIT_IDX ))
B_PQ_SHARD=$(( 4096 + PQSZ - SPLIT_PQ ))
echo "[master] Split: SZ=$SZ SPLIT_IDX=$SPLIT_IDX, PQSZ=$PQSZ SPLIT_PQ=$SPLIT_PQ B_PQ_SHARD=$B_PQ_SHARD"
echo "[master] Start A & B queries (THREADS=$THREADS PAGE_CACHE_MB=$PAGE_CACHE_MB PQ_CACHE_SIZE=$PQ_CACHE_SIZE ASYNC=$UB_ASYNC NUMA_NODE=${NUMA_NODE:-off}) ..."

docker exec -i "$CT_A" bash -s > "$LOG/A.log" 2>&1 <<EOF_A &
cd /work/bench_rearrange
source /work/build/Release/generators/conanrun.sh

CPUS=\$([ -n "$NUMA_NODE" ] && cat /sys/devices/system/node/node${NUMA_NODE}/cpulist 2>/dev/null || true)
\${CPUS:+taskset -c \$CPUS} env \
KNOWHERE_UB_ASYNC=$UB_ASYNC \
KNOWHERE_UB_PAGE_CACHE_MB=$PAGE_CACHE_MB \
KNOWHERE_UB_SHM=shm_ba KNOWHERE_UB_SIZE_MB=$IDX_MB \
KNOWHERE_UB_LOCAL_FILE=/work/bench_rearrange/diskann_test/l2_index/l2_disk.index \KNOWHERE_UB_LOCAL_BEGIN=4096 KNOWHERE_UB_LOCAL_END=$SPLIT_IDX \
KNOWHERE_UB_LOCAL_MAP_BEGIN=0 KNOWHERE_UB_LOCAL_HDR=0 \
KNOWHERE_UB_SHARD_SIZE=$SPLIT_IDX \
KNOWHERE_UB_PQ_SHM=shm_pq_ba KNOWHERE_UB_PQ_SIZE_MB=$PQ_MB \
KNOWHERE_UB_PQ_BEGIN_OFFSET=0 KNOWHERE_UB_PQ_END_OFFSET=$SPLIT_PQ \
KNOWHERE_UB_PQ_MAP_BEGIN=0 KNOWHERE_UB_PQ_HDR=0 \
KNOWHERE_UB_PQ_SHARD_SIZE=$SPLIT_PQ \
BENCH_DATASET=$DATASET_A NO_REBUILD=1 INLINE_PQ=0 REARRANGE=1 \
THREADS=$THREADS SLS=$SLS PQ_CACHE_SIZE=$PQ_CACHE_SIZE PQ_READ_PAGE_CACHE_SIZE=$PQ_READ_PAGE_CACHE_SIZE \
/work/build/Release/benchmark/benchmark_float_qps --gtest_filter=Benchmark_float_qps.TEST_AISAQ
EOF_A
PID_A=$!

ssh -i "$SSH_KEY" "$B_HOST" "docker exec -i $CT_B bash -s" > "$LOG/B.log" 2>&1 <<EOF_B &
cd /work/bench_rearrange
export LD_LIBRARY_PATH=/usr/local/ubs_mem/lib:/work/kbnew:/work/kbnew/lib

CPUS=\$([ -n "$NUMA_NODE" ] && cat /sys/devices/system/node/node${NUMA_NODE}/cpulist 2>/dev/null || true)
\${CPUS:+taskset -c \$CPUS} env \
KNOWHERE_UB_ASYNC=$UB_ASYNC \
KNOWHERE_UB_PAGE_CACHE_MB=$PAGE_CACHE_MB \
KNOWHERE_UB_SHM=shm_ab KNOWHERE_UB_SIZE_MB=$IDX_MB \
KNOWHERE_UB_LOCAL_FILE=/work/bench_rearrange/diskann_test/l2_index/l2_disk.index \
KNOWHERE_UB_LOCAL_BEGIN=$SPLIT_IDX KNOWHERE_UB_LOCAL_END=$SZ \
KNOWHERE_UB_LOCAL_MAP_BEGIN=$SPLIT_IDX KNOWHERE_UB_LOCAL_HDR=4096 \
KNOWHERE_UB_SHARD_SIZE=$B_IDX_SHARD \
KNOWHERE_UB_PQ_SHM=shm_pq_ab KNOWHERE_UB_PQ_SIZE_MB=$PQ_MB \
KNOWHERE_UB_PQ_BEGIN_OFFSET=$SPLIT_PQ KNOWHERE_UB_PQ_END_OFFSET=$PQSZ \KNOWHERE_UB_PQ_MAP_BEGIN=$SPLIT_PQ KNOWHERE_UB_PQ_HDR=4096 \
KNOWHERE_UB_PQ_SHARD_SIZE=$B_PQ_SHARD \
BENCH_DATASET=$DATASET_B NO_REBUILD=1 INLINE_PQ=0 REARRANGE=1 \
THREADS=$THREADS SLS=$SLS PQ_CACHE_SIZE=$PQ_CACHE_SIZE PQ_READ_PAGE_CACHE_SIZE=$PQ_READ_PAGE_CACHE_SIZE \
/work/kbnew/benchmark_float_qps --gtest_filter=Benchmark_float_qps.TEST_AISAQ
EOF_B
PID_B=$!
wait $PID_A; RC_A=$?
wait $PID_B; RC_B=$?
echo ""
echo "========== A (rc=$RC_A) =========="
grep -E "R@|VPS =|reads:|\[ub-page-cache\]" "$LOG/A.log"
echo "========== B (rc=$RC_B) =========="
grep -E "R@|VPS =|reads:|\[ub-page-cache\]" "$LOG/B.log"
TOTAL=$(grep -h "VPS =" "$LOG/A.log" "$LOG/B.log" | awk -F'VPS = ' '{s+=$2} END{printf "%.1f", s}')
echo "========== TOTAL VPS = $TOTAL =========="
echo "log save path: $LOG"