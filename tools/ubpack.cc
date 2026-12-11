// ubpack.cc — 通过 UBS 共享内存在节点间搬运"多文件目录"（如 DiskANN 索引目录）
//
// 用法：
//   ubpack create  <name> <size_mb>                创建共享内存对象（任一节点执行一次）
//   ubpack put     <name> <size_mb> <dir>          B 侧：目录 → 共享内存
//   ubpack get     <name> <size_mb> <outdir>       A 侧：共享内存 → 目录
//   ubpack list    <name> <size_mb>                查看清单
//   ubpack dealloc <name> <size_mb>                销毁对象
//
// 共享内存布局：
//   [0, 4096)                 pack_hdr（魔数、文件数、数据总量）
//   [4096, 4096+N*512)        pack_entry[N]（文件名、偏移、大小、校验和）
//   [DATA_OFF, ...)           各文件内容顺序拼接，DATA_OFF 向上对齐到 2MB
//
// 编译：
//   g++ -O2 -std=c++17 -o ubpack ubpack.cc -I/usr/include -L/usr/lib64 -lubsm_sdk

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cstdint>
#include <string>
#include <vector>
#include <algorithm>
#include <dirent.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/mman.h>
#include <fcntl.h>
#include <unistd.h>
#include <time.h>

#include <stdbool.h>
#include <ubs_mem.h>

static const size_t HDR_SIZE    = 4096;
static const size_t ENTRY_SIZE  = 512;
static const size_t DATA_ALIGN  = 2UL * 1024 * 1024;   // 数据区 2MB 对齐
static const size_t CHUNK       = 4UL * 1024 * 1024;   // 每次搬运 4MB
static const uint64_t FNV_INIT  = 14695981039346656037ULL;
static const char* MAGIC        = "UBPACK01";

struct pack_hdr {
    char     magic[8];
    uint32_t version;
    uint32_t file_count;
    uint64_t total_size;    // 所有文件字节数之和
    uint64_t reserved;
};

struct pack_entry {
    char     name[256];
    uint64_t offset;        // 相对 DATA_OFF 的偏移
    uint64_t size;
    uint64_t checksum;      // FNV-1a 64
    uint64_t reserved;
};

static void die(const char* what, int ret) {
    fprintf(stderr, "[FAIL] %s ret=%d\n", what, ret);
    exit(1);
}

static double now_sec() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec / 1e9;
}

static uint64_t fnv1a(const uint8_t* p, size_t n, uint64_t h) {
    for (size_t i = 0; i < n; ++i) { h ^= p[i]; h *= 1099511628211ULL; }
    return h;
}

static uint64_t align_up(uint64_t v, uint64_t a) {
    return (v + a - 1) / a * a;
}

// ---------------------------------------------------------------------------
// 共享内存 RAII
// ---------------------------------------------------------------------------
class UbMap {
 public:
    UbMap(const char* name, size_t size) : name_(name), size_(size) {
        int r = ubsmem_shmem_map(nullptr, size, PROT_READ | PROT_WRITE,
                                 MAP_SHARED, name, 0, &p_);
        if (r != UBSM_OK) die("ubsmem_shmem_map", r);
    }
    ~UbMap() { if (p_) ubsmem_shmem_unmap(p_, size_); }
    uint8_t* base() { return static_cast<uint8_t*>(p_); }
    size_t   size() const { return size_; }
 private:
    const char* name_;
    size_t size_;
    void* p_ = nullptr;
};

// ---------------------------------------------------------------------------
// 目录扫描
// ---------------------------------------------------------------------------
struct FileInfo {
    std::string name;
    uint64_t size;
};

static std::vector<FileInfo> scan_dir(const char* dir) {
    std::vector<FileInfo> files;
    DIR* d = opendir(dir);
    if (!d) { perror("opendir"); exit(1); }
    struct dirent* e;
    while ((e = readdir(d)) != nullptr) {
        if (e->d_name[0] == '.') continue;
        std::string full = std::string(dir) + "/" + e->d_name;
        struct stat st;
        if (stat(full.c_str(), &st) != 0) continue;
        if (!S_ISREG(st.st_mode)) continue;
        files.push_back({e->d_name, static_cast<uint64_t>(st.st_size)});
    }
    closedir(d);
    std::sort(files.begin(), files.end(),
              [](const FileInfo& a, const FileInfo& b) { return a.name < b.name; });
    return files;
}

static void mkdir_p(const std::string& path) {
    mkdir(path.c_str(), 0755);
}

// ---------------------------------------------------------------------------
// create / dealloc
// ---------------------------------------------------------------------------
static void cmd_create(const char* name, size_t size) {
    int r = ubsmem_shmem_allocate("default", name, size, 0600, UBSM_FLAG_NONCACHE);
    if (r == UBSM_ERR_ALREADY_EXIST) {
        printf("[OK] '%s' already exists, reuse it\n", name);
        return;
    }
    if (r != UBSM_OK) die("ubsmem_shmem_allocate", r);
    printf("[OK] created '%s' size=%zu\n", name, size);
}

static void cmd_dealloc(const char* name) {
    int r = ubsmem_shmem_deallocate(name);
    if (r != UBSM_OK) die("ubsmem_shmem_deallocate", r);
    printf("[OK] deallocated '%s'\n", name);
}

// ---------------------------------------------------------------------------
// put：目录 → 共享内存
// ---------------------------------------------------------------------------
static void cmd_put(const char* name, size_t size, const char* dir) {
    auto files = scan_dir(dir);
    if (files.empty()) { fprintf(stderr, "no files in %s\n", dir); exit(1); }

    uint64_t count = files.size();
    uint64_t data_off = align_up(HDR_SIZE + count * ENTRY_SIZE, DATA_ALIGN);
    uint64_t total = 0;
    for (auto& f : files) total += f.size;

    printf("files=%llu  data_off=%llu (%.1f MiB)  payload=%llu (%.2f GiB)  needed=%llu\n",
           (unsigned long long)count,
           (unsigned long long)data_off, data_off / 1048576.0,
           (unsigned long long)total, total / 1073741824.0,
           (unsigned long long)(data_off + total));

    if (data_off + total > size) {
        fprintf(stderr, "shared memory too small: need %llu, have %zu\n",
                (unsigned long long)(data_off + total), size);
        exit(1);
    }

    UbMap m(name, size);
    uint8_t* base = m.base();

    auto* h = reinterpret_cast<pack_hdr*>(base);
    
    memset(h, 0, HDR_SIZE);
    memcpy(h->magic, MAGIC, 8);
    h->version = 1;
    h->file_count = static_cast<uint32_t>(count);
    h->total_size = total;

    auto* ents = reinterpret_cast<pack_entry*>(base + HDR_SIZE);
    memset(ents, 0, count * ENTRY_SIZE);

    std::vector<uint8_t> buf(CHUNK);
    double t0 = now_sec();
    uint64_t written = 0;

    for (uint64_t i = 0; i < count; ++i) {
        const auto& f = files[i];
        std::string path = std::string(dir) + "/" + f.name;
        int fd = open(path.c_str(), O_RDONLY);
        if (fd < 0) { perror(path.c_str()); exit(1); }

        pack_entry& en = ents[i];
        snprintf(en.name, sizeof(en.name), "%s", f.name.c_str());
        en.offset = written;
        en.size   = f.size;

        uint8_t* dst = base + data_off + written;
        uint64_t sum = FNV_INIT;
        uint64_t got = 0;
        ssize_t n;
        while ((n = read(fd, buf.data(), CHUNK)) > 0) {
            memcpy(dst + got, buf.data(), n);
            sum = fnv1a(buf.data(), n, sum);
            got += n;
        }
        close(fd);

        if (got != f.size) {
            fprintf(stderr, "%s: size mismatch (stat=%llu read=%llu)\n",
                    f.name.c_str(), (unsigned long long)f.size, (unsigned long long)got);
            exit(1);
        }
        en.checksum = sum;
        written += got;

        printf("  [%2llu] %-40s %12llu B  csum=0x%016llx\n",
               (unsigned long long)i, f.name.c_str(),
               (unsigned long long)got, (unsigned long long)sum);
    }

    double dt = now_sec() - t0;
    printf("[OK] packed %llu bytes in %.3f s  (%.1f MB/s)\n",
           (unsigned long long)written, dt, dt > 0 ? written / 1048576.0 / dt : 0.0);
}

// ---------------------------------------------------------------------------
// get：共享内存 → 目录
// ---------------------------------------------------------------------------
static void cmd_get(const char* name, size_t size, const char* outdir) {
    UbMap m(name, size);
    uint8_t* base = m.base();

    auto* h = reinterpret_cast<pack_hdr*>(base);

    if (memcmp(h->magic, MAGIC, 8) != 0) {
        fprintf(stderr, "bad magic: not a ubpack region\n");
        exit(1);
    }

    uint64_t data_off = align_up(HDR_SIZE + (uint64_t)h->file_count * ENTRY_SIZE, DATA_ALIGN);
    auto* ents = reinterpret_cast<pack_entry*>(base + HDR_SIZE);

    mkdir_p(outdir);
    printf("files=%u  payload=%llu (%.2f GiB)  out=%s\n",
           h->file_count, (unsigned long long)h->total_size,
           h->total_size / 1073741824.0, outdir);

    std::vector<uint8_t> buf(CHUNK);
    double t0 = now_sec();
    uint64_t done = 0;
    int failures = 0;

    for (uint32_t i = 0; i < h->file_count; ++i) {
        pack_entry& en = ents[i];
        std::string path = std::string(outdir) + "/" + en.name;
        int fd = open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) { perror(path.c_str()); exit(1); }

        const uint8_t* src = base + data_off + en.offset;
        uint64_t sum = FNV_INIT;
        uint64_t left = en.size;
        while (left > 0) {
            size_t n = left > CHUNK ? CHUNK : (size_t)left;
            memcpy(buf.data(), src + (en.size - left), n);
            sum = fnv1a(buf.data(), n, sum);
            ssize_t w = write(fd, buf.data(), n);
            if (w != (ssize_t)n) { perror("write"); exit(1); }
            left -= n;
        }
        close(fd);

        int ok = (sum == en.checksum);
        if (!ok) ++failures;
        done += en.size;
        printf("  [%2u] %-40s %12llu B  csum=0x%016llx  %s\n",
               i, en.name, (unsigned long long)en.size,
               (unsigned long long)sum, ok ? "PASS" : "FAIL");
    }

    double dt = now_sec() - t0;
    printf("[%s] unpacked %llu bytes in %.3f s  (%.1f MB/s), %d/%u files failed\n",
           failures == 0 ? "OK" : "FAIL", (unsigned long long)done, dt,
           dt > 0 ? done / 1048576.0 / dt : 0.0, failures, h->file_count);
    if (failures) exit(1);
}

// ---------------------------------------------------------------------------
// list
// ---------------------------------------------------------------------------
static void cmd_list(const char* name, size_t size) {
    UbMap m(name, size);
    uint8_t* base = m.base();

    auto* h = reinterpret_cast<pack_hdr*>(base);
    if (memcmp(h->magic, MAGIC, 8) != 0) {
        fprintf(stderr, "bad magic: not a ubpack region\n");
        exit(1);
    }
    uint64_t data_off = align_up(HDR_SIZE + (uint64_t)h->file_count * ENTRY_SIZE, DATA_ALIGN);
    auto* ents = reinterpret_cast<pack_entry*>(base + HDR_SIZE);

    printf("=== ubpack region '%s' ===\n", name);
    printf("files=%u  payload=%llu B (%.2f GiB)  data_off=%llu\n",
           h->file_count, (unsigned long long)h->total_size,
           h->total_size / 1073741824.0, (unsigned long long)data_off);
    for (uint32_t i = 0; i < h->file_count; ++i) {
        printf("  [%2u] %-40s off=%12llu size=%12llu csum=0x%016llx\n",
               i, ents[i].name,
               (unsigned long long)ents[i].offset,
               (unsigned long long)ents[i].size,
               (unsigned long long)ents[i].checksum);
    }
}

// ---------------------------------------------------------------------------
int main(int argc, char** argv) {
    if (argc < 4) {
        fprintf(stderr,
                "usage:\n"
                "  %s create  <name> <size_mb>\n"
                "  %s put     <name> <size_mb> <dir>\n"
                "  %s get     <name> <size_mb> <outdir>\n"
                "  %s list    <name> <size_mb>\n"
                "  %s dealloc <name> <size_mb>\n",
                argv[0], argv[0], argv[0], argv[0], argv[0]);
        return 1;
    }

    const char* cmd  = argv[1];
    const char* name = argv[2];
    size_t size_mb   = (size_t)atoll(argv[3]);
    size_t size      = size_mb * 1024UL * 1024UL;

    if (size == 0 || (size % (4UL * 1024 * 1024)) != 0) {
        fprintf(stderr, "size_mb must be a positive multiple of 4\n");
        return 1;
    }

    ubsmem_options_t opts;
    int r = ubsmem_init_attributes(&opts);
    if (r) die("ubsmem_init_attributes", r);
    r = ubsmem_initialize(&opts);
    if (r) die("ubsmem_initialize", r);
    ubsmem_set_logger_level(3);

    if (strcmp(cmd, "create") == 0) {
        cmd_create(name, size);
    } else if (strcmp(cmd, "put") == 0 && argc >= 5) {
        cmd_put(name, size, argv[4]);
    } else if (strcmp(cmd, "get") == 0 && argc >= 5) {
        cmd_get(name, size, argv[4]);
    } else if (strcmp(cmd, "list") == 0) {
        cmd_list(name, size);
    } else if (strcmp(cmd, "dealloc") == 0) {
        cmd_dealloc(name);
    } else {
        fprintf(stderr, "unknown command or missing argument: %s\n", cmd);
        return 1;
    }

    ubsmem_finalize();
    return 0;
}
