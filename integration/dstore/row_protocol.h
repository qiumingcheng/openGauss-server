#ifndef OG_DSTORE_ROW_PROTOCOL_H
#define OG_DSTORE_ROW_PROTOCOL_H
#include "protocol.h"
namespace OgDstore {
constexpr uint32_t ROW_SPACE = 16238;
constexpr char ROW_NAME[] = "og_dstore_row";
constexpr uint32_t ROW_MAGIC = 0x524F5701;
constexpr uint32_t SHM_MAGIC = 0x524F5702;
constexpr uint32_t PAGE_PERSIST_MAGIC = 0x44475302;
constexpr uint32_t MAX_ROW = 1024 * 1024;
constexpr uint32_t SHM_DATA_BYTES = 1024 * 1024 + 8192;
// Distinct error code for index unique violations (never collides with HeapHandlerFailureReason 1..15)
constexpr int32_t ROW_ERR_UNIQUE = 1001;

// High-bit flags carried in RowCommand::param
constexpr uint32_t FLAG_FRESH           = (1u << 31);
constexpr uint32_t FLAG_BEGIN_TX        = (1u << 30);
constexpr uint32_t FLAG_ISO_RR          = (1u << 29);
constexpr uint32_t FLAG_SYNC_OFF        = (1u << 28);
constexpr uint32_t FLAG_PURE_AUTO       = (1u << 27);
constexpr uint32_t FLAG_AND_COMMIT_PURE = (1u << 26);
constexpr uint32_t FLAG_SKIP_JOURNAL    = (1u << 25);
constexpr uint32_t FLAG_DEFER_IDX       = (1u << 24);
constexpr uint32_t FLAG_MASK_HIGH       = 0xFF000000u;
constexpr uint32_t FLAG_UNIQUE_IDX      = (1u << 23);
constexpr uint32_t FLAG_REFRESH_SNAP    = (1u << 22);

enum RowOp : uint32_t {
    OPEN = 100,
    SCAN,
    FETCH,
    INSERT_ROW,
    UPDATE_ROW,
    DELETE_ROW,
    LOCK_ROW,
    SAVE,
    ROLLBACK_TO,
    RELEASE_SAVE,
    COMMIT_TX,
    ABORT_TX,
    NEWEST,
    INDEX_ADD,
    INDEX_REMOVE,
    INDEX_LOOKUP,
    STAGE,
    RECOVER_COMMIT,
    RECOVER_ABORT,
    // Wave 1 high-performance fused & persistent opcodes
    SCAN_MORE,
    SCAN_CLOSE,
    INDEX_LOOKUP_ROWS,
    INDEX_LOOKUP_MORE,
    INDEX_LOOKUP_CLOSE,
    INSERT_FUSED,
    INSERT_BATCH,
    UPDATE_FUSED,
    DELETE_FUSED,
    INDEX_ADD_BATCH,
    COMMIT_PURE,
    COMMIT_RO,
    ABORT_KEEP,
    PING_BIND,
    INDEX_BUILD_FAST
};

struct RowCommand {
    uint64_t tid;
    RowOp op;
    uint32_t db;
    uint32_t rel;
    uint32_t cid;
    uint32_t bytes;
    uint32_t param;
};

struct RowReply {
    uint64_t tid;
    uint32_t bytes;
    int32_t code;
};

struct IndexKeySpec {
    uint32_t idx_rel;
    uint32_t flags;   // 0x100=unique, 0x200=isnull
    int64_t key;
};

struct IndexUpdateSpec {
    uint32_t idx_rel;
    uint32_t flags;   // 0x100=unique, 0x200=old_null, 0x400=new_null, 0x800=key_changed
    int64_t old_key;
    int64_t new_key;
};

struct LookupKeySpec {
    uint32_t strategy; // 1..5
    uint32_t flags;    // 0x200=isnull
    int64_t value;
};

struct LookupRowsHdr {
    uint32_t heap_rel;
    uint32_t nkeys;
    uint32_t backward;
    uint32_t max_rows; // 0 = unlimited, >0 = stop initial chunk after max_rows live tuples
    LookupKeySpec keys[4];
};

struct BatchIndexEntry {
    uint64_t tid;
    int64_t key;
    uint32_t flags;    // 0x100=unique, 0x200=isnull
    uint32_t pad;
};

struct PackedRowHdr {
    uint64_t tid;
    uint32_t len;
    uint32_t pad;
};

struct BatchInsertRowHdr {
    uint32_t tup_len;
    uint32_t nidx;
};

struct IndexBuildFastHdr {
    uint32_t heap_rel;
    uint32_t is_unique;
    int32_t attno;
    int32_t attcacheoff;
    uint32_t atttypid;
    uint32_t off_infomask;
    uint32_t off_hoff;
    uint32_t off_bits;
};

struct alignas(64) ShmChannel {
    uint32_t req_seq;
    uint32_t worker_sleeping;
    uint32_t pad0[14];
    uint32_t resp_seq;
    uint32_t client_sleeping;
    uint32_t closed;
    uint32_t req_len;
    uint32_t resp_len;
    uint32_t resp_more;
    uint32_t spin_limit;
    uint32_t pad1[9];
    RowCommand cmd;
    RowReply reply;
    uint32_t pad2[4];
    uint8_t data[SHM_DATA_BYTES];
};

static_assert(sizeof(RowCommand) == 32 && sizeof(RowReply) == 16, "row protocol size");
static_assert(sizeof(IndexKeySpec) == 16 && sizeof(IndexUpdateSpec) == 24, "index spec size");
static_assert(sizeof(PackedRowHdr) == 16 && sizeof(BatchIndexEntry) == 24, "packed row size");
static_assert(sizeof(IndexBuildFastHdr) == 32, "index build fast hdr size");
}
#endif
