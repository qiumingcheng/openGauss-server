#ifndef OG_DSTORE_ROW_PROTOCOL_H
#define OG_DSTORE_ROW_PROTOCOL_H
#include "protocol.h"
namespace OgDstore {
constexpr uint32_t ROW_SPACE = 16238;
constexpr char ROW_NAME[] = "og_dstore_row";
constexpr uint32_t ROW_MAGIC = 0x524F5701;
constexpr uint32_t MAX_ROW = 1024 * 1024;
enum RowOp : uint32_t { OPEN = 100, SCAN, FETCH, INSERT_ROW, UPDATE_ROW, DELETE_ROW, LOCK_ROW,
                        SAVE, ROLLBACK_TO, RELEASE_SAVE, COMMIT_TX, ABORT_TX, NEWEST, INDEX_ADD, INDEX_REMOVE, INDEX_LOOKUP, STAGE, RECOVER_COMMIT, RECOVER_ABORT };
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
static_assert(sizeof(RowCommand)==32 && sizeof(RowReply)==16, "row protocol size");
}
#endif
