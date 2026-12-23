// Private local protocol. Both endpoints run on the same host and build.
#ifndef OG_DSTORE_PROTOCOL_H
#define OG_DSTORE_PROTOCOL_H
#include <stdint.h>
namespace OgDstore {
constexpr uint32_t SPACE = 16237; // below FirstNormalObjectId, only in pg_tablespace
constexpr char NAME[] = "og_dstore";
constexpr char SOCKET_NAME[] = ".og_dstore.sock";
constexpr uint32_t MAGIC = 0x44475301;
constexpr uint32_t PAGE_BYTES = 8192;
enum Operation : uint32_t { CREATE = 1, EXISTS, EXTEND, READ, WRITE, SIZE, TRUNCATE, UNLINK, SYNC, REDO_CREATE };
struct File {
    uint32_t db;
    uint32_t rel;
    int32_t fork;
    bool operator<(const File &other) const
    {
        if (db != other.db) return db < other.db;
        if (rel != other.rel) return rel < other.rel;
        return fork < other.fork;
    }
};
struct Request {
    uint64_t system;
    uint32_t magic;
    Operation op;
    File file;
    uint32_t block;
};
struct Response {
    uint32_t magic;
    uint32_t error;
    uint32_t value;
};
static_assert(sizeof(Request) == 32 && sizeof(Response) == 12, "DStore wire format");
}
#endif
