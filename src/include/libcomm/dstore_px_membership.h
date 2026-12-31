/* SPDX-License-Identifier: MulanPSL-2.0 */
#ifndef DSTORE_PX_MEMBERSHIP_H
#define DSTORE_PX_MEMBERSHIP_H

#include <fcntl.h>
#include <stdint.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* A local, operator-published snapshot for the two-slot development pair.
 * The directory is private to the database owner. Replace the file by
 * rename, never edit in place. This file conveys no storage authorization. */
namespace DstorePxMembership {
constexpr uint64_t MAX_GENERATION = UINT64_C(0x0000ffffffffffff);
constexpr uint64_t MANAGED_V1 = UINT64_C(0x4d31000000000000);
constexpr uint64_t MANAGED_F1_V1 = UINT64_C(0x4d32000000000000);
enum State { STAGE_OFFLINE, STAGE_CHECKING, STAGE_ACTIVE, STAGE_DRAINING, STAGE_INVALID };

struct View {
    uint64_t generation;
    State slots[2];

    bool Eligible() const
    {
        return slots[0] == STAGE_ACTIVE && slots[1] == STAGE_ACTIVE;
    }

    // Both endpoints must see exactly the same, single planned departure.
    bool DrainingAfter(uint64_t admitted, int retiring) const
    {
        return (retiring == 0 || retiring == 1) && admitted && admitted < MAX_GENERATION &&
            generation == admitted + 1 && slots[retiring] == STAGE_DRAINING &&
            slots[1 - retiring] == STAGE_ACTIVE;
    }

    bool CanAdvance(const View& next) const
    {
        return next.generation > generation || (next.generation == generation &&
            slots[0] == next.slots[0] && slots[1] == next.slots[1]);
    }
};

inline State ParseState(const char* value)
{
    if (strcmp(value, "ACTIVE") == 0) {
        return STAGE_ACTIVE;
    }
    if (strcmp(value, "DRAINING") == 0) {
        return STAGE_DRAINING;
    }
    if (strcmp(value, "OFFLINE") == 0) {
        return STAGE_OFFLINE;
    }
    if (strcmp(value, "CHECKING") == 0) {
        return STAGE_CHECKING;
    }
    return STAGE_INVALID;
}

inline bool Parse(char* text, size_t length, View* view)
{
    if (length == 0 || text[length - 1] != '\n' || memchr(text, 0, length) != NULL ||
        text[0] < '1' || text[0] > '9') {
        return false;
    }
    text[length - 1] = '\0';
    uint64_t gen = 0;
    while (*text >= '0' && *text <= '9') {
        gen = gen * 10 + (*text++ - '0');
        if (gen > MAX_GENERATION) {
            return false;
        }
    }
    if (*text++ != ' ') {
        return false;
    }
    char* second = strchr(text, ' ');
    if (second == NULL) {
        return false;
    }
    *second++ = '\0';
    View parsed = {gen, {ParseState(text), ParseState(second)}};
    if (parsed.slots[0] == STAGE_INVALID || parsed.slots[1] == STAGE_INVALID) {
        return false;
    }
    *view = parsed;
    return true;
}

inline bool Read(const char* path, View* view, struct stat* outStat = nullptr)
{
    char text[64];
    for (int attempt = 0; attempt < 3; ++attempt) {
        int fd = open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
        if (fd < 0) {
            return false;
        }
        struct stat before;
        bool safe = fstat(fd, &before) == 0 && S_ISREG(before.st_mode) &&
            before.st_uid == geteuid() && (before.st_mode & 07777) == 0600 &&
            before.st_size > 0 && before.st_size < static_cast<off_t>(sizeof(text));
        ssize_t size = safe ? read(fd, text, sizeof(text)) : -1;
        struct stat after;
        bool current = safe && lstat(path, &after) == 0 && after.st_dev == before.st_dev &&
            after.st_ino == before.st_ino && after.st_mode == before.st_mode &&
            after.st_uid == before.st_uid && after.st_nlink == 1 && after.st_size == size &&
            after.st_mtim.tv_sec == before.st_mtim.tv_sec && after.st_mtim.tv_nsec == before.st_mtim.tv_nsec;
        if (close(fd) != 0 || !safe) {
            return false;
        }
        if (current && size == before.st_size) {
            if (!Parse(text, static_cast<size_t>(size), view)) {
                return false;
            }
            if (outStat != nullptr) {
                *outStat = after;
            }
            return true;
        }
    }
    return false;
}

struct ReadCache {
    bool valid;
    struct stat st;
    View view;
};

/* Avoid open/fstat/read/close on unchanged membership files while preserving
 * fail-closed symlink, permission, link-count, inode and mtime/ctime checks.
 * Caller must hold publicationLock across calls sharing one ReadCache. */
inline bool ReadCached(const char* path, View* view, ReadCache* cache, bool* cacheHit = nullptr)
{
    if (cacheHit != nullptr) {
        *cacheHit = false;
    }
    if (cache != nullptr && cache->valid) {
        struct stat current = {};
        if (lstat(path, &current) == 0 &&
            S_ISREG(current.st_mode) &&
            current.st_uid == geteuid() &&
            (current.st_mode & 07777) == 0600 &&
            current.st_nlink == 1 &&
            current.st_dev == cache->st.st_dev &&
            current.st_ino == cache->st.st_ino &&
            current.st_size == cache->st.st_size &&
            current.st_mtim.tv_sec == cache->st.st_mtim.tv_sec &&
            current.st_mtim.tv_nsec == cache->st.st_mtim.tv_nsec &&
            current.st_ctim.tv_sec == cache->st.st_ctim.tv_sec &&
            current.st_ctim.tv_nsec == cache->st.st_ctim.tv_nsec) {
            *view = cache->view;
            if (cacheHit != nullptr) {
                *cacheHit = true;
            }
            return true;
        }
        cache->valid = false;
    }
    struct stat parsedStat = {};
    if (!Read(path, view, &parsedStat)) {
        if (cache != nullptr) {
            cache->valid = false;
        }
        return false;
    }
    if (cache != nullptr) {
        cache->st = parsedStat;
        cache->view = *view;
        cache->valid = true;
    }
    return true;
}
} // namespace DstorePxMembership
#endif
