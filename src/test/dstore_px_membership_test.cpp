/* SPDX-License-Identifier: MulanPSL-2.0
 * Standalone check: c++ -std=c++11 -Isrc/include src/test/dstore_px_membership_test.cpp
 */
#include "libcomm/dstore_px_membership.h"
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <string>

namespace member = DstorePxMembership;

template <size_t N>
static bool Parse(const char (&line)[N], member::View& view)
{
    char buf[N];
    memcpy(buf, line, N);
    return member::Parse(buf, N - 1, &view);
}

static void TestGeneration()
{
    member::View view = {};
    assert(Parse("1 ACTIVE ACTIVE\n", view) && view.Eligible() && view.CanAdvance(view));
    member::View next = {};
    assert(Parse("1 ACTIVE OFFLINE\n", next) && !next.Eligible() && !view.CanAdvance(next));
    assert(Parse("2 DRAINING ACTIVE\n", next) && !next.Eligible() && view.CanAdvance(next));
    assert(!next.CanAdvance(view));
    assert(next.DrainingAfter(1, 0) && !next.DrainingAfter(1, 1));
    assert(!next.DrainingAfter(0, 0) && !next.DrainingAfter(2, 0));
    assert(!next.DrainingAfter(1, -1) && !next.DrainingAfter(1, 2));
    assert(Parse("3 ACTIVE DRAINING\n", next) && next.DrainingAfter(2, 1));
    assert(!next.DrainingAfter(1, 1) && !next.DrainingAfter(2, 0));
    assert(Parse("3 DRAINING DRAINING\n", next) && !next.DrainingAfter(2, 1));
    assert(Parse("3 ACTIVE OFFLINE\n", next) && !next.DrainingAfter(2, 1));
    assert(Parse("281474976710655 ACTIVE CHECKING\n", next) && !next.Eligible());
    assert(next.generation == member::MAX_GENERATION);
    assert(!Parse("281474976710656 ACTIVE ACTIVE\n", view));
    assert(!Parse("0 ACTIVE ACTIVE\n", view));
    assert(!Parse("01 ACTIVE ACTIVE\n", view));
    assert(!Parse("-1 ACTIVE ACTIVE\n", view));
    assert(!Parse("", view));
    assert(!Parse("1\n", view));
    assert(!Parse("1 ACTIVE\n", view));
    assert(!Parse("1 ACTIVE INVALID\n", view));
    assert(!Parse("1 ACTIVE ACTIVE", view));
    assert(!Parse("1 ACTIVE ACTIVE\0\n", view));
    assert(!Parse("1 ACTIVE ACTIVE\n2 ACTIVE ACTIVE\n", view));
    assert(view.generation == 1 && view.Eligible());
}

static void TestPublication()
{
    char dir[] = "/tmp/dstore-px-member-XXXXXX";
    assert(mkdtemp(dir) != NULL);
    const std::string first = std::string(dir) + "/first";
    const std::string second = std::string(dir) + "/second";
    const char* file = first.c_str();
    const char* alias = second.c_str();
    member::View view = {};
    assert(!member::Read(file, &view));
    int fd = open(file, O_WRONLY | O_CREAT | O_EXCL, 0600);
    const char data[] = "12 ACTIVE DRAINING\n";
    assert(fd >= 0 && fchmod(fd, 0600) == 0);
    assert(write(fd, data, sizeof(data) - 1) == static_cast<ssize_t>(sizeof(data) - 1));
    assert(close(fd) == 0);
    assert(member::Read(file, &view) && view.generation == 12 && !view.Eligible());
    assert(symlink(file, alias) == 0 && !member::Read(alias, &view) && unlink(alias) == 0);
    assert(link(file, alias) == 0 && !member::Read(file, &view) && unlink(alias) == 0);
    assert(chmod(file, 0644) == 0 && !member::Read(file, &view));
    assert(chmod(file, 0600) == 0 && truncate(file, 64) == 0 && !member::Read(file, &view));
    assert(unlink(file) == 0 && mkfifo(file, 0600) == 0 && !member::Read(file, &view));
    assert(unlink(file) == 0 && rmdir(dir) == 0);
}

static void TestCachedPublication()
{
    char dir[] = "/tmp/dstore-px-member-cache-XXXXXX";
    assert(mkdtemp(dir) != NULL);
    const std::string file = std::string(dir) + "/members";
    const std::string next = std::string(dir) + "/members.next";
    const std::string alias = std::string(dir) + "/alias";

    auto publish = [](const std::string& tmpPath, const std::string& targetPath, const char* content) {
        int fd = open(tmpPath.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0600);
        assert(fd >= 0 && fchmod(fd, 0600) == 0);
        const size_t len = strlen(content);
        assert(write(fd, content, len) == static_cast<ssize_t>(len));
        assert(close(fd) == 0);
        assert(rename(tmpPath.c_str(), targetPath.c_str()) == 0);
    };

    member::ReadCache cache = {};
    member::View view = {};
    bool hit = true;

    // Missing file fails closed and leaves cache invalid.
    assert(!member::ReadCached(file.c_str(), &view, &cache, &hit) && !hit && !cache.valid);

    // Initial valid publish populates cache; subsequent read hits cache without reopen.
    publish(next, file, "10 ACTIVE ACTIVE\n");
    assert(member::ReadCached(file.c_str(), &view, &cache, &hit) && !hit && cache.valid);
    assert(view.generation == 10 && view.Eligible());
    view = {};
    assert(member::ReadCached(file.c_str(), &view, &cache, &hit) && hit && cache.valid);
    assert(view.generation == 10 && view.Eligible());

    // Atomic rename changes st_ino -> immediate cache miss and fresh parse.
    publish(next, file, "11 ACTIVE DRAINING\n");
    assert(member::ReadCached(file.c_str(), &view, &cache, &hit) && !hit && cache.valid);
    assert(view.generation == 11 && !view.Eligible() && view.DrainingAfter(10, 1));
    assert(member::ReadCached(file.c_str(), &view, &cache, &hit) && hit && view.generation == 11);

    // Permission tamper (chmod 0644) invalidates cache and fails closed.
    assert(chmod(file.c_str(), 0644) == 0);
    assert(!member::ReadCached(file.c_str(), &view, &cache, &hit) && !hit && !cache.valid);
    assert(chmod(file.c_str(), 0600) == 0);
    assert(member::ReadCached(file.c_str(), &view, &cache, &hit) && !hit && cache.valid && view.generation == 11);

    // Hardlink (st_nlink == 2) invalidates cache and fails closed.
    assert(link(file.c_str(), alias.c_str()) == 0);
    assert(!member::ReadCached(file.c_str(), &view, &cache, &hit) && !hit && !cache.valid);
    assert(unlink(alias.c_str()) == 0);
    assert(member::ReadCached(file.c_str(), &view, &cache, &hit) && !hit && cache.valid && view.generation == 11);

    // Symlink to the exact same inode must fail closed via lstat.
    assert(symlink(file.c_str(), alias.c_str()) == 0);
    assert(!member::ReadCached(alias.c_str(), &view, &cache, &hit) && !hit && !cache.valid);
    assert(unlink(alias.c_str()) == 0);
    assert(member::ReadCached(file.c_str(), &view, &cache, &hit) && !hit && cache.valid);

    // Truncation changes st_size -> invalidates cache and fails closed.
    assert(truncate(file.c_str(), 64) == 0);
    assert(!member::ReadCached(file.c_str(), &view, &cache, &hit) && !hit && !cache.valid);

    // Repopulate then unlink -> ENOENT fails closed and invalidates cache.
    publish(next, file, "12 ACTIVE ACTIVE\n");
    assert(member::ReadCached(file.c_str(), &view, &cache, &hit) && !hit && cache.valid && view.generation == 12);
    assert(unlink(file.c_str()) == 0);
    assert(!member::ReadCached(file.c_str(), &view, &cache, &hit) && !hit && !cache.valid);
    assert(rmdir(dir) == 0);
}

int main()
{
    TestGeneration();
    TestPublication();
    TestCachedPublication();
    puts("PASS DStore PX membership parsing, ordering, publication and stat-cached ReadCached");
}
