#!/usr/bin/env python3
"""Exercise unified carriers on an isolated gaussdb, using two empty databases."""

import argparse
import os
from pathlib import Path
import secrets
import shlex
import subprocess
import tempfile
import time


def sql(database, statement):
    result = subprocess.run(
        ["gsql", "-X", "-Atq", "-v", "ON_ERROR_STOP=1", "-d", database, "-c", statement],
        text=True, capture_output=True, check=False, timeout=30,
    )
    if result.returncode:
        raise RuntimeError(result.stderr)
    return result.stdout.strip()


def check(name, got, expected):
    if got != expected:
        raise AssertionError(f"{name}: expected {expected!r}, got {got!r}")
    print(f"PASS {name}", flush=True)


def rejects(database, name, statement, message):
    try:
        sql(database, statement)
    except RuntimeError as error:
        if message not in str(error):
            raise
    else:
        raise AssertionError(f"{name}: statement unexpectedly succeeded")
    print(f"PASS {name}", flush=True)


def start_table(database, root, owner, version):
    sql(database, f"CREATE EXTENSION og_lake VERSION '{version}'")
    sql(database, f"SELECT og_lake.configure_internal_owner('{owner}')")
    escaped = str(root).replace("'", "''")
    sql(database, f"SELECT og_lake.create_catalog('lake_srv','lake_meta','{escaped}',NULL)")
    sql(database, "CREATE FOREIGN TABLE records (id int, val int) SERVER lake_srv "
                  "OPTIONS(binding_mode 'create',lake_schema 'main')")


def rows(database):
    return sql(database, "SELECT id,val FROM records ORDER BY id")


def snapshot(database):
    return int(sql(database, "SELECT max(snapshot_id) FROM lake_meta.ducklake_snapshot"))


def historical(database, version):
    return sql(database, f"SELECT id,val FROM og_lake.time_travel('records'::regclass,{version}::bigint) "
                         "AS t(id int,val int) ORDER BY id")


def carrier(database):
    name = sql(database, "SELECT table_name FROM lake_meta.ducklake_inlined_data_tables "
                         "ORDER BY schema_version LIMIT 1")
    if not name:
        raise AssertionError("missing inline carrier")
    return 'lake_meta."' + name.replace('"', '""') + '"'


def marker_count(database, source):
    return sql(database, f"SELECT count(*) FROM {source} WHERE _ducklake_delete_file_id IS NOT NULL")


def legacy_count(database):
    return sql(database, "SELECT count(*) FROM pg_catalog.pg_class c "
                         "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
                         "WHERE n.nspname='lake_meta' AND c.relname LIKE 'ducklake_inlined_delete_%'")


def flush_while(database, statement):
    with tempfile.TemporaryDirectory(prefix="lake-unified-") as directory:
        ready = Path(directory) / "ready"
        release = Path(directory) / "release"
        ready_arg = shlex.quote(str(ready))
        release_arg = shlex.quote(str(release))
        script = Path(directory) / "flush.sql"
        script.write_text(
            "BEGIN;\nSELECT og_lake.flush('records');\n"
            f"\\! touch {ready_arg}; while [ ! -e {release_arg} ]; do sleep 0.05; done\n"
            "COMMIT;\n"
        )
        with subprocess.Popen(
            ["gsql", "-X", "-Atq", "-v", "ON_ERROR_STOP=1", "-d", database, "-f", str(script)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        ) as flush:
            try:
                deadline = time.monotonic() + 15
                while not ready.exists():
                    if flush.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError("flush did not reach its pre-commit barrier")
                    time.sleep(0.05)
                sql(database, statement)
            finally:
                release.touch()
                output, error = flush.communicate(timeout=20)
                if flush.returncode:
                    raise RuntimeError(error or output)


def fresh_cases(database, root, owner):
    start_table(database, root, owner, "0.75")
    data = carrier(database)
    sql(database, "INSERT INTO records VALUES (1,10),(2,100),(3,200)")
    sql(database, "SELECT og_lake.flush('records')")
    initial = snapshot(database)
    sql(database, "UPDATE records SET val=20 WHERE id=1")
    first = snapshot(database)
    sql(database, "UPDATE records SET val=30 WHERE id=1")
    second = snapshot(database)
    sql(database, "DELETE FROM records WHERE id=2")
    last = snapshot(database)

    check("one physical inline carrier before schema evolution", sql(database,
          "SELECT count(*) FROM lake_meta.ducklake_inlined_data_tables"), "1")
    check("no legacy delete relation", legacy_count(database), "0")
    check("two distinct original-file markers", marker_count(database, data), "2")
    check("two inline data versions with the same lineage", sql(database,
          f"SELECT count(*),count(DISTINCT _ducklake_row_id) FROM {data} WHERE id=1"), "2|1")
    check("current rows exclude tombstones and ended versions", rows(database), "1|30\n3|200")
    check("pre-delete snapshot", historical(database, initial), "1|10\n2|100\n3|200")
    check("first update snapshot", historical(database, first), "1|20\n2|100\n3|200")
    check("second update snapshot", historical(database, second), "1|30\n2|100\n3|200")
    changes = ("SELECT count(*) FROM og_lake.table_changes('records'::regclass,"
               f"{initial}::bigint,{last}::bigint) "
               "AS t(snapshot_id bigint,row_id bigint,change_type text,id int,val int)")
    check("CDC reports two updates and one delete", sql(database, changes), "5")
    sql(database, "BEGIN; SAVEPOINT child; DELETE FROM records WHERE id=3; "
                  "ROLLBACK TO child; COMMIT")
    check("savepoint leaves rows unchanged", rows(database), "1|30\n3|200")
    check("savepoint leaves marks unchanged", marker_count(database, data), "2")
    sql(database, "ANALYZE records")
    sql(database, "SELECT og_lake.flush('records')")
    check("mixed flush drains original inline rows and marks", sql(database, f"SELECT count(*) FROM {data}"), "0")
    check("mixed flush preserves current rows", rows(database), "1|30\n3|200")
    check("mixed flush preserves CDC", sql(database, changes), "5")
    check("mixed flush preserves history", historical(database, first), "1|20\n2|100\n3|200")

    sql(database, "ALTER FOREIGN TABLE records ADD COLUMN more int")
    sql(database, "UPDATE records SET val=31,more=7 WHERE id=1")
    check("schema evolution still routes marks to the first carrier", marker_count(database, data), "1")
    check("schema evolution does not create an independent del relation", legacy_count(database), "0")
    check("schema evolution projects current and historical files", rows(database), "1|31\n3|200")
    sql(database, "SELECT og_lake.flush('records')")
    sql(database, "DELETE FROM records WHERE id=3")
    check("file-only delete uses the unified carrier", marker_count(database, data), "1")
    sql(database, "SELECT og_lake.flush('records')")
    check("file-only flush consumes the marker", marker_count(database, data), "0")
    check("file-only flush preserves the surviving row", rows(database), "1|31")

    sql(database, "INSERT INTO records VALUES (4,40,0),(5,50,0)")
    flush_while(database, "UPDATE records SET val=41 WHERE id=4")
    check("late inline end becomes an original-file marker", marker_count(database, data), "1")
    check("concurrent flush and update preserve current values", rows(database), "1|31\n4|41\n5|50")
    sql(database, "SELECT og_lake.flush('records')")
    check("late marker drains on the following flush", marker_count(database, data), "0")

    sql(database, "SELECT og_lake.set_option('lake_srv'::name,'data_inlining_row_limit','0')")
    sql(database, "CREATE FOREIGN TABLE file_first (id int, val int) SERVER lake_srv "
                  "OPTIONS(binding_mode 'create',lake_schema 'main')")
    sql(database, "INSERT INTO file_first VALUES (1,10),(2,20)")
    sql(database, "SELECT og_lake.set_option('file_first'::regclass,'data_inlining_row_limit','10')")
    sql(database, "DELETE FROM file_first WHERE id=1")
    check("first file deletion on a direct-write table uses unified storage", legacy_count(database), "0")
    check("first file deletion preserves other rows",
          sql(database, "SELECT id,val FROM file_first ORDER BY id"), "2|20")


def upgrade_cases(database, root, owner):
    start_table(database, root, owner, "0.74")
    data = carrier(database)
    sql(database, "INSERT INTO records VALUES (1,10),(2,100),(3,200)")
    sql(database, "SELECT og_lake.flush('records')")
    initial = snapshot(database)
    sql(database, "UPDATE records SET val=20 WHERE id=1")
    sql(database, "DELETE FROM records WHERE id=2")
    last = snapshot(database)
    check("0.74 creates the legacy delete carrier", legacy_count(database), "1")
    sql(database, "ALTER EXTENSION og_lake UPDATE TO '0.75'")
    check("0.75 reads unmigrated tables", rows(database), "1|20\n3|200")
    migration = "SELECT og_lake.migrate_inline_deletes('records')"
    rejects(database, "migration rejects explicit transactions", f"BEGIN; {migration}; COMMIT",
            "requires SQL 0.75 and a standalone READ COMMITTED statement")
    legacy = sql(database, "SELECT 'ducklake_inlined_delete_' || table_id FROM lake_meta.ducklake_table")
    sql(database, f"CREATE TABLE migration_blocker (marker lake_meta.{legacy})")
    rejects(database, "dependent row type prevents dropping the legacy table", migration, "depend")
    check("failed migration retains legacy carrier", legacy_count(database), "1")
    check("failed migration rolls back added columns",
          sql(database, f"SELECT count(*) FROM pg_attribute WHERE attrelid='{data}'::regclass "
                        "AND attname='_ducklake_delete_file_id'"), "0")
    check("failed migration retains original rows", rows(database), "1|20\n3|200")
    sql(database, "DROP TABLE migration_blocker")
    sql(database, migration)
    check("migration preserves the lake snapshot", snapshot(database), last)
    check("migration drops the legacy carrier", legacy_count(database), "0")
    check("migration copies both existing markers", marker_count(database, data), "2")
    check("migration preserves current rows", rows(database), "1|20\n3|200")
    check("migration preserves pre-update history", historical(database, initial), "1|10\n2|100\n3|200")
    sql(database, "SELECT og_lake.migrate_inline_deletes('records')")
    check("repeated migration does not duplicate markers", marker_count(database, data), "2")
    sql(database, "SELECT og_lake.flush('records')")
    check("migrated markers can be flushed", marker_count(database, data), "0")
    check("flushed migrated data remains visible", rows(database), "1|20\n3|200")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fresh-db", required=True)
    parser.add_argument("--upgrade-db", required=True)
    parser.add_argument("--data-parent", type=Path, required=True)
    args = parser.parse_args()
    if args.fresh_db == args.upgrade_db or not args.data_parent.is_dir():
        parser.error("use separate empty databases and an existing private data parent")

    token = secrets.token_hex(6)
    owner = f"lake_unified_owner_{token}"
    setup = f"CREATE ROLE {owner} NOLOGIN NOINHERIT PASSWORD 'Og1!{secrets.token_hex(12)}';"
    subprocess.run(
        ["gsql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-d", os.environ.get("PGDATABASE", "postgres")],
        input=setup, text=True, stdout=subprocess.DEVNULL, check=True,
    )
    fresh_cases(args.fresh_db, args.data_parent.resolve() / f"fresh-{token}", owner)
    upgrade_cases(args.upgrade_db, args.data_parent.resolve() / f"upgrade-{token}", owner)


if __name__ == "__main__":
    main()
