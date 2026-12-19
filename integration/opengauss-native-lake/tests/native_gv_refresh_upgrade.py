#!/usr/bin/env python3
"""Exercise the transactional GV 1.0 to 1.1 upgrade on an isolated lake.

Set PGHOST (local socket), PGDATA, PGPORT and PGUSER. The test creates a
private database and retains the data, SQL log and JSON report.
"""
import argparse
import hashlib
import os
from pathlib import Path
import secrets

from native_gv_bench import stamp
from native_gv_layout import GvSuite
from native_merge_sync import run


UPGRADE = "ALTER EXTENSION og_lake_gv UPDATE TO '1.1'"
TABLES = {'gv_idle': 10, 'gv_frozen': 11, 'gv_partial': 11, 'gv_ready': 11}


class UpgradeSuite(GvSuite):
    def setup(self, version, folder):
        # Simulate an older database without dropping any installed extension.
        super().setup('0.74', folder)
        self.check('pre-GV database retains original extension set', self.q(
            "SELECT count(*) FROM pg_extension WHERE extname='og_lake_gv'"), [(0,)])
        self.q("ALTER EXTENSION og_lake UPDATE TO '0.75'")

    def version(self, label, version):
        self.check(f'{label} installed version',
                   self.q("SELECT extversion FROM pg_extension WHERE extname='og_lake_gv'"), [(version,)])
        self.check(f'{label} stage function', self.q("""
            SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
             WHERE n.nspname='lake_catalog' AND p.proname='stage_candidate'"""),
                   [(int(version == '1.1'),)])

    def prepare(self):
        q = self.q
        # Upgraded databases may have og_lake already, but no GV extension.
        # The first implicit host and the required catalogue must be atomic.
        q('BEGIN')
        try:
            q('CREATE FOREIGN TABLE public.after_upgrade (id int, txt text, flag int) SERVER lake_srv')
            self.version('lazy install', '1.1')
            self.binding('after_upgrade', 1, False)
        finally:
            q('ROLLBACK')
        self.check('rolled back GV installation', q(
            "SELECT count(*) FROM pg_extension WHERE extname='og_lake_gv'"), [(0,)])
        q("CREATE EXTENSION og_lake_gv VERSION '1.0'")
        self.version('initial', '1.0')
        self.reject('implicit creation must not upgrade an existing catalogue',
                    'CREATE FOREIGN TABLE public.after_upgrade (id int) SERVER lake_srv', '55000')
        self.version('preserved', '1.0')
        for table, rows in TABLES.items():
            self.host(table)
            q(f"INSERT INTO {table} SELECT i,'p'||i::text,i FROM generate_series(1,{rows}) i ORDER BY i")
            if table != 'gv_idle':
                self.start_freeze(table, 2)
        self.check('old partial batch', q("SELECT lake_catalog.compact('gv_partial'::regclass,4)"), [(-1,)])
        self.check('old complete batch', q("SELECT lake_catalog.compact('gv_ready'::regclass)"), [(11,)])
        self.phase('gv_partial', 2, 'running', 'partial')
        self.phase('gv_ready', 2, 'running', 'compact')
        q("UPDATE gv_partial SET txt='active' WHERE id=1")
        q("DELETE FROM gv_partial WHERE id=11")

    def state(self):
        return self.q("""
            SELECT s.table_name,s.flush_status,s.stage,s.stage_seq,s.job_id,s.delta_rows,
                   (s.stage_detail->>'rows')::bigint,s.snapshot_id,b.generation,b.active_oid,
                   b.delete_oid,b.frozen_oid,b.frozen_delete_oid,b.snap_oid,b.candidate_oid,b.sequence_oid
              FROM lake_catalog.flush_state s JOIN lake_catalog.table_info t
                ON s.namespace=t.namespace AND s.table_name=t.table_name
              JOIN og_lake_internal.gv_binding b ON b.table_id=t.id ORDER BY s.table_name""")

    def live(self, table, label):
        expected = [(i, 'p'+str(i), i) for i in range(1, TABLES[table]+1)]
        if table == 'gv_partial':
            expected[0] = (1, 'active', 1)
            expected.pop()
        self.check(f'{label} {table} visible rows', self.rows(table), expected)

    def check_upgrade(self, label, version, before):
        self.version(label, version)
        self.check(f'{label} bindings and progress', self.state(), before)
        for table in TABLES:
            self.live(table, label)
        for table, count in (('gv_frozen', 0), ('gv_partial', 4), ('gv_ready', 11)):
            self.snapshot(table, count, label)

    def snapshot(self, table, count, label):
        self.check(f'{label} {table} candidate with physical IDs',
                   self.q(f'SELECT * FROM {table}_snap2 ORDER BY row_id'),
                   [(i, 'p'+str(i), i, i-1) for i in range(1, count+1)])

    def acl(self):
        role = 'gv_refresh_app_' + self.token
        password = 'Og2!' + secrets.token_hex(14)
        run(self.admin, f"CREATE ROLE {role} NOLOGIN NOINHERIT PASSWORD '{password}'")
        q = self.q
        # A schema denial would not prove that EXECUTE was revoked.
        q(f'GRANT USAGE ON SCHEMA lake_catalog, public TO {role}')
        q(f'GRANT USAGE ON FOREIGN SERVER lake_srv TO {role}')
        q(f'GRANT SELECT ON gv_frozen TO {role}')
        self.check('no inherited PUBLIC execute grant', q(
            f"SELECT has_function_privilege('{role}','lake_catalog.stage_candidate(regclass)','EXECUTE')"),
                   [(False,)])
        self.check('candidate flush is private', q(
            f"SELECT has_function_privilege('{role}','lake_catalog.flush_candidate(regclass)','EXECUTE')"),
                   [(False,)])
        run(self.conn, f"SET ROLE {role} PASSWORD '{password}'")
        try:
            self.live('gv_frozen', 'reader')
            self.reject('reader cannot stage a file',
                        "SELECT lake_catalog.stage_candidate('gv_frozen'::regclass)", '42501')
        finally:
            run(self.conn, 'RESET ROLE')
        self.snapshot('gv_frozen', 0, 'after denied call')

    def resume(self, table, count):
        q = self.q
        if table == 'gv_idle':
            self.start_freeze(table, 2)
        if table != 'gv_ready':
            self.check(f'{table} compact total', q(f"SELECT lake_catalog.compact('{table}'::regclass)"),
                       [(count,)])
        self.phase(table, 2, 'running', 'compact')
        self.snapshot(table, count, 'before flush')
        files = f"SELECT count(*) FROM og_lake.list_files('{table}_snap2'::regclass)"
        if table in ('gv_idle', 'gv_frozen'):
            self.check(f'{count} rows before flush at default inline limit 10',
                       q(files), [(int(count > 10),)])
        # Old and partial progress has no direct-file certificate. Only
        # the freshly streamed 11-row generation can skip the native call.
        self.check(f'{table} flush decision after upgrade',
                   q(f"SELECT lake_catalog.flush_candidate('{table}'::regclass)"),
                   [(table != 'gv_frozen',)])
        self.check(f'{table} publish', q(f"SELECT lake_catalog.publish('{table}'::regclass)"), [(2,)])
        self.binding(table, 2, False)
        self.phase(table, 2, 'idle', 'publish')
        self.live(table, 'published')
        self.snapshot(table, count, 'published')

    def bounds(self):
        q = self.q
        self.lake('gv_ints', '(id int, a smallint, b int, c bigint, d bigint, e int)')
        # Include leading NULLs, signed extremes, an all-NULL column and
        # strictly negative values, so an accidental zero bound is visible.
        q("""INSERT INTO gv_ints SELECT i,
             CASE i WHEN 2 THEN -32768 WHEN 3 THEN 32767 END,
             CASE i WHEN 2 THEN '-2147483648'::int WHEN 3 THEN 2147483647 END,
             CASE i WHEN 2 THEN '-9223372036854775808'::bigint WHEN 3 THEN 9223372036854775807 END,
             NULL::bigint, -i FROM generate_series(1,11) i ORDER BY i""")
        self.start_freeze('gv_ints', 2)
        self.check('integer batch', q("SELECT lake_catalog.compact('gv_ints'::regclass)"), [(11,)])
        stats = q("""
            SELECT c.column_name,s.min_value,s.max_value,s.value_count,s.null_count
              FROM lake_meta.ducklake_file_column_stats s
              JOIN lake_meta.ducklake_table t ON t.table_id=s.table_id
              JOIN lake_meta.ducklake_column c ON c.table_id=s.table_id AND c.column_id=s.column_id
             WHERE t.table_name='gv_ints_snap2' AND c.end_snapshot IS NULL
             ORDER BY c.column_name""")
        self.check('direct Parquet integer bounds and NULL counts', stats, [
            ('a','-32768','32767',2,9), ('b','-2147483648','2147483647',2,9),
            ('c','-9223372036854775808','9223372036854775807',2,9), ('d',None,None,0,11),
            ('e','-11','-1',11,0), ('id','1','11',11,0), ('row_id','0','10',11,0)])
        q("SELECT og_lake.flush('gv_ints_snap2'::regclass)")
        q("SELECT lake_catalog.publish('gv_ints'::regclass)")
        self.check('integer extremes read back', q(
            'SELECT min(a),max(a),min(b),max(b),min(c),max(c),count(d),max(e) FROM gv_ints'),
                   [(-32768,32767,-2147483648,2147483647,-9223372036854775808,9223372036854775807,0,-1)])

    def exercise(self):
        self.prepare()
        before = self.state()
        self.q('BEGIN')
        try:
            self.q(UPGRADE)
            self.check_upgrade('uncommitted upgrade', '1.1', before)
        finally:
            self.q('ROLLBACK')
        self.check_upgrade('rollback', '1.0', before)
        self.q(UPGRADE)
        self.check_upgrade('committed upgrade', '1.1', before)
        self.q('CREATE FOREIGN TABLE public.after_upgrade (id int) SERVER lake_srv')
        self.binding('after_upgrade', 1, False)
        self.q('INSERT INTO public.after_upgrade VALUES (42)')
        self.check('default after upgrade', self.q('SELECT * FROM public.after_upgrade'), [(42,)])
        self.acl()
        for table, count in TABLES.items():
            self.resume(table, count)
        self.bounds()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error('provide a fresh output filename in an existing directory')
    if not args.work.is_dir() or not os.environ.get('PGHOST', '').startswith('/'):
        parser.error('use a local socket and an existing private work directory')
    s = UpgradeSuite(args)
    s.result.update(status='fail', upgrade_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    try:
        s.exercise()
        s.result['status'] = 'pass'
    except Exception as error:
        s.result['error'] = str(error)
        raise
    finally:
        s.conn.close()
        s.admin.close()
        s.log.close()
        stamp(s.result, args.output)
        print(s.result['status'], len(s.result['checks']), 'checks', args.output, flush=True)


if __name__ == '__main__':
    main()
