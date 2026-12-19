#!/usr/bin/env python3
"""Check default GV creation and explicit compatibility modes on SQL 0.75.

Run on an isolated server with PGHOST (socket directory), PGDATA, PGPORT
and PGUSER. The new database, files and SQL log are kept for inspection.
"""
import argparse
import hashlib
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from native_gv_bench import stamp
from native_gv_layout import GvSuite, wait_for_lock
from native_merge_sync import SHAPE, connect, run


class DefaultSuite(GvSuite):
    def setup(self, version, folder):
        self.q("CREATE EXTENSION og_lake")
        self.q(f"SELECT og_lake.configure_internal_owner('{self.owner}')")
        run(self.conn, "SELECT og_lake.create_catalog('lake_srv','lake_meta',%s,NULL)", (str(self.root / folder),))

    def create(self, name, options=''):
        self.q(f'CREATE FOREIGN TABLE public.{name} {SHAPE} SERVER lake_srv' + options)

    def legacy(self):
        self.create('original_host', " OPTIONS(binding_mode 'create',lake_schema 'main')")
        self.q("INSERT INTO original_host VALUES (1,'original',1)")
        self.q("SELECT og_lake.flush('original_host'::regclass)")
        self.create('manual_host', " OPTIONS(binding_mode 'gv',lake_schema 'main')")
        self.check('explicit modes have no automatic registrations',
                   self.q('SELECT count(*) FROM og_lake_internal.gv_binding'), [(0,)])
        self.q("SELECT lake_catalog.register_table('manual_host'::regclass)")
        self.binding('manual_host', 1, False)
        self.q("INSERT INTO manual_host VALUES (2,'manual',2)")

    def defaults(self):
        q = self.q
        self.create('auto_host')
        self.create('schema_host', " OPTIONS(lake_schema 'main')")
        for table in ('auto_host', 'schema_host'):
            self.binding(table, 1, False)
            self.check(f'{table} native GV host and nonrecursive snapshot', q(f"""
                SELECT h.relkind, 'binding_mode=gv'=ANY(f.ftoptions),
                       'binding_mode=create'=ANY(sf.ftoptions), t.current_snapshot_id
                  FROM og_lake_internal.gv_binding b JOIN pg_class h ON h.oid=b.host_oid
                  JOIN pg_foreign_table f ON f.ftrelid=h.oid
                  JOIN pg_foreign_table sf ON sf.ftrelid=b.snap_oid
                  JOIN lake_catalog.table_info t ON t.id=b.table_id
                 WHERE b.host_oid='{table}'::regclass"""), [('f', True, True, 1)])

        q("INSERT INTO schema_host VALUES (1,'new',10),(3,'third',30)")
        q("INSERT INTO auto_host VALUES (1,'old',1),(2,NULL,2)")
        self.check('default update', q('UPDATE auto_host SET flag=flag+1 WHERE id=1'), 'UPDATE 1')
        self.check('default delete', q('DELETE FROM auto_host WHERE id=2'), 'DELETE 1')
        self.check('default merge from schema-only host', q(
            'MERGE INTO auto_host t USING schema_host s ON (t.id=s.id) '
            'WHEN MATCHED THEN UPDATE SET txt=s.txt,flag=s.flag '
            'WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.txt,s.flag)'), 'MERGE 2')
        expected = [(1,'new',10), (3,'third',30)]
        self.check('merged rows', self.rows('auto_host'), expected)
        self.check('stable IDs with deletion gap', q('SELECT id,row_id FROM auto_host_dt1 ORDER BY id'),
                   [(1,0), (3,2)])
        self.start_freeze('auto_host', 2)
        q("UPDATE auto_host SET txt='active' WHERE id=1")
        self.compact_publish('auto_host', 2, 2)
        self.check('post-freeze update remains visible', self.rows('auto_host'),
                   [(1,'active',10), (3,'third',30)])
        self.check('published frozen rows and IDs', q('SELECT * FROM auto_host_snap2 ORDER BY id'),
                   [(1,'new',10,0), (3,'third',30,2)])
        self.check('source unaffected', self.rows('schema_host'), expected)

    def catalog_image(self):
        # A failed registration must unwind the private carriers as well as
        # the visible host, generated sequence, heaps and snapshot relation.
        objects = self.q("""
            SELECT c.oid,n.nspname,c.relname FROM pg_class c
              JOIN pg_namespace n ON n.oid=c.relnamespace
             WHERE n.nspname IN ('public','lake_meta') ORDER BY c.oid""")
        counts = self.q("""
            SELECT (SELECT count(*) FROM og_lake_internal.table_binding),
                   (SELECT count(*) FROM og_lake_internal.relation_binding),
                   (SELECT count(*) FROM og_lake_internal.column_binding),
                   (SELECT count(*) FROM og_lake_internal.gv_binding),
                   (SELECT count(*) FROM lake_catalog.table_info),
                   (SELECT count(*) FROM lake_catalog.flush_state),
                   (SELECT count(*) FROM lake_catalog.snapshot),
                   (SELECT count(*) FROM lake_meta.ducklake_table),
                   (SELECT count(*) FROM lake_meta.ducklake_snapshot)""")
        return objects, counts

    def atomicity(self):
        q = self.q
        before = self.catalog_image()
        q('BEGIN')
        try:
            self.create('auto_undo')
        finally:
            q('ROLLBACK')
        self.check('rollback leaves catalogs unchanged', self.catalog_image(), before)
        self.create('auto_undo')
        self.binding('auto_undo', 1, False)

        # A late collision after creating the delta and sequence must leave
        # the unrelated table untouched and allow a clean retry.
        q('CREATE TABLE occupied_snap1 (marker int)')
        q('INSERT INTO occupied_snap1 VALUES (73)')
        before = self.catalog_image()
        self.reject('snapshot name already in use',
                    f'CREATE FOREIGN TABLE public.occupied {SHAPE} SERVER lake_srv', '42P07')
        self.check('collision leaves catalogs unchanged', self.catalog_image(), before)
        self.check('existing object preserved', q('SELECT marker FROM occupied_snap1'), [(73,)])
        q('ALTER TABLE occupied_snap1 RENAME TO kept_marker')
        self.create('occupied')
        self.binding('occupied', 1, False)

    def quoted(self):
        q = self.q
        name = 'public."湖 表""A"'
        q(f'CREATE FOREIGN TABLE {name} ("订单 号" int, "值" text, flag int DEFAULT 7) SERVER lake_srv')
        q(f"""INSERT INTO {name} ("订单 号","值") VALUES (1,'试验')""")
        self.check('quoted name with literal default', self.rows(name), [(1,'试验',7)])
        self.check('quoted generated delta name',
                   q('SELECT row_id FROM public."湖 表""A_dt1"'), [(0,)])
        q(f"SELECT lake_catalog.freeze('{name}'::regclass)")
        self.check('quoted compact', q(f"SELECT lake_catalog.compact('{name}'::regclass)"), [(1,)])
        q("""SELECT og_lake.flush('public."湖 表""A_snap2"'::regclass)""")
        self.check('quoted publish', q(f"SELECT lake_catalog.publish('{name}'::regclass)"), [(2,)])
        self.check('quoted name after publish', self.rows(name), [(1,'试验',7)])

    def typed_batches(self):
        q = self.q
        q("""CREATE FOREIGN TABLE gv_payload
             (id int, amount numeric(12,2), flag bool, txt text, payload bytea)
             SERVER lake_srv""")
        q("""INSERT INTO gv_payload
             SELECT i, CASE WHEN i%5<>0 THEN i*(-3.25) END, i%2=0,
                    CASE WHEN i%7<>0 THEN repeat(md5(i::text),i+150) END,
                    decode(md5(i::text),'hex')
               FROM generate_series(1,97) i""")
        sql = """SELECT id,amount::text,flag,length(txt),md5(txt),encode(payload,'hex')
                   FROM gv_payload ORDER BY id"""
        for generation in (2, 3):
            expected = q(sql)
            self.start_freeze('gv_payload', generation)
            self.compact_publish('gv_payload', generation, len(expected))
            self.check(f'variable length and NULL round trip {generation}', q(sql), expected)
            if generation == 2:
                q("UPDATE gv_payload SET txt=repeat('新',3000),payload=NULL WHERE id IN (1,32,33,97)")
                q("DELETE FROM gv_payload WHERE id=64")

    def candidate_wait(self):
        # Only the extension owner can inject a row in the private candidate.
        # Verify a real wait, then commit that row before compact holds the lock.
        self.create('gv_late')
        self.q("INSERT INTO gv_late SELECT i,'p'||i::text,i FROM generate_series(1,256) i")
        self.start_freeze('gv_late', 2)
        with closing(connect(self.db)) as blocker, ThreadPoolExecutor(1) as pool:
            ids = tuple(run(c, 'SELECT pg_backend_pid()')[0][0] for c in (blocker, self.conn))
            run(blocker, 'BEGIN')
            try:
                run(blocker, 'SELECT count(*) FROM gv_late_snap2')
                run(blocker, "INSERT INTO gv_late_snap2 VALUES (555,'late',555,555)")
                waiting = pool.submit(self.reject, 'check candidate after lock wait',
                                      "SELECT lake_catalog.compact('gv_late'::regclass)", '55000')
                self.result['candidate_wait'] = wait_for_lock(self.admin, ids, waiting)
                run(blocker, 'COMMIT')
            except BaseException:
                run(blocker, 'ROLLBACK')
                raise
            waiting.result()
        self.phase('gv_late', 2, 'running', 'freeze')
        self.check('no staged file after wait', self.q('SELECT id,row_id FROM gv_late_snap2'), [(555,555)])
        self.check('business rows preserved after wait', self.q('SELECT count(*) FROM gv_late'), [(256,)])

    def wide_snapshot(self):
        # Cross both the 32-column binding batch and the narrow Arrow writer threshold.
        fields = ','.join(f'c{i} int' for i in range(65))
        values = ','.join(f'i+{i}' for i in range(65))
        self.q(f'CREATE FOREIGN TABLE gv_wide ({fields}) SERVER lake_srv')
        self.q(f'INSERT INTO gv_wide SELECT {values} FROM generate_series(1,99) i')
        self.start_freeze('gv_wide', 2)
        self.compact_publish('gv_wide', 2, 99)
        self.check('all 65 columns bound in physical order',
                   self.q('SELECT * FROM gv_wide ORDER BY c0'),
                   [tuple(range(i, i+65)) for i in range(1, 100)])

    def conditional_flush(self):
        q = self.q
        self.create('gv_cond')
        flush = "SELECT lake_catalog.flush_candidate('gv_cond'::regclass)"
        publish = "SELECT lake_catalog.publish('gv_cond'::regclass)"
        self.reject('idle flush', flush, '55000')
        q("INSERT INTO gv_cond SELECT i,'value',i FROM generate_series(1,64) i")
        self.start_freeze('gv_cond', 2)
        self.reject('flush before compact', flush, '55000')
        self.check('direct file', q("SELECT lake_catalog.compact('gv_cond'::regclass)"), [(64,)])
        self.check('direct file needs no second flush', q(flush), [(False,)])
        q('BEGIN')
        try:
            q("UPDATE lake_catalog.flush_state SET stage_detail='{\"rows\":63}'::jsonb "
              "WHERE table_name='gv_cond'")
            self.reject('wrong expected count cannot publish', publish, '55000')
        finally:
            q('ROLLBACK')
        self.check('inconsistent coverage did not publish', q(
            "SELECT count(*) FROM lake_catalog.datafile WHERE table_name='public/gv_cond'"), [(0,)])
        self.check('direct publish', q(publish), [(2,)])
        self.reject('flush after publication', flush, '55000')
        self.start_freeze('gv_cond', 3)
        compact = "SELECT lake_catalog.compact('gv_cond'::regclass,32)"
        self.check('first batch', q(compact), [(-1,)])
        self.reject('flush during partial batch', flush, '55000')
        self.check('second batch', q(compact), [(-1,)])
        self.check('end of batches', q(compact), [(64,)])
        self.check('bounded compaction calls native flush', q(flush), [(True,)])
        self.check('bounded publish', q(publish), [(3,)])
        self.check('exact data after two paths', q('SELECT count(*),sum(id)::bigint FROM gv_cond'), [(64,2080)])

    def exercise(self):
        # Suite.setup installs only og_lake. No explicit GV install or
        # registration is performed for the default host cases.
        self.check('automatic GV installation', self.q(
            "SELECT extname,extversion FROM pg_extension WHERE extname IN ('og_lake','og_lake_gv') "
            "ORDER BY extname"), [('og_lake','0.75'), ('og_lake_gv','1.1')])
        self.legacy()
        self.defaults()
        self.atomicity()
        self.quoted()
        self.typed_batches()
        self.wide_snapshot()
        self.conditional_flush()
        self.candidate_wait()
        self.q('UPDATE original_host SET flag=flag+1')
        self.check('original layout still writable', self.rows('original_host'), [(1,'original',2)])
        self.check('original layout is not rebound', self.q(
            "SELECT count(*) FROM og_lake_internal.gv_binding WHERE host_oid='original_host'::regclass"), [(0,)])
        self.check('explicitly registered host still readable', self.rows('manual_host'), [(2,'manual',2)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error('provide a fresh output filename in an existing directory')
    if not args.work.is_dir() or not os.environ.get('PGHOST', '').startswith('/'):
        parser.error('use a local socket and an existing private work directory')
    s = DefaultSuite(args)
    s.result.update(status='fail', default_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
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
