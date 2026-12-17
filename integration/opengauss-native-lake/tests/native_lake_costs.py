#!/usr/bin/env python3
"""Check native lake scan and write costs on a local SQL 0.75 instance.

Use the same gsql environment and private data parent as native_vector_scalar_fusion.py.
The temporary database and files are kept on failure for diagnosis.
"""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import tempfile

from native_cost_ledger import cost_pair, unique_object
from native_vector_scalar_fusion import Checks, SCALAR, index, settings, setup, sql


SCAN_FIELDS = ('Delta Physical Rows', 'Parquet Physical Rows', 'Parquet Projected Columns',
               'Parquet Total Columns', 'Parquet Projected Bytes', 'Delta Scan Cost', 'Parquet Scan Cost',
               'Parquet Preparation Cost', 'Parquet Decode Cost', 'Delete Processing Cost', 'Estimated Indexed Files',
               'Delta Heap Pages', 'Delta Toast Pages', 'Delta Preparation Cost', 'Parquet Column Stats Files',
               'Parquet Row Groups', 'Estimated Read Row Groups', 'Estimated Pruned Files', 'Estimated Parquet Read Bytes')
WRITE_PARTS = ('Lake Journal Cost', 'Lake Row Lock Cost', 'Lake Publish Cost',
               'Lake Index Maintenance Cost', 'Lake Partition Routing Cost')
ACTION_ROWS = ('Lake Insert Rows', 'Lake Update Rows', 'Lake Delete Rows')
WIDE = 'SELECT id,grp,payload FROM {table}'
PROBE = WIDE + ' WHERE id IN (7,2061,4001)'
INSERT = "INSERT INTO {table} VALUES (9900,11,'new')"
UPDATE = 'UPDATE {table} SET grp=grp+10 WHERE id<=32'
DELETE = 'DELETE FROM {table} WHERE id BETWEEN 65 AND 192'
MERGE = """MERGE INTO {table} t USING (SELECT 1 AS id,70 AS grp UNION ALL SELECT 9901,72) s
           ON (t.id=s.id) WHEN MATCHED THEN UPDATE SET grp=s.grp
           WHEN NOT MATCHED THEN INSERT (id,grp,payload) VALUES (s.id,s.grp,'added')"""


def nodes(plan):
    yield plan
    for child in plan.get('Plans', []):
        yield from nodes(child)


def numbers(plan, fields):
    return all(isinstance(plan.get(k), (float, int)) and math.isfinite(plan[k]) and plan[k] >= 0 for k in fields)


class CostChecks(Checks):
    def plan(self, name, query, prefix='', analyze=False):
        self.receipt['active_case'] = name
        options = 'VERBOSE, COSTS ON, FORMAT JSON' + (', ANALYZE' if analyze else '')
        statement = 'SET query_dop=1; ' + prefix + f'EXPLAIN ({options}) ' + query
        raw = sql(self.database, statement)
        root = json.loads(raw, object_pairs_hook=unique_object)[0]['Plan']
        self.receipt['plans'][name] = dict(sql=statement, plan=root)
        cost_pair(root)
        return root

    def scan(self, name, template=WIDE, prefix='', table='cost_facts'):
        root = self.plan(name, template.format(table=table), prefix, analyze=True)
        scan, = (p for p in nodes(root) if 'Lake Access Method' in p)
        startup, total = cost_pair(scan)
        self.check(name + ' finite scan estimates', numbers(scan, SCAN_FIELDS), name)
        self.check(name + ' file preparation charged before first row',
                   startup + 0.02 >= scan['Parquet Preparation Cost'] + scan['Delta Preparation Cost'], name)
        self.check(name + ' read estimates bounded', scan['Estimated Read Row Groups'] <= scan['Parquet Row Groups']
                   and scan['Estimated Parquet Read Bytes'] <= scan['Parquet Projected Bytes'], name)
        if not prefix:
            components = scan['Delta Scan Cost'] + scan['Parquet Scan Cost'] + scan['Base Planner Startup Cost']
            self.check(name + ' serial scan total', abs(total - components) < 0.04, [total, components])
        return scan

    def check_rows(self, name, template, prefix='', lake='cost_facts', heap='cost_ref'):
        self.receipt['active_case'] = name
        got = sql(self.database, prefix + template.format(table=lake))
        expected = sql(self.database, template.format(table=heap))
        evidence = [dict(rows=len(s.splitlines()), sha256=hashlib.sha256(s.encode()).hexdigest())
                    for s in (got, expected)]
        self.check(name + ' equal to heap', got == expected and bool(expected), evidence)

    def mirror(self, template):
        sql(self.database, 'BEGIN;\n' + template.format(table='cost_ref') + ';\n' +
            template.format(table='cost_facts') + ';\nCOMMIT')

    def insert_range(self, start, end):
        self.mirror('INSERT INTO {table} SELECT i,i%16,repeat(md5(i::text),4) FROM ' +
                    f'generate_series({start},{end}) i')

    def write(self, name, template):
        # EXPLAIN only. Each actual write is issued separately against both tables.
        root = self.plan(name, template.format(table='cost_facts'))
        write, = (p for p in nodes(root) if 'Lake Write Cost' in p)
        fields = WRITE_PARTS + ACTION_ROWS + ('Lake Write Cost', 'Lake Row Width', 'Lake Maintained Indexes',
                                              'Lake File Row Fraction')
        self.check(name + ' finite write estimates', numbers(write, fields), name)
        cost = write['Lake Write Cost']
        parts = sum(write[k] for k in WRITE_PARTS)
        self.check(name + ' write components', cost > 0 and abs(cost - parts) < 0.001, [cost, parts])
        source, = write['Plans']
        extra = cost_pair(write)[1] - cost_pair(source)[1]
        self.check(name + ' added to input once', abs(extra - cost) < 0.02, [extra, cost])
        actions = sum(write[k] for k in ACTION_ROWS)
        self.check(name + ' exclusive actions', 0 < actions <= source['Plan Rows'] + 0.51,
                   [actions, source['Plan Rows']])
        return write


def source_cases(c, partial):
    """Distinguish physical work, planned output and rows returned after all filters."""
    sources = ('Delta', 'Parquet')
    update = 'UPDATE cost_facts SET grp=grp+10 WHERE grp=1'
    probe = PROBE.format(table='cost_facts')
    c.receipt['active_case'] = 'source detail'
    plain = sql(c.database, 'EXPLAIN ' + update)
    verbose = sql(c.database, 'EXPLAIN (VERBOSE) ' + update)
    c.check('default UPDATE keeps a single compact scan', plain.count('Lake Seq Scan') == 1 and
            all(s + ':' not in plain for s in sources), plain)
    lines = [line for line in verbose.splitlines() if line.strip().startswith(('Delta:', 'Parquet:'))]
    c.check('verbose UPDATE expands source estimates', len(lines) == 2 and
            all(any(s + ': Seq Scan' in line and all(k in line for k in ('cost=', 'rows=', 'width='))
                    and 'actual' not in line for line in lines) for s in sources), verbose)
    actual = sql(c.database, settings('exact') + 'EXPLAIN (ANALYZE, VERBOSE, COSTS OFF) ' + probe)
    lines = [line for line in actual.splitlines() if line.strip().startswith(('Delta:', 'Parquet:'))]
    c.check('verbose text retains actuals and index name with costs off', len(lines) == 2 and
            all('cost_id_idx' in line and 'cost=' not in line and 'actual time=' in line and 'loops=1' in line
                for line in lines), actual)

    def detail(name, query, options='ANALYZE, VERBOSE', prefix='', rollback=False):
        c.receipt['active_case'] = name
        statement = 'SET query_dop=1; SET enable_vector_engine=off; '
        if rollback:
            statement += 'BEGIN; '
        statement += prefix + f'EXPLAIN ({options}, FORMAT JSON) ' + query
        if rollback:
            statement += ';\nROLLBACK'
        root = json.loads(sql(c.database, statement), object_pairs_hook=unique_object)[0]['Plan']
        c.receipt['plans'][name] = dict(sql=statement, plan=root)
        scan, = (p for p in nodes(root) if 'Lake Batch Delivery' in p)
        return scan

    brief = detail('brief analysis', probe, 'ANALYZE')
    c.check('ANALYZE without VERBOSE keeps coverage only', 'Indexed Files' in brief and
            all(s + ' Plan Access' not in brief and s + ' Actual Rows' not in brief for s in sources),
            'brief analysis')
    silent = detail('rows only', probe, 'ANALYZE, VERBOSE, TIMING OFF, COSTS OFF')
    for s, rows, method in [('Delta', 1, 'B-tree Index Scan'), ('Parquet', 2, 'Sorted Index Scan')]:
        access = partial.get(s + ' Plan Access', '')
        c.check(s + ' planned index path', method in access and (s == 'Delta' or 'Seq Scan' in access), access)
        fields = ('Startup Cost', 'Total Cost', 'Plan Rows', 'Plan Width', 'Actual Rows',
                  'Actual Loops', 'Actual Startup Time', 'Actual Total Time')
        c.check(s + ' typed plan and execution metrics', numbers(partial, [s + ' ' + k for k in fields]) and
                partial[s + ' Startup Cost'] <= partial[s + ' Total Cost'] and
                partial[s + ' Actual Startup Time'] <= partial[s + ' Actual Total Time'] and
                partial[s + ' Plan Width'] == partial['Plan Width'] and partial[s + ' Actual Loops'] == 1 and
                partial[s + ' Actual Rows'] == rows, 'partial lookup')
        c.check(s + ' costs and timing disabled', silent.get(s + ' Actual Rows') == rows and
                silent.get(s + ' Actual Loops') == 1 and s + ' Plan Access' in silent and
                all(s + ' ' + k not in silent for k in fields if k not in ('Actual Rows', 'Actual Loops')), 'rows only')
    c.check('source metrics reconcile with one scan', all(sum(partial[s + ' ' + k] for s in sources) == partial[k]
            for k in ('Plan Rows', 'Actual Rows')) and abs(sum(partial[s + ' Total Cost'] for s in sources) +
            partial['Base Planner Startup Cost'] - partial['Total Cost']) < 0.02, 'partial lookup')

    for limit in (0, 1):
        name = f'source LIMIT {limit}'
        scan = detail(name, f'SELECT id FROM cost_facts LIMIT {limit}')
        skipped = sources if limit == 0 else ('Parquet',)
        c.check(name + ' skips untouched inputs', all(scan.get(s + ' Actual Loops') == 0 and
                all(s + ' Actual ' + k not in scan for k in ('Rows', 'Startup Time', 'Total Time')) for s in skipped)
                and (limit == 0 or scan.get('Delta Actual Rows') == 1), name)
    empty = detail('filtered all', 'SELECT id FROM cost_facts WHERE length(payload)=0')
    c.check('visited but filtered inputs show zero rows', all(empty.get(s + ' Actual Loops') == 1 and
            empty.get(s + ' Actual Rows') == 0 for s in sources), 'filtered all')
    # Four different outer keys. Each key has one Delta and 192 Parquet matches.
    repeat = detail('source rescans', 'SELECT d.grp,(SELECT count(*) FROM cost_facts f WHERE f.grp=d.grp) '
                    "FROM dimension d WHERE d.tag='first'")
    c.check('source rescans accumulate all outputs', repeat.get('Delta Actual Loops') ==
            repeat.get('Parquet Actual Loops') == repeat['Actual Loops'] == 4 and
            repeat.get('Delta Actual Rows') == 4 and repeat.get('Parquet Actual Rows') == 768 and
            repeat['Actual Rows'] == 772, 'source rescans')

    # grp=1 matches one Delta row (4001), 192 Parquet rows and, in
    # the transaction-local case, one unflushed row after the files.
    filtered = 'SELECT id FROM cost_facts WHERE grp=1'
    batch = detail('mixed vector batch', filtered,
                   prefix="SET enable_vector_engine=on; SET try_vector_engine_strategy='force'; ")
    c.check('mixed vector batch uses the vector engine', batch.get('Lake Vector Batches', 0) > 0,
            'mixed vector batch')
    workers = 'SET query_dop=2; SET enable_lake_smp=on; SET enable_force_smp=on; '
    parallel = detail('parallel files', filtered, prefix=workers)
    parallel_vec = detail('parallel batches', filtered, prefix=workers +
                          "SET enable_vector_engine=on; SET try_vector_engine_strategy='force'; ")
    for name, scan in [('parallel files', parallel), ('parallel batches', parallel_vec)]:
        c.check(name + ' worker totals', scan.get('Lake SMP Planned DOP') == 2 and
                scan.get('Actual Total Rows') == 193 and scan.get('Delta Actual Loops') == 1 and
                scan.get('Parquet Actual Loops') == 2 and 'Actual Inline Access' not in scan and
                ('VecForeignScan' in scan['Lake Batch Delivery']) == (name == 'parallel batches'), name)
    private = detail('private after-image', filtered, rollback=True,
                     prefix="INSERT INTO cost_facts VALUES (5001,1,'txn'); ")
    for name, plan, expected in [('mixed vector batch', batch, 1), ('parallel files', parallel, 1),
                                 ('parallel batches', parallel_vec, 1),
                                 ('private after-image', private, 2)]:
        c.check(name + ' rows after filtering', plan.get('Delta Actual Rows') == expected and
                plan.get('Parquet Actual Rows') == 192, name)

    # Exercise the real write path and leave the shared fixture untouched.
    before = sql(c.database, 'SELECT count(*) FROM cost_facts WHERE grp=1')
    scan = detail('update actuals', update, rollback=True)
    c.check('UPDATE counts only matched rows', scan.get('Delta Actual Rows') == 1 and
            scan.get('Parquet Actual Rows') == 192 and scan['Actual Rows'] == 193, 'update actuals')
    c.check('UPDATE includes expression cost exactly once', scan.get('Other Scan Cost', 0) > 0 and
            abs(scan['Delta Scan Cost'] + scan['Parquet Scan Cost'] + scan['Other Scan Cost'] -
                scan['Total Cost']) < 0.01, 'update actuals')
    c.check('UPDATE was rolled back', before == '193' and
            sql(c.database, 'SELECT count(*) FROM cost_facts WHERE grp=1') == before, 'update actuals')


def storage_cases(c):
    db = c.database
    shape = '(id int,grp int,payload text)'
    sql(db, 'CREATE TABLE cost_ref ' + shape)
    sql(db, 'CREATE FOREIGN TABLE cost_facts ' + shape +
        " SERVER lake_srv OPTIONS(binding_mode 'create',lake_schema 'main')")
    sql(db, "SELECT og_lake.set_option('cost_facts'::regclass,'data_inlining_row_limit','50000')")
    c.insert_range(1, 2048)
    before = c.scan('delta before analyze')
    sql(db, 'ANALYZE cost_facts')
    delta = c.scan('delta analyzed')
    c.check('no file never read', delta.get('Parquet Plan Access') == 'None' and
            delta.get('Parquet Actual Loops') == 0 and delta.get('Delta Actual Rows') == 2048, 'delta analyzed')
    c.check('delta only', delta['Delta Physical Rows'] > 0 and delta['Delta Scan Cost'] > 0 and
            delta['Parquet Physical Rows'] == delta['Parquet Scan Cost'] == 0, 'delta analyzed')
    c.check('analyzed live rows', delta['Visible Row Baseline'] == delta['Actual Rows'] == 2048 and
            'ANALYZE' in delta['Row Estimate'], [before['Row Estimate'], delta['Row Estimate']])
    delta_update = c.write('delta update estimate', UPDATE)
    sql(db, "SELECT og_lake.flush('cost_facts'::regclass)")
    sql(db, 'ANALYZE cost_facts')
    file_update = c.write('file update estimate', UPDATE)
    fractions = [p['Lake File Row Fraction'] for p in (delta_update, file_update)]
    c.check('flush increases estimated file share for same update', 0 <= fractions[0] < fractions[1] <= 1, fractions)
    narrow = c.scan('file narrow', 'SELECT id FROM {table}')
    wide = c.scan('file wide')
    filtered = c.scan('file predicate', 'SELECT id FROM {table} WHERE length(payload)>0')
    c.check('file population', wide['Parquet Physical Rows'] == wide['Actual Rows'] == 2048, 'file wide')
    for field in ('Parquet Projected Columns', 'Parquet Projected Bytes', 'Parquet Decode Cost',
                  'Parquet Scan Cost', 'Total Cost'):
        c.check('wider projection increases ' + field, 0 < narrow[field] < wide[field], [narrow[field], wide[field]])
    columns = [p['Parquet Projected Columns'] for p in (narrow, filtered, wide)]
    c.check('projection includes predicate columns', columns[0] < columns[1] <= columns[2] <=
            wide['Parquet Total Columns'], columns)
    c.check('compressed column statistics', narrow['Parquet Column Stats Files'] == 1, 'file narrow')
    parallel = c.scan('mixed worker costs', WIDE,
                      'SET query_dop=2; SET enable_lake_smp=on; SET enable_force_smp=on; ')
    expected = (max(parallel['Delta Scan Cost'], parallel['Parquet Scan Cost']) +
                parallel['Base Planner Startup Cost'] + parallel['Lake Thread Startup Cost'])
    c.check('one file and one carrier split over two workers', parallel.get('Lake SMP Planned DOP') == 2 and
            abs(parallel['Total Cost'] - expected) < 0.02, [parallel['Total Cost'], expected])
    count = c.scan('count star', 'SELECT count(*) FROM {table}')
    c.check('count star avoids business columns', count['Parquet Projected Columns'] == 0
            and count['Parquet Projected Bytes'] < narrow['Parquet Projected Bytes'], 'count star')
    no_index = c.write('insert before index', INSERT)
    index(db, 'cost_facts', 'cost_id_idx', dict(kind='scalar', method='btree', column='id'))
    indexed = c.write('insert after index', INSERT)
    c.check('index maintenance after create', no_index['Lake Index Maintenance Cost'] == 0 and
            indexed['Lake Index Maintenance Cost'] > 0 and indexed['Lake Write Cost'] > no_index['Lake Write Cost'],
            'insert after index')
    covered = c.scan('covered lookup', PROBE, settings('exact'))
    c.check('one covered file', covered['Estimated Indexed Files'] == covered['Indexed Files'] == 1 and
            covered['Full Scan Files'] == 0 and covered['Parquet Preparation Cost'] > 0, 'covered lookup')
    # The next file has no index segment. Leave the third batch in the delta.
    c.insert_range(2049, 3072)
    sql(db, "SELECT og_lake.flush('cost_facts'::regclass)")
    c.insert_range(4001, 4016)
    sql(db, 'ANALYZE cost_facts')
    mixed = c.scan('mixed full')
    c.check('mixed physical work', mixed['Parquet Physical Rows'] == 3072 and mixed['Delta Physical Rows'] > 0 and
            min(mixed['Parquet Scan Cost'], mixed['Delta Scan Cost']) > 0, 'mixed full')
    c.scan('natural lookup', PROBE)
    partial = c.scan('partial lookup', PROBE, settings('exact'))
    c.check('uncovered file adds work', partial['Estimated Indexed Files'] == partial['Indexed Files'] == 1 and
            partial['Full Scan Files'] == 1 and partial['Parquet Scan Cost'] > covered['Parquet Scan Cost'],
            'partial lookup')
    c.check_rows('natural lookup', PROBE + ' ORDER BY id')
    c.check_rows('partial lookup', PROBE + ' ORDER BY id', settings('exact'))
    source_cases(c, partial)
    return mixed


def write_cases(c, mixed):
    single = c.write('single insert', INSERT)
    long_row = c.write('long insert', INSERT.replace('new', 'x' * 512))
    c.check('literal width increases write cost', long_row['Lake Row Width'] > single['Lake Row Width'] and
            long_row['Lake Publish Cost'] > single['Lake Publish Cost'] and single['Lake Latest Row Checks'] == 0,
            'long insert')
    values = ','.join(f"({i},1,'new')" for i in range(5000, 5064))
    bulk = c.write('bulk insert', 'INSERT INTO {table} VALUES ' + values)
    c.check('bulk grows journal and total', bulk['Lake Journal Cost'] > single['Lake Journal Cost'] and
            bulk['Lake Write Cost'] > single['Lake Write Cost'], 'bulk insert')
    for op, template in [('Update', UPDATE), ('Delete', DELETE)]:
        plan = c.write(op, template)
        c.check(op + ' charges row locks', plan['Lake ' + op + ' Rows'] > 0 and
                plan['Lake Row Lock Cost'] > 0 and plan['Lake File Row Fraction'] <= 1, op)
        c.check(op + ' includes latest version checks', plan['Lake Latest Row Checks'] == plan['Lake ' + op + ' Rows']
                and 0 < plan['Lake Latest Row Check Cost'] <= plan['Lake Row Lock Cost'], op)
    merge = c.write('merge', MERGE)
    arithmetic = c.write('merge expression', MERGE.replace('grp=s.grp', 'grp=s.grp+1'))
    c.check('matched expression work', arithmetic['Lake Journal Cost'] > merge['Lake Journal Cost'], 'merge expression')
    c.check('merge skips absent delete action', merge['Lake Delete Rows'] == 0, 'merge')
    for template in (INSERT, UPDATE, DELETE, MERGE):
        c.mirror(template)
    sql(c.database, 'ANALYZE cost_facts')
    changed = c.scan('after update and delete')
    c.check('immutable versions retained', changed['Parquet Physical Rows'] == mixed['Parquet Physical Rows'] and
            changed['Stored Version Estimate'] > changed['Visible Row Baseline'] == changed['Actual Rows'],
            'after update and delete')
    c.check('position deletes add cost', changed['Delete Processing Cost'] > mixed['Delete Processing Cost'],
            'after update and delete')
    c.check_rows('all rows after writes', WIDE + ' ORDER BY id')
    for name, query in [('heap scan', WIDE), ('heap insert', INSERT), ('heap update', UPDATE),
                        ('heap delete', DELETE), ('heap merge', MERGE)]:
        root = c.plan(name, query.format(table='cost_ref'))
        c.check(name + ' excludes lake costs', all('Lake Write Cost' not in p and 'Delta Scan Cost' not in p
                for p in nodes(root)), name)
        if query != WIDE:
            extra = cost_pair(root)[1] - sum(cost_pair(p)[1] for p in root['Plans'])
            c.check(name + ' keeps input cost', abs(extra) < 0.02, extra)


def merge_overlap_cases(c):
    """Equal distinct counts need not imply matching keys on both sides of a FULL join."""
    db = c.database
    create = ("CREATE FOREIGN TABLE {} (id int,val int) SERVER lake_srv "
              "OPTIONS(binding_mode 'create',lake_schema 'main')")
    sql(db, create.format('cost_dst'))
    sql(db, 'INSERT INTO cost_dst VALUES (1,10),(2,20)')
    sql(db, "SELECT og_lake.flush('cost_dst'::regclass)")
    sql(db, 'INSERT INTO cost_dst VALUES (3,30)')
    sql(db, 'ANALYZE cost_dst')

    update = 'WHEN MATCHED THEN UPDATE SET val=s.val '
    insert = 'WHEN NOT MATCHED THEN INSERT (id,val) VALUES (s.id,s.val) '
    delete = 'WHEN NOT MATCHED BY SOURCE THEN DELETE'
    sync = insert + delete
    for i, ids in enumerate([(1, 2, 3), (2, 3, 4), (1, 9, 99), (4, 5, 6), (3, 7), (2, 9, None)]):
        source = f'cost_src_{i}'
        sql(db, create.format(source))
        values = ','.join('(NULL,0)' if k is None else f'({k},{k * 100})' for k in ids)
        sql(db, f'INSERT INTO {source} VALUES {values}')
        on = 't.id=s.id' if len(ids) == 3 else 's.id=t.id'
        merge = f'MERGE INTO cost_dst t USING {source} s ON ({on}) '
        if i == 0:
            plan = c.plan('merge before source analyze', merge + sync)
            c.check('merge fallback without source stats', numbers(plan, ACTION_ROWS + ('Lake Write Cost',)),
                    'merge before source analyze')
        sql(db, 'ANALYZE ' + source)
        matched = len({1, 2, 3}.intersection(ids))
        for with_update in (False, True):
            name = f'merge overlap {ids} ' + ('with update' if with_update else 'sync only')
            query = merge + (update if with_update else '') + sync
            plan = c.plan(name, query + ';\nROLLBACK', prefix='BEGIN; ', analyze=True)
            expected = [len(ids) - matched, matched if with_update else 0, 3 - matched]
            join = plan['Plans'][0]
            c.check(name + ' join cardinality', join['Plan Rows'] == join['Actual Rows'] == len(ids) + 3 - matched,
                    [join['Plan Rows'], join['Actual Rows']])
            estimates = [plan[k] for k in ACTION_ROWS]
            actual = [plan[k] for k in ('Merge Inserted', 'Merge Updated', 'Merge Deleted')]
            c.check(name + ' action counts', estimates == actual == expected,
                    dict(estimated=estimates, actual=actual, expected=expected))
            cost = plan['Lake Write Cost']
            c.check(name + ' write cost', (cost > 0 if any(expected) else cost == 0)
                    and abs(cost - sum(plan[k] for k in WRITE_PARTS)) < 0.001, name)
        if ids == (2, 3, 4):
            for name, actions, expected in [('left', update + delete, [0, 2, 1]),
                                            ('right', update + insert, [1, 2, 0]),
                                            ('full', update + sync, [1, 2, 1])]:
                plan = c.plan('merge estimate ' + name, merge + actions)
                counts = [plan[k] for k in ACTION_ROWS]
                c.check('plain EXPLAIN ' + name, counts == expected, counts)

    # More keys than histogram bounds. The bigint ranges cross zero.
    for table, start in [('cost_dense_t', -250), ('cost_dense_s', -150)]:
        sql(db, create.format(table).replace('id int', 'id bigint'))
        sql(db, f'INSERT INTO {table} SELECT i,i FROM generate_series({start},{start + 399}) i')
        sql(db, 'ANALYZE ' + table)
    dense = 'MERGE INTO cost_dense_t t USING cost_dense_s s ON (t.id=s.id) ' + update + sync
    plan = c.plan('merge dense keys', dense + ';\nROLLBACK', prefix='BEGIN; ', analyze=True)
    counts = [plan[k] for k in ACTION_ROWS]
    actual = [plan[k] for k in ('Merge Inserted', 'Merge Updated', 'Merge Deleted')]
    c.check('dense ranges with bucketed histograms', counts == actual == [100, 300, 100], [counts, actual])
    c.check('dense full join', plan['Plans'][0]['Plan Rows'] == plan['Plans'][0]['Actual Rows'] == 500,
            'merge dense keys')


def vector_cases(c):
    inserted = []
    for name, value in [('vector', "'[1,2,3]'"), ('null', 'NULL')]:
        root = c.plan('graph insert ' + name, f'INSERT INTO hot_vectors VALUES(301,1,{value},1)')
        write, = (p for p in nodes(root) if 'Lake Write Cost' in p)
        inserted.append(write['Lake Graph Maintenance Cost'])
    c.check('NULL vector does not link a vertex', inserted[0] > inserted[1] == 0, inserted)
    missing = c.scan('vector width fallback', 'SELECT id FROM {table}', table='lake_vectors')
    c.check('absent vector size uses width fallback', missing['Parquet Column Stats Files'] == 0 and
            missing['Parquet Projected Bytes'] > 0, 'vector width fallback')
    for mode in ('exact', 'pre', 'in', 'post'):
        name = 'vector ' + mode
        plan = c.scan(name, SCALAR, settings(mode), 'lake_vectors')
        c.check(name + ' filtered output reconciles', plan.get('Delta Actual Rows', -1) +
                plan.get('Parquet Actual Rows', -1) == plan['Actual Rows'], name)
        c.check_rows(name, SCALAR, settings(mode), 'lake_vectors', 'heap_vectors')
        c.check(name + ' ANN coverage', plan['Verified ANN File Coverage'] == (0 if mode == 'exact' else 2), name)
        if mode != 'exact':
            c.check(name + ' DiskANN preparation', plan['Estimated Indexed Files'] == 2 and
                    plan['Parquet Preparation Cost'] > 0, name)


def pruning_cases(c):
    db = c.database
    for name, transform in [('identity', ''), ('bucket', ",ARRAY['bucket(16)']::text[]")]:
        table = 'cost_' + name
        sql(db, f'CREATE FOREIGN TABLE {table} (id int,p int,val int) SERVER lake_srv '
            "OPTIONS(binding_mode 'create',lake_schema 'main')")
        sql(db, f"SELECT og_lake.set_partition('{table}'::regclass,ARRAY['p']::text[]{transform})")
        sql(db, f"SELECT og_lake.set_option('{table}'::regclass,'data_inlining_row_limit','1000')")
        sql(db, f'INSERT INTO {table} VALUES (1,10,100),(2,20,200),(3,10,300),(4,20,400)')
        sql(db, f"SELECT og_lake.flush('{table}'::regclass)")
        full = c.scan(name + ' all', 'SELECT * FROM {table}', table=table)
        part = c.scan(name + ' prune', 'SELECT * FROM {table} WHERE p=10', table=table)
        c.check(name + ' prune estimate agrees with execution', part['Estimated Pruned Files'] ==
                part['Pruned Files'] == 1 and part['Actual Rows'] == 2 and
                part['Parquet Scan Cost'] < full['Parquet Scan Cost'], name + ' prune')
        c.check(name + ' correct IDs', sql(db, f'SELECT id FROM {table} WHERE p=10 ORDER BY id') == '1\n3', table)


def skew_cases(c):
    db = c.database
    sql(db, "CREATE FOREIGN TABLE cost_skew (id int,k int) SERVER lake_srv "
        "OPTIONS(binding_mode 'create',lake_schema 'main')")
    sql(db, "SELECT og_lake.set_option('cost_skew'::regclass,'data_inlining_row_limit','50000')")
    sql(db, "INSERT INTO cost_skew SELECT i,CASE WHEN i<=9000 THEN 0 ELSE i END FROM generate_series(1,10000) i")
    index(db, 'cost_skew', 'cost_skew_idx', dict(kind='scalar', method='btree', column='k'))
    sql(db, 'ANALYZE cost_skew')
    cold = c.scan('rare key', 'SELECT id FROM {table} WHERE k=9876', table='cost_skew')
    hot = c.scan('hot key', 'SELECT id FROM {table} WHERE k=0', table='cost_skew')
    c.check('natural selection by frequency', cold['Lake Access Method'] == 'Lake Index Scan' and
            hot['Lake Access Method'] == 'Lake Seq Scan' and cold['Actual Rows'] == 1 and hot['Actual Rows'] == 9000,
            [cold['Lake Access Method'], hot['Lake Access Method']])
    costly = c.scan('random I/O', 'SELECT id FROM {table} WHERE k=9876',
                    'SET random_page_cost=12; ', table='cost_skew')
    c.check('random page cost changes index work', costly['Delta Scan Cost'] > cold['Delta Scan Cost'], 'random I/O')


def partition_cases(c):
    """Bind two real range leaves as in native_parent_partition_mutation.py."""
    from native_vector_scalar_fusion import literal

    c.receipt['active_case'] = 'partition setup'
    # DROP on a CREATE binding ends the DuckLake table from SQL 0.36 on.
    # Build detached sources in a fresh 0.35 database, then upgrade it
    # before binding or planning anything against the lake parent.
    admin, db = c.database, 'lake_cost_part_' + secrets.token_hex(6)
    owner = c.receipt['owner']
    data = Path(c.receipt['data_path']) / 'partition'
    c.receipt['partition_database'] = db
    initial = len(c.receipt['assertions'])
    c = CostChecks(db, c.receipt)
    sql(admin, f'CREATE DATABASE {db}')
    sql(db, "CREATE EXTENSION og_lake VERSION '0.35'")
    sql(db, f"SELECT og_lake.configure_internal_owner({literal(owner)}::name)")
    sql(db, f"SELECT og_lake.create_catalog('lake_srv','lake_meta',{literal(data)},NULL)")
    parent, heap = 'cost_partition_lake', 'cost_partition_heap'
    shape = '(shard int,id int,val int)'
    prefix = ("SET default_transaction_isolation='read committed'; SET enable_default_ustore_table=off; "
              "SET enable_vector_engine=off; SET query_dop=1;\n")
    for table in (heap, parent):
        sql(db, prefix + f'CREATE TABLE {table} {shape} PARTITION BY RANGE(shard) '
            '(PARTITION cost_low VALUES LESS THAN(10),PARTITION cost_high VALUES LESS THAN(20))')
        sql(db, f'ALTER TABLE {table} ENABLE ROW MOVEMENT')

    # Materialize independent inputs for the heap oracle. Detach only these
    # temporary foreign-table aliases, preserving their DuckLake table IDs.
    leaves, sources = [], []
    for name, first, last, offset in [('cost_low', 1, 128, 0), ('cost_high', 129, 160, 10)]:
        source = name + '_source'
        sql(db, f'CREATE FOREIGN TABLE {source} {shape} SERVER lake_srv '
            "OPTIONS(binding_mode 'create',lake_schema 'main')")
        sql(db, f"SELECT og_lake.set_option('{source}'::regclass,'data_inlining_row_limit','50000')")
        values = f'SELECT {offset}+i%8,i,i*10 FROM generate_series({first},{last}) i'
        for table in (source, heap):
            sql(db, prefix + f'INSERT INTO {table} ' + values)
        if name == 'cost_low':
            sql(db, f"SELECT og_lake.flush('{source}'::regclass)")
        leaves.append(int(sql(db, f"SELECT oid FROM pg_partition WHERE parentid='{parent}'::regclass "
                              f"AND parttype='p' AND relname='{name}'")))
        sources.append(int(sql(db, f"SELECT table_id FROM lake_meta.ducklake_table WHERE table_name='{source}' "
                               "AND end_snapshot IS NULL")))
        sql(db, f'DROP FOREIGN TABLE {source}')
    sql(db, "ALTER EXTENSION og_lake UPDATE TO '0.75'")
    version = sql(db, "SELECT extversion FROM pg_extension WHERE extname='og_lake'")
    c.check('partition SQL version', version == '0.75', version)
    sql(db, prefix + f"SELECT og_lake.bind_native_partition_readonly('{parent}'::regclass,'lake_srv'::name,"
        f'ARRAY{leaves}::oid[],ARRAY{sources}::bigint[])')
    sql(db, prefix + f"SELECT og_lake.enable_native_partition_insert('{parent}'::regclass)")
    rows = 'SELECT shard,id,val FROM {table}'
    scans = {}
    for label, predicate in [('all', ''), ('low', ' WHERE shard<10'), ('high', ' WHERE shard>=10')]:
        name = 'partition scan ' + label
        query = rows + predicate
        root = c.plan(name, query.format(table=parent), prefix, analyze=True)
        scan, = (p for p in nodes(root) if 'Native Lake Parent' in p)
        scans[label] = scan
        iterations = [p['Iterations'] for p in nodes(root) if 'Iterations' in p]
        c.check(name + ' selected leaves', iterations == [2 if label == 'all' else 1], iterations)
        c.check(name + ' finite work', numbers(scan, SCAN_FIELDS) and cost_pair(scan)[1] > 0, name)
        c.check_rows(name, query + ' ORDER BY id', prefix, parent, heap)
    low, high, both = scans['low'], scans['high'], scans['all']
    c.check('partition source totals', both.get('Delta Actual Rows') == 32 and
            both.get('Parquet Actual Rows') == 128 and high.get('Parquet Actual Loops') == 0 and
            low.get('Parquet Actual Rows') == 128, 'partition scan all')
    c.check('low file excluded from high scan', low['Parquet Physical Rows'] == both['Parquet Physical Rows'] == 128
            and low['Parquet Scan Cost'] > 0 and high['Parquet Physical Rows'] == high['Parquet Scan Cost'] == 0,
            'partition scan high')
    c.check('high delta excluded from low scan', high['Delta Scan Cost'] > 0 and
            both['Delta Physical Rows'] > low['Delta Physical Rows'], 'partition scan low')

    for operation, statement in [('Insert', 'INSERT INTO {table} VALUES(4,301,301),(15,302,302)'),
                                 ('Update', 'UPDATE {table} SET val=val+1 WHERE shard=1 AND id=1'),
                                 ('Delete', 'DELETE FROM {table} WHERE shard=11 AND id=129')]:
        name = 'partition ' + operation
        root = c.plan(name, statement.format(table=parent), prefix)
        write, = (p for p in nodes(root) if 'Lake Write Cost' in p)
        source, = write['Plans']
        extra = cost_pair(write)[1] - cost_pair(source)[1]
        c.check(name + ' charges routing once', write['Lake ' + operation + ' Rows'] > 0 and
                write['Lake Partition Routing Cost'] > 0 and abs(extra - write['Lake Write Cost']) < 0.02 and
                abs(sum(write[k] for k in WRITE_PARTS) - write['Lake Write Cost']) < 0.001, name)
        if operation != 'Insert':
            c.check(name + ' rechecks selected leaf', 0 < write['Lake Latest Row Check Cost'] <=
                    write['Lake Row Lock Cost'] and (write['Lake File Row Fraction'] > 0) == (operation == 'Update'),
                    name)
        ordinary = c.plan(name + ' heap', statement.format(table=heap), prefix)
        c.check(name + ' ordinary partition keeps input cost', all('Lake Write Cost' not in p and
                'Native Lake Parent' not in p for p in nodes(ordinary)) and
                abs(cost_pair(ordinary)[1] - sum(cost_pair(p)[1] for p in ordinary['Plans'])) < 0.02, name + ' heap')
        sql(db, prefix + 'BEGIN;\n' + statement.format(table=parent) + ';\n' + statement.format(table=heap) + ';\nCOMMIT')
        c.check_rows(name, rows + ' ORDER BY id', prefix, parent, heap)
    if all(item['passed'] for item in c.receipt['assertions'][initial:]):
        sql(admin, f'DROP DATABASE {db}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-parent', type=Path, required=True, help='private directory visible to local gaussdb')
    parser.add_argument('--output', type=Path, required=True, help='fresh result JSON path')
    args = parser.parse_args()
    if args.output.exists() or not args.data_parent.is_dir():
        parser.error('use an unused result path and an existing data parent')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix='lake-costs-', dir=args.data_parent.resolve()))
    token = secrets.token_hex(6)
    db, owner = 'lake_cost_' + token, 'lake_cost_owner_' + token
    admin = os.environ.get('PGDATABASE') or 'postgres'
    report = dict(status='fail', database=db, owner=owner, data_path=str(root), assertions=[], plans={})
    try:
        report['server'] = sql(admin, "SELECT version(),current_setting('port'),pg_postmaster_start_time()")
        sql(admin, f'CREATE DATABASE {db}')
        sql(admin, f"CREATE ROLE {owner} NOLOGIN NOINHERIT PASSWORD 'Og1!{secrets.token_hex(12)}'")
        setup(db, owner, root)
        checks = CostChecks(db, report)
        mixed = storage_cases(checks)
        write_cases(checks, mixed)
        merge_overlap_cases(checks)
        vector_cases(checks)
        pruning_cases(checks)
        skew_cases(checks)
        partition_cases(checks)
        failures = [item['name'] for item in report['assertions'] if not item['passed']]
        if failures:
            raise AssertionError('Failed checks: ' + ', '.join(failures))
        del report['active_case']
        sql(admin, f'DROP DATABASE {db}')
        sql(admin, f'DROP ROLE {owner}')
        shutil.rmtree(root)
        report['status'] = 'pass'
    except Exception as error:
        report['error'] = str(error)
        raise
    finally:
        args.output.write_text(json.dumps(report, indent=2) + '\n')
        print(f"{report['status']}: {len(report['assertions'])} checks; {args.output}", flush=True)


if __name__ == '__main__':
    main()
