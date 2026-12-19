#!/usr/bin/env python3
"""Compare lake vector/scalar plans and rows with an independent exact heap on a local instance."""

import argparse
from collections import Counter
from contextlib import closing
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys
import tempfile


DISTANCE = "f.v <-> '[15.375,0,1]'::vector"
SCALAR = (f"SELECT f.id, f.grp, {DISTANCE} AS d FROM {{table}} f "
          "WHERE f.v IS NOT NULL AND f.grp >= 1 ORDER BY d LIMIT 8")
DIM_JOIN = (f"SELECT f.id, d.tag, {DISTANCE} AS dist FROM {{table}} f "
            "JOIN dimension d ON d.grp = f.grp WHERE f.v IS NOT NULL AND d.enabled "
            "AND d.tag <> 'rare' ORDER BY dist LIMIT 12")
MODE_LABEL = r'Lake Vector Filter Mode:\s*(\w+)'
COVERAGE_LABEL = r'Verified ANN File Coverage:\s*(\d+)'
FILE_WORK = {'pre': 'Lake File PRE Source Positions', 'in': 'Lake File IN Graph Probes',
             'post': 'Lake File POST Shortlist Positions'}


def sql(database, statement):
    proc = subprocess.run(['gsql', '-X', '-Atq', '-d', database, '-v', 'ON_ERROR_STOP=1'],
                          input=statement + ';\n', capture_output=True, text=True, timeout=120)
    if proc.returncode:
        raise RuntimeError(proc.stderr.strip() or proc.stdout.strip())
    return proc.stdout.strip()


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def mirror(database, statement):
    sql(database, 'BEGIN;\n' + statement.format(table='heap_vectors') + ';\n' +
        statement.format(table='lake_vectors') + ';\nCOMMIT')


def index(database, table, name, spec):
    payload = literal(json.dumps(dict(version=1, **spec)))
    index_uuid = sql(database, f"SELECT og_lake.create_lake_index('{table}'::regclass,'{name}',{payload}::jsonb)")
    sql(database, f"SELECT og_lake.build_lake_index({literal(index_uuid)}::uuid)")


def setup(database, owner, root):
    sql(database, "CREATE EXTENSION og_lake VERSION '0.75'")
    sql(database, f"SELECT og_lake.configure_internal_owner('{owner}')")
    data_root = literal(root / 'data')
    sql(database, f"SELECT og_lake.create_catalog('lake_srv','lake_meta',{data_root},NULL)")
    shape = '(id int, grp int, v vector(3), grp16 smallint)'
    sql(database, 'CREATE TABLE heap_vectors ' + shape)
    sql(database, 'CREATE FOREIGN TABLE lake_vectors ' + shape +
        " SERVER lake_srv OPTIONS(binding_mode 'create',lake_schema 'main')")
    sql(database, "SELECT og_lake.set_option('lake_vectors'::regclass,'data_inlining_row_limit','50000')")
    for start in (1, 2):
        mirror(database, 'INSERT INTO {table} SELECT i, CASE WHEN i>=119 THEN 99 WHEN i%13=0 THEN NULL ELSE (i/2)%4 END, '
               "('[' || i::text || ',0,1]')::vector, CASE WHEN i%13=0 THEN NULL ELSE (i%7-3)::smallint END FROM " +
               f'generate_series({start},128,2) i')
        sql(database, "SELECT og_lake.flush('lake_vectors'::regclass)")
    # Inline survivors rank between file rows. NULL keys/vectors exercise SQL three-valued logic.
    mirror(database, "INSERT INTO {table} VALUES (201,1,'[15.35,0,1]',1),(202,2,'[15.7,0,1]',-3),"
           "(203,NULL,'[15.376,0,1]',NULL),(204,3,NULL,2)")
    store = root / 'indexes'
    store.mkdir()
    sql(database, f"SELECT og_lake.set_option('lake_srv'::name,'index_root',{literal(store)}::text)")
    vector_index = dict(kind='vector', method='diskann', column='v', metric='l2', enable_pq=False)
    index(database, 'lake_vectors', 'lake_vector_idx', vector_index)
    for metric in ('ip', 'cosine'):
        index(database, 'lake_vectors', 'lake_' + metric + '_idx', dict(vector_index, metric=metric))
    index(database, 'lake_vectors', 'lake_group_idx', dict(kind='scalar', method='btree', column='grp'))
    for table in ('hot_vectors', 'unindexed_vectors'):
        sql(database, f'CREATE FOREIGN TABLE {table} ' + shape +
            " SERVER lake_srv OPTIONS(binding_mode 'create',lake_schema 'main')")
        sql(database, f"SELECT og_lake.set_option('{table}'::regclass,'data_inlining_row_limit','50000')")
        sql(database, f'INSERT INTO {table} SELECT id,grp,v,grp16 FROM heap_vectors')
    index(database, 'hot_vectors', 'hot_vector_idx', vector_index)
    sql(database, 'CREATE TABLE dimension (grp int, tag text, enabled bool)')
    sql(database, "INSERT INTO dimension SELECT grp, tag, enabled FROM generate_series(0,3) grp "
        "CROSS JOIN (VALUES ('first',true),('repeat',true),('repeat',true),('hidden',false)) t(tag,enabled)")
    sql(database, "INSERT INTO dimension VALUES (99,'rare',true),(99,'hidden',false)")
    sql(database, 'CREATE TABLE dimension_detail AS SELECT id,grp,id % 3 <> 0 AS enabled FROM heap_vectors '
        'WHERE id IN (14,15,16,17,18,19,33,80,99,201,202)')
    for table in ('heap_vectors', 'lake_vectors', 'hot_vectors', 'dimension', 'dimension_detail'):
        sql(database, 'ANALYZE ' + table)


def settings(mode, probes=512):
    enabled = 'off' if mode == 'off' else 'on'
    policy = 'auto' if mode == 'off' else mode
    seqscan = 'on' if mode in ('auto', 'off') else 'off'
    return (f"SET enable_lake_ann=on; SET enable_diskann_filter={enabled}; "
            f"SET diskann_filter_mode='{policy}'; SET diskann_probes={probes}; SET enable_seqscan={seqscan};\n")


class Checks:
    def __init__(self, database, receipt):
        self.database = database
        self.receipt = receipt

    def check(self, name, condition, evidence):
        self.receipt['assertions'].append(dict(name=name, passed=bool(condition), evidence=evidence))
        if not condition:
            print(f'FAIL {name}', file=sys.stderr, flush=True)
        return bool(condition)

    def compare(self, name, template, mode, expected, *, table='lake_vectors', join=False, files=False, private_dml=None):
        self.receipt['active_case'] = name
        query = template.format(table=table)
        prefix = settings(mode)
        suffix = ''
        if private_dml:
            prefix += 'BEGIN; ' + private_dml.format(table=table) + ';\n'
            suffix = ';\nROLLBACK'
        got = sql(self.database, prefix + query + suffix).splitlines()
        if join:
            distances = [float(row.rsplit('|', 1)[-1]) for row in got]
            self.check(name + ' distance ordering', distances == sorted(distances), distances)
            same = Counter(got) == Counter(expected)
        else:
            same = got == expected
        self.check(name + ' exact rows', same, dict(actual=got, expected=expected))
        plan = sql(self.database, prefix + 'EXPLAIN (ANALYZE, VERBOSE, COSTS OFF) ' + query + suffix)
        self.receipt['plans'][name] = plan
        chosen = re.findall(MODE_LABEL, plan, re.I)
        if mode in ('exact', 'off') or (mode == 'auto' and not chosen):
            self.check(name + ' complete path', not chosen or all(s.lower() == 'exact' for s in chosen), chosen)
            if mode != 'off':
                self.check(name + ' avoids approximate candidates', 'verified DiskANN Parquet candidates' not in plan, plan)
        else:
            accepted = ('pre', 'in', 'post', 'exact') if mode == 'auto' else (mode,)
            if not self.check(name + ' selected mode', len(chosen) == 1 and chosen[0].lower() in accepted, chosen):
                return plan
            if join and chosen[0].lower() == 'post' and 'complete lake input; host join qualifies rows' in plan:
                self.check(name + ' completes input for host join', 'Actual File Access: complete SDK scan' in plan, plan)
            elif files and chosen[0].lower() != 'exact':
                coverage = [int(count) for count in re.findall(COVERAGE_LABEL, plan)]
                if join:
                    fallback = [int(count) for count in re.findall(r'Complete File Fallback Inputs:\s*(\d+)', plan)]
                    self.check(name + ' covered both files for the final outer key', len(coverage) == len(fallback) == 1
                               and coverage[0] > 0 and coverage[0] + fallback[0] == 2, plan)
                else:
                    self.check(name + ' used both indexed files', coverage == [2], plan)
                self.check(name + ' executed file filter',
                           re.search(FILE_WORK[chosen[0].lower()] + r':\s*[1-9]', plan) is not None, plan)
        return plan


def prepared_cases(database, checks):
    checks.receipt['active_case'] = 'generic prepared statement'
    template = SCALAR.replace("'[15.375,0,1]'::vector", '$1').replace('f.grp >= 1', 'f.grp >= $2')
    parameters = [("'[15.375,0,1]'", '1'), ("'[122.125,0,1]'", '99'),
                  ("'[122.125,0,1]'", 'NULL'), ("'[15.375,0,1]'", '1')]

    def execute(table, mode):
        script = (settings(mode) + 'SET plan_cache_mode=force_generic_plan; '
                  'PREPARE lake_probe(vector,int) AS ' + template.format(table=table) + ';\n')
        for position, (vector, threshold) in enumerate(parameters):
            script += f"SELECT 'query-{position}';\nEXECUTE lake_probe({vector},{threshold});\n"
        return sql(database, script + 'DEALLOCATE lake_probe').splitlines()

    expected = execute('heap_vectors', 'exact')
    checks.check('NULL prepared scalar parameter returns no rows',
                 expected.index('query-3') == expected.index('query-2') + 1, expected)
    for mode in ('pre', 'in', 'post'):
        got = execute('lake_vectors', mode)
        checks.check('generic plan rebinds distance and predicate ' + mode, got == expected,
                     dict(actual=got, expected=expected))


def unavailable_cases(database, checks):
    unsupported = SCALAR.replace('f.grp >= 1', 'abs(f.grp) >= 1')
    for name, table, template, override in [('missing index', 'unindexed_vectors', SCALAR, ''),
            ('lake ANN disabled', 'lake_vectors', SCALAR, 'SET enable_lake_ann=off;\n'),
            ('unsupported expression', 'lake_vectors', unsupported, '')]:
        checks.receipt['active_case'] = name
        expected = sql(database, template.format(table='heap_vectors')).splitlines()
        query = template.format(table=table)
        actual = sql(database, settings('auto') + override + query).splitlines()
        checks.check(name + ' automatic fallback', actual == expected, dict(actual=actual, expected=expected))
        plan = sql(database, settings('auto') + override + 'EXPLAIN (ANALYZE, VERBOSE, COSTS OFF) ' + query)
        checks.receipt['plans'][name + ' auto'] = plan
        checks.check(name + ' uses ordinary plan', not re.search(MODE_LABEL, plan), plan)
        for mode in ('pre', 'in', 'post'):
            try:
                sql(database, '\\set VERBOSITY verbose\n' + settings(mode) + override + query)
            except RuntimeError as exc:
                diagnostic = str(exc)
            else:
                diagnostic = 'query unexpectedly succeeded'
            checks.check(name + ' rejects ' + mode, re.search(r'\b0A000\b', diagnostic) is not None, diagnostic)


def smallint_cases(database, checks):
    predicates = [('ANY with NULL', 'f.grp16 = ANY(ARRAY[-2,1,NULL]::smallint[]) OR f.grp16 IS NULL', 8),
                  ('NOT IN with NULL', 'f.grp16 NOT IN (1::smallint,NULL::smallint)', 0),
                  ('empty ANY', 'f.grp16 = ANY(ARRAY[]::smallint[])', 0),
                  ('mixed boolean', '(f.grp16 > -2::int AND f.grp16 < 2::bigint) OR f.grp16 IS NULL', 8),
                  ('wide inequality', 'f.grp16 < 65536::int', 8),
                  ('wide equality', 'f.grp16 = 65536::bigint', 0)]
    for name, predicate, cardinality in predicates:
        query = SCALAR.replace('f.grp >= 1', '(' + predicate + ')')
        expected = sql(database, query.format(table='heap_vectors')).splitlines()
        checks.check(name + ' oracle cardinality', len(expected) == cardinality, expected)
        for mode in ('pre', 'in', 'post'):
            checks.compare('smallint ' + name + ' ' + mode, query, mode, expected)


def outer_join_cases(database, checks):
    query = (f'SELECT f.id,d.tag,{DISTANCE} AS dist FROM SOURCE '
             "ON f.grp=d.grp AND d.grp=2 AND d.tag='repeat' AND d.enabled "
             'WHERE f.grp>=1 AND f.v IS NOT NULL ORDER BY dist LIMIT 12')
    for kind, source in [('left', '{table} f LEFT JOIN dimension d'), ('right', 'dimension d RIGHT JOIN {table} f')]:
        template = query.replace('SOURCE', source)
        expected = sql(database, template.format(table='heap_vectors')).splitlines()
        checks.check(kind + ' retains unmatched rows and repeated matches', any('||' in row for row in expected)
                     and Counter(expected).most_common(1)[0][1] == 2, expected)
        for mode in ('pre', 'in', 'post'):
            plan = checks.compare('filtered ' + kind + ' ' + mode, template, mode, expected, files=True, join=True)
            checks.check(kind + ' executes the lake-side filter ' + mode,
                         re.search(FILE_WORK[mode] + r':\s*[1-9]', plan) is not None, plan)
    dim_match = "EXISTS (SELECT 1 FROM dimension d WHERE d.grp=f.grp AND d.enabled AND d.tag='repeat')"
    for kind, predicate, modes in [('exists', dim_match, ('pre', 'in', 'post')),
                                   ('not exists', 'NOT ' + dim_match, ('post', 'auto', 'exact'))]:
        template = SCALAR.replace('f.grp >= 1', predicate)
        expected = sql(database, template.format(table='heap_vectors')).splitlines()
        checks.check(kind + ' oracle retains a single copy per lake row',
                     len(expected) == len(set(expected)) == 8, expected)
        for mode in modes:
            checks.compare(kind + ' ' + mode, template, mode, expected, join=True)


def anti_membership_cases(database, checks):
    sql(database, 'CREATE TABLE excluded_groups (grp int, enabled bool)')
    sql(database, 'INSERT INTO excluded_groups VALUES (1,true),(1,true),(2,true),(99,false),(NULL,true)')
    sql(database, 'ANALYZE excluded_groups')
    match = 'NOT EXISTS (SELECT 1 FROM excluded_groups d WHERE d.grp=f.grp AND d.enabled)'
    template = SCALAR.replace('f.grp >= 1', match)
    expected = sql(database, template.format(table='heap_vectors')).splitlines()
    checks.check('anti oracle keeps NULL target keys and respects right-side filters',
                 any(row.split('|')[1] == '' for row in expected)
                 and not any(row.split('|')[1] in ('1', '2') for row in expected), expected)
    for table in ('lake_vectors', 'hot_vectors'):
        for mode in ('pre', 'in', 'post'):
            plan = checks.compare(table + ' bounded anti ' + mode, template, mode, expected, table=table, join=True)
            counter = FILE_WORK[mode] if table == 'lake_vectors' else 'Lake Inline Graph Candidate Probes'
            checks.check(table + ' anti executes ' + mode,
                         'InitPlan' in plan and re.search(counter + r':\s*[1-9]', plan) is not None, plan)

    # The host antijoin still owns SQL qualification. The extra cross-table
    # condition cannot be removed when deciding which distant keys qualify.
    residual = template.replace('AND d.enabled)', 'AND d.enabled AND abs(d.grp-f.id)<3)')
    expected = sql(database, residual.format(table='heap_vectors')).splitlines()
    for mode in ('auto', 'post', 'exact'):
        checks.compare('residual anti ' + mode, residual, mode, expected, join=True)

    sql(database, 'CREATE TABLE empty_groups(grp int)')
    empty = template.replace('excluded_groups', 'empty_groups').replace(' AND d.enabled', '')
    expected = sql(database, empty.format(table='heap_vectors')).splitlines()
    for mode in ('pre', 'in', 'post'):
        checks.compare('empty anti ' + mode, empty, mode, expected, join=True)

    # An upper bound is only a resource guard. A key beyond the first 65,536
    # rows may exclude a nearest neighbor and may never be silently dropped.
    sql(database, 'CREATE TABLE many_groups(grp int)')
    sql(database, 'INSERT INTO many_groups SELECT i FROM generate_series(1000,66536)i')
    sql(database, 'INSERT INTO many_groups VALUES (1)')
    sql(database, 'ANALYZE many_groups')
    large = empty.replace('empty_groups', 'many_groups')
    expected = sql(database, large.format(table='heap_vectors')).splitlines()
    checks.check('overflow anti oracle excludes the final key', len(expected) == 8
                 and not any(row.split('|')[1] == '1' for row in expected), expected)
    for mode in ('pre', 'in', 'post'):
        plan = checks.compare('oversized anti ' + mode, large, mode, expected, join=True)
        checks.check('oversized anti completes file input ' + mode,
                     'Actual File Access: complete SDK scan' in plan, plan)


def exercise(database, report):
    checks = Checks(database, report)
    file_count = sql(database, 'SELECT COUNT(*) FROM lake_meta.ducklake_data_file f '
                     'JOIN lake_meta.ducklake_table t ON t.table_id=f.table_id '
                     "WHERE t.table_name='hot_vectors' AND f.end_snapshot IS NULL")
    checks.check('hot table is entirely inline', file_count == '0', file_count)
    expected = sql(database, SCALAR.format(table='heap_vectors')).splitlines()
    for mode in ('exact', 'pre', 'in', 'post'):
        plan = checks.compare('inline-only ' + mode, SCALAR, mode, expected, table='hot_vectors')
        if mode != 'exact':
            checks.check('inline index executed ' + mode,
                         re.search(r'Actual Inline Access:[^\n]*diskann', plan, re.I) is not None
                         and re.search(r'Lake Inline Graph Candidate Probes:\s*[1-9]', plan) is not None, plan)
    for metric, operator in [('ip', '<#>'), ('cosine', '<=>')]:
        template = SCALAR.replace('<->', operator)
        if metric == 'cosine':
            template = template.replace('f.v IS NOT NULL', 'f.v IS NOT NULL AND vector_norm(f.v)>0')
        expected = sql(database, template.format(table='heap_vectors')).splitlines()
        for mode in ('pre', 'in', 'post'):
            checks.compare(metric + ' ' + mode, template, mode, expected, files=True)
    for label, template, k, is_join in [('scalar', SCALAR, 8, False), ('join', DIM_JOIN, 12, True)]:
        expected = sql(database, template.format(table='heap_vectors')).splitlines()
        checks.check(label + ' exact population', len(expected) == k, expected)
        checks.check(label + ' includes indexed and inline rows',
                     any(int(row.split('|')[0]) <= 128 for row in expected)
                     and any(int(row.split('|')[0]) > 128 for row in expected), expected)
        if is_join:
            checks.check('join oracle preserves duplicate matches', Counter(expected).most_common(1)[0][1] == 2
                         and all('|hidden|' not in row for row in expected), expected)
        for mode in ('exact', 'pre', 'in', 'post', 'auto', 'off'):
            checks.compare(f'{label} {mode}', template, mode, expected, files=True, join=is_join)
    sparse_join = DIM_JOIN.replace("d.tag <> 'rare'", "d.tag = 'rare'")
    expected = sql(database, sparse_join.format(table='heap_vectors')).splitlines()
    checks.check('sparse dimension matches only distant rows',
                 [int(row.split('|')[0]) for row in expected] == list(range(119, 129)), expected)
    for mode in ('exact', 'pre', 'in', 'post'):
        checks.compare('sparse join ' + mode, sparse_join, mode, expected, join=True)
    multi_join = (f'SELECT f.id,d.tag,s.id,{DISTANCE} AS dist FROM dimension d '
                  'JOIN dimension_detail s ON s.grp=d.grp JOIN {table} f ON f.grp=d.grp AND f.id=s.id '
                  "WHERE f.v IS NOT NULL AND d.enabled AND s.enabled AND d.tag<>'rare' ORDER BY dist LIMIT 12")
    expected = sql(database, multi_join.format(table='heap_vectors')).splitlines()
    checks.check('two dimensions produce duplicate matches', len(expected) == 12 and
                 Counter(expected).most_common(1)[0][1] == 2, expected)
    for mode in ('exact', 'pre', 'in', 'post'):
        checks.compare('two dimensions ' + mode, multi_join, mode, expected, join=True)
    left_join = (f'SELECT f.id,d.tag,{DISTANCE} AS dist FROM {{table}} f LEFT JOIN dimension d '
                 "ON f.grp=d.grp AND d.tag='rare' WHERE f.v IS NOT NULL ORDER BY dist LIMIT 8")
    expected = sql(database, left_join.format(table='heap_vectors')).splitlines()
    checks.check('outer join oracle preserves unmatched lake rows', len(expected) == 8
                 and all('||' in row for row in expected), expected)
    plan = checks.compare('left join post', left_join, 'post', expected, join=True)
    checks.check('preserved lake input is complete', 'complete lake input; host join qualifies rows' in plan
                 and 'Actual File Access: complete SDK scan' in plan, plan)
    probe_cases(database, checks)
    smallint_cases(database, checks)
    outer_join_cases(database, checks)
    anti_membership_cases(database, checks)
    # With NULLS LAST, a NULL vector still appears when LIMIT exceeds the non-NULL population.
    nullable = SCALAR.replace('f.v IS NOT NULL AND f.grp >= 1', 'f.id >= 201')
    expected = sql(database, nullable.format(table='heap_vectors')).splitlines()
    checks.check('short top-k includes the NULL distance', len(expected) == 4 and expected[-1] == '204|3|', expected)
    for mode in ('exact', 'pre', 'in', 'post'):
        checks.compare('nullable underfill ' + mode, nullable, mode, expected)
        if mode != 'exact':
            plan = checks.compare('inline-only underfill ' + mode, nullable, mode, expected, table='hot_vectors')
            checks.check('inline completes sparse graph ' + mode,
                         re.search(r'Lake Inline Graph Complete Scans:\s*[1-9]', plan) is not None, plan)
    private_dml = ("INSERT INTO {table}(id,grp,v) VALUES (205,1,'[15.375,0,1]'); "
                   "DELETE FROM {table} WHERE id=201")
    expected = sql(database, 'BEGIN; ' + private_dml.format(table='heap_vectors') + ';\n' +
                   SCALAR.format(table='heap_vectors') + ';\nROLLBACK').splitlines()
    checks.check('private insert replaces deleted nearest neighbor', expected and expected[0] == '205|1|0'
                 and all(not row.startswith('201|') for row in expected), expected)
    for mode in ('pre', 'in', 'post'):
        checks.compare('private transaction ' + mode, SCALAR, mode, expected, private_dml=private_dml)
    prepared_cases(database, checks)
    unavailable_cases(database, checks)
    # Ended file rows and changed scalar keys must be rechecked even with a READY graph.
    mirror(database, 'DELETE FROM {table} WHERE id=15')
    mirror(database, 'UPDATE {table} SET grp=0 WHERE id=14')
    expected = sql(database, SCALAR.format(table='heap_vectors')).splitlines()
    checks.check('mutated oracle excludes old versions', all(row.split('|')[0] not in ('14', '15')
                                                            for row in expected), expected)
    for mode in ('exact', 'pre', 'in', 'post'):
        checks.compare('post-DML ' + mode, SCALAR, mode, expected)


def probe_cases(database, checks):
    # AUTO competes against ordinary scans with the normal planner switches.
    # Forced POST makes the physical effect of the candidate budget measurable.
    templates = {
        'unfiltered': SCALAR.replace('WHERE f.v IS NOT NULL AND f.grp >= 1 ', ''),
        'wide': SCALAR.replace('f.grp >= 1', 'f.id >= 1'),
        'narrow': SCALAR.replace('f.grp >= 1', 'f.grp = 99'),
    }
    profile = {}
    checks.receipt['probe_cases'] = profile
    for label, template in templates.items():
        all_rows = sql(database, template.format(table='heap_vectors').replace(' LIMIT 8', '')).splitlines()
        for table in ('lake_vectors', 'hot_vectors'):
            query = template.format(table=table)
            for policy in (('auto', 'post') if label == 'wide' else ('auto',)):
                for probes in (4, 128):
                    name = f'{table} {label} {policy} probes {probes}'
                    checks.receipt['active_case'] = name
                    prefix = settings(policy, probes)
                    actual = sql(database, prefix + query).splitlines()
                    plan = sql(database, prefix + 'EXPLAIN (ANALYZE, VERBOSE, COSTS OFF) ' + query)
                    checks.receipt['plans'][name] = plan
                    def field(label):
                        result = re.search(r'^\s*' + re.escape(label) + r':\s*([^\n]+)', plan, re.M)
                        return result.group(1).strip() if result else None
                    observation = dict(mode=field('Lake Vector Filter Mode'), beam=field('Lake ANN Candidate Beam'),
                                       inline_access=field('Actual Inline Access'), file_access=field('Actual File Access'),
                                       file_shortlist=field(FILE_WORK['post']), inline_probes=field('Lake Inline Graph Candidate Probes'),
                                       file_fallback=field('Complete File Fallback Inputs'),
                                       inline_completion=field('Lake Inline Graph Complete Scans'),
                                       recall_at_8=len(set(actual) & set(all_rows[:8])) / len(all_rows[:8]))
                    profile[name] = observation
                    distances = [float(row.rsplit('|', 1)[-1]) for row in actual]
                    checks.check(name + ' qualified ordered neighbors', len(actual) == min(8, len(all_rows))
                                 and len(set(actual)) == len(actual) and set(actual).issubset(all_rows)
                                 and distances == sorted(distances), dict(actual=actual, exact=all_rows[:8]))
                    if observation['mode'] or policy == 'post':
                        checks.check(name + ' effective beam', observation['beam'] == str(max(8, probes)), observation)
                    if policy == 'post':
                        checks.check(name + ' used post-filtering', observation['mode'] == 'post', observation)
    for table, counter in [('lake_vectors', 'file_shortlist'), ('hot_vectors', 'inline_probes')]:
        small = profile[table + ' wide post probes 4'][counter]
        large = profile[table + ' wide post probes 128'][counter]
        checks.check(table + ' probe budget changes actual graph work', small is not None and large is not None
                     and 0 < int(small) < int(large), dict(low=small, high=large, counter=counter))


def concurrent_visibility(database, report):
    import psycopg2

    report['active_case'] = 'read-committed cursor snapshots across a concurrent commit'
    checks = Checks(database, report)
    with closing(psycopg2.connect(dbname=database)) as reader, closing(psycopg2.connect(dbname=database)) as writer:
        reader.set_session(isolation_level='READ COMMITTED')
        with reader.cursor() as scan, writer.cursor() as edit:
            def rows(table, mode):
                scan.execute(settings(mode))
                scan.execute(SCALAR.format(table=table))
                return scan.fetchall()

            before = rows('heap_vectors', 'exact')
            old_id = before[0][0]
            modes = ('pre', 'in', 'post')
            # Each DECLARE opens a portal with its own statement snapshot.
            # Change the tables before reading the first row from any portal.
            for mode in modes:
                scan.execute(settings(mode))
                scan.execute('DECLARE lake_' + mode + ' CURSOR FOR ' + SCALAR.format(table='lake_vectors'))
            for table in ('heap_vectors', 'lake_vectors'):
                edit.execute('DELETE FROM ' + table + ' WHERE id=%s', (old_id,))
                edit.execute('INSERT INTO ' + table + "(id,grp,v) VALUES(4141,1,'[15.375,0,1]')")
            writer.commit()
            for mode in modes:
                scan.execute('FETCH ALL FROM lake_' + mode)
                previous = scan.fetchall()
                checks.check('open cursor holds snapshot across concurrent commit ' + mode, previous == before, previous)
            reader.commit()
            after = rows('heap_vectors', 'exact')
            checks.check('new snapshot sees the replacement', after[0][0] == 4141 and
                         old_id not in [row[0] for row in after], after)
            for mode in ('pre', 'in', 'post'):
                visible = rows('lake_vectors', mode)
                checks.check('new snapshot sees the committed versions ' + mode, visible == after, visible)


def pq_cases(database, report):
    checks = Checks(database, report)
    report['active_case'] = 'product-quantized file'
    shape = '(id integer, grp integer, v vector(16))'
    sql(database, 'CREATE TABLE pq_oracle ' + shape)
    sql(database, 'CREATE FOREIGN TABLE pq_vectors ' + shape +
        " SERVER lake_srv OPTIONS(binding_mode 'create',lake_schema 'main')")
    # Keep the distance order unique while training all four PQ chunks.
    coordinates = ["(i + sin(i * .37 + " + str(j) + ") * .01)::text" for j in range(16)]
    vector = "('[' || " + " || ',' || ".join(coordinates) + " || ']')::vector"
    sql(database, 'INSERT INTO pq_oracle SELECT i,i%4,' + vector + ' FROM generate_series(1,512)i')
    sql(database, 'INSERT INTO pq_vectors SELECT * FROM pq_oracle')
    sql(database, "SELECT og_lake.flush('pq_vectors'::regclass)")
    spec = dict(version=1, kind='vector', method='diskann', column='v', metric='l2', pq=True, pq_chunks=4)
    index = sql(database, "SELECT og_lake.create_lake_index('pq_vectors'::regclass,'fusion_pq',"
                + literal(json.dumps(spec)) + '::jsonb)')
    sql(database, f'SELECT og_lake.build_lake_index({literal(index)}::uuid)')
    target = literal('[' + ','.join(['85.35'] * 16) + ']') + '::vector'
    template = ('SELECT id,grp,v <-> ' + target + ' AS distance FROM {table} '
                'WHERE v IS NOT NULL AND grp>=1 ORDER BY distance LIMIT 5')
    expected = sql(database, template.format(table='pq_oracle')).splitlines()
    checks.check('PQ heap oracle yields five neighbors', len(expected) == 5, expected)
    for mode in ('pre', 'in', 'post'):
        plan = checks.compare('PQ ' + mode, template, mode, expected, table='pq_vectors')
        checks.check('PQ frontier scored candidates in ' + mode,
                     bool(re.search(r'Verified PQ File Coverage:\s*[1-9]', plan)), plan)


def explain_cases(database, report):
    """Exercise the public display separately from VERBOSE diagnostic checks."""
    checks = Checks(database, report)
    report['active_case'] = 'lake explain'

    def plan(name, query, expected, *, options='COSTS OFF', absent=(), prefix=settings('exact')):
        text = sql(database, prefix + 'EXPLAIN (' + options + ') ' + query)
        report['plans']['explain ' + name] = text
        checks.check('explain ' + name, all(item in text for item in expected)
                     and not any(item in text for item in absent), text)
        return text

    base = 'SELECT id FROM lake_vectors WHERE '
    detail = ('Cost Model:', 'Planned Inline Access:', 'Native Lake:', 'Lake SMP:')
    plan('sequential', base + 'id = 7', ('Lake Seq Scan on lake_vectors', 'Filter: (id = 7)'),
         absent=detail + ('Index Cond:', 'Delta Access:'), prefix='')
    plan('ordinary table', 'SELECT id FROM heap_vectors WHERE id=7',
         ('Seq Scan on heap_vectors',), absent=('Lake ',), prefix='')
    plan('DML target', 'UPDATE lake_vectors SET grp = 42 WHERE id=7',
         ('Update on lake_vectors', 'Lake Seq Scan on lake_vectors', 'Filter: (id = 7)'), prefix='')
    plan('branch-local paths', 'SELECT * FROM (SELECT * FROM lake_vectors UNION ALL '
         'SELECT * FROM hot_vectors) q WHERE grp=1',
         ('Append', 'Lake Index Scan using lake_group_idx', 'Lake Seq Scan on hot_vectors'))
    mixed = base + 'grp = 2 AND id > 1'
    plan('lookup and residual', mixed, ('Lake Index Scan using lake_group_idx on lake_vectors',
         'Index Cond: (grp = 2)', 'Filter: (id > 1)'), absent=detail + ('Delta Access:',))
    plan('two bounds', base + '1 <= grp AND grp < 3', ('Index Cond:', 'Filter:', '1 <= grp', 'grp < 3'))
    plan('null', base + 'grp IS NULL', ('Index Cond: (grp IS NULL)',), absent=('Filter:',))
    plan('array', base + 'grp IN (1,2)', ('Index Cond: (grp = ANY',), absent=('Filter:',))
    plan('generic key', 'EXECUTE lake_param(2)', ('Index Cond: (grp = $1)', 'Filter: (id > 1)'),
         prefix=settings('exact') + 'SET plan_cache_mode=force_generic_plan; PREPARE lake_param(int) AS '
         + base + 'grp=$1 AND id>1;\n')
    plan('rebind', 'SELECT d.grp, (SELECT count(*) FROM lake_vectors f WHERE f.grp=d.grp) FROM dimension d',
         ('Index Cond: (grp = d.grp)', 'Access Summary: last scan'), options='ANALYZE, COSTS OFF')
    plan('actual coverage', mixed, ('Delta Access: B-tree Index Scan', 'Parquet Access: Sorted Index Scan',
         'Indexed Files: 2', 'Full Scan Files: 0'), options='ANALYZE, COSTS OFF', absent=detail)
    plan('zero iterations', mixed + ' LIMIT 0', ('never executed',), options='ANALYZE, COSTS OFF',
         absent=('Delta Access:', 'Indexed Files:', 'Full Scan Files:'))
    plan('verbose diagnostics', mixed, detail + ('Lake Snapshot:', 'Actual Inline Access: native B-tree'),
         options='ANALYZE, VERBOSE, COSTS OFF')
    raw = plan('structured', mixed, ('"Lake Access Method"',), options='ANALYZE, FORMAT JSON, COSTS OFF')
    node = json.loads(raw)[0]['Plan']
    expected = {'Node Type': 'Foreign Scan', 'Lake Access Method': 'Lake Index Scan',
                'Index Name': 'lake_group_idx', 'Index Cond': '(grp = 2)', 'Filter': '(id > 1)',
                'Verified Scalar File Coverage': 2, 'Indexed Files': 2, 'Full Scan Files': 0}
    checks.check('structured plan preserves FDW identity and counters',
                 all(node.get(k) == v for k, v in expected.items()), node)
    for mode in ('pre', 'in', 'post'):
        plan(mode, SCALAR.format(table='lake_vectors'),
             ('Limit', '->  Sort', 'Lake DiskANN Index Scan using lake_vector_idx', 'Order By: (v <->',
              'Filter Mode: ' + mode.title() + '-Filter', 'Parquet Access: DiskANN Index Scan'),
             prefix=settings(mode), options='ANALYZE, COSTS OFF', absent=detail + ('Index Fallback:',))
    # Materialize a generic plan, then turn ANN off without re-planning.
    generic = SCALAR.format(table='lake_vectors').replace("'[15.375,0,1]'::vector", '$1')
    execute = "EXECUTE lake_ann_key('[15.375,0,1]')"
    cached = (settings('pre') + 'SET plan_cache_mode=force_generic_plan; PREPARE lake_ann_key(vector) AS '
              + generic + '; EXPLAIN (COSTS OFF) ' + execute + '; SET enable_lake_ann=off;\n')
    plan('cached ANN fallback', execute, ('Order By: (v <-> $1)', 'Index Fallback: Seq Scan',
         'Delta Access: Seq Scan', 'Parquet Access: Seq Scan', 'Indexed Files: 0', 'Full Scan Files: 2'),
         prefix=cached, options='ANALYZE, COSTS OFF')

    # The second file is flushed after the bitmap was built. A bitmap file
    # also counts as scalar coverage, so it must only be subtracted once.
    sql(database, "CREATE FOREIGN TABLE mixed_files (id int, grp int) SERVER lake_srv "
                  "OPTIONS(binding_mode 'create',lake_schema 'main')")
    sql(database, "SELECT og_lake.set_option('mixed_files'::regclass,'data_inlining_row_limit','50000')")
    for i in (0, 1000):
        sql(database, f'INSERT INTO mixed_files SELECT i,i%16 FROM generate_series({i+1},{i+1000}) i')
        sql(database, "SELECT og_lake.flush('mixed_files'::regclass)")
        if i == 0:
            index(database, 'mixed_files', 'Group Bitmap', dict(kind='scalar', method='bitmap', column='grp'))
    sql(database, 'INSERT INTO mixed_files VALUES(2001,1)')
    probe = 'SELECT * FROM mixed_files WHERE grp=1'
    plan('partial bitmap', probe, ('Lake Index Scan using "Group Bitmap" on mixed_files',
         'Planned File Coverage: 1 of 2', 'Parquet Access: Bitmap Index Scan + Seq Scan',
         'Rows Removed by Index Recheck:', 'Indexed Files: 1', 'Full Scan Files: 1'),
         options='ANALYZE, COSTS OFF', absent=('Rows Removed by Filter:', 'Index Fallback:'))
    plan('partial bitmap counters', probe, ('Verified Bitmap File Coverage: 1',
         'Verified Scalar File Coverage: 1', 'Complete File Fallback Inputs: 1'),
         options='ANALYZE, VERBOSE, COSTS OFF')
    result = sql(database, settings('exact') + probe + ' ORDER BY id')
    checks.check('bitmap lookup returns indexed, fallback and delta rows',
                 result.splitlines() == [f'{i}|1' for i in range(1, 2002, 16)], result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-parent', type=Path, required=True, help='private directory visible to local gaussdb')
    parser.add_argument('--output', type=Path, required=True, help='fresh result JSON path')
    parser.add_argument('--pq', action='store_true', help='also verify PQ scoring on a CPU-PQ build')
    parser.add_argument('--mvcc', action='store_true', help='verify concurrent snapshots using psycopg2')
    parser.add_argument('--explain', action='store_true', help='check text, JSON and mixed bitmap coverage on a bitmap build')
    args = parser.parse_args()
    if args.output.exists() or not args.data_parent.is_dir():
        parser.error('use an unused result path and an existing data parent')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    root = Path(tempfile.mkdtemp(prefix='lake-vector-filter-', dir=args.data_parent.resolve()))
    token = secrets.token_hex(6)
    database, owner = 'lake_vf_' + token, 'lake_vf_owner_' + token
    admin_db = os.environ.get('PGDATABASE') or 'postgres'
    report = dict(status='fail', database=database, owner=owner, data_path=str(root), assertions=[], plans={})
    try:
        report['server'] = sql(admin_db, "SELECT version(),current_setting('port'),pg_postmaster_start_time()")
        sql(admin_db, f'CREATE DATABASE {database}')
        sql(admin_db, f"CREATE ROLE {owner} NOLOGIN NOINHERIT PASSWORD 'Og1!{secrets.token_hex(12)}'")
        setup(database, owner, root)
        if args.explain:
            explain_cases(database, report)
        exercise(database, report)
        if args.pq:
            pq_cases(database, report)
        if args.mvcc:
            concurrent_visibility(database, report)
        failures = [check['name'] for check in report['assertions'] if not check['passed']]
        if failures:
            raise AssertionError('Failed checks: ' + ', '.join(failures))
        del report['active_case']
        sql(admin_db, f'DROP DATABASE {database}')
        sql(admin_db, f'DROP ROLE {owner}')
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
