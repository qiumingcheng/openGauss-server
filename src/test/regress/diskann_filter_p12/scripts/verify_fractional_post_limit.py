#!/usr/bin/env python3
"""Check the AUTO fixed-beam row estimate at the rounding boundary for LIMIT."""

import math
import re
import uuid

from verify_join_route_comparison import Notices
from verify_query_protocol import connect


def main():
    conn = connect()
    schema = 'vf_post_limit_' + uuid.uuid4().hex
    try:
        with conn.cursor() as cur:
            cur.execute('CREATE SCHEMA ' + schema)
            try:
                cur.execute('SET search_path TO ' + schema + ',public')
                cur.execute('CREATE TABLE docs(id int PRIMARY KEY, bucket int NOT NULL, v vector(3) NOT NULL) '
                            'WITH (storage_type=astore)')
                cur.execute("INSERT INTO docs SELECT i,i%10,('['||i||',1,1]')::vector "
                            'FROM generate_series(1,1000) i')
                cur.execute('CREATE INDEX docs_ann ON docs USING diskann(v vector_l2_ops)')
                cur.execute('CREATE TABLE acl(bucket int PRIMARY KEY, enabled bool NOT NULL) WITH (storage_type=astore)')
                cur.execute('INSERT INTO acl SELECT i,i=0 FROM generate_series(0,9) i')
                cur.execute('ANALYZE docs')
                cur.execute('ANALYZE acl')
                cur.execute("SET enable_diskann_filter=on; SET diskann_filter_mode=auto; SET enable_opfusion=off; "
                            "SET diskann_probes=96; SET client_min_messages=debug2")
                # Explain can issue more than psycopg2's default 50 notices.
                notices = Notices()
                conn.notices = notices
                for source in ('docs d WHERE d.bucket=0',
                               'docs d JOIN acl a ON a.bucket=d.bucket WHERE a.enabled'):
                    notices.items.clear()
                    cur.execute("EXPLAIN (COSTS OFF) SELECT d.id FROM " + source +
                                " ORDER BY d.v <-> '[0,1,1]'::vector LIMIT 10")
                    plan = '\n'.join(line for line, in cur.fetchall())
                    assert 'Filter Mode: POST' not in plan, plan
                    exclusions = [line for line in notices.items if 'DiskANN fixed route excluded from AUTO' in line]
                    estimates = [float(match.group(1)) for line in exclusions
                                 for match in re.finditer(r'estimated_output=([0-9.]+) requested_rows=10', line)]
                    assert any(math.isclose(rows, 9.6, abs_tol=0.00001) for rows in estimates), (source, exclusions)
            finally:
                cur.execute('DROP SCHEMA ' + schema + ' CASCADE')
    finally:
        conn.close()
    print('PASS fractional POST estimate for scan and join')


if __name__ == '__main__':
    main()
