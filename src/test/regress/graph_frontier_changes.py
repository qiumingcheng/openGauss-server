"""Non-monotone DISTINCT walks and terminal fallback on two graph AMs."""
import re
from graph_adj_v10 import connect, SCHEMA, check, plan

def ring(c):
    c.q("SET statement_timeout='45s'")
    c.q("CREATE TABLE people(id bigint PRIMARY KEY) WITH(storage_type=ustore)")
    c.q("INSERT INTO people SELECT i FROM generate_series(-3,5000) i")
    c.q("CREATE TABLE hops(id bigint PRIMARY KEY, src bigint NOT NULL, dst bigint NOT NULL) WITH(storage_type=ustore)")
    # A directed cycle with a moving 3,500-node window of constant size.
    c.q("INSERT INTO hops SELECT i,i,i%4800+1 FROM generate_series(1,4800) i")
    c.q("INSERT INTO hops SELECT i+5000,-1,i FROM generate_series(1,3500) i")
    c.q("INSERT INTO hops SELECT i+10000,i,-2 FROM generate_series(1,3500) i")
    c.q("INSERT INTO hops SELECT i+15000,i,i%4800+1 FROM generate_series(1,4800) i")
    c.q("INSERT INTO hops VALUES(20001,3,8100),(20002,8100,4500),(20003,7,8)")
    c.q("CREATE INDEX hops_out ON hops(src) INCLUDE(dst,id)")
    c.q("CREATE INDEX hops_in ON hops(dst) INCLUDE(src,id)")
    c.q("CREATE INDEX hops_adj ON hops USING graph_adj(dst,src) INCLUDE(id)")
    c.q("VACUUM FREEZE ANALYZE hops")
    c.q("ANALYZE people")
    c.q("""CREATE PROPERTY GRAPH circle VERTEX TABLES (people KEY (id) LABEL person)
             EDGE TABLES (hops KEY (id) SOURCE KEY (src) REFERENCES people (id)
               DESTINATION KEY (dst) REFERENCES people (id) LABEL link)""")
    seen=set()
    for phase in range(2):
        if phase:
            c.q("DELETE FROM people WHERE id IN (41, 2711)")
            c.q("INSERT INTO hops VALUES(20004,4,4010),(20005,100,4010),(20006,97,97),(20007,3501,4777)")
        # Hold a single snapshot for reference rows and every expansion.
        c.q("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        c.q("SET enable_seqscan=on; SET enable_indexscan=off; SET enable_indexonlyscan=off")
        vertices = {int(row[0]) for row in c.q("SELECT id FROM people")}
        rows = [tuple(map(int,r)) for r in c.q("SELECT src,dst FROM hops")]
        c.q("SET enable_indexonlyscan=on; SET enable_indexscan=on; SET enable_seqscan=off")
        for rev in [False,True]:
            adj={}
            for row in rows:
                s,t=row[::-1] if rev else row
                if s in vertices and t in vertices:
                    adj.setdefault(s,set()).add(t)
            start = -2 if rev else -1
            keys = {start}
            path = f"(v0 IS person WHERE v0.id=({start})::bigint)"
            for depth in range(1,11):
                path += (f"<-[e{depth} IS link]-" if rev else f"-[e{depth} IS link]->") + f"(v{depth} IS person)"
                keys = set().union(*(adj.get(x,()) for x in keys))
                if depth not in (1,4,7,10):
                    continue
                for route in ('adj','btree'):
                    sql = f"/*+ GraphRoute({route}) */ SELECT DISTINCT endpoint FROM GRAPH_TABLE(circle MATCH {path} COLUMNS(v{depth}.id AS endpoint)) AS gt"
                    result=[int(r[0]) for r in c.q(sql)]
                    check(len(result)==len(keys) and set(result)==keys, (phase,rev,depth,route,len(keys),len(result),sorted(set(result)^keys)[:10]))
                    if depth==10:
                        p=plan(c,sql)
                        m=re.search(r'Graph Delta Expansions: ([0-9]+)',p)
                        print('phase',phase,'reverse',rev,route,'deltas',m[1] if m else 'none',flush=True)
                        if m and int(m[1])>0:
                            seen.add((route,rev))
        c.q("COMMIT")
    check(len(seen)==4,seen)
    print('PASS 32 DISTINCT walks on rotating windows, lost and shared predecessors, missing vertices, duplicate edges and both directions')
if __name__=='__main__':
    c=connect()
    c.q("CREATE SCHEMA "+SCHEMA)
    try:
        ring(c)
    finally:
        c.q("ROLLBACK")
        c.q("DROP SCHEMA "+SCHEMA+" CASCADE")
        c.close()
