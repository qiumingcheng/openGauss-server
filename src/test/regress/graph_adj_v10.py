#!/usr/bin/env python3
"""Run against an isolated database using the same connection settings as P8."""
from concurrent.futures import ThreadPoolExecutor
from secrets import token_hex
from graph_ustore_p8_concurrency import Conn

SCHEMA = "adj_regress_" + token_hex(5)


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def connect():
    c = Conn()
    c.q(f"SET search_path={SCHEMA}, public; SET enable_seqscan=off; SET enable_graph_btree=on")
    return c


def plan(c, sql):
    return "\n".join(r[0] for r in c.q("EXPLAIN (ANALYZE, BUFFERS) " + sql))


def equivalent(c, query):
    c.q("SET enable_seqscan=off; SET enable_indexscan=on; SET enable_indexonlyscan=on")
    idx = c.q(query)
    c.q("SET enable_seqscan=on; SET enable_indexscan=off; SET enable_indexonlyscan=off")
    seq = c.q(query)
    c.q("SET enable_seqscan=off; SET enable_indexscan=on; SET enable_indexonlyscan=on")
    check(sorted(idx) == sorted(seq), (query, len(idx), len(seq), idx[:2], seq[:2]))


def append(n):
    c = connect()
    try:
        c.q(f"""INSERT INTO fresh SELECT i+{n}*2000, -1, i+{n}*2000, i
                FROM generate_series(1,2000) i""")
    finally:
        c.close()


def dense(c):
    """Compare DISTINCT walks to a separate adjacency-set model in both directions."""
    c.q("CREATE TABLE links(id bigint PRIMARY KEY,src bigint NOT NULL,dst bigint NOT NULL) WITH (storage_type=ustore)")
    c.q("INSERT INTO links SELECT i,-10,i FROM generate_series(1,4800) i")
    c.q("INSERT INTO links SELECT i+5000,i,-10 FROM generate_series(1,4800) i")
    c.q("""INSERT INTO links SELECT i+10000,i%4800+1, (i*71+i/11)%5900+1
           FROM generate_series(1,38000) i""")
    c.q("INSERT INTO links VALUES (51001,-10,7000),(51002,7000,5100),(51003,-10,-10),(51004,-10,9)")
    c.q("CREATE INDEX links_out ON links(src) INCLUDE(dst,id)")
    c.q("CREATE INDEX links_in ON links(dst) INCLUDE(src,id)")
    c.q("CREATE INDEX links_adj ON links USING graph_adj(dst,src) INCLUDE(id)")
    c.q("ANALYZE links")
    c.q("""CREATE PROPERTY GRAPH network VERTEX TABLES (person KEY (id) LABEL person)
             EDGE TABLES (links KEY (id) SOURCE KEY (src) REFERENCES person (id)
               DESTINATION KEY (dst) REFERENCES person (id) LABEL link)""")
    for phase in range(3):
        if phase == 1:
            c.q("DELETE FROM links WHERE src=-10 AND dst>0 AND dst%5=0")
            c.q("UPDATE links SET src=-10 WHERE id BETWEEN 10001 AND 10101")
            c.q("DELETE FROM person WHERE id=1234")
        if phase == 2:
            c.q("REINDEX INDEX links_adj")
        c.q("SET enable_seqscan=on; SET enable_indexscan=off; SET enable_indexonlyscan=off")
        vertices = set(int(r[0]) for r in c.q("SELECT id FROM person"))
        edges = [tuple(map(int,r)) for r in c.q("SELECT src,dst FROM links")]
        c.q("SET enable_indexscan=on; SET enable_indexonlyscan=on; SET enable_seqscan=off")
        for rev in (False,True):
            graph = {}
            for row in edges:
                src,dst = row[::-1] if rev else row
                if src in vertices and dst in vertices:
                    graph.setdefault(src,set()).add(dst)
            keys = {-10}
            path = "(v0 IS person WHERE v0.id=(-10)::bigint)"
            for depth in range(1,6):
                keys = set().union(*(graph.get(x,()) for x in keys))
                path += (f"<-[e{depth} IS link]-" if rev else f"-[e{depth} IS link]->") + f"(v{depth} IS person)"
                if depth not in (2,3,5):
                    continue
                for route in ('btree','adj'):
                    q = (f"/*+ GraphRoute({route}) */ SELECT DISTINCT endpoint FROM GRAPH_TABLE(network "
                         f"MATCH {path} COLUMNS(v{depth}.id AS endpoint)) AS gt")
                    result = [int(r[0]) for r in c.q(q)]
                    check(len(result)==len(keys) and set(result)==keys,
                          (phase,rev,depth,route,len(result),len(keys),sorted(set(result)^keys)[:10]))
    print("PASS 36 dense DISTINCT walks, two routes, reversed index keys, dangling IDs, mutations, reindex")


def packed(c):
    other = connect()
    try:
        c.q("CREATE TABLE packed(id bigint,src bigint NOT NULL,dst bigint NOT NULL,w bigint) WITH (storage_type=ustore)")
        c.q("INSERT INTO packed SELECT i,77,i,-i FROM generate_series(1,5000) i")
        c.q("INSERT INTO packed SELECT i+5000,i,77,i+111 FROM generate_series(1,5000) i")
        c.q("CREATE INDEX packed_adj ON packed USING graph_adj(src,dst) INCLUDE(id,w)")
        c.q("ANALYZE packed")
        look="SELECT id,src,dst,w FROM packed WHERE "
        def verify():
            for k in ['src=77','dst=77','src=77 AND dst=77','dst=1234','src=4000','dst=-4']:
                equivalent(c,look+k)
        verify()
        c.q("BEGIN ISOLATION LEVEL REPEATABLE READ")
        before=sorted(c.q(look+"src=77"))
        other.q("DELETE FROM packed WHERE src=77 AND id%3=0")
        other.q("UPDATE packed SET w=NULL WHERE dst=77 AND id%7=0")
        other.q("INSERT INTO packed SELECT i+10000,77,-i,NULL FROM generate_series(1,256) i")
        check(sorted(c.q(look+"src=77"))==before,"snapshot mismatch")
        c.q("COMMIT")
        verify()
        c.q("BEGIN")
        c.q("UPDATE packed SET w=777 WHERE src=77 AND id%2=0")
        c.q("DELETE FROM packed WHERE dst=77 AND id%5=0")
        verify()
        c.q("ROLLBACK")
        verify()
        c.q("VACUUM packed")
        verify()
        c.q("REINDEX INDEX packed_adj")
        verify()
        print('PASS packed tuples, two directions, mixed plain suffix, RR, rollback, vacuum, reindex')
    finally:
        other.close()
        c.q("ROLLBACK")


def pair_witnesses(c):
    """Cross the inline hash and witness limits, retaining every parallel-edge tie."""
    c.q("""CREATE TABLE routes(id bigint PRIMARY KEY,src bigint NOT NULL,dst bigint NOT NULL)
           WITH (storage_type=ustore);
           INSERT INTO routes SELECT i,1,i+1 FROM generate_series(1,150) i;
           INSERT INTO routes SELECT 200+i,i+1,200 FROM generate_series(1,150) i;
           INSERT INTO routes VALUES (501,1,2),(502,2,200);
           INSERT INTO routes SELECT 1000+i,i,i+1 FROM generate_series(300,327) i;
           CREATE INDEX ro_adj ON routes USING graph_adj(src,dst) INCLUDE(id);
           CREATE PROPERTY GRAPH roads VERTEX TABLES (person KEY (id) LABEL person)
             EDGE TABLES (routes KEY (id) SOURCE KEY (src) REFERENCES person (id)
               DESTINATION KEY (dst) REFERENCES person (id) LABEL route)""")
    for am in ('adj', 'ubtree'):
        if am == 'ubtree':
            c.q("""DROP INDEX ro_adj;
                   CREATE INDEX ro_src ON routes(src) INCLUDE(dst,id);
                   CREATE INDEX ro_dst ON routes(dst) INCLUDE(src,id)""")
        expected = [(2, i, 200+i) for i in range(1,151)] + [(2,501,201),(2,1,502),(2,501,502)]
        for direction, ends in [('out','1,200'),('in','200,1')]:
            result = c.q(f"""SELECT hops,edge_ids[1],edge_ids[2]
              FROM graph_paths('roads','routes',{ends},1,32,'all_shortest','walk','{direction}',1)""")
            want = expected if direction == 'out' else [(n,b,a) for n,a,b in expected]
            check(sorted(tuple(map(int,row)) for row in result)==sorted(want),(am,direction,len(result)))
        result = c.q("""SELECT hops,edge_ids[1],edge_ids[28],vertex_ids[29]
             FROM graph_paths('roads','routes',300,328,1,32,'shortest','walk','out',1)""")
        check(result == [('28','1300','1327','328')], (am,result))
    print("PASS pair search overflow, 153 shortest ties, both directions, 28-hop witness on ADJ and UBTree")


def run(c):
    c.q("""CREATE TABLE person (id bigint PRIMARY KEY) WITH (storage_type=ustore);
           INSERT INTO person SELECT generate_series(-20,6000);
           CREATE TABLE edges(id bigint NOT NULL, src bigint NOT NULL, dst bigint NOT NULL,
             w int, note text, other int DEFAULT 91) WITH (storage_type=ustore);
           INSERT INTO edges(id,src,dst,w,note)
             SELECT i,1,i,46, repeat('t',i%29) FROM generate_series(1,3000) i;
           INSERT INTO edges(id,src,dst,w,note) VALUES
             (65537,2,3,42,'hello'),(131073,2,3,NULL,NULL),(65538,3,2,-7,'ok'),
             (65539,4,5,999,'good'),(7,-7,-7,-1,'loop');
           CREATE INDEX adj ON edges USING graph_adj (src,dst) INCLUDE(id,w,note);
           CREATE PROPERTY GRAPH friends VERTEX TABLES (person KEY (id) LABEL person)
             EDGE TABLES (edges KEY (id) SOURCE KEY (src) REFERENCES person (id)
               DESTINATION KEY (dst) REFERENCES person (id) LABEL knows)""")
    c.q("ANALYZE edges")
    c.q("ANALYZE person")
    low = "SELECT id,w,note FROM edges WHERE src=2 ORDER BY id"
    for key in ("src=2", "dst=3", "src=-7", "src=1", "src=1 AND dst=2010", "src=2 AND dst=3"):
        query = "SELECT id,src,dst,w,note FROM edges WHERE " + key
        p = plan(c, query)
        check("Index Only Scan using adj" in p and "Heap Fetches: 0" in p, p)
        equivalent(c, query)
    check(c.q(low) == [('65537','42','hello'),('131073','','')], c.q(low))
    equivalent(c, "SELECT id,other FROM edges WHERE dst=3")
    print("PASS bulk, bidirectional IOS, nulls, duplicate endpoints, bigint, self-loop, heap fallback")
    hops = """SELECT DISTINCT endpoint FROM GRAPH_TABLE(friends MATCH
        (v0 IS person WHERE v0.id=2::bigint)-[e IS knows]->(v1 IS person)
        -[f IS knows]->(v2 IS person) COLUMNS(v2.id AS endpoint)) AS gt"""
    p = plan(c, hops)
    check("Graph Expand" in p and p.count("edge_heap_fetches=0") >= 2 and c.q(hops)==[('2',)],p)
    edge = """SELECT eid, cost, txt FROM GRAPH_TABLE(friends MATCH
      (a IS person WHERE a.id=2::bigint)-[e IS knows WHERE e.w > 0]->(b IS person)
      COLUMNS(e.id AS eid, e.w AS cost, e.note AS txt)) AS gt"""
    p = plan(c, edge)
    check(c.q(edge) == [('65537','42','hello')],p)
    check(("Index Only Scan using adj" in p and "Heap Fetches: 0" in p) or
          ("Graph Expand" in p and "edge_heap_fetches=0" in p), p)
    print("PASS GraphExpand, two hops and covered edge projection with predicate")
    second = connect()
    try:
        c.q("BEGIN ISOLATION LEVEL REPEATABLE READ")
        before = c.q(low)
        second.q("""BEGIN; UPDATE edges SET w=55,note='changed' WHERE src=2 AND id=65537;
                     DELETE FROM edges WHERE src=2 AND id=131073;
                     INSERT INTO edges VALUES (4294967299,2,6,20,'new',10)""")
        check(c.q(low)==before, "dirty read")
        second.q("COMMIT")
        check(c.q(low)==before, "repeatable read changed")
        c.q("COMMIT")
        after = [('65537','55','changed'), ('4294967299','20','new')]
        check(c.q(low)==after, c.q(low))
        c.q("BEGIN; DELETE FROM edges WHERE src=2; INSERT INTO edges VALUES(0,2,1,22,'xx',5)")
        check(c.q(low)==[('0','22','xx')], c.q(low))
        c.q("ROLLBACK")
        check(c.q(low)==after, c.q(low))
        c.q("UPDATE edges SET src=5,dst=4 WHERE src=2 AND dst=6")
        for key in ('src=2','src=5','dst=3','dst=4','dst=6'):
            equivalent(c, "SELECT id,w,note FROM edges WHERE "+key)
    finally:
        second.close()
    print("PASS concurrent repeatable read, update, delete, insert, own writes, rollback, moving endpoints")
    # Bind the same prepared operation repeatedly, distinguishing parallel
    # edges that share the two endpoints and low bits of their edge IDs.
    c.q("SET enable_opfusion=on")
    c.q("PREPARE reset_w(int,bigint,bigint,bigint) AS UPDATE edges SET w=$1 WHERE src=$2 AND dst=$3 AND id=$4")
    c.q("PREPARE remove_edge(bigint,bigint,bigint) AS DELETE FROM edges WHERE src=$1 AND dst=$2 AND id=$3")
    c.q("INSERT INTO edges VALUES (131073,2,3,21,'second',77)")
    c.q("EXECUTE reset_w(61,2,3,65537)")
    c.q("EXECUTE reset_w(62,2,3,131073)")
    c.q("EXECUTE reset_w(63,2,3,NULL)")
    c.q("EXECUTE reset_w(64,2,6,65537)")
    c.q("EXECUTE remove_edge(2,3,NULL)")
    check(c.q(low) == [('65537','61','changed'),('131073','62','second')], c.q(low))
    c.q("BEGIN")
    c.q("EXECUTE remove_edge(2,3,65537)")
    check(c.q(low) == [('131073','62','second')], c.q(low))
    c.q("ROLLBACK")
    c.q("EXECUTE remove_edge(2,3,131073)")
    check(c.q(low) == [('65537','61','changed')], c.q(low))
    c.q("UPDATE edges SET w=other,other=w WHERE src=2 AND dst=3 AND id=65537")
    check(c.q("SELECT w,other FROM edges WHERE src=2") == [('91','61')], "assignment read modified column")
    c.q("DEALLOCATE reset_w; DEALLOCATE remove_edge")
    c.q("BEGIN")
    c.q("SAVEPOINT s")
    c.q("UPDATE edges SET note='nested' WHERE src=2")
    c.q("ROLLBACK TO s")
    c.q("COMMIT")
    check(c.q(low)==[('65537','91','changed')], "subtransaction retained changed payload")
    covered = """/*+ GraphRoute(adj) */ SELECT eid, cost, txt FROM GRAPH_TABLE(friends MATCH
      (a IS person WHERE a.id=2::bigint)-[e IS knows WHERE e.w > 0]->(b IS person)
      -[f IS knows]->(d IS person) COLUMNS(e.id AS eid,e.w AS cost,e.note AS txt)) AS gt"""
    p = plan(c, covered)
    check(c.q(covered)==[('65537','91','changed')], p)
    check("Graph Expand" in p and "Graph Provider: adj" in p and p.count("edge_heap_fetches=0")>=2, p)
    uncovered = covered.replace("e.w AS cost", "e.other AS cost")
    check(c.q(uncovered)==[('65537','61','changed')], "missing heap attribute")
    p = plan(c, uncovered)
    check("edge_heap_fetches=1" in p, p)
    print("PASS prepared DML, NULL rebinding, assignments, savepoint, forced coverage and missing-column fetch")
    c.q("CREATE TABLE fresh(id bigint,src bigint NOT NULL,dst bigint NOT NULL,w int) WITH (storage_type=ustore)")
    c.q("CREATE INDEX fresh_adj ON fresh USING graph_adj(src,dst) INCLUDE(id,w)")
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(append, range(4)))
    check(c.q("SELECT count(*),sum(id) FROM fresh WHERE src=-1")==[('8000','32004000')], "lost append")
    c.q("UPDATE fresh SET w=w+2 WHERE src=-1 AND id%5=0")
    c.q("DELETE FROM fresh WHERE src=-1 AND id%7=0")
    c.q("VACUUM fresh")
    for q in ("src=-1", "dst=44", "dst=1000", "dst=6666", "dst=7999", "src=-1 AND dst=512"):
        equivalent(c, "SELECT id,src,dst,w FROM fresh WHERE "+q)
    c.q("REINDEX INDEX fresh_adj")
    equivalent(c, "SELECT id,src,dst,w FROM fresh WHERE src=-1")
    print("PASS empty build, 4 concurrent writers, directory splits, slab growth, vacuum and reindex")
    for stmt in ("CREATE INDEX bad ON fresh USING graph_adj(id,src)",
                 "CREATE INDEX bad ON fresh USING graph_adj(src,src)",
                 "CREATE INDEX bad ON fresh USING graph_adj(src,dst) WHERE w>0",
                 "CREATE INDEX bad ON fresh USING graph_adj(src,w)"):
        try:
            c.q(stmt)
        except RuntimeError as err:
            check("ERROR:" in str(err),err)
        else:
            raise AssertionError("accepted "+stmt)
    print("PASS DDL rejection")
    dense(c)
    packed(c)
    pair_witnesses(c)


if __name__ == "__main__":
    main = connect()
    main.q("CREATE SCHEMA " + SCHEMA)
    try:
        run(main)
    finally:
        try:
            main.q("ROLLBACK")
            main.q("DROP SCHEMA " + SCHEMA + " CASCADE")
        finally:
            main.close()
