"""Run only on a private cluster prepared with the og_dstore_row tablespace."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import secrets
import time
import psycopg2
from ordinary import connect, run, expect

def main():
    a,b = connect(),connect()
    schema = 'native_' + secrets.token_hex(4)
    print('schema',schema,flush=True)
    def q(sql):
        print(sql,flush=True)
        return run(a,sql)
    def r(sql):
        return run(b,sql)
    def reject(sql,state):
        try:
            q(sql)
        except psycopg2.Error as e:
            expect(e.pgcode,state)
            return
        raise AssertionError(sql+' was accepted')
    q('create schema '+schema)
    for session in (a,b):
        run(session, 'set search_path='+schema+', public; set enable_opfusion=off')
    q('create table a(i int primary key, v int) with(storage_type=astore)')
    q('create table u(i int primary key, v int) with(storage_type=ustore)')
    q('create table d(i int primary key, v int, note text) tablespace og_dstore_row')
    q("begin; insert into a values(1,10); insert into u values(1,10); insert into d "
      "select i,i*10,case when i%2=1 then 'd-'||i end from generate_series(1,1000) i; commit")
    seq=q("explain (analyze,verbose,costs off) select * from d")
    print(seq)
    expect(any('DStore rows' in x[0] for x in seq),True)
    expect(q('select count(*),sum(v),count(note) from d'),[(1000,5005000,500)])
    q('create index secondary_d on d(v)')
    q('set enable_seqscan=off')
    ix=q("explain (analyze,verbose,costs off) select note from d where v=110")
    print(ix)
    expect(any('Index Scan using secondary_d' in x[0] for x in ix),True)
    expect(q('select note from d where v=110'),[('d-11',)])
    expect(q('select i from d where v>=9970 order by v desc'),[(1000,),(999,),(998,),(997,)])
    mixed='select a.v,u.v,d.v from a join u using(i) join d using(i) where i=1'
    q('begin')
    for table in 'aud':
        q(f'update {table} set v=30 where i=1')
    q("savepoint first; insert into d values(1001,1,'ok'); savepoint second; delete from d where i=11")
    q('rollback to second')
    expect(q('select i from d where v=1 or v=110 order by i'),[(11,),(1001,)])
    q('rollback to first')
    expect(q('select i from d where v=1 or v=110 order by i'),[(11,)])
    expect(q(mixed),[(30,30,30)])
    expect(r(mixed),[(10,10,10)])
    q('commit')
    expect(r(mixed),[(30,30,30)])
    q('begin; delete from a; delete from u; delete from d where i=1; rollback')
    expect(r(mixed),[(30,30,30)])
    q('begin; update a set v=0; update u set v=0; update d set v=0 where i=1')
    reject("insert into d values(1,1,'bad')",'23505')
    q('rollback')
    expect(r(mixed),[(30,30,30)])
    q("begin; savepoint undo_err")
    reject("insert into d values(1,1,'bad')",'23505')
    q('rollback to undo_err')
    expect(q('select v from d where i=1'),[(30,)])
    q("commit")
    r('begin isolation level repeatable read')
    expect(r('select v from d where i=1'),[(30,)])
    q('update d set v=31 where i=1')
    expect(r('select v from d where i=1'),[(30,)])
    r('commit')
    expect(r('select v from d where i=1'),[(31,)])
    # The SQL snapshot predates the first access to the engine. A mixed
    # old/new result would violate repeatable read, including on deletes.
    for change in ('update d set v=42 where i=1','delete from d where i=1'):
        r('begin isolation level repeatable read')
        expect(r('select v from a where i=1'),[(30,)])
        q('begin; update a set v=42; update u set v=42; '+change+'; commit')
        try:
            r(mixed)
        except psycopg2.Error as error:
            expect(error.pgcode,'40001')
        else:
            raise AssertionError('late row snapshot should retry')
        finally:
            r('rollback')
        q("begin; update a set v=30; update u set v=30; delete from d where i=1; "
          "insert into d values (1,31,'d-1'); commit")
        expect(r(mixed),[(30,30,31)])
    with ThreadPoolExecutor(1) as pool:
        for cond,count in [('v=31',0),('v>=31',1)]:
            q('begin')
            try:
                q('update d set v=v+1 where i=1')
                waiter=pool.submit(r, 'update d set v=v+100 where i=1 and '+cond)
                time.sleep(.4)
                expect(waiter.done(),False)
                q('commit')
            finally:
                run(a,'rollback')
            expect(waiter.result(),'UPDATE '+str(count))
        q('begin')
        try:
            expect(q('select v from d where i=1 for update'),[(133,)])
            waiter=pool.submit(r,'delete from d where i=1')
            time.sleep(.4)
            expect(waiter.done(),False)
        finally:
            q('rollback')
        expect(waiter.result(),'DELETE 1')
    q("insert into d values(1,133,'d-1')")
    expect(q('select note from d where v=133'),[('d-1',)])
    q('alter table d rename to live')
    q("alter table live add column extra int")
    expect(q('select count(*) from live where extra is null'),[(1000,)])
    q('begin; truncate live')
    expect(q('select count(*) from live'),[(0,)])
    q('rollback')
    expect(q('select count(*) from live'),[(1000,)])
    q('delete from live where i>800')
    expect(q('select count(*),sum(v) from live'),[(800,3204123)])
    q('set enable_seqscan=on; set enable_indexscan=off')
    expect(q('select count(*),sum(v) from live'),[(800,3204123)])
    q('create table recycle(i int) tablespace og_dstore_row')
    q('insert into recycle values(88)')
    q('drop table recycle')
    q('create table recycle(i int) tablespace og_dstore_row')
    expect(q('select * from recycle'),[])
    q('begin; create table cancel_me(i int) tablespace og_dstore_row; insert into cancel_me values(1); rollback')
    expect(q("select count(*) from pg_class where relname='cancel_me'"),[(0,)])
    reject('create unlogged table illegal(i int) tablespace og_dstore_row','0A000')
    reject('create index incompatible on live(note)','0A000')
    reject('alter table live set tablespace pg_default','0A000')
    reject('alter table a set tablespace og_dstore_row','0A000')
    q('checkpoint')
    items=q("select relname,relfilenode,reltablespace,pg_relation_filepath(oid) from pg_class where "
            "oid='live'::regclass or oid in(select indexrelid from pg_index where indrelid='live'::regclass)")
    print(items)
    expect(len(items),3)
    for _,_,space,p in items:
        expect(space,16238)
        expect((Path(os.environ['PGDATA'])/p).stat().st_size,0)
    a.close()
    b.close()
    print('PASS row integration', schema)
if __name__=='__main__':
    main()
