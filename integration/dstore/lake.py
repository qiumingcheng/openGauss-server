"""Run the unchanged SQL 0.75 GV checks with DStore Delta and Delete placement."""
import argparse
import json
import os
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'opengauss-native-lake/tests'))
import native_gv_aligned as aligned
import native_gv_view as view
import native_gv_layout as layout

def placement(suite, oid):
    rows=suite.q("""
        SELECT c.relname,c.relfilenode,c.reltablespace,pg_relation_filepath(c.oid)
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public' AND c.relkind='r' AND c.relname ~ '_(dt|del)[0-9]+$'
        ORDER BY c.relname""")
    suite.result['members']=rows
    suite.check('Delta and Delete physically present',len(rows)>1,True)
    suite.check('DStore member placement',sorted(set(x[2] for x in rows)),[oid])
    suite.q('CHECKPOINT')
    for name,_,_,path in rows:
        suite.check(name+' zero-byte marker',(Path(os.environ['PGDATA'])/path).stat().st_size,0)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--mode',choices=['aligned','view','layout'],required=True)
    parser.add_argument('--cases',nargs='+')
    parser.add_argument('--rows',type=int,default=1000)
    args=parser.parse_args()
    if args.output.exists() or not os.environ['PGHOST'].startswith('/') or not args.work.is_dir():
        parser.error("require local socket, private work directory and fresh output")
    name=os.environ.get('DSTORE_TABLESPACE','og_dstore')
    oid={'og_dstore':16237,'og_dstore_row':16238}[name]
    args.layout='gv'
    klass, cases={'aligned':(aligned.AlignedSuite,aligned.CASES),'view':(view.ViewSuite,view.CASES),
                  'layout':(layout.GvSuite,layout.CASES)}[args.mode]
    if not args.cases:
        args.cases=list(cases)
    if set(args.cases)-set(cases):
        parser.error("unknown case")
    suite=klass(args)
    suite.result.update(status='fail', waits={}, layout=args.layout, mode=args.mode, rows=args.rows)
    try:
        if args.mode=='layout':
            suite.q('CREATE EXTENSION IF NOT EXISTS og_lake_gv')
            fn='make_delta(regclass,bigint)'
        else:
            suite.q('CREATE EXTENSION og_lake_gv_view')
            fn='gv_view_make_generation(text,text,regclass,bigint,text)'
            suite.check('triggers remain the default',suite.q('SHOW enable_native_lake_dml'),[('off',)])
        if args.mode != 'layout':
            suite.q(f'GRANT CREATE ON TABLESPACE {name} TO {suite.owner}')
        suite.q(f'ALTER FUNCTION lake_catalog.{fn} SET default_tablespace TO {name}')
        if args.mode != 'layout' and oid in (16237,16238):
            suite.q(f'ALTER FUNCTION lake_catalog.make_delta(regclass,bigint) SET default_tablespace TO {name}')
        suite.check('tablespace identity',suite.q(f"SELECT oid FROM pg_tablespace WHERE spcname='{name}'"),[(oid,)])
        suite.execute()
        placement(suite,oid)
        suite.result['status']='pass'
    except Exception as error:
        suite.result['error']=str(error)
        raise
    finally:
        suite.conn.close()
        suite.admin.close()
        suite.log.close()
        args.output.write_text(json.dumps(suite.result,indent=2,default=str)+'\n')
        print(suite.result['status'],len(suite.result['waits']),'waits,',len(suite.result['checks']),'checks')

if __name__=='__main__':
    main()
