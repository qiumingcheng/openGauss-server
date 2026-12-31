"""Use the configured Makefiles to compile and relink a private Release copy."""
import concurrent.futures
import hashlib
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile

tools = Path(__file__).resolve().parent
repo = tools.parents[1]
out = Path(os.environ['OGMW_OUT'])
src = out / 'src'
kernel = src / 'src/gausskernel'
logs = out / 'logs'
logs.mkdir(exist_ok=True)
units = out / 'units.txt'
base = (out/'.seed').read_text().splitlines()[2]
# Compile the complete feature on a cold build as well. A stale object
# in the donor must never make one of these code paths silently disappear.
required = {
    'src/common/backend/nodes/copyfuncs.cpp',
    'src/common/backend/utils/cache/plancache.cpp',
    'src/common/backend/utils/misc/guc/guc_sql.cpp',
    'src/gausskernel/cbb/communication/dstore_px_comm.cpp',
    'src/gausskernel/cbb/communication/libcomm.cpp',
    'src/gausskernel/cbb/communication/libcomm_common.cpp',
    'src/gausskernel/cbb/communication/libcomm_utils/libcomm_interface.cpp',
    'src/gausskernel/cbb/communication/libcomm_utils/libcomm_shakehands.cpp',
    'src/gausskernel/cbb/communication/libcomm_utils/libcomm_thread.cpp',
    'src/gausskernel/optimizer/commands/auto_parameterization.cpp',
    'src/gausskernel/optimizer/commands/explain.cpp',
    'src/gausskernel/optimizer/commands/prepare.cpp',
    'src/gausskernel/optimizer/gplanmgr/gplanmgr.cpp',
    'src/gausskernel/optimizer/path/allpaths.cpp',
    'src/gausskernel/optimizer/plan/planner.cpp',
    'src/gausskernel/optimizer/rewrite/rewriteHandler.cpp',
    'src/gausskernel/process/postmaster/og_record_time.cpp',
    'src/gausskernel/process/postmaster/postmaster.cpp',
    'src/gausskernel/process/stream/execStream.cpp',
    'src/gausskernel/process/stream/streamCore.cpp',
    'src/gausskernel/process/stream/streamMain.cpp',
    'src/gausskernel/process/stream/streamProducer.cpp',
    'src/gausskernel/process/tcop/postgres.cpp',
    'src/gausskernel/runtime/executor/dstore_px_cache.cpp',
    'src/gausskernel/runtime/executor/dstore_px_exchange.cpp',
    'src/gausskernel/runtime/executor/dstore_px_exec.cpp',
    'src/gausskernel/runtime/executor/dstore_px_join.cpp',
    'src/gausskernel/runtime/executor/dstore_px_local.cpp',
    'src/gausskernel/runtime/executor/dstore_px_plan.cpp',
    'src/gausskernel/runtime/executor/dstore_px_stream.cpp',
    'src/gausskernel/runtime/executor/execUtils.cpp',
    'src/gausskernel/runtime/executor/nodeAgg.cpp',
    'src/gausskernel/runtime/executor/nodeHashjoin.cpp',
    'src/gausskernel/runtime/executor/nodeMergejoin.cpp',
    'src/gausskernel/runtime/executor/nodeModifyTable.cpp',
    'src/gausskernel/runtime/executor/nodeNestloop.cpp',
    'src/gausskernel/runtime/executor/nodeSeqscan.cpp',
    'src/gausskernel/storage/access/heap/heapam.cpp',
    'src/gausskernel/storage/ipc/ipc.cpp',
    'src/gausskernel/storage/smgr/smgr.cpp',
}
if units.exists():
    required.update(units.read_text().splitlines())
for item in sys.argv[1:]:
    p = Path(item)
    if p.is_absolute():
        p = p.relative_to(repo)
    if p.suffix != '.cpp' or p.parts[0] != 'src' or '..' in p.parts:
        raise SystemExit('Expected an openGauss src/.../*.cpp path: ' + item)
    required.add(str(p))


def git(*args):
    return subprocess.check_output(['git', '-C', repo, *args], text=True).splitlines()


def sync(name):
    source, dest = repo/name, src/name
    if not source.is_file() or dest.is_symlink():
        raise SystemExit('Expected regular file: ' + name)
    if not dest.exists() or dest.read_bytes() != source.read_bytes():
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, dest)


# Include new headers, without silently linking another developer's partial .cpp file.
headers = git('diff', '--name-only', base, '--', 'src')
headers += git('ls-files', '--others', '--exclude-standard', '--', 'src')
for path in headers:
    if path.endswith(('.h', '.hpp', '.inc')):
        sync(path)
for path in sorted(required | {'integration/dstore/multiwrite_adapter.inc',
                               'integration/dstore/multiwrite_session.inc'}):
    sync(path)


def prepare_row_adapter():
    # Always start from the pinned V3 copy. Existing builds pick up changes
    # through heapam.mw.d, with no edits to the seed or archived source.
    pinned = out / 'multiwrite/src/gausskernel/storage/access/heap'
    dest = src / 'integration/dstore'
    names = ('dstore_row.inc', 'dstore_index.inc')
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        for name in names:
            shutil.copyfile(pinned/name, Path(tmp)/name)
        subprocess.run(['patch', '--batch', '--forward', '--fuzz=0', '--silent', '-p1',
                        '--input', str(tools/'multiwrite_session.patch')], cwd=tmp, check=True)
        for name in names:
            generated = Path(tmp)/name
            target = dest/name
            if not target.exists() or generated.read_bytes() != target.read_bytes():
                generated.replace(target)


prepare_row_adapter()


def expand(directory, expr):
    # Query commands without invoking recursive make or regenerating catalogs.
    result = subprocess.check_output(
        ['make','-s','-n','--no-print-directory','-f','Makefile','-f','-','mw-command'],
        cwd=directory, text=True, input='mw-command:\n\t' + expr + '\n')
    args = shlex.split(result.splitlines()[-1])
    if not args or Path(args[0]).name != 'g++':
        raise RuntimeError('Unexpected compiler: ' + result[:200])
    return args


def compile_one(name):
    path = src/name
    obj = path.with_suffix('.o')
    dep = obj.with_suffix('.mw.d')
    cwd = path.parent
    if not (cwd/'Makefile').exists():
        cwd = kernel/'process/tcop'
    args = expand(cwd, '$(COMPILE.cpp)')
    # Only the disposable pair test build supports local receive fixtures.
    # Include the switch in the reuse key so a normal rebuild removes all hooks.
    if name.endswith(('/dstore_px_comm.cpp', '/dstore_px_exec.cpp')) and os.getenv('OGMW_TEST_WIRE_FAULTS') == '1':
        args.append('-DDSTORE_PX_TEST_WIRE_FAULTS=1')
    test_ver = os.getenv('OGMW_TEST_WIRE_VERSION')
    if name.endswith(('/dstore_px_comm.cpp', '/dstore_px_exec.cpp')) and test_ver:
        args.append('-DDSTORE_PX_TEST_WIRE_VERSION=' + test_ver)
    args += ['-DOG_DSTORE_MULTIWRITE_V3=1', '-I'+str(out),
             '-I'+str(Path(os.environ['DS'])/'interface'),
             '-MMD', '-MF', str(dep), '-o', str(obj), str(path)]
    log = logs/name.replace('/', '-')
    cmd = log.with_suffix('.cmd')
    command = shlex.join(args)+'\n'
    if obj.exists() and dep.exists() and cmd.exists() and cmd.read_text() == command:
        deps = shlex.split(dep.read_text().replace('\\\n',' ').split(':', 1)[1])
        if all((cwd/d).is_file() and (cwd/d).stat().st_mtime_ns <= obj.stat().st_mtime_ns for d in deps):
            print('reuse', name, flush=True)
            return obj
    print('compile', name, flush=True)
    # A killed compiler can leave its previous object and dependency file.
    # Publish the reuse key only after a successful build.
    if cmd.exists():
        cmd.unlink()
    with log.with_suffix('.log').open('w') as f:
        try:
            subprocess.run(args, cwd=cwd, check=True, stdout=f, stderr=f)
        except subprocess.CalledProcessError:
            raise SystemExit('Compilation failed, see ' + str(f.name))
    cmd.write_text(command)
    return obj


with concurrent.futures.ThreadPoolExecutor(max_workers=min(int(os.getenv('OGMW_JOBS','4')),4)) as pool:
    objects = list(pool.map(compile_one, sorted(required)))
args = expand(kernel, '$(CC) $(CXXFLAGS) $(LDFLAGS) $(LDFLAGS_EX) $(export_dynamic) '
              '$(call expand_subsys,$(OBJS)) $(LIBS) $(LLVMLIBS) $(HOTPATCH_ATOMIC_LDS) '
              '-Wl,-z,max-page-size=2097152 -Wl,-z,common-page-size=2097152')
original = {(kernel/x).resolve() for x in args if x.endswith('.o')}
args[1:1] = [str(path) for path in objects if path not in original]
target = out / 'gaussdb'
staged = out / 'gaussdb.next'
args += ['-o', str(staged)]
(logs/'link.cmd').write_text(shlex.join(args)+'\n')
print('link', target, flush=True)
with (logs/'link.log').open('w') as f:
    if subprocess.call(args, stdout=f, stderr=f, cwd=kernel):
        raise SystemExit('Link failed, see ' + str(f.name))
staged.chmod(0o755)
staged.replace(target)
units.write_text('\n'.join(sorted(required))+'\n')
digest = hashlib.sha256(target.read_bytes()).hexdigest()
(out/'gaussdb.sha256').write_text(digest + '  gaussdb\n')
print(digest, target)
