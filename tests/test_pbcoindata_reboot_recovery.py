"""A previous-boot registration may refer to a protected, unrelated native daemon."""
import copy
from pathlib import Path
import stat
from types import SimpleNamespace

import pytest

from backend.services import pbcoindata_guard as guard
from backend.services import pbcoindata_process as process


@pytest.fixture
def recycled_native(tmp_path, monkeypatch):
    """Synthetic procfs proves a foreign binary without privileges or real process control."""
    binary = tmp_path / 'native-daemon'
    binary.write_text('isolated executable fixture')
    context = {'boot_id':'new-boot', 'namespaces':{'pid':'pid:[1]'}}
    state = SimpleNamespace(root=tmp_path, binary=binary, argv=str(binary).encode()+b'\0',
                            uid='0 0', mode=stat.S_IFREG|0o755, inode=123456, reads=0, tgid=42)
    state.record = {'pid':42, 'create_time':20., 'boot_id':'old-boot', 'namespaces':context['namespaces']}
    original_read, original_bytes, original_stat = Path.read_text, Path.read_bytes, Path.stat
    interpreter = Path(guard.sys.executable).stat()

    def read(path, *args, **kwargs):
        """Expose just the kernel UID field needed for this concrete PID."""
        if path == Path('/proc/42/status'):
            return 'Uid:\t'+state.uid+'\t0\t0\nTgid:\t'+str(state.tgid)+'\nPid:\t42\n'
        if path == Path('/proc/42/cgroup'):return '0::/system.slice/example.service\n'
        return original_read(path, *args, **kwargs)

    def raw(path, *args, **kwargs):
        """Count command snapshots so mutation cannot grant retirement."""
        if path == Path('/proc/42/cmdline'):
            state.reads += 1
            return state.argv
        return original_bytes(path, *args, **kwargs)

    def info(path, *args, **kwargs):
        """Model a root-owned immutable binary, preserving real path-resolution metadata."""
        value = original_stat(path, *args, **kwargs)
        if path == binary:
            return SimpleNamespace(st_uid=0, st_mode=state.mode, st_dev=interpreter.st_dev,
                                   st_ino=state.inode, st_ctime_ns=value.st_ctime_ns)
        return value

    monkeypatch.setattr(Path, 'read_text', read)
    monkeypatch.setattr(Path, 'read_bytes', raw)
    monkeypatch.setattr(Path, 'stat', info)
    monkeypatch.setattr(guard.os, 'readlink', lambda path: str(binary))
    monkeypatch.setattr(guard.os, 'getuid', lambda: 1026)
    monkeypatch.setattr(guard.os, 'kill', lambda *args: pytest.fail('Recovery must never signal a PID'))
    monkeypatch.setattr(guard, 'runtime_scope', lambda: copy.deepcopy(context))
    monkeypatch.setattr(guard, '_local_checkout', lambda root: True)
    state.context, state.interpreter = context, interpreter
    return state


def denied(_pid):
    """Model a protected foreign cwd/namespace without making it a signal target."""
    raise PermissionError('protected foreign process')


def test_proven_old_boot_native_publication_is_retired_without_signalling(recycled_native):
    """The boot-bound old lifetime can retire despite a root daemon's private cwd."""
    s = recycled_native
    assert guard.publication_state(s.root, s.record, current_time=lambda pid: 100., foreign=denied) == 'retired'


@pytest.mark.parametrize('fault', ['same_boot','namespace','nonlocal','conflict','same_uid','python',
                                  'interpreter_inode','writable','relative','arguments','lifetime','scope'])
def test_ambiguous_recycled_process_stays_blocked(recycled_native, monkeypatch, fault):
    """No weaker identity, permission, invocation or stability evidence may retire a publication."""
    s = recycled_native
    current = lambda pid: 100.
    if fault == 'same_boot':s.record['boot_id']=s.context['boot_id']
    elif fault == 'namespace':s.record['namespaces']={'pid':'pid:[2]'}
    elif fault == 'nonlocal':monkeypatch.setattr(guard,'_local_checkout',lambda root:False)
    elif fault == 'conflict':s.record['identity_conflict']=True
    elif fault == 'same_uid':s.uid='1026 1026'
    elif fault == 'python':monkeypatch.setattr(guard.os,'readlink',lambda path:'/usr/bin/python3.12')
    elif fault == 'interpreter_inode':s.inode=s.interpreter.st_ino
    elif fault == 'writable':s.mode |= 0o002
    elif fault == 'relative':s.argv=b'./native-daemon\0'
    elif fault == 'arguments':s.argv += b'PBCoinData.py\0'
    elif fault == 'lifetime':
        times=iter((100.,101.));current=lambda pid:next(times)
    elif fault == 'scope':
        scopes=iter((s.context,{**s.context,'boot_id':'changed-again'}))
        monkeypatch.setattr(guard,'runtime_scope',lambda:next(scopes))
    assert guard.publication_state(s.root,s.record,current_time=current,foreign=denied) != 'retired'


def test_psutil_reader_uses_same_reboot_proof(recycled_native, monkeypatch):
    """API observations and early daemon startup agree on the same protected foreign lifetime."""
    s = recycled_native
    class ForeignProcess:
        """A live PID whose cwd cannot be inspected by this user."""
        def __init__(self,pid):assert pid==42
        def create_time(self):return 100.
        def cmdline(self):return [str(s.binary)]
        def cwd(self):raise process.psutil.AccessDenied(42)
    monkeypatch.setattr(process.psutil,'Process',ForeignProcess)
    assert process._publication_state(s.root,s.record)=='retired'


@pytest.fixture
def protected_thread(recycled_native,monkeypatch):
    """Bind a protected native thread to its system manager's exact root unit."""
    s=recycled_native
    s.tgid=99
    s.binary.write_bytes(b'\x7fELFisolated native executable')
    s.unit={'MainPID':'99','ControlGroup':'/system.slice/example.service','User':'',
            'ActiveState':'active','ExecStart':'{ path='+str(s.binary)+' ; argv[]='+str(s.binary)+' ; }'}
    def denied_exe(path):
        """The kernel executable link, not just cwd, is protected on this host."""
        raise PermissionError('protected native thread')
    def systemd(argv,**kwargs):
        """Only a bounded read from the system manager is allowed, never a user bus or mutation."""
        assert argv[:3]==['/usr/bin/systemctl','show','example.service']
        assert kwargs['timeout']==2 and 'DBUS_SYSTEM_BUS_ADDRESS' not in kwargs['env']
        return SimpleNamespace(stdout='\n'.join(k+'='+v for k,v in s.unit.items()))
    monkeypatch.setattr(guard.os,'readlink',denied_exe)
    monkeypatch.setattr(guard.subprocess,'run',systemd)
    return s


def test_protected_root_thread_requires_kernel_and_system_manager_binding(protected_thread):
    """A root thread cannot own an os.getpid publication; its real unit proves it is unrelated."""
    s=protected_thread
    assert guard.publication_state(s.root,s.record,current_time=lambda pid:100.,foreign=denied)=='retired'


@pytest.mark.parametrize('fault',['leader','main_pid','unit_group','user','inactive','python','not_elf','timeout'])
def test_protected_thread_cannot_retire_without_complete_evidence(protected_thread,monkeypatch,fault):
    """Neither an arbitrary native profile nor unreadable procfs can certify retirement."""
    s=protected_thread
    if fault=='leader':s.tgid=42
    elif fault=='main_pid':s.unit['MainPID']='100'
    elif fault=='unit_group':s.unit['ControlGroup']='/system.slice/elsewhere.service'
    elif fault=='user':s.unit['User']='1026'
    elif fault=='inactive':s.unit['ActiveState']='inactive'
    elif fault=='python':s.unit['ExecStart']='{ path=/usr/bin/python3.12 ; }'
    elif fault=='not_elf':s.binary.write_text('not a native executable')
    elif fault=='timeout':
        def timeout(*args,**kwargs):
            """System manager observation failure never relaxes the ownership gate."""
            raise guard.subprocess.TimeoutExpired('systemctl',2)
        monkeypatch.setattr(guard.subprocess,'run',timeout)
    assert guard.publication_state(s.root,s.record,current_time=lambda pid:100.,foreign=denied)!='retired'


def test_unresolved_publication_exits_service_with_non_retryable_status(tmp_path, monkeypatch):
    """A genuinely unresolved owner stays protected without thousands of systemd retries."""
    monkeypatch.setattr(guard,'read_publications',lambda root:{'records':[{}],'files':{}})
    monkeypatch.setattr(guard,'publication_state',lambda *args:'unknown')
    monkeypatch.setattr(guard,'acquire_daemon',lambda root:guard._check_existing_publications(root))
    monkeypatch.setattr('backend.core.logging_helpers.human_log',lambda *args,**kwargs:None)
    with pytest.raises(SystemExit) as error:guard.acquire_service_daemon(tmp_path)
    assert error.value.code==78
