if __name__ == "__main__" and not __package__:
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import argparse
import os
import subprocess
import sys
from pathlib import Path

from backend.services.PBRun import PBRun
from backend.services.PBCluster import PBCluster
from backend.services.PBCoinData import CoinData

SYSTEMD_UNITS = {
    'PBRun': 'pbgui-pbrun.service',
    'PBCluster': 'pbgui-pbcluster.service',
    'PBCoinData': 'pbgui-pbcoindata.service',
}
STARTER_COMMANDS = ['PBRun', 'PBCluster', 'PBCoinData', 'PBRemote']


def _systemd_env():
    """Build an environment for the current user's systemd manager."""
    env = os.environ.copy()
    env.setdefault('XDG_RUNTIME_DIR', f'/run/user/{os.getuid()}')
    return env


def _systemd_unit_exists(unit: str) -> bool:
    """Return whether a PBGui systemd user unit exists on this host."""
    unit_path = Path.home() / '.config' / 'systemd' / 'user' / unit
    if unit_path.exists():
        return True
    try:
        result = subprocess.run(
            ['systemctl', '--user', 'show', unit, '-p', 'LoadState', '--value', '--no-pager'],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=5,
            env=_systemd_env(),
        )
    except Exception:
        return False
    state = (result.stdout or '').strip()
    return result.returncode == 0 and bool(state) and state != 'not-found'


def _systemd_action(service: str, action: str) -> tuple[bool, bool]:
    """Run a service action through systemd when its user unit is installed."""
    unit = SYSTEMD_UNITS.get(service)
    if not unit or not _systemd_unit_exists(unit):
        return False, False
    try:
        result = subprocess.run(
            ['systemctl', '--user', action, unit],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=20,
            env=_systemd_env(),
        )
    except Exception:
        return True, False
    return True, result.returncode == 0


def _legacy_action(service: str, action: str) -> None:
    """Run a service action with the legacy PBGui process wrappers."""
    if action == 'start':
        if service == 'PBRun':
            print('Start PBRun')
            PBRun().run()
        elif service == 'PBCluster':
            print('Start PBCluster')
            PBCluster().run()
        elif service == 'PBCoinData':
            print('Start PBCoinData')
            CoinData().run()
    elif action == 'stop':
        if service == 'PBRun':
            print('Stop PBRun')
            PBRun().stop()
        elif service == 'PBCluster':
            print('Stop PBCluster')
            PBCluster().stop()
        elif service == 'PBCoinData':
            print('Stop PBCoinData')
            CoinData().stop()
    elif action == 'restart':
        if service == 'PBRun':
            print('Restart PBRun')
            PBRun().stop()
            PBRun().run()
        elif service == 'PBCluster':
            print('Restart PBCluster')
            PBCluster().stop()
            PBCluster().run()
        elif service == 'PBCoinData':
            print('Restart PBCoinData')
            CoinData().restart()


def main():
    """Dispatch service actions through systemd when available, otherwise legacy wrappers."""
    parser = argparse.ArgumentParser(description='starter')
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('-s', '--start', action='store_true', help='Start')
    group.add_argument('-k', '--stop', action='store_true', help='Stop')
    group.add_argument('-r', '--restart', action='store_true', help='Restart')
    group.add_argument('--confirm-coindata-guard-transition', action='store_true',
                       help='Attest completed legacy cleanup/clean boot, updated autostarts and restarted controllers; performs none of these actions')
    parser.add_argument('--transition-basis', choices=['legacy-cleanup', 'clean-boot'])
    parser.add_argument('command', choices=STARTER_COMMANDS, nargs='+')

    args = parser.parse_args()
    if args.confirm_coindata_guard_transition:
        if args.command != ['PBCoinData'] or not args.transition_basis:
            parser.error('Transition confirmation requires PBCoinData only and --transition-basis')
        from backend.services.pbcoindata_process import confirm_guard_transition
        confirm_guard_transition(Path.cwd(), args.transition_basis)
        return
    if args.transition_basis:
        parser.error('--transition-basis requires --confirm-coindata-guard-transition')
    action = 'start' if args.start else 'stop' if args.stop else 'restart'
    failed = False

    for service in args.command:
        if service == 'PBRemote':
            print('Skip removed legacy PBRemote service')
            continue
        if service == 'PBCoinData':
            from backend.services.pbcoindata_process import actions, manual_action, restart_phase, restart_preflight, start, stop, systemd_action
            try:
                with actions(Path.cwd(), action):
                    if action == 'restart':
                        restart_preflight(Path.cwd())
                    for requested in (('stop', 'start') if action == 'restart' else (action,)):
                        with restart_phase(Path.cwd(), action, requested), manual_action(Path.cwd(), requested) as authorization:
                            if authorization.route == 'systemd':
                                def invoke(command):
                                    """Retain the Starter's twenty-second command bound."""
                                    handled, ok = _systemd_action(service, command)
                                    return {} if handled and ok else None
                                systemd_action(Path.cwd(), requested, authorization, invoke)
                            elif requested == 'start':
                                start(Path.cwd(), authorization=authorization)
                            else:
                                stop(Path.cwd(), authorization=authorization)
            except Exception as exc:
                failed = True
                print(f'PBCoinData {action} failed: {exc}', file=sys.stderr)
        else:
            handled, ok = _systemd_action(service, action)
            if handled:
                failed = failed or not ok
            else:
                _legacy_action(service, action)

    if failed:
        sys.exit(1)

if __name__ == '__main__':
    main()
