"""
Busy pool and dataset investigation: shared helpers and the mount checks (Linux).

The investigation answers one question: what is keeping this pool or dataset
busy? It starts from the list of datasets, reads the mount table of every
mount namespace, and matches by dataset name and device number, so it does
not depend on where, or whether, a dataset is mounted on the host.

Every check is read-only. Nothing here unmounts, kills or changes anything.
A check adds rows to the scan; services/pool_usage.py runs the checks in a
fixed order and assembles the result.

This module holds the scan helpers and these checks:
- mounts held in other mount namespaces (containers, sandboxes, units)
- open files and working directories, matched by device number
- file locks
- bind and extra mounts of a dataset on the host
- other filesystems mounted beneath a dataset, and overlay mounts built on it
- mounted snapshots
"""
import glob
import os
import shlex
import subprocess
import time
from typing import Any, Callable, Dict, List, Optional

from services import mount_namespaces
from services.utils import (
    run_zfs_command,
    run_privileged_command,
    needs_sudo_for_privileged,
)


BUDGET_SECONDS = 60
COMMAND_TIMEOUT = 20
MAX_ROWS = 200
MAX_PIDS = 400
MAX_NSENTER_COMMANDS = 10

SEVERITY_ORDER = {'blocker': 0, 'warning': 1, 'info': 2}

NSENTER_WARNINGS = [
    "Rescan first. The PID was read at scan time; confirm it is still the "
    "process named here before running the command.",
    "The application loses that path while it is still running.",
    "umount is looked up inside the target namespace, so the command fails "
    "in a minimal container that has no umount.",
    "Inside a user namespace the kernel can lock mounts inherited from the "
    "host. The unmount is then refused and stopping the holder is the fix.",
    "If the unmount is refused as busy, something in the namespace is using "
    "the dataset. Do not add -l or -f.",
]


def dataset_of(source: str) -> str:
    """Return the dataset name of a mount source, without any snapshot part."""
    return source.split('@', 1)[0]


def path_is_under(path: str, parent: str) -> bool:
    """True when path is the parent directory or lies inside it."""
    if path == parent:
        return True
    return path.startswith(parent.rstrip('/') + '/')


def device_number(text: str) -> Optional[int]:
    """Convert a 'major:minor' string to a device number."""
    try:
        major, minor = text.split(':')
        return os.makedev(int(major), int(minor))
    except (ValueError, AttributeError):
        return None


def build_target(pool_name: str, dataset_name: Optional[str] = None) -> List[Dict[str, str]]:
    """
    List the filesystems and volumes under investigation.

    With only a pool name the target is the whole pool. With a dataset name
    it is that dataset and its children.
    """
    root_name = dataset_name or pool_name
    completed = run_zfs_command(
        ['zfs', 'list', '-H', '-p', '-r', '-t', 'filesystem,volume',
         '-o', 'name,type,mounted,mountpoint', root_name],
        check=False,
        timeout=COMMAND_TIMEOUT,
    )
    if completed.returncode != 0:
        raise RuntimeError(
            (completed.stderr or '').strip() or f"zfs list failed for {root_name}"
        )
    target = []
    for line in completed.stdout.splitlines():
        parts = line.split('\t')
        if len(parts) < 4:
            continue
        target.append({
            'name': parts[0],
            'type': parts[1],
            'mounted': parts[2],
            'mountpoint': parts[3],
        })
    return target


def find_zvol_devices(target: List[Dict[str, str]]) -> Dict[str, str]:
    """Map the block device path of each volume (for example /dev/zd16) to its name."""
    devices = {}
    for dataset in target:
        if dataset['type'] != 'volume':
            continue
        link = '/dev/zvol/' + dataset['name']
        if os.path.exists(link):
            devices[os.path.realpath(link)] = dataset['name']
    return devices


def new_scan(pool_name: str, dataset_name: Optional[str] = None) -> Dict[str, Any]:
    """Create the scan record that every check reads from and adds to."""
    target = build_target(pool_name, dataset_name)
    scope = 'dataset' if dataset_name else 'pool'
    return {
        'pool_name': pool_name,
        'dataset_name': dataset_name,
        'scope': scope,
        'root_name': dataset_name or pool_name,
        'target': target,
        'names': {dataset['name'] for dataset in target},
        'zvol_devices': find_zvol_devices(target) if scope == 'pool' else {},
        'deadline': time.monotonic() + BUDGET_SECONDS,
        'namespaces': [],
        'namespaces_listed': False,
        'host_id': '',
        'tables': {},
        'target_mounts': [],
        'host_mounts': [],
        'host_sources': set(),
        'devices': {},
        'open_files': [],
        'seen_files': set(),
        'zvol_open': [],
        'holders': [],
        'rows': {},
        'checked': [],
        'notes': [],
    }


def remaining(scan: Dict[str, Any]) -> float:
    """Seconds left in the time budget of the scan."""
    return scan['deadline'] - time.monotonic()


def command_timeout(scan: Dict[str, Any]) -> float:
    """Timeout for one command: the per-command limit or what is left of the budget."""
    return max(1.0, min(COMMAND_TIMEOUT, remaining(scan)))


def add_row(scan: Dict[str, Any], kind: str, severity: str, dataset: str,
            holder: str, detail: str, command: str = '', note: str = '') -> None:
    """Add one finding to the scan."""
    scan['rows'].setdefault(kind, []).append({
        'severity': severity,
        'dataset': dataset,
        'holder': holder,
        'detail': detail,
        'command': command,
        'note': note,
    })


def run_check(scan: Dict[str, Any], label: str,
              check: Callable[[Dict[str, Any]], str]) -> None:
    """
    Run one check and record it in the "checked" list.

    A check returns a short text describing what it found, or '' when it
    found nothing. A failure of one check never stops the others.
    """
    entry = {'label': label, 'status': 'clear', 'detail': ''}
    scan['checked'].append(entry)
    if remaining(scan) <= 0:
        entry['status'] = 'not_run'
        entry['detail'] = 'the time budget of the scan was used up'
        return
    try:
        found = check(scan)
    except FileNotFoundError as exc:
        entry['status'] = 'not_run'
        entry['detail'] = f"{exc.filename or 'a required tool'} is not installed"
    except subprocess.TimeoutExpired:
        entry['status'] = 'not_run'
        entry['detail'] = 'timed out'
    except Exception as exc:
        entry['status'] = 'not_run'
        entry['detail'] = str(exc)
    else:
        if found:
            entry['status'] = 'found'
            entry['detail'] = found


def host_mount_for_path(scan: Dict[str, Any], path: str) -> Optional[Dict[str, Any]]:
    """Return the deepest host mount of a target dataset that contains the path."""
    best_mount = None
    for mount in scan['host_mounts']:
        if mount['target'] == '/':
            continue
        if not path_is_under(path, mount['target']):
            continue
        if best_mount is None or len(mount['target']) > len(best_mount['target']):
            best_mount = mount
    return best_mount


def load_mount_tables(scan: Dict[str, Any]) -> None:
    """
    Read the mount table of every mount namespace and select the target's mounts.

    When the namespaces cannot be listed, only the mount table of the WebZFS
    process is read, and a note says that other namespaces were not checked.
    """
    try:
        scan['namespaces'] = mount_namespaces.list_mount_namespaces(command_timeout(scan))
        scan['host_id'] = mount_namespaces.host_namespace_id(scan['namespaces'])
        scan['namespaces_listed'] = True
    except Exception as exc:
        scan['notes'].append(
            f"Other mount namespaces could not be listed ({exc}). Only the "
            "host mount table was checked, so a container or sandbox holding "
            "a mount cannot be ruled out."
        )

    skipped_count = 0
    for namespace in scan['namespaces']:
        if remaining(scan) <= 0:
            skipped_count += 1
            continue
        try:
            scan['tables'][namespace['id']] = mount_namespaces.read_mount_table(
                namespace['pid'], command_timeout(scan)
            )
        except Exception:
            # The process may have ended, or it is a kernel thread.
            skipped_count += 1
    if skipped_count:
        scan['notes'].append(
            f"The mount table of {skipped_count} mount namespace(s) could not be read."
        )

    if not scan['host_id'] or scan['host_id'] not in scan['tables']:
        scan['host_id'] = mount_namespaces.own_namespace_id() or 'host'
        try:
            scan['tables'][scan['host_id']] = mount_namespaces.read_mount_table(
                None, command_timeout(scan)
            )
        except Exception as exc:
            scan['tables'][scan['host_id']] = []
            scan['notes'].append(f"The host mount table could not be read ({exc}).")

    for namespace_id, entries in scan['tables'].items():
        for entry in entries:
            if entry['fstype'] != 'zfs':
                continue
            dataset = dataset_of(entry['source'])
            if dataset not in scan['names']:
                continue
            mount = dict(entry)
            mount['namespace_id'] = namespace_id
            mount['dataset'] = dataset
            mount['is_snapshot'] = '@' in entry['source']
            mount['device_number'] = device_number(entry['device'])
            scan['target_mounts'].append(mount)
            if mount['device_number'] is not None:
                scan['devices'][mount['device_number']] = entry['source']
            if namespace_id == scan['host_id']:
                scan['host_mounts'].append(mount)
                scan['host_sources'].add(entry['source'])


# ---------------------------------------------------------------------------
# Open files and working directories
# ---------------------------------------------------------------------------

def keep_open_file(scan: Dict[str, Any], process: Dict[str, str],
                   open_file: Optional[Dict[str, Any]], seen: set) -> None:
    """Keep an lsof file record when it is on a target device or a target zvol."""
    if not open_file:
        return
    path = open_file.get('path', '')
    record = {
        'pid': process['pid'],
        'user': process['user'],
        'command': process['command'],
        'fd': open_file.get('fd', ''),
        'path': path,
        'device_number': open_file.get('device_number'),
        'namespace_id': '',
    }
    key = (record['pid'], record['fd'], path)
    if key in seen:
        return
    if record['device_number'] in scan['devices']:
        seen.add(key)
        record['source'] = scan['devices'][record['device_number']]
        scan['open_files'].append(record)
        return
    if path.startswith('/dev/zd'):
        for device_path, volume_name in scan['zvol_devices'].items():
            if path == device_path or path.startswith(device_path + 'p'):
                seen.add(key)
                record['source'] = volume_name
                scan['zvol_open'].append(record)
                return


def parse_lsof(scan: Dict[str, Any], output: str) -> None:
    """Parse 'lsof -F pcLftDn' output and keep the records on target devices."""
    process = {'pid': '', 'command': '', 'user': ''}
    open_file = None
    seen = scan['seen_files']
    for line in output.split('\n'):
        if not line:
            continue
        field = line[0]
        value = line[1:]
        if field == 'p':
            keep_open_file(scan, process, open_file, seen)
            open_file = None
            process = {'pid': value, 'command': '', 'user': ''}
        elif field == 'c':
            process['command'] = value
        elif field == 'L':
            process['user'] = value
        elif field == 'f':
            keep_open_file(scan, process, open_file, seen)
            open_file = {'fd': value}
        elif open_file is None:
            continue
        elif field == 'D':
            try:
                open_file['device_number'] = int(value, 16)
            except ValueError:
                pass
        elif field == 'n':
            open_file['path'] = value
    keep_open_file(scan, process, open_file, seen)


def find_process_namespaces(scan: Dict[str, Any], pids: List[str]) -> Dict[str, str]:
    """Return the mount namespace id of each PID. Missing PIDs are left out."""
    if not pids:
        return {}
    paths = [f'/proc/{pid}/ns/mnt' for pid in pids]
    try:
        completed = run_privileged_command(
            ['stat', '-L', '-c', '%n %i'] + paths,
            check=False,
            timeout=command_timeout(scan),
            use_sudo=needs_sudo_for_privileged(),
        )
    except Exception:
        return {}
    namespace_ids = {}
    for line in (completed.stdout or '').splitlines():
        parts = line.rsplit(' ', 1)
        path_parts = parts[0].split('/')
        if len(parts) == 2 and len(path_parts) > 2:
            namespace_ids[path_parts[2]] = parts[1]
    return namespace_ids


def run_lsof(scan: Dict[str, Any], arguments: List[str]) -> None:
    """Run lsof with field output and keep the records on target devices."""
    completed = run_privileged_command(
        ['lsof', '-w', '-n', '-P', '-F', 'pcLftDn'] + arguments,
        check=False,
        timeout=command_timeout(scan),
    )
    parse_lsof(scan, completed.stdout or '')


def find_stale_namespace_pids(scan: Dict[str, Any]) -> List[str]:
    """
    Return the PIDs that live in a namespace holding a dataset the host has
    unmounted. Those datasets have no host path to hand to lsof.
    """
    stale_namespace_ids = {
        mount['namespace_id'] for mount in scan['target_mounts']
        if mount['namespace_id'] != scan['host_id']
        and mount['source'] not in scan['host_sources']
    }
    if not stale_namespace_ids:
        return []
    all_pids = [name for name in os.listdir('/proc') if name.isdigit()]
    namespace_ids = find_process_namespaces(scan, all_pids)
    return [pid for pid in all_pids if namespace_ids.get(pid) in stale_namespace_ids]


def check_open_files(scan: Dict[str, Any]) -> str:
    """
    Find open files and working directories on the target, matched by device.

    A full lsof pass over every process is far too slow on a busy host, so
    two narrow passes are made:
    - lsof with the host mount paths and zvol devices as arguments, which
      lists every open file on those filesystems without walking them
    - lsof limited to the processes of a namespace that still holds a
      dataset the host has unmounted
    """
    if not scan['devices'] and not scan['zvol_devices']:
        return ''

    names = sorted({mount['target'] for mount in scan['host_mounts']})
    for device_path in scan['zvol_devices']:
        names.append(device_path)
        names.extend(sorted(glob.glob(device_path + 'p*')))
    if names:
        run_lsof(scan, ['--'] + names)

    stale_pids = find_stale_namespace_pids(scan)
    if len(stale_pids) > MAX_PIDS:
        scan['notes'].append(
            f"Only the first {MAX_PIDS} of {len(stale_pids)} processes in "
            "namespaces holding unmounted datasets were checked for open files."
        )
    if stale_pids:
        run_lsof(scan, ['-p', ','.join(stale_pids[:MAX_PIDS])])

    pids = sorted({record['pid'] for record in scan['open_files']})
    namespace_ids = find_process_namespaces(scan, pids)
    for record in scan['open_files']:
        record['namespace_id'] = namespace_ids.get(record['pid'], '')
        detail = f"{record['fd']} {record['path']}"
        note = ''
        if record['namespace_id'] and record['namespace_id'] != scan['host_id']:
            note = (
                "This process runs in another mount namespace; the path is "
                "the path inside that namespace."
            )
        add_row(
            scan, 'open_file', 'blocker', record['source'],
            f"PID {record['pid']} {record['command']} ({record['user']})",
            detail,
            command=f"kill {record['pid']}",
            note=note,
        )
    if not scan['open_files']:
        return ''
    return f"{len(scan['open_files'])} open file(s) in {len(pids)} process(es)"


# ---------------------------------------------------------------------------
# Mounts held in other mount namespaces
# ---------------------------------------------------------------------------

def holder_label(owner: Dict[str, str]) -> str:
    """Describe what kind of thing owns a mount namespace."""
    name = owner['name'] or owner['container_id'][:12]
    if owner['kind'] == 'podman':
        return f"podman container {name}"
    if owner['kind'] == 'docker':
        return f"docker container {name}"
    if owner['kind'] == 'lxc':
        return f"LXC container {name}"
    if owner['kind'] == 'machine':
        return f"machine {name}"
    if owner['kind'] == 'flatpak':
        return f"flatpak application {name}"
    if owner['kind'] == 'service':
        return f"systemd unit {name}"
    if owner['kind'] == 'scope':
        return f"sandbox or session scope {name}"
    return "sandbox or private mount namespace"


def stop_command(owner: Dict[str, str], cgroup_path: str) -> Optional[Dict[str, str]]:
    """Return the command that stops the owner of a namespace, when one is known."""
    name = owner['name'] or owner['container_id'][:12]
    if not name:
        return None
    quoted_name = shlex.quote(name)
    user_note = f"Run as user {owner['user']}."
    if owner['user'] == 'root':
        user_note = "Run as root."
    if owner['kind'] == 'podman':
        return {'command': f"podman stop {quoted_name}", 'note': user_note}
    if owner['kind'] == 'docker':
        return {'command': f"docker stop {quoted_name}", 'note': "Run as root."}
    if owner['kind'] == 'lxc':
        return {'command': f"lxc-stop -n {quoted_name}", 'note': user_note}
    if owner['kind'] == 'machine':
        return {'command': f"machinectl terminate {quoted_name}", 'note': "Run as root."}
    if owner['kind'] == 'flatpak':
        return {'command': f"flatpak kill {quoted_name}", 'note': user_note}
    if owner['kind'] == 'service':
        if '/user@' in cgroup_path:
            return {'command': f"systemctl --user stop {quoted_name}", 'note': user_note}
        return {'command': f"sudo systemctl stop {quoted_name}", 'note': ''}
    return None


def build_holder(scan: Dict[str, Any], namespace: Dict[str, Any],
                 mounts: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Build the finding for one mount namespace that holds target datasets."""
    cgroup_path = mount_namespaces.read_cgroup(namespace['pid'])
    owner = mount_namespaces.describe_cgroup(cgroup_path)

    mount_rows = []
    for mount in mounts:
        in_use = any(
            record['namespace_id'] == namespace['id']
            and record['device_number'] == mount['device_number']
            for record in scan['open_files']
        )
        if in_use:
            state = 'in_use'
        elif mount['source'] not in scan['host_sources']:
            state = 'stale'
        else:
            state = 'live'
        mount_rows.append({
            'dataset': mount['source'],
            'target': mount['target'],
            'state': state,
            'propagation': mount['propagation'],
            'device': mount['device'],
        })

    stale_mounts = [row for row in mount_rows if row['state'] == 'stale']
    in_use_mounts = [row for row in mount_rows if row['state'] == 'in_use']
    live_mounts = [row for row in mount_rows if row['state'] == 'live']
    blocking = bool(stale_mounts or in_use_mounts)

    commands = []
    warnings = []
    stop = stop_command(owner, cgroup_path)
    if stop:
        commands.append(stop)

    if not blocking:
        sentence = (
            "These are copies of mounts that are still mounted on the host. "
            "They normally go away when the host unmounts the dataset. If the "
            "operation still fails with only these left, stop this holder."
        )
    else:
        if owner['kind'] in ('podman', 'docker', 'lxc', 'machine'):
            sentence = "Stop the container. That releases every mount it holds."
        elif owner['kind'] in ('service', 'flatpak'):
            sentence = "Stop it. That releases every mount it holds."
        else:
            sentence = (
                f"Stop the application that owns this namespace "
                f"(PID {namespace['pid']}: {namespace['command']})."
            )
        if in_use_mounts:
            sentence += (
                " A process inside is using the dataset, so an unmount inside "
                "the namespace would be refused."
            )
        for row in stale_mounts[:MAX_NSENTER_COMMANDS]:
            commands.append({
                'command': (
                    f"sudo nsenter -t {namespace['pid']} -m umount "
                    f"{shlex.quote(row['target'])}"
                ),
                'note': (
                    "Alternative to stopping the holder: a plain unmount "
                    "inside its namespace. Read the warnings first."
                ),
            })
        if stale_mounts:
            warnings = NSENTER_WARNINGS

    return {
        'severity': 'blocker' if blocking else 'warning',
        'namespace_id': namespace['id'],
        'pid': namespace['pid'],
        'command': namespace['command'],
        'user': namespace['user'],
        'process_count': namespace['process_count'],
        'cgroup': cgroup_path,
        'label': holder_label(owner),
        'container': owner if owner['kind'] in ('podman', 'docker', 'lxc', 'machine') else None,
        'mounts': stale_mounts + in_use_mounts,
        'live_count': len(live_mounts),
        'sentence': sentence,
        'commands': commands,
        'warnings': warnings,
    }


def check_namespace_mounts(scan: Dict[str, Any]) -> str:
    """Find target datasets mounted in a mount namespace other than the host's."""
    if not scan['namespaces_listed']:
        raise RuntimeError("the mount namespaces could not be listed")
    mounts_by_namespace = {}
    for mount in scan['target_mounts']:
        if mount['namespace_id'] == scan['host_id']:
            continue
        mounts_by_namespace.setdefault(mount['namespace_id'], []).append(mount)

    for namespace in scan['namespaces']:
        mounts = mounts_by_namespace.get(namespace['id'])
        if mounts:
            scan['holders'].append(build_holder(scan, namespace, mounts))

    blocker_count = len([h for h in scan['holders'] if h['severity'] == 'blocker'])
    live_count = len(scan['holders']) - blocker_count
    found = []
    if blocker_count:
        found.append(f"{blocker_count} blocking")
    if live_count:
        found.append(f"{live_count} with live copies only")
    return ', '.join(found)


# ---------------------------------------------------------------------------
# Host mount table checks
# ---------------------------------------------------------------------------

def check_host_mounts(scan: Dict[str, Any]) -> str:
    """Find bind, legacy and temporary mounts of a target dataset on the host."""
    mountpoints = {dataset['name']: dataset['mountpoint'] for dataset in scan['target']}
    count = 0
    for mount in scan['host_mounts']:
        if mount['is_snapshot']:
            continue
        expected_path = mountpoints.get(mount['dataset'], '')
        if mount['root'] == '/' and mount['target'] == expected_path:
            continue
        if mount['root'] != '/':
            detail = f"subdirectory {mount['root']} is bind mounted at {mount['target']}"
        else:
            detail = (
                f"mounted at {mount['target']}, not at its mountpoint "
                f"property ({expected_path})"
            )
        add_row(
            scan, 'host_mount', 'warning', mount['dataset'],
            'host mount table', detail,
            command=f"sudo umount {shlex.quote(mount['target'])}",
        )
        count += 1
    return f"{count} extra mount(s)" if count else ''


def overlay_paths(options: str) -> List[str]:
    """Return the lowerdir, upperdir and workdir paths of an overlay mount."""
    paths = []
    for option in options.split(','):
        key, _, value = option.partition('=')
        if key == 'lowerdir':
            paths.extend(part for part in value.split(':') if part.startswith('/'))
        elif key in ('upperdir', 'workdir') and value.startswith('/'):
            paths.append(value)
    return paths


def check_child_mounts(scan: Dict[str, Any]) -> str:
    """
    Find filesystems mounted beneath a target dataset, and overlay mounts
    built on directories of a target dataset.

    For a single dataset its own child datasets count too, because
    'zfs unmount' does not unmount children.
    """
    if scan['scope'] == 'dataset':
        parent_mounts = [
            mount for mount in scan['host_mounts']
            if mount['dataset'] == scan['dataset_name'] and not mount['is_snapshot']
        ]
    else:
        parent_mounts = [mount for mount in scan['host_mounts'] if not mount['is_snapshot']]
    parent_mounts = [mount for mount in parent_mounts if mount['target'] != '/']

    count = 0
    for entry in scan['tables'].get(scan['host_id'], []):
        is_target_zfs = entry['fstype'] == 'zfs' and dataset_of(entry['source']) in scan['names']
        if scan['scope'] == 'pool' and is_target_zfs:
            continue
        if is_target_zfs and dataset_of(entry['source']) == scan['dataset_name']:
            continue
        parent = None
        for mount in parent_mounts:
            if entry['target'] == mount['target']:
                continue
            if not path_is_under(entry['target'], mount['target']):
                continue
            if parent is None or len(mount['target']) > len(parent['target']):
                parent = mount
        if parent is None:
            continue
        if is_target_zfs:
            holder = f"child dataset {entry['source']}"
            command = f"sudo zfs unmount {shlex.quote(entry['source'])}"
        else:
            holder = f"{entry['fstype']} filesystem {entry['source']}"
            command = f"sudo umount {shlex.quote(entry['target'])}"
        add_row(
            scan, 'child_mount', 'blocker', parent['dataset'],
            holder, f"mounted at {entry['target']}", command=command,
        )
        count += 1

    for namespace_id, entries in scan['tables'].items():
        for entry in entries:
            if entry['fstype'] != 'overlay':
                continue
            for path in overlay_paths(entry['options']):
                mount = host_mount_for_path(scan, path)
                if mount is None:
                    continue
                if namespace_id == scan['host_id']:
                    holder = f"overlay mount at {entry['target']}"
                    command = f"sudo umount {shlex.quote(entry['target'])}"
                    note = ''
                else:
                    holder = f"overlay mount at {entry['target']} in another mount namespace"
                    command = ''
                    note = "Stop the container that owns this overlay mount."
                add_row(
                    scan, 'child_mount', 'blocker', mount['dataset'],
                    holder, f"built on {path}", command=command, note=note,
                )
                count += 1
                break
    return f"{count} mount(s)" if count else ''


def check_snapshot_mounts(scan: Dict[str, Any]) -> str:
    """List snapshots of the target that are mounted on the host."""
    count = 0
    for mount in scan['host_mounts']:
        if not mount['is_snapshot']:
            continue
        add_row(
            scan, 'snapshot_mount', 'info', mount['source'],
            'host mount table', f"mounted at {mount['target']}",
            command=f"sudo umount {shlex.quote(mount['target'])}",
        )
        count += 1
    return f"{count} mounted snapshot(s)" if count else ''


def check_locks(scan: Dict[str, Any]) -> str:
    """Find advisory file locks on paths inside the target's host mounts."""
    if not scan['host_mounts']:
        return ''
    completed = run_privileged_command(
        ['lslocks', '--noheadings', '--raw', '-o', 'command,pid,type,mode,path'],
        check=False,
        timeout=command_timeout(scan),
    )
    count = 0
    for line in (completed.stdout or '').split('\n'):
        parts = line.strip().split(None, 4)
        if len(parts) < 5:
            continue
        command, pid, lock_type, mode, path = parts
        if not path.startswith('/'):
            continue
        mount = host_mount_for_path(scan, path)
        if mount is None:
            continue
        add_row(
            scan, 'lock', 'blocker', mount['source'],
            f"PID {pid} {command}",
            f"{lock_type} {mode} lock on {path}",
            command=f"kill {pid}",
        )
        count += 1
    return f"{count} lock(s)" if count else ''
