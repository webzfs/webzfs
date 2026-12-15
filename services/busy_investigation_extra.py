"""
Busy pool and dataset investigation: holders with no file open (Linux).

These checks cover holders that the open-file and mount checks cannot see:
- zvols in use (device-mapper, mounts, swap, open device nodes, iSCSI
  backstores, vdevs of another pool)
- swap files and loop devices backed by files in the pool
- network shares
- a zfs send or receive in progress
- a pool that carries the running system

Every check is read-only. Each one takes the scan record built by
services/busy_investigation.py and returns a short text, or '' when it found
nothing.
"""
import glob
import os
import shlex
from typing import Any, Dict, List

import psutil

from services.busy_investigation import (
    add_row,
    command_timeout,
    dataset_of,
    host_mount_for_path,
    path_is_under,
)
from services.mount_namespaces import read_text_file
from services.utils import run_zfs_command


SYSTEM_PATHS = [
    ('/', 'the root filesystem', 'blocker'),
    ('/usr', '/usr', 'blocker'),
    ('/etc', '/etc', 'blocker'),
    ('/boot', '/boot', 'blocker'),
    ('/var', '/var', 'blocker'),
    ('/var/log', '/var/log', 'blocker'),
    ('/home', '/home', 'warning'),
    ('/root', '/root', 'warning'),
    ('/tmp', '/tmp', 'warning'),
    ('/var/lib/containers', 'container storage', 'warning'),
    ('/var/lib/docker', 'docker storage', 'warning'),
    ('/var/lib/libvirt', 'virtual machine storage', 'warning'),
]


def read_swaps() -> List[Dict[str, str]]:
    """Return the active swap areas from /proc/swaps."""
    swaps = []
    try:
        with open('/proc/swaps', 'r', encoding='utf-8') as handle:
            lines = handle.read().splitlines()[1:]
    except OSError:
        return swaps
    for line in lines:
        parts = line.split()
        if len(parts) >= 2:
            swaps.append({'path': parts[0], 'type': parts[1]})
    return swaps


def is_device_or_partition(path: str, device_path: str) -> bool:
    """True when path is the block device itself or one of its partitions."""
    return path == device_path or path.startswith(device_path + 'p')


def check_zvols(scan: Dict[str, Any]) -> str:
    """Find consumers of the pool's zvols."""
    count = 0
    for device_path, volume_name in scan['zvol_devices'].items():
        base_name = os.path.basename(device_path)
        link_path = '/dev/zvol/' + volume_name

        holder_paths = glob.glob(f'/sys/block/{base_name}/holders/*')
        holder_paths += glob.glob(f'/sys/block/{base_name}/{base_name}p*/holders/*')
        for holder_path in holder_paths:
            add_row(
                scan, 'zvol', 'blocker', volume_name,
                f"block device {os.path.basename(holder_path)}",
                "built on this zvol (device-mapper, LVM, LUKS or md)",
                note="Stop or close that device first.",
            )
            count += 1

        for namespace_id, entries in scan['tables'].items():
            for entry in entries:
                source = entry['source']
                if not (is_device_or_partition(source, device_path)
                        or is_device_or_partition(source, link_path)):
                    continue
                command = ''
                note = "Mounted in another mount namespace; stop its owner."
                if namespace_id == scan['host_id']:
                    command = f"sudo umount {shlex.quote(entry['target'])}"
                    note = ''
                add_row(
                    scan, 'zvol', 'blocker', volume_name,
                    f"{entry['fstype']} filesystem on {source}",
                    f"mounted at {entry['target']}",
                    command=command, note=note,
                )
                count += 1

        for swap in read_swaps():
            if is_device_or_partition(swap['path'], device_path):
                add_row(
                    scan, 'zvol', 'blocker', volume_name,
                    'kernel swap', f"{swap['path']} is an active swap area",
                    command=f"sudo swapoff {shlex.quote(swap['path'])}",
                )
                count += 1

        for record in scan['zvol_open']:
            if record['source'] != volume_name:
                continue
            add_row(
                scan, 'zvol', 'blocker', volume_name,
                f"PID {record['pid']} {record['command']} ({record['user']})",
                f"has {record['path']} open",
                command=f"kill {record['pid']}",
            )
            count += 1

        for backstore_path in glob.glob('/sys/kernel/config/target/core/*/*/udev_path'):
            backing_path = read_text_file(backstore_path).strip()
            if backing_path in (device_path, link_path):
                backstore_name = os.path.basename(os.path.dirname(backstore_path))
                add_row(
                    scan, 'zvol', 'blocker', volume_name,
                    f"iSCSI (LIO) backstore {backstore_name}",
                    f"exports {backing_path}",
                    note="Remove the backstore or stop the target service.",
                )
                count += 1

    if scan['zvol_devices']:
        count += check_zvol_vdevs(scan)
    return f"{count} consumer(s)" if count else ''


def check_zvol_vdevs(scan: Dict[str, Any]) -> int:
    """Find other pools that use a zvol of this pool as a vdev."""
    completed = run_zfs_command(
        ['zpool', 'status', '-P'], check=False, timeout=command_timeout(scan)
    )
    count = 0
    current_pool = ''
    for line in (completed.stdout or '').splitlines():
        text = line.strip()
        if text.startswith('pool:'):
            current_pool = text.split(':', 1)[1].strip()
            continue
        if current_pool == scan['pool_name'] or not text.startswith('/dev/'):
            continue
        vdev_path = os.path.realpath(text.split()[0])
        for device_path, volume_name in scan['zvol_devices'].items():
            if is_device_or_partition(vdev_path, device_path):
                add_row(
                    scan, 'zvol', 'blocker', volume_name,
                    f"pool {current_pool}",
                    f"uses {vdev_path} as a vdev",
                    note=f"Export pool {current_pool} first.",
                )
                count += 1
    return count


def check_swap_and_loops(scan: Dict[str, Any]) -> str:
    """Find swap files and loop devices backed by files inside the target."""
    count = 0
    for swap in read_swaps():
        if swap['type'] != 'file':
            continue
        mount = host_mount_for_path(scan, swap['path'])
        if mount is None:
            continue
        add_row(
            scan, 'swap_loop', 'blocker', mount['source'],
            'kernel swap', f"{swap['path']} is an active swap file",
            command=f"sudo swapoff {shlex.quote(swap['path'])}",
        )
        count += 1

    for backing_file in glob.glob('/sys/block/loop*/loop/backing_file'):
        backing_path = read_text_file(backing_file).strip()
        if not backing_path:
            continue
        mount = host_mount_for_path(scan, backing_path)
        if mount is None:
            continue
        loop_name = backing_file.split('/')[3]
        add_row(
            scan, 'swap_loop', 'blocker', mount['source'],
            f"loop device /dev/{loop_name}", f"backed by {backing_path}",
            command=f"sudo losetup -d /dev/{loop_name}",
            note="Unmount anything mounted from the loop device first.",
        )
        count += 1
    return f"{count} found" if count else ''


def check_shares(scan: Dict[str, Any]) -> str:
    """Find NFS and SMB shares of the target."""
    count = 0
    shared_names = set()
    completed = run_zfs_command(
        ['zfs', 'get', '-H', '-o', 'name,property,value', '-t', 'filesystem',
         '-r', 'sharenfs,sharesmb', scan['root_name']],
        check=False,
        timeout=command_timeout(scan),
    )
    for line in (completed.stdout or '').splitlines():
        parts = line.split('\t')
        if len(parts) < 3 or parts[2] in ('off', '-'):
            continue
        shared_names.add(parts[0])
        add_row(
            scan, 'share', 'warning', parts[0],
            f"ZFS {parts[1]} property", f"{parts[1]}={parts[2]}",
            command=f"sudo zfs unshare {shlex.quote(parts[0])}",
        )
        count += 1

    for line in read_text_file('/var/lib/nfs/etab').splitlines():
        parts = line.split(None, 1)
        if len(parts) < 2:
            continue
        export_path = parts[0]
        client = parts[1].split('(', 1)[0]
        mount = host_mount_for_path(scan, export_path)
        if mount is None or mount['dataset'] in shared_names:
            continue
        add_row(
            scan, 'share', 'warning', mount['source'],
            'NFS export table', f"{export_path} is exported to {client}",
            command=f"sudo exportfs -u {shlex.quote(client + ':' + export_path)}",
        )
        count += 1
    return f"{count} share(s)" if count else ''


def check_transfers(scan: Dict[str, Any]) -> str:
    """Find zfs send and receive processes that work on the target."""
    count = 0
    root_name = scan['root_name']
    for process in psutil.process_iter(['pid', 'cmdline']):
        cmdline = process.info.get('cmdline') or []
        if len(cmdline) < 3 or os.path.basename(cmdline[0]) != 'zfs':
            continue
        if cmdline[1] not in ('send', 'receive', 'recv'):
            continue
        for argument in cmdline[2:]:
            name = dataset_of(argument).split('#', 1)[0]
            if name == root_name or name.startswith(root_name + '/'):
                add_row(
                    scan, 'transfer', 'blocker', name,
                    f"PID {process.info['pid']} zfs {cmdline[1]}",
                    ' '.join(cmdline)[:200],
                    command=f"kill {process.info['pid']}",
                    note="Or wait for the transfer to finish.",
                )
                count += 1
                break
    return f"{count} transfer(s)" if count else ''


def check_system_dependencies(scan: Dict[str, Any]) -> str:
    """Find parts of the running system that live on the target."""
    application_path = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    paths = list(SYSTEM_PATHS)
    paths.append((application_path, 'the WebZFS installation', 'blocker'))
    paths.append((os.path.expanduser('~/.config/webzfs'), 'the WebZFS data directory', 'blocker'))

    host_table = scan['tables'].get(scan['host_id'], [])
    carried = {}
    for path, label, severity in paths:
        if not os.path.exists(path):
            continue
        real_path = os.path.realpath(path)
        best_entry = None
        for entry in host_table:
            if not path_is_under(real_path, entry['target']):
                continue
            if best_entry is None or len(entry['target']) >= len(best_entry['target']):
                best_entry = entry
        if best_entry is None or best_entry['fstype'] != 'zfs':
            continue
        if dataset_of(best_entry['source']) not in scan['names']:
            continue
        record = carried.setdefault(
            best_entry['source'], {'labels': [], 'severity': 'warning'}
        )
        record['labels'].append(label)
        if severity == 'blocker':
            record['severity'] = 'blocker'

    for source, record in carried.items():
        note = "Make sure nothing needs it before you continue."
        if record['severity'] == 'blocker':
            note = "This cannot be released while the system is running from it."
        add_row(
            scan, 'system', record['severity'], source,
            'the running system', 'carries ' + ', '.join(record['labels']),
            note=note,
        )
    return f"{len(carried)} dataset(s)" if carried else ''
