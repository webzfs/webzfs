"""
Pool Usage Investigation Service

When a pool export fails because the pool is busy, this service inspects the
system to find out what is holding the pool's filesystems open. It reports:

- Open files under the pool's mountpoints (processes with open descriptors)
- Shells and other processes whose current working directory is inside the
  pool (a common reason a pool cannot be exported)
- Advisory file locks held on paths inside the pool

The goal is to explain to the user exactly which processes must be stopped or
moved before the pool can be exported cleanly.

Platform support:
- Linux runs the full investigation: it reads the mount table of every mount
  namespace, so it also finds mounts held by containers and sandboxes, and it
  can investigate a single dataset after a failed unmount. The checks live in
  services/busy_investigation.py and services/busy_investigation_extra.py.
- FreeBSD uses fstat on the pool's mountpoints (pool export only).

The investigation is read-only on every platform.
"""
import os
import subprocess
from typing import Dict, List, Any, Optional

from services import busy_investigation
from services import busy_investigation_extra
from services.utils import (
    run_zfs_command,
    run_privileged_command,
    is_freebsd,
    is_linux,
    is_netbsd,
)


# Title and explanation of each group of findings, in display order.
GROUP_TEXT = [
    ('namespace_mount', 'Mounts held by containers, sandboxes and units',
     "A dataset stays busy while any mount namespace still has it mounted, "
     "even when the host shows it as unmounted and no file is open."),
    ('open_file', 'Open files and working directories',
     "These processes have a file open, or their working directory, on the "
     "dataset. Close the file, change directory, or stop the process."),
    ('lock', 'File locks',
     "These advisory locks are held on files inside the dataset. Stop the "
     "owning process to release the lock."),
    ('child_mount', 'Filesystems mounted beneath',
     "Another filesystem is mounted inside the dataset, or an overlay mount "
     "is built on its directories. Unmount it first."),
    ('zvol', 'zvols in use',
     "Something is using a volume of this pool as a block device."),
    ('swap_loop', 'Swap files and loop devices',
     "The kernel holds a file inside the dataset open as swap or as a loop "
     "device. No process owns it, so it does not show as an open file."),
    ('transfer', 'zfs send or receive in progress',
     "A transfer is reading from or writing to the dataset."),
    ('system', 'The running system lives here',
     "Part of the running system is stored on this dataset."),
    ('host_mount', 'Extra mounts on the host',
     "The dataset is mounted somewhere other than its mountpoint, or one of "
     "its directories is bind mounted. These are unmounted with the dataset "
     "unless something is using them."),
    ('share', 'Network shares',
     "The dataset is shared over the network. ZFS removes its own shares on "
     "unmount, but a client that is still connected can keep it busy."),
    ('snapshot_mount', 'Mounted snapshots',
     "ZFS unmounts these itself. A process using one is listed under open "
     "files."),
]


class PoolUsageService:
    """Investigate what is keeping a ZFS pool or dataset busy."""

    def investigate(
        self, pool_name: str, dataset_name: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Inspect the system for anything holding a pool or dataset busy.

        Args:
            pool_name: Name of the pool
            dataset_name: Investigate only this dataset and its children.
                Linux only.

        Returns:
            On Linux the grouped result of investigate_linux(). On other
            platforms the result of investigate_legacy().
        """
        if is_linux():
            return self.investigate_linux(pool_name, dataset_name)
        return self.investigate_legacy(pool_name)

    def investigate_linux(
        self, pool_name: str, dataset_name: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Run the Linux checks in a fixed order.

        Returns a dictionary with:
        - scope: 'pool' or 'dataset'
        - subject: the pool or dataset name
        - groups: findings grouped by kind, blockers first
        - checked: every check with its status (clear, found, not_run)
        - notes: problems met while scanning
        - blocker_count, warning_count, has_findings
        """
        scan = busy_investigation.new_scan(pool_name, dataset_name)
        busy_investigation.load_mount_tables(scan)

        run_check = busy_investigation.run_check
        run_check(scan, 'Open files and working directories',
                  busy_investigation.check_open_files)
        run_check(scan, 'Mounts held in other mount namespaces (containers, sandboxes, units)',
                  busy_investigation.check_namespace_mounts)
        run_check(scan, 'File locks', busy_investigation.check_locks)
        run_check(scan, 'Filesystems mounted beneath, and overlay mounts',
                  busy_investigation.check_child_mounts)
        run_check(scan, 'Bind and extra mounts on the host',
                  busy_investigation.check_host_mounts)
        run_check(scan, 'Mounted snapshots', busy_investigation.check_snapshot_mounts)
        if scan['scope'] == 'pool':
            run_check(scan, 'zvols in use', busy_investigation_extra.check_zvols)
        run_check(scan, 'Swap files and loop devices',
                  busy_investigation_extra.check_swap_and_loops)
        run_check(scan, 'Network shares', busy_investigation_extra.check_shares)
        run_check(scan, 'zfs send or receive in progress',
                  busy_investigation_extra.check_transfers)
        run_check(scan, 'Parts of the running system stored here',
                  busy_investigation_extra.check_system_dependencies)
        scan['checked'].append({
            'label': 'Mount namespaces kept alive without any process',
            'status': 'not_run',
            'detail': 'not covered: there is no process to read a mount table from',
        })
        return self.assemble_result(scan)

    def assemble_result(self, scan: Dict[str, Any]) -> Dict[str, Any]:
        """Group the findings of a scan, blockers first, and count them."""
        severity_order = busy_investigation.SEVERITY_ORDER
        groups = []
        blocker_count = 0
        warning_count = 0
        for kind, title, explanation in GROUP_TEXT:
            rows = sorted(
                scan['rows'].get(kind, []),
                key=lambda row: severity_order[row['severity']],
            )
            holders = []
            live_holders = []
            if kind == 'namespace_mount':
                holders = [h for h in scan['holders'] if h['severity'] == 'blocker']
                live_holders = [h for h in scan['holders'] if h['severity'] != 'blocker']
            if not rows and not holders and not live_holders:
                continue
            severities = [row['severity'] for row in rows]
            severities += ['blocker' for holder in holders]
            severities += ['warning' for holder in live_holders]
            blocker_count += severities.count('blocker')
            warning_count += severities.count('warning')
            groups.append({
                'kind': kind,
                'title': title,
                'explanation': explanation,
                'severity': min(severities, key=lambda name: severity_order[name]),
                'count': len(severities),
                'rows': rows[:busy_investigation.MAX_ROWS],
                'hidden_count': max(0, len(rows) - busy_investigation.MAX_ROWS),
                'holders': holders,
                'live_holders': live_holders,
            })
        groups.sort(key=lambda group: severity_order[group['severity']])
        return {
            'platform': 'linux',
            'scope': scan['scope'],
            'subject': scan['root_name'],
            'groups': groups,
            'checked': scan['checked'],
            'notes': scan['notes'],
            'blocker_count': blocker_count,
            'warning_count': warning_count,
            'has_findings': bool(blocker_count or warning_count),
        }

    def get_pool_mountpoints(self, pool_name: str) -> List[str]:
        """
        Return the list of active mountpoints for a pool and its datasets.

        Only real filesystem paths are returned. Datasets that are not
        mounted, or that use the "none" or "legacy" mountpoint values, are
        skipped because there is no directory tree to inspect.

        Args:
            pool_name: Name of the pool

        Returns:
            A de-duplicated list of mountpoint paths.
        """
        mountpoints: List[str] = []
        try:
            result = run_zfs_command(
                ['zfs', 'list', '-H', '-o', 'mountpoint', '-r', pool_name],
                check=False,
                timeout=15,
            )
            if result.returncode == 0:
                for line in result.stdout.strip().split('\n'):
                    path = line.strip()
                    if not path:
                        continue
                    if path in ('none', 'legacy', '-'):
                        continue
                    if not path.startswith('/'):
                        continue
                    if os.path.isdir(path) and path not in mountpoints:
                        mountpoints.append(path)
        except Exception:
            pass
        return mountpoints

    def investigate_legacy(self, pool_name: str) -> Dict[str, Any]:
        """
        Inspect the pool's host mountpoints for open files and locks.

        Used on platforms other than Linux.

        Args:
            pool_name: Name of the pool to investigate

        Returns:
            A dictionary describing what was found. Keys:
            - platform: 'linux' or 'freebsd'
            - mountpoints: list of mountpoints that were inspected
            - open_files: list of open-file records
            - cwd_holders: list of processes whose cwd is inside the pool
            - locks: list of advisory lock records
            - notes: list of informational or error messages
            - has_findings: True if anything was found holding the pool busy
        """
        if is_netbsd():
            platform_name = 'netbsd'
        elif is_freebsd():
            platform_name = 'freebsd'
        else:
            platform_name = 'linux'

        result: Dict[str, Any] = {
            'platform': platform_name,
            'mountpoints': [],
            'open_files': [],
            'cwd_holders': [],
            'locks': [],
            'notes': [],
            'has_findings': False,
        }

        mountpoints = self.get_pool_mountpoints(pool_name)
        result['mountpoints'] = mountpoints

        if not mountpoints:
            result['notes'].append(
                "No active mountpoints were found for this pool. The pool may "
                "still be held busy by a process using a raw dataset, a "
                "snapshot, or a device. Check the system logs for details."
            )
            return result

        if platform_name == 'freebsd':
            self._investigate_freebsd(mountpoints, result)
        else:
            self._investigate_linux(mountpoints, result)

        result['has_findings'] = bool(
            result['open_files'] or result['cwd_holders'] or result['locks']
        )
        return result

    def _investigate_linux(
        self, mountpoints: List[str], result: Dict[str, Any]
    ) -> None:
        """Collect open files, cwd holders, and locks on Linux using lsof/lslocks."""
        seen_open = set()
        seen_cwd = set()

        for mountpoint in mountpoints:
            output = self._run_tool(
                ['lsof', '-w', '-n', '-P', '+D', mountpoint],
                result,
                tool_name='lsof',
            )
            if output is None:
                continue
            for line in output.split('\n'):
                line = line.rstrip()
                if not line or line.startswith('COMMAND'):
                    continue
                parts = line.split(None, 8)
                if len(parts) < 9:
                    continue
                command = parts[0]
                pid = parts[1]
                user = parts[2]
                fd = parts[3]
                name = parts[8]
                if fd == 'cwd':
                    key = (pid, name)
                    if key in seen_cwd:
                        continue
                    seen_cwd.add(key)
                    result['cwd_holders'].append({
                        'pid': pid,
                        'user': user,
                        'command': command,
                        'path': name,
                    })
                else:
                    key = (pid, fd, name)
                    if key in seen_open:
                        continue
                    seen_open.add(key)
                    result['open_files'].append({
                        'pid': pid,
                        'user': user,
                        'command': command,
                        'fd': fd,
                        'path': name,
                    })

        self._collect_linux_locks(mountpoints, result)

    def _collect_linux_locks(
        self, mountpoints: List[str], result: Dict[str, Any]
    ) -> None:
        """Collect advisory file locks on Linux using lslocks."""
        output = self._run_tool(
            ['lslocks', '--noheadings', '--raw',
             '-o', 'command,pid,type,mode,path'],
            result,
            tool_name='lslocks',
        )
        if output is None:
            return
        for line in output.split('\n'):
            line = line.strip()
            if not line:
                continue
            parts = line.split(None, 4)
            if len(parts) < 5:
                continue
            command, pid, lock_type, mode, path = parts
            if not path.startswith('/'):
                continue
            for mountpoint in mountpoints:
                if path == mountpoint or path.startswith(mountpoint + '/'):
                    result['locks'].append({
                        'pid': pid,
                        'command': command,
                        'type': lock_type,
                        'mode': mode,
                        'path': path,
                    })
                    break

    def _investigate_freebsd(
        self, mountpoints: List[str], result: Dict[str, Any]
    ) -> None:
        """Collect open files, cwd holders, and locks on FreeBSD using fstat."""
        seen_open = set()
        seen_cwd = set()

        for mountpoint in mountpoints:
            output = self._run_tool(
                ['fstat', '-f', mountpoint],
                result,
                tool_name='fstat',
            )
            if output is None:
                continue
            for line in output.split('\n'):
                line = line.rstrip()
                if not line or line.startswith('USER'):
                    continue
                parts = line.split()
                if len(parts) < 5:
                    continue
                user = parts[0]
                command = parts[1]
                pid = parts[2]
                fd_field = parts[3]
                lock_marker = ''
                # fstat marks the lock state in a trailing column; note any
                # exclusive or shared advisory lock so it can be surfaced.
                if '-' in line:
                    tail = line.split()[-1]
                    if tail in ('-', 'r', 'w', 'rw'):
                        lock_marker = tail
                if fd_field.lower() in ('wd', 'cwd', 'root'):
                    key = (pid, command)
                    if key in seen_cwd:
                        continue
                    seen_cwd.add(key)
                    result['cwd_holders'].append({
                        'pid': pid,
                        'user': user,
                        'command': command,
                        'path': mountpoint,
                    })
                else:
                    key = (pid, fd_field, command)
                    if key in seen_open:
                        continue
                    seen_open.add(key)
                    record = {
                        'pid': pid,
                        'user': user,
                        'command': command,
                        'fd': fd_field,
                        'path': mountpoint,
                    }
                    result['open_files'].append(record)

        result['notes'].append(
            "On FreeBSD, advisory lock details are reported by fstat alongside "
            "each open file. Review the open files below and stop the listed "
            "processes before exporting."
        )

    def _run_tool(
        self, cmd: List[str], result: Dict[str, Any], tool_name: str
    ):
        """
        Run an inspection tool with privilege handling.

        Returns the command stdout on success, or None if the tool is missing
        or fails. Any problem is recorded in the notes list so the user can
        understand why a section may be incomplete.
        """
        try:
            completed = run_privileged_command(
                cmd, check=False, timeout=30
            )
            # lsof and fstat return non-zero when they find nothing, which is
            # not an error for our purposes, so stdout is used regardless.
            return completed.stdout or ''
        except subprocess.TimeoutExpired:
            result['notes'].append(
                f"The {tool_name} command timed out while scanning. Results "
                "may be incomplete."
            )
            return None
        except FileNotFoundError:
            result['notes'].append(
                f"The {tool_name} command is not installed. Install it to get "
                "a complete report of what is holding the pool busy."
            )
            return None
        except Exception as exc:
            result['notes'].append(
                f"Could not run {tool_name}: {exc}"
            )
            return None
