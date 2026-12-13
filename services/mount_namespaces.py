"""
Mount namespace readers (Linux only).

A ZFS dataset stays busy while any mount namespace still has it mounted, even
when the host shows it as unmounted. Containers and sandboxes (podman, docker,
bubblewrap, flatpak, systemd units with private mounts) each carry their own
mount namespace. This module lists those namespaces, reads the mount table of
each one, and names the container or unit that owns a namespace.

Everything here is read-only.
"""
import json
import os
import pwd
import re
from typing import Any, Dict, List, Optional

from services.utils import run_privileged_command, needs_sudo_for_privileged


MOUNT_COLUMNS = 'SOURCE,TARGET,FSTYPE,MAJ:MIN,PROPAGATION,FSROOT,OPTIONS'
COMMAND_DISPLAY_LENGTH = 120

PODMAN_PATTERN = re.compile(r'libpod-([0-9a-f]{64})')
DOCKER_PATTERN = re.compile(r'docker[-/]([0-9a-f]{64})')
MACHINE_PATTERN = re.compile(r'machine-([^/]+)\.scope')
LXC_PATTERN = re.compile(r'lxc\.payload\.([^/]+)')
FLATPAK_PATTERN = re.compile(r'app-flatpak-(.+)-\d+\.scope')
USER_SLICE_PATTERN = re.compile(r'user-(\d+)\.slice')


def run_json_tool(cmd: List[str], timeout: float, use_sudo: Optional[bool] = None) -> Dict[str, Any]:
    """Run a tool that prints JSON and return the parsed document."""
    completed = run_privileged_command(
        cmd, check=False, timeout=timeout, use_sudo=use_sudo
    )
    output = (completed.stdout or '').strip()
    if not output:
        if completed.returncode != 0:
            error_text = (completed.stderr or '').strip() or 'no output'
            raise RuntimeError(f"{cmd[0]} failed: {error_text}")
        return {}
    return json.loads(output)


def own_namespace_id() -> str:
    """Return the mount namespace id of the WebZFS process."""
    try:
        link = os.readlink('/proc/self/ns/mnt')
    except OSError:
        return ''
    match = re.search(r'\[(\d+)\]', link)
    return match.group(1) if match else ''


def list_mount_namespaces(timeout: float) -> List[Dict[str, Any]]:
    """
    Return one record per mount namespace that has at least one process.

    Each record holds the namespace id, the lowest PID in it, the number of
    processes, and the user and command of that lowest PID.
    """
    document = run_json_tool(
        ['lsns', '-t', 'mnt', '-J', '-l', '-o', 'NS,PID,NPROCS,USER,COMMAND'],
        timeout,
    )
    # The -l flag asks for a flat list. Rows are still walked for nested
    # children in case a release prints a tree anyway.
    rows = list(document.get('namespaces', []))
    namespaces = []
    while rows:
        row = rows.pop(0)
        rows.extend(row.get('children', []))
        pid = row.get('pid')
        if pid in (None, ''):
            continue
        command = str(row.get('command') or '')
        namespaces.append({
            'id': str(row.get('ns')),
            'pid': int(pid),
            'process_count': int(row.get('nprocs') or 0),
            'user': str(row.get('user') or ''),
            'command': command[:COMMAND_DISPLAY_LENGTH],
        })
    return namespaces


def host_namespace_id(namespaces: List[Dict[str, Any]]) -> str:
    """Return the id of the namespace PID 1 lives in."""
    for namespace in namespaces:
        if namespace['pid'] == 1:
            return namespace['id']
    return own_namespace_id()


def read_mount_table(pid: Optional[int], timeout: float) -> List[Dict[str, str]]:
    """
    Return the mount table seen by a process as a flat list.

    With pid set to None the table of the WebZFS process itself is read,
    which needs no privileges.
    """
    cmd = ['findmnt', '-J', '-l', '-v', '-o', MOUNT_COLUMNS]
    use_sudo = False
    if pid is not None:
        cmd = ['findmnt', '--task', str(pid), '-J', '-l', '-v', '-o', MOUNT_COLUMNS]
        use_sudo = needs_sudo_for_privileged()
    document = run_json_tool(cmd, timeout, use_sudo=use_sudo)
    entries = []
    for row in document.get('filesystems', []):
        entries.append({
            'source': str(row.get('source') or ''),
            'target': str(row.get('target') or ''),
            'fstype': str(row.get('fstype') or ''),
            'device': str(row.get('maj:min') or ''),
            'propagation': str(row.get('propagation') or ''),
            'root': str(row.get('fsroot') or '/'),
            'options': str(row.get('options') or ''),
        })
    return entries


def read_text_file(path: str, timeout: float = 5) -> str:
    """Read a small file, falling back to a privileged read. Returns '' on failure."""
    try:
        with open(path, 'r', encoding='utf-8', errors='replace') as handle:
            return handle.read()
    except OSError:
        pass
    try:
        completed = run_privileged_command(['cat', path], check=False, timeout=timeout)
        if completed.returncode == 0:
            return completed.stdout or ''
    except Exception:
        pass
    return ''


def read_cgroup(pid: int) -> str:
    """Return the cgroup path of a process, or '' when it cannot be read."""
    text = read_text_file(f'/proc/{pid}/cgroup')
    first_path = ''
    for line in text.splitlines():
        parts = line.split(':', 2)
        if len(parts) != 3:
            continue
        if parts[0] == '0':
            return parts[2]
        if not first_path:
            first_path = parts[2]
    return first_path


def cgroup_user(cgroup_path: str) -> str:
    """Return the user name owning a user-session cgroup, or 'root'."""
    match = USER_SLICE_PATTERN.search(cgroup_path)
    if not match:
        return 'root'
    try:
        return pwd.getpwuid(int(match.group(1))).pw_name
    except (KeyError, ValueError):
        return match.group(1)


def podman_container_name(container_id: str, user: str) -> str:
    """Look up a podman container name in the storage state files."""
    storage_root = '/var/lib/containers/storage'
    if user != 'root':
        try:
            home = pwd.getpwnam(user).pw_dir
        except KeyError:
            return ''
        storage_root = os.path.join(home, '.local/share/containers/storage')
    for file_name in ('containers.json', 'volatile-containers.json'):
        path = os.path.join(storage_root, 'overlay-containers', file_name)
        text = read_text_file(path)
        if not text:
            continue
        try:
            containers = json.loads(text)
        except ValueError:
            continue
        for container in containers:
            if container.get('id') == container_id and container.get('names'):
                return str(container['names'][0])
    return ''


def docker_container_name(container_id: str) -> str:
    """Look up a docker container name in its config file."""
    path = f'/var/lib/docker/containers/{container_id}/config.v2.json'
    text = read_text_file(path)
    if not text:
        return ''
    try:
        return str(json.loads(text).get('Name') or '').lstrip('/')
    except ValueError:
        return ''


def describe_cgroup(cgroup_path: str) -> Dict[str, str]:
    """
    Work out what owns a cgroup.

    Returns a dict with:
    - kind: 'podman', 'docker', 'machine', 'lxc', 'flatpak', 'service',
      'scope' or '' when nothing is recognised
    - name: container name, machine name, application id or unit name
    - container_id: full id for podman and docker
    - user: the user who owns the container or session
    """
    owner = {
        'kind': '',
        'name': '',
        'container_id': '',
        'user': cgroup_user(cgroup_path),
    }
    match = PODMAN_PATTERN.search(cgroup_path)
    if match:
        owner['kind'] = 'podman'
        owner['container_id'] = match.group(1)
        owner['name'] = podman_container_name(match.group(1), owner['user'])
        return owner
    match = DOCKER_PATTERN.search(cgroup_path)
    if match:
        owner['kind'] = 'docker'
        owner['container_id'] = match.group(1)
        owner['name'] = docker_container_name(match.group(1))
        return owner
    match = LXC_PATTERN.search(cgroup_path)
    if match:
        owner['kind'] = 'lxc'
        owner['name'] = match.group(1)
        return owner
    match = MACHINE_PATTERN.search(cgroup_path)
    if match:
        owner['kind'] = 'machine'
        owner['name'] = match.group(1)
        return owner
    match = FLATPAK_PATTERN.search(cgroup_path)
    if match:
        owner['kind'] = 'flatpak'
        owner['name'] = match.group(1)
        return owner
    parts = [part for part in cgroup_path.split('/') if part]
    for part in reversed(parts):
        if part.endswith('.service') and not part.startswith('user@'):
            owner['kind'] = 'service'
            owner['name'] = part
            return owner
        if part.endswith('.scope'):
            owner['kind'] = 'scope'
            owner['name'] = part
            return owner
    return owner
