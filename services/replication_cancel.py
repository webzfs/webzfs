"""
Replication Cancel Service
Stops the operating system processes of a running replication execution
(issue 318).

The runner stores the PID and the start time of each process it starts on
the execution record. A cancel request can arrive at a different Gunicorn
worker, or while a scheduler process owns the run, so the processes are
found from the record and not from memory.

A signal to the top process only is not sufficient. Syncoid starts
'zfs send | pv | zfs receive' as child processes, and these continue when
only Syncoid stops. The cancel function signals the recorded processes and
all their descendants.
"""
import time
from typing import Any, Dict, List

import psutil

from services.utils import run_privileged_command

# Time to wait after SIGTERM before SIGKILL is sent.
TERM_WAIT_SECONDS = 10
# Time to wait after SIGKILL before the cancel is reported as failed.
KILL_WAIT_SECONDS = 5
# Time to wait for the runner to store the final status after its
# processes stopped.
RUNNER_WAIT_SECONDS = 5
# Largest difference between the recorded and the current start time of a
# process for the two to be the same process.
START_TIME_TOLERANCE_SECONDS = 1.0


def describe_process(pid: int) -> Dict[str, Any]:
    """Return the record entry for a process: its PID and start time."""
    try:
        started = psutil.Process(pid).create_time()
    except psutil.Error:
        started = None
    return {'pid': pid, 'started': started}


def find_live_processes(execution: Dict[str, Any]) -> List[psutil.Process]:
    """Return the recorded processes of an execution that are still alive.

    A process is accepted only if its start time agrees with the record.
    This prevents a signal to an unrelated process that got the same PID.
    """
    live = []
    for entry in execution.get('processes') or []:
        pid = entry.get('pid')
        started = entry.get('started')
        if not pid or started is None:
            continue
        try:
            process = psutil.Process(pid)
            if abs(process.create_time() - started) > START_TIME_TOLERANCE_SECONDS:
                continue
            if process.status() == psutil.STATUS_ZOMBIE:
                continue
        except psutil.Error:
            continue
        live.append(process)
    return live


def is_execution_alive(execution: Dict[str, Any]) -> bool:
    """Return True if a recorded process of the execution is still alive."""
    return bool(find_live_processes(execution))


def _collect_tree(roots: List[psutil.Process]) -> List[psutil.Process]:
    """Return the root processes and all their descendants, without duplicates."""
    tree: Dict[int, psutil.Process] = {}
    for root in roots:
        tree[root.pid] = root
        try:
            for child in root.children(recursive=True):
                tree[child.pid] = child
        except psutil.Error:
            continue
    return list(tree.values())


def _still_running(processes: List[psutil.Process]) -> List[psutil.Process]:
    """Return the processes that are not stopped.

    A zombie is a stopped process that its parent has not collected yet,
    so it is not counted.
    """
    running = []
    for process in processes:
        try:
            if process.is_running() and process.status() != psutil.STATUS_ZOMBIE:
                running.append(process)
        except psutil.Error:
            continue
    return running


def _send_signal(processes: List[psutil.Process], signal_name: str) -> str:
    """Send a signal to all processes with one kill command.

    On Linux the processes belong to root (they run through sudo), so the
    command goes through sudo. The exit code is not used, because kill
    reports an error when one of the processes has already stopped.

    Returns:
        The error text of the kill command, or an empty string.
    """
    pids = [str(process.pid) for process in processes]
    if not pids:
        return ''
    try:
        result = run_privileged_command(
            ['kill', f'-{signal_name}'] + pids, check=False, timeout=15
        )
        return (result.stderr or '').strip()
    except Exception as kill_error:
        return str(kill_error)


def cancel_execution(storage: Any, execution_id: int, user: str) -> Dict[str, Any]:
    """Stop all processes of a running execution.

    Sends SIGTERM to the recorded processes and their descendants, waits,
    then sends SIGKILL to the processes that remain. The runner that owns
    the execution stores the final 'cancelled' status when its processes
    stop.

    Returns:
        Dictionary with 'success' and, on failure, 'error'.
    """
    execution = storage.get_execution_detail(execution_id)
    if not execution:
        return {'success': False, 'error': f'Execution {execution_id} not found'}
    if execution.get('status') != 'running':
        return {'success': False, 'error': 'This execution is not running'}

    roots = find_live_processes(execution)
    if not roots:
        return {
            'success': False,
            'error': (
                'No running process was found for this execution. '
                'Use Mark as Failed to close the record.'
            ),
        }

    # Record the request first, so that the runner stores 'cancelled' and
    # not a failure when its processes stop.
    if not storage.request_execution_cancel(execution_id, user):
        return {'success': False, 'error': 'This execution is not running'}

    targets = _collect_tree(roots)
    kill_error = _send_signal(targets, 'TERM')
    psutil.wait_procs(targets, timeout=TERM_WAIT_SECONDS)
    remaining = _still_running(targets)

    if remaining:
        # Read the tree again: a process can start a child after the first read.
        remaining = _collect_tree(remaining)
        kill_error = _send_signal(remaining, 'KILL') or kill_error
        psutil.wait_procs(remaining, timeout=KILL_WAIT_SECONDS)
        remaining = _still_running(remaining)

    if remaining:
        pids = ', '.join(str(process.pid) for process in remaining)
        detail = f' ({kill_error})' if kill_error else ''
        return {
            'success': False,
            'error': f'Could not stop process(es) {pids}{detail}',
        }

    # The runner stores 'cancelled' when it sees that its processes stopped.
    # Wait a short time for that, so the page that follows shows the final
    # status. If no runner is left (for example after a service restart),
    # close the record here.
    deadline = time.time() + RUNNER_WAIT_SECONDS
    while time.time() < deadline:
        current = storage.get_execution_detail(execution_id) or {}
        if current.get('status') != 'running':
            break
        time.sleep(0.25)
    else:
        storage.mark_execution_failed(
            execution_id,
            error_message=f"Cancelled by {user}.",
            status='cancelled',
        )

    return {'success': True, 'stopped': len(targets)}
