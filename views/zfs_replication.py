"""
ZFS Replication Management Views
Provides web interface for ZFS replication operations using native send/receive and syncoid
"""
from fastapi import APIRouter, Request, Form, Depends, Body
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse, Response
from typing import Annotated, Optional, Dict
import json
import platform
import threading
from urllib.parse import quote
from config.templates import templates
from services.audit_logger import audit_logger
from services.replication_cancel import cancel_execution, is_execution_alive
from services.zfs_replication import ZFSReplicationService, ReplicationType, CompressionMethod
from services.syncoid import (
    SyncoidService,
    SYNCOID_COMPRESSION_VALUES,
    normalize_compression,
)
from services.zfs_dataset import ZFSDatasetService
from services.zfs_snapshot import ZFSSnapshotService
from services.ssh_connection import SSHConnectionService
from services.storage import FileStorageService
from services.job_scheduler import SyncoidJobScheduler
from services.schedule_utils import (
    validate_cron_expression,
    calculate_next_run,
    get_schedule_presets,
    describe_schedule,
    preview_next_runs,
)
from services.utils import get_openzfs_man_page_section_url, get_os_type, get_zfs_version
from core.receive_options import (
    normalize_receive_options,
    validate_receive_options,
)
from auth.dependencies import get_current_user


router = APIRouter(prefix="/zfs/replication", tags=["zfs-replication"], dependencies=[Depends(get_current_user)])
replication_service = ZFSReplicationService()
syncoid_service = SyncoidService()
dataset_service = ZFSDatasetService()
snapshot_service = ZFSSnapshotService()
ssh_service = SSHConnectionService()
storage_service = FileStorageService()
job_scheduler = SyncoidJobScheduler()


@router.get("/", response_class=HTMLResponse)
async def replication_index(request: Request):
    """Display replication management dashboard.

    Scheduled jobs shown here are Syncoid jobs. The former native
    send/receive job scheduler was removed: its job records lived only in
    process memory, so they were lost on restart and never executed on
    their schedule. One-off native replication is still available through
    ZFS Send/Receive, and all scheduling now goes through Syncoid.
    """
    try:
        scheduled_jobs = _annotate_jobs(storage_service.get_syncoid_jobs())

        # Check syncoid status
        syncoid_status = syncoid_service.check_syncoid_status()

        # Get active executions so user can see in-progress replications
        active_executions = replication_service.get_active_executions()
        
        # Detect OS
        system = platform.system()
        
        return templates.TemplateResponse(
            request,
            name="zfs/replication/index.jinja",
            context={
                "scheduled_jobs": scheduled_jobs,
                "syncoid_status": syncoid_status,
                "active_executions": active_executions,
                "system": system,
                "page_title": "ZFS Replication"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="zfs/replication/index.jinja",
            context={
                "scheduled_jobs": [],
                "syncoid_status": {'installed': False},
                "active_executions": [],
                "system": platform.system(),
                "error": str(e),
                "page_title": "ZFS Replication"
            }
        )


# The native replication job routes that used to live here were removed
# along with the native job scheduler. Scheduling is handled by the
# Scheduled Syncoid Jobs routes further down this file, and one-off
# native transfers by the Send/Receive routes below. Any bookmarked
# /zfs/replication/jobs/... URL now lands on the redirect below.


@router.get("/jobs/{rest_of_path:path}")
async def native_jobs_redirect(request: Request, rest_of_path: str):
    """Send old native job URLs to the Syncoid scheduled job list."""
    return RedirectResponse(
        url=(
            "/zfs/replication/syncoid?message="
            "Native replication job scheduling was replaced by "
            "scheduled Syncoid jobs"
        ),
        status_code=303,
    )


# Native ZFS Send/Receive Operations

@router.get("/send-receive/form", response_class=HTMLResponse)
async def send_receive_form(request: Request):
    """Display ZFS send/receive form"""
    try:
        datasets = dataset_service.list_datasets()
        snapshots = snapshot_service.list_snapshots()
        ssh_connections = ssh_service.list_connections()
        
        # Build version-aware man page URLs for zfs-send and zfs-receive
        zfs_send_man_url = get_openzfs_man_page_section_url(8, "zfs-send.8")
        zfs_receive_man_url = get_openzfs_man_page_section_url(8, "zfs-receive.8")
        
        return templates.TemplateResponse(
            request,
            name="zfs/replication/send_receive.jinja",
            context={
                "datasets": datasets,
                "snapshots": snapshots,
                "ssh_connections": ssh_connections,
                "compression_methods": [c.value for c in CompressionMethod],
                "zfs_send_man_url": zfs_send_man_url,
                "zfs_receive_man_url": zfs_receive_man_url,
                "page_title": "ZFS Send/Receive"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="zfs/replication/send_receive.jinja",
            context={
                "datasets": [],
                "snapshots": [],
                "ssh_connections": [],
                "zfs_send_man_url": None,
                "zfs_receive_man_url": None,
                "error": str(e),
                "page_title": "ZFS Send/Receive"
            }
        )


@router.post("/send-receive/execute", response_class=HTMLResponse)
async def send_receive_execute(
    request: Request,
    user: Annotated[str, Depends(get_current_user)],
    source: Annotated[str, Form()],
    target: Annotated[str, Form()],
    replication_type: Annotated[str, Form()],
    incremental: Annotated[bool, Form()] = False,
    recursive: Annotated[bool, Form()] = False,
    raw: Annotated[bool, Form()] = False,
    large_blocks: Annotated[bool, Form()] = False,
    include_intermediate: Annotated[bool, Form()] = False,
    resumable: Annotated[bool, Form()] = False,
    compression: Annotated[str, Form()] = "lz4",
    ssh_connection_id: Annotated[str, Form()] = "",
    unmounted: Annotated[bool, Form()] = True,
    receive_overrides: Annotated[str, Form()] = "",
    receive_excludes: Annotated[str, Form()] = "",
    receive_target_mode: Annotated[str, Form()] = "",
):
    """Execute a one-time ZFS send/receive operation.
    
    Launches the replication in a background thread so the user is
    redirected immediately to the history page where they can monitor
    the active transfer instead of waiting for the request to complete.
    """
    try:
        rep_type = ReplicationType(replication_type)

        # Remote replication always takes its SSH destination, port and key
        # from the stored SSH connection record. The form's remote_host and
        # remote_port hidden fields are display copies and are not read:
        # accepting them let a crafted value such as '-oProxyCommand=...'
        # reach the ssh command line and run a local command.
        options = {}
        if rep_type != ReplicationType.LOCAL:
            if not ssh_connection_id:
                raise ValueError("Select an SSH connection for remote replication.")
            connection = ssh_service.require_active_connection(ssh_connection_id)
            options['remote_host'] = f"{connection['username']}@{connection['host']}"
            options['remote_port'] = connection['port']
            options['ssh_key'] = connection['private_key_path']

        comp_method = CompressionMethod(compression)
        job_name = f"Manual: {source} → {target}"

        # Validate the receive-side options here, before the background
        # thread starts: an invalid combination must surface as a form
        # error, not vanish inside a thread (issue #23).
        overrides, excludes = validate_receive_options(
            receive_overrides,
            receive_excludes,
            raw=raw,
            incremental=incremental,
            discard_first_component=receive_target_mode == "discard",
            only_last_component=receive_target_mode == "only_last",
        )

        # Run replication in a background thread so user gets immediate feedback
        thread = threading.Thread(
            target=replication_service.execute_replication,
            kwargs={
                'source': source,
                'target': target,
                'replication_type': rep_type,
                'incremental': incremental,
                'recursive': recursive,
                'raw': raw,
                'large_blocks': large_blocks,
                'include_intermediate': include_intermediate,
                'resumable': resumable,
                'compression': comp_method,
                'job_name': job_name,
                'unmounted': unmounted,
                'receive_overrides': overrides,
                'receive_excludes': excludes,
                'discard_first_component': receive_target_mode == "discard",
                'only_last_component': receive_target_mode == "only_last",
                'user': user,
                **options
            },
            daemon=True
        )
        thread.start()
        
        # Redirect to history page where the active execution will be visible
        return RedirectResponse(
            url=f"/zfs/replication/history?message=Replication started: {source} → {target}",
            status_code=303
        )
    except Exception as e:
        datasets = dataset_service.list_datasets()
        snapshots = snapshot_service.list_snapshots()
        return templates.TemplateResponse(
            request,
            name="zfs/replication/send_receive.jinja",
            context={
                "datasets": datasets,
                "snapshots": snapshots,
                "compression_methods": [c.value for c in CompressionMethod],
                "error": str(e),
                "page_title": "ZFS Send/Receive"
            }
        )


@router.post("/estimate-size", response_class=HTMLResponse)
async def estimate_size(
    request: Request,
    source: Annotated[str, Form()],
    target: Annotated[str, Form()],
    incremental: Annotated[bool, Form()] = True,
    include_intermediate: Annotated[bool, Form()] = False
):
    """Estimate transfer size for replication"""
    try:
        estimate = replication_service.estimate_transfer_size(
            source=source,
            target=target,
            incremental=incremental,
            include_intermediate=include_intermediate
        )
        
        return templates.TemplateResponse(
            request,
            name="zfs/replication/estimate_result.jinja",
            context={
                "estimate": estimate,
                "page_title": "Transfer Size Estimate"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="partials/error.jinja",
            context={
                "error": str(e),
                "back_url": "/zfs/replication/send-receive/form"
            }
        )


# Syncoid Operations

@router.get("/syncoid", response_class=HTMLResponse)
async def syncoid_index(request: Request):
    """Display syncoid operations dashboard"""
    try:
        syncoid_status = syncoid_service.check_syncoid_status()
        ssh_connections = ssh_service.list_connections()
        scheduled_jobs = _annotate_jobs(storage_service.get_syncoid_jobs())
        
        # Detect OS
        system = platform.system()
        
        return templates.TemplateResponse(
            request,
            name="zfs/replication/syncoid.jinja",
            context={
                "syncoid_status": syncoid_status,
                "ssh_connections": ssh_connections,
                "scheduled_jobs": scheduled_jobs,
                "system": system,
                "page_title": "Syncoid Replication"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="zfs/replication/syncoid.jinja",
            context={
                "syncoid_status": {'installed': False},
                "ssh_connections": [],
                "scheduled_jobs": [],
                "system": platform.system(),
                "error": str(e),
                "page_title": "Syncoid Replication"
            }
        )


@router.post("/api/test-remote-connection")
def test_remote_connection(data: Dict = Body(...)):
    # Plain def: runs ssh with a 30 second timeout, so it must not run on
    # the event loop (FastAPI runs plain def handlers in its thread pool).
    """API endpoint to test remote SSH connection and fetch datasets using SSH connection ID"""
    try:
        import subprocess
        
        ssh_connection_id = data.get('ssh_connection_id')
        
        if not ssh_connection_id:
            return JSONResponse({
                "success": False,
                "error": "SSH connection is required"
            })
        
        # Get the SSH connection; require_active_connection also validates
        # the stored host, username, port and key path.
        try:
            connection = ssh_service.require_active_connection(ssh_connection_id)
        except Exception as error:
            return JSONResponse({
                "success": False,
                "error": str(error)
            })

        # Get list of datasets from remote using key-based authentication
        try:
            # Build the SSH command using the stored key and the
            # WebZFS-owned known_hosts database for strict verification
            ssh_service.ensure_host_key_trusted(
                connection['host'], connection['port'], connection.get('host_key_fingerprints')
            )
            ssh_cmd = [
                'ssh',
                '-i', connection['private_key_path'],
                '-p', str(connection['port']),
                '-o', 'BatchMode=yes',
            ]
            for ssh_option in ssh_service.get_host_key_options():
                ssh_cmd.extend(['-o', ssh_option])
            ssh_cmd.extend([
                '--',
                f"{connection['username']}@{connection['host']}",
                'zfs', 'list', '-H', '-o', 'name'
            ])
            
            process = subprocess.run(ssh_cmd, capture_output=True, text=True, timeout=30)
            
            if process.returncode == 0:
                datasets = [line.strip() for line in process.stdout.strip().split('\n') if line.strip()]
                
                # Mark connection as used for replication
                ssh_service.mark_connection_used(ssh_connection_id, 'replication')
                
                return JSONResponse({
                    "success": True,
                    "datasets": datasets,
                    "message": f"Connected to {connection['name']} successfully",
                    "connection": {
                        "id": connection['id'],
                        "name": connection['name'],
                        "host": connection['host'],
                        "username": connection['username'],
                        "port": connection['port']
                    }
                })
            else:
                error_msg = process.stderr if process.stderr else "Connection failed"
                return JSONResponse({
                    "success": False,
                    "error": f"Failed to connect: {error_msg}"
                })
        except subprocess.TimeoutExpired:
            return JSONResponse({
                "success": False,
                "error": "Connection timeout (30 seconds)"
            })
        except Exception as e:
            return JSONResponse({
                "success": False,
                "error": f"Failed to test connection: {str(e)}"
            })
            
    except Exception as e:
        return JSONResponse({
            "success": False,
            "error": str(e)
        })


@router.get("/api/ssh-connections")
async def get_ssh_connections():
    """API endpoint to get list of configured SSH connections"""
    try:
        connections = ssh_service.list_connections()
        return JSONResponse({
            "success": True,
            "connections": connections
        })
    except Exception as e:
        return JSONResponse({
            "success": False,
            "error": str(e)
        })


@router.post("/api/check-large-blocks")
def check_large_blocks(data: Dict = Body(...)):
    # Plain def: may run ssh with a 30 second timeout (see above).
    """API endpoint that reports whether a dataset needs zfs send -L.

    Checks recordsize (filesystems) and volblocksize (volumes). Values
    above 128 KiB require the large-block send flag (issue #204). The
    replication forms call this when a source dataset is selected so
    the Large blocks checkbox can be pre-checked automatically.

    Accepts an optional ssh_connection_id to check datasets on a
    remote system through the managed SSH connection.
    """
    try:
        import subprocess

        dataset = (data.get('dataset') or '').strip()
        if not dataset:
            return JSONResponse({
                "success": False,
                "error": "Dataset name is required"
            })

        # Snapshots inherit block size from their dataset
        dataset = dataset.split('@')[0]

        ssh_connection_id = data.get('ssh_connection_id')
        if ssh_connection_id:
            try:
                connection = ssh_service.require_active_connection(ssh_connection_id)
            except Exception as error:
                return JSONResponse({
                    "success": False,
                    "error": str(error)
                })
            # Validate the name locally before it is sent to a shell
            dataset_service.validate_dataset_name(dataset)
            ssh_service.ensure_host_key_trusted(
                connection['host'], connection['port'], connection.get('host_key_fingerprints')
            )
            ssh_cmd = [
                'ssh',
                '-i', connection['private_key_path'],
                '-p', str(connection['port']),
                '-o', 'BatchMode=yes',
                '-o', 'ConnectTimeout=10',
            ]
            for ssh_option in ssh_service.get_host_key_options():
                ssh_cmd.extend(['-o', ssh_option])
            ssh_cmd.extend([
                '--',
                f"{connection['username']}@{connection['host']}",
                'zfs', 'get', '-H', '-p', '-o', 'property,value',
                'recordsize,volblocksize', dataset
            ])
            process = subprocess.run(ssh_cmd, capture_output=True, text=True, timeout=30)
            if process.returncode != 0:
                return JSONResponse({
                    "success": False,
                    "error": process.stderr or "Failed to read block size"
                })
            block_size_bytes = 0
            for line in process.stdout.strip().split('\n'):
                parts = line.split('\t')
                if len(parts) >= 2 and parts[1].isdigit():
                    block_size_bytes = max(block_size_bytes, int(parts[1]))
            return JSONResponse({
                "success": True,
                "dataset": dataset,
                "block_size_bytes": block_size_bytes,
                "large_blocks": block_size_bytes > dataset_service.LARGE_BLOCK_THRESHOLD_BYTES
            })

        status = dataset_service.get_large_block_status(dataset)
        return JSONResponse({
            "success": True,
            **status
        })
    except Exception as e:
        return JSONResponse({
            "success": False,
            "error": str(e)
        })


@router.get("/history", response_class=HTMLResponse)
async def replication_history(request: Request, limit: int = 50, offset: int = 0):
    """Display replication execution history"""
    try:
        history = replication_service.get_replication_history(limit=limit, offset=offset)
        active_executions = replication_service.get_active_executions()
        
        return templates.TemplateResponse(
            request,
            name="zfs/replication/history.jinja",
            context={
                "history": history,
                "active_executions": active_executions,
                "limit": limit,
                "offset": offset,
                "page_title": "Replication History"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="zfs/replication/history.jinja",
            context={
                "history": [],
                "active_executions": [],
                "error": str(e),
                "page_title": "Replication History"
            }
        )


@router.get("/history/{execution_id}", response_class=HTMLResponse)
async def execution_detail(request: Request, execution_id: int):
    """Display detailed execution record with progress updates"""
    try:
        execution = replication_service.get_execution_detail(execution_id)
        
        if not execution:
            return templates.TemplateResponse(
                request,
                name="partials/error.jinja",
                context={
                    "error": f"Execution {execution_id} not found",
                    "back_url": "/zfs/replication/history"
                }
            )
        
        return templates.TemplateResponse(
            request,
            name="zfs/replication/execution_detail.jinja",
            context={
                "execution": execution,
                # Decides between Cancel Replication and Mark as Failed.
                "process_alive": is_execution_alive(execution),
                "page_title": f"Execution #{execution_id}"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="partials/error.jinja",
            context={
                "error": str(e),
                "back_url": "/zfs/replication/history"
            }
        )


@router.post("/history/{execution_id}/mark-failed", response_class=HTMLResponse)
async def mark_execution_failed(request: Request, execution_id: int):
    """Mark a running execution as failed.

    Used to clean up stale executions where the background thread
    crashed or the application was restarted mid-replication. This
    route does not stop a process, so it refuses when the replication
    processes are still alive; the cancel route is used for that.
    """
    try:
        execution = replication_service.get_execution_detail(execution_id)
        if execution and is_execution_alive(execution):
            return RedirectResponse(
                url=(
                    f"/zfs/replication/history/{execution_id}?error="
                    + quote(
                        "The replication process is still running. "
                        "Use Cancel Replication to stop it."
                    )
                ),
                status_code=303
            )

        success = replication_service.storage.mark_execution_failed(
            execution_id=execution_id,
            error_message=(
                "Manually marked as failed by user. The background "
                "replication process was likely no longer running."
            )
        )

        if success:
            return RedirectResponse(
                url=f"/zfs/replication/history/{execution_id}?message=Execution marked as failed",
                status_code=303
            )
        else:
            return RedirectResponse(
                url=f"/zfs/replication/history/{execution_id}?error=Could not mark execution as failed (not in running state)",
                status_code=303
            )
    except Exception as e:
        return RedirectResponse(
            url=f"/zfs/replication/history/{execution_id}?error={str(e)}",
            status_code=303
        )


@router.post("/history/{execution_id}/cancel", response_class=HTMLResponse)
def cancel_execution_route(
    request: Request,
    execution_id: int,
    user: Annotated[str, Depends(get_current_user)],
):
    """Stop the processes of a running execution (issue 318).

    This is a plain def because the cancel waits for the processes to
    stop, which can take several seconds.
    """
    detail_url = f"/zfs/replication/history/{execution_id}"
    try:
        result = cancel_execution(replication_service.storage, execution_id, user)
    except Exception as cancel_error:
        result = {'success': False, 'error': str(cancel_error)}

    audit_logger.log_zfs_operation(
        user, 'replication_cancel',
        success=bool(result.get('success')),
        execution_id=execution_id,
        error=result.get('error') or '',
    )

    if result.get('success'):
        return RedirectResponse(
            url=f"{detail_url}?message=" + quote("Replication cancelled"),
            status_code=303
        )
    return RedirectResponse(
        url=f"{detail_url}?error=" + quote(result.get('error') or 'Cancel failed'),
        status_code=303
    )


@router.post("/history/{execution_id}/delete", response_class=HTMLResponse)
async def delete_execution(request: Request, execution_id: int):
    """Delete a replication execution record from history.

    Only completed (success/failure) executions can be deleted.
    Running executions must be marked as failed first.
    """
    try:
        success = replication_service.storage.delete_execution_record(execution_id)

        if success:
            return RedirectResponse(
                url="/zfs/replication/history?message=Execution record deleted",
                status_code=303
            )
        else:
            return RedirectResponse(
                url=f"/zfs/replication/history?error=Could not delete execution (it may still be running)",
                status_code=303
            )
    except Exception as e:
        return RedirectResponse(
            url=f"/zfs/replication/history?error={str(e)}",
            status_code=303
        )


@router.post("/history/delete-completed", response_class=HTMLResponse)
async def delete_all_executions(request: Request):
    """Delete every completed replication execution across all history pages."""
    try:
        deleted_count = (
            replication_service.storage.delete_completed_execution_records()
        )
        message = f"Deleted {deleted_count} completed execution record(s)"

        return RedirectResponse(
            url=f"/zfs/replication/history?message={message}",
            status_code=303,
        )
    except Exception as e:
        return RedirectResponse(
            url=f"/zfs/replication/history?error={str(e)}",
            status_code=303,
        )


def _execution_transport_options(execution: Dict) -> Dict:
    """Rebuild the SSH transport options persisted on an execution record.

    A failed resumable receive can only be resumed or discarded through the
    same transport it was started with, so the remote host, port and key are
    stored on the record at creation time.
    """
    options = {}
    if execution.get('remote_host'):
        options['remote_host'] = execution['remote_host']
        options['remote_port'] = execution.get('remote_port') or 22
    if execution.get('ssh_key'):
        options['ssh_key'] = execution['ssh_key']
    return options


@router.post("/history/{execution_id}/resume", response_class=HTMLResponse)
async def resume_execution(
    request: Request,
    execution_id: int,
    user: Annotated[str, Depends(get_current_user)],
    parsable: Annotated[bool, Form()] = False,
    verbose: Annotated[bool, Form()] = False
):
    """Resume a partially received stream from its saved resume token.

    Launches `zfs send -t <token> | zfs receive <target>` in a background
    thread, mirroring the one-time send/receive flow.
    """
    try:
        execution = replication_service.get_execution_detail(execution_id)
        if not execution:
            return RedirectResponse(
                url="/zfs/replication/history?error=Execution not found",
                status_code=303
            )

        token = execution.get('receive_resume_token')
        if not token:
            return RedirectResponse(
                url=(
                    f"/zfs/replication/history/{execution_id}"
                    "?error=No saved resume token for this execution"
                ),
                status_code=303
            )

        # A token can only be consumed by one stream. Refuse a second
        # resume while an earlier one is still running, otherwise two
        # sends race for the same saved receive state.
        if execution.get('status') == 'running':
            return RedirectResponse(
                url=(
                    f"/zfs/replication/history/{execution_id}"
                    "?error=This execution is still running"
                ),
                status_code=303
            )

        # The token belongs to the dataset that was actually received into,
        # which differs from the selected target for full sends and for an
        # interrupted recursive stream. It is always recorded alongside the
        # token, so the selected target is never used as a fallback here.
        target = execution.get('receive_resume_target')
        if not target:
            return RedirectResponse(
                url=(
                    f"/zfs/replication/history/{execution_id}"
                    "?error=No receive target recorded for this execution"
                ),
                status_code=303
            )
        rep_type = ReplicationType(execution.get('replication_type'))
        options = _execution_transport_options(execution)

        # `zfs send -t` only accepts -P, -e, -n and -v; the service rejects
        # anything else, so only the two useful verbose flags are offered.
        resume_flags = []
        if parsable:
            resume_flags.append('P')
        if verbose:
            resume_flags.append('v')
        if resume_flags:
            options['resume_flags'] = resume_flags

        thread = threading.Thread(
            target=replication_service.execute_resume,
            kwargs={
                'execution_id': execution_id,
                'receive_resume_token': token,
                'target': target,
                'replication_type': rep_type,
                'options': options,
                'user': user,
            },
            daemon=True
        )
        thread.start()

        return RedirectResponse(
            url=(
                f"/zfs/replication/history?message="
                f"Resume started for execution #{execution_id}"
            ),
            status_code=303
        )
    except Exception as e:
        return RedirectResponse(
            url=f"/zfs/replication/history/{execution_id}?error={str(e)}",
            status_code=303
        )


@router.post("/history/{execution_id}/discard", response_class=HTMLResponse)
def discard_execution_resume_state(
    request: Request,
    execution_id: int,
    user: Annotated[str, Depends(get_current_user)]
):
    """Discard saved receive state with `zfs receive -A <target>`.

    The execution detail page routes this through a confirmation modal,
    because aborting destroys the partially received dataset on the
    receiving side.
    """
    try:
        execution = replication_service.get_execution_detail(execution_id)
        if not execution:
            return RedirectResponse(
                url="/zfs/replication/history?error=Execution not found",
                status_code=303
            )

        # Only discard state this execution is known to own. Without a
        # recorded token there is nothing of ours to abort, and falling
        # back to target_dataset could run `zfs receive -A` against an
        # unrelated transfer that is saving state on that dataset.
        if not execution.get('receive_resume_token'):
            return RedirectResponse(
                url=(
                    f"/zfs/replication/history/{execution_id}"
                    "?error=No saved receive state for this execution"
                ),
                status_code=303
            )

        target = execution.get('receive_resume_target')
        if not target:
            return RedirectResponse(
                url=(
                    f"/zfs/replication/history/{execution_id}"
                    "?error=No receive target recorded for this execution"
                ),
                status_code=303
            )
        rep_type = ReplicationType(execution.get('replication_type'))

        replication_service.discard_resume_state(
            execution_id=execution_id,
            target=target,
            replication_type=rep_type,
            options=_execution_transport_options(execution),
            user=user,
        )

        return RedirectResponse(
            url=(
                f"/zfs/replication/history/{execution_id}"
                "?message=Saved receive state discarded"
            ),
            status_code=303
        )
    except Exception as e:
        return RedirectResponse(
            url=f"/zfs/replication/history/{execution_id}?error={str(e)}",
            status_code=303
        )


@router.get("/history/{execution_id}/error-log")
async def execution_error_log(request: Request, execution_id: int):
    """Generate a downloadable markdown error log for a failed execution.

    Includes system information (OS, kernel, ZFS version), execution
    details, the full replication command, error messages, and log
    output to assist with diagnosing replication failures.
    """
    from datetime import datetime as dt

    execution = replication_service.get_execution_detail(execution_id)
    if not execution:
        return Response(
            content="Execution not found",
            status_code=404,
            media_type="text/plain"
        )

    os_type = get_os_type()
    kernel_version = platform.release()
    os_version = platform.version()
    machine_arch = platform.machine()
    zfs_version = get_zfs_version() or "Unknown"
    python_version = platform.python_version()
    generated_at = dt.now().isoformat()

    lines = [
        "# ZFS Replication Error Log",
        "",
        f"**Generated**: {generated_at}",
        f"**Execution ID**: {execution.get('id', 'N/A')}",
        "",
        "---",
        "",
        "## System Information",
        "",
        f"| Field | Value |",
        f"|-------|-------|",
        f"| OS | {os_type} |",
        f"| Kernel | {kernel_version} |",
        f"| OS Version | {os_version} |",
        f"| Architecture | {machine_arch} |",
        f"| ZFS Version | {zfs_version} |",
        f"| Python Version | {python_version} |",
        "",
        "---",
        "",
        "## Execution Details",
        "",
        f"| Field | Value |",
        f"|-------|-------|",
        f"| Job Name | {execution.get('job_name', 'N/A')} |",
        f"| Source Dataset | `{execution.get('source_dataset', 'N/A')}` |",
        f"| Target Dataset | `{execution.get('target_dataset', 'N/A')}` |",
        f"| Replication Type | {execution.get('replication_type', 'N/A')} |",
        f"| Snapshot | `{execution.get('snapshot_name', 'N/A')}` |",
        f"| Status | {execution.get('status', 'N/A')} |",
        f"| Started At | {execution.get('started_at', 'N/A')} |",
        f"| Completed At | {execution.get('completed_at', 'N/A')} |",
        f"| Duration (seconds) | {execution.get('duration_seconds', 'N/A')} |",
    ]

    command = execution.get('command')
    if command:
        lines.extend([
            "",
            "---",
            "",
            "## Replication Command",
            "",
            "```",
            command,
            "```",
        ])

    error_message = execution.get('error_message')
    if error_message:
        lines.extend([
            "",
            "---",
            "",
            "## Error Message",
            "",
            "```",
            error_message,
            "```",
        ])

    log_output = execution.get('log_output')
    if log_output:
        lines.extend([
            "",
            "---",
            "",
            "## Log Output",
            "",
            "```",
            log_output,
            "```",
        ])

    lines.extend([
        "",
        "---",
        "",
        "## Additional Notes",
        "",
        "*Add any additional context or steps to reproduce the issue here.*",
        "",
    ])

    content = "\n".join(lines)
    filename = f"replication-failure-{execution_id}.md"

    return Response(
        content=content,
        media_type="text/markdown",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"'
        }
    )


@router.get("/api/executions/{execution_id}/progress")
async def execution_progress(execution_id: int):
    """JSON endpoint polled by the execution detail page.

    Returns the execution status and the latest progress update so
    the Real-Time Progress panel can refresh without a page reload.
    Polling is used instead of Server-Sent Events because it works
    reliably across gunicorn workers, reverse proxies, and HTMX
    boosted navigation.
    """
    try:
        detail = replication_service.get_execution_detail(execution_id)
        if not detail:
            return JSONResponse({
                "success": False,
                "error": "Execution not found"
            }, status_code=404)

        progress_updates = detail.get('progress_updates') or []
        latest_progress = progress_updates[-1] if progress_updates else None

        response = {
            "success": True,
            "execution_id": execution_id,
            "status": detail.get('status'),
            "job_name": detail.get('job_name'),
            "update_count": len(progress_updates),
        }

        if latest_progress:
            response["progress"] = {
                "timestamp": latest_progress.get('timestamp'),
                "percentage": latest_progress.get('percentage_complete', 0) or 0,
                "bytes_transferred": latest_progress.get('bytes_transferred', 0) or 0,
                "transfer_rate": latest_progress.get('transfer_rate') or 'N/A',
                "eta": latest_progress.get('estimated_time_remaining') or 'N/A',
                "status_message": latest_progress.get('status_message') or ''
            }
        else:
            response["progress"] = None

        return JSONResponse(response)
    except Exception as e:
        return JSONResponse({
            "success": False,
            "error": str(e)
        }, status_code=500)


@router.get("/notifications/settings", response_class=HTMLResponse)
async def notification_settings(request: Request):
    """Display email notification settings"""
    try:
        email_service = replication_service.email
        is_configured = email_service.is_configured()
        
        return templates.TemplateResponse(
            request,
            name="zfs/replication/notification_settings.jinja",
            context={
                "is_configured": is_configured,
                "smtp_enabled": email_service.smtp_enabled,
                "smtp_host": email_service.smtp_host,
                "smtp_port": email_service.smtp_port,
                "smtp_from_address": email_service.smtp_from_address,
                "recipients": email_service.notification_recipients,
                "page_title": "Notification Settings"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="zfs/replication/notification_settings.jinja",
            context={
                "is_configured": False,
                "error": str(e),
                "page_title": "Notification Settings"
            }
        )


@router.post("/notifications/test", response_class=HTMLResponse)
async def test_notifications(request: Request):
    """Test email notification configuration"""
    try:
        email_service = replication_service.email
        result = email_service.test_configuration()
        
        if result['status'] == 'sent':
            message = "Test email sent successfully!"
        else:
            message = f"Failed to send test email: {result['message']}"
        
        return RedirectResponse(
            url=f"/zfs/replication/notifications/settings?message={message}",
            status_code=303
        )
    except Exception as e:
        return RedirectResponse(
            url=f"/zfs/replication/notifications/settings?error={str(e)}",
            status_code=303
        )


# Scheduled Syncoid Jobs (issue #194)

def _running_execution_ids():
    """Map a Syncoid job ID to the ID of its execution that is running now."""
    running = {}
    for execution in storage_service.get_active_executions():
        job_key = str(execution.get('job_id') or '')
        if job_key.startswith('syncoid-') and job_key[8:].isdigit():
            # Active executions are sorted newest first; keep the newest.
            running.setdefault(int(job_key[8:]), execution['id'])
    return running


def _annotate_jobs(jobs):
    """Add display fields (connection name, schedule label, next run) to jobs."""
    connections = {c['id']: c for c in ssh_service.list_connections()}
    running = _running_execution_ids()
    for job in jobs:
        job['running_execution_id'] = running.get(job.get('id'))
        connection = connections.get(job.get('ssh_connection_id'))
        job['connection_name'] = connection['name'] if connection else None
        job['connection_missing'] = bool(
            job.get('ssh_connection_id') and not connection
        )
        job['schedule_label'] = describe_schedule(job.get('schedule', ''))
        if not job.get('next_run'):
            job['next_run'] = calculate_next_run(job.get('schedule', ''))
    return jobs


def _validate_job_dataset(dataset_name: str, field_label: str) -> Optional[str]:
    """Validate a Syncoid job dataset name.

    Returns an error message string when the name is invalid, or None
    when it is valid. Gives a specific hint when the user entered a
    mountpoint path (leading slash) instead of a ZFS dataset name,
    which ZFS rejects at receive time with "cannot receive: invalid
    name".
    """
    if not dataset_name:
        return f"{field_label} cannot be empty."
    if dataset_name.startswith('/'):
        return (
            f"{field_label} '{dataset_name}' looks like a mountpoint path. "
            "Enter the ZFS dataset name instead, for example 'zdata' or "
            "'zdata/backups', without a leading slash."
        )
    try:
        ZFSDatasetService.validate_dataset_name(dataset_name)
    except ValueError as validation_error:
        return f"{field_label}: {validation_error}"
    return None


def _list_local_dataset_names():
    """Return local dataset names for the job form dropdowns.

    Failures are non-fatal; the form falls back to free-text entry.
    """
    try:
        return [d.get('name') for d in dataset_service.list_datasets() if d.get('name')]
    except Exception:
        return []


def _target_form_parts(job):
    """Return (parent, child) for the target fields of the job form.

    The saved full target is authoritative: it is split at the last
    slash so that parent + "/" + child always rebuilds the exact saved
    name, regardless of which datasets currently exist (issue 270).
    After a validation error the raw submitted fields are reused.
    """
    if not job:
        return "", ""
    if "_form_target_parent" in job:
        return job["_form_target_parent"], job.get("_form_target_child", "")
    full_target = job.get("target_dataset") or ""
    parent, separator, child = full_target.rpartition("/")
    if separator:
        return parent, child
    return full_target, ""


def _compression_form_context(job) -> dict:
    """Compression select options and the selected value for the job form.

    A job saved with the legacy value 'zstd' shows 'zstd-fast' selected.
    """
    try:
        selected_compress = normalize_compression((job or {}).get("compress")) or ""
    except ValueError:
        selected_compress = ""
    return {
        "compression_values": SYNCOID_COMPRESSION_VALUES,
        "selected_compress": selected_compress,
    }


def _parse_job_form_error(request: Request, error: str, job=None):
    """Render the job form again with an error message."""
    target_parent, target_child = _target_form_parts(job)
    return templates.TemplateResponse(
        request,
        name="zfs/replication/syncoid_job_form.jinja",
        context={
            **_compression_form_context(job),
            "job": job,
            "target_parent": target_parent,
            "target_child": target_child,
            "ssh_connections": ssh_service.list_connections(),
            "schedule_presets": get_schedule_presets(),
            "local_datasets": _list_local_dataset_names(),
            "error": error,
            "page_title": "Scheduled Syncoid Job"
        }
    )


@router.get("/syncoid/jobs/create/form", response_class=HTMLResponse)
async def syncoid_job_create_form(request: Request):
    """Display the create form for a scheduled Syncoid job"""
    return templates.TemplateResponse(
        request,
        name="zfs/replication/syncoid_job_form.jinja",
        context={
            **_compression_form_context(None),
            "job": None,
            "target_parent": "",
            "target_child": "",
            "ssh_connections": ssh_service.list_connections(),
            "schedule_presets": get_schedule_presets(),
            "local_datasets": _list_local_dataset_names(),
            "page_title": "Create Scheduled Syncoid Job"
        }
    )


@router.get("/syncoid/jobs/{job_id}/edit", response_class=HTMLResponse)
async def syncoid_job_edit_form(request: Request, job_id: int):
    """Display the edit form for a scheduled Syncoid job"""
    job = storage_service.get_syncoid_job(job_id)
    if not job:
        return RedirectResponse(
            url="/zfs/replication/syncoid?error=Scheduled job not found",
            status_code=303
        )
    target_parent, target_child = _target_form_parts(job)
    return templates.TemplateResponse(
        request,
        name="zfs/replication/syncoid_job_form.jinja",
        context={
            **_compression_form_context(job),
            "job": job,
            "target_parent": target_parent,
            "target_child": target_child,
            "ssh_connections": ssh_service.list_connections(),
            "schedule_presets": get_schedule_presets(),
            "local_datasets": _list_local_dataset_names(),
            "page_title": f"Edit Scheduled Syncoid Job: {job['name']}"
        }
    )


@router.post("/syncoid/jobs/save", response_class=HTMLResponse)
async def syncoid_job_save(
    request: Request,
    name: Annotated[str, Form()],
    source_dataset: Annotated[str, Form()],
    target_dataset: Annotated[str, Form()],
    schedule: Annotated[str, Form()],
    target_new_child: Annotated[str, Form()] = "",
    replication_type: Annotated[str, Form()] = "local",
    ssh_connection_id: Annotated[str, Form()] = "",
    job_id: Annotated[str, Form()] = "",
    enabled: Annotated[bool, Form()] = False,
    recursive: Annotated[bool, Form()] = False,
    no_sync_snap: Annotated[bool, Form()] = False,
    compress: Annotated[str, Form()] = "",
    source_bwlimit: Annotated[str, Form()] = "",
    target_bwlimit: Annotated[str, Form()] = "",
    skip_parent: Annotated[bool, Form()] = False,
    create_bookmark: Annotated[bool, Form()] = False,
    force_delete: Annotated[bool, Form()] = False,
    large_blocks: Annotated[bool, Form()] = False,
    raw_send: Annotated[bool, Form()] = False,
    additional_flags: Annotated[str, Form()] = "",
    receive_unmounted: Annotated[str, Form()] = "true",
    receive_overrides: Annotated[str, Form()] = "",
    receive_excludes: Annotated[str, Form()] = "",
):
    """Create or update a scheduled Syncoid job and register it with
    the OS scheduler (systemd timer on Linux, root crontab on BSD)."""
    source_dataset = source_dataset.strip()
    target_dataset = target_dataset.strip()
    # Combine the target parent with the child dataset name server-side.
    # Syncoid replicates into the exact dataset named as target, so the
    # child (created on first replication) must be part of the stored
    # name. Client-side combining proved unreliable, so it happens here.
    target_new_child = target_new_child.strip().strip("/")
    # Keep the raw fields so a validation error re-renders exactly what
    # the user submitted instead of splitting the combined name again.
    target_parent = target_dataset
    if target_new_child:
        if target_dataset:
            target_dataset = f"{target_dataset}/{target_new_child}"
        else:
            target_dataset = target_new_child
    additional_flags = additional_flags.strip()
    form_job = {
        "_form_target_parent": target_parent,
        "_form_target_child": target_new_child,
        "id": int(job_id) if job_id else None,
        "name": name,
        "source_dataset": source_dataset,
        "target_dataset": target_dataset,
        "schedule": schedule,
        "replication_type": replication_type,
        "ssh_connection_id": ssh_connection_id or None,
        "enabled": enabled,
        "recursive": recursive,
        "no_sync_snap": no_sync_snap,
        "compress": compress or None,
        "source_bwlimit": source_bwlimit or None,
        "target_bwlimit": target_bwlimit or None,
        "skip_parent": skip_parent,
        "create_bookmark": create_bookmark,
        "force_delete": force_delete,
        "large_blocks": large_blocks,
        "raw_send": raw_send,
        "additional_flags": additional_flags,
        "receive_options": None,
    }

    try:
        # Only values Syncoid accepts are stored (issue 320).
        compress = normalize_compression(compress.strip()) or ""
        form_job["compress"] = compress or None

        schedule = schedule.strip()
        is_valid, schedule_error = validate_cron_expression(schedule)
        if not is_valid:
            return _parse_job_form_error(request, schedule_error, form_job)

        # Receive-side options saved with the job (issue #23). Scheduled
        # jobs cannot know whether Syncoid will send a raw stream, so
        # encryption overrides are rejected here (allow_encryption=False).
        # Syncoid's --recvoptions only honours -u/-o/-x (it silently drops
        # -d/-e), so the job form does not expose target naming.
        receive_unmounted_bool = receive_unmounted.strip().lower() not in {
            "false", "0", "off", "no", ""
        }
        overrides_map, excludes_list = validate_receive_options(
            receive_overrides,
            receive_excludes,
            allow_encryption=False,
        )
        receive_options = normalize_receive_options(
            unmounted=receive_unmounted_bool,
            overrides=overrides_map,
            excludes=excludes_list,
        )
        form_job["receive_options"] = receive_options

        if job_id and target_new_child:
            existing_job = storage_service.get_syncoid_job(int(job_id))
            saved_target = (existing_job or {}).get("target_dataset") or ""
            if "/" in saved_target and target_parent == saved_target:
                return _parse_job_form_error(
                    request,
                    f"The selected Target Parent Dataset '{target_parent}' is "
                    "this job's entire saved target, so saving would nest the "
                    f"destination as '{target_dataset}'. Reload the edit page "
                    "and verify the Full target before saving.",
                    form_job,
                )

        # Validate dataset names before saving. Without this check a
        # mountpoint path such as /zdata is accepted, and the job later
        # fails at run time with "cannot receive: invalid name" buried
        # in mbuffer broken pipe noise (see replication error reports).
        dataset_error = _validate_job_dataset(source_dataset, "Source dataset")
        if not dataset_error:
            dataset_error = _validate_job_dataset(target_dataset, "Target dataset")
        if dataset_error:
            return _parse_job_form_error(request, dataset_error, form_job)

        if replication_type in ("push", "pull") and not ssh_connection_id:
            return _parse_job_form_error(
                request,
                "A SSH connection is required for push and pull jobs.",
                form_job,
            )
        if replication_type == "local":
            ssh_connection_id = ""

        # Verify the referenced connection exists and is active
        if ssh_connection_id:
            connection = ssh_service.get_connection(ssh_connection_id)
            if not connection:
                return _parse_job_form_error(
                    request, "Selected SSH connection was not found.", form_job
                )

        if job_id:
            saved_id = int(job_id)
            updated = storage_service.update_syncoid_job(
                job_id=saved_id,
                name=name,
                source_dataset=source_dataset,
                target_dataset=target_dataset,
                schedule=schedule,
                enabled=enabled,
                recursive=recursive,
                no_sync_snap=no_sync_snap,
                compress=compress or "",
                source_bwlimit=source_bwlimit or "",
                target_bwlimit=target_bwlimit or "",
                skip_parent=skip_parent,
                create_bookmark=create_bookmark,
                force_delete=force_delete,
                large_blocks=large_blocks,
                raw_send=raw_send,
                additional_flags=additional_flags,
                ssh_connection_id=ssh_connection_id,
                replication_type=replication_type,
                receive_options=receive_options,
            )
            if not updated:
                return _parse_job_form_error(
                    request, "Scheduled job not found.", form_job
                )
            action = "updated"
        else:
            saved_id = storage_service.create_syncoid_job(
                name=name,
                source_dataset=source_dataset,
                target_dataset=target_dataset,
                schedule=schedule,
                enabled=enabled,
                recursive=recursive,
                no_sync_snap=no_sync_snap,
                compress=compress or None,
                source_bwlimit=source_bwlimit or None,
                target_bwlimit=target_bwlimit or None,
                skip_parent=skip_parent,
                create_bookmark=create_bookmark,
                force_delete=force_delete,
                large_blocks=large_blocks,
                raw_send=raw_send,
                additional_flags=additional_flags or None,
                ssh_connection_id=ssh_connection_id or None,
                replication_type=replication_type,
                receive_options=receive_options,
            )
            action = "created"

        storage_service.update_syncoid_job_status(
            job_id=saved_id,
            next_run=calculate_next_run(schedule) or "",
        )

        # Register with the OS scheduler
        saved_job = storage_service.get_syncoid_job(saved_id)
        job_scheduler.register_job(saved_job)

        return RedirectResponse(
            url=f"/zfs/replication/syncoid?message=Scheduled job '{name}' {action}",
            status_code=303
        )
    except Exception as e:
        return _parse_job_form_error(request, str(e), form_job)


@router.post("/syncoid/jobs/{job_id}/enable", response_class=HTMLResponse)
async def syncoid_job_enable(request: Request, job_id: int):
    """Enable a scheduled Syncoid job and register its OS schedule"""
    try:
        storage_service.update_syncoid_job(job_id=job_id, enabled=True)
        job = storage_service.get_syncoid_job(job_id)
        if job:
            storage_service.update_syncoid_job_status(
                job_id=job_id,
                next_run=calculate_next_run(job.get('schedule', '')) or "",
            )
            job_scheduler.register_job(job)
        return RedirectResponse(
            url="/zfs/replication/syncoid?message=Scheduled job enabled",
            status_code=303
        )
    except Exception as e:
        return RedirectResponse(
            url=f"/zfs/replication/syncoid?error={str(e)}",
            status_code=303
        )


@router.post("/syncoid/jobs/{job_id}/disable", response_class=HTMLResponse)
async def syncoid_job_disable(request: Request, job_id: int):
    """Disable a scheduled Syncoid job and remove its OS schedule"""
    try:
        storage_service.update_syncoid_job(job_id=job_id, enabled=False)
        job_scheduler.unregister_job(job_id)
        return RedirectResponse(
            url="/zfs/replication/syncoid?message=Scheduled job disabled",
            status_code=303
        )
    except Exception as e:
        return RedirectResponse(
            url=f"/zfs/replication/syncoid?error={str(e)}",
            status_code=303
        )


@router.post("/syncoid/jobs/{job_id}/delete", response_class=HTMLResponse)
async def syncoid_job_delete(request: Request, job_id: int):
    """Delete a scheduled Syncoid job and remove its OS schedule"""
    try:
        job_scheduler.unregister_job(job_id)
        storage_service.delete_syncoid_job(job_id)
        return RedirectResponse(
            url="/zfs/replication/syncoid?message=Scheduled job deleted",
            status_code=303
        )
    except Exception as e:
        return RedirectResponse(
            url=f"/zfs/replication/syncoid?error={str(e)}",
            status_code=303
        )


@router.post("/syncoid/jobs/{job_id}/run", response_class=HTMLResponse)
async def syncoid_job_run_now(request: Request, job_id: int):
    """Run a scheduled Syncoid job immediately in a background thread.

    Uses the same runner code path as the OS scheduler, so results
    appear in the replication history and the job's last run status.
    """
    try:
        job = storage_service.get_syncoid_job(job_id)
        if not job:
            return RedirectResponse(
                url="/zfs/replication/syncoid?error=Scheduled job not found",
                status_code=303
            )

        from services.syncoid_runner import is_job_running, run_syncoid_job

        # A run that is still active keeps the job lock, so a new run
        # would only be recorded as skipped. Tell the user and show the
        # active execution, where the run can be cancelled (issue 318).
        if is_job_running(job_id):
            running_id = _running_execution_ids().get(job_id)
            still_running = (
                f"Job '{job['name']}' is still running. Wait until it "
                "completes or cancel it before you start it again."
            )
            if running_id:
                return RedirectResponse(
                    url=(
                        f"/zfs/replication/history/{running_id}?error="
                        + quote(still_running)
                    ),
                    status_code=303
                )
            return RedirectResponse(
                url="/zfs/replication/syncoid?error=" + quote(still_running),
                status_code=303
            )

        thread = threading.Thread(
            target=run_syncoid_job,
            kwargs={"job_id": job_id, "trigger": "manual"},
            daemon=True
        )
        thread.start()

        return RedirectResponse(
            url=(
                "/zfs/replication/history?message="
                f"Job '{job['name']}' started; progress appears here"
            ),
            status_code=303
        )
    except Exception as e:
        return RedirectResponse(
            url=f"/zfs/replication/syncoid?error={str(e)}",
            status_code=303
        )


@router.post("/syncoid/jobs/validate-schedule")
async def syncoid_job_validate_schedule(data: Dict = Body(...)):
    """Validate a cron expression and preview upcoming run times."""
    expression = (data.get("schedule") or "").strip()
    is_valid, schedule_error = validate_cron_expression(expression)
    if not is_valid:
        return JSONResponse({"valid": False, "error": schedule_error})
    return JSONResponse({
        "valid": True,
        "next_runs": preview_next_runs(expression, count=5),
    })
