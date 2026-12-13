"""
ZFS Pool Management Views
Provides web interface for ZFS pool operations
"""
import re
from urllib.parse import quote, urlencode
from fastapi import APIRouter, Request, Form, Depends
from fastapi.responses import HTMLResponse, RedirectResponse, JSONResponse
from typing import Annotated
from config.templates import templates
from services.zfs_pool import ZFSPoolService, parse_error_count
from services.zfs_performance import ZFSPerformanceService
from services.zfs_dataset import ZFSDatasetService
from services.disk_utils import DiskUtilsService
from services.diagnostics import collect_pool_diagnostics
from services.pool_usage import PoolUsageService
from services.audit_logger import audit_logger
from services.utils import is_netbsd, get_os_type
from services.scan_status import errors_section_has_errors, parse_scan
from services.zfs_capabilities import caps
from services.zfs_pool_features import pool_feature_report
from services.zfs_key_options import (
    KEYFORMAT_PASSPHRASE,
    KEYFORMATS,
    KEYLOCATION_PROMPT,
    KEYLOCATION_TYPES,
    KEY_SOURCE_EXISTING,
    build_key_material,
    build_keylocation,
    create_key_file,
    describe_keylocation_for_log,
    detect_https_keylocation_support,
    key_file_path_from_location,
    normalize_key_source,
    normalize_keyformat,
    redact_key_material,
    validate_key_combination,
    validate_key_file,
)
from services.zfs_pool_create_options import (
    build_create_command,
    build_vdev_spec,
    collect_pool_properties,
    collect_root_properties,
    get_pool_property_specs,
    get_root_property_specs,
    list_compatibility_files,
)
from auth.dependencies import get_current_user


router = APIRouter(prefix="/zfs/pools", tags=["zfs-pools"], dependencies=[Depends(get_current_user)])
pool_service = ZFSPoolService()
dataset_service = ZFSDatasetService()
disk_service = DiskUtilsService()
pool_usage_service = PoolUsageService()


def _create_form_context(**overrides) -> dict:
    """Build the template context shared by GET /create/form and errors."""
    platform = get_os_type()
    context = {
        "root_property_specs": get_root_property_specs(platform),
        "pool_property_specs": get_pool_property_specs(platform),
        "compatibility_files": list_compatibility_files(platform),
        "supports_ashift": not is_netbsd(),
        "supports_draid": bool(caps.draid),
        "supports_compatibility": bool(caps.compatibility_property),
        "supports_encryption": not is_netbsd(),
        "platform": platform,
        "keyformats": KEYFORMATS,
        "keylocation_types": KEYLOCATION_TYPES,
        "https_keylocation_supported": detect_https_keylocation_support(),
        "keyformat": KEYFORMAT_PASSPHRASE,
        "keylocation": KEYLOCATION_PROMPT,
        "key_file_path": "",
        "key_url": "",
        "page_title": "Create ZFS Pool",
    }
    context.update(overrides)
    return context


KEY_FILE_BACKUP_NOTICE = (
    "Back up this key file to secure offsite storage now. Without it the "
    "encrypted data cannot be recovered."
)


def _resolve_create_options(
    form,
    encryption: str,
    keyformat: str,
    keylocation: str,
    key_file_path: str,
    key_url: str,
    key_source: str,
) -> tuple[dict, dict, dict]:
    """Collect and validate the -o/-O properties for a create request.

    Returns the pool properties, the root dataset properties and a key
    options dict (keyformat, keylocation, key_source, key_file). An existing
    key file is checked for root ownership and mode 0600 here. A key file
    WebZFS is asked to create is only written by the create route, never by
    the dry run.
    """
    pool_properties = collect_pool_properties(form)
    root_properties = collect_root_properties(form)

    ashift = str(form.get("ashift") or "").strip()
    if ashift and not is_netbsd():
        pool_properties["ashift"] = ashift

    key_options = {
        "keyformat": KEYFORMAT_PASSPHRASE,
        "keylocation": KEYLOCATION_PROMPT,
        "key_source": KEY_SOURCE_EXISTING,
        "key_file": None,
    }
    if not encryption:
        return pool_properties, root_properties, key_options

    if is_netbsd():
        raise ValueError("Encryption is not supported by NetBSD ZFS.")

    resolved_keyformat = normalize_keyformat(keyformat)
    resolved_keylocation = build_keylocation(
        keylocation, file_path=key_file_path, url=key_url
    )
    validate_key_combination(resolved_keyformat, resolved_keylocation)
    if (
        resolved_keylocation.startswith("https://")
        and not detect_https_keylocation_support()
    ):
        raise ValueError(
            "This system's ZFS cannot fetch keys over https. Use a prompt or "
            "file key location."
        )

    key_file = key_file_path_from_location(resolved_keylocation)
    source = normalize_key_source(key_source)
    if key_file and source == KEY_SOURCE_EXISTING:
        validate_key_file(key_file)

    root_properties["encryption"] = "on"
    root_properties["keyformat"] = resolved_keyformat
    root_properties["keylocation"] = resolved_keylocation
    pbkdf2iters = str(form.get("pbkdf2iters") or "").strip()
    if pbkdf2iters and resolved_keyformat == KEYFORMAT_PASSPHRASE:
        root_properties["pbkdf2iters"] = pbkdf2iters

    key_options["keyformat"] = resolved_keyformat
    key_options["keylocation"] = resolved_keylocation
    key_options["key_source"] = source
    key_options["key_file"] = key_file
    return pool_properties, root_properties, key_options


def _create_options_for_log(
    pool_properties: dict,
    root_properties: dict,
    mountpoint: str,
    altroot: str,
    force: bool,
) -> dict:
    """Return the non-secret create options for the audit log.

    The key location is reduced to its log-safe form. Passphrases and key
    material are never part of the property dicts.
    """
    root_for_log = dict(root_properties)
    if "keylocation" in root_for_log:
        root_for_log["keylocation"] = describe_keylocation_for_log(
            root_for_log["keylocation"]
        )
    pool_parts = []
    for key, value in pool_properties.items():
        pool_parts.append(f"{key}={value}")
    root_parts = []
    for key, value in root_for_log.items():
        root_parts.append(f"{key}={value}")
    return {
        "pool_properties": ",".join(pool_parts) or None,
        "root_properties": ",".join(root_parts) or None,
        "mountpoint": mountpoint or None,
        "altroot": altroot or None,
        "force": force,
    }



def _get_min_data_device_size(topology: dict, disk_size_lookup: dict) -> int:
    """
    Get the minimum leaf device size in bytes across all data vdevs.
    Used for spare size validation -- spares must be at least this large.
    
    Args:
        topology: Pool topology dict from get_pool_topology()
        disk_size_lookup: Dict mapping device name and /dev/name to size_bytes
        
    Returns:
        Minimum device size in bytes, or 0 if unable to determine
    """
    min_size = 0
    for vdev in topology.get('data_vdevs', []):
        for device in vdev.get('devices', []):
            dev_name = device.get('name', '')
            if not dev_name:
                continue
            # Try lookup by name and /dev/name
            size_bytes = disk_size_lookup.get(dev_name)
            if size_bytes is None:
                size_bytes = disk_size_lookup.get(f'/dev/{dev_name}')
            # Resolve disk-by-id or other identifiers to real /dev/ path
            if size_bytes is None:
                resolved = disk_service.resolve_device_path(dev_name)
                if resolved:
                    # Try lookup by resolved path and its basename
                    size_bytes = disk_size_lookup.get(resolved)
                    if size_bytes is None:
                        import os
                        base_name = os.path.basename(resolved)
                        size_bytes = disk_size_lookup.get(base_name)
                    # Direct query using the resolved path
                    if size_bytes is None:
                        size_bytes = disk_service.get_device_size_bytes(resolved)
            if size_bytes is not None and size_bytes > 0:
                if min_size == 0 or size_bytes < min_size:
                    min_size = size_bytes
    return min_size


def _format_bytes_human(size_bytes: int) -> str:
    """Format a byte count to a human-readable string (e.g., 931.5 GB)"""
    if size_bytes <= 0:
        return ''
    value = float(size_bytes)
    for unit in ['B', 'KB', 'MB', 'GB', 'TB', 'PB']:
        if value < 1024:
            if unit in ('B', 'KB'):
                return f"{int(value)} {unit}"
            return f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} EB"


def parse_pool_status(status_output: str) -> dict:
    """Parse zpool status output into structured data."""
    result = {
        'state': 'UNKNOWN',
        'status_message': '',
        'action_message': '',
        'scan_info': '',
        'scan_state': 'none',
        'scan_paused': False,
        'scan_in_progress': False,
        'scrub_paused': False,
        'scrub_in_progress': False,
        'error_scrub': False,
        'scan_progress': None,
        'scan_errors': False,
        'errors_line': '',
        'vdevs': [],
        'total_read_errors': 0,
        'total_write_errors': 0,
        'total_cksum_errors': 0,
    }

    # scan_in_progress / scan_paused cover any scan (a resilver included) and
    # drive the status badge and the "nothing else may start" checks.
    # scrub_in_progress / scrub_paused are true only for scrubs and drive the
    # Pause and Resume buttons, because a resilver cannot be paused.
    scan = parse_scan(status_output)
    if scan.present:
        result.update({
            'scan_info': scan.raw,
            'scan_state': scan.state,
            'scan_paused': scan.paused,
            'scan_in_progress': scan.in_progress,
            'scrub_paused': scan.scrub_paused,
            'scrub_in_progress': scan.scrub_in_progress,
            'error_scrub': scan.error_scrub,
            'scan_progress': scan.progress,
        })

    # Permanent data errors live in the separate ``errors:`` section and can
    # coexist with ``scan: ... with 0 errors``; Error Scrub must still be
    # offered in that case.
    result['scan_errors'] = scan.has_errors or errors_section_has_errors(status_output)

    lines = status_output.split('\n')
    in_config = False
    config_lines = []

    for i, line in enumerate(lines):
        stripped = line.strip()
        if stripped.startswith('state:'):
            result['state'] = stripped.split(':', 1)[1].strip()
        elif stripped.startswith('status:'):
            msg = stripped.split(':', 1)[1].strip()
            # Collect continuation lines
            j = i + 1
            while j < len(lines) and lines[j].startswith('\t') and not lines[j].strip().startswith(('action:', 'scan:', 'config:', 'errors:', 'see:', 'pool:')):
                msg += ' ' + lines[j].strip()
                j += 1
            result['status_message'] = msg
        elif stripped.startswith('action:'):
            msg = stripped.split(':', 1)[1].strip()
            j = i + 1
            while j < len(lines) and lines[j].startswith('\t') and not lines[j].strip().startswith(('scan:', 'config:', 'errors:', 'see:', 'pool:', 'status:')):
                msg += ' ' + lines[j].strip()
                j += 1
            result['action_message'] = msg
        elif stripped.startswith('scan:') or stripped.startswith('scrub:'):
            # Parsed above by the shared scan parser; the raw line and its
            # continuation counters are exposed through result['scan_*'].
            continue
        elif stripped.startswith('errors:'):
            result['errors_line'] = stripped.split(':', 1)[1].strip()
        elif stripped == '' and not in_config:
            pass
        elif 'NAME' in stripped and 'STATE' in stripped and 'READ' in stripped:
            in_config = True
            continue
        elif in_config:
            if stripped == '' or stripped.startswith('errors:'):
                in_config = False
                if stripped.startswith('errors:'):
                    result['errors_line'] = stripped.split(':', 1)[1].strip()
            else:
                config_lines.append(line)

    # Parse config lines into vdev tree
    for line in config_lines:
        # Count leading whitespace to determine depth
        stripped = line.lstrip()
        if not stripped:
            continue
        indent = len(line) - len(line.lstrip())
        parts = stripped.split()
        if len(parts) >= 2:
            name = parts[0]
            state = parts[1]
            read_err = parse_error_count(parts[2]) if len(parts) > 2 else 0
            write_err = parse_error_count(parts[3]) if len(parts) > 3 else 0
            cksum_err = parse_error_count(parts[4]) if len(parts) > 4 else 0

            # Determine type: pool root, vdev, or leaf device
            # Pool root is typically indent ~8 (1 tab), vdevs ~10 (1 tab + 2), leaves ~12+ 
            vdev_type = 'leaf'
            if indent <= 8:
                vdev_type = 'pool'
            elif indent <= 10:
                vdev_type = 'vdev'

            result['vdevs'].append({
                'name': name,
                'state': state,
                'read_errors': read_err,
                'write_errors': write_err,
                'cksum_errors': cksum_err,
                'type': vdev_type,
                'indent': indent,
            })

            result['total_read_errors'] += read_err
            result['total_write_errors'] += write_err
            result['total_cksum_errors'] += cksum_err

    return result


@router.get("/", response_class=HTMLResponse)
async def pools_index(request: Request):
    """Display all ZFS pools"""
    try:
        pools = pool_service.list_pools()
        return templates.TemplateResponse(
            request,
            name="zfs/pools/index.jinja",
            context={
                "pools": pools,
                "page_title": "ZFS Pools"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="zfs/pools/index.jinja",
            context={
                "pools": [],
                "error": str(e),
                "page_title": "ZFS Pools"
            }
        )


@router.get("/{pool_name}", response_class=HTMLResponse)
async def pool_detail(request: Request, pool_name: str):
    """Display detailed pool information"""
    # If the pool is not imported (e.g. it was exported outside of WebZFS),
    # redirect back to the pools overview instead of crashing.
    try:
        if not pool_service.pool_exists(pool_name):
            return RedirectResponse(
                url=f"/zfs/pools?error=Pool '{pool_name}' is not imported and cannot be displayed.",
                status_code=303
            )
    except Exception:
        pass
    try:
        pool_status = pool_service.get_pool_status(pool_name)


        # Parse structured data from status output
        parsed = parse_pool_status(pool_status.get('status_output', ''))

        # Get root dataset properties (reservation, available space, compression, etc.)
        reservation_value = 'none'
        mountpoint_value = ''
        mountpoint_source = ''
        dataset_props = {}
        try:
            dataset_props = dataset_service.get_properties(pool_name)
            if 'reservation' in dataset_props:
                reservation_value = dataset_props['reservation'].get('value', 'none')
            if 'mountpoint' in dataset_props:
                mountpoint_value = dataset_props['mountpoint'].get('value', '')
                mountpoint_source = dataset_props['mountpoint'].get('source', '')
        except Exception:
            pass

        # Compute user-facing used, available, total, and capacity from ZFS
        # dataset layer. ZFS 'used' and 'available' account for metadata
        # overhead, reservations, etc. total = used + avail gives a
        # consistent set of numbers that match the capacity bar.
        zfs_used = None
        zfs_avail = None
        zfs_total = None
        zfs_cap = None
        if dataset_props.get('used', {}).get('value'):
            zfs_used = dataset_props['used']['value']
        if dataset_props.get('available', {}).get('value'):
            zfs_avail = dataset_props['available']['value']
        if zfs_used and zfs_avail:
            try:
                def _parse_zfs_size(s: str) -> int:
                    s = s.strip()
                    multipliers = {
                        'B': 1, 'K': 1024, 'M': 1024**2, 'G': 1024**3,
                        'T': 1024**4, 'P': 1024**5, 'E': 1024**6,
                    }
                    if not s:
                        return 0
                    suffix = s[-1].upper()
                    if suffix in multipliers:
                        return int(float(s[:-1]) * multipliers[suffix])
                    return int(s)

                used_bytes = _parse_zfs_size(zfs_used)
                avail_bytes = _parse_zfs_size(zfs_avail)
                total_bytes = used_bytes + avail_bytes
                # Format total back to human-readable
                units = ['B', 'K', 'M', 'G', 'T', 'P', 'E']
                val = float(total_bytes)
                for unit in units:
                    if abs(val) < 1024:
                        if val >= 100:
                            zfs_total = f"{int(val)}{unit}"
                        elif val >= 10:
                            zfs_total = f"{val:.1f}{unit}"
                        else:
                            zfs_total = f"{val:.2f}{unit}"
                        break
                    val /= 1024
                else:
                    zfs_total = f"{val:.2f}E"
                if total_bytes > 0:
                    zfs_cap = f"{round((used_bytes / total_bytes) * 100)}%"
            except (ValueError, TypeError):
                pass

        # Get checkpoint info if supported
        checkpoint_info = None
        checkpoint_supported = pool_service.checkpoint_supported()
        if checkpoint_supported:
            try:
                checkpoint_info = pool_service.get_checkpoint_info(pool_name)
            except Exception:
                checkpoint_info = None

        return templates.TemplateResponse(
            request,
            name="zfs/pools/detail.jinja",
            context={
                "pool": pool_status,
                "parsed": parsed,
                "reservation_value": reservation_value,
                "mountpoint_value": mountpoint_value,
                "mountpoint_source": mountpoint_source,
                "dataset_props": dataset_props,
                "zfs_used": zfs_used,
                "zfs_avail": zfs_avail,
                "zfs_total": zfs_total,
                "zfs_cap": zfs_cap,
                "checkpoint_info": checkpoint_info,
                "checkpoint_supported": checkpoint_supported,
                "feature_report": pool_feature_report(pool_name),
                "page_title": f"Pool: {pool_name}"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="partials/error.jinja",
            context={
                "error": str(e),
                "back_url": "/zfs/pools"
            }
        )


@router.get("/{pool_name}/space-tree", response_class=JSONResponse)
async def pool_space_tree(request: Request, pool_name: str):
    """
    Return a nested dataset space-usage tree for the visualizer.

    The tree is capped at four levels (pool plus three child levels) to
    match what the front-end visualization is willing to render.
    """
    try:
        tree = dataset_service.get_space_tree(pool_name, max_depth=4)
        return JSONResponse(content={"success": True, "tree": tree})
    except Exception as e:
        return JSONResponse(
            content={"success": False, "error": str(e)},
            status_code=500
        )


@router.get("/{pool_name}/history", response_class=HTMLResponse)
async def pool_history(request: Request, pool_name: str):
    """Display pool command history"""
    try:
        if not pool_service.pool_exists(pool_name):
            return RedirectResponse(
                url=f"/zfs/pools?error=Pool '{pool_name}' is not imported and cannot be displayed.",
                status_code=303
            )
    except Exception:
        pass
    try:
        history = pool_service.get_pool_history(pool_name, internal=False, limit=1000)

        
        return templates.TemplateResponse(
            request,
            name="zfs/pools/history.jinja",
            context={
                "pool_name": pool_name,
                "history": history,
                "page_title": f"Pool History: {pool_name}"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="partials/error.jinja",
            context={
                "error": str(e),
                "back_url": f"/zfs/pools/{pool_name}"
            }
        )


@router.get("/{pool_name}/history/download")
async def download_pool_history(pool_name: str):
    """Download pool history as text file"""
    try:
        from fastapi.responses import PlainTextResponse
        from datetime import datetime
        
        history = pool_service.get_pool_history(pool_name, internal=False, limit=5000)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        # Format output
        output_lines = []
        output_lines.append("=" * 80)
        output_lines.append(f"ZFS Pool History: {pool_name}")
        output_lines.append(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        output_lines.append("=" * 80)
        output_lines.append("")
        
        if history:
            for entry in history:
                output_lines.append(entry.get('entry', ''))
            
            output_lines.append("")
            output_lines.append(f"Total entries: {len(history)}")
        else:
            output_lines.append("No history entries found")
        
        output_lines.append("")
        output_lines.append("=" * 80)
        
        content = "\n".join(output_lines)
        
        return PlainTextResponse(
            content=content,
            headers={
                "Content-Disposition": f'attachment; filename="pool_{pool_name}_history_{timestamp}.txt"'
            }
        )
    except Exception as e:
        from fastapi.responses import PlainTextResponse
        return PlainTextResponse(
            content=f"Error generating history file: {str(e)}",
            status_code=500
        )


@router.post("/{pool_name}/scrub", response_class=HTMLResponse)
async def scrub_pool(request: Request, pool_name: str, current_user: str = Depends(get_current_user)):
    """Start pool scrub"""
    try:
        pool_service.scrub_pool(pool_name)
        audit_logger.log_pool_scrub(user=current_user, pool_name=pool_name, action="start")
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?message=Scrub started successfully",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_scrub(user=current_user, pool_name=pool_name, action="start", success=False, error=str(e))
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?error={str(e)}",
            status_code=303
        )


@router.post("/{pool_name}/scrub/stop", response_class=HTMLResponse)
async def stop_scrub(request: Request, pool_name: str, current_user: str = Depends(get_current_user)):
    """Stop pool scrub"""
    try:
        pool_service.stop_scrub(pool_name)
        audit_logger.log_pool_scrub(user=current_user, pool_name=pool_name, action="stop")
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?message=Scrub stopped successfully",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_scrub(user=current_user, pool_name=pool_name, action="stop", success=False, error=str(e))
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?error={str(e)}",
            status_code=303
        )


@router.post("/{pool_name}/scrub/pause", response_class=HTMLResponse)
async def pause_scrub(request: Request, pool_name: str, current_user: str = Depends(get_current_user)):
    """Pause a running pool scrub (zpool scrub -p)."""
    try:
        pool_service.pause_scrub(pool_name)
        audit_logger.log_pool_scrub(user=current_user, pool_name=pool_name, action="pause")
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?{urlencode({'message': f'Scrub paused on {pool_name}'})}",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_scrub(user=current_user, pool_name=pool_name, action="pause", success=False, error=str(e))
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?{urlencode({'error': str(e)})}",
            status_code=303
        )


@router.post("/{pool_name}/scrub/resume", response_class=HTMLResponse)
async def resume_scrub(request: Request, pool_name: str, current_user: str = Depends(get_current_user)):
    """Resume a paused pool scrub by issuing zpool scrub again."""
    try:
        pool_service.resume_scrub(pool_name)
        audit_logger.log_pool_scrub(user=current_user, pool_name=pool_name, action="resume")
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?{urlencode({'message': f'Scrub resumed on {pool_name}'})}",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_scrub(user=current_user, pool_name=pool_name, action="resume", success=False, error=str(e))
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?{urlencode({'error': str(e)})}",
            status_code=303
        )


@router.post("/{pool_name}/scrub/error", response_class=HTMLResponse)
async def error_scrub(request: Request, pool_name: str, current_user: str = Depends(get_current_user)):
    """Start an error scrub (zpool scrub -e, OpenZFS 2.2+)."""
    try:
        pool_service.error_scrub(pool_name)
        audit_logger.log_pool_scrub(user=current_user, pool_name=pool_name, action="error")
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?{urlencode({'message': f'Error scrub started on {pool_name}'})}",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_scrub(user=current_user, pool_name=pool_name, action="error", success=False, error=str(e))
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?{urlencode({'error': str(e)})}",
            status_code=303
        )


@router.post("/{pool_name}/scrub/time-range", response_class=HTMLResponse)
async def time_range_scrub(
    request: Request,
    pool_name: str,
    start_date: Annotated[str, Form()],
    end_date: Annotated[str, Form()],
    current_user: str = Depends(get_current_user),
):
    """Start a scrub limited to a YYYY-MM-DD HH:MM date range (OpenZFS 2.4+)."""
    # Only validated dates reach the audit log. The log is plain key=value
    # text, so raw form input could otherwise inject fake log lines.
    try:
        bounds = pool_service.scrub_time_range(pool_name, start_date, end_date)
        audit_logger.log_zfs_operation(
            user=current_user,
            operation="scrub_time_range",
            pool=pool_name,
            start=bounds['start'],
            end=bounds['end'],
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?{urlencode({'message': f'Time-range scrub started on {pool_name}'})}",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_scrub(user=current_user, pool_name=pool_name, action="time_range", success=False, error=str(e))
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?{urlencode({'error': str(e)})}",
            status_code=303
        )


@router.post("/{pool_name}/clear", response_class=HTMLResponse)
async def clear_pool_errors(
    request: Request,
    pool_name: str,
    device: Annotated[str, Form()] = "",
    current_user: str = Depends(get_current_user)
):
    """Clear device error counters for a pool, or for one device"""
    # An empty device clears all errors in the pool; a supplied one is
    # validated by the service before zpool is invoked.
    clear_device = device.strip() or None
    try:
        pool_service.clear_errors(pool_name, clear_device)
        audit_logger.log_pool_clear(
            user=current_user, pool_name=pool_name, device=clear_device
        )
        if clear_device:
            msg = f"Errors cleared for device {clear_device}"
        else:
            msg = "Pool errors cleared"
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?message={quote(msg)}",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_clear(
            user=current_user, pool_name=pool_name, device=clear_device,
            success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?error={quote(str(e))}",
            status_code=303
        )


@router.get("/create/form", response_class=HTMLResponse)
async def create_pool_form(request: Request):
    """Display pool creation form"""
    try:
        # Get available disks
        available_disks = disk_service.get_available_disks()
        
        # Separate disks by type and status
        hdds = [d for d in available_disks if d['type'] == 'HDD']
        ssds = [d for d in available_disks if d['type'] == 'SSD']
        
        return templates.TemplateResponse(
            request,
            name="zfs/pools/create.jinja",
            context=_create_form_context(
                available_disks=available_disks,
                hdds=hdds,
                ssds=ssds,
            )
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="zfs/pools/create.jinja",
            context=_create_form_context(
                available_disks=[],
                hdds=[],
                ssds=[],
                error=f"Error loading disks: {str(e)}",
            )
        )


@router.get("/create/check-disk-usage", response_class=JSONResponse)
async def check_disk_usage(request: Request):
    """Check disk usage status for pool creation"""
    try:
        disk_status = disk_service.check_disk_usage_status()
        return JSONResponse(content={
            "success": True,
            "disk_status": disk_status
        })
    except Exception as e:
        return JSONResponse(
            content={
                "success": False,
                "error": str(e)
            },
            status_code=500
        )


@router.post("/create/preview", response_class=JSONResponse)
async def preview_pool_create(
    request: Request,
    pool_name: Annotated[str, Form()] = "",
    vdev_type: Annotated[str, Form()] = "single",
    devices: Annotated[str, Form()] = "",
    spare_devices: Annotated[str, Form()] = "",
    cache_devices: Annotated[str, Form()] = "",
    log_devices: Annotated[str, Form()] = "",
    log_layout: Annotated[str, Form()] = "mirror",
    metadata_devices: Annotated[str, Form()] = "",
    dedup_devices: Annotated[str, Form()] = "",
    draid_layout: Annotated[str, Form()] = "",
    force: Annotated[bool, Form()] = False,
    mountpoint: Annotated[str, Form()] = "",
    altroot: Annotated[str, Form()] = "",
    encryption: Annotated[str, Form()] = "",
    keyformat: Annotated[str, Form()] = KEYFORMAT_PASSPHRASE,
    keylocation: Annotated[str, Form()] = KEYLOCATION_PROMPT,
    key_file_path: Annotated[str, Form()] = "",
    key_url: Annotated[str, Form()] = "",
    key_source: Annotated[str, Form()] = KEY_SOURCE_EXISTING,
    current_user: str = Depends(get_current_user),
):
    """Run 'zpool create -n' and return the command plus its output.

    Nothing is created: the dry run only validates the topology, properties
    and device state so the user can review them before confirming.
    """
    try:
        form = await request.form()
        vdevs = build_vdev_spec(
            vdev_type,
            devices,
            spare_devices=spare_devices,
            cache_devices=cache_devices,
            log_devices=log_devices,
            log_layout=log_layout,
            metadata_devices=metadata_devices,
            dedup_devices=dedup_devices,
            draid_layout=draid_layout,
        )
        pool_properties, root_properties, _key_options = _resolve_create_options(
            form, encryption, keyformat, keylocation, key_file_path, key_url,
            key_source,
        )
        preview = pool_service.preview_create_pool(
            pool_name,
            vdevs,
            properties=pool_properties,
            force=force,
            root_properties=root_properties,
            mountpoint=mountpoint,
            altroot=altroot,
        )
        return JSONResponse(
            content={
                "success": preview["success"],
                "command": preview["command"],
                "output": preview["stdout"],
                "error": preview["stderr"],
                "vdevs": vdevs,
            }
        )
    except Exception as e:
        return JSONResponse(
            status_code=400,
            content={"success": False, "error": str(e)},
        )


@router.post("/create", response_class=HTMLResponse)
async def create_pool(
    request: Request,
    pool_name: Annotated[str, Form()],
    vdev_type: Annotated[str, Form()],
    devices: Annotated[str, Form()],
    spare_devices: Annotated[str, Form()] = "",
    cache_devices: Annotated[str, Form()] = "",
    log_devices: Annotated[str, Form()] = "",
    log_layout: Annotated[str, Form()] = "mirror",
    metadata_devices: Annotated[str, Form()] = "",
    dedup_devices: Annotated[str, Form()] = "",
    draid_layout: Annotated[str, Form()] = "",
    force: Annotated[bool, Form()] = False,
    ashift: Annotated[str, Form()] = "",
    mountpoint: Annotated[str, Form()] = "",
    altroot: Annotated[str, Form()] = "",
    encryption: Annotated[str, Form()] = "",
    passphrase: Annotated[str, Form()] = "",
    passphrase_confirm: Annotated[str, Form()] = "",
    keyformat: Annotated[str, Form()] = KEYFORMAT_PASSPHRASE,
    keylocation: Annotated[str, Form()] = KEYLOCATION_PROMPT,
    key_file_path: Annotated[str, Form()] = "",
    key_url: Annotated[str, Form()] = "",
    key_source: Annotated[str, Form()] = KEY_SOURCE_EXISTING,
    key_string: Annotated[str, Form()] = "",
    current_user: str = Depends(get_current_user)
):
    """Create a new pool"""
    vdevs: list[str] = []
    log_details: dict = {}
    created_key_file = None
    try:
        form = await request.form()

        vdevs = build_vdev_spec(
            vdev_type,
            devices,
            spare_devices=spare_devices,
            cache_devices=cache_devices,
            log_devices=log_devices,
            log_layout=log_layout,
            metadata_devices=metadata_devices,
            dedup_devices=dedup_devices,
            draid_layout=draid_layout,
        )

        pool_properties, root_properties, key_options = _resolve_create_options(
            form, encryption, keyformat, keylocation, key_file_path, key_url,
            key_source,
        )
        log_details = _create_options_for_log(
            pool_properties, root_properties, mountpoint, altroot, force
        )
        resolved_keylocation = key_options["keylocation"]

        if encryption and resolved_keylocation == KEYLOCATION_PROMPT:
            if not passphrase:
                raise ValueError(
                    "A passphrase is required when encrypting the root dataset "
                    "with keylocation=prompt."
                )
            dataset_service.validate_passphrase(passphrase)
            if passphrase != passphrase_confirm:
                raise ValueError("Passphrases do not match")

        # Validate the complete command (pool name, every -o/-O value, -m,
        # -R and each device) before anything is written. The builder has no
        # side effects; the service builds the same argv again to run it.
        build_create_command(
            pool_name,
            vdevs,
            pool_properties=pool_properties,
            root_properties=root_properties,
            mountpoint=mountpoint,
            altroot=altroot,
            force=force,
        )

        # A key file WebZFS was asked to create is written only after every
        # other input has been validated, and never overwrites a file.
        new_key_file = key_options["key_file"]
        if encryption and new_key_file and key_options["key_source"] != KEY_SOURCE_EXISTING:
            material = build_key_material(
                key_options["keyformat"], key_options["key_source"], key_string
            )
            pool_service.validate_pool_name(pool_name)
            try:
                create_key_file(new_key_file, material)
            except Exception as key_error:
                audit_logger.log_dataset_key_operation(
                    user=current_user, operation="create_key_file",
                    dataset_name=pool_name, success=False,
                    error=redact_key_material(str(key_error), [key_string]),
                    key_file=new_key_file, keyformat=key_options["keyformat"],
                    key_source=key_options["key_source"],
                )
                raise
            created_key_file = new_key_file
            audit_logger.log_dataset_key_operation(
                user=current_user, operation="create_key_file",
                dataset_name=pool_name, key_file=new_key_file,
                keyformat=key_options["keyformat"],
                key_source=key_options["key_source"],
            )

        pool_service.create_pool(
            pool_name,
            vdevs,
            properties=pool_properties if pool_properties else None,
            force=force,
            root_properties=root_properties if root_properties else None,
            mountpoint=mountpoint,
            altroot=altroot,
            passphrase=(
                passphrase
                if encryption and resolved_keylocation == KEYLOCATION_PROMPT
                else None
            ),
        )
        
        # Log successful pool creation
        audit_logger.log_pool_create(
            user=current_user, pool_name=pool_name, vdevs=vdevs, **log_details
        )

        message = f"Pool {pool_name} created successfully."
        if created_key_file:
            message += (
                f" The key file {created_key_file} was created. "
                + KEY_FILE_BACKUP_NOTICE
            )
        return RedirectResponse(
            url=f"/zfs/pools?message={quote(message)}",
            status_code=303
        )
    except Exception as e:
        error = redact_key_material(str(e), [passphrase, key_string])
        if created_key_file:
            error += (
                f" The key file {created_key_file} was created before this "
                "error and has not been removed."
            )
        # Log failed pool creation
        audit_logger.log_pool_create(
            user=current_user, pool_name=pool_name, vdevs=vdevs,
            success=False, error=error, **log_details
        )

        try:
            available_disks = disk_service.get_available_disks()
            hdds = [d for d in available_disks if d['type'] == 'HDD']
            ssds = [d for d in available_disks if d['type'] == 'SSD']
        except Exception:
            available_disks, hdds, ssds = [], [], []

        return templates.TemplateResponse(
            request,
            name="zfs/pools/create.jinja",
            context=_create_form_context(
                error=error,
                pool_name=pool_name,
                vdev_type=vdev_type,
                devices=devices,
                ashift=ashift,
                available_disks=available_disks,
                hdds=hdds,
                ssds=ssds,
            )
        )


@router.get("/{pool_name}/export/confirm", response_class=HTMLResponse)
async def export_pool_confirm(request: Request, pool_name: str):
    """Display export confirmation page"""
    # pool_name comes straight from the URL path; refuse anything that is not
    # a valid ZFS pool name before it reaches the template.
    try:
        pool_service.validate_pool_name(pool_name)
    except ValueError:
        return RedirectResponse(
            url="/zfs/pools?" + urlencode({"error": "Invalid pool name."}),
            status_code=303
        )
    return templates.TemplateResponse(
        request,
        name="zfs/pools/export_confirm.jinja",
        context={
            "pool_name": pool_name,
            "page_title": f"Export Pool: {pool_name}"
        }
    )


@router.post("/{pool_name}/export", response_class=HTMLResponse)
async def export_pool(
    request: Request,
    pool_name: str,
    force: Annotated[bool, Form()] = False,
    current_user: str = Depends(get_current_user)
):
    """Export a pool"""
    try:
        pool_service.export_pool(pool_name, force=force)
        audit_logger.log_pool_export(user=current_user, pool_name=pool_name, force=force)
        return RedirectResponse(
            url="/zfs/pools?message=Pool exported successfully",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_export(user=current_user, pool_name=pool_name, force=force, success=False, error=str(e))
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?error={str(e)}",
            status_code=303
        )


@router.get("/{pool_name}/export/investigate", response_class=HTMLResponse)
def investigate_pool_usage(request: Request, pool_name: str):
    """
    Investigate why a pool cannot be exported.

    On Linux this reads the mount table of every mount namespace and reports
    containers, sandboxes, open files, locks and other holders. On other
    platforms it scans the pool's mountpoints for open files and locks. The
    results are rendered as an HTML fragment for the investigation modal.

    This is a plain def on purpose: the scan runs blocking commands, so it
    must run in the threadpool and not on the event loop.
    """
    try:
        pool_service.validate_pool_name(pool_name)
        findings = pool_usage_service.investigate(pool_name)
        template_name = "zfs/pools/export_investigate_partial.jinja"
        if 'groups' in findings:
            template_name = "zfs/usage_investigate_partial.jinja"
        return templates.TemplateResponse(
            request,
            name=template_name,
            context={
                "pool_name": pool_name,
                "findings": findings,
            },
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="zfs/pools/export_investigate_partial.jinja",
            context={
                "pool_name": pool_name,
                "findings": None,
                "error": str(e),
            },
        )


def valid_pool_name_or_none(value):
    """Return value if it is a valid pool name, otherwise None."""
    if not value:
        return None
    try:
        pool_service.validate_pool_name(value)
    except ValueError:
        return None
    return value


@router.get("/import/list", response_class=HTMLResponse)
async def import_pools_list(request: Request):
    """Display list of importable pools"""
    # failed_pool arrives in the query string after a failed import; it is
    # used in a form action and page text, so only a valid pool name is kept.
    failed_pool = valid_pool_name_or_none(request.query_params.get("failed_pool"))
    try:
        importable_pools = pool_service.get_importable_pools()
        return templates.TemplateResponse(
            request,
            name="zfs/pools/import.jinja",
            context={
                "importable_pools": importable_pools,
                "failed_pool": failed_pool,
                "page_title": "Import ZFS Pools"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="zfs/pools/import.jinja",
            context={
                "importable_pools": [],
                "failed_pool": failed_pool,
                "error": str(e),
                "page_title": "Import ZFS Pools"
            }
        )


@router.post("/import/{pool_name}", response_class=HTMLResponse)
async def import_pool(
    request: Request,
    pool_name: str,
    force: Annotated[bool, Form()] = False,
    readonly: Annotated[bool, Form()] = False,
    current_user: str = Depends(get_current_user)
):
    """Import a pool"""
    try:
        pool_service.import_pool(pool_name, force=force, readonly=readonly)
        audit_logger.log_pool_import(
            user=current_user, pool_name=pool_name, force=force, readonly=readonly
        )
        if readonly:
            message = f"Pool {pool_name} imported read-only successfully"
        else:
            message = f"Pool {pool_name} imported successfully"
        return RedirectResponse(
            url=f"/zfs/pools?message={message}",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_import(
            user=current_user, pool_name=pool_name, force=force,
            readonly=readonly, success=False, error=str(e)
        )
        # Carry the full failure reason back to the import page, along with
        # which pool failed and whether force / read-only was already
        # attempted, so the page can show the reason and offer a force import
        # only when it will not silently drop the read-only option.
        error_params = urlencode({
            "error": str(e),
            "failed_pool": pool_name,
            "force_attempted": "true" if force else "false",
            "readonly_attempted": "true" if readonly else "false",
        })
        return RedirectResponse(
            url=f"/zfs/pools/import/list?{error_params}",
            status_code=303
        )


@router.get("/{pool_name}/properties", response_class=HTMLResponse)
async def pool_properties(request: Request, pool_name: str):
    """Display pool properties"""
    try:
        if not pool_service.pool_exists(pool_name):
            return RedirectResponse(
                url=f"/zfs/pools?error=Pool '{pool_name}' is not imported and cannot be displayed.",
                status_code=303
            )
    except Exception:
        pass
    try:
        pool_status = pool_service.get_pool_status(pool_name)
        properties = pool_status.get('properties', {})

        
        return templates.TemplateResponse(
            request,
            name="zfs/pools/properties.jinja",
            context={
                "pool_name": pool_name,
                "properties": properties,
                "supports_ashift": not is_netbsd(),
                "page_title": f"Pool Properties: {pool_name}"
            }
        )
    except Exception as e:
        return templates.TemplateResponse(
            request,
            name="partials/error.jinja",
            context={
                "error": str(e),
                "back_url": f"/zfs/pools/{pool_name}"
            }
        )


@router.post("/{pool_name}/properties", response_class=HTMLResponse)
async def set_pool_property(
    request: Request,
    pool_name: str,
    property_name: Annotated[str, Form()],
    property_value: Annotated[str, Form()],
    current_user: str = Depends(get_current_user)
):
    """Set a pool property"""
    try:
        pool_service.set_pool_property(pool_name, property_name, property_value)
        audit_logger.log_pool_property_change(
            user=current_user, pool_name=pool_name, 
            property_name=property_name, property_value=property_value
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/properties?message=Property updated successfully",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_property_change(
            user=current_user, pool_name=pool_name,
            property_name=property_name, property_value=property_value,
            success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/properties?error={str(e)}",
            status_code=303
        )


@router.get("/{pool_name}/properties/download")
async def download_pool_properties(pool_name: str):
    """Download pool properties as text file"""
    try:
        from fastapi.responses import PlainTextResponse
        from datetime import datetime
        
        pool_status = pool_service.get_pool_status(pool_name)
        properties = pool_status.get('properties', {})
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        # Format output
        output_lines = []
        output_lines.append("=" * 80)
        output_lines.append(f"ZFS Pool Properties: {pool_name}")
        output_lines.append(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        output_lines.append("=" * 80)
        output_lines.append("")
        
        if properties:
            # Header
            output_lines.append(f"{'Property':<30} {'Value':<30} {'Source':<20}")
            output_lines.append("-" * 80)
            
            # Property rows (sorted alphabetically)
            for prop_name in sorted(properties.keys()):
                prop_data = properties[prop_name]
                value = str(prop_data.get('value', '-'))
                source = str(prop_data.get('source', '-'))
                output_lines.append(f"{prop_name:<30} {value:<30} {source:<20}")
            
            output_lines.append("")
            output_lines.append(f"Total properties: {len(properties)}")
        else:
            output_lines.append("No properties available")
        
        output_lines.append("")
        output_lines.append("=" * 80)
        
        content = "\n".join(output_lines)
        
        return PlainTextResponse(
            content=content,
            headers={
                "Content-Disposition": f'attachment; filename="pool_{pool_name}_properties_{timestamp}.txt"'
            }
        )
    except Exception as e:
        from fastapi.responses import PlainTextResponse
        return PlainTextResponse(
            content=f"Error generating properties file: {str(e)}",
            status_code=500
        )


@router.post("/{pool_name}/checkpoint", response_class=HTMLResponse)
async def create_checkpoint(
    request: Request,
    pool_name: str,
    current_user: str = Depends(get_current_user)
):
    """Create a checkpoint for the pool"""
    try:
        pool_service.create_checkpoint(pool_name)
        audit_logger.log_pool_checkpoint_create(user=current_user, pool_name=pool_name)
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?message=Checkpoint created successfully",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_checkpoint_create(
            user=current_user, pool_name=pool_name, success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?error={str(e)}",
            status_code=303
        )


@router.post("/{pool_name}/checkpoint/discard", response_class=HTMLResponse)
async def discard_checkpoint(
    request: Request,
    pool_name: str,
    current_user: str = Depends(get_current_user)
):
    """Discard the checkpoint for the pool"""
    try:
        pool_service.discard_checkpoint(pool_name)
        audit_logger.log_pool_checkpoint_discard(user=current_user, pool_name=pool_name)
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?message=Checkpoint discarded successfully",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_checkpoint_discard(
            user=current_user, pool_name=pool_name, success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?error={str(e)}",
            status_code=303
        )

# ==================== Diagnostics Routes ====================


@router.get("/{pool_name}/diagnostics/download")
async def download_pool_diagnostics(pool_name: str):
    """Download a zip file of diagnostic information for a faulted/suspended pool."""
    from fastapi.responses import StreamingResponse
    from datetime import datetime
    import io

    try:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        zip_bytes = collect_pool_diagnostics(pool_name)
        filename = f"{pool_name}_diagnostics_{timestamp}.zip"

        return StreamingResponse(
            io.BytesIO(zip_bytes),
            media_type="application/octet-stream",
            headers={
                "Content-Disposition": f'attachment; filename="{filename}"',
                "Content-Type": "application/octet-stream",
                "Content-Length": str(len(zip_bytes)),
            }
        )
    except Exception as e:
        from fastapi.responses import PlainTextResponse
        return PlainTextResponse(
            content=f"Error collecting diagnostics: {str(e)}",
            status_code=500
        )

# ==================== VDev Management Routes ====================


@router.get("/{pool_name}/vdevs", response_class=HTMLResponse)
async def vdev_management(request: Request, pool_name: str):
    """Display vdev management page shell (data loaded async via JS)"""
    try:
        if not pool_service.pool_exists(pool_name):
            return RedirectResponse(
                url=f"/zfs/pools?error=Pool '{pool_name}' is not imported and cannot be displayed.",
                status_code=303
            )
    except Exception:
        pass
    return templates.TemplateResponse(
        request,
        name="zfs/pools/vdevs.jinja",
        context={
            "pool_name": pool_name,
            "page_title": f"VDev Management: {pool_name}"
        }
    )


@router.get("/{pool_name}/vdevs/data", response_class=JSONResponse)
async def vdev_management_data(request: Request, pool_name: str):
    """Return topology and disk data as JSON for async page loading"""
    try:
        topology = pool_service.get_pool_topology(pool_name)
        available_disks = disk_service.get_available_disks()

        # Build disk size lookup for min-size calculation
        disk_size_lookup = {}
        all_disks = []
        for disk in available_disks:
            size_bytes = disk.get('size_bytes', 0)
            disk_size_lookup[disk.get('name', '')] = size_bytes
            disk_size_lookup[disk.get('device_path', '')] = size_bytes
            all_disks.append({
                'name': disk.get('name', ''),
                'device_path': disk.get('device_path', ''),

                'size': disk.get('size', ''),
                'size_bytes': size_bytes,
                'model': disk.get('model', 'Unknown'),
                'type': disk.get('type', 'HDD'),
                'in_use': disk.get('in_use', False),
                'is_system_disk': disk.get('is_system_disk', False),
                'system_usage': disk.get('system_usage', ''),
            })

        # Compute minimum data device size for spare validation
        min_data_device_size = _get_min_data_device_size(topology, disk_size_lookup)


        # Build list of devices currently in the pool topology and a parallel
        # map of pool-device name -> size in bytes (resolving by-id paths and
        # falling back to a direct device size query). The frontend uses this
        # map to filter "Available Disks" lists for attach and replace so a
        # disk smaller than the existing device cannot be selected.
        import os
        pool_devices = []
        pool_device_sizes = {}
        for section in ['data_vdevs', 'log_vdevs', 'cache_vdevs',
                        'spare_vdevs', 'special_vdevs', 'dedup_vdevs']:
            for vdev in topology.get(section, []):
                for dev in vdev.get('devices', []):
                    dev_name = dev.get('name', '')
                    if not dev_name:
                        continue
                    pool_devices.append(dev_name)
                    size_bytes = disk_size_lookup.get(dev_name)
                    if size_bytes is None:
                        size_bytes = disk_size_lookup.get(f'/dev/{dev_name}')
                    if size_bytes is None:
                        resolved = disk_service.resolve_device_path(dev_name)
                        if resolved:
                            size_bytes = disk_size_lookup.get(resolved)
                            if size_bytes is None:
                                size_bytes = disk_size_lookup.get(
                                    os.path.basename(resolved)
                                )
                            if size_bytes is None:
                                size_bytes = disk_service.get_device_size_bytes(resolved)
                    if size_bytes is not None and size_bytes > 0:
                        pool_device_sizes[dev_name] = size_bytes

        # Determine the data vdev layout types so the frontend can disable
        # operations that don't apply (e.g. replace on a single-disk pool).
        data_vdev_types = []
        for vdev in topology.get('data_vdevs', []):
            data_vdev_types.append((vdev.get('type') or '').lower())
        # A pool is "single-disk" only if it has exactly one data vdev with
        # one device and no redundancy (single, stripe, or empty type).
        is_single_disk_pool = False
        data_vdevs = topology.get('data_vdevs', [])
        if len(data_vdevs) == 1:
            only_vdev = data_vdevs[0]
            only_type = (only_vdev.get('type') or '').lower()
            device_count = len(only_vdev.get('devices', []))
            if device_count == 1 and only_type in ('', 'single', 'stripe'):
                is_single_disk_pool = True


        # Convert topology to serializable dict
        topology_dict = {
            'pool_name': topology.get('pool_name', pool_name),
            'state': topology.get('state', 'UNKNOWN'),
            'scan_info': topology.get('scan_info', ''),
            'data_vdevs': topology.get('data_vdevs', []),
            'log_vdevs': topology.get('log_vdevs', []),
            'cache_vdevs': topology.get('cache_vdevs', []),
            'spare_vdevs': topology.get('spare_vdevs', []),
            'special_vdevs': topology.get('special_vdevs', []),
            'dedup_vdevs': topology.get('dedup_vdevs', []),
        }

        # Slow I/O counts per leaf vdev (`zpool status -s`, M11). The column is
        # only rendered by the frontend when the command exposes it.
        slow_io_result = {'available': False, 'slow_io': {}}
        try:
            slow_io_result = ZFSPerformanceService().get_slow_io_counts(pool_name)
        except Exception:
            slow_io_result = {'available': False, 'slow_io': {}}

        return JSONResponse(content={
            "success": True,
            "topology": topology_dict,
            "all_disks": all_disks,
            "pool_devices": pool_devices,
            "pool_device_sizes": pool_device_sizes,
            "min_data_device_size": min_data_device_size,
            "is_single_disk_pool": is_single_disk_pool,
            "data_vdev_types": data_vdev_types,
            "slow_io": slow_io_result.get('slow_io', {}),
            "slow_io_available": bool(slow_io_result.get('available')),
        })


    except Exception as e:
        return JSONResponse(
            content={"success": False, "error": str(e)},
            status_code=500
        )


@router.post("/{pool_name}/vdevs/acknowledge", response_class=JSONResponse)
async def acknowledge_vdev_warning(
    request: Request,
    pool_name: str,
    current_user: str = Depends(get_current_user)
):
    """Log that the user acknowledged the VDev management data loss warning"""
    audit_logger.log_vdev_warning_acknowledge(user=current_user, pool_name=pool_name)
    return JSONResponse(content={"success": True})


@router.get("/{pool_name}/vdevs/check-disk-usage", response_class=JSONResponse)
async def vdev_check_disk_usage(request: Request, pool_name: str):
    """Check disk usage status for vdev management page"""
    try:
        disk_status = disk_service.check_disk_usage_status()
        return JSONResponse(content={
            "success": True,
            "disk_status": disk_status
        })
    except Exception as e:
        return JSONResponse(
            content={"success": False, "error": str(e)},
            status_code=500
        )


@router.post("/{pool_name}/vdevs/add", response_class=HTMLResponse)
async def add_vdev(
    request: Request,
    pool_name: str,
    vdev_type: Annotated[str, Form()],
    devices: Annotated[str, Form()],
    vdev_layout: Annotated[str, Form()] = "stripe",
    force: Annotated[bool, Form()] = False,
    current_user: str = Depends(get_current_user)
):
    """Add an auxiliary vdev to the pool"""
    try:
        vdevs = []
        device_list = [d.strip() for d in devices.split(',') if d.strip()]
        if not device_list:
            raise ValueError("No devices specified")

        # Spare size validation: spares must be >= smallest data device
        if vdev_type == "spare":
            topology = pool_service.get_pool_topology(pool_name)
            available_disks = disk_service.get_available_disks()
            disk_size_lookup = {}
            for d in available_disks:
                disk_size_lookup[d['name']] = d.get('size_bytes', 0)
                disk_size_lookup[d['device_path']] = d.get('size_bytes', 0)
            min_data_size = _get_min_data_device_size(topology, disk_size_lookup)
            if min_data_size > 0:
                for dev in device_list:
                    dev_path = dev if dev.startswith('/') else f'/dev/{dev}'
                    dev_size = disk_size_lookup.get(dev) or disk_size_lookup.get(dev_path)
                    if dev_size is None:
                        dev_size = disk_service.get_device_size_bytes(dev_path)
                    if dev_size is not None and dev_size < min_data_size:
                        raise ValueError(
                            f"Spare device {dev} ({_format_bytes_human(dev_size)}) is smaller than "
                            f"the smallest data device ({_format_bytes_human(min_data_size)}). "
                            f"Spares must be the same size or larger than existing data devices."
                        )

        # Always add the vdev type keyword first
        vdevs.append(vdev_type)

        # Add mirror keyword only for types that support it: log and special
        # Spares are individual disks, cache cannot be mirrored,
        # dedup vdevs are individual disks (ZFS manages allocation)
        if vdev_layout == "mirror" and vdev_type in ("log", "special"):
            if len(device_list) < 2:
                raise ValueError("Mirror layout requires at least 2 devices")
            vdevs.append("mirror")

        vdevs.extend(device_list)

        pool_service.add_vdev(pool_name, vdevs, force=force)
        audit_logger.log_pool_vdev_add(
            user=current_user, pool_name=pool_name,
            vdevs=','.join(vdevs)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?message=VDev added successfully",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_vdev_add(
            user=current_user, pool_name=pool_name,
            vdevs=devices, success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?error={str(e)}",
            status_code=303
        )


@router.post("/{pool_name}/vdevs/attach", response_class=HTMLResponse)
async def attach_device(
    request: Request,
    pool_name: str,
    existing_device: Annotated[str, Form()],
    new_device: Annotated[str, Form()],
    force: Annotated[bool, Form()] = False,
    current_user: str = Depends(get_current_user)
):
    """Attach a device to create or extend a mirror"""
    try:
        existing_clean = existing_device.strip()
        new_clean = new_device.strip()

        # Size validation: new device must be the same size or larger than the existing device.
        # ZFS will refuse to attach a smaller device, but check up front so the user gets a clear message.
        existing_path = existing_clean if existing_clean.startswith('/') else f'/dev/{existing_clean}'
        new_path = new_clean if new_clean.startswith('/') else f'/dev/{new_clean}'
        existing_size = disk_service.get_device_size_bytes(existing_path)
        new_size = disk_service.get_device_size_bytes(new_path)
        # Fall back to resolving non-standard identifiers (e.g. /dev/disk/by-id/...)
        if existing_size is None:
            resolved = disk_service.resolve_device_path(existing_clean)
            if resolved:
                existing_size = disk_service.get_device_size_bytes(resolved)
        if new_size is None:
            resolved = disk_service.resolve_device_path(new_clean)
            if resolved:
                new_size = disk_service.get_device_size_bytes(resolved)
        if (existing_size is not None and new_size is not None
                and existing_size > 0 and new_size > 0
                and new_size < existing_size):
            raise ValueError(
                f"New device {new_clean} ({_format_bytes_human(new_size)}) is smaller than the "
                f"existing device {existing_clean} ({_format_bytes_human(existing_size)}). "
                f"The attached disk must be the same size or larger."
            )

        pool_service.attach_device(
            pool_name, existing_clean,
            new_clean, force=force
        )

        audit_logger.log_pool_vdev_attach(
            user=current_user, pool_name=pool_name,
            existing_device=existing_device.strip(),
            new_device=new_device.strip()
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?message=Device attached successfully. Resilvering will begin.",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_vdev_attach(
            user=current_user, pool_name=pool_name,
            existing_device=existing_device.strip(),
            new_device=new_device.strip(),
            success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?error={str(e)}",
            status_code=303
        )


@router.post("/{pool_name}/vdevs/detach", response_class=HTMLResponse)
async def detach_device(
    request: Request,
    pool_name: str,
    device: Annotated[str, Form()],
    current_user: str = Depends(get_current_user)
):
    """Detach a device from a mirror"""
    try:
        pool_service.detach_device(pool_name, device.strip())
        audit_logger.log_pool_vdev_detach(
            user=current_user, pool_name=pool_name,
            device=device.strip()
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?message=Device detached successfully",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_vdev_detach(
            user=current_user, pool_name=pool_name,
            device=device.strip(),
            success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?error={str(e)}",
            status_code=303
        )


@router.post("/{pool_name}/vdevs/replace", response_class=HTMLResponse)
async def replace_device(
    request: Request,
    pool_name: str,
    old_device: Annotated[str, Form()],
    new_device: Annotated[str, Form()],
    force: Annotated[bool, Form()] = False,
    current_user: str = Depends(get_current_user)
):
    """Replace a device in the pool"""
    try:
        old_clean = old_device.strip()
        new_clean = new_device.strip()

        # Block replace entirely on single-disk pools. There is no
        # redundancy to read from while replacing, so the operation does
        # not make sense in this context.
        topology = pool_service.get_pool_topology(pool_name)
        data_vdevs = topology.get('data_vdevs', [])
        if len(data_vdevs) == 1:
            only_vdev = data_vdevs[0]
            only_type = (only_vdev.get('type') or '').lower()
            if (len(only_vdev.get('devices', [])) == 1
                    and only_type in ('', 'single', 'stripe')):
                raise ValueError(
                    "Replace is not available for single-disk pools because the "
                    "pool has no redundancy. Attach a mirror device first or "
                    "create a new pool with redundancy."
                )

        # Size validation: new device must be the same size or larger than the
        # device being replaced. ZFS will refuse a smaller device.
        old_path = old_clean if old_clean.startswith('/') else f'/dev/{old_clean}'
        new_path = new_clean if new_clean.startswith('/') else f'/dev/{new_clean}'
        old_size = disk_service.get_device_size_bytes(old_path)
        new_size = disk_service.get_device_size_bytes(new_path)
        if old_size is None:
            resolved = disk_service.resolve_device_path(old_clean)
            if resolved:
                old_size = disk_service.get_device_size_bytes(resolved)
        if new_size is None:
            resolved = disk_service.resolve_device_path(new_clean)
            if resolved:
                new_size = disk_service.get_device_size_bytes(resolved)
        if (old_size is not None and new_size is not None
                and old_size > 0 and new_size > 0
                and new_size < old_size):
            raise ValueError(
                f"Replacement device {new_clean} ({_format_bytes_human(new_size)}) is smaller "
                f"than the device being replaced {old_clean} ({_format_bytes_human(old_size)}). "
                f"The replacement disk must be the same size or larger."
            )

        pool_service.replace_device(
            pool_name, old_clean,
            new_clean, force=force
        )

        audit_logger.log_pool_vdev_replace(
            user=current_user, pool_name=pool_name,
            old_device=old_device.strip(),
            new_device=new_device.strip()
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?message=Device replacement started. Monitor resilvering progress on this page.",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_vdev_replace(
            user=current_user, pool_name=pool_name,
            old_device=old_device.strip(),
            new_device=new_device.strip(),
            success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?error={str(e)}",
            status_code=303
        )


@router.post("/{pool_name}/vdevs/remove", response_class=HTMLResponse)
async def remove_vdev(
    request: Request,
    pool_name: str,
    device: Annotated[str, Form()],
    current_user: str = Depends(get_current_user)
):
    """Remove a vdev from the pool"""
    try:
        pool_service.remove_vdev(pool_name, device.strip())
        audit_logger.log_pool_vdev_remove(
            user=current_user, pool_name=pool_name,
            device=device.strip()
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?message=VDev removal initiated",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_vdev_remove(
            user=current_user, pool_name=pool_name,
            device=device.strip(),
            success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?error={str(e)}",
            status_code=303
        )


@router.post("/{pool_name}/vdevs/online", response_class=HTMLResponse)
async def online_device(
    request: Request,
    pool_name: str,
    device: Annotated[str, Form()],
    expand: Annotated[bool, Form()] = False,
    current_user: str = Depends(get_current_user)
):
    """Bring a device online"""
    try:
        pool_service.online_device(pool_name, device.strip(), expand=expand)
        audit_logger.log_pool_device_online(
            user=current_user, pool_name=pool_name,
            device=device.strip(), expand=expand
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?message=Device brought online successfully",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_device_online(
            user=current_user, pool_name=pool_name,
            device=device.strip(), expand=expand,
            success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?error={str(e)}",
            status_code=303
        )


@router.post("/{pool_name}/vdevs/offline", response_class=HTMLResponse)
async def offline_device(
    request: Request,
    pool_name: str,
    device: Annotated[str, Form()],
    temporary: Annotated[bool, Form()] = False,
    current_user: str = Depends(get_current_user)
):
    """Take a device offline"""
    try:
        pool_service.offline_device(
            pool_name, device.strip(), temporary=temporary
        )
        audit_logger.log_pool_device_offline(
            user=current_user, pool_name=pool_name,
            device=device.strip(), temporary=temporary
        )
        msg = "Device taken offline"
        if temporary:
            msg += " (temporary, will auto-online on reboot)"
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?message={msg}",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_device_offline(
            user=current_user, pool_name=pool_name,
            device=device.strip(), temporary=temporary,
            success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?error={str(e)}",
            status_code=303
        )


@router.post("/{pool_name}/vdevs/clear", response_class=HTMLResponse)
async def clear_device_errors(
    request: Request,
    pool_name: str,
    device: Annotated[str, Form()],
    current_user: str = Depends(get_current_user)
):
    """Clear error counters for a single device"""
    clear_device = device.strip()
    try:
        pool_service.clear_errors(pool_name, clear_device)
        audit_logger.log_pool_clear(
            user=current_user, pool_name=pool_name, device=clear_device
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?message={quote('Errors cleared for device ' + clear_device)}",
            status_code=303
        )
    except Exception as e:
        audit_logger.log_pool_clear(
            user=current_user, pool_name=pool_name, device=clear_device,
            success=False, error=str(e)
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}/vdevs?error={quote(str(e))}",
            status_code=303
        )


@router.post("/{pool_name}/reservation", response_class=HTMLResponse)
async def set_pool_reservation(
    request: Request,
    pool_name: str,
    reservation_size: Annotated[str, Form()],
    current_user: str = Depends(get_current_user)
):
    """Set or remove pool reservation (zfs dataset property on root dataset)"""
    try:
        value = reservation_size.strip() if reservation_size.strip() else 'none'
        dataset_service.set_property(pool_name, 'reservation', value)
        audit_logger.log_zfs_operation(
            user=current_user,
            operation="set_reservation",
            pool=pool_name,
            value=value
        )
        msg = f"Reservation set to {value}" if value != 'none' else "Reservation removed"
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?message={msg}",
            status_code=303
        )
    except Exception as e:
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?error={str(e)}",
            status_code=303
        )


@router.post("/{pool_name}/mountpoint", response_class=HTMLResponse)
async def set_pool_mountpoint(
    request: Request,
    pool_name: str,
    mountpoint: Annotated[str, Form()],
    current_user: str = Depends(get_current_user)
):
    """
    Set the mountpoint on the pool's root dataset.

    Setting the mountpoint on the root dataset will cause all child datasets
    that inherit the mountpoint property to be remounted at the new path. Any
    child dataset that has its own explicitly-set mountpoint will retain its
    current mountpoint.
    """
    try:
        value = mountpoint.strip()
        if not value:
            raise ValueError("Mountpoint cannot be empty")

        # Allow special values 'none' and 'legacy'; otherwise the value must
        # look like an absolute path.
        if value not in ("none", "legacy") and not value.startswith("/"):
            raise ValueError(
                "Mountpoint must be an absolute path (start with /), "
                "or one of the special values 'none' or 'legacy'"
            )

        dataset_service.set_property(pool_name, "mountpoint", value)
        audit_logger.log_zfs_operation(
            user=current_user,
            operation="set_pool_mountpoint",
            pool=pool_name,
            value=value,
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?message=Mountpoint set to {value}. "
                f"Child datasets that inherit the mountpoint property have been "
                f"remounted under the new path.",
            status_code=303,
        )
    except Exception as e:
        audit_logger.log_zfs_operation(
            user=current_user,
            operation="set_pool_mountpoint",
            pool=pool_name,
            value=mountpoint,
            success=False,
            error=str(e),
        )
        return RedirectResponse(
            url=f"/zfs/pools/{pool_name}?error={str(e)}",
            status_code=303,
        )
