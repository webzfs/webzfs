import os
import platform
import subprocess
from typing import Optional, List, Tuple

from core.exceptions import ProcessError


# Cache the platform detection result
_PLATFORM_CACHE: Optional[str] = None


def get_os_type() -> str:
    """Returns 'Linux', 'FreeBSD', 'NetBSD', etc."""
    global _PLATFORM_CACHE
    if _PLATFORM_CACHE is None:
        _PLATFORM_CACHE = platform.system()
    return _PLATFORM_CACHE


def is_freebsd() -> bool:
    """Check if running on FreeBSD"""
    return get_os_type() == 'FreeBSD'


def is_netbsd() -> bool:
    """Check if running on NetBSD"""
    return get_os_type() == 'NetBSD'


def is_linux() -> bool:
    """Check if running on Linux"""
    return get_os_type() == 'Linux'


def is_bsd() -> bool:
    """Check if running on any BSD variant (FreeBSD, NetBSD, OpenBSD)"""
    return get_os_type() in ('FreeBSD', 'NetBSD', 'OpenBSD')


def needs_sudo_for_zfs() -> bool:
    """
    Check if sudo is needed for ZFS commands.
    
    On Linux, the webzfs user needs sudo to run zfs/zpool commands.
    On BSD systems (FreeBSD, NetBSD), ZFS permissions work differently
    and sudo is typically not needed when proper permissions are configured.
    
    If already running as root (uid 0), sudo is not needed.
    
    Returns:
        True if sudo should be prepended to ZFS commands, False otherwise.
    """
    if os.getuid() == 0:
        return False
    return is_linux()


def needs_sudo_for_privileged() -> bool:
    """
    Check if sudo is needed for general privileged commands.
    
    On Linux, the webzfs user needs sudo to run commands like:
    - smartctl (SMART monitoring)
    - sanoid/syncoid (snapshot/replication tools)
    - lsblk/blkid (disk utilities)
    - service/systemctl (service management)
    
    On BSD systems, these commands typically work without sudo when
    proper permissions are configured via /etc/devfs.conf or similar.
    
    If already running as root (uid 0), sudo is not needed.
    
    Returns:
        True if sudo should be prepended to privileged commands, False otherwise.
    """
    if os.getuid() == 0:
        return False
    return is_linux()


# List of commands that require sudo on Linux
PRIVILEGED_COMMANDS = {
    # ZFS commands
    'zfs', 'zpool', 'zdb',
    # SMART monitoring
    'smartctl',
    # Sanoid/Syncoid
    'sanoid', 'syncoid',
    # Service management
    'systemctl', 'service',
    # Disk utilities (some operations)
    'lsblk', 'blkid', 'blockdev',
    # Open file / lock inspection (pool export busy investigation)
    'lsof', 'lslocks', 'fstat', 'fuser',
    # Mount namespace inspection (busy pool and dataset investigation)
    'lsns', 'findmnt',
    # Crontab
    'crontab',
    # Stop the processes of a cancelled replication (issue 318). On Linux
    # these run through sudo and belong to root.
    'kill',
    # Log reading (support bundle / syslog collection). On Linux the
    # webzfs user cannot read /var/log/messages, /var/log/syslog, or the
    # kernel ring buffer without elevated privileges.
    'journalctl', 'grep', 'cat', 'tail', 'dmesg',
}



def build_privileged_command(cmd: List[str], use_sudo: Optional[bool] = None) -> List[str]:
    """
    Build a command, optionally prepending sudo based on platform and command type.
    
    Args:
        cmd: The command and arguments as a list
        use_sudo: Override automatic sudo detection. If None, uses platform detection.
                  If True, always prepend sudo. If False, never prepend sudo.
    
    Returns:
        The command list, with sudo prepended if needed.
    """
    if use_sudo is None:
        # Check if the command is in our privileged list and we're on Linux
        if cmd and len(cmd) > 0:
            base_cmd = cmd[0].split('/')[-1]  # Handle full paths
            use_sudo = needs_sudo_for_privileged() and base_cmd in PRIVILEGED_COMMANDS
        else:
            use_sudo = False
    
    if use_sudo:
        return ['sudo'] + cmd
    return cmd


def run_privileged_command(
    cmd: List[str],
    *,
    check: bool = True,
    text: bool = True,
    capture_output: bool = True,
    timeout: Optional[float] = None,
    input_data: Optional[str] = None,
    use_sudo: Optional[bool] = None,
    env: Optional[dict[str, str]] = None,
) -> subprocess.CompletedProcess:
    """
    Run a privileged command with platform-appropriate sudo handling.
    
    On Linux systems, commands in PRIVILEGED_COMMANDS are automatically prefixed with sudo.
    On BSD systems (FreeBSD, NetBSD), commands are run directly.
    
    Args:
        cmd: The command and arguments as a list
        check: If True, raise CalledProcessError on non-zero exit code
        text: If True, decode stdout/stderr as text
        capture_output: If True, capture stdout and stderr
        timeout: Optional timeout in seconds
        input_data: Optional input to send to stdin
        use_sudo: Override automatic sudo detection
        env: Optional subprocess environment, such as LC_ALL=C for native parsers
    
    Returns:
        subprocess.CompletedProcess with the command results
    """
    full_cmd = build_privileged_command(cmd, use_sudo=use_sudo)
    
    return subprocess.run(
        full_cmd,
        check=check,
        text=text,
        capture_output=capture_output,
        timeout=timeout,
        input=input_data,
        env=env,
    )


def build_zfs_command(cmd: List[str], use_sudo: Optional[bool] = None) -> List[str]:
    """
    Build a ZFS command, optionally prepending sudo based on platform.
    
    Args:
        cmd: The command and arguments as a list (e.g., ['zfs', 'list', '-H'])
        use_sudo: Override automatic sudo detection. If None, uses platform detection.
                  If True, always prepend sudo. If False, never prepend sudo.
    
    Returns:
        The command list, with sudo prepended if needed.
    """
    if use_sudo is None:
        use_sudo = needs_sudo_for_zfs()
    
    if use_sudo:
        return ['sudo'] + cmd
    return cmd


def run_command(args: list[str] | str, *, check: bool = True, text: bool = True) -> str:
    if isinstance(args, str):
        args = args.strip().split()

    try:
        completed = subprocess.run(
            args=args,
            check=check,
            text=text,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
    except Exception as exc:
        msg = f"Command {args} failed with error:\n{exc}"
        if hasattr(exc, "stdout"):
            msg += "\n{exc.stdout}"
        raise ProcessError(msg)
    return completed.stdout


def run_zfs_command(
    cmd: List[str],
    *,
    check: bool = True,
    text: bool = True,
    capture_output: bool = True,
    timeout: Optional[float] = None,
    input_data: Optional[str] = None,
    use_sudo: Optional[bool] = None,
    env: Optional[dict[str, str]] = None
) -> subprocess.CompletedProcess:
    """
    Run a ZFS/ZPOOL command with platform-appropriate sudo handling.
    
    On Linux systems, commands are automatically prefixed with sudo.
    On BSD systems (FreeBSD, NetBSD), commands are run directly.
    
    Args:
        cmd: The command and arguments as a list (e.g., ['zfs', 'list', '-H'])
        check: If True, raise CalledProcessError on non-zero exit code
        text: If True, decode stdout/stderr as text
        capture_output: If True, capture stdout and stderr
        timeout: Optional timeout in seconds
        input_data: Optional input to send to stdin
        use_sudo: Override automatic sudo detection
        env: Optional subprocess environment; callers merge with os.environ
    
    Returns:
        subprocess.CompletedProcess with the command results
    
    Raises:
        subprocess.CalledProcessError: If check=True and command fails
        subprocess.TimeoutExpired: If timeout is exceeded
    """
    full_cmd = build_zfs_command(cmd, use_sudo=use_sudo)
    
    return subprocess.run(
        full_cmd,
        check=check,
        text=text,
        capture_output=capture_output,
        timeout=timeout,
        input=input_data,
        env=env
    )

# Valid OpenZFS man page versions (major.minor)
OPENZFS_MAN_PAGE_VERSIONS = [
    "2.4", "2.3", "2.2", "2.1", "2.0", "0.8", "0.7", "0.6"
]


def _man_page_major_minor() -> Optional[str]:
    """Return the installed userland version as a ``major.minor`` string.

    Parsing is delegated to ``services.zfs_capabilities.parse_zfs_version`` so
    the version regex lives in exactly one place. The import is deferred
    because ``zfs_capabilities`` imports this module.

    Returns:
        A string such as ``"2.2"``, or None when the version is unavailable or
        does not match a published man page version.
    """
    from services.zfs_capabilities import parse_zfs_version

    version_string = get_zfs_version()
    if not version_string:
        return None

    userland, _ = parse_zfs_version(version_string)
    if userland is None:
        return None

    major_minor = f"{userland[0]}.{userland[1]}"
    if major_minor not in OPENZFS_MAN_PAGE_VERSIONS:
        return None
    return major_minor


def get_zfs_version() -> Optional[str]:
    """
    Get the installed ZFS version string by running 'zfs version'.

    Returns:
        The raw first line of 'zfs version' output, or None on failure.
    """
    try:
        result = run_zfs_command(
            ['zfs', 'version'],
            check=False,
            timeout=5
        )
        if result.returncode == 0 and result.stdout.strip():
            # First line is typically something like "zfs-2.2.6-1"
            return result.stdout.strip().split('\n')[0]
    except Exception:
        pass
    return None


def get_openzfs_man_page_url() -> Optional[str]:
    """
    Get the OpenZFS man page URL matching the installed ZFS version.

    Runs 'zfs version', extracts the major.minor version, and returns
    the corresponding URL from the OpenZFS documentation site. Returns
    None if the version cannot be determined or does not match any
    known man page version.

    Returns:
        The OpenZFS man page URL string, or None.
    """
    major_minor = _man_page_major_minor()
    if not major_minor:
        return None

    return f"https://openzfs.github.io/openzfs-docs/man/v{major_minor}/index.html"


def get_openzfs_man_page_section_url(section: int, page: str) -> Optional[str]:
    """
    Get the OpenZFS man page URL for a specific section and page.

    Builds a versioned URL like:
        https://openzfs.github.io/openzfs-docs/man/v2.2/8/zfs-send.8.html

    Args:
        section: Man page section number (e.g. 8)
        page: Man page name including section suffix (e.g. "zfs-send.8")

    Returns:
        The full URL string, or None if the ZFS version cannot be determined.
    """
    major_minor = _man_page_major_minor()
    if not major_minor:
        return None

    return f"https://openzfs.github.io/openzfs-docs/man/v{major_minor}/{section}/{page}.html"


def run_zfs_command_with_pipe(
    send_cmd: List[str],
    receive_cmd: List[str],
    use_sudo: Optional[bool] = None
) -> Tuple[subprocess.Popen, subprocess.Popen]:
    """
    Run two ZFS commands piped together (e.g., zfs send | zfs receive).
    
    Args:
        send_cmd: The sending command (e.g., ['zfs', 'send', 'pool@snap'])
        receive_cmd: The receiving command (e.g., ['zfs', 'receive', 'pool/target'])
        use_sudo: Override automatic sudo detection
    
    Returns:
        Tuple of (send_process, receive_process) Popen objects
    """
    full_send_cmd = build_zfs_command(send_cmd, use_sudo=use_sudo)
    full_receive_cmd = build_zfs_command(receive_cmd, use_sudo=use_sudo)
    
    send_process = subprocess.Popen(
        full_send_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )
    
    receive_process = subprocess.Popen(
        full_receive_cmd,
        stdin=send_process.stdout,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )
    
    # Allow send_process to receive SIGPIPE if receive_process exits
    send_process.stdout.close()
