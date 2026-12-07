"""Map FreeBSD NVMe disk names to the controller names smartctl accepts (issue 306).

ZFS uses the disk device of an NVMe drive (``/dev/nda0``, or ``/dev/nvd0`` with
the older driver). smartctl on FreeBSD can only read NVMe data through the
controller device (``/dev/nvme0``). The unit numbers are not guaranteed to
match, so the disk is matched to its controller by serial number: the ``ident``
field of ``geom disk list`` against the serial ``smartctl -i`` reports for each
controller.
"""

import glob
import re
import subprocess

from services.utils import run_privileged_command

NVME_DISK_NAME = re.compile(r"^(?:/dev/)?((?:nda|nvd)\d+)$")
NVME_CONTROLLER_PATH = re.compile(r"^/dev/nvme\d+$")
COMMAND_TIMEOUT = 20


def is_nvme_disk(device: str) -> bool:
    """True for a whole NVMe disk name such as /dev/nda0, nda0 or /dev/nvd1."""
    return bool(NVME_DISK_NAME.match(device or ""))


def command_output(argv: list[str]) -> str:
    try:
        result = run_privileged_command(argv, check=False, timeout=COMMAND_TIMEOUT)
    except (OSError, subprocess.SubprocessError):
        return ""
    return result.stdout or ""


def field_value(output: str, label: str) -> str:
    """Return the value of the first ``label: value`` line, or an empty string."""
    for line in output.splitlines():
        name, separator, value = line.partition(":")
        if separator and name.strip().lower() == label:
            return value.strip()
    return ""


def disk_serial(device: str) -> str:
    """Serial number of an nda/nvd disk from ``geom disk list``."""
    match = NVME_DISK_NAME.match(device or "")
    if not match:
        return ""
    serial = field_value(command_output(["geom", "disk", "list", match.group(1)]), "ident")
    return "" if serial == "(null)" else serial


def controller_serials(smartctl: str) -> dict[str, str]:
    """Map the serial number of every NVMe controller to its /dev/nvmeN path."""
    serials = {}
    for controller in sorted(glob.glob("/dev/nvme[0-9]*")):
        if not NVME_CONTROLLER_PATH.match(controller):
            continue
        serial = field_value(command_output([smartctl, "-i", controller]), "serial number")
        if serial:
            serials.setdefault(serial, controller)
    return serials


def controller_for_disk(device: str, smartctl: str, serials: dict[str, str] | None = None) -> str | None:
    """Return the /dev/nvmeN controller behind an nda/nvd disk, or None when it cannot be matched.

    Pass ``serials`` from ``controller_serials()`` when resolving several disks.
    """
    serial = disk_serial(device)
    if not serial:
        return None
    if serials is None:
        serials = controller_serials(smartctl)
    return serials.get(serial)
