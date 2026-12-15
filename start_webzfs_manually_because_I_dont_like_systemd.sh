#!/bin/sh
#
# The filename is just for a bit of good humor. :)
#
# Manual start script for WebZFS on a Linux host without systemd
# (GitHub issue #327).
#
# WebZFS on Linux supports systemd only. On a host with a different init
# system the installer does not create a service. This script starts the
# installed WebZFS at /opt/webzfs as the webzfs user, with the same
# command and environment as the systemd service.
#
# Usage:
#   sudo /opt/webzfs/start_webzfs_manually_because_I_dont_like_systemd.sh
#       Start WebZFS in the foreground. Press Ctrl-C to stop it.
#   sudo /opt/webzfs/start_webzfs_manually_because_I_dont_like_systemd.sh --daemon
#       Start WebZFS in the background and write its output to a log file.
#
# Scheduled tasks, the System Services page and the ZED start and stop
# buttons do not operate without systemd. This script does not change that.

INSTALL_DIR="/opt/webzfs"
WEBZFS_USER="webzfs"
GUNICORN="${INSTALL_DIR}/.venv/bin/gunicorn"
DATA_DIR="${INSTALL_DIR}/.config/webzfs"
PID_FILE="${DATA_DIR}/webzfs_manual_start.pid"
LOG_FILE="${DATA_DIR}/logs/webzfs_manual_start.log"
SERVICE_PATH="${INSTALL_DIR}/.venv/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

DAEMON_MODE=false
case "${1:-}" in
    "")
        ;;
    --daemon)
        DAEMON_MODE=true
        ;;
    *)
        echo "Usage: $0 [--daemon]"
        exit 2
        ;;
esac

if [ "$(uname -s)" != "Linux" ]; then
    echo "Error: This script is for Linux only."
    echo "On FreeBSD and NetBSD, use: service webzfs start"
    exit 1
fi

# The directory /run/systemd/system exists only when systemd is the
# running init system. On such a host the systemd service is the
# supported method.
if [ -d /run/systemd/system ]; then
    echo "This host uses systemd, so this script is not necessary."
    echo "Start WebZFS with: sudo systemctl start webzfs"
    exit 1
fi

if [ ! -x "$GUNICORN" ]; then
    echo "Error: ${GUNICORN} was not found."
    echo "Install WebZFS with install_linux.sh first."
    exit 1
fi

CURRENT_USER="$(id -un)"
if [ "$CURRENT_USER" != "root" ] && [ "$CURRENT_USER" != "$WEBZFS_USER" ]; then
    echo "Error: Run this script as root or as the ${WEBZFS_USER} user:"
    echo "  sudo $0"
    exit 1
fi

# Do not start a second copy. A PID file without a live process is stale
# and is ignored; gunicorn replaces it.
if [ -f "$PID_FILE" ]; then
    RUNNING_PID="$(cat "$PID_FILE" 2>/dev/null)"
    if [ -n "$RUNNING_PID" ] && kill -0 "$RUNNING_PID" 2>/dev/null; then
        echo "WebZFS is already in operation (PID ${RUNNING_PID})."
        echo "Stop it with: sudo kill ${RUNNING_PID}"
        exit 1
    fi
fi

# The systemd service creates /run/webzfs for the optional unix socket
# (BIND=unix:/run/webzfs/webzfs.sock in .env). Only root can create it.
if [ "$CURRENT_USER" = "root" ] && [ ! -d /run/webzfs ]; then
    install -d -o "$WEBZFS_USER" -g "$WEBZFS_USER" -m 0755 /run/webzfs
fi

START_COMMAND="cd '${INSTALL_DIR}' && mkdir -p '${DATA_DIR}/logs' && HOME='${INSTALL_DIR}' PATH='${SERVICE_PATH}' exec '${GUNICORN}' -c config/gunicorn.conf.py --pid '${PID_FILE}'"

if [ "$DAEMON_MODE" = true ]; then
    START_COMMAND="${START_COMMAND} --daemon --error-logfile '${LOG_FILE}' --access-logfile '${LOG_FILE}'"
    echo "Starting WebZFS in the background."
    echo "  Log file: ${LOG_FILE}"
    echo "  PID file: ${PID_FILE}"
    echo "  Stop it with: sudo kill \$(cat ${PID_FILE})"
else
    echo "Starting WebZFS in the foreground. Press Ctrl-C to stop it."
fi

if [ "$CURRENT_USER" = "root" ]; then
    exec su -s /bin/sh "$WEBZFS_USER" -c "$START_COMMAND"
fi
exec /bin/sh -c "$START_COMMAND"
