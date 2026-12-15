#!/bin/bash

# WebZFS Update Script for Linux
# This script updates an existing WebZFS installation at /opt/webzfs
# For initial installation, use install_linux.sh instead
#
# The updater compares the Python version inside the existing venv against
# the WebZFS minimum Python version (MINIMUM_PYTHON_VERSION). If the venv
# Python is older than the minimum, the venv is rebuilt with a newer system
# interpreter and all dependencies are reinstalled. Venvs already on a newer
# Python (for example 3.13 or 3.14 on rolling distributions) are left alone.
# This mechanism keeps installations current as the minimum Python version
# moves forward over the years (3.11 to 3.12 today, later 3.12 to 3.13).

set -e

INSTALL_DIR="/opt/webzfs"
VENV_DIR="${INSTALL_DIR}/.venv"
LOG_FILE="${INSTALL_DIR}/update_log.txt"
WEBZFS_USER="webzfs"

# WebZFS minimum Python version. Bump when the project moves to a newer
# Python. On Linux, native packages compile from source, so any interpreter
# at or above this version is acceptable.
MINIMUM_PYTHON_MAJOR=3
MINIMUM_PYTHON_MINOR=12
MINIMUM_PYTHON_VERSION="${MINIMUM_PYTHON_MAJOR}.${MINIMUM_PYTHON_MINOR}"

# Determine the source directory (where this script is located)
SOURCE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "========================================"
echo "WebZFS Update Script for Linux"
echo "========================================"
echo

# Function to check if command exists
command_exists() {
    command -v "$1" >/dev/null 2>&1
}

# Function to find a Python interpreter meeting the minimum version.
# Prefer the newest available interpreter.
find_python() {
    for py in python3.14 python3.13 python3.12 python3; do
        if command_exists "$py"; then
            py_minor=$("$py" -c 'import sys; print(sys.version_info[1])' 2>/dev/null || echo 0)
            py_major=$("$py" -c 'import sys; print(sys.version_info[0])' 2>/dev/null || echo 0)
            if [ "$py_major" -gt "$MINIMUM_PYTHON_MAJOR" ] || { [ "$py_major" -eq "$MINIMUM_PYTHON_MAJOR" ] && [ "$py_minor" -ge "$MINIMUM_PYTHON_MINOR" ]; }; then
                echo "$py"
                return 0
            fi
        fi
    done
    return 1
}

# Check if running as root
if [ "$EUID" -ne 0 ]; then 
    echo -e "${RED}Error: This script must be run as root${NC}"
    echo "Please run: sudo $0"
    exit 1
fi

# Verify installation exists
if [ ! -d "$INSTALL_DIR" ]; then
    echo -e "${RED}Error: WebZFS installation not found at $INSTALL_DIR${NC}"
    echo "Please run install_linux.sh for initial installation"
    exit 1
fi

# Verify virtual environment exists
if [ ! -d "$VENV_DIR" ]; then
    echo -e "${RED}Error: Virtual environment not found at $VENV_DIR${NC}"
    echo "Please run install_linux.sh for initial installation"
    exit 1
fi

# Verify essential files exist in source directory
ESSENTIAL_FILES=".env.example requirements.txt package.json"
for file in $ESSENTIAL_FILES; do
    if [ ! -f "${SOURCE_DIR}/${file}" ]; then
        echo -e "${RED}Error: Essential file '${file}' not found in ${SOURCE_DIR}${NC}"
        echo "Please run this script from the WebZFS source directory containing all application files."
        exit 1
    fi
done

# Verify webzfs user exists
if ! id "$WEBZFS_USER" &>/dev/null; then
    echo -e "${RED}Error: User '$WEBZFS_USER' does not exist${NC}"
    echo "Please run install_linux.sh for initial installation"
    exit 1
fi

# Check the existing complete sudoers configuration before stopping WebZFS or
# copying files. An unrelated sudoers.d entry can fail the later validation;
# it must be repaired by the administrator, not changed by this updater.
echo "Checking existing sudoers configuration..."
if ! command_exists visudo || ! visudo -c; then
    echo -e "${RED}Error: Existing sudoers configuration failed validation.${NC}"
    echo "No WebZFS files or services have been changed."
    echo "Review the visudo output above, fix the reported file (including"
    echo "ownership and mode 0440 where required), then run visudo -c and retry."
    exit 1
fi

# Node.js and npm are not required to update WebZFS (GitHub issue #277).
# The built stylesheet (static/css/styles.css) and the vendored JavaScript
# (static/vendor/) are committed to the repository. Verify the stylesheet
# is present before stopping the service or touching any files.
if [ ! -s "${SOURCE_DIR}/static/css/styles.css" ]; then
    echo -e "${RED}Error: static/css/styles.css is missing from the source tree${NC}"
    echo "Download a complete copy of WebZFS and try again. Developers can"
    echo "rebuild the file with: npm install && npm run build:css"
    exit 1
fi

echo -e "${GREEN}✓${NC} Prebuilt static assets found"

# Check the venv Python version against the WebZFS minimum Python version.
# If the venv interpreter is older than the minimum, the venv must be
# rebuilt because native extension modules are tied to the Python ABI.
REBUILD_VENV=false
NEW_PYTHON_PATH=""
VENV_PYTHON_VERSION=""
VENV_PYTHON_MAJOR=0
VENV_PYTHON_MINOR=0
if [ -x "${VENV_DIR}/bin/python3" ]; then
    VENV_PYTHON_VERSION=$("${VENV_DIR}/bin/python3" -c 'import sys; print(".".join(map(str, sys.version_info[:2])))' 2>/dev/null || true)
    VENV_PYTHON_MAJOR=$(echo "$VENV_PYTHON_VERSION" | cut -d. -f1)
    VENV_PYTHON_MINOR=$(echo "$VENV_PYTHON_VERSION" | cut -d. -f2)
fi
VENV_PYTHON_MAJOR=${VENV_PYTHON_MAJOR:-0}
VENV_PYTHON_MINOR=${VENV_PYTHON_MINOR:-0}

if [ "$VENV_PYTHON_MAJOR" -lt "$MINIMUM_PYTHON_MAJOR" ] || { [ "$VENV_PYTHON_MAJOR" -eq "$MINIMUM_PYTHON_MAJOR" ] && [ "$VENV_PYTHON_MINOR" -lt "$MINIMUM_PYTHON_MINOR" ]; }; then
    echo
    echo -e "${YELLOW}Python version upgrade required:${NC}"
    echo "  The existing virtual environment uses Python ${VENV_PYTHON_VERSION:-unknown}."
    echo "  WebZFS now requires Python ${MINIMUM_PYTHON_VERSION} or newer."

    NEW_PYTHON_CMD=$(find_python) || true
    if [ -z "$NEW_PYTHON_CMD" ]; then
        echo -e "${RED}Error: No Python ${MINIMUM_PYTHON_VERSION}+ interpreter found on this system${NC}"
        echo "Please install Python ${MINIMUM_PYTHON_VERSION} or newer with your package manager"
        echo "(for example: apt install python${MINIMUM_PYTHON_VERSION} python${MINIMUM_PYTHON_VERSION}-venv)"
        echo "and run this update script again."
        exit 1
    fi

    NEW_PYTHON_PATH=$(command -v "$NEW_PYTHON_CMD")
    NEW_PYTHON_VERSION=$("$NEW_PYTHON_CMD" -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')
    echo "  Upgrading the virtual environment from Python ${VENV_PYTHON_VERSION:-unknown} to ${NEW_PYTHON_VERSION}."
    echo "  All Python dependencies will be reinstalled for the new version."
    REBUILD_VENV=true
else
    echo -e "${GREEN}✓${NC} Virtual environment Python ${VENV_PYTHON_VERSION} meets the minimum (${MINIMUM_PYTHON_VERSION})"
fi

# Check that the virtual environment has pip (GitHub issue #324). A venv
# creation that failed leaves a .venv directory without pip, and the
# dependency update cannot run in it. Rebuild such a virtual environment.
# The -B option prevents bytecode files owned by root in the venv.
if [ "$REBUILD_VENV" = false ] && ! "${VENV_DIR}/bin/python3" -B -m pip --version >/dev/null 2>&1; then
    echo
    echo -e "${YELLOW}Virtual environment repair required:${NC}"
    echo "  The existing virtual environment has no pip."

    NEW_PYTHON_CMD=$(find_python) || true
    if [ -z "$NEW_PYTHON_CMD" ]; then
        echo -e "${RED}Error: No Python ${MINIMUM_PYTHON_VERSION}+ interpreter found on this system${NC}"
        echo "Please install Python ${MINIMUM_PYTHON_VERSION} or newer with your package manager"
        echo "and run this update script again."
        exit 1
    fi

    NEW_PYTHON_PATH=$(command -v "$NEW_PYTHON_CMD")
    NEW_PYTHON_VERSION=$("$NEW_PYTHON_CMD" -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')
    echo "  Rebuilding the virtual environment with Python ${NEW_PYTHON_VERSION}."
    echo "  All Python dependencies will be reinstalled."
    REBUILD_VENV=true
fi

# Before a rebuild, check that the new Python can create a virtual
# environment with pip. The venv module gets pip from the ensurepip module.
# Debian, Ubuntu and their derivatives supply these modules in a separate
# package. The updater does not install packages. It stops here, before the
# service is stopped and before any file is changed.
if [ "$REBUILD_VENV" = true ] && ! "$NEW_PYTHON_PATH" -c "import venv, ensurepip" >/dev/null 2>&1; then
    echo -e "${RED}Error: Python $NEW_PYTHON_VERSION cannot create a virtual environment with pip${NC}"
    echo "The Python modules 'venv' and 'ensurepip' are necessary and were not found."
    echo "Install the package for your distribution, then rerun this update script:"
    echo
    echo "  Debian/Ubuntu/Proxmox: sudo apt install python${NEW_PYTHON_VERSION}-venv"
    echo
    echo "For other distributions, see the 'Prerequisites' section of README.md."
    echo "No WebZFS files or services have been changed."
    exit 1
fi

echo

# Check for systemd (GitHub issue #327). See install_linux.sh for the
# reason for the two conditions. Without systemd this updater cannot
# stop or start WebZFS, so the administrator must stop it first.
SYSTEMD_AVAILABLE=true
if ! command_exists systemctl || [ ! -d /run/systemd/system ]; then
    SYSTEMD_AVAILABLE=false
    echo -e "${YELLOW}WARNING: systemd is not the init system on this host.${NC}"
    echo "WebZFS on Linux supports systemd only. This updater cannot stop or"
    echo "start WebZFS on this host, and scheduled tasks are not registered."
    echo "Stop WebZFS before you continue. If you started it with the manual"
    echo "start script, the command is:"
    echo "  sudo kill \$(cat $INSTALL_DIR/.config/webzfs/webzfs_manual_start.pid)"
    echo
    printf "Is WebZFS stopped? (press y to continue): "
    read -r STOPPED_CONFIRMED || STOPPED_CONFIRMED=""
    if [ "$STOPPED_CONFIRMED" != "y" ] && [ "$STOPPED_CONFIRMED" != "Y" ]; then
        echo
        echo -e "${RED}Update stopped.${NC} No changes were made."
        exit 1
    fi
    echo
fi

# Check if service is running
SERVICE_WAS_RUNNING=false
if [ "$SYSTEMD_AVAILABLE" = true ] && systemctl is-active --quiet webzfs 2>/dev/null; then
    SERVICE_WAS_RUNNING=true
    echo "Stopping WebZFS service..."
    systemctl stop webzfs
    echo -e "${GREEN}✓${NC} Service stopped"
fi

echo

# Copy application files to installation directory (preserving config)
echo "Updating application files from $SOURCE_DIR to $INSTALL_DIR..."

# config/gunicorn.conf.py is application code, not user configuration. All
# bind settings (BIND_IP, PORT, BIND, SOCKET_UMASK, WORKERS) live in .env and
# are loaded by the current gunicorn.conf.py. Older installs that skipped this
# file kept a copy that never reads .env and always binds to 127.0.0.1.
# Back up the installed copy when it differs, then let it be replaced.
GUNICORN_CONF="${INSTALL_DIR}/config/gunicorn.conf.py"
if [ -f "$GUNICORN_CONF" ] && ! cmp -s "$GUNICORN_CONF" "${SOURCE_DIR}/config/gunicorn.conf.py"; then
    cp -p "$GUNICORN_CONF" "${GUNICORN_CONF}.bak"
    echo -e "${YELLOW}!${NC} Replacing config/gunicorn.conf.py; previous copy saved as config/gunicorn.conf.py.bak"
    echo -e "${YELLOW}!${NC} Set bind options (BIND_IP, PORT, BIND) in ${INSTALL_DIR}/.env"
fi

rsync -a --exclude='.venv' --exclude='node_modules' --exclude='.git' --exclude='*.log' \
    --exclude='__pycache__' --exclude='*.pyc' --exclude='.env' --exclude='.config' \
    --exclude='/install*.sh' --exclude='/update*.sh' \
    --exclude='/integrations/cockpit/install.sh' \
    "${SOURCE_DIR}/" "$INSTALL_DIR/"

# Remove root-level install/update entry points left by older installations.
for script_path in "${INSTALL_DIR}"/install*.sh "${INSTALL_DIR}"/update*.sh; do
    if [ -f "${script_path}" ]; then
        unlink "${script_path}"
    fi
done
for script_path in "${INSTALL_DIR}/integrations/cockpit/install.sh" \
    "${INSTALL_DIR}/templates/install_omnios.sh"; do
    if [ -f "${script_path}" ]; then
        unlink "${script_path}"
    fi
done

# Set ownership
chown -R "$WEBZFS_USER:$WEBZFS_USER" "$INSTALL_DIR"

echo -e "${GREEN}✓${NC} Application files updated"
echo

# Pre-create JSON data files that newer versions introduced.
#
# FileStorageService and SMARTMonitoringService create these on first
# import if missing, but several Gunicorn workers import at the same
# moment during a restart and can race each other writing the same new
# file. Creating them here, before the service is restarted, means the
# workers only ever read files that already exist. This mirrors the same
# block in install_linux.sh and is why an update must touch data files
# at all.
DATA_DIR="${INSTALL_DIR}/.config/webzfs"
mkdir -p "${DATA_DIR}/progress"
mkdir -p "${DATA_DIR}/logs"

if [ ! -f "${DATA_DIR}/replication_history.json" ]; then
    echo '{"executions": [], "next_id": 1}' > "${DATA_DIR}/replication_history.json"
fi
if [ ! -f "${DATA_DIR}/notification_log.json" ]; then
    echo '{"notifications": []}' > "${DATA_DIR}/notification_log.json"
fi
if [ ! -f "${DATA_DIR}/syncoid_jobs.json" ]; then
    echo '{"jobs": [], "next_id": 1}' > "${DATA_DIR}/syncoid_jobs.json"
fi
if [ ! -f "${DATA_DIR}/scrub_schedules.json" ]; then
    echo '{"schedules": [], "next_id": 1}' > "${DATA_DIR}/scrub_schedules.json"
fi
if [ ! -f "${DATA_DIR}/smart_test_history.json" ]; then
    echo '{"history": []}' > "${DATA_DIR}/smart_test_history.json"
fi
if [ ! -f "${DATA_DIR}/smart_scheduled_tests.json" ]; then
    echo '{}' > "${DATA_DIR}/smart_scheduled_tests.json"
fi
if [ ! -f "${DATA_DIR}/health_reports.json" ]; then
    echo '{"reports": []}' > "${DATA_DIR}/health_reports.json"
fi
if [ ! -f "${DATA_DIR}/health_schedules.json" ]; then
    echo '{"schedules": [], "next_id": 1}' > "${DATA_DIR}/health_schedules.json"
fi

chown -R "$WEBZFS_USER:$WEBZFS_USER" "$DATA_DIR"
install -d -o "$WEBZFS_USER" -g "$WEBZFS_USER" -m 0755 \
    "${DATA_DIR}/generated/systemd"

# Remove stale root-owned task locks from older runner versions.
rm -f /tmp/webzfs-task-*.lock
echo -e "${GREEN}✓${NC} Data files verified"
echo

# Keep the live policy unchanged unless the replacement parses successfully.
SUDOERS_FILE="/etc/sudoers.d/webzfs"
SUDOERS_SRC="${SOURCE_DIR}/sudoers.d/webzfs.linux"
echo "Refreshing sudo permissions..."
if [ ! -f "$SUDOERS_SRC" ] || ! command_exists visudo || \
   ! visudo -c -f "$SUDOERS_SRC"; then
    echo "Invalid or missing WebZFS sudoers policy; update stopped."
    exit 1
fi
SUDOERS_BACKUP="$(mktemp)"
if [ -f "$SUDOERS_FILE" ]; then
    cp -p "$SUDOERS_FILE" "$SUDOERS_BACKUP"
else
    unlink "$SUDOERS_BACKUP"
fi
SUDOERS_STAGED="${SUDOERS_FILE}.staged"
install -o root -g root -m 0440 "$SUDOERS_SRC" "$SUDOERS_STAGED"
mv -f "$SUDOERS_STAGED" "$SUDOERS_FILE"
if ! visudo -c || ! sudo -n -l >/dev/null 2>&1; then
    echo "Sudoers validation failed; restoring the previous policy."
    if [ -f "$SUDOERS_BACKUP" ]; then
        install -o root -g root -m 0440 "$SUDOERS_BACKUP" "$SUDOERS_STAGED"
        mv -f "$SUDOERS_STAGED" "$SUDOERS_FILE"
        unlink "$SUDOERS_BACKUP"
    else
        unlink "$SUDOERS_FILE"
    fi
    exit 1
fi
if [ -f "$SUDOERS_BACKUP" ]; then
    unlink "$SUDOERS_BACKUP"
fi
echo -e "${GREEN}✓${NC} Sudo permissions refreshed"
echo


# Retire only complete, recognizable WebZFS-generated unit pairs.
# Do not touch administrator units with a similar name or new-style links.
migrate_legacy_units() {
    local service_file timer_file name unit_dir
    local count=0 unresolved=0
    local -a legacy_names=()
    unit_dir="/etc/systemd/system"
    for timer_file in "${unit_dir}"/webzfs-task-*.timer \
                      "${unit_dir}"/webzfs-syncoid-job-*.timer; do
        [ -f "$timer_file" ] || continue
        [ -L "$timer_file" ] && continue
        name="${timer_file##*/}"
        name="${name%.timer}"
        service_file="${unit_dir}/${name}.service"
        if [ ! -f "$service_file" ] || [ -L "$service_file" ] || \
           ! grep -Fq 'Description=WebZFS ' "$service_file" || \
           ! grep -Fq 'Description=Timer for WebZFS ' "$timer_file" || \
           ! grep -Fq 'WantedBy=timers.target' "$timer_file"; then
            echo "Leaving unrecognized scheduler unit $name in place."
            unresolved=$((unresolved + 1))
            continue
        fi
        if [[ "$name" == webzfs-task-* ]]; then
            if ! grep -Fq ' -m services.task_runner --task-type ' "$service_file"; then
                echo "Leaving unrecognized scheduler unit $name in place."
                unresolved=$((unresolved + 1))
                continue
            fi
        elif ! grep -Fq ' -m services.syncoid_runner --job-id ' "$service_file"; then
            echo "Leaving unrecognized scheduler unit $name in place."
            unresolved=$((unresolved + 1))
            continue
        fi
        legacy_names+=("$name")
    done
    if [ "$unresolved" -gt 0 ]; then
        echo "$unresolved unrecognized scheduler unit(s) require manual review."
        return 1
    fi
    for name in "${legacy_names[@]}"; do
        service_file="${unit_dir}/${name}.service"
        timer_file="${unit_dir}/${name}.timer"
        systemctl disable --now "${name}.timer" || return 1
        systemctl disable "${name}.service" >/dev/null 2>&1 || true
        if [ -L "${unit_dir}/timers.target.wants/${name}.timer" ]; then
            echo "Cannot retire ${name}: timer is still enabled."
            return 1
        fi
        unlink "$timer_file" || return 1
        unlink "$service_file" || return 1
        count=$((count + 1))
    done
    if [ "$count" -gt 0 ]; then
        systemctl daemon-reload || return 1
        echo "Retired $count legacy scheduler unit pair(s)."
    fi
}

# Update CAPTION in .env from .env.example
ENV_FILE="${INSTALL_DIR}/.env"
if [ -f "$ENV_FILE" ]; then
    # Extract new CAPTION from .env.example
    NEW_CAPTION=$(grep -E '^CAPTION=' "${SOURCE_DIR}/.env.example" | head -1)
    if [ -n "$NEW_CAPTION" ]; then
        # Update CAPTION in existing .env file
        if grep -q '^CAPTION=' "$ENV_FILE"; then
            sed -i "s|^CAPTION=.*|${NEW_CAPTION}|" "$ENV_FILE"
            echo -e "${GREEN}✓${NC} Updated CAPTION to: ${NEW_CAPTION}"
        else
            # CAPTION not found in .env, add it at the top
            echo "${NEW_CAPTION}" | cat - "$ENV_FILE" > "${ENV_FILE}.tmp" && mv "${ENV_FILE}.tmp" "$ENV_FILE"
            echo -e "${GREEN}✓${NC} Added CAPTION: ${NEW_CAPTION}"
        fi
        chown "$WEBZFS_USER:$WEBZFS_USER" "$ENV_FILE"
    fi
fi

echo

# Create a temporary update script that runs as the webzfs user
TEMP_UPDATE_SCRIPT="${INSTALL_DIR}/_update_deps.sh"
echo "Updating Python dependencies as $WEBZFS_USER..."
echo "(This may take a few minutes...)"
echo

# Create the update script
cat > "$TEMP_UPDATE_SCRIPT" << UPDATE_EOF
#!/bin/bash
set -e

# Set HOME to the webzfs user's home directory for pip cache
export HOME="/opt/webzfs"

cd /opt/webzfs

REBUILD_VENV="$REBUILD_VENV"
NEW_PYTHON_PATH="$NEW_PYTHON_PATH"

# Start a new log file. The output of the venv and pip commands goes to it.
: > update_log.txt

# Rebuild the virtual environment if a Python version upgrade is required
# or if the existing virtual environment has no pip
if [ "\$REBUILD_VENV" = "true" ]; then
    echo "Rebuilding virtual environment with \$NEW_PYTHON_PATH..."
    rm -rf .venv
    "\$NEW_PYTHON_PATH" -m venv .venv >> update_log.txt 2>&1
    echo "Virtual environment recreated"
fi

echo "Upgrading pip in virtual environment..."
.venv/bin/python3 -m pip install --upgrade pip >> update_log.txt 2>&1

echo "Updating Python dependencies..."
.venv/bin/pip install -r requirements.txt >> update_log.txt 2>&1

echo "Dependencies updated successfully!"
UPDATE_EOF

chmod +x "$TEMP_UPDATE_SCRIPT"
chown "$WEBZFS_USER:$WEBZFS_USER" "$TEMP_UPDATE_SCRIPT"

# Run the update script as the webzfs user
if ! su -s /bin/bash "$WEBZFS_USER" -c "bash $TEMP_UPDATE_SCRIPT"; then
    echo -e "${RED}Error: Update failed${NC}"
    if [ -s "$LOG_FILE" ]; then
        echo "Last lines of $LOG_FILE:"
        tail -n 20 "$LOG_FILE"
        echo
    fi
    echo "Check $LOG_FILE for details"
    rm -f "$TEMP_UPDATE_SCRIPT"
    exit 1
fi

# Clean up the temporary script
rm -f "$TEMP_UPDATE_SCRIPT"

echo
echo -e "${GREEN}✓${NC} Python dependencies updated"
echo -e "${GREEN}✓${NC} Static assets updated"
echo

# With the application stopped, remove verified legacy units and recreate
# schedules before starting the service. Also reconcile when it remains stopped.
# Both steps need systemd and are skipped without it.
if [ "$SYSTEMD_AVAILABLE" != true ]; then
    echo "Scheduler steps skipped because systemd is not available."
elif ! migrate_legacy_units; then
    echo "Legacy scheduler migration failed; existing unit files were retained."
    if [ "$SERVICE_WAS_RUNNING" = true ]; then
        systemctl start webzfs
    fi
    exit 1
elif ! su -s /bin/bash "$WEBZFS_USER" -c \
    "cd '$INSTALL_DIR' && HOME='$INSTALL_DIR' '$VENV_DIR/bin/python' -c 'from services.job_scheduler import TaskScheduler; TaskScheduler().sync_all()'"; then
    echo "Scheduler reconciliation failed. Check the scheduling page and service logs."
    if [ "$SERVICE_WAS_RUNNING" = true ]; then
        systemctl start webzfs
    fi
    exit 1
fi

# Restart service if it was running
if [ "$SYSTEMD_AVAILABLE" != true ]; then
    echo "Start WebZFS with your own init script or with:"
    echo "  sudo $INSTALL_DIR/start_webzfs_manually_because_I_dont_like_systemd.sh"
elif [ "$SERVICE_WAS_RUNNING" = true ]; then
    echo "Restarting WebZFS service..."
    systemctl daemon-reload
    systemctl start webzfs
    echo -e "${GREEN}✓${NC} Service restarted"
    echo
else
    echo "WebZFS service was not running before update."
    printf "Do you want to start WebZFS now? (y/n): "
    read -r REPLY
    if [ "$REPLY" = "y" ] || [ "$REPLY" = "Y" ]; then
        systemctl daemon-reload
        systemctl start webzfs
        echo -e "${GREEN}✓${NC} WebZFS service started"
    fi
fi

echo
echo "========================================"
echo -e "${GREEN}Update Complete!${NC}"
echo "========================================"
echo
echo "WebZFS has been updated at: $INSTALL_DIR"
echo
if [ "$SYSTEMD_AVAILABLE" = true ]; then
    echo "To check the service status:"
    echo "  sudo systemctl status webzfs"
    echo
    echo "To view logs:"
    echo "  sudo journalctl -u webzfs -f"
else
    echo -e "${YELLOW}systemd is not available on this host.${NC}"
    echo "Scheduled tasks, the System Services page and the ZED start and stop"
    echo "buttons do not operate without systemd."
fi
echo
echo "To access the web interface:"
echo "  http://localhost:26619"
echo
