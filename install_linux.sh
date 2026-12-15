#!/bin/bash

# WebZFS Installation Script for Linux
# This script installs WebZFS to /opt/webzfs with proper user permissions

set -e

INSTALL_DIR="/opt/webzfs"
VENV_DIR="${INSTALL_DIR}/.venv"
ENV_FILE="${INSTALL_DIR}/.env"
LOG_FILE="${INSTALL_DIR}/install_log.txt"
WEBZFS_USER="webzfs"

# Determine the source directory (where this script is located)
SOURCE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Verify essential files exist in source directory
ESSENTIAL_FILES=".env.example requirements.txt package.json"
for file in $ESSENTIAL_FILES; do
    if [ ! -f "${SOURCE_DIR}/${file}" ]; then
        echo "Error: Essential file '${file}' not found in ${SOURCE_DIR}"
        echo "Please run this installer from the WebZFS source directory containing all application files."
        exit 1
    fi
done

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "========================================"
echo "WebZFS Installation Script for Linux"
echo "========================================"
echo

# Check if running as root
if [ "$EUID" -ne 0 ]; then 
    echo -e "${RED}Error: This script must be run as root${NC}"
    echo "Please run: sudo $0"
    exit 1
fi

# Check for systemd before any change is made (GitHub issue #327).
# WebZFS on Linux supports systemd only. Two conditions are necessary:
# the systemctl command is installed, and systemd is the running init
# system. The directory /run/systemd/system exists only when systemd is
# the running init system. A host can have the systemctl command with a
# different init system (container, chroot, second init system installed).
SYSTEMD_AVAILABLE=true
if ! command -v systemctl >/dev/null 2>&1 || [ ! -d /run/systemd/system ]; then
    SYSTEMD_AVAILABLE=false
    if command -v systemctl >/dev/null 2>&1; then
        SYSTEMCTL_STATE="found"
    else
        SYSTEMCTL_STATE="not found"
    fi
    RUNNING_INIT=$(cat /proc/1/comm 2>/dev/null || true)
    echo -e "${YELLOW}WARNING: systemd is not the init system on this host.${NC}"
    echo "  systemctl command: ${SYSTEMCTL_STATE}"
    echo "  running init:      ${RUNNING_INIT:-unknown}"
    echo
    echo "WebZFS on Linux supports systemd only. Without systemd:"
    echo "  - The installer does not create a service. You must start WebZFS"
    echo "    with your own init script."
    echo "  - Scheduled tasks do not run (Syncoid jobs, scrubs, SMART tests,"
    echo "    health reports, the Sanoid snapshot schedule)."
    echo "  - The System Services page and the ZED start and stop buttons do"
    echo "    not operate."
    echo "See https://github.com/webzfs/webzfs/discussions/60"
    echo
    printf "Continue the installation without systemd? (y/N): "
    read -r SYSTEMD_CONFIRMED || SYSTEMD_CONFIRMED=""
    if [ "$SYSTEMD_CONFIRMED" != "y" ] && [ "$SYSTEMD_CONFIRMED" != "Y" ]; then
        echo
        echo -e "${RED}Installation stopped.${NC} No changes were made."
        exit 1
    fi
    echo "Continuing without systemd."
    echo
fi

# Confirm that the administrator installed the distribution packages
# documented in the README.md Prerequisites section before any changes
# are made. Installation must not continue without an explicit 'y'.
echo "Before continuing, confirm the required packages for your distribution"
echo "are installed. The package lists are in the 'Prerequisites' section of"
echo "README.md in this directory."
echo
printf "Have you installed the required packages listed in README.md? (press y to continue): "
read -r PACKAGES_CONFIRMED || PACKAGES_CONFIRMED=""
if [ "$PACKAGES_CONFIRMED" != "y" ] && [ "$PACKAGES_CONFIRMED" != "Y" ]; then
    echo
    echo -e "${RED}Installation stopped.${NC}"
    echo "Install the packages listed in the README.md Prerequisites section"
    echo "for your distribution, then rerun this installer."
    exit 1
fi
echo -e "${GREEN}✓${NC} Required packages confirmed"
echo

# Function to check if command exists
command_exists() {
    command -v "$1" >/dev/null 2>&1
}

# Function to find Python 3.12+
# Some distributions install versioned binaries (python3.12) rather than
# updating the python3 symlink. Prefer the newest available interpreter.
# WebZFS targets Python 3.12 as its minimum; newer versions (3.13, 3.14)
# are fine on Linux since native packages are compiled from source.
find_python() {
    # Check for specific versions first, newest first
    for py in python3.14 python3.13 python3.12 python3; do
        if command_exists "$py"; then
            echo "$py"
            return 0
        fi
    done
    return 1
}

# Check prerequisites
echo "Checking prerequisites..."

PYTHON_CMD=$(find_python)
if [ -z "$PYTHON_CMD" ]; then
    echo -e "${RED}Error: Python 3 is not installed${NC}"
    echo "Please install Python 3.12+ and try again"
    exit 1
fi

# Get the full path to Python for use in subshells
PYTHON_PATH=$(command -v "$PYTHON_CMD")

PYTHON_VERSION=$($PYTHON_CMD -c 'import sys; print(".".join(map(str, sys.version_info[:2])))')
PYTHON_MAJOR=$(echo $PYTHON_VERSION | cut -d. -f1)
PYTHON_MINOR=$(echo $PYTHON_VERSION | cut -d. -f2)

if [ "$PYTHON_MAJOR" -lt 3 ] || { [ "$PYTHON_MAJOR" -eq 3 ] && [ "$PYTHON_MINOR" -lt 12 ]; }; then
    echo -e "${RED}Error: Python 3.12+ is required (found $PYTHON_VERSION)${NC}"
    exit 1
fi

echo -e "${GREEN}✓${NC} Python $PYTHON_VERSION found ($PYTHON_CMD)"

# Check that Python can create a virtual environment with pip (GitHub
# issue #324). The installer creates the virtual environment with the venv
# module, and the venv module gets pip from the ensurepip module. Debian,
# Ubuntu and their derivatives supply these modules in a separate package.
# The installer does not install packages. It stops here, before any change
# is made to the host.
if ! "$PYTHON_CMD" -c "import venv, ensurepip" >/dev/null 2>&1; then
    echo -e "${RED}Error: Python $PYTHON_VERSION cannot create a virtual environment with pip${NC}"
    echo "The Python modules 'venv' and 'ensurepip' are necessary and were not found."
    echo "Install the package for your distribution, then rerun this installer:"
    echo
    echo "  Debian/Ubuntu/Proxmox: sudo apt install python${PYTHON_VERSION}-venv"
    echo
    echo "For other distributions, see the 'Prerequisites' section of README.md."
    exit 1
fi

echo -e "${GREEN}✓${NC} Python venv and ensurepip modules found"

# Node.js and npm are not required to install WebZFS (GitHub issue #277).
# The built stylesheet (static/css/styles.css) and the vendored JavaScript
# (static/vendor/) are committed to the repository. Verify the stylesheet
# is present so an incomplete source tree fails here with a clear message.
if [ ! -s "${SOURCE_DIR}/static/css/styles.css" ]; then
    echo -e "${RED}Error: static/css/styles.css is missing from the source tree${NC}"
    echo "Download a complete copy of WebZFS and try again. Developers can"
    echo "rebuild the file with: npm install && npm run build:css"
    exit 1
fi

echo -e "${GREEN}✓${NC} Prebuilt static assets found"


# Check for sudo
# WebZFS runs as the unprivileged webzfs user and requires sudo to execute
# approved ZFS and system administration commands. Some distributions,
# notably Proxmox VE, do not install sudo by default.
if ! command_exists sudo; then
    echo -e "${RED}Error: sudo is not installed${NC}"
    echo "WebZFS runs as an unprivileged service account and requires sudo"
    echo "to execute approved ZFS and system administration commands."
    exit 1
fi

echo -e "${GREEN}✓${NC} sudo found"

# Check for rsync
# The installer uses rsync to copy the source tree into /opt/webzfs.
# Minimal Linux installations, including EL10 minimal, may omit it.
if ! command_exists rsync; then
    echo -e "${RED}Error: rsync is not installed${NC}"
    echo "rsync is required to copy WebZFS application files."
    echo "Install it with the command for your distribution, then rerun this installer:"
    echo
    echo "  Debian/Ubuntu: sudo apt install rsync"
    echo "  RHEL/Fedora:   sudo dnf install rsync"
    echo "  Arch Linux:    sudo pacman -S rsync"
    echo "  openSUSE:      sudo zypper install rsync"
    exit 1
fi

echo -e "${GREEN}✓${NC} rsync found"

# Check for ZFS
if ! command_exists zpool || ! command_exists zfs; then
    echo -e "${YELLOW}Warning: ZFS utilities not found in PATH${NC}"
    echo "Make sure ZFS is installed before running the application"
fi

# Check for smartmontools
if ! command_exists smartctl; then
    echo -e "${YELLOW}Warning: smartmontools not found${NC}"
    echo "Install smartmontools for disk health monitoring"
fi

# Check for make (needed to compile pynacl)
if ! command_exists make; then
    echo -e "${RED}Error: make is not installed${NC}"
    echo "make is required to compile pynacl."
    echo "Please install build-essential (Debian/Ubuntu) or base-devel (Arch) or Development Tools (RHEL/Fedora)"
    exit 1
fi

echo -e "${GREEN}✓${NC} make found"

# Check for libsodium (needed to compile pynacl)
LIBSODIUM_FOUND=0
for header_path in /usr/include/sodium.h /usr/local/include/sodium.h; do
    if [ -f "$header_path" ]; then
        LIBSODIUM_FOUND=1
        break
    fi
done

if [ "$LIBSODIUM_FOUND" -eq 0 ]; then
    echo -e "${RED}Error: libsodium development headers not found${NC}"
    echo "libsodium is required to compile pynacl."
    echo "Please install libsodium-dev (Debian/Ubuntu) or libsodium-devel (RHEL/Fedora)"
    exit 1
fi

echo -e "${GREEN}✓${NC} libsodium found"

echo

# Create webzfs user if it doesn't exist
if id "$WEBZFS_USER" &>/dev/null; then
    echo "User '$WEBZFS_USER' already exists"
else
    echo "Creating system user '$WEBZFS_USER'..."
    useradd -r -s /bin/bash -m -d "$INSTALL_DIR" -c "WebZFS Service User" "$WEBZFS_USER"
    echo -e "${GREEN}✓${NC} User '$WEBZFS_USER' created"
fi

# Configure shadow group for PAM authentication
# This allows the webzfs user to verify passwords via unix_chkpwd
echo "Configuring PAM authentication permissions..."

# Create shadow group if it doesn't exist (exists on Debian/Ubuntu, not on Arch/Fedora)
if ! getent group shadow &>/dev/null; then
    groupadd shadow
    echo -e "${GREEN}✓${NC} Created 'shadow' group"
fi

# Add webzfs user to shadow group
if ! id -nG "$WEBZFS_USER" | grep -qw shadow; then
    usermod -aG shadow "$WEBZFS_USER"
    echo -e "${GREEN}✓${NC} Added '$WEBZFS_USER' to 'shadow' group"
fi

# Set shadow file group ownership and permissions for PAM authentication
chgrp shadow /etc/shadow
chmod 640 /etc/shadow
echo -e "${GREEN}✓${NC} PAM authentication configured"

# Create the empty webzfs-admin group used by the optional login restriction
# (RESTRICT_LOGIN in .env). No accounts are added to it.
if ! getent group webzfs-admin &>/dev/null; then
    groupadd webzfs-admin
    echo -e "${GREEN}✓${NC} Created empty 'webzfs-admin' group (see RESTRICT_LOGIN in .env)"
fi

# Create installation directory if it doesn't exist
if [ ! -d "$INSTALL_DIR" ]; then
    echo "Creating installation directory: $INSTALL_DIR"
    mkdir -p "$INSTALL_DIR"
fi

# Copy application files to installation directory
echo "Copying application files from $SOURCE_DIR to $INSTALL_DIR..."
rsync -a --exclude='.venv' --exclude='node_modules' --exclude='.git' --exclude='*.log' \
    --exclude='__pycache__' --exclude='*.pyc' \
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

echo -e "${GREEN}✓${NC} Application files copied"

# Create application data directory and initialize data files
DATA_DIR="${INSTALL_DIR}/.config/webzfs"
mkdir -p "${DATA_DIR}/progress"
mkdir -p "${DATA_DIR}/logs"

# Pre-create JSON data files to avoid race conditions during worker startup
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

install -d -o "$WEBZFS_USER" -g "$WEBZFS_USER" -m 0755 \
    "${DATA_DIR}/generated/systemd"
chown -R "$WEBZFS_USER:$WEBZFS_USER" "$DATA_DIR"
echo -e "${GREEN}✓${NC} Data directory and files created"
echo

# Create a temporary install script that runs as the webzfs user
# Using a script file instead of heredoc to preserve stdin for later read prompts
TEMP_INSTALL_SCRIPT="${INSTALL_DIR}/_install_deps.sh"
echo "Installing Python dependencies as $WEBZFS_USER..."
echo "(This may take a few minutes...)"
echo

# Create the install script
cat > "$TEMP_INSTALL_SCRIPT" << INSTALL_EOF
#!/bin/bash
set -e

# Set HOME to the webzfs user's home directory for pip cache
export HOME="/opt/webzfs"

cd /opt/webzfs

# Use the full Python path
PYTHON_PATH="$PYTHON_PATH"
EXPECTED_VERSION="$PYTHON_VERSION"

# Start a new log file. The output of the venv and pip commands goes to it.
: > install_log.txt

# Create virtual environment
# Use an existing venv only when it has the expected Python version and pip.
# Recreate it if it was built with a different Python version, since native
# extension modules are not compatible across Python ABIs.
# Recreate it if it has no pip. A venv creation that failed leaves a .venv
# directory without pip (GitHub issue #324).
CREATE_VENV=true
if [ -d ".venv" ]; then
    EXISTING_VERSION=""
    if [ -x ".venv/bin/python3" ]; then
        EXISTING_VERSION=\$(.venv/bin/python3 -c 'import sys; print(".".join(map(str, sys.version_info[:2])))' 2>/dev/null || true)
    fi
    if [ "\$EXISTING_VERSION" != "\$EXPECTED_VERSION" ]; then
        echo "Existing virtual environment uses Python '\$EXISTING_VERSION', recreating with Python \$EXPECTED_VERSION..."
    elif ! .venv/bin/python3 -m pip --version >/dev/null 2>&1; then
        echo "Existing virtual environment has no pip, recreating with Python \$EXPECTED_VERSION..."
    else
        echo "Virtual environment already exists (Python \$EXISTING_VERSION)"
        CREATE_VENV=false
    fi
    if [ "\$CREATE_VENV" = "true" ]; then
        rm -rf .venv
    fi
else
    echo "Creating Python virtual environment..."
fi

if [ "\$CREATE_VENV" = "true" ]; then
    \$PYTHON_PATH -m venv .venv >> install_log.txt 2>&1
fi

echo "Installing/upgrading pip in virtual environment..."
.venv/bin/python3 -m pip install --upgrade pip >> install_log.txt 2>&1

echo "Installing Python dependencies in virtual environment..."
.venv/bin/pip install -r requirements.txt >> install_log.txt 2>&1

# Create .env file if it doesn't exist
if [ ! -f ".env" ]; then
    echo "Creating .env configuration file..."
    cp .env.example .env
    # Generate a new secret key using the venv python
    NEW_SECRET_KEY=\$(.venv/bin/python3 -c "import secrets; print(secrets.token_hex(32))")
    sed -i "s/CHANGE_ME_GENERATE_NEW_KEY/\${NEW_SECRET_KEY}/" .env
    echo "Generated new SECRET_KEY"
fi

echo "Dependencies installed successfully!"
INSTALL_EOF

chmod +x "$TEMP_INSTALL_SCRIPT"
chown "$WEBZFS_USER:$WEBZFS_USER" "$TEMP_INSTALL_SCRIPT"

# Run the install script as the webzfs user
if ! su -s /bin/bash "$WEBZFS_USER" -c "bash $TEMP_INSTALL_SCRIPT"; then
    echo -e "${RED}Error: Installation failed${NC}"
    if [ -s "$LOG_FILE" ]; then
        echo "Last lines of $LOG_FILE:"
        tail -n 20 "$LOG_FILE"
        echo
    fi
    echo "Check $LOG_FILE for details"
    unlink "$TEMP_INSTALL_SCRIPT"
    exit 1
fi
unlink "$TEMP_INSTALL_SCRIPT"

# Validate the complete policy before replacing a live sudoers file.
SUDOERS_FILE="/etc/sudoers.d/webzfs"
SUDOERS_SRC="${SOURCE_DIR}/sudoers.d/webzfs.linux"
echo "Configuring sudo permissions..."
if [ ! -f "$SUDOERS_SRC" ] || ! command_exists visudo || \
   ! visudo -c -f "$SUDOERS_SRC"; then
    echo "Invalid or missing WebZFS sudoers policy; installation stopped."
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
echo -e "${GREEN}✓${NC} Sudo permissions configured"

echo

# Create systemd service file. This section is skipped on a host without
# systemd (GitHub issue #327).
if [ "$SYSTEMD_AVAILABLE" = true ]; then
SYSTEMD_SERVICE="/etc/systemd/system/webzfs.service"
echo "Creating systemd service file..."

cat > "$SYSTEMD_SERVICE" << 'SERVICE_EOF'
[Unit]
Description=WebZFS Web Management Interface
After=network.target zfs-mount.service

[Service]
Type=notify
User=webzfs
Group=webzfs
WorkingDirectory=/opt/webzfs
Environment="PATH=/opt/webzfs/.venv/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
ExecStart=/opt/webzfs/.venv/bin/gunicorn -c config/gunicorn.conf.py
Restart=always
RestartSec=5

# Runtime directory for unix socket support
# Creates /run/webzfs/ on service start, removes on stop
# To use: set BIND=unix:/run/webzfs/webzfs.sock in .env
RuntimeDirectory=webzfs
RuntimeDirectoryMode=0755

[Install]
WantedBy=multi-user.target
SERVICE_EOF

echo -e "${GREEN}✓${NC} Systemd service file created"

# Ask if user wants to enable the service
echo
printf "Do you want to enable WebZFS to start on boot? (y/n): "
read -r REPLY
if [ "$REPLY" = "y" ] || [ "$REPLY" = "Y" ]; then
    systemctl daemon-reload
    systemctl enable webzfs
    echo -e "${GREEN}✓${NC} WebZFS service enabled"
    echo
    printf "Do you want to start WebZFS now? (y/n): "
    read -r REPLY2
    if [ "$REPLY2" = "y" ] || [ "$REPLY2" = "Y" ]; then
        systemctl start webzfs
        echo -e "${GREEN}✓${NC} WebZFS service started"
        echo
        echo "Check service status with: sudo systemctl status webzfs"
    fi
else
    echo "Service not enabled. You can enable it later with:"
    echo "  sudo systemctl enable webzfs"
    echo "  sudo systemctl start webzfs"
fi
else
    echo -e "${YELLOW}No service was created because systemd is not available.${NC}"
fi

echo
echo "========================================"
echo -e "${GREEN}Installation Complete!${NC}"
echo "========================================"
echo
echo "WebZFS has been installed to: $INSTALL_DIR"
echo "Application runs as user: $WEBZFS_USER"
echo
echo "To start the application manually:"
echo "  sudo -u $WEBZFS_USER $INSTALL_DIR/run.sh"
echo
if [ "$SYSTEMD_AVAILABLE" = true ]; then
    echo "To manage the service:"
    echo "  sudo systemctl start webzfs"
    echo "  sudo systemctl stop webzfs"
    echo "  sudo systemctl restart webzfs"
    echo "  sudo systemctl status webzfs"
else
    echo -e "${YELLOW}systemd is not available on this host. No service was created.${NC}"
    echo "To start WebZFS manually (add --daemon to run it in the background):"
    echo "  sudo $INSTALL_DIR/start_webzfs_manually_because_I_dont_like_systemd.sh"
    echo "To start WebZFS at boot, call that script with --daemon from your init"
    echo "system."
    echo "Scheduled tasks, the System Services page and the ZED start and stop"
    echo "buttons do not operate without systemd."
fi
echo
echo "To access the web interface:"
echo "  http://localhost:26619"
echo
echo -e "${YELLOW}IMPORTANT: The WebUI binds to 127.0.0.1 by default and will NOT be${NC}"
echo -e "${YELLOW}reachable from other machines on your local network. To access it${NC}"
echo -e "${YELLOW}remotely, either change the HOST setting in $INSTALL_DIR/.env or use${NC}"
echo -e "${YELLOW}SSH port forwarding. See the 'Access' section of the README for details.${NC}"
echo
echo "For more information, see: $INSTALL_DIR/BUILD_AND_RUN.md"
echo

