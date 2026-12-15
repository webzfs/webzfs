# Build and Run Guide

This guide provides detailed instructions for building and running WebZFS after installation.

## Table of Contents

- [Installation](#installation)
- [Running the Application](#running-the-application)
- [Configuration](#configuration)
- [Development Mode](#development-mode)
- [System Service Setup](#system-service-setup)
- [Troubleshooting](#troubleshooting)
- [Updating](#updating)

## Installation

### Using the Installation Scripts

WebZFS provides platform-specific installation scripts that handle the complete setup process.

**Linux:**
```bash
git clone https://github.com/webzfs/webzfs.git
cd webzfs
chmod +x install_linux.sh
sudo ./install_linux.sh
```

**FreeBSD:**
```bash
git clone https://github.com/webzfs/webzfs.git
cd webzfs
chmod +x install_freebsd.sh
sudo ./install_freebsd.sh
```

**NetBSD** (run as root):
```bash
git clone https://github.com/webzfs/webzfs.git
cd webzfs
chmod +x install_netbsd.sh
./install_netbsd.sh
```

**Linux with the Cockpit integration:**

Cockpit must be installed first. This script runs `install_linux.sh` and then installs the WebZFS package for Cockpit. Use it in place of `install_linux.sh`.

```bash
sudo ./install_linux_cockpit.sh
```

Install the packages in the Prerequisites section of [README.md](README.md) before you run an installation script on Linux. The Linux script asks you to confirm this before it makes changes. The FreeBSD and NetBSD scripts install their system packages with `pkg` and `pkgin`.

WebZFS on Linux supports systemd only. The Linux installation and update scripts check for systemd before they make changes. On a host without systemd the installation script shows a warning and asks if you want to continue. If you continue, the script does not create a service. Start WebZFS with `sudo /opt/webzfs/start_webzfs_manually_because_I_dont_like_systemd.sh`. This script starts WebZFS in the foreground as user `webzfs`. With the `--daemon` argument it starts WebZFS in the background, writes the output to `/opt/webzfs/.config/webzfs/logs/webzfs_manual_start.log` and prints the command that stops it. To start WebZFS at boot, call the script with `--daemon` from your init system. Scheduled tasks, the System Services page and the ZED start and stop buttons do not operate without systemd. On such a host the Scheduling card on the Utilities page is shown as not available and the Scheduling page does not open. The update script cannot stop or start WebZFS without systemd; stop WebZFS before you run it.

The installation scripts will:
1. Check for required dependencies (Python 3.12+)
2. Create the `webzfs` system user (Linux Only). On FreeBSD and NetBSD, WebZFS runs as root because PAM authentication requires it.
3. Create the empty `webzfs-admin` group for the optional login restriction (see `RESTRICT_LOGIN` in `.env`)
4. Install the application to `/opt/webzfs`
5. Create a Python virtual environment
6. Install Python dependencies from `requirements.txt`
7. Create the `.env` configuration file with a generated `SECRET_KEY`
8. Configure sudo permissions (Linux Only)
9. Create the system service (systemd on Linux, rc.d on FreeBSD and NetBSD) and ask if you want to enable and start it

Clone the repository to a location other than `/opt/webzfs`, for example your home directory. The clone is the source directory. The installation script copies the application from it to `/opt/webzfs`, and `/opt/webzfs` is not a git repository. Keep the clone if you want to use it for later updates (see [Updating](#updating)).

Node.js and npm are not required to install or update WebZFS. The built stylesheet (`static/css/styles.css`) and the vendored JavaScript (`static/vendor/`) are committed to the repository and copied as they are. Node.js is only needed for development, to rebuild those files after changing templates or styles.

**FreeBSD and NetBSD Pre-compiled Wheels:**

The FreeBSD and NetBSD installers and updaters download pre-compiled Python wheels from [webzfs-wheels](https://github.com/webzfs/webzfs-wheels) for the packages that require native compilation (bcrypt, cffi, cryptography, markupsafe, psutil, pydantic-core, pynacl). This removes the need for Rust, gmake, and other build tools during installation.

The scripts:
- Detect the operating system release
- Download the applicable wheels to `/opt/webzfs/.wheels/`
- Use `pip install --find-links` to prefer the local wheels

The wheels are built for Python 3.12. On FreeBSD, pip compiles a package from source if its wheel is not available, which requires the build tools.

Wheel sets by release:

| Release | Wheel set |
|---------|-----------|
| FreeBSD 14.4 | `freebsd14-4` |
| FreeBSD 14.5 | `freebsd14-5` |
| FreeBSD 15.1 and later 15.x | `freebsd15-1` |
| NetBSD 10.1, 10.2, 11.0, 11.1 (amd64) | `netbsd10-1`, `netbsd10-2`, `netbsd11-0`, `netbsd11-1` |

FreeBSD 13.5, 14.3 and 15.0 are end of life for the WebZFS project. The FreeBSD scripts stop on these releases and continue only if you confirm. The NetBSD installer stops on a release or architecture that has no wheel set.

### Local Development Setup

If you want to develop directly from your git clone without installing to `/opt/webzfs`:

```bash
# Clone the repository
git clone https://github.com/webzfs/webzfs.git
cd webzfs

# Run the setup script for your platform
sudo ./setup_dev_linux.sh       # Linux
sudo ./setup_dev_freebsd.sh     # FreeBSD
```

The setup scripts must be run as root, because PAM authentication requires it. They do not create a service or change sudoers. The scripts will:
- Check for Python, Node.js and npm. WebZFS requires Python 3.12+, and Node.js v22+ for the CSS build. The FreeBSD script also gives a warning if gmake, Rust or libsodium is missing, because it compiles the native Python packages from source.
- Create a Python virtual environment (`.venv`) in the clone
- Install all Python dependencies
- Install Node.js dependencies
- Build static CSS assets
- Create a `.env` configuration file with a generated `SECRET_KEY`, if one does not exist
- Start the development server at `http://localhost:26619`

After setup, you can:
- Start the development server again with `sudo ./run_dev.sh`
- Make changes and commit/push directly from this directory
- Rebuild CSS with `npm run build:css` or `npm run watch:css`

**Committing the built stylesheet:** `static/css/styles.css` is generated by Tailwind from `src/styles.css` and the classes used in `templates/`. It is committed so that installations do not need Node.js. Whenever you change a template or a file under `src/`, run `npm run build:css` and commit the updated `static/css/styles.css` together with your change. If two branches both change it, resolve the conflict by running `npm run build:css` again after the merge.

**Note:** Run the application as root in a development clone, so that it can use PAM and the ZFS commands.

### Manual Installation

If you prefer to install manually or to a custom location:

```bash
# Clone the repository
git clone https://github.com/webzfs/webzfs.git
cd webzfs

# Create Python virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install Python dependencies
pip install -r requirements.txt

# Node.js is not needed here: static/css/styles.css and static/vendor/
# are already in the repository.

# Create configuration file
cp .env.example .env

# Generate a key and set it as SECRET_KEY in .env
python3 -c "import secrets; print(secrets.token_hex(32))"
```

WebZFS does not start if `SECRET_KEY` is the placeholder from `.env.example` or is shorter than 32 characters.

**Note:** Manual installation on Linux requires you to configure sudo permissions manually. The policy that the installer uses is `sudoers.d/webzfs.linux`.

## Running the Application

### Standard Installation (in /opt/webzfs)

The installation script creates a system service. Use the service for normal operation:

```bash
sudo systemctl start webzfs        # Linux
sudo service webzfs start          # FreeBSD
/etc/rc.d/webzfs start             # NetBSD (run as root)
```

To start the application manually in a terminal, stop the service first, then run:

```bash
sudo -u webzfs /opt/webzfs/run.sh  # Linux (runs as the webzfs user)
sudo /opt/webzfs/run.sh            # FreeBSD (runs as root)
/opt/webzfs/run.sh                 # NetBSD (run as root)
```

`run_dev.sh` in the same directory starts the application with the development settings.

The application will be accessible at `http://localhost:26619`

### Manual/Custom Installation

If you installed manually or to a custom location:

```bash
# Activate the virtual environment
source .venv/bin/activate

# Production mode
gunicorn -c config/gunicorn.conf.py

# Development settings, with reload on code changes
SETTINGS_MODULE=config.settings.dev gunicorn -c config/gunicorn.conf.py --reload
```

Or use the convenience scripts:

```bash
./run.sh              # Production mode
./run_dev.sh          # Development mode
```

### Stopping the Application

If WebZFS runs as a service:

```bash
sudo systemctl stop webzfs         # Linux
sudo service webzfs stop           # FreeBSD
/etc/rc.d/webzfs stop              # NetBSD (run as root)
```

If you started it manually, press Ctrl+C in that terminal, or stop the process:

```bash
# Find the process
ps aux | grep gunicorn

# Stop the process
pkill -f gunicorn
```

## Configuration

### Environment Variables

The application is configured through the `.env` file (`/opt/webzfs/.env` for standard installations). The installer creates it from `.env.example`, which describes all settings. The primary settings are:

```bash
# Application Settings
CAPTION="webzfs 0.90 RC1"
SECRET_KEY="<64 character key generated by the installer>"
AUTH_SESSION_EXPIRES_SECONDS=36000

# Login restriction (off by default during the beta / RC phase)
RESTRICT_LOGIN=no
LOGIN_ALLOWED_USERS=root
LOGIN_ALLOWED_GROUPS=wheel,webzfs-admin

# Server Settings
BIND_IP=127.0.0.1
PORT=26619
```

Restart WebZFS after you change `.env`.

### Important Configuration Notes

1. **SECRET_KEY**: This key signs every login session. The installers generate it. WebZFS does not start if the key is a known placeholder or is shorter than 32 characters. To generate a key manually:
   ```bash
   python3 -c "import secrets; print(secrets.token_hex(32))"
   ```

2. **RESTRICT_LOGIN**: With `RESTRICT_LOGIN=no`, every account that PAM accepts can log in, and a WebZFS login gives root-level control of the host. Set `RESTRICT_LOGIN=yes` to permit only the accounts in `LOGIN_ALLOWED_USERS` and the members of the groups in `LOGIN_ALLOWED_GROUPS`. Make sure that one of your accounts is in a list before you enable it. Refer to the comments in `.env.example`.

3. **BIND_IP**: Default is `127.0.0.1` (localhost only). For remote access, use SSH port forwarding. You can set `BIND_IP=0.0.0.0` to make WebZFS available on all network interfaces, but this is not recommended.

4. **PORT**: Default is `26619` (Z=26, F=6, S=19). Change if needed:
   ```bash
   # Edit .env
   PORT=8080
   ```

### Unix Socket Configuration

For deployments behind a reverse proxy (nginx, caddy), you can configure WebZFS to listen on a unix socket instead of a TCP port. This provides better security and slightly lower overhead for local communication.

**Enable unix socket binding:**

Edit your `.env` file:
```bash
# Unix socket binding (instead of IP:port)
BIND=unix:/run/webzfs/webzfs.sock

# Optional: Control socket file permissions (default: 0o007)
# 0o007 = owner and group can access (recommended for reverse proxy)
# 0o077 = owner only (most restrictive)
# 0o000 = world readable/writable (not recommended)
SOCKET_UMASK=0o007
```

**Platform-specific notes:**

- **Linux (systemd)**: The installation script configures `RuntimeDirectory=webzfs`, which automatically creates `/run/webzfs/` on service start and removes it on stop.

- **FreeBSD (rc.d)**: The rc.d script automatically creates the socket directory and cleans up stale sockets on service start/stop.

**Important: Reverse proxy group permissions**

The default socket umask (`0o007`) creates a socket that only the owner and group can access. Your reverse proxy user (nginx, www-data, caddy, etc.) must be added to the `webzfs` group to connect to the socket:

```bash
# Linux - Add nginx/www-data to webzfs group
sudo usermod -aG webzfs www-data    # Debian/Ubuntu
sudo usermod -aG webzfs nginx       # RHEL/Fedora/Arch
sudo usermod -aG webzfs caddy       # If using Caddy

# Restart the reverse proxy to pick up group changes
sudo systemctl restart nginx        # or caddy, etc.
```

Alternatively, set `SOCKET_UMASK=0o000` in `.env` to allow any user to connect (less secure, but simpler).

### Reverse Proxy / HTTPS Configuration

WebZFS renders its own stylesheets and scripts with root-relative `/static/...` paths, so pages served through an HTTPS reverse proxy (nginx, Caddy, Nginx Proxy Manager) load their assets over the same scheme as the page. No extra configuration is needed to avoid mixed-content errors.

The proxy should still forward the original scheme and client address so that WebZFS sees accurate request metadata. A typical nginx location block includes:

```nginx
proxy_set_header Host $host;
proxy_set_header X-Real-IP $remote_addr;
proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
proxy_set_header X-Forwarded-Proto $scheme;
```

WebZFS only honors `X-Forwarded-Proto` and `X-Forwarded-For` from trusted proxy peers. By default only loopback (`127.0.0.1` and `::1`) is trusted, which covers a proxy running on the same host. If the proxy connects from another host or a container network (for example Nginx Proxy Manager in Docker), add that proxy's address or the smallest appropriate CIDR in `/opt/webzfs/.env`:

```bash
FORWARDED_ALLOW_IPS=127.0.0.1,::1,172.18.0.0/16
```

The `172.18.0.0/16` value is only an example; use the network actually assigned to your proxy. Do not set `FORWARDED_ALLOW_IPS=*` on a listener that other systems can reach, because forwarded headers are ordinary request headers and any client could then assert its own scheme and address.

Restart WebZFS after changing `.env`:

```bash
sudo systemctl restart webzfs          # Linux
sudo service webzfs restart            # FreeBSD
```

### Gunicorn Configuration

Server settings are read from `/opt/webzfs/.env` by `config/gunicorn.conf.py`:

- `BIND_IP` and `PORT`: TCP listen address (default `127.0.0.1:26619`)
- `BIND`: Unix socket target, for example `unix:/run/webzfs/webzfs.sock`
- `SOCKET_UMASK`: Unix socket permissions (default `0o007`)
- `WORKERS`: Worker processes (default `2`)
- `FORWARDED_ALLOW_IPS`: Trusted reverse proxy addresses

Do not edit `config/gunicorn.conf.py` directly. The update scripts replace it
on every update and save the previous copy as `config/gunicorn.conf.py.bak`
when it differs. Installations updated before this change may still have an
old copy that ignores `.env` and always binds to `127.0.0.1`. Running the
current update script replaces it.

## Development Mode

### Running in Development

Development mode uses the development settings (`config.settings.dev`), which enable debug mode. Use it in a development clone (see [Local Development Setup](#local-development-setup)), not in `/opt/webzfs`, because an update replaces the application files there.

```bash
cd ~/webzfs        # your development clone
sudo ./run_dev.sh
```

`run_dev.sh` does not reload on code changes. To get automatic reload, start Gunicorn manually with `--reload`:

```bash
source .venv/bin/activate
SETTINGS_MODULE=config.settings.dev gunicorn -c config/gunicorn.conf.py --reload
```

### Watching CSS Changes

If you're modifying Tailwind CSS:

```bash
npm run watch:css
```

This will automatically rebuild CSS when you modify source files.

## System Service Setup

The installation scripts create the system service and ask if you want to enable and start it. You do not have to create the service manually after a standard installation. This section shows how to manage the service, and how to enable it if you did not do so during installation.

### Linux (systemd)

The installer creates `/etc/systemd/system/webzfs.service` with this content. For a manual installation, create the file yourself:

```ini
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
```

Enable and start the service:

```bash
sudo systemctl daemon-reload
sudo systemctl enable webzfs
sudo systemctl start webzfs
```

Manage the service:

```bash
sudo systemctl status webzfs    # Check status
sudo systemctl stop webzfs      # Stop service
sudo systemctl restart webzfs   # Restart service
sudo journalctl -u webzfs -f    # View logs
```

### FreeBSD (rc.d)

The installer creates the rc.d script `/usr/local/etc/rc.d/webzfs` and the wrapper script `/opt/webzfs/webzfs_service.sh`. The service runs as root and writes its output to `/opt/webzfs/gunicorn.log`. The content of the two scripts is in `install_freebsd.sh`.

Enable the service at boot, if you did not do so during installation:

```bash
sudo sysrc webzfs_enable=YES
```

Manage the service:

```bash
sudo service webzfs start
sudo service webzfs stop
sudo service webzfs restart
sudo service webzfs status
```

### NetBSD (rc.d)

The installer creates the rc.d script `/etc/rc.d/webzfs` and the wrapper script `/opt/webzfs/webzfs_service.sh`. The service runs as root and writes its output to `/opt/webzfs/gunicorn.log`.

Enable the service at boot, if you did not do so during installation (run as root):

```bash
echo 'webzfs=YES' >> /etc/rc.conf
```

Manage the service (run as root):

```bash
/etc/rc.d/webzfs start
/etc/rc.d/webzfs stop
/etc/rc.d/webzfs restart
/etc/rc.d/webzfs status
```

## Troubleshooting

### Installation Issues

**Problem: Python version too old**

```bash
# Check Python version
python3 --version

# Install Python 3.12+ using your package manager
```

**Problem: Virtual environment creation fails**

```bash
# On Linux, ensure python3-venv is installed
sudo apt install python3-venv         # Debian/Ubuntu
sudo dnf install python3              # RHEL/Fedora

# On FreeBSD, ensure pip is installed
sudo pkg install py312-pip
```

### Runtime Issues

**Problem: Permission denied errors (Linux)**

On Linux, WebZFS runs as the `webzfs` user and uses sudo for approved commands. On FreeBSD and NetBSD, WebZFS runs as root and does not use sudo.

```bash
# Verify webzfs user has sudo permissions
sudo -u webzfs sudo -l

# Check sudoers file
sudo cat /etc/sudoers.d/webzfs

# Run the update script from the source directory to install the policy again
sudo ./update_linux.sh
```

**Problem: Port 26619 already in use**

```bash
# Find what's using the port
sudo lsof -i :26619                    # Linux
sudo sockstat -4 -l | grep 26619       # FreeBSD

# Either stop that process or change PORT in /opt/webzfs/.env
```

**Problem: CSS not loading or looks broken**

```bash
# The stylesheet ships with WebZFS. Verify it was copied by the installer
ls -la /opt/webzfs/static/css/styles.css

# If it is missing or empty, rerun the update script for your platform from
# a complete copy of the source, for example:
sudo ./update_linux.sh
```

**Problem: ZFS commands not found**

The application automatically detects ZFS binary paths. If commands are not found:

```bash
# Verify ZFS is installed
which zpool
which zfs

# Check services/utils.py for binary path detection logic
```

**Problem: Authentication fails**

WebZFS uses PAM authentication with the accounts of the operating system. If `RESTRICT_LOGIN=yes` is set in `.env`, make sure that the account is in `LOGIN_ALLOWED_USERS` or is a member of a group in `LOGIN_ALLOWED_GROUPS`. A refused account gets the same message as a wrong password; the reason is in the authentication log (see [Logging](#logging)).

```bash
# Ensure the PAM library is available in the virtual environment
/opt/webzfs/.venv/bin/python -c "import pam"

# If that fails, install python-pam again
sudo /opt/webzfs/.venv/bin/pip install --force-reinstall python-pam
```

### Logging

View the service output:

```bash
sudo journalctl -u webzfs -f           # Linux (systemd)
tail -f /opt/webzfs/gunicorn.log       # FreeBSD and NetBSD (run as root)

# If you started WebZFS manually, the output is in that terminal
```

The audit logs (`auth.log`, `zfs_operations.log`, `file_access.log`, `shell_sessions.log`) are in `/opt/webzfs/.config/webzfs/logs/`.

### Complete Reinstall

Try the update script first (see [Updating](#updating)). It installs the application files, dependencies and sudo policy again and keeps your data.

If that does not help, do a clean reinstall. **This deletes all WebZFS data in `/opt/webzfs`**: the configuration in `.env`, SSH connections and keys, scheduled jobs, and history. Make a copy of `/opt/webzfs/.env` and `/opt/webzfs/.config` first if you want to keep them.

```bash
# Stop the service
sudo systemctl stop webzfs         # Linux
sudo service webzfs stop           # FreeBSD
/etc/rc.d/webzfs stop              # NetBSD (run as root)

# Remove installation
sudo rm -rf /opt/webzfs

# Linux only: remove the webzfs user and the sudoers file
sudo userdel webzfs
sudo rm /etc/sudoers.d/webzfs

# Run the installation script again from the source directory
cd ~/webzfs
sudo ./install_linux.sh            # or install_freebsd.sh, install_netbsd.sh
```

## Updating

Update an installation with the update script for your platform. Run the script from a current copy of the WebZFS source, not from `/opt/webzfs`.

### Source Directory and Installation Directory

WebZFS uses two directories:

- **Source directory**: the git clone that contains the install and update scripts. It can be in any location, for example `~/webzfs`.
- **Installation directory**: `/opt/webzfs`. The service runs from this directory.

`/opt/webzfs` is not a git repository. The install and update scripts do not copy the `.git` directory, so `git pull` fails in `/opt/webzfs`. Do not clone the repository into `/opt/webzfs` and do not run git commands there. That directory contains local data (`.env`, `.config`, SSH keys, the virtual environment) that must not be mixed with a git working tree.

### Step 1: Get the Current Source

If you kept the clone from the installation, update it:

```bash
cd ~/webzfs        # the directory that you cloned during installation
git pull
```

If you did not keep the clone, make a new clone in a temporary location:

```bash
git clone https://github.com/webzfs/webzfs.git
cd webzfs
```

### Step 2: Run the Update Script

Run the script as root from the source directory:

```bash
sudo ./update_linux.sh            # Linux
sudo ./update_linux_cockpit.sh    # Linux with the Cockpit integration
sudo ./update_freebsd.sh          # FreeBSD
./update_netbsd.sh                # NetBSD (run as root)
```

Use `update_linux_cockpit.sh` in place of `update_linux.sh` if you installed with `install_linux_cockpit.sh`. It runs the Linux update and then updates the Cockpit package.

The update script does these steps:

1. Makes sure that an installation exists in `/opt/webzfs` and that the source directory is complete. If a check fails, the script stops before it changes the installation.
2. Stops the WebZFS service if it is in operation.
3. Copies the application files from the source directory to `/opt/webzfs`.
4. Updates the Python dependencies in `/opt/webzfs/.venv`. If the virtual environment is not compatible with the new version (for example, it uses a Python version older than 3.12), the script builds it again. On FreeBSD and NetBSD, the script downloads the applicable pre-compiled wheels.
5. Updates the sudo permissions and the scheduled task units (Linux only).
6. Starts the service again. If the service was not in operation before the update, the script asks if you want to start it.

You do not have to run `pip` or restart the service manually. Node.js and npm are not necessary.

### What an Update Keeps and What It Replaces

The update script keeps these items in `/opt/webzfs`:

- `.env` (your configuration). Only the `CAPTION` line is replaced, so that the interface shows the new version.
- `.config/` (application data: SSH connections and keys, scheduled jobs, replication history, health reports, theme and session settings)
- `.venv/` (the Python virtual environment)

The update script replaces all application files. This includes `config/gunicorn.conf.py`. If the installed copy is different from the new copy, the script saves it as `config/gunicorn.conf.py.bak`. Put server settings in `.env`, not in application files, because changes to application files in `/opt/webzfs` are lost during an update.

### Step 3: Make Sure the Update Was Successful

```bash
sudo systemctl status webzfs       # Linux
sudo service webzfs status         # FreeBSD
/etc/rc.d/webzfs status            # NetBSD
```

Reload the web interface in your browser. The caption in the navigation bar shows the new version.

You can delete a temporary clone after the update. If you keep the clone, the next update is only `git pull` and the update script.

## Additional Resources

- **[README.md](README.md)** - Project overview and quick start
- **[add_feature_demo/README.md](add_feature_demo/README.md)** - Guide for adding new features
- **OpenZFS Documentation**: https://openzfs.github.io/openzfs-docs/
- **FastAPI Documentation**: https://fastapi.tiangolo.com/
- **Uvicorn Documentation**: https://uvicorn.dev
- **Tailwind CSS Documentation**: https://tailwindcss.com/docs
- **HTMX Documentation** : https://htmx.org

## Support

For issues, questions, or contributions:
- **GitHub Repository**: https://github.com/webzfs/webzfs
- **Report Issues**: Use the GitHub issue tracker
