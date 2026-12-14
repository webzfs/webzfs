"""
Sanoid Configuration Management Service
Manages sanoid configuration for automated ZFS snapshot scheduling
"""
import io
import os
import re
import subprocess
import configparser
from typing import Dict, List, Any, Optional
from pathlib import Path

from services.utils import run_privileged_command, is_freebsd, is_netbsd, is_bsd, is_linux
from services.file import save_file


class SanoidService:
    """Service for managing Sanoid snapshot scheduling"""
    
    # Platform-aware config paths
    # FreeBSD: the package is built to read /usr/local/etc/sanoid/
    # Linux: packages install to /etc/sanoid/
    # NetBSD: install_netbsd.sh installs Sanoid from the git repository.
    # That Sanoid is not patched and reads its default directory,
    # /etc/sanoid/, so NetBSD uses the same path as Linux.
    # Note: Debian's sanoid package does not create /etc/sanoid/ or
    # sanoid.conf. The defaults file lives at
    # /usr/share/sanoid/sanoid.defaults.conf and is used directly by the
    # packaged sanoid executable, so WebZFS does not need to manage it.
    SANOID_CONF_LINUX = "/etc/sanoid/sanoid.conf"
    SANOID_CONF_FREEBSD = "/usr/local/etc/sanoid/sanoid.conf"

    @classmethod
    def default_config_path(cls) -> Path:
        """Return the sanoid.conf path that Sanoid reads on this platform."""
        if is_freebsd():
            return Path(cls.SANOID_CONF_FREEBSD)
        return Path(cls.SANOID_CONF_LINUX)
    
    # Common paths where sanoid might be installed
    COMMON_PATHS = [
        '/usr/local/bin/sanoid',   # FreeBSD pkg install location
        '/usr/bin/sanoid',          # Linux package manager location
        '/usr/sbin/sanoid',         # Alternative Linux location
        '/usr/local/sbin/sanoid',   # Alternative FreeBSD/local location
        '/usr/pkg/bin/sanoid',      # NetBSD, link made by install_netbsd.sh
    ]
    
    # Schedule of the WebZFS-managed 'sanoid --cron' task. Sanoid decides
    # on each run which snapshots are due, so one fixed schedule is
    # sufficient for all policies. 15 minutes is the interval of the
    # systemd timer that the Sanoid project supplies.
    CRON_SCHEDULE = "*/15 * * * *"
    CRON_TASK_ID = "cron"

    # Locations where an administrator or a package can install a cron
    # entry for Sanoid outside WebZFS.
    EXTERNAL_CRON_FILES = ['/etc/crontab']
    EXTERNAL_CRON_DIRS = ['/etc/cron.d', '/usr/local/etc/cron.d']

    # Directories that a cron environment can omit from PATH. Sanoid
    # needs them to find zfs and perl.
    EXTRA_PATH = "/sbin:/usr/sbin:/usr/local/bin:/usr/local/sbin:/usr/pkg/bin:/usr/pkg/sbin"

    def __init__(self):
        self.config_path = self.default_config_path()

        self.sanoid_path = self._find_sanoid_path()
    
    def _write_config(self, config: configparser.ConfigParser) -> None:
        """
        Dont be a dumdum and safely write the sanoid configuration file.
        
        Renders the configuration to a string, validates it by re-parsing,
        then writes it. The direct write is attempted first (EAFP) using a
        temporary file in the same directory followed by an atomic
        os.replace, so a mid-write failure (for example a full disk) never
        leaves a truncated sanoid.conf.
        
        If the direct write fails (fresh Debian installs have no
        /etc/sanoid at all, and the file is normally root-owned), the
        write falls back to the privileged path in services/file.py which
        uses sudo mkdir and sudo tee. Those commands are already granted
        to the webzfs user in the Linux sudoers configuration.
        
        Args:
            config: The ConfigParser object to write
        
        Raises:
            Exception: If the rendered configuration fails validation
                or the write fails. The existing config file is never
                touched unless validation succeeds.
        """
        # Render to a string first so nothing touches disk on failure
        buffer = io.StringIO()
        config.write(buffer)
        content = buffer.getvalue()
        
        # Validate the rendered content before replacing the live config
        validation_parser = configparser.ConfigParser()
        try:
            validation_parser.read_string(content)
        except configparser.Error as e:
            raise Exception(f"Generated configuration failed validation: {str(e)}")
        
        config_file = str(self.config_path)
        
        # Attempt a direct atomic write first. Writing to a temp file in
        # the same directory and renaming it over the config means the
        # live file is either the old version or the complete new
        # version, never a partial write.
        temp_file = config_file + '.webzfs.tmp'
        try:
            with open(temp_file, 'w') as f:
                f.write(content)
                f.flush()
                os.fsync(f.fileno())
            os.replace(temp_file, config_file)
            return
        except OSError:
            # PermissionError (root-owned file or directory),
            # FileNotFoundError (missing /etc/sanoid), disk full, etc.
            # Clean up any leftover temp file before falling back.
            try:
                os.unlink(temp_file)
            except OSError:
                pass
        
        if is_linux():
            # Privileged write path: sudo mkdir -p + sudo tee.
            # Creates /etc/sanoid and sanoid.conf root-owned without
            # making them writable by the webzfs user.
            save_file(config_file, content, use_sudo=True)
        else:
            raise Exception(
                f"Cannot write {config_file}: permission denied and no "
                "privileged write path is available on this platform"
            )
    
    def _find_sanoid_path(self) -> Optional[str]:
        """
        Discover the sanoid binary path.
        
        Tries 'which' first, then falls back to checking common install paths
        directly. This handles restricted PATH environments such as FreeBSD
        rc.d services where /usr/local/bin may not be in PATH.
        
        Returns:
            Full path to sanoid binary, or None if not found.
        """
        # Try to find sanoid using which first
        try:
            which_result = subprocess.run(
                ['which', 'sanoid'],
                capture_output=True,
                text=True
            )
            if which_result.returncode == 0:
                return which_result.stdout.strip()
        except Exception:
            pass
        
        # Check common paths directly (handles restricted PATH environments)
        for path in self.COMMON_PATHS:
            if Path(path).exists() and Path(path).is_file():
                return path
        
        return None
    
    def get_config(self) -> Dict[str, Any]:
        """
        Read and parse the sanoid configuration file
        
        Returns:
            Dictionary containing all configuration sections
        """
        try:
            config = configparser.ConfigParser()
            config.read(self.config_path)
            
            result = {
                'datasets': {},
                'templates': {}
            }
            
            for section in config.sections():
                section_data = dict(config.items(section))
                
                if section.startswith('template_'):
                    result['templates'][section] = section_data
                else:
                    result['datasets'][section] = section_data
            
            return result
            
        except Exception as e:
            raise Exception(f"Failed to read sanoid configuration: {str(e)}")
    
    def get_templates(self) -> Dict[str, Dict[str, str]]:
        """
        Get all snapshot policy templates
        
        Returns:
            Dictionary of template name to template settings
        """
        try:
            config = self.get_config()
            return config.get('templates', {})
        except Exception as e:
            raise Exception(f"Failed to get templates: {str(e)}")
    
    def get_datasets(self) -> Dict[str, Dict[str, str]]:
        """
        Get all configured datasets and their policies
        
        Returns:
            Dictionary of dataset name to policy settings
        """
        try:
            config = self.get_config()
            return config.get('datasets', {})
        except Exception as e:
            raise Exception(f"Failed to get datasets: {str(e)}")
    
    def add_dataset(self, dataset_name: str, template: str, 
                   recursive: str = 'no', **kwargs) -> None:
        """
        Add a dataset to sanoid configuration
        
        Args:
            dataset_name: Name of the ZFS dataset (e.g., tank/data)
            template: Template to use (e.g., production, backup)
            recursive: Whether to include child datasets (yes/no/zfs)
            **kwargs: Additional configuration options
        """
        try:
            config = configparser.ConfigParser()
            config.read(self.config_path)
            
            # Add or update the dataset section
            if not config.has_section(dataset_name):
                config.add_section(dataset_name)
            
            config.set(dataset_name, 'use_template', template)
            config.set(dataset_name, 'recursive', recursive)
            
            # Add any additional options
            for key, value in kwargs.items():
                config.set(dataset_name, key, str(value))
            
            self._write_config(config)
                
        except Exception as e:
            raise Exception(f"Failed to add dataset: {str(e)}")
    
    def update_dataset(self, dataset_name: str, settings: Dict[str, str]) -> None:
        """
        Update settings for an existing dataset
        
        Args:
            dataset_name: Name of the dataset
            settings: Dictionary of settings to update
        """
        try:
            config = configparser.ConfigParser()
            config.read(self.config_path)
            
            if not config.has_section(dataset_name):
                raise Exception(f"Dataset {dataset_name} not found in configuration")
            
            for key, value in settings.items():
                config.set(dataset_name, key, str(value))
            
            self._write_config(config)
                
        except Exception as e:
            raise Exception(f"Failed to update dataset: {str(e)}")
    
    def remove_dataset(self, dataset_name: str) -> None:
        """
        Remove a dataset from sanoid configuration
        
        Args:
            dataset_name: Name of the dataset to remove
        """
        try:
            config = configparser.ConfigParser()
            config.read(self.config_path)
            
            if not config.has_section(dataset_name):
                raise Exception(f"Dataset {dataset_name} not found in configuration")
            
            config.remove_section(dataset_name)
            
            self._write_config(config)
                
        except Exception as e:
            raise Exception(f"Failed to remove dataset: {str(e)}")
    
    def create_template(self, template_name: str, settings: Dict[str, Any]) -> None:
        """
        Create a new snapshot policy template
        
        Args:
            template_name: Name for the template (without template_ prefix)
            settings: Dictionary of template settings
        """
        try:
            config = configparser.ConfigParser()
            config.read(self.config_path)
            
            section_name = f"template_{template_name}"
            
            if config.has_section(section_name):
                raise Exception(f"Template {template_name} already exists")
            
            config.add_section(section_name)
            
            for key, value in settings.items():
                config.set(section_name, key, str(value))
            
            self._write_config(config)
                
        except Exception as e:
            raise Exception(f"Failed to create template: {str(e)}")
    
    def update_template(self, template_name: str, settings: Dict[str, Any]) -> None:
        """
        Update an existing template
        
        Args:
            template_name: Name of the template (with or without template_ prefix)
            settings: Dictionary of settings to update
        """
        try:
            config = configparser.ConfigParser()
            config.read(self.config_path)
            
            # Handle both template_name and name formats
            section_name = template_name if template_name.startswith('template_') else f"template_{template_name}"
            
            if not config.has_section(section_name):
                raise Exception(f"Template {template_name} not found")
            
            for key, value in settings.items():
                config.set(section_name, key, str(value))
            
            self._write_config(config)
                
        except Exception as e:
            raise Exception(f"Failed to update template: {str(e)}")
    
    def delete_template(self, template_name: str) -> None:
        """
        Delete a template
        
        Args:
            template_name: Name of the template to delete
        """
        try:
            config = configparser.ConfigParser()
            config.read(self.config_path)
            
            section_name = template_name if template_name.startswith('template_') else f"template_s{template_name}"
            
            if not config.has_section(section_name):
                raise Exception(f"Template {template_name} not found")
            
            config.remove_section(section_name)
            
            self._write_config(config)
                
        except Exception as e:
            raise Exception(f"Failed to delete template: {str(e)}")
    
    def run_sanoid(self, take_snapshots: bool = True, prune_snapshots: bool = False,
                   verbose: bool = False, debug: bool = False) -> Dict[str, Any]:
        """
        Run sanoid manually.
        
        Uses the discovered full binary path to avoid 'not found' errors
        in restricted PATH environments (e.g. FreeBSD rc.d services).
        
        Args:
            take_snapshots: Take snapshots according to policy
            prune_snapshots: Prune snapshots according to policy
            verbose: Enable verbose output
            debug: Enable debug output
            
        Returns:
            Dictionary with execution results
        """
        try:
            # Re-discover path if not cached (in case installed after startup)
            if not self.sanoid_path:
                self.sanoid_path = self._find_sanoid_path()
            
            if not self.sanoid_path:
                raise Exception("sanoid binary not found. Install sanoid and restart WebZFS.")
            
            # Use the discovered full path instead of bare 'sanoid'
            cmd = [self.sanoid_path]
            
            if take_snapshots:
                cmd.append('--take-snapshots')
            
            if prune_snapshots:
                cmd.append('--prune-snapshots')
            
            if verbose:
                cmd.append('--verbose')
            
            if debug:
                cmd.append('--debug')
            
            # Use run_privileged_command to handle sudo on Linux
            result = run_privileged_command(cmd, check=False)
            
            return {
                'success': result.returncode == 0,
                'returncode': result.returncode,
                'stdout': result.stdout,
                'stderr': result.stderr
            }
            
        except Exception as e:
            raise Exception(f"Failed to run sanoid: {str(e)}")
    
    def run_cron(self) -> subprocess.CompletedProcess:
        """
        Run 'sanoid --cron' one time. The scheduled task calls this.

        Sanoid takes the snapshots that are due and prunes the snapshots
        that are expired. TZ is set to UTC, as the Sanoid documentation
        recommends, so that a daylight saving time change does not cause
        snapshot name collisions.

        Returns:
            The completed process. The caller examines returncode.
        """
        if not self.sanoid_path:
            self.sanoid_path = self._find_sanoid_path()

        if not self.sanoid_path:
            raise Exception("sanoid binary not found")

        environment = dict(os.environ)
        environment['TZ'] = 'UTC'
        environment['PATH'] = f"{environment.get('PATH', '/usr/bin:/bin')}:{self.EXTRA_PATH}"

        return run_privileged_command(
            [self.sanoid_path, '--cron'],
            check=False,
            env=environment,
        )

    @staticmethod
    def _has_sanoid_cron_line(text: str) -> bool:
        """Return True if cron text contains an active line that runs Sanoid."""
        for line in text.splitlines():
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            if re.search(r'\bsanoid\b', line) and (
                '--cron' in line or '--take-snapshots' in line
            ):
                return True
        return False

    def find_external_schedule(self) -> str:
        """
        Find a Sanoid schedule that WebZFS does not manage.

        Checks the systemd timer from the Sanoid package (Linux), the
        system cron files, and the root crontab outside the WebZFS block
        (BSD). WebZFS must not add its own schedule when one of these is
        present, because Sanoid would then be run by two schedulers.

        Returns:
            A short description of the schedule, or an empty string.
        """
        if is_linux():
            try:
                result = subprocess.run(
                    ['systemctl', 'is-enabled', 'sanoid.timer'],
                    capture_output=True,
                    text=True,
                    timeout=10
                )
                if result.stdout.strip() == 'enabled':
                    return "systemd timer sanoid.timer"
            except Exception:
                pass

        cron_files = [Path(path) for path in self.EXTERNAL_CRON_FILES]
        for directory in self.EXTERNAL_CRON_DIRS:
            try:
                cron_files.extend(sorted(Path(directory).iterdir()))
            except OSError:
                continue

        for cron_file in cron_files:
            try:
                if not cron_file.is_file():
                    continue
                text = cron_file.read_text(errors='replace')
            except OSError:
                continue
            if self._has_sanoid_cron_line(text):
                return f"cron file {cron_file}"

        if is_bsd():
            # Deferred import: job_scheduler imports this module.
            from services.job_scheduler import TaskScheduler
            if self._has_sanoid_cron_line(TaskScheduler().unmanaged_crontab_text()):
                return "root crontab"

        return ""

    def get_schedule_state(self) -> Dict[str, str]:
        """
        Report how 'sanoid --cron' is scheduled on this system.

        Returns:
            Dictionary with a state and a detail text. The states are:
            external  a schedule outside WebZFS runs Sanoid
            managed   WebZFS must schedule Sanoid
            inactive  no schedule is necessary
        """
        external = self.find_external_schedule()
        if external:
            return {'state': 'external', 'detail': external}

        if not self.sanoid_path:
            self.sanoid_path = self._find_sanoid_path()
        if not self.sanoid_path:
            return {'state': 'inactive', 'detail': 'Sanoid is not installed'}

        try:
            datasets = self.get_datasets()
        except Exception:
            return {'state': 'inactive', 'detail': 'The Sanoid configuration cannot be read'}
        if not datasets:
            return {'state': 'inactive', 'detail': 'No datasets are configured'}

        return {'state': 'managed', 'detail': self.CRON_SCHEDULE}

    def _missing_defaults_path(self) -> str:
        """
        Return the path of sanoid.defaults.conf if it is necessary and absent.

        Only NetBSD is checked. There the administrator installs Sanoid
        from source and must copy the defaults file, and Sanoid stops
        without it. The packages on Linux and FreeBSD supply the file.
        """
        if not is_netbsd():
            return ""
        defaults_path = self.config_path.parent / "sanoid.defaults.conf"
        return "" if defaults_path.exists() else str(defaults_path)

    def check_sanoid_status(self) -> Dict[str, Any]:
        """
        Check if sanoid is installed and get its status.
        
        Uses the path discovered at init time. If not found at init,
        re-checks in case sanoid was installed after service start.
        
        Returns:
            Dictionary with sanoid status information
        """
        try:
            # Re-discover if not found at init (in case installed after startup)
            sanoid_path = self.sanoid_path
            if not sanoid_path:
                sanoid_path = self._find_sanoid_path()
                if sanoid_path:
                    self.sanoid_path = sanoid_path
            
            if not sanoid_path:
                return {
                    'installed': False,
                    'path': None,
                    'version': None,
                    'config_exists': False
                }
            
            # Try to get version using the found path
            try:
                version_result = subprocess.run(
                    [sanoid_path, '--version'],
                    capture_output=True,
                    text=True,
                    timeout=5
                )
                version = version_result.stdout.strip() if version_result.returncode == 0 else 'unknown'
            except Exception:
                version = 'unknown'
            
            return {
                'installed': True,
                'path': sanoid_path,
                'version': version,
                'config_exists': self.config_path.exists(),
                'config_path': str(self.config_path),
                'defaults_missing_path': self._missing_defaults_path()
            }
            
        except Exception as e:
            raise Exception(f"Failed to check sanoid status: {str(e)}")
    
    def validate_config(self) -> Dict[str, Any]:
        """
        Validate the sanoid configuration
        
        Returns:
            Dictionary with validation results
        """
        try:
            # Try to parse the config
            config = configparser.ConfigParser()
            config.read(self.config_path)
            
            errors = []
            warnings = []
            
            # Check for common issues
            dataset_sections = [s for s in config.sections() if not s.startswith('template_')]
            template_sections = [s for s in config.sections() if s.startswith('template_')]
            
            if not dataset_sections:
                warnings.append("No datasets configured")
            
            if not template_sections:
                warnings.append("No templates defined")
            
            # Check that datasets reference valid templates
            for dataset in dataset_sections:
                if config.has_option(dataset, 'use_template'):
                    templates = config.get(dataset, 'use_template').split(',')
                    for template in templates:
                        template = template.strip()
                        template_section = f"template_{template}" if not template.startswith('template_') else template
                        if template_section not in config.sections():
                            errors.append(f"Dataset '{dataset}' references non-existent template '{template}'")
            
            return {
                'valid': len(errors) == 0,
                'errors': errors,
                'warnings': warnings,
                'dataset_count': len(dataset_sections),
                'template_count': len(template_sections)
            }
            
        except Exception as e:
            return {
                'valid': False,
                'errors': [f"Failed to parse configuration: {str(e)}"],
                'warnings': [],
                'dataset_count': 0,
                'template_count': 0
            }
