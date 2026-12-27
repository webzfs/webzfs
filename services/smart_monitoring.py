"""
SMART Disk Monitoring Service
Handles SMART data retrieval, test scheduling, and smartd integration
"""
import subprocess
import shutil
import re
import json
from typing import List, Dict, Any, Optional
from datetime import datetime
from pathlib import Path

from services import freebsd_nvme, smartd
from services.utils import is_freebsd, is_netbsd, run_privileged_command

# Sentinel stored in the disk field of a scheduled test to mean "every
# disk present at run time". A sentinel is used rather than expanding the
# disk list at creation time so that disks added later are covered, and so
# a fleet of 20 disks is one schedule instead of 20.
ALL_DISKS = '__all__'


class SMARTMonitoringService:
    """Service for SMART disk monitoring and management"""
    
    # Common paths where smartctl may be installed across platforms
    COMMON_PATHS = [
        '/usr/sbin/smartctl',
        '/usr/bin/smartctl',
        '/usr/local/sbin/smartctl',
        '/usr/local/bin/smartctl',
    ]
    
    def __init__(self, data_dir: Optional[str] = None):
        """Initialize SMART monitoring service"""
        if data_dir:
            self.data_dir = Path(data_dir)
        else:
            home = Path.home()
            self.data_dir = home / '.config' / 'webzfs'
        
        self.scheduled_tests_file = self.data_dir / 'smart_scheduled_tests.json'
        self.test_history_file = self.data_dir / 'smart_test_history.json'
        
        self._ensure_data_directory()
        self._initialize_files()
        
        self.smartctl_path = self._find_smartctl_path()
    
    def _find_smartctl_path(self) -> Optional[str]:
        """
        Find the smartctl binary path.
        
        Tries shutil.which() first (respects PATH), then falls back to
        checking common installation paths. This ensures smartctl is found
        even in restricted PATH environments like FreeBSD rc.d services.
        
        Returns:
            Full path to the smartctl binary, or None if not found.
        """
        # Try which first (works if smartctl is in PATH)
        path = shutil.which('smartctl')
        if path:
            return path
        
        # Fall back to checking common paths
        for common_path in self.COMMON_PATHS:
            if Path(common_path).exists():
                return common_path
        
        return None
    
    def _get_smartctl_cmd(self) -> str:
        """
        Get the smartctl binary path, re-discovering if needed.
        
        Raises Exception if smartctl cannot be found anywhere.
        
        Returns:
            Full path to the smartctl binary.
        """
        if not self.smartctl_path:
            self.smartctl_path = self._find_smartctl_path()
        if not self.smartctl_path:
            raise Exception("smartctl not found. Install smartmontools package.")
        return self.smartctl_path
    
    def _ensure_data_directory(self) -> None:
        """Ensure the data directory exists"""
        self.data_dir.mkdir(parents=True, exist_ok=True)
    
    def _initialize_files(self) -> None:
        """Initialize data files if they don't exist"""
        if not self.scheduled_tests_file.exists():
            self._write_json(self.scheduled_tests_file, {})
        
        if not self.test_history_file.exists():
            self._write_json(self.test_history_file, {'history': []})
    
    def _read_json(self, file_path: Path) -> Dict[str, Any]:
        """Read JSON file with error handling"""
        try:
            with open(file_path, 'r') as f:
                return json.load(f)
        except (FileNotFoundError, json.JSONDecodeError):
            return {}
    
    def _write_json(self, file_path: Path, data: Dict[str, Any]) -> None:
        """Write JSON file atomically.

        Uses a unique temp file via tempfile.mkstemp so concurrent workers
        do not collide on a shared temp name during startup initialization.
        """
        import os
        import tempfile
        fd, temp_name = tempfile.mkstemp(dir=str(file_path.parent), suffix='.tmp')
        try:
            with os.fdopen(fd, 'w') as f:
                json.dump(data, f, indent=2)
            os.replace(temp_name, file_path)
        except BaseException:
            if os.path.exists(temp_name):
                os.unlink(temp_name)
            raise

    
    def list_disks(self) -> List[Dict[str, Any]]:
        """
        List all available disks with SMART capability
        
        Returns:
            List of disk information dictionaries
        """
        try:
            smartctl = self._get_smartctl_cmd()
            disks = []
            result = run_privileged_command([smartctl, '--scan', '-j'], check=False)
            try:
                devices = json.loads(result.stdout).get('devices', [])
            except json.JSONDecodeError:
                devices = []

            if not devices:
                result = run_privileged_command([smartctl, '--scan'])
                devices = [
                    {'name': line.split()[0]}
                    for line in result.stdout.strip().split('\n')
                    if line
                ]

            for device in devices:
                disk_path = device.get('name')
                if not disk_path:
                    continue
                if freebsd_nvme.is_nvme_disk(disk_path):
                    # FreeBSD lists nda/nvd disks as SCSI devices it cannot
                    # read; the drive is reported as /dev/nvmeN (issue 306).
                    continue

                info = self._get_basic_disk_info(disk_path)
                disks.append({
                    'path': disk_path,
                    'name': disk_path.split('/')[-1],
                    'model': info.get('model', 'Unknown'),
                    'serial': info.get('serial', 'Unknown'),
                    'smart_enabled': info.get('smart_enabled', False),
                    'smart_available': info.get('smart_available', False)
                })

            return disks
            
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to list disks: {e.stderr}")
    
    def get_smart_data(self, disk: str) -> Dict[str, Any]:
        """
        Get complete SMART data for a disk
        
        Args:
            disk: Disk path (e.g., /dev/sda)
            
        Returns:
            Dictionary with complete SMART data
        """
        try:
            smartctl = self._get_smartctl_cmd()
            result = run_privileged_command(
                [smartctl, '-a', disk],
                check=False  # Some info available even on error
            )

            info = self._parse_device_info(result.stdout)
            if self._is_nvme_output(result.stdout):
                # NVMe text output has no "SMART support is" line, and other
                # lines look like the firmware and capacity (issue 329).
                info = self._get_basic_disk_info(disk) or info

            return {
                'disk': disk,
                'timestamp': datetime.now().isoformat(),
                'raw_output': result.stdout,
                'return_code': result.returncode,
                'health': self._extract_health(result.stdout),
                'attributes': self._parse_smart_attributes(result.stdout),
                'info': info,
                'test_log': self._parse_test_log(result.stdout),
                'error_log': self._parse_error_log(result.stdout)
            }
            
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to get SMART data: {e.stderr}")
    
    def get_smart_health(self, disk: str) -> Dict[str, str]:
        """
        Get SMART health status (quick check)
        
        Args:
            disk: Disk path
            
        Returns:
            Health status dictionary
        """
        try:
            smartctl = self._get_smartctl_cmd()
            result = run_privileged_command(
                [smartctl, '-H', '-j', disk],
                check=False
            )

            try:
                passed = json.loads(result.stdout).get('smart_status', {}).get('passed')
            except json.JSONDecodeError:
                passed = None

            if passed is True:
                health = 'PASSED'
            elif passed is False:
                health = 'FAILED'
            else:
                health = self._extract_health(result.stdout)
            
            return {
                'disk': disk,
                'health': health,
                'timestamp': datetime.now().isoformat()
            }
            
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to get health status: {e.stderr}")
    
    def get_smart_attributes(self, disk: str) -> List[Dict[str, Any]]:
        """
        Get SMART attributes for a disk
        
        Args:
            disk: Disk path
            
        Returns:
            List of SMART attributes
        """
        try:
            smartctl = self._get_smartctl_cmd()
            result = run_privileged_command(
                [smartctl, '-A', disk],
                check=False
            )
            
            return self._parse_smart_attributes(result.stdout)
            
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to get SMART attributes: {e.stderr}")
    
    def get_disk_info(self, disk: str) -> Dict[str, Any]:
        """
        Get basic disk information
        
        Args:
            disk: Disk path
            
        Returns:
            Disk information dictionary
        """
        try:
            return self._get_basic_disk_info(disk)
            
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to get disk info: {e.stderr}")
    
    def start_short_test(self, disk: str) -> Dict[str, str]:
        """
        Start SMART short self-test
        
        Args:
            disk: Disk path
            
        Returns:
            Test start confirmation
        """
        try:
            smartctl = self._get_smartctl_cmd()
            result = run_privileged_command(
                [smartctl, '-t', 'short', disk]
            )
            
            return {
                'status': 'started',
                'disk': disk,
                'test_type': 'short',
                'message': result.stdout.strip(),
                'timestamp': datetime.now().isoformat()
            }
            
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to start short test: {e.stderr}")
    
    def start_long_test(self, disk: str) -> Dict[str, str]:
        """
        Start SMART long self-test
        
        Args:
            disk: Disk path
            
        Returns:
            Test start confirmation
        """
        try:
            smartctl = self._get_smartctl_cmd()
            result = run_privileged_command(
                [smartctl, '-t', 'long', disk]
            )
            
            return {
                'status': 'started',
                'disk': disk,
                'test_type': 'long',
                'message': result.stdout.strip(),
                'timestamp': datetime.now().isoformat()
            }
            
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to start long test: {e.stderr}")
    
    def get_test_status(self, disk: str) -> Dict[str, Any]:
        """
        Get current test status and history
        
        Args:
            disk: Disk path
            
        Returns:
            Test status and history
        """
        try:
            smartctl = self._get_smartctl_cmd()
            result = run_privileged_command(
                [smartctl, '-a', disk],
                check=False
            )
            
            # Check for running test
            running_test = None
            for line in result.stdout.split('\n'):
                if 'Self-test execution status' in line:
                    if 'in progress' in line.lower():
                        # Extract progress percentage
                        match = re.search(r'(\d+)%', line)
                        running_test = {
                            'status': 'in_progress',
                            'progress': match.group(1) if match else '0',
                            'info': line.strip()
                        }
            
            # Get test history
            test_log = self._parse_test_log(result.stdout)
            
            return {
                'disk': disk,
                'running_test': running_test,
                'test_history': test_log
            }
            
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to get test status: {e.stderr}")
    
    def abort_test(self, disk: str) -> None:
        """
        Abort running SMART test
        
        Args:
            disk: Disk path
        """
        try:
            smartctl = self._get_smartctl_cmd()
            run_privileged_command([smartctl, '-X', disk])
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to abort test: {e.stderr}")
    
    def get_error_log(self, disk: str) -> List[Dict[str, Any]]:
        """
        Get SMART error log
        
        Args:
            disk: Disk path
            
        Returns:
            List of error log entries
        """
        try:
            smartctl = self._get_smartctl_cmd()
            result = run_privileged_command(
                [smartctl, '-l', 'error', disk],
                check=False
            )
            
            return self._parse_error_log(result.stdout)
            
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to get error log: {e.stderr}")
    
    def get_temperature(self, disk: str) -> Dict[str, Any]:
        """
        Get current disk temperature
        
        Args:
            disk: Disk path
            
        Returns:
            Temperature information
        """
        try:
            smartctl = self._get_smartctl_cmd()
            result = run_privileged_command(
                [smartctl, '-A', disk],
                check=False
            )
            
            temp = None
            is_nvme = self._is_nvme_output(result.stdout)
            for line in result.stdout.split('\n'):
                if is_nvme and line.startswith('Temperature:'):
                    match = re.search(r'\d+', line)
                    if match:
                        temp = match.group()
                    break
                if 'Temperature_Celsius' in line or 'Airflow_Temperature' in line:
                    parts = line.split()
                    if len(parts) >= 10:
                        temp = parts[9]
                        break
                if 'Current Drive Temperature:' in line:
                    match = re.search(r'\d+', line.split(':', 1)[1])
                    if match:
                        temp = match.group()
                        break
            
            return {
                'disk': disk,
                'temperature': temp,
                'unit': 'Celsius',
                'timestamp': datetime.now().isoformat()
            }
            
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to get temperature: {e.stderr}")
    
    def enable_smart(self, disk: str) -> None:
        """Enable SMART on a disk"""
        try:
            smartctl = self._get_smartctl_cmd()
            run_privileged_command([smartctl, '-s', 'on', disk])
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to enable SMART: {e.stderr}")
    
    def disable_smart(self, disk: str) -> None:
        """Disable SMART on a disk"""
        try:
            smartctl = self._get_smartctl_cmd()
            run_privileged_command([smartctl, '-s', 'off', disk])
        except subprocess.CalledProcessError as e:
            raise Exception(f"Failed to disable SMART: {e.stderr}")
    
    # Smartd Integration
    
    # Paths, privileged writes and service commands live in
    # services/smartd.py so this service and the health analysis agree.

    def get_smartd_config_info(self) -> Dict[str, Any]:
        """
        Get smartd.conf and where it lives on this platform.

        Returns:
            path: the file smartd reads on this platform
            exists: False when the file has not been created yet
            content: file content, empty when the file does not exist
            stale_path: /etc/smartd.conf when it exists on a platform
                where smartd does not read it, otherwise None
            sample_path: packaged sample file, if installed
        """
        config_path = smartd.get_smartd_config_path()
        try:
            content = smartd.read_smartd_config()
        except Exception as e:
            raise Exception(f"Failed to read {config_path}: {str(e)}")
        stale_path = smartd.get_stale_smartd_config_path()
        sample_path = smartd.get_smartd_sample_path()
        return {
            'path': str(config_path),
            'exists': content is not None,
            'content': content or '',
            'stale_path': str(stale_path) if stale_path else None,
            'sample_path': str(sample_path) if sample_path else None,
        }

    def get_smartd_config(self) -> str:
        """Get current smartd.conf content, empty if the file is missing"""
        return self.get_smartd_config_info()['content']

    def update_smartd_config(self, config: str) -> None:
        """Update smartd.conf configuration"""
        smartd.write_smartd_config(config)

    def get_smartd_status(self) -> Dict[str, Any]:
        """Get smartd daemon status"""
        return smartd.get_smartd_status()

    def restart_smartd(self) -> None:
        """Restart smartd daemon"""
        smartd.restart_smartd()

    # Scheduled Tests
    
    def list_scheduled_tests(self) -> List[Dict[str, Any]]:
        """List all scheduled SMART tests"""
        data = self._read_json(self.scheduled_tests_file)
        return list(data.values())
    
    def create_scheduled_test(
        self,
        disk: str,
        test_type: str,
        schedule: str,
        enabled: bool = True
    ) -> str:
        """Create a scheduled SMART test"""
        import uuid
        schedule_id = str(uuid.uuid4())
        
        data = self._read_json(self.scheduled_tests_file)
        data[schedule_id] = {
            'id': schedule_id,
            'disk': disk,
            'test_type': test_type,
            'schedule': schedule,
            'enabled': enabled,
            'last_run': None,
            'last_status': None,
            'next_run': None,
            'created_at': datetime.now().isoformat()
        }
        self._write_json(self.scheduled_tests_file, data)
        
        return schedule_id
    
    def get_scheduled_test(self, schedule_id: str) -> Optional[Dict[str, Any]]:
        """Get a single scheduled SMART test by ID"""
        data = self._read_json(self.scheduled_tests_file)
        return data.get(schedule_id)
    
    def update_scheduled_test_status(
        self,
        schedule_id: str,
        last_run: Optional[str] = None,
        last_status: Optional[str] = None,
        next_run: Optional[str] = None
    ) -> None:
        """Record the outcome of a scheduled test run.

        Called by services/task_runner.py after the OS scheduler fires
        the test, and by the Run Now action in the scheduling UI.
        """
        data = self._read_json(self.scheduled_tests_file)
        
        if schedule_id not in data:
            return
        
        if last_run is not None:
            data[schedule_id]['last_run'] = last_run
        if last_status is not None:
            data[schedule_id]['last_status'] = last_status
        if next_run is not None:
            data[schedule_id]['next_run'] = next_run
        
        self._write_json(self.scheduled_tests_file, data)
    
    def update_scheduled_test(self, schedule_id: str, **updates) -> None:
        """Update a scheduled test"""
        data = self._read_json(self.scheduled_tests_file)
        
        if schedule_id not in data:
            raise KeyError(f"Schedule {schedule_id} not found")
        
        data[schedule_id].update(updates)
        data[schedule_id]['updated_at'] = datetime.now().isoformat()
        self._write_json(self.scheduled_tests_file, data)
    
    def delete_scheduled_test(self, schedule_id: str) -> None:
        """Delete a scheduled test"""
        data = self._read_json(self.scheduled_tests_file)
        
        if schedule_id not in data:
            raise KeyError(f"Schedule {schedule_id} not found")
        
        del data[schedule_id]
        self._write_json(self.scheduled_tests_file, data)
    
    def get_test_history(
        self,
        disk: Optional[str] = None,
        limit: int = 100
    ) -> List[Dict[str, Any]]:
        """Get SMART test execution history"""
        data = self._read_json(self.test_history_file)
        history = data.get('history', [])
        
        if disk:
            history = [h for h in history if h.get('disk') == disk]
        
        return history[-limit:]
    
    def add_test_to_history(self, disk: str, test_type: str, status: str, **details) -> None:
        """Add a test result to history"""
        data = self._read_json(self.test_history_file)
        
        if 'history' not in data:
            data['history'] = []
        
        data['history'].append({
            'disk': disk,
            'test_type': test_type,
            'status': status,
            'timestamp': datetime.now().isoformat(),
            **details
        })
        
        # Keep only last 1000 entries
        data['history'] = data['history'][-1000:]
        
        self._write_json(self.test_history_file, data)
    
    # Private helper methods
    
    def _get_basic_disk_info(self, disk: str) -> Dict[str, Any]:
        """Get basic disk information"""
        try:
            smartctl = self._get_smartctl_cmd()
            result = run_privileged_command(
                [smartctl, '-i', '-j', disk],
                check=False
            )
            try:
                return self._parse_device_info_json(json.loads(result.stdout))
            except json.JSONDecodeError:
                result = run_privileged_command(
                    [smartctl, '-i', disk],
                    check=False
                )
                return self._parse_device_info(result.stdout)
        except:
            return {}
    
    def _extract_health(self, output: str) -> str:
        """Extract health status from smartctl output"""
        for line in output.split('\n'):
            if 'SMART overall-health' in line or 'SMART Health Status' in line:
                value = line.split(':', 1)[-1].strip().upper()
                if 'PASSED' in value or value in {'OK', 'GOOD'}:
                    return 'PASSED'
                elif 'FAILED' in value:
                    return 'FAILED'
        return 'UNKNOWN'

    def _parse_device_info_json(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """Parse device information from smartctl JSON output."""
        info: Dict[str, Any] = {}

        model = data.get('model_name')
        if not model:
            model = ' '.join(
                value for value in (
                    data.get('scsi_vendor'),
                    data.get('scsi_product'),
                ) if value
            )
        if model:
            info['model'] = model

        if data.get('serial_number'):
            info['serial'] = data['serial_number']
        if data.get('firmware_version') or data.get('scsi_revision'):
            info['firmware'] = data.get('firmware_version') or data['scsi_revision']

        capacity = data.get('user_capacity', {}).get('bytes')
        if capacity is not None:
            info['capacity'] = f'{capacity:,} bytes'

        smart_support = data.get('smart_support', {})
        if 'available' in smart_support:
            info['smart_available'] = smart_support['available']
        if 'enabled' in smart_support:
            info['smart_enabled'] = smart_support['enabled']

        if data.get('device', {}).get('protocol') == 'NVMe':
            info['is_nvme'] = True
            if 'model_name' in data:
                # The NVMe health log is always on. Set the state here if the
                # smartctl version does not report smart_support for NVMe.
                info.setdefault('smart_available', True)
                info.setdefault('smart_enabled', True)

        return info

    def _is_nvme_output(self, output: str) -> bool:
        """Return True if smartctl text output is in the NVMe format.

        This includes NVMe drives in USB enclosures, which have a /dev/sdX name.
        """
        return re.search(
            r'^(NVMe Version:|SMART/Health Information \(NVMe Log)',
            output,
            re.MULTILINE,
        ) is not None

    def _parse_smart_attributes(self, output: str) -> List[Dict[str, Any]]:
        """Parse SMART attributes table"""
        attributes = []
        in_attributes = False
        
        for line in output.split('\n'):
            if 'ID# ATTRIBUTE_NAME' in line:
                in_attributes = True
                continue
            
            if in_attributes and line.strip():
                # Parse attribute line
                parts = line.split()
                if len(parts) >= 10 and parts[0].isdigit():
                    attributes.append({
                        'id': parts[0],
                        'name': parts[1],
                        'flag': parts[2],
                        'value': parts[3],
                        'worst': parts[4],
                        'thresh': parts[5],
                        'type': parts[6],
                        'updated': parts[7],
                        'when_failed': parts[8],
                        'raw_value': ' '.join(parts[9:]),
                        'source': 'ata'
                    })

        if attributes:
            return attributes

        if self._is_nvme_output(output):
            return self._parse_nvme_smart_data(output)

        return self._parse_scsi_smart_data(output)

    def _parse_nvme_smart_data(self, output: str) -> List[Dict[str, Any]]:
        """Parse the health information log reported by NVMe drives."""
        attributes = []
        in_health_log = False

        for line in output.split('\n'):
            if line.startswith('SMART/Health Information (NVMe Log'):
                in_health_log = True
                continue
            if not in_health_log:
                continue
            if ':' not in line:
                # A blank line ends the health information section.
                break

            name, value = line.split(':', 1)
            value = value.strip()
            attributes.append({
                'id': 'NVMe',
                'name': ' '.join(name.split()),
                'flag': '-',
                'value': value,
                'worst': '-',
                'thresh': '-',
                'type': 'NVMe',
                'updated': 'N/A',
                'when_failed': '-',
                'raw_value': value,
                'source': 'nvme',
            })

        return attributes

    def _parse_scsi_smart_data(self, output: str) -> List[Dict[str, Any]]:
        """Parse the SMART values reported by SCSI/SAS drives."""
        field_names = (
            'Accumulated load-unload cycles',
            'Accumulated power on time, hours:minutes',
            'Accumulated start-stop cycles',
            'Current Drive Temperature',
            'Drive Trip Temperature',
            'Elements in grown defect list',
            'Manufactured in week',
            'Specified cycle count over device lifetime',
            'Specified load-unload count over device lifetime',
        )
        attributes = []

        for line in output.split('\n'):
            line = line.strip()
            name = None
            value = None
            for field_name in field_names:
                if line.startswith(f'{field_name}:'):
                    name = field_name
                    value = line[len(field_name) + 1:].strip()
                    break
                if field_name in {
                    'Accumulated power on time, hours:minutes',
                    'Manufactured in week',
                } and line.startswith(f'{field_name} '):
                    name = field_name
                    value = line[len(field_name):].strip()
                    break

            if not name or not value:
                continue

            attributes.append({
                'id': 'SCSI',
                'name': name,
                'flag': '-',
                'value': value,
                'worst': '-',
                'thresh': '-',
                'type': 'SCSI',
                'updated': 'N/A',
                'when_failed': '-',
                'raw_value': value,
                'source': 'scsi',
            })

        return attributes
    
    def _parse_device_info(self, output: str) -> Dict[str, Any]:
        """Parse device information from smartctl output"""
        info = {}
        vendor = None
        product = None
        
        for line in output.split('\n'):
            if ':' in line:
                key, value = line.split(':', 1)
                key = key.strip().lower().replace(' ', '_')
                value = value.strip()
                
                if 'model' in key:
                    info['model'] = value
                elif key == 'vendor':
                    vendor = value
                elif key == 'product':
                    product = value
                elif 'serial' in key:
                    info['serial'] = value
                elif 'capacity' in key:
                    # Do not match "size": sector and block size lines come
                    # after the capacity line and would replace it.
                    info.setdefault('capacity', value)
                elif 'firmware' in key:
                    info['firmware'] = value
                elif 'smart_support' in key:
                    if 'Available' in value:
                        info['smart_available'] = True
                    elif 'Enabled' in value:
                        info['smart_enabled'] = True

        if 'model' not in info and product:
            info['model'] = ' '.join(value for value in (vendor, product) if value)

        return info
    
    def _parse_test_log(self, output: str) -> List[Dict[str, Any]]:
        """Parse SMART self-test log"""
        if self._is_nvme_output(output):
            return self._parse_nvme_test_log(output)

        tests = []
        in_log = False
        
        for line in output.split('\n'):
            # Skip execution status line
            if 'Self-test execution status' in line:
                continue
            
            # Detect start of log table header
            if 'Num' in line and 'Test_Description' in line and 'Status' in line:
                in_log = True
                continue
            
            # Parse test entries if we're in the log section
            if in_log and line.strip():
                # Check if line starts with "# <number>"
                if line.strip().startswith('#'):
                    # Use regex to parse the line more accurately
                    # Format: # 1  Short offline       Completed without error       00%       792         -
                    match = re.match(r'#\s*(\d+)\s+(\S+(?:\s+\S+)?)\s+(.*?)\s+(\d+%)\s+(\d+)\s+(.*)$', line.strip())
                    if match:
                        tests.append({
                            'num': match.group(1),
                            'description': match.group(2).strip(),
                            'status': match.group(3).strip(),
                            'remaining': match.group(4).strip(),
                            'lifetime': match.group(5).strip(),
                            'lba_of_error': match.group(6).strip() if match.group(6).strip() else '-'
                        })
                elif not any(word in line for word in ['Num', 'Description', '===', '---']):
                    # Stop parsing if we hit something that's not a test entry
                    break
        
        return tests
    
    def _parse_nvme_test_log(self, output: str) -> List[Dict[str, Any]]:
        """Parse the self-test log reported by NVMe drives."""
        tests = []
        in_log = False

        for line in output.split('\n'):
            if line.startswith('Num') and 'Test_Description' in line:
                in_log = True
                continue
            if not in_log:
                continue

            # Format: 0   Short   Completed without error   12282   -   -   -   -   -
            match = re.match(r'\s*(\d+)\s+(\S.*?)\s{2,}(\S.*?)\s+(\d+)\s+(\S+)', line)
            if not match:
                break
            tests.append({
                'num': match.group(1),
                'description': match.group(2),
                'status': match.group(3),
                'remaining': '-',
                'lifetime': match.group(4),
                'lba_of_error': match.group(5),
            })

        return tests

    def _parse_error_log(self, output: str) -> List[Dict[str, Any]]:
        """Parse SMART error log"""
        errors = []
        
        if 'No Errors Logged' in output:
            return errors
        
        # Simple parsing - would be more sophisticated in production
        for line in output.split('\n'):
            if 'Error' in line and line.strip():
                errors.append({'message': line.strip()})
        
        return errors
