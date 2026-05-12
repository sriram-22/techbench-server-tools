#!/usr/bin/env python3
"""
UNIVERSAL SERVICE MANAGER (DJANGO + KAFKA)
-----------------------------------------
- Reads servers_config.json
- For each server:
    * Checks WiFi (best-effort)
    * Checks SSH reachability
    * For Django:
        - Checks app port
        - Can start runserver via venv python
    * For Kafka:
        - Runs docker compose down/up
        - Checks Kafka port with retries

- Designed for Windows clients connecting to Linux servers via SSH.
- Beautiful colored output & summary.
"""

import json
import os
import platform
import subprocess
import socket
import sys
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple


def resource_path(relative_path: str) -> str:
    """
    Get absolute path to resource, works for dev and for PyInstaller bundle.
    """
    if hasattr(sys, "_MEIPASS"):
        # Running from PyInstaller bundle
        base_path = sys._MEIPASS
    else:
        # Running from source
        base_path = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(base_path, relative_path)

try:
    import paramiko  # pip install paramiko
except ImportError:
    print("❌ Missing dependency: paramiko")
    print("   Install it with: pip install paramiko")
    sys.exit(1)

try:
    from colorama import init as colorama_init, Fore, Style
except ImportError:
    print("❌ Missing dependency: colorama")
    print("   Install it with: pip install colorama")
    sys.exit(1)

colorama_init(autoreset=True)

CONFIG_FILE_NAME = "servers_config.json"
TEST_CONFIG_FILE_NAME = "servers_config_testing.json"

SSH_CONNECT_TIMEOUT_SECONDS = 5
DJANGO_CONNECT_TIMEOUT_SECONDS = 3
KAFKA_CONNECT_TIMEOUT_SECONDS = 3



# ==========================
# Color helpers
# ==========================

def green(text: str) -> str:
    return f"{Fore.GREEN}{text}{Style.RESET_ALL}"


def red(text: str) -> str:
    return f"{Fore.RED}{text}{Style.RESET_ALL}"


def yellow(text: str) -> str:
    return f"{Fore.YELLOW}{text}{Style.RESET_ALL}"


def cyan(text: str) -> str:
    return f"{Fore.CYAN}{text}{Style.RESET_ALL}"


def magenta(text: str) -> str:
    return f"{Fore.MAGENTA}{text}{Style.RESET_ALL}"


def bold(text: str) -> str:
    return f"{Style.BRIGHT}{text}{Style.RESET_ALL}"


# ==========================
# Data Models
# ==========================
import requests  # pip install requests

def check_http(
    url: str,
    timeout: int = 5,
    verify_tls: bool = True,
    expect_status: int = 200,
    expect_text: Optional[str] = None,
) -> Tuple[bool, str]:
    """
    HEAD first; if HEAD not allowed, fall back to GET.
    Follows redirects. Optionally asserts body contains expect_text.
    """
    try:
        resp = requests.head(url, timeout=timeout, allow_redirects=True, verify=verify_tls)
        # some backends don't implement HEAD well
        if resp.status_code >= 400 or resp.request.method != "HEAD":
            resp = requests.get(url, timeout=timeout, allow_redirects=True, verify=verify_tls)
        if resp.status_code != expect_status:
            return False, f"HTTP {resp.status_code} (expected {expect_status})."
        if expect_text is not None and (expect_text not in resp.text):
            return False, "Page loaded but expected text not found."
        return True, "HTTP check OK."
    except requests.exceptions.SSLError:
        return False, "TLS/SSL verification failed."
    except requests.exceptions.ConnectTimeout:
        return False, "HTTP timeout (proxy/VPN/firewall?)."
    except requests.exceptions.ConnectionError as e:
        return False, f"HTTP connection error: {e}"
    except Exception as e:
        return False, f"HTTP error: {e}"

@dataclass
class ServerConfig:
    name: str
    service_type: str  # "django" or "kafka"

    ssh_host: str
    ssh_port: int
    ssh_user: str
    ssh_password: str
    health_check: Optional[Dict[str, Any]] = None

    # Django-specific
    django_port: Optional[int] = None
    venv_base_dir: Optional[str] = None  # e.g. /home/user/thinsil/venv
    project_dir: Optional[str] = None

    # Kafka-specific / custom
    kafka_port: Optional[int] = None
    commands: Optional[List[str]] = None

    # Common
    expected_networks: List[str] = None

    # NEW: whether to run commands via sudo
    use_sudo: bool = False

    # Background daemons (kafka consumer, celery, etc.)
    background_workers: List[Dict[str, Any]] = None
    # One-time commands run after Django starts (e.g. bulk_upload)
    startup_commands: List[Dict[str, Any]] = None

    # Internal runtime status (for pretty dashboard)
    ssh_ok: bool = False
    service_ok: bool = False
    service_status_msg: str = "Not checked"

    @property
    def ssh_target(self) -> str:
        return f"{self.ssh_user}@{self.ssh_host}"

    @property
    def django_host(self) -> str:
        return self.ssh_host

    @property
    def kafka_host(self) -> str:
        return self.ssh_host

    @property
    def venv_python(self) -> Optional[str]:
        """
        Build full python path from venv_base_dir:
        /home/user/thinsil/venv -> /home/user/thinsil/venv/bin/python
        """
        if not self.venv_base_dir:
            return None
        return f"{self.venv_base_dir}/bin/python"

    def build_django_start_command(self) -> str:
        """
        Build the remote shell command to start Django via venv python.
        No 'source', so it works in non-interactive shells.
        """
        if not self.project_dir:
            raise ValueError(f"project_dir is required for Django service '{self.name}'")

        python_bin = self.venv_python or "python"

        return (
            f"cd {self.project_dir} && "
            f"nohup {python_bin} manage.py runserver 0.0.0.0:{self.django_port} "
            f"> django_server.log 2>&1 &"
        )

    def __post_init__(self):
        if self.expected_networks is None:
            self.expected_networks = []
        if self.commands is None:
            self.commands = []
        if self.background_workers is None:
            self.background_workers = []
        if self.startup_commands is None:
            self.startup_commands = []


# ==========================
# Utility Helpers
# ==========================

class WifiChecker:
    @staticmethod
    def get_current_ssid() -> Optional[str]:
        system = platform.system().lower()

        if system == "windows":
            return WifiChecker._ssid_windows()
        elif system == "linux":
            return WifiChecker._ssid_linux()
        elif system == "darwin":
            return WifiChecker._ssid_macos()
        return None

    @staticmethod
    def _run_command(command: str) -> Tuple[int, str]:
        import subprocess
        try:
            result = subprocess.run(
                command,
                shell=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            return result.returncode, result.stdout.strip()
        except Exception:
            return 1, ""

    @staticmethod
    def _ssid_windows() -> Optional[str]:
        cmd = "netsh wlan show interfaces"
        code, out = WifiChecker._run_command(cmd)
        if code != 0 or not out:
            return None

        ssid = None
        for line in out.splitlines():
            line = line.strip()
            if line.startswith("SSID") and "BSSID" not in line:
                parts = line.split(":", 1)
                if len(parts) == 2:
                    ssid = parts[1].strip()
                    break
        return ssid or None

    @staticmethod
    def _ssid_linux() -> Optional[str]:
        cmd = "nmcli -t -f active,ssid dev wifi | egrep '^yes' | cut -d: -f2"
        code, out = WifiChecker._run_command(cmd)
        return out if (code == 0 and out) else None

    @staticmethod
    def _ssid_macos() -> Optional[str]:
        cmd = "/System/Library/PrivateFrameworks/Apple80211.framework/Versions/Current/Resources/airport -I | awk '/ SSID/ {print $2}'"
        code, out = WifiChecker._run_command(cmd)
        return out if (code == 0 and out) else None

    @staticmethod
    def is_expected_network(current: Optional[str], expected: List[str]) -> bool:
        if not expected:
            return True
        if not current:
            return False

        current_norm = current.strip().strip('"').lower()
        for e in expected:
            e_norm = str(e).strip().strip('"').lower()
            if current_norm == e_norm:
                return True
            if e_norm in current_norm or current_norm in e_norm:
                return True
        return False


def check_tcp(host: str, port: int, timeout: int = 3) -> Tuple[bool, str]:
    """
    Try to connect to host:port within timeout seconds.
    Returns (ok, human_message).
    """
    try:
        addr_info_list = socket.getaddrinfo(host, port, socket.AF_UNSPEC, socket.SOCK_STREAM)
    except socket.gaierror as exc:
        return False, f"DNS/host resolution failed for {host}: {exc}"

    last_error: Optional[Exception] = None

    for family, socktype, proto, _, sockaddr in addr_info_list:
        sock = None
        try:
            sock = socket.socket(family, socktype, proto)
            sock.settimeout(timeout)
            sock.connect(sockaddr)
            sock.close()
            return True, "Connection successful."
        except socket.timeout:
            last_error = socket.timeout("Connection timed out.")
        except OSError as exc:
            last_error = exc
        finally:
            if sock is not None:
                sock.close()

    if isinstance(last_error, socket.timeout):
        return False, "Connection timed out (possible network/VPN issue)."

    if isinstance(last_error, OSError):
        import errno
        if last_error.errno == errno.ECONNREFUSED:
            return False, "Connection refused (service not running)."
        if last_error.errno in (errno.ENETUNREACH, errno.EHOSTUNREACH):
            return False, "Network/host unreachable (likely wrong WiFi/VPN)."
        return False, f"Connection failed: {last_error}"

    return False, "Unknown error while connecting."


def ssh_run_simple_command(config: ServerConfig, command: str) -> Tuple[bool, str, str]:
    """
    SSH into the remote server and run a simple shell command.
    Returns (ok, stdout, stderr).
    """
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    try:
        client.connect(
            hostname=config.ssh_host,
            port=config.ssh_port,
            username=config.ssh_user,
            password=config.ssh_password,
            timeout=SSH_CONNECT_TIMEOUT_SECONDS,
        )
    except paramiko.AuthenticationException:
        return False, "", "Authentication failed. Check username/password."
    except paramiko.SSHException as exc:
        return False, "", f"SSH error: {exc}"
    except Exception as exc:
        return False, "", f"Error connecting via SSH: {exc}"

    try:
        stdin, stdout, stderr = client.exec_command(command)
        out = stdout.read().decode("utf-8", errors="ignore").strip()
        err = stderr.read().decode("utf-8", errors="ignore").strip()
        client.close()
        return True, out, err
    except Exception as exc:
        client.close()
        return False, "", f"Failed to run remote command: {exc}"
    
def ssh_fire_and_forget(config: ServerConfig, command: str) -> Tuple[bool, str]:
    """
    Run a remote command without waiting for stdout/stderr.
    Ideal for 'nohup ... &' start commands.

    Returns (ok, error_message_if_any).
    """
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    try:
        client.connect(
            hostname=config.ssh_host,
            port=config.ssh_port,
            username=config.ssh_user,
            password=getattr(config, "ssh_password", None),
            timeout=SSH_CONNECT_TIMEOUT_SECONDS,
            allow_agent=True,
            look_for_keys=True,
        )
    except Exception as exc:
        return False, f"Error connecting via SSH: {exc}"

    try:
        # Start the command and do NOT block on reading its output
        client.exec_command(command)
        # Give the remote shell a tiny moment to launch the background process
        time.sleep(0.5)
        client.close()
        return True, ""
    except Exception as exc:
        client.close()
        return False, f"Failed to run remote command: {exc}"



def ssh_run_bash_commands(
    config: ServerConfig,
    project_dir: str,
    commands: List[str],
    use_sudo: bool = False,
) -> None:
    """
    Run a list of shell commands via bash -lc "<cmd>" inside project_dir.
    Optionally run them with sudo, providing the ssh_password as sudo password.

    Pretty output for testers.
    """
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    try:
        client.connect(
            hostname=config.ssh_host,
            port=config.ssh_port,
            username=config.ssh_user,
            password=config.ssh_password,
            timeout=SSH_CONNECT_TIMEOUT_SECONDS,
        )
    except Exception as exc:
        print(red(f"❌ Error connecting to {config.ssh_target}: {exc}"))
        return

    try:
        base = f"cd {project_dir} && "
        for cmd in commands:
            # If sudo is required, ensure the command is prefixed with sudo -S
            effective_cmd = cmd
            if use_sudo:
                # avoid double 'sudo'
                if not cmd.lstrip().startswith("sudo "):
                    effective_cmd = "sudo -S -p '' " + cmd
                else:
                    # user already wrote sudo; just add -S -p ''
                    effective_cmd = cmd.replace("sudo", "sudo -S -p ''", 1)

            full_cmd = base + effective_cmd
            print(f"  ▶ {cyan('Running')} on {bold(config.ssh_target)}: {cmd}")
            # Use bash -lc so that paths/aliases behave as in a login shell
            stdin, stdout, stderr = client.exec_command(f"bash -lc '{full_cmd}'")

            # If using sudo, send the password on stdin
            if use_sudo and config.ssh_password:
                try:
                    stdin.write(config.ssh_password + "\n")
                    stdin.flush()
                except Exception as exc:
                    print(yellow(f"    ⚠️ Failed to send sudo password: {exc}"))

            out = stdout.read().decode("utf-8", errors="ignore").strip()
            err = stderr.read().decode("utf-8", errors="ignore").strip()

            if out:
                print("    " + cyan("STDOUT:"))
                for line in out.splitlines():
                    print(f"      {line}")
            if err:
                print("    " + yellow("STDERR:"))
                for line in err.splitlines():
                    print(f"      {line}")

            exit_status = stdout.channel.recv_exit_status()
            if exit_status == 0:
                print("    " + green("✅ Command succeeded.") + "\n")
            else:
                print("    " + yellow(f"⚠️ Command exited with code {exit_status}.") + "\n")

    finally:
        client.close()

# ==========================
# Config Loader
# ==========================

def load_config(path: str) -> List[ServerConfig]:
    if not os.path.exists(path):
        raise FileNotFoundError(f"Config file not found: {path}")

    with open(path, "r", encoding="utf-8") as f:
        raw = json.load(f)

    if not isinstance(raw, list):
        raise ValueError("Config file must be a JSON array of servers.")

    servers: List[ServerConfig] = []
    for idx, item in enumerate(raw, start=1):
        try:
            servers.append(
                ServerConfig(
                    name=item["name"],
                    service_type=item.get("service_type", "django"),

                    ssh_host=item["ssh_host"],
                    ssh_port=int(item.get("ssh_port", 22)),
                    ssh_user=item["ssh_user"],
                    ssh_password=item["ssh_password"],

                    django_port=item.get("django_port"),
                    venv_base_dir=item.get("venv_base_dir"),
                    project_dir=item.get("project_dir"),

                    kafka_port=item.get("kafka_port"),
                    commands=item.get("commands"),

                    expected_networks=list(item.get("expected_networks", [])),
                    use_sudo=bool(item.get("use_sudo", False)),
                    health_check=item.get("health_check"),
                    background_workers=list(item.get("background_workers", [])),
                    startup_commands=list(item.get("startup_commands", [])),
                )
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"Invalid server entry at index {idx}: {exc}") from exc

    if not servers:
        raise ValueError("No servers defined in config file.")

    return servers

def select_config_path() -> str:
    """
    Decide which config file to use:
    - If a path is passed as CLI argument, use that directly.
    - Otherwise, show a small menu if multiple configs exist.
    """
    # 1️⃣ CLI override: python script.py /path/to/config.json
    if len(sys.argv) > 1:
        return sys.argv[1]

    # 2️⃣ Look for known preset config files next to the script
    main_path = resource_path(CONFIG_FILE_NAME)
    test_path = resource_path(TEST_CONFIG_FILE_NAME)

    presets = []  # (key, label, path, filename)

    if os.path.exists(main_path):
        presets.append(("1", "Main / Production", main_path, CONFIG_FILE_NAME))
    if os.path.exists(test_path):
        presets.append(("2", "Testing", test_path, TEST_CONFIG_FILE_NAME))

    # 3️⃣ No known configs found – fall back to default name
    if not presets:
        # This may still fail later, but error message will be clear
        return main_path

    # 4️⃣ Only one option? Use it silently
    if len(presets) == 1:
        key, label, path, filename = presets[0]
        print(bold(f"Using config: {label} ({filename})"))
        return path

    # 5️⃣ Multiple options – ask user
    print("=" * 80)
    print(bold("Select environment / config file:"))
    print("-" * 80)
    for key, label, path, filename in presets:
        print(f"  {key}. {label} ({filename})")
    print("  C. Custom config path")
    print("=" * 80)

    try:
        choice = input("Your choice [1/2/C]: ").strip().lower()
    except (EOFError, KeyboardInterrupt):
        # Fallback to first preset
        key, label, path, filename = presets[0]
        print(f"\nNo input, defaulting to: {label} ({filename})")
        return path

    if choice == "c":
        custom = input("Enter full path to config JSON: ").strip()
        return custom

    for key, label, path, filename in presets:
        if choice == key:
            print(f"Using config: {label} ({filename})")
            return path

    # Invalid choice → default to first preset
    key, label, path, filename = presets[0]
    print(f"Invalid choice, defaulting to: {label} ({filename})")
    return path



# ==========================
# Main Tool
# ==========================

class MultiServiceManager:
    def __init__(self, config_path: str):
        self.config_path = config_path
        self.servers: List[ServerConfig] = []

    def load(self) -> None:
        self.servers = load_config(self.config_path)

    def run_once(self) -> None:
        """
        Perform one full status scan & menu prompt.
        This lets us support "Refresh" without restarting the script.
        """
        self._print_header()

        if not self.servers:
            print(red("No servers configured. Please update servers_config.json."))
            return

        current_ssid = WifiChecker.get_current_ssid()
        self._print_current_network(current_ssid)

        # Health check + pretty dashboard
        running_count = 0
        down_count = 0

        for index, server in enumerate(self.servers, start=1):
            self._check_server(index, server, current_ssid)
            if server.ssh_ok and server.service_ok:
                running_count += 1
            else:
                down_count += 1

        self._print_summary(running_count, down_count)
        self._prompt_for_action()

    # ---------- UI helpers ----------

    @staticmethod
    def _print_header() -> None:
        print("=" * 80)
        print(bold("        UNIVERSAL SERVICE MANAGER ") + magenta("(DJANGO + KAFKA)"))
        print("=" * 80)
        print()

    @staticmethod
    def _print_current_network(ssid: Optional[str]) -> None:
        if ssid:
            print(f"📶  Current WiFi: {bold(ssid)}")
        else:
            print(yellow("⚠️  WiFi SSID could not be detected automatically."))
            print("   If you use office WiFi/VPN, please ensure you are connected.")
        print()

    @staticmethod
    def _print_summary(running: int, down: int) -> None:
        total = running + down
        print("=" * 80)
        print("DASHBOARD SUMMARY")
        print("-" * 80)
        print(f"  Total services : {bold(str(total))}")
        print(f"  {green('RUNNING')}         : {running}")
        print(f"  {red('DOWN / UNREACHABLE')} : {down}")
        print("=" * 80)
        print()

    def _status_badge(self, ok: bool) -> str:
        if ok:
            return green("[RUNNING]")
        return red("[DOWN]")

    def _check_server(self, index: int, server: ServerConfig, current_ssid: Optional[str]) -> None:
        print("-" * 80)
        header = f"[{index}] {server.name} ({server.service_type})"
        print(bold(header))
        print(f"  SSH target : {cyan(server.ssh_target)}:{server.ssh_port}")

        # WiFi check (informational)
        if server.expected_networks:
            if WifiChecker.is_expected_network(current_ssid, server.expected_networks):
                print(f"  Network    : {green('OK')} - On expected WiFi/VPN.")
            else:
                print(f"  Network    : {yellow('WARNING')} - Not on expected WiFi/VPN.")
                print(f"               Expected: {', '.join(server.expected_networks)}")

        # SSH check
        ok_ssh, msg_ssh = check_tcp(server.ssh_host, server.ssh_port, SSH_CONNECT_TIMEOUT_SECONDS)
        server.ssh_ok = ok_ssh
        if ok_ssh:
            print(f"  SSH check  : {green('OK')} - SSH port reachable.")
        else:
            print(f"  SSH check  : {red('FAIL')} - Cannot reach SSH.")
            print(f"               Reason: {msg_ssh}")
            server.service_ok = False
            server.service_status_msg = "SSH unreachable"
            print()
            return  # can't do more without SSH

        # Service-type specific checks
        if server.service_type.lower() == "django":
            self._check_django(server)
        elif server.service_type.lower() == "kafka":
            self._check_kafka(server)
        else:
            print(f"  Service    : {yellow('custom')} (no automatic health check).")
            server.service_ok = False
            server.service_status_msg = "Custom (no check)"
        print()

    def _check_django(self, server: ServerConfig) -> None:
        hc = server.health_check or {}
        hc_type = str(hc.get("type", "tcp")).lower()

        # -------- HTTP health (public URL behind reverse proxy) --------
        if hc_type == "http":
            url = hc.get("url")
            if not url:
                print("  Django     : Misconfigured health_check (missing url).")
                server.service_ok = False
                server.service_status_msg = "health_check.url missing"
                return

            print(f"  Health URL : {cyan(url)}")
            ok, msg = check_http(
                url=url,
                timeout=int(hc.get("timeout", 5)),
                verify_tls=bool(hc.get("verify_tls", True)),
                expect_status=int(hc.get("expect_status", 200)),
                expect_text=hc.get("expect_text"),
            )
            server.service_ok = ok
            server.service_status_msg = msg

            if ok:
                print(f"  Status     : {self._status_badge(True)} {green('Django RUNNING (HTTP)')}")
            else:
                print(f"  Status     : {self._status_badge(False)} {yellow('Django DOWN (HTTP)')}")
                print(f"               Reason: {msg}")
                print("               Suggestion: Start Django via this tool (option).")

            if server.background_workers:
                self._print_worker_status(server)
            return

        # -------- Default TCP health (direct port) --------
        if not server.django_port:
            print("  Django     : No django_port configured.")
            server.service_ok = False
            server.service_status_msg = "django_port missing"
            return

        url = f"http://{server.django_host}:{server.django_port}"
        print(f"  Django URL : {cyan(url)}")

        ok_dj, msg_dj = check_tcp(server.django_host, int(server.django_port), DJANGO_CONNECT_TIMEOUT_SECONDS)
        server.service_ok = ok_dj
        server.service_status_msg = msg_dj

        if ok_dj:
            print(f"  Status     : {self._status_badge(True)} {green('Django RUNNING (TCP)')}")
        else:
            print(f"  Status     : {self._status_badge(False)} {yellow('Django DOWN or unreachable')}")
            print(f"               Reason: {msg_dj}")
            print("               Suggestion: Start Django via this tool (option).")

        if server.background_workers:
            self._print_worker_status(server)

    def _check_kafka(self, server: ServerConfig) -> None:
        if not server.kafka_port:
            print("  Kafka      : No kafka_port configured (skipping port health check).")
            server.service_ok = False
            server.service_status_msg = "kafka_port missing"
            return

        print(f"  Kafka port : {server.kafka_port}")
        ok_k, msg_k = check_tcp(server.kafka_host, int(server.kafka_port), KAFKA_CONNECT_TIMEOUT_SECONDS)
        server.service_ok = ok_k
        server.service_status_msg = msg_k

        if ok_k:
            print(f"  Status     : {self._status_badge(True)} {green('Kafka RUNNING')}")
        else:
            print(f"  Status     : {self._status_badge(False)} {yellow('Kafka DOWN or unreachable')}")
            print(f"               Reason: {msg_k}")
            print("               Suggestion: Restart via docker compose (this tool can do it).")

    def _prompt_for_action(self) -> None:
        print("=" * 80)
        print("OPTIONS")
        print("-" * 80)
        print(f"  {bold('Number')} : Start / fix a single service")
        print(f"  {bold('A')}      : Start ALL services (Django + Kafka)")
        print(f"  {bold('W')}      : Manage background workers (Celery / Kafka consumer)")
        print(f"  {bold('L')}      : View Django logs (last 50 lines)")
        print(f"  {bold('S')}      : Open SSH shell into a server")
        print(f"  {bold('R')}      : Refresh status")
        print(f"  {bold('0')}      : Exit")
        print("=" * 80)

        try:
            choice_str = input("Your choice: ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nExiting.")
            return

        if choice_str == "0":
            print("👋 Bye.")
            sys.exit(0)

        if choice_str.lower() == "r":
            print()
            return

        if choice_str.lower() == "a":
            print()
            self._start_all_services()
            print()
            return

        if choice_str.lower() == "s":
            self._open_ssh_shell()
            print()
            return
        
        if choice_str.lower() == "w":
            self._manage_workers_menu()
            print()
            return

        if choice_str.lower() == "l":
            self._view_django_logs()
            print()
            return

        if not choice_str.isdigit():
            print(red("Invalid input (not a number / known option)."))
            print()
            return

        choice = int(choice_str)
        if choice < 1 or choice > len(self.servers):
            print(red("Invalid server number."))
            print()
            return

        server = self.servers[choice - 1]
        service_type = server.service_type.lower()

        print()
        if service_type == "django":
            self._start_django_service(server)
        elif service_type == "kafka":
            self._start_kafka_service(server)
        else:
            print(red(f"Unknown service_type '{server.service_type}' for {server.name}."))
        print()


    def _start_all_services(self) -> None:
        print(bold("🚀 Starting ALL configured services (Django + Kafka)..."))
        for server in self.servers:
            print("-" * 80)
            print(bold(f"Service: {server.name} ({server.service_type})"))

            # If last health check said it's OK, do not restart
            if server.ssh_ok and server.service_ok:
                print(green("  Skipping: service is already RUNNING (based on last check)."))
                continue

            if server.service_type.lower() == "django":
                self._start_django_service(server)
            elif server.service_type.lower() == "kafka":
                self._start_kafka_service(server)
            else:
                print(yellow("  Skipping: custom/unknown service type."))
        print(bold("✅ Completed 'start all' sequence."))


    def _start_django_service(self, server: ServerConfig) -> None:
        if not server.django_port:
            print(red(f"Django port is not configured for '{server.name}'. Cannot start."))
            return

        try:
            remote_cmd = server.build_django_start_command()
        except ValueError as exc:
            print(red(f"❌ {exc}"))
            return

        print(f"Starting Django on {bold(server.name)}...")
        print(f"  SSH target : {cyan(server.ssh_target)}")
        print("  Remote cmd :")
        print(f"    {remote_cmd}")
        print()

        # 🔥 Fire-and-forget start instead of blocking on output
        ok, err_msg = ssh_fire_and_forget(server, remote_cmd)

        if not ok:
            print(red("Result   : FAILED to send Django start command via SSH."))
            print(f"Reason   : {err_msg}")
            print("Suggestion: Try SSH manually and run the same command.")
            return

        print(green("Result   : Start command sent successfully."))
        print(f"Logs     : {server.project_dir}/django_server.log on remote server.\n")

        # 🔁 Re-check with retries (HTTP if configured; else TCP)
        hc = server.health_check or {}
        hc_type = str(hc.get("type", "tcp")).lower()

        print("Re-checking Django health (a few attempts)...")
        max_attempts = 10
        ok_django = False
        msg_django = ""

        for attempt in range(1, max_attempts + 1):
            time.sleep(2)
            if hc_type == "http":
                url = hc.get("url")
                ok_django, msg_django = check_http(
                    url=url,
                    timeout=int(hc.get("timeout", 5)),
                    verify_tls=bool(hc.get("verify_tls", True)),
                    expect_status=int(hc.get("expect_status", 200)),
                    expect_text=hc.get("expect_text"),
                )
                dest = url
                label = "HTTP"
            else:
                ok_django, msg_django = check_tcp(
                    server.django_host,
                    int(server.django_port),
                    DJANGO_CONNECT_TIMEOUT_SECONDS,
                )
                dest = f"http://{server.django_host}:{server.django_port}"
                label = "TCP"

            if ok_django:
                print(green(f"✅ Django is now RUNNING ({label}) at: {dest}"))
                break
            else:
                print(f"   Attempt {attempt}/{max_attempts} failed: {msg_django}")

        if not ok_django:
            print(yellow("⚠️ Django still not reachable after multiple attempts."))
            print("   Suggestion: SSH into server and inspect django_server.log:")
            print(f"      cd {server.project_dir}")
            print("      tail -n 50 django_server.log")

        # Run one-time startup commands (e.g. bulk_upload) then start background workers
        if server.startup_commands:
            print()
            print(bold("  ▶ Running one-time startup commands..."))
            self._run_startup_commands(server)

        if server.background_workers:
            print()
            print(bold("  ▶ Starting background workers..."))
            self._start_workers(server)


    def _start_kafka_service(self, server: ServerConfig) -> None:
        if not server.project_dir:
            print(red(f"Kafka project_dir not configured for '{server.name}'."))
            return

        if not server.commands:
            print(red(f"No commands configured for Kafka server '{server.name}'."))
            return

        print(f"Starting Kafka service on {bold(server.name)}...")
        print(f"  SSH target : {cyan(server.ssh_target)}")
        print(f"  Working dir: {server.project_dir}")
        print("  Commands   :")
        for c in server.commands:
            print(f"    - {c}")
        print()

        # ✅ Use per-server sudo flag
        ssh_run_bash_commands(
            server,
            server.project_dir,
            server.commands,
            use_sudo=server.use_sudo,
        )

        # Kafka port re-check with retries (unchanged)
        if server.kafka_port:
            print("Re-checking Kafka port (a few attempts)...")
            max_attempts = 10
            ok_k = False
            msg_k = ""

            for attempt in range(1, max_attempts + 1):
                time.sleep(2)
                ok_k, msg_k = check_tcp(
                    server.kafka_host,
                    int(server.kafka_port),
                    KAFKA_CONNECT_TIMEOUT_SECONDS,
                )
                if ok_k:
                    print(green(
                        f"✅ Kafka is now reachable at {server.kafka_host}:{server.kafka_port}"
                    ))
                    break
                else:
                    print(f"   Attempt {attempt}/{max_attempts} failed: {msg_k}")

            if not ok_k:
                print(yellow("⚠️ Kafka still not reachable after multiple attempts."))
                print("   Suggestion: SSH into server and inspect docker logs:")
                print(f"      cd {server.project_dir}")
                print("      docker compose ps")
                print("      sudo docker logs kafka-kafka-1 | tail -n 50")
                print("      sudo docker logs kafka-zookeeper-1 | tail -n 50")

    def _open_ssh_shell(self) -> None:
        print()
        print(bold("🔐 Open SSH shell into a server"))
        for idx, server in enumerate(self.servers, start=1):
            print(f"  {idx}. {server.name} ({server.service_type}) - {server.ssh_target}")
        print("  0. Cancel")
        try:
            choice = input("Select server number: ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            return

        if not choice.isdigit():
            print(yellow("Invalid input. Returning to menu.\n"))
            return

        num = int(choice)
        if num == 0:
            print()
            return

        if num < 1 or num > len(self.servers):
            print(yellow("Invalid server number. Returning to menu.\n"))
            return

        server = self.servers[num - 1]
        print()
        print(bold(f"Opening SSH shell to {server.name} ({server.ssh_target})..."))
        print(yellow("Type 'exit' or Ctrl+D in the SSH session to return here.\n"))

        # Uses local ssh client so you get a real interactive terminal
        cmd = [
            "ssh",
            f"{server.ssh_user}@{server.ssh_host}",
            "-p",
            str(server.ssh_port),
        ]

        try:
            subprocess.call(cmd)
        except FileNotFoundError:
            print(red("❌ 'ssh' command not found on this system."))
            print("   Make sure OpenSSH Client is installed and in PATH.\n")
        except Exception as exc:
            print(red(f"❌ Failed to start SSH client: {exc}\n"))

    def _view_django_logs(self) -> None:
        print()
        print(bold("📜 View Django logs (django_server.log)"))
        django_indices = [i for i, s in enumerate(self.servers, start=1) if s.service_type.lower() == "django"]
        if not django_indices:
            print(yellow("No Django servers configured.\n"))
            return
        for i in django_indices:
            s = self.servers[i-1]
            print(f"  {i}. {s.name} ({s.ssh_target})")
        print("  0. Cancel")

        try:
            choice = input("Select Django server number: ").strip()
        except (EOFError, KeyboardInterrupt):
            print(); return

        if not choice.isdigit():
            print(yellow("Invalid input. Returning to menu.\n")); return

        num = int(choice)
        if num == 0:
            print(); return
        if num < 1 or num > len(self.servers):
            print(yellow("Invalid server number. Returning to menu.\n")); return

        s = self.servers[num - 1]
        if s.service_type.lower() != "django":
            print(yellow("Selected server is not a Django service.\n")); return
        if not s.project_dir:
            print(red(f"project_dir is not configured for '{s.name}'.\n")); return

        log_path = f"{s.project_dir}/django_server.log"
        cmd = f"cd {s.project_dir} && tail -n 50 django_server.log || echo 'Log file not found: {log_path}'"
        print()
        print(bold(f"📄 Last 50 lines of {log_path} on {s.ssh_target}:"))

        ok, out, err = ssh_run_simple_command(s, cmd)
        if out:
            print()
            for line in out.splitlines():
                print(f"  {line}")
        if err:
            print()
            print(yellow("STDERR:"))
            for line in err.splitlines():
                print(f"  {line}")
        if not ok:
            print()
            print(yellow("⚠️ Could not retrieve logs (SSH/remote error)."))
        print()




    # ---------- Worker helpers ----------

    def _resolve_worker_cmd(self, server: ServerConfig, raw_cmd: str) -> str:
        """Replace bare 'python' / 'celery' with venv-resolved binaries."""
        cmd = raw_cmd
        if server.venv_base_dir:
            if cmd.startswith("python "):
                cmd = f"{server.venv_python} " + cmd[len("python "):]
            elif cmd.startswith("celery "):
                cmd = f"{server.venv_base_dir}/bin/celery " + cmd[len("celery "):]
        return cmd

    def _build_worker_nohup_cmd(self, server: ServerConfig, worker: Dict[str, Any]) -> str:
        """Return the full shell one-liner that kills any existing instance then launches via nohup."""
        raw_cmd = worker["command"]
        log_file = worker.get("log_file", worker["name"].replace(" ", "_") + ".log")
        process_match = worker.get("process_match", raw_cmd)
        cmd = self._resolve_worker_cmd(server, raw_cmd)
        return (
            f"cd {server.project_dir} && "
            f"pkill -f '{process_match}' 2>/dev/null; sleep 1; "
            f"nohup {cmd} >> {log_file} 2>&1 &"
        )

    def _build_startup_nohup_cmd(self, server: ServerConfig, sc: Dict[str, Any]) -> str:
        """Return nohup one-liner for a one-time startup command."""
        raw_cmd = sc["command"]
        log_file = sc.get("log_file", sc["name"].replace(" ", "_") + ".log")
        cmd = self._resolve_worker_cmd(server, raw_cmd)
        return f"cd {server.project_dir} && nohup {cmd} >> {log_file} 2>&1 &"

    def _check_workers_ssh(self, server: ServerConfig) -> List[Tuple[str, bool]]:
        """SSH ps-aux check for each configured background worker. Returns (name, is_running)."""
        results = []
        for w in server.background_workers:
            pattern = w.get("process_match", w["name"])
            ok, out, _ = ssh_run_simple_command(server, f"ps aux | grep -E '{pattern}' | grep -v grep")
            results.append((w["name"], ok and bool(out.strip())))
        return results

    def _print_worker_status(self, server: ServerConfig) -> None:
        """Print inline worker status rows during dashboard rendering."""
        statuses = self._check_workers_ssh(server)
        for wname, wrunning in statuses:
            badge = green("[UP]") if wrunning else red("[DOWN]")
            print(f"  Worker     : {badge} {wname}")

    def _start_workers(self, server: ServerConfig) -> None:
        """Kill-then-nohup-start every background worker for the given server."""
        if not server.background_workers:
            return
        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        try:
            client.connect(
                hostname=server.ssh_host,
                port=server.ssh_port,
                username=server.ssh_user,
                password=server.ssh_password,
                timeout=SSH_CONNECT_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            print(red(f"    ❌ SSH connect failed for workers: {exc}"))
            return
        try:
            for w in server.background_workers:
                shell_cmd = self._build_worker_nohup_cmd(server, w)
                print(f"    ▶ {cyan('Starting')} {bold(w['name'])} …")
                _, stdout, stderr = client.exec_command(f"bash -lc '{shell_cmd}'")
                time.sleep(1.5)
                err = stderr.read().decode("utf-8", errors="ignore").strip()
                if err and "nohup" not in err.lower():
                    print(yellow(f"      ⚠ {err[:200]}"))
                else:
                    print(green(f"      ✅ {w['name']} launched → {w.get('log_file', w['name'] + '.log')}"))
        finally:
            client.close()

    def _run_startup_commands(self, server: ServerConfig) -> None:
        """Fire one-time startup commands (e.g. bulk_upload) as background jobs."""
        if not server.startup_commands:
            return
        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        try:
            client.connect(
                hostname=server.ssh_host,
                port=server.ssh_port,
                username=server.ssh_user,
                password=server.ssh_password,
                timeout=SSH_CONNECT_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            print(red(f"    ❌ SSH connect failed for startup commands: {exc}"))
            return
        try:
            for sc in server.startup_commands:
                shell_cmd = self._build_startup_nohup_cmd(server, sc)
                print(f"    ▶ {cyan('Running')} {bold(sc['name'])} …")
                client.exec_command(f"bash -lc '{shell_cmd}'")
                time.sleep(1)
                log = sc.get("log_file", sc["name"] + ".log")
                print(green(f"      ✅ {sc['name']} started in background → {log}"))
        finally:
            client.close()

    # ---------- Worker management menu ----------

    def _manage_workers_menu(self) -> None:
        worker_servers = [(i, s) for i, s in enumerate(self.servers, 1) if s.background_workers]
        if not worker_servers:
            print(yellow("No servers have background workers configured.\n"))
            return

        print()
        print("=" * 80)
        print(bold("  ⚙️  BACKGROUND WORKER MANAGEMENT"))
        print("-" * 80)

        for idx, srv in worker_servers:
            print(f"  {idx}. {bold(srv.name)} ({srv.ssh_target})")
            if srv.ssh_ok:
                for wname, wrunning in self._check_workers_ssh(srv):
                    badge = green("[UP]  ") if wrunning else red("[DOWN]")
                    print(f"       {badge}  {wname}")
            else:
                print(f"       {yellow('(SSH unreachable — run a Refresh first)')}")
        print("  0. Back to main menu")
        print("=" * 80)

        try:
            choice = input("Select server: ").strip()
        except (EOFError, KeyboardInterrupt):
            return

        if not choice.isdigit() or int(choice) == 0:
            return

        num = int(choice)
        selected = next(
            (s for i, s in enumerate(self.servers, 1) if i == num and s.background_workers),
            None,
        )
        if not selected:
            print(red("Invalid choice."))
            return

        self._worker_action_menu(selected)

    def _worker_action_menu(self, server: ServerConfig) -> None:
        print()
        print(bold(f"  Workers on {server.name} ({server.ssh_target})"))
        print("-" * 80)

        statuses = self._check_workers_ssh(server)
        for idx, (wname, wrunning) in enumerate(statuses, 1):
            badge = green("[RUNNING]") if wrunning else red("[DOWN]   ")
            print(f"  {idx}. {badge}  {wname}")

        print()
        print(f"  {bold('A')} : Start / restart ALL workers")
        print(f"  {bold('K')} : Kill a worker")
        print(f"  {bold('L')} : View worker logs (last 50 lines)")
        print(f"  {bold('0')} : Back")
        print("=" * 80)

        try:
            choice = input("Your choice: ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            return

        print()
        if choice == "0":
            return
        elif choice == "a":
            self._start_workers(server)
        elif choice == "k":
            self._kill_worker_menu(server, statuses)
        elif choice == "l":
            self._view_worker_logs_menu(server)
        elif choice.isdigit():
            idx = int(choice)
            if 1 <= idx <= len(server.background_workers):
                w = server.background_workers[idx - 1]
                shell_cmd = self._build_worker_nohup_cmd(server, w)
                print(f"  Starting {bold(w['name'])} on {bold(server.name)}...")
                ok, err = ssh_fire_and_forget(server, f"bash -lc '{shell_cmd}'")
                if ok:
                    print(green(f"  ✅ Start command sent for {w['name']}."))
                else:
                    print(red(f"  ❌ Failed: {err}"))
            else:
                print(red("  Invalid worker number."))
        else:
            print(red("  Invalid input."))
        print()

    def _kill_worker_menu(self, server: ServerConfig, statuses: List[Tuple[str, bool]]) -> None:
        running = [(i, wname) for i, (wname, wup) in enumerate(statuses, 1) if wup]
        if not running:
            print(yellow("  No workers are currently running.\n"))
            return

        print("  Select worker to kill:")
        for idx, wname in running:
            print(f"    {idx}. {wname}")
        print("    0. Cancel")

        try:
            ch = input("  Your choice: ").strip()
        except (EOFError, KeyboardInterrupt):
            return

        if not ch.isdigit() or int(ch) == 0:
            return

        num = int(ch)
        matched = next(
            (w for i, w in enumerate(server.background_workers, 1) if i == num),
            None,
        )
        if not matched:
            print(red("  Invalid choice."))
            return

        pattern = matched.get("process_match", matched["name"])
        ok, out, err = ssh_run_simple_command(server, f"pkill -f '{pattern}'; echo done")
        if ok:
            print(green(f"  ✅ Kill signal sent to {matched['name']}."))
        else:
            print(red(f"  ❌ Failed: {err}"))
        print()

    def _view_worker_logs_menu(self, server: ServerConfig) -> None:
        if not server.background_workers:
            return

        print("  Select worker to view logs:")
        for idx, w in enumerate(server.background_workers, 1):
            log = w.get("log_file", w["name"] + ".log")
            print(f"    {idx}. {w['name']}  ({log})")
        print("    0. Cancel")

        try:
            ch = input("  Your choice: ").strip()
        except (EOFError, KeyboardInterrupt):
            return

        if not ch.isdigit() or int(ch) == 0:
            return

        num = int(ch)
        if num < 1 or num > len(server.background_workers):
            print(red("  Invalid choice."))
            return

        w = server.background_workers[num - 1]
        log_file = w.get("log_file", w["name"] + ".log")
        log_path = f"{server.project_dir}/{log_file}"
        cmd = f"tail -n 50 {log_path} 2>/dev/null || echo 'Log not found: {log_path}'"

        print()
        print(bold(f"  📄 Last 50 lines of {log_path} on {server.ssh_target}:"))
        ok, out, _ = ssh_run_simple_command(server, cmd)
        if out:
            print()
            for line in out.splitlines():
                print(f"    {line}")
        if not ok or not out:
            print(yellow("  ⚠ Could not retrieve logs."))
        print()


# ==========================
# Entry Point
# ==========================

def main() -> None:
    # Decide which config to load
    config_path = select_config_path()

    manager = MultiServiceManager(config_path=config_path)
    try:
        manager.load()
    except (FileNotFoundError, ValueError) as exc:
        print(red(f"❌ Failed to load config: {exc}"))
        sys.exit(1)

    # Main loop: refresh → show → menu
    while True:
        manager.run_once()


if __name__ == "__main__":
    main()
