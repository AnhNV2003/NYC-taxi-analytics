"""SSH từ web quản lý cụm tới VM: khoá riêng + known_hosts đã pin, từ chối host key lạ."""

from __future__ import annotations

import os
import shlex
from collections.abc import Callable
from pathlib import Path

from paramiko import RejectPolicy, SSHClient, SSHException


class SSHError(Exception):
    """Lỗi SSH, thông điệp hiển thị cho người dùng."""


def settings() -> dict[str, str]:
    return {
        "user": os.environ.get("CLUSTER_SSH_USER", "ubuntu"),
        "key": os.environ.get("CLUSTER_SSH_KEY", str(Path.home() / ".ssh/taxi_cluster")),
        "known_hosts": os.environ.get("CLUSTER_KNOWN_HOSTS", "deploy/known_hosts"),
        "remote_dir": os.environ.get("CLUSTER_REMOTE_DIR", "nyc-taxi-analytics"),
    }


def deploy_command(action: str, roles: list[str]) -> str:
    """Lệnh chạy deploy.sh trong thư mục repo trên VM."""
    words = ["bash", "scripts/deploy.sh", action, *roles]
    return f"cd {shlex.quote(settings()['remote_dir'])} && " + " ".join(map(shlex.quote, words))


def run(address: str, command: str, on_line: Callable[[str], None], timeout: float = 900) -> int:
    """Chạy lệnh, đẩy từng dòng output (gộp stderr) cho `on_line`, trả exit code."""
    cfg = settings()
    if not Path(cfg["known_hosts"]).is_file():
        raise SSHError(f"Chưa pin host key ({cfg['known_hosts']}): chạy scripts/cluster.sh push.")
    if not Path(cfg["key"]).is_file():
        raise SSHError(f"Không thấy khoá SSH {cfg['key']}.")
    client = SSHClient()
    try:
        client.load_host_keys(cfg["known_hosts"])
        client.set_missing_host_key_policy(RejectPolicy())
        client.connect(
            address,
            username=cfg["user"],
            key_filename=cfg["key"],
            timeout=10,
            banner_timeout=10,
            auth_timeout=10,
            allow_agent=False,
            look_for_keys=False,
        )
        _, stdout, _ = client.exec_command(command, timeout=timeout, get_pty=False)
        stdout.channel.set_combine_stderr(True)
        for raw in stdout:
            on_line(raw.rstrip())
        return stdout.channel.recv_exit_status()
    except (OSError, SSHException) as exc:
        raise SSHError(f"SSH tới {address} lỗi: {type(exc).__name__}: {exc}"[:300]) from exc
    finally:
        client.close()
