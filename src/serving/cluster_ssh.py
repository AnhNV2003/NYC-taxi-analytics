"""Đọc tài nguyên Linux qua SSH bằng một lệnh cố định."""

from __future__ import annotations

import base64
import hashlib
import shlex
import socket
from collections.abc import Callable
from contextlib import contextmanager
from datetime import UTC, datetime
from hmac import compare_digest
from threading import Timer
from typing import Annotated

from paramiko import AuthenticationException, PKey, SSHException, Transport
from pydantic import BaseModel, ConfigDict, Field, SecretStr

RESOURCE_COMMAND = """set -eu
export LC_ALL=C
getconf _NPROCESSORS_ONLN
head -n 1 /proc/stat
sleep 1
head -n 1 /proc/stat
awk '/^MemTotal:|^MemAvailable:/ {print}' /proc/meminfo
disk_info=$(df -l -B1 --output=size,used,avail,target \
    -x tmpfs -x devtmpfs -x squashfs -x efivarfs)
printf '%s\n' "$disk_info" | {
    IFS= read -r header
    printf '%s\n' "$header"
    while read -r size used available mount; do
        source=$(findmnt -n -o SOURCE -T "$mount") || continue
        case "$source" in
            /dev/*) ;;
            *) continue ;;
        esac
        kind=$(findmnt -n -o FSTYPE -T "$mount") || continue
        case "$kind" in
            btrfs|zfs|bcachefs) continue ;;
        esac
        devices=$(lsblk -s -nr -o TYPE,ROTA -- "$source" 2>/dev/null) || continue
        if printf '%s\n' "$devices" | awk '
            $1 == "disk" { seen = 1; if ($2 != "0") rotating = 1 }
            END { exit (!seen || rotating) }
        '; then
            printf '%s %s %s %s\n' "$size" "$used" "$available" "$mount"
        fi
    done
}
"""
MAX_OUTPUT = 64 * 1024


class SSHProbeError(Exception):
    def __init__(self, status: int, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.detail = detail


class DiskUsage(BaseModel):
    mount: str
    total_bytes: int
    used_bytes: int
    available_bytes: int


class ResourceSnapshot(BaseModel):
    measured_at: datetime
    cpu_count: int
    cpu_used_pct: float
    memory_total_bytes: int
    memory_available_bytes: int
    disks: list[DiskUsage]


class ResourceBudget(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cpu_cores: Annotated[int, Field(strict=True, gt=0)]
    memory_mib: Annotated[int, Field(strict=True, gt=0)]
    disk_gib: Annotated[int, Field(strict=True, ge=0)]
    disk_mount: Annotated[str, Field(min_length=1, max_length=4096)] | None


class SSHProfile(BaseModel):
    username: str
    port: int
    fingerprint: str
    resources: ResourceSnapshot


class ResourceProfile(SSHProfile):
    budget: ResourceBudget


@contextmanager
def ssh_session(address: str, port: int, deadline: float = 15):
    try:
        with (
            socket.create_connection((address, port), timeout=5) as raw,
            Transport(raw) as transport,
        ):
            timer = Timer(deadline, transport.close)
            timer.daemon = True
            timer.start()
            try:
                transport.banner_timeout = 5
                transport.auth_timeout = 5
                transport.start_client(timeout=5)
                yield transport
            finally:
                timer.cancel()
    except AuthenticationException as exc:
        raise SSHProbeError(
            422, "SSH từ chối xác thực. Kiểm tra username, mật khẩu hoặc khoá."
        ) from exc
    except (OSError, EOFError, SSHException) as exc:
        raise SSHProbeError(502, "Không thể hoàn tất kết nối SSH tới máy phụ.") from exc


def host_key(transport: Transport) -> tuple[str, str]:
    key = transport.get_remote_server_key()
    digest = base64.b64encode(hashlib.sha256(key.asbytes()).digest()).decode().rstrip("=")
    return key.get_name(), "SHA256:" + digest


def read_fingerprint(address: str, port: int) -> dict[str, str]:
    with ssh_session(address, port) as transport:
        algorithm, fingerprint = host_key(transport)
    return {"algorithm": algorithm, "fingerprint": fingerprint}


def parse_resources(output: str) -> ResourceSnapshot:
    cpu_count, before, after, *body = output.splitlines()
    first = [int(value) for value in before.split()[1:9]]
    last = [int(value) for value in after.split()[1:9]]
    delta = [end - start for start, end in zip(first, last, strict=True)]
    total_time = sum(delta)
    if len(delta) != 8 or total_time <= 0:
        raise ValueError("Thiếu mẫu CPU")
    idle_time = delta[3] + delta[4]
    memory = {line.split()[0].rstrip(":"): int(line.split()[1]) * 1024 for line in body[:2]}
    disks = []
    for line in body[3:]:
        total, used, available, mount = line.split(maxsplit=3)
        if int(total) > 0 and not mount.startswith(("/boot", "/dev/", "/sys/", "/run/")):
            disks.append(
                DiskUsage(
                    mount=mount,
                    total_bytes=int(total),
                    used_bytes=int(used),
                    available_bytes=int(available),
                )
            )
    if int(cpu_count) < 1:
        raise ValueError("Thiếu tài nguyên")
    return ResourceSnapshot(
        measured_at=datetime.now(UTC),
        cpu_count=int(cpu_count),
        cpu_used_pct=round(max(0, min(100, 100 * (total_time - idle_time) / total_time)), 1),
        memory_total_bytes=memory["MemTotal"],
        memory_available_bytes=memory["MemAvailable"],
        disks=disks,
    )


def read_resources(address: str, creds: Credentials) -> ResourceSnapshot:
    with (
        open_shell(address, creds, deadline=15) as transport,
        transport.open_session(timeout=5) as channel,
    ):
        channel.settimeout(5)
        channel.set_combine_stderr(True)
        channel.exec_command(RESOURCE_COMMAND)
        with channel.makefile("rb") as stream:
            output = stream.read(MAX_OUTPUT + 1)
        if len(output) > MAX_OUTPUT or channel.recv_exit_status() != 0:
            raise SSHProbeError(422, "Không đọc được tài nguyên Linux qua tài khoản SSH này.")
    try:
        return parse_resources(output.decode("utf-8"))
    except (ValueError, IndexError, KeyError) as exc:
        raise SSHProbeError(422, "Máy phụ không trả được số liệu tài nguyên hợp lệ.") from exc


def validate_budget(resources: ResourceSnapshot, budget: ResourceBudget) -> None:
    disk = next((disk for disk in resources.disks if disk.mount == budget.disk_mount), None)
    if budget.cpu_cores > resources.cpu_count:
        raise SSHProbeError(422, "Số CPU đã chọn vượt số CPU logic của máy phụ.")
    if budget.memory_mib * 2**20 > resources.memory_available_bytes:
        raise SSHProbeError(422, "RAM đã chọn vượt RAM khả dụng lúc đo.")
    if budget.disk_gib == 0 and budget.disk_mount is None:
        return
    if disk is None or not budget.disk_gib or budget.disk_gib * 2**30 > disk.available_bytes:
        raise SSHProbeError(422, "Dung lượng đã chọn vượt dung lượng khả dụng trên điểm gắn đĩa.")


class Credentials(BaseModel):
    """Thông tin đăng nhập cho một lượt thao tác; mật khẩu chỉ nằm trong bộ nhớ."""

    username: str
    port: int
    fingerprint: str
    password: SecretStr | None = None
    key_path: str | None = None


@contextmanager
def open_shell(address: str, creds: Credentials, deadline: float = 1800):
    """Phiên SSH đã xác thực, giữ pin fingerprint; ưu tiên khoá, không có mới dùng mật khẩu."""
    with ssh_session(address, creds.port, deadline) as transport:
        if not compare_digest(host_key(transport)[1], creds.fingerprint):
            raise SSHProbeError(409, "Fingerprint SSH đã đổi. Xác minh lại khoá của máy phụ.")
        if not creds.key_path and not creds.password:
            raise SSHProbeError(422, "Chưa có khoá SSH hay mật khẩu cho máy này.")
        if creds.key_path:
            try:
                transport.auth_publickey(creds.username, PKey.from_path(creds.key_path))
            except AuthenticationException:
                # khoá chưa được cài trên máy mới: thử mật khẩu nếu có
                if not creds.password:
                    raise
        if not transport.is_authenticated() and creds.password:
            transport.auth_password(creds.username, creds.password.get_secret_value())
        if not transport.is_authenticated():
            raise SSHProbeError(422, "Máy phụ yêu cầu thêm một bước xác thực SSH.")
        yield transport


def run_command(
    transport: Transport,
    command: str,
    on_line: Callable[[str], None],
    stdin: bytes | None = None,
    timeout: float = 1200,
) -> int:
    """Chạy lệnh, đẩy từng dòng output (gộp stderr) cho `on_line`, trả exit code."""
    with transport.open_session(timeout=10) as channel:
        channel.settimeout(timeout)
        channel.set_combine_stderr(True)
        channel.exec_command(command)
        if stdin is not None:
            channel.sendall(stdin)
            channel.shutdown_write()
        with channel.makefile("rb") as stream:
            for raw in stream:
                on_line(raw.decode("utf-8", "replace").rstrip())
        return channel.recv_exit_status()


def quote_all(words: list[str]) -> str:
    return " ".join(shlex.quote(word) for word in words)
