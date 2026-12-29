"""Private, same-host cache. One atomic file per committed attempt."""

import os
import re
import stat
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import time_ns

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

_FILE = re.compile(r"([0-9]{19})-([0-9]{4})-([a-f0-9]{32})-([a-f0-9]{24})\.json")
_MAX_BYTES = 128 * 1024


def _check_private(path: Path) -> None:
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or path.is_junction():
        raise PermissionError("unsafe evidence directory")
    if sys.platform == "win32":
        # mkdir(0700) grants OWNER RIGHTS, SYSTEM and local Administrators.
        import win32api  # type: ignore[import-untyped]
        import win32security as ws  # type: ignore[import-untyped]

        token = ws.OpenProcessToken(win32api.GetCurrentProcess(), 8)  # TOKEN_QUERY
        user = ws.GetTokenInformation(token, ws.TokenUser)[0]
        security = ws.GetFileSecurity(
            str(path), ws.OWNER_SECURITY_INFORMATION | ws.DACL_SECURITY_INFORMATION
        )
        acl = security.GetSecurityDescriptorDacl()
        if not acl or security.GetSecurityDescriptorOwner() != user:
            raise PermissionError("unsafe evidence owner")
        allowed = {ws.ConvertSidToStringSid(user), "S-1-3-4", "S-1-5-18", "S-1-5-32-544"}
        for i in range(acl.GetAceCount()):
            (kind, _flags), _access, sid = acl.GetAce(i)
            if kind != ws.ACCESS_ALLOWED_ACE_TYPE or ws.ConvertSidToStringSid(sid) not in allowed:
                raise PermissionError("unsafe evidence permissions")
    elif info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise PermissionError("unsafe evidence permissions")


def _ensure_private_root(root: Path) -> None:
    if sys.platform != "win32":
        root.mkdir(parents=True, mode=0o700, exist_ok=True)
    elif not root.exists():
        import win32api  # type: ignore[import-untyped]
        import win32file  # type: ignore[import-untyped]
        import win32security as ws  # type: ignore[import-untyped]
        import winerror  # type: ignore[import-untyped]

        # Elevated Windows sessions may default to the Administrators group as owner.
        # Set the current user and a protected, inheritable ACL at creation only.
        root.parent.mkdir(parents=True, exist_ok=True)
        token = ws.OpenProcessToken(win32api.GetCurrentProcess(), 8)  # TOKEN_QUERY
        user = ws.ConvertSidToStringSid(ws.GetTokenInformation(token, ws.TokenUser)[0])
        attributes = ws.SECURITY_ATTRIBUTES()
        attributes.SECURITY_DESCRIPTOR = ws.ConvertStringSecurityDescriptorToSecurityDescriptor(
            f"O:{user}D:P(A;OICI;FA;;;{user})(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)", 1
        )
        try:
            win32file.CreateDirectory(str(root), attributes)
        except win32api.error as exc:
            if exc.winerror != winerror.ERROR_ALREADY_EXISTS:
                raise
    # A concurrent creator may have won. Never change permissions on an existing path.
    _check_private(root)


@contextmanager
def _locked(root: Path) -> Iterator[None]:
    if sys.platform == "win32" and root.drive.startswith("\\\\"):
        raise PermissionError("local evidence directory required")
    _ensure_private_root(root)
    path = root / ".lock"
    if path.is_symlink():
        raise PermissionError("unexpected lock link")
    fd = os.open(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise PermissionError("unexpected lock file")
        deadline = time.monotonic() + 0.1
        while True:
            try:
                if sys.platform == "win32":
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.005)
        yield
    finally:
        os.close(fd)  # releases the OS lock, including on process exit


def _checksum(prefix: str, payload: bytes) -> str:
    return sha256(prefix.encode("ascii") + payload).hexdigest()[:24]


class EvidenceStore:
    def __init__(self, directory: Path, capacity: int, ttl_seconds: int) -> None:
        self.root = directory.absolute() / "observatory-decisions-v1"
        self.capacity = capacity
        self.ttl = ttl_seconds

    def _index(self, now: int) -> dict[str, Path]:
        """Newest first. Never follow links or remove unrelated files."""
        index: dict[str, Path] = {}
        for name in sorted(os.listdir(self.root), reverse=True):
            match = _FILE.fullmatch(name)
            if not match:
                if re.fullmatch(r"pending-[a-z0-9_]{8}\.tmp", name):
                    (self.root / name).unlink(missing_ok=True)
                continue
            stamp, ttl, key, _digest = match.groups()
            path = self.root / name
            age = now - int(stamp)
            if (
                not 0 <= age < min(int(ttl), self.ttl) * 1_000_000_000
                or len(index) >= self.capacity
                or key in index
            ):
                path.unlink(missing_ok=True)
            else:
                index[key] = path
        return index

    def put(self, key: str, payload: bytes) -> None:
        if not re.fullmatch(r"[a-f0-9]{32}", key):
            raise ValueError("invalid evidence key")
        if len(payload) > _MAX_BYTES:
            raise ValueError("oversized evidence record")
        with _locked(self.root):
            now = time_ns()
            index = self._index(now)
            prefix = f"{now:019d}-{self.ttl:04d}-{key}"
            target = self.root / f"{prefix}-{_checksum(prefix, payload)}.json"
            with NamedTemporaryFile(
                dir=self.root, prefix="pending-", suffix=".tmp", delete=False
            ) as pending:
                pending.write(payload)
            os.replace(pending.name, target)
            previous = index.get(key)
            if previous is None and len(index) >= self.capacity:
                previous = index[next(reversed(index))]
            if previous and previous != target:
                previous.unlink(missing_ok=True)

    def read(self, keys: set[str]) -> dict[str, bytes]:
        records: dict[str, bytes] = {}
        with _locked(self.root):
            index = self._index(time_ns())
            for key in keys & index.keys():
                path = index[key]
                try:
                    info = path.lstat()
                    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                        continue
                    with path.open("rb") as stream:
                        payload = stream.read(_MAX_BYTES + 1)
                    prefix, digest = path.stem.rsplit("-", 1)
                    if len(payload) <= _MAX_BYTES and digest == _checksum(prefix, payload):
                        records[key] = payload
                except OSError:
                    continue
        return records
