"""Private, process-local active bindings and durable resume credentials."""

from __future__ import annotations

import copy
import hashlib
import json
import os
from pathlib import Path
import stat
import tempfile
import threading
from dataclasses import dataclass, field
from typing import Callable

from .connector.adapter.interface import ActionNotApplied

Register = Callable[[dict, dict], dict]
Close = Callable[[dict], dict]


class BindingError(RuntimeError):
    """The broker response or local binding state cannot be trusted."""


def read_private_json(path: Path, limit=1048576):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "r", encoding="utf-8") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_uid != os.getuid() or not 0 < info.st_size <= limit):
            raise BindingError("state file must be a private regular file")
        try:
            return json.loads(stream.read(limit + 1))
        except (ValueError, RecursionError):
            raise BindingError("invalid private state file") from None


def private_state_path(directory, scope, native, suffix):
    key = json.dumps([scope, native], sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    return directory / (hashlib.sha256(key).hexdigest() + suffix)


def _sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def save_private_json(path, value):
    directory = path.parent
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    payload = json.dumps(value, separators=(",", ":")).encode()
    if len(payload) > 1048576:
        raise BindingError("private state exceeds its size limit")
    fd, temp = tempfile.mkstemp(prefix=".binding-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
        _sync_directory(directory)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


@dataclass(frozen=True)
class Binding:
    session_id: str
    incarnation: int
    _scope: dict = field(repr=False, compare=False)
    capabilities: tuple[str, ...] = ()

    def context(self, scope: dict) -> dict:
        if scope != self._scope:
            raise BindingError("binding scope mismatch")
        return {"scope": copy.deepcopy(self._scope), "session_id": self.session_id,
                "incarnation": self.incarnation}


class BindingStore:
    """Serialize lifecycle operations per native ID within this store.

    If initial registration may have committed without a usable credential,
    keep its outcome unknown. Failures before dispatch and explicit rejections
    leave the native session available for its next call.
    """

    def __init__(self, directory: Path, scope: dict, host_args: dict | None = None, *,
                 session_cwd: Callable[[str], str | None] | None = None):
        self._directory = Path(directory)
        self._scope = copy.deepcopy(scope)
        self._session_cwd = session_cwd
        self._host_args = {"host_kind": "hermes", "capabilities": []}
        if host_args:
            if set(host_args) & {"introduction", "resume_session_id", "resume_secret"}:
                raise ValueError("host_args cannot override registration credentials")
            self._host_args.update(copy.deepcopy(host_args))
        self._guard = threading.Lock()
        self._locks: dict[str, threading.Lock] = {}
        self._active: dict[str, Binding] = {}
        self._active_proof: dict[str, str] = {}
        self._last_identity: dict[str, tuple[str, int]] = {}
        self._uncertain_initial: set[str] = set()

    def _lock(self, host_session_id: str) -> threading.Lock:
        if not isinstance(host_session_id, str) or not host_session_id:
            raise ValueError("host_session_id must be a nonempty string")
        with self._guard:
            return self._locks.setdefault(host_session_id, threading.Lock())

    def _path(self, host_session_id: str, suffix=".json") -> Path:
        return private_state_path(self._directory, self._scope, host_session_id, suffix)

    def current(self, host_session_id: str) -> Binding | None:
        """Snapshot the published binding without waiting for registration or I/O."""
        with self._guard:
            return self._active.get(host_session_id)

    def _load(self, path: Path) -> dict | None:
        data = read_private_json(path)
        if data is None:
            return None
        if data == {"pending_initial": True}:
            raise BindingError("initial registration outcome is uncertain")
        if (not isinstance(data, dict) or set(data) != {"resume_session_id", "resume_secret"}
                or any(not isinstance(data[k], str) or not data[k] for k in data)):
            raise BindingError("invalid_resume_credentials")
        return data

    def get_or_register(self, host_session_id: str, introduction: str | None, invoke: Register,
                        extra_capabilities: tuple[str, ...] = (), *, expected: Binding | None = None) -> Binding:
        with self._lock(host_session_id):
            active = self._active.get(host_session_id)
            if expected is None and active is not None:
                return active
            if expected is not None and active is not expected:
                raise BindingError("binding_changed")
            if host_session_id in self._uncertain_initial:
                raise BindingError("initial registration outcome is uncertain")
            path = self._path(host_session_id)
            credentials = self._load(path)
            if expected is not None and (not credentials or credentials["resume_session_id"] != expected.session_id
                                         or credentials["resume_secret"] != self._active_proof.get(host_session_id)):
                raise BindingError("binding_changed")
            previous = self._last_identity.get(host_session_id)
            if previous and (not credentials or credentials["resume_session_id"] != previous[0]):
                raise BindingError("resume credentials do not match the previous session")
            args = copy.deepcopy(self._host_args)
            args["capabilities"].extend(extra_capabilities)
            cwd = self._session_cwd(host_session_id) if self._session_cwd else None
            if isinstance(cwd, str) and cwd.strip():
                args["cwd"] = cwd
            if credentials:
                args.pop("machine_name", None)
                args.update(credentials)
            elif isinstance(introduction, str) and introduction.strip():
                args["introduction"] = introduction
            claim = None
            if credentials is not None:
                # A lost reply can have rotated this proof. Claim each input proof once
                # across processes so a later open cannot blindly repeat that request.
                digest = hashlib.sha256(credentials["resume_secret"].encode()).hexdigest()
                claim = self._path(host_session_id, f".{digest}.resume")
                try:
                    fd = os.open(claim, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                except FileExistsError:
                    raise BindingError("resume_outcome_uncertain") from None
                os.close(fd)
                try:
                    _sync_directory(self._directory)
                    if self._load(path) != credentials:
                        raise BindingError("binding_changed")
                except Exception:
                    claim.unlink()
                    raise
            if credentials is None:
                # An initial registration cannot be looked up by native ID. Reserve the
                # same path that is replaced by credentials once the reply is known.
                self._directory.mkdir(mode=0o700, parents=True, exist_ok=True)
                try:
                    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                except FileExistsError:
                    raise BindingError("initial registration outcome is uncertain") from None
                with os.fdopen(fd, "w") as marker:
                    marker.write('{"pending_initial":true}')
                    marker.flush()
                    os.fsync(marker.fileno())
            try:
                result = invoke(copy.deepcopy(self._scope), args)
                if not isinstance(result, dict) or result.get("isError"):
                    raise BindingError("registration failed")
                session_id = result.get("session_id")
                incarnation = result.get("incarnation")
                secret = result.get("resume_secret")
                if (not isinstance(session_id, str) or not session_id
                        or type(incarnation) is not int or incarnation < 1
                        or not isinstance(secret, str) or not secret):
                    raise BindingError("invalid registration response")
                if credentials and secret == credentials["resume_secret"]:
                    raise BindingError("resume_outcome_uncertain")
                if credentials and session_id != credentials["resume_session_id"]:
                    raise BindingError("resumed logical session mismatch")
                if credentials and incarnation <= (previous[1] if previous else 1):
                    raise BindingError("registration returned a stale incarnation")
                save_private_json(path, {"resume_session_id": session_id, "resume_secret": secret})
            except ActionNotApplied:
                if credentials is None:
                    path.unlink()
                elif claim is not None:
                    claim.unlink()
                raise
            except Exception:
                if credentials is None:
                    self._uncertain_initial.add(host_session_id)
                    raise
                raise BindingError("resume_outcome_uncertain") from None
            binding = Binding(session_id, incarnation, copy.deepcopy(self._scope), tuple(args["capabilities"]))
            self._last_identity[host_session_id] = (session_id, incarnation)
            with self._guard:
                self._active[host_session_id] = binding
            self._active_proof[host_session_id] = secret
            if claim is not None:
                claim.unlink(missing_ok=True)
            return binding

    def close(self, host_session_id: str, invoke: Close) -> None:
        with self._lock(host_session_id):
            binding = self._active.get(host_session_id)
            if binding is None:
                return
            try:
                result = invoke(binding.context(self._scope))
                if not isinstance(result, dict) or result.get("isError"):
                    raise BindingError("close outcome is uncertain")
                self._path(host_session_id).unlink(missing_ok=True)
                self._last_identity.pop(host_session_id, None)
            finally:
                # Even a lost response may mean the incarnation is closed.
                with self._guard:
                    self._active.pop(host_session_id, None)
                self._active_proof.pop(host_session_id, None)

    def invalidate(self, host_session_id: str, *, expected: Binding | None = None) -> None:
        """Discard a stale active handle without deleting its resume credentials."""
        with self._lock(host_session_id):
            with self._guard:
                if expected is not None and self._active.get(host_session_id) is not expected:
                    return
                self._active.pop(host_session_id, None)
            self._active_proof.pop(host_session_id, None)
