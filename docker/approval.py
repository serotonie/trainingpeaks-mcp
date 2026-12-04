import json
import os
import re
import secrets
import time
from pathlib import Path
from typing import Any


_ID = re.compile(r"^[0-9a-f]{32}$")
_LIFETIME_SECONDS = 24 * 60 * 60


class ApprovalError(Exception):
    pass


class ApprovalStore:
    def __init__(self, directory: Path):
        self.directory = directory
        if not directory.is_dir():
            raise RuntimeError("TP_APPROVAL_DIR must be an existing directory")

    def _path(self, proposal_id: str, suffix: str) -> Path:
        if not _ID.fullmatch(proposal_id):
            raise ApprovalError("Invalid proposal ID")
        return self.directory / f"{proposal_id}.{suffix}"

    def _sync_directory(self) -> None:
        fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _write(self, path: Path, value: dict[str, Any]) -> None:
        temporary = self.directory / f".{secrets.token_hex(16)}.tmp"
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as file:
                json.dump(value, file, ensure_ascii=False, allow_nan=False)
                file.flush()
                os.fsync(file.fileno())
            os.link(temporary, path)
            self._sync_directory()
        finally:
            temporary.unlink(missing_ok=True)
            self._sync_directory()

    def create(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        proposal_id = secrets.token_hex(16)
        proposal = {
            "id": proposal_id,
            "tool": name,
            "arguments": arguments,
            "expires_at": int(time.time()) + _LIFETIME_SECONDS,
        }
        self._write(self._path(proposal_id, "pending"), proposal)
        return proposal

    def get(self, proposal_id: str) -> dict[str, Any]:
        result = self._path(proposal_id, "result")
        claimed = self._path(proposal_id, "claimed")
        pending = self._path(proposal_id, "pending")
        if result.exists():
            with result.open(encoding="utf-8") as file:
                return json.load(file)
        if claimed.exists():
            with claimed.open(encoding="utf-8") as file:
                proposal = json.load(file)
            return {**proposal, "status": "in_progress_or_unknown"}
        try:
            with pending.open(encoding="utf-8") as file:
                proposal = json.load(file)
        except FileNotFoundError as exc:
            raise ApprovalError("Proposal not found") from exc
        if proposal["expires_at"] <= time.time():
            return {**proposal, "status": "expired"}
        return {**proposal, "status": "pending"}

    def claim(self, proposal_id: str) -> dict[str, Any]:
        proposal = self.get(proposal_id)
        if proposal["status"] != "pending":
            raise ApprovalError("Proposal is expired or has already been claimed")
        pending = self._path(proposal_id, "pending")
        claimed = self._path(proposal_id, "claimed")
        try:
            os.link(pending, claimed)
        except FileExistsError as exc:
            raise ApprovalError("Proposal has already been claimed") from exc
        except FileNotFoundError as exc:
            raise ApprovalError("Proposal is no longer available") from exc
        self._sync_directory()
        pending.unlink()
        self._sync_directory()
        if proposal["expires_at"] <= time.time():
            self.finish(proposal_id, {**proposal, "status": "expired"})
            raise ApprovalError("Proposal expired before dispatch")
        return proposal

    def finish(self, proposal_id: str, result: dict[str, Any]) -> None:
        self._write(self._path(proposal_id, "result"), result)
