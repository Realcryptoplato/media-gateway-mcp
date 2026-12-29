"""Local job queue and deterministic, offline synthetic artifact adapter."""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import time
from typing import Literal, Mapping, Protocol
import uuid
from xml.sax.saxutils import escape

from pydantic import BaseModel, ConfigDict, Field, field_validator

KEY = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")
JOB_ID = re.compile(r"^[0-9a-f]{32}$")
ARTIFACT_NAME = re.compile(r"^[a-zA-Z0-9_-]{1,48}\.(?:svg|json|mp4)$")


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    request_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")
    title: str = Field(min_length=1, max_length=80)
    caption: str = Field(min_length=1, max_length=120)
    adapter: Literal["synthetic_storyboard", "synthetic_motion"] = "synthetic_storyboard"
    aspect: Literal["landscape", "portrait"] = "landscape"
    palette: Literal["dawn", "ocean"] = "dawn"

    @field_validator("title", "caption")
    @classmethod
    def printable_text(cls, value: str) -> str:
        if any(ord(ch) < 32 or 0xD800 <= ord(ch) <= 0xDFFF or ord(ch) in (0xFFFE, 0xFFFF)
               for ch in value):
            raise ValueError("text contains unsupported XML control characters")
        return value


def canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False).encode("ascii")


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def local_file_bytes(path: Path) -> bytes:
    try:
        if path.resolve(strict=True) != path or not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError("artifact path is not a canonical regular file")
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as f:
            data = f.read(1_000_001)
    except OSError as exc:
        raise ValueError("artifact unavailable") from exc
    if len(data) > 1_000_000:
        raise ValueError("artifact exceeds demo limit")
    return data


class Adapter(Protocol):
    """Backend supplied by a trusted host, never through an MCP request."""

    def render(self, request: Request) -> Mapping[str, bytes]: ...


class SyntheticStoryboard:
    """A deterministic vector illustration; no external images, fonts or media."""

    def render(self, request: Request) -> Mapping[str, bytes]:
        width, height = (640, 360) if request.aspect == "landscape" else (360, 640)
        background, peak, orb = (
            ("#243247", "#40576d", "#f3bb80") if request.palette == "dawn"
            else ("#123344", "#326d79", "#b9d9d7")
        )
        title, caption = escape(request.title), escape(request.caption)
        # Title/caption appear as escaped metadata, not active markup or network resources.
        svg = f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}">
<title>{title}</title><desc>{caption}</desc>
<path fill="{background}" d="M0 0H{width}V{height}H0Z"/>
<circle cx="{width * .66:.1f}" cy="{height * .3:.1f}" r="{min(width,height)*.1:.1f}" fill="{orb}"/>
<path fill="{peak}" d="M0 {height*.9:.1f}L{width*.27:.1f} {height*.48:.1f}L{width*.53:.1f} {height*.78:.1f}L{width*.76:.1f} {height*.58:.1f}L{width} {height*.84:.1f}V{height}H0Z"/>
</svg>
"""
        metadata = {
            "title": request.title, "caption": request.caption,
            "width": width, "height": height,
            "source": "original procedural illustration",
            "classification": "synthetic private demonstration; not production media",
            "provider_calls": 0, "audio": False,
        }
        return {"storyboard.svg": svg.encode("utf-8"), "description.json": canonical(metadata)}


class JobStore:
    def __init__(self, root: Path, adapters: Mapping[str, Adapter] | None = None):
        self.root = root.resolve()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.db = self.root / "jobs.sqlite3"
        self.adapters = dict(adapters or {"synthetic_storyboard": SyntheticStoryboard()})
        with self.connect() as c:
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("""CREATE TABLE IF NOT EXISTS jobs(
                id TEXT PRIMARY KEY, tenant TEXT NOT NULL, request_id TEXT NOT NULL,
                spec BLOB NOT NULL, spec_sha TEXT NOT NULL, state TEXT NOT NULL,
                created REAL NOT NULL, updated REAL NOT NULL, error TEXT, receipt BLOB,
                UNIQUE(tenant,request_id))""")

    @contextlib.contextmanager
    def connect(self):
        c = sqlite3.connect(self.db, timeout=10)
        c.row_factory = sqlite3.Row
        try:
            with c:
                yield c
        finally:
            c.close()

    @staticmethod
    def validate_tenant(tenant: str):
        if not KEY.fullmatch(tenant):
            raise ValueError("invalid tenant")

    def submit(self, tenant: str, request: Request) -> dict:
        self.validate_tenant(tenant)
        spec = canonical(request.model_dump())
        digest = sha256(spec)
        now = time.time()
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            old = c.execute("SELECT id,state,spec_sha FROM jobs WHERE tenant=? AND request_id=?",
                            (tenant, request.request_id)).fetchone()
            if old:
                if old["spec_sha"] != digest:
                    raise ValueError("request_id is already bound to different input")
                return {"job_id": old["id"], "state": old["state"], "duplicate": True}
            if request.adapter not in self.adapters:
                raise ValueError("adapter is not enabled by host")
            count = c.execute("SELECT COUNT(*) FROM jobs WHERE tenant=? AND state IN ('queued','running')",
                              (tenant,)).fetchone()[0]
            if count >= 5:
                raise ValueError("tenant already has five active jobs")
            total = c.execute("SELECT COUNT(*) FROM jobs WHERE tenant=?", (tenant,)).fetchone()[0]
            if total >= 100:
                raise ValueError("tenant job limit reached; operator reconciliation required")
            jid = uuid.uuid4().hex
            c.execute("INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?)",
                      (jid, tenant, request.request_id, spec, digest, "queued", now, now, None, None))
        return {"job_id": jid, "state": "queued", "duplicate": False}

    def owned(self, c: sqlite3.Connection, tenant: str, jid: str):
        self.validate_tenant(tenant)
        if not JOB_ID.fullmatch(jid):
            raise ValueError("invalid job ID")
        row = c.execute("SELECT * FROM jobs WHERE tenant=? AND id=?", (tenant, jid)).fetchone()
        if not row:
            raise ValueError("job not found")
        return row

    def status(self, tenant: str, jid: str) -> dict:
        with self.connect() as c:
            row = self.owned(c, tenant, jid)
            return {"job_id": jid, "state": row["state"], "error": row["error"]}

    def cancel(self, tenant: str, jid: str) -> dict:
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            row = self.owned(c, tenant, jid)
            if row["state"] == "queued":
                c.execute("UPDATE jobs SET state='cancelled',updated=? WHERE id=?", (time.time(), jid))
                return {"job_id": jid, "state": "cancelled"}
            return {"job_id": jid, "state": row["state"], "note": "only queued jobs may be cancelled"}

    def artifact_folder(self, tenant: str, jid: str) -> Path:
        return self.root / "artifacts" / tenant / jid

    def result(self, tenant: str, jid: str) -> dict:
        with self.connect() as c:
            row = self.owned(c, tenant, jid)
            if row["state"] != "complete":
                return {"job_id": jid, "state": row["state"]}
            receipt = json.loads(row["receipt"])
        folder = self.artifact_folder(tenant, jid)
        for artifact in receipt["artifacts"]:
            name = artifact["name"]
            if not ARTIFACT_NAME.fullmatch(name):
                raise ValueError("artifact name is not allowed")
            data = local_file_bytes(folder / name)
            if sha256(data) != artifact["sha256"] or len(data) != artifact["bytes"]:
                raise ValueError("artifact integrity mismatch")
        return receipt

    def claim(self):
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            # Workers only claim jobs for adapters they actually enable.
            enabled = tuple(self.adapters)
            if not enabled:
                return None
            placeholders = ",".join("?" for _ in enabled)
            row = c.execute(
                "SELECT * FROM jobs WHERE state='queued' AND "
                "json_extract(CAST(spec AS TEXT),'$.adapter') IN (" + placeholders + ") "
                "ORDER BY created,id LIMIT 1", enabled).fetchone()
            if row:
                c.execute("UPDATE jobs SET state='running',updated=? WHERE id=?", (time.time(),row["id"]))
            return row

    def finish(self, jid: str, state: str, error: str | None = None, receipt: dict | None = None):
        with self.connect() as c:
            c.execute("UPDATE jobs SET state=?,updated=?,error=?,receipt=? WHERE id=? AND state='running'",
                      (state, time.time(), error, canonical(receipt) if receipt else None, jid))

    def run_once(self) -> bool:
        row = self.claim()
        if row is None:
            return False
        jid, tenant = row["id"], row["tenant"]
        tmp: Path | None = None
        owns_tmp = False
        try:
            request = Request.model_validate_json(row["spec"])
            if sha256(canonical(request.model_dump())) != row["spec_sha"]:
                raise ValueError("spec digest mismatch")
            artifacts = self.adapters[request.adapter].render(request)
            if not 1 <= len(artifacts) <= 4:
                raise ValueError("artifact count outside limit")
            final = self.artifact_folder(tenant,jid)
            final.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            if final.parent.resolve(strict=True) != final.parent or final.exists() or final.is_symlink():
                raise ValueError("unsafe or existing artifact destination")
            tmp = final.parent / (".pending-" + jid)
            tmp.mkdir(mode=0o700)
            owns_tmp = True
            records = []
            for name, data in sorted(artifacts.items()):
                if not ARTIFACT_NAME.fullmatch(name) or not isinstance(data, bytes) or len(data)>1_000_000:
                    raise ValueError("adapter produced a disallowed artifact")
                with (tmp/name).open("xb") as f:
                    f.write(data)
                records.append({"name": name, "sha256": sha256(data), "bytes": len(data)})
            tmp.rename(final)
            tmp = None
            receipt = {"job_id": jid, "state": "complete", "request_sha256": row["spec_sha"],
                       "adapter": request.adapter, "classification": "offline synthetic demonstration",
                       "artifact_directory": str(final.relative_to(self.root)), "artifacts": records}
            self.finish(jid, "complete", receipt=receipt)
        except Exception:
            if owns_tmp and tmp is not None and tmp.is_dir() and not tmp.is_symlink():
                shutil.rmtree(tmp)
            # No prompt, local path, or raw exception details in returned errors.
            self.finish(jid, "failed", error="local adapter failed; no automatic retry")
        return True
