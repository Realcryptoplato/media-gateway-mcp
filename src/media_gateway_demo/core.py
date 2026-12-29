"""Local job queue and deterministic, offline synthetic artifact adapter."""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import secrets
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
    request_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$", description="Stable request ID for exact idempotent requests; 1–64 safe characters.")
    title: str = Field(min_length=1, max_length=80, description="Demo title, 1–80 characters; escaped as metadata.")
    caption: str = Field(min_length=1, max_length=120, description="Demo caption, 1–120 characters; escaped as metadata.")
    adapter: Literal["synthetic_storyboard", "synthetic_motion"] = Field(default="synthetic_storyboard", description="Offline storyboard default or host-enabled procedural silent motion. Discover enabled adapters first.")
    aspect: Literal["landscape", "portrait"] = Field(default="landscape", description="Output framing, landscape default or portrait.")
    palette: Literal["dawn", "ocean"] = Field(default="dawn", description="Procedural color palette, dawn default or ocean.")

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


STATES = ("queued", "running", "uncertain", "complete", "failed", "cancelled")
EXPECTED_ARTIFACTS = {
    "synthetic_storyboard": {"storyboard.svg", "description.json"},
    "synthetic_motion": {"motion.mp4", "description.json"},
}
RECEIPT_NAME = "receipt.json"


class JobStore:
    """SQLite state machine with fenced leases and explicit outcome reconciliation."""

    def __init__(self, root: Path, adapters: Mapping[str, Adapter] | None = None,
                 lease_seconds: int = 90):
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 600:
            raise ValueError("lease duration must be 1–600 seconds")
        self.lease_seconds = lease_seconds
        self.root = root.resolve()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.db = self.root / "jobs.sqlite3"
        self.adapters = dict(adapters if adapters is not None else
                             {"synthetic_storyboard": SyntheticStoryboard()})
        with self.connect() as c:
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("BEGIN IMMEDIATE")
            c.execute("""CREATE TABLE IF NOT EXISTS jobs(
                id TEXT PRIMARY KEY, tenant TEXT NOT NULL, request_id TEXT NOT NULL,
                spec BLOB NOT NULL, spec_sha TEXT NOT NULL, state TEXT NOT NULL,
                created REAL NOT NULL, updated REAL NOT NULL, error TEXT, receipt BLOB,
                lease_token TEXT, lease_expires REAL, attempt INTEGER NOT NULL DEFAULT 0,
                UNIQUE(tenant,request_id))""")
            # v0.1 schema upgrade. Old running jobs have no lease and become uncertain.
            columns = {x["name"] for x in c.execute("PRAGMA table_info(jobs)")}
            for name, decl in (("lease_token","TEXT"),("lease_expires","REAL"),
                               ("attempt","INTEGER NOT NULL DEFAULT 0")):
                if name not in columns:
                    c.execute("ALTER TABLE jobs ADD COLUMN " + name + " " + decl)
            c.execute("""CREATE TABLE IF NOT EXISTS events(
                seq INTEGER PRIMARY KEY AUTOINCREMENT, tenant TEXT NOT NULL,
                job_id TEXT NOT NULL, at REAL NOT NULL, kind TEXT NOT NULL,
                from_state TEXT, to_state TEXT NOT NULL)""")
            c.execute("CREATE INDEX IF NOT EXISTS event_job ON events(tenant,job_id,seq)")
            c.execute("CREATE INDEX IF NOT EXISTS job_state ON jobs(state,lease_expires)")
            c.execute("""CREATE TRIGGER IF NOT EXISTS no_event_update BEFORE UPDATE ON events
                         BEGIN SELECT RAISE(ABORT,'audit events are append-only'); END""")
            c.execute("""CREATE TRIGGER IF NOT EXISTS no_event_delete BEFORE DELETE ON events
                         BEGIN SELECT RAISE(ABORT,'audit events are append-only'); END""")
            # One content-free baseline event for any pre-upgrade job.
            c.execute("""INSERT INTO events(tenant,job_id,at,kind,from_state,to_state)
                         SELECT tenant,id,updated,'migration_baseline',NULL,state FROM jobs j
                         WHERE NOT EXISTS(SELECT 1 FROM events e WHERE e.job_id=j.id)""")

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

    @staticmethod
    def audit(c, tenant, jid, now, kind, old, new):
        # Only committed transitions, not poll/duplicate activity. A job has at most
        # a few transitions; per-tenant job cap bounds the log without deleting history.
        c.execute("INSERT INTO events(tenant,job_id,at,kind,from_state,to_state) VALUES(?,?,?,?,?,?)",
                  (tenant,jid,now,kind,old,new))

    def expire(self, c, now, tenant=None):
        sql = """SELECT id,tenant FROM jobs WHERE state='running'
                 AND (lease_expires IS NULL OR lease_expires<=?)"""
        args = [now]
        if tenant is not None:
            sql += " AND tenant=?"
            args.append(tenant)
        for row in c.execute(sql,args).fetchall():
            c.execute("""UPDATE jobs SET state='uncertain',updated=?,error='worker lease expired; operator reconciliation required',
                         lease_token=NULL,lease_expires=NULL WHERE id=? AND state='running'""",
                      (now,row["id"]))
            self.audit(c,row["tenant"],row["id"],now,"lease_expired","running","uncertain")

    def submit(self, tenant: str, request: Request) -> dict:
        self.validate_tenant(tenant)
        spec = canonical(request.model_dump())
        digest = sha256(spec)
        now = time.time()
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            self.expire(c,now,tenant)
            old = c.execute("SELECT id,state,spec_sha FROM jobs WHERE tenant=? AND request_id=?",
                            (tenant,request.request_id)).fetchone()
            if old:
                if old["spec_sha"] != digest:
                    raise ValueError("request_id is already bound to different input")
                return {"job_id":old["id"],"state":old["state"],"duplicate":True}
            if request.adapter not in self.adapters:
                raise ValueError("adapter is not enabled by host")
            count = c.execute("""SELECT COUNT(*) FROM jobs WHERE tenant=?
                                 AND state IN ('queued','running','uncertain')""",(tenant,)).fetchone()[0]
            if count >= 5:
                raise ValueError("tenant already has five active jobs")
            if c.execute("SELECT COUNT(*) FROM jobs WHERE tenant=?",(tenant,)).fetchone()[0] >= 100:
                raise ValueError("tenant job limit reached; operator reconciliation required")
            jid = uuid.uuid4().hex
            c.execute("""INSERT INTO jobs(id,tenant,request_id,spec,spec_sha,state,created,updated)
                         VALUES(?,?,?,?,?,?,?,?)""",(jid,tenant,request.request_id,spec,digest,"queued",now,now))
            self.audit(c,tenant,jid,now,"submitted",None,"queued")
        return {"job_id":jid,"state":"queued","duplicate":False}

    def owned(self, c, tenant, jid):
        self.validate_tenant(tenant)
        if not JOB_ID.fullmatch(jid):
            raise ValueError("invalid job ID")
        row = c.execute("SELECT * FROM jobs WHERE tenant=? AND id=?",(tenant,jid)).fetchone()
        if not row:
            raise ValueError("job not found")
        return row

    def refresh_owned(self,c,tenant,jid):
        c.execute("BEGIN IMMEDIATE")
        self.owned(c,tenant,jid)
        self.expire(c,time.time(),tenant)
        return self.owned(c,tenant,jid)

    def status(self,tenant,jid):
        with self.connect() as c:
            r=self.refresh_owned(c,tenant,jid)
            return {"job_id":jid,"state":r["state"],"error":r["error"]}

    def metrics(self,tenant):
        self.validate_tenant(tenant)
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            self.expire(c,time.time(),tenant)
            counts=dict.fromkeys(STATES,0)
            for row in c.execute("SELECT state,COUNT(*) AS n FROM jobs WHERE tenant=? GROUP BY state",(tenant,)):
                counts[row["state"]]=row["n"]
            events=c.execute("SELECT COUNT(*) FROM events WHERE tenant=?",(tenant,)).fetchone()[0]
        return {"jobs":counts,"total_jobs":sum(counts.values()),
                "active_slots_used":sum(counts[x] for x in ("queued","running","uncertain")),
                "active_slot_limit":5,"audit_events":events}

    def events(self,tenant,jid):
        with self.connect() as c:
            self.refresh_owned(c,tenant,jid)
            rows=c.execute("""SELECT at,kind,from_state,to_state FROM events
                              WHERE tenant=? AND job_id=? ORDER BY seq""",(tenant,jid)).fetchall()
            return {"job_id":jid,"events":[{"index":i,**dict(row)} for i,row in enumerate(rows,1)]}

    def cancel(self,tenant,jid):
        with self.connect() as c:
            row=self.refresh_owned(c,tenant,jid)
            if row["state"]=="queued":
                now=time.time()
                c.execute("UPDATE jobs SET state='cancelled',updated=? WHERE id=?",(now,jid))
                self.audit(c,tenant,jid,now,"cancelled","queued","cancelled")
                return {"job_id":jid,"state":"cancelled"}
            return {"job_id":jid,"state":row["state"],"note":"only queued jobs may be cancelled"}

    def artifact_folder(self,tenant,jid):
        return self.root/"artifacts"/tenant/jid

    def verify_receipt(self,row,receipt,require_disk_receipt=False):
        tenant,jid=row["tenant"],row["id"]
        folder=self.artifact_folder(tenant,jid)
        spec=Request.model_validate_json(row["spec"])
        if sha256(canonical(spec.model_dump()))!=row["spec_sha"]:
            raise ValueError("spec digest mismatch")
        required={"job_id","state","request_sha256","adapter","classification","artifact_directory","artifacts"}
        if type(receipt) is not dict or set(receipt)!=required or (
            receipt["job_id"],receipt["state"],receipt["request_sha256"],receipt["adapter"],
            receipt["classification"],receipt["artifact_directory"])!=(
            jid,"complete",row["spec_sha"],spec.adapter,"offline synthetic demonstration",
            str(folder.relative_to(self.root))):
            raise ValueError("receipt identity mismatch")
        records=receipt["artifacts"]
        if type(records) is not list or not 1<=len(records)<=4:
            raise ValueError("invalid receipt artifacts")
        names=[]
        for artifact in records:
            if type(artifact) is not dict or set(artifact)!={"name","sha256","bytes"}:
                raise ValueError("invalid artifact receipt")
            name=artifact["name"]
            if type(name) is not str or not ARTIFACT_NAME.fullmatch(name):
                raise ValueError("artifact name is not allowed")
            names.append(name)
            data=local_file_bytes(folder/name)
            if sha256(data)!=artifact["sha256"] or len(data)!=artifact["bytes"]:
                raise ValueError("artifact integrity mismatch")
        if len(set(names))!=len(names) or set(names)!=EXPECTED_ARTIFACTS[spec.adapter]:
            raise ValueError("unexpected artifact set")
        if require_disk_receipt:
            if set(p.name for p in folder.iterdir())!=set(names)|{RECEIPT_NAME}:
                raise ValueError("unexpected finalized directory contents")
            if local_file_bytes(folder/RECEIPT_NAME)!=canonical(receipt):
                raise ValueError("on-disk receipt mismatch")
        return receipt

    def result(self,tenant,jid):
        with self.connect() as c:
            row=self.refresh_owned(c,tenant,jid)
            if row["state"]!="complete":
                return {"job_id":jid,"state":row["state"]}
            receipt=json.loads(row["receipt"])
        # v0.1 completed jobs may have a DB receipt but no receipt.json.
        return self.verify_receipt(row,receipt,require_disk_receipt=row["attempt"]>0)

    def claim(self,now=None):
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            now=time.time() if now is None else now
            self.expire(c,now)
            enabled=tuple(self.adapters)
            if not enabled:
                return None
            placeholders=",".join("?" for _ in enabled)
            row=c.execute("SELECT * FROM jobs WHERE state='queued' AND "
                "json_extract(CAST(spec AS TEXT),'$.adapter') IN ("+placeholders+") "
                "ORDER BY created,id LIMIT 1",enabled).fetchone()
            if row is None:
                return None
            token=secrets.token_hex(32)
            c.execute("""UPDATE jobs SET state='running',updated=?,lease_token=?,lease_expires=?,attempt=attempt+1
                         WHERE id=? AND state='queued'""",(now,token,now+self.lease_seconds,row["id"]))
            self.audit(c,row["tenant"],row["id"],now,"claimed","queued","running")
            return c.execute("SELECT * FROM jobs WHERE id=?",(row["id"],)).fetchone()

    def finish_owned(self,c,jid,token,now,new,error=None,receipt=None):
        """Fence all final outcomes by a live lease; only callable by local worker."""
        row=c.execute("SELECT * FROM jobs WHERE id=?",(jid,)).fetchone()
        if type(token) is not str or len(token)!=64 or row is None or row["state"]!="running" or row["lease_token"]!=token:
            return False
        if row["lease_expires"] is None or row["lease_expires"]<=now:
            self.expire(c,now,row["tenant"])
            return False
        if new not in ("complete","failed","uncertain"):
            raise ValueError("invalid worker terminal state")
        c.execute("""UPDATE jobs SET state=?,updated=?,error=?,receipt=?,lease_token=NULL,lease_expires=NULL
                     WHERE id=?""",(new,now,error,canonical(receipt) if receipt else None,jid))
        self.audit(c,row["tenant"],jid,now,{"complete":"completed","failed":"adapter_failed",
                                          "uncertain":"outcome_unknown"}[new],"running",new)
        return True

    def stage_artifacts(self,row,artifacts):
        final=self.artifact_folder(row["tenant"],row["id"])
        final.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
        if final.parent.resolve(strict=True)!=final.parent or final.exists() or final.is_symlink():
            raise ValueError("unsafe or existing artifact destination")
        expected=EXPECTED_ARTIFACTS[Request.model_validate_json(row["spec"]).adapter]
        if set(artifacts)!=expected:
            raise ValueError("unexpected adapter artifact set")
        tmp=final.parent/(".pending-"+uuid.uuid4().hex)
        tmp.mkdir(mode=0o700)
        try:
            records=[]
            for name,data in sorted(artifacts.items()):
                if not ARTIFACT_NAME.fullmatch(name) or not isinstance(data,bytes) or len(data)>1_000_000:
                    raise ValueError("adapter produced a disallowed artifact")
                with (tmp/name).open("xb") as f:
                    f.write(data);f.flush();os.fsync(f.fileno())
                records.append({"name":name,"sha256":sha256(data),"bytes":len(data)})
            receipt={"job_id":row["id"],"state":"complete","request_sha256":row["spec_sha"],
                     "adapter":Request.model_validate_json(row["spec"]).adapter,
                     "classification":"offline synthetic demonstration",
                     "artifact_directory":str(final.relative_to(self.root)),"artifacts":records}
            with (tmp/RECEIPT_NAME).open("xb") as f:
                f.write(canonical(receipt));f.flush();os.fsync(f.fileno())
            return tmp,final,receipt
        except Exception:
            shutil.rmtree(tmp)
            raise

    def commit_artifacts(self,row,tmp,final,receipt,now=None):
        simulated_now=now
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            now=time.time() if simulated_now is None else simulated_now
            # Keep the DB write lock around the filesystem commit and fenced state
            # transition. A process crash between rename and commit leaves a final
            # directory with an immutable receipt but an unresolved DB outcome.
            owned=c.execute("SELECT * FROM jobs WHERE id=?",(row["id"],)).fetchone()
            if owned is None or owned["state"]!="running" or owned["lease_token"]!=row["lease_token"]:
                return False
            if owned["lease_expires"]<=now:
                self.expire(c,now,row["tenant"])
                return False
            if final.exists() or final.is_symlink():
                raise ValueError("final directory already exists")
            tmp.rename(final)
            self.verify_receipt(owned,receipt,require_disk_receipt=True)
            finish_time=time.time() if simulated_now is None else simulated_now
            if not self.finish_owned(c,row["id"],row["lease_token"],finish_time,"complete",receipt=receipt):
                # Lease expired after filesystem commit: leave finalized evidence
                # for explicit reconciliation, not a second execution.
                return False
        return True

    def run_once(self):
        row=self.claim()
        if row is None:
            return False
        jid=row["id"]
        tmp=None
        final=self.artifact_folder(row["tenant"],jid)
        try:
            request=Request.model_validate_json(row["spec"])
            if sha256(canonical(request.model_dump()))!=row["spec_sha"]:
                raise ValueError("spec digest mismatch")
            artifacts=self.adapters[request.adapter].render(request)
            tmp,final,receipt=self.stage_artifacts(row,artifacts)
            if self.commit_artifacts(row,tmp,final,receipt):
                tmp=None
        except Exception:
            # A finalized directory signals ambiguous commit, never a blind retry.
            with self.connect() as c:
                c.execute("BEGIN IMMEDIATE")
                if final.exists() or final.is_symlink():
                    self.finish_owned(c,jid,row["lease_token"],time.time(),"uncertain",
                                      error="commit outcome uncertain; operator reconciliation required")
                else:
                    self.finish_owned(c,jid,row["lease_token"],time.time(),"failed",
                                      error="local adapter failed; no automatic retry")
        finally:
            if tmp is not None and tmp.is_dir() and not tmp.is_symlink():
                shutil.rmtree(tmp)
        return True

    def reconcile(self,tenant,jid,action,confirmed=False):
        """Host/operator-only, deliberately not exposed as an MCP tool."""
        if action not in ("inspect","adopt","close-failed"):
            raise ValueError("unknown reconciliation action")
        if action!="inspect" and not confirmed:
            raise ValueError("operator must first confirm worker stopped and outcome reviewed")
        with self.connect() as c:
            row=self.refresh_owned(c,tenant,jid)
            if row["state"]!="uncertain":
                raise ValueError("only uncertain jobs may be reconciled")
            folder=self.artifact_folder(tenant,jid)
            receipt=None
            try:
                candidate=json.loads(local_file_bytes(folder/RECEIPT_NAME))
                receipt=self.verify_receipt(row,candidate,require_disk_receipt=True)
            except (ValueError, OSError, KeyError, TypeError):
                pass
            if action=="inspect":
                return {"job_id":jid,"state":"uncertain","verified_final_artifacts":receipt is not None,
                        "note":"no retry; operator must reconcile prior worker outcome"}
            now=time.time()
            if action=="adopt":
                if receipt is None:
                    raise ValueError("no complete verified finalized receipt; cannot adopt")
                c.execute("UPDATE jobs SET state='complete',updated=?,error=NULL,receipt=? WHERE id=?",
                          (now,canonical(receipt),jid))
                self.audit(c,tenant,jid,now,"operator_adopted","uncertain","complete")
                return {"job_id":jid,"state":"complete","verified_final_artifacts":True}
            if receipt is not None:
                raise ValueError("verified finalized output exists; inspect/adopt rather than close")
            c.execute("UPDATE jobs SET state='failed',updated=?,error='operator closed uncertain outcome; no retry' WHERE id=?",
                      (now,jid))
            self.audit(c,tenant,jid,now,"operator_closed","uncertain","failed")
            return {"job_id":jid,"state":"failed","note":"no artifacts deleted; request ID remains bound"}
