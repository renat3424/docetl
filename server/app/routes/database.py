"""Database APIs for a trusted, single-server DocWrangler installation."""

import base64
import hashlib
import json
import logging
import math
import multiprocessing as mp
import os
import shutil
import sqlite3
import sys
import tempfile
import threading
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Literal
from uuid import uuid4

import yaml
from cryptography.fernet import Fernet, InvalidToken
from fastapi import APIRouter, Depends, Header, HTTPException, UploadFile
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask

from ..database import Database, Profile, Source, Target, encode
from ..database_jobs import Store, whole_pipeline, worker
from ..partitions import Partition
from .filesystem import get_home_dir, get_storage_root, resolve_storage_child

router = APIRouter(prefix="/database")
lock = threading.Lock()
processes = {}


def storage(x_database_key: str = Header(pattern=r"^[a-f0-9]{64}$")):
    secret = bytes.fromhex(x_database_key)
    root = (
        Path(get_home_dir()).resolve()
        / ".docwrangler-db"
        / hashlib.sha256(secret).hexdigest()
    )
    return Store(root, base64.urlsafe_b64encode(secret))


storage_dependency = Depends(storage)


@contextmanager
def errors():
    try:
        yield
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(400, str(exc)[:1500]) from exc


@router.get("/profiles")
def profiles(store: Store = storage_dependency):
    return {
        "profiles": [
            {"name": r["name"], "engine": store.unpack(r["config"])["engine"]}
            for r in store.query("SELECT name,config FROM profiles ORDER BY name")
        ],
        "folder": str(store.path / "sqlite"),
    }


@router.post("/profiles")
def profile(
    profile: Profile,
    save: bool = False,
    create: bool = False,
    store: Store = storage_dependency,
):
    with errors():
        db = Database(store.path, profile)
        with db.open(write=create and profile.engine == "sqlite") as con:
            db.tables(con)
        if save:
            store.query(
                "INSERT INTO profiles VALUES(?,?)",
                (profile.name, store.pack(profile.model_dump())),
            )
        return {"ok": True}


@router.post("/sqlite")
def import_sqlite(file: UploadFile, store: Store = storage_dependency):
    with errors():
        db = Database(
            store.path, Profile(engine="sqlite", name="import", database=file.filename)
        )
        path = db.sqlite_path()
        if file.file.read(16) != b"SQLite format 3\x00":
            raise ValueError("Select a standalone SQLite database file")
        file.file.seek(0)
        with path.open("xb") as out:
            try:
                shutil.copyfileobj(file.file, out, length=1024 * 1024)
                out.close()
                with db.open() as con:
                    db.tables(con)
            except Exception:
                out.close()
                path.unlink(missing_ok=True)
                raise
        return {"database": path.name}


@router.get("/sqlite")
def export_sqlite(profile: str, store: Store = storage_dependency):
    with errors():
        db = store.database(profile)
        if db.engine != "sqlite":
            raise ValueError("Select a SQLite connection")
        with tempfile.NamedTemporaryFile(dir=store.path, delete=False) as tmp:
            path = Path(tmp.name)
        try:
            with db.open() as source, closing(sqlite3.connect(path)) as copy:
                source.backup(copy, pages=256)
            return FileResponse(
                path,
                filename=db.p.database,
                background=BackgroundTask(path.unlink, missing_ok=True),
            )
        except Exception:
            path.unlink(missing_ok=True)
            raise


@router.get("/metadata")
def metadata(profile: str, table: str = "", store: Store = storage_dependency):
    with errors():
        db = store.database(profile)
        with db.open() as con:
            return db.columns(con, table) if table else db.tables(con)


class Load(BaseModel):
    source: Source
    namespace: str
    mode: Literal["preview", "sample", "csv"]
    size: int = Field(default=100, ge=1, le=50000)


@router.post("/load")
def load(req: Load, store: Store = storage_dependency):
    with errors():
        if req.source.partition and req.mode == "csv":
            raise ValueError(
                "Choose database output for partitioned runs or use a single query for CSV"
            )
        cap = 50001 if req.mode == "csv" else req.size
        folder = (
            resolve_storage_child(get_storage_root(), req.namespace, "namespace")
            / "files"
        )
        folder.mkdir(parents=True, exist_ok=True)
        path = resolve_storage_child(
            folder, "database-" + str(uuid4()) + ".json", "file"
        )
        try:
            count = 0
            with (
                closing(
                    store.database(req.source.profile).sample(req.source, cap)
                ) as rows,
                path.open("xb") as file,
            ):
                file.write(b"[")
                for count, row in enumerate(rows, 1):
                    payload = encode(row).encode()
                    if count > 50000 or file.tell() + len(payload) + 2 > 100_000_000:
                        raise ValueError(
                            "CSV/sample limit exceeded (50,000 rows or 100 MB). Use a database job or a smaller selection."
                        )
                    if count > 1:
                        file.write(b",")
                    file.write(payload)
                file.write(b"]")
            if not count:
                if req.source.partition and req.source.partition.kind == "keyset":
                    raise ValueError(
                        "No matching rows with a non-null ID. Check your filters or choose a different ID."
                    )
                raise ValueError("No matching rows")
            if req.mode == "preview":
                return json.loads(path.read_bytes())
            return {"path": str(path), "count": count}
        except Exception:
            path.unlink(missing_ok=True)
            raise
        finally:
            if req.mode == "preview":
                path.unlink(missing_ok=True)


class Audit(BaseModel):
    profile: str
    table: str
    partition: Partition


@router.post("/audit")
def audit(req: Audit, store: Store = storage_dependency):
    """Explicit, potentially expensive checks against a selected raw table or view."""
    p = req.partition
    db = store.database(req.profile)
    with errors(), db.open() as con:
        names = db.columns(con, req.table)
        keys = [name.split(".")[-1] for name in p.columns]
        groups = p.groups
        if not set(keys + groups) <= names.keys():
            raise ValueError("Check column names against the selected table")
        cols = list(map(db.quote, keys))
        table = db.table(req.table)

        def exists(body):
            prefix = "SELECT TOP 1 1 AS found " if db.ms else "SELECT 1 AS found "
            with closing(
                db.rows(
                    con,
                    prefix
                    + "FROM "
                    + table
                    + " "
                    + body
                    + ("" if db.ms else " LIMIT 1"),
                )
            ) as rows:
                return next(rows, None) is not None

        warnings = []
        if exists("WHERE " + " OR ".join(c + " IS NULL" for c in cols)):
            warnings.append(
                "Null partition keys found. Range queries exclude those rows."
            )
        if p.kind == "keyset":
            if exists("GROUP BY " + cols[0] + " HAVING COUNT(*) > 1"):
                warnings.append("Duplicate IDs found. Choose a unique key.")
        elif groups and not set(keys) <= set(groups):
            by = ", ".join(map(db.quote, groups))
            varying = " OR ".join(f"MIN({c}) <> MAX({c})" for c in cols)
            if exists(f"GROUP BY {by} HAVING {varying}"):
                warnings.append(
                    "Partition values vary within a group. Choose stable group keys to prevent split conversations."
                )
        return {
            "message": " ".join(warnings) or "No problems found for the specified keys."
        }


class Resources(BaseModel):
    buffer_mb: int = Field(default=2048, ge=1)
    reserve_mb: int = Field(default=5120, ge=0)
    cost_limit: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    prefetch: bool = True


class Submission(BaseModel):
    name: str
    source: Source
    target: Target
    fields: dict[str, Literal["string", "boolean", "number", "integer"]] = Field(
        min_length=1
    )
    chunk: int = Field(default=500, ge=1, le=10000)
    resources: Resources = Field(default_factory=Resources)
    config: str


def server_secret(root):
    override = os.environ.get("DOCWRANGLER_RECOVERY_KEY")
    if override:
        return Fernet(override.encode())
    path = root / "recovery.key"
    if not path.exists():
        try:
            with os.fdopen(
                os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
            ) as file:
                file.write(Fernet.generate_key())
        except FileExistsError:
            pass
    return Fernet(path.read_bytes())


def child(path, key, run, sealed):
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    store = Store(path, key)
    worker(store, run, spec=store.unpack(sealed))


def refresh(store):
    for run, proc in list(processes.items()):
        if not proc.is_alive():
            proc.close()
            del processes[run]
    rows = store.query("""SELECT jobs.id,status,ticket,crashes FROM jobs LEFT JOIN runtime USING(id)
        WHERE status IN ('queued','running','pausing','stopping','waiting','retrying','interrupted')""")
    for row in rows:
        run = row["id"]
        if run in processes:
            continue
        if not row["ticket"]:
            store.update(
                run,
                status="failed",
                error="Legacy job interrupted. Resume to enable automatic recovery.",
            )
            continue
        try:
            payload = server_secret(store.path.parent).decrypt(row["ticket"])
            key, sealed = payload[:44], payload[44:]
            if row["status"] == "waiting":
                spec = json.loads(Fernet(key).decrypt(sealed))
                if (
                    shutil.disk_usage(store.path).free
                    < (spec.get("resources", {}).get("reserve_mb", 5120) + 64) * 1024**2
                ):
                    continue
                store.update(run, status="queued", error="")
            elif row["status"] in ("running", "retrying", "interrupted"):
                # Never change state while another server's child still owns the job.
                with closing(
                    sqlite3.connect(store.path / (run + ".lease"), timeout=0)
                ) as lease:
                    try:
                        lease.execute("BEGIN IMMEDIATE")
                    except sqlite3.OperationalError:
                        continue
                    if row["crashes"] >= 3:
                        store.update(
                            run,
                            status="paused",
                            error="Worker exited repeatedly. Check resources before resuming.",
                        )
                        store.metrics(run, ticket=None)
                        continue
                    store.metrics(run, crashes=row["crashes"] + 1)
                    store.update(run, status="interrupted")
                    store.event(run, "Interrupted worker. Recovering.", retry=True)
            proc = mp.get_context("spawn").Process(
                target=child, args=(store.path, key, run, sealed), daemon=True
            )
            proc.start()
            processes[run] = proc
        except Exception as exc:  # noqa: BLE001 - isolate recovery failures by run
            store.update(
                run,
                status="failed",
                error=f"Recovery failed ({type(exc).__name__}). Check the server recovery key and resume.",
            )
            store.metrics(run, ticket=None)


def supervise(stop):
    root = Path(get_home_dir()).resolve() / ".docwrangler-db"
    while not stop.is_set():
        for path in root.glob("*/jobs.db"):
            if stop.is_set():
                return
            try:
                with lock:
                    refresh(Store(path.parent, Fernet.generate_key()))
            except Exception:
                logging.getLogger(__name__).exception("Database job supervision failed")
        stop.wait(10)


def launch(store, run, spec):
    store.arm(run, spec, server_secret(store.path.parent))
    refresh(store)


def preflight(store, req):
    db = store.database(req.source.profile)
    part = req.source.partition
    if not part:
        return {"strategy": "single", "estimated": None}
    from ..partitions import check_template, predicate

    if req.source.sql and part.kind != "keyset":
        check_template(req.source.sql, db.engine)
    predicate(db, part, part.first(), bool(req.source.sql) and part.kind != "keyset")
    lo, hi = part.bounds()
    width = part.first().width
    return {
        "strategy": part.kind,
        "estimated": None if part.kind == "keyset" else (hi - lo + width - 1) // width,
        "first": part.first().label(part),
        "last": part.value(hi),
    }


@router.post("/jobs")
def submit(req: Submission, check: bool = False, store: Store = storage_dependency):
    with errors():
        # A bounds query must not block other jobs or controls.
        if req.source.partition and req.source.partition.needs_bounds:
            req.source = store.database(req.source.profile).resolve_bounds(req.source)
    with errors(), lock:
        spec = req.model_dump(exclude={"config"}, mode="json")
        pipeline = yaml.safe_load(req.config)
        if not pipeline.get("operations") or "input" not in pipeline["datasets"]:
            raise ValueError("Configure a dataset and operations")
        spec["pipeline"] = pipeline
        db = store.database(req.target.profile)
        plan = preflight(store, req)
        db.validate(req.target, req.fields)
        if check:
            return {
                "plan": plan,
                "columns": db.types(req.fields),
                "whole": whole_pipeline(pipeline),
            }
        run = store.start(spec, server_secret(store.path.parent))
        refresh(store)
        return {"id": run}


@router.get("/jobs")
def jobs(store: Store = storage_dependency):
    with lock:
        refresh(store)
        return store.query("""SELECT jobs.id,name,status,error,total,ready,processed,produced,uploaded,
          cost,batch,seconds,current,parts,buffer,fraction,retries FROM jobs LEFT JOIN runtime USING(id) ORDER BY jobs.rowid DESC""")


@router.get("/jobs/{run}")
def details(run: str, store: Store = storage_dependency):
    with errors():
        state = store.state(run)
        config = store.unpack(state["config"])
        preview = []
        if state["preview"]:
            try:
                preview = json.loads(
                    Fernet(store.active_key(run)).decrypt(state["preview"])
                )
            except InvalidToken:
                preview = store.unpack(state["preview"])
        return {
            "events": store.query(
                "SELECT at,message FROM events WHERE id=? ORDER BY rowid DESC LIMIT 20",
                (run,),
            ),
            "source": config["source"]["profile"],
            "destination": config["target"]["profile"],
            "sqlite": config["dst"]["engine"] == "sqlite",
            "table": config["target"]["table"],
            "preview": preview,
        }


@router.post("/jobs/{run}/{action}")
def control(
    run: str,
    action: Literal["resume", "pause", "stop"],
    cost_limit: float | None = None,
    store: Store = storage_dependency,
):
    with errors(), lock:
        refresh(store)
        state = store.state(run)
        if action == "resume" and state["status"] in ("failed", "paused"):
            spec = store.unpack(state["config"])
            if cost_limit is not None:
                if cost_limit <= state["cost"] or not math.isfinite(cost_limit):
                    raise ValueError("Enter a threshold above current spending")
                spec.setdefault("resources", {})["cost_limit"] = cost_limit
                store.update(run, config=store.pack(spec))
            launch(store, run, spec)
        elif action in ("pause", "stop") and state["status"] in (
            "running",
            "queued",
            "retrying",
            "interrupted",
        ):
            store.query(
                "UPDATE jobs SET status=? WHERE id=? AND status IN ('running','queued','retrying','interrupted')",
                ("pausing" if action == "pause" else "stopping", run),
            )
        elif action == "stop" and state["status"] in ("paused", "failed", "waiting"):
            store.metrics(run, ticket=None)
            store.update(run, status="stopped")
            (store.path / (run + ".db")).unlink(missing_ok=True)
        else:
            raise ValueError("This job has changed state. Refresh and retry.")
        return {"ok": True}
