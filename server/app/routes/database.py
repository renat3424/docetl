"""Database APIs for a trusted, single-server DocWrangler installation."""

import base64
import hashlib
import json
import multiprocessing as mp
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
from fastapi import APIRouter, Depends, Header, HTTPException, UploadFile
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask

from ..database import Database, Profile, Source, Target, encode
from ..database_jobs import Store, whole_pipeline, worker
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


@contextmanager
def errors():
    try:
        yield
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(400, str(exc)[:1500]) from exc


@router.get("/profiles")
def profiles(store: Store = Depends(storage)):
    return dict(
        profiles=store.query("SELECT name FROM profiles ORDER BY name"),
        folder=str(store.path / "sqlite"),
    )


@router.post("/profiles")
def profile(
    profile: Profile,
    save: bool = False,
    create: bool = False,
    store: Store = Depends(storage),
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
def import_sqlite(file: UploadFile, store: Store = Depends(storage)):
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
def export_sqlite(profile: str, store: Store = Depends(storage)):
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
def metadata(profile: str, table: str = "", store: Store = Depends(storage)):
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
def load(req: Load, store: Store = Depends(storage)):
    with errors():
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
                    store.database(req.source.profile).read(req.source, cap)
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


class Submission(BaseModel):
    name: str
    source: Source
    target: Target
    fields: dict[str, Literal["string", "boolean", "number", "integer"]] = Field(
        min_length=1
    )
    chunk: int = Field(default=500, ge=1, le=10000)
    config: str


def child(path, key, run):
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    worker(Store(path, key), run)


def refresh(store):
    for row in store.query(
        "SELECT id FROM jobs WHERE status IN ('queued','running','pausing','stopping')"
    ):
        run = row["id"]
        proc = processes.get(run)
        if proc is None or not proc.is_alive():
            store.update(
                run,
                status="failed",
                error="Worker interrupted. Resume from the last checkpoint.",
            )
    for run, proc in list(processes.items()):
        if not proc.is_alive():
            proc.close()
            del processes[run]


def launch(store, run):
    proc = mp.get_context("spawn").Process(
        target=child, args=(store.path, store.cipher_key, run), daemon=True
    )
    proc.start()
    processes[run] = proc


@router.post("/jobs")
def submit(req: Submission, check: bool = False, store: Store = Depends(storage)):
    with errors(), lock:
        spec = req.model_dump(exclude={"config"}, mode="json")
        pipeline = yaml.safe_load(req.config)
        if not pipeline.get("operations") or "input" not in pipeline["datasets"]:
            raise ValueError("Configure a dataset and operations")
        spec["pipeline"] = pipeline
        db = store.database(req.target.profile)
        db.validate(req.target, req.fields)
        if check:
            return {"columns": db.types(req.fields), "whole": whole_pipeline(pipeline)}
        run = store.start(spec)
        launch(store, run)
        return {"id": run}


@router.get("/jobs")
def jobs(store: Store = Depends(storage)):
    with lock:
        refresh(store)
        return store.query("""SELECT id,name,status,error,total,ready,processed,produced,uploaded,
          cost,batch,seconds FROM jobs ORDER BY rowid DESC""")


@router.get("/jobs/{run}")
def details(run: str, store: Store = Depends(storage)):
    with errors():
        state = store.state(run)
        config = store.unpack(state["config"])
        return {
            "source": config["source"]["profile"],
            "destination": config["target"]["profile"],
            "sqlite": config["dst"]["engine"] == "sqlite",
            "table": config["target"]["table"],
            "preview": store.unpack(state["preview"]) if state["preview"] else [],
        }


@router.post("/jobs/{run}/{action}")
def control(
    run: str,
    action: Literal["resume", "pause", "stop"],
    store: Store = Depends(storage),
):
    with errors(), lock:
        refresh(store)
        state = store.state(run)
        if action == "resume" and state["status"] in ("failed", "paused"):
            store.update(run, status="queued", error="")
            launch(store, run)
        elif action in ("pause", "stop") and state["status"] in ("running", "queued"):
            store.query(
                "UPDATE jobs SET status=? WHERE id=? AND status IN ('running','queued')",
                ("pausing" if action == "pause" else "stopping", run),
            )
        elif action == "stop" and state["status"] in ("paused", "failed"):
            store.update(run, status="stopped")
            (store.path / (run + ".db")).unlink(missing_ok=True)
        else:
            raise ValueError("This job has changed state. Refresh and retry.")
        return {"ok": True}
