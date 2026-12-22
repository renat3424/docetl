"""Persistent job spool. A job owns its input snapshot and frozen pipeline."""

import json
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from cryptography.fernet import Fernet

from .database import Database, Profile, Source, Target, encode


class Store:
    def __init__(self, path: Path, key: bytes):
        self.path = path
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.cipher_key = key
        self.cipher = Fernet(key)
        with closing(self.connect()) as db:
            db.executescript("""
            CREATE TABLE IF NOT EXISTS profiles(name TEXT PRIMARY KEY, config BLOB);
            CREATE TABLE IF NOT EXISTS jobs(
              id TEXT PRIMARY KEY, name TEXT, config BLOB, status TEXT, error TEXT DEFAULT '',
              total INTEGER DEFAULT 0, processed INTEGER DEFAULT 0, produced INTEGER DEFAULT 0,
              uploaded INTEGER DEFAULT 0, cost REAL DEFAULT 0, batch INTEGER,
              ready INTEGER DEFAULT 0, created INTEGER DEFAULT 0, seconds REAL DEFAULT 0,
              preview BLOB);
            """)

    def connect(self):
        return sqlite3.connect(self.path / "jobs.db", timeout=30)

    def pack(self, value):
        return self.cipher.encrypt(encode(value).encode())

    def unpack(self, value):
        return json.loads(self.cipher.decrypt(value))

    def query(self, sql, args=()):
        with closing(self.connect()) as con, con:
            con.row_factory = sqlite3.Row
            return [dict(row) for row in con.execute(sql, args)]

    def profile(self, name):
        rows = self.query("SELECT config FROM profiles WHERE name=?", (name,))
        if not rows:
            raise ValueError("Unknown connection")
        return Profile(**self.unpack(rows[0]["config"]))

    def database(self, name):
        return Database(self.path, self.profile(name))

    def start(self, spec):
        run = str(uuid4())
        spec["src"] = self.profile(spec["source"]["profile"]).model_dump()
        spec["dst"] = self.profile(spec["target"]["profile"]).model_dump()
        self.query(
            "INSERT INTO jobs(id,name,config,status,batch) VALUES(?,?,?,'queued',?)",
            (run, spec["name"], self.pack(spec), spec["target"]["initial"]),
        )
        return run

    def state(self, run):
        rows = self.query("SELECT * FROM jobs WHERE id=?", (run,))
        if not rows:
            raise ValueError("Unknown job")
        return rows[0]

    def update(self, run, **values):
        assignments = ",".join(k + "=?" for k in values)
        self.query(f"UPDATE jobs SET {assignments} WHERE id=?", (*values.values(), run))


def execute(pipeline, directory, data):
    import copy

    from docetl.runner import DSLRunner

    config = copy.deepcopy(pipeline)
    source = directory / "input.json"
    output = directory / "output.json"
    with source.open("w", encoding="utf-8") as file:
        file.write("[")
        for i, row in enumerate(data):
            if i:
                file.write(",")
            file.write(row)
        file.write("]")
    config["datasets"]["input"]["path"] = str(source)
    config["pipeline"]["output"] = dict(type="file", path=str(output))
    config["interactive_ui"] = False
    runner = DSLRunner(config)
    try:
        return runner.load_run_save()
    finally:
        runner.reset_env()


def whole_pipeline(pipeline):
    return any(
        op["type"] not in ("map", "parallel_map", "filter")
        or any(
            op.get(key)
            for key in (
                "sample",
                "calibrate",
                "limit",
                "batch_prompt",
                "retriever",
                "tools",
                "agent",
                "cascade",
                "clustering_method",
            )
        )
        for op in pipeline["operations"]
    )


def project(row, fields):
    output = {}
    for key, kind in fields.items():
        if key not in row:
            raise ValueError(
                f"Pipeline result has no field '{key}'. Check the output selection."
            )
        value = row[key]
        if value is not None:
            if kind == "string":
                value = value if isinstance(value, str) else encode(value)
            elif kind == "boolean":
                if type(value) is not bool:
                    raise ValueError(f"{key} must be boolean")
                value = int(value)
            elif kind == "integer" and type(value) is not int:
                raise ValueError(f"{key} must be an integer")
            elif kind == "number" and type(value) not in (int, float):
                raise ValueError(f"{key} must be a number")
        output[key] = value
    return output


def process(store, run, state, spec, spool, execute_fn):
    import ijson

    src = Database(store.path, Profile(**spec["src"]))
    dst = Database(store.path, Profile(**spec["dst"]))
    target = Target(**spec["target"])
    fields = spec["fields"]
    pipeline = spec["pipeline"]
    whole = whole_pipeline(pipeline)
    spool.executescript("""
        CREATE TABLE IF NOT EXISTS source(id INTEGER PRIMARY KEY, data TEXT);
        CREATE TABLE IF NOT EXISTS pending(id INTEGER PRIMARY KEY, data TEXT);
        CREATE TABLE IF NOT EXISTS progress(processed INTEGER, produced INTEGER, cost REAL);
        INSERT INTO progress SELECT 0,0,0 WHERE NOT EXISTS(SELECT 1 FROM progress);
    """)
    # Output and input cursor commit atomically in the spool. Dashboard counters
    # are only mirrors and may lag after a process interruption.
    processed, produced, cost = spool.execute("SELECT * FROM progress").fetchone()
    uploaded = state["uploaded"]
    batch = state["batch"]
    started = time.monotonic()

    def report(**values):
        store.update(
            run, seconds=state["seconds"] + time.monotonic() - started, **values
        )

    def interrupted():
        return store.state(run)["status"] != "running"

    if not state["ready"]:
        spool.execute("DELETE FROM source")
        count = 0
        with closing(src.read(Source(**spec["source"]))) as rows:
            for count, row in enumerate(rows, 1):
                spool.execute("INSERT INTO source VALUES(?,?)", (count, encode(row)))
                if count % 1000 == 0:
                    spool.commit()
                    report(total=count)
                    if interrupted():
                        return
        spool.commit()
        report(total=count, ready=1)
    else:
        count = state["total"]
    if interrupted():
        return
    dst.validate(target, fields, resume=bool(state["created"]))
    if target.create and not state["created"]:
        dst.create(target, fields)
        report(created=1)
    last = time.monotonic()

    def flush(force=False):
        nonlocal batch, uploaded, last
        while produced > uploaded and (
            force
            or produced - uploaded >= batch
            or time.monotonic() - last >= target.wait
        ):
            chunk = []
            size = 0
            for i, data in spool.execute(
                "SELECT id,data FROM pending WHERE id>? ORDER BY id LIMIT ?",
                (uploaded, batch),
            ):
                chunk.append((i, json.loads(data)))
                size += len(data)
                if size >= 8_000_000:
                    break
            if not chunk:
                raise ValueError("Missing pending output")
            try:
                dst.upload(target, fields, run, chunk)
            except Exception as exc:
                # Only split known size errors. Ambiguous commits are reconciled on resume.
                if len(chunk) < 2 or not any(
                    reason in str(exc).lower()
                    for reason in (
                        "packet too large",
                        "too many sql variables",
                        "request entity too large",
                        "max_insert_block_size",
                        "memory limit exceeded",
                    )
                ):
                    raise
                batch = max(1, len(chunk) // 2)
                report(batch=batch)
                continue
            if not uploaded:
                report(preview=store.pack([row for _, row in chunk[:5]]))
            uploaded = chunk[-1][0]
            if len(chunk) == batch:
                batch = min(target.maximum, batch * 2)
            report(uploaded=uploaded, batch=batch)
            spool.execute("DELETE FROM pending WHERE id<=?", (uploaded,))
            spool.commit()
            last = time.monotonic()

    flush(True)
    while processed < count and not interrupted():
        end = count if whole else min(count, processed + spec["chunk"])
        data = (
            r[0]
            for r in spool.execute(
                "SELECT data FROM source WHERE id>? AND id<=? ORDER BY id",
                (processed, end),
            )
        )
        with TemporaryDirectory(dir=store.path) as temp:
            path = Path(temp)
            cost += execute_fn(pipeline, path, data)
            with (path / "output.json").open("rb") as file, spool:
                for row in ijson.items(file, "item", use_float=True):
                    produced += 1
                    spool.execute(
                        "INSERT INTO pending VALUES(?,?)",
                        (produced, encode(project(row, fields))),
                    )
                spool.execute(
                    "UPDATE progress SET processed=?,produced=?,cost=?",
                    (end, produced, cost),
                )
            processed = end
        report(processed=processed, produced=produced, cost=cost)
        flush()
    flush(True)
    report(processed=processed, produced=produced, cost=cost)


def worker(store, run, execute_fn=execute):
    try:
        store.query(
            "UPDATE jobs SET status='running' WHERE id=? AND status='queued'", (run,)
        )
        state = store.state(run)
        if state["status"] == "running":
            with closing(sqlite3.connect(store.path / (run + ".db"))) as spool:
                process(
                    store, run, state, store.unpack(state["config"]), spool, execute_fn
                )
        store.query(
            """UPDATE jobs SET status=CASE status WHEN 'pausing' THEN 'paused'
                       WHEN 'stopping' THEN 'stopped' ELSE 'completed' END WHERE id=?""",
            (run,),
        )
        if store.state(run)["status"] in ("completed", "stopped"):
            (store.path / (run + ".db")).unlink(missing_ok=True)
    except Exception as exc:
        store.update(run, status="failed", error=str(exc)[:1000])
