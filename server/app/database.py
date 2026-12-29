"""Local DocWrangler database adapters. Connections are opened per request."""

import datetime as dt
import json
import re
import sqlite3
from contextlib import closing, contextmanager
from decimal import Decimal
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field, model_validator

from .partitions import MARK, TOKEN, Partition, check_template, memory_error, predicate


class Profile(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    engine: Literal["sqlite", "mssql", "clickhouse"]
    database: str = Field(min_length=1)
    host: str = ""
    port: int = Field(default=0, ge=0, le=65535)
    user: str = ""
    password: str = ""
    secure: bool = True


class Source(BaseModel):
    partition: Partition | None = None
    profile: str
    table: str = ""
    columns: list[str] = []
    date: str = ""
    start: dt.date | None = None
    end: dt.date | None = None
    sql: str = ""
    limit: int | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def check_range(self):
        if (
            self.partition
            and self.partition.kind == "keyset"
            and not self.sql
            and self.partition.columns[0] not in self.columns
        ):
            raise ValueError("Include the unique integer ID in your selected columns")
        if self.partition and not self.sql and not self.table:
            raise ValueError("Select a table or enter SQL")
        if self.start and self.end and self.end < self.start:
            raise ValueError("End date precedes start date")
        if (self.start or self.end) and not self.date:
            raise ValueError("Choose a date column")
        return self


class Target(BaseModel):
    profile: str
    table: str
    create: bool = True
    initial: int = Field(default=500, ge=1, le=100000)
    maximum: int = Field(default=10000, ge=1, le=100000)
    wait: int = Field(default=60, ge=1, le=3600)

    @model_validator(mode="after")
    def bounds(self):
        if self.initial > self.maximum:
            raise ValueError("Initial batch exceeds maximum")
        return self


def encode(value):
    def convert(item):
        if isinstance(item, Decimal):
            return str(item)
        if isinstance(item, bytes):
            return item.hex()
        return str(item)

    return json.dumps(value, default=convert, ensure_ascii=False, allow_nan=False)


def checked_sql(sql, engine, limit=None):
    import sqlglot
    from sqlglot import exp

    dialect = "tsql" if engine == "mssql" else engine
    expressions = sqlglot.parse(sql, read=dialect)
    if len(expressions) != 1 or not isinstance(expressions[0], exp.Query):
        raise ValueError("Enter one read-only SELECT")
    if expressions[0].find(exp.Into, exp.DML, exp.DDL, exp.Command):
        raise ValueError("Only read-only queries are supported")
    sql = sql.strip().removesuffix(";")
    query = expressions[0]
    # SETTINGS and FORMAT must stay at the end of the outer query.
    if (
        engine == "clickhouse"
        and limit is not None
        and not query.args.get("settings")
        and not query.args.get("format")
    ):
        if (
            query.args.get("limit")
            or query.args.get("offset")
            or not isinstance(query, exp.Select)
        ):
            sql = f"SELECT * FROM (\n{sql}\n)"
        sql += f"\nLIMIT {int(limit)}"
    return sql


TYPES = {
    "sqlite": {
        "string": "TEXT",
        "integer": "INTEGER",
        "number": "REAL",
        "boolean": "INTEGER",
    },
    "mssql": {
        "string": "NVARCHAR(MAX)",
        "integer": "BIGINT",
        "number": "FLOAT",
        "boolean": "BIT",
    },
    "clickhouse": {
        "string": "String",
        "integer": "Int64",
        "number": "Float64",
        "boolean": "UInt8",
    },
}


class Database:
    def __init__(self, root: Path, profile: Profile):
        self.p = profile
        self.engine = profile.engine
        self.root = root
        self.ch = self.engine == "clickhouse"
        self.ms = self.engine == "mssql"

    def quote(self, name):
        if not name or "\x00" in name:
            raise ValueError("Invalid column name")
        if self.ms:
            return "[" + name.replace("]", "]]") + "]"
        if self.ch:
            return (
                chr(96) + name.replace("\\", "\\\\").replace(chr(96), "\\x60") + chr(96)
            )
        return '"' + name.replace('"', '""') + '"'

    def table(self, name):
        parts = name.split(".") if self.ms else [name]
        if len(parts) > 2:
            raise ValueError("Expected schema.table")
        if self.ms and len(parts) == 1:
            parts.insert(0, "dbo")
        return ".".join(map(self.quote, parts))

    def sqlite_path(self):
        name = self.p.database
        if not re.fullmatch(
            r"[\w -][\w .-]*\.(db|sqlite|sqlite3)", name, re.IGNORECASE
        ):
            raise ValueError("Use a .db, .sqlite or .sqlite3 filename")
        folder = self.root / "sqlite"
        folder.mkdir(exist_ok=True)
        path = folder / name
        if path.is_symlink() or path.is_reserved():
            raise ValueError("Invalid SQLite file")
        return path

    @contextmanager
    def open(self, write=False):
        p = self.p
        if self.ch:
            import clickhouse_connect

            con = clickhouse_connect.get_client(
                host=p.host,
                port=p.port or (8443 if p.secure else 8123),
                username=p.user,
                password=p.password,
                database=p.database,
                secure=p.secure,
                settings={} if write else {"readonly": 1},
            )
        elif self.ms:
            import pymssql

            con = pymssql.connect(
                server=p.host,
                port=str(p.port or 1433),
                user=p.user,
                password=p.password,
                database=p.database,
                login_timeout=10,
                encryption="require" if p.secure else "request",
            )
        else:
            file = self.sqlite_path()
            con = sqlite3.connect(
                file.as_uri() + ("?mode=rwc" if write else "?mode=ro"), uri=True
            )
            con.execute("PRAGMA trusted_schema=OFF")
            if not write:
                con.execute("PRAGMA query_only=ON")
        with closing(con):
            yield con
            if write and not self.ch:
                con.commit()

    def rows(self, con, sql, params=None):
        if self.ch:
            with con.query_rows_stream(sql, parameters=params) as stream:
                names = stream.source.column_names
                for block in stream:
                    yield self.record(names, block)
        else:
            with closing(con.cursor()) as cursor:
                if params:
                    cursor.execute(sql, params)
                else:
                    cursor.execute(sql)
                names = [col[0] for col in cursor.description]
                while batch := cursor.fetchmany(256):
                    for row in batch:
                        yield self.record(names, row)

    @staticmethod
    def record(names, values):
        if len(set(names)) != len(names) or not all(names):
            raise ValueError("Give each result column a unique name")
        return dict(zip(names, values))

    def tables(self, con):
        sql = (
            "SHOW TABLES"
            if self.ch
            else "SELECT TABLE_SCHEMA + '.' + TABLE_NAME AS tbl FROM INFORMATION_SCHEMA.TABLES"
            if self.ms
            else "SELECT name FROM sqlite_master WHERE type IN ('table','view') AND name NOT LIKE 'sqlite_%'"
        )
        return sorted(next(iter(row.values())) for row in self.rows(con, sql))

    def columns(self, con, table):
        if self.ch:
            return {
                r["name"]: r["type"]
                for r in self.rows(con, "DESCRIBE TABLE " + self.table(table))
            }
        if self.ms:
            with closing(con.cursor()) as cur:
                cur.execute(
                    "SELECT name, TYPE_NAME(user_type_id), max_length FROM sys.columns WHERE object_id=OBJECT_ID(%s) ORDER BY column_id",
                    (self.table(table),),
                )
                return {
                    n: t.upper() + ("(MAX)" if size == -1 else "") for n, t, size in cur
                }
        return {
            r[1]: r[2].upper()
            for r in con.execute("PRAGMA table_info(" + self.table(table) + ")")
        }

    def _relation(self, con, source):
        if source.sql:
            if TOKEN in source.sql:
                raise ValueError(
                    "Remove {{partition_filter}} for automatic ID paging. Use the ID column returned by your query."
                )
            inner = checked_sql(source.sql, self.engine)
            return f"(\n{inner}\n) AS dw_source", []
        columns = self.columns(con, source.table)
        if not source.columns or not set(source.columns) <= columns.keys():
            raise ValueError("Select valid source columns")
        terms = []
        if source.date:
            if source.date not in columns:
                raise ValueError("Invalid date column")
            date = self.quote(source.date)
            if source.start:
                terms.append(f"{date} >= '{source.start.isoformat()}'")
            if source.end:
                terms.append(
                    f"{date} < '{(source.end + dt.timedelta(days=1)).isoformat()}'"
                )

        if source.partition and not set(source.partition.columns) <= columns.keys():
            raise ValueError("Invalid partition column")
        return self.table(source.table), terms

    def resolve_bounds(self, source):
        """Freeze only missing ID bounds using the same filtered relation as pages."""
        p = source.partition
        if not p or not p.needs_bounds:
            return source
        key = self.quote(p.columns[0])
        with self.open() as con:
            relation, terms = self._relation(con, source)
            terms.append(f"{key} IS NOT NULL")
            query = (
                f"SELECT MIN({key}) AS dw_first, MAX({key}) AS dw_last "
                f"FROM {relation} WHERE " + " AND ".join(terms)
            )
            if self.ch:
                query += " HAVING count() > 0"
            with closing(self.rows(con, query)) as rows:
                bounds = next(rows, None)
        if not bounds or bounds["dw_first"] is None:
            raise ValueError(
                "No matching rows with a non-null ID. Check your filters or choose a different ID."
            )
        first, last = bounds["dw_first"], bounds["dw_last"]
        if type(first) is not int or type(last) is not int:
            raise ValueError(
                "Automatic paging needs an integer ID. Choose an integer column or use a single query."
            )
        frozen = Partition.model_validate(
            {
                **p.model_dump(),
                "start": p.start or str(first),
                "end": p.end or str(last + 1),
            }
        )
        return source.model_copy(update={"partition": frozen})

    def read(self, source, cap=None, *, window=None):
        p = source.partition
        keyset = p and p.kind == "keyset"
        if p and window is None:
            raise ValueError("A partitioned read requires explicit bounds")
        params = {}
        if p:
            clause, params = predicate(self, p, window, bool(source.sql) and not keyset)
            if keyset:
                cap = min(cap or window.width + 1, window.width + 1)
        limit = min(filter(None, (source.limit, cap)), default=None)
        with self.open() as con:
            if source.sql and not keyset:
                if p:
                    check_template(source.sql, self.engine)
                    sql = checked_sql(
                        source.sql.replace(TOKEN, MARK), self.engine, limit
                    )
                    if self.ch and params:
                        sql = sql.replace("%", "%%")
                    sql = sql.replace(MARK, clause)
                else:
                    sql = checked_sql(source.sql, self.engine, limit)
            else:
                relation, terms = self._relation(con, source)
                if self.ch and params:
                    relation = relation.replace("%", "%%")
                prefix = f"TOP {limit} " if self.ms and limit else ""
                fields = (
                    "*" if source.sql else ", ".join(map(self.quote, source.columns))
                )
                sql = f"SELECT {prefix}{fields} FROM {relation}"
                if p:
                    terms.append(clause)
                if terms:
                    sql += " WHERE " + " AND ".join(terms)
                if keyset:
                    sql += " ORDER BY " + self.quote(p.columns[0])
                if limit and not self.ms:
                    sql += f" LIMIT {limit}"
            with closing(
                self.rows(con, sql, params) if params else self.rows(con, sql)
            ) as rows:
                previous = None
                for i, row in enumerate(rows, 1):
                    if p and p.kind == "keyset":
                        value = row[p.columns[0]]
                        if type(value) is not int or (
                            previous is not None and value <= previous
                        ):
                            raise ValueError(
                                f"Keyset requires a unique integer key. Check {p.columns[0]} for repeated values or use advanced ranges to keep repeated IDs together."
                            )
                        if i > window.width:
                            break
                        previous = value
                    yield row
                    if limit and i >= limit:
                        break

    def sample(self, source, cap):
        p = source.partition
        if not p:
            yield from self.read(source, cap)
            return
        w = p.first(True)
        while True:
            emitted = False
            try:
                with closing(self.read(source, cap, window=w)) as rows:
                    for row in rows:
                        emitted = True
                        yield row
                return
            except Exception as exc:
                smaller = w.shrink(p)
                if emitted or not smaller or not memory_error(exc):
                    raise
                w = smaller

    def types(self, schema):
        cols = {
            "run_id": "NVARCHAR(36)" if self.ms else TYPES[self.engine]["string"],
            "row_number_id": TYPES[self.engine]["integer"],
        }
        for k, kind in schema.items():
            if k.casefold() in {c.casefold() for c in cols}:
                raise ValueError(f"Duplicate or reserved field {k}")
            t = TYPES[self.engine][kind]
            cols[k] = f"Nullable({t})" if self.ch else t
        return cols

    def validate(self, target, schema, resume=False):
        types = self.types(schema)
        with self.open(True) as con:
            exists = target.table in self.tables(con)
            if target.create and not resume:
                if exists:
                    raise ValueError(
                        "Table already exists. Select existing table or change name."
                    )
                return
            actual = self.columns(con, target.table)
            if self.ms and actual.get("run_id") == "NVARCHAR":
                with closing(con.cursor()) as cur:
                    cur.execute(
                        "SELECT COL_LENGTH(%s,'run_id')", (self.table(target.table),)
                    )
                    if cur.fetchone()[0] == 72:
                        actual["run_id"] = "NVARCHAR(36)"
            if actual != types:
                raise ValueError(f"Schema mismatch. Expected {types}. Found {actual}")

    def create(self, target, schema):
        cols = [self.quote(k) + " " + t for k, t in self.types(schema).items()]
        if not self.ch:
            cols.append("PRIMARY KEY (run_id,row_number_id)")
        sql = "CREATE TABLE " + self.table(target.table) + " (" + ", ".join(cols) + ")"
        if self.ch:
            sql += " ENGINE=MergeTree ORDER BY (run_id,row_number_id)"
        with self.open(True) as con:
            if self.ch:
                con.command(sql)
            else:
                con.cursor().execute(sql)

    def upload(self, target, schema, run, batch):
        # Reconcile a committed insert whose local acknowledgement was interrupted.
        table = self.table(target.table)
        names = list(self.types(schema))
        with self.open(True) as con:
            ids = [row[0] for row in batch]
            existing = {
                r["row_number_id"]
                for r in self.rows(
                    con,
                    f"SELECT row_number_id FROM {table} WHERE run_id='{run}' AND row_number_id BETWEEN {min(ids)} AND {max(ids)}",
                )
            }
            data = [
                [run, i, *(row[k] for k in schema)]
                for i, row in batch
                if i not in existing
            ]
            if not data:
                return
            if self.ch:
                con.insert(target.table, data, column_names=names)
            else:
                marks = ",".join(["%s" if self.ms else "?"] * len(names))
                fields = ",".join(map(self.quote, names))
                con.cursor().executemany(
                    f"INSERT INTO {table} ({fields}) VALUES ({marks})", data
                )
