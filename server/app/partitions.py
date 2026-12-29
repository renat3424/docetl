"""Frozen source bounds and one resumable, half-open extraction window."""

import datetime as dt
import re
from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, Field, model_validator

TOKEN = "{{partition_filter}}"
MARK = "__dw_partition_predicate__"
EPOCH = dt.datetime(1970, 1, 1)


class Partition(BaseModel):
    kind: Literal["date", "number", "keyset", "hash"]
    columns: list[str] = Field(min_length=1)
    start: str = ""
    end: str = ""
    size: int = Field(gt=0)
    minimum: int = Field(default=1, gt=0)
    preview: int = Field(default=0, ge=0)
    groups: list[str] = []

    @property
    def needs_bounds(self):
        return self.kind == "keyset" and (not self.start or not self.end)

    def bounds(self):
        if self.kind == "hash":
            return 0, self.size
        if self.kind == "date":

            def minute(text):
                value = dt.datetime.fromisoformat(text)
                if value.tzinfo or value.second or value.microsecond:
                    raise ValueError("Use whole minutes in database local time")
                return int((value - EPOCH).total_seconds() // 60)

            return minute(self.start), minute(self.end)
        return int(self.start), int(self.end)

    def value(self, n):
        if self.kind != "date":
            return n
        stamp = EPOCH + dt.timedelta(minutes=n)
        return (
            stamp.isoformat(sep=" ")
            if stamp.time() != dt.time()
            else stamp.date().isoformat()
        )

    @model_validator(mode="after")
    def validate_bounds(self):
        self.start, self.end = self.start.strip(), self.end.strip()
        if self.minimum > self.size:
            raise ValueError("Minimum size cannot exceed the initial size")
        if self.kind != "hash" and len(self.columns) != 1:
            raise ValueError("Choose one range column")
        if self.kind == "keyset" and (self.size > 100000 or self.preview):
            raise ValueError(
                "Keyset pages support up to 100000 rows and preview the first page"
            )
        if not all(c.strip() for c in self.columns + self.groups):
            raise ValueError("Choose valid partition columns")
        if self.kind in ("keyset", "number"):
            for supplied in (self.start, self.end):
                if supplied and not re.fullmatch(r"[+-]?[0-9]+", supplied):
                    raise ValueError("ID bounds must be whole numbers")
        if self.needs_bounds:
            return self
        if self.kind != "hash" and (not self.start or not self.end):
            raise ValueError("Choose both the start and end of the range")
        lo, hi = self.bounds()
        if lo >= hi:
            raise ValueError("The end must be greater than the start")
        if self.first(True).lo >= hi:
            raise ValueError("Preview partition outside the chosen range")
        return self

    def first(self, preview=False):
        if preview and self.needs_bounds:
            # Preview uses ORDER BY and LIMIT only. Freeze bounds at job launch.
            return Window(0, self.size, 0)
        lo, hi = self.bounds()
        width = 1 if self.kind == "hash" else self.size
        return Window(lo + (self.preview * width if preview else 0), width, hi)


@dataclass(frozen=True)
class Window:
    lo: int
    width: int
    stop: int

    def end(self, p):
        return self.stop if p.kind == "keyset" else min(self.lo + self.width, self.stop)

    def shrink(self, p):
        length = (
            min(self.width, self.stop - self.lo) if p.kind != "keyset" else self.width
        )
        if p.kind == "hash" or length <= p.minimum:
            return None
        return Window(self.lo, max(p.minimum, length // 2), self.stop)

    def label(self, p):
        if p.kind == "hash":
            return f"Bucket {self.lo + 1} of {p.size}"
        if p.kind == "keyset":
            return f"ID ≥ {self.lo}, up to {self.width} rows"
        return f"[{p.value(self.lo)}, {p.value(self.end(p))})"


def check_template(sql, engine):
    import sqlglot
    from sqlglot import exp

    if sql.count(TOKEN) != 1 or MARK in sql.lower():
        raise ValueError(
            "Place {{partition_filter}} exactly once in the source WHERE clause"
        )
    tree = sqlglot.parse_one(
        sql.replace(TOKEN, MARK), read="tsql" if engine == "mssql" else engine
    )
    marks = [c for c in tree.find_all(exp.Column) if c.name == MARK]
    node = marks[0] if len(marks) == 1 else None
    if node is None or node.table or node.this.args.get("quoted"):
        raise ValueError("Partition filter must be an unquoted predicate")
    while isinstance(node.parent, (exp.And, exp.Paren)):
        node = node.parent
    if not isinstance(node.parent, (exp.Where, exp.PreWhere)):
        raise ValueError(  # noqa: TRY004 - the supplied SQL is invalid
            "Use the partition filter directly in WHERE or PREWHERE, joined with AND"
        )
    if tree.find(exp.Union, exp.Except, exp.Intersect):
        raise ValueError("Use a prepared view for set operations")


def predicate(db, p, window, custom):
    if custom:

        def check(name):
            return all(re.fullmatch(r"[\w]+", s) for s in name.split("."))

        if not all(check(c) for c in p.columns):
            raise ValueError("Use simple column names or alias.column in SQL mode")
    names = [
        ".".join(map(db.quote, c.split("."))) if custom else db.quote(c)
        for c in p.columns
    ]
    if p.kind == "hash":
        if not db.ch:
            raise ValueError("Hash buckets require ClickHouse")
        return f"(cityHash64({', '.join(names)}) % {p.size} = {window.lo})", {}
    column = names[0]
    params = {"dw_lo": p.value(window.lo), "dw_hi": p.value(window.end(p))}

    def bind(k):
        return f"%({k})s" if db.ms or db.ch else ":" + k

    if p.kind == "keyset":
        if p.needs_bounds:
            terms = [f"{column} IS NOT NULL"]
            values = {}
            if p.start:
                terms.append(f"{column} >= {bind('dw_lo')}")
                values["dw_lo"] = int(p.start)
            if p.end:
                terms.append(f"{column} <= {bind('dw_hi')}")
                values["dw_hi"] = int(p.end) - 1
            return "(" + " AND ".join(terms) + ")", values
        # The exclusive end can be 2**63. Bind the last representable ID.
        params["dw_hi"] -= 1
        return f"({column} >= {bind('dw_lo')} AND {column} <= {bind('dw_hi')})", params
    return f"({column} >= {bind('dw_lo')} AND {column} < {bind('dw_hi')})", params


def memory_error(exc):
    text = str(exc).lower()
    return any(
        s in text
        for s in (
            "memory limit",
            "memory_limit_exceeded",
            "code: 241",
            "out of memory",
            "partition buffer exceeded",
        )
    )
