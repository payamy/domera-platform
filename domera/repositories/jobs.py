import json
import os
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class Jobs:
    def __init__(self, path: Path):
        self.path = path
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            os.fchmod(fd, 0o600)
        finally:
            os.close(fd)
        with closing(self.connect()) as conn, conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    source_schema TEXT NOT NULL,
                    source_table TEXT NOT NULL,
                    target_table TEXT NOT NULL,
                    status TEXT NOT NULL,
                    submitted_at TEXT NOT NULL,
                    started_at TEXT,
                    finished_at TEXT,
                    error TEXT
                )
            """)
            columns = {row["name"] for row in conn.execute("PRAGMA table_info(jobs)")}
            if "model_spec" not in columns:
                conn.execute("ALTER TABLE jobs ADD COLUMN model_spec TEXT")
            if "source_profile" not in columns:
                conn.execute("ALTER TABLE jobs ADD COLUMN source_profile TEXT")
                conn.execute("UPDATE jobs SET source_profile = 'default' WHERE model_spec IS NULL")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS models (
                    target_table TEXT PRIMARY KEY,
                    definition TEXT NOT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS postgres_profiles (
                    name TEXT PRIMARY KEY,
                    settings TEXT NOT NULL
                )
            """)
            conn.execute("""
                UPDATE jobs SET status = 'failed', finished_at = ?, error = ?
                WHERE status = 'running'
            """, (now(), "The platform restarted during this run. Submit again to refresh the table."))

    def connect(self):
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        return conn

    def submit(self, source_schema, source_table, target_table, model_spec=None, source_profile="default"):
        job_id = uuid4().hex
        with closing(self.connect()) as conn, conn:
            conn.execute("""
                INSERT INTO jobs (
                    id, source_schema, source_table, target_table, status, submitted_at, model_spec, source_profile
                )
                VALUES (?, ?, ?, ?, 'queued', ?, ?, ?)
            """, (job_id, source_schema, source_table, target_table, now(),
                  json.dumps(model_spec) if model_spec else None, None if model_spec else source_profile))
            return dict(conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone())

    def get(self, job_id):
        with closing(self.connect()) as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return dict(row) if row else None

    def recent(self):
        with closing(self.connect()) as conn:
            return [dict(row) for row in conn.execute("SELECT * FROM jobs ORDER BY rowid DESC LIMIT 50")]

    def claim(self):
        with closing(self.connect()) as conn, conn:
            row = conn.execute("""
                UPDATE jobs SET status = 'running', started_at = ?
                WHERE rowid = (SELECT rowid FROM jobs WHERE status = 'queued' ORDER BY rowid LIMIT 1)
                RETURNING *
            """, (now(),)).fetchone()
            return dict(row) if row else None

    def finish(self, job_id, error=None):
        with closing(self.connect()) as conn, conn:
            conn.execute("""
                UPDATE jobs SET status = ?, finished_at = ?, error = ? WHERE id = ?
            """, ("failed" if error else "succeeded", now(), error, job_id))

    def models(self):
        with closing(self.connect()) as conn:
            return self._models(conn)

    def postgres_profiles(self):
        with closing(self.connect()) as conn:
            return {row["name"]: json.loads(row["settings"])
                    for row in conn.execute("SELECT * FROM postgres_profiles ORDER BY name")}

    def add_postgres_profile(self, name, settings):
        with closing(self.connect()) as conn, conn:
            return conn.execute("""
                INSERT INTO postgres_profiles (name, settings) VALUES (?, ?)
                ON CONFLICT(name) DO NOTHING
            """, (name, json.dumps(settings))).rowcount == 1

    @staticmethod
    def _models(conn):
        return {
            row["target_table"]: json.loads(row["definition"])
            for row in conn.execute("SELECT * FROM models ORDER BY target_table")
        }

    def save_model(self, definition):
        target = definition["target_table"]
        with closing(self.connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            models = self._models(conn)
            models[target] = definition
            pending = list(definition["inputs"].values())
            visited = set()
            while pending:
                upstream = pending.pop()
                if upstream == target:
                    raise ValueError("This input would create a circular model dependency.")
                if upstream in models and upstream not in visited:
                    visited.add(upstream)
                    pending.extend(models[upstream]["inputs"].values())
            conn.execute("""
                INSERT INTO models (target_table, definition) VALUES (?, ?)
                ON CONFLICT(target_table) DO UPDATE SET definition = excluded.definition
            """, (target, json.dumps(definition)))
        return definition

    def lineage(self):
        with closing(self.connect()) as conn, conn:
            models = self._models(conn)
            runs = conn.execute("""
                SELECT target_table, source_schema, source_table, model_spec, source_profile
                FROM jobs
                WHERE rowid IN (
                    SELECT MAX(rowid) FROM jobs WHERE status = 'succeeded' GROUP BY target_table
                )
                ORDER BY target_table
            """)
            edges = []
            materialized = set()
            for run in runs:
                target = run["target_table"]
                materialized.add(target)
                if run["model_spec"]:
                    inputs = json.loads(run["model_spec"])["inputs"]
                    edges.extend(self._model_edges(target, inputs, "materialized"))
                else:
                    profile = run["source_profile"]
                    schema, table = run["source_schema"], run["source_table"]
                    prefix = "postgres:" if profile == "default" else f"postgres:{profile}:"
                    edges.append({
                        "input": f"{prefix}{schema}.{table}",
                        "output": target, "state": "materialized",
                        "source": {"profile": profile, "schema": schema, "table": table},
                    })
            for target, model in models.items():
                if target not in materialized:
                    edges.extend(self._model_edges(target, model["inputs"], "planned"))
        return edges

    @staticmethod
    def _model_edges(target, inputs, state):
        return [{"input": source, "output": target, "state": state} for source in sorted(set(inputs.values()))]
