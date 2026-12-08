import json
import os
import re
from contextlib import closing
from urllib.parse import quote

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import quote_ident


def pg_settings():
    return {
        "host": os.getenv("PGHOST", "localhost"),
        "port": int(os.getenv("PGPORT", "5432")),
        "dbname": os.getenv("PGDATABASE", "domera"),
        "user": os.getenv("PGUSER", "domera"),
        "password": os.getenv("PGPASSWORD", "domera"),
    }


def postgres_profiles():
    profiles = {"default": PostgresSource(pg_settings())}
    try:
        configured = json.loads(os.getenv("DOMERA_POSTGRES_PROFILES") or "{}")
        if not isinstance(configured, dict):
            raise ValueError
        for name, config in configured.items():
            if name == "default" or not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", name):
                raise ValueError
            required = {"host", "database", "user", "password"}
            if not isinstance(config, dict) or config.keys() - (required | {"port"}):
                raise ValueError
            if any(not isinstance(config.get(key), str) or not config[key] for key in required):
                raise ValueError
            port = config.get("port", 5432)
            if type(port) is not int or not 1 <= port <= 65535:
                raise ValueError
            profiles[name] = PostgresSource({
                "host": config["host"], "port": port, "dbname": config["database"],
                "user": config["user"], "password": config["password"],
            })
    except ValueError:
        raise ValueError("Invalid DOMERA_POSTGRES_PROFILES configuration. See the README.") from None
    return profiles


class PostgresSource:
    def __init__(self, settings=None):
        self.settings = settings if settings is not None else pg_settings()

    def check_connection(self):
        with closing(psycopg2.connect(**self.settings, connect_timeout=5)):
            pass

    def tables(self):
        with closing(psycopg2.connect(**self.settings, connect_timeout=5)) as conn, conn.cursor() as cursor:
            cursor.execute("""
                SELECT n.nspname, c.relname
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
                WHERE c.relkind IN ('r', 'p')
                  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
                  AND n.nspname NOT LIKE 'pg!_%' ESCAPE '!'
                  AND has_schema_privilege(n.oid, 'USAGE')
                  AND has_table_privilege(c.oid, 'SELECT')
                ORDER BY n.nspname, c.relname
            """)
            return [{"schema": schema, "table": table} for schema, table in cursor]

    def preview(self, schema, table, limit):
        relation = sql.Identifier(schema, table)
        with closing(psycopg2.connect(**self.settings, connect_timeout=5)) as conn:
            conn.set_session(readonly=True)
            with conn.cursor() as cursor:
                cursor.execute("SET LOCAL statement_timeout = '10s'")
                cursor.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(relation))
                fields = cursor.description
                cursor.execute(
                    "SELECT oid, format_type(oid, NULL) FROM pg_type WHERE oid = ANY(%s::oid[])",
                    ([column.type_code for column in fields],),
                )
                types = dict(cursor.fetchall())
                cursor.execute(sql.SQL(
                    "SELECT to_jsonb(sample) FROM (SELECT * FROM {} LIMIT %s) AS sample"
                ).format(relation), (limit,))
                return {
                    "columns": [{"name": col.name, "type": types.get(col.type_code, "")} for col in fields],
                    "rows": [row[0] for row in cursor],
                }

    def read(self, spark, schema, table):
        settings = self.settings
        with closing(psycopg2.connect(**settings, connect_timeout=5)) as conn:
            qualified_schema = quote_ident(schema, conn)
            quoted_table = quote_ident(table, conn)

        host = settings["host"]
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        database = quote(settings["dbname"], safe="")
        url = f'jdbc:postgresql://{host}:{settings["port"]}/{database}'
        return spark.read.jdbc(
            url,
            f"{qualified_schema}.{quoted_table}",
            properties={
                "user": settings["user"],
                "password": settings["password"],
                "driver": "org.postgresql.Driver",
                "fetchsize": "10000",
            },
        )
