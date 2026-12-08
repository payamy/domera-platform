import json
import os
import re
from contextlib import closing
from pathlib import Path
from threading import Lock
from urllib.parse import quote

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import quote_ident
from pipeforge.engine.spark import SparkWrapper
from pipeforge.sink.delta import DeltaSink
from pyspark.sql.functions import lit

from domera.model_logic import DataFrameLogic, ModelError, sql_query, warehouse_query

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


def spark_identifier(name):
    return "`" + name.replace("`", "``") + "`"

WAREHOUSE_SCHEMAS = ("bronze", "silver", "gold")


class DeltaWarehouse:
    def __init__(self, data_dir: Path):
        self.data_dir = data_dir
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.metastore_uri = os.getenv("SPARK_METASTORE_URI", "")
        self.warehouse_location = os.getenv("SPARK_WAREHOUSE_LOCATION", "")
        self._engine = None
        self._lock = Lock()

    def engine(self):
        with self._lock:
            if self._engine is None:
                options = {
                    "spark.sql.shuffle.partitions": "4",
                    "spark.sql.session.timeZone": "UTC",
                    "spark.sql.caseSensitive": "true",
                    "spark.ui.enabled": "false",
                }
                options.update(json.loads(os.getenv("SPARK_CONF_JSON") or "{}"))
                if self.metastore_uri:
                    options["spark.hadoop.hive.metastore.uris"] = self.metastore_uri
                else:
                    options["spark.hadoop.javax.jdo.option.ConnectionURL"] = (
                        f"jdbc:derby:{self.data_dir / 'metastore'};create=true"
                    )
                packages = os.getenv("SPARK_EXTRA_PACKAGES", "")
                engine = SparkWrapper(
                    dependencies=["org.postgresql:postgresql:42.7.3", *packages.split()],
                    master=os.getenv("SPARK_MASTER", "local[2]"),
                    app_name="Domera",
                    enable_delta=True,
                    warehouse_location=self.warehouse_location or (self.data_dir / "warehouse").as_uri(),
                    metastore_uri=self.metastore_uri,
                    spark_conf=options,
                )
                for schema in WAREHOUSE_SCHEMAS:
                    location = ""
                    if not self.metastore_uri and not self.warehouse_location:
                        location = f" LOCATION '{(self.data_dir / 'delta' / schema).as_uri()}'"
                    engine.spark.sql(f"CREATE DATABASE IF NOT EXISTS `{schema}`{location}")
                self._engine = engine
        return self._engine

    def load(self, source, schema, table, target):
        spark = self.engine().spark
        frame = source.read(spark, schema, table)
        self._write(spark, frame, target if "." in target else f"bronze.{target}")

    def build_model(self, model):
        spark = self.engine().spark.newSession()
        frames = {}
        for alias, name in model["inputs"].items():
            table = self._table_name(name)
            if not spark.catalog.tableExists(table) or not self._is_delta(spark, table):
                raise ModelError(f"Delta input {name!r} is missing. Ingest or build it first.")
            frames[alias] = spark.table(table)
        if model["language"] == "sql":
            query = sql_query(model["code"], frames)
            for alias, frame in frames.items():
                frame.createOrReplaceTempView(alias)
            result = spark.sql(query)
        else:
            result = DataFrameLogic(model["code"], frames).run(frames)
        self._write(spark, result, model["target_table"])

    def _write(self, spark, frame, target):
        # A constant partition expression lets the sink handle any table schema.
        schema, name = target.split(".", 1)
        sink = DeltaSink(table=spark_identifier(name), db_name=spark_identifier(schema), partition_col=lit(1))
        code, message = sink.full_load(frame, spark)
        if code != 0:
            raise RuntimeError(message)

    def tables(self):
        spark = self.engine().spark
        return [
            {"name": f"{schema}.{table.name}", "schema": schema}
            for schema in WAREHOUSE_SCHEMAS
            for table in sorted(spark.catalog.listTables(schema), key=lambda item: item.name)
            if not table.isTemporary and table.tableType != "VIEW"
            and self._is_delta(spark, self._table_name(f"{schema}.{table.name}"))
        ]

    @staticmethod
    def _table_name(name):
        schema, separator, table = name.partition(".")
        if not separator:
            schema, table = "bronze", schema
        if schema not in WAREHOUSE_SCHEMAS or not table:
            raise ModelError("Use a bronze, silver, or gold table.")
        return f"{spark_identifier(schema)}.{spark_identifier(table)}"

    @staticmethod
    def _is_delta(spark, table):
        details = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
        return any(row.col_name == "Provider" and row.data_type == "delta" for row in details)

    def preview(self, name, limit):
        spark = self.engine().spark
        table = self._table_name(name)
        if not spark.catalog.tableExists(table) or not self._is_delta(spark, table):
            return None
        frame = spark.table(table)
        return {
            "name": name,
            "columns": [{"name": field.name, "type": field.dataType.simpleString()} for field in frame.schema],
            "rows": [json.loads(row) for row in frame.limit(limit).toJSON().collect()],
        }

    def query(self, code, limit):
        statement, tables = warehouse_query(code, WAREHOUSE_SCHEMAS)
        spark = self.engine().spark.newSession()
        for schema, name in tables:
            table = self._table_name(f"{schema}.{name}")
            if not spark.catalog.tableExists(table) or not self._is_delta(spark, table):
                raise ModelError(f"Delta table {schema}.{name} was not found.")
        frame = spark.sql(statement)
        # Use unique internal names so joins can return repeated column labels.
        keys = [f"col_{index}" for index in range(len(frame.schema))]
        records = frame.limit(limit + 1).toDF(*keys).toJSON().collect()
        return {
            "columns": [{"name": field.name, "type": field.dataType.simpleString()} for field in frame.schema],
            "rows": [[row.get(key) for key in keys] for row in map(json.loads, records[:limit])],
            "truncated": len(records) > limit,
        }
