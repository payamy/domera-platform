import json
import os
from pathlib import Path
from threading import Lock

from pipeforge.engine.spark import SparkWrapper
from pipeforge.sink.delta import DeltaSink
from pyspark.sql.functions import lit

from domera.model_logic import DataFrameLogic, ModelError, sql_query, warehouse_query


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
