import logging

from pyspark.errors import AnalysisException

from domera.services.errors import InvalidRequest, NotFound, Unavailable

log = logging.getLogger(__name__)


class WarehouseService:
    def __init__(self, warehouse):
        self.warehouse = warehouse

    def tables(self):
        try:
            return self.warehouse.tables()
        except Exception:
            log.exception("Could not list Delta tables")
            raise Unavailable("Could not list Delta tables. Check the Spark catalog connection.") from None

    def query(self, sql, limit):
        try:
            return self.warehouse.query(sql, limit)
        except (AnalysisException, ValueError) as exc:
            raise InvalidRequest(str(exc).split("\n", 1)[0][:400]) from None
        except Exception:
            log.exception("SQL query failed")
            raise Unavailable("Could not run the query. See the platform logs for details.") from None

    def preview(self, name, limit):
        try:
            preview = self.warehouse.preview(name, limit)
        except Exception:
            log.exception("Could not preview Delta table %s", name)
            raise Unavailable("Could not read the Delta table. See the platform logs for details.") from None
        if preview is None:
            raise NotFound("Delta table not found.")
        return preview
