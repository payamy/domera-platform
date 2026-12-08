import json
import logging

from pyspark.errors import AnalysisException

from domera.model_logic import DataFrameLogic, ModelError, sql_query
from domera.services.errors import InvalidRequest, NotFound

log = logging.getLogger(__name__)


class WorkspaceService:
    def __init__(self, jobs, sources, warehouse):
        self.jobs = jobs
        self.sources = sources
        self.warehouse = warehouse

    def submit_run(self, source_profile, source_schema, source_table, target_table):
        self.sources.get(source_profile)
        target = target_table if target_table.startswith("bronze.") else f"bronze.{target_table}"
        return self.jobs.submit(source_schema, source_table, target, source_profile=source_profile)

    def recent_runs(self):
        return self.jobs.recent()

    def run_status(self, job_id):
        job = self.jobs.get(job_id)
        if job is None:
            raise NotFound("Run not found.")
        return job

    def list_models(self):
        return list(self.jobs.models().values())

    def save_model(self, layer, name, language, inputs, code):
        target = f"{layer}.{name}"
        qualified_inputs = {
            alias: table if "." in table else f"bronze.{table}" for alias, table in inputs.items()
        }
        allowed = {"bronze", "silver"} if layer == "silver" else {"bronze", "silver", "gold"}
        for table in qualified_inputs.values():
            schema, _, name_part = table.partition(".")
            if schema not in allowed or not name_part:
                raise InvalidRequest("Choose an input from the same layer or an upstream layer.")
        try:
            if language == "sql":
                sql_query(code, inputs)
            else:
                DataFrameLogic(code, inputs)
            return self.jobs.save_model({
                "layer": layer, "name": name, "language": language, "inputs": qualified_inputs,
                "code": code, "target_table": target,
            })
        except ValueError as exc:
            raise InvalidRequest(str(exc)) from None

    def build_model(self, target):
        model = self.jobs.models().get(target)
        if model is None:
            raise NotFound("Model not found.")
        return self.jobs.submit(model["layer"], model["name"], target, model_spec=model)

    def lineage(self):
        return self.jobs.lineage()

    def process_queue(self, stop):
        while not stop.is_set():
            job = self.jobs.claim()
            if job is None:
                stop.wait(0.5)
                continue
            self._process_run(job)

    def _process_run(self, job):
        job_id = job["id"]
        try:
            if job["model_spec"]:
                self.warehouse.build_model(json.loads(job["model_spec"]))
            else:
                source = self.sources.get(job["source_profile"])
                self.warehouse.load(source, job["source_schema"], job["source_table"], job["target_table"])
        except NotFound:
            self.jobs.finish(job_id, "The PostgreSQL connection profile is no longer configured.")
        except (ModelError, AnalysisException) as exc:
            log.exception("Run %s failed", job_id)
            error = str(exc).split("\n", 1)[0][:400] if job["model_spec"] else (
                "Could not read the source or write the Delta table."
            )
            self.jobs.finish(job_id, error)
        except Exception:
            log.exception("Run %s failed", job_id)
            self.jobs.finish(job_id, "Could not complete the run. See the platform logs for details.")
        else:
            self.jobs.finish(job_id)
