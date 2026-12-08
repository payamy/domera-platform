import logging
import re

from psycopg2 import OperationalError

from domera.repositories.postgres import PostgresSource, postgres_profiles
from domera.services.errors import Conflict, InvalidRequest, NotFound, Unavailable

log = logging.getLogger(__name__)


class SourceService:
    def __init__(self, jobs):
        self.jobs = jobs
        self.profiles = {
            **{name: PostgresSource(settings) for name, settings in jobs.postgres_profiles().items()},
            **postgres_profiles(),
        }

    def list_profiles(self):
        return list(self.profiles)

    def get(self, name):
        source = self.profiles.get(name)
        if source is None:
            raise NotFound("PostgreSQL connection profile not found.")
        return source

    def add_profile(self, name, host, port, database, user, password):
        if name in self.profiles:
            raise Conflict("A PostgreSQL profile with that name already exists.")
        settings = {"host": host, "port": port, "dbname": database, "user": user, "password": password}
        source = PostgresSource(settings)
        try:
            source.check_connection()
        except OperationalError as exc:
            failure = str(exc).lower()
            if "password authentication failed" in failure or "no password supplied" in failure:
                detail = "PostgreSQL rejected the username or password."
            elif "does not exist" in failure and "database" in failure:
                detail = "PostgreSQL could not find that database."
            elif "pg_hba.conf" in failure:
                detail = "PostgreSQL does not permit this connection. Check its client access rules."
            else:
                detail = "Domera could not reach PostgreSQL. Check the host, port, and network access."
            raise InvalidRequest(detail) from None

        if name is None:
            name = self._save_auto_named_profile(database, settings)
        elif not self.jobs.add_postgres_profile(name, settings):
            raise Conflict("A PostgreSQL profile with that name already exists.")
        self.profiles[name] = source
        return {"name": name}

    def _save_auto_named_profile(self, database, settings):
        base = re.sub(r"[^a-z0-9_]+", "_", database.lower()).strip("_")
        if not re.match(r"[a-z]", base):
            base = f"postgres_{base}".rstrip("_")
        name = base[:63]
        for suffix in range(2, 10002):
            if name not in self.profiles and self.jobs.add_postgres_profile(name, settings):
                return name
            ending = f"_{suffix}"
            name = base[:63 - len(ending)] + ending
        raise Conflict("Choose a unique profile name.")

    def tables(self, profile):
        source = self.get(profile)
        try:
            return source.tables()
        except Exception:
            log.exception("Could not list PostgreSQL tables")
            raise Unavailable("Could not list PostgreSQL tables. Check the source connection.") from None

    def preview(self, profile, schema, table, limit):
        source = self.get(profile)
        try:
            return source.preview(schema, table, limit)
        except Exception:
            raise Unavailable("Could not preview the PostgreSQL table.") from None
