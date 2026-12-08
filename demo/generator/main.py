import argparse
import os
from contextlib import closing
from dataclasses import astuple
from pathlib import Path

import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

from .generator import EventGenerator
from .session import SessionGenerator


def write_catalog(settings):
    with closing(psycopg2.connect(**settings, connect_timeout=5)) as connection, connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(hashtext('domera.ecommerce_catalog'))")
            cursor.execute("""
                CREATE SCHEMA IF NOT EXISTS ecommerce_catalog;
                CREATE TABLE IF NOT EXISTS ecommerce_catalog.products (
                    product_id text,
                    product_name text NOT NULL,
                    category text NOT NULL,
                    merchant_id text,
                    amount numeric(18, 2) NOT NULL,
                    PRIMARY KEY (product_id, merchant_id)
                );
                CREATE TABLE IF NOT EXISTS ecommerce_catalog.merchants (
                    merchant_id text PRIMARY KEY,
                    merchant_name text NOT NULL,
                    city text NOT NULL,
                    country text NOT NULL,
                    joined_date date NOT NULL
                );
                TRUNCATE ecommerce_catalog.products, ecommerce_catalog.merchants;
            """)
            for name in ("products", "merchants"):
                with Path(__file__).with_name(f"{name}.csv").open(newline="", encoding="utf-8") as file:
                    cursor.copy_expert(sql.SQL("COPY {} FROM STDIN WITH (FORMAT CSV, HEADER TRUE)").format(
                        sql.Identifier("ecommerce_catalog", name),
                    ), file)


def write_sessions(settings, generator, sessions, initialize):
    with closing(psycopg2.connect(**settings, connect_timeout=5)) as connection, connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(hashtext('domera.public.ecommerce_events'))")
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS public.ecommerce_events (
                    record_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    event_id text NOT NULL,
                    event_type text NOT NULL,
                    event_time timestamptz NOT NULL,
                    user_id integer NOT NULL,
                    session_id text NOT NULL,
                    device_id text NOT NULL,
                    product_id text,
                    merchant_id text,
                    amount numeric(18, 2),
                    payment_method text,
                    failure_reason text
                )
            """)
            if initialize:
                cursor.execute("SELECT EXISTS (SELECT 1 FROM public.ecommerce_events)")
                if cursor.fetchone()[0]:
                    return 0
            count = 0

            def rows():
                nonlocal count
                for _ in range(sessions):
                    for event in generator.generate_session():
                        count += 1
                        yield astuple(event)

            execute_values(cursor, """
                INSERT INTO public.ecommerce_events (
                    event_id, event_type, event_time, user_id, session_id, device_id,
                    product_id, merchant_id, amount, payment_method, failure_reason
                ) VALUES %s
            """, rows(), page_size=1000)
            return count


def main():
    parser = argparse.ArgumentParser(description="Generate e-commerce sessions in PostgreSQL.")
    parser.add_argument("--sessions", type=int, default=1000)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--initialize", action="store_true", help="Only seed an empty event table.")
    parser.add_argument("--catalog-only", action="store_true", help="Load the product and merchant CSVs only.")
    args = parser.parse_args()
    if args.sessions < 1:
        parser.error("--sessions must be positive")
    settings = {
        "host": os.getenv("PGHOST", "localhost"),
        "port": int(os.getenv("PGPORT", "5432")),
        "dbname": os.getenv("PGDATABASE", "domera"),
        "user": os.getenv("PGUSER", "domera"),
        "password": os.getenv("PGPASSWORD", "domera"),
    }
    write_catalog(settings)
    if args.catalog_only:
        return
    generator = SessionGenerator(EventGenerator(args.seed), seed=args.seed)
    count = write_sessions(settings, generator, args.sessions, args.initialize)
    print(f"Inserted {count} events into public.ecommerce_events.")


if __name__ == "__main__":
    main()
