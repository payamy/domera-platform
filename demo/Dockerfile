FROM python:3.11-slim-bookworm
WORKDIR /app
RUN pip install --no-cache-dir psycopg2-binary==2.9.9
COPY demo/generator ./generator
ENTRYPOINT ["python", "-m", "generator.main"]
