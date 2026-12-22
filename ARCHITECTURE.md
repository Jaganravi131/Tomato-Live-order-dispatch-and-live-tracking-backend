# Architecture

## Database migrations

Every schema change after the baseline revision is mandatory in a new Alembic revision. Do not rely on `create_all()` to alter existing tables.

- Production deploy start: `alembic upgrade head && uvicorn app.main:app --host 0.0.0.0 --port $PORT`
- Migrations reuse the app engine factory in `app/db.py` and read `DATABASE_URL`.
- The baseline handles existing S1–S3 tables with check-first column/table additions.
- Fresh databases should run `alembic upgrade head` before application startup.
