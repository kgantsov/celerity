"""A Python Celery worker for checking that Go producers interoperate with Celery.

It registers hello.add, the task _examples/client publishes, under the same
name as _examples/worker, so the client can publish to either one. Run it from this directory:

    uv run --with 'celery[redis]' celery -A tasks worker -Q celery --loglevel=info

then, from the repository root:

    go run ./_examples/client
"""

from celery import Celery

app = Celery(
    "hello",
    broker="amqp://guest:guest@localhost:5672//",
    backend="redis://localhost:6379/0",
)


@app.task(name="hello.add")
def add(a, b):
    return a + b


@app.task(name="hello.reindex_file")
def reindex_file(file_id):
    return {"file_id": file_id, "reindexed": True}
