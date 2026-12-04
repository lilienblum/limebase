# /// script
# requires-python = ">=3.10"
# dependencies = ["celery[redis]==5.7.0", "kombu==5.7.0", "redis==6.4.0"]
# ///
"""Run with uv run e2e/manual/celery_smoke.py after building the release server."""
import os
import subprocess
import sys

from celery import Celery
from celery.contrib.testing.worker import start_worker

from redis_fixture import redis_server


def smoke(url):
    app = Celery("limebase", broker=url, backend=url)
    app.conf.update(task_acks_late=True, task_default_queue="limebase-celery")

    @app.task(bind=True, max_retries=1)
    def render(task, value):
        if not task.request.retries:
            raise task.retry(countdown=1)
        return value.upper()

    with app, start_worker(app, pool="solo", perform_ping_check=False):
        result = render.delay("hello")
        assert result.get(timeout=30) == "HELLO"
        result.forget()


if __name__ == "__main__":
    if sys.argv[1:] == ["--worker-test"]:
        smoke(os.environ["QUEUE_TEST_URL"])
    else:
        # Keep the store alive until Celery has released its result subscriptions.
        with redis_server() as url:
            subprocess.run(
                [sys.executable, __file__, "--worker-test"],
                env=os.environ | {"QUEUE_TEST_URL": url}, timeout=60, check=True,
            )
        print("Celery 5.7.0: published, retried, acknowledged and retrieved result")
