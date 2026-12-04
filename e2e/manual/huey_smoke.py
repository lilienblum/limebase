# /// script
# requires-python = ">=3.10"
# dependencies = ["huey==3.5.4", "redis==8.2.0"]
# ///
"""Run with uv run e2e/manual/huey_smoke.py after building the release server."""
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile

from huey import RedisHuey


if __name__ != "__main__":
    # Both producer and worker import this module to share the task registry.
    huey = RedisHuey("limebase-smoke", url=os.environ["HUEY_REDIS_URL"],
                     store_intermediate_errors=False)

    @huey.task()
    def add(a, b):
        return a + b

    @huey.task(retries=1, retry_delay=1, context=True)
    def retry_once(task=None):
        if task.retries:
            raise ValueError("test the scheduled retry")
        return "retried"


def smoke(tmp):
    from redis_fixture import redis_server

    with redis_server() as url:
        os.environ["HUEY_REDIS_URL"] = url + "?protocol=2"
        import huey_smoke as tasks

        worker_env = os.environ | {"PYTHONPATH": str(Path(__file__).resolve().parent), "PYTHONDONTWRITEBYTECODE": "1"}
        worker_log = tmp / "consumer.log"
        with worker_log.open("w") as log, subprocess.Popen(
            [sys.executable, "-m", "huey.bin.huey_consumer", "huey_smoke.huey"],
            stderr=log, stdout=log, env=worker_env,
        ) as consumer:
            try:
                # The normal result path uses Huey's transactional HGET/HDEL pipeline.
                assert tasks.add(20, 22).get(blocking=True, timeout=20) == 42
                assert tasks.add.schedule((3, 4), delay=2).get(blocking=True, timeout=20) == 7
                assert tasks.retry_once().get(blocking=True, timeout=20) == "retried"
                assert consumer.poll() is None
            except BaseException:
                print(worker_log.read_text(), file=sys.stderr)
                raise
            finally:
                if consumer.poll() is None:
                    consumer.send_signal(signal.SIGINT)
                try:
                    consumer.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    consumer.kill()
                    consumer.wait()


if __name__ == "__main__":
    sys.dont_write_bytecode = True
    with tempfile.TemporaryDirectory(prefix="limebase-huey-") as directory:
        smoke(Path(directory))
    print("Huey 3.5.4 with redis-py 8.2.0: result, scheduled task, and delayed retry passed")
