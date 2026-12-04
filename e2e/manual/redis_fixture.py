"""Temporary authenticated disk store for stock Redis client integration tests."""
import base64
from contextlib import contextmanager
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
import time
from urllib.parse import quote


@contextmanager
def redis_server():
    binary = os.environ.get("LIMEBASE_BIN", Path(__file__).resolve().parents[2] / "target/release/limebase")
    token = base64.b64encode(secrets.token_bytes(32)).decode()
    key = base64.b64encode(secrets.token_bytes(32)).decode()
    env = os.environ | {"LIMEBASE_AUTH_TOKEN": token, "LIMEBASE_ENCRYPTION_KEY": key}
    with tempfile.TemporaryDirectory(prefix="limebase-redis-") as directory:
        root = Path(directory)
        server_log = root / "server.log"
        with server_log.open("w") as log, subprocess.Popen(
            [binary, "--listen", "127.0.0.1:0", "--redis-listen", "127.0.0.1:0", "--dir", root / "primary"],
            env=env, stderr=log,
        ) as server:
            try:
                deadline = time.monotonic() + 15
                while True:
                    match = re.search(r"Serving Limebase Redis on 127\.0\.0\.1:(\d+)", server_log.read_text())
                    if match:
                        break
                    if server.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError(server_log.read_text())
                    time.sleep(0.05)
                yield f"redis://disk%2Fjobs:{quote(token, safe='')}@127.0.0.1:{match[1]}/0"
            finally:
                server.terminate()
                try:
                    server.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()
