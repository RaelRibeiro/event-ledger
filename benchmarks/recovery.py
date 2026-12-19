import concurrent.futures
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import Request, urlopen

import psutil


def request(path, body=None):
    raw = json.dumps(body).encode() if body is not None else None
    req = Request("http://"+address+path, data=raw, headers={"Content-Type":"application/json"})
    with urlopen(req, timeout=10) as response:
        return response.status, json.loads(response.read() or b"null")


def start():
    server = subprocess.Popen([sys.argv[1]], env=dict(os.environ, EVENT_DB=database, EVENT_BIND=address))
    for _ in range(100):
        if server.poll() is not None:
            raise RuntimeError("Startup failed")
        try:
            request("/outbox")
            return server
        except OSError:
            time.sleep(0.05)
    server.terminate()
    raise TimeoutError("Ledger did not start")


def send(i):
    payload = {"id":"load-"+str(i % 100), "account":"demo", "amount_cents":100}
    begin = time.perf_counter()
    code, event = request("/events", payload)
    if event != payload or code not in (200,201):
        raise RuntimeError("Receipt mismatch")
    return code, round(1000*(time.perf_counter()-begin),3), process.memory_info().rss


with tempfile.TemporaryDirectory() as tmp:
    database = str(Path(tmp) / "ledger.sqlite")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1",0))
        address = "127.0.0.1:"+str(sock.getsockname()[1])
    server = start()
    try:
        process = psutil.Process(server.pid)
        begin = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            samples = list(pool.map(send, range(400)))
        elapsed = time.perf_counter()-begin
        assert sum(code == 201 for code, _, _ in samples) == 100
        for i in range(40):
            assert request(f"/outbox/load-{i}/ack", {})[0] == 204
    finally:
        server.kill()
        server.wait()
    server = start()
    try:
        pending = request("/outbox")[1]
        assert {item["event"]["id"] for item in pending} == {f"load-{i}" for i in range(40,100)}
        assert request("/outbox/load-0/ack", {})[0] == 204
        assert len(request("/outbox")[1]) == 60
    finally:
        server.terminate()
        server.wait()
    times = sorted(t for _, t, _ in samples)
    print(json.dumps({"requests":400,"clients":8,"created":100,"retried":300,"pending_after_restart":60,
                      "max_sampled_rss_bytes":max(size for _,_,size in samples),
                      "requests_per_second":round(400/elapsed,2),
                      "percentiles_ms":{p:times[math.ceil(p*len(times)/100)-1] for p in [50,95,99]},
                      "sorted_ms":times},indent=2))
