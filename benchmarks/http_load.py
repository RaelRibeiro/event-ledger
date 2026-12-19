import argparse
import json
import math
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection

parser = argparse.ArgumentParser()
parser.add_argument("--port", type=int, required=True)
parser.add_argument("--clients", type=int, default=8)
parser.add_argument("--requests", type=int, default=240)
args = parser.parse_args()
if not 1 <= args.clients <= args.requests:
    parser.error("Set 1 <= clients <= requests")
path = "/outbox"
body = None
headers = {}
method = "POST" if body else "GET"


def run(count):
    def client(index):
        samples = []
        conn = HTTPConnection("127.0.0.1", args.port, timeout=10)
        try:
            for _ in range(index, count, args.clients):
                start = time.perf_counter()
                conn.request(method, path, body, headers)
                response = conn.getresponse()
                payload = response.read()
                duration = time.perf_counter() - start
                if response.status != 200 or not (isinstance(json.loads(payload),list)):
                    raise RuntimeError(f"Unexpected response {response.status}")
                samples.append(round(duration * 1000, 4))
        finally:
            conn.close()
        return samples

    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.clients) as pool:
        values = [ms for batch in pool.map(client, range(args.clients)) for ms in batch]
    duration = time.perf_counter() - start
    values.sort()
    return {"path": path, "clients": args.clients, "requests": count, "system": platform.system(),
            "requests_per_second": round(count/duration, 2),
            "percentiles_ms": {p: values[math.ceil(count*p/100)-1] for p in [50,95,99]},
            "sorted_ms": values}


run(args.clients*2)
print(json.dumps(run(args.requests), indent=2))
