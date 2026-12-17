import argparse, http.client, json, subprocess, threading, time
from concurrent.futures import ThreadPoolExecutor

ap = argparse.ArgumentParser()
ap.add_argument("n", type=int, help="number of jobs")
ap.add_argument("--threads", type=int, default=16, help="parallel submitters")
ap.add_argument("--type", default="NOOP", help="job type: NOOP, EMAIL, ...")
args = ap.parse_args()

N = args.n
BODY = json.dumps({"type": args.type, "payload": {"to": "bench@example.com"}})
local = threading.local()

def psql(sql):
    out = subprocess.run(
        ["docker", "exec", "jobqueue-postgres", "psql", "-U", "jobqueue",
         "-d", "jobqueue", "-t", "-A", "-c", sql],
        capture_output=True, text=True)
    return out.stdout.strip()

def post(_):
    c = getattr(local, "c", None)
    if c is None:
        c = local.c = http.client.HTTPConnection("localhost", 8080)
    c.request("POST", "/api/jobs", BODY, {"Content-Type": "application/json"})
    r = c.getresponse()
    r.read()
    return r.status

psql("TRUNCATE jobs")
t0 = time.time()
with ThreadPoolExecutor(args.threads) as ex:
    statuses = list(ex.map(post, range(N)))
t_submit = time.time() - t0
ok = sum(1 for s in statuses if s == 201)

while int(psql("select count(*) from jobs where status='COMPLETED'") or 0) < ok:
    time.sleep(0.5)
t_total = time.time() - t0

print(f"type={args.type}  submitted {ok}/{N} in {t_submit:.1f}s  ({ok / t_submit:.0f} jobs/s accepted)")
print(f"all completed in {t_total:.1f}s  ({ok / t_total:.0f} jobs/s end to end)")
print("latency (created -> completed), seconds:")
print(psql(
    "select 'p50='||round(percentile_cont(0.5) within group (order by extract(epoch from updated_at-created_at))::numeric,2)"
    "||' p95='||round(percentile_cont(0.95) within group (order by extract(epoch from updated_at-created_at))::numeric,2)"
    "||' p99='||round(percentile_cont(0.99) within group (order by extract(epoch from updated_at-created_at))::numeric,2)"
    " from jobs"))