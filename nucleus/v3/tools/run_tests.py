#!/usr/bin/env python3
"""gate.sh's test step: every test of the workspace, the test binaries side by side.

What `cargo test -q --workspace` does, in the same build, with the same binaries,
arguments, environment and working directories, except that cargo runs one binary
after another and this runs up to SLOTS of them at once.

`--plan DIR` does steps 1 and 2, the only ones that need cargo's build lock, and
writes DIR/plan.json when they held; `--run DIR` does the rest, and fails without it.

  1. `cargo test --no-run` builds, and its JSON names every test executable: the
     expected set.
  2. `cargo test --lib --bins --tests` runs with this script as cargo's runner
     (--record): instead of running a binary it writes down the argv, environment
     and working directory cargo gave it. The two sets must be equal, and not empty.
  3. Each binary's own `--list` gives the number of its tests.
  4. The binaries run, SLOTS at once (two of HEAVY never together), and
     `cargo test --doc` beside them. A binary passes only if it exits 0 AND the last
     line it printed is libtest's `test result: ok.` whose passed + ignored is that
     number, with none failed or filtered out.
  5. Every expected binary must have such a result, or the step fails.

Each output is printed whole when its binary ends, above a `run-tests:` line that
names it and gives its time, processor time and memory; the failures are named again
at the end. A failure never stops the others.
"""
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time

HARD_S = 3600  # one binary; cargo has no limit; the slowest took 25 minutes on the busiest host measured
CARGO = ["cargo", "test", "-q", "--workspace"]
RESULT = re.compile(
    r"test result: ok\. (\d+) passed; 0 failed; (\d+) ignored; 0 measured; 0 filtered out; finished in .*"
)


def say(text):
    print(f"run-tests: {text}", flush=True)


def fail(text):
    say(f"FAIL: {text}")
    sys.exit(1)


def record(into, argv):
    job = {"argv": argv, "cwd": os.getcwd(), "env": dict(os.environ)}
    fd, _ = tempfile.mkstemp(suffix=".job", dir=into)
    with os.fdopen(fd, "w") as f:
        json.dump(job, f)


def slots():
    """How many binaries at once: NV3_TEST_SLOTS, else CARGO_BUILD_JOBS, else half the processors."""
    for name in ("NV3_TEST_SLOTS", "CARGO_BUILD_JOBS"):
        value = os.environ.get(name, "")
        if value:
            if not re.fullmatch(r"[1-9][0-9]?", value):
                fail(f"{name}={value!r} is not a number from 1 to 99")
            return int(value)
    return max(1, len(os.sched_getaffinity(0)) // 2)


def expected():
    p = subprocess.run(
        CARGO + ["--no-run", "--message-format=json-render-diagnostics"],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True)
    if p.returncode != 0:
        fail(f"the build failed (cargo exit {p.returncode})")
    names = {}
    for line in p.stdout.splitlines():
        if not line.startswith("{"):
            continue
        m = json.loads(line)
        if m.get("reason") == "compiler-artifact" and m.get("executable") and m["profile"]["test"]:
            crate = os.path.basename(os.path.dirname(m["manifest_path"]))
            names[m["executable"]] = f"{crate}/{m['target']['kind'][0]}/{m['target']['name']}"
    return names


def recorded(tmp):
    into = os.path.join(tmp, "jobs")
    os.mkdir(into)
    runner = json.dumps([sys.executable, "-I", "-B", os.path.abspath(__file__), "--record", into])
    p = subprocess.run(
        CARGO + ["--lib", "--bins", "--tests", "--config", f"target.'cfg(all())'.runner={runner}"],
        stdin=subprocess.DEVNULL)
    if p.returncode != 0:
        fail(f"cargo could not list its test runs (exit {p.returncode})")
    jobs = {}
    for name in os.listdir(into):
        with open(os.path.join(into, name)) as f:
            job = json.load(f)
        if job["argv"][0] in jobs:
            fail(f"cargo runs {job['argv'][0]} twice")
        jobs[job["argv"][0]] = job
    return jobs


def count(job):
    """The number of tests the binary holds, or None."""
    try:
        p = subprocess.run(job["argv"][:1] + ["--list", "--format=terse"], cwd=job["cwd"], env=job["env"],
                           stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True, timeout=300)
    except (OSError, subprocess.TimeoutExpired):
        return None
    if p.returncode != 0:
        return None
    return sum(1 for l in p.stdout.splitlines() if l.endswith((": test", ": benchmark")))


class Run:
    def __init__(self, tmp):
        self.tmp, self.lock, self.why, self.passed, self.ended = tmp, threading.Condition(), {}, {}, 0
        self.heavy = False  # a binary of HEAVY is running

    def next(self, queue):
        """The first job that may start now, taken off the queue; None when there is none left."""
        with self.lock:
            while queue:
                for i, q in enumerate(queue):
                    if q[0] not in HEAVY or not self.heavy:
                        self.heavy = self.heavy or q[0] in HEAVY
                        return queue.pop(i)
                self.lock.wait()
            return None

    def release(self, name):
        with self.lock:
            if name in HEAVY:
                self.heavy = False
                self.lock.notify_all()

    def one(self, name, argv, cwd, env, check, total):
        t0, rc, out = time.time(), None, b""
        path = os.path.join(self.tmp, name.replace("/", "."))
        try:
            with open(path, "wb") as f:
                p = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=f, stderr=f)
                timer = threading.Timer(HARD_S, p.kill)
                timer.start()
                _, status, use = os.wait4(p.pid, 0)
                timer.cancel()
                rc = p.returncode = os.waitstatus_to_exitcode(status)
            cpu, rss = use.ru_utime + use.ru_stime, use.ru_maxrss // 1024
        except OSError as e:
            cpu, rss, out = 0, 0, f"{e}\n".encode()
        wall = time.time() - t0
        try:
            with open(path, "rb") as f:
                out += f.read()
            os.unlink(path)
        except OSError as e:
            out += f"run-tests: the output is lost: {e}\n".encode()
        if rc is None:
            why = "did not start"
        elif rc < 0:
            why = f"died by signal {-rc}" + (f" after the {HARD_S} s limit" if wall >= HARD_S else "")
        elif rc != 0:
            why = f"exit {rc}"
        else:
            why = check(out.decode("utf-8", "replace"))
        with self.lock:
            self.ended += 1
            if out and not out.endswith(b"\n"):
                out += b"\n"
            sys.stdout.flush()
            sys.stdout.buffer.write(out)
            say(f"{self.ended}/{total} {name}: {why or 'ok'} (wall {wall:.1f} s, cpu {cpu:.1f} s, rss {rss} MB)")
            if rss > HEAVY_MB and name not in HEAVY:
                say(f"NOTE: {name} took {rss} MB and HEAVY does not name it")
            if why:
                self.why[name] = why
            else:
                self.passed[name] = True


def binary_check(want):
    def check(out):
        last = next((l for l in reversed(out.splitlines()) if l.strip()), "")
        m = RESULT.fullmatch(last)
        if not m:
            return "exit 0 without libtest's `test result: ok.` as its last line"
        ran = int(m[1]) + int(m[2])
        return None if ran == want else f"reports {ran} tests, its --list has {want}"
    return check


def doc_crates():
    p = subprocess.run(["cargo", "metadata", "--no-deps", "--format-version", "1"],
                       stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True)
    if p.returncode != 0:
        fail(f"cargo metadata failed (exit {p.returncode})")
    return sum(1 for k in json.loads(p.stdout)["packages"] for t in k["targets"] if t["doctest"])


def doc_check(want):
    def check(out):
        lines = [l for l in out.splitlines() if l.startswith("test result: ")]
        if len(lines) != want or not all(RESULT.fullmatch(l) for l in lines):
            return f"{len(lines)} doc-test results, not {want} that say ok"
        return None
    return check


def plan(into):
    """Everything that needs cargo's build lock: write plan.json, last, when it all held."""
    names = expected()
    jobs = recorded(into)
    for exe in sorted(names.keys() ^ jobs.keys()):
        say(f"only in {'the build' if exe in names else 'the run'}: {exe}")
    if not names or names.keys() != jobs.keys():
        fail(f"cargo built {len(names)} test binaries and runs {len(jobs)}")
    if len(set(names.values())) != len(names):
        fail("two test binaries have one name")
    text = json.dumps({"docs": doc_crates(), "jobs": {name: jobs[exe] for exe, name in names.items()}})
    with open(os.path.join(into, "plan.json"), "w") as f:
        f.write(text)


def main(into):
    n = slots()
    try:
        with open(os.path.join(into, "plan.json")) as f:
            made = json.load(f)
    except OSError:
        fail("there is no plan: see above why cargo's list was not made")
    run, jobs, docs = Run(into), made["jobs"], made["docs"]
    total = len(jobs) + 1
    tests, queue = 0, []
    for name, job in jobs.items():
        want = count(job)
        if want is None:
            run.why[name] = "its --list failed"
            continue
        tests += want
        queue.append((name, job["argv"], job["cwd"], job["env"], binary_check(want)))
    queue.append(("doc-tests", CARGO + ["--doc"], None, None, doc_check(docs)))
    order = {name: i for i, name in enumerate(LONGEST)}
    queue.sort(key=lambda q: order.get(q[0], len(order)))
    say(f"{len(jobs)} test binaries with {tests} tests, and the doc tests of {docs} crates, {n} at once")

    def work():
        while q := run.next(queue):
            try:
                run.one(*q, total)
            finally:  # also when one() itself fails: that binary then has no result
                run.release(q[0])

    t0 = time.time()
    threads = [threading.Thread(target=work) for _ in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    for name in [*jobs, "doc-tests"]:
        if name not in run.passed:
            run.why.setdefault(name, "no result")
    for name, why in run.why.items():
        say(f"FAIL: {name}: {why}")
    say(f"{len(run.passed)} of {total} ok in {time.time() - t0:.0f} s")
    return 1 if run.why or len(run.passed) != total else 0


# Never two of these at once: each takes 6 to 7 GB, every other binary 1.3 GB or less
# (2026-12-24). A binary above HEAVY_MB that is not named here gets a NOTE in the log.
HEAVY_MB = 3000
HEAVY = {"e4-recovery/test/workload", "nucleus-store/test/btree_harness"}

# The longest first, so that none of them starts last. A hint only: a name that is
# gone changes nothing, and a binary not named here runs after these.
LONGEST = [
    "e4-recovery/test/workload",
    "nucleus-store/test/fs_harness",
    "nucleus-store/test/big",
    "nucleus-store/test/ck_reserve",
    "nucleus-store/test/btree_harness",
    "nucleus-store/test/wb_harness",
    "nucleus-store/test/btree_split",
    "e0-btree/test/concurrent",
    "e1-bench/test/measurement_integrity",
    "nucleus-store/test/buf_latch",
    "nucleus-store/test/ck_order",
    "nucleus-store/test/wal_crash",
]

if __name__ == "__main__":
    if sys.argv[1] == "--record":
        record(sys.argv[2], sys.argv[3:])
    elif sys.argv[1] == "--plan":
        plan(os.path.abspath(sys.argv[2]))
    elif sys.argv[1] == "--run":
        sys.exit(main(os.path.abspath(sys.argv[2])))
    else:
        fail(f"usage: run_tests.py --plan DIR, then --run DIR (not {sys.argv[1]})")
