"""Run local study labs with: python3 study_labs.py --help."""
from argparse import ArgumentParser
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import Empty, Queue
from threading import Thread
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
import json
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
import time


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def ai_design() -> None:
    docs = {
        "returns": "Damaged items qualify for return within 14 days.",
        "shipping": "Standard shipping takes three to five business days.",
        "account": "Change your shipping address before dispatch.",
    }

    def words(text: str) -> set[str]:
        return set(re.findall("[a-z]+", text.lower()))

    def retrieve(question: str) -> str | None:
        scores = sorted(
            ((len(words(question) & words(text)), name) for name, text in docs.items()),
            reverse=True,
        )
        if scores[0][0] < 2 or scores[0][0] == scores[1][0]:
            return None
        return scores[0][1]

    cases = [
        ("Do damaged items qualify for return?", "returns"),
        ("How long does standard shipping take?", "shipping"),
        ("Can I change my shipping address?", "account"),
        ("Is weekend pickup available?", None),
        ("What is the current price of gold?", None),
    ]
    passed = sum(retrieve(question) == target for question, target in cases)
    require(passed == len(cases), "A retrieval or abstention fixture failed.")
    print(f"Passed {passed}/{len(cases)} retrieval and abstention cases.")


def database() -> None:
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "demo.db"
        pool: Queue[sqlite3.Connection] = Queue(maxsize=1)
        conn = sqlite3.connect(path)
        pool.put(conn)

        @contextmanager
        def borrow() -> Iterator[sqlite3.Connection]:
            try:
                current = pool.get(timeout=0.08)
            except Empty as error:
                raise TimeoutError("pool exhausted") from error
            try:
                with current:
                    yield current
            finally:
                pool.put(current)

        try:
            with borrow() as db:
                db.execute("CREATE TABLE messages (event_id TEXT PRIMARY KEY)")
                db.execute("INSERT INTO messages VALUES (?)", ("demo-event-001",))
                try:
                    with borrow():
                        raise RuntimeError("An exhausted pool cannot lend a second connection.")
                except TimeoutError:
                    pass
            try:
                with borrow() as db:
                    db.execute("INSERT INTO messages VALUES (?)", ("rollback-me",))
                    raise ValueError("simulate failed write")
            except ValueError:
                pass
            with borrow() as db:
                count = db.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
                require(count == 1, "The failed transaction did not roll back.")
        finally:
            conn.close()
    print("Pool checkout timed out at capacity. Failed write rolled back. Connection reused.")


def redis_lab() -> None:
    server = shutil.which("redis-server")
    cli = shutil.which("redis-cli")
    if not server or not cli:
        raise RuntimeError("Install Redis locally so redis-server and redis-cli are available.")
    safe_env = {name: value for name, value in os.environ.items() if name != "REDISCLI_AUTH"}
    with tempfile.TemporaryDirectory(prefix="study-redis-", dir="/tmp") as directory:
        socket = Path(directory) / "redis.sock"
        process = subprocess.Popen(
            [server, "--port", "0", "--unixsocket", str(socket), "--unixsocketperm", "700",
             "--save", "", "--appendonly", "no", "--dir", directory],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            env=safe_env,
        )

        def request(*args: str) -> str:
            return subprocess.run(
                [cli, "--raw", "-s", str(socket), *args], check=True,
                capture_output=True, text=True, timeout=3, env=safe_env,
            ).stdout.strip()

        try:
            for _ in range(75):
                if process.poll() is not None:
                    raise RuntimeError("The isolated Redis server exited before startup.")
                if socket.exists():
                    try:
                        if request("PING") == "PONG":
                            break
                    except subprocess.SubprocessError:
                        pass
                time.sleep(0.04)
            else:
                raise RuntimeError("The isolated Redis server did not start.")
            require(request("GET", "study:catalog:1") == "", "The first read should miss.")
            request("SET", "study:catalog:1", "sample-record", "EX", "10")
            require(request("GET", "study:catalog:1") == "sample-record", "The second read should hit.")
            require(0 < int(request("PTTL", "study:catalog:1")) <= 10_000, "Invalid cache TTL.")
            require(request("SET", "study:claim:1", "worker-a", "NX", "EX", "10") == "OK", "Claim failed.")
            require(request("SET", "study:claim:1", "worker-b", "NX", "EX", "10") == "", "Duplicate claim accepted.")
        finally:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
    print("Redis cache miss, hit, TTL, and duplicate-claim rejection verified.")


@contextmanager
def http_app(routes: dict[str, Callable[[], tuple[int, dict]]]) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, _format: str, *args: object) -> None:
            return

        def do_GET(self) -> None:
            handler = routes.get(self.path)
            status, result = handler() if handler is not None else (404, {"error": "unknown path"})
            data = json.dumps(result).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


def network() -> None:
    def data() -> tuple[int, dict]:
        return 200, {"item": "synthetic record"}

    with http_app({"/data": data}) as upstream:
        def forward() -> tuple[int, dict]:
            try:
                with urlopen(upstream + "/data", timeout=1) as response:
                    return response.status, json.load(response)
            except URLError:
                return 502, {"error": "upstream unavailable"}

        with http_app({"/api/demo": forward}) as edge:
            with urlopen(edge + "/api/demo", timeout=2) as response:
                require(json.load(response)["item"] == "synthetic record", "Proxy output mismatch.")
            try:
                urlopen(edge + "/private", timeout=2)
                raise RuntimeError("An unregistered route was exposed.")
            except HTTPError as error:
                require(error.code == 404, "Unregistered route did not return 404.")
    print("Loopback reverse proxy returned 200 for the intended route and 404 for an unknown route.")


def cloud() -> None:
    def ready(status: int, release: str) -> tuple[int, dict]:
        return status, {"ready": status == 200, "release": release}

    def promote(candidate: str, endpoint: str, active: Path) -> bool:
        try:
            with urlopen(endpoint + "/ready", timeout=1) as response:
                health = json.load(response)
                if response.status != 200 or health != {"ready": True, "release": candidate}:
                    return False
        except URLError:
            return False
        pending = active.with_suffix(".next")
        pending.write_text(candidate)
        pending.replace(active)
        return True

    with tempfile.TemporaryDirectory() as directory:
        active = Path(directory) / "active"
        active.write_text("release-1")
        with http_app({"/ready": lambda: ready(503, "release-2")}) as bad:
            require(not promote("release-2", bad, active), "Unready release was promoted.")
        require(active.read_text() == "release-1", "Previous release was lost.")
        with http_app({"/ready": lambda: ready(200, "release-3")}) as good:
            require(promote("release-3", good, active), "Ready release was rejected.")
            require(active.read_text() == "release-3", "Active pointer did not advance.")
        with http_app({"/ready": lambda: ready(200, "release-1")}) as previous:
            require(promote("release-1", previous, active), "Local rollback failed.")
        require(active.read_text() == "release-1", "Rollback did not restore the release pointer.")
    print("Rejected unready release, promoted ready release, and verified local rollback.")


def agent() -> None:
    merchant_id = "demo-merchant"
    data = {merchant_id: {"topic": "shop hours", "status": "new"}}

    def run(commands: list[tuple[str, dict]], budget: int = 2) -> str:
        observation = None
        for name, args in commands[:budget]:
            if name == "latest_lead" and not args:
                observation = data.get(merchant_id)
            elif name == "answer" and not args and observation:
                return f"Latest lead asked about {observation['topic']}."
            else:
                return "Tool request refused."
        return "No verified answer within the step budget."

    require(run([("latest_lead", {}), ("answer", {})]) == "Latest lead asked about shop hours.", "Tool loop failed.")
    require(run([("latest_lead", {"merchant_id": "other"})]) == "Tool request refused.", "Scope override accepted.")
    require(run([("latest_lead", {}), ("answer", {})], 1) == "No verified answer within the step budget.", "Step budget failed.")
    print("Verified tool grounding, rejected a scope override, and enforced the step budget.")


def learning() -> None:
    class Learner:
        def __init__(self) -> None:
            self.level = 1
            self.streak = 0

        def answer(self, expected: set[str], selected: set[str]) -> bool:
            correct = selected == expected
            if correct:
                self.streak += 1
                if self.streak == 2:
                    self.level = min(3, self.level + 1)
                    self.streak = 0
            else:
                self.streak = 0
                self.level = max(1, self.level - 1)
            return correct

    learner = Learner()
    require(learner.answer({"DEMO-A"}, {"DEMO-A"}), "Single region scoring failed.")
    require(learner.answer({"DEMO-B", "DEMO-C"}, {"DEMO-C", "DEMO-B"}), "Set scoring failed.")
    require(learner.level == 2, "Difficulty did not increase after two correct answers.")
    require(not learner.answer({"DEMO-A", "DEMO-B"}, {"DEMO-A"}), "Incomplete set was accepted.")
    require(learner.level == 1, "Difficulty did not decrease after a missed question.")
    print("Verified single-select, unordered multi-select, and adaptive difficulty transitions.")


LABS = {
    "ai-design": ai_design,
    "database": database,
    "redis": redis_lab,
    "network": network,
    "cloud": cloud,
    "agent": agent,
    "learning": learning,
}


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("lab", choices=tuple(LABS) + ("all",))
    selected = parser.parse_args().lab
    if selected == "all":
        for lab in LABS.values():
            lab()
    else:
        LABS[selected]()
