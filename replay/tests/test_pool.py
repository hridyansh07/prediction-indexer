"""The replay pool over real HTTP and real job processes, on one machine and offline."""

import io
import json
import shutil
import tarfile
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from replay import event_file, semantics
from replay.corpus import results as corpus_results
from replay.fees.artifacts import load_catalog
from replay.pool import code as codes, package as packages
from replay.pool.__main__ import main
from replay.pool.build import needs
from replay.pool.client import Client, Unreachable
from replay.pool.coordinator import Coordinator, make_server
from replay.pool.job import RESULT, job_id
from replay.pool.queue import LEASE_SECONDS
from replay.pool.wire import PoolError, RequestGuard, canonical, digest, load_token, create_token, safe_path, sign_request
from replay.pool.worker import Abandoned, PackageCache, Worker, status_text
from replay.strategies import load_entrypoint
from replay.tests.test_event_file import drive, tree, write_event_file

REPOSITORY = Path(__file__).resolve().parents[2]
TOKEN = b"t" * 32
KEY = "k" * 64


def working_tree_code():
    """The code under test, committed or not."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as tar:
        for name in codes.PACKAGES:
            for path in sorted((REPOSITORY / name).rglob("*")):
                if path.is_file() and "__pycache__" not in path.parts and "tests" not in path.parts \
                        and path.suffix in (".py", ".json", ".sql", ".lua"):
                    tar.add(path, path.relative_to(REPOSITORY).as_posix())
    return buffer.getvalue()


class PoolTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.tmp.cleanup)
        cls.shared = Path(cls.tmp.name).resolve()
        cls.code = working_tree_code()
        h, captured, config, output = drive("same_venue_complement", cls.shared / "harness-root", known=True) \
            if (cls.shared / "harness-root").mkdir() is None else None
        cls.streamed = tree(output)
        base = cls.shared / "package"
        write_event_file(base, captured, h.initial)
        shutil.copytree(cls.shared / "harness-root/context", base / "context")
        catalog = Path(config["fees"]["catalog_directory"])
        shutil.copytree(catalog, base / "fees" / catalog.name)
        cls.catalog, cls.base = catalog.name, base
        cls.bundle = json.loads((base / "context/context.json").read_bytes())["config"]["bundle_id"]
        cls.blocks = {"fees": {**config["fees"], "catalog_directory": "{fees}/{catalog_identity}"}, "valuation": {}}
        load_catalog(base / "fees" / catalog.name)
        template = {**json.loads(json.dumps(config)), "snapshot_directory": "{context}",
                    "snapshot_sha256": "{snapshot_sha256}", "fees": "@corpus:fees"}
        cls.groups = [cls.group("complement", "same_venue_complement", template),
                      cls.group("coverage", "bundle_coverage", {
                          "version": 1, "snapshot_directory": "{context}", "snapshot_sha256": "{snapshot_sha256}"})]

    @staticmethod
    def group(name, package, config):
        reference = "replay.strategies." + package
        return {"name": name, "factory": reference + ":build", "reader": reference + ":read_completed", "config": config,
                "strategy_version": __import__(reference, fromlist=["x"]).STRATEGY_VERSION,
                "semantics_version": semantics.REPLAY_SEMANTICS_VERSION}

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root, self.now = Path(tmp.name).resolve(), 1_000_000.0
        self.lines, self.coordinator, self.server = [], None, None
        self.open()
        self.addCleanup(self.close)

    def open(self, port=0):
        self.coordinator = Coordinator(self.root / "pool", clock=lambda: self.now, log=self.lines.append,
                                       reserve_bytes=0).start()
        self.server = make_server(self.coordinator, TOKEN, ("127.0.0.1", port))
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        self.thread.start()
        self.port = self.server.server_address[1]

    def close(self):
        if self.server is not None:
            self.server.shutdown(); self.server.server_close(); self.coordinator.stop(); self.coordinator.queue.close()
            self.server = None

    def client(self, name="one"):
        return Client(f"http://127.0.0.1:{self.port}", TOKEN, name, timeout=10, retry_seconds=(0.05,))

    def worker(self, name, **kwargs):
        return Worker(self.client(name), self.root / ("cache-" + name), slots=kwargs.pop("slots", 1),
                      cache_bytes=10**9, log=self.lines.append, idle_seconds=0.05, **kwargs)

    def submit(self, client=None, groups=None, **changes):
        client = client or self.client()
        code = json.loads(client.request("PUT", "/v1/code", self.code))["code"]
        groups = self.groups if groups is None else groups
        required, special = needs(groups)
        return client.call("submit", patient=False, **{
            "code": code, "groups": groups, "needs": required, "build_groups": special, "generation": 0,
            "bundles": [{"bundle_id": self.bundle, "event_input_sha256": "e" * 64}], "environment": codes.environment(),
            "build_key": KEY, "priority": 0, "fresh": False, "rebuild": False, **changes})

    def claim(self, client, kind="replay", held=(), **changes):
        return client.call("claim", **{"kind": kind, "environment": codes.environment(), "packages": list(held),
                                       "build_key": KEY, "events": ["e" * 64], "slots": 1, **changes})["job"]

    def wait(self, ready, seconds=20):
        for _ in range(seconds * 50):
            if ready():
                return
            threading.Event().wait(0.02)
        self.fail(f"timed out; log: {self.lines}")

    def states(self, submission=None):
        return {name: sorted(rows) for name, rows in self.coordinator.queue.status(submission)["jobs"].items()}

    def deliver_package(self, client, *, spoil=None):
        """Stand in for a builder: claim the build job and upload a finished package."""
        loan = self.claim(client, "build")
        output = self.root / f"built-{loan['lease']}"
        shutil.copytree(self.base, output)
        document = loan["document"]
        packages.commit(output, bundle_id=self.bundle, build_key=document["build_key"], needs=document["needs"],
                        event_input_sha256=document["event_input_sha256"], game_state=None, blocks=self.blocks,
                        catalog_identity=self.catalog, snapshot_sha256=json.loads(
                            (output / "context/receipt.json").read_bytes())["snapshot_sha256"])
        if spoil:
            spoil(output)
        client.upload(loan["lease"], output, packages.MANIFEST)
        client.call("complete", lease=loan["lease"], seconds=1)
        return loan

    def ready(self, groups=None):
        reply = self.submit(groups=groups)
        self.deliver_package(self.client("builder"))
        self.wait(lambda: self.coordinator.queue.status()["waiting_for_event_files"] == 0)
        return reply["submission"]

    def result_directories(self):
        return {p.name: p for p in (self.root / "pool/results").iterdir()}

    # -- the whole path ---------------------------------------------------------------------

    def test_submit_build_two_workers_verify_reuse_and_recheck(self):
        reply = self.submit()
        self.assertEqual((reply["builds"], reply["reused_results"]), (1, 0))
        self.assertIsNone(self.claim(self.client()))   # nothing to replay before the event file exists
        self.deliver_package(self.client("builder"))
        self.wait(lambda: "queued" in self.states().get("coverage", ()))
        one, two = self.worker("one"), self.worker("two")
        threads = [threading.Thread(target=w.work, kwargs={"until_idle": True}) for w in (one, two)]
        [t.start() for t in threads]; [t.join(120) for t in threads]
        self.wait(lambda: self.states() == {"(event files)": ["done"], "complement": ["done"], "coverage": ["done"]})
        self.assertEqual((one.finished, two.finished), (1, 1), self.lines)
        # The delivered result is the Redis path's result, byte for byte.
        row = next(r for r in self.coordinator.queue.results(reply["submission"]) if r["name"] == "complement")
        run = self.root / "pool/results" / row["job"] / "run"
        success = json.loads((run / "SUCCESS.json").read_bytes())
        filed, expected = tree(run / success["outputs"]["complement"]), dict(self.streamed)
        filed.pop("content_receipt.json"), expected.pop("content_receipt.json")
        self.assertEqual(filed, expected)
        # Nothing runs twice unless asked.
        self.assertEqual(self.submit()["reused_results"], 2)
        self.assertIsNone(self.claim(self.client()))
        self.assertEqual(self.client().call("recheck", submission=reply["submission"], count=5)["rechecking"], 2)
        [w.work(until_idle=True) for w in (one, two)]
        self.wait(lambda: all(r["confirmed"] == 1 for r in self.coordinator.queue.results(reply["submission"])))
        # Copies for analysis are readable where they land.
        token = self.root / "token"; token.write_text(TOKEN.hex()); token.chmod(0o600)
        with patch("sys.stdout", io.StringIO()):
            self.assertEqual(main(["fetch", f"http://127.0.0.1:{self.port}", "--token", str(token),
                                   reply["submission"], str(self.root / "copy")]), 0)
        import os
        previous = os.getcwd()
        os.chdir(self.root / "copy/events" / row["package"])
        try:
            load_entrypoint(self.groups[0]["reader"])(self.root / "copy/results" / self.bundle / "complement/run", "complement")
        finally:
            os.chdir(previous)

    # -- machines that disappear --------------------------------------------------------------

    def test_an_exported_submission_is_a_corpus_result(self):
        limited = json.loads(json.dumps(self.groups[0]))
        limited["name"] = "refused"
        limited["config"]["no_such_field"] = 1
        submission = self.ready([*self.groups, limited])
        token, copy, out = self.root / "token", self.root / "copy", self.root / "corpus"
        token.write_text(TOKEN.hex()); token.chmod(0o600)

        def cli(*args):
            with patch("sys.stdout", new_callable=io.StringIO) as printed:
                return main(list(map(str, args))), printed.getvalue()

        def fetch():
            shutil.rmtree(copy, ignore_errors=True)
            self.assertEqual(cli("fetch", f"http://127.0.0.1:{self.port}", "--token", token, submission, copy)[0], 0)

        fetch()
        code, printed = cli("export", copy, out)
        self.assertEqual(code, 1)                                  # nothing is finished: say so, write nothing
        self.assertIn(self.bundle, printed)
        self.assertFalse(out.exists())
        self.worker("one", slots=3).work(until_idle=True)
        self.wait(lambda: "verifying" not in str(self.states()) and "queued" not in str(self.states()))
        self.assertEqual(self.states()["refused"], ["excluded"], self.lines)
        fetch()
        self.assertEqual(cli("export", copy, out)[0], 0)
        directory, = out.iterdir()
        event = directory / self.bundle
        receipt = corpus_results.verify(event)
        self.assertTrue(receipt["corpus_key"].startswith(directory.name))
        self.assertEqual((receipt["status"], [row["group"] for row in receipt["excluded_groups"]]), ("SUCCESS", ["refused"]))
        result = json.loads((event / "result.json").read_bytes())
        self.assertEqual([g["name"] for g in result["groups"]], ["complement", "coverage"])
        self.assertEqual(result["context"]["snapshot_sha256"],
                         digest((event / "context/context.json").read_bytes()))
        attempt = json.loads((event / "run/SUCCESS.json").read_bytes())["attempt"]
        filed, expected = tree(event / "run" / attempt / "complement/output"), dict(self.streamed)
        self.assertEqual(json.loads(filed.pop("content_receipt.json"))["semantic_sha256"],
                         result["groups"][0]["receipt"]["semantic_sha256"])
        expected.pop("content_receipt.json")
        self.assertEqual(filed, expected)
        # Again: nothing is rewritten. Damage in the copy never reaches a committed result.
        self.assertIn("0 events exported, 1 already there", cli("export", copy, out)[1])
        victim = next((copy / "results" / self.bundle / "coverage").rglob("intervals.ndjson"))
        victim.write_bytes(victim.read_bytes() + b"{}\n")
        with self.assertRaisesRegex(SystemExit, "damaged"):
            cli("export", copy, self.root / "other")
        self.assertEqual([p for p in (self.root / "other").rglob("*") if p.is_file()], [])

    def test_a_dead_workers_job_moves_on_and_its_late_result_is_only_compared(self):
        submission = self.ready([self.groups[1]])
        slow = self.client("slow")
        loan = self.claim(slow)
        self.assertIsNone(self.claim(self.client("two")))   # lent, not free
        self.now += LEASE_SECONDS + 1
        self.assertEqual(self.worker("two").work(until_idle=True), 1)
        self.wait(lambda: self.states()["coverage"] == ["done"])
        self.assertFalse(slow.call("renew", lease=loan["lease"])["held"])
        # The slow machine had finished after all.
        directory = next(iter(self.result_directories().values()))
        slow.upload(loan["lease"], directory, RESULT)
        slow.call("complete", lease=loan["lease"], seconds=9)
        slow.call("complete", lease=loan["lease"], seconds=9)   # a repeated message changes nothing
        self.wait(lambda: self.coordinator.queue.results(submission)[0]["confirmed"] == 1)
        self.assertEqual(self.states()["coverage"], ["done"])

    def test_a_job_that_keeps_killing_its_worker_is_reported_not_retried_forever(self):
        self.ready([self.groups[1]])
        for attempt in range(5):
            self.assertIsNotNone(self.claim(self.client("crashes")), attempt)
            self.now += LEASE_SECONDS + 1
        self.assertIsNone(self.claim(self.client("crashes")))
        self.assertEqual(self.states()["coverage"], ["failed"])
        self.assertIn("stopped responding", status_text({**self.coordinator.queue.status(), "disk_low": False}))

    def test_coordinator_restart_keeps_loans_and_uploads(self):
        submission = self.ready([self.groups[1]])
        client = self.client()
        loan = self.claim(client)
        self.now += LEASE_SECONDS - 1
        port = self.port
        self.close()
        with self.assertRaises(Unreachable):
            client.call("renew", patient=False, lease=loan["lease"])
        self.now += 3600   # down for an hour
        self.open(port)
        self.assertTrue(client.call("renew", lease=loan["lease"])["held"])
        # Crash after the checked result was moved but before it was recorded.
        with patch.object(self.coordinator.queue, "finish_replay", side_effect=RuntimeError("power cut")):
            self.run_and_upload(client, loan)
            self.wait(lambda: any("power cut" in line for line in self.lines))
        self.assertEqual(self.states()["coverage"], ["verifying"])
        self.close(); self.open(port)
        self.wait(lambda: self.states()["coverage"] == ["done"])
        self.assertEqual(len(self.result_directories()), 1)
        self.assertEqual(list((self.root / "pool/incoming").iterdir()), [])
        self.assertIsNotNone(self.coordinator.queue.results(submission)[0]["result"])

    def run_and_upload(self, client, loan, spoil=None):
        import subprocess
        work = Path(tempfile.mkdtemp(dir=self.root))
        tree_root = self.root / "pool/code" / loan["code"]
        if not tree_root.is_dir():
            codes.unpack(self.root / "pool/code" / (loan["code"] + ".tar"), self.root / "pool/code", loan["code"])
        (work / "job.json").write_bytes(canonical(loan["document"]))
        (work / "output").mkdir()
        argv, environment = codes.child(tree_root, "replay.pool.job", "run",
                                        self.root / "pool/packages" / loan["document"]["package"], work / "job.json", work / "output")
        subprocess.run(argv, env=environment, check=True)
        if spoil:
            spoil(work / "output")
        client.upload(loan["lease"], work / "output", RESULT)
        client.call("complete", lease=loan["lease"], seconds=1)
        return work / "output"

    def test_a_job_process_ends_when_its_worker_is_killed(self):
        import os, subprocess, sys
        code = ("import subprocess, sys, time\n"
                "from replay.pool.code import exit_with_parent\n"
                "if len(sys.argv) > 1:\n    exit_with_parent(0.05); time.sleep(60)\n"
                "child = subprocess.Popen([sys.executable, __file__, 'child'], start_new_session=True)\n"
                "print(child.pid, flush=True); time.sleep(60)\n")
        script = self.root / "parent.py"
        script.write_text(code)
        worker = subprocess.Popen([sys.executable, str(script)], stdout=subprocess.PIPE, text=True,
                                  env={**os.environ, "PYTHONPATH": str(REPOSITORY)})
        pid = int(worker.stdout.readline())
        threading.Event().wait(0.5)
        os.kill(pid, 0)   # alive while its worker is
        worker.kill(); worker.wait(); worker.stdout.close()

        def gone():
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return True
        self.wait(gone, 10)

    # -- building ------------------------------------------------------------------------------

    def test_builder_writes_the_same_package_and_refuses_other_inputs(self):
        from types import SimpleNamespace
        from replay.pool import build
        context, catalog = self.base / "context", self.base / "fees" / self.catalog
        event = SimpleNamespace(
            job_id="j", request=None, ready=None, context=context, game_path=None, game_state=None, catalog=catalog,
            snapshot=json.loads((context / "context.json").read_bytes()), resolve=lambda config: config,
            blocks={"@corpus:" + k: v for k, v in self.blocks.items()})
        seen = []

        class Pipeline:
            def prepare_event(self, bundle_id, work, leases):
                return event

            def host_run_config(self, *args):
                return {"transport": {"inputs": [], "run_id": "someone", "attempt_id": "else", "groups": ["x"]}}

        def writer(argv, **kwargs):
            seen.append(json.loads(Path(argv[1]).read_bytes()))
            for name in (event_file.STREAM_NAME, event_file.RECEIPT_NAME):
                shutil.copy(self.base / name, argv[2])
        document = {"bundle_id": self.bundle, "build_key": KEY, "event_input_sha256": "e" * 64, "needs": [], "groups": []}
        identities = set()
        for number in range(2):
            work, output = self.root / f"w{number}", self.root / f"o{number}"
            work.mkdir(); output.mkdir()
            identity = build.build(Pipeline(), "writer", document, work, output, event_input=lambda b: "e" * 64, key=KEY,
                                   runner=writer)
            packages.verify(output, identity)
            identities.add(identity)
        self.assertEqual(len(identities), 1)
        self.assertEqual({seen[0][k] if k != "groups" else seen[0][k][0] for k in ("run_id", "attempt_id", "groups")},
                         {event_file.NEUTRAL_ID})
        for key, event_input in (("other", "e" * 64), (KEY, "f" * 64)):
            with self.assertRaisesRegex(ValueError, "not the ones the job asks for"):
                build.build(Pipeline(), "writer", document, self.root / "w", self.root / "o",
                            event_input=lambda b: event_input, key=key, runner=writer)

    def test_a_raw_file_is_hashed_once_until_it_changes(self):
        import os
        from archive.storage import local
        from replay.pool.build import RawWindows
        root, notes = self.root / "raw", self.root / "notes"
        root.mkdir()
        big, small = root / "evidence.zst", root / "receipt.json"
        big.write_bytes(b"x" * (RawWindows.SMALL + 1)); small.write_bytes(b"{}")
        hashed, real = [], local._hash_file

        def count(path, size):
            hashed.append(Path(path).name)
            threading.Event().wait(0.05)
            return real(path, size)

        plain = local.LocalObjectStore(root)
        expected = {name: plain.head(name) for name in ("evidence.zst", "receipt.json")}
        with patch.object(local, "_hash_file", count):
            found = []
            threads = [threading.Thread(target=lambda: found.append(RawWindows(root, notes).head("evidence.zst")))
                       for _ in range(3)]
            [t.start() for t in threads]; [t.join(10) for t in threads]
            self.assertEqual((found, hashed), ([expected["evidence.zst"]] * 3, ["evidence.zst"]))
            store = RawWindows(root, notes)
            self.assertEqual([store.head("receipt.json") for _ in range(2)], [expected["receipt.json"]] * 2)
            self.assertEqual(hashed.count("receipt.json"), 2)          # the commit marker is never remembered
            self.assertIsNone(store.head("absent"))
            for note in notes.iterdir():                               # torn by a crash
                note.write_bytes(note.read_bytes()[:20])
            self.assertEqual(store.head("evidence.zst"), expected["evidence.zst"])
            self.assertEqual(hashed.count("evidence.zst"), 2)
            before = big.stat()
            big.write_bytes(b"y" * (RawWindows.SMALL + 1))             # same size, other bytes
            os.utime(big, ns=(before.st_atime_ns, before.st_mtime_ns + 1_000_000_000))
            self.assertEqual(store.head("evidence.zst"), plain.head("evidence.zst"))
            self.assertNotEqual(store.head("evidence.zst").sha256, expected["evidence.zst"].sha256)

    def test_saved_contexts_become_an_index_that_reads_back_the_same_records(self):
        from replay.pool.saved_contexts import build
        from replay.targeter_index import TargeterIndex
        details = [{"run_id": f"r{n}", "generated_at": f"2026-01-0{n}", "bundle_id": "b", "retirement": {"at": "x"},
                    "context": {"same": 1}} for n in (2, 1)]
        outcomes = {"event_id": "event:d1:e", "claims": []}
        result = self.root / "b"
        (result / "context").mkdir(parents=True)

        def save(**changes):
            raw = canonical({"config": {"bundle_id": "b"}, "outcomes": {"provider": "universe", "document": outcomes},
                             "evidence": [{"provider": "universe", "detail": d} for d in details], **changes})
            (result / "context/context.json").write_bytes(raw)
            (result / "corpus_receipt.json").write_bytes(canonical({"bundle_id": "b", "files": [
                {"path": "context/context.json", "sha256": digest(raw)}]}))
        save()
        build(self.root / "index", [result], log=self.lines.append)
        index = TargeterIndex(self.root / "index")
        self.assertEqual([r["run_id"] for r in index.history("b")], ["r1", "r2"])
        self.assertEqual([index.selection_detail(f"r{n}", "b") for n in (2, 1)], details)
        self.assertEqual((index.outcomes("b"), index.retired_bundles()), (outcomes, ["b"]))
        with (result / "context/context.json").open("ab") as stream:
            stream.write(b" ")
        self.assertIn("does not match", build(self.root / "i2", [result], log=self.lines.append)["failures"][0]["reason"])
        save(outcomes={"provider": "universe", "reason": "down"})
        self.assertIn("not a complete", build(self.root / "i3", [result], log=self.lines.append)["failures"][0]["reason"])

    # -- results that are wrong ---------------------------------------------------------------

    def test_damaged_results_and_packages_are_rejected_then_retried(self):
        self.submit(groups=[self.groups[1]])
        self.deliver_package(self.client("a"), spoil=lambda p: (p / event_file.STREAM_NAME).write_bytes(b"x"))
        self.wait(lambda: any("rejected" in line for line in self.lines))
        self.assertEqual(list((self.root / "pool/packages").iterdir()), [])
        self.deliver_package(self.client("b"))
        self.wait(lambda: "queued" in self.states().get("coverage", ()))

        def forge(output):
            """Internally consistent hashes over an edited summary: only the reader can notice."""
            path = next(output.rglob("summary.json"))
            path.write_text(path.read_text().replace("{", "{ ", 1))
            from replay.pool.job import result_files
            result = json.loads((output / RESULT).read_bytes())
            (output / RESULT).write_bytes(canonical({**result, "files": result_files(output)}) + b"\n")
        client = self.client("a")
        self.run_and_upload(client, self.claim(client), forge)
        self.wait(lambda: self.states()["coverage"] == ["queued"])
        self.assertEqual(self.result_directories(), {})
        self.assertIsNone(self.claim(client))   # another machine is around: it gets the retry
        self.assertEqual(self.worker("b").work(until_idle=True), 1)
        self.wait(lambda: self.states()["coverage"] == ["done"])

    def test_two_different_results_are_a_visible_mismatch_and_both_are_kept(self):
        submission = self.ready([self.groups[1]])
        first = self.client("a")
        self.run_and_upload(first, self.claim(first))
        self.wait(lambda: self.states()["coverage"] == ["done"])
        job = self.coordinator.queue.results(submission)[0]["job"]
        with self.coordinator.queue._write():
            self.coordinator.queue.db.execute("UPDATE jobs SET result = ?", ("0" * 64,))
        first.call("recheck", submission=submission, count=1)
        second = self.client("b")
        self.run_and_upload(second, self.claim(second))
        self.wait(lambda: self.states()["coverage"] == ["mismatch"])
        names = sorted(self.result_directories())
        self.assertEqual(len(names), 2)
        self.assertTrue(names[1].startswith(job + ".mismatch-"))
        self.assertIn("PROBLEM mismatch", status_text({**self.coordinator.queue.status(), "disk_low": False}))

    def test_a_strategy_error_reaches_the_status_with_its_reason(self):
        broken = json.loads(json.dumps(self.groups[0]))
        broken["config"]["policy"]["unknown_setting"] = 1
        self.ready([broken])
        self.worker("one").work(until_idle=True)
        self.wait(lambda: self.states()["complement"] == ["excluded"])

    # -- who gets what ------------------------------------------------------------------------

    def test_jobs_go_to_holders_first_and_never_to_the_wrong_environment(self):
        self.ready()
        client, held = self.client("holder"), [p.name for p in (self.root / "pool/packages").iterdir()]
        with self.coordinator.queue._write() as now:   # an older job over a file nobody holds
            self.coordinator.queue.db.execute(
                "INSERT INTO jobs SELECT 'x', kind, bundle_id, ?, build_key, 'other', document, code, environment,"
                " priority, 'queued', 0, 0, 0, 0, NULL, NULL, NULL, NULL, ?, ? FROM jobs WHERE kind = 'replay' LIMIT 1",
                ("f" * 64, now - 9, now))
            self.coordinator.queue.db.execute("UPDATE jobs SET rowid = -1 WHERE job = 'x'")
        self.assertIsNone(self.claim(client, environment="zstandard/other"))
        self.assertIsNone(self.claim(client, "build", build_key="other"))
        self.assertNotEqual(self.coordinator.queue.claim("holder", {
            "kind": "replay", "environment": codes.environment(), "packages": held, "build_key": None, "events": [], "slots": 1})["job"], "x")
        self.assertEqual(self.coordinator.queue.claim("stranger", {
            "kind": "replay", "environment": codes.environment(), "packages": [], "build_key": None, "events": [], "slots": 1})["job"], "x")

    def test_the_largest_event_goes_out_first_unless_another_is_held_or_urgent(self):
        self.ready([self.groups[0]])
        queue = self.coordinator.queue
        with queue._write():
            queue.db.execute("DELETE FROM jobs WHERE kind = 'replay'")
            for n, (size, priority) in enumerate(((10, 0), (30, 0), (20, 0), (5, 1))):
                queue.db.execute(
                    "INSERT INTO packages (package, bundle_id, build_key, event_input, bytes, needs, created)"
                    " SELECT ?, ?, build_key, event_input, ?, needs, created FROM packages LIMIT 1",
                    (f"{n}" * 64, f"b{n}", size))
                queue.db.execute(
                    "INSERT INTO jobs (job, kind, bundle_id, package, build_key, name, document, code, environment,"
                    " priority, state, created, updated) VALUES (?, 'replay', ?, ?, ?, 'x', '{}', 'c', ?, ?, 'queued', 0, 0)",
                    (f"job{n}", f"b{n}", f"{n}" * 64, KEY, codes.environment(), priority))

        def claim(held=()):
            return queue.claim("w", {"kind": "replay", "environment": codes.environment(), "packages": list(held),
                                     "build_key": None, "events": [], "slots": 9})["job"]
        self.assertEqual([claim(), claim(["0" * 64]), claim(), claim()], ["job3", "job0", "job1", "job2"])

    def test_a_builder_gets_only_the_events_it_holds(self):
        self.submit(groups=[self.groups[1]])
        self.assertIsNone(self.claim(self.client("old-index"), "build", events=["f" * 64]))
        with self.coordinator.queue._write():   # a worker recorded before events were reported
            self.coordinator.queue.db.execute("UPDATE workers SET info = json_remove(info, '$.events')")
        self.assertIsNone(self.client("older").call("claim", kind="build", environment=codes.environment(), packages=[],
                                                    build_key=KEY, slots=1)["job"])
        self.assertIn("NOBODY can take", status_text({**self.coordinator.queue.status(), "disk_low": False}))
        loan = self.claim(self.client("builder"), "build")
        self.client("builder").call("fail", lease=loan["lease"], error="hiccup")
        self.assertIsNotNone(self.claim(self.client("builder"), "build"))   # the other builder is no alternative

    def test_a_failed_job_returns_to_the_only_machine_that_can_do_it(self):
        self.submit(groups=[self.groups[1]])
        builder, runner = self.client("builder"), self.client("runner")
        self.claim(runner, build_key=None)                         # replays only
        loan = self.claim(builder, "build", slots=0)               # builds only
        builder.call("fail", lease=loan["lease"], error="disk hiccup")
        self.deliver_package(builder)                              # the retry must not wait for the runner
        self.claim(builder, "build", slots=0)                      # (the helper above claimed with a replay slot)
        self.wait(lambda: "queued" in self.states().get("coverage", ()))
        loan = self.claim(runner, build_key=None)
        runner.call("fail", lease=loan["lease"], error="hiccup")
        self.assertIsNotNone(self.claim(runner, build_key=None))   # the builder runs no replays

    def test_ordinary_strategies_share_an_event_file_and_time_shifts_ask_for_one_that_covers_them(self):
        self.ready()
        shifted = json.loads(json.dumps(self.groups[0]))
        shifted["config"]["policy"]["controls"] = [{"kind": "time_shift", "shift_ns": ["5"]}]
        other = json.loads(json.dumps(self.groups[1])); other["name"] = "renamed"
        self.assertEqual(self.submit(groups=[other])["builds"], 0)
        self.assertEqual(self.submit(groups=[shifted])["builds"], 1)
        loan = self.claim(self.client("builder"), "build")
        self.assertEqual((loan["document"]["needs"], len(loan["document"]["groups"])), (["shift:5"], 1))

    def test_the_shipped_code_holds_every_package_replay_imports(self):
        import ast
        local = {p.name for p in REPOSITORY.iterdir() if p.is_dir() and any(p.glob("*.py"))}
        needed, todo = set(), ["replay"]
        while todo:
            name = todo.pop()
            if name in needed:
                continue
            needed.add(name)
            for path in (REPOSITORY / name).rglob("*.py"):
                if "tests" in path.parts:
                    continue
                for node in ast.walk(ast.parse(path.read_text())):
                    modules = [a.name for a in node.names] if isinstance(node, ast.Import) else \
                        [node.module] if isinstance(node, ast.ImportFrom) and node.module and not node.level else []
                    todo += [m.split(".")[0] for m in modules if m.split(".")[0] in local]
        self.assertEqual(sorted(needed), list(codes.PACKAGES))

    # -- the wire -----------------------------------------------------------------------------

    def test_only_token_holders_are_served_and_requests_cannot_be_replayed(self):
        stranger = Client(f"http://127.0.0.1:{self.port}", b"x" * 32, "one", timeout=10)
        with self.assertRaisesRegex(PoolError, "wrong pool token"):
            stranger.get("/v1/status")
        guard = RequestGuard(TOKEN)
        headers = sign_request(TOKEN, "GET", "/v1/status", b"")
        guard.check("GET", "/v1/status", headers, b"")
        for method, target, body, sent, message in (
                ("GET", "/v1/status", b"", headers, "repeated"), ("POST", "/v1/status", b"", headers, "wrong"),
                ("GET", "/v1/other", b"", headers, "wrong"), ("GET", "/v1/status", b"x", headers, "wrong"),
                ("GET", "/v1/status", b"", {}, "unsigned"),
                ("GET", "/v1/status", b"", sign_request(TOKEN, "GET", "/v1/status", b"", now=5), "clocks")):
            with self.subTest(message), self.assertRaisesRegex(PoolError, message):
                guard.check(method, target, sent, body)
        # A clock that is off (a laptop waking up) is waited out and explained, not fatal.
        client, times = self.client(), iter([5.0, 5.0])
        client.log = self.lines.append
        with patch("replay.pool.client.sign_request",
                   lambda *a: sign_request(*a, now=next(times, None))):
            self.assertIn("jobs", json.loads(client.request("GET", "/v1/status")))
        self.assertEqual(sum("clocks of the two machines" in line for line in self.lines), 1)
        # A coordinator that does not know the token cannot send code or jobs.
        self.close()
        self.coordinator = Coordinator(self.root / "pool", clock=lambda: self.now, log=self.lines.append).start()
        self.server = make_server(self.coordinator, b"y" * 32, ("127.0.0.1", 0))
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
        with patch.object(RequestGuard, "check", lambda self, m, t, headers, b: headers.get("X-Pool-Nonce")):
            with self.assertRaisesRegex(PoolError, "not signed"):
                Client(f"http://127.0.0.1:{self.server.server_address[1]}", TOKEN, "one").get("/v1/status")

    def test_paths_stay_inside_and_tokens_stay_private(self):
        for bad in ("", "/etc/passwd", "../x", "a/../../x", "a//b", "./a", "a\\b", "a\0"):
            with self.subTest(bad), self.assertRaises(PoolError):
                safe_path(bad)
        self.ready([self.groups[1]])
        client = self.client()
        loan = self.claim(client)
        package = loan["document"]["package"]
        for target in (f"/v1/packages/{package}/..%2f..%2fpool.sqlite3", "/v1/code/..", f"/v1/packages/{package}/none"):
            with self.subTest(target), self.assertRaises(PoolError):
                client.request("GET", target, patient=False)
        with self.assertRaises(PoolError):
            client.request("PUT", f"/v1/uploads/{loan['lease']}/..%2f..%2fx?worker=one&offset=0", b"x", patient=False)
        with self.assertRaisesRegex(PoolError, "unknown loan"):
            client.request("PUT", f"/v1/uploads/{loan['lease']}/a?worker=two&offset=0", b"x", patient=False)
        token = create_token(self.root / "token")
        self.assertEqual(token.stat().st_mode & 0o777, 0o600)
        self.assertEqual(len(load_token(token)), 32)
        token.chmod(0o644)
        with self.assertRaisesRegex(PoolError, "only by its owner"):
            load_token(token)

    def test_interrupted_transfers_resume_and_corrupt_ones_restart(self):
        self.ready([self.groups[1]])
        client = self.client()
        package = next((self.root / "pool/packages").iterdir())
        source = package / event_file.STREAM_NAME
        requests, original = [], client.once
        with patch.object(client, "once", side_effect=lambda m, t, b=b"": requests.append(t) or original(m, t, b)):
            for start, expected in ((source.read_bytes()[:100], ["offset=100"]), (b"garbage", ["offset=7", "offset=0"])):
                target = self.root / f"download-{len(start)}"
                target.with_name(target.name + ".partial").write_bytes(start)
                requests.clear()
                client.download(f"/v1/packages/{package.name}/{source.name}", target, sha256=digest(source.read_bytes()),
                                size=source.stat().st_size)
                self.assertEqual(target.read_bytes(), source.read_bytes())
                self.assertEqual([r.split("?")[1] for r in requests], expected)
        loan = self.claim(client)
        base = f"/v1/uploads/{loan['lease']}/f?worker=one&offset="
        self.assertEqual(json.loads(client.request("PUT", base + "0", b"abc")), {"size": 3})
        self.assertEqual(json.loads(client.request("PUT", base + "0", b"abc")), {"size": 3})   # a repeated chunk
        self.assertEqual(json.loads(client.request("PUT", base + "9", b"abc")), {"size": 3})   # a skipped one
        self.assertEqual((self.root / "pool/incoming" / loan["lease"] / "f").read_bytes(), b"abc")

    def test_a_cache_or_pool_directory_serves_one_process(self):
        first = self.worker("one")
        (first.root / "work" / "running").mkdir()
        with self.assertRaisesRegex(SystemExit, "already in use"):
            self.worker("one")
        self.assertTrue((first.root / "work" / "running").is_dir())
        with self.assertRaisesRegex(SystemExit, "already in use"):
            Coordinator(self.root / "pool", log=self.lines.append)

    def test_cache_drops_the_oldest_unused_package_only(self):
        self.ready([self.groups[1]])
        package = next((self.root / "pool/packages").iterdir()).name
        root = self.root / "cache"
        cache = PackageCache(root, 3000, self.client())
        for number, name in enumerate(("a" * 64, "b" * 64)):
            (root / name).mkdir(); (root / name / packages.MANIFEST).write_bytes(b"x" * 1000)
            import os
            os.utime(root / name, (number, number))
        with patch("replay.pool.worker.FREE_RESERVE_BYTES", 0):
            cache.users["a" * 64] = 1   # in use, although oldest
            with cache.use(package, 1500) as directory:
                self.assertEqual(packages.verify(directory, package)["bundle_id"], self.bundle)
        self.assertEqual(cache.held(), sorted(["a" * 64, package]))

    def test_the_next_event_file_arrives_while_the_current_job_runs(self):
        names, events, lock = ["a" * 64, "b" * 64, "c" * 64], [], threading.Lock()
        second = threading.Event()

        def note(*event):
            with lock:
                events.append(event)

        class Pool:
            stop, log, left = threading.Event(), None, list(names)

            def call(self, method, **value):
                if method != "claim":
                    return {"held": True}
                with lock:
                    name = self.left.pop(0) if self.left else None
                return {"job": name and {"lease": name, "code": "x", "package": name, "package_bytes": 10,
                                         "lease_seconds": 60, "document": {"kind": "replay", "bundle_id": name[0],
                                                                           "package": name}}}

            def download_package(self, name, directory):
                directory.mkdir()
                (directory / packages.MANIFEST).write_bytes(b"x")
                note("arrived", name)
                if name == names[1]:
                    second.set()

            def upload(self, lease, output, marker):
                note("uploaded", lease)

        running, overlapped = [], []

        def execute(argv, environment, held, log_path):
            running.append(1)
            self.assertEqual(len(running), 1)          # one slot runs one job, however much is fetched ahead
            overlapped.append(second.wait(5))
            running.pop()

        with patch("replay.pool.worker.FREE_RESERVE_BYTES", 0):
            worker = Worker(Pool(), self.root / "ahead", slots=1, ahead=1, cache_bytes=10**6, log=self.lines.append)
            worker.code, worker._execute = lambda name: self.root, execute
            self.assertEqual(worker.work(until_idle=True), 3, self.lines)
        self.assertEqual(overlapped, [True] * 3)       # the second file came during the first job
        self.assertEqual(sorted(e[1] for e in events if e[0] == "uploaded"), names)

    def test_a_full_cache_waits_for_a_package_in_use_instead_of_failing(self):
        first, second, third = "a" * 64, "b" * 64, "c" * 64

        class Files:
            def download_package(self, name, directory):
                directory.mkdir()
                (directory / packages.MANIFEST).write_bytes(b"x" * 1000)

        cache, order = PackageCache(self.root / "full", 1500, Files()), []

        def take(name):
            with cache.use(name, 1000):
                order.append(name)

        with patch("replay.pool.worker.FREE_RESERVE_BYTES", 0):
            with cache.use(first, 1000):
                threads = [threading.Thread(target=take, args=(name,)) for name in (second, third)]
                [t.start() for t in threads]
                threading.Event().wait(0.3)
                self.assertEqual(order, [])
            [t.join(10) for t in threads]
            self.assertEqual(sorted(order), [second, third])
            self.assertEqual(len(cache.held()), 1)     # never more than the limit
            with cache.use(first, 1000), self.assertRaises(Abandoned):
                with cache.use(second, 1000, wanted=lambda: False):
                    self.fail("an unwanted job got its package")
            with patch("replay.pool.worker.free_bytes", return_value=10), self.assertRaisesRegex(OSError, "free disk"):
                take(third)                            # nothing to wait for: say so

    def test_job_identity_ignores_code_and_follows_versions(self):
        self.ready([self.groups[1]])
        client = self.client()
        loan = self.claim(client)
        self.assertEqual(job_id(loan["document"]), loan["job"])
        self.assertNotIn("code", loan["document"])
        newer = {**self.groups[1], "strategy_version": self.groups[1]["strategy_version"] + 1}
        self.submit(groups=[newer])
        fresh = self.claim(self.client("two"))
        self.assertNotEqual(fresh["job"], loan["job"])
        # The process refuses to run code whose declared version is not the job's.
        self.worker("two").run_loan(fresh)
        self.assertTrue(any("job is for versions" in line for line in self.lines), self.lines)


if __name__ == "__main__":
    unittest.main()
