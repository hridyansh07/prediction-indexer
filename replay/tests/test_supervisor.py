"""Offline budget/crash tests and opt-in disposable Redis subprocess acceptance."""

import copy
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch, Mock

from replay import supervisor as s
from replay.streams import ProtocolError, TransportError
from replay.tests.test_streams import fields, records

URL = os.environ.get("REPLAY_REDIS_URL")


def normalizer():
    def config(schema, *, additive=False):
        variables = {
            "price_scale": {"type": "unsigned", "value": 2},
            "quantity_scale": {"type": "unsigned", "value": 0},
        }
        if additive:
            variables = {
                "accept_additive_fields": {"type": "boolean", "value": True},
                **variables,
            }
        return {"schema_version": schema, "variables": variables}

    return {
        "identity_version": 1,
        "venues": [
            {
                "venue": "kalshi",
                "bundle_id": "risk-test-kalshi",
                "parser_version": 1,
                "config": config(2),
            },
            {
                "venue": "limitless",
                "bundle_id": "risk-test-limitless",
                "parser_version": 1,
                "config": config(1),
            },
            {
                "venue": "polymarket",
                "bundle_id": "risk-test-polymarket",
                "parser_version": 1,
                "config": config(1, additive=True),
            },
        ],
    }


_METADATA = tempfile.TemporaryDirectory()


def metadata_pin(schema_version=3, *, manifest_schema_version=None):
    directory = Path(_METADATA.name)
    descriptor = s._normalizer_descriptor(normalizer())
    address = "d" * 64
    manifest = {
        "manifest_version": 2,
        "derivative_address": address,
        "source_receipt": {},
        "requested_start_ns": 0,
        "requested_end_ns": 100,
        "effective_start_ns": 0,
        "effective_end_ns": 100,
        "normalized_schema_version": (
            schema_version if manifest_schema_version is None else manifest_schema_version
        ),
        "event_serialization_version": 1,
        "reject_serialization_version": 1,
        "materializer_version": 2,
        "normalizer_bundle_sha256": descriptor["bundle_sha256"],
        "normalizer_config_sha256": descriptor["config_sha256"],
        "policy": {},
        "counts": {},
        "events": {},
        "rejects": {},
        "sources": {},
    }
    manifest_bytes = (json.dumps(manifest, sort_keys=True) + "\n").encode()
    (directory / "manifest.json").write_bytes(manifest_bytes)
    receipt = {
        "receipt_version": 2,
        "derivative_address": address,
        "source_receipt_sha256": "a" * 64,
        "normalized_schema_version": schema_version,
        "materializer_version": 2,
        "normalizer_bundle_sha256": descriptor["bundle_sha256"],
        "normalizer_config_sha256": descriptor["config_sha256"],
        "policy_sha256": "b" * 64,
        "manifest": {
            "file": "manifest.json",
            "sha256": __import__("hashlib").sha256(manifest_bytes).hexdigest(),
            "byte_length": len(manifest_bytes),
        },
        "events": {},
        "rejects": {},
        "sources": {},
    }
    receipt_bytes = (json.dumps(receipt, sort_keys=True) + "\n").encode()
    (directory / "receipt.json").write_bytes(receipt_bytes)
    return {
        "directory": str(directory),
        "derivative_address": address,
        "receipt_sha256": __import__("hashlib").sha256(receipt_bytes).hexdigest(),
    }


def config(publisher="/unused"):
    body = records()[0]["body"]
    return {
        "version": 1,
        "publisher": publisher,
        "python": sys.executable,
        "transport": {
            "run_id": "contract",
            "scope": "test",
            "normalizer": normalizer(),
            "inputs": [metadata_pin()],
            **{
                k: body[k]
                for k in ("start_ns", "end_ns", "lower_bound", "plans", "groups",
                          "retain_boundaries_ns", "retain_shift_offsets_ns")
            },
            "command_timeout_ms": 500,
            "max_entry_bytes": int(body["max_entry_bytes"]),
            "max_queue_bytes": int(body["max_queue_bytes"]),
        },
        "strategies": {
            g: {
                "factory": "replay.tests.test_supervisor:strategy",
                "revision": "test-v1",
                "config": {},
            }
            for g in body["groups"]
        },
        "limits": {
            "attempts": 3,
            "no_progress": 2,
            "progress_margin": 3,
            "stall_seconds": 2,
            "attempt_seconds": 5,
            "run_seconds": 20,
            "poll_seconds": 0.01,
            "stop_seconds": 0.2,
        },
    }


def state():
    return {
        "version": 2,
        "identity": "unused",
        "attempts": 0,
        "best": -1,
        "stagnant": 0,
        "started": time.time(),
        "active": None,
        "fatal": False,
    }


class BudgetTests(unittest.TestCase):
    def setUp(self):
        # Budget/unit tests use intentionally incomplete metadata. The real Rust
        # reader is exercised separately by BundlePreflightTests, without Redis.
        preflight = patch.object(s, "_strict_metadata_preflight")
        preflight.start()
        self.addCleanup(preflight.stop)

    def test_retry_uses_caught_up_risk_high_water_without_losing_ack_progress(self):
        x = state()
        x.update(best=100, stagnant=1, active={"id": "a" * 32, "progress": 2, "retry_progress": 105})
        s.failed(x, 2, config()["limits"])
        self.assertEqual((x["best"], x["stagnant"]), (105, 0))
        x["active"] = {"id": "b" * 32, "progress": 110, "retry_progress": 0}
        s.failed(x, 110, config()["limits"])
        self.assertEqual((x["best"], x["stagnant"]), (110, 0))

    def test_source_evidence_profile_accepts_every_supported_event_schema(self):
        descriptor = s.normalizer_descriptor(normalizer())
        for version in (3, 4, 5):
            with self.subTest(schema_version=version):
                s._validate_input_binding(metadata_pin(version), descriptor)

    def test_source_evidence_profile_rejects_unknown_or_mismatched_event_schemas(self):
        descriptor = s.normalizer_descriptor(normalizer())
        for receipt_version, manifest_version in ((6, 6), (5.0, 5.0), (3, 4), (5, 4)):
            with self.subTest(receipt=receipt_version, manifest=manifest_version):
                with self.assertRaisesRegex(ProtocolError, "source-evidence profile 2"):
                    s._validate_input_binding(
                        metadata_pin(receipt_version, manifest_schema_version=manifest_version),
                        descriptor,
                    )

    def test_unsupported_profile_serialization_fails_preflight(self):
        c = config()
        pin = c["transport"]["inputs"][0]
        directory = Path(pin["directory"])
        manifest = json.loads((directory / "manifest.json").read_bytes())
        manifest["event_serialization_version"] = 999
        data = (json.dumps(manifest, sort_keys=True) + "\n").encode()
        (directory / "manifest.json").write_bytes(data)
        receipt = json.loads((directory / "receipt.json").read_bytes())
        receipt["manifest"].update(
            byte_length=len(data), sha256=__import__("hashlib").sha256(data).hexdigest()
        )
        data = (json.dumps(receipt, sort_keys=True) + "\n").encode()
        (directory / "receipt.json").write_bytes(data)
        pin["receipt_sha256"] = __import__("hashlib").sha256(data).hexdigest()
        with self.assertRaises(ProtocolError):
            s.validate(c)

    def test_normalizer_hash_parity_and_closed_scale_binding(self):
        value = normalizer()
        value["venues"][0].update(
            bundle_id="prediction-indexer/kalshi-normalizer/v8", parser_version=8
        )
        value["venues"][0]["config"]["variables"]["price_scale"]["value"] = 4
        value["venues"][0]["config"]["variables"]["quantity_scale"]["value"] = 2
        value["venues"][1].update(
            bundle_id="prediction-indexer/limitless-normalizer/v3", parser_version=3
        )
        value["venues"][1]["config"]["variables"]["price_scale"]["value"] = 3
        value["venues"][1]["config"]["variables"]["quantity_scale"]["value"] = 6
        value["venues"][2].update(
            bundle_id="prediction-indexer/polymarket-normalizer/v6", parser_version=6
        )
        value["venues"][2]["config"]["variables"]["price_scale"]["value"] = 4
        value["venues"][2]["config"]["variables"]["quantity_scale"]["value"] = 6
        descriptor = s._normalizer_descriptor(value)
        self.assertEqual(
            descriptor["bundle_sha256"],
            "44339a405d447d262f0b48442faa8e055a6bdb31ad1f0edc1d7902190df88cea",
        )
        self.assertEqual(
            descriptor["config_sha256"],
            "ed4d4760f2caf452d4628737da14a305bf4291f294bab66339e46e9f7331ecd0",
        )

        valid = config()
        s.validate(valid)
        for mutate in (
            lambda item: item["transport"]["normalizer"]["venues"][0].update(
                bundle_id="changed"
            ),
            lambda item: item["transport"]["normalizer"]["venues"][2]["config"][
                "variables"
            ]["accept_additive_fields"].update(value=False),
            lambda item: item["transport"]["plans"][0].update(venue="unknown"),
            lambda item: item["transport"]["plans"][0].update(price_scale="3"),
        ):
            invalid = copy.deepcopy(valid)
            mutate(invalid)
            with self.assertRaises(ProtocolError):
                s.validate(invalid)

    def test_high_water_not_previous_attempt_or_oscillation(self):
        x, limits = state(), config()["limits"]
        for progress, best, stagnant in [
            (10, 10, 0),
            (4, 10, 1),
            (10, 10, 2),
            (12, 12, 3),
            (15, 15, 0),
        ]:
            s.failed(x, progress, limits)
            self.assertEqual((x["best"], x["stagnant"]), (best, stagnant))

    def test_exact_margin_and_budget_boundaries(self):
        limits = config()["limits"]
        for progress, stagnant in [(1, 1), (2, 0), (3, 0)]:
            x = state()
            s.failed(x, progress, limits)
            self.assertEqual(x["stagnant"], stagnant)
        for field, cap in [("attempts", 3), ("stagnant", 2)]:
            x = state()
            x[field] = cap - 1
            self.assertTrue(s.allowed(x, limits))
            x[field] = cap
            self.assertFalse(s.allowed(x, limits))
            x[field] += 1
            self.assertFalse(s.allowed(x, limits))

    def test_start_persisted_before_launch_and_interrupted_restart(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(s, "client", return_value=Mock()),
        ):
            root = Path(tmp)
            c = config()
            seen = []

            def crash(root, c, x, *_):
                disk = s.read_state(root, s.identity(c))
                self.assertEqual(disk["attempts"], len(seen) + 1)
                self.assertEqual(disk["active"]["progress"], -1)
                seen.append(disk["active"]["id"])
                raise OSError("crash before launch")

            for _ in range(2):
                with (
                    patch.object(s, "attempt", side_effect=crash),
                    self.assertRaises(OSError),
                ):
                    s.run(c, root, "redis://unused")
            with (
                patch.object(s, "attempt") as launch,
                self.assertRaises(s.AttemptFailure),
            ):
                s.run(c, root, "redis://unused")
            launch.assert_not_called()
            self.assertEqual(len(set(seen)), 2)
            self.assertTrue(all((root / a / "interrupted.json").exists() for a in seen))
            self.assertEqual(s.read_state(root, s.identity(c))["stagnant"], 2)
            self.assertFalse((root / "SUCCESS.json").exists())

    def test_fatal_result_survives_crash_before_checkpoint_update(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(s, "client", return_value=Mock()),
        ):
            root, c = Path(tmp), config()
            x = state()
            x.update(
                identity=s.identity(c),
                attempts=1,
                active={"id": "a" * 32, "progress": 9, "retry_progress": -1},
            )
            s.write_json_durable(root / "run.json", c)
            s.write_json_durable(root / "state.json", x)
            (root / x["active"]["id"]).mkdir()
            s.write_json_durable(
                root / x["active"]["id"] / "result.json",
                {
                    "version": 1,
                    "identity": s.identity(c),
                    "attempt": x["active"]["id"],
                    "outcome": "invariant",
                    "fatal": True,
                    "progress": 9,
                    "terminal": None,
                    "participants": {},
                },
            )
            with (
                patch.object(s, "attempt") as launch,
                self.assertRaises(s.AttemptFailure) as e,
            ):
                s.run(c, root, "redis://unused")
            self.assertTrue(e.exception.fatal)
            launch.assert_not_called()

    def test_config_closed_identity_and_path_safety(self):
        c = config()
        s.validate(c)
        for group in (
            "..",
            ".",
            "publisher",
            "ready",
            "publisher.json",
            "publisher.stderr.txt",
            "result.json",
            "interrupted.json",
        ):
            bad = copy.deepcopy(c)
            bad["transport"]["groups"][0] = group
            bad["strategies"][group] = bad["strategies"].pop("fast")
            with self.assertRaises(ProtocolError):
                s.validate(bad)
        bad = copy.deepcopy(c)
        bad["limits"]["poll_seconds"] = float("nan")
        with self.assertRaises(ProtocolError):
            s.validate(bad)
        self.assertNotEqual(s.identity(c), s.identity({**c, "python": "/another"}))

    def test_publish_batch_entries_is_optional_bounded_and_off_the_wire(self):
        c = config()
        self.assertNotIn("publish_batch_entries", c["transport"])
        s.validate(c)
        for batch in (1, 100, 1024):
            good = copy.deepcopy(c)
            good["transport"]["publish_batch_entries"] = batch
            s.validate(good)
            # Buffering never changes delivered content or the initial body,
            # but the run identity binds the whole transport configuration.
            self.assertEqual(s.initial(good), s.initial(c))
            self.assertNotEqual(s.identity(good), s.identity(c))
        for batch in (0, 1025, -1, True, 100.0, "100", None):
            bad = copy.deepcopy(c)
            bad["transport"]["publish_batch_entries"] = batch
            with self.subTest(batch=batch), self.assertRaises(ProtocolError):
                s.validate(bad)
        bad = copy.deepcopy(c)
        bad["transport"]["publish_batch"] = 100
        with self.assertRaises(ProtocolError):
            s.validate(bad)


class PublisherDiagnosticsTests(unittest.TestCase):
    def test_stderr_tail_is_bounded_raw_bytes_on_exit_and_deadline(self):
        payload = bytes(range(256)) * 1024 + b"publisher diagnostic tail\xff\n"
        for code in (0, 20, 21, None):
            with self.subTest(code=code), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                executable = root / "publisher"
                executable.write_text(
                    f"#!{sys.executable}\nimport sys, time\n"
                    f"sys.stderr.buffer.write({payload!r})\nsys.stderr.buffer.flush()\n"
                    + ("time.sleep(10)\n" if code is None else f"sys.exit({code})\n")
                )
                executable.chmod(0o700)
                c = config(str(executable))
                c["limits"]["stall_seconds"] = 1
                st = state()
                st["active"] = {"id": "a" * 32, "progress": -1, "retry_progress": -1}
                with (root / ".lock").open("a+b") as lock:
                    result, fatal, interrupted = s.attempt(
                        root, c, st, Mock(), lock.fileno(), "redis://unused"
                    )
                directory = root / st["active"]["id"]
                self.assertEqual(
                    (directory / "publisher.stderr.txt").read_bytes(), payload[-16384:]
                )
                self.assertFalse(interrupted)
                self.assertEqual(result["outcome"], "deadline" if code is None else
                                 "missing_ready" if code == 0 else "participant_failure")
                self.assertEqual(fatal, code in (0, 20))
                self.assertEqual(result["identity"], s.identity(c))
                self.assertFalse(any(directory.glob(".*.open")))


class Strategy:
    def __init__(self, context):
        self.context = context
        self.path = Path(context["output_directory"]) / "sequences.txt"
        self.books = None

    def __call__(self, cut):
        self.books = cut.books
        with self.path.open("a") as f:
            f.write(f"{cut.sequence}\n")
        mode = self.context["config"].get("mode")
        if mode == "hook_transport":
            raise TransportError("a hook error must never be retried")
        if mode == "finish_failure" and cut.kind == "terminal":
            return
        if mode == "stall":
            (self.path.parent / "pid").write_text(str(os.getpid()))
            time.sleep(10)
        if mode == "slow_progress" and cut.kind != "initial":
            time.sleep(0.6)
        if mode == "ack_ambiguity":
            from replay.streams import Consumer

            original = Consumer._eval

            def ambiguous(consumer, *args):
                result = original(consumer, *args)
                if args[0] == "ack":
                    raise TransportError("lost ACK reply")
                return result

            Consumer._eval = ambiguous
        if (
            mode == "retry_once"
            and s.read(self.path.parents[3] / "state.json")["attempts"] == 1
        ):
            os._exit(21)

    def finish(self):
        if self.context["config"].get("mode") == "finish_failure":
            raise RuntimeError("failed final local processing")
        required = self.context["config"].get("required_usable_books", ())
        if required:
            (self.path.parent / "books.json").write_text(
                json.dumps(
                    {
                        f"{instrument}|{orientation}": self.books[
                            (instrument, orientation)
                        ].validity
                        for instrument, orientation in required
                    },
                    sort_keys=True,
                )
            )
        for instrument, orientation in required:
            if self.books[(instrument, orientation)].validity != "usable":
                raise RuntimeError("required book is not usable")


def strategy(context):
    return Strategy(context)


def fake_publisher(path, ready, mode):
    """Real Redis wire, deliberate publisher faults; not production strategy."""
    from replay.streams.consumer import SCRIPT

    c = s.read(path)
    if mode in ("fatal", "early", "retry"):
        return {"fatal": 20, "early": 0, "retry": 21}[mode]
    r = s.client(os.environ["REDIS_URL"], 0.5)
    k = s.keys({"transport": c}, c["attempt_id"])
    r.eval(
        SCRIPT,
        2,
        *k,
        "setup",
        json.dumps(c["groups"]),
        c["max_queue_bytes"],
        c["max_entry_bytes"],
    )
    values = records()
    replacement = {
        k: c["inputs"][0][k] for k in ("derivative_address", "receipt_sha256")
    }

    def replace_pin(value):
        if type(value) is dict:
            if set(value) == {"derivative_address", "receipt_sha256"}:
                value.update(replacement)
            else:
                for child in value.values():
                    replace_pin(child)
        elif type(value) is list:
            for child in value:
                replace_pin(child)

    for value in values:
        replace_pin(value)
    if mode == "truncated":
        values = values[:-1]
    for value in values:
        value["attempt_id"] = c["attempt_id"]
    if mode == "liveness":
        values[-1]["body"]["risk_cuts"] = "10"
    entries = [fields(value) for value in values]
    if mode == "waiting":
        # Every entry fits alone, but not the whole attempt: the publisher must
        # wait for both groups to ACK, exactly as the Rust publisher does.
        r.hset(k[1], "limit", max(sum(map(len, e.values())) for e in entries))
    backoff, waited = 0.001, False
    for value, entry in zip(values, entries):
        seq = int(value["sequence"])
        if mode == "liveness" and value["kind"] == "terminal":
            for risk in (8, 9, 10):
                time.sleep(1)
                r.eval(SCRIPT, 2, *k, "liveness", str(risk))
        while True:
            # A one-entry batch append: 1 appended, 0 is the FULL reply.
            reply = r.eval(
                SCRIPT,
                2,
                *k,
                "append",
                "-1" if seq == 0 else str(seq),
                str(seq + 1),
                "1" if value["kind"] == "terminal" else "0",
                json.dumps([value["body"].get("risk_sequence", "")]),
                *(entry.get(name, b"") for name in (b"record", b"events", b"deps")),
            )
            if reply == 1:
                backoff = 0.001
                break
            if reply != 0:
                return 20
            if not waited:
                # Outside the run directory: proves this attempt really waited.
                (Path(path).parents[2] / f"waited-{c['attempt_id']}").touch()
                waited = True
            time.sleep(backoff)
            backoff = min(backoff * 2, 0.05)
        if mode in ("waiting", "liveness") and seq == 0:
            # Consumers start only after ready; they must drain the queue.
            Path(ready).touch()
    if mode != "waiting":
        Path(ready).touch()
    r.close()
    return 0


@unittest.skipUnless(URL, "requires explicitly disposable REPLAY_REDIS_URL >=8.2")
class SubprocessTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.env = patch.dict(os.environ, {"REDIS_URL": URL})
        self.env.start()
        self.redis = s.client(URL, 0.5)
        self.unrelated = "supervisor-unrelated-" + self.root.name
        self.redis.set(self.unrelated, "preserve")

    def tearDown(self):
        self.assertEqual(self.redis.get(self.unrelated), "preserve")
        self.redis.delete(self.unrelated)
        self.redis.close()
        self.env.stop()
        self.tmp.cleanup()

    def config(self, mode="normal"):
        exe = self.root / "publisher-executable"
        exe.write_text(
            f"#!{sys.executable}\nimport sys\n"
            "if sys.argv[1] == '--validate-only': sys.exit(0)\n"
            "from replay.tests.test_supervisor import fake_publisher\n"
            f"sys.exit(fake_publisher(sys.argv[1], sys.argv[2], {mode!r}))\n"
        )
        exe.chmod(0o700)
        return config(str(exe))

    def test_success_receipt_independent_readback_and_no_relaunch(self):
        c, root = self.config(), self.root / "run"
        receipt = s.run(c, root, URL)
        self.assertEqual(s.read_success(root), receipt)
        self.assertEqual(s.run(c, root, URL), receipt)
        self.assertTrue((root / receipt["attempt"] / "publisher.stderr.txt").is_file())
        for group, location in receipt["outputs"].items():
            seq = (root / location / "sequences.txt").read_text().splitlines()
            self.assertEqual(seq, [str(i) for i in range(len(records()))])
            self.assertEqual(self.redis.exists(*s.keys(c, receipt["attempt"])), 0)
        completion = root / receipt["attempt"] / "slow" / "complete.json"
        completion.unlink()
        with self.assertRaises(FileNotFoundError):
            s.read_success(root)

    def test_retry_fresh_books_sequence_namespace_and_partial_preserved(self):
        c, root = self.config(), self.root / "run"
        c["strategies"]["slow"]["config"]["mode"] = "retry_once"
        receipt = s.run(c, root, URL)
        self.assertEqual(s.read_state(root, s.identity(c))["attempts"], 2)
        attempts = [p for p in root.iterdir() if p.is_dir()]
        self.assertEqual(len(attempts), 2)
        for a in attempts:
            self.assertTrue(
                (a / "slow/output/sequences.txt").read_text().startswith("0\n")
            )
        self.assertEqual(
            len(
                (root / receipt["outputs"]["slow"] / "sequences.txt")
                .read_text()
                .splitlines()
            ),
            len(records()),
        )

    def test_fatal_hook_finish_and_publisher_errors_never_retry(self):
        for mode in ("hook_transport", "finish_failure", "publisher"):
            with self.subTest(mode=mode):
                c, root = (
                    self.config("fatal" if mode == "publisher" else "normal"),
                    self.root / mode,
                )
                if mode != "publisher":
                    c["strategies"]["slow"]["config"]["mode"] = mode
                with self.assertRaises(s.AttemptFailure) as e:
                    s.run(c, root, URL)
                self.assertTrue(e.exception.fatal)
                self.assertEqual(s.read_state(root, s.identity(c))["attempts"], 1)
                self.assertFalse((root / "SUCCESS.json").exists())

    def test_missing_terminal_stall_fast_group_not_progress_and_bounded_cleanup(self):
        for mode in ("stall", "truncated", "early", "retry"):
            with self.subTest(mode=mode):
                c, root = (
                    self.config("normal" if mode == "stall" else mode),
                    self.root / mode,
                )
                c["limits"].update(stall_seconds=0.6, attempts=2)
                if mode == "stall":
                    c["strategies"]["slow"]["config"]["mode"] = "stall"
                with self.assertRaises(s.AttemptFailure):
                    s.run(c, root, URL)
                x = s.read_state(root, s.identity(c))
                self.assertLessEqual(x["attempts"], 2)
                if mode == "stall":
                    self.assertEqual(x["best"], -1)
                self.assertFalse((root / "SUCCESS.json").exists())
                for a in root.iterdir():
                    if a.is_dir():
                        self.assertEqual(self.redis.exists(*s.keys(c, a.name)), 0)
                        self.assertTrue(
                            all(
                                v is not None
                                for v in s.read(a / "result.json")[
                                    "participants"
                                ].values()
                            )
                        )

    def test_waiting_publisher_with_progressing_consumer_is_not_a_stall(self):
        # Total slow-group work (4.8 s) exceeds stall_seconds, so success
        # proves each ACK, not publisher activity, resets the stall clock.
        # Allow subprocess/import startup at nice 15 before the first ACK.
        c, root = self.config("waiting"), self.root / "waiting-progress"
        c["strategies"]["slow"]["config"]["mode"] = "slow_progress"
        c["limits"].update(stall_seconds=3, attempts=1, attempt_seconds=10)
        receipt = s.run(c, root, URL)
        self.assertEqual(s.read_success(root), receipt)
        self.assertTrue((self.root / f"waited-{receipt['attempt']}").exists())
        for location in receipt["outputs"].values():
            self.assertEqual(
                (root / location / "sequences.txt").read_text().splitlines(),
                [str(i) for i in range(len(records()))],
            )

    def test_risk_advancing_empty_stretch_longer_than_stall_completes(self):
        c, root = self.config("liveness"), self.root / "empty-stretch"
        c["limits"].update(stall_seconds=2, attempts=1, attempt_seconds=8)
        started = time.monotonic()
        receipt = s.run(c, root, URL)
        self.assertGreater(time.monotonic() - started, 3)
        self.assertEqual(s.read_success(root), receipt)
        self.assertEqual(receipt["terminal"], len(records()))

    def test_waiting_publisher_with_stalled_consumer_hits_stall_deadline(self):
        c, root = self.config("waiting"), self.root / "waiting-stall"
        c["strategies"]["slow"]["config"]["mode"] = "stall"
        c["limits"].update(stall_seconds=2, attempts=1)
        started = time.monotonic()
        with self.assertRaises(s.AttemptFailure) as e:
            s.run(c, root, URL)
        # Ended by the stall limit (well before the 5 s attempt deadline and the
        # stalled hook's 10 s sleep), not hung behind the waiting publisher.
        self.assertLess(time.monotonic() - started, 4)
        self.assertFalse(e.exception.fatal)
        (attempt,) = [a for a in root.iterdir() if a.is_dir()]
        self.assertTrue((self.root / f"waited-{attempt.name}").exists())
        result = s.read(attempt / "result.json")
        self.assertEqual(result["outcome"], "deadline")
        self.assertFalse(result["fatal"])
        self.assertEqual(result["progress"], -1)
        # The waiting publisher had not exited; the supervisor stopped it.
        self.assertLess(result["participants"]["publisher"], 0)
        self.assertEqual(self.redis.exists(*s.keys(c, attempt.name)), 0)
        self.assertFalse((root / "SUCCESS.json").exists())

    def test_ack_ambiguity_after_local_work_never_commits(self):
        c, root = self.config(), self.root / "ambiguous"
        c["strategies"]["slow"]["config"]["mode"] = "ack_ambiguity"
        with self.assertRaises(s.AttemptFailure):
            s.run(c, root, URL)
        self.assertFalse((root / "SUCCESS.json").exists())
        self.assertTrue(list(root.glob("*/slow/output/sequences.txt")))
        self.assertFalse(list(root.glob("*/slow/complete.json")))

    def test_no_ready_never_deletes_preexisting_namespace(self):
        c, root = self.config("fatal"), self.root / "collision"
        attempt = "a" * 32
        keys = s.keys(c, attempt)
        self.redis.set(keys[0], "preexisting-evidence")
        try:
            with (
                patch.object(s.uuid, "uuid4", return_value=Mock(hex=attempt)),
                self.assertRaises(s.AttemptFailure),
            ):
                s.run(c, root, URL)
            self.assertEqual(self.redis.get(keys[0]), "preexisting-evidence")
        finally:
            self.redis.delete(*keys)

    def test_crash_before_receipt_never_blesses_completed_provisional_attempt(self):
        c, root = self.config(), self.root / "receipt-crash"
        original = s.write_json_durable

        def crash(path, value):
            if path.name == "SUCCESS.json":
                self.assertEqual(value["terminal"], len(records()))
                for group in c["transport"]["groups"]:
                    s.attestation(
                        root / value["attempt"] / group / "complete.json",
                        s.identity(c),
                        value["attempt"],
                        group,
                    )
                raise OSError("before receipt commit")
            original(path, value)

        with (
            patch.object(s, "write_json_durable", side_effect=crash),
            self.assertRaises(OSError),
        ):
            s.run(c, root, URL)
        old = s.read_state(root, s.identity(c))["active"]["id"]
        self.assertFalse((root / "SUCCESS.json").exists())
        receipt = s.run(c, root, URL)
        self.assertNotEqual(receipt["attempt"], old)
        self.assertTrue((root / old / "interrupted.json").exists())
        self.assertEqual(s.read_state(root, s.identity(c))["attempts"], 2)

    def test_sigkill_parent_kills_owned_children_and_restart_consumes_budget(self):
        c, root = self.config(), self.root / "crash"
        c["strategies"]["slow"]["config"]["mode"] = "stall"
        c["limits"]["attempts"] = 1
        path = self.root / "config.json"
        s.write_json_durable(path, c)
        p = subprocess.Popen(
            [sys.executable, "-m", "replay.supervisor", str(path), str(root)]
        )
        try:
            deadline = time.monotonic() + 5
            files = []
            while not files and time.monotonic() < deadline:
                files = list(root.glob("*/slow/output/pid"))
                time.sleep(0.01)
            self.assertTrue(files)
            pid = int(files[0].read_text())
            with self.assertRaises(BlockingIOError):
                s.run(c, root, URL)
            p.kill()
            p.wait(timeout=2)
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                stat = Path(f"/proc/{pid}/stat")
                if not stat.exists() or stat.read_text().split()[2] == "Z":
                    break
                time.sleep(0.01)
            else:
                self.fail("owned child survived supervisor SIGKILL")
            with self.assertRaises(s.AttemptFailure):
                s.run(c, root, URL)
            self.assertEqual(s.read_state(root, s.identity(c))["attempts"], 1)
            self.assertFalse((root / "SUCCESS.json").exists())
            self.assertTrue(list(root.glob("*/interrupted.json")))
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()


def real_publisher(config_path, publisher):
    """Rust test owns derivative lifetime while this acceptance test runs."""
    c = config(str(Path(publisher).resolve()))
    transport = s.read(config_path)
    del transport["attempt_id"]
    c["transport"] = transport
    c["limits"].update(stall_seconds=3, attempt_seconds=10, run_seconds=30)
    c["strategies"]["slow"]["config"]["mode"] = "retry_once"
    with (
        tempfile.TemporaryDirectory() as tmp,
        patch.dict(os.environ, {"REDIS_URL": URL}),
    ):
        root = Path(tmp)
        receipt = s.run(c, root, URL)
        assert s.read_success(root) == receipt
        assert s.read_state(root, s.identity(c))["attempts"] == 2
        attempts = [p for p in root.iterdir() if p.is_dir()]
        assert len(attempts) == 2
        for a in attempts:
            assert (a / "slow/output/sequences.txt").read_text().startswith("0\n")
        for location in receipt["outputs"].values():
            assert (root / location / "sequences.txt").read_text().splitlines() == [
                str(i) for i in range(len(records()))
            ]
        print(
            "Rust publisher -> two strategy processes: failed attempt retained; fresh retry sequence 0; receipt independently verified"
        )


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--real-publisher":
        real_publisher(*sys.argv[2:])
    else:
        unittest.main()
