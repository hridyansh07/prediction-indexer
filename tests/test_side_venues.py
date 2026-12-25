import asyncio
import json
import os
import subprocess
import tempfile
import unittest
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock, patch

from websockets.asyncio.server import serve

from analysis.durable_http import DurableJsonClient
from archive.storage import INDEPENDENT, LocalObjectStore
from encoder import LogicalIdentity, StoredIdentity, decode_lines
from replay.supervisor import normalizer_descriptor
from splices.common.clock import CaptureClock
from splices.common.spool import Spool
from splices.run import build_splice
from targeter.targets import load_targets
from targeter.v2.adapters.side import HyperliquidAdapter, PredictfunAdapter
from targeter.v2.models import ALL_VENUES, CatalogSnapshot
from targeter.v2.publication import audit_current_publication, publish_run
from targeter.v2.registry import load_strategy
from targeter.v2.run import run_shadow
from targeter.v2.run_archive import archive_run, read_run_report
from targeter.v2.selection import select_targets
from tests.test_targeter_v2 import NOW, ROOT, START, snapshot
from tests.test_targeter_v2_delivery import _Adapter, _TerminalAdapter
from universe.derive.market_projection import project_market_universe
from universe.derive.projection import project_bundle_retirements, project_selected_bundles

DUMMY = "dummy-credential-not-for-output"


class SideSelection(unittest.TestCase):
    def setUp(self):
        self.strategy = load_strategy(ROOT / "configs/targeter_v2_side_venues.json")
        self.anchors = [snapshot("kalshi", "k", "km"), snapshot("polymarket", "p", "pm"),
                        CatalogSnapshot("limitless", (), ())]
        self.sides = []
        for venue in ("hyperliquid", "predictfun"):
            catalog = snapshot(venue, "s", "sm", volume_total_usd=None)
            self.sides.append(replace(catalog,
                events=(replace(catalog.events[0], activation_at=START + timedelta(minutes=9)),),
                markets=(replace(catalog.markets[0], subscription_ids=("a", "b")),)))

    def test_fixed_activation_identity_score_and_anchor_targets(self):
        strategy = replace(self.strategy, maximum_markets=2)
        base = select_targets(self.anchors, strategy=strategy, now=NOW)
        result = select_targets(self.anchors + self.sides, strategy=strategy, now=NOW)
        for venue in ("kalshi", "polymarket"):
            self.assertEqual(base.targets[venue], result.targets[venue])
        self.assertEqual(result.selected[0].bundle.bundle_id, base.selected[0].bundle.bundle_id)
        self.assertEqual(result.selected[0].bundle.activation_at, START)
        self.assertEqual(result.selected[0].score_components, base.selected[0].score_components)
        self.assertEqual(result.selected[0].bundle.venues, ("kalshi", "polymarket"))
        self.assertEqual(result.selected[0].moneyline_volume_usd_coverage["predictfun"]["unknown_markets"], 1)
        self.assertFalse(select_targets(self.anchors[:1] + self.sides, strategy=strategy, now=NOW).selected)

    def test_side_budget_is_atomic_and_local(self):
        strategy = replace(self.strategy, target_budgets={**self.strategy.target_budgets, "hyperliquid": 1})
        result = select_targets(self.anchors + self.sides, strategy=strategy, now=NOW)
        self.assertFalse(result.targets["hyperliquid"])
        self.assertEqual(result.budget_used["predictfun"], 2)
        self.assertEqual(result.targets["kalshi"], select_targets(self.anchors, strategy=strategy, now=NOW).targets["kalshi"])
        self.assertIn("side_target_budget_exceeded", result.allocation_rejections.values())

    def test_side_probes_do_not_prevent_retirement(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = LocalObjectStore(root / "store", store_id="fixture", durability=INDEPENDENT)
            args = dict(strategy=self.strategy, output_root=root / "runs", live_root=root / "live")
            empty = [CatalogSnapshot(v, (), ()) for v in ALL_VENUES]
            paused = [replace(c, markets=(replace(c.markets[0], accepting_orders=False),)) for c in self.sides]
            missing = [replace(c, markets=()) for c in self.sides]
            changed = [replace(c, markets=(replace(c.markets[0], subscription_ids=("new",)),)) for c in self.sides]
            for step, catalogs in enumerate((self.anchors + self.sides, self.anchors + paused,
                                             self.anchors + missing, self.anchors + empty[-2:],
                                             self.anchors + changed, self.anchors + self.sides, empty, empty)):
                now = NOW + timedelta(minutes=step * 2)
                adapter = _TerminalAdapter if step == 7 else _Adapter
                run = run_shadow(**args, now=now, cache_root=root / "cache", client=object(),
                                 adapters=[adapter(c) for c in catalogs])
                receipt = archive_run(run.directory, store, now=now)
                publish_run(run.directory, receipt, store, live_root=args["live_root"], strategy=self.strategy, now=now)
                audit_current_publication(**args, store=store)
                report = read_run_report(run.directory)
                projected = project_selected_bundles(report)
                markets = project_market_universe(report,
                    catalog_events=[e.as_record() for c in catalogs for e in c.events],
                    catalog_markets=[m.as_record() for c in catalogs for m in c.markets])
                if step in (2, 3):
                    self.assertEqual({m["venue"] for m in markets["selected_markets"]}, {"kalshi", "polymarket"})
                self.assertEqual(len(projected), int(step != 7))
                if 1 <= step <= 5:
                    self.assertEqual(list(run.selection.continuity_dispositions.values()), ["held_current_candidate"])
                if step == 6:
                    self.assertEqual(projected[0]["continuity_disposition"], "retained")
                if step == 7:
                    self.assertEqual(len(project_bundle_retirements(report)), 1)
                pointer = root / "live/targeter-v2/current.json"
                for venue in ("predictfun", "hyperliquid"):
                    published = load_targets(pointer, venue=venue)
                    self.assertEqual(published.asset_ids(), () if step == 7 else ("a", "b"), (step, venue))
                    if step != 7:
                        self.assertEqual(published.targets[0].resolution["continuity_origin_run_id"], projected[0]["origin_run_id"])
                        self.assertEqual([t["subscription_ids"] for t in projected[0]["targets"] if t["venue"] == venue], [["a", "b"]])

    def test_outcome_post_and_deployer(self):
        outcome = {"name": "template:sportsContestWinner", "venue": "out", "outcome": 27,
                   "description": "participantA:East|participantB:West|competition:NFL|scheduledStart:20260803-1250",
                   "sideSpecs": [{"name": "template:{shortNameA}"}, {"name": "template:{shortNameB}"}]}
        with tempfile.TemporaryDirectory() as directory:
            def transport(request, timeout):
                self.assertEqual(request.get_method(), "POST")
                self.assertEqual(json.loads(request.data), {"type": "outcomeMeta"})
                return 200, {}, json.dumps({"outcomes": [outcome, dict(outcome, venue="port", outcome=28)], "questions": []}).encode()
            client = DurableJsonClient(Path(directory), transport=transport)
            catalog = HyperliquidAdapter(self.strategy).discover(client, now=NOW)
            self.assertEqual([m.subscription_ids for m in catalog.markets], [("#270", "#271")])
            self.assertEqual(catalog.events[0].activation_at, START)

    def test_soccer_excludes_fallback_and_captures_both_sides(self):
        client = Mock()
        question = {"name": "template:sportsContestResult", "question": 9,
                    "namedOutcomes": [1, 2, 3], "fallbackOutcome": 4,
                    "description": "participantA:East|participantB:West|competition:English Premier League|scheduledStart:20260803-1250"}
        client.get_json.return_value = {"questions": [question], "outcomes": [
            {"name": "template:sportsContestDraw2" if n == 2 else "template:sportsContestParticipant2",
             "venue": "out", "outcome": n, "description": f"participant:{name}",
             "sideSpecs": [{"name": "Yes"}, {"name": "No"}]}
            for n, name in enumerate(("East", "Draw", "West", "Other"), 1)]}
        catalog = HyperliquidAdapter(self.strategy).discover(client, now=NOW)
        self.assertEqual([m.subscription_ids for m in catalog.markets],
                         [("#10", "#11"), ("#20", "#21"), ("#30", "#31")])

    @patch.dict(os.environ, PREDICT_FUN_KEY=DUMMY)
    def test_predictfun_priced_side_and_missing_teams(self):
        client = Mock()
        market = {"id": 42, "marketType": "SPORTS_MONEYLINE", "tradingStatus": "OPEN",
                  "polymarketConditionIds": ["ref"], "outcomes": [
                      {"indexSet": 2, "name": "E"}, {"indexSet": 1, "name": "W"}]}
        client.get_json.return_value = {"data": [{"id": 1, "teams": None},
            {"id": 2, "startsAt": START.isoformat(), "markets": [market], "teams": [
                {"name": name, "league": "nfl", "abbreviation": name[0]} for name in ("East", "West")]}]}
        catalog = PredictfunAdapter(self.strategy).discover(client, now=NOW)
        self.assertEqual(catalog.diagnostics, ("teams_unresolved:1",))
        self.assertEqual(catalog.markets[0].subscription_ids, ("42",))
        self.assertEqual(catalog.markets[0].raw, market)
        self.assertEqual(catalog.markets[0].parameters["side"], "away")

    @patch.dict(os.environ, PREDICT_FUN_KEY=DUMMY)
    def test_authenticated_pagination_and_failure_are_secret_free(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            def transport(request, timeout):
                self.assertEqual(request.get_header("X-api-key"), DUMMY)
                self.assertNotIn(DUMMY, request.full_url)
                if "after=next" in request.full_url:
                    raise RuntimeError(DUMMY)
                return 200, {"echo": DUMMY}, b'{"data":[],"cursor":"next"}'
            client = DurableJsonClient(root / "cache", transport=transport)
            adapter = PredictfunAdapter(self.strategy)
            run = run_shadow(strategy=self.strategy, now=NOW, output_root=root / "runs", cache_root=root / "cache",
                             adapters=[_Adapter(c) for c in self.anchors + self.sides[:1]] + [adapter],
                             client=client, artifact_format="ndjson")
            self.assertFalse(read_run_report(run.directory)["input_complete"])
            self.assertNotIn(DUMMY, repr((client, adapter, run)))
            for path in root.rglob("*"):
                if path.is_file():
                    self.assertNotIn(DUMMY.encode(), path.read_bytes())


class SideCapture(unittest.IsolatedAsyncioTestCase):
    @patch.dict(os.environ, PREDICT_FUN_KEY=DUMMY)
    async def test_handshake_error_does_not_disclose_key(self):
        from splices.predictfun.splice import PredictfunSplice
        with patch.object(PredictfunSplice, "connect_websocket", side_effect=ValueError(DUMMY)), \
                self.assertNoLogs("predictfun", level="DEBUG"), self.assertRaises(ConnectionError) as caught:
            async with PredictfunSplice.open_connection(PredictfunSplice):
                self.fail("unexpected connection")
        self.assertNotIn(DUMMY, repr(caught.exception))

    async def test_trade_history_resets_only_on_resubscribe(self):
        from unittest.mock import AsyncMock
        with tempfile.TemporaryDirectory() as directory:
            splice = build_splice("hyperliquid", Spool(Path(directory), "hyperliquid"), None)
            targets = Mock()
            targets.asset_ids.return_value = ("#270", "#271")
            for _ in range(2):
                await splice.send_subscription(AsyncMock(), targets)
                for coin in targets.asset_ids():
                    frame = json.dumps({"channel": "trades", "data": [{"coin": coin}]})
                    self.assertEqual(splice.stream_for(frame), "public_book")
                    self.assertEqual(splice.stream_for(frame), "public_trade")

    async def test_hyperliquid(self):
        await self.capture("hyperliquid", "#270", [
            '{"channel":"l2Book","data":{"coin":"#270","time":1000,"levels":[[{"px":"0.4","sz":"2","n":1}],[]]}}',
            '{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"trades","coin":"#270"}}}',
            '{"channel":"trades","data":[]}',
            '{"channel":"trades","data":[{"coin":"#270","time":1200,"px":"0.4","sz":"3","side":"B"}]}',
            '{"channel":"pong"}'])

    @patch.dict(os.environ, PREDICT_FUN_KEY=DUMMY)
    async def test_predictfun(self):
        await self.capture("predictfun", "42", [
            '{"type":"M","topic":"predictOrderbook/42","data":{"marketId":42,"asks":[],"bids":[[0.41,2408.9999999999995]]}}',
            '{"type":"M", "topic":"heartbeat","data":123}'])

    async def capture(self, venue, asset, frames):
        from splices.common.arrival import StampedWebSocket
        from tests.test_arrival import NumberedSocket

        def stamped_socket(family, kind, protocol):
            sock = NumberedSocket(family, kind, protocol)
            sock.setblocking(False)
            return sock

        def open_socket(url, *, stamped, **options):
            self.assertTrue(stamped)
            return StampedWebSocket(url, options)

        received = []
        async def server(socket):
            if venue == "predictfun":
                self.assertEqual(socket.request.headers["x-api-key"], DUMMY)
                self.assertNotIn(DUMMY, socket.request.path)
            for _ in range(4 if venue == "hyperliquid" else 2):
                received.append(json.loads(await socket.recv()))
            for frame in frames:
                await socket.send(frame)
            received.append(json.loads(await socket.recv()))

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            targets = root / "targets.json"
            targets.write_text(json.dumps({"targets": [{"asset_id": asset}]}))
            def clock():
                return 1_800_000_000_000
            spool = Spool(root / "spool", venue, clock=clock)
            splice = build_splice(venue, spool, targets, clock=CaptureClock(venue, wall_ns=clock),
                                  heartbeat_seconds=0.01, loop_wake_seconds=0.01)
            async with serve(server, "localhost", 0) as listener:
                host, port, *_ = listener.sockets[0].getsockname()
                splice.url = f"ws://[{host}]:{port}" if ":" in host else f"ws://{host}:{port}"
                with patch("splices.common.base.open_websocket", open_socket), \
                        patch("splices.common.arrival.stamping_socket", stamped_socket):
                    await asyncio.wait_for(splice.run(max_connections=1), 5)
            if venue == "hyperliquid":
                self.assertEqual(received[-1], {"method": "ping"})
                self.assertEqual(received[1]["subscription"], {"type": "l2", "c": asset})
            else:
                self.assertEqual(received[-1], {"method": "heartbeat", "data": 123})
                self.assertEqual([r["params"] for r in received[:-1]], [["predictOrderbook/42"], ["predictTradingStatus/42"]])
            tape = next(root.rglob("*.ndjson")).read_text()
            self.assertNotIn(DUMMY, tape + repr(splice))
            rows = [json.loads(line) for line in tape.splitlines()]
            deliveries = [r for r in rows if r["kind"] == "venue_frame"]
            self.assertEqual([r["raw_payload"] for r in deliveries], frames)
            if venue == "hyperliquid":
                self.assertEqual([r["stream"] for r in deliveries if json.loads(r["raw_payload"])["channel"] == "trades"],
                                 ["public_book", "public_trade"])
            for delivery in deliveries:
                self.assertEqual(delivery["envelope_version"], 3)
                self.assertGreater(delivery["kernel_ns"], 0)
            self.assertTrue(list(root.rglob("*.seal.json")))
            for binary, args in [("indexer-finalize", [root / "spool", root / "canonical", "--expect-lane", venue]),
                                 ("indexer-canonical-audit", [root / "canonical"])]:
                output = subprocess.check_output(["cargo", "run", "--quiet", "--manifest-path", ROOT / "ingester/Cargo.toml",
                                                  "--bin", binary, "--", *args])
                if binary == "indexer-finalize":
                    self.assertTrue(json.loads(output)["finalized"][0]["certified"])
            self.assertEqual(json.loads(output)["evidence_records_verified"], len(rows))
            request = {"version": 1, "canonical_root": str(root / "canonical"),
                       "output_root": str(root / "derived"), "start_ns": clock(), "end_ns": clock() + 1}
            response = subprocess.check_output([
                "cargo", "run", "--quiet", "--manifest-path", ROOT / "engine/Cargo.toml",
                "-p", "replay-normalizers", "--example", "materialize_range"], input=json.dumps(request).encode())
            descriptor = normalizer_descriptor(json.loads(response)["normalizer"])
            manifest_path = next((root / "derived").rglob("manifest.json"))
            manifest = json.loads(manifest_path.read_text())
            for name in ("bundle_sha256", "config_sha256"):
                self.assertEqual(manifest["normalizer_" + name], descriptor[name])
            events = manifest["events"]
            with (manifest_path.parent / events["file"]).open("rb") as source:
                children = [json.loads(line)["event"] for line in decode_lines(
                    source, expected_logical=LogicalIdentity(**events["logical"]),
                    expected_stored=StoredIdentity(**events["stored"]), max_line_bytes=65536)]
            expected = ["book", "trade"] if venue == "hyperliquid" else ["book"]
            self.assertEqual([e["kind"] for e in children if e["kind"] != "control"], expected)
            book = next(e["value"]["value"] for e in children if e["kind"] == "book")
            self.assertEqual(book["instrument"], f"{venue}:{asset}")
            self.assertEqual(book["bids"][0]["quantity"]["atoms"],
                             2_000_000 if venue == "hyperliquid" else 2_409_000_000)
