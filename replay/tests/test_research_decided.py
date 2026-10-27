"""Final extreme runs and episode timing, on hand-authored committed profiles."""

import json
import tempfile
import unittest
from pathlib import Path

from replay.research.aggregate import config, extract, facts, pipeline
from replay.research.config import load
from replay.tests.research_fixtures import ATTEMPT, BOOKS, S, T0, corpus_result, profile_output, q, top, trade
from scripts import research_aggregate_check as checker, research_decided_spotcheck as spotcheck

DECIDED = {"high": "0.97", "low": "0.03", "deciding_window_ms": 600000}
ROOT = Path(__file__).resolve().parents[2]


class DecidedTest(unittest.TestCase):
    def profile(self, rows):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name).resolve()
        profile_output(path, rows)
        return path

    def test_final_runs_threshold_equalities_one_side_and_skipped_rows(self):
        profile = self.profile([
            top(1, 0, q(9700), None),
            top(2, 0, q(9600), None),  # leave the extreme run
            top(3, 0, None, q(300)),  # low equality, re-enter
            top(4, 0, q(5000), q(5000), validity="unusable:stale"),
            top(5, 0, None, None),
            trade(6, 0, 5000, 1),
            top(7, 0, q(200), q(400)),  # exact mean .03, same run
            top(8, 1, q(9699), q(9701)),  # exact mean .97
            top(9, 2, None, q(9800)),
            top(10, 2, q(9699), None),  # last considered row is not extreme
        ])
        self.assertEqual(extract.book_decided(profile, BOOKS, DECIDED),
                         {0: (True, 3), 1: (True, 8), 2: (True, None)})

    def test_each_book_scale_and_a_run_starting_at_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp).resolve()
            books = [{**BOOKS[0], "price_scale": "2"}, {**BOOKS[1], "price_scale": "3"}, BOOKS[2]]
            profile_output(path, [top(0, 0, q(97), None), top(1, 0, q(98), None),
                                  top(2, 1, q(29), q(31))], books=books)
            self.assertEqual(extract.book_decided(path, books, DECIDED),
                             {0: (True, 0), 1: (True, 2), 2: (False, None)})

    def test_market_minimum_no_quotes_and_every_series_state(self):
        profile = self.profile([top(2, 0, q(9800), None), top(9, 1, None, q(100)),
                                top(4, 2, q(9900), None)])
        state = extract.book_decided(profile, BOOKS, DECIDED)
        markets = [{"market_id": BOOKS[0]["market_id"], "market_type": "series_moneyline"},
                   {"market_id": BOOKS[1]["market_id"], "market_type": "map_winner"}]
        extract.market_decided(markets, BOOKS, state)
        self.assertEqual([(m["decided_ns"], m["decided_state"]) for m in markets], [(2, "decided"), (4, "decided")])
        self.assertEqual(extract.series_decided(markets), (2, "decided"))
        extract.market_decided(markets, BOOKS, {0: (True, None), 1: (False, None), 2: (False, None)})
        self.assertEqual([m["decided_state"] for m in markets], ["undecided", "no_quotes"])
        self.assertEqual(extract.series_decided(markets), (None, "undecided"))
        self.assertEqual(extract.series_decided(markets[1:]), (None, "no_series_market"))
        self.assertEqual(extract.series_decided([], available=False), (None, "profile_unavailable"))
        extract.market_decided(markets, BOOKS, {}, available=False)
        self.assertEqual([m["decided_state"] for m in markets], ["profile_unavailable"] * 2)

    def test_phase_precedence_and_boundaries(self):
        # start, scheduled, series, leg, available, expected
        cases = [(1000, 2000, 1000, 900, True, "post_match"),
                 (1000, 2000, 3000, 1000, True, "after_leg_decided"),
                 (1000, 2000, 3000, 1600, True, "leg_deciding"),
                 (1000, 2000, 3000, 1601, True, "pre_match"),
                 (2000, 2000, None, None, True, "in_play"),
                 (2000, None, None, None, True, "in_play"),
                 (1000, 2000, 900, 800, False, "undetermined")]
        for start, scheduled, series, leg, available, expected in cases:
            with self.subTest(expected=expected, scheduled=scheduled):
                self.assertEqual(extract.episode_phase(start*S, scheduled*S if scheduled else None,
                                                      series*S if series else None, leg*S if leg else None,
                                                      DECIDED, available=available), expected)

    def test_schema_roundtrip(self):
        values = {"events": {"series_decided_ns": 1234567890123456789, "series_decided_state": "decided"},
                  "markets": {"decided_ns": 1234567890123456789, "decided_state": "decided"},
                  "episodes": {"phase": "post_match", "leg_decided_ns": None,
                               "seconds_to_series_decided_exact": "-0.000000001"}}
        for name, extra in values.items():
            row = dict.fromkeys(facts.SCHEMAS[name].names)
            row.update(extra)
            self.assertEqual(facts.read(facts.parquet_bytes(facts.table([row], name)), name).to_pylist(), [row])

    def test_committed_fixture_extraction_checker_and_independent_spotcheck_agree(self):
        def decided_profile(staging):
            profile_output(staging / "run" / ATTEMPT / "profile" / "output", [
                top(T0, 0, q(5000), q(5100)),
                top(T0 + 40*S, 0, q(9700), None),
                top(T0 + 90*S, 1, q(300), None),
                top(T0 + 80*S, 2, None, q(200)),
            ])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            key = root / "results" / ("a" * 16)
            key.mkdir(parents=True)
            bundle = "bundle_" + "a" * 24
            corpus_result(key, bundle, before_commit=decided_profile)
            research = load(ROOT / "configs/research.json")
            agg = config.load(ROOT / "configs/research_aggregates.json", research)
            version, failures, _ = pipeline.aggregate([key], root / "out", research, agg,
                                                       results_root=key.parent, log=lambda _: None)
            self.assertEqual(failures, [])
            vd = root / "out" / version
            event = facts.read(vd / "facts/events.parquet", "events").to_pylist()[0]
            self.assertEqual((event["series_decided_ns"], event["series_decided_state"]), (T0 + 40*S, "decided"))
            episodes = facts.read(vd / "facts/episodes.parquet", "episodes").to_pylist()
            self.assertEqual({e["phase"] for e in episodes if e["kind"] == "net"}, {"post_match"})
            first = next(e for e in episodes if e["start_ns"] == T0 + 40*S)
            self.assertEqual((first["leg_decided_ns"], first["seconds_to_series_decided_exact"]), (T0 + 40*S, "0"))
            self.assertEqual(checker.main([str(vd)]), 0)
            self.assertEqual(spotcheck.main([str(vd), str(key), "--sample", "1", "--seed", "7", "--bundle", bundle]), 0)

    def test_decided_config_is_closed_and_validated(self):
        research = load(ROOT / "configs/research.json")
        base = json.loads((ROOT / "configs/research_aggregates.json").read_bytes())
        for decided in ({**DECIDED, "high": 0.97}, {**DECIDED, "low": "NaN"},
                        {**DECIDED, "low": "0.98"}, {**DECIDED, "high": "1.1"},
                        {**DECIDED, "deciding_window_ms": -1}, {**DECIDED, "extra": True}):
            with self.subTest(decided=decided), self.assertRaises(ValueError):
                config.validate({**base, "decided": decided}, research)


if __name__ == "__main__":
    unittest.main()
