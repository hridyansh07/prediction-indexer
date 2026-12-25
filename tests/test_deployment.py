"""Deployment-shape regressions that do not require a Docker daemon."""

from __future__ import annotations

import re
import subprocess
import unittest
from pathlib import Path
from unittest import mock

from universe import commands
from universe.ingest.sync import SyncResult

ROOT = Path(__file__).resolve().parents[1]


class ComposeArchiveCredentialTests(unittest.TestCase):
    def setUp(self) -> None:
        self.compose = (ROOT / "compose.yaml").read_text(encoding="utf-8")

    def service(self, name: str) -> str:
        marker = f"\n  {name}:\n"
        start = self.compose.index(marker) + len(marker)
        next_service = re.search(r"\n  [a-z][a-z0-9-]*:\n", self.compose[start:])
        end = start + next_service.start() if next_service else len(self.compose)
        return self.compose[start:end]

    def test_every_cloud_archive_service_receives_the_shared_environment(self) -> None:
        self.assertIn(
            "x-cloud-archive-environment: &cloud-archive-environment", self.compose
        )
        for variable in (
            "ARCHIVE_BACKEND",
            "ARCHIVE_ROOT",
            "ARCHIVE_STORE_ID",
            "ARCHIVE_DURABILITY",
            "ARCHIVE_GCS_BUCKET",
        ):
            self.assertIn(variable, self.compose)
        self.assertNotIn("ARCHIVE_S3_", self.compose)
        self.assertNotIn("AWS_", self.compose)
        for service in (
            "archiver",
            "archiver-once",
            "reaper",
            "reaper-once",
            "canonical-reaper",
            "canonical-reaper-once",
        ):
            with self.subTest(service=service):
                self.assertIn(
                    "environment: *cloud-archive-environment", self.service(service)
                )
                self.assertNotIn("--gcs-bucket", self.service(service))
                self.assertNotIn("--archive-backend", self.service(service))

    def test_archiver_sweeps_the_canonical_root_as_well_as_the_raw_spool(self) -> None:
        for service in ("archiver", "archiver-once"):
            with self.subTest(service=service):
                configured = self.service(service)
                self.assertIn("--canonical-root", configured)
                self.assertIn("/var/lib/prediction-indexer/canonical", configured)

    def test_canonical_reaper_is_audit_first_with_an_eighteen_hour_floor(self) -> None:
        for service in ("canonical-reaper", "canonical-reaper-once"):
            with self.subTest(service=service):
                configured = self.service(service)
                self.assertIn("archive.reaper.canonical_cli", configured)
                self.assertIn("${CANONICAL_REAPER_MODE:-audit}", configured)
                self.assertIn("${CANONICAL_REAPER_RETENTION_HOURS:-18}", configured)
                self.assertIn("--canonical-root", configured)

    def test_every_websocket_splice_can_have_packet_timestamps_turned_off(self) -> None:
        for name in ("polymarket", "kalshi", "polymarket-sports", "polymarket-rtds", "hyperliquid", "predictfun"):
            self.assertIn(
                '- --packet-timestamps\n      - "${PACKET_TIMESTAMPS:-auto}"\n',
                self.service(f"splice-{name}"),
            )

    def test_txline_has_its_own_tape_that_nothing_archives(self) -> None:
        recorder = self.service("splice-txline")
        finalizer = self.service("finalizer-txline")
        for service in (recorder, finalizer):
            self.assertIn("- txline\n", service)
            self.assertIn("/var/lib/prediction-indexer/txline/spool", service)
            self.assertIn("${SEGMENT_SECONDS:-1800}", service)
            self.assertNotIn("*archive-volume", service)
        for lane in ("txline_scores", "txline_odds"):
            self.assertIn(f"--expect-lane\n      - {lane}\n", finalizer)
        # The recorder's spool, the finalizer's spool and canonical root; one key.
        self.assertEqual(self.compose.count("prediction-indexer/txline/"), 3)
        self.assertEqual(self.compose.count("TX_LINE_API_KEY"), 2)
        self.assertEqual(recorder.count("TX_LINE_API_KEY"), 2)

    def test_ingest_store_reaper_is_one_shot_audit_first_and_uses_the_rust_image(
        self,
    ) -> None:
        service = self.service("ingest-store-reaper")
        self.assertIn("<<: *ingester-service", service)
        self.assertIn('restart: "no"', service)
        self.assertIn("indexer-store-reap", service)
        self.assertIn("${INGEST_STORE_REAPER_MODE:-audit}", service)
        self.assertNotIn("--interval-seconds", service)


class TargeterV2DeploymentTests(unittest.TestCase):
    def setUp(self) -> None:
        self.override_path = ROOT / "compose.targeter-v2.yaml"

    def test_base_targeter_is_the_v2_one_shot(self) -> None:
        compose = (ROOT / "compose.yaml").read_text(encoding="utf-8")
        start = compose.index("\n  targeter:\n")
        end = compose.index("\n  splice-polymarket:\n")
        service = compose[start:end]
        self.assertIn("targeter/run_v2.py", service)
        self.assertIn("--mode", service)
        self.assertIn("publish", service)
        self.assertIn('restart: "no"', service)
        self.assertIn("environment: *cloud-archive-environment", service)
        self.assertNotIn("targeter/run.py", compose)
        self.assertNotIn("capture_manifest", compose)
        self.assertNotIn("--interval-seconds", service)
        self.assertNotIn("--tick-seconds", service)

    def test_base_splices_resolve_the_v2_generation_pointer(self) -> None:
        compose = (ROOT / "compose.yaml").read_text(encoding="utf-8")
        self.assertNotIn("targets_polymarket.json", compose)
        self.assertNotIn("targets_limitless.json", compose)
        self.assertNotIn("targets_kalshi.json", compose)
        self.assertEqual(compose.count("/live/targeter-v2/current.json"), 10)

    def test_limitless_is_neither_run_nor_waited_for(self) -> None:
        # A lane that is expected but never runs makes every window incomplete.
        compose = (ROOT / "compose.yaml").read_text(encoding="utf-8")
        self.assertNotIn("limitless", compose)
        for service in ("finalizer", "finalizer-once"):
            start = compose.index(f"\n  {service}:\n")
            block = compose[start:compose.index("\n    volumes:", start)]
            self.assertEqual(
                re.findall(r"--expect-lane\n\s+- (\w+)", block),
                ["polymarket", "polymarket_snapshots", "kalshi"],
            )

    def test_override_holds_only_the_ops_services(self) -> None:
        document = self.override_path.read_text(encoding="utf-8")
        for service in ("targeter", "splice-polymarket", "splice-kalshi", "splice-limitless"):
            self.assertNotIn(f"\n  {service}:\n", document)
        self.assertNotIn("--interval-seconds", document)
        for service in (
            "targeter-v2-run-archiver",
            "targeter-v2-run-reaper",
            "targeter-v2-integrity",
        ):
            self.assertIn(f"\n  {service}:\n", document)

    def test_archive_provider_configuration_is_environment_only(self) -> None:
        document = self.override_path.read_text(encoding="utf-8")
        self.assertIn("environment: &targeter-v2-archive-environment", document)
        self.assertIn('ARCHIVE_BACKEND: "${ARCHIVE_BACKEND:-local}"', document)
        self.assertNotIn("TARGETER_ARCHIVE_BACKEND", document)
        for variable in (
            "ARCHIVE_BACKEND",
            "ARCHIVE_ROOT",
            "ARCHIVE_DURABILITY",
            "ARCHIVE_GCS_BUCKET",
        ):
            self.assertIn(variable, document)
        self.assertNotIn("ARCHIVE_S3_", document)
        self.assertNotIn("AWS_", document)
        for option in (
            "--archive-backend",
            "--archive-root",
            "--archive-durability",
            "--gcs-bucket",
        ):
            self.assertNotIn(option, document)

    def test_documentation_supplies_a_periodic_one_shot_command_and_audit_gate(
        self,
    ) -> None:
        deployment = (ROOT / "targeter" / "v2" / "DELIVERY.md").read_text(
            encoding="utf-8"
        )
        self.assertIn("docker compose", deployment)
        self.assertIn("run --rm targeter", deployment)
        self.assertIn("cron", deployment.casefold())
        self.assertIn("targeter-v2-integrity", deployment)


class EventUniverseDeploymentTests(unittest.TestCase):
    def test_server_has_a_dedicated_default_image_and_no_capture_mount(self) -> None:
        compose = (ROOT / "compose.universe.yaml").read_text(encoding="utf-8")
        dockerfile = (ROOT / "docker" / "universe.Dockerfile").read_text(
            encoding="utf-8"
        )
        shared = (ROOT / "docker" / "python.Dockerfile").read_text(encoding="utf-8")
        self.assertIn("docker/universe.Dockerfile", compose)
        self.assertIn("configs/event_universe.json", compose)
        self.assertIn("EVENT_UNIVERSE_DATA_ROOT", compose)
        self.assertNotIn("CAPTURE_DATA_ROOT", compose)
        self.assertIn('CMD ["python", "-u", "-m", "universe", "serve"]', dockerfile)
        for command in ("sync", "backfill", "backup"):
            self.assertIn(f'command: ["python", "-u", "-m", "universe", "{command}"]', compose)
        self.assertIn('"eth-account>=0.13,<0.14"', dockerfile)
        config = (ROOT / "configs" / "event_universe.json").read_text(
            encoding="utf-8"
        )
        self.assertNotIn("replay", config)
        self.assertNotIn("replay_runner.json", dockerfile)
        pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
        self.assertIn('"eth-account>=0.13,<0.14"', pyproject)
        self.assertNotIn("COPY universe/", shared)
        server = compose.split("  event-universe:", 1)[1].split(
            "  event-universe-sync:", 1
        )[0]
        self.assertNotIn("AWS_ACCESS_KEY_ID", server)
        self.assertNotIn("ARCHIVE_S3_BUCKET", server)
        runtime = compose.split("x-universe-runtime:", 1)[1].split("\nservices:", 1)[0]
        self.assertNotIn("environment:", runtime)
        self.assertEqual(compose.count("    environment: *universe-job-environment"), 4)
        game = compose.split("  event-universe-game-state:", 1)[1].split("  caddy:", 1)[0]
        self.assertIn("GAMESTATE_DATA_ROOT", game)
        self.assertIn("gamestate.run_scheduled", game)
        self.assertNotIn("*universe-volume", game)

    def test_jobs_are_direct_configured_scripts_without_an_argument_parser(
        self,
    ) -> None:
        universe = ROOT / "universe"
        self.assertFalse((universe / "cli.py").exists())
        self.assertEqual(sorted(universe.glob("run_*.py")), [])
        # One command name selects a configured job; there are no options.
        for name in ("commands.py", "__main__.py"):
            self.assertNotIn("argparse", (universe / name).read_text(encoding="utf-8"))
        source = (universe / "commands.py").read_text(encoding="utf-8")
        self.assertEqual(source.count("config = load_config()"), 4)
        from universe.__main__ import COMMANDS, main
        self.assertEqual(sorted(COMMANDS), ["backfill", "backup", "serve", "sync"])
        with mock.patch("sys.stderr"):
            self.assertEqual(main([]), 2)
            self.assertEqual(main(["sync", "--extra"]), 2)
        config = (ROOT / "configs" / "event_universe.json").read_text(encoding="utf-8")
        self.assertIn('"event_universe_config_version": 5', config)
        self.assertIn('"generated_start": null', config)
        self.assertIn('"generated_end": null', config)
        self.assertFalse((ROOT / "archive" / "run_receipt_mirror.py").exists())
        self.assertFalse((ROOT / "configs" / "archive_receipt_mirror.json").exists())

    def test_backfill_job_fails_while_retry_ledger_is_pending(self) -> None:
        config = mock.Mock()
        config.backfill.generated_start = object()
        config.backfill.generated_end = object()
        result = SyncResult(completed=True, pending_failures=1)

        with (
            mock.patch.object(commands, "load_config", return_value=config),
            mock.patch.object(commands, "UniverseStore") as store,
            mock.patch.object(
                commands, "backfill_targeter_history", return_value=result
            ),
            mock.patch("builtins.print"),
        ):
            self.assertEqual(commands.backfill(), 1)
        store.return_value.initialize.assert_called_once_with()

    def test_schema_is_market_universe_without_raw_evidence_tables(self) -> None:
        schema_directory = ROOT / "universe" / "schema"
        sql_files = list(schema_directory.glob("*.sql"))
        self.assertEqual(
            sorted(path.name for path in sql_files),
            ["schema.sql"],
        )
        schema = (schema_directory / "schema.sql").read_text(
            encoding="utf-8"
        )
        self.assertIn("CREATE TABLE selection_occurrences", schema)
        self.assertIn("CREATE TABLE bundle_contexts", schema)
        self.assertIn("CREATE TABLE bundle_retirements", schema)
        self.assertIn("CREATE TABLE umbrella_events", schema)
        self.assertIn("observed_activation_at", schema)
        self.assertIn("CREATE TABLE universe_sync_failures", schema)
        self.assertIn("CREATE TABLE canonical_markets", schema)
        self.assertIn("CREATE TABLE claim_classes", schema)
        self.assertIn("CREATE TABLE claim_relations", schema)
        self.assertIn("CREATE TABLE market_claims", schema)
        self.assertNotIn("CREATE TABLE relation_observations", schema)
        self.assertNotIn("CREATE TABLE cadence_runs", schema)
        for stale in ("segment_receipts", "control_records", "connection_epochs"):
            self.assertNotIn(stale, schema)

    def test_universe_runbook_has_safe_bounded_rebuild_order(self) -> None:
        deployment = (ROOT / "docs" / "DEPLOYMENT.md").read_text(encoding="utf-8")
        section = deployment.split("### Safe full rebuild ordering", 1)[1]
        self.assertLess(section.index("event-universe-backfill"), section.index("event-universe-sync"))
        for contract in (
            "backfill_batch",
            "range-specific SQLite checkpoint",
            "144 runs",
            "128 MiB/run",
            "There is no automatic pruning",
        ):
            self.assertIn(contract, section)


class UniverseEdgeDeploymentTests(unittest.TestCase):
    def setUp(self) -> None:
        self.compose = (ROOT / "compose.universe.yaml").read_text(encoding="utf-8")
        self.runner = (ROOT / "docker" / "replay-runner.Dockerfile").read_text(
            encoding="utf-8"
        )
        self.caddy = (ROOT / "docker" / "Caddyfile").read_text(encoding="utf-8")

    def service(self, name: str) -> str:
        marker = f"\n  {name}:\n"
        start = self.compose.index(marker) + len(marker)
        following = re.search(r"\n  [a-z][a-z0-9-]*:\n", self.compose[start:])
        return self.compose[start : start + following.start()] if following else self.compose[start:]

    def test_replay_job_services_are_retired(self) -> None:
        for retired in (
            "replay-redis",
            "replay-runner",
            "replay-preflight",
            "replay-backup",
            "replay-audit",
        ):
            self.assertNotIn(f"\n  {retired}:\n", self.compose)
        self.assertNotIn("profiles: [replay]", self.compose)
        self.assertNotIn("replay-volume", self.compose)
        self.assertNotIn("CAPTURE_DATA_ROOT", self.compose)
        self.assertNotIn("/var/run/docker.sock", self.compose)

    def test_bench_image_has_release_tools_dependency_and_nonroot_runtime(self) -> None:
        self.assertIn("--release", self.runner)
        self.assertIn("--example materialize_range", self.runner)
        self.assertIn("replay-publish", self.runner)
        self.assertIn(".[replay-redis]", self.runner)
        self.assertIn("ARG REPLAY_IMAGE_REVISION", self.runner)
        self.assertIn("COPY replay/streams/attempt.lua replay/streams/attempt.lua", self.runner)
        self.assertNotIn("must be a full Git SHA", self.runner)
        self.assertIn("USER replay:replay", self.runner)
        self.assertIn("materialize_range --describe", self.runner)
        # The bench image has no job-runner entrypoint; the bench passes its own.
        self.assertNotIn("ENTRYPOINT", self.runner)

    def test_rust_flags_shell_succeeds_on_every_architecture(self) -> None:
        # A failed `[ … ] && echo` inside the assignment ended the arm64 build
        # before cargo started, with no output naming the cause.
        for name in ("replay-runner", "corpus-runner"):
            text = (ROOT / "docker" / f"{name}.Dockerfile").read_text(encoding="utf-8")
            (assignment,) = re.findall(r'^RUN (flags=.*?) \\$', text, re.MULTILINE)
            for arch, override, expected in (
                ("arm64", "", ""),
                ("amd64", "", "-C target-cpu=x86-64-v3"),
                ("amd64", "-C debuginfo=1", "-C debuginfo=1"),
            ):
                with self.subTest(image=name, arch=arch, override=override):
                    result = subprocess.run(
                        ["/bin/sh", "-c", f'{assignment} && printf %s "$flags"'],
                        env={"TARGETARCH": arch, "RUSTFLAGS": override},
                        capture_output=True, text=True, check=False,
                    )
                    self.assertEqual((result.returncode, result.stdout), (0, expected))
        self.assertNotIn("replay.ops", self.runner)

    def test_caddy_fronts_only_the_read_only_universe_api(self) -> None:
        self.assertIn("REPLAY_PUBLIC_HOST", self.caddy)
        self.assertIn("reverse_proxy", self.caddy)
        self.assertIn("request_body", self.caddy)
        self.assertNotIn("rate_limit", self.caddy)
        self.assertIn("Strict-Transport-Security", self.caddy)
        self.assertIn("X-Content-Type-Options", self.caddy)
        self.assertIn("Referrer-Policy", self.caddy)
        self.assertIn("max_size 64KiB", self.caddy)
        self.assertIn("max_header_size 32KiB", self.caddy)
        self.assertNotIn("/v1/auth", self.caddy)
        self.assertIn('Access-Control-Allow-Origin "*"', self.caddy)
        self.assertIn('Access-Control-Allow-Methods "GET"', self.caddy)
        self.assertNotIn("Authorization", self.caddy)
        self.assertNotIn("Access-Control-Allow-Credentials", self.caddy)
        # Preflights are answered by Caddy before any proxy handler.
        self.assertIn("@cors_preflight method OPTIONS", self.caddy)
        self.assertLess(
            self.caddy.index("handle @cors_preflight"), self.caddy.index("handle @api")
        )
        self.assertIn("sha256:4c6e91c6ed0e2fa03efd5b44747b625fec79bc9cd06ac5235a779726618e530d", self.compose)
        self.assertIn("profiles: [edge]", self.service("caddy"))

    def test_universe_compose_renders_with_example_environment(self) -> None:
        result = subprocess.run(
            [
                "docker",
                "compose",
                "--env-file",
                ".env.example",
                "-f",
                "compose.universe.yaml",
                "config",
                "--quiet",
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_universe_networks_keep_localhost_access_and_a_caddy_edge(self) -> None:
        universe = self.service("event-universe")
        caddy = self.service("caddy")
        self.assertIn("127.0.0.1", universe)
        self.assertIn("replay-private: {}", universe)
        self.assertIn("ipv4_address: 172.30.0.3", universe)
        self.assertNotIn("replay-private", caddy)
        self.assertIn("ipv4_address: 172.30.0.2", caddy)


if __name__ == "__main__":
    unittest.main()
