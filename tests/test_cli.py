from __future__ import annotations

from click.testing import CliRunner

from bigb_stock.cli import cli


def test_cli_help_and_all_m0_through_m8_subcommands() -> None:
    runner = CliRunner()
    res = runner.invoke(cli, ["--help"])
    assert res.exit_code == 0
    for cmd in (
        "ingest",
        "signal",
        "eval",
        "rank",
        "review",
        "batch",
        "monitor",
        "workbench",
        "db",
        "api",
        "plugin",
        "bot",
        "chart",
        "ths",
        "indicators",
    ):
        assert cmd in res.output

    subcommands = [
        (["ingest", "--help"], ("migrate-seed", "plan", "sync", "sync-st", "drip-sync", "quality-report", "shortline-daily")),
        (["ingest", "migrate-seed", "--help"], ("--source-dir", "--target-dir", "--overwrite")),
        (["ingest", "drip-sync", "--help"], ("--max-days", "--end-date", "--trigger-evening")),
        (["ingest", "quality-report", "--help"], ("--format", "--notify", "--write-status")),
        (["ingest", "shortline-daily", "--help"], ("--timeout", "--retries", "--strict")),
        (["signal", "--help"], ("run", "dual-v2", "vpa-monthly")),
        (["signal", "dual-v2", "--help"], ("--tier", "--top-k", "--exit-mode")),
        (["signal", "vpa-monthly", "--help"], ("--tier", "--mode", "--output")),
        (["rank", "--help"], ("run",)),
        (["review", "--help"], ("run",)),
        (["eval", "--help"], ("backfill", "report")),
        (["batch", "evening", "--help"], ("--skip-sync", "--no-shortline", "--no-notify")),
        (["monitor", "--help"], ("start", "export-holidays", "check-health")),
        (["monitor", "check-health", "--help"], ("--heartbeat", "--deadline", "--max-stale-sec")),
        (["workbench", "--help"], ("build", "start", "distill")),
        (["db", "--help"], ("migrate", "sync-dim")),
        (["db", "migrate", "--help"], ("--dsn",)),
        (["db", "sync-dim", "--help"], ("--dsn", "--listed-only")),
        (["api", "--help"], ("start",)),
        (["api", "start", "--help"], ("--host", "--port", "--migrate", "--no-migrate")),
        (["plugin", "--help"], ("list", "run")),
        (["plugin", "list", "--help"], ("--check-health",)),
        (["plugin", "run", "--help"], ("--dataset", "--date", "--strict")),
        (["bot", "--help"], ("ilink-poc", "start")),
        (["bot", "ilink-poc", "--help"], ("--timeout", "--poll-interval", "--wait-echo")),
        (["bot", "start", "--help"], ("--dsn", "--poll-timeout")),
        (["chart", "--help"], ("render",)),
        (["chart", "render", "--help"], ("--tf", "--preset", "--out")),
        (["ths", "--help"], ("poc", "sync")),
        (["ths", "poc", "--help"], ("--cookie", "--base-url")),
        (["ths", "sync", "--help"], ("--dsn", "--cookie", "--notify")),
        (["indicators", "--help"], ("eval-dsl",)),
        (["indicators", "eval-dsl", "--help"], ("--formula", "--formula-file", "--tf")),
        (["l2", "--help"], ("etl", "compact", "query", "profile", "whales", "build-duckdb-view")),
        (["l2", "etl", "--help"], ("--source-dir", "--store-dir", "--start-date", "--with-1m")),
        (["l2", "query", "--help"], ("--store-dir", "--start-date", "--min-parent")),
    ]
    for args, expected_tokens in subcommands:
        out = runner.invoke(cli, args)
        assert out.exit_code == 0, f"Failed on {args}: {out.output}"
        for tok in expected_tokens:
            assert tok in out.output, f"Missing {tok!r} in `bigb {' '.join(args)}`"
