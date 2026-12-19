"""CLI entry point for the Hacker News Ask HN collector."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys

from hn_collector.collector import HNCollector
from hn_collector.db import DatabaseConfigError
from hn_collector.storage import DatabaseUnavailableError, PostgresStorage


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Collect Ask HN stories from the official Hacker News API."
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="PostgreSQL connection URL (defaults to DATABASE_URL env var)",
    )
    parser.add_argument(
        "--max-stories",
        type=int,
        default=30,
        help="Maximum number of Ask HN stories to collect per run (default: 30)",
    )
    parser.add_argument(
        "--max-concurrency",
        type=int,
        default=5,
        help="Maximum concurrent item requests (default: 5)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="HTTP request timeout in seconds (default: 10.0)",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=3,
        help="Maximum retries for retryable HTTP/network errors (default: 3)",
    )
    parser.add_argument(
        "--max-rps",
        type=float,
        default=None,
        help="Maximum requests per second (optional, default: unlimited)",
    )
    parser.add_argument(
        "--resume-run-id",
        type=int,
        default=None,
        help="Resume an interrupted collection run by its run ID",
    )
    args = parser.parse_args(argv)
    if args.max_stories < 0:
        parser.error("--max-stories must be >= 0")
    if args.max_concurrency < 1:
        parser.error("--max-concurrency must be >= 1")
    if args.timeout <= 0:
        parser.error("--timeout must be > 0")
    if args.max_retries < 0:
        parser.error("--max-retries must be >= 0")
    if args.max_rps is not None and args.max_rps <= 0:
        parser.error("--max-rps must be > 0")
    return args


async def _run(args: argparse.Namespace) -> dict[str, int]:
    with PostgresStorage(args.database_url) as storage:
        storage.verify_connection()
        collector = HNCollector(
            storage,
            max_stories=args.max_stories,
            max_concurrency=args.max_concurrency,
            timeout=args.timeout,
            max_retries=args.max_retries,
            max_requests_per_second=args.max_rps,
        )
        summary = await collector.collect(resume_run_id=args.resume_run_id)
        return summary.to_dict()


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args(argv)
    try:
        summary = asyncio.run(_run(args))
    except (DatabaseConfigError, DatabaseUnavailableError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(summary, indent=2))
    return 1 if summary["request_failures"] > 0 else 0


if __name__ == "__main__":
    raise SystemExit(main())
