#!/usr/bin/env python3
"""Export an anonymized scheduler occupancy feed for slurm-avail.

The script runs the two privileged Slurm queries behind the dashboard's
Forecast view, strips every identity field, and writes a feed file that
user-side ``slurm-avail`` instances read through the cluster's
``schedule_feed`` setting:

* ``scontrol show reservations -o`` rows are reduced to whitelisted
  fields (name, start, end, nodes) and get generic names
  (``reservation-0001``); the user and account lists are dropped.
* ``squeue -a -t R`` rows keep only occupancy data: end time, node list,
  and allocated TRES. Job IDs become ``anon-000001`` and user names
  become ``anon``. Rows are deliberately not merged: the dashboard
  restores the current user's own rows from its live per-user query by
  matching exact occupancy signatures, and merging rows would break
  that de-duplication.

Run it as a user that bypasses Slurm's PrivateData restrictions (root,
SlurmUser, or a user with AdminLevel=Operator/Admin), for example from
cron:

    # /etc/cron.d/slurm-avail-feed
    */10 * * * * slurm /opt/slurm-avail/export-forecast-feed.py \\
        --output /shared/soft/slurm-avail/forecast-feed \\
        --slurm-bin /opt/slurm/bin >/dev/null 2>&1

The output directory must be writable by the exporting account and
traversable by dashboard users; the feed file itself is written 0644
and replaced atomically. A failed run exits non-zero and leaves the
previous feed in place. Dashboard instances fall back to their own
unprivileged queries once the file exceeds the cluster's
``schedule_feed_max_age_seconds``, so a stopped exporter degrades to
the site's normal visibility rules instead of serving stale data.
"""

from __future__ import annotations

import argparse
import contextlib
import os
import re
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterable, Sequence
from datetime import datetime
from pathlib import Path

SQUEUE_FORMAT = (
    "JobID:0|,UserName:0|,EndTime:0|,NodeList:0|,tres-per-node:0|,"
    "tres-alloc:0|,NumCPUs:0|,NumNodes:0"
)
SLURM_TIME_RE = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")
UTC_OFFSET_RE = re.compile(r"[+-]\d{4}")
FEED_PERMISSIONS = 0o644


def run_command(
    arguments: list[str],
    environment: dict[str, str] | None = None,
) -> str:
    result = subprocess.run(
        arguments,
        check=False,
        capture_output=True,
        text=True,
        env=environment,
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip().splitlines()
        message = detail[0] if detail else f"exit status {result.returncode}"
        raise RuntimeError(f"{arguments[0]} failed: {message}")
    return result.stdout


def slurm_time_to_epoch(value: str, utc_offset: str) -> float | None:
    if not SLURM_TIME_RE.fullmatch(value):
        return None
    try:
        return datetime.strptime(
            value + utc_offset,
            "%Y-%m-%dT%H:%M:%S%z",
        ).timestamp()
    except ValueError:
        return None


def anonymize_reservations(
    lines: Iterable[str],
    utc_offset: str,
    now: float,
) -> list[str]:
    """Whitelist reservation fields and replace names with generic ones."""
    rows: list[str] = []
    index = 0
    for raw_line in lines:
        values: dict[str, str] = {}
        for token in raw_line.split():
            key, separator, value = token.partition("=")
            if separator:
                values[key] = value
        start_text = values.get("StartTime", "")
        end_text = values.get("EndTime", "")
        nodes = values.get("Nodes", "")
        start = slurm_time_to_epoch(start_text, utc_offset)
        end = slurm_time_to_epoch(end_text, utc_offset)
        if (
            start is None
            or end is None
            or end < now
            or not nodes
            or nodes == "(null)"
        ):
            continue
        index += 1
        rows.append(
            f"ReservationName=reservation-{index:04d} "
            f"StartTime={start_text} EndTime={end_text} Nodes={nodes}"
        )
    return rows


def anonymize_running_jobs(
    rows: Iterable[str],
    utc_offset: str,
    now: float,
) -> list[str]:
    """Replace identity columns and keep only parseable occupancy rows."""
    exported: list[str] = []
    index = 0
    for raw_row in rows:
        fields = raw_row.rstrip("\n").split("|")
        if len(fields) != 8:
            continue
        end_text, node_list, node_count_text = fields[2], fields[3], fields[7]
        if node_list in ("", "(null)", "None"):
            continue
        if not re.fullmatch(r"\d+", node_count_text) or int(node_count_text) <= 0:
            continue
        end = slurm_time_to_epoch(end_text, utc_offset)
        if end is None or end < now:
            continue
        index += 1
        fields[0] = f"anon-{index:06d}"
        fields[1] = "anon"
        exported.append("|".join(fields))
    return exported


def build_feed(
    reservation_rows: list[str],
    running_rows: list[str],
    utc_offset: str,
) -> str:
    sections = [
        f"__TIMEZONE__|{utc_offset}",
        "__RESERVATIONS__",
        *reservation_rows,
        "__RUNNING_JOBS__",
        *running_rows,
    ]
    return "\n".join(sections) + "\n"


def write_atomic(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(content)
        os.chmod(temporary_name, FEED_PERMISSIONS)
        os.replace(temporary_name, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary_name)
        raise


def parse_arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Write an anonymized slurm-avail Forecast feed from privileged "
            "Slurm queries."
        ),
    )
    parser.add_argument(
        "--output",
        required=True,
        help="feed file to write; must be readable by dashboard users",
    )
    parser.add_argument(
        "--slurm-bin",
        default="",
        help="directory containing scontrol and squeue (default: PATH)",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    arguments = parse_arguments(argv)
    environment = dict(os.environ)
    if arguments.slurm_bin:
        environment["PATH"] = (
            f"{arguments.slurm_bin}{os.pathsep}{environment.get('PATH', '')}"
        )
    now = time.time()
    try:
        offset_output = run_command(["date", "+%z"], environment)
        utc_offset = offset_output.strip()
        if not UTC_OFFSET_RE.fullmatch(utc_offset):
            raise RuntimeError(f"unexpected timezone offset: {utc_offset!r}")
        reservation_output = run_command(
            ["scontrol", "show", "reservations", "-o"],
            environment,
        )
        running_output = run_command(
            ["squeue", "-a", "-t", "R", "-h", "-O", SQUEUE_FORMAT],
            environment,
        )
        feed = build_feed(
            anonymize_reservations(
                reservation_output.splitlines(),
                utc_offset,
                now,
            ),
            anonymize_running_jobs(running_output.splitlines(), utc_offset, now),
            utc_offset,
        )
        write_atomic(Path(arguments.output), feed)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"export-forecast-feed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
