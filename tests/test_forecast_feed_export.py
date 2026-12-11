"""Tests for contrib/forecast-feed/export-forecast-feed.py."""

import importlib.util
import stat
from pathlib import Path

import pytest

EXPORTER_PATH = (
    Path(__file__).resolve().parents[1]
    / "contrib"
    / "forecast-feed"
    / "export-forecast-feed.py"
)


def load_exporter():
    spec = importlib.util.spec_from_file_location("export_forecast_feed", EXPORTER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(name="exporter")
def exporter_fixture():
    return load_exporter()


RESERVATION_LINES = [
    (
        "ReservationName=maintenance StartTime=2030-01-01T08:00:00 "
        "EndTime=2030-01-01T18:00:00 Nodes=gpu[01-02] TRES=cpu=64 "
        "Flags=MAINT Users=alice Accounts=project_a"
    ),
    (
        "ReservationName=broken StartTime=not-a-time "
        "EndTime=2030-01-01T18:00:00 Nodes=gpu03 Users=bob"
    ),
    (
        "ReservationName=empty StartTime=2030-01-01T08:00:00 "
        "EndTime=2030-01-01T18:00:00 Nodes=(null) Users=bob"
    ),
]

RUNNING_ROWS = [
    "101|alice|2030-01-01T12:00:00|gpu01|gres/gpu=1|"
    "cpu=8,mem=32G,gres/gpu=1|8|1",
    "102|bob|2030-01-01T13:00:00|gpu02||cpu=4,mem=8G|4|1",
    "103|carol|not-a-time|gpu03|||1|1",
    "104|dan|2030-01-01T12:00:00|(null)|||1|1",
    "105|erin|2030-01-01T12:00:00|gpu04|||0|0",
    "106|frank|short|row",
]


def test_reservations_are_reduced_to_whitelisted_fields(exporter) -> None:
    rows = exporter.anonymize_reservations(RESERVATION_LINES, "+0100", now=0)

    assert rows == [
        "ReservationName=reservation-0001 "
        "StartTime=2030-01-01T08:00:00 "
        "EndTime=2030-01-01T18:00:00 Nodes=gpu[01-02]"
    ]


def test_past_reservations_are_dropped(exporter) -> None:
    rows = exporter.anonymize_reservations(RESERVATION_LINES, "+0100", now=2**31)

    assert rows == []


def test_running_jobs_strip_identity_and_invalid_rows(exporter) -> None:
    rows = exporter.anonymize_running_jobs(RUNNING_ROWS, "+0100", now=0)

    assert rows == [
        "anon-000001|anon|2030-01-01T12:00:00|gpu01|gres/gpu=1|"
        "cpu=8,mem=32G,gres/gpu=1|8|1",
        "anon-000002|anon|2030-01-01T13:00:00|gpu02||cpu=4,mem=8G|4|1",
    ]


def test_build_feed_has_dashboard_marker_layout(exporter) -> None:
    feed = exporter.build_feed(
        ["ReservationName=r StartTime=s EndTime=e Nodes=n"],
        ["anon-000001|anon|t|n|||1|1"],
        "+0200",
    )

    assert feed == (
        "__TIMEZONE__|+0200\n"
        "__RESERVATIONS__\n"
        "ReservationName=r StartTime=s EndTime=e Nodes=n\n"
        "__RUNNING_JOBS__\n"
        "anon-000001|anon|t|n|||1|1\n"
    )


def test_write_atomic_sets_world_readable_permissions(
    exporter, tmp_path: Path
) -> None:
    target = tmp_path / "nested" / "feed"
    exporter.write_atomic(target, "content\n")

    mode = stat.S_IMODE(target.stat().st_mode)
    assert mode == 0o644
    assert target.read_text(encoding="utf-8") == "content\n"


def make_tool(directory: Path, name: str, body: str) -> Path:
    path = directory / name
    path.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
    path.chmod(0o755)
    return path


def test_main_writes_anonymized_feed_from_privileged_queries(
    exporter, tmp_path: Path
) -> None:
    tool_dir = tmp_path / "bin"
    tool_dir.mkdir()
    reservation_row = " ".join(RESERVATION_LINES[0].split())
    make_tool(
        tool_dir,
        "scontrol",
        "printf '%s\\n' '" + reservation_row + "'",
    )
    make_tool(
        tool_dir,
        "squeue",
        "printf '%s\\n' "
        + " ".join("'" + row + "'" for row in RUNNING_ROWS[:2]),
    )
    output = tmp_path / "feed"

    status = exporter.main(
        ["--output", str(output), "--slurm-bin", str(tool_dir)]
    )

    assert status == 0
    content = output.read_text(encoding="utf-8").splitlines()
    assert content[0].startswith("__TIMEZONE__|+")
    assert "__RESERVATIONS__" in content
    reservation_row = content[content.index("__RESERVATIONS__") + 1]
    assert "Users=" not in reservation_row
    assert "Accounts=" not in reservation_row
    assert "maintenance" not in reservation_row
    assert "__RUNNING_JOBS__" in content
    running_rows = content[content.index("__RUNNING_JOBS__") + 1 :]
    assert [row.split("|")[0] for row in running_rows] == ["anon-000001", "anon-000002"]
    assert all(row.split("|")[1] == "anon" for row in running_rows)


def test_main_fails_without_touching_a_previous_feed(
    exporter, tmp_path: Path
) -> None:
    tool_dir = tmp_path / "bin"
    tool_dir.mkdir()
    make_tool(tool_dir, "scontrol", "exit 0")
    make_tool(tool_dir, "squeue", "echo 'squeue: error' >&2; exit 1")
    output = tmp_path / "feed"
    output.write_text("previous\n", encoding="utf-8")

    status = exporter.main(
        ["--output", str(output), "--slurm-bin", str(tool_dir)]
    )

    assert status == 1
    assert output.read_text(encoding="utf-8") == "previous\n"
