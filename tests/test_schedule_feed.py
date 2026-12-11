from pathlib import Path

import pytest

from slurm_avail.collect import (
    data_command,
    parse_schedule,
    schedule_command,
)
from slurm_avail.config import (
    AppConfig,
    ClusterConfig,
    DashboardSettings,
    load_config,
    save_config,
    validate_config,
)

FEED_OUTPUT = "\n".join(
    [
        "__TIMEZONE__|+0200",
        "__RESERVATIONS__",
        (
            "ReservationName=maintenance StartTime=2026-08-18T12:00:00 "
            "EndTime=2026-08-18T18:00:00 Nodes=gpu[01-02] TRES=cpu=64"
        ),
        "__RUNNING_JOBS__",
        (
            "anon-000001|anon|2026-08-18T14:00:00|gpu01|gres/gpu=1|"
            "cpu=8,mem=32G,gres/gpu=1|8|1"
        ),
        (
            "anon-000002|anon|2026-08-18T15:00:00|gpu02|gres/gpu=2|"
            "cpu=16,mem=64G,gres/gpu=2|16|1"
        ),
        "__USER_JOBS__",
        (
            "500|gpu|my-job|RUNNING|None|1|"
            "2026-08-18T10:00:00|"
            "2026-08-18T12:00:00|2026-08-18T14:00:00|gpu01|(null)|"
            "02:00:00|1|8|32G|gres/gpu=1|cpu=8,mem=32G,gres/gpu=1|"
            "project_a|normal"
        ),
        "__PENDING_PRIORITIES__",
        "__PRIORITIES__",
        "__FAIRSHARE__",
        "__PRIORITY_CONFIG__",
        "PriorityType = priority/multifactor",
    ]
)


def test_schedule_feed_restores_own_jobs_without_duplicates() -> None:
    schedule = parse_schedule(FEED_OUTPUT, "researcher", running_from_feed=True)

    assert [job.job_id for job in schedule.running_jobs] == ["500", "anon-000002"]
    assert [job.mine for job in schedule.running_jobs] == [True, False]
    assert schedule.running_jobs[0].gpu_per_node == 1
    assert schedule.running_jobs[0].cpu_per_node == 8
    assert schedule.running_jobs[0].mem_per_node == 32 * 1024
    assert schedule.running_jobs[1].gpu_per_node == 2
    assert schedule.reservations[0].mine is False
    assert schedule.reservations[0].nodes == ("gpu01", "gpu02")
    assert schedule.jobs[0].job_id == "500"


def test_schedule_without_feed_flag_keeps_live_semantics() -> None:
    schedule = parse_schedule(FEED_OUTPUT, "researcher")

    assert [job.job_id for job in schedule.running_jobs] == [
        "anon-000001",
        "anon-000002",
    ]
    assert [job.mine for job in schedule.running_jobs] == [False, False]


def test_schedule_command_reads_feed_when_configured() -> None:
    command = schedule_command(
        ClusterConfig(
            name="AMPLITUDE",
            mode="local",
            schedule_feed="/shared/slurm-avail/forecast-feed",
        )
    )

    assert "cat /shared/slurm-avail/forecast-feed" in command
    assert "find /shared/slurm-avail/forecast-feed -mmin -30" in command
    assert "[ -r /shared/slurm-avail/forecast-feed ]" in command
    assert "__SCHEDULE__" in command
    assert "scontrol show reservations -o" in command
    assert "squeue -a -t R" in command
    assert "squeue -u" in command


def test_schedule_command_live_when_feed_unset() -> None:
    command = schedule_command(ClusterConfig(name="LOCAL", mode="local"))

    assert "cat " not in command
    assert "find " not in command
    assert "scontrol show reservations -o" in command
    assert "squeue -a -t R" in command


def test_schedule_command_staleness_controls() -> None:
    command = schedule_command(
        ClusterConfig(
            name="AMPLITUDE",
            mode="local",
            schedule_feed="/feed",
            schedule_feed_max_age_seconds=45,
        )
    )
    assert "find /feed -mmin -1" in command

    command = schedule_command(
        ClusterConfig(
            name="AMPLITUDE",
            mode="local",
            schedule_feed="/feed",
            schedule_feed_max_age_seconds=0,
        )
    )
    assert "find" not in command
    assert "cat /feed" in command


def test_data_command_uses_feed_for_schedule() -> None:
    command = data_command(
        ClusterConfig(
            name="AMPLITUDE",
            mode="local",
            schedule_feed="/shared/feed",
        ),
        DashboardSettings(),
        include_filesystems=False,
        include_schedule=True,
        include_jobs=False,
        include_history=False,
    )

    assert "cat /shared/feed" in command
    assert "scontrol show nodes" in command


def test_schedule_feed_config_roundtrip(tmp_path: Path) -> None:
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        "version = 1\n"
        '[[clusters]]\nname = "A"\nmode = "local"\n'
        'schedule_feed = "/shared/slurm-avail/forecast-feed"\n'
        "schedule_feed_max_age_seconds = 900\n",
        encoding="utf-8",
    )

    config = load_config(config_path, create=False)
    cluster = config.clusters[0]
    assert cluster.schedule_feed == "/shared/slurm-avail/forecast-feed"
    assert cluster.schedule_feed_max_age_seconds == 900

    save_config(config, config_path)
    reloaded = load_config(config_path, create=False)
    assert reloaded.clusters[0].schedule_feed == "/shared/slurm-avail/forecast-feed"
    assert reloaded.clusters[0].schedule_feed_max_age_seconds == 900


def test_schedule_feed_rejects_relative_path() -> None:
    config = AppConfig(
        version=1,
        settings=DashboardSettings(),
        clusters=[
            ClusterConfig(name="A", mode="local", schedule_feed="feed-file"),
        ],
    )
    with pytest.raises(ValueError, match="absolute path"):
        validate_config(config)


def test_schedule_feed_rejects_negative_max_age() -> None:
    config = AppConfig(
        version=1,
        settings=DashboardSettings(),
        clusters=[
            ClusterConfig(
                name="A",
                mode="local",
                schedule_feed="/feed",
                schedule_feed_max_age_seconds=-1,
            ),
        ],
    )
    with pytest.raises(ValueError, match="cannot be negative"):
        validate_config(config)
