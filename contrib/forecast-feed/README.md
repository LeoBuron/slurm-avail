# Anonymous Forecast feed for slurm-avail

`export-forecast-feed.py` lets every `slurm-avail` user see the full
Forecast timeline (all running jobs' end times plus reservation windows)
on clusters where Slurm's `PrivateData` setting hides other users' jobs.
It runs the two privileged queries centrally, strips all identity
information, and publishes the result as a world-readable file that
dashboard instances read through the cluster's `schedule_feed` option.

## What the feed contains — and what it removes

| Source | Kept | Removed |
| --- | --- | --- |
| `scontrol show reservations -o` | start, end, node list | reservation name (→ `reservation-0001`), `Users=`, `Accounts=`, `TRES=`, `Flags=` and all other fields |
| `squeue -a -t R` | end time, node list, allocated TRES (CPU/mem/GPU) | job ID (→ `anon-000001`), user name (→ `anon`) |

Rows that the dashboard parser would ignore anyway (unparsable end
times, empty node lists) are dropped, and reservations that have already
ended are omitted. Running-job rows are deliberately **not merged**:
the dashboard reconstructs the current user's own rows from its live
per-user query by matching exact occupancy signatures, and merged rows
would break that de-duplication and double-count your own jobs.

The result is the same class of information that cluster monitoring
systems (Grafana, Nagios) already record, with no attribution to people
or projects.

## Requirements

- Run as a user that bypasses `PrivateData`: root, `SlurmUser`, or an
  account with `AdminLevel=Operator/Admin`
- Python 3 on the admin node (stdlib only, no dependencies)
- A shared location that is writable by the exporting account and
  readable/traversable by dashboard users

## Setup

1. Copy the script to the cluster, e.g. `/opt/slurm-avail/export-forecast-feed.py`.

2. Create the output directory:

   ```console
   mkdir -p /shared/soft/slurm-avail
   chown slurm:slurm /shared/soft/slurm-avail
   chmod 755 /shared/soft/slurm-avail
   ```

   The directory should not be writable by regular users: anyone who can
   replace the feed file can display fabricated occupancy data in other
   users' dashboards (display data only — the parser never executes
   anything).

3. Test once as the privileged user:

   ```console
   sudo -u slurm /opt/slurm-avail/export-forecast-feed.py \
     --output /shared/soft/slurm-avail/forecast-feed \
     --slurm-bin /opt/slurm/bin
   head -5 /shared/soft/slurm-avail/forecast-feed
   ```

   You should see `__TIMEZONE__|…`, `__RESERVATIONS__`, generic
   reservation rows, `__RUNNING_JOBS__`, and `anon-…|anon|…` rows.

4. Schedule it, e.g. `/etc/cron.d/slurm-avail-feed`:

   ```cron
   */10 * * * * slurm /opt/slurm-avail/export-forecast-feed.py --output /shared/soft/slurm-avail/forecast-feed --slurm-bin /opt/slurm/bin >/dev/null 2>&1
   ```

   A 10-minute interval is a good default; the dashboard's default
   `schedule_feed_max_age_seconds` of 1800 tolerates three missed runs.

5. Point the clusters' `slurm-avail` configuration at the file:

   ```toml
   [[clusters]]
   name = "AMPLITUDE"
   mode = "local"
   schedule_feed = "/shared/soft/slurm-avail/forecast-feed"
   ```

## Behaviour on failure

- If a query fails, the script exits non-zero and the previous feed
  stays in place (atomic replace).
- Once the feed file is older than `schedule_feed_max_age_seconds`
  (default 1800 s; `0` disables the check), dashboards transparently
  fall back to their own unprivileged queries — a stopped exporter
  degrades to the site's normal visibility rules instead of serving
  stale data.
