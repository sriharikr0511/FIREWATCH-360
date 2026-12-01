# Pipeline fix: stalls, failures and run time

The full pipeline now completes all five stages on one test PC, in about 15 to 22 minutes. The code changes are in commit [283e12a](https://github.com/sriharikr0511/FIREWATCH-360/commit/283e12a) (30 November 2026).

**Existing installations must also run `scripts/tune-cluster.sh` inside WSL.** Pulling the code alone does not change the Hadoop memory settings.

## Problems and fixes

The first real run exposed failures in MapReduce, Pig and Spark. The likely cause of the original stall was found in the setup script and was not reproduced.

| Problem | Cause | Fix | How found |
| --- | --- | --- | --- |
| Jobs stall | YARN had 2048 MB, which one job manager could take entirely | `scripts/tune-cluster.sh` sizes YARN memory and containers | Reading the setup script |
| MapReduce tasks crash | Hadoop's older CSV library replaced the project's | Bundled CSV, IO and codec libraries renamed in the jar (`pom.xml`) | Real run |
| Pig jobs reported as failed | Job history server was never started | Tuning script installs and starts it | Real run |
| Pig job fails | Hadoop 3.5 no longer includes `commons-collections` 3 | Pig runner loads the copy shipped with Pig | Real run |
| Spark fails | A misplaced bracket misnamed the grid columns | Bracket corrected in `transformations.py` | Real run |
| Spark marked failed after all its jobs succeeded | Downloading the result summaries was limited to 20 seconds | Limit raised to 120 seconds in `spark_runner.py` (1 December) | Real run |
| Services script clashes with running daemons | Setup had already started the same daemons | Script stops them first | Reading the scripts |
| MapReduce input in nested folders | Recursive reading was not enabled | Recursive input, small files combined | Reading the code |
| Shell scripts break on Windows checkouts | Windows line endings | `.gitattributes` keeps Linux line endings | Checking the checkout |

A stage that exceeds 30 minutes (`FIREWATCH_STAGE_TIMEOUT`, in seconds) is now stopped and its YARN jobs cancelled. This path never triggered in testing.

## Speed changes and run times

The fastest full run took 15.5 minutes, on an 8 GB laptop that was short of memory throughout.

- HDFS uploads are batched, and files are uploaded once per run.
- The Java jar is rebuilt only when its sources change.
- Pig and Spark outputs are listed or fetched in far fewer Hadoop commands.
- Spark runs fewer repeated queries and uses small-cluster settings.
- Small MapReduce jobs run inside the job manager.
- On low-memory machines, MapReduce and Pig can run one after the other.
- Keeping WSL running cut the HDFS stage from about 2 minutes to 32 seconds.

| Run on 29 Nov | Settings | Records | HDFS (s) | MapReduce (s) | Pig (s) | Spark (s) | Total (min) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 12:55 | MapReduce and Pig together | 13,247 | 117 | 359 | 710 | 506 | 22.4 |
| 13:18 | One after the other, low-memory settings | 13,487 | 124 | 74 | 193 | 514 | 15.5 |
| 13:41 | Same, with WSL kept running | 16,795 | 32 | 119 | 325 | 711 | 20.2 |

MapReduce and Pig times come from each tool's own run record. HDFS and Spark times come from the pipeline record.

## Apply the fix on another machine

Run these from the project folder, with Hadoop, Pig and Spark already installed in WSL. See [Hadoop setup](HADOOP_SETUP.md) for installation.

1. Pull `main`. Stash any local changes first.
2. In WSL, run `sudo bash scripts/tune-cluster.sh`.
3. Restart the backend.
4. Run the pipeline from **Big Data Processing**, then **Pipeline**.

On a machine with about 8 GB of RAM, also add these lines to `backend/.env`:

```ini
FIREWATCH_PARALLEL_BRANCHES=false
FIREWATCH_SPARK_SHUFFLE_PARTITIONS=2
```

Then create `%UserProfile%\.wslconfig` with the following, and run `wsl --shutdown`:

```ini
[general]
instanceIdleTimeout=-1

[wsl2]
memory=5GB
swap=4GB
vmIdleTimeout=-1
```

These settings keep WSL running until it is shut down, so it keeps using memory while idle.

On Windows, `scripts/start-presentation.ps1` checks Hadoop and then starts the backend and dashboard.

## Blank tabs after a run

The **Pipeline** and **Execution History** tabs blanked the whole app once a run had completed.

- The MapReduce, Pig and Spark runners print their results over several lines, but the backend read only single lines, so it saved empty values for those stages. It now reads the whole record.
- Some of these values are grouped by job, which the pages could not display. The Pipeline, Data Lineage and Execution History tabs now show them as text.

Restart the backend after pulling. Runs recorded earlier still show "Unavailable" for the MapReduce, Pig and Spark inputs and outputs. After this change, 59 Python tests passed on a clean copy and the dashboard built; the Java code is unchanged. The pages were checked against stored results, without a new pipeline run.

## Testing and known limitations

All five stages succeeded in real runs with live NASA data, using Hadoop 3.5.0, Pig 0.18.0 and Spark 4.3.0. On a clean copy of the commit, 56 Python tests and 7 Java tests passed, and the dashboard built.

- A full run takes minutes, not seconds: 15 to 22 minutes on the test laptop.
- Runs recorded before the stage timing fix show a MapReduce time on the dashboard that includes waiting for Pig. Later runs time each stage when it finishes.
- Anomaly results show "insufficient baseline" until there are 7 days of data.
- One backend test fails on a machine that already has pipeline results, because it expects none.
- The fix has been tested on one machine only.
