"""Run the full IPL pipeline:  python -m src.main

Options:
  --refresh-data   re-download the raw data even if data/ already has it
"""
import argparse
import csv
import logging
import os
import sys
import time
from datetime import date, datetime
from pathlib import Path

from src import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("pipeline")

REQUIRED_OUTPUTS = ["top_batsmen", "top_bowlers", "team_stats", "season_stats", "match_summary"]


def setup_environment():
    """Point Spark at Java and at this Python interpreter (needed on Windows)."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    import pyspark
    os.environ.setdefault("SPARK_HOME", str(Path(pyspark.__file__).parent))
    # Java 16+ on Windows uses Unix-domain sockets in the temp folder for
    # internal pipes. When that folder is restricted, Spark fails with
    # "Unable to establish loopback connection", so use a project folder.
    if os.name == "nt" and "jdk.net.unixdomain.tmpdir" not in os.environ.get("JAVA_TOOL_OPTIONS", ""):
        socket_dir = config.PROJECT_DIR / ".spark-tmp"
        socket_dir.mkdir(exist_ok=True)
        os.environ["JAVA_TOOL_OPTIONS"] = (os.environ.get("JAVA_TOOL_OPTIONS", "")
                                           + f' "-Djdk.net.unixdomain.tmpdir={socket_dir}"').strip()
    if os.environ.get("JAVA_HOME") and Path(os.environ["JAVA_HOME"], "bin").exists():
        return
    # JAVA_HOME not set: look in common JDK install folders.
    candidates = [Path.home() / ".jdks", Path("C:/Program Files/Microsoft"),
                  Path("C:/Program Files/Eclipse Adoptium"), Path("C:/Program Files/Java")]
    for folder in candidates:
        if folder.exists():
            for jdk in sorted(folder.glob("jdk-*"), reverse=True):
                if (jdk / "bin" / ("java.exe" if os.name == "nt" else "java")).exists():
                    os.environ["JAVA_HOME"] = str(jdk)
                    log.info("JAVA_HOME not set - using %s", jdk)
                    return
    log.warning("JAVA_HOME is not set and no JDK was found; Spark needs Java 17 or 21")


def create_spark():
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder
             .appName("IPL Data Engineering Pipeline")
             .master("local[*]")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.driver.memory", "2g")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    log.info("Spark %s started (local mode)", spark.version)
    return spark


def _format(value):
    if value is None:
        return ""
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return value


def write_csv(df, name):
    """Write a DataFrame as ONE clean CSV file in output/.

    Results are small (at most a few thousand rows), so they are collected to
    the driver and written with Python's csv module. This gives a single
    Power BI friendly file instead of Spark's part-0000 folders, and avoids
    Hadoop's winutils.exe requirement for writing files on Windows.
    Writing to a temp file and then renaming makes reruns safe.
    """
    rows = df.collect()
    path = config.OUTPUT_DIR / f"{name}.csv"
    tmp = path.with_suffix(".tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(df.columns)
        for row in rows:
            writer.writerow([_format(v) for v in row])
    tmp.replace(path)
    log.info("Wrote %-30s %6d rows", path.name, len(rows))
    return len(rows)


def verify_outputs(row_counts):
    problems = []
    for name in REQUIRED_OUTPUTS:
        path = config.OUTPUT_DIR / f"{name}.csv"
        if not path.exists():
            problems.append(f"{path.name} missing")
        elif row_counts.get(name, 0) == 0:
            problems.append(f"{path.name} has no data rows")
        else:
            with open(path, encoding="utf-8") as f:
                lines = sum(1 for _ in f) - 1
            if lines != row_counts[name]:
                problems.append(f"{path.name}: {lines} lines on disk, expected {row_counts[name]}")
    if problems:
        raise RuntimeError("Output verification failed: " + "; ".join(problems))
    log.info("Output verification passed: all %d required files exist and contain data", len(REQUIRED_OUTPUTS))


def reconcile(balls, results):
    """Cross-check the analytics against the raw delivery data."""
    from pyspark.sql import functions as F
    regular = balls.filter("is_super_over = 0")
    raw = regular.agg(F.sum("total_runs").alias("runs"),
                      F.sum("batsman_runs").alias("bat"),
                      F.sum("extra_runs").alias("extras")).first()
    match_runs = results["match_summary"].agg(F.sum("total_runs")).first()[0]
    team_runs = results["team_stats"].agg(F.sum("total_runs_scored")).first()[0]
    season_runs = results["season_stats"].agg(F.sum("total_runs")).first()[0]
    team = results["team_stats"].agg(F.sum("matches_played").alias("p"),
                                     F.sum("matches_won").alias("w")).first()
    summary = results["match_summary"].agg(
        F.count("*").alias("n"), F.sum(F.col("winner").isNotNull().cast("int")).alias("decided")).first()

    checks = {
        "batter runs + extras = total runs": raw["bat"] + raw["extras"] == raw["runs"],
        "match_summary runs = delivery runs": match_runs == raw["runs"],
        "team_stats runs = delivery runs": team_runs == raw["runs"],
        "season_stats runs = delivery runs": season_runs == raw["runs"],
        "team matches played = 2 x matches": team["p"] == 2 * summary["n"],
        "team wins = matches with a winner": team["w"] == summary["decided"],
    }
    for label, ok in checks.items():
        (log.info if ok else log.error)("Reconciliation %-38s %s", label, "OK" if ok else "FAILED")
    if not all(checks.values()):
        raise RuntimeError("Reconciliation checks failed - see log above")


def main():
    parser = argparse.ArgumentParser(description="IPL Data Engineering and Analytics Pipeline")
    parser.add_argument("--refresh-data", action="store_true", help="re-download raw data")
    args = parser.parse_args()

    start = time.time()
    setup_environment()

    from src import cleaning, ingestion, transformations

    spark = None
    try:
        log.info("=" * 60)
        log.info("STAGE 1: DATA INGESTION")
        source = ingestion.prepare_raw_data(force_refresh=args.refresh_data)
        spark = create_spark()
        matches_raw, deliveries_raw = ingestion.load_data(spark)

        log.info("=" * 60)
        log.info("STAGE 2: DATA CLEANING AND VALIDATION")
        matches, deliveries = cleaning.clean_data(matches_raw, deliveries_raw)

        log.info("=" * 60)
        log.info("STAGES 3-5: TRANSFORMATIONS, SPARK SQL, ANALYTICS")
        results, balls = transformations.run_all(spark, matches, deliveries)

        log.info("=" * 60)
        log.info("EXPORTING RESULTS TO %s", config.OUTPUT_DIR)
        config.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        row_counts = {name: write_csv(df, name) for name, df in results.items()}
        verify_outputs(row_counts)
        reconcile(balls, results)

        for name in ("top_batsmen", "top_bowlers", "team_stats"):
            log.info("Preview of %s:", name)
            results[name].show(10, truncate=False)

        log.info("=" * 60)
        log.info("PIPELINE FINISHED in %.1f s | data source: %s", time.time() - start, source)
        return 0
    except Exception:
        log.exception("PIPELINE FAILED")
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    sys.exit(main())
