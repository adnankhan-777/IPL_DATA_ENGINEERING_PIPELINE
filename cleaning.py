"""Stage 2: Data cleaning and validation.

Rules followed:
- Nothing is deleted blindly. Every removed record is counted and logged
  together with the reason.
- Only exact duplicate rows and records that break integrity rules
  (unknown match_id, impossible run values, same team batting and bowling)
  are removed. Unusual but valid data (e.g. matches with no deliveries because
  they were abandoned) is kept and only reported.
"""
import logging

from pyspark.sql import functions as F

from src import config

log = logging.getLogger("pipeline")

MATCH_TEAM_COLUMNS = ["team1", "team2", "toss_winner", "winner"]
DELIVERY_TEAM_COLUMNS = ["batting_team", "bowling_team"]
RUN_COLUMNS = ["batsman_runs", "extra_runs", "wide_runs", "noball_runs",
               "bye_runs", "legbye_runs", "penalty_runs", "total_runs"]


def _trim_and_blank_to_null(df):
    """Trim all string columns and turn empty strings into real nulls."""
    for name, dtype in df.dtypes:
        if dtype == "string":
            trimmed = F.trim(F.col(name))
            df = df.withColumn(name, F.when(trimmed == "", None).otherwise(trimmed))
    return df


def _standardise_team_names(df, columns):
    """Map old franchise names to their current name (see config.TEAM_NAME_MAP)."""
    mapping = F.create_map(*[F.lit(x) for pair in config.TEAM_NAME_MAP.items() for x in pair])
    for col in columns:
        df = df.withColumn(col, F.coalesce(mapping[F.col(col)], F.col(col)))
    return df


def _remove_and_log(df, bad_condition, reason):
    """Remove rows matching bad_condition, logging how many were removed."""
    bad_count = df.filter(bad_condition).count()
    if bad_count:
        log.warning("Removing %d record(s): %s", bad_count, reason)
        return df.filter(~bad_condition)
    log.info("Check passed: no records with %s", reason)
    return df


def clean_matches(matches):
    log.info("Cleaning matches ...")
    df = _trim_and_blank_to_null(matches)
    df = _standardise_team_names(df, MATCH_TEAM_COLUMNS)

    # Duplicates: exact copies first, then any remaining repeated match_id.
    before = df.count()
    df = df.dropDuplicates()
    log.info("Exact duplicate matches removed: %d", before - df.count())
    repeated_ids = df.groupBy("match_id").count().filter("count > 1").count()
    if repeated_ids:
        log.warning("%d match_id(s) appear more than once with different data - keeping first", repeated_ids)
        df = df.dropDuplicates(["match_id"])

    df = _remove_and_log(df, F.col("match_id").isNull(), "missing match_id")
    df = _remove_and_log(df, F.col("team1").isNull() | F.col("team2").isNull(), "missing team names")
    df = _remove_and_log(df, F.col("team1") == F.col("team2"), "team1 equal to team2")

    # A winner must be one of the two teams. If not, the value is unreliable,
    # so it is set to null instead of deleting the whole match.
    bad_winner = F.col("winner").isNotNull() & ~F.col("winner").isin(F.col("team1"), F.col("team2"))
    bad_winner_count = df.filter(bad_winner).count()
    if bad_winner_count:
        log.warning("%d match(es) have a winner that is not one of the two teams - winner set to null", bad_winner_count)
        df = df.withColumn("winner", F.when(bad_winner, None).otherwise(F.col("winner")))

    # Missing values in descriptive columns are filled with clear labels.
    df = df.fillna({
        "city": "Unknown",
        "venue": "Unknown",
        "result": "no result",
        "method": "Normal",
        "super_over": "N",
        "player_of_match": "Not awarded",
    })
    df = df.withColumn("toss_decision", F.lower(F.col("toss_decision")))

    # Season is derived from the match date when it is missing.
    df = df.withColumn("season", F.coalesce(F.col("season"), F.year("date")))

    null_counts = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).first()
    remaining = {c: v for c, v in null_counts.asDict().items() if v}
    log.info("Remaining nulls in matches (expected for winner/margin of no-result matches): %s", remaining or "none")
    return df


def clean_deliveries(deliveries, matches):
    log.info("Cleaning deliveries ...")
    df = _trim_and_blank_to_null(deliveries)
    df = _standardise_team_names(df, DELIVERY_TEAM_COLUMNS)

    # Missing run / flag values mean "nothing happened" -> 0.
    df = df.fillna(0, subset=RUN_COLUMNS + ["non_boundary", "is_wicket"])

    before = df.count()
    df = df.dropDuplicates()
    log.info("Exact duplicate deliveries removed: %d", before - df.count())

    df = _remove_and_log(
        df,
        F.col("match_id").isNull() | F.col("inning").isNull() | F.col("batter").isNull() | F.col("bowler").isNull(),
        "missing match_id / inning / batter / bowler",
    )

    # Referential integrity: every delivery must belong to a known match.
    orphan = df.join(matches.select("match_id"), "match_id", "left_anti")
    orphan_count = orphan.count()
    if orphan_count:
        log.warning("Removing %d deliveries whose match_id is not in matches", orphan_count)
        df = df.join(matches.select("match_id"), "match_id", "left_semi")
    else:
        log.info("Check passed: every delivery has a valid match_id")

    negative = None
    for col in RUN_COLUMNS:
        cond = F.col(col) < 0
        negative = cond if negative is None else (negative | cond)
    df = _remove_and_log(df, negative, "negative run values")
    df = _remove_and_log(df, F.col("batsman_runs") > 7, "more than 7 runs off the bat")
    df = _remove_and_log(df, F.col("batting_team") == F.col("bowling_team"), "batting team equal to bowling team")

    # Consistency checks that should hold for correct data (reported, not removed).
    extras_sum = F.col("wide_runs") + F.col("noball_runs") + F.col("bye_runs") + F.col("legbye_runs") + F.col("penalty_runs")
    checks = {
        "extra_runs != wides+noballs+byes+legbyes+penalty": F.col("extra_runs") != extras_sum,
        "total_runs != batsman_runs + extra_runs": F.col("total_runs") != F.col("batsman_runs") + F.col("extra_runs"),
        "is_wicket = 1 but no dismissal_kind": (F.col("is_wicket") == 1) & F.col("dismissal_kind").isNull(),
    }
    for label, cond in checks.items():
        n = df.filter(cond).count()
        (log.warning if n else log.info)("Consistency check '%s': %d record(s)", label, n)

    # Duplicate ball keys would cause double counting - report them.
    key_dupes = df.groupBy("match_id", "inning", "over", "ball").count().filter("count > 1").count()
    (log.warning if key_dupes else log.info)("Repeated (match_id, inning, over, ball) keys: %d", key_dupes)

    # Teams in deliveries must be the teams of that match.
    wrong_team = (df.join(matches.select("match_id", "team1", "team2"), "match_id")
                  .filter(~F.col("batting_team").isin(F.col("team1"), F.col("team2"))).count())
    (log.warning if wrong_team else log.info)("Deliveries with a batting team not playing that match: %d", wrong_team)

    no_ball_matches = matches.join(df.select("match_id").distinct(), "match_id", "left_anti").count()
    log.info("Matches with no deliveries (abandoned, kept in match data): %d", no_ball_matches)
    return df


def clean_data(matches, deliveries):
    matches_clean = clean_matches(matches).cache()
    deliveries_clean = clean_deliveries(deliveries, matches_clean).cache()
    log.info("After cleaning: %d matches, %d deliveries", matches_clean.count(), deliveries_clean.count())
    return matches_clean, deliveries_clean
