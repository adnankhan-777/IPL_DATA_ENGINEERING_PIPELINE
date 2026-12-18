"""Stages 3-5: Transformations, Spark SQL and analytics.

Cricket conventions used:
- Batter runs  = batsman_runs only (extras are never credited to the batter).
- Balls faced  = every delivery except wides (a no-ball counts as faced).
- Legal balls  = deliveries that are neither wides nor no-balls (bowler's overs).
- Runs conceded by bowler = batsman_runs + wides + no-balls (byes, leg byes
  and penalty runs are not charged to the bowler).
- Bowler wickets = bowled, caught, caught and bowled, lbw, stumped, hit wicket.
- Outs (for batting average) are counted on player_dismissed, because in a
  run out the non-striker can be the one dismissed. "retired hurt" is not out.
- Super over deliveries (inning > 2) are excluded from player, team and
  match run totals, as in official IPL statistics.
- Match-level data is aggregated first and joined afterwards, so match
  columns never get repeated once per delivery (no double counting).
"""
import logging

from pyspark.sql import Window
from pyspark.sql import functions as F

from src import config

log = logging.getLogger("pipeline")


# --------------------------------------------------------------------------
# Stage 3: derived columns + join
# --------------------------------------------------------------------------
def add_delivery_features(deliveries):
    return (
        deliveries
        .withColumn("is_super_over", (F.col("inning") > 2).cast("int"))
        .withColumn("is_wide", (F.col("wide_runs") > 0).cast("int"))
        .withColumn("is_noball", (F.col("noball_runs") > 0).cast("int"))
        .withColumn("is_legal_ball", ((F.col("is_wide") == 0) & (F.col("is_noball") == 0)).cast("int"))
        .withColumn("is_ball_faced", (F.col("is_wide") == 0).cast("int"))
        .withColumn("is_four", ((F.col("batsman_runs") == 4) & (F.col("non_boundary") == 0)).cast("int"))
        .withColumn("is_six", ((F.col("batsman_runs") == 6) & (F.col("non_boundary") == 0)).cast("int"))
        .withColumn("is_dot_ball", ((F.col("total_runs") == 0) & (F.col("is_legal_ball") == 1)).cast("int"))
        .withColumn("bowler_runs_conceded",
                    F.col("batsman_runs") + F.col("wide_runs") + F.col("noball_runs"))
        .withColumn("is_bowler_wicket",
                    F.col("dismissal_kind").isin(config.BOWLER_WICKET_KINDS).cast("int"))
        .withColumn("is_dismissal",
                    (F.col("player_dismissed").isNotNull()
                     & ~F.coalesce(F.col("dismissal_kind"), F.lit("")).isin(config.NOT_OUT_KINDS)).cast("int"))
        .withColumn("phase",
                    F.when(F.col("over") < 6, "Powerplay")
                     .when(F.col("over") < 15, "Middle")
                     .otherwise("Death"))
    )


def build_ball_by_ball(matches, deliveries):
    """Join each delivery with the season/date of its match (many-to-one join)."""
    features = add_delivery_features(deliveries)
    joined = features.join(
        matches.select("match_id", "season", "date", "venue"), on="match_id", how="inner"
    )
    lost = features.count() - joined.count()
    if lost:
        raise ValueError(f"{lost} deliveries lost in the match join - check cleaning stage")
    return joined


# --------------------------------------------------------------------------
# Player analytics (DataFrame API + window functions)
# --------------------------------------------------------------------------
def batting_stats(balls, top_n=10):
    regular = balls.filter(F.col("is_super_over") == 0)

    per_innings = (regular.groupBy("match_id", "inning", "batter")
                   .agg(F.sum("batsman_runs").alias("innings_runs")))
    # An innings counts if the player came to the crease (as striker or
    # non-striker), e.g. a non-striker run out without facing a ball.
    innings_count = (regular.select("match_id", "inning", "batter")
                     .unionByName(regular.select("match_id", "inning", F.col("non_striker").alias("batter")))
                     .distinct()
                     .groupBy("batter").agg(F.count("*").alias("innings")))
    innings_summary = (per_innings.groupBy("batter")
                       .agg(F.max("innings_runs").alias("highest_score"),
                            F.sum(((F.col("innings_runs") >= 50) & (F.col("innings_runs") < 100)).cast("int")).alias("fifties"),
                            F.sum((F.col("innings_runs") >= 100).cast("int")).alias("hundreds")))

    totals = (regular.groupBy("batter")
              .agg(F.countDistinct("match_id").alias("matches"),
                   F.sum("batsman_runs").alias("runs"),
                   F.sum("is_ball_faced").alias("balls_faced"),
                   F.sum("is_four").alias("fours"),
                   F.sum("is_six").alias("sixes")))

    # Outs are counted on the dismissed player, not the striker.
    outs = (regular.filter(F.col("is_dismissal") == 1)
            .groupBy(F.col("player_dismissed").alias("batter"))
            .agg(F.count("*").alias("outs")))

    stats = (totals.join(innings_summary, "batter", "left")
             .join(innings_count, "batter", "left")
             .join(outs, "batter", "left")
             .fillna(0, subset=["outs"])
             .withColumn("not_outs", F.col("innings") - F.col("outs"))
             .withColumn("batting_average",
                         F.when(F.col("outs") > 0, F.round(F.col("runs") / F.col("outs"), 2)))
             .withColumn("strike_rate",
                         F.when(F.col("balls_faced") > 0, F.round(F.col("runs") * 100 / F.col("balls_faced"), 2)))
             .withColumn("boundary_runs", F.col("fours") * 4 + F.col("sixes") * 6))

    rank_window = Window.orderBy(F.desc("runs"), F.desc("strike_rate"))
    return (stats.withColumn("rank", F.rank().over(rank_window))
            .filter(F.col("rank") <= top_n)
            .select("rank", F.col("batter").alias("player"), "matches", "innings", "runs",
                    "balls_faced", "outs", "not_outs", "batting_average", "strike_rate",
                    "highest_score", "fifties", "hundreds", "fours", "sixes", "boundary_runs")
            .orderBy("rank"))


def bowling_stats(balls, top_n=10):
    regular = balls.filter(F.col("is_super_over") == 0)

    per_match = (regular.groupBy("match_id", "bowler")
                 .agg(F.sum("is_bowler_wicket").alias("w"), F.sum("bowler_runs_conceded").alias("r")))
    # Best figures: most wickets, then fewest runs (window function per bowler)
    best_window = Window.partitionBy("bowler").orderBy(F.desc("w"), F.asc("r"))
    best = (per_match.withColumn("rn", F.row_number().over(best_window))
            .filter("rn = 1")
            .select("bowler", F.concat_ws("/", "w", "r").alias("best_figures")))
    hauls = per_match.groupBy("bowler").agg(F.sum((F.col("w") >= 4).cast("int")).alias("four_wicket_hauls"))

    totals = (regular.groupBy("bowler")
              .agg(F.countDistinct("match_id").alias("matches"),
                   F.sum("is_legal_ball").alias("legal_balls"),
                   F.sum("bowler_runs_conceded").alias("runs_conceded"),
                   F.sum("is_bowler_wicket").alias("wickets"),
                   F.sum("is_dot_ball").alias("dot_balls"),
                   F.sum("is_wide").alias("wides"),
                   F.sum("is_noball").alias("no_balls")))

    stats = (totals.join(best, "bowler", "left").join(hauls, "bowler", "left")
             .withColumn("overs",
                         F.concat_ws(".", (F.col("legal_balls") / 6).cast("int"), F.col("legal_balls") % 6))
             .withColumn("economy_rate",
                         F.when(F.col("legal_balls") > 0, F.round(F.col("runs_conceded") * 6 / F.col("legal_balls"), 2)))
             .withColumn("bowling_average",
                         F.when(F.col("wickets") > 0, F.round(F.col("runs_conceded") / F.col("wickets"), 2)))
             .withColumn("bowling_strike_rate",
                         F.when(F.col("wickets") > 0, F.round(F.col("legal_balls") / F.col("wickets"), 2))))

    rank_window = Window.orderBy(F.desc("wickets"), F.asc("economy_rate"))
    return (stats.withColumn("rank", F.rank().over(rank_window))
            .filter(F.col("rank") <= top_n)
            .select("rank", F.col("bowler").alias("player"), "matches", "overs", "legal_balls",
                    "runs_conceded", "wickets", "economy_rate", "bowling_average",
                    "bowling_strike_rate", "best_figures", "four_wicket_hauls",
                    "dot_balls", "wides", "no_balls")
            .orderBy("rank"))


# --------------------------------------------------------------------------
# Match summary (aggregate deliveries first, then join to matches)
# --------------------------------------------------------------------------
def match_summary(matches, balls):
    regular = balls.filter(F.col("is_super_over") == 0)
    innings = (regular.groupBy("match_id", "inning")
               .agg(F.first("batting_team").alias("batting_team"),
                    F.sum("total_runs").alias("runs"),
                    F.sum("is_dismissal").alias("wickets"),
                    F.sum("is_legal_ball").alias("legal_balls")))

    def innings_cols(number, prefix):
        return (innings.filter(F.col("inning") == number)
                .select("match_id",
                        F.col("batting_team").alias(f"{prefix}_team"),
                        F.col("runs").alias(f"{prefix}_runs"),
                        F.col("wickets").alias(f"{prefix}_wickets"),
                        F.concat_ws(".", (F.col("legal_balls") / 6).cast("int"),
                                    F.col("legal_balls") % 6).alias(f"{prefix}_overs")))

    match_totals = (regular.groupBy("match_id")
                    .agg(F.sum("total_runs").alias("total_runs"),
                         F.sum("is_dismissal").alias("total_wickets"),
                         F.sum("extra_runs").alias("total_extras"),
                         F.sum("is_four").alias("total_fours"),
                         F.sum("is_six").alias("total_sixes")))

    summary = (matches
               .join(innings_cols(1, "first_innings"), "match_id", "left")
               .join(innings_cols(2, "second_innings"), "match_id", "left")
               .join(match_totals, "match_id", "left")
               .fillna(0, subset=["total_runs", "total_wickets", "total_extras", "total_fours", "total_sixes"])
               .withColumn("toss_winner_won",
                           F.when(F.col("winner").isNull(), "N/A")
                            .when(F.col("toss_winner") == F.col("winner"), "Yes").otherwise("No"))
               .withColumn("margin",
                           F.when(F.col("result_type").isNotNull(),
                                  F.concat_ws(" ", "result_margin", "result_type"))))
    return summary.select(
        "match_id", "season", "date", "city", "venue", "team1", "team2",
        "toss_winner", "toss_decision", "first_innings_team", "first_innings_runs",
        "first_innings_wickets", "first_innings_overs", "second_innings_team",
        "second_innings_runs", "second_innings_wickets", "second_innings_overs",
        "total_runs", "total_wickets", "total_extras", "total_fours", "total_sixes",
        "result", "winner", "margin", "method", "super_over", "toss_winner_won",
        "player_of_match",
    ).orderBy("date", "match_id")


# --------------------------------------------------------------------------
# Stage 4: Spark SQL analytics on temporary views
# --------------------------------------------------------------------------
def register_views(matches, balls, summary):
    matches.createOrReplaceTempView("matches")
    balls.createOrReplaceTempView("deliveries")
    summary.createOrReplaceTempView("match_summary")
    # One row per team per match - the base for team and season analytics.
    team_matches = summary.selectExpr(
        "match_id", "season", "team1 AS team", "team2 AS opponent", "winner", "result", "toss_winner"
    ).unionByName(summary.selectExpr(
        "match_id", "season", "team2 AS team", "team1 AS opponent", "winner", "result", "toss_winner"
    ))
    team_matches.createOrReplaceTempView("team_matches")


TEAM_STATS_SQL = """
WITH results AS (
    SELECT team,
           COUNT(*)                                                     AS matches_played,
           SUM(CASE WHEN winner = team THEN 1 ELSE 0 END)               AS matches_won,
           SUM(CASE WHEN winner IS NOT NULL AND winner <> team THEN 1 ELSE 0 END) AS matches_lost,
           SUM(CASE WHEN result = 'tie' THEN 1 ELSE 0 END)              AS tied_matches,
           SUM(CASE WHEN winner IS NULL THEN 1 ELSE 0 END)              AS no_results,
           SUM(CASE WHEN toss_winner = team THEN 1 ELSE 0 END)          AS tosses_won,
           MIN(season)                                                  AS first_season,
           MAX(season)                                                  AS last_season
    FROM team_matches
    GROUP BY team
),
batting AS (
    SELECT batting_team AS team,
           SUM(total_runs)                     AS total_runs_scored,
           COUNT(DISTINCT match_id, inning)    AS innings_batted,
           SUM(is_six)                         AS total_sixes,
           SUM(is_four)                        AS total_fours
    FROM deliveries
    WHERE is_super_over = 0
    GROUP BY batting_team
)
SELECT r.team, r.matches_played, r.matches_won, r.matches_lost, r.tied_matches,
       r.no_results,
       ROUND(100.0 * r.matches_won / NULLIF(r.matches_played - r.no_results, 0), 2) AS win_percentage,
       r.tosses_won,
       b.total_runs_scored,
       ROUND(b.total_runs_scored / b.innings_batted, 2) AS avg_runs_per_innings,
       b.total_fours, b.total_sixes,
       r.first_season, r.last_season
FROM results r
LEFT JOIN batting b ON r.team = b.team
ORDER BY win_percentage DESC, matches_won DESC
"""

SEASON_STATS_SQL = """
WITH season_matches AS (
    SELECT season,
           COUNT(*)                                         AS matches_played,
           SUM(CASE WHEN total_runs > 0 THEN 1 ELSE 0 END)  AS matches_with_play,
           SUM(total_runs)                                  AS total_runs,
           SUM(total_wickets)                               AS total_wickets,
           SUM(total_fours)                                 AS total_fours,
           SUM(total_sixes)                                 AS total_sixes,
           SUM(CASE WHEN result = 'tie' THEN 1 ELSE 0 END)  AS tied_matches,
           ROUND(AVG(first_innings_runs), 2)                AS avg_first_innings_score,
           MAX(GREATEST(first_innings_runs, second_innings_runs)) AS highest_team_total,
           ROUND(100.0 * SUM(CASE WHEN toss_decision = 'field' THEN 1 ELSE 0 END) / COUNT(*), 2) AS toss_field_first_pct
    FROM match_summary
    GROUP BY season
),
champions AS (
    -- the season's final is the last match of the season with a winner
    SELECT season, winner AS champion
    FROM (SELECT season, winner,
                 ROW_NUMBER() OVER (PARTITION BY season ORDER BY date DESC, match_id DESC) AS rn
          FROM match_summary
          WHERE winner IS NOT NULL) t
    WHERE rn = 1
)
SELECT s.season, s.matches_played, s.total_runs,
       ROUND(s.total_runs / NULLIF(s.matches_with_play, 0), 2) AS avg_runs_per_match,
       s.avg_first_innings_score, s.highest_team_total, s.total_wickets,
       ROUND(s.total_wickets / NULLIF(s.matches_with_play, 0), 2) AS avg_wickets_per_match,
       s.total_fours, s.total_sixes, s.tied_matches, s.toss_field_first_pct,
       c.champion AS final_winner
FROM season_matches s
LEFT JOIN champions c ON s.season = c.season
ORDER BY s.season
"""

SEASON_TEAM_SQL = """
WITH perf AS (
    SELECT tm.season, tm.team,
           COUNT(*)                                                  AS matches_played,
           SUM(CASE WHEN tm.winner = tm.team THEN 1 ELSE 0 END)      AS matches_won,
           SUM(CASE WHEN tm.winner IS NULL THEN 1 ELSE 0 END)        AS no_results
    FROM team_matches tm
    GROUP BY tm.season, tm.team
),
runs AS (
    SELECT season, batting_team AS team, SUM(total_runs) AS runs_scored
    FROM deliveries
    WHERE is_super_over = 0
    GROUP BY season, batting_team
)
SELECT p.season, p.team, p.matches_played, p.matches_won,
       p.matches_played - p.matches_won - p.no_results AS matches_lost_or_tied,
       ROUND(100.0 * p.matches_won / NULLIF(p.matches_played - p.no_results, 0), 2) AS win_percentage,
       r.runs_scored,
       RANK() OVER (PARTITION BY p.season ORDER BY p.matches_won DESC,
                    p.matches_won / NULLIF(p.matches_played, 0) DESC) AS season_rank
FROM perf p
LEFT JOIN runs r ON p.season = r.season AND p.team = r.team
ORDER BY p.season, season_rank, p.team
"""

TOSS_SQL = """
SELECT toss_decision,
       COUNT(*)                                                         AS matches,
       SUM(CASE WHEN toss_winner_won = 'Yes' THEN 1 ELSE 0 END)         AS toss_winner_won,
       SUM(CASE WHEN toss_winner_won = 'No' THEN 1 ELSE 0 END)          AS toss_winner_lost,
       ROUND(100.0 * SUM(CASE WHEN toss_winner_won = 'Yes' THEN 1 ELSE 0 END)
             / NULLIF(SUM(CASE WHEN toss_winner_won <> 'N/A' THEN 1 ELSE 0 END), 0), 2) AS toss_winner_win_pct
FROM match_summary
WHERE toss_decision IS NOT NULL
GROUP BY toss_decision
ORDER BY toss_decision
"""

# Shown on the console as extra insight (not exported).
TOP_VENUES_SQL = """
SELECT m.venue, COUNT(DISTINCT m.match_id) AS matches,
       ROUND(AVG(s.first_innings_runs), 1) AS avg_first_innings_score
FROM matches m
JOIN match_summary s ON m.match_id = s.match_id
WHERE s.first_innings_runs IS NOT NULL
GROUP BY m.venue
HAVING COUNT(DISTINCT m.match_id) >= 20
ORDER BY avg_first_innings_score DESC
LIMIT 5
"""


def run_all(spark, matches, deliveries):
    """Build every analytics table. Returns {output_name: DataFrame}."""
    log.info("Stage 3: building ball-by-ball table (delivery features + match join)")
    balls = build_ball_by_ball(matches, deliveries).cache()

    summary = match_summary(matches, balls).cache()
    log.info("Stage 4: registering temporary views and running Spark SQL")
    register_views(matches, balls, summary)

    results = {
        "top_batsmen": batting_stats(balls),
        "top_bowlers": bowling_stats(balls),
        "team_stats": spark.sql(TEAM_STATS_SQL),
        "season_stats": spark.sql(SEASON_STATS_SQL),
        "match_summary": summary,
        "season_team_performance": spark.sql(SEASON_TEAM_SQL),
        "toss_analysis": spark.sql(TOSS_SQL),
    }
    log.info("Top venues by average first-innings score (Spark SQL, min 20 matches):")
    spark.sql(TOP_VENUES_SQL).show(truncate=False)
    return results, balls
