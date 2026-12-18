"""Fallback: generate SIMULATED IPL-style data when real data cannot be downloaded.

The output uses exactly the same columns as the real data, so the rest of the
pipeline works unchanged. Every match is simulated ball by ball, so scores,
wickets, extras and results are consistent with the deliveries.
Run directly:  python -m src.sample_data <output_folder>
"""
import csv
import random
import sys
from datetime import date, timedelta
from pathlib import Path

from src.ingestion import DELIVERY_COLUMNS, MATCH_COLUMNS

TEAMS = {
    "Chennai Super Kings": ("Chennai", "MA Chidambaram Stadium"),
    "Mumbai Indians": ("Mumbai", "Wankhede Stadium"),
    "Kolkata Knight Riders": ("Kolkata", "Eden Gardens"),
    "Royal Challengers Bengaluru": ("Bengaluru", "M Chinnaswamy Stadium"),
    "Delhi Capitals": ("Delhi", "Arun Jaitley Stadium"),
    "Punjab Kings": ("Mohali", "Punjab Cricket Association Stadium"),
    "Rajasthan Royals": ("Jaipur", "Sawai Mansingh Stadium"),
    "Sunrisers Hyderabad": ("Hyderabad", "Rajiv Gandhi International Stadium"),
}
SEASONS = [2019, 2020, 2021, 2022, 2023]
FIRST = ["A", "R", "S", "V", "M", "K", "D", "P", "J", "H", "N", "T"]
LAST = ["Sharma", "Kumar", "Singh", "Patel", "Iyer", "Reddy", "Yadav", "Rao",
        "Gill", "Pandya", "Khan", "Nair", "Chahar", "Jadeja", "Thakur", "Pant",
        "Samson", "Dhawan", "Rahane", "Bumrah", "Shami", "Siraj", "Kishan", "Hooda"]

# (outcome, probability) for one legal ball
BALL_OUTCOMES = [(0, 0.36), (1, 0.33), (2, 0.08), (3, 0.01), (4, 0.11), (6, 0.05), ("W", 0.06)]
DISMISSALS = [("caught", 0.62), ("bowled", 0.15), ("lbw", 0.08), ("run out", 0.09),
              ("stumped", 0.04), ("caught and bowled", 0.015), ("hit wicket", 0.005)]


def _pick(rng, options):
    values, weights = zip(*options)
    return rng.choices(values, weights=weights)[0]


def _make_squads(rng):
    used, squads = set(), {}
    for team in TEAMS:
        squad = []
        while len(squad) < 11:
            name = f"{rng.choice(FIRST)}{rng.choice(FIRST)} {rng.choice(LAST)}"
            if name not in used:
                used.add(name)
                squad.append(name)
        squads[team] = squad  # 0-5 batters, 6 all-rounder, 7-10 bowlers
    return squads


def _simulate_innings(rng, match_id, inning, bat_team, bowl_team, squads, target, rows):
    batters = squads[bat_team]
    bowlers = squads[bowl_team][6:11]  # 5 bowlers, max 4 overs each
    striker, non_striker, next_in = 0, 1, 2
    runs = wickets = 0
    overs_left = {b: 4 for b in bowlers}
    last_bowler = None
    for over in range(20):
        options = [b for b in bowlers if overs_left[b] > 0 and b != last_bowler]
        bowler = rng.choice(options or [b for b in bowlers if overs_left[b] > 0])
        overs_left[bowler] -= 1
        last_bowler = bowler
        legal = seq = 0
        while legal < 6:
            seq += 1
            wide = noball = bye = legbye = bat_runs = 0
            kind = dismissed = fielder = ""
            r = rng.random()
            if r < 0.035:
                wide = 1 + (1 if rng.random() < 0.05 else 0)
            elif r < 0.045:
                noball = 1
                bat_runs = _pick(rng, BALL_OUTCOMES[:6])
            elif r < 0.06:
                if rng.random() < 0.5:
                    bye = 1
                else:
                    legbye = 1
            else:
                outcome = _pick(rng, BALL_OUTCOMES)
                if outcome == "W":
                    kind = _pick(rng, DISMISSALS)
                    dismissed = batters[striker]
                    if kind == "run out" and rng.random() < 0.3:
                        dismissed = batters[non_striker]
                    if kind in ("caught", "run out", "stumped"):
                        fielder = rng.choice(squads[bowl_team])
                else:
                    bat_runs = outcome
            if not (wide or noball):
                legal += 1
            extras = wide + noball + bye + legbye
            total = bat_runs + extras
            runs += total
            rows.append([match_id, inning, over, seq, bat_team, bowl_team,
                         batters[striker], batters[non_striker], bowler, bat_runs,
                         extras, wide, noball, bye, legbye, 0, total, 0,
                         1 if kind else 0, kind, dismissed, fielder])
            if kind:
                wickets += 1
                if wickets == 10:
                    return runs, wickets
                if dismissed == batters[striker]:
                    striker = next_in
                else:
                    non_striker = next_in
                next_in += 1
            if (bat_runs + bye + legbye) % 2 == 1:
                striker, non_striker = non_striker, striker
            if target is not None and runs >= target:
                return runs, wickets
        striker, non_striker = non_striker, striker
    return runs, wickets


def generate_sample_data(matches_path, deliveries_path, seed=42):
    rng = random.Random(seed)
    squads = _make_squads(rng)
    teams = list(TEAMS)
    match_rows, delivery_rows = [], []
    match_id = 900000
    for season in SEASONS:
        day = date(season, 3, 25)
        fixtures = [(h, a) for h in teams for a in teams if h != a]  # home and away
        rng.shuffle(fixtures)
        for home, away in fixtures:
            match_id += 1
            day += timedelta(days=rng.choice([0, 1]))
            city, venue = TEAMS[home]
            toss_winner = rng.choice([home, away])
            decision = "field" if rng.random() < 0.6 else "bat"
            other = away if toss_winner == home else home
            bat_first = toss_winner if decision == "bat" else other
            bat_second = other if bat_first == toss_winner else toss_winner

            r1, _ = _simulate_innings(rng, match_id, 1, bat_first, bat_second, squads, None, delivery_rows)
            r2, w2 = _simulate_innings(rng, match_id, 2, bat_second, bat_first, squads, r1 + 1, delivery_rows)
            if r2 > r1:
                winner, result, margin, mtype = bat_second, "normal", 10 - w2, "wickets"
            elif r1 > r2:
                winner, result, margin, mtype = bat_first, "normal", r1 - r2, "runs"
            else:
                winner, result, margin, mtype = rng.choice([home, away]), "tie", "", ""
            pom = rng.choice(squads[winner])
            match_rows.append([match_id, season, day.isoformat(), city, venue, home, away,
                               toss_winner, decision, winner, result, margin, mtype, "",
                               "Y" if result == "tie" else "N", pom])

    for path, header, rows in ((matches_path, MATCH_COLUMNS, match_rows),
                               (deliveries_path, DELIVERY_COLUMNS, delivery_rows)):
        tmp = Path(path).with_suffix(".tmp")
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(rows)
        tmp.replace(path)
    print(f"Generated SIMULATED data: {len(match_rows)} matches, {len(delivery_rows)} deliveries")


if __name__ == "__main__":
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("data")
    out.mkdir(parents=True, exist_ok=True)
    generate_sample_data(out / "matches.csv", out / "deliveries.csv")
