"""Shared paths and constants for the pipeline."""
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_DIR / "data"
OUTPUT_DIR = PROJECT_DIR / "output"

MATCHES_CSV = DATA_DIR / "matches.csv"
DELIVERIES_CSV = DATA_DIR / "deliveries.csv"
DATA_SOURCE_FILE = DATA_DIR / "DATA_SOURCE.txt"

# Real ball-by-ball IPL data published by Cricsheet (https://cricsheet.org)
CRICSHEET_IPL_URL = "https://cricsheet.org/downloads/ipl_csv2.zip"

# Dismissals credited to the bowler. Run outs, retired hurt/out and
# obstructing the field are NOT bowler wickets.
BOWLER_WICKET_KINDS = [
    "bowled",
    "caught",
    "caught and bowled",
    "lbw",
    "stumped",
    "hit wicket",
]

# Not a real dismissal: the batter can come back, so it is not an "out"
# for batting average purposes.
NOT_OUT_KINDS = ["retired hurt"]

# Franchises that were renamed. Old names are mapped to the current name so a
# franchise's history is counted together. (Deccan Chargers and Sunrisers
# Hyderabad are different franchises, so they are NOT merged.)
TEAM_NAME_MAP = {
    "Delhi Daredevils": "Delhi Capitals",
    "Kings XI Punjab": "Punjab Kings",
    "Royal Challengers Bangalore": "Royal Challengers Bengaluru",
    "Rising Pune Supergiants": "Rising Pune Supergiant",
}
