"""Standalone PWHL HockeyTech API client for offline/daily export scripts.

Extracted from the retired Flask app so `scripts/export_all_csvs.py` and
`.github/workflows/daily_export.yml` can fetch schedule, game summary, and
play-by-play feeds directly without any web framework dependency.
"""
from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any, Dict, List

import requests

_MONTH_NAMES = [
    "", "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
]
_MONTH_NUM = {name: i for i, name in enumerate(_MONTH_NAMES) if name}
_DAY_NAMES = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def _parse_schedule_date(date_str: str, year: int) -> datetime | None:
    """Parse HockeyTech's 'Mon, Jan 01' (no year) into a datetime."""
    try:
        parts = str(date_str).replace(",", " ").split()
        if len(parts) < 3:
            return None
        month = _MONTH_NUM.get(parts[1].strip()[:3].title())
        day = int(parts[2])
        if not month:
            return None
        return datetime(year, month, day)
    except (ValueError, TypeError, IndexError):
        return None


def _format_schedule_date(value: datetime) -> str:
    return f"{_DAY_NAMES[value.weekday()]}, {_MONTH_NAMES[value.month]} {value.day:02d}"


class PWHLDataAPI:
    _FALLBACK_SEASON_INFO = {
        1: {"year": "2023/2024", "state": "Regular Season"},
        2: {"year": "2023/2024", "state": "Preseason"},
        3: {"year": "2023/2024", "state": "Playoffs"},
        4: {"year": "2024/2025", "state": "Preseason"},
        5: {"year": "2024/2025", "state": "Regular Season"},
        6: {"year": "2024/2025", "state": "Playoffs"},
        7: {"year": "2025/2026", "state": "Preseason"},
        8: {"year": "2025/2026", "state": "Regular Season"},
        9: {"year": "2025/2026", "state": "Playoffs"},
    }

    def __init__(self) -> None:
        self.api_base_url = "https://lscluster.hockeytech.com/feed/index.php"
        self.api_key = "446521baf8c38984"
        self.client_code = "pwhl"

        self.season_mapping = {
            "2023/2024": {"Regular Season": 1, "Playoffs": 3},
            "2024/2025": {"Regular Season": 5, "Playoffs": 6},
            "2025/2026": {"Regular Season": 8, "Playoffs": 9},
            "2026/2027": {"Regular Season": 11},
        }
        self.all_seasons = [1, 3, 5, 6, 8, 9, 11]
        self.season_years = ["2023/2024", "2024/2025", "2025/2026", "2026/2027"]
        self.season_states = ["Regular Season", "Playoffs"]
        self.city_to_full_name: Dict[str, str] = {}
        self.teams = self.load_team_data()

    @staticmethod
    def _parse_year_from_name(name: str) -> str:
        m = re.search(r"(\d{4})-(\d{2})", name)
        if m:
            start = int(m.group(1))
            end_short = int(m.group(2))
            end_full = start // 100 * 100 + end_short
            return f"{start}/{end_full}"
        m = re.search(r"(\d{4})", name)
        if m:
            yr = int(m.group(1))
            return f"{yr - 1}/{yr}"
        return "Unknown"

    def load_team_data(self) -> Dict[str, Dict[str, Any]]:
        """Load team metadata from Supabase `pwhl_teams`."""
        teams: Dict[str, Dict[str, Any]] = {}
        city_to_full_name: Dict[str, str] = {}

        try:
            from supabase_utils import fetch_teams

            rows = fetch_teams()
        except Exception as e:
            print(f"Error loading team data from Supabase pwhl_teams: {e}")
            rows = []

        for row in rows:
            name = (row.get("name") or "").strip()
            if not name:
                continue
            teams[name] = {
                "id": str(row.get("id") or ""),
                "name": name,
                "nickname": row.get("nickname") or "",
                "team_code": row.get("team_code") or "",
                "logo": row.get("logo") or "",
                "color": row.get("color") or "",
            }
            if name.startswith("New York"):
                city_name = "New York"
            elif name.startswith("San Jose"):
                city_name = "San Jose"
            elif name.startswith("Montréal") or name.startswith("Montreal"):
                city_to_full_name["Montreal"] = name
                city_to_full_name["Montréal"] = name
                city_name = "Montréal"
            else:
                parts = name.split(" ")
                if parts[0] == "PWHL" and len(parts) > 1:
                    city_name = parts[1]
                else:
                    city_name = parts[0]
            city_to_full_name[city_name] = name
            city_to_full_name[name] = name

        self.city_to_full_name = city_to_full_name
        return teams

    def fetch_schedule_data(self, season: int) -> List[Dict[str, Any]]:
        params = {
            "feed": "statviewfeed",
            "view": "schedule",
            "team": -1,
            "season": season,
            "month": -1,
            "location": "homeaway",
            "key": self.api_key,
            "client_code": self.client_code,
            "site_id": 0,
            "league_id": 1,
            "conference_id": -1,
            "division_id": -1,
            "lang": "en",
        }
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
        try:
            response = requests.get(self.api_base_url, params=params, headers=headers, timeout=30)
            response.raise_for_status()
            raw_data = response.text.strip()
            if raw_data.startswith("(") and raw_data.endswith(")"):
                raw_data = raw_data[1:-1]
            data = json.loads(raw_data)
            if isinstance(data, list) and len(data) > 0 and "sections" in data[0]:
                sections = data[0]["sections"]
                if sections and len(sections) > 0 and "data" in sections[0]:
                    return sections[0]["data"]
            return []
        except Exception as e:
            print(f"Error fetching schedule data for season {season}: {e}")
            return []

    def parse_games_data(self, games_data: List[Dict[str, Any]], season: int) -> List[Dict[str, Any]]:
        parsed_games: List[Dict[str, Any]] = []
        for game in games_data:
            row = game.get("row", {})
            season_state = "Playoffs" if season in (3, 6, 9) else "Regular Season"
            if season in (1, 3):
                season_year = "2023/2024"
            elif season in (5, 6):
                season_year = "2024/2025"
            elif season in (8, 9):
                season_year = "2025/2026"
            elif season in (11,):
                season_year = "2026/2027"
            else:
                season_year = "Unknown"

            date_str = row.get("date_with_day", "")
            try:
                if date_str:
                    is_spring = any(m in date_str for m in ("Jan", "Feb", "Mar", "Apr", "May", "Jun"))
                    if season_year == "2023/2024":
                        year = 2024 if is_spring else 2023
                    elif season_year == "2024/2025":
                        year = 2025 if is_spring else 2024
                    elif season_year == "2025/2026":
                        year = 2026 if is_spring else 2025
                    elif season_year == "2026/2027":
                        year = 2027 if is_spring else 2026
                    else:
                        year = datetime.now().year
                    date_parsed = _parse_schedule_date(date_str, year)
                    if date_parsed is not None:
                        formatted_date = _format_schedule_date(date_parsed)
                        full_date = date_parsed.strftime("%Y-%m-%d")
                    else:
                        formatted_date = "TBD"
                        full_date = ""
                else:
                    formatted_date = "TBD"
                    full_date = ""
                    date_parsed = None
            except Exception:
                formatted_date = "TBD"
                full_date = ""
                date_parsed = None

            away_team_city = row.get("visiting_team_city", "")
            home_team_city = row.get("home_team_city", "")
            away_team_full_name = self.city_to_full_name.get(away_team_city, away_team_city)
            home_team_full_name = self.city_to_full_name.get(home_team_city, home_team_city)

            away_team_logo = self.teams.get(away_team_full_name, {}).get("logo", "")
            home_team_logo = self.teams.get(home_team_full_name, {}).get("logo", "")

            away_team_id_val = row.get("visiting_team_id", "")
            home_team_id_val = row.get("home_team_id", "")
            if not away_team_id_val and away_team_full_name in self.teams:
                away_team_id_val = str(self.teams[away_team_full_name].get("id") or "")
            if not home_team_id_val and home_team_full_name in self.teams:
                home_team_id_val = str(self.teams[home_team_full_name].get("id") or "")

            parsed_games.append({
                "date": formatted_date,
                "full_date": full_date,
                "date_obj": date_parsed,
                "season_year": season_year,
                "season_state": season_state,
                "away_team": away_team_full_name,
                "home_team": home_team_full_name,
                "away_team_id": away_team_id_val,
                "home_team_id": home_team_id_val,
                "away_team_city": away_team_city,
                "home_team_city": home_team_city,
                "away_team_logo": away_team_logo,
                "home_team_logo": home_team_logo,
                "status": row.get("game_status", ""),
                "away_score": row.get("visiting_goal_count", ""),
                "home_score": row.get("home_goal_count", ""),
                "game_id": row.get("game_id", ""),
                "venue": row.get("venue_name", ""),
            })
        return parsed_games

    def fetch_game_summary(self, game_id: int | str) -> Dict[str, Any] | None:
        params = {
            "feed": "statviewfeed",
            "view": "gameSummary",
            "game_id": game_id,
            "key": self.api_key,
            "site_id": 0,
            "client_code": self.client_code,
            "lang": "en",
            "league_id": "",
        }
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
        try:
            response = requests.get(self.api_base_url, params=params, headers=headers, timeout=30)
            response.raise_for_status()
            raw_data = response.text.strip()
            if raw_data.startswith("(") and raw_data.endswith(")"):
                raw_data = raw_data[1:-1]
            return self.process_game_summary_data(json.loads(raw_data))
        except Exception as e:
            print(f"Error fetching game summary for game {game_id}: {e}")
            return None

    def process_game_summary_data(self, data: Any) -> Any:
        if not data or not isinstance(data, dict):
            return data
        processed: Dict[str, Any] = {}
        for side, fallback_name in (("homeTeam", "Home Team"), ("visitingTeam", "Visiting Team")):
            team = data.get(side)
            if not isinstance(team, dict):
                continue
            processed[side] = {
                "name": team.get("name", fallback_name),
                "goalies": [
                    p for g in (team.get("goalies") or [])
                    if isinstance(g, dict) and (p := self.expand_player_data(g))
                ],
                "skaters": [
                    p for s in (team.get("skaters") or [])
                    if isinstance(s, dict) and (p := self.expand_player_data(s))
                ],
            }
        return processed

    @staticmethod
    def expand_player_data(player: Dict[str, Any]) -> Dict[str, Any] | None:
        if not isinstance(player, dict):
            return None
        expanded: Dict[str, Any] = {}
        if isinstance(player.get("info"), dict):
            info = player["info"]
            expanded.update({
                "name": f"{info.get('firstName', '')} {info.get('lastName', '')}".strip(),
                "jersey": info.get("jerseyNumber", ""),
                "position": info.get("position", ""),
                "birthDate": info.get("birthDate", ""),
                "playerImageURL": info.get("playerImageURL", ""),
            })
        if isinstance(player.get("stats"), dict):
            expanded["stats"] = player["stats"]
        return expanded if expanded else None

    def fetch_play_by_play(self, game_id: int | str) -> Any:
        params = {
            "feed": "statviewfeed",
            "view": "gameCenterPlayByPlay",
            "game_id": game_id,
            "key": self.api_key,
            "site_id": 0,
            "client_code": self.client_code,
            "lang": "en",
            "league_id": "",
        }
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        }
        try:
            response = requests.get(self.api_base_url, params=params, headers=headers, timeout=30)
            response.raise_for_status()
            raw_data = response.text.strip()
            if raw_data.startswith("(") and raw_data.endswith(")"):
                raw_data = raw_data[1:-1]
            return json.loads(raw_data)
        except Exception as e:
            print(f"Error fetching play-by-play for game {game_id}: {e}")
            return None
