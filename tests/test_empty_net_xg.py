import csv
import io
import os
import sys

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from export_utils import generate_pbp_csv


def _base_game():
    return {
        "game_id": "9999",
        "home_team": "Seattle Torrent",
        "away_team": "Vancouver Goldeneyes",
        "home_team_id": "8",
        "away_team_id": "9",
        "season_year": "2025/2026",
        "season_state": "Regular Season",
        "full_date": "2026-04-18",
    }


def _teams_meta():
    return {
        "name_to_code": {"Seattle Torrent": "SEA", "Vancouver Goldeneyes": "VAN"},
        "code_to_name": {"SEA": "Seattle Torrent", "VAN": "Vancouver Goldeneyes"},
    }


def _gc(period: int, time_str: str, team_id: str, coming_in=None, going_out=None):
    return {
        "event": "goalie_change",
        "details": {
            "goalieComingIn": coming_in,
            "goalieGoingOut": going_out,
            "team_id": str(team_id),
            "period": {"id": str(period), "shortName": str(period)},
            "time": time_str,
        },
    }


def _shot(period: int, time_str: str, shooter_team_id: str, goalie: dict, x: int = 180, y: int = 42):
    return {
        "event": "shot",
        "details": {
            "shooterTeamId": str(shooter_team_id),
            "shooter": {"id": 1001, "firstName": "Test", "lastName": "Shooter", "jerseyNumber": 10},
            "goalie": goalie,
            "period": {"id": str(period), "shortName": str(period)},
            "time": time_str,
            "xLocation": x,
            "yLocation": y,
            "properties": {},
        },
    }


def _parse_rows(csv_text: str):
    return list(csv.DictReader(io.StringIO(csv_text)))


def test_goalie_substitution_in_before_out_does_not_trigger_empty_net():
    """Regression test for Game 320 bug: HockeyTech emits IN (backup) before OUT (starter)
    at the same timestamp during a goalie swap. Neither team should be marked empty net."""
    g_masch = {"id": 59, "firstName": "Emerance", "lastName": "Maschmeyer", "jerseyNumber": 38}
    g_camp = {"id": 64, "firstName": "Kristen", "lastName": "Campbell", "jerseyNumber": 50}
    g_jack = {"id": 134, "firstName": "Carly", "lastName": "Jackson", "jerseyNumber": 70}

    pbp = [
        _gc(1, "0:00", "9", coming_in=g_masch),
        _gc(1, "0:00", "8", coming_in=g_jack),
        _shot(1, "5:00", "8", g_masch),
        # Start of Period 2: goalie swap emitted IN before OUT
        _gc(2, "0:00", "9", coming_in=g_camp),
        _gc(2, "0:00", "9", going_out=g_masch),
        _shot(2, "3:00", "8", g_camp),
        _shot(2, "4:00", "9", g_jack),
        # Late Period 3: Vancouver actually pulls Campbell for extra attacker
        _gc(3, "18:30", "9", going_out=g_camp),
        _shot(3, "18:50", "8", g_camp),
        # Campbell returns
        _gc(3, "19:10", "9", coming_in=g_camp),
        _shot(3, "19:30", "8", g_camp),
    ]

    rows = _parse_rows(generate_pbp_csv(_base_game(), pbp, {}, _teams_meta()))
    assert len(rows) == 5

    # P1 shot: normal 5v5
    assert rows[0]["strength"] == "5v5"
    assert rows[0]["goalie_name"] == "Emerance Maschmeyer"
    assert float(rows[0]["xG"]) < 1.0

    # P2 shots after goalie swap: MUST be 5v5 (not ENA/ENF), goalie preserved, xG < 1.0
    assert rows[1]["strength"] == "5v5"
    assert rows[1]["goalie_name"] == "Kristen Campbell"
    assert rows[1]["g_no"] == "50"
    assert float(rows[1]["xG"]) < 1.0

    assert rows[2]["strength"] == "5v5"
    assert rows[2]["goalie_name"] == "Carly Jackson"
    assert float(rows[2]["xG"]) < 1.0

    # P3 shot while Campbell is actually pulled: MUST be ENA, xG = 1.0000, goalie cleared
    assert rows[3]["strength"] == "ENA"
    assert rows[3]["goalie_name"] == ""
    assert rows[3]["xG"] == "1.0000"

    # P3 shot after Campbell returns: back to 5v5
    assert rows[4]["strength"] == "5v5"
    assert rows[4]["goalie_name"] == "Kristen Campbell"
    assert float(rows[4]["xG"]) < 1.0


def test_goalie_substitution_out_before_in_stays_not_empty():
    g_a = {"id": 10, "firstName": "Goalie", "lastName": "Alpha", "jerseyNumber": 1}
    g_b = {"id": 20, "firstName": "Goalie", "lastName": "Beta", "jerseyNumber": 30}
    g_h = {"id": 30, "firstName": "Goalie", "lastName": "Home", "jerseyNumber": 31}

    pbp = [
        _gc(1, "0:00", "9", coming_in=g_a),
        _gc(1, "0:00", "8", coming_in=g_h),
        _gc(2, "10:00", "9", going_out=g_a),
        _gc(2, "10:00", "9", coming_in=g_b),
        _shot(2, "10:30", "8", g_b),
    ]

    rows = _parse_rows(generate_pbp_csv(_base_game(), pbp, {}, _teams_meta()))
    assert len(rows) == 1
    assert rows[0]["strength"] == "5v5"
    assert rows[0]["goalie_name"] == "Goalie Beta"
    assert float(rows[0]["xG"]) < 1.0


def test_explicit_empty_net_flag_on_goal_still_sets_ena():
    g_a = {"id": 10, "firstName": "Goalie", "lastName": "Alpha", "jerseyNumber": 1}
    g_h = {"id": 30, "firstName": "Goalie", "lastName": "Home", "jerseyNumber": 31}

    pbp = [
        _gc(1, "0:00", "9", coming_in=g_a),
        _gc(1, "0:00", "8", coming_in=g_h),
        {
            "event": "goal",
            "details": {
                "team": {"id": "8"},
                "scoredBy": {"id": 1001, "firstName": "Test", "lastName": "Scorer", "jerseyNumber": 10},
                "assists": [],
                "period": {"id": "3", "shortName": "3"},
                "time": "19:45",
                "xLocation": 170,
                "yLocation": 42,
                "properties": {"isEmptyNet": 1},
            },
        },
    ]

    rows = _parse_rows(generate_pbp_csv(_base_game(), pbp, {}, _teams_meta()))
    assert len(rows) == 1
    assert rows[0]["strength"] == "ENA"
    assert rows[0]["xG"] == "1.0000"
    assert rows[0]["goalie_name"] == ""
