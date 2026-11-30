"""Unified Game Page API blueprint (`game_page_bp`) for `/game/<game_id>`.

Provides `GET /api/game/<int:game_id>/bundle`:
1. Fetches from Supabase (`pwhl_pbp`, `pwhl_lineups`, `pwhl_tracked_games`,
   `pwhl_zone_time_players`, `pwhl_shifts`) in parallel whenever the game
   exists in Supabase (`source = "supabase"`).
2. Falls back transparently to the live PWHL HockeyTech API
   (`data_api.fetch_game_summary`, `data_api.fetch_play_by_play`, cached
   schedule metadata) whenever the game has not yet been ingested into Supabase
   (`source = "live_api"`), or when `?force_live=1` is requested for testing.

Normalizes both sources into a single consistent JSON payload (`meta`,
`lineups`, `events`, `shifts`, `shift_toi`) with tracked line combinations
(`F1`–`F4`, `D1`–`D3`, `G1`–`G2`) when available and `Goalies`/`Defenders`/
`Forwards` fallback otherwise.
"""
from __future__ import annotations

import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from flask import Blueprint, jsonify, request

from line_tool_api import _extract_yt_id, _load_supabase_creds, _load_teams, _norm_name
from player_pages_api import (
    _safe_float,
    _sb_fetch_all,
    _shift_bucket,
)

game_page_bp = Blueprint("game_page", __name__)

_REPO_ROOT = os.path.dirname(os.path.abspath(__file__))
_ZONES_PATH = os.path.join(_REPO_ROOT, "static", "zones.json")

_PLAYERS_TTL = 600.0
_PLAYERS_LOCK = threading.Lock()
_PLAYERS_CACHE: dict[str, Any] = {}
_PLAYERS_TS: float = 0.0

_ZONES_LOCK = threading.Lock()
_ZONES_POLYGONS: list[tuple[str, list[list[float]]]] | None = None

_BUNDLE_CACHE_LOCK = threading.Lock()
_BUNDLE_CACHE: dict[tuple[int, bool], tuple[float, float, dict[str, Any]]] = {}
_BUNDLE_TTL_FINAL = 600.0  # 10 min for completed Supabase games
_BUNDLE_TTL_LIVE = 20.0    # 20 s for live / in-progress games
_BUNDLE_CACHE_MAX = 150

_PP_STRENGTHS = {"5v4", "5v3", "4v3"}
_SH_STRENGTHS = {"4v5", "3v5", "3v4"}
_FWD_POS = {"C", "LW", "RW", "F", "L", "R"}
_DEF_POS = {"LD", "RD", "D"}
_POS_ORDER_FWD = {"LW": 0, "L": 0, "C": 1, "F": 2, "RW": 3, "R": 3}
_POS_ORDER_DEF = {"LD": 0, "D": 1, "RD": 2}


def _team_directories() -> tuple[dict[str, dict[str, str]], dict[str, str], dict[str, str]]:
    """Return (by_norm_name, code_to_name, id_to_name) from Teams.csv."""
    rows = _load_teams()
    by_norm: dict[str, dict[str, str]] = {}
    code_to_name: dict[str, str] = {}
    id_to_name: dict[str, str] = {}
    for r in rows:
        name = str(r.get("name") or "").strip()
        code = str(r.get("code") or "").strip().upper()
        tid = str(r.get("id") or "").strip()
        rec = {
            "id": tid,
            "code": code,
            "name": name,
            "logo": str(r.get("logo") or "").strip(),
            "color": str(r.get("color") or "#8E7CD6").strip(),
        }
        if name:
            by_norm[_norm_name(name)] = rec
        if code and name:
            code_to_name[code] = name
        if tid and name:
            id_to_name[tid] = name
    # Common historical / city aliases
    aliases = {
        "montreal": "Montréal Victoire",
        "montreal victoire": "Montréal Victoire",
        "pwhl boston": "Boston Fleet",
        "pwhl minnesota": "Minnesota Frost",
        "pwhl montreal": "Montréal Victoire",
        "pwhl new york": "New York Sirens",
        "pwhl ottawa": "Ottawa Charge",
        "pwhl toronto": "Toronto Sceptres",
        "pwhl seattle": "Seattle Torrent",
        "pwhl vancouver": "Vancouver Goldeneyes",
    }
    for alias, canon in aliases.items():
        if _norm_name(canon) in by_norm:
            by_norm[_norm_name(alias)] = by_norm[_norm_name(canon)]
    return by_norm, code_to_name, id_to_name


def _resolve_team(
    raw: Any,
    by_norm: dict[str, dict[str, str]],
    code_to_name: dict[str, str],
    id_to_name: dict[str, str],
) -> tuple[str, str, str]:
    """Return (full_name, code, logo) for any raw team identifier/name/code."""
    s = str(raw or "").strip()
    if not s:
        return "", "", ""
    up = s.upper()
    if up in code_to_name:
        rec = by_norm.get(_norm_name(code_to_name[up]), {})
        return rec.get("name", code_to_name[up]), up, rec.get("logo", "")
    if s in id_to_name:
        rec = by_norm.get(_norm_name(id_to_name[s]), {})
        return rec.get("name", id_to_name[s]), rec.get("code", ""), rec.get("logo", "")
    rec = by_norm.get(_norm_name(s))
    if rec:
        return rec.get("name", s), rec.get("code", ""), rec.get("logo", "")
    # Partial city match fallback
    ns = _norm_name(s)
    for k, rec in by_norm.items():
        if ns and (ns == k or k.startswith(ns + " ") or ns in k):
            return rec.get("name", s), rec.get("code", ""), rec.get("logo", "")
    return s, s[:3].upper(), ""


def _load_players_dir() -> dict[str, Any]:
    """Load & TTL-cache `pwhl_players` keyed by player_id and normalized name."""
    global _PLAYERS_CACHE, _PLAYERS_TS
    now = time.time()
    with _PLAYERS_LOCK:
        if _PLAYERS_CACHE and (now - _PLAYERS_TS) < _PLAYERS_TTL:
            return _PLAYERS_CACHE

    url, key = _load_supabase_creds()
    by_id: dict[str, dict[str, Any]] = {}
    by_norm: dict[str, dict[str, Any]] = {}
    try:
        rows = _sb_fetch_all(
            url,
            key,
            "pwhl_players",
            {"select": "player_id,name,jersey_number,position,team_id"},
        )
        for r in rows:
            pid = r.get("player_id")
            pid_s = str(pid).strip() if pid is not None else ""
            name = str(r.get("name") or "").strip()
            if not pid_s and not name:
                continue
            headshot = f"https://assets.leaguestat.com/pwhl/120x160/{pid_s}.jpg" if pid_s.isdigit() else ""
            rec = {
                "player_id": pid_s,
                "name": name,
                "jersey": str(r.get("jersey_number") or "").strip(),
                "position": str(r.get("position") or "").strip().upper(),
                "team_id": str(r.get("team_id") or "").strip(),
                "headshot": headshot,
            }
            if pid_s:
                by_id[pid_s] = rec
            if name:
                by_norm[_norm_name(name)] = rec
    except Exception:
        pass

    data = {"by_id": by_id, "by_norm": by_norm}
    with _PLAYERS_LOCK:
        _PLAYERS_CACHE = data
        _PLAYERS_TS = now
    return data


def _load_zones_polygons() -> list[tuple[str, list[list[float]]]]:
    """Load & cache GeoJSON zone polygons from static/zones.json."""
    global _ZONES_POLYGONS
    with _ZONES_LOCK:
        if _ZONES_POLYGONS is not None:
            return _ZONES_POLYGONS
        polys: list[tuple[str, list[list[float]]]] = []
        try:
            with open(_ZONES_PATH, "r", encoding="utf-8") as f:
                geo = json.load(f)
            for feat in geo.get("features") or []:
                zid = str((feat.get("properties") or {}).get("id") or feat.get("id") or "").strip()
                coords = (feat.get("geometry") or {}).get("coordinates") or []
                if zid and coords and isinstance(coords[0], list):
                    polys.append((zid, coords[0]))
        except Exception:
            polys = []
        _ZONES_POLYGONS = polys
        return _ZONES_POLYGONS


def _point_in_poly(poly: list[list[float]], x: float, y: float) -> bool:
    inside = False
    j = len(poly) - 1
    for i in range(len(poly)):
        xi, yi = poly[i][0], poly[i][1]
        xj, yj = poly[j][0], poly[j][1]
        if ((yi > y) != (yj > y)) and (x < (xj - xi) * (y - yi) / ((yj - yi) or 1e-9) + xi):
            inside = not inside
        j = i
    return inside


def _assign_box_id(x: float | None, y: float | None) -> str:
    if x is None or y is None:
        return ""
    for zid, poly in _load_zones_polygons():
        if _point_in_poly(poly, x, y):
            return zid
    return ""


def _parse_clock_seconds(ts: Any) -> int:
    s = str(ts or "").strip()
    if not s or ":" not in s:
        return 0
    parts = s.split(":")
    try:
        return max(0, int(parts[0]) * 60 + int(parts[1]))
    except (TypeError, ValueError):
        return 0


def _period_num(period: Any) -> int | None:
    s = str(period or "").strip().upper()
    if not s:
        return 1
    if s in ("SO", "SHOOTOUT"):
        return None
    if s.startswith("OT"):
        suffix = s[2:].strip()
        return 3 + (int(suffix) if suffix.isdigit() else 1)
    if s.isdigit():
        return int(s)
    m = re.search(r"(\d+)", s)
    return int(m.group(1)) if m else 1


def _compute_game_sec(period: Any, timestamp: Any) -> int | None:
    pnum = _period_num(period)
    if pnum is None:
        return None
    sec = _parse_clock_seconds(timestamp)
    if pnum <= 3:
        return (pnum - 1) * 1200 + min(1200, sec)
    # OT periods (regular season 5 min, playoff 20 min) — clamp cleanly after p3
    return 3600 + (pnum - 4) * 1200 + sec


def _split_names_list(val: Any) -> list[str]:
    if isinstance(val, list):
        return [str(x).strip() for x in val if str(x).strip()]
    s = str(val or "").strip()
    if not s:
        return []
    return [part.strip() for part in s.split(" - ") if part.strip()]


def _parse_int_score(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    s = str(val).strip()
    if not s or s in ("-", "—", "N/A"):
        return None
    try:
        return int(s)
    except ValueError:
        return None


def _find_schedule_game(game_id: int) -> dict[str, Any] | None:
    """Fast cached schedule lookup across all seasons (newest season first)."""
    try:
        import flask_app  # local import avoids circular dependency at module load

        gid_str = str(game_id)
        seasons = list(getattr(flask_app.data_api, "all_seasons", []) or [])
        for sid in reversed(seasons):
            for g in flask_app._get_parsed_schedule_games(sid) or []:
                if str(g.get("game_id")) == gid_str:
                    return g
    except Exception:
        pass
    return None


def _abs_url(url: str) -> str:
    try:
        import flask_app

        return flask_app._abs_asset_url(url)
    except Exception:
        return str(url or "")


def _normalize_date(raw_date: Any, season: str = "") -> str:
    s = str(raw_date or "").strip()
    if not s:
        return ""
    m_iso = re.match(r"^(\d{4})-(\d{2})-(\d{2})", s)
    if m_iso:
        return f"{m_iso.group(1)}-{m_iso.group(2)}-{m_iso.group(3)}"
    months = {
        "jan": 1, "january": 1, "feb": 2, "february": 2, "mar": 3, "march": 3,
        "apr": 4, "april": 4, "may": 5, "jun": 6, "june": 6, "jul": 7, "july": 7,
        "aug": 8, "august": 8, "sep": 9, "sept": 9, "september": 9,
        "oct": 10, "october": 10, "nov": 11, "november": 11, "dec": 12, "december": 12,
    }
    m = re.search(r"([A-Za-z]+)\s+(\d{1,2})", s)
    if m and m.group(1).lower() in months:
        mo = months[m.group(1).lower()]
        day = int(m.group(2))
        yrs = [int(y) for y in str(season).split("/") if y.isdigit()]
        if len(yrs) == 2:
            yr = yrs[0] if mo >= 8 else yrs[1]
        else:
            yr = yrs[0] if yrs else 2025
        return f"{yr:04d}-{mo:02d}-{day:02d}"
    return s


def _toi_to_sec(val: Any) -> int:
    if val is None or val == "":
        return 0
    if isinstance(val, (int, float)):
        return max(0, int(round(float(val))))
    s = str(val).strip()
    if not s:
        return 0
    if ":" in s:
        parts = s.split(":")
        try:
            if len(parts) == 2:
                return max(0, int(parts[0]) * 60 + int(parts[1]))
            if len(parts) == 3:
                return max(0, int(parts[0]) * 3600 + int(parts[1]) * 60 + int(parts[2]))
        except ValueError:
            return 0
    try:
        return max(0, int(float(s)))
    except ValueError:
        return 0


def _compute_player_event_stats(
    events: list[dict[str, Any]],
) -> tuple[dict[tuple[str, str], dict[str, Any]], dict[tuple[str, str], dict[str, Any]]]:
    """Compute per-(team_norm, player_norm) skater and goalie stats from events."""
    sk: dict[tuple[str, str], dict[str, Any]] = {}
    gl: dict[tuple[str, str], dict[str, Any]] = {}

    def get_sk(team: str, name: str) -> dict[str, Any]:
        k = (_norm_name(team), _norm_name(name))
        if k not in sk:
            sk[k] = {"g": 0, "a": 0, "p": 0, "shots": 0, "misses": 0, "blocks": 0, "ixg": 0.0, "pim": 0}
        return sk[k]

    def get_gl(team: str, name: str) -> dict[str, Any]:
        k = (_norm_name(team), _norm_name(name))
        if k not in gl:
            gl[k] = {"sa": 0, "ga": 0, "sv": 0, "xga": 0.0, "gsax": 0.0}
        return gl[k]

    for ev in events:
        etype = ev.get("event") or ""
        team = ev.get("team") or ""
        opp = ev.get("opponent") or ""
        p1 = ev.get("p1_name") or ""
        p2 = ev.get("p2_name") or ""
        p3 = ev.get("p3_name") or ""
        goalie = ev.get("goalie_name") or ""
        xg = ev.get("xg")

        if etype in ("Goal", "Shot", "Miss", "Block", "Penaltyshot"):
            if p1 and team:
                r = get_sk(team, p1)
                if etype == "Goal":
                    r["g"] += 1
                    r["p"] += 1
                    r["shots"] += 1
                elif etype in ("Shot", "Penaltyshot"):
                    r["shots"] += 1
                elif etype == "Miss":
                    r["misses"] += 1
                elif etype == "Block":
                    r["blocks"] += 1
                if etype in ("Goal", "Shot", "Miss", "Penaltyshot") and xg is not None:
                    r["ixg"] += float(xg)
            if etype == "Goal" and team:
                if p2:
                    r2 = get_sk(team, p2)
                    r2["a"] += 1
                    r2["p"] += 1
                if p3:
                    r3 = get_sk(team, p3)
                    r3["a"] += 1
                    r3["p"] += 1

            # Goalie stats strictly exclude Block events!
            if etype in ("Goal", "Shot", "Penaltyshot") and goalie and opp:
                gr = get_gl(opp, goalie)
                gr["sa"] += 1
                if etype == "Goal":
                    gr["ga"] += 1
                else:
                    gr["sv"] += 1
                if xg is not None:
                    gr["xga"] += float(xg)
        elif etype == "Penalty" and p1 and team:
            get_sk(team, p1)["pim"] += 2

    for r in sk.values():
        r["ixg"] = round(r["ixg"], 2)
    for gr in gl.values():
        sa = gr["sa"]
        gr["xga"] = round(gr["xga"], 2)
        gr["gsax"] = round(gr["xga"] - gr["ga"], 2)
        gr["sv_pct"] = round(gr["sv"] / sa * 100.0, 1) if sa > 0 else None
    return sk, gl


def _unit_sort_key(unit: str, prefix: str) -> tuple[int, str]:
    m = re.match(rf"^{prefix}(\d+)$", unit or "", re.IGNORECASE)
    return (int(m.group(1)) if m else 99, str(unit or ""))


def _organize_team_lineup(
    players: list[dict[str, Any]],
    has_combos: bool,
) -> dict[str, Any]:
    """Group a team's player cards into either tracked lines or G/D/F groups."""
    goalies_raw = [p for p in players if p.get("position") == "G" or str(p.get("unit") or "").upper().startswith("G")]
    skaters_raw = [p for p in players if p not in goalies_raw]

    def _jersey_int(p: dict[str, Any]) -> int:
        j = str(p.get("jersey") or "")
        return int(j) if j.isdigit() else 999

    goalies_sorted = sorted(
        goalies_raw,
        key=lambda p: (
            0 if str(p.get("unit") or "").upper() == "G1" else (1 if str(p.get("unit") or "").upper() == "G2" else 2),
            -(p.get("toi_sec") or 0),
            -(p.get("sa") or 0),
            _jersey_int(p),
        ),
    )

    defense_all = sorted(
        [p for p in skaters_raw if p.get("position") in _DEF_POS or str(p.get("unit") or "").upper().startswith("D")],
        key=lambda p: (-(p.get("toi_sec") or 0), _jersey_int(p), p.get("name", "")),
    )
    forwards_all = sorted(
        [p for p in skaters_raw if p not in defense_all],
        key=lambda p: (-(p.get("toi_sec") or 0), _jersey_int(p), p.get("name", "")),
    )

    forward_lines: list[dict[str, Any]] = []
    defense_pairs: list[dict[str, Any]] = []
    extras: list[dict[str, Any]] = []

    if has_combos:
        fwd_groups: dict[str, list[dict[str, Any]]] = {}
        def_groups: dict[str, list[dict[str, Any]]] = {}
        for p in skaters_raw:
            u = str(p.get("unit") or "").strip().upper()
            if re.match(r"^F\d+$", u):
                fwd_groups.setdefault(u, []).append(p)
            elif re.match(r"^D\d+$", u):
                def_groups.setdefault(u, []).append(p)
            else:
                extras.append(p)

        for u in sorted(fwd_groups.keys(), key=lambda k: _unit_sort_key(k, "F")):
            members = sorted(
                fwd_groups[u],
                key=lambda p: (_POS_ORDER_FWD.get(p.get("position", ""), 9), -(p.get("toi_sec") or 0)),
            )
            forward_lines.append({"unit": u, "label": f"Line {u[1:]}", "players": members})

        for u in sorted(def_groups.keys(), key=lambda k: _unit_sort_key(k, "D")):
            members = sorted(
                def_groups[u],
                key=lambda p: (_POS_ORDER_DEF.get(p.get("position", ""), 9), -(p.get("toi_sec") or 0)),
            )
            defense_pairs.append({"unit": u, "label": f"Pair {u[1:]}", "players": members})

        extras.sort(key=lambda p: (-(p.get("toi_sec") or 0), _jersey_int(p)))

    return {
        "has_combos": has_combos and (len(forward_lines) > 0 or len(defense_pairs) > 0),
        "forward_lines": forward_lines,
        "defense_pairs": defense_pairs,
        "goalies": goalies_sorted,
        "extras": extras,
        "defense": defense_all,
        "forwards": forwards_all,
    }


def _build_supabase_bundle(
    game_id: int,
    pbp_rows: list[dict[str, Any]],
    lineup_rows: list[dict[str, Any]],
    tg_rows: list[dict[str, Any]],
    zt_rows: list[dict[str, Any]],
    shift_rows: list[dict[str, Any]],
    sched_game: dict[str, Any] | None,
    players_dir: dict[str, Any],
    teams_dir: tuple[dict[str, dict[str, str]], dict[str, str], dict[str, str]],
) -> dict[str, Any]:
    by_norm, code_to_name, id_to_name = teams_dir
    tg = tg_rows[0] if tg_rows else {}
    first_pbp = pbp_rows[0] if pbp_rows else {}
    first_lu = lineup_rows[0] if lineup_rows else {}

    # Resolve home / away teams
    raw_home = (
        (sched_game or {}).get("home_team")
        or tg.get("home_team")
        or first_pbp.get("team_home")
        or next((r.get("team") for r in lineup_rows if str(r.get("venue") or "").lower() == "home"), "")
    )
    raw_away = (
        (sched_game or {}).get("away_team")
        or tg.get("away_team")
        or first_pbp.get("team_away")
        or next((r.get("team") for r in lineup_rows if str(r.get("venue") or "").lower() == "away"), "")
    )
    home_team, home_code, home_logo = _resolve_team(raw_home, by_norm, code_to_name, id_to_name)
    away_team, away_code, away_logo = _resolve_team(raw_away, by_norm, code_to_name, id_to_name)

    if sched_game and sched_game.get("home_team_logo"):
        home_logo = _abs_url(sched_game.get("home_team_logo"))
    if sched_game and sched_game.get("away_team_logo"):
        away_logo = _abs_url(sched_game.get("away_team_logo"))

    season = str(
        (sched_game or {}).get("season_year")
        or tg.get("season")
        or first_pbp.get("season")
        or first_lu.get("season")
        or ""
    )
    state = str(
        (sched_game or {}).get("season_state")
        or tg.get("state")
        or first_pbp.get("state")
        or first_lu.get("state")
        or ""
    )
    raw_date = (
        (sched_game or {}).get("date")
        or tg.get("game_date")
        or first_pbp.get("game_date")
        or first_lu.get("game_date")
        or ""
    )
    date_str = _normalize_date(raw_date, season)

    # Lineup lookup for goalie number -> goalie name & jersey -> headshot
    goalie_by_venue_num: dict[tuple[str, str], str] = {}
    for lr in lineup_rows:
        pos = str(lr.get("position") or "").upper()
        if pos == "G":
            ven = "Home" if str(lr.get("venue") or "").lower() == "home" else "Away"
            num = str(lr.get("number") or "").strip()
            nm = str(lr.get("name") or "").strip()
            if num and nm:
                goalie_by_venue_num[(ven, num)] = nm

    # Normalize events
    events: list[dict[str, Any]] = []
    has_video = False
    has_on_ice = False
    has_xg = False
    default_vid_url = str(tg.get("pbp_video_url") or "")

    for idx, r in enumerate(pbp_rows, start=1):
        ev_type = str(r.get("event") or "").strip()
        ev_team_raw = r.get("team") or ""
        ev_team, _, _ = _resolve_team(ev_team_raw, by_norm, code_to_name, id_to_name)
        venue = str(r.get("venue") or "").strip()
        if not venue and ev_team:
            venue = "Home" if _norm_name(ev_team) == _norm_name(home_team) else "Away"
        opp_team = away_team if venue == "Home" else home_team

        home_pl = _split_names_list(r.get("home_players_names"))
        away_pl = _split_names_list(r.get("away_players_names"))
        if home_pl or away_pl:
            has_on_ice = True

        hg_num = str(r.get("home_goalie") or "").strip()
        ag_num = str(r.get("away_goalie") or "").strip()
        hg_name = goalie_by_venue_num.get(("Home", hg_num), "") if hg_num else ""
        ag_name = goalie_by_venue_num.get(("Away", ag_num), "") if ag_num else ""
        if not hg_name and venue == "Away" and r.get("goalie_name"):
            hg_name = str(r.get("goalie_name") or "").strip()
        if not ag_name and venue == "Home" and r.get("goalie_name"):
            ag_name = str(r.get("goalie_name") or "").strip()

        xg_val = _safe_float(r.get("xg"))
        if xg_val is not None:
            has_xg = True

        vid_url = str(r.get("video_url") or default_vid_url or "").strip()
        vid_time = _safe_float(r.get("video_time"))
        vid_id = _extract_yt_id(vid_url)
        if vid_id and vid_time is not None:
            has_video = True
        if not default_vid_url and vid_url:
            default_vid_url = vid_url

        period = str(r.get("period") or "1").strip()
        ts = str(r.get("timestamp") or "0:00").strip()
        x_val = _safe_float(r.get("x"))
        y_val = _safe_float(r.get("y"))
        box_id = str(r.get("box_id") or "").strip()
        if not box_id and x_val is not None and y_val is not None:
            box_id = _assign_box_id(x_val, y_val)

        events.append(
            {
                "event_id": r.get("event_id") or idx,
                "period": period,
                "timestamp": ts,
                "game_sec": _compute_game_sec(period, ts),
                "event": ev_type,
                "team": ev_team,
                "opponent": opp_team,
                "venue": venue,
                "strength": str(r.get("strength") or "5v5").strip(),
                "score_state": str(r.get("score_state") or "0").strip(),
                "p1_no": str(r.get("p1_no") or "").strip(),
                "p1_name": str(r.get("p1_name") or "").strip(),
                "p2_no": str(r.get("p2_no") or "").strip(),
                "p2_name": str(r.get("p2_name") or "").strip(),
                "p3_no": str(r.get("p3_no") or "").strip(),
                "p3_name": str(r.get("p3_name") or "").strip(),
                "g_no": str(r.get("g_no") or "").strip(),
                "goalie_name": str(r.get("goalie_name") or "").strip(),
                "home_players": home_pl,
                "away_players": away_pl,
                "home_goalie": hg_name,
                "away_goalie": ag_name,
                "x": x_val,
                "y": y_val,
                "xg": xg_val,
                "box_id": box_id,
                "video_time": vid_time,
                "video_url": vid_url,
                "video_id": vid_id,
            }
        )

    # Determine score & status
    home_score = _parse_int_score((sched_game or {}).get("home_score"))
    away_score = _parse_int_score((sched_game or {}).get("away_score"))
    if home_score is None or away_score is None:
        if events:
            hs = sum(1 for e in events if e["event"] == "Goal" and e["venue"] == "Home")
            aws = sum(1 for e in events if e["event"] == "Goal" and e["venue"] == "Away")
            so_h = sum(1 for e in events if e["event"] == "SO_goal" and e["venue"] == "Home")
            so_a = sum(1 for e in events if e["event"] == "SO_goal" and e["venue"] == "Away")
            if hs == aws and (so_h or so_a):
                if so_h > so_a:
                    hs += 1
                elif so_a > so_h:
                    aws += 1
            home_score = hs
            away_score = aws

    status = str((sched_game or {}).get("status") or "").strip()
    if not status:
        if any(e["event"] in ("SO_goal", "SO_miss") or e["period"] == "SO" for e in events):
            status = "Final SO"
        elif any(_period_num(e["period"]) == 4 for e in events):
            status = "Final OT"
        elif events:
            status = "Final"

    # Build zt_by_team_name & zt_by_pid lookup
    zt_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    zt_by_pid: dict[str, dict[str, Any]] = {}
    for z in zt_rows:
        tname, _, _ = _resolve_team(z.get("team"), by_norm, code_to_name, id_to_name)
        nm = str(z.get("name") or "").strip()
        pid_s = str(z.get("player_id") or "").strip()
        if tname and nm:
            zt_by_key[(_norm_name(tname), _norm_name(nm))] = z
        if pid_s:
            zt_by_pid[pid_s] = z

    sk_stats, gl_stats = _compute_player_event_stats(events)
    p_by_id = players_dir.get("by_id") or {}
    p_by_norm = players_dir.get("by_norm") or {}

    # Merge pwhl_lineups + pwhl_zone_time_players for both teams
    cards_by_side: dict[str, list[dict[str, Any]]] = {"Home": [], "Away": []}
    seen_side_norm: dict[str, set[str]] = {"Home": set(), "Away": set()}

    for lr in lineup_rows:
        ven = "Home" if str(lr.get("venue") or "").lower() == "home" else "Away"
        tname = home_team if ven == "Home" else away_team
        nm = str(lr.get("name") or "").strip()
        if not nm:
            continue
        nn = _norm_name(nm)
        seen_side_norm[ven].add(nn)
        z = zt_by_key.get((_norm_name(tname), nn)) or {}
        pr = p_by_norm.get(nn) or {}
        pid_s = str(z.get("player_id") or pr.get("player_id") or "").strip()
        headshot = (
            f"https://assets.leaguestat.com/pwhl/120x160/{pid_s}.jpg"
            if pid_s.isdigit()
            else pr.get("headshot", "")
        )
        pos = str(z.get("position") or lr.get("position") or pr.get("position") or "").strip().upper()
        toi_sec = _toi_to_sec(lr.get("toi"))
        sstat = sk_stats.get((_norm_name(tname), nn)) or {}
        gstat = gl_stats.get((_norm_name(tname), nn)) or {}

        cards_by_side[ven].append(
            {
                "player_id": pid_s,
                "name": nm,
                "team": tname,
                "venue": ven,
                "jersey": str(lr.get("number") or z.get("number") or pr.get("jersey") or "").strip(),
                "position": pos,
                "unit": str(z.get("unit") or "").strip().upper(),
                "toi_sec": toi_sec,
                "toi_min": round(toi_sec / 60.0, 1) if toi_sec else 0.0,
                "headshot": headshot,
                "oz_s": _safe_float(z.get("oz_s")),
                "nz_s": _safe_float(z.get("nz_s")),
                "dz_s": _safe_float(z.get("dz_s")),
                "oz_pct": _safe_float(z.get("oz_pct")),
                "nz_pct": _safe_float(z.get("nz_pct")),
                "dz_pct": _safe_float(z.get("dz_pct")),
                "ev5v5_live_s": _safe_float(z.get("ev5v5_live_s")),
                "ev5v5_oz_pct": _safe_float(z.get("ev5v5_oz_pct")),
                "ev5v5_dz_pct": _safe_float(z.get("ev5v5_dz_pct")),
                "g": sstat.get("g", 0),
                "a": sstat.get("a", 0),
                "p": sstat.get("p", 0),
                "shots": sstat.get("shots", 0),
                "ixg": sstat.get("ixg", 0.0),
                "blocks": sstat.get("blocks", 0),
                "pim": sstat.get("pim", 0),
                "sa": gstat.get("sa", 0),
                "ga": gstat.get("ga", 0),
                "sv": gstat.get("sv", 0),
                "sv_pct": gstat.get("sv_pct"),
                "xga": gstat.get("xga", 0.0),
                "gsax": gstat.get("gsax", 0.0),
            }
        )

    # Add any players present in zone_time_players but missing from pwhl_lineups
    for z in zt_rows:
        tname, _, _ = _resolve_team(z.get("team"), by_norm, code_to_name, id_to_name)
        ven = "Home" if _norm_name(tname) == _norm_name(home_team) else "Away"
        nm = str(z.get("name") or "").strip()
        if not nm or _norm_name(nm) in seen_side_norm[ven]:
            continue
        nn = _norm_name(nm)
        seen_side_norm[ven].add(nn)
        pr = p_by_norm.get(nn) or {}
        pid_s = str(z.get("player_id") or pr.get("player_id") or "").strip()
        headshot = (
            f"https://assets.leaguestat.com/pwhl/120x160/{pid_s}.jpg"
            if pid_s.isdigit()
            else pr.get("headshot", "")
        )
        sstat = sk_stats.get((_norm_name(tname), nn)) or {}
        gstat = gl_stats.get((_norm_name(tname), nn)) or {}
        live_s = _safe_float(z.get("live_on_ice_s")) or 0.0
        cards_by_side[ven].append(
            {
                "player_id": pid_s,
                "name": nm,
                "team": tname,
                "venue": ven,
                "jersey": str(z.get("number") or pr.get("jersey") or "").strip(),
                "position": str(z.get("position") or pr.get("position") or "").strip().upper(),
                "unit": str(z.get("unit") or "").strip().upper(),
                "toi_sec": int(round(live_s)),
                "toi_min": round(live_s / 60.0, 1) if live_s else 0.0,
                "headshot": headshot,
                "oz_s": _safe_float(z.get("oz_s")),
                "nz_s": _safe_float(z.get("nz_s")),
                "dz_s": _safe_float(z.get("dz_s")),
                "oz_pct": _safe_float(z.get("oz_pct")),
                "nz_pct": _safe_float(z.get("nz_pct")),
                "dz_pct": _safe_float(z.get("dz_pct")),
                "ev5v5_live_s": _safe_float(z.get("ev5v5_live_s")),
                "ev5v5_oz_pct": _safe_float(z.get("ev5v5_oz_pct")),
                "ev5v5_dz_pct": _safe_float(z.get("ev5v5_dz_pct")),
                "g": sstat.get("g", 0),
                "a": sstat.get("a", 0),
                "p": sstat.get("p", 0),
                "shots": sstat.get("shots", 0),
                "ixg": sstat.get("ixg", 0.0),
                "blocks": sstat.get("blocks", 0),
                "pim": sstat.get("pim", 0),
                "sa": gstat.get("sa", 0),
                "ga": gstat.get("ga", 0),
                "sv": gstat.get("sv", 0),
                "sv_pct": gstat.get("sv_pct"),
                "xga": gstat.get("xga", 0.0),
                "gsax": gstat.get("gsax", 0.0),
            }
        )

    has_combos = any(bool(z.get("unit")) for z in zt_rows)
    tracked = bool(tg_rows or shift_rows or has_combos)

    home_lu = _organize_team_lineup(cards_by_side["Home"], has_combos=has_combos)
    away_lu = _organize_team_lineup(cards_by_side["Away"], has_combos=has_combos)
    home_lu.update({"team": home_team, "code": home_code, "logo": home_logo})
    away_lu.update({"team": away_team, "code": away_code, "logo": away_logo})

    # Shifts + shift_toi
    shifts: list[dict[str, Any]] = []
    shift_toi: dict[str, dict[str, dict[str, float]]] = {}

    def _add_shift_toi(name: str, bucket: str, per_str: str, dur: float) -> None:
        if not name or dur <= 0:
            return
        d = shift_toi.setdefault(name, {})
        for b_key in ("all", bucket):
            bm = d.setdefault(b_key, {"all": 0.0})
            bm["all"] = round(bm["all"] + dur, 2)
            bm[per_str] = round(bm.get(per_str, 0.0) + dur, 2)

    default_yt_id = _extract_yt_id(default_vid_url)
    for sr in shift_rows:
        stname, _, _ = _resolve_team(sr.get("team"), by_norm, code_to_name, id_to_name)
        s_per = str(sr.get("period") or "1").strip()
        s_str = str(sr.get("strength_state") or "5v5").strip()
        dur = _safe_float(sr.get("duration")) or 0.0
        bucket = _shift_bucket(s_str)

        pids = [p.strip() for p in str(sr.get("player_id") or "").split() if p.strip()]
        pnames: list[str] = []
        for pid in pids:
            nm = (zt_by_pid.get(pid) or p_by_id.get(pid) or {}).get("name") or f"#{pid}"
            pnames.append(nm)
            _add_shift_toi(nm, bucket, s_per, dur)

        gid_s = str(sr.get("goalie_id") or "").strip() if sr.get("goalie_id") is not None else ""
        gname = ""
        if gid_s:
            gname = (zt_by_pid.get(gid_s) or p_by_id.get(gid_s) or {}).get("name") or f"#{gid_s}"
            _add_shift_toi(gname, bucket, s_per, dur)

        vs = _safe_float(sr.get("video_start"))
        ve = _safe_float(sr.get("video_end"))
        if vs is not None and default_yt_id:
            has_video = True

        shifts.append(
            {
                "shift_index": sr.get("shift_index"),
                "team": stname,
                "period": s_per,
                "strength_state": s_str,
                "duration": round(dur, 1),
                "players": pnames,
                "players_numbers": str(sr.get("players_numbers") or "").strip(),
                "goalie": gname,
                "video_start": vs,
                "video_end": ve,
                "video_id": default_yt_id if vs is not None else "",
                "video_url": default_vid_url if vs is not None else "",
            }
        )

    return {
        "meta": {
            "game_id": game_id,
            "date": date_str,
            "season": season,
            "state": state,
            "status": status or "Final",
            "home_team": home_team,
            "away_team": away_team,
            "home_code": home_code,
            "away_code": away_code,
            "home_logo": home_logo,
            "away_logo": away_logo,
            "home_score": home_score,
            "away_score": away_score,
            "source": "supabase",
            "tracked": tracked,
            "has_combos": bool(home_lu["has_combos"] or away_lu["has_combos"]),
            "has_video": has_video,
            "has_on_ice": has_on_ice,
            "has_xg": has_xg,
            "video_url": default_vid_url,
        },
        "lineups": {"away": away_lu, "home": home_lu},
        "events": events,
        "shifts": shifts,
        "shift_toi": shift_toi,
    }


def _boolish(v: Any) -> bool:
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return v != 0
    return str(v or "").strip().lower() in ("1", "true", "yes", "y", "t")


def _build_live_api_bundle(
    game_id: int,
    sched_game: dict[str, Any] | None,
    players_dir: dict[str, Any],
    teams_dir: tuple[dict[str, dict[str, str]], dict[str, str], dict[str, str]],
) -> dict[str, Any]:
    """Build identical game bundle directly from HockeyTech PWHL API (fallback)."""
    import flask_app

    by_norm, code_to_name, id_to_name = teams_dir
    with ThreadPoolExecutor(max_workers=2) as ex:
        fut_sum = ex.submit(flask_app.data_api.fetch_game_summary, game_id)
        fut_pbp = ex.submit(flask_app.data_api.fetch_play_by_play, game_id)
        summary = fut_sum.result()
        raw_pbp = fut_pbp.result()

    if not isinstance(summary, dict):
        summary = {}
    if not isinstance(raw_pbp, list):
        raw_pbp = []

    details = summary.get("details") or {}
    ht_sum = summary.get("homeTeam") or {}
    at_sum = summary.get("visitingTeam") or {}

    raw_home = (sched_game or {}).get("home_team") or ht_sum.get("name") or ""
    raw_away = (sched_game or {}).get("away_team") or at_sum.get("name") or ""
    home_team, home_code, home_logo = _resolve_team(raw_home, by_norm, code_to_name, id_to_name)
    away_team, away_code, away_logo = _resolve_team(raw_away, by_norm, code_to_name, id_to_name)
    if sched_game and sched_game.get("home_team_logo"):
        home_logo = _abs_url(sched_game.get("home_team_logo"))
    if sched_game and sched_game.get("away_team_logo"):
        away_logo = _abs_url(sched_game.get("away_team_logo"))

    home_id = str((sched_game or {}).get("home_team_id") or by_norm.get(_norm_name(home_team), {}).get("id") or "")
    away_id = str((sched_game or {}).get("away_team_id") or by_norm.get(_norm_name(away_team), {}).get("id") or "")

    season = str((sched_game or {}).get("season_year") or "")
    state = str((sched_game or {}).get("season_state") or "")
    raw_date = (sched_game or {}).get("date") or details.get("GameDateISO8601") or details.get("date") or ""
    date_str = _normalize_date(raw_date, season)

    # Index team IDs by player name/jersey from live summary
    player_team_by_norm: dict[str, str] = {}
    for side_obj, tname in ((ht_sum, home_team), (at_sum, away_team)):
        for grp in ("goalies", "skaters"):
            for p in side_obj.get(grp) or []:
                if isinstance(p, dict) and p.get("name"):
                    player_team_by_norm[_norm_name(p["name"])] = tname

    # Merge goals with matching shot at same (period, time, team)
    by_pt_shots: dict[tuple[str, str, str], list[int]] = {}
    for i, ev in enumerate(raw_pbp):
        if str(ev.get("event") or "").lower() == "shot":
            d = ev.get("details") or {}
            per = str((d.get("period") or {}).get("shortName") or (d.get("period") or {}).get("id") or "1")
            tstr = str(d.get("time") or "")
            stid = str(d.get("shooterTeamId") or d.get("teamId") or "")
            by_pt_shots.setdefault((per, tstr, stid), []).append(i)

    consumed: set[int] = set()
    events: list[dict[str, Any]] = []
    has_on_ice = False

    def _p_name(obj: Any) -> str:
        if not isinstance(obj, dict):
            return ""
        if obj.get("name"):
            return str(obj["name"]).strip()
        return f"{obj.get('firstName') or ''} {obj.get('lastName') or ''}".strip()

    def _p_no(obj: Any) -> str:
        if not isinstance(obj, dict):
            return ""
        return str(obj.get("jerseyNumber") or obj.get("jersey") or "").strip()

    def _resolve_ev_team(d: dict[str, Any], raw_ev: str) -> str:
        if raw_ev in ("blocked-shot", "blocked_shot", "block"):
            cand_id = str((d.get("againstTeam") or {}).get("id") or d.get("shooterTeamId") or "")
            cand_abbr = str((d.get("againstTeam") or {}).get("abbreviation") or "")
            nm, _, _ = _resolve_team(cand_id or cand_abbr, by_norm, code_to_name, id_to_name)
            if nm:
                return nm
            gname = _p_name(d.get("goalie"))
            if gname and _norm_name(gname) in player_team_by_norm:
                gt = player_team_by_norm[_norm_name(gname)]
                return away_team if gt == home_team else home_team
        if raw_ev == "penalty":
            cand_id = str((d.get("againstTeam") or {}).get("id") or (d.get("team") or {}).get("id") or d.get("teamId") or "")
            cand_abbr = str((d.get("againstTeam") or {}).get("abbreviation") or (d.get("team") or {}).get("abbreviation") or "")
            nm, _, _ = _resolve_team(cand_id or cand_abbr, by_norm, code_to_name, id_to_name)
            if nm:
                return nm
        cand_id = str(d.get("shooterTeamId") or (d.get("team") or {}).get("id") or d.get("teamId") or "")
        cand_abbr = str((d.get("team") or {}).get("abbreviation") or (d.get("team") or {}).get("name") or "")
        nm, _, _ = _resolve_team(cand_id or cand_abbr, by_norm, code_to_name, id_to_name)
        if nm:
            return nm
        shooter_nm = _p_name(d.get("scoredBy") or d.get("shooter") or d.get("player"))
        return player_team_by_norm.get(_norm_name(shooter_nm), home_team)

    def _norm_coords(rx: Any, ry: Any) -> tuple[float | None, float | None, str]:
        xf = _safe_float(rx)
        yf = _safe_float(ry)
        if xf is None or yf is None:
            return None, None, ""
        cx = round((xf - 300.0) / 300.0 * 100.0, 1)
        cy = round((yf - 150.0) / 150.0 * 42.5, 1)
        if cx < 0:
            cx, cy = round(-cx, 1), round(-cy, 1)
        return cx, cy, _assign_box_id(cx, cy)

    ev_counter = 0
    for i, ev in enumerate(raw_pbp):
        if i in consumed:
            continue
        raw_ev = str(ev.get("event") or "").strip().lower()
        if raw_ev in ("faceoff", "hit", "goalie_change", "goalie-change"):
            continue
        d = ev.get("details") or {}
        per = str((d.get("period") or {}).get("shortName") or (d.get("period") or {}).get("id") or "1").strip()
        ts = str(d.get("time") or "0:00").strip()

        ev_label = ""
        p1_no = p1_name = p2_no = p2_name = p3_no = p3_name = g_no = g_name = ""
        rx, ry = d.get("xLocation"), d.get("yLocation")
        ev_team = _resolve_ev_team(d, raw_ev)

        if raw_ev == "goal":
            ev_label = "Goal"
            goal_tid = str((d.get("team") or {}).get("id") or "")
            shot_d: dict[str, Any] = {}
            for si in by_pt_shots.get((per, ts, goal_tid), []):
                if si not in consumed:
                    consumed.add(si)
                    shot_d = (raw_pbp[si].get("details") or {})
                    break
            scorer = shot_d.get("shooter") or d.get("scoredBy") or d.get("scorer") or d.get("player")
            p1_no, p1_name = _p_no(scorer), _p_name(scorer)
            assists = d.get("assists") or []
            if len(assists) > 0:
                p2_no, p2_name = _p_no(assists[0]), _p_name(assists[0])
            if len(assists) > 1:
                p3_no, p3_name = _p_no(assists[1]), _p_name(assists[1])
            gobj = shot_d.get("goalie") or d.get("goalie")
            g_no, g_name = _p_no(gobj), _p_name(gobj)
            if rx is None:
                rx = shot_d.get("xLocation")
            if ry is None:
                ry = shot_d.get("yLocation")
        elif raw_ev == "shot":
            ev_label = "Shot"
            sh = d.get("shooter") or d.get("player")
            p1_no, p1_name = _p_no(sh), _p_name(sh)
            gobj = d.get("goalie")
            g_no, g_name = _p_no(gobj), _p_name(gobj)
        elif raw_ev in ("blocked-shot", "blocked_shot", "block"):
            ev_label = "Block"
            sh = d.get("shooter") or d.get("player")
            p1_no, p1_name = _p_no(sh), _p_name(sh)
            gobj = d.get("goalie")
            g_no, g_name = _p_no(gobj), _p_name(gobj)
        elif raw_ev == "penalty":
            ev_label = "Penalty"
            taker = d.get("takenBy") or d.get("player") or d.get("servedBy")
            drawer = d.get("drawnBy")
            p1_no, p1_name = _p_no(taker), _p_name(taker)
            p2_no, p2_name = _p_no(drawer), _p_name(drawer)
        elif raw_ev == "shootout":
            is_g = _boolish(d.get("isGoal")) or _boolish((d.get("properties") or {}).get("isGoal"))
            ev_label = "SO_goal" if is_g else "SO_miss"
            per = "SO"
            sh = d.get("scoredBy") or d.get("shooter") or d.get("player")
            p1_no, p1_name = _p_no(sh), _p_name(sh)
        else:
            continue

        venue = "Home" if _norm_name(ev_team) == _norm_name(home_team) else "Away"
        opp_team = away_team if venue == "Home" else home_team

        # On-ice arrays if provided on goal events
        plus_arr = d.get("plus_players") or d.get("plusPlayers") or []
        minus_arr = d.get("minus_players") or d.get("minusPlayers") or []
        home_pl = [_p_name(p) for p in (plus_arr if venue == "Home" else minus_arr) if _p_name(p)]
        away_pl = [_p_name(p) for p in (minus_arr if venue == "Home" else plus_arr) if _p_name(p)]
        if home_pl or away_pl:
            has_on_ice = True

        # Strength heuristic from plus/minus counts & properties
        props = d.get("properties") or {}
        if ev_label in ("SO_goal", "SO_miss"):
            strength = "1v0"
        elif _boolish(props.get("isPowerPlay")) or _boolish(d.get("isPowerPlay")):
            n_for = len(plus_arr) if plus_arr else 5
            n_ag = len(minus_arr) if minus_arr else max(3, n_for - 1)
            strength = f"{n_for}v{n_ag}"
        elif _boolish(props.get("isShortHanded")) or _boolish(d.get("isShortHanded")):
            n_for = len(plus_arr) if plus_arr else 4
            n_ag = len(minus_arr) if minus_arr else min(5, n_for + 1)
            strength = f"{n_for}v{n_ag}"
        elif _boolish(props.get("isEmptyNet")) or _boolish(d.get("isEmptyNet")):
            strength = "ENA"
        elif len(plus_arr) >= 3 and len(minus_arr) >= 3:
            strength = f"{len(plus_arr)}v{len(minus_arr)}"
        elif _period_num(per) == 4 and "regular" in state.lower():
            strength = "3v3"
        else:
            strength = "5v5"

        cx, cy, box_id = _norm_coords(rx, ry)
        ev_counter += 1
        events.append(
            {
                "event_id": ev_counter,
                "period": per,
                "timestamp": ts,
                "game_sec": _compute_game_sec(per, ts),
                "event": ev_label,
                "team": ev_team,
                "opponent": opp_team,
                "venue": venue,
                "strength": strength,
                "score_state": "0",
                "p1_no": p1_no,
                "p1_name": p1_name,
                "p2_no": p2_no,
                "p2_name": p2_name,
                "p3_no": p3_no,
                "p3_name": p3_name,
                "g_no": g_no,
                "goalie_name": g_name,
                "home_players": home_pl,
                "away_players": away_pl,
                "home_goalie": g_name if venue == "Away" else "",
                "away_goalie": g_name if venue == "Home" else "",
                "x": cx,
                "y": cy,
                "xg": None,
                "box_id": box_id,
                "video_time": None,
                "video_url": "",
                "video_id": "",
            }
        )

    sk_stats, gl_stats = _compute_player_event_stats(events)
    p_by_norm = players_dir.get("by_norm") or {}

    cards_by_side: dict[str, list[dict[str, Any]]] = {"Home": [], "Away": []}
    for side_obj, ven, tname in ((ht_sum, "Home", home_team), (at_sum, "Away", away_team)):
        for grp in ("goalies", "skaters"):
            for p in side_obj.get(grp) or []:
                if not isinstance(p, dict):
                    continue
                nm = str(p.get("name") or "").strip()
                if not nm:
                    continue
                nn = _norm_name(nm)
                st = p.get("stats") or {}
                toi_sec = _toi_to_sec(st.get("timeOnIce") if grp == "goalies" else (st.get("toi") or st.get("timeOnIce")))
                pos = str(p.get("position") or ("G" if grp == "goalies" else "")).strip().upper()
                pr = p_by_norm.get(nn) or {}
                img = _abs_url(p.get("playerImageURL") or "") or pr.get("headshot", "")
                ev_sk = sk_stats.get((_norm_name(tname), nn)) or {}
                ev_gl = gl_stats.get((_norm_name(tname), nn)) or {}

                sa = int(st.get("shotsAgainst") or ev_gl.get("sa") or 0) if grp == "goalies" else 0
                ga = int(st.get("goalsAgainst") or ev_gl.get("ga") or 0) if grp == "goalies" else 0
                sv = int(st.get("saves") or max(0, sa - ga)) if grp == "goalies" else 0
                sv_pct = round(sv / sa * 100.0, 1) if sa > 0 else None

                cards_by_side[ven].append(
                    {
                        "player_id": pr.get("player_id", ""),
                        "name": nm,
                        "team": tname,
                        "venue": ven,
                        "jersey": str(p.get("jersey") or pr.get("jersey") or "").strip(),
                        "position": pos,
                        "unit": "",
                        "toi_sec": toi_sec,
                        "toi_min": round(toi_sec / 60.0, 1) if toi_sec else 0.0,
                        "headshot": img,
                        "oz_s": None, "nz_s": None, "dz_s": None,
                        "oz_pct": None, "nz_pct": None, "dz_pct": None,
                        "ev5v5_live_s": None, "ev5v5_oz_pct": None, "ev5v5_dz_pct": None,
                        "g": int(st.get("goals") if st.get("goals") is not None else ev_sk.get("g", 0)),
                        "a": int(st.get("assists") if st.get("assists") is not None else ev_sk.get("a", 0)),
                        "p": int(st.get("points") if st.get("points") is not None else ev_sk.get("p", 0)),
                        "shots": int(st.get("shots") if st.get("shots") is not None else ev_sk.get("shots", 0)),
                        "ixg": None,
                        "blocks": ev_sk.get("blocks", 0),
                        "pim": int(st.get("penaltyMinutes") if st.get("penaltyMinutes") is not None else ev_sk.get("pim", 0)),
                        "sa": sa,
                        "ga": ga,
                        "sv": sv,
                        "sv_pct": sv_pct,
                        "xga": None,
                        "gsax": None,
                    }
                )

    home_lu = _organize_team_lineup(cards_by_side["Home"], has_combos=False)
    away_lu = _organize_team_lineup(cards_by_side["Away"], has_combos=False)
    home_lu.update({"team": home_team, "code": home_code, "logo": home_logo})
    away_lu.update({"team": away_team, "code": away_code, "logo": away_logo})

    home_score = _parse_int_score((sched_game or {}).get("home_score"))
    away_score = _parse_int_score((sched_game or {}).get("away_score"))
    if (home_score is None or away_score is None) and events:
        home_score = sum(1 for e in events if e["event"] == "Goal" and e["venue"] == "Home")
        away_score = sum(1 for e in events if e["event"] == "Goal" and e["venue"] == "Away")

    status = str((sched_game or {}).get("status") or details.get("status") or "").strip() or "Live / API"

    return {
        "meta": {
            "game_id": game_id,
            "date": date_str,
            "season": season,
            "state": state,
            "status": status,
            "home_team": home_team,
            "away_team": away_team,
            "home_code": home_code,
            "away_code": away_code,
            "home_logo": home_logo,
            "away_logo": away_logo,
            "home_score": home_score,
            "away_score": away_score,
            "source": "live_api",
            "tracked": False,
            "has_combos": False,
            "has_video": False,
            "has_on_ice": has_on_ice,
            "has_xg": False,
            "video_url": "",
        },
        "lineups": {"away": away_lu, "home": home_lu},
        "events": events,
        "shifts": [],
        "shift_toi": {},
    }


@game_page_bp.route("/api/game/<int:game_id>/bundle")
def get_game_bundle(game_id: int):
    """Return full normalized game data from Supabase first, falling back to live PWHL API."""
    force_live = request.args.get("force_live", "").strip().lower() in ("1", "true", "yes")
    nocache = request.args.get("nocache", "").strip().lower() in ("1", "true", "yes")
    cache_key = (game_id, force_live)
    now = time.time()

    if not nocache:
        with _BUNDLE_CACHE_LOCK:
            hit = _BUNDLE_CACHE.get(cache_key)
            if hit and (now - hit[0]) < hit[1]:
                return jsonify(hit[2])

    url, key = _load_supabase_creds()
    teams_dir = _team_directories()
    players_dir = _load_players_dir()
    sched_game = _find_schedule_game(game_id)

    pbp_rows: list[dict[str, Any]] = []
    lineup_rows: list[dict[str, Any]] = []
    tg_rows: list[dict[str, Any]] = []
    zt_rows: list[dict[str, Any]] = []
    shift_rows: list[dict[str, Any]] = []

    if not force_live and url and key:
        with ThreadPoolExecutor(max_workers=5) as ex:
            f_pbp = ex.submit(
                _sb_fetch_all,
                url,
                key,
                "pwhl_pbp",
                {"game_id": f"eq.{game_id}", "select": "*", "order": "event_id.asc"},
            )
            f_lu = ex.submit(
                _sb_fetch_all,
                url,
                key,
                "pwhl_lineups",
                {"game_id": f"eq.{game_id}", "select": "*"},
            )
            f_tg = ex.submit(
                _sb_fetch_all,
                url,
                key,
                "pwhl_tracked_games",
                {"game_id": f"eq.{game_id}", "select": "*"},
            )
            f_zt = ex.submit(
                _sb_fetch_all,
                url,
                key,
                "pwhl_zone_time_players",
                {"game_id": f"eq.{game_id}", "select": "*"},
            )
            f_sh = ex.submit(
                _sb_fetch_all,
                url,
                key,
                "pwhl_shifts",
                {"game_id": f"eq.{game_id}", "select": "*", "order": "period.asc,shift_index.asc"},
            )
            pbp_rows = f_pbp.result()
            lineup_rows = f_lu.result()
            tg_rows = f_tg.result()
            zt_rows = f_zt.result()
            shift_rows = f_sh.result()

    if pbp_rows or lineup_rows:
        bundle = _build_supabase_bundle(
            game_id,
            pbp_rows,
            lineup_rows,
            tg_rows,
            zt_rows,
            shift_rows,
            sched_game,
            players_dir,
            teams_dir,
        )
    else:
        bundle = _build_live_api_bundle(game_id, sched_game, players_dir, teams_dir)

    meta = bundle.get("meta") or {}
    is_final_sb = (meta.get("source") == "supabase") and str(meta.get("status") or "").startswith("Final")
    ttl = _BUNDLE_TTL_FINAL if is_final_sb else _BUNDLE_TTL_LIVE
    with _BUNDLE_CACHE_LOCK:
        if len(_BUNDLE_CACHE) >= _BUNDLE_CACHE_MAX:
            oldest = min(_BUNDLE_CACHE.items(), key=lambda kv: kv[1][0])[0]
            _BUNDLE_CACHE.pop(oldest, None)
        _BUNDLE_CACHE[cache_key] = (time.time(), ttl, bundle)
    return jsonify(bundle)
