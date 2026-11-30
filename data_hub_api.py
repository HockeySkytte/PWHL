"""Unified Data Hub API blueprint (`data_hub_bp`) for `/data`.

Serves server-filtered, sortable, paginated datasets and full CSV exports for:
- `pbp`: Full Supabase `pwhl_pbp` (all events: Shot, Goal, Block, Miss, Penalty, etc.)
- `shifts`: Supabase `pwhl_shifts` enriched with player/goalie names & team names
- `players`: PWHL roster & season GP/TOI summary (`toiSec > 0` for GP)
- `schedule`: Full PWHL schedule across seasons enriched with tracking coverage
- `tracking`: Tracked games index (`pwhl_tracked_games`) + public Google Drive links
"""
from __future__ import annotations

import csv
import io
import itertools
import sys
import threading
import time
from typing import Any, Callable

from flask import Blueprint, Response, jsonify, request

from line_tool_api import _load_supabase_creds, _load_teams, _norm_name
from cache_gate import COLD_LOAD
from player_pages_api import (
    _safe_float,
    _sb_fetch_all,
    _sb_iter_pages,
    _shift_bucket,
    _strength_matches,
)

data_hub_bp = Blueprint("data_hub", __name__)

TRACKING_DRIVE_URL = "https://drive.google.com/drive/folders/1T8yxdY2glMcuR4FleUIAdXyjhSKpxypm"
TRACKING_META: dict[str, Any] = {
    "drive_url": TRACKING_DRIVE_URL,
    "games_count": 133,
    "season": "2025/2026",
    "folders": [
        {
            "name": "player_positions/",
            "count": "133 CSVs",
            "size": "7.51 GB",
            "desc": "Player rink coordinates, velocity, speed, team, and player ID at 30 fps (34–81 MB/game).",
            "url": "https://drive.google.com/drive/folders/1QaztNIhlg0-qIH1upCyT9M34htoFzCCt",
        },
        {
            "name": "puck_30fps/",
            "count": "133 CSVs",
            "size": "0.61 GB",
            "desc": "Puck pixel/rink coordinates, confidence, tracklet ID, carrier, and speed at 30 fps (3.5–5.9 MB/game).",
            "url": "https://drive.google.com/drive/folders/1cddhPHd28QKyhfTkwVurvnUp7tLesEmF",
        },
    ],
    "files": [
        {
            "name": "games_index.csv",
            "size": "11.9 KB",
            "url": "https://drive.google.com/file/d/15x1rieV4ZFdpuTvijg0uuN9usLzHjKYZ/view",
        },
        {
            "name": "README.md",
            "size": "3.7 KB",
            "url": "https://drive.google.com/file/d/1YUzqClAZu5kBQ6doyygIIecCILvSgckf/view",
        },
    ],
    "schemas": {
        "player_positions": [
            "game_id", "t", "period", "strength_state", "puck_zone", "track_id",
            "team", "player_name", "jersey_number", "id_source", "id_conf",
            "x", "y", "vx", "vy", "speed_ft_s", "zone",
        ],
        "puck_30fps": [
            "game_id", "t", "period", "state", "u", "v", "x", "y",
            "prob", "tracklet_id", "tracklet_len", "carrier", "vx", "vy", "speed_ft_s",
        ],
    },
}

_HUB_TTL = 900.0
_TRACKED_LOCK = threading.Lock()
_TRACKED_CACHE: tuple[list[dict[str, Any]], dict[str, dict[str, Any]]] | None = None
_TRACKED_TS = 0.0

_PBP_LOCK = threading.Lock()
# The full-PBP JSON (~15 MB) and CSV export (~6 MB) build large transient
# strings; serialising them keeps peak memory bounded on the 512 MB instance.
_HEAVY_SEM = threading.Semaphore(1)
_PBP_CACHE: list[dict[str, Any]] | None = None
_PBP_TS = 0.0

_SHIFTS_LOCK = threading.Lock()
_SHIFTS_CACHE: list[tuple] | None = None
_SHIFTS_TS = 0.0

_SCHED_LOCK = threading.Lock()
_SCHED_CACHE: list[dict[str, Any]] | None = None
_SCHED_TS = 0.0

_SCHEDULE_LOADER: Callable[[int], list[dict[str, Any]]] | None = None
_SEASON_MAPPING: dict[str, dict[str, int]] = {}


def configure_data_hub(
    schedule_loader: Callable[[int], list[dict[str, Any]]],
    season_mapping: dict[str, dict[str, int]],
) -> None:
    """Wire Flask schedule loader and season mapping into Data Hub."""
    global _SCHEDULE_LOADER, _SEASON_MAPPING
    _SCHEDULE_LOADER = schedule_loader
    _SEASON_MAPPING = dict(season_mapping or {})


def _split_multi(name: str) -> list[str]:
    vals = request.args.getlist(name)
    out: list[str] = []
    for v in vals:
        if "," in v:
            out.extend(x.strip() for x in v.split(",") if x.strip())
        elif v.strip():
            out.append(v.strip())
    return out


def _effective_single_or_multi(single_key: str, multi_key: str) -> list[str]:
    multi = [v for v in _split_multi(multi_key) if v.lower() != "all"]
    if multi:
        return multi
    s = request.args.get(single_key, "").strip()
    if s and s.lower() != "all":
        return [s]
    return []


def _load_tracked_games_cache(force: bool = False) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    global _TRACKED_CACHE, _TRACKED_TS
    now = time.time()
    with _TRACKED_LOCK:
        if not force and _TRACKED_CACHE is not None and (now - _TRACKED_TS) < _HUB_TTL:
            return _TRACKED_CACHE
        url, key = _load_supabase_creds()
        if not url or not key:
            return [], {}
        raw = _sb_fetch_all(
            url,
            key,
            "pwhl_tracked_games",
            {
                "select": (
                    "game_id,season,state,game_date,home_team,away_team,home_code,away_code,"
                    "periods_tracked,pbp_video_url,pbp_events_total,pbp_events_with_video_time,"
                    "shifts_count,official_game_sec,tracked_game_sec,video_coverage_ratio"
                ),
                "order": "game_date.desc,game_id.desc",
            },
            page_size=1000,
        )
        rows: list[dict[str, Any]] = []
        by_gid: dict[str, dict[str, Any]] = {}
        for r in raw:
            gid = str(r.get("game_id") or "").strip()
            if not gid:
                continue
            cov = _safe_float(r.get("video_coverage_ratio"))
            off_s = _safe_float(r.get("official_game_sec"))
            trk_s = _safe_float(r.get("tracked_game_sec"))
            item = {
                "game_id": gid,
                "game_date": str(r.get("game_date") or ""),
                "season": str(r.get("season") or ""),
                "state": str(r.get("state") or ""),
                "away_team": str(r.get("away_team") or ""),
                "home_team": str(r.get("home_team") or ""),
                "away_code": str(r.get("away_code") or ""),
                "home_code": str(r.get("home_code") or ""),
                "periods_tracked": str(r.get("periods_tracked") or ""),
                "shifts_count": int(r.get("shifts_count") or 0),
                "pbp_events_total": int(r.get("pbp_events_total") or 0),
                "pbp_events_with_video_time": int(r.get("pbp_events_with_video_time") or 0),
                "official_min": round(off_s / 60.0, 1) if off_s is not None else None,
                "tracked_min": round(trk_s / 60.0, 1) if trk_s is not None else None,
                "video_coverage_pct": round(cov * 100.0, 1) if cov is not None else None,
                "pbp_video_url": str(r.get("pbp_video_url") or ""),
            }
            rows.append(item)
            by_gid[gid] = item
        rows.sort(
            key=lambda it: (it["game_date"] or "0000-00-00", int(it["game_id"]) if it["game_id"].isdigit() else 0),
            reverse=True,
        )
        _TRACKED_CACHE = (rows, by_gid)
        _TRACKED_TS = time.time()
        return _TRACKED_CACHE


def _load_full_pbp_cache(force: bool = False) -> list[dict[str, Any]]:
    global _PBP_CACHE, _PBP_TS
    now = time.time()
    with _PBP_LOCK, COLD_LOAD:
        if not force and _PBP_CACHE is not None and (now - _PBP_TS) < _HUB_TTL:
            return _PBP_CACHE
        url, key = _load_supabase_creds()
        if not url or not key:
            return []
        cols = (
            "game_id,event_id,game_date,timestamp,event,team,venue,team_home,team_away,"
            "period,strength,p1_name,p2_name,p3_name,goalie_name,"
            "home_players_names,away_players_names,x,y,xg,score_state,box_id,season,state,"
            "video_time,video_url"
        )
        raw = itertools.chain.from_iterable(
            _sb_iter_pages(
                url,
                key,
                "pwhl_pbp",
                {"select": cols, "order": "game_date.desc,game_id.desc,event_id.asc"},
                page_size=1000,
            )
        )
        out: list[dict[str, Any]] = []
        for r in raw:
            tf = str(r.get("team") or "").strip()
            home = str(r.get("team_home") or "").strip()
            away = str(r.get("team_away") or "").strip()
            venue = str(r.get("venue") or "").strip()
            is_home = venue.lower() == "home" or (bool(tf) and tf == home)
            opp = away if is_home else home
            hn = str(r.get("home_players_names") or "").strip()
            an = str(r.get("away_players_names") or "").strip()
            xv = _safe_float(r.get("x"))
            yv = _safe_float(r.get("y"))
            xgv = _safe_float(r.get("xg"))
            vt = _safe_float(r.get("video_time"))
            v_url = str(r.get("video_url") or "").strip()
            if v_url and vt is not None and "t=" not in v_url:
                sep = "&" if "?" in v_url else "?"
                v_play = f"{v_url}{sep}t={max(0, int(vt) - 7)}s"
            else:
                v_play = v_url
            out.append({
                "game_id": str(r.get("game_id") or ""),
                "event_id": r.get("event_id"),
                "date": str(r.get("game_date") or ""),
                "season": str(r.get("season") or "").strip(),
                "state": str(r.get("state") or "").strip(),
                "period": str(r.get("period") or "").strip(),
                "timestamp": str(r.get("timestamp") or "").strip(),
                "strength": str(r.get("strength") or "").strip(),
                "score_state": str(r.get("score_state") or "").strip(),
                "event": str(r.get("event") or "").strip(),
                "team_for": tf,
                "team_against": opp,
                "venue": venue,
                "home_team": home,
                "away_team": away,
                "shooter": str(r.get("p1_name") or "").strip(),
                "assist1": str(r.get("p2_name") or "").strip(),
                "assist2": str(r.get("p3_name") or "").strip(),
                "goalie": str(r.get("goalie_name") or "").strip(),
                "x": round(xv, 2) if xv is not None else None,
                "y": round(yv, 2) if yv is not None else None,
                "xG": round(xgv, 3) if xgv is not None else None,
                "box_id": str(r.get("box_id") or "").strip(),
                "on_ice_home": hn,
                "on_ice_away": an,
                "video_time": int(vt) if vt is not None else None,
                "video_url": v_play,
            })
        _PBP_CACHE = out
        _PBP_TS = time.time()
        return out


def _load_shifts_rows_cache(force: bool = False) -> list[tuple]:
    """Every PWHL shift as a compact tuple ordered like ``SHIFT_KEYS``.

    85k enriched dicts cost ~185 MB (each row carried a set of normalized
    player names on top of ~15 fields). Tuples plus interned repeated strings
    keep the same data in a fraction of that, and rows are expanded back to
    dicts only for the page or CSV currently being returned.
    """
    global _SHIFTS_CACHE, _SHIFTS_TS
    now = time.time()
    with _SHIFTS_LOCK, COLD_LOAD:
        if not force and _SHIFTS_CACHE is not None and (now - _SHIFTS_TS) < _HUB_TTL:
            return _SHIFTS_CACHE
        url, key = _load_supabase_creds()
        if not url or not key:
            return []

        pid_to_name = _player_directory()[2]
        code_to_name = {str(t.get("code") or "").upper(): str(t.get("name") or "") for t in _load_teams()}
        _, tracked_by_gid = _load_tracked_games_cache()

        raw = itertools.chain.from_iterable(
            _sb_iter_pages(
                url,
                key,
                "pwhl_shifts",
                {
                    "select": (
                        "game_id,season,state,team,period,shift_index,strength_state,"
                        "duration,player_id,players_numbers,goalie_id,video_start,video_end"
                    ),
                    "order": "game_id.desc,period.asc,shift_index.asc",
                },
                page_size=1000,
            )
        )
        out: list[tuple] = []
        for r in raw:
            gid_s = str(r.get("game_id") or "").strip()
            t_code = str(r.get("team") or "").strip().upper()
            t_full = code_to_name.get(t_code, t_code)
            gm = tracked_by_gid.get(gid_s, {})
            date_s = gm.get("game_date", "")
            home_t = gm.get("home_team", "")
            away_t = gm.get("away_team", "")
            if home_t and away_t:
                opp_t = away_t if _norm_name(home_t) == _norm_name(t_full) else home_t
            else:
                opp_t = ""

            pnames: list[str] = []
            for tok in str(r.get("player_id") or "").split():
                try:
                    nm = pid_to_name.get(int(tok))
                    if nm:
                        pnames.append(nm)
                except ValueError:
                    pass
            p_str = ", ".join(pnames)

            gnm = ""
            gid_raw = r.get("goalie_id")
            if gid_raw not in (None, ""):
                try:
                    gnm = pid_to_name.get(int(gid_raw), str(gid_raw))
                except (TypeError, ValueError):
                    gnm = str(gid_raw)

            dur = _safe_float(r.get("duration"))
            vs = _safe_float(r.get("video_start"))
            ve = _safe_float(r.get("video_end"))
            out.append(
                (
                    gid_s,
                    sys.intern(date_s),
                    sys.intern(str(r.get("season") or "").strip()),
                    sys.intern(str(r.get("state") or "").strip()),
                    sys.intern(t_full),
                    sys.intern(opp_t),
                    sys.intern(str(r.get("period") or "").strip()),
                    int(r.get("shift_index") or 0),
                    sys.intern(str(r.get("strength_state") or "").strip()),
                    round(dur, 1) if dur is not None else None,
                    p_str,
                    sys.intern(str(r.get("players_numbers") or "").strip()),
                    sys.intern(gnm),
                    round(vs, 1) if vs is not None else None,
                    round(ve, 1) if ve is not None else None,
                )
            )
        _SHIFTS_CACHE = out
        _SHIFTS_TS = time.time()
        return out


_PLAYER_DIR_LOCK = threading.Lock()
_PLAYER_DIR_CACHE: tuple[list[str], list[str], dict[int, str]] | None = None
_PLAYER_DIR_TS = 0.0


def _player_directory() -> tuple[list[str], list[str], dict[int, str]]:
    """(skaters, goalies, player_id -> name) from the small `pwhl_players` table.

    The Data page only needs names for its dropdowns; loading the full
    player-pages cache (tens of MB of shot events) for that was a big part of
    the deploy's memory use.
    """
    global _PLAYER_DIR_CACHE, _PLAYER_DIR_TS
    now = time.time()
    with _PLAYER_DIR_LOCK:
        if _PLAYER_DIR_CACHE is not None and (now - _PLAYER_DIR_TS) < _HUB_TTL:
            return _PLAYER_DIR_CACHE
        url, key = _load_supabase_creds()
        if not url or not key:
            return ([], [], {})
        try:
            rows = _sb_fetch_all(
                url, key, "pwhl_players", {"select": "player_id,name,position"}, page_size=1000
            )
        except Exception as e:
            print(f"Data hub: could not load pwhl_players: {e}")
            return ([], [], {})
        skaters: set[str] = set()
        goalies: set[str] = set()
        id_map: dict[int, str] = {}
        for r in rows:
            nm = str(r.get("name") or "").strip()
            if not nm:
                continue
            try:
                id_map[int(r.get("player_id"))] = nm
            except (TypeError, ValueError):
                pass
            if str(r.get("position") or "").strip().upper() in ("G", "GOALIE"):
                goalies.add(nm)
            else:
                skaters.add(nm)
        val = (sorted(skaters, key=str.lower), sorted(goalies, key=str.lower), id_map)
        _PLAYER_DIR_CACHE = val
        _PLAYER_DIR_TS = time.time()
        return val


def _build_players_rows(seasons: list[str] | None = None, states: list[str] | None = None) -> list[dict[str, Any]]:
    """Per-player season GP/TOI from `pwhl_lineups` + `pwhl_players`.

    Uses two small column projections instead of the full player-pages cache
    (~80 MB of shot events) that this dataset does not need.
    """
    url, key = _load_supabase_creds()
    if not url or not key:
        return []
    try:
        lineup_rows = _sb_fetch_all(
            url,
            key,
            "pwhl_lineups",
            {"select": "game_id,game_date,season,state,team,name,position,toi,number"},
            page_size=1000,
        )
        player_rows = _sb_fetch_all(
            url,
            key,
            "pwhl_players",
            {"select": "player_id,name,jersey_number,position"},
            page_size=1000,
        )
    except Exception as e:
        print(f"Data hub: could not load player rows: {e}")
        return []

    by_norm: dict[str, dict[str, Any]] = {}
    for pr in player_rows:
        nm = str(pr.get("name") or "").strip()
        if nm:
            by_norm[_norm_name(nm)] = pr

    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None

    agg: dict[tuple[str, str, str], dict[str, Any]] = {}
    for lr in lineup_rows:
        toi = _safe_float(lr.get("toi")) or 0.0
        if toi <= 0:
            continue
        season = str(lr.get("season") or "")
        state = str(lr.get("state") or "")
        if s_set and season not in s_set:
            continue
        if st_set and state not in st_set:
            continue
        nm = str(lr.get("name") or "")
        tm = str(lr.get("team") or "")
        key3 = (nm, tm, season)
        rec = agg.get(key3)
        if rec is None:
            prof = by_norm.get(_norm_name(nm)) or {}
            rec = {
                "player_id": prof.get("player_id") or "",
                "name": nm,
                "team": tm,
                "jersey": str(prof.get("jersey_number") or lr.get("number") or ""),
                "position": str(lr.get("position") or prof.get("position") or ""),
                "season": season,
                "games": set(),
                "toi_sec": 0.0,
            }
            agg[key3] = rec
        if lr.get("game_id") is not None:
            rec["games"].add(lr["game_id"])
        rec["toi_sec"] += toi

    out: list[dict[str, Any]] = []
    for rec in agg.values():
        out.append({
            "player_id": rec["player_id"],
            "name": rec["name"],
            "team": rec["team"],
            "jersey": rec["jersey"],
            "position": rec["position"],
            "season": rec["season"],
            "gp": len(rec["games"]),
            "toi_min": round(rec["toi_sec"] / 60.0, 1),
        })
    out.sort(key=lambda r: (-r["toi_min"], -r["gp"], r["name"]))
    return out


def _build_schedule_rows(force: bool = False) -> list[dict[str, Any]]:
    global _SCHED_CACHE, _SCHED_TS
    now = time.time()
    with _SCHED_LOCK:
        if not force and _SCHED_CACHE is not None and (now - _SCHED_TS) < _HUB_TTL:
            return _SCHED_CACHE

        _, tracked_by_gid = _load_tracked_games_cache()
        seen: dict[str, dict[str, Any]] = {}

        if _SCHEDULE_LOADER is not None and _SEASON_MAPPING:
            season_ids = sorted({sid for st_map in _SEASON_MAPPING.values() for sid in st_map.values()})
            for sid in season_ids:
                try:
                    games = _SCHEDULE_LOADER(sid) or []
                except Exception:
                    games = []
                for g in games:
                    gid = str(g.get("game_id") or "").strip()
                    if not gid or gid in seen:
                        continue
                    trk = tracked_by_gid.get(gid)
                    seen[gid] = {
                        "game_id": gid,
                        "date": str(g.get("full_date") or g.get("date") or ""),
                        "season": str(g.get("season_year") or ""),
                        "state": str(g.get("season_state") or ""),
                        "status": str(g.get("status") or ""),
                        "away_team": str(g.get("away_team") or ""),
                        "away_score": str(g.get("away_score") or ""),
                        "home_team": str(g.get("home_team") or ""),
                        "home_score": str(g.get("home_score") or ""),
                        "venue": str(g.get("venue") or ""),
                        "tracked": "Yes" if trk else "No",
                        "periods_tracked": trk.get("periods_tracked", "") if trk else "",
                        "shifts_count": trk.get("shifts_count", 0) if trk else 0,
                        "video_url": trk.get("pbp_video_url", "") if trk else "",
                    }

        if not seen:
            for gid, trk in tracked_by_gid.items():
                seen[gid] = {
                    "game_id": gid,
                    "date": trk["game_date"],
                    "season": trk["season"],
                    "state": trk["state"],
                    "status": "Final",
                    "away_team": trk["away_team"],
                    "away_score": "",
                    "home_team": trk["home_team"],
                    "home_score": "",
                    "venue": "",
                    "tracked": "Yes",
                    "periods_tracked": trk["periods_tracked"],
                    "shifts_count": trk["shifts_count"],
                    "video_url": trk["pbp_video_url"],
                }

        rows = sorted(seen.values(), key=lambda r: (r["date"], int(r["game_id"]) if r["game_id"].isdigit() else 0), reverse=True)
        _SCHED_CACHE = rows
        _SCHED_TS = time.time()
        return rows


DATASET_COLUMNS: dict[str, list[dict[str, str]]] = {
    "pbp": [
        {"key": "date", "label": "Date", "align": "left"},
        {"key": "game_id", "label": "GameID", "align": "center"},
        {"key": "season", "label": "Season", "align": "center"},
        {"key": "state", "label": "State", "align": "center"},
        {"key": "period", "label": "Per", "align": "center"},
        {"key": "timestamp", "label": "Time", "align": "center"},
        {"key": "strength", "label": "Strength", "align": "center"},
        {"key": "score_state", "label": "Score State", "align": "center"},
        {"key": "event", "label": "Event", "align": "center"},
        {"key": "team_for", "label": "Team For", "align": "left"},
        {"key": "team_against", "label": "Against", "align": "left"},
        {"key": "shooter", "label": "Player 1", "align": "left"},
        {"key": "assist1", "label": "Player 2", "align": "left"},
        {"key": "assist2", "label": "Player 3", "align": "left"},
        {"key": "goalie", "label": "Goalie", "align": "left"},
        {"key": "x", "label": "x", "align": "center"},
        {"key": "y", "label": "y", "align": "center"},
        {"key": "xG", "label": "xG", "align": "center"},
        {"key": "on_ice_home", "label": "Home On-Ice", "align": "left"},
        {"key": "on_ice_away", "label": "Away On-Ice", "align": "left"},
        {"key": "video_url", "label": "Video", "align": "center"},
    ],
    "shifts": [
        {"key": "game_id", "label": "GameID", "align": "center"},
        {"key": "date", "label": "Date", "align": "center"},
        {"key": "season", "label": "Season", "align": "center"},
        {"key": "state", "label": "State", "align": "center"},
        {"key": "team", "label": "Team", "align": "left"},
        {"key": "opponent", "label": "Opponent", "align": "left"},
        {"key": "period", "label": "Per", "align": "center"},
        {"key": "shift_index", "label": "Shift #", "align": "center"},
        {"key": "strength_state", "label": "Strength", "align": "center"},
        {"key": "duration", "label": "Duration (s)", "align": "center"},
        {"key": "players", "label": "On-Ice Skaters", "align": "left"},
        {"key": "players_numbers", "label": "Numbers", "align": "center"},
        {"key": "goalie", "label": "Goalie", "align": "left"},
        {"key": "video_start", "label": "Video Start (s)", "align": "center"},
        {"key": "video_end", "label": "Video End (s)", "align": "center"},
    ],
    "players": [
        {"key": "player_id", "label": "ID", "align": "center"},
        {"key": "name", "label": "Player", "align": "left"},
        {"key": "team", "label": "Team", "align": "left"},
        {"key": "jersey", "label": "#", "align": "center"},
        {"key": "position", "label": "Pos", "align": "center"},
        {"key": "season", "label": "Season", "align": "center"},
        {"key": "gp", "label": "GP", "align": "center"},
        {"key": "toi_min", "label": "TOI (min)", "align": "center"},
    ],
    "schedule": [
        {"key": "game_id", "label": "GameID", "align": "center"},
        {"key": "date", "label": "Date", "align": "center"},
        {"key": "season", "label": "Season", "align": "center"},
        {"key": "state", "label": "State", "align": "center"},
        {"key": "status", "label": "Status", "align": "center"},
        {"key": "away_team", "label": "Away", "align": "left"},
        {"key": "away_score", "label": "A", "align": "center"},
        {"key": "home_team", "label": "Home", "align": "left"},
        {"key": "home_score", "label": "H", "align": "center"},
        {"key": "venue", "label": "Venue", "align": "left"},
        {"key": "tracked", "label": "Tracked", "align": "center"},
        {"key": "shifts_count", "label": "Shifts", "align": "center"},
        {"key": "video_url", "label": "Video", "align": "center"},
    ],
    "tracking": [
        {"key": "game_id", "label": "GameID", "align": "center"},
        {"key": "game_date", "label": "Date", "align": "center"},
        {"key": "season", "label": "Season", "align": "center"},
        {"key": "state", "label": "State", "align": "center"},
        {"key": "away_team", "label": "Away", "align": "left"},
        {"key": "home_team", "label": "Home", "align": "left"},
        {"key": "periods_tracked", "label": "Periods", "align": "center"},
        {"key": "shifts_count", "label": "Shifts", "align": "center"},
        {"key": "pbp_events_total", "label": "PBP Events", "align": "center"},
        {"key": "video_coverage_pct", "label": "Video %", "align": "center"},
        {"key": "pbp_video_url", "label": "Game Video", "align": "center"},
    ],
}


SHIFT_KEYS: list[str] = [c["key"] for c in DATASET_COLUMNS["shifts"]]
_SHIFT_IDX: dict[str, int] = {k: i for i, k in enumerate(SHIFT_KEYS)}


def _match_position(pos_val: str, pos_filter: str) -> bool:
    pf = pos_filter.strip().upper()
    if not pf or pf == "ALL":
        return True
    p = pos_val.strip().upper()
    if pf in ("F", "FORWARDS"):
        return p in ("F", "C", "LW", "RW", "L", "R")
    if pf in ("D", "DEFENSE"):
        return p in ("D", "LD", "RD")
    if pf in ("G", "GOALIE", "GOALIES"):
        return p in ("G", "GOALIE")
    return p == pf


def _sort_rows(rows: list[dict[str, Any]], sort_by: str, sort_dir: str) -> list[dict[str, Any]]:
    if not sort_by:
        return rows
    rev = sort_dir.lower() != "asc"

    def _key(r: dict[str, Any]) -> tuple[int, Any]:
        v = r.get(sort_by)
        if v is None or v == "":
            return (1, "")
        if isinstance(v, (int, float)):
            return (0, float(v))
        s = str(v).strip()
        try:
            return (0, float(s))
        except ValueError:
            return (0, s.lower())

    # Put empty/None values at the end regardless of sort direction
    non_empty = [r for r in rows if r.get(sort_by) not in (None, "")]
    empty = [r for r in rows if r.get(sort_by) in (None, "")]
    non_empty.sort(key=_key, reverse=rev)
    return non_empty + empty


def _row_on_ice_norm(row: dict[str, Any]) -> set[str]:
    """Normalized on-ice names for one PBP row (built on demand).

    The cache stores the raw display strings only; materializing a set per row
    cost tens of MB across the 26k-row PBP table.
    """
    names: set[str] = set()
    for txt in (row.get("on_ice_home") or "", row.get("on_ice_away") or ""):
        for part in txt.replace(" - ", ",").split(","):
            part = part.strip()
            if part:
                names.add(_norm_name(part))
    return names


def _filter_pbp_rows(args: dict[str, Any]) -> list[dict[str, Any]]:
    rows = _load_full_pbp_cache()
    team_norm = _norm_name(args["team"]) if args["team"] != "All" else ""
    s_set = set(args["seasons"])
    st_set = set(args["states"])
    g_set = set(args["games"])
    opp_set = {_norm_name(x) for x in args["opponents"]}
    pl_set = {_norm_name(x) for x in args["players"]}
    gl_set = {_norm_name(x) for x in args["goalies"]}
    oi_set = {_norm_name(x) for x in args["onice"]}
    per_set = set(args["periods"])
    ev_set = set(args["events"])
    strengths = args["strengths"]
    df, dt = args["date_from"], args["date_to"]
    search = args["search"].lower()

    out: list[dict[str, Any]] = []
    for r in rows:
        if s_set and r["season"] not in s_set:
            continue
        if st_set and r["state"] not in st_set:
            continue
        if g_set and r["game_id"] not in g_set:
            continue
        if df and r["date"] < df:
            continue
        if dt and r["date"] > dt:
            continue
        if per_set and r["period"] not in per_set:
            continue
        if ev_set and r["event"] not in ev_set:
            continue
        if pl_set and _norm_name(r["shooter"]) not in pl_set:
            continue
        if gl_set and _norm_name(r["goalie"]) not in gl_set:
            continue
        if team_norm and _norm_name(r["team_for"]) != team_norm and _norm_name(r["team_against"]) != team_norm:
            continue
        if opp_set:
            if team_norm:
                other = r["team_against"] if _norm_name(r["team_for"]) == team_norm else r["team_for"]
                if _norm_name(other) not in opp_set:
                    continue
            elif _norm_name(r["team_for"]) not in opp_set and _norm_name(r["team_against"]) not in opp_set:
                continue
        if strengths and not _strength_matches(r["strength"], strengths, is_goalie=False):
            continue
        if oi_set and not oi_set.issubset(_row_on_ice_norm(r)):
            continue
        if search:
            hay = f"{r['date']} {r['game_id']} {r['event']} {r['team_for']} {r['team_against']} {r['shooter']} {r['assist1']} {r['assist2']} {r['goalie']}".lower()
            if search not in hay:
                continue
        out.append(r)
    return out


def _filter_shifts_rows(args: dict[str, Any]) -> list[tuple]:
    rows = _load_shifts_rows_cache()
    idx = _SHIFT_IDX
    team_norm = _norm_name(args["team"]) if args["team"] != "All" else ""
    s_set = set(args["seasons"])
    st_set = set(args["states"])
    g_set = set(args["games"])
    opp_set = {_norm_name(x) for x in args["opponents"]}
    req_players = {_norm_name(x) for x in (args["players"] + args["onice"])}
    gl_set = {_norm_name(x) for x in args["goalies"]}
    per_set = set(args["periods"])
    str_bkts = {_shift_bucket(s) if s.lower() not in ("5v5", "pp", "sh", "other") else s.lower() for s in args["strengths"]}
    df, dt = args["date_from"], args["date_to"]
    search = args["search"].lower()

    out: list[tuple] = []
    for r in rows:
        if s_set and r[idx["season"]] not in s_set:
            continue
        if st_set and r[idx["state"]] not in st_set:
            continue
        if g_set and r[idx["game_id"]] not in g_set:
            continue
        if df and r[idx["date"]] and r[idx["date"]] < df:
            continue
        if dt and r[idx["date"]] and r[idx["date"]] > dt:
            continue
        if team_norm and _norm_name(r[idx["team"]]) != team_norm:
            continue
        if opp_set and _norm_name(r[idx["opponent"]]) not in opp_set:
            continue
        if per_set and r[idx["period"]] not in per_set:
            continue
        if str_bkts and _shift_bucket(r[idx["strength_state"]]) not in str_bkts:
            continue
        if gl_set and _norm_name(r[idx["goalie"]]) not in gl_set:
            continue
        if req_players:
            names = {_norm_name(x) for x in str(r[idx["players"]]).split(",") if x.strip()}
            if not (req_players & names):
                continue
        if search:
            hay = (
                f"{r[idx['game_id']]} {r[idx['date']]} {r[idx['team']]} {r[idx['opponent']]} "
                f"{r[idx['strength_state']]} {r[idx['players']]} {r[idx['goalie']]}"
            ).lower()
            if search not in hay:
                continue
        out.append(r)
    return out


def _sort_shift_rows(rows: list[tuple], sort_by: str, sort_dir: str) -> list[tuple]:
    i = _SHIFT_IDX.get(sort_by)
    if i is None:
        return rows
    rev = sort_dir.lower() != "asc"

    def _key(r: tuple) -> tuple[int, Any]:
        v = r[i]
        if v is None or v == "":
            return (1, "")
        if isinstance(v, (int, float)):
            return (0, float(v))
        s = str(v).strip()
        try:
            return (0, float(s))
        except ValueError:
            return (0, s.lower())

    non_empty = [r for r in rows if r[i] not in (None, "")]
    empty = [r for r in rows if r[i] in (None, "")]
    non_empty.sort(key=_key, reverse=rev)
    return non_empty + empty


def _filter_players_rows(args: dict[str, Any]) -> list[dict[str, Any]]:
    rows = _build_players_rows(seasons=args["seasons"] or None, states=args["states"] or None)
    team_norm = _norm_name(args["team"]) if args["team"] != "All" else ""
    pos_f = args["position"]
    search = args["search"].lower()

    out: list[dict[str, Any]] = []
    for r in rows:
        if team_norm and _norm_name(r["team"]) != team_norm:
            continue
        if pos_f and pos_f.lower() != "all" and not _match_position(r["position"], pos_f):
            continue
        if search:
            hay = f"{r['name']} {r['team']} {r['jersey']} {r['position']} {r['season']}".lower()
            if search not in hay:
                continue
        out.append(r)
    return out


def _filter_schedule_rows(args: dict[str, Any]) -> list[dict[str, Any]]:
    rows = _build_schedule_rows()
    team_norm = _norm_name(args["team"]) if args["team"] != "All" else ""
    s_set = set(args["seasons"])
    st_set = set(args["states"])
    opp_set = {_norm_name(x) for x in args["opponents"]}
    status_f = args["status"].strip().lower()
    tracked_f = args["tracked"].strip().lower()
    df, dt = args["date_from"], args["date_to"]
    search = args["search"].lower()

    out: list[dict[str, Any]] = []
    for r in rows:
        if s_set and r["season"] not in s_set:
            continue
        if st_set and r["state"] not in st_set:
            continue
        if team_norm and _norm_name(r["home_team"]) != team_norm and _norm_name(r["away_team"]) != team_norm:
            continue
        if opp_set:
            if team_norm:
                other = r["away_team"] if _norm_name(r["home_team"]) == team_norm else r["home_team"]
                if _norm_name(other) not in opp_set:
                    continue
            elif _norm_name(r["home_team"]) not in opp_set and _norm_name(r["away_team"]) not in opp_set:
                continue
        if status_f and status_f != "all" and r["status"].lower() != status_f:
            continue
        if tracked_f in ("yes", "tracked", "true") and r["tracked"] != "Yes":
            continue
        if tracked_f in ("no", "untracked", "false") and r["tracked"] != "No":
            continue
        if df and r["date"] and r["date"] < df:
            continue
        if dt and r["date"] and r["date"] > dt:
            continue
        if search:
            hay = f"{r['game_id']} {r['date']} {r['away_team']} {r['home_team']} {r['venue']} {r['status']}".lower()
            if search not in hay:
                continue
        out.append(r)
    return out


def _filter_tracking_rows(args: dict[str, Any]) -> list[dict[str, Any]]:
    rows, _ = _load_tracked_games_cache()
    team_norm = _norm_name(args["team"]) if args["team"] != "All" else ""
    s_set = set(args["seasons"])
    st_set = set(args["states"])
    g_set = set(args["games"])
    opp_set = {_norm_name(x) for x in args["opponents"]}
    df, dt = args["date_from"], args["date_to"]
    search = args["search"].lower()

    out: list[dict[str, Any]] = []
    for r in rows:
        if s_set and r["season"] not in s_set:
            continue
        if st_set and r["state"] not in st_set:
            continue
        if g_set and r["game_id"] not in g_set:
            continue
        if team_norm and _norm_name(r["home_team"]) != team_norm and _norm_name(r["away_team"]) != team_norm:
            continue
        if opp_set:
            if team_norm:
                other = r["away_team"] if _norm_name(r["home_team"]) == team_norm else r["home_team"]
                if _norm_name(other) not in opp_set:
                    continue
            elif _norm_name(r["home_team"]) not in opp_set and _norm_name(r["away_team"]) not in opp_set:
                continue
        if df and r["game_date"] and r["game_date"] < df:
            continue
        if dt and r["game_date"] and r["game_date"] > dt:
            continue
        if search:
            hay = f"{r['game_id']} {r['game_date']} {r['away_team']} {r['home_team']} {r['periods_tracked']}".lower()
            if search not in hay:
                continue
        out.append(r)
    return out


def _parse_query_args() -> dict[str, Any]:
    return {
        "dataset": request.args.get("dataset", "pbp").strip().lower() or "pbp",
        "team": request.args.get("team", "All").strip() or "All",
        "seasons": _effective_single_or_multi("season", "seasons"),
        "states": _effective_single_or_multi("season_state", "season_states"),
        "strengths": _effective_single_or_multi("strength", "strengths"),
        "games": _split_multi("games"),
        "opponents": _split_multi("opponents"),
        "players": _split_multi("players"),
        "goalies": _split_multi("goalies"),
        "onice": _split_multi("onice"),
        "periods": _split_multi("periods"),
        "events": _split_multi("events"),
        "position": request.args.get("position", "All").strip() or "All",
        "status": request.args.get("status", "All").strip() or "All",
        "tracked": request.args.get("tracked", "All").strip() or "All",
        "search": request.args.get("search", "").strip(),
        "date_from": request.args.get("date_from", "").strip(),
        "date_to": request.args.get("date_to", "").strip(),
        "sort_by": request.args.get("sort_by", "").strip(),
        "sort_dir": request.args.get("sort_dir", "desc").strip().lower() or "desc",
    }


def _query_dataset(args: dict[str, Any]) -> tuple[str, list[Any], list[dict[str, str]]]:
    ds = args["dataset"]
    if ds not in DATASET_COLUMNS:
        ds = "pbp"
    if ds == "pbp":
        rows: list[Any] = _filter_pbp_rows(args)
        if args["sort_by"]:
            rows = _sort_rows(rows, args["sort_by"], args["sort_dir"])
    elif ds == "shifts":
        rows = _filter_shifts_rows(args)
        if args["sort_by"]:
            rows = _sort_shift_rows(rows, args["sort_by"], args["sort_dir"])
    elif ds == "players":
        rows = _filter_players_rows(args)
        if args["sort_by"]:
            rows = _sort_rows(rows, args["sort_by"], args["sort_dir"])
    elif ds == "schedule":
        rows = _filter_schedule_rows(args)
        if args["sort_by"]:
            rows = _sort_rows(rows, args["sort_by"], args["sort_dir"])
    else:
        rows = _filter_tracking_rows(args)
        if args["sort_by"]:
            rows = _sort_rows(rows, args["sort_by"], args["sort_dir"])

    return ds, rows, DATASET_COLUMNS[ds]


def _public_row(row: dict[str, Any]) -> dict[str, Any]:
    """Strip private ``_``-prefixed keys, without copying when there are none."""
    if not any(k.startswith("_") for k in row):
        return row
    return {k: v for k, v in row.items() if not k.startswith("_")}


@data_hub_bp.route("/api/data/filters")
def data_filters():
    sched = _build_schedule_rows()
    players, goalies, _ = _player_directory()
    teams = sorted({str(t.get("name") or "").strip() for t in _load_teams() if t.get("name")})
    seasons = sorted(_SEASON_MAPPING, reverse=True) or sorted(
        {str(g.get("season") or "") for g in sched if g.get("season")}, reverse=True
    )
    states = ["Regular Season", "Playoffs"]
    onice = sorted(set(players) | set(goalies))
    periods = ["1", "2", "3", "OT"]
    events = ["Shot", "Goal", "Block", "Miss", "Penalty"]
    statuses = sorted({r["status"] for r in sched if r.get("status")})
    strengths = [
        {"value": "5v5", "label": "5v5"},
        {"value": "PP", "label": "PP (5v4 / 5v3 / 4v3)"},
        {"value": "SH", "label": "SH (4v5 / 3v5 / 3v4)"},
        {"value": "Other", "label": "Other (4v4 / 3v3 / EN)"},
    ]
    positions = [
        {"value": "All", "label": "All Positions"},
        {"value": "F", "label": "Forwards (F/C/LW/RW)"},
        {"value": "D", "label": "Defense (D/LD/RD)"},
        {"value": "G", "label": "Goalies (G)"},
    ]
    return jsonify({
        "teams": teams,
        "opponents": teams,
        "seasons": seasons,
        "season_states": states,
        "strengths": strengths,
        "periods": periods,
        "events": events,
        "players": players,
        "goalies": goalies,
        "onice": onice,
        "statuses": statuses,
        "positions": positions,
        "tracking_meta": TRACKING_META,
    })


@data_hub_bp.route("/api/data/games")
def data_games():
    args = _parse_query_args()
    ds = args["dataset"]
    team_norm = _norm_name(args["team"]) if args["team"] != "All" else ""
    s_set = set(args["seasons"])
    st_set = set(args["states"])
    opp_set = {_norm_name(x) for x in args["opponents"]}
    df, dt = args["date_from"], args["date_to"]

    games_map: dict[str, tuple[str, str]] = {}
    if ds in ("shifts", "tracking"):
        tracked_rows, _ = _load_tracked_games_cache()
        for r in tracked_rows:
            if s_set and r["season"] not in s_set:
                continue
            if st_set and r["state"] not in st_set:
                continue
            if team_norm and _norm_name(r["home_team"]) != team_norm and _norm_name(r["away_team"]) != team_norm:
                continue
            if opp_set:
                if team_norm:
                    other = r["away_team"] if _norm_name(r["home_team"]) == team_norm else r["home_team"]
                    if _norm_name(other) not in opp_set:
                        continue
                elif _norm_name(r["home_team"]) not in opp_set and _norm_name(r["away_team"]) not in opp_set:
                    continue
            if df and r["game_date"] and r["game_date"] < df:
                continue
            if dt and r["game_date"] and r["game_date"] > dt:
                continue
            gid = r["game_id"]
            lbl = f"{r['game_date']} {r['away_team']} at {r['home_team']}"
            games_map[gid] = (r["game_date"], lbl)
    else:
        for r in _load_full_pbp_cache():
            if s_set and r["season"] not in s_set:
                continue
            if st_set and r["state"] not in st_set:
                continue
            if team_norm and _norm_name(r["team_for"]) != team_norm and _norm_name(r["team_against"]) != team_norm:
                continue
            if opp_set:
                if team_norm:
                    other = r["team_against"] if _norm_name(r["team_for"]) == team_norm else r["team_for"]
                    if _norm_name(other) not in opp_set:
                        continue
                elif _norm_name(r["team_for"]) not in opp_set and _norm_name(r["team_against"]) not in opp_set:
                    continue
            if df and r["date"] and r["date"] < df:
                continue
            if dt and r["date"] and r["date"] > dt:
                continue
            gid = r["game_id"]
            if gid and gid not in games_map:
                lbl = (
                    f"{r['date']} {r['away_team']} at {r['home_team']}"
                    if r["away_team"] and r["home_team"]
                    else f"{r['date']} {gid}"
                )
                games_map[gid] = (r["date"], lbl)

    out = [
        {"value": gid, "label": lbl}
        for gid, (_, lbl) in sorted(
            games_map.items(),
            key=lambda kv: (kv[1][0], int(kv[0]) if kv[0].isdigit() else 0),
            reverse=True,
        )
    ]
    return jsonify({"games": out})


@data_hub_bp.route("/api/data/query")
def data_query():
    args = _parse_query_args()
    ds, rows, columns = _query_dataset(args)
    try:
        page = max(1, int(request.args.get("page", 1)))
    except ValueError:
        page = 1
    try:
        page_size = max(1, min(500, int(request.args.get("page_size", 100))))
    except ValueError:
        page_size = 100

    total = len(rows)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = min(page, total_pages)
    start = (page - 1) * page_size
    if ds == "shifts":
        page_rows = [dict(zip(SHIFT_KEYS, r)) for r in rows[start : start + page_size]]
    else:
        page_rows = [_public_row(r) for r in rows[start : start + page_size]]

    return jsonify({
        "dataset": ds,
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
        "columns": columns,
        "rows": page_rows,
    })


@data_hub_bp.route("/api/data/export")
def data_export():
    args = _parse_query_args()
    with _HEAVY_SEM:
        ds, rows, columns = _query_dataset(args)

        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow([c["label"] for c in columns])
        keys = [c["key"] for c in columns]
        for r in rows:
            if ds == "shifts":
                r = dict(zip(SHIFT_KEYS, r))
            writer.writerow(["" if r.get(k) is None else r.get(k) for k in keys])

        payload = buf.getvalue().encode("utf-8-sig")

    team_slug = args["team"].lower().replace(" ", "_") if args["team"] != "All" else "all"
    filename = f"pwhl_{ds}_{team_slug}.csv"
    return Response(
        payload,
        mimetype="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@data_hub_bp.route("/api/data/pbp")
def data_pbp():
    """Backwards-compatible Play-by-Play endpoint powered by full Supabase `pwhl_pbp`."""
    args = _parse_query_args()
    args["dataset"] = "pbp"
    with _HEAVY_SEM:
        rows = _filter_pbp_rows(args)
        clean_rows = [_public_row(r) for r in rows]
    return jsonify({"rows": clean_rows, "count": len(clean_rows)})
