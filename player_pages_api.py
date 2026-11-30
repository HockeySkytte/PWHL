"""Supabase-backed Skaters Shooting & Goalies Goaltending API blueprint (`player_pages_bp`).

Serves fast, TTL-cached shot-level data (including coordinates, `box_id`, `xg`,
`score_state`, `video_time`, `video_url`, and player headshots) from Supabase
`pwhl_pbp`, `pwhl_lineups`, and `pwhl_players` across all PWHL seasons
(2023/2024, 2024/2025, 2025/2026 — Regular Season & Playoffs).
"""
from __future__ import annotations

import gc
import json
import math
import sys
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from flask import Blueprint, jsonify, request

from cache_gate import COLD_LOAD

from line_tool_api import (
    _extract_yt_id,
    _load_supabase_creds,
    _load_teams,
    _norm_name,
)

player_pages_bp = Blueprint("player_pages", __name__)

_CACHE_TTL = 600.0  # 10 minutes
_CACHE_LOCK = threading.Lock()
_CACHE_DATA: dict[str, Any] = {}
_CACHE_TS: float = 0.0

_SHIFTS_TOI_LOCK = threading.Lock()
_SHIFTS_TOI_CACHE: dict[str, Any] = {}
_SHIFTS_TOI_TS: float = 0.0

_SHOT_EVENTS = ("Shot", "Goal", "Block", "Miss", "Penaltyshot")
PP_STRENGTHS = {"5v4", "5v3", "4v3"}
SH_STRENGTHS = {"4v5", "3v5", "3v4"}
CORE_STRENGTHS = {"5v5"} | PP_STRENGTHS | SH_STRENGTHS
GROUPED_STRENGTHS = ["5v5", "PP", "SH", "Other"]


_SB_SESSION = requests.Session()
_SB_ADAPTER = HTTPAdapter(pool_connections=16, pool_maxsize=16)
_SB_SESSION.mount("https://", _SB_ADAPTER)
_SB_SESSION.mount("http://", _SB_ADAPTER)


def _sb_fetch_range(
    url: str,
    key: str,
    table: str,
    params: dict[str, str],
    offset: int,
    limit: int = 1000,
) -> list[dict[str, Any]]:
    resp = _SB_SESSION.get(
        f"{url}/rest/v1/{table}",
        params=params,
        headers={
            "apikey": key,
            "Authorization": f"Bearer {key}",
            "Range-Unit": "items",
            "Range": f"{offset}-{offset + limit - 1}",
        },
        timeout=25,
    )
    resp.raise_for_status()
    return resp.json()


def _sb_iter_pages(
    url: str,
    key: str,
    table: str,
    params: dict[str, str],
    page_size: int = 1000,
):
    """Yield Supabase result pages one at a time.

    Callers that transform rows (rather than just collecting them) should use
    this instead of `_sb_fetch_all`, so the raw page and its parsed copy are
    never both fully resident.
    """
    page_size = max(1, min(int(page_size), 1000))
    resp = _SB_SESSION.get(
        f"{url}/rest/v1/{table}",
        params=params,
        headers={
            "apikey": key,
            "Authorization": f"Bearer {key}",
            "Prefer": "count=exact",
            "Range-Unit": "items",
            "Range": "0-0",
        },
        timeout=25,
    )
    resp.raise_for_status()
    cr = resp.headers.get("Content-Range", "")
    total = 0
    if "/" in cr:
        try:
            total = int(cr.split("/", 1)[1])
        except ValueError:
            total = 0
    if total <= 0:
        return
    if total == 1:
        data = resp.json()
        if isinstance(data, list):
            yield data
        return

    offsets = list(range(0, total, page_size))
    batch_size = 4
    with ThreadPoolExecutor(max_workers=min(batch_size, max(1, len(offsets)))) as ex:
        for i in range(0, len(offsets), batch_size):
            wave = offsets[i : i + batch_size]
            futs = [
                ex.submit(_sb_fetch_range, url, key, table, params, off, page_size)
                for off in wave
            ]
            for fut in futs:
                chunk = fut.result()
                if chunk:
                    yield chunk


def _sb_fetch_all(
    url: str,
    key: str,
    table: str,
    params: dict[str, str],
    page_size: int = 1000,
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for chunk in _sb_iter_pages(url, key, table, params, page_size):
        out.extend(chunk)
    return out


def _team_code_from_name(team_name: str, teams_by_name: dict[str, dict[str, Any]]) -> tuple[str, str]:
    if not team_name:
        return "", ""
    t = teams_by_name.get(team_name.strip().lower())
    if t:
        return str(t.get("code") or ""), str(t.get("color") or "")
    # Try normalized match (e.g. accent differences like Montréal vs Montreal)
    nn = _norm_name(team_name)
    for rec in teams_by_name.values():
        if _norm_name(rec.get("name", "")) == nn:
            return str(rec.get("code") or ""), str(rec.get("color") or "")
    # Fallback 3-letter abbreviation
    parts = [p for p in team_name.strip().split() if p]
    code = parts[0][:3].upper() if parts else ""
    return code, ""


def _safe_float(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        f = float(v)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def _normalize_outcome(ev: str) -> str:
    e = (ev or "").strip()
    if e == "Goal":
        return "Goal"
    if e in ("Shot", "Penaltyshot"):
        return "On Net"
    if e == "Block":
        return "Block"
    if e == "Miss":
        return "Miss"
    return "On Net"


def _load_player_pages_cache(force: bool = False) -> dict[str, Any]:
    global _CACHE_DATA, _CACHE_TS
    now = time.time()
    with _CACHE_LOCK:
        if not force and _CACHE_DATA and (now - _CACHE_TS) < _CACHE_TTL:
            return _CACHE_DATA

    url, key = _load_supabase_creds()
    if not url or not key:
        return {
            "events": [],
            "skaters": [],
            "goalies": [],
            "seasons": [],
            "season_states": [],
            "strengths": [],
            "profiles": {},
        }

    # Serialise with the other large caches so two cold builds can't double the
    # transient allocation on the 512 MB instance.
    with COLD_LOAD:
        return _build_player_pages_cache(url, key)


def _intern(val: str) -> str:
    return sys.intern(val) if val else ""


class _SlotDict:
    """Compact read-only Mapping backed by `__slots__` (~6x smaller than dict)."""

    __slots__ = ()

    def __getitem__(self, key: str) -> Any:
        try:
            return getattr(self, key)
        except AttributeError as exc:
            raise KeyError(key) from exc

    def get(self, key: str, default: Any = None) -> Any:
        return getattr(self, key, default)

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and hasattr(self, key)

    def keys(self) -> tuple[str, ...]:
        return self.__slots__

    def items(self):
        return [(k, getattr(self, k)) for k in self.__slots__]

    def to_dict(self) -> dict[str, Any]:
        return {k: getattr(self, k) for k in self.__slots__}


class _ShotEvent(_SlotDict):
    __slots__ = (
        "gameId", "eventId", "date", "season", "state", "period", "timestamp",
        "strength", "scoreState", "event", "outcome", "goal", "shot",
        "x", "y", "boxId", "xG", "shotDistance",
        "forTeam", "forTeamCode", "opponent", "opponentCode",
        "homeTeam", "awayTeam", "isHomeFor",
        "shooter", "a1", "a2", "goalie",
        "homeOnIce", "awayOnIce",
        "videoId", "videoUrl", "videoTime",
    )

    def __init__(self, *vals: Any) -> None:
        for slot, val in zip(self.__slots__, vals):
            setattr(self, slot, val)


class _LineupRow(_SlotDict):
    __slots__ = ("gameId", "season", "state", "team", "name", "position", "toiSec")

    def __init__(self, *vals: Any) -> None:
        for slot, val in zip(self.__slots__, vals):
            setattr(self, slot, val)


class _ZoneTimeTeamRow(_SlotDict):
    __slots__ = ("gameId", "season", "state", "team", "teamName", "strength", "liveS", "ozS", "nzS", "dzS")

    def __init__(self, *vals: Any) -> None:
        for slot, val in zip(self.__slots__, vals):
            setattr(self, slot, val)


class _ZoneTimePlayerRow(_SlotDict):
    __slots__ = (
        "gameId", "season", "state", "team", "playerId", "name",
        "liveS", "ozS", "nzS", "dzS", "ev5v5LiveS", "ev5v5OzPct", "ev5v5DzPct",
    )

    def __init__(self, *vals: Any) -> None:
        for slot, val in zip(self.__slots__, vals):
            setattr(self, slot, val)


def _build_player_pages_cache(url: str, key: str) -> dict[str, Any]:
    global _CACHE_DATA, _CACHE_TS
    teams_raw = _load_teams()
    teams_by_name: dict[str, dict[str, Any]] = {}
    teams_by_id: dict[int, dict[str, Any]] = {}
    for info in teams_raw:
        nm = _intern(str(info.get("name") or "").strip())
        rec = {
            "code": _intern(str(info.get("code") or "").upper()),
            "name": nm,
            "color": _intern(str(info.get("color") or "#8E7CD6")),
            "id": info.get("id"),
        }
        if nm:
            teams_by_name[nm.lower()] = rec
        if info.get("id"):
            try:
                teams_by_id[int(info["id"])] = rec
            except (TypeError, ValueError):
                pass

    pbp_cols = (
        "game_id,event_id,game_date,timestamp,event,team,venue,team_home,team_away,"
        "period,strength,p1_name,p2_name,p3_name,goalie_name,"
        "home_players_names,away_players_names,x,y,xg,score_state,box_id,season,state,"
        "video_time,video_url"
    )
    lineup_cols = "game_id,game_date,team,number,name,position,toi,season,state"
    player_cols = "player_id,name,jersey_number,position,team_id"
    zt_team_cols = "game_id,season,state,team,team_name,strength,live_s,oz_s,nz_s,dz_s"
    zt_player_cols = "game_id,season,state,team,player_id,name,live_on_ice_s,oz_s,nz_s,dz_s,ev5v5_live_s,ev5v5_oz_pct,ev5v5_dz_pct"

    # Fetch the 4 smaller tables first so they are compacted & freed before
    # streaming the larger pwhl_pbp table, keeping peak RAM low.
    with ThreadPoolExecutor(max_workers=4) as ex:
        fut_lineups = ex.submit(
            _sb_fetch_all,
            url,
            key,
            "pwhl_lineups",
            {
                "select": lineup_cols,
                "order": "game_date.asc,game_id.asc",
            },
        )
        fut_players = ex.submit(
            _sb_fetch_all,
            url,
            key,
            "pwhl_players",
            {"select": player_cols},
        )
        fut_zt_teams = ex.submit(
            _sb_fetch_all,
            url,
            key,
            "pwhl_zone_time",
            {
                "select": zt_team_cols,
                "period": "eq.ALL",
            },
        )
        fut_zt_players = ex.submit(
            _sb_fetch_all,
            url,
            key,
            "pwhl_zone_time_players",
            {"select": zt_player_cols},
        )
        lineup_rows = fut_lineups.result()
        player_rows = fut_players.result()
        zt_team_rows = fut_zt_teams.result()
        zt_player_rows = fut_zt_players.result()

    # Build player directory keyed by normalized name -> canonical display name & profile
    players_by_norm: dict[str, dict[str, Any]] = {}
    for pr in player_rows:
        nm = _intern(str(pr.get("name") or "").strip())
        if not nm:
            continue
        nn = _norm_name(nm)
        tid = pr.get("team_id")
        t_rec = teams_by_id.get(int(tid)) if tid is not None else None
        players_by_norm[nn] = {
            "playerId": pr.get("player_id"),
            "name": nm,
            "jersey": _intern(str(pr.get("jersey_number") or "")),
            "position": _intern(str(pr.get("position") or "").upper()),
            "team": t_rec["name"] if t_rec else "",
            "teamCode": t_rec["code"] if t_rec else "",
            "teamColor": t_rec["color"] if t_rec else "",
        }
    del player_rows

    # Enrich from lineups (gives latest team/jersey/position across all seasons + skater vs goalie sets)
    skaters_set: set[str] = set()
    goalies_set: set[str] = set()
    lineup_latest: dict[str, dict[str, Any]] = {}
    team_jersey_latest: dict[tuple[str, str], tuple[str, str, str]] = {}
    lineups: list[_LineupRow] = []
    for lr in lineup_rows:
        nm = _intern(str(lr.get("name") or "").strip())
        if not nm:
            continue
        pos = _intern(str(lr.get("position") or "").strip().upper())
        if pos in ("G", "GOALIE"):
            goalies_set.add(nm)
        else:
            skaters_set.add(nm)
        gd = _intern(str(lr.get("game_date") or ""))
        tm = _intern(str(lr.get("team") or "").strip())
        j_str = _intern(str(lr.get("number") or "").strip())
        s_str = _intern(str(lr.get("season") or "").strip())
        t_cd, _ = _team_code_from_name(tm, teams_by_name)
        if t_cd and j_str:
            prev_tj = team_jersey_latest.get((t_cd, j_str))
            if prev_tj is None or (s_str, gd) >= (prev_tj[0], prev_tj[1]):
                team_jersey_latest[(t_cd, j_str)] = (s_str, gd, nm)
        prev = lineup_latest.get(nm)
        if prev is None or gd >= prev.get("game_date", ""):
            lineup_latest[nm] = {
                "game_date": gd,
                "team": tm,
                "jersey": j_str,
                "position": pos,
            }
        lineups.append(_LineupRow(
            lr.get("game_id"),
            s_str,
            _intern(str(lr.get("state") or "").strip()),
            tm,
            nm,
            pos,
            _safe_float(lr.get("toi")) or 0.0,
        ))
    del lineup_rows

    # Stream PBP shot attempts page-by-page into compact __slots__ _ShotEvent objects
    events: list[_ShotEvent] = []
    seasons_set: set[str] = set()
    states_set: set[str] = set()
    strengths_set: set[str] = set()

    pbp_pages = _sb_iter_pages(
        url,
        key,
        "pwhl_pbp",
        {
            "select": pbp_cols,
            "event": f"in.({','.join(_SHOT_EVENTS)})",
            "order": "game_date.asc,game_id.asc,event_id.asc",
        },
        page_size=1000,
    )
    for page in pbp_pages:
        for r in page:
            ev = _intern(str(r.get("event") or "").strip())
            if ev not in _SHOT_EVENTS:
                continue
            season = _intern(str(r.get("season") or "").strip())
            state = _intern(str(r.get("state") or "").strip())
            strength = _intern(str(r.get("strength") or "").strip())
            if season:
                seasons_set.add(season)
            if state:
                states_set.add(state)
            if strength:
                strengths_set.add(strength)

            team_for = _intern(str(r.get("team") or "").strip())
            home = _intern(str(r.get("team_home") or "").strip())
            away = _intern(str(r.get("team_away") or "").strip())
            venue = str(r.get("venue") or "").strip().lower()
            is_home_for = venue == "home" or (bool(team_for) and team_for == home)
            if is_home_for:
                opponent = away
            elif venue == "away" or (team_for and team_for == away):
                opponent = home
            else:
                opponent = away if team_for == home else home

            opp_code, _ = _team_code_from_name(opponent, teams_by_name)
            for_code, _ = _team_code_from_name(team_for, teams_by_name)
            opp_code = _intern(opp_code or opponent)
            for_code = _intern(for_code)

            shooter = _intern(str(r.get("p1_name") or "").strip())
            a1 = _intern(str(r.get("p2_name") or "").strip())
            a2 = _intern(str(r.get("p3_name") or "").strip())
            goalie = _intern(str(r.get("goalie_name") or "").strip())
            if shooter and shooter not in goalies_set:
                skaters_set.add(shooter)
            if goalie:
                goalies_set.add(goalie)

            home_raw = str(r.get("home_players_names") or "")
            away_raw = str(r.get("away_players_names") or "")
            home_on_ice = tuple(_intern(p.strip()) for p in home_raw.split(" - ") if p.strip()) if home_raw else ()
            away_on_ice = tuple(_intern(p.strip()) for p in away_raw.split(" - ") if p.strip()) if away_raw else ()

            x = _safe_float(r.get("x"))
            y = _safe_float(r.get("y"))
            xg = _safe_float(r.get("xg")) or 0.0
            dist = round(math.hypot(89.0 - x, y), 1) if (x is not None and y is not None) else None
            vtime = _safe_float(r.get("video_time"))
            vurl = _intern(str(r.get("video_url") or "").strip())
            vid = _intern(_extract_yt_id(vurl)) if (vurl and vtime is not None) else ""

            outcome = _intern(_normalize_outcome(ev))
            is_goal = 1 if outcome == "Goal" else 0
            is_shot = 1 if outcome in ("Goal", "On Net") else 0

            events.append(_ShotEvent(
                r.get("game_id"),
                r.get("event_id"),
                _intern(str(r.get("game_date") or "")),
                season,
                state,
                _intern(str(r.get("period") or "")),
                str(r.get("timestamp") or ""),
                strength,
                _intern(str(r.get("score_state") if r.get("score_state") is not None else "")),
                ev,
                outcome,
                is_goal,
                is_shot,
                x,
                y,
                _intern(str(r.get("box_id") or "").strip()),
                round(xg, 4),
                dist,
                team_for,
                for_code,
                opponent,
                opp_code,
                home,
                away,
                is_home_for,
                shooter,
                a1,
                a2,
                goalie,
                home_on_ice,
                away_on_ice,
                vid,
                vurl if vid else "",
                round(vtime, 2) if vid else None,
            ))

    # Build unified profiles map by display name
    profiles: dict[str, dict[str, Any]] = {}
    for nm in skaters_set | goalies_set:
        nn = _norm_name(nm)
        pinfo = players_by_norm.get(nn, {})
        linfo = lineup_latest.get(nm, {})
        team_nm = linfo.get("team") or pinfo.get("team") or ""
        t_code, t_color = _team_code_from_name(team_nm, teams_by_name)
        pid = pinfo.get("playerId")
        profiles[nm] = {
            "playerId": pid,
            "name": nm,
            "team": team_nm,
            "teamCode": t_code or pinfo.get("teamCode") or "",
            "teamColor": t_color or pinfo.get("teamColor") or "#7B5CFF",
            "position": pinfo.get("position") or linfo.get("position") or ("G" if nm in goalies_set else ""),
            "jersey": linfo.get("jersey") or pinfo.get("jersey") or "",
            "headshotUrl": f"/api/pwhl/headshot/{pid}.jpg" if pid else "",
        }

    # Remove goalies from skaters_set if any overlap
    skaters_clean = sorted(skaters_set - goalies_set, key=lambda s: s.lower())
    goalies_clean = sorted(goalies_set, key=lambda s: s.lower())

    # Sort seasons newest-first
    seasons_sorted = sorted(seasons_set, reverse=True)
    states_sorted = sorted(states_set)
    strengths_sorted = sorted(strengths_set)

    # Index events by shooter & goalie for O(1) lookup
    by_shooter: dict[str, list[dict[str, Any]]] = {}
    by_goalie: dict[str, list[dict[str, Any]]] = {}
    for e in events:
        sh = e["shooter"]
        if sh:
            by_shooter.setdefault(sh, []).append(e)
        gl = e["goalie"]
        if gl:
            by_goalie.setdefault(gl, []).append(e)

    zone_time_teams: list[_ZoneTimeTeamRow] = []
    for zr in zt_team_rows:
        zone_time_teams.append(_ZoneTimeTeamRow(
            zr.get("game_id"),
            _intern(str(zr.get("season") or "").strip()),
            _intern(str(zr.get("state") or "").strip()),
            _intern(str(zr.get("team") or "").strip().upper()),
            _intern(str(zr.get("team_name") or "").strip()),
            _intern(str(zr.get("strength") or "").strip()),
            _safe_float(zr.get("live_s")) or 0.0,
            _safe_float(zr.get("oz_s")) or 0.0,
            _safe_float(zr.get("nz_s")) or 0.0,
            _safe_float(zr.get("dz_s")) or 0.0,
        ))
    del zt_team_rows

    # Name normalization indexes so accent/case variants resolve cleanly
    norm_skater_map = {_norm_name(nm): nm for nm in skaters_clean}
    norm_goalie_map = {_norm_name(nm): nm for nm in goalies_clean}

    pid_to_name: dict[int, str] = {}
    for nn, pinfo in players_by_norm.items():
        pid = pinfo.get("playerId")
        if pid in (None, ""):
            continue
        try:
            pid_i = int(pid)
        except (TypeError, ValueError):
            continue
        canon = norm_skater_map.get(nn) or norm_goalie_map.get(nn) or ""
        if not canon:
            t_cd = str(pinfo.get("teamCode") or "").strip().upper()
            j_str = str(pinfo.get("jersey") or "").strip()
            if t_cd and j_str and (t_cd, j_str) in team_jersey_latest:
                canon = team_jersey_latest[(t_cd, j_str)][2]
            else:
                canon = pinfo.get("name") or ""
        if canon:
            pid_to_name[pid_i] = canon

    zone_time_players: list[_ZoneTimePlayerRow] = []
    for zpr in zt_player_rows:
        pid_raw = zpr.get("player_id")
        pid_i = None
        if pid_raw not in (None, ""):
            try:
                pid_i = int(pid_raw)
            except (TypeError, ValueError):
                pid_i = None
        raw_nm = _intern(str(zpr.get("name") or "").strip())
        nm = (pid_to_name.get(pid_i) if pid_i is not None else None) or raw_nm
        if not nm:
            continue
        zone_time_players.append(_ZoneTimePlayerRow(
            zpr.get("game_id"),
            _intern(str(zpr.get("season") or "").strip()),
            _intern(str(zpr.get("state") or "").strip()),
            _intern(str(zpr.get("team") or "").strip().upper()),
            pid_i,
            nm,
            _safe_float(zpr.get("live_on_ice_s")) or 0.0,
            _safe_float(zpr.get("oz_s")) or 0.0,
            _safe_float(zpr.get("nz_s")) or 0.0,
            _safe_float(zpr.get("dz_s")) or 0.0,
            _safe_float(zpr.get("ev5v5_live_s")) or 0.0,
            _safe_float(zpr.get("ev5v5_oz_pct")),
            _safe_float(zpr.get("ev5v5_dz_pct")),
        ))
    del zt_player_rows

    # Build fast video lookup for Report shotmap enrichment (keyed by game/period/time/event[/shooter])
    video_exact: dict[tuple[str, str, str, str, str], tuple[str, float]] = {}
    video_fallback: dict[tuple[str, str, str, str], tuple[str, float]] = {}
    for e in events:
        vid = e.videoId
        vt = e.videoTime
        if not vid or vt is None:
            continue
        gid_s = _intern(str(e.gameId or ""))
        per_s = e.period
        ts_s = e.timestamp
        ev_s = e.event
        sh_s = e.shooter
        video_exact[(gid_s, per_s, ts_s, ev_s, sh_s)] = (vid, float(vt))
        video_fallback.setdefault((gid_s, per_s, ts_s, ev_s), (vid, float(vt)))

    data = {
        "events": events,
        "by_shooter": by_shooter,
        "by_goalie": by_goalie,
        "lineups": lineups,
        "zone_time_teams": zone_time_teams,
        "zone_time_players": zone_time_players,
        "skaters": skaters_clean,
        "goalies": goalies_clean,
        "norm_skater_map": norm_skater_map,
        "norm_goalie_map": norm_goalie_map,
        "pid_to_name": pid_to_name,
        "video_exact": video_exact,
        "video_fallback": video_fallback,
        "teams_by_name": teams_by_name,
        "seasons": seasons_sorted,
        "season_states": states_sorted,
        "strengths": strengths_sorted,
        "profiles": profiles,
    }
    with _CACHE_LOCK:
        _CACHE_DATA = data
        _CACHE_TS = time.time()
    gc.collect()
    return data


def _get_multi_arg(name: str) -> list[str]:
    vals = request.args.getlist(name)
    out: list[str] = []
    for v in vals:
        for part in str(v).split(","):
            p = part.strip()
            if p and p.lower() != "all":
                out.append(p)
    return out


def _strength_matches(raw_strength: str, strengths: list[str], is_goalie: bool = False) -> bool:
    if not strengths:
        return True
    s = str(raw_strength or "").strip()
    for tok in strengths:
        tl = str(tok or "").strip().lower()
        if not tl or tl == "all":
            return True
        if tl == "5v5":
            if s == "5v5":
                return True
        elif tl == "pp":
            target = SH_STRENGTHS if is_goalie else PP_STRENGTHS
            if s in target:
                return True
        elif tl == "sh":
            target = PP_STRENGTHS if is_goalie else SH_STRENGTHS
            if s in target:
                return True
        elif tl == "other":
            if s not in CORE_STRENGTHS:
                return True
        elif s == tok:
            return True
    return False


def _filter_events(
    evts: list[dict[str, Any]],
    seasons: list[str],
    states: list[str],
    strengths: list[str],
    is_goalie: bool = False,
) -> list[dict[str, Any]]:
    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None
    has_str = bool(strengths)
    if not s_set and not st_set and not has_str:
        return evts
    res = []
    for e in evts:
        if s_set and e["season"] not in s_set:
            continue
        if st_set and e["state"] not in st_set:
            continue
        if has_str and not _strength_matches(e.get("strength", ""), strengths, is_goalie=is_goalie):
            continue
        res.append(e)
    return res


@player_pages_bp.route("/api/skaters/shooting-meta")
def skaters_shooting_meta():
    cache = _load_player_pages_cache()
    skaters = cache["skaters"]
    default_player = "Marie-Philip Poulin" if "Marie-Philip Poulin" in skaters else (skaters[0] if skaters else "")
    return jsonify({
        "players": skaters,
        "defaultPlayer": default_player,
        "seasons": cache["seasons"],
        "season_states": cache["season_states"],
        "strengths": GROUPED_STRENGTHS,
    })


@player_pages_bp.route("/api/goalies/goaltending-meta")
def goalies_goaltending_meta():
    cache = _load_player_pages_cache()
    goalies = cache["goalies"]
    default_player = "Aerin Frankel" if "Aerin Frankel" in goalies else (goalies[0] if goalies else "")
    return jsonify({
        "players": goalies,
        "defaultPlayer": default_player,
        "seasons": cache["seasons"],
        "season_states": cache["season_states"],
        "strengths": GROUPED_STRENGTHS,
    })


@player_pages_bp.route("/api/skaters/shooting")
def skaters_shooting():
    player = request.args.get("player", "").strip()
    if not player:
        return jsonify({"player": "", "profile": {}, "events": [], "goalies": []})

    cache = _load_player_pages_cache()
    seasons = _get_multi_arg("seasons")
    states = _get_multi_arg("season_states")
    strengths = _get_multi_arg("strengths")

    raw_evts = cache["by_shooter"].get(player, [])
    evts = _filter_events(raw_evts, seasons, states, strengths)

    # Aggregate opponent goalies (SOG only = Shot + Goal, matching NHL table)
    g_agg: dict[str, dict[str, Any]] = {}
    for e in evts:
        if not e["shot"]:
            continue
        gname = e["goalie"] or "Empty Net"
        rec = g_agg.setdefault(gname, {"name": gname, "shots": 0, "xG": 0.0, "goals": 0})
        rec["shots"] += 1
        rec["xG"] += e["xG"]
        if e["goal"]:
            rec["goals"] += 1

    goalies = []
    for rec in g_agg.values():
        xg = round(rec["xG"], 2)
        gax = round(rec["goals"] - rec["xG"], 2)
        goalies.append({
            "name": rec["name"],
            "shots": rec["shots"],
            "xG": xg,
            "goals": rec["goals"],
            "gax": gax,
        })
    goalies.sort(key=lambda r: (-r["gax"], -r["shots"], r["name"]))

    profile = dict(cache["profiles"].get(player, {"name": player}))
    if evts and not profile.get("team"):
        profile["team"] = evts[-1]["forTeam"]
        profile["teamCode"] = evts[-1]["forTeamCode"]

    return jsonify({
        "player": player,
        "profile": profile,
        "events": [e.to_dict() if hasattr(e, "to_dict") else e for e in evts],
        "goalies": goalies,
    })


@player_pages_bp.route("/api/goalies/goaltending")
def goalies_goaltending():
    goalie = request.args.get("player", "").strip()
    if not goalie:
        return jsonify({"player": "", "profile": {}, "events": [], "shooters": []})

    cache = _load_player_pages_cache()
    seasons = _get_multi_arg("seasons")
    states = _get_multi_arg("season_states")
    strengths = _get_multi_arg("strengths")

    raw_evts = cache["by_goalie"].get(goalie, [])
    filtered = _filter_events(raw_evts, seasons, states, strengths, is_goalie=True)
    # Exclude blocked shots on Goalies — blocked shots aren't saved by the goalie.
    filtered = [e for e in filtered if e.get("outcome") != "Block" and e.get("event") != "Block"]
    # For goalies, express scoreState from the goalie's team perspective (negate shooter perspective)
    # and set opponent to the shooting team (forTeam).
    evts = []
    for e in filtered:
        sc = e.get("scoreState", "")
        if sc:
            try:
                sc_num = int(float(sc))
                sc_flipped = str(-sc_num)
            except (TypeError, ValueError):
                sc_flipped = sc
        else:
            sc_flipped = ""
        evts.append({
            **e,
            "scoreState": sc_flipped,
            "goalieTeam": e.get("opponent", ""),
            "goalieTeamCode": e.get("opponentCode", ""),
            "opponent": e.get("forTeam", ""),
            "opponentCode": e.get("forTeamCode", ""),
        })

    # Aggregate opponent shooters (SOG only = Shot + Goal)
    s_agg: dict[str, dict[str, Any]] = {}
    for e in evts:
        if not e["shot"]:
            continue
        sname = e["shooter"] or "Unknown"
        rec = s_agg.setdefault(sname, {"name": sname, "sa": 0, "xGA": 0.0, "ga": 0})
        rec["sa"] += 1
        rec["xGA"] += e["xG"]
        if e["goal"]:
            rec["ga"] += 1

    shooters = []
    for rec in s_agg.values():
        xga = round(rec["xGA"], 2)
        gsax = round(rec["xGA"] - rec["ga"], 2)
        shooters.append({
            "name": rec["name"],
            "sa": rec["sa"],
            "xGA": xga,
            "ga": rec["ga"],
            "gsax": gsax,
        })
    shooters.sort(key=lambda r: (-r["gsax"], -r["sa"], r["name"]))

    profile = dict(cache["profiles"].get(goalie, {"name": goalie, "position": "G"}))
    if evts and not profile.get("team"):
        profile["team"] = evts[-1]["goalieTeam"]
        profile["teamCode"] = evts[-1]["goalieTeamCode"]

    return jsonify({
        "player": goalie,
        "profile": profile,
        "events": evts,
        "shooters": shooters,
    })


# ---------------------------------------------------------------------------
# Card Endpoints (Skaters, Goalies, Teams) — NHL App parity
# ---------------------------------------------------------------------------

_SLOT_BOX_IDS = {"O07", "O11", "O06", "O08"}


def _card_filter_args() -> tuple[list[str], list[str], list[str], str]:
    seasons = _get_multi_arg("season") or _get_multi_arg("seasons")
    states = _get_multi_arg("season_state") or _get_multi_arg("season_states")
    strengths = _get_multi_arg("strength") or _get_multi_arg("strengths")
    rates = str(request.args.get("rates") or "Totals").strip()
    if rates not in ("Totals", "Per60", "PerGame"):
        rates = "Totals"
    return seasons, states, strengths, rates


def _compute_percentile(
    pool_vals: list[float],
    val: float | None,
    lower_is_better: bool = False,
) -> float | None:
    if val is None or not math.isfinite(val):
        return None
    clean = [float(x) for x in pool_vals if x is not None and math.isfinite(x)]
    n = len(clean)
    if n == 0:
        return None
    if n == 1:
        return 50.0
    below = sum(1 for x in clean if x < val)
    equal = sum(1 for x in clean if x == val)
    if equal >= 1:
        pct = 100.0 * (below + 0.5 * (equal - 1)) / float(n - 1)
    else:
        pct = 100.0 * below / float(n)
    pct = max(0.0, min(100.0, pct))
    if lower_is_better:
        pct = 100.0 - pct
    return round(pct, 1)


def _rate_val(total: float | None, gp: float, toi_min: float, rates: str) -> float | None:
    if total is None or not math.isfinite(total):
        return None
    if rates == "PerGame":
        return (total / gp) if gp > 0 else None
    if rates == "Per60":
        return (60.0 * total / toi_min) if toi_min > 0 else None
    return total


def _fmt_card_val(val: float | None, kind: str, rates: str = "Totals") -> str:
    if val is None or not math.isfinite(val):
        return "—"
    if kind == "int":
        return str(int(round(val)))
    if kind == "pct":
        return f"{val:.1f}%"
    if kind == "spct":
        sign = "+" if val > 0 else ""
        return f"{sign}{val:.1f}%"
    if kind == "pdo":
        return f"{val:.1f}"
    if kind == "signed":
        sign = "+" if val > 0 else ""
        return f"{sign}{val:.2f}"
    if kind == "signed_count":
        if rates == "Totals":
            iv = int(round(val))
            sign = "+" if iv > 0 else ""
            return f"{sign}{iv}"
        sign = "+" if val > 0 else ""
        return f"{sign}{val:.2f}"
    if kind == "toi":
        return f"{val:.2f}" if rates == "PerGame" else f"{val:.1f}"
    if kind == "dec1":
        return f"{val:.1f}"
    if kind == "dec2":
        return f"{val:.2f}"
    if kind == "count":
        return str(int(round(val))) if rates == "Totals" else f"{val:.2f}"
    return f"{val:.2f}"


def _build_metric_item(
    mid: str,
    name: str,
    val: float | None,
    pool_vals: list[float],
    *,
    kind: str,
    rates: str = "Totals",
    lower_is_better: bool = False,
) -> dict[str, Any]:
    return {
        "id": mid,
        "name": name,
        "value": round(val, 4) if (val is not None and math.isfinite(val)) else None,
        "display": _fmt_card_val(val, kind, rates),
        "pct": _compute_percentile(pool_vals, val, lower_is_better=lower_is_better),
        "lowerIsBetter": lower_is_better,
    }


def _resolve_strength_bucket(strengths: list[str]) -> str:
    if not strengths:
        return "all"
    s0 = strengths[0].strip().lower()
    if s0 in ("all", "5v5", "pp", "sh", "other"):
        return s0
    return "custom"


def _shift_bucket(raw_strength: str) -> str:
    s = str(raw_strength or "").strip()
    if s == "5v5":
        return "5v5"
    if s in PP_STRENGTHS:
        return "pp"
    if s in SH_STRENGTHS:
        return "sh"
    return "other"


def _load_shifts_toi_cache(force: bool = False) -> dict[str, Any]:
    global _SHIFTS_TOI_CACHE, _SHIFTS_TOI_TS
    now = time.time()
    with _SHIFTS_TOI_LOCK:
        if not force and _SHIFTS_TOI_CACHE and (now - _SHIFTS_TOI_TS) < _CACHE_TTL:
            return _SHIFTS_TOI_CACHE

    url, key = _load_supabase_creds()
    if not url or not key:
        return {"skater_sec": {}, "goalie_sec": {}}

    rows = _sb_fetch_all(
        url,
        key,
        "pwhl_shifts",
        {"select": "season,state,game_id,player_id,goalie_id,duration,strength_state"},
        page_size=1000,
    )
    skater_sec: dict[tuple[str, str, str, str, int], float] = {}
    goalie_sec: dict[tuple[str, str, str, str, int], float] = {}

    for r in rows:
        dur = _safe_float(r.get("duration")) or 0.0
        if dur <= 0:
            continue
        season = str(r.get("season") or "").strip()
        state = str(r.get("state") or "").strip()
        gid_s = str(r.get("game_id") or "").strip()
        bkt = _shift_bucket(str(r.get("strength_state") or ""))

        gid_raw = r.get("goalie_id")
        if gid_raw not in (None, ""):
            try:
                gk = (season, state, gid_s, bkt, int(gid_raw))
                goalie_sec[gk] = goalie_sec.get(gk, 0.0) + dur
            except (TypeError, ValueError):
                pass

        for tok in str(r.get("player_id") or "").split():
            try:
                pid_i = int(tok)
            except ValueError:
                continue
            sk = (season, state, gid_s, bkt, pid_i)
            skater_sec[sk] = skater_sec.get(sk, 0.0) + dur

    payload = {"skater_sec": skater_sec, "goalie_sec": goalie_sec}
    with _SHIFTS_TOI_LOCK:
        _SHIFTS_TOI_CACHE = payload
        _SHIFTS_TOI_TS = time.time()
    return payload


def get_shifts_toi_by_player_game(
    seasons: list[str] | None,
    states: list[str] | None,
    strengths: list[str] | None,
    role: str = "skater",
    games: set[str] | list[str] | None = None,
) -> tuple[dict[str, dict[str, float]], set[str]]:
    """Return ({_norm_name(player): {game_id_str: minutes}}, tracked_game_ids) from pwhl_shifts."""
    base_cache = _load_player_pages_cache()
    shifts_cache = _load_shifts_toi_cache()
    pid_to_name = base_cache.get("pid_to_name") or {}

    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None
    g_set = {str(g).strip() for g in games if str(g).strip()} if games else None

    target_buckets: set[str] | None = None
    if strengths:
        bkts: set[str] = set()
        for tok in strengths:
            tl = str(tok or "").strip().lower()
            if not tl or tl == "all":
                bkts = set()
                break
            if tl == "ev":
                bkts.add("5v5")
            elif tl in ("5v5", "pp", "sh", "other"):
                bkts.add(tl)
            else:
                bkts.add(_shift_bucket(tok))
        if bkts:
            target_buckets = bkts

    sec_map = shifts_cache["goalie_sec"] if role == "goalie" else shifts_cache["skater_sec"]
    tracked_gids: set[str] = set()
    by_pid_game: dict[int, dict[str, float]] = {}
    for (season, state, gid_s, bkt, pid_i), dur in sec_map.items():
        if s_set and season not in s_set:
            continue
        if st_set and state not in st_set:
            continue
        if g_set is not None and gid_s not in g_set:
            continue
        if gid_s:
            tracked_gids.add(gid_s)
        if target_buckets is not None and bkt not in target_buckets:
            continue
        if dur <= 0:
            continue
        gm_map = by_pid_game.setdefault(pid_i, {})
        gm_map[gid_s] = gm_map.get(gid_s, 0.0) + (dur / 60.0)

    by_player_game: dict[str, dict[str, float]] = {}
    for pid_i, gm_map in by_pid_game.items():
        nm = pid_to_name.get(pid_i)
        if not nm:
            continue
        nn = _norm_name(nm)
        dest = by_player_game.setdefault(nn, {})
        for gid_s, mins in gm_map.items():
            dest[gid_s] = dest.get(gid_s, 0.0) + mins

    return by_player_game, tracked_gids


def _resolve_player_strength_gp_toi(
    p_nm: str,
    lineup_gids: set[str],
    event_gids: set[str],
    lineup_toi_sec: float,
    has_specific_strength: bool,
    shift_by_player_game: dict[str, dict[str, float]],
    tracked_gids: set[str],
) -> tuple[int, float | None]:
    """Compute effective GP (excluding zero-TOI games) and TOI minutes for a player row."""
    if not has_specific_strength:
        gp_set = lineup_gids or event_gids
        toi_min = (lineup_toi_sec / 60.0) if lineup_toi_sec > 0 else None
        return len(gp_set), toi_min

    p_shifts = shift_by_player_game.get(_norm_name(p_nm), {})
    if lineup_gids:
        team_scope = lineup_gids | event_gids
        scoped_shifts = {g: m for g, m in p_shifts.items() if g in team_scope}
    else:
        scoped_shifts = p_shifts

    toi_min = sum(scoped_shifts.values())
    effective_gp: set[str] = {g for g, m in scoped_shifts.items() if m > 0 and g in tracked_gids}
    effective_gp.update(g for g in event_gids if g in tracked_gids)
    effective_gp.update(g for g in (lineup_gids | event_gids) if g not in tracked_gids)
    return len(effective_gp), (toi_min if toi_min > 0 else None)


def get_shifts_toi_minutes(
    seasons: list[str] | None,
    states: list[str] | None,
    strengths: list[str] | None,
    role: str = "skater",
    games: set[str] | list[str] | None = None,
) -> dict[str, float]:
    """Return {canonical_player_name: minutes} summed from pwhl_shifts."""
    base_cache = _load_player_pages_cache()
    shifts_cache = _load_shifts_toi_cache()
    pid_to_name = base_cache.get("pid_to_name") or {}

    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None
    g_set = {str(g).strip() for g in games if str(g).strip()} if games else None

    target_buckets: set[str] | None = None
    if strengths:
        bkts: set[str] = set()
        for tok in strengths:
            tl = str(tok or "").strip().lower()
            if not tl or tl == "all":
                bkts = set()
                break
            if tl == "ev":
                bkts.add("5v5")
            elif tl in ("5v5", "pp", "sh", "other"):
                bkts.add(tl)
            else:
                bkts.add(_shift_bucket(tok))
        if bkts:
            target_buckets = bkts

    sec_map = shifts_cache["goalie_sec"] if role == "goalie" else shifts_cache["skater_sec"]
    totals_sec: dict[int, float] = {}
    for (season, state, gid_s, bkt, pid_i), dur in sec_map.items():
        if s_set and season not in s_set:
            continue
        if st_set and state not in st_set:
            continue
        if g_set is not None and gid_s not in g_set:
            continue
        if target_buckets is not None and bkt not in target_buckets:
            continue
        totals_sec[pid_i] = totals_sec.get(pid_i, 0.0) + dur

    out: dict[str, float] = {}
    for pid_i, sec in totals_sec.items():
        nm = pid_to_name.get(pid_i)
        if nm:
            out[nm] = out.get(nm, 0.0) + (sec / 60.0)
    return out


def get_video_lookup() -> tuple[dict[tuple[str, str, str, str, str], tuple[str, float]], dict[tuple[str, str, str, str], tuple[str, float]]]:
    cache = _load_player_pages_cache()
    return cache.get("video_exact") or {}, cache.get("video_fallback") or {}


def _code_to_team_name_map(cache: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for info in (cache.get("teams_by_name") or {}).values():
        code = str(info.get("code") or "").strip().upper()
        name = str(info.get("name") or "").strip()
        if code and name:
            out[code] = name
    return out


def get_skaters_zone_table(
    seasons: list[str] | None = None,
    states: list[str] | None = None,
    team: str = "All",
    games: list[str] | None = None,
    strength: str = "All",
) -> list[dict[str, Any]]:
    cache = _load_player_pages_cache()
    code_to_name = _code_to_team_name_map(cache)
    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None
    g_set = {str(g).strip() for g in (games or []) if str(g).strip()}
    team_norm = _norm_name(team) if team and team != "All" else ""

    agg: dict[tuple[str, str], dict[str, Any]] = {}
    for zp in cache.get("zone_time_players") or []:
        if zp["liveS"] <= 0:
            continue
        if s_set and zp["season"] not in s_set:
            continue
        if st_set and zp["state"] not in st_set:
            continue
        if g_set and str(zp.get("gameId") or "") not in g_set:
            continue
        t_code = zp["team"]
        t_full = code_to_name.get(t_code, t_code)
        if team_norm and _norm_name(t_full) != team_norm and t_code.lower() != team.strip().lower():
            continue

        nm = zp["name"]
        key = (nm, t_full)
        rec = agg.get(key)
        if rec is None:
            rec = {
                "player": nm,
                "team": t_full,
                "games": set(),
                "seasons": set(),
                "states": set(),
                "liveS": 0.0,
                "ozS": 0.0,
                "nzS": 0.0,
                "dzS": 0.0,
                "evLive": 0.0,
                "evOzW": 0.0,
                "evDzW": 0.0,
            }
            agg[key] = rec
        if zp.get("gameId") is not None:
            rec["games"].add(zp["gameId"])
        if zp.get("season"):
            rec["seasons"].add(zp["season"])
        if zp.get("state"):
            rec["states"].add(zp["state"])
        rec["liveS"] += zp["liveS"]
        rec["ozS"] += zp["ozS"]
        rec["nzS"] += zp["nzS"]
        rec["dzS"] += zp["dzS"]
        if zp["ev5v5LiveS"] > 0 and zp["ev5v5OzPct"] is not None and zp["ev5v5DzPct"] is not None:
            rec["evLive"] += zp["ev5v5LiveS"]
            rec["evOzW"] += zp["ev5v5OzPct"] * zp["ev5v5LiveS"]
            rec["evDzW"] += zp["ev5v5DzPct"] * zp["ev5v5LiveS"]

    out: list[dict[str, Any]] = []
    for rec in agg.values():
        live_s = rec["liveS"]
        ev_live = rec["evLive"]
        oz_pct = round(100.0 * rec["ozS"] / live_s, 1) if live_s > 0 else None
        nz_pct = round(100.0 * rec["nzS"] / live_s, 1) if live_s > 0 else None
        dz_pct = round(100.0 * rec["dzS"] / live_s, 1) if live_s > 0 else None
        ev_oz = round(rec["evOzW"] / ev_live, 1) if ev_live > 0 else None
        ev_dz = round(rec["evDzW"] / ev_live, 1) if ev_live > 0 else None
        s_lbl = next(iter(rec["seasons"])) if len(rec["seasons"]) == 1 else "All"
        st_lbl = next(iter(rec["states"])) if len(rec["states"]) == 1 else "All"
        out.append({
            "player": rec["player"],
            "Name": rec["player"],
            "team": rec["team"],
            "Team": rec["team"],
            "Season": s_lbl,
            "Season_State": st_lbl,
            "Strength": strength if strength else "All",
            "GP": len(rec["games"]),
            "Live TOI": round(live_s / 60.0, 1),
            "OZ (min)": round(rec["ozS"] / 60.0, 1),
            "NZ (min)": round(rec["nzS"] / 60.0, 1),
            "DZ (min)": round(rec["dzS"] / 60.0, 1),
            "OZ%": oz_pct,
            "NZ%": nz_pct,
            "DZ%": dz_pct,
            "5v5 OZ%": ev_oz,
            "5v5 DZ%": ev_dz,
        })
    out.sort(key=lambda r: (-(r["OZ%"] if r["OZ%"] is not None else -1.0), r["player"]))
    return out


def get_skaters_zone_map(
    seasons: list[str] | None = None,
    states: list[str] | None = None,
    games: list[str] | None = None,
    strength: str = "All",
) -> dict[str, dict[str, float]]:
    str_l = (strength or "All").strip().lower()
    if str_l not in ("all", "5v5", "ev"):
        return {}
    rows = get_skaters_zone_table(seasons=seasons, states=states, team="All", games=games, strength=strength)
    out: dict[str, dict[str, float]] = {}
    for r in rows:
        nn = _norm_name(r["player"])
        if str_l in ("5v5", "ev"):
            oz = r.get("5v5 OZ%")
            dz = r.get("5v5 DZ%")
            if oz is not None and dz is not None:
                nz = round(max(0.0, 100.0 - oz - dz), 1)
                out[nn] = {"OZ%": oz, "NZ%": nz, "DZ%": dz}
        else:
            if r.get("OZ%") is not None:
                out[nn] = {"OZ%": r["OZ%"], "NZ%": r["NZ%"], "DZ%": r["DZ%"]}
    return out


def get_teams_zone_map(
    seasons: list[str] | None = None,
    states: list[str] | None = None,
    games: list[str] | None = None,
    strength: str = "All",
) -> dict[str, dict[str, float]]:
    cache = _load_player_pages_cache()
    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None
    g_set = {str(g).strip() for g in (games or []) if str(g).strip()}
    sbucket = _resolve_strength_bucket([strength] if strength and strength != "All" else [])

    agg: dict[str, dict[str, float]] = {}
    for zt in cache.get("zone_time_teams") or []:
        if s_set and zt["season"] not in s_set:
            continue
        if st_set and zt["state"] not in st_set:
            continue
        if g_set and str(zt.get("gameId") or "") not in g_set:
            continue
        zstr = str(zt["strength"] or "").upper()
        ok = False
        if sbucket == "all":
            ok = (zstr == "ALL")
        elif sbucket == "5v5":
            ok = (zstr == "5V5")
        elif sbucket == "pp":
            ok = (zstr in {"PP", "5V4", "5V3", "4V3"})
        elif sbucket == "sh":
            ok = (zstr in {"SH", "4V5", "3V5", "3V4"})
        if not ok:
            continue
        tname = zt.get("teamName") or ""
        if not tname:
            continue
        nn = _norm_name(tname)
        rec = agg.setdefault(nn, {"live": 0.0, "oz": 0.0, "nz": 0.0, "dz": 0.0})
        rec["live"] += zt["liveS"]
        rec["oz"] += zt["ozS"]
        rec["nz"] += zt["nzS"]
        rec["dz"] += zt["dzS"]

    out: dict[str, dict[str, float]] = {}
    for nn, rec in agg.items():
        if rec["live"] > 0:
            out[nn] = {
                "OZ%": round(100.0 * rec["oz"] / rec["live"], 1),
                "NZ%": round(100.0 * rec["nz"] / rec["live"], 1),
                "DZ%": round(100.0 * rec["dz"] / rec["live"], 1),
            }
    return out


def get_skaters_onice_table(
    *,
    team: str = "All",
    seasons: list[str] | None = None,
    states: list[str] | None = None,
    strengths: list[str] | None = None,
    games: list[str] | None = None,
    opponents: list[str] | None = None,
    players: list[str] | None = None,
    goalies: list[str] | None = None,
    onice: list[str] | None = None,
    periods: list[str] | None = None,
    events: list[str] | None = None,
    date_from: str = "",
    date_to: str = "",
    by_game: bool = False,
) -> list[dict[str, Any]]:
    """Aggregate full-season on-ice stats from Supabase pwhl_pbp + lineups + zone + shift TOI."""
    cache = _load_player_pages_cache()
    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None
    g_set = {str(g).strip() for g in (games or []) if str(g).strip()}
    team_norm = _norm_name(team) if team and team != "All" else ""
    goalie_names = set(cache["goalies"])

    sbucket = _resolve_strength_bucket(strengths or [])
    has_specific_strength = sbucket != "all"

    base_evts = _filter_report_base_events(
        cache,
        team=team,
        seasons=seasons,
        states=states,
        games=games,
        opponents=opponents,
        players=players,
        goalies=goalies,
        onice=onice,
        periods=periods,
        events=events,
        date_from=date_from,
        date_to=date_to,
    )
    has_event_scope = bool(opponents or players or goalies or onice or date_from or date_to)
    allowed_gids = {str(e.get("gameId") or "") for e in base_evts} if has_event_scope else None

    # Official GP & TOI from lineups (excluding goalies and 0-TOI scratches/unused dressed)
    lineup_gp: dict[tuple[str, str], set[str]] = {}
    lineup_toi_sec: dict[tuple[str, str], float] = {}
    lineup_game_toi_sec: dict[tuple[str, str, str], float] = {}
    for lr in cache.get("lineups") or []:
        if lr["position"] in ("G", "GOALIE") or lr["toiSec"] <= 0:
            continue
        if s_set and lr["season"] not in s_set:
            continue
        if st_set and lr["state"] not in st_set:
            continue
        gid_s = str(lr["gameId"] or "")
        if not gid_s:
            continue
        if g_set and gid_s not in g_set:
            continue
        if allowed_gids is not None and gid_s not in allowed_gids:
            continue
        if team_norm and _norm_name(lr["team"]) != team_norm:
            continue
        k = (lr["name"], lr["team"])
        lineup_gp.setdefault(k, set()).add(gid_s)
        lineup_toi_sec[k] = lineup_toi_sec.get(k, 0.0) + lr["toiSec"]
        lineup_game_toi_sec[(lr["name"], lr["team"], gid_s)] = (
            lineup_game_toi_sec.get((lr["name"], lr["team"], gid_s), 0.0) + lr["toiSec"]
        )

    agg: dict[tuple[str, ...], dict[str, Any]] = {}

    def _rec(p_nm: str, t_nm: str, e: dict[str, Any] | None = None, opp_nm: str = "") -> dict[str, Any]:
        gid_s = str(e.get("gameId") or "") if (by_game and e) else ""
        key = (p_nm, t_nm, gid_s) if by_game else (p_nm, t_nm)
        r = agg.get(key)
        if r is None:
            r = {
                "player": p_nm,
                "team": t_nm,
                "GP": set(),
                "CF": 0, "CA": 0,
                "FF": 0, "FA": 0,
                "SF": 0, "SA": 0,
                "GF": 0, "GA": 0,
                "xGF": 0.0, "xGA": 0.0,
            }
            if by_game and e:
                r["game_id"] = gid_s
                r["date"] = e.get("date") or ""
                r["opponent"] = opp_nm
                r["season"] = e.get("season") or ""
                r["state"] = e.get("state") or ""
                r["strength"] = strengths[0] if (strengths and len(strengths) == 1) else "All"
            agg[key] = r
        return r

    for e in base_evts:
        ft = e.get("forTeam") or ""
        op = e.get("opponent") or ""
        home_on = e.get("homeOnIce") or ()
        away_on = e.get("awayOnIce") or ()
        if not home_on and not away_on:
            continue

        for_list = home_on if e.get("isHomeFor") else away_on
        ag_list = away_on if e.get("isHomeFor") else home_on
        raw_str = e.get("strength") or ""
        match_for = _strength_matches(raw_str, strengths or [], is_goalie=False)
        match_ag = _strength_matches(raw_str, strengths or [], is_goalie=True)
        is_fen = e.get("outcome") != "Block"
        is_shot = e.get("shot") == 1
        is_goal = e.get("goal") == 1
        xg = float(e.get("xG") or 0.0)
        gid_v = e.get("gameId")

        if match_for and ft and (not team_norm or _norm_name(ft) == team_norm):
            for nm in for_list:
                if not nm or nm in goalie_names:
                    continue
                r = _rec(nm, ft, e, op)
                if gid_v is not None:
                    r["GP"].add(gid_v)
                r["CF"] += 1
                if is_fen:
                    r["FF"] += 1
                if is_shot:
                    r["SF"] += 1
                if is_goal:
                    r["GF"] += 1
                r["xGF"] += xg

        if match_ag and op and (not team_norm or _norm_name(op) == team_norm):
            for nm in ag_list:
                if not nm or nm in goalie_names:
                    continue
                r = _rec(nm, op, e, ft)
                if gid_v is not None:
                    r["GP"].add(gid_v)
                r["CA"] += 1
                if is_fen:
                    r["FA"] += 1
                if is_shot:
                    r["SA"] += 1
                if is_goal:
                    r["GA"] += 1
                r["xGA"] += xg

    strength_lbl = ",".join(strengths) if strengths else "All"
    season_lbl = ",".join(seasons) if seasons else "All"
    state_lbl = ",".join(states) if states else "All"

    shift_games = allowed_gids if allowed_gids is not None else (g_set if g_set else None)
    shift_by_pg: dict[str, dict[str, float]] = {}
    tracked_gids: set[str] = set()
    if has_specific_strength:
        shift_by_pg, tracked_gids = get_shifts_toi_by_player_game(
            seasons, states, strengths, role="skater", games=shift_games
        )

    zone_map = (
        get_skaters_zone_map(
            seasons=seasons,
            states=states,
            games=list(shift_games) if shift_games else games,
            strength=strength_lbl,
        )
        if not by_game
        else {}
    )

    out: list[dict[str, Any]] = []
    for r in agg.values():
        p_nm = r["player"]
        t_nm = r["team"]
        ev_gids = {str(g) for g in r["GP"] if g is not None and str(g)}
        if by_game:
            r["GP"] = 1
            if has_specific_strength and r["game_id"] in tracked_gids:
                s_min = shift_by_pg.get(_norm_name(p_nm), {}).get(r["game_id"], 0.0)
                r["TOI"] = round(s_min, 1)
            else:
                secs = lineup_game_toi_sec.get((p_nm, t_nm, r["game_id"]), 0.0)
                r["TOI"] = round(secs / 60.0, 1) if secs > 0 else 0.0
        else:
            gp_cnt, toi_min = _resolve_player_strength_gp_toi(
                p_nm,
                lineup_gp.get((p_nm, t_nm), set()),
                ev_gids,
                lineup_toi_sec.get((p_nm, t_nm), 0.0),
                has_specific_strength,
                shift_by_pg,
                tracked_gids,
            )
            if gp_cnt <= 0:
                continue
            r["GP"] = gp_cnt
            r["TOI"] = round(toi_min, 1) if toi_min is not None else None
            r["Season"] = season_lbl
            r["Season_State"] = state_lbl
            r["Strength"] = strength_lbl
            zv = zone_map.get(_norm_name(p_nm))
            if zv:
                r["OZ%"] = zv["OZ%"]
                r["NZ%"] = zv["NZ%"]
                r["DZ%"] = zv["DZ%"]

        cf, ca = r["CF"], r["CA"]
        ff, fa = r["FF"], r["FA"]
        sf, sa = r["SF"], r["SA"]
        gf, ga = r["GF"], r["GA"]
        xgf = round(r["xGF"], 2)
        xga = round(r["xGA"], 2)
        sh_pct = round(gf / sf * 100.0, 1) if sf > 0 else None
        sv_pct = round((1.0 - ga / sa) * 100.0, 1) if sa > 0 else None
        pdo = round((sh_pct or 0.0) + (sv_pct or 0.0), 1) if (sh_pct is not None and sv_pct is not None) else None

        r["xGF"] = xgf
        r["xGA"] = xga
        r["CF%"] = round(cf / (cf + ca) * 100.0, 1) if (cf + ca) > 0 else None
        r["FF%"] = round(ff / (ff + fa) * 100.0, 1) if (ff + fa) > 0 else None
        r["SF%"] = round(sf / (sf + sa) * 100.0, 1) if (sf + sa) > 0 else None
        r["GF%"] = round(gf / (gf + ga) * 100.0, 1) if (gf + ga) > 0 else None
        r["xGF%"] = round(xgf / (xgf + xga) * 100.0, 1) if (xgf + xga) > 0 else None
        r["Sh%"] = sh_pct
        r["Sv%"] = sv_pct
        r["PDO"] = pdo
        out.append(r)

    out.sort(key=lambda x: (
        -(x["xGF%"] if x["xGF%"] is not None else -1.0),
        -(x["CF%"] if x["CF%"] is not None else -1.0),
        x["player"],
    ))
    return out


@player_pages_bp.route("/api/skaters/card")
def skaters_card():
    player_q = request.args.get("player", "").strip()
    if not player_q:
        return jsonify({"error": "player required"}), 400

    cache = _load_player_pages_cache()
    seasons, states, strengths, rates = _card_filter_args()

    # Resolve canonical display name (accent/case resilient)
    player = player_q
    if player not in cache["profiles"]:
        cand = cache["norm_skater_map"].get(_norm_name(player_q))
        if cand:
            player = cand

    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None
    goalie_names = set(cache["goalies"])

    agg: dict[str, dict[str, Any]] = {}

    def _rec(nm: str) -> dict[str, Any]:
        r = agg.get(nm)
        if r is None:
            r = {
                "lineupGames": set(),
                "eventGames": set(),
                "toiSec": 0.0,
                "latestTeam": "",
                "iGoals": 0,
                "a1": 0,
                "a2": 0,
                "iCF": 0,
                "iSF": 0,
                "ixG": 0.0,
                "CF": 0,
                "CA": 0,
                "FF": 0,
                "FA": 0,
                "SF": 0,
                "SA": 0,
                "GF": 0,
                "GA": 0,
                "xGF": 0.0,
                "xGA": 0.0,
                "ztLive": 0.0,
                "ztOz": 0.0,
                "ztNz": 0.0,
                "ztDz": 0.0,
                "ztEvLive": 0.0,
                "ztEvOzW": 0.0,
                "ztEvDzW": 0.0,
            }
            agg[nm] = r
        return r

    # 1. Lineups -> GP + TOI across all matching games (excluding 0-TOI rows)
    for lr in cache["lineups"]:
        if s_set and lr["season"] not in s_set:
            continue
        if st_set and lr["state"] not in st_set:
            continue
        if lr["position"] in ("G", "GOALIE") or lr["toiSec"] <= 0:
            continue
        nm = lr["name"]
        rec = _rec(nm)
        if lr["gameId"] is not None:
            rec["lineupGames"].add(str(lr["gameId"]))
        rec["toiSec"] += lr["toiSec"]
        if lr["team"]:
            rec["latestTeam"] = lr["team"]

    # 2. PBP events -> Individual & On-Ice stats
    evts = _filter_events(cache["events"], seasons, states, strengths, is_goalie=False)
    for e in evts:
        sh = e["shooter"]
        a1 = e["a1"]
        a2 = e["a2"]
        is_goal = e["goal"] == 1
        is_shot = e["shot"] == 1
        is_fenwick = e["outcome"] != "Block"
        xg = float(e["xG"] or 0.0)
        gid_s = str(e["gameId"]) if e["gameId"] is not None else ""

        if sh and sh not in goalie_names:
            rs = _rec(sh)
            rs["iCF"] += 1
            if is_shot:
                rs["iSF"] += 1
            if is_goal:
                rs["iGoals"] += 1
            rs["ixG"] += xg
            if gid_s:
                rs["eventGames"].add(gid_s)
            if not rs["latestTeam"] and e["forTeam"]:
                rs["latestTeam"] = e["forTeam"]
        if is_goal:
            if a1 and a1 not in goalie_names:
                ra1 = _rec(a1)
                ra1["a1"] += 1
                if gid_s:
                    ra1["eventGames"].add(gid_s)
            if a2 and a2 not in goalie_names:
                ra2 = _rec(a2)
                ra2["a2"] += 1
                if gid_s:
                    ra2["eventGames"].add(gid_s)

        for_list = e["homeOnIce"] if e["isHomeFor"] else e["awayOnIce"]
        ag_list = e["awayOnIce"] if e["isHomeFor"] else e["homeOnIce"]
        for nm in for_list:
            if nm in goalie_names:
                continue
            r = _rec(nm)
            if gid_s:
                r["eventGames"].add(gid_s)
            r["CF"] += 1
            if is_fenwick:
                r["FF"] += 1
            if is_shot:
                r["SF"] += 1
            if is_goal:
                r["GF"] += 1
            r["xGF"] += xg
        for nm in ag_list:
            if nm in goalie_names:
                continue
            r = _rec(nm)
            if gid_s:
                r["eventGames"].add(gid_s)
            r["CA"] += 1
            if is_fenwick:
                r["FA"] += 1
            if is_shot:
                r["SA"] += 1
            if is_goal:
                r["GA"] += 1
            r["xGA"] += xg

    # 3. Shifts predicted TOI when filtering to a specific strength state
    sbucket = _resolve_strength_bucket(strengths)
    use_shift_toi = sbucket != "all"
    shift_by_pg: dict[str, dict[str, float]] = {}
    tracked_gids: set[str] = set()
    if use_shift_toi:
        shift_by_pg, tracked_gids = get_shifts_toi_by_player_game(seasons, states, strengths, role="skater")

    # 4. Zone time (2025/2026 player optical tracking)
    if sbucket in ("all", "5v5"):
        for zp in cache["zone_time_players"]:
            if s_set and zp["season"] not in s_set:
                continue
            if st_set and zp["state"] not in st_set:
                continue
            nm = zp["name"]
            if nm not in agg:
                continue
            r = agg[nm]
            r["ztLive"] += zp["liveS"]
            r["ztOz"] += zp["ozS"]
            r["ztNz"] += zp["nzS"]
            r["ztDz"] += zp["dzS"]
            if zp["ev5v5LiveS"] > 0 and zp["ev5v5OzPct"] is not None and zp["ev5v5DzPct"] is not None:
                r["ztEvLive"] += zp["ev5v5LiveS"]
                r["ztEvOzW"] += zp["ev5v5OzPct"] * zp["ev5v5LiveS"]
                r["ztEvDzW"] += zp["ev5v5DzPct"] * zp["ev5v5LiveS"]

    if player not in agg:
        # Fallback match via norm_name across agg keys
        p_norm = _norm_name(player)
        for k in agg:
            if _norm_name(k) == p_norm:
                player = k
                break

    if player not in agg:
        return jsonify({"error": "not_found", "player": player}), 200

    # Derive metrics per skater
    gp_toi_map: dict[str, tuple[int, float | None]] = {
        nm: _resolve_player_strength_gp_toi(
            nm,
            r["lineupGames"],
            r["eventGames"],
            r["toiSec"],
            use_shift_toi,
            shift_by_pg,
            tracked_gids,
        )
        for nm, r in agg.items()
    }
    derived: dict[str, dict[str, float | None]] = {}
    max_gp = max((gp_toi_map[nm][0] for nm in agg), default=0)
    min_gp = max(1, min(5, max_gp // 4)) if max_gp > 0 else 1

    for nm, r in agg.items():
        gp_i, toi_resolved = gp_toi_map[nm]
        gp = float(gp_i)
        toi_min = float(toi_resolved or 0.0)
        pts = float(r["iGoals"] + r["a1"] + r["a2"])
        cf, ca = float(r["CF"]), float(r["CA"])
        sf, sa = float(r["SF"]), float(r["SA"])
        gf, ga = float(r["GF"]), float(r["GA"])
        xgf, xga = float(r["xGF"]), float(r["xGA"])
        isf = float(r["iSF"])
        igoals = float(r["iGoals"])
        ixg = float(r["ixG"])

        oi_sh = (100.0 * gf / sf) if sf > 0 else None
        oi_sv = (100.0 * (1.0 - ga / sa)) if sa > 0 else None
        pdo = (oi_sh + oi_sv) if (oi_sh is not None and oi_sv is not None) else None

        ish = (100.0 * igoals / isf) if isf > 0 else None
        ixsh = (100.0 * ixg / isf) if isf > 0 else None

        oz_pct = nz_pct = dz_pct = None
        if sbucket == "5v5" and r["ztEvLive"] > 0:
            oz_pct = r["ztEvOzW"] / r["ztEvLive"]
            dz_pct = r["ztEvDzW"] / r["ztEvLive"]
            nz_pct = max(0.0, 100.0 - oz_pct - dz_pct)
        elif sbucket == "all" and r["ztLive"] > 0:
            oz_pct = 100.0 * r["ztOz"] / r["ztLive"]
            nz_pct = 100.0 * r["ztNz"] / r["ztLive"]
            dz_pct = 100.0 * r["ztDz"] / r["ztLive"]

        derived[nm] = {
            "GP": gp,
            "TOI": (toi_min / gp) if (rates == "PerGame" and gp > 0) else (toi_min if toi_min > 0 else None),
            "Goals": _rate_val(igoals, gp, toi_min, rates),
            "Assists1": _rate_val(float(r["a1"]), gp, toi_min, rates),
            "Assists2": _rate_val(float(r["a2"]), gp, toi_min, rates),
            "Points": _rate_val(pts, gp, toi_min, rates),
            "CF%": (100.0 * cf / (cf + ca)) if (cf + ca) > 0 else None,
            "SF%": (100.0 * sf / (sf + sa)) if (sf + sa) > 0 else None,
            "GF%": (100.0 * gf / (gf + ga)) if (gf + ga) > 0 else None,
            "xGF%": (100.0 * xgf / (xgf + xga)) if (xgf + xga) > 0 else None,
            "xG+/-": _rate_val(xgf - xga, gp, toi_min, rates),
            "oiSh%": oi_sh,
            "oiSv%": oi_sv,
            "PDO": pdo,
            "iSF": _rate_val(isf, gp, toi_min, rates),
            "ixG": _rate_val(ixg, gp, toi_min, rates),
            "iSh%": ish,
            "ixSh%": ixsh,
            "GAx": _rate_val(igoals - ixg, gp, toi_min, rates),
            "xGF": _rate_val(xgf, gp, toi_min, rates),
            "xGA": _rate_val(xga, gp, toi_min, rates),
            "GF": _rate_val(gf, gp, toi_min, rates),
            "GA": _rate_val(ga, gp, toi_min, rates),
            "OZ%": oz_pct,
            "NZ%": nz_pct,
            "DZ%": dz_pct,
        }

    qualified_names = [nm for nm in agg if gp_toi_map[nm][0] >= min_gp]
    if len(qualified_names) < 5:
        qualified_names = [nm for nm in agg if gp_toi_map[nm][0] > 0] or list(agg.keys())

    def _pool(mkey: str) -> list[float]:
        return [
            float(derived[nm][mkey])
            for nm in qualified_names
            if derived[nm].get(mkey) is not None and math.isfinite(float(derived[nm][mkey]))
        ]

    d = derived[player]
    col_left: list[dict[str, Any]] = [
        {
            "category": "Ice Time",
            "metrics": [
                _build_metric_item("GP", "Games Played", d["GP"], _pool("GP"), kind="int", rates=rates),
                _build_metric_item(
                    "TOI",
                    "TOI / GP (min)" if rates == "PerGame" else "Time on Ice (min)",
                    d["TOI"],
                    _pool("TOI"),
                    kind="toi",
                    rates=rates,
                ),
            ],
        },
        {
            "category": "Production",
            "metrics": [
                _build_metric_item("Goals", "Goals", d["Goals"], _pool("Goals"), kind="count", rates=rates),
                _build_metric_item("Assists1", "Primary Assists", d["Assists1"], _pool("Assists1"), kind="count", rates=rates),
                _build_metric_item("Assists2", "Secondary Assists", d["Assists2"], _pool("Assists2"), kind="count", rates=rates),
                _build_metric_item("Points", "Points", d["Points"], _pool("Points"), kind="count", rates=rates),
            ],
        },
    ]
    if d["OZ%"] is not None:
        col_left.append({
            "category": "Zone Time",
            "metrics": [
                _build_metric_item("OZ%", "Offensive Zone %", d["OZ%"], _pool("OZ%"), kind="pct", rates=rates),
                _build_metric_item("NZ%", "Neutral Zone %", d["NZ%"], _pool("NZ%"), kind="pct", rates=rates),
                _build_metric_item("DZ%", "Defensive Zone %", d["DZ%"], _pool("DZ%"), kind="pct", rates=rates, lower_is_better=True),
            ],
        })

    col_center: list[dict[str, Any]] = [
        {
            "category": "Play Driving",
            "metrics": [
                _build_metric_item("CF%", "CF%", d["CF%"], _pool("CF%"), kind="pct", rates=rates),
                _build_metric_item("SF%", "SF%", d["SF%"], _pool("SF%"), kind="pct", rates=rates),
                _build_metric_item("GF%", "GF%", d["GF%"], _pool("GF%"), kind="pct", rates=rates),
                _build_metric_item("xGF%", "xGF%", d["xGF%"], _pool("xGF%"), kind="pct", rates=rates),
                _build_metric_item("xG+/-", "xG Differential", d["xG+/-"], _pool("xG+/-"), kind="signed", rates=rates),
            ],
        },
        {
            "category": "Context",
            "metrics": [
                _build_metric_item("oiSh%", "On-Ice Sh%", d["oiSh%"], _pool("oiSh%"), kind="pct", rates=rates),
                _build_metric_item("oiSv%", "On-Ice Sv%", d["oiSv%"], _pool("oiSv%"), kind="pct", rates=rates),
                _build_metric_item("PDO", "PDO", d["PDO"], _pool("PDO"), kind="pdo", rates=rates),
            ],
        },
    ]

    col_right: list[dict[str, Any]] = [
        {
            "category": "Shooting",
            "metrics": [
                _build_metric_item("iSF", "Shots on Goal", d["iSF"], _pool("iSF"), kind="count", rates=rates),
                _build_metric_item("ixG", "Individual xG", d["ixG"], _pool("ixG"), kind="dec2", rates=rates),
                _build_metric_item("iSh%", "Sh%", d["iSh%"], _pool("iSh%"), kind="pct", rates=rates),
                _build_metric_item("ixSh%", "xSh%", d["ixSh%"], _pool("ixSh%"), kind="pct", rates=rates),
                _build_metric_item("GAx", "Goals Above Expected", d["GAx"], _pool("GAx"), kind="signed", rates=rates),
            ],
        },
        {
            "category": "On-Ice Impact",
            "metrics": [
                _build_metric_item("xGF", "xG For", d["xGF"], _pool("xGF"), kind="dec2", rates=rates),
                _build_metric_item("xGA", "xG Against", d["xGA"], _pool("xGA"), kind="dec2", rates=rates, lower_is_better=True),
                _build_metric_item("GF", "Goals For", d["GF"], _pool("GF"), kind="count", rates=rates),
                _build_metric_item("GA", "Goals Against", d["GA"], _pool("GA"), kind="count", rates=rates, lower_is_better=True),
            ],
        },
    ]

    profile = dict(cache["profiles"].get(player, {"name": player}))
    if agg[player]["latestTeam"] and not profile.get("team"):
        t_nm = agg[player]["latestTeam"]
        t_code, _ = _team_code_from_name(t_nm, cache["teams_by_name"])
        profile["team"] = t_nm
        profile["teamCode"] = t_code

    toi_source_note = " • Shift-predicted TOI" if use_shift_toi else ""
    return jsonify({
        "player": player,
        "profile": profile,
        "rates": rates,
        "cohort": {
            "count": len(qualified_names),
            "minGp": min_gp,
            "label": f"Percentiles ranked vs {len(qualified_names)} skaters (min {min_gp} GP){toi_source_note}",
        },
        "columns": [col_left, col_center, col_right],
    })


@player_pages_bp.route("/api/goalies/card")
def goalies_card():
    goalie_q = request.args.get("goalie", "").strip() or request.args.get("player", "").strip()
    if not goalie_q:
        return jsonify({"error": "goalie required"}), 400

    cache = _load_player_pages_cache()
    seasons, states, strengths, rates = _card_filter_args()

    goalie = goalie_q
    if goalie not in cache["profiles"]:
        cand = cache["norm_goalie_map"].get(_norm_name(goalie_q))
        if cand:
            goalie = cand

    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None

    agg: dict[str, dict[str, Any]] = {}

    def _rec(nm: str) -> dict[str, Any]:
        r = agg.get(nm)
        if r is None:
            r = {
                "lineupGames": set(),
                "eventGames": set(),
                "toiSec": 0.0,
                "latestTeam": "",
                "FA": 0,
                "SA": 0,
                "GA": 0,
                "xGA": 0.0,
                "xGA_sog": 0.0,
                "slotSA": 0,
                "slotGA": 0,
                "distSum": 0.0,
                "distCnt": 0,
            }
            agg[nm] = r
        return r

    # 1. Goalie lineups -> GP & TOI (only dressed games with TOI > 0)
    for lr in cache["lineups"]:
        if s_set and lr["season"] not in s_set:
            continue
        if st_set and lr["state"] not in st_set:
            continue
        if lr["position"] not in ("G", "GOALIE"):
            continue
        if lr["toiSec"] <= 0:
            continue
        nm = lr["name"]
        rec = _rec(nm)
        if lr["gameId"] is not None:
            rec["lineupGames"].add(str(lr["gameId"]))
        rec["toiSec"] += lr["toiSec"]
        if lr["team"]:
            rec["latestTeam"] = lr["team"]

    # 2. PBP non-blocked events facing goalie (with goalie PP <-> SH perspective inversion)
    evts = _filter_events(cache["events"], seasons, states, strengths, is_goalie=True)
    total_league_sa = 0
    total_league_ga = 0

    for e in evts:
        if e.get("outcome") == "Block" or e.get("event") == "Block":
            continue
        gnm = e["goalie"]
        if not gnm:
            continue
        rec = _rec(gnm)
        if e["gameId"] is not None:
            rec["eventGames"].add(str(e["gameId"]))
        if not rec["latestTeam"] and e.get("opponent"):
            rec["latestTeam"] = e["opponent"]

        rec["FA"] += 1
        xg = float(e["xG"] or 0.0)
        rec["xGA"] += xg
        if e.get("shotDistance") is not None:
            rec["distSum"] += float(e["shotDistance"])
            rec["distCnt"] += 1
        if e["shot"]:
            rec["SA"] += 1
            rec["xGA_sog"] += xg
            total_league_sa += 1
            if e["goal"]:
                rec["GA"] += 1
                total_league_ga += 1
            if e.get("boxId") in _SLOT_BOX_IDS:
                rec["slotSA"] += 1
                if e["goal"]:
                    rec["slotGA"] += 1

    if goalie not in agg:
        g_norm = _norm_name(goalie)
        for k in agg:
            if _norm_name(k) == g_norm:
                goalie = k
                break

    if goalie not in agg:
        return jsonify({"error": "not_found", "goalie": goalie}), 200

    league_avg_sv = (1.0 - float(total_league_ga) / float(total_league_sa)) if total_league_sa > 0 else None

    sbucket = _resolve_strength_bucket(strengths)
    use_shift_toi = sbucket != "all"
    shift_by_pg: dict[str, dict[str, float]] = {}
    tracked_gids: set[str] = set()
    if use_shift_toi:
        shift_by_pg, tracked_gids = get_shifts_toi_by_player_game(seasons, states, strengths, role="goalie")

    max_sa = max((r["SA"] for r in agg.values()), default=0)
    min_sa = max(1, min(30, max_sa // 5)) if max_sa > 0 else 1

    derived: dict[str, dict[str, float | None]] = {}
    for nm, r in agg.items():
        gp_i, toi_resolved = _resolve_player_strength_gp_toi(
            nm,
            r["lineupGames"],
            r["eventGames"],
            r["toiSec"],
            use_shift_toi,
            shift_by_pg,
            tracked_gids,
        )
        gp = float(gp_i)
        toi_min = float(toi_resolved or 0.0)
        fa = float(r["FA"])
        sa = float(r["SA"])
        ga = float(r["GA"])
        xga = float(r["xGA"])
        xga_sog = float(r["xGA_sog"])

        sv_pct = (100.0 * (1.0 - ga / sa)) if sa > 0 else None
        xsv_pct = (100.0 * (1.0 - xga_sog / sa)) if sa > 0 else None
        dsv_pct = (sv_pct - xsv_pct) if (sv_pct is not None and xsv_pct is not None) else None
        slot_sv = (100.0 * (1.0 - float(r["slotGA"]) / float(r["slotSA"]))) if r["slotSA"] > 0 else None
        avg_dist = (r["distSum"] / float(r["distCnt"])) if r["distCnt"] > 0 else None

        gsax_raw = xga - ga
        gsaa_raw = (((1.0 - ga / sa) - league_avg_sv) * sa) if (sa > 0 and league_avg_sv is not None) else None

        derived[nm] = {
            "GP": gp,
            "TOI": (toi_min / gp) if (rates == "PerGame" and gp > 0) else (toi_min if toi_min > 0 else None),
            "FA": _rate_val(fa, gp, toi_min, rates),
            "SA": _rate_val(sa, gp, toi_min, rates),
            "xGA": _rate_val(xga, gp, toi_min, rates),
            "GA": _rate_val(ga, gp, toi_min, rates),
            "Sv%": sv_pct,
            "xSv%": xsv_pct,
            "dSv%": dsv_pct,
            "SlotSv%": slot_sv,
            "AvgDist": avg_dist,
            "GSAx": _rate_val(gsax_raw, gp, toi_min, rates),
            "GSAA": _rate_val(gsaa_raw, gp, toi_min, rates),
            "GAA": (60.0 * ga / toi_min) if toi_min > 0 else None,
            "xGA60": (60.0 * xga / toi_min) if toi_min > 0 else None,
        }

    qualified_names = [nm for nm, r in agg.items() if r["SA"] >= min_sa]
    if len(qualified_names) < 4:
        qualified_names = [nm for nm, r in agg.items() if r["SA"] > 0]

    def _pool(mkey: str) -> list[float]:
        return [
            float(derived[nm][mkey])
            for nm in qualified_names
            if derived[nm].get(mkey) is not None and math.isfinite(float(derived[nm][mkey]))
        ]

    d = derived[goalie]
    is_rate = rates in ("Per60", "PerGame")

    col_left = [{
        "category": "Workload",
        "metrics": [
            _build_metric_item("GP", "Games Played", d["GP"], _pool("GP"), kind="int", rates=rates),
            _build_metric_item(
                "TOI",
                "TOI / GP (min)" if rates == "PerGame" else "Time on Ice (min)",
                d["TOI"],
                _pool("TOI"),
                kind="toi",
                rates=rates,
            ),
            _build_metric_item("FA", "Fenwick Against", d["FA"], _pool("FA"), kind="count", rates=rates, lower_is_better=is_rate),
            _build_metric_item("SA", "Shots Against", d["SA"], _pool("SA"), kind="count", rates=rates, lower_is_better=is_rate),
            _build_metric_item("xGA", "xG Against", d["xGA"], _pool("xGA"), kind="dec2", rates=rates, lower_is_better=is_rate),
            _build_metric_item("GA", "Goals Against", d["GA"], _pool("GA"), kind="count", rates=rates, lower_is_better=is_rate),
        ],
    }]

    col_center = [{
        "category": "Save Percentage",
        "metrics": [
            _build_metric_item("Sv%", "Sv%", d["Sv%"], _pool("Sv%"), kind="pct", rates=rates),
            _build_metric_item("xSv%", "xSv%", d["xSv%"], _pool("xSv%"), kind="pct", rates=rates),
            _build_metric_item("dSv%", "dSv%", d["dSv%"], _pool("dSv%"), kind="spct", rates=rates),
            _build_metric_item("SlotSv%", "Slot Sv%", d["SlotSv%"], _pool("SlotSv%"), kind="pct", rates=rates),
            _build_metric_item("AvgDist", "Avg Shot Distance (ft)", d["AvgDist"], _pool("AvgDist"), kind="dec1", rates=rates),
        ],
    }]

    col_right = [{
        "category": "Results",
        "metrics": [
            _build_metric_item("GSAx", "Goals Saved Above Expected", d["GSAx"], _pool("GSAx"), kind="signed", rates=rates),
            _build_metric_item("GSAA", "Goals Saved Above Average", d["GSAA"], _pool("GSAA"), kind="signed", rates=rates),
            _build_metric_item("GAA", "Goals Against Average", d["GAA"], _pool("GAA"), kind="dec2", rates=rates, lower_is_better=True),
            _build_metric_item("xGA60", "xG Against / 60", d["xGA60"], _pool("xGA60"), kind="dec2", rates=rates, lower_is_better=True),
        ],
    }]

    profile = dict(cache["profiles"].get(goalie, {"name": goalie, "position": "G"}))
    if agg[goalie]["latestTeam"] and not profile.get("team"):
        t_nm = agg[goalie]["latestTeam"]
        t_code, _ = _team_code_from_name(t_nm, cache["teams_by_name"])
        profile["team"] = t_nm
        profile["teamCode"] = t_code

    toi_source_note = " • Shift-predicted TOI" if use_shift_toi else ""
    return jsonify({
        "goalie": goalie,
        "profile": profile,
        "rates": rates,
        "cohort": {
            "count": len(qualified_names),
            "minSa": min_sa,
            "label": f"Percentiles ranked vs {len(qualified_names)} goalies (min {min_sa} SA){toi_source_note}",
        },
        "columns": [col_left, col_center, col_right],
    })


@player_pages_bp.route("/api/teams/card")
def teams_card():
    team_q = request.args.get("team", "").strip()
    if not team_q:
        return jsonify({"error": "team required"}), 400

    cache = _load_player_pages_cache()
    seasons, states, strengths, rates = _card_filter_args()
    if rates == "Per60":
        rates = "Totals"

    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None
    sbucket = _resolve_strength_bucket(strengths)

    agg: dict[str, dict[str, Any]] = {}
    norm_to_team: dict[str, str] = {}

    def _rec(tm: str) -> dict[str, Any]:
        nt = _norm_name(tm)
        canon = norm_to_team.get(nt)
        if canon is None:
            canon = tm
            norm_to_team[nt] = canon
        r = agg.get(canon)
        if r is None:
            r = {
                "gpGames": set(),
                "CF": 0,
                "CA": 0,
                "FF": 0,
                "FA": 0,
                "SF": 0,
                "SA": 0,
                "GF": 0,
                "GA": 0,
                "xGF": 0.0,
                "xGA": 0.0,
                "ztLive": 0.0,
                "ztOz": 0.0,
                "ztNz": 0.0,
                "ztDz": 0.0,
            }
            agg[canon] = r
        return r

    # 1. Games played & For/Against shot stats with proper PP<->SH perspective handling
    for e in cache["events"]:
        if s_set and e["season"] not in s_set:
            continue
        if st_set and e["state"] not in st_set:
            continue
        ft = e.get("forTeam") or ""
        op = e.get("opponent") or ""
        if ft:
            _rec(ft)["gpGames"].add(e["gameId"])
        if op:
            _rec(op)["gpGames"].add(e["gameId"])

        match_for = _strength_matches(e.get("strength", ""), strengths, is_goalie=False)
        match_ag = _strength_matches(e.get("strength", ""), strengths, is_goalie=True)
        if not match_for and not match_ag:
            continue

        is_fenwick = e["outcome"] != "Block"
        is_shot = e["shot"] == 1
        is_goal = e["goal"] == 1
        xg = float(e["xG"] or 0.0)

        if match_for and ft:
            rf = _rec(ft)
            rf["CF"] += 1
            if is_fenwick:
                rf["FF"] += 1
            if is_shot:
                rf["SF"] += 1
            if is_goal:
                rf["GF"] += 1
            rf["xGF"] += xg
        if match_ag and op:
            ra = _rec(op)
            ra["CA"] += 1
            if is_fenwick:
                ra["FA"] += 1
            if is_shot:
                ra["SA"] += 1
            if is_goal:
                ra["GA"] += 1
            ra["xGA"] += xg

    # 2. Zone time (2025/2026)
    for zt in cache["zone_time_teams"]:
        if s_set and zt["season"] not in s_set:
            continue
        if st_set and zt["state"] not in st_set:
            continue
        zstr = str(zt["strength"] or "").upper()
        ok = False
        if sbucket == "all":
            ok = (zstr == "ALL")
        elif sbucket == "5v5":
            ok = (zstr == "5V5")
        elif sbucket == "pp":
            ok = (zstr in {"PP", "5V4", "5V3", "4V3"})
        elif sbucket == "sh":
            ok = (zstr in {"SH", "4V5", "3V5", "3V4"})
        if not ok:
            continue
        tname = zt["teamName"] or ""
        if not tname:
            continue
        rt = _rec(tname)
        rt["ztLive"] += zt["liveS"]
        rt["ztOz"] += zt["ozS"]
        rt["ztNz"] += zt["nzS"]
        rt["ztDz"] += zt["dzS"]

    team = norm_to_team.get(_norm_name(team_q))
    if not team or team not in agg:
        return jsonify({"error": "not_found", "team": team_q}), 200

    derived: dict[str, dict[str, float | None]] = {}
    for tm, r in agg.items():
        gp = float(len(r["gpGames"]))
        cf, ca = float(r["CF"]), float(r["CA"])
        ff, fa = float(r["FF"]), float(r["FA"])
        sf, sa = float(r["SF"]), float(r["SA"])
        gf, ga = float(r["GF"]), float(r["GA"])
        xgf, xga = float(r["xGF"]), float(r["xGA"])

        sh_pct = (100.0 * gf / sf) if sf > 0 else None
        sv_pct = (100.0 * (1.0 - ga / sa)) if sa > 0 else None
        pdo = (sh_pct + sv_pct) if (sh_pct is not None and sv_pct is not None) else None
        gax = gf - xgf
        gsax = xga - ga
        gdax = gax + gsax

        derived[tm] = {
            "CA": _rate_val(ca, gp, 0.0, rates),
            "SA": _rate_val(sa, gp, 0.0, rates),
            "GA": _rate_val(ga, gp, 0.0, rates),
            "xGA": _rate_val(xga, gp, 0.0, rates),
            "CF": _rate_val(cf, gp, 0.0, rates),
            "SF": _rate_val(sf, gp, 0.0, rates),
            "GF": _rate_val(gf, gp, 0.0, rates),
            "xGF": _rate_val(xgf, gp, 0.0, rates),
            "CF%": (100.0 * cf / (cf + ca)) if (cf + ca) > 0 else None,
            "FF%": (100.0 * ff / (ff + fa)) if (ff + fa) > 0 else None,
            "SF%": (100.0 * sf / (sf + sa)) if (sf + sa) > 0 else None,
            "GF%": (100.0 * gf / (gf + ga)) if (gf + ga) > 0 else None,
            "xGF%": (100.0 * xgf / (xgf + xga)) if (xgf + xga) > 0 else None,
            "C+/-": _rate_val(cf - ca, gp, 0.0, rates),
            "G+/-": _rate_val(gf - ga, gp, 0.0, rates),
            "xG+/-": _rate_val(xgf - xga, gp, 0.0, rates),
            "Sh%": sh_pct,
            "Sv%": sv_pct,
            "PDO": pdo,
            "GAx": _rate_val(gax, gp, 0.0, rates),
            "GSAx": _rate_val(gsax, gp, 0.0, rates),
            "GDAx": _rate_val(gdax, gp, 0.0, rates),
            "OZ%": (100.0 * r["ztOz"] / r["ztLive"]) if r["ztLive"] > 0 else None,
            "NZ%": (100.0 * r["ztNz"] / r["ztLive"]) if r["ztLive"] > 0 else None,
            "DZ%": (100.0 * r["ztDz"] / r["ztLive"]) if r["ztLive"] > 0 else None,
        }

    qualified_teams = [tm for tm, r in agg.items() if len(r["gpGames"]) > 0]

    def _pool(mkey: str) -> list[float]:
        return [
            float(derived[tm][mkey])
            for tm in qualified_teams
            if derived[tm].get(mkey) is not None and math.isfinite(float(derived[tm][mkey]))
        ]

    d = derived[team]
    col_left = [
        {
            "category": "Defense",
            "metrics": [
                _build_metric_item("CA", "Corsi Against", d["CA"], _pool("CA"), kind="count", rates=rates, lower_is_better=True),
                _build_metric_item("SA", "Shots Against", d["SA"], _pool("SA"), kind="count", rates=rates, lower_is_better=True),
                _build_metric_item("GA", "Goals Against", d["GA"], _pool("GA"), kind="count", rates=rates, lower_is_better=True),
                _build_metric_item("xGA", "xG Against", d["xGA"], _pool("xGA"), kind="dec2", rates=rates, lower_is_better=True),
            ],
        },
        {
            "category": "Offense",
            "metrics": [
                _build_metric_item("CF", "Corsi For", d["CF"], _pool("CF"), kind="count", rates=rates),
                _build_metric_item("SF", "Shots For", d["SF"], _pool("SF"), kind="count", rates=rates),
                _build_metric_item("GF", "Goals For", d["GF"], _pool("GF"), kind="count", rates=rates),
                _build_metric_item("xGF", "xG For", d["xGF"], _pool("xGF"), kind="dec2", rates=rates),
            ],
        },
    ]

    col_center = [
        {
            "category": "Play Driving",
            "metrics": [
                _build_metric_item("CF%", "CF%", d["CF%"], _pool("CF%"), kind="pct", rates=rates),
                _build_metric_item("FF%", "FF%", d["FF%"], _pool("FF%"), kind="pct", rates=rates),
                _build_metric_item("SF%", "SF%", d["SF%"], _pool("SF%"), kind="pct", rates=rates),
                _build_metric_item("GF%", "GF%", d["GF%"], _pool("GF%"), kind="pct", rates=rates),
                _build_metric_item("xGF%", "xGF%", d["xGF%"], _pool("xGF%"), kind="pct", rates=rates),
                _build_metric_item("C+/-", "Corsi Differential", d["C+/-"], _pool("C+/-"), kind="signed_count", rates=rates),
                _build_metric_item("G+/-", "Goal Differential", d["G+/-"], _pool("G+/-"), kind="signed_count", rates=rates),
                _build_metric_item("xG+/-", "xG Differential", d["xG+/-"], _pool("xG+/-"), kind="signed", rates=rates),
            ],
        },
    ]

    col_right = [
        {
            "category": "Context",
            "metrics": [
                _build_metric_item("Sh%", "Sh%", d["Sh%"], _pool("Sh%"), kind="pct", rates=rates),
                _build_metric_item("Sv%", "Sv%", d["Sv%"], _pool("Sv%"), kind="pct", rates=rates),
                _build_metric_item("PDO", "PDO", d["PDO"], _pool("PDO"), kind="pdo", rates=rates),
                _build_metric_item("GAx", "GAx", d["GAx"], _pool("GAx"), kind="signed", rates=rates),
                _build_metric_item("GSAx", "GSAx", d["GSAx"], _pool("GSAx"), kind="signed", rates=rates),
                _build_metric_item("GDAx", "GDAx", d["GDAx"], _pool("GDAx"), kind="signed", rates=rates),
            ],
        },
    ]
    if d["OZ%"] is not None:
        col_right.append({
            "category": "Zone Time",
            "metrics": [
                _build_metric_item("OZ%", "Offensive Zone %", d["OZ%"], _pool("OZ%"), kind="pct", rates=rates),
                _build_metric_item("NZ%", "Neutral Zone %", d["NZ%"], _pool("NZ%"), kind="pct", rates=rates),
                _build_metric_item("DZ%", "Defensive Zone %", d["DZ%"], _pool("DZ%"), kind="pct", rates=rates, lower_is_better=True),
            ],
        })

    t_code, t_color = _team_code_from_name(team, cache["teams_by_name"])
    return jsonify({
        "team": team,
        "profile": {
            "team": team,
            "teamCode": t_code,
            "teamColor": t_color,
            "gp": len(agg[team]["gpGames"]),
            "logoUrl": f"/api/pwhl/team-logo/{t_code}.png" if t_code else "",
        },
        "rates": rates,
        "cohort": {
            "count": len(qualified_teams),
            "label": f"Percentiles ranked vs {len(qualified_teams)} PWHL teams",
        },
        "columns": [col_left, col_center, col_right],
    })


# ---------------------------------------------------------------------------
# Full-season Supabase-backed Report endpoints (replaces partial local CSVs)
# ---------------------------------------------------------------------------


def _filter_report_base_events(
    cache: dict[str, Any],
    *,
    team: str = "All",
    seasons: list[str] | None = None,
    states: list[str] | None = None,
    games: list[str] | None = None,
    opponents: list[str] | None = None,
    players: list[str] | None = None,
    goalies: list[str] | None = None,
    onice: list[str] | None = None,
    periods: list[str] | None = None,
    events: list[str] | None = None,
    date_from: str = "",
    date_to: str = "",
) -> list[dict[str, Any]]:
    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None
    g_set = {str(g).strip() for g in (games or []) if str(g).strip()}
    opp_set = {_norm_name(o) for o in (opponents or []) if o}
    pl_set = {_norm_name(p) for p in (players or []) if p}
    gl_set = {_norm_name(g) for g in (goalies or []) if g}
    oi_set = {_norm_name(o) for o in (onice or []) if o}
    per_set = {str(p).strip() for p in (periods or []) if str(p).strip()}
    ev_set = set(events or [])
    team_norm = _norm_name(team) if team and team != "All" else ""

    out: list[dict[str, Any]] = []
    for e in cache.get("events") or []:
        if s_set and e["season"] not in s_set:
            continue
        if st_set and e["state"] not in st_set:
            continue
        if g_set and str(e.get("gameId") or "") not in g_set:
            continue
        if date_from and (e.get("date") or "") < date_from:
            continue
        if date_to and (e.get("date") or "") > date_to:
            continue
        if per_set and str(e.get("period") or "") not in per_set:
            continue
        if ev_set and e.get("event") not in ev_set:
            continue
        if pl_set and _norm_name(e.get("shooter") or "") not in pl_set:
            continue
        if gl_set and _norm_name(e.get("goalie") or "") not in gl_set:
            continue
        ft = e.get("forTeam") or ""
        op = e.get("opponent") or ""
        if team_norm and _norm_name(ft) != team_norm and _norm_name(op) != team_norm:
            continue
        if opp_set:
            if team_norm:
                other = op if _norm_name(ft) == team_norm else ft
                if _norm_name(other) not in opp_set:
                    continue
            elif _norm_name(ft) not in opp_set and _norm_name(op) not in opp_set:
                continue
        if oi_set:
            all_oi = {_norm_name(x) for x in (e.get("homeOnIce") or ())} | {_norm_name(x) for x in (e.get("awayOnIce") or ())}
            if not oi_set.issubset(all_oi):
                continue
        out.append(e)
    return out


def get_report_filters() -> dict[str, Any]:
    cache = _load_player_pages_cache()
    evts = cache.get("events") or []
    teams = sorted({e["forTeam"] for e in evts if e.get("forTeam")})
    players = sorted({e["shooter"] for e in evts if e.get("shooter")})
    goalies = sorted({e["goalie"] for e in evts if e.get("goalie")})
    periods = sorted({str(e["period"]) for e in evts if e.get("period") not in (None, "")})
    events_list = sorted({e["event"] for e in evts if e.get("event")})
    onice = sorted({p for e in evts for p in ((e.get("homeOnIce") or ()) + (e.get("awayOnIce") or ())) if p})
    games_map: dict[str, dict[str, str]] = {}
    for e in evts:
        gid = str(e.get("gameId") or "")
        if gid and gid not in games_map:
            games_map[gid] = {
                "date": e.get("date") or "",
                "away": e.get("awayTeam") or "",
                "home": e.get("homeTeam") or "",
            }
    game_labels = []
    for gid, gm in sorted(games_map.items(), key=lambda kv: (kv[1]["date"], kv[0]), reverse=True):
        lbl = f"{gm['date']} {gm['away']} at {gm['home']}" if (gm["away"] and gm["home"]) else f"{gm['date']} {gid}"
        game_labels.append({"value": gid, "label": lbl})
    return {
        "teams": teams,
        "games": game_labels,
        "players": players,
        "goalies": goalies,
        "periods": periods,
        "events": events_list,
        "strengths": [
            {"value": "5v5", "label": "5v5"},
            {"value": "PP", "label": "PP (5v4 / 5v3 / 4v3)"},
            {"value": "SH", "label": "SH (4v5 / 3v5 / 3v4)"},
            {"value": "Other", "label": "Other (4v4 / 3v3 / EN)"},
        ],
        "opponents": teams,
        "seasons": cache.get("seasons") or [],
        "season_states": cache.get("season_states") or [],
        "onice": onice,
    }


def get_report_games(
    *,
    team: str = "All",
    seasons: list[str] | None = None,
    states: list[str] | None = None,
    strengths: list[str] | None = None,
    opponents: list[str] | None = None,
    players: list[str] | None = None,
    goalies: list[str] | None = None,
    onice: list[str] | None = None,
    periods: list[str] | None = None,
    events: list[str] | None = None,
    date_from: str = "",
    date_to: str = "",
) -> list[dict[str, str]]:
    cache = _load_player_pages_cache()
    base = _filter_report_base_events(
        cache,
        team=team,
        seasons=seasons,
        states=states,
        opponents=opponents,
        players=players,
        goalies=goalies,
        onice=onice,
        periods=periods,
        events=events,
        date_from=date_from,
        date_to=date_to,
    )
    team_norm = _norm_name(team) if team and team != "All" else ""
    games_map: dict[str, dict[str, str]] = {}
    for e in base:
        if strengths:
            is_for = (not team_norm) or (_norm_name(e.get("forTeam") or "") == team_norm)
            if not _strength_matches(e.get("strength", ""), strengths, is_goalie=not is_for):
                continue
        gid = str(e.get("gameId") or "")
        if gid and gid not in games_map:
            games_map[gid] = {
                "date": e.get("date") or "",
                "away": e.get("awayTeam") or "",
                "home": e.get("homeTeam") or "",
            }
    out = []
    for gid, gm in sorted(games_map.items(), key=lambda kv: (kv[1]["date"], kv[0]), reverse=True):
        lbl = f"{gm['date']} {gm['away']} at {gm['home']}" if (gm["away"] and gm["home"]) else f"{gm['date']} {gid}"
        out.append({"value": gid, "label": lbl})
    return out


def get_report_kpis(
    *,
    team: str = "All",
    seasons: list[str] | None = None,
    states: list[str] | None = None,
    strengths: list[str] | None = None,
    games: list[str] | None = None,
    opponents: list[str] | None = None,
    players: list[str] | None = None,
    goalies: list[str] | None = None,
    onice: list[str] | None = None,
    periods: list[str] | None = None,
    events: list[str] | None = None,
    date_from: str = "",
    date_to: str = "",
) -> dict[str, Any]:
    cache = _load_player_pages_cache()
    base = _filter_report_base_events(
        cache,
        team=team,
        seasons=seasons,
        states=states,
        games=games,
        opponents=opponents,
        players=players,
        goalies=goalies,
        onice=onice,
        periods=periods,
        events=events,
        date_from=date_from,
        date_to=date_to,
    )
    team_norm = _norm_name(team) if team and team != "All" else ""
    CF = CA = FF = FA = SF = SA = GF = GA = 0
    xGF = xGA = 0.0
    gids: set[Any] = set()

    for e in base:
        ft = e.get("forTeam") or ""
        op = e.get("opponent") or ""
        raw_str = e.get("strength") or ""
        is_fen = e.get("outcome") != "Block"
        is_shot = e.get("shot") == 1
        is_goal = e.get("goal") == 1
        xg = float(e.get("xG") or 0.0)

        if not team_norm:
            if strengths and not _strength_matches(raw_str, strengths, is_goalie=False):
                continue
            gids.add(e.get("gameId"))
            CF += 1
            if is_fen:
                FF += 1
            if is_shot:
                SF += 1
            if is_goal:
                GF += 1
            xGF += xg
        else:
            is_for_side = _norm_name(ft) == team_norm
            is_ag_side = _norm_name(op) == team_norm
            if is_for_side and _strength_matches(raw_str, strengths or [], is_goalie=False):
                gids.add(e.get("gameId"))
                CF += 1
                if is_fen:
                    FF += 1
                if is_shot:
                    SF += 1
                if is_goal:
                    GF += 1
                xGF += xg
            if is_ag_side and _strength_matches(raw_str, strengths or [], is_goalie=True):
                gids.add(e.get("gameId"))
                CA += 1
                if is_fen:
                    FA += 1
                if is_shot:
                    SA += 1
                if is_goal:
                    GA += 1
                xGA += xg

    def _pct(a: float, b: float) -> float | None:
        return round(a / b * 100.0, 1) if b > 0 else None

    sh_pct = _pct(GF, SF)
    sv_pct = round((1.0 - GA / SA) * 100.0, 1) if SA > 0 else None
    pdo = round((sh_pct or 0.0) + (sv_pct or 0.0), 1) if (sh_pct is not None and sv_pct is not None) else None

    return {
        "metrics": {
            "CA": CA if team_norm else None,
            "CF": CF,
            "CF%": _pct(CF, CF + CA) if team_norm else None,
            "FA": FA if team_norm else None,
            "FF": FF,
            "FF%": _pct(FF, FF + FA) if team_norm else None,
            "SA": SA if team_norm else None,
            "SF": SF,
            "SF%": _pct(SF, SF + SA) if team_norm else None,
            "GA": GA if team_norm else None,
            "GF": GF,
            "GF%": _pct(GF, GF + GA) if team_norm else None,
            "xGF": round(xGF, 1),
            "xGA": round(xGA, 1) if team_norm else None,
            "xGF%": _pct(xGF, xGF + xGA) if team_norm else None,
            "Sh%": sh_pct,
            "Sv%": sv_pct if team_norm else None,
            "PDO": pdo if team_norm else None,
        },
        "sample": {"games": len(gids)},
    }


def get_report_shotmap(
    *,
    team: str = "All",
    seasons: list[str] | None = None,
    states: list[str] | None = None,
    strengths: list[str] | None = None,
    games: list[str] | None = None,
    opponents: list[str] | None = None,
    players: list[str] | None = None,
    goalies: list[str] | None = None,
    onice: list[str] | None = None,
    periods: list[str] | None = None,
    events: list[str] | None = None,
    date_from: str = "",
    date_to: str = "",
) -> dict[str, Any]:
    cache = _load_player_pages_cache()
    base = _filter_report_base_events(
        cache,
        team=team,
        seasons=seasons,
        states=states,
        games=games,
        opponents=opponents,
        players=players,
        goalies=goalies,
        onice=onice,
        periods=periods,
        events=events,
        date_from=date_from,
        date_to=date_to,
    )
    team_norm = _norm_name(team) if team and team != "All" else ""
    attempts: list[dict[str, Any]] = []
    gids: set[Any] = set()

    for e in base:
        if e.get("x") is None or e.get("y") is None:
            continue
        raw_str = e.get("strength") or ""
        is_for = (not team_norm) or (_norm_name(e.get("forTeam") or "") == team_norm)
        if strengths and not _strength_matches(raw_str, strengths, is_goalie=not is_for):
            continue
        gids.add(e.get("gameId"))
        ev_name = e.get("event")
        item: dict[str, Any] = {
            "game_id": str(e.get("gameId") or ""),
            "date": e.get("date") or "",
            "timestamp": e.get("timestamp") or "",
            "x": e["x"],
            "y": e["y"],
            "adj_x": e["x"],
            "adj_y": e["y"],
            "event": "Shot" if ev_name == "Penaltyshot" else ev_name,
            "goal": e.get("goal", 0),
            "strength": raw_str,
            "period": e.get("period") or "",
            "forTeam": e.get("forTeam") or "",
            "againstTeam": e.get("opponent") or "",
            "shooter": e.get("shooter") or "",
            "goalie": e.get("goalie") or "",
            "season": e.get("season") or "",
            "state": e.get("state") or "",
            "xG": e.get("xG") or 0.0,
        }
        if e.get("videoId") and e.get("videoTime") is not None:
            item["videoId"] = e["videoId"]
            item["videoTime"] = e["videoTime"]
        attempts.append(item)

    return {"count": len(attempts), "games": len(gids), "attempts": attempts}


def get_skaters_individual_table(
    *,
    team: str = "All",
    seasons: list[str] | None = None,
    states: list[str] | None = None,
    strengths: list[str] | None = None,
    games: list[str] | None = None,
    opponents: list[str] | None = None,
    players: list[str] | None = None,
    goalies: list[str] | None = None,
    onice: list[str] | None = None,
    periods: list[str] | None = None,
    events: list[str] | None = None,
    date_from: str = "",
    date_to: str = "",
    by_game: bool = False,
) -> list[dict[str, Any]]:
    cache = _load_player_pages_cache()
    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None
    g_set = {str(g).strip() for g in (games or []) if str(g).strip()}
    team_norm = _norm_name(team) if team and team != "All" else ""
    goalie_names = set(cache["goalies"])

    sbucket = _resolve_strength_bucket(strengths or [])
    has_specific_strength = sbucket != "all"

    base_evts = _filter_report_base_events(
        cache,
        team=team,
        seasons=seasons,
        states=states,
        games=games,
        opponents=opponents,
        players=players,
        goalies=goalies,
        onice=onice,
        periods=periods,
        events=events,
        date_from=date_from,
        date_to=date_to,
    )
    has_event_scope = bool(opponents or players or goalies or onice or date_from or date_to)
    allowed_gids = {str(e.get("gameId") or "") for e in base_evts} if has_event_scope else None

    lineup_gp: dict[tuple[str, str], set[str]] = {}
    lineup_toi_sec: dict[tuple[str, str], float] = {}
    lineup_game_toi_sec: dict[tuple[str, str, str], float] = {}
    for lr in cache.get("lineups") or []:
        if lr["position"] in ("G", "GOALIE") or lr["toiSec"] <= 0:
            continue
        if s_set and lr["season"] not in s_set:
            continue
        if st_set and lr["state"] not in st_set:
            continue
        gid_s = str(lr["gameId"] or "")
        if not gid_s:
            continue
        if g_set and gid_s not in g_set:
            continue
        if allowed_gids is not None and gid_s not in allowed_gids:
            continue
        if team_norm and _norm_name(lr["team"]) != team_norm:
            continue
        k = (lr["name"], lr["team"])
        lineup_gp.setdefault(k, set()).add(gid_s)
        lineup_toi_sec[k] = lineup_toi_sec.get(k, 0.0) + lr["toiSec"]
        lineup_game_toi_sec[(lr["name"], lr["team"], gid_s)] = (
            lineup_game_toi_sec.get((lr["name"], lr["team"], gid_s), 0.0) + lr["toiSec"]
        )

    agg: dict[tuple[str, ...], dict[str, Any]] = {}

    def _rec(p_nm: str, t_nm: str, e: dict[str, Any] | None = None) -> dict[str, Any]:
        gid_s = str(e.get("gameId") or "") if (by_game and e) else ""
        key = (p_nm, t_nm, gid_s) if by_game else (p_nm, t_nm)
        r = agg.get(key)
        if r is None:
            r = {
                "player": p_nm,
                "team": t_nm,
                "GP": set(),
                "G": 0, "A1": 0, "A2": 0, "A": 0, "P": 0,
                "Shots": 0, "Misses": 0, "Blocked": 0,
                "ixG": 0.0,
            }
            if by_game and e:
                r["game_id"] = gid_s
                r["date"] = e.get("date") or ""
                r["opponent"] = e.get("opponent") or ""
                r["season"] = e.get("season") or ""
                r["state"] = e.get("state") or ""
                r["strength"] = strengths[0] if (strengths and len(strengths) == 1) else "All"
            agg[key] = r
        return r

    if not has_event_scope and not by_game:
        for (p_nm, t_nm) in lineup_gp:
            _rec(p_nm, t_nm)

    for e in base_evts:
        ft = e.get("forTeam") or ""
        if team_norm and _norm_name(ft) != team_norm:
            continue
        if strengths and not _strength_matches(e.get("strength", ""), strengths, is_goalie=False):
            continue
        sh = e.get("shooter") or ""
        a1 = e.get("a1") or ""
        a2 = e.get("a2") or ""
        is_goal = e.get("goal") == 1
        is_shot = e.get("shot") == 1
        outc = e.get("outcome")
        xg = float(e.get("xG") or 0.0)
        gid_v = e.get("gameId")

        if sh and sh not in goalie_names and ft:
            rs = _rec(sh, ft, e)
            if gid_v is not None:
                rs["GP"].add(gid_v)
            if is_shot:
                rs["Shots"] += 1
            elif outc == "Miss":
                rs["Misses"] += 1
            elif outc == "Block":
                rs["Blocked"] += 1
            if is_goal:
                rs["G"] += 1
            rs["ixG"] += xg

        if is_goal and ft:
            if a1 and a1 not in goalie_names:
                ra1 = _rec(a1, ft, e)
                if gid_v is not None:
                    ra1["GP"].add(gid_v)
                ra1["A1"] += 1
                ra1["A"] += 1
            if a2 and a2 not in goalie_names:
                ra2 = _rec(a2, ft, e)
                if gid_v is not None:
                    ra2["GP"].add(gid_v)
                ra2["A2"] += 1
                ra2["A"] += 1

    strength_lbl = ",".join(strengths) if strengths else "All"
    season_lbl = ",".join(seasons) if seasons else "All"
    state_lbl = ",".join(states) if states else "All"

    shift_games = allowed_gids if allowed_gids is not None else (g_set if g_set else None)
    shift_by_pg: dict[str, dict[str, float]] = {}
    tracked_gids: set[str] = set()
    if has_specific_strength:
        shift_by_pg, tracked_gids = get_shifts_toi_by_player_game(
            seasons, states, strengths, role="skater", games=shift_games
        )

    out: list[dict[str, Any]] = []
    for r in agg.values():
        p_nm = r["player"]
        t_nm = r["team"]
        ev_gids = {str(g) for g in r["GP"] if g is not None and str(g)}
        if by_game:
            r["GP"] = 1
            if has_specific_strength and r["game_id"] in tracked_gids:
                s_min = shift_by_pg.get(_norm_name(p_nm), {}).get(r["game_id"], 0.0)
                r["TOI"] = round(s_min, 1)
            else:
                secs = lineup_game_toi_sec.get((p_nm, t_nm, r["game_id"]), 0.0)
                r["TOI"] = round(secs / 60.0, 1) if secs > 0 else 0.0
        else:
            gp_cnt, toi_min = _resolve_player_strength_gp_toi(
                p_nm,
                lineup_gp.get((p_nm, t_nm), set()),
                ev_gids,
                lineup_toi_sec.get((p_nm, t_nm), 0.0),
                has_specific_strength,
                shift_by_pg,
                tracked_gids,
            )
            if gp_cnt <= 0:
                continue
            r["GP"] = gp_cnt
            r["TOI"] = round(toi_min, 1) if toi_min is not None else None
            r["Season"] = season_lbl
            r["Season_State"] = state_lbl
            r["Strength"] = strength_lbl

        r["P"] = r["G"] + r["A"]
        r["ixG"] = round(r["ixG"], 2)
        r["GAx"] = round(r["G"] - r["ixG"], 2)
        r["Sh%"] = round(r["G"] / r["Shots"] * 100.0, 1) if r["Shots"] > 0 else 0.0
        r["Shots_in_block"] = r["Blocked"]
        out.append(r)

    out.sort(key=lambda x: (-x["P"], -x["G"], x["player"]))
    return out


def get_goalies_table(
    *,
    team: str = "All",
    seasons: list[str] | None = None,
    states: list[str] | None = None,
    strengths: list[str] | None = None,
    games: list[str] | None = None,
    opponents: list[str] | None = None,
    players: list[str] | None = None,
    goalies: list[str] | None = None,
    onice: list[str] | None = None,
    periods: list[str] | None = None,
    events: list[str] | None = None,
    date_from: str = "",
    date_to: str = "",
    by_game: bool = False,
) -> list[dict[str, Any]]:
    cache = _load_player_pages_cache()
    s_set = set(seasons) if seasons else None
    st_set = set(states) if states else None
    g_set = {str(g).strip() for g in (games or []) if str(g).strip()}
    team_norm = _norm_name(team) if team and team != "All" else ""

    sbucket = _resolve_strength_bucket(strengths or [])
    has_specific_strength = sbucket != "all"

    base_evts = _filter_report_base_events(
        cache,
        team=team,
        seasons=seasons,
        states=states,
        games=games,
        opponents=opponents,
        players=players,
        goalies=goalies,
        onice=onice,
        periods=periods,
        events=events,
        date_from=date_from,
        date_to=date_to,
    )
    has_event_scope = bool(opponents or players or goalies or onice or date_from or date_to)
    allowed_gids = {str(e.get("gameId") or "") for e in base_evts} if has_event_scope else None

    lineup_gp: dict[tuple[str, str], set[str]] = {}
    lineup_toi_sec: dict[tuple[str, str], float] = {}
    lineup_game_toi_sec: dict[tuple[str, str, str], float] = {}
    for lr in cache.get("lineups") or []:
        if lr["position"] not in ("G", "GOALIE") or lr["toiSec"] <= 0:
            continue
        if s_set and lr["season"] not in s_set:
            continue
        if st_set and lr["state"] not in st_set:
            continue
        gid_s = str(lr["gameId"] or "")
        if not gid_s:
            continue
        if g_set and gid_s not in g_set:
            continue
        if allowed_gids is not None and gid_s not in allowed_gids:
            continue
        if team_norm and _norm_name(lr["team"]) != team_norm:
            continue
        k = (lr["name"], lr["team"])
        lineup_gp.setdefault(k, set()).add(gid_s)
        lineup_toi_sec[k] = lineup_toi_sec.get(k, 0.0) + lr["toiSec"]
        lineup_game_toi_sec[(lr["name"], lr["team"], gid_s)] = (
            lineup_game_toi_sec.get((lr["name"], lr["team"], gid_s), 0.0) + lr["toiSec"]
        )

    agg: dict[tuple[str, ...], dict[str, Any]] = {}

    def _rec(g_nm: str, t_nm: str, e: dict[str, Any] | None = None) -> dict[str, Any]:
        gid_s = str(e.get("gameId") or "") if (by_game and e) else ""
        key = (g_nm, t_nm, gid_s) if by_game else (g_nm, t_nm)
        r = agg.get(key)
        if r is None:
            r = {
                "player": g_nm,
                "team": t_nm,
                "GP": set(),
                "SA": 0, "GA": 0,
                "xGA": 0.0, "xGA_sog": 0.0,
            }
            if by_game and e:
                r["game_id"] = gid_s
                r["date"] = e.get("date") or ""
                r["opponent"] = e.get("forTeam") or ""
                r["season"] = e.get("season") or ""
                r["state"] = e.get("state") or ""
                r["strength"] = strengths[0] if (strengths and len(strengths) == 1) else "All"
            agg[key] = r
        return r

    for e in base_evts:
        if e.get("outcome") == "Block" or e.get("event") == "Block":
            continue
        gnm = e.get("goalie") or ""
        gteam = e.get("opponent") or ""
        if not gnm or not gteam:
            continue
        if team_norm and _norm_name(gteam) != team_norm:
            continue
        if strengths and not _strength_matches(e.get("strength", ""), strengths, is_goalie=True):
            continue
        r = _rec(gnm, gteam, e)
        if e.get("gameId") is not None:
            r["GP"].add(e["gameId"])
        xg = float(e.get("xG") or 0.0)
        r["xGA"] += xg
        if e.get("shot"):
            r["SA"] += 1
            r["xGA_sog"] += xg
            if e.get("goal"):
                r["GA"] += 1

    strength_lbl = ",".join(strengths) if strengths else "All"
    season_lbl = ",".join(seasons) if seasons else "All"
    state_lbl = ",".join(states) if states else "All"

    shift_games = allowed_gids if allowed_gids is not None else (g_set if g_set else None)
    shift_by_pg: dict[str, dict[str, float]] = {}
    tracked_gids: set[str] = set()
    if has_specific_strength:
        shift_by_pg, tracked_gids = get_shifts_toi_by_player_game(
            seasons, states, strengths, role="goalie", games=shift_games
        )

    out: list[dict[str, Any]] = []
    for r in agg.values():
        g_nm = r["player"]
        t_nm = r["team"]
        ev_gids = {str(g) for g in r["GP"] if g is not None and str(g)}
        if by_game:
            r["GP"] = 1
            if has_specific_strength and r["game_id"] in tracked_gids:
                s_min = shift_by_pg.get(_norm_name(g_nm), {}).get(r["game_id"], 0.0)
                r["TOI"] = round(s_min, 1)
            else:
                secs = lineup_game_toi_sec.get((g_nm, t_nm, r["game_id"]), 0.0)
                r["TOI"] = round(secs / 60.0, 1) if secs > 0 else 0.0
        else:
            gp_cnt, toi_min = _resolve_player_strength_gp_toi(
                g_nm,
                lineup_gp.get((g_nm, t_nm), set()),
                ev_gids,
                lineup_toi_sec.get((g_nm, t_nm), 0.0),
                has_specific_strength,
                shift_by_pg,
                tracked_gids,
            )
            if gp_cnt <= 0:
                continue
            r["GP"] = gp_cnt
            r["TOI"] = round(toi_min, 1) if toi_min is not None else None
            r["Season"] = season_lbl
            r["Season_State"] = state_lbl
            r["Strength"] = strength_lbl

        sa, ga = r["SA"], r["GA"]
        xga_all = round(r["xGA"], 2)
        sv = round((1.0 - ga / sa) * 100.0, 1) if sa > 0 else None
        xsv = round((1.0 - r["xGA_sog"] / sa) * 100.0, 1) if sa > 0 else None
        dsv = round(sv - xsv, 1) if (sv is not None and xsv is not None) else None
        r["xGA"] = xga_all
        r["Sv%"] = sv
        r["xSv%"] = xsv
        r["dSv%"] = dsv
        r["GSAx"] = round(xga_all - ga, 2)
        out.append(r)

    out.sort(key=lambda x: (-x["GSAx"], -x["SA"], x["player"]))
    return out


def get_teams_table(
    *,
    team: str = "All",
    seasons: list[str] | None = None,
    states: list[str] | None = None,
    strengths: list[str] | None = None,
    games: list[str] | None = None,
    opponents: list[str] | None = None,
    players: list[str] | None = None,
    goalies: list[str] | None = None,
    onice: list[str] | None = None,
    periods: list[str] | None = None,
    events: list[str] | None = None,
    date_from: str = "",
    date_to: str = "",
) -> list[dict[str, Any]]:
    cache = _load_player_pages_cache()
    base_evts = _filter_report_base_events(
        cache,
        team=team,
        seasons=seasons,
        states=states,
        games=games,
        opponents=opponents,
        players=players,
        goalies=goalies,
        onice=onice,
        periods=periods,
        events=events,
        date_from=date_from,
        date_to=date_to,
    )
    team_norm = _norm_name(team) if team and team != "All" else ""
    agg: dict[str, dict[str, Any]] = {}

    def _rec(tm: str) -> dict[str, Any]:
        r = agg.get(tm)
        if r is None:
            r = {"Team": tm, "team": tm, "GP": set(), "CF": 0, "CA": 0, "FF": 0, "FA": 0, "SF": 0, "SA": 0, "GF": 0, "GA": 0, "xGF": 0.0, "xGA": 0.0}
            agg[tm] = r
        return r

    for e in base_evts:
        ft = e.get("forTeam") or ""
        op = e.get("opponent") or ""
        raw_str = e.get("strength") or ""
        gid = e.get("gameId")
        is_fen = e.get("outcome") != "Block"
        is_shot = e.get("shot") == 1
        is_goal = e.get("goal") == 1
        xg = float(e.get("xG") or 0.0)

        if ft and (not team_norm or _norm_name(ft) == team_norm):
            rf = _rec(ft)
            if gid is not None:
                rf["GP"].add(gid)
            if _strength_matches(raw_str, strengths or [], is_goalie=False):
                rf["CF"] += 1
                if is_fen:
                    rf["FF"] += 1
                if is_shot:
                    rf["SF"] += 1
                if is_goal:
                    rf["GF"] += 1
                rf["xGF"] += xg

        if op and (not team_norm or _norm_name(op) == team_norm):
            ra = _rec(op)
            if gid is not None:
                ra["GP"].add(gid)
            if _strength_matches(raw_str, strengths or [], is_goalie=True):
                ra["CA"] += 1
                if is_fen:
                    ra["FA"] += 1
                if is_shot:
                    ra["SA"] += 1
                if is_goal:
                    ra["GA"] += 1
                ra["xGA"] += xg

    strength_lbl = ",".join(strengths) if strengths else "All"
    season_lbl = ",".join(seasons) if seasons else "All"
    state_lbl = ",".join(states) if states else "All"
    tzmap = get_teams_zone_map(seasons=seasons, states=states, games=games, strength=strength_lbl)

    def _pct(a: float, b: float) -> float | None:
        return round(a / b * 100.0, 1) if b > 0 else None

    out: list[dict[str, Any]] = []
    for rec in agg.values():
        cf, ca = rec["CF"], rec["CA"]
        ff, fa = rec["FF"], rec["FA"]
        sf, sa = rec["SF"], rec["SA"]
        gf, ga = rec["GF"], rec["GA"]
        xgf = round(rec["xGF"], 2)
        xga = round(rec["xGA"], 2)
        sh_pct = _pct(gf, sf)
        sv_pct = round((1.0 - ga / sa) * 100.0, 1) if sa > 0 else None
        pdo = round((sh_pct or 0.0) + (sv_pct or 0.0), 1) if (sh_pct is not None and sv_pct is not None) else None
        zv = tzmap.get(_norm_name(rec["Team"]), {})
        out.append({
            "Team": rec["Team"],
            "team": rec["Team"],
            "Season": season_lbl,
            "Season_State": state_lbl,
            "Strength": strength_lbl,
            "GP": len(rec["GP"]),
            "CF": cf, "CA": ca, "CF%": _pct(cf, cf + ca),
            "FF": ff, "FA": fa, "FF%": _pct(ff, ff + fa),
            "SF": sf, "SA": sa, "SF%": _pct(sf, sf + sa),
            "GF": gf, "GA": ga, "GF%": _pct(gf, gf + ga),
            "xGF": xgf, "xGA": xga, "xGF%": _pct(xgf, xgf + xga),
            "Sh%": sh_pct,
            "Sv%": sv_pct,
            "PDO": pdo,
            "OZ%": zv.get("OZ%"),
            "NZ%": zv.get("NZ%"),
            "DZ%": zv.get("DZ%"),
        })

    out.sort(key=lambda r: (-(r["xGF%"] if r["xGF%"] is not None else -1.0), -(r["CF%"] if r["CF%"] is not None else -1.0), r["Team"]))
    return out

