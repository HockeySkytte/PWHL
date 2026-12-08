"""PWHL Line Tool backend blueprint (`line_tool_bp`).

Serves `/line-tool`, `/api/line-tool/{meta,players,data,wowy,versus,lines}`, and
same-origin image proxies (`/api/pwhl/headshot/<pid>.jpg`, `/api/pwhl/team-logo/<code>.png`)
backed by live Supabase tables (`pwhl_shifts`, `pwhl_pbp`, `pwhl_players`) with
in-memory TTL caching.
"""
from __future__ import annotations

import csv
import itertools
import json
import os
import re
import threading
import time
import unicodedata
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from flask import Blueprint, Response, jsonify, render_template, request

from cache_gate import COLD_LOAD

line_tool_bp = Blueprint("line_tool", __name__)

_LT_SB_SESSION = requests.Session()
_LT_SB_ADAPTER = HTTPAdapter(pool_connections=16, pool_maxsize=16)
_LT_SB_SESSION.mount("https://", _LT_SB_ADAPTER)
_LT_SB_SESSION.mount("http://", _LT_SB_ADAPTER)

REPO_ROOT = os.path.dirname(os.path.abspath(__file__))
TEAMS_CSV = os.path.join(REPO_ROOT, "Teams.csv")

ENV_CANDIDATES = (
    os.path.join(REPO_ROOT, ".env"),
    r"C:\Apps\NHL\.env",
    r"C:\Apps\Community\.env",
)

FWD_POSITIONS = {"C", "F", "LW", "RW", "L", "R"}
DEF_POSITIONS = {"D", "LD", "RD"}

STRENGTH_BUCKETS = {
    "5v5": {"5v5"},
    "PP": {"5v4", "5v3", "4v3"},
    "SH": {"4v5", "3v5", "3v4"},
}
ALL_SPECIAL_STRENGTHS = {"5v5", "5v4", "5v3", "4v3", "4v5", "3v5", "3v4"}

DEFAULT_AVATAR_SVG = (
    '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 120 120">'
    '<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1">'
    '<stop offset="0%" stop-color="#22115C"/><stop offset="100%" stop-color="#120934"/>'
    "</linearGradient></defs>"
    '<rect width="120" height="120" fill="url(#g)"/>'
    '<circle cx="60" cy="46" r="21" fill="#8E7CD6" fill-opacity="0.38"/>'
    '<path d="M24 114c4-24 19-36 36-36s32 12 36 36" fill="#8E7CD6" fill-opacity="0.32"/>'
    "</svg>"
)


def _norm_name(s: str) -> str:
    if not s:
        return ""
    s2 = unicodedata.normalize("NFD", str(s))
    s2 = "".join(ch for ch in s2 if unicodedata.category(ch) != "Mn")
    return re.sub(r"[^a-z0-9]+", " ", s2.lower()).strip()


def _r1(x: float) -> float:
    return round(float(x), 1)


def _r2(x: float) -> float:
    return round(float(x), 2)


def _r4(x: float) -> float:
    return round(float(x), 4)


def _extract_yt_id(url: str) -> str:
    if not url:
        return ""
    m = re.search(r"(?:v=|youtu\.be/|embed/)([A-Za-z0-9_-]{11})", str(url))
    return m.group(1) if m else ""


def _load_supabase_creds() -> tuple[str, str]:
    url = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
    key = (
        os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "").strip()
        or os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
        or os.environ.get("SUPABASE_ANON_KEY", "").strip()
        # Deployed services (Render) and the rest of the app use the plain
        # SUPABASE_KEY name documented in .env.example/README.
        or os.environ.get("SUPABASE_KEY", "").strip()
    )
    if url and key:
        return url, key
    for path in ENV_CANDIDATES:
        if not os.path.exists(path):
            continue
        try:
            txt = open(path, encoding="utf-8", errors="replace").read()
        except Exception:
            continue
        m_url = re.search(r'SUPABASE_URL\s*=\s*"?([^"\s]+)', txt)
        m_key = re.search(r'SUPABASE_(?:SERVICE_ROLE_KEY|SERVICE_KEY|ANON_KEY|KEY)\s*=\s*"?([^"\s]+)', txt)
        if m_url and m_key:
            return m_url.group(1).rstrip("/"), m_key.group(1)
    raise RuntimeError("Supabase credentials not configured (set SUPABASE_URL + SUPABASE_KEY)")


def _load_teams() -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    if not os.path.exists(TEAMS_CSV):
        return rows
    with open(TEAMS_CSV, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            code = (r.get("team_code") or "").strip().upper()
            name = (r.get("name") or "").strip()
            if not code or not name:
                continue
            rows.append(
                {
                    "id": str(r.get("id") or r.get("\ufeffid") or "").strip(),
                    "code": code,
                    "name": name,
                    "nickname": (r.get("nickname") or "").strip(),
                    "logo": (r.get("logo") or "").strip(),
                    "color": (r.get("color") or "#8E7CD6").strip(),
                }
            )
    rows.sort(key=lambda t: t["name"])
    return rows


class _TTLCache:
    """Small TTL cache with an optional entry cap.

    The cap matters on memory-constrained hosts: shift/PBP payloads are tens of
    megabytes each, so an unbounded cache would grow with every team or season
    the user opens.
    """

    def __init__(self, ttl_s: float = 600.0, max_entries: int | None = None):
        self.ttl_s = ttl_s
        self.max_entries = max_entries
        self._lock = threading.Lock()
        self._data: dict[Any, tuple[float, Any]] = {}

    def get(self, key: Any) -> Any | None:
        with self._lock:
            item = self._data.get(key)
            if not item:
                return None
            ts, val = item
            if time.time() - ts > self.ttl_s:
                self._data.pop(key, None)
                return None
            return val

    def set(self, key: Any, val: Any) -> None:
        with self._lock:
            if self.max_entries and key not in self._data and len(self._data) >= self.max_entries:
                # Drop the oldest entry (dicts preserve insertion order).
                self._data.pop(next(iter(self._data)), None)
            self._data[key] = (time.time(), val)


class PWHLLineToolStore:
    def __init__(self) -> None:
        self.teams = _load_teams()
        self.team_by_code = {t["code"]: t for t in self.teams}
        self.team_by_id = {t["id"]: t for t in self.teams}
        self.name_to_code: dict[str, str] = {}
        for t in self.teams:
            self.name_to_code[t["name"]] = t["code"]
            self.name_to_code[_norm_name(t["name"])] = t["code"]
            self.name_to_code[t["code"]] = t["code"]

        # Memory caps: a team-season of shifts is ~30 MB and a season of PBP
        # ~35 MB once parsed, so keep only a handful of entries alive.
        self._players_cache = _TTLCache(ttl_s=1800.0, max_entries=1)
        self._seasons_cache = _TTLCache(ttl_s=600.0, max_entries=1)
        self._shifts_cache = _TTLCache(ttl_s=900.0, max_entries=2)
        self._pbp_cache = _TTLCache(ttl_s=900.0, max_entries=1)
        self._league_cache = _TTLCache(ttl_s=900.0, max_entries=2)
        self._img_cache = _TTLCache(ttl_s=86400.0, max_entries=256)
        self._load_locks: dict[str, threading.Lock] = {}
        self._meta_lock = threading.Lock()

    def _lock_for(self, key: str) -> threading.Lock:
        with self._meta_lock:
            lk = self._load_locks.get(key)
            if lk is None:
                lk = threading.Lock()
                self._load_locks[key] = lk
            return lk

    def get_seasons(self) -> list[str]:
        cached = self._seasons_cache.get("seasons")
        if cached is not None:
            return cached
        fallback = ["2026/2027", "2025/2026"]
        try:
            seen: set[str] = set()
            for page in self._sb_iter_pages("pwhl_tracked_games?select=season", page_size=1000):
                for r in page:
                    s = str(r.get("season") or "").strip()
                    if s:
                        seen.add(s)
            seasons = sorted(seen, reverse=True) if seen else fallback
        except Exception:
            seasons = fallback
        self._seasons_cache.set("seasons", seasons)
        return seasons

    def resolve_team_code(self, team_val: str) -> str:
        if not team_val:
            return ""
        s = str(team_val).strip()
        if s in self.name_to_code:
            return self.name_to_code[s]
        su = s.upper()
        if su in self.team_by_code:
            return su
        return self.name_to_code.get(_norm_name(s), "")

    def _sb_iter_pages(self, path_and_query: str, page_size: int = 1000):
        """Yield Supabase result pages one at a time.

        Pages are still fetched in parallel, but the caller converts each page
        immediately instead of keeping the whole raw table and the parsed copy
        in memory at the same time.
        """
        # PostgREST never returns more than 1000 rows per request, so a larger
        # page size would silently skip rows when computing offsets.
        page_size = max(1, min(int(page_size), 1000))
        sb_url, sb_key = _load_supabase_creds()
        base_url = f"{sb_url}/rest/v1/{path_and_query}"
        headers = {
            "apikey": sb_key,
            "Authorization": f"Bearer {sb_key}",
            "Accept": "application/json",
        }
        # Probe exact count first, then fan out pages in parallel over keep-alive TLS pool.
        probe = _LT_SB_SESSION.get(
            base_url,
            headers={**headers, "Prefer": "count=exact", "Range-Unit": "items", "Range": "0-0"},
            timeout=45,
        )
        probe.raise_for_status()
        cr = probe.headers.get("Content-Range", "")
        total = 0
        if "/" in cr:
            try:
                total = int(cr.split("/", 1)[1])
            except ValueError:
                total = 0
        if total <= 0:
            return
        if total == 1:
            data = probe.json()
            if isinstance(data, list):
                yield data
            return

        def _fetch_page(off: int) -> list[dict[str, Any]]:
            r = _LT_SB_SESSION.get(
                base_url,
                headers={**headers, "Range-Unit": "items", "Range": f"{off}-{off + page_size - 1}"},
                timeout=45,
            )
            r.raise_for_status()
            batch = r.json()
            return batch if isinstance(batch, list) else []

        offsets = range(0, total, page_size)
        with ThreadPoolExecutor(max_workers=min(8, len(offsets))) as ex:
            for chunk in ex.map(_fetch_page, offsets):
                if chunk:
                    yield chunk

    def _sb_fetch_all(self, path_and_query: str, page_size: int = 1000) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for chunk in self._sb_iter_pages(path_and_query, page_size):
            out.extend(chunk)
        return out

    def get_players_map(self) -> dict[str, dict[str, Any]]:
        cached = self._players_cache.get("all")
        if cached is not None:
            return cached
        with self._lock_for("players"), COLD_LOAD:
            cached = self._players_cache.get("all")
            if cached is not None:
                return cached
            rows = self._sb_fetch_all(
                "pwhl_players?select=player_id,first_name,last_name,name,jersey_number,position,team_id&order=player_id.asc"
            )
            pmap: dict[str, dict[str, Any]] = {}
            for r in rows:
                pid = str(r.get("player_id") or "").strip()
                if not pid:
                    continue
                pos = str(r.get("position") or "").strip().upper()
                tid = str(r.get("team_id") or "").strip()
                tcode = self.team_by_id.get(tid, {}).get("code", "")
                pmap[pid] = {
                    "id": pid,
                    "name": str(r.get("name") or f"#{pid}").strip(),
                    "norm_name": _norm_name(str(r.get("name") or "")),
                    "jersey": str(r.get("jersey_number") or "").strip(),
                    "position": pos,
                    "team_code": tcode,
                }
            self._players_cache.set("all", pmap)
            return pmap

    def get_team_shifts(self, team_code: str, season: str, cache: bool = True) -> list[dict[str, Any]]:
        tc = team_code.upper().strip()
        ck = (tc, season)
        if not cache:
            return self._fetch_team_shifts(tc, season)
        cached = self._shifts_cache.get(ck)
        if cached is not None:
            return cached
        with self._lock_for(f"sh:{tc}:{season}"), COLD_LOAD:
            cached = self._shifts_cache.get(ck)
            if cached is not None:
                return cached
            parsed = self._fetch_team_shifts(tc, season)
            self._shifts_cache.set(ck, parsed)
            return parsed

    def _fetch_team_shifts(self, tc: str, season: str) -> list[dict[str, Any]]:
        q = urllib.parse.urlencode(
            {
                "select": "shift_index,game_id,state,team,player_id,goalie_id,period,duration,strength_state",
                "team": f"eq.{tc}",
                "season": f"eq.{season}",
                "order": "game_id.asc,shift_index.asc",
            }
        )
        parsed: list[dict[str, Any]] = []
        for page in self._sb_iter_pages(f"pwhl_shifts?{q}"):
            for r in page:
                pids = tuple(p for p in str(r.get("player_id") or "").split() if p)
                gid_goalie = str(r.get("goalie_id")) if r.get("goalie_id") not in (None, "") else ""
                all_pids = frozenset(pids + ((gid_goalie,) if gid_goalie else ()))
                parsed.append(
                    {
                        "game_id": int(r["game_id"]),
                        "shift_index": int(r["shift_index"]),
                        "state": str(r.get("state") or "").strip().lower(),
                        "team": tc,
                        "skater_pids": pids,
                        "goalie_id": gid_goalie,
                        "all_pids": all_pids,
                        "period": int(r.get("period") or 0),
                        "duration": max(0.0, float(r.get("duration") or 0.0)),
                        "strength_state": str(r.get("strength_state") or "").strip(),
                    }
                )
        return parsed

    def iter_season_team_shifts(self, season: str):
        """Yield ``(team_code, shifts)`` one team at a time.

        League-wide views used to materialise every team's parsed shift rows at
        once (~85k dicts, hundreds of MB). Iterating keeps only one team alive.
        """
        for team in self.teams:
            yield team["code"], self.get_team_shifts(team["code"], season, cache=False)

    @staticmethod
    def shift_key(game_id: int, shift_index: int) -> int:
        """Pack a (game_id, shift_index) pair into one int for compact sets."""
        return int(game_id) * 1_000_000 + int(shift_index)

    def get_league_shift_index(
        self, season: str, state: str = "all", strength: str = "all"
    ) -> tuple[set[int], float]:
        """League-wide shift keys and total shift duration for a season slice.

        Only the five columns needed for the baseline are fetched, so the result
        is a few MB instead of the full 85k-row shift payload.
        """
        ck = ("league", season, (state or "all").strip().lower(), (strength or "all").strip())
        cached = self._league_cache.get(ck)
        if cached is not None:
            return cached
        with self._lock_for(f"lg:{ck}"), COLD_LOAD:
            cached = self._league_cache.get(ck)
            if cached is not None:
                return cached
            q = urllib.parse.urlencode(
                {
                    "select": "game_id,shift_index,state,duration,strength_state",
                    "season": f"eq.{season}",
                }
            )
            keys: set[int] = set()
            dur = 0.0
            for page in self._sb_iter_pages(f"pwhl_shifts?{q}"):
                for r in page:
                    if not _match_season_state(str(r.get("state") or "").strip().lower(), state):
                        continue
                    if not _match_strength(str(r.get("strength_state") or "").strip(), strength):
                        continue
                    keys.add(int(r["game_id"]) * 1_000_000 + int(r["shift_index"]))
                    dur += max(0.0, float(r.get("duration") or 0.0))
            val = (keys, dur)
            self._league_cache.set(ck, val)
            return val

    def get_season_pbp(self, season: str) -> list[dict[str, Any]]:
        cached = self._pbp_cache.get(season)
        if cached is not None:
            return cached
        with self._lock_for(f"pbp:{season}"), COLD_LOAD:
            cached = self._pbp_cache.get(season)
            if cached is not None:
                return cached
            q = urllib.parse.urlencode(
                {
                    "select": (
                        "id,game_id,game_date,period,timestamp,event,team,team_home,team_away,"
                        "strength,p1_no,p1_name,p2_name,p3_name,goalie_name,x,y,xg,box_id,"
                        "state,video_time,video_url,shift_index"
                    ),
                    "season": f"eq.{season}",
                    "event": "in.(Shot,Goal,Block)",
                    "shift_index": "not.is.null",
                    "order": "game_id.asc,id.asc",
                }
            )
            raw = itertools.chain.from_iterable(
                self._sb_iter_pages(f"pwhl_pbp?{q}")
            )
            parsed: list[dict[str, Any]] = []
            for r in raw:
                per = str(r.get("period") or "").strip().upper()
                if per == "SO":
                    continue
                ev = str(r.get("event") or "").strip()
                et_code = self.resolve_team_code(r.get("team") or "")
                hc = self.resolve_team_code(r.get("team_home") or "")
                ac = self.resolve_team_code(r.get("team_away") or "")
                opp_code = ac if et_code == hc else (hc if et_code == ac else "")
                is_goal = ev == "Goal"
                is_shot = ev in ("Shot", "Goal")
                is_fenwick = ev in ("Shot", "Goal")
                xg_val = float(r["xg"]) if r.get("xg") not in (None, "") else 0.0
                parsed.append(
                    {
                        "game_id": int(r["game_id"]),
                        "game_date": str(r.get("game_date") or ""),
                        "shift_index": int(r["shift_index"]),
                        "period": per,
                        "timestamp": str(r.get("timestamp") or ""),
                        "event": ev,
                        "state": str(r.get("state") or "").strip().lower(),
                        "event_team": et_code,
                        "opponent": opp_code,
                        "strength": str(r.get("strength") or "").strip(),
                        "is_goal": is_goal,
                        "is_shot": is_shot,
                        "is_fenwick": is_fenwick,
                        "xg": xg_val,
                        "box_id": str(r.get("box_id") or "").strip(),
                        "x": float(r["x"]) if r.get("x") not in (None, "") else None,
                        "y": float(r["y"]) if r.get("y") not in (None, "") else None,
                        "p1_name": str(r.get("p1_name") or "").strip(),
                        "p1_norm": _norm_name(r.get("p1_name") or ""),
                        "p2_norm": _norm_name(r.get("p2_name") or ""),
                        "p3_norm": _norm_name(r.get("p3_name") or ""),
                        "goalie_norm": _norm_name(r.get("goalie_name") or ""),
                        "video_time": float(r["video_time"]) if r.get("video_time") not in (None, "") else None,
                        "video_url": str(r.get("video_url") or "").strip(),
                    }
                )
            self._pbp_cache.set(season, parsed)
            return parsed

    def fetch_image_cached(self, cache_key: str, url: str) -> tuple[bytes, str] | None:
        hit = self._img_cache.get(cache_key)
        if hit is not None:
            return hit
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = resp.read()
                ctype = resp.headers.get("Content-Type", "image/jpeg")
            val = (data, ctype)
            self._img_cache.set(cache_key, val)
            return val
        except Exception:
            return None


lt_store = PWHLLineToolStore()


def _match_season_state(row_state: str, ss_param: str) -> bool:
    ss = (ss_param or "all").strip().lower()
    if not ss or ss == "all":
        return True
    if ss in ("regular", "regular season"):
        return "regular" in row_state
    if ss == "playoffs":
        return "playoff" in row_state
    return True


def _match_strength(row_strength: str, strength_param: str) -> bool:
    st = (strength_param or "5v5").strip()
    if not st or st.lower() == "all":
        return True
    if st in STRENGTH_BUCKETS:
        return row_strength in STRENGTH_BUCKETS[st]
    if st == "Other":
        return row_strength not in ALL_SPECIAL_STRENGTHS
    return row_strength == st


def _filter_shifts(rows: list[dict[str, Any]], ss: str, strength: str) -> list[dict[str, Any]]:
    return [
        s
        for s in rows
        if _match_season_state(s["state"], ss) and _match_strength(s["strength_state"], strength)
    ]


def _blank_onice() -> dict[str, Any]:
    return {"cf": 0, "ca": 0, "ff": 0, "fa": 0, "sf": 0, "sa": 0, "gf": 0, "ga": 0, "xgf": 0.0, "xga": 0.0}


def _finalize_stats(gp: int, toi_sec: float, oi: dict[str, Any]) -> dict[str, Any]:
    toi_min = toi_sec / 60.0
    cf, ca = oi["cf"], oi["ca"]
    ff, fa = oi["ff"], oi["fa"]
    sf, sa = oi["sf"], oi["sa"]
    gf, ga = oi["gf"], oi["ga"]
    xgf, xga = _r2(oi["xgf"]), _r2(oi["xga"])
    sh_pct = _r1(100.0 * gf / max(sf, 1)) if sf > 0 else 0.0
    sv_pct = _r1(100.0 * (1.0 - ga / max(sa, 1))) if sa > 0 else 100.0 if sa == 0 and ga == 0 else 0.0
    if sf == 0 and sa == 0:
        sv_pct = 0.0
    pdo = _r1(sh_pct + sv_pct) if (sf > 0 or sa > 0) else 0.0
    return {
        "gp": gp,
        "toi": _r1(toi_min),
        "cf": cf,
        "ca": ca,
        "cfPct": _r1(100.0 * cf / max(cf + ca, 1)) if (cf + ca) > 0 else 0.0,
        "ff": ff,
        "fa": fa,
        "ffPct": _r1(100.0 * ff / max(ff + fa, 1)) if (ff + fa) > 0 else 0.0,
        "sf": sf,
        "sa": sa,
        "sfPct": _r1(100.0 * sf / max(sf + sa, 1)) if (sf + sa) > 0 else 0.0,
        "gf": gf,
        "ga": ga,
        "gfPct": _r1(100.0 * gf / max(gf + ga, 1)) if (gf + ga) > 0 else 0.0,
        "xgf": xgf,
        "xga": xga,
        "xgfPct": _r1(100.0 * xgf / max(xgf + xga, 0.001)) if (xgf + xga) > 0 else 0.0,
        "shPct": sh_pct,
        "svPct": sv_pct,
        "pdo": pdo,
    }


def _zone_detail_add(bucket: dict[str, dict[str, Any]], zone_id: str, ev: dict[str, Any]) -> None:
    d = bucket.get(zone_id)
    if d is None:
        d = {"count": 0, "fenwick": 0, "shots": 0, "goals": 0, "xg": 0.0}
        bucket[zone_id] = d
    d["count"] += 1
    if ev["is_fenwick"]:
        d["fenwick"] += 1
    if ev["is_shot"]:
        d["shots"] += 1
    if ev["is_goal"]:
        d["goals"] += 1
    d["xg"] += ev["xg"]


def _round_zone_detail(bucket: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {
        k: {
            "count": v["count"],
            "fenwick": v["fenwick"],
            "shots": v["shots"],
            "goals": v["goals"],
            "xg": _r2(v["xg"]),
        }
        for k, v in bucket.items()
    }


def _empty_data_response() -> dict[str, Any]:
    return {
        **_finalize_stats(0, 0.0, _blank_onice()),
        "ozZones": {},
        "dzZones": {},
        "ozDetail": {},
        "dzDetail": {},
        "teamToi": 0.0,
        "teamOzDetail": {},
        "teamDzDetail": {},
        "leagueToi": 0.0,
        "leagueZoneDetail": {},
        "videoClips": [],
    }


def _parse_pid_list(raw: str, max_len: int = 5) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for part in (raw or "").split(","):
        p = part.strip()
        if p.isdigit() and p not in seen:
            seen.add(p)
            out.append(p)
            if len(out) >= max_len:
                break
    return out


def _pos_rank(pos: str) -> int:
    p = (pos or "").upper()
    if p in FWD_POSITIONS:
        return 0
    if p in DEF_POSITIONS:
        return 1
    if p == "G":
        return 2
    return 3


# ==============================================================================
# Page + Proxy Routes
# ==============================================================================

@line_tool_bp.route("/line-tool")
def line_tool_page():
    return render_template("line_tool.html", teams=lt_store.teams)


@line_tool_bp.route("/api/pwhl/headshot/<int:player_id>.jpg")
def pwhl_headshot_proxy(player_id: int):
    url = f"https://assets.leaguestat.com/pwhl/240x240/{player_id}.jpg"
    res = lt_store.fetch_image_cached(f"hs:{player_id}", url)
    if res is not None:
        data, ctype = res
        return Response(
            data,
            mimetype=ctype,
            headers={"Cache-Control": "public, max-age=86400"},
        )
    return Response(
        DEFAULT_AVATAR_SVG,
        mimetype="image/svg+xml",
        headers={"Cache-Control": "public, max-age=3600"},
    )


@line_tool_bp.route("/api/pwhl/team-logo/<team_code>.png")
def pwhl_team_logo_proxy(team_code: str):
    t = lt_store.team_by_code.get(team_code.upper().strip())
    if t and t.get("logo"):
        res = lt_store.fetch_image_cached(f"logo:{t['code']}", t["logo"])
        if res is not None:
            data, ctype = res
            return Response(
                data,
                mimetype=ctype,
                headers={"Cache-Control": "public, max-age=86400"},
            )
    return Response(
        DEFAULT_AVATAR_SVG,
        mimetype="image/svg+xml",
        headers={"Cache-Control": "public, max-age=3600"},
    )


# ==============================================================================
# Line Tool API Endpoints
# ==============================================================================

@line_tool_bp.route("/api/line-tool/meta")
def api_line_tool_meta():
    return jsonify(
        {
            "teams": lt_store.teams,
            "seasons": lt_store.get_seasons(),
        }
    )


@line_tool_bp.route("/api/line-tool/players")
def api_line_tool_players():
    team = lt_store.resolve_team_code(request.args.get("team", ""))
    default_season = lt_store.get_seasons()[0]
    season = request.args.get("season", default_season).strip() or default_season
    if not team:
        return jsonify({"players": []})

    shifts = lt_store.get_team_shifts(team, season)
    pmap = lt_store.get_players_map()
    toi_by_pid: dict[str, float] = defaultdict(float)
    for s in shifts:
        dur = s["duration"]
        for pid in s["all_pids"]:
            toi_by_pid[pid] += dur

    players: list[dict[str, Any]] = []
    for pid, toi_s in toi_by_pid.items():
        info = pmap.get(pid) or {}
        players.append(
            {
                "id": pid,
                "name": info.get("name") or f"#{pid}",
                "jersey": info.get("jersey") or "",
                "position": info.get("position") or "",
                "toi": _r1(toi_s / 60.0),
            }
        )
    players.sort(key=lambda p: (_pos_rank(p["position"]), p["name"]))
    return jsonify({"players": players})


@line_tool_bp.route("/api/line-tool/data")
def api_line_tool_data():
    team = lt_store.resolve_team_code(request.args.get("team", ""))
    default_season = lt_store.get_seasons()[0]
    season = request.args.get("season", default_season).strip() or default_season
    if not team:
        return jsonify({"error": "team required"}), 400

    pids = _parse_pid_list(request.args.get("players", ""), max_len=5)
    ss = request.args.get("seasonState", "regular").strip().lower()
    strength = request.args.get("strengthState", "5v5").strip()
    vs_team = lt_store.resolve_team_code(request.args.get("vs_team", ""))
    vs_pids = _parse_pid_list(request.args.get("vs_players", ""), max_len=3)

    shift_rows = _filter_shifts(lt_store.get_team_shifts(team, season), ss, strength)
    if not shift_rows:
        return jsonify(_empty_data_response())

    if pids:
        pid_set = frozenset(pids)
        common_shifts = [s for s in shift_rows if pid_set.issubset(s["all_pids"])]
    else:
        common_shifts = list(shift_rows)

    if not common_shifts:
        return jsonify(_empty_data_response())

    all_pbp = lt_store.get_season_pbp(season)

    # Optional Versus filter
    if vs_team:
        opp_shifts = [
            s
            for s in lt_store.get_team_shifts(vs_team, season)
            if _match_season_state(s["state"], ss)
        ]
        if vs_pids:
            vs_set = frozenset(vs_pids)
            opp_valid_keys = {
                (s["game_id"], s["shift_index"])
                for s in opp_shifts
                if vs_set.issubset(s["all_pids"])
            }
            common_shifts = [
                s for s in common_shifts if (s["game_id"], s["shift_index"]) in opp_valid_keys
            ]
        else:
            opp_gids = {s["game_id"] for s in opp_shifts}
            common_shifts = [s for s in common_shifts if s["game_id"] in opp_gids]
        if not common_shifts:
            return jsonify(_empty_data_response())

    game_ids = {s["game_id"] for s in common_shifts}
    shift_keys = {(s["game_id"], s["shift_index"]) for s in common_shifts}
    total_dur = sum(s["duration"] for s in common_shifts)

    # Team baseline across the same games
    team_shift_keys = {(s["game_id"], s["shift_index"]) for s in shift_rows if s["game_id"] in game_ids}
    team_dur = sum(s["duration"] for s in shift_rows if s["game_id"] in game_ids)

    # League baseline across all teams for this season/state/strength.
    # Compact packed-key index instead of every team's full shift rows.
    league_shift_keys, league_dur = lt_store.get_league_shift_index(season, ss, strength)

    oi = _blank_onice()
    oz_counts: dict[str, int] = defaultdict(int)
    dz_counts: dict[str, int] = defaultdict(int)
    oz_detail: dict[str, dict[str, Any]] = {}
    dz_detail: dict[str, dict[str, Any]] = {}
    team_oz_detail: dict[str, dict[str, Any]] = {}
    team_dz_detail: dict[str, dict[str, Any]] = {}
    league_zone_detail: dict[str, dict[str, Any]] = {}
    video_clips: list[dict[str, Any]] = []

    for ev in all_pbp:
        if not _match_season_state(ev["state"], ss):
            continue
        key = (ev["game_id"], ev["shift_index"])
        bid = ev["box_id"]
        et = ev["event_team"]
        opp = ev["opponent"]

        if lt_store.shift_key(key[0], key[1]) in league_shift_keys and bid.startswith("O"):
            _zone_detail_add(league_zone_detail, bid, ev)

        if key in team_shift_keys and bid.startswith("O"):
            if et == team:
                _zone_detail_add(team_oz_detail, bid, ev)
            elif opp == team:
                _zone_detail_add(team_dz_detail, "D" + bid[1:], ev)

        if key not in shift_keys:
            continue

        if et == team:
            oi["cf"] += 1
            if ev["is_fenwick"]:
                oi["ff"] += 1
            if ev["is_shot"]:
                oi["sf"] += 1
            if ev["is_goal"]:
                oi["gf"] += 1
            oi["xgf"] += ev["xg"]
            if bid.startswith("O"):
                oz_counts[bid] += 1
                _zone_detail_add(oz_detail, bid, ev)
            direction = "for"
        elif opp == team:
            oi["ca"] += 1
            if ev["is_fenwick"]:
                oi["fa"] += 1
            if ev["is_shot"]:
                oi["sa"] += 1
            if ev["is_goal"]:
                oi["ga"] += 1
            oi["xga"] += ev["xg"]
            if bid.startswith("O"):
                dz_bid = "D" + bid[1:]
                dz_counts[dz_bid] += 1
                _zone_detail_add(dz_detail, dz_bid, ev)
            direction = "against"
        else:
            continue

        yt_id = _extract_yt_id(ev["video_url"])
        if yt_id and ev["video_time"] is not None:
            video_clips.append(
                {
                    "gameId": ev["game_id"],
                    "gameDate": ev["game_date"],
                    "period": ev["period"],
                    "timestamp": ev["timestamp"],
                    "event": ev["event"],
                    "shooter": ev["p1_name"],
                    "team": et,
                    "opponent": opp,
                    "direction": direction,
                    "boxId": (bid if direction == "for" else ("D" + bid[1:] if bid.startswith("O") else "")),
                    "xG": _r4(ev["xg"]),
                    "videoId": yt_id,
                    "videoTime": int(max(0, round(ev["video_time"]))),
                }
            )

    res = _finalize_stats(len(game_ids), total_dur, oi)
    res.update(
        {
            "ozZones": dict(oz_counts),
            "dzZones": dict(dz_counts),
            "ozDetail": _round_zone_detail(oz_detail),
            "dzDetail": _round_zone_detail(dz_detail),
            "teamToi": _r1(team_dur / 60.0),
            "teamOzDetail": _round_zone_detail(team_oz_detail),
            "teamDzDetail": _round_zone_detail(team_dz_detail),
            "leagueToi": _r1(league_dur / 60.0),
            "leagueZoneDetail": _round_zone_detail(league_zone_detail),
            "videoClips": video_clips,
        }
    )
    return jsonify(res)


@line_tool_bp.route("/api/line-tool/wowy")
def api_line_tool_wowy():
    team = lt_store.resolve_team_code(request.args.get("team", ""))
    default_season = lt_store.get_seasons()[0]
    season = request.args.get("season", default_season).strip() or default_season
    pids = _parse_pid_list(request.args.get("players", ""), max_len=5)
    if not team or not pids:
        return jsonify({"combos": [], "players": []})

    ss = request.args.get("seasonState", "regular").strip().lower()
    strength = request.args.get("strengthState", "5v5").strip()
    vs_team = lt_store.resolve_team_code(request.args.get("vs_team", ""))
    vs_pids = _parse_pid_list(request.args.get("vs_players", ""), max_len=3)

    shift_rows = _filter_shifts(lt_store.get_team_shifts(team, season), ss, strength)
    if not shift_rows:
        return jsonify({"combos": [], "players": []})

    if vs_team:
        opp_shifts = [
            s
            for s in lt_store.get_team_shifts(vs_team, season)
            if _match_season_state(s["state"], ss)
        ]
        if vs_pids:
            vs_set = frozenset(vs_pids)
            valid_keys = {
                (s["game_id"], s["shift_index"])
                for s in opp_shifts
                if vs_set.issubset(s["all_pids"])
            }
            shift_rows = [s for s in shift_rows if (s["game_id"], s["shift_index"]) in valid_keys]
        else:
            opp_gids = {s["game_id"] for s in opp_shifts}
            shift_rows = [s for s in shift_rows if s["game_id"] in opp_gids]
        if not shift_rows:
            return jsonify({"combos": [], "players": []})

    mask_dur: dict[tuple[bool, ...], float] = defaultdict(float)
    mask_gids: dict[tuple[bool, ...], set[int]] = defaultdict(set)
    sk_to_mask: dict[tuple[int, int], tuple[bool, ...]] = {}

    for s in shift_rows:
        ap = s["all_pids"]
        mask = tuple(pid in ap for pid in pids)
        key = (s["game_id"], s["shift_index"])
        mask_dur[mask] += s["duration"]
        mask_gids[mask].add(s["game_id"])
        sk_to_mask[key] = mask

    pmap = lt_store.get_players_map()
    pid_norm = {pid: (pmap.get(pid, {}).get("norm_name") or "") for pid in pids}

    mask_onice = {m: _blank_onice() for m in mask_dur}
    mask_indiv: dict[tuple[bool, ...], dict[str, dict[str, Any]]] = {
        m: {
            pid: {"goals": 0, "a1": 0, "a2": 0, "shots": 0, "ixg": 0.0, "fa": 0, "sa": 0, "ga": 0, "xga": 0.0}
            for pid in pids
        }
        for m in mask_dur
    }

    for ev in lt_store.get_season_pbp(season):
        if not _match_season_state(ev["state"], ss):
            continue
        mask = sk_to_mask.get((ev["game_id"], ev["shift_index"]))
        if mask is None:
            continue
        et = ev["event_team"]
        opp = ev["opponent"]
        oi = mask_onice[mask]
        if et == team:
            oi["cf"] += 1
            if ev["is_fenwick"]:
                oi["ff"] += 1
            if ev["is_shot"]:
                oi["sf"] += 1
            if ev["is_goal"]:
                oi["gf"] += 1
            oi["xgf"] += ev["xg"]
            for pid in pids:
                pn = pid_norm[pid]
                if not pn:
                    continue
                iv = mask_indiv[mask][pid]
                if ev["p1_norm"] == pn:
                    if ev["is_shot"]:
                        iv["shots"] += 1
                    iv["ixg"] += ev["xg"]
                    if ev["is_goal"]:
                        iv["goals"] += 1
                if ev["is_goal"] and ev["p2_norm"] == pn:
                    iv["a1"] += 1
                if ev["is_goal"] and ev["p3_norm"] == pn:
                    iv["a2"] += 1
        elif opp == team:
            oi["ca"] += 1
            if ev["is_fenwick"]:
                oi["fa"] += 1
            if ev["is_shot"]:
                oi["sa"] += 1
            if ev["is_goal"]:
                oi["ga"] += 1
            oi["xga"] += ev["xg"]
            for pid in pids:
                pn = pid_norm[pid]
                if pn and ev["goalie_norm"] == pn:
                    iv = mask_indiv[mask][pid]
                    if ev["is_fenwick"]:
                        iv["fa"] += 1
                    if ev["is_shot"]:
                        iv["sa"] += 1
                    if ev["is_goal"]:
                        iv["ga"] += 1
                    iv["xga"] += ev["xg"]

    combos: list[dict[str, Any]] = []
    for mask, dur in mask_dur.items():
        if dur / 60.0 < 0.1:
            continue
        row = _finalize_stats(len(mask_gids[mask]), dur, mask_onice[mask])
        indiv_out: dict[str, Any] = {}
        for pid in pids:
            iv = mask_indiv[mask][pid]
            sh_pct = _r1(100.0 * iv["goals"] / max(iv["shots"], 1)) if iv["shots"] > 0 else 0.0
            sv_pct = _r1(100.0 * (1.0 - iv["ga"] / iv["sa"])) if iv["sa"] > 0 else 0.0
            xsv_pct = _r1(100.0 * (1.0 - iv["xga"] / iv["sa"])) if iv["sa"] > 0 else 0.0
            indiv_out[pid] = {
                "goals": iv["goals"],
                "a1": iv["a1"],
                "a2": iv["a2"],
                "points": iv["goals"] + iv["a1"] + iv["a2"],
                "shots": iv["shots"],
                "ixg": _r2(iv["ixg"]),
                "gax": _r2(iv["goals"] - iv["ixg"]),
                "shPct": sh_pct,
                "fa": iv["fa"],
                "sa": iv["sa"],
                "ga": iv["ga"],
                "xga": _r2(iv["xga"]),
                "gsax": _r2(iv["xga"] - iv["ga"]),
                "svPct": sv_pct,
                "xsvPct": xsv_pct,
                "dsvPct": _r1(sv_pct - xsv_pct) if iv["sa"] > 0 else 0.0,
            }
        row["mask"] = list(mask)
        row["individual"] = indiv_out
        combos.append(row)

    combos.sort(key=lambda c: c["toi"], reverse=True)
    players_out = [
        {
            "id": pid,
            "name": (pmap.get(pid) or {}).get("name") or f"#{pid}",
            "position": (pmap.get(pid) or {}).get("position") or "",
        }
        for pid in pids
    ]
    return jsonify({"combos": combos, "players": players_out})


@line_tool_bp.route("/api/line-tool/versus")
def api_line_tool_versus():
    team = lt_store.resolve_team_code(request.args.get("team", ""))
    vs_team = lt_store.resolve_team_code(request.args.get("vs_team", ""))
    default_season = lt_store.get_seasons()[0]
    season = request.args.get("season", default_season).strip() or default_season
    if not team or not vs_team:
        return jsonify({"rows": [], "vsTeam": vs_team, "vsPlayers": []})

    pids = _parse_pid_list(request.args.get("players", ""), max_len=5)
    vs_pids = _parse_pid_list(request.args.get("vs_players", ""), max_len=3)
    ss = request.args.get("seasonState", "regular").strip().lower()
    strength = request.args.get("strengthState", "5v5").strip()

    shift_rows = _filter_shifts(lt_store.get_team_shifts(team, season), ss, strength)
    if pids:
        pid_set = frozenset(pids)
        base_shifts = [s for s in shift_rows if pid_set.issubset(s["all_pids"])]
    else:
        base_shifts = list(shift_rows)

    if not base_shifts:
        return jsonify({"rows": [], "vsTeam": vs_team, "vsPlayers": []})

    opp_shifts = [
        s for s in lt_store.get_team_shifts(vs_team, season) if _match_season_state(s["state"], ss)
    ]
    opp_gids = {s["game_id"] for s in opp_shifts}
    opp_key_to_pids: dict[tuple[int, int], set[str]] = defaultdict(set)
    if vs_pids:
        for s in opp_shifts:
            opp_key_to_pids[(s["game_id"], s["shift_index"])].update(s["all_pids"])

    # Partition base shifts
    groups_dur: dict[tuple[str, tuple[bool, ...]], float] = {("not_vs", ()): 0.0}
    groups_gids: dict[tuple[str, tuple[bool, ...]], set[int]] = {("not_vs", ()): set()}
    if not vs_pids:
        groups_dur[("vs", ())] = 0.0
        groups_gids[("vs", ())] = set()
    else:
        for m in range(1 << len(vs_pids)):
            mask = tuple(bool((m >> i) & 1) for i in range(len(vs_pids)))
            groups_dur[("vs", mask)] = 0.0
            groups_gids[("vs", mask)] = set()

    sk_to_grp: dict[tuple[int, int], tuple[str, tuple[bool, ...]]] = {}
    for s in base_shifts:
        gid, si = s["game_id"], s["shift_index"]
        key = (gid, si)
        if not vs_pids:
            gkey = ("vs", ()) if gid in opp_gids else ("not_vs", ())
        else:
            op = opp_key_to_pids.get(key)
            if op is None:
                gkey = ("not_vs", ())
            else:
                gkey = ("vs", tuple(vp in op for vp in vs_pids))
        groups_dur[gkey] += s["duration"]
        groups_gids[gkey].add(gid)
        sk_to_grp[key] = gkey

    groups_oi = {gk: _blank_onice() for gk in groups_dur}
    for ev in lt_store.get_season_pbp(season):
        if not _match_season_state(ev["state"], ss):
            continue
        gk = sk_to_grp.get((ev["game_id"], ev["shift_index"]))
        if gk is None:
            continue
        oi = groups_oi[gk]
        if ev["event_team"] == team:
            oi["cf"] += 1
            if ev["is_fenwick"]:
                oi["ff"] += 1
            if ev["is_shot"]:
                oi["sf"] += 1
            if ev["is_goal"]:
                oi["gf"] += 1
            oi["xgf"] += ev["xg"]
        elif ev["opponent"] == team:
            oi["ca"] += 1
            if ev["is_fenwick"]:
                oi["fa"] += 1
            if ev["is_shot"]:
                oi["sa"] += 1
            if ev["is_goal"]:
                oi["ga"] += 1
            oi["xga"] += ev["xg"]

    pmap = lt_store.get_players_map()
    vs_player_info = [
        {
            "id": pid,
            "name": (pmap.get(pid) or {}).get("name") or f"#{pid}",
            "position": (pmap.get(pid) or {}).get("position") or "",
        }
        for pid in vs_pids
    ]

    rows_out: list[dict[str, Any]] = []
    for (ctx, mask), dur in groups_dur.items():
        st = _finalize_stats(len(groups_gids[(ctx, mask)]), dur, groups_oi[(ctx, mask)])
        st["context"] = ctx
        st["mask"] = list(mask)
        rows_out.append(st)

    rows_out.sort(
        key=lambda r: (
            0 if r["context"] == "vs" else 1,
            -sum(1 for b in r["mask"] if b),
            -r["toi"],
        )
    )
    return jsonify({"rows": rows_out, "vsTeam": vs_team, "vsPlayers": vs_player_info})


def _compute_team_combos(
    team_code: str,
    shifts: list[dict[str, Any]],
    pbp_rows: list[dict[str, Any]],
    pmap: dict[str, dict[str, Any]],
    line_type: str,
    ss: str,
) -> list[dict[str, Any]]:
    target_pos = DEF_POSITIONS if line_type == "def" else FWD_POSITIONS
    combo_size = 2 if line_type == "def" else 3

    combo_dur: dict[tuple[str, ...], float] = defaultdict(float)
    combo_gids: dict[tuple[str, ...], set[int]] = defaultdict(set)
    sk_to_combo: dict[tuple[int, int], tuple[str, ...]] = {}

    for s in shifts:
        matched = sorted(
            pid
            for pid in s["skater_pids"]
            if (pmap.get(pid) or {}).get("position", "") in target_pos
        )
        if len(matched) != combo_size:
            continue
        ckey = tuple(matched)
        combo_dur[ckey] += s["duration"]
        combo_gids[ckey].add(s["game_id"])
        sk_to_combo[(s["game_id"], s["shift_index"])] = ckey

    if not combo_dur:
        return []

    combo_oi = {ck: _blank_onice() for ck in combo_dur}
    for ev in pbp_rows:
        if not _match_season_state(ev["state"], ss):
            continue
        ck = sk_to_combo.get((ev["game_id"], ev["shift_index"]))
        if ck is None:
            continue
        oi = combo_oi[ck]
        if ev["event_team"] == team_code:
            oi["cf"] += 1
            if ev["is_fenwick"]:
                oi["ff"] += 1
            if ev["is_shot"]:
                oi["sf"] += 1
            if ev["is_goal"]:
                oi["gf"] += 1
            oi["xgf"] += ev["xg"]
        elif ev["opponent"] == team_code:
            oi["ca"] += 1
            if ev["is_fenwick"]:
                oi["fa"] += 1
            if ev["is_shot"]:
                oi["sa"] += 1
            if ev["is_goal"]:
                oi["ga"] += 1
            oi["xga"] += ev["xg"]

    out: list[dict[str, Any]] = []
    for ck, dur in combo_dur.items():
        if dur / 60.0 < 0.1:
            continue
        row = _finalize_stats(len(combo_gids[ck]), dur, combo_oi[ck])
        row["team"] = team_code
        row["players"] = list(ck)
        out.append(row)
    return out


@line_tool_bp.route("/api/line-tool/lines")
def api_line_tool_lines():
    team = lt_store.resolve_team_code(request.args.get("team", ""))
    default_season = lt_store.get_seasons()[0]
    season = request.args.get("season", default_season).strip() or default_season
    ss = request.args.get("seasonState", "regular").strip().lower()
    strength = request.args.get("strengthState", "5v5").strip()
    line_type = request.args.get("type", "fwd").strip().lower()
    scope = request.args.get("scope", "team").strip().lower()

    pmap = lt_store.get_players_map()
    pbp_rows = lt_store.get_season_pbp(season)

    combos: list[dict[str, Any]] = []
    if scope == "league":
        # One team at a time: parsing all 12 team-seasons at once cost hundreds
        # of MB and OOM'd the 512 MB Render instance.
        for tc, rows in lt_store.iter_season_team_shifts(season):
            f_rows = _filter_shifts(rows, ss, strength)
            if f_rows:
                combos.extend(_compute_team_combos(tc, f_rows, pbp_rows, pmap, line_type, ss))
            del rows, f_rows
    else:
        if not team:
            return jsonify({"combos": [], "players": {}})
        f_rows = _filter_shifts(lt_store.get_team_shifts(team, season), ss, strength)
        if f_rows:
            combos.extend(_compute_team_combos(team, f_rows, pbp_rows, pmap, line_type, ss))

    combos.sort(key=lambda c: c["toi"], reverse=True)
    used_pids = {pid for c in combos for pid in c["players"]}
    players_out = {
        pid: {
            "name": (pmap.get(pid) or {}).get("name") or f"#{pid}",
            "position": (pmap.get(pid) or {}).get("position") or "",
        }
        for pid in used_pids
    }
    return jsonify({"combos": combos, "players": players_out})
