"""Daily official HockeyTech `gameShifts` sync to Supabase (GitHub Actions + local).

Designed to run right after `scripts/export_all_csvs.py` in `.github/workflows/daily_export.yml`:
  - Discovers Final games matching `--game-id` or `--start-date .. --end-date` (and optional `--season`).
  - **Optical-tracking guard:** Checks `pwhl_tracked_games` in Supabase and SKIPS any game that
    already has optical tracking (`video_coverage_ratio > 0`), unless `--force` is passed.
    When optical tracking is later published via `sync_pwhl_tracking_to_supabase.py`, it cleanly
    overwrites these official-only shifts and sets `video_coverage_ratio > 0`.
  - Upserts `pwhl_players`, `pwhl_tracked_games` (`video_coverage_ratio = 0.0`), replaces
    `pwhl_shifts` with cleaned, ghost-pruned atomic stints (`video_start/end = None`), and
    patches `pwhl_pbp` with `shift_index`, `home_goalie`, `away_goalie`, and non-Goal on-ice
    players (NEVER overwriting official Goal on-ice players).

Usage:
  python scripts/sync_daily_official_shifts.py --start-date 2026-12-05 --end-date 2026-12-09 --dry-run
  python scripts/sync_daily_official_shifts.py --start-date 2026-12-05 --end-date 2026-12-09 --sync
  python scripts/sync_daily_official_shifts.py --game-id 371 --sync
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from typing import Any

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

HOCKEYTECH_KEY = "446521baf8c38984"
BASE_FEED = "https://lscluster.hockeytech.com/feed/index.php"

# Active & historical HockeyTech season IDs -> (season_label, state)
SEASON_SPECS: list[tuple[int, str, str]] = [
    (11, "2026/2027", "Regular Season"),
    (12, "2026/2027", "Playoffs"),
    (8, "2025/2026", "Regular Season"),
    (9, "2025/2026", "Playoffs"),
    (5, "2024/2025", "Regular Season"),
    (6, "2024/2025", "Playoffs"),
    (1, "2023/2024", "Regular Season"),
    (3, "2023/2024", "Playoffs"),
]


def _load_supabase_creds() -> tuple[str, str]:
    url = (os.environ.get("SUPABASE_URL") or "").strip().rstrip("/")
    key = (os.environ.get("SUPABASE_SERVICE_KEY") or os.environ.get("SUPABASE_KEY") or "").strip()
    if url and key:
        return url, key
    # Local .env fallback
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    for ep in (os.path.join(repo_root, ".env"), r"C:\Apps\NHL\.env"):
        if not os.path.exists(ep):
            continue
        for ln in open(ep, encoding="utf-8", errors="ignore"):
            ln = ln.strip()
            if ln and not ln.startswith("#") and "=" in ln:
                k, v = ln.split("=", 1)
                k, v = k.strip(), v.strip().strip('"').strip("'")
                if k == "SUPABASE_URL" and not url:
                    url = v.rstrip("/")
                elif k in ("SUPABASE_SERVICE_KEY", "SUPABASE_KEY") and not key:
                    key = v
    if not url or not key:
        raise RuntimeError("SUPABASE_URL and SUPABASE_KEY/SUPABASE_SERVICE_KEY must be set.")
    return url, key


def _fetch_json(url: str, tries: int = 3) -> Any:
    for att in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            raw = urllib.request.urlopen(req, timeout=20).read().decode("utf-8", errors="replace").strip()
            if raw.startswith("(") and raw.endswith(")"):
                raw = raw[1:-1]
            return json.loads(raw)
        except Exception:
            if att == tries - 1:
                raise
            time.sleep(1.5 * (att + 1))


def _sb_request(
    sb_url: str,
    sb_key: str,
    method: str,
    path: str,
    body: Any = None,
    extra_headers: dict[str, str] | None = None,
    tries: int = 4,
) -> Any:
    url = f"{sb_url}/rest/v1/{path}"
    hdrs = {
        "apikey": sb_key,
        "Authorization": f"Bearer {sb_key}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    if extra_headers:
        hdrs.update(extra_headers)
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    for att in range(tries):
        req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=45) as resp:
                raw = resp.read().decode("utf-8", errors="replace").strip()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace") if e.fp else ""
            if e.code in (429, 500, 502, 503, 504) and att < tries - 1:
                time.sleep(2.0 * (att + 1))
                continue
            raise RuntimeError(f"HTTP {e.code} {method} {path}: {err_body[:400]}") from e
        except Exception:
            if att < tries - 1:
                time.sleep(2.0 * (att + 1))
                continue
            raise


def _bulk_upsert(sb_url: str, sb_key: str, table: str, rows: list[dict[str, Any]], on_conflict: str, batch_size: int = 500) -> int:
    if not rows:
        return 0
    total = 0
    path = f"{table}?on_conflict={urllib.parse.quote(on_conflict)}"
    hdrs = {"Prefer": "resolution=merge-duplicates,return=minimal"}
    for i in range(0, len(rows), batch_size):
        chunk = rows[i : i + batch_size]
        _sb_request(sb_url, sb_key, "POST", path, body=chunk, extra_headers=hdrs)
        total += len(chunk)
    return total


def _mmss_to_s(t: Any) -> int | None:
    if not t or ":" not in str(t):
        return None
    try:
        m, s = str(t).strip().split(":", 1)
        return int(m) * 60 + int(s)
    except Exception:
        return None


def _period_str_to_num(p: Any) -> int:
    s = str(p or "1").strip().upper()
    if s in ("4", "OT", "OT1", "1OT"):
        return 4
    if s in ("5", "OT2", "2OT"):
        return 5
    if s in ("6", "OT3", "3OT"):
        return 6
    if s in ("7", "OT4", "4OT"):
        return 7
    if s in ("8", "OT5", "5OT"):
        return 8
    return int(s) if s.isdigit() else 1


def _flip_strength(st: str) -> str:
    if "v" in st:
        parts = st.split("v", 1)
        if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
            return f"{parts[1]}v{parts[0]}"
    return st


def _build_shift_index(
    raw_gs: dict[str, Any],
    hc: str,
    ac: str,
    plen_fn,
    goalie_nums: dict[str, set[int]],
) -> dict[tuple[str, int, int], list[tuple[int, float]]]:
    sec_map: dict[tuple[str, int, int], list[tuple[int, float]]] = defaultdict(list)
    for side_k, tm in (("home", hc), ("visitor", ac)):
        gset = goalie_nums.get(tm, set())
        for pl in raw_gs.get(side_k) or []:
            jn_s = str(pl.get("jersey_number") or "").strip()
            if not jn_s.isdigit():
                continue
            jn = int(jn_s)
            if jn in gset:
                continue
            for sh in pl.get("shifts") or []:
                try:
                    p_num = int(sh.get("period") or 1)
                except Exception:
                    continue
                t0 = _mmss_to_s(sh.get("start_time"))
                t1 = _mmss_to_s(sh.get("end_time"))
                if t0 is None or t1 is None:
                    continue
                plen = int(plen_fn(p_num))
                if t0 >= t1:
                    e0, e1 = max(0, plen - t0), min(plen, plen - t1)
                else:
                    e0, e1 = max(0, t0), min(plen, t1)
                if e1 <= e0:
                    continue
                if (e1 - e0) > 210:
                    e1 = e0 + 150
                for sec in range(e0, e1):
                    sec_map[(tm, p_num, sec)].append((jn, float(sec - e0)))
    return sec_map


def _process_game(spec: tuple[int, str, str, str]) -> dict[str, Any] | None:
    gid, season, state, game_date = spec
    raw_gs = _fetch_json(f"{BASE_FEED}?feed=statviewfeed&view=gameShifts&game_id={gid}&key={HOCKEYTECH_KEY}&client_code=pwhl&lang=en")
    if not isinstance(raw_gs, dict) or ("home" not in raw_gs and "visitor" not in raw_gs):
        return None
    summ = _fetch_json(f"{BASE_FEED}?feed=statviewfeed&view=gameSummary&game_id={gid}&key={HOCKEYTECH_KEY}&client_code=pwhl&lang=en")
    pbp = _fetch_json(f"{BASE_FEED}?feed=statviewfeed&view=gameCenterPlayByPlay&game_id={gid}&key={HOCKEYTECH_KEY}&client_code=pwhl&lang=en")

    h_info = summ["homeTeam"]["info"]
    a_info = summ["visitingTeam"]["info"]
    hc = str(h_info["abbreviation"]).strip().upper()
    ac = str(a_info["abbreviation"]).strip().upper()
    h_tid = int(h_info["id"])
    a_tid = int(a_info["id"])
    h_name = str(h_info.get("name") or hc)
    a_name = str(a_info.get("name") or ac)

    players: list[dict[str, Any]] = []
    pid_of: dict[tuple[str, int], int] = {}
    name_of: dict[tuple[str, int], str] = {}
    goalie_nums: dict[str, set[int]] = {hc: set(), ac: set()}
    for side_s, tm, tid in (("homeTeam", hc, h_tid), ("visitingTeam", ac, a_tid)):
        for p in summ[side_s].get("skaters", []) + summ[side_s].get("goalies", []):
            inf = p["info"]
            pid = int(inf["id"])
            fn = (inf.get("firstName") or "").strip()
            ln = (inf.get("lastName") or "").strip()
            nm = f"{fn} {ln}".strip()
            jn_s = str(inf.get("jerseyNumber") or "").strip()
            jn = int(jn_s) if jn_s.isdigit() else None
            pos = (inf.get("position") or "").strip()
            players.append({
                "player_id": pid, "first_name": fn, "last_name": ln, "name": nm,
                "jersey_number": jn, "position": pos, "team_id": tid,
            })
            if jn is not None:
                pid_of[(tm, jn)] = pid
                name_of[(tm, jn)] = nm
                if pos.upper() == "G":
                    goalie_nums[tm].add(jn)

    is_po = (state == "Playoffs")
    plen_fn = lambda pn: 1200 if (pn <= 3 or is_po or pn >= 5) else 300

    max_sec_by_p: dict[int, int] = {1: 1200, 2: 1200, 3: 1200}
    penalties: list[dict[str, Any]] = []
    goals_by_p: dict[int, list[tuple[int, str]]] = defaultdict(list)
    gc_by_pt: dict[tuple[int, str], list[tuple[int, int | None, int | None]]] = defaultdict(list)
    actor_pins: dict[tuple[str, int, int], set[int]] = defaultdict(set)

    for ev in pbp or []:
        etype = str(ev.get("event") or "").lower()
        det = ev.get("details") or {}
        per_d = det.get("period") or {}
        p_id = _period_str_to_num(per_d.get("id") or per_d.get("shortName") or 1)
        if p_id >= 9:
            continue
        ts_s = _mmss_to_s(det.get("time"))
        if ts_s is None:
            continue
        if p_id >= 4:
            max_sec_by_p[p_id] = max(max_sec_by_p.get(p_id, 0), ts_s)

        if etype == "goal":
            tid_e = int((det.get("team") or {}).get("id") or 0)
            tm_e = hc if tid_e == h_tid else (ac if tid_e == a_tid else "")
            if tm_e:
                goals_by_p[p_id].append((ts_s, tm_e))
                for pl in [det.get("scoredBy") or {}] + (det.get("assists") or []):
                    if str(pl.get("jerseyNumber") or "").isdigit():
                        jn = int(pl["jerseyNumber"])
                        for dt in range(-2, 1):
                            actor_pins[(tm_e, p_id, max(0, ts_s + dt))].add(jn)
        elif etype == "shot":
            tid_e = int(det.get("shooterTeamId") or (det.get("team") or {}).get("id") or 0)
            tm_e = hc if tid_e == h_tid else (ac if tid_e == a_tid else "")
            pl = det.get("shooter") or {}
            if tm_e and str(pl.get("jerseyNumber") or "").isdigit():
                jn = int(pl["jerseyNumber"])
                for dt in range(-2, 1):
                    actor_pins[(tm_e, p_id, max(0, ts_s + dt))].add(jn)
        elif etype == "penalty":
            tid_e = int((det.get("againstTeam") or {}).get("id") or 0)
            tm_e = hc if tid_e == h_tid else (ac if tid_e == a_tid else "")
            mins = int(float(det.get("minutes") or 2))
            is_ps = bool(det.get("isPenaltyShot"))
            if tm_e and mins != 10 and not is_ps:
                pl = det.get("takenBy") or {}
                pno = int(pl["jerseyNumber"]) if str(pl.get("jerseyNumber") or "").isdigit() else None
                dur = 120 if mins <= 2 else (240 if mins == 4 else 300)
                penalties.append({"period": p_id, "start": ts_s, "end": ts_s + dur, "team": tm_e, "player": pno, "mins": mins})
        elif etype == "goalie_change":
            gi = det.get("goalieComingIn") or {}
            go = det.get("goalieGoingOut") or {}
            gi_n = int(gi["jerseyNumber"]) if str(gi.get("jerseyNumber") or "").isdigit() else None
            go_n = int(go["jerseyNumber"]) if str(go.get("jerseyNumber") or "").isdigit() else None
            tid_e = int(det.get("team_id") or 0)
            tm_e = hc if tid_e == h_tid else (ac if tid_e == a_tid else "")
            if not tm_e:
                for g_cand in (gi_n, go_n):
                    if g_cand is not None:
                        if g_cand in goalie_nums[hc] and g_cand not in goalie_nums[ac]:
                            tm_e = hc; break
                        if g_cand in goalie_nums[ac] and g_cand not in goalie_nums[hc]:
                            tm_e = ac; break
            if tm_e:
                gc_by_pt[(p_id, tm_e)].append((ts_s, gi_n, go_n))

    for pen in penalties:
        if pen["mins"] <= 2:
            for g_s, g_tm in sorted(goals_by_p.get(pen["period"], [])):
                if pen["start"] < g_s < pen["end"] and g_tm != pen["team"]:
                    pen["end"] = g_s
                    break

    start_g: dict[str, int | None] = {hc: None, ac: None}
    for tm in (hc, ac):
        g0 = [gi for ts, gi, _ in gc_by_pt.get((1, tm), []) if ts == 0 and gi is not None]
        if g0:
            start_g[tm] = g0[0]
        elif goalie_nums[tm]:
            start_g[tm] = sorted(goalie_nums[tm])[0]

    en_wins: list[tuple[int, int, int, str]] = []
    for (p_id, tm), evs in gc_by_pt.items():
        evs.sort(key=lambda x: x[0])
        p_end = max_sec_by_p.get(p_id, plen_fn(p_id))
        sub_idxs = set()
        for i, (ts, gi, go) in enumerate(evs):
            if gi is None and go is not None:
                for j, (ts2, gi2, _) in enumerate(evs):
                    if j != i and gi2 is not None and gi2 != go and abs(ts2 - ts) <= 2:
                        sub_idxs.add(i); break
        pulled_at = None
        for i, (ts, gi, go) in enumerate(evs):
            if i in sub_idxs:
                continue
            if gi is None and go is not None and ts < p_end - 1:
                if pulled_at is None:
                    pulled_at = ts
            elif pulled_at is not None and gi is not None and ts >= pulled_at:
                en_wins.append((p_id, pulled_at, ts, tm))
                pulled_at = None
        if pulled_at is not None:
            en_wins.append((p_id, pulled_at, p_end, tm))

    sec_map = _build_shift_index(raw_gs, hc, ac, plen_fn, goalie_nums)

    stint_rows: list[dict[str, Any]] = []
    stint_clock_idx: dict[tuple[int, int], tuple[int, str, str, str, str, str | None, str | None, str]] = {}
    shift_idx = 0

    for p_num in sorted(max_sec_by_p):
        p_end = max_sec_by_p[p_num]
        if p_end <= 0:
            continue
        is_3v3 = (p_num >= 4 and not is_po)
        base_sk = 3 if is_3v3 else 5
        prev_plen = plen_fn(p_num - 1) if p_num > 1 else 1200

        raw_stints: list[dict[str, Any]] = []
        for sec in range(0, p_end):
            h_pen, a_pen = [], []
            for pen in penalties:
                if pen["period"] == p_num and pen["start"] <= sec < pen["end"]:
                    (h_pen if pen["team"] == hc else a_pen).append(pen["player"])
                elif pen["period"] == p_num - 1 and pen["end"] > prev_plen and sec < (pen["end"] - prev_plen):
                    (h_pen if pen["team"] == hc else a_pen).append(pen["player"])
            if is_3v3:
                h_sk_n = min(5, base_sk + len(a_pen))
                a_sk_n = min(5, base_sk + len(h_pen))
            else:
                h_sk_n = max(3, base_sk - len(h_pen))
                a_sk_n = max(3, base_sk - len(a_pen))

            h_en = any(ep == p_num and e0 <= sec < e1 and tm == hc for ep, e0, e1, tm in en_wins)
            a_en = any(ep == p_num and e0 <= sec < e1 and tm == ac for ep, e0, e1, tm in en_wins)
            if h_en:
                h_sk_n = min(6, h_sk_n + 1)
            if a_en:
                a_sk_n = min(6, a_sk_n + 1)

            def _pick(tm: str, want_n: int, pen_set: set[int]) -> list[tuple[int, int]]:
                cands = sec_map.get((tm, p_num, sec)) or (sec_map.get((tm, p_num, sec - 1)) if sec > 0 else None) or []
                pins = actor_pins.get((tm, p_num, sec), set())
                best_age: dict[int, float] = {}
                for jn, age in cands:
                    if jn in pen_set:
                        continue
                    if jn not in best_age or age < best_age[jn]:
                        best_age[jn] = age
                ordered = sorted(best_age.items(), key=lambda x: (0 if x[0] in pins else 1, x[1], x[0]))[:want_n]
                out_p = [(pid_of[(tm, jn)], jn) for jn, _ in ordered if (tm, jn) in pid_of]
                return sorted(set(out_p))

            h_u = _pick(hc, h_sk_n, {x for x in h_pen if x is not None})
            a_u = _pick(ac, a_sk_n, {x for x in a_pen if x is not None})
            if not h_u and not a_u:
                continue

            h_g_n = None if h_en else start_g.get(hc)
            a_g_n = None if a_en else start_g.get(ac)
            h_g_pid = pid_of.get((hc, h_g_n)) if h_g_n is not None else None
            a_g_pid = pid_of.get((ac, a_g_n)) if a_g_n is not None else None

            h_pids = " ".join(str(p) for p, _ in h_u)
            a_pids = " ".join(str(p) for p, _ in a_u)
            h_nums = " ".join(str(n) for _, n in sorted(h_u, key=lambda x: x[1]))
            a_nums = " ".join(str(n) for _, n in sorted(a_u, key=lambda x: x[1]))
            h_names = " - ".join(name_of.get((hc, n), "") for _, n in sorted(h_u, key=lambda x: x[1]))
            a_names = " - ".join(name_of.get((ac, n), "") for _, n in sorted(a_u, key=lambda x: x[1]))
            st_home = f"{len(h_u)}v{len(a_u)}" if (h_u and a_u) else f"{h_sk_n}v{a_sk_n}"
            sig = (h_pids, a_pids, h_g_pid, a_g_pid, st_home)

            if raw_stints and raw_stints[-1]["sig"] == sig and raw_stints[-1]["e1"] == sec:
                raw_stints[-1]["e1"] = sec + 1
            else:
                raw_stints.append({
                    "sig": sig, "e0": sec, "e1": sec + 1,
                    "h_pids": h_pids, "a_pids": a_pids, "h_nums": h_nums, "a_nums": a_nums,
                    "h_names": h_names, "a_names": a_names,
                    "h_g": h_g_pid, "a_g": a_g_pid,
                    "h_g_nm": name_of.get((hc, h_g_n), "") if h_g_n is not None else "",
                    "a_g_nm": name_of.get((ac, a_g_n), "") if a_g_n is not None else "",
                    "st_home": st_home, "st_away": _flip_strength(st_home),
                })

        for st in raw_stints:
            dur = float(st["e1"] - st["e0"])
            if dur < 1.0:
                continue
            shift_idx += 1
            for sec_k in range(st["e0"], st["e1"]):
                stint_clock_idx[(p_num, sec_k)] = (
                    shift_idx, st["h_nums"], st["h_names"], st["a_nums"], st["a_names"],
                    st["h_g_nm"] or None, st["a_g_nm"] or None, st["st_home"],
                )
            stint_rows.append({
                "shift_index": shift_idx, "game_id": gid, "season": season, "state": state,
                "team": hc, "player_id": st["h_pids"], "players_numbers": st["h_nums"],
                "goalie_id": st["h_g"], "period": p_num, "duration": dur,
                "strength_state": st["st_home"], "video_start": None, "video_end": None,
            })
            stint_rows.append({
                "shift_index": shift_idx, "game_id": gid, "season": season, "state": state,
                "team": ac, "player_id": st["a_pids"], "players_numbers": st["a_nums"],
                "goalie_id": st["a_g"], "period": p_num, "duration": dur,
                "strength_state": st["st_away"], "video_start": None, "video_end": None,
            })

    if not stint_rows:
        return None

    off_sec = sum(max_sec_by_p.values())
    tg_row = {
        "game_id": gid, "season": season, "state": state, "game_date": game_date or None,
        "home_team": h_name, "away_team": a_name, "home_code": hc, "away_code": ac,
        "periods_tracked": ",".join(str(p) for p in sorted(max_sec_by_p)),
        "pbp_video_url": "", "pbp_events_total": 0, "pbp_events_with_video_time": 0,
        "shifts_count": shift_idx, "official_game_sec": off_sec, "tracked_game_sec": off_sec,
        "video_coverage_ratio": 0.0,
    }
    return {"gid": gid, "players": players, "stint_rows": stint_rows, "stint_clock_idx": stint_clock_idx, "tg_row": tg_row}


def main() -> None:
    ap = argparse.ArgumentParser(description="Daily official PWHL gameShifts sync to Supabase")
    ap.add_argument("--start-date", default="", help="Start date YYYY-MM-DD (inclusive)")
    ap.add_argument("--end-date", default="", help="End date YYYY-MM-DD (inclusive)")
    ap.add_argument("--season", default="", help="Optional season filter, e.g. 2026/2027")
    ap.add_argument("--game-id", type=int, default=None, help="Optional single game_id (overrides date filter)")
    ap.add_argument("--force", action="store_true", help="Overwrite even if video_coverage_ratio > 0")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--sync", action="store_true")
    args = ap.parse_args()

    sb_url, sb_key = _load_supabase_creds()
    t0 = time.time()

    # Discover target Final games from HockeyTech schedules
    specs: list[tuple[int, str, str, str]] = []
    for sid, season, state in SEASON_SPECS:
        if args.season and season != args.season:
            continue
        try:
            sched = _fetch_json(f"{BASE_FEED}?feed=modulekit&view=schedule&season_id={sid}&key={HOCKEYTECH_KEY}&client_code=pwhl&fmt=json")
        except Exception:
            continue
        for g in (sched.get("SiteKit", {}).get("Schedule") or []):
            gid = int(g["game_id"])
            is_final = (str(g.get("final") or "") == "1" or str(g.get("status") or "") == "4")
            if not is_final:
                continue
            gdate = str(g.get("date_played") or "")[:10]
            if args.game_id is not None:
                if gid == args.game_id:
                    specs.append((gid, season, state, gdate))
            else:
                if args.start_date and gdate < args.start_date:
                    continue
                if args.end_date and gdate > args.end_date:
                    continue
                specs.append((gid, season, state, gdate))

    if not specs:
        print("[daily_shifts] No completed games matched the filter. Nothing to do.", flush=True)
        return

    # Optical-tracking guard: NEVER overwrite games with video_coverage_ratio > 0 unless --force!
    cand_gids = [s[0] for s in specs]
    if not args.force:
        g_in = ",".join(str(g) for g in cand_gids)
        existing = _sb_request(
            sb_url, sb_key, "GET",
            f"pwhl_tracked_games?game_id=in.({g_in})&select=game_id,video_coverage_ratio",
        ) or []
        opt_gids = {int(r["game_id"]) for r in existing if float(r.get("video_coverage_ratio") or 0.0) > 0.0}
        if opt_gids:
            print(f"[daily_shifts] Skipping {len(opt_gids)} optically-tracked games (video_coverage_ratio > 0): {sorted(opt_gids)}", flush=True)
            specs = [s for s in specs if s[0] not in opt_gids]

    if not specs:
        print("[daily_shifts] All matched games already have optical tracking. Nothing to overwrite.", flush=True)
        return

    print(f"[daily_shifts] Processing {len(specs)} game(s): {[s[0] for s in specs]}", flush=True)
    players_by_id: dict[int, dict[str, Any]] = {}
    all_stints: list[dict[str, Any]] = []
    all_tg: list[dict[str, Any]] = []
    clock_idx_by_gid: dict[int, dict[tuple[int, int], tuple]] = {}

    with ThreadPoolExecutor(max_workers=min(6, len(specs))) as ex:
        for res in ex.map(_process_game, specs):
            if res is None:
                continue
            for p in res["players"]:
                players_by_id[p["player_id"]] = p
            all_stints.extend(res["stint_rows"])
            all_tg.append(res["tg_row"])
            clock_idx_by_gid[res["gid"]] = res["stint_clock_idx"]

    gids = sorted(clock_idx_by_gid.keys())
    if not gids:
        print("[daily_shifts] No official shift data available yet for matched games.", flush=True)
        return

    # Fetch existing pwhl_pbp rows for target games
    pbp_patches: list[dict[str, Any]] = []
    tot_pbp = 0
    for i in range(0, len(gids), 30):
        g_in = ",".join(str(g) for g in gids[i : i + 30])
        offset = 0
        while True:
            rows = _sb_request(
                sb_url, sb_key, "GET",
                f"pwhl_pbp?game_id=in.({g_in})&select=id,game_id,period,timestamp,event,strength&order=game_id,id",
                extra_headers={"Range": f"{offset}-{offset + 999}"},
            ) or []
            tot_pbp += len(rows)
            for sr in rows:
                cidx = clock_idx_by_gid.get(int(sr["game_id"]))
                if not cidx:
                    continue
                p_n = _period_str_to_num(sr.get("period"))
                ts_s = _mmss_to_s(sr.get("timestamp"))
                if ts_s is None:
                    continue
                rec = cidx.get((p_n, max(0, ts_s - 1))) or cidx.get((p_n, ts_s))
                if not rec:
                    continue
                si, h_nums, h_names, a_nums, a_names, hg, ag, st_h = rec
                patch: dict[str, Any] = {
                    "id": sr["id"],
                    "shift_index": si,
                    "home_goalie": hg,
                    "away_goalie": ag,
                }
                is_goal = (str(sr.get("event") or "").strip().lower() == "goal")
                if not is_goal:
                    if h_nums: patch["home_players"] = h_nums
                    if h_names: patch["home_players_names"] = h_names
                    if a_nums: patch["away_players"] = a_nums
                    if a_names: patch["away_players_names"] = a_names
                if not (sr.get("strength") or "").strip() and st_h:
                    patch["strength"] = st_h
                pbp_patches.append(patch)
            if len(rows) < 1000:
                break
            offset += 1000

    print(
        f"[daily_shifts] Built {len(gids)} games in {time.time()-t0:.1f}s | "
        f"players={len(players_by_id)} | shifts={len(all_stints)} | pbp_patches={len(pbp_patches)}/{tot_pbp}",
        flush=True,
    )

    if args.dry_run or not args.sync:
        print("[daily_shifts] Dry-run only — no writes performed.", flush=True)
        return

    _bulk_upsert(sb_url, sb_key, "pwhl_players", list(players_by_id.values()), on_conflict="player_id", batch_size=500)
    _bulk_upsert(sb_url, sb_key, "pwhl_tracked_games", all_tg, on_conflict="game_id", batch_size=200)
    for i in range(0, len(gids), 30):
        g_in = ",".join(str(g) for g in gids[i : i + 30])
        _sb_request(sb_url, sb_key, "DELETE", f"pwhl_shifts?game_id=in.({g_in})")
    _bulk_upsert(sb_url, sb_key, "pwhl_shifts", all_stints, on_conflict="game_id,team,shift_index", batch_size=1000)

    def _patch_one(p: dict[str, Any]) -> None:
        pid_row = p["id"]
        body = {k: v for k, v in p.items() if k != "id"}
        _sb_request(sb_url, sb_key, "PATCH", f"pwhl_pbp?id=eq.{pid_row}", body=body, extra_headers={"Prefer": "return=minimal"})

    with ThreadPoolExecutor(max_workers=12) as ex:
        list(ex.map(_patch_one, pbp_patches))

    print(f"[daily_shifts] Synced {len(gids)} games ({len(all_stints)} shifts, {len(pbp_patches)} pbp patches) to Supabase!", flush=True)


if __name__ == "__main__":
    main()
