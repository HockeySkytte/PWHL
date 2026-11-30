import os
import csv
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Any, Optional, Tuple
from datetime import datetime

import requests
from requests.adapters import HTTPAdapter

from cache_gate import COLD_LOAD

# Supabase client singleton
_supabase_client = None

# Keep-alive pool for the parallel REST fetches below.
_HTTP = requests.Session()
_HTTP.mount("https://", HTTPAdapter(pool_connections=16, pool_maxsize=16))
_HTTP.mount("http://", HTTPAdapter(pool_connections=16, pool_maxsize=16))

# Only the columns the report/skater endpoints actually use. `select=*` pulled
# several unused columns and made the cold load slower for no benefit.
_PBP_COLUMNS = (
    "game_id,event_id,game_date,timestamp,event,team,venue,team_home,team_away,"
    "period,perspective,strength,p1_no,p1_name,p2_no,p2_name,p3_no,p3_name,g_no,"
    "goalie_name,home_players,home_players_names,away_players,away_players_names,"
    "x,y,xg,score_state,box_id,competition,season,state"
)
_LINEUP_COLUMNS = "game_id,name,toi,team,venue,position"


def _rest_fetch_all(table: str, columns: str, page_size: int = 1000) -> List[Dict[str, Any]]:
    """Fetch every row of a Supabase table, pages in parallel over keep-alive TLS.

    The old code walked 26 pages sequentially; that alone was ~14 s for
    pwhl_pbp. Pages are still capped at 1000 rows (PostgREST limit) but are
    fetched concurrently.
    """
    url = (os.environ.get("SUPABASE_URL") or "").strip().rstrip("/")
    key = (os.environ.get("SUPABASE_KEY") or "").strip()
    if not url or not key:
        raise RuntimeError("SUPABASE_URL and SUPABASE_KEY must be set.")
    base = f"{url}/rest/v1/{table}"
    headers = {"apikey": key, "Authorization": f"Bearer {key}", "Range-Unit": "items"}

    probe = _HTTP.get(
        base,
        params={"select": columns},
        headers={**headers, "Prefer": "count=exact", "Range": "0-0"},
        timeout=30,
    )
    probe.raise_for_status()
    cr = probe.headers.get("Content-Range", "")
    total = 0
    if "/" in cr:
        try:
            total = int(cr.split("/", 1)[1])
        except ValueError:
            total = 0
    if total <= 1:
        data = probe.json()
        return data if isinstance(data, list) else []

    def _fetch_page(offset: int) -> List[Dict[str, Any]]:
        resp = _HTTP.get(
            base,
            params={"select": columns},
            headers={**headers, "Range": f"{offset}-{offset + page_size - 1}"},
            timeout=30,
        )
        resp.raise_for_status()
        page = resp.json()
        return page if isinstance(page, list) else []

    offsets = list(range(0, total, page_size))
    rows: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=min(8, len(offsets))) as pool:
        for page in pool.map(_fetch_page, offsets):
            rows.extend(page)
    return rows


def _get_supabase():
    """Return a Supabase client.  Raises RuntimeError if not configured."""
    global _supabase_client
    if _supabase_client is not None:
        return _supabase_client
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass
    url = os.environ.get("SUPABASE_URL")
    key = os.environ.get("SUPABASE_KEY")
    if not url or not key:
        raise RuntimeError(
            "SUPABASE_URL and SUPABASE_KEY must be set. "
            "See .env.example for details."
        )
    from supabase import create_client
    _supabase_client = create_client(url, key)
    return _supabase_client

class ReportDataStore:
    """In-memory aggregation for Report page metrics.

    Loads PBP data from Supabase (pwhl_pbp / pwhl_lineups) and derives:
      - Per attempt classification (Corsi/Fenwick/Shot/Goal)
      - Team for/against tallies by game
      - Strength filtering (exact string match for now)
    """
    def __init__(self):
        self._load_lock = threading.Lock()
        self.loaded = False
        self.rows: List[Dict[str, Any]] = []   # Raw normalized attempts/events subset
        self.game_team_stats: Dict[Tuple[str,str], Dict[str, float]] = {}  # (game_id, team) -> metrics
        self.game_meta: Dict[str, Dict[str, Any]] = {}  # game_id -> {date, season, state}
        # TOI cache from Supabase lineups: (game_id, player_name) -> seconds
        self.toi_lookup: Dict[Tuple[str,str], int] = {}
        self._lineups_loaded: set[str] = set()
        # Lineup detail cache: (game_id, player_name) -> {team, venue, position}
        self._lineup_detail: Dict[Tuple[str,str], Dict[str,str]] = {}
        self._data_source: str = "supabase"
        self._all_lineups_loaded = False
        self._lineups_lock = threading.Lock()

    def load_all_lineups(self):
        """Load every lineup row once instead of one query per game.

        Player/goalie endpoints looped over the game ids of a player and called
        `_load_lineups_for_game` for each, i.e. hundreds of sequential
        round-trips on a cold request (measured ~1 minute).
        """
        if self._all_lineups_loaded:
            return
        with self._lineups_lock:
            if self._all_lineups_loaded:
                return
            try:
                rows = _rest_fetch_all("pwhl_lineups", _LINEUP_COLUMNS)
            except Exception:
                return
            for row in rows:
                gid = str(row.get("game_id") or "")
                name = (row.get("name") or "").strip()
                if not gid or not name:
                    continue
                self.toi_lookup[(gid, name)] = int(row.get("toi") or 0)
                self._lineup_detail[(gid, name)] = {
                    "team": (row.get("team") or "").strip(),
                    "venue": (row.get("venue") or "").strip(),
                    "position": (row.get("position") or "").strip(),
                }
                self._lineups_loaded.add(gid)
            self._all_lineups_loaded = True

    def _load_lineups_for_game(self, game_id: str):
        """Ensure lineups are available; the bulk load covers every game at once."""
        if not game_id or game_id in self._lineups_loaded:
            return
        self.load_all_lineups()

    def load(self, force: bool = False):
        if self.loaded and not force:
            return
        with self._load_lock:
            if self.loaded and not force:
                return
            # Serialise with the other large caches so two cold builds can't
            # double the transient allocation on the 512 MB instance.
            with COLD_LOAD:
                self._load_unlocked(force=force)

    def _load_unlocked(self, force: bool = False):
        self.rows.clear()
        self.game_team_stats.clear()
        self.game_meta.clear()
        # Store video-capable events separately (populated below)
        self.video_events: List[Dict[str, Any]] = []

        raw_rows = self._fetch_pbp_rows_supabase()
        self._data_source = "supabase"
        self._process_pbp_rows(raw_rows)

        # Aggregate per game/team + orientation normalization
        self._aggregate_and_normalize()
        self.loaded = True

    def _fetch_pbp_rows_supabase(self) -> List[Dict[str, str]]:
        """Fetch all PBP rows from Supabase, returning internal-format dicts."""
        all_rows = _rest_fetch_all("pwhl_pbp", _PBP_COLUMNS)

        # Map Supabase column names to the internal keys used by _process_pbp_rows
        mapped: List[Dict[str, str]] = []
        for r in all_rows:
            mapped.append({
                "game_id": str(r.get("game_id") or ""),
                "id": str(r.get("event_id") or ""),
                "game_date": str(r.get("game_date") or ""),
                "timestamp": str(r.get("timestamp") or ""),
                "event": str(r.get("event") or ""),
                "team": str(r.get("team") or ""),
                "venue": str(r.get("venue") or ""),
                "team_home": str(r.get("team_home") or ""),
                "team_away": str(r.get("team_away") or ""),
                "period": str(r.get("period") or ""),
                "perspective": str(r.get("perspective") or ""),
                "strength": str(r.get("strength") or ""),
                "p1_no": str(r.get("p1_no") or ""),
                "p1_name": str(r.get("p1_name") or ""),
                "p2_no": str(r.get("p2_no") or ""),
                "p2_name": str(r.get("p2_name") or ""),
                "p3_no": str(r.get("p3_no") or ""),
                "p3_name": str(r.get("p3_name") or ""),
                "g_no": str(r.get("g_no") or ""),
                "goalie_name": str(r.get("goalie_name") or ""),
                "home_players": str(r.get("home_players") or ""),
                "home_players_names": str(r.get("home_players_names") or ""),
                "away_players": str(r.get("away_players") or ""),
                "away_players_names": str(r.get("away_players_names") or ""),
                "x": str(r.get("x")) if r.get("x") is not None else "",
                "y": str(r.get("y")) if r.get("y") is not None else "",
                "xG": str(r.get("xg")) if r.get("xg") is not None else "",
                "ScoreState": str(r.get("score_state") or ""),
                "BoxID": str(r.get("box_id") or ""),
                "competition": str(r.get("competition") or ""),
                "season": str(r.get("season") or ""),
                "state": str(r.get("state") or ""),
            })
        return mapped

    def _process_pbp_rows(self, raw_rows: List[Dict[str, str]]):
        """Process raw PBP row dicts into self.rows / self.game_meta / self.video_events."""
        for row in raw_rows:
            # Store basic meta once (augment with home/away if available)
            gid = str(row.get('game_id') or '')
            if gid and gid not in self.game_meta:
                self.game_meta[gid] = {
                    'date': row.get('game_date') or '',
                    'season': row.get('season') or '',
                    'state': row.get('state') or '',
                    'home_team': row.get('team_home') or '',
                    'away_team': row.get('team_away') or ''
                }
            # Only process shot-attempt related events (Shot, Goal, Block, Miss) + Penalties (for filtering)
            ev = (row.get('event') or '').strip()
            # Include penalty for plotting (if coordinates exist later) & filtering, even if no coords
            if ev not in ('Shot','Goal','Block','Miss','Penalty'):
                continue
            strength = row.get('strength') or ''
            team = row.get('team') or ''
            home = row.get('team_home') or ''
            away = row.get('team_away') or ''
            venue = row.get('venue') or ''
            period = row.get('period') or ''
            timestamp = row.get('timestamp') or ''
            shooter = row.get('p1_name') or ''
            assist1 = row.get('p2_name') or ''
            assist2 = row.get('p3_name') or ''
            goalie = row.get('goalie_name') or ''
            score_state = row.get('ScoreState') or ''
            # On-ice player names (home / away) come as hyphen-separated in export (see export_utils)
            def parse_onice(txt: str) -> List[str]:
                """Parse on-ice players string.
                Export uses ' - ' (space-hyphen-space) as delimiter between players.
                Player names can contain hyphens (e.g., 'Marie-Philip Poulin'), so we ONLY
                split on the exact ' - ' sequence. If that sequence is absent, treat the
                whole string as a single player name (after stripping)."""
                if not txt:
                    return []
                if ' - ' in txt:
                    return [p.strip() for p in txt.split(' - ') if p.strip()]
                return [txt.strip()]
            home_on = parse_onice(row.get('home_players_names') or '')
            away_on = parse_onice(row.get('away_players_names') or '')
            on_ice_all = sorted({*home_on, *away_on})
            # Coordinates
            try:
                x = float(row.get('x') or '')
            except Exception:
                x = None
            try:
                y = float(row.get('y') or '')
            except Exception:
                y = None
            # Determine shooting team for Corsi logic:
            # For Block rows we now record the SHOOTING team (export logic adjusted) so we can treat uniformly.
            shooting_team = team
            # Attempt flags
            is_goal = (ev == 'Goal')
            is_shot = ev in ('Shot','Goal')
            is_block = (ev == 'Block')
            is_miss = (ev == 'Miss')
            is_corsi = ev in ('Shot','Goal','Miss','Block')
            is_fenwick = ev in ('Shot','Goal','Miss')  # Unblocked attempts
            # Build row
            rec = {
                'game_id': gid,
                'date': self.game_meta[gid]['date'] if gid else '',
                'season': self.game_meta[gid]['season'] if gid else '',
                'state': self.game_meta[gid]['state'] if gid else '',
                'timestamp': timestamp,
                'score_state': score_state,
                'team_for': shooting_team,
                'team_against': away if shooting_team == home else home if shooting_team == away else '',
                'strength': strength,
                'event': ev,
                'period': period,
                'x': x,
                'y': y,
                'shooter': shooter,
                'assist1': assist1,
                'assist2': assist2,
                'goalie': goalie,
                'is_goal': is_goal,
                'is_shot': is_shot,
                'is_block': is_block,
                'is_miss': is_miss,
                'is_corsi': is_corsi,
                'is_fenwick': is_fenwick,
                'on_ice_home': home_on,
                'on_ice_away': away_on,
                'on_ice_all': on_ice_all,
            }
            # Expected goals (string to float if present)
            xg_raw = row.get('xG')
            if xg_raw not in (None, ''):
                try:
                    rec['xG'] = float(xg_raw)
                except Exception:
                    rec['xG'] = None
            else:
                rec['xG'] = None
            # Always add video_url and video_time keys, even if missing in source data
            rec['video_url'] = row.get('video_url') or row.get('Video URL') or ''
            rec['video_time'] = row.get('video_time') or row.get('Video Time') or ''
            self.rows.append(rec)
            # Capture video-tagged events (any non-empty URL). If time missing or invalid, default to 0.
            if rec['video_url'] and rec['event'] in ('Shot','Goal','Block','Miss','Penalty'):
                raw_vtime = rec.get('video_time')
                vtime: int = 0
                if raw_vtime not in (None, '', 'NaN'):
                    try:
                        vtime = int(float(raw_vtime))
                    except Exception:
                        vtime = 0
                self.video_events.append({
                    'game_id': rec['game_id'],
                    'season': rec['season'],
                    'state': rec['state'],
                    'team': rec['team_for'],
                    'opponent': rec.get('team_against',''),
                    'event': rec['event'],
                    'player': rec['shooter'] or '',
                    'video_url': rec['video_url'],
                    'video_time': vtime,
                    'period': rec.get('period',''),
                    'strength': rec.get('strength',''),
                    'date': rec.get('date',''),
                    'has_explicit_time': bool(raw_vtime not in (None, '', 'NaN'))
                })

    def _aggregate_and_normalize(self):
        """Aggregate per-game/team stats and normalize shot orientation."""
        # Aggregate per game/team
        for r in self.rows:
            gid = r['game_id']
            team = r['team_for']
            opp = r['team_against']
            key_for = (gid, team)
            key_against = (gid, opp)
            if key_for not in self.game_team_stats:
                self.game_team_stats[key_for] = self._blank_metrics()
            if opp and key_against not in self.game_team_stats:
                self.game_team_stats[key_against] = self._blank_metrics()
            # Update for team
            m_for = self.game_team_stats[key_for]
            if r['is_corsi']:
                if team == r['team_for']:
                    m_for['CF'] += 1
                else:
                    m_for['CA'] += 1
            if r['is_fenwick']:
                m_for['FF'] += 1
            if r['is_shot']:
                m_for['SF'] += 1
            if r['is_goal']:
                m_for['GF'] += 1
            # Update against (mirrored)
            if opp:
                m_against = self.game_team_stats[key_against]
                if r['is_corsi']:
                    if opp == r['team_for']:
                        m_against['CF'] += 1
                    else:
                        m_against['CA'] += 1
                if r['is_fenwick']:
                    m_against['FA'] += 1
                if r['is_shot']:
                    m_against['SA'] += 1
                if r['is_goal']:
                    m_against['GA'] += 1
        # Orientation normalization: ensure offensive direction (for shooting team) is positive X
        # Group by (game_id, period, team_for) and compute sum of x; if negative, flip x,y.
        group_sums: Dict[Tuple[str,str,str], float] = {}
        for r in self.rows:
            if r.get('x') is None:
                continue
            key = (r['game_id'], r['period'], r['team_for'])
            group_sums[key] = group_sums.get(key, 0.0) + (r['x'] or 0.0)
        group_sign: Dict[Tuple[str,str,str], int] = {}
        for key, total in group_sums.items():
            group_sign[key] = 1 if total >= 0 else -1
        for r in self.rows:
            if r.get('x') is None or r.get('y') is None:
                r['adj_x'] = None
                r['adj_y'] = None
                continue
            sign = group_sign.get((r['game_id'], r['period'], r['team_for']), 1)
            r['adj_x'] = r['x'] * sign
            r['adj_y'] = r['y'] * sign

    def _blank_metrics(self) -> Dict[str, float]:
        return {k:0.0 for k in ('CF','CA','FF','FA','SF','SA','GF','GA')}

    def _pct(self, numer: float, denom: float) -> Optional[float]:
        return round(numer/denom*100,1) if denom > 0 else None

    def _parse_strength(self, s: str) -> Optional[Tuple[int,int]]:
        # Expect formats like '5v4', '4v5', '5v5', '3v5'; return (for, against)
        token = (s or '').strip().split(' ', 1)[0]
        if 'v' not in token:
            return None
        try:
            a, b = token.lower().split('v', 1)
            return int(a), int(b)
        except Exception:
            return None

    def _classify_strength(self, row_strength: str, vantage: str, is_for_row: bool) -> str:
        """Return simplified strength class (5v5, PP, SH) from vantage team POV.
        row_strength is always expressed from team_for perspective in the raw data.
        If this row is an 'against' row relative to vantage team, invert manpower.
        """
        parsed = self._parse_strength(row_strength)
        if not parsed:
            return row_strength or ''
        for_n, against_n = parsed
        # If row is opponent (against) relative to vantage, swap perspective
        if not is_for_row:
            for_n, against_n = against_n, for_n
        # Explicit mapping according to spec
        if for_n == against_n:
            # Distinguish pure 5v5 from other even states (4v4,3v3 -> EV aggregate bucket)
            if for_n == 5:
                return '5v5'
            if for_n in (4,3):
                return 'EV'
            return 'EV'
        # Power play: our side has more skaters OR one of listed PP combos
        pp_pairs = {(5,4),(5,3),(4,3)}
        sh_pairs = {(4,5),(3,5),(3,4)}
        if (for_n, against_n) in pp_pairs:
            return 'PP'
        if (for_n, against_n) in sh_pairs:
            return 'SH'
        # Fallback to numeric comparison
        return 'PP' if for_n > against_n else 'SH'

    def _strength_group_match(self, row_strength: str, group: str, vantage: str = 'All', is_for: bool = True) -> bool:
        """Match raw strength against a grouped token (All, 5v5, PP, SH, Other, EV) or exact string."""
        g = (group or '').strip()
        gl = g.lower()
        if not gl or gl == 'all':
            return True
        parsed = self._parse_strength(row_strength)
        if parsed and not is_for:
            parsed = (parsed[1], parsed[0])
        if gl == '5v5':
            return parsed == (5, 5) or (row_strength or '').strip() == '5v5'
        if gl == 'pp':
            return parsed in {(5, 4), (5, 3), (4, 3)}
        if gl == 'sh':
            return parsed in {(4, 5), (3, 5), (3, 4)}
        if gl == 'other':
            return parsed not in {(5, 5), (5, 4), (5, 3), (4, 3), (4, 5), (3, 5), (3, 4)}
        if gl == 'ev':
            s_class = self._classify_strength(row_strength, vantage, is_for)
            return s_class in ('5v5', 'EV')
        return (row_strength or '').strip() == g

    def compute_kpis(self, team: str = 'All', strength: str = 'All', season: str = 'All', date_from: str = '', date_to: str = '', segment: str = 'all', perspective: str='For', games=None, players=None, opponents=None, periods=None, events=None, strengths_multi=None, goalies=None, seasons_multi=None, onice=None, season_state: str='All', season_states_multi=None) -> Dict[str, Any]:
        """Compute KPI metrics.

        Added on-ice AND filter (onice list) – if provided, only retain rows where *all*
        selected players are on the ice for that event (either side). This differs from
        the existing shooter 'players' filter which is OR against shooter only.
        
        VERSION: Fixed string-to-list conversion for filter parameters (2025-11-23)
        """
        self.load()
        # Convert comma-separated strings to lists (from Flask API)
        games = games.split(',') if isinstance(games, str) and games else (games or [])
        players = players.split(',') if isinstance(players, str) and players else (players or [])
        opponents = opponents.split(',') if isinstance(opponents, str) and opponents else (opponents or [])
        periods = periods.split(',') if isinstance(periods, str) and periods else (periods or [])
        events = events.split(',') if isinstance(events, str) and events else (events or [])
        strengths_multi = strengths_multi.split(',') if isinstance(strengths_multi, str) and strengths_multi else (strengths_multi or [])
        goalies = goalies.split(',') if isinstance(goalies, str) and goalies else (goalies or [])
        seasons_multi = seasons_multi.split(',') if isinstance(seasons_multi, str) and seasons_multi else (seasons_multi or [])
        season_states_multi = season_states_multi.split(',') if isinstance(season_states_multi, str) and season_states_multi else (season_states_multi or [])
        # Support optional on-ice AND list (attribute injected by flask layer if present)
        onice = onice.split(',') if isinstance(onice, str) and onice else (onice or [])
        # When no specific team chosen we treat league aggregate (percentages become 50 by construction)
        if team == 'All':
            rows = [r for r in self.rows]
            # Season/date filters
            if seasons_multi:
                rows = [r for r in rows if r['season'] in seasons_multi]
            elif season != 'All':
                rows = [r for r in rows if r['season'] == season]
            # Season State filter
            if season_states_multi:
                rows = [r for r in rows if r.get('state') in season_states_multi]
            elif season_state != 'All':
                rows = [r for r in rows if r.get('state') == season_state]
            if games:
                rows = [r for r in rows if r['game_id'] in games]
            if players:
                rows = [r for r in rows if r.get('shooter') in players]
            if opponents:
                rows = [r for r in rows if r['team_against'] in opponents]
            if periods:
                rows = [r for r in rows if r['period'] in periods]
            if events:
                rows = [r for r in rows if r['event'] in events]
            if strengths_multi:
                rows = [r for r in rows if any(self._strength_group_match(r.get('strength',''), sf, 'All', True) for sf in strengths_multi)]
            if goalies:
                rows = [r for r in rows if r.get('goalie') in goalies]
            if onice:
                rows = [r for r in rows if all(p in (r.get('on_ice_all') or []) for p in onice)]
            if date_from:
                rows = [r for r in rows if r['date'] >= date_from]
            if date_to:
                rows = [r for r in rows if r['date'] <= date_to]
            game_ids_ordered = sorted({r['game_id'] for r in rows}, key=lambda g: self.game_meta.get(g,{}).get('date',''))
            if segment.lower() in ('last5','last_5'):
                keep = set(game_ids_ordered[-5:])
                rows = [r for r in rows if r['game_id'] in keep]
            elif segment.lower() in ('last10','last_10'):
                keep = set(game_ids_ordered[-10:])
                rows = [r for r in rows if r['game_id'] in keep]
            # Strength filter (classification from each row POV). If user selected PP/SH/5v5/Other we include both teams' rows that match that class.
            if strength != 'All':
                rows = [r for r in rows if self._strength_group_match(r.get('strength',''), strength, 'All', True)]
            # Aggregate league-level (CF is total attempts; CA equals CF => 50%)
            CF = sum(1 for r in rows if r['is_corsi'])
            FF = sum(1 for r in rows if r['is_fenwick'])
            SF = sum(1 for r in rows if r['is_shot'])
            GF = sum(1 for r in rows if r['is_goal'])
            CA,FA,SA,GA = CF,FF,SF,GF
        else:
            # Build separate lists for rows where the selected team is the shooter (for) vs opponent shooter (against)
            rows_for = [r for r in self.rows if r['team_for'] == team]
            rows_against = [r for r in self.rows if r['team_against'] == team]
            # Apply season/date filters first
            if seasons_multi:
                rows_for = [r for r in rows_for if r['season'] in seasons_multi]
                rows_against = [r for r in rows_against if r['season'] in seasons_multi]
            elif season != 'All':
                rows_for = [r for r in rows_for if r['season'] == season]
                rows_against = [r for r in rows_against if r['season'] == season]
            # Season State filter
            if season_states_multi:
                rows_for = [r for r in rows_for if r.get('state') in season_states_multi]
                rows_against = [r for r in rows_against if r.get('state') in season_states_multi]
            elif season_state != 'All':
                rows_for = [r for r in rows_for if r.get('state') == season_state]
                rows_against = [r for r in rows_against if r.get('state') == season_state]
            if games:
                rows_for = [r for r in rows_for if r['game_id'] in games]
                rows_against = [r for r in rows_against if r['game_id'] in games]
            if players:
                rows_for = [r for r in rows_for if r.get('shooter') in players]
            if opponents:
                rows_for = [r for r in rows_for if r['team_against'] in opponents]
                rows_against = [r for r in rows_against if r['team_for'] in opponents]
            if periods:
                rows_for = [r for r in rows_for if r['period'] in periods]
                rows_against = [r for r in rows_against if r['period'] in periods]
            if events:
                rows_for = [r for r in rows_for if r['event'] in events]
                rows_against = [r for r in rows_against if r['event'] in events]
            if strengths_multi:
                rows_for = [r for r in rows_for if any(self._strength_group_match(r.get('strength',''), sf, team, True) for sf in strengths_multi)]
                rows_against = [r for r in rows_against if any(self._strength_group_match(r.get('strength',''), sf, team, False) for sf in strengths_multi)]
            if goalies:
                rows_against = [r for r in rows_against if r.get('goalie') in goalies]  # goalie belongs to against rows perspective
                # Do NOT filter rows_for by goalie - those are shots BY the team, not shots the goalie faced
            if onice:
                rows_for = [r for r in rows_for if all(p in (r.get('on_ice_all') or []) for p in onice)]
                rows_against = [r for r in rows_against if all(p in (r.get('on_ice_all') or []) for p in onice)]
            if date_from:
                rows_for = [r for r in rows_for if r['date'] >= date_from]
                rows_against = [r for r in rows_against if r['date'] >= date_from]
            if date_to:
                rows_for = [r for r in rows_for if r['date'] <= date_to]
                rows_against = [r for r in rows_against if r['date'] <= date_to]
            # Segment filtering uses union of game ids ordered by date from vantage perspective (games where team appears)
            game_ids_ordered = sorted({*(r['game_id'] for r in rows_for), *(r['game_id'] for r in rows_against)}, key=lambda g: self.game_meta.get(g,{}).get('date',''))
            if segment.lower() in ('last5','last_5'):
                keep = set(game_ids_ordered[-5:])
                rows_for = [r for r in rows_for if r['game_id'] in keep]
                rows_against = [r for r in rows_against if r['game_id'] in keep]
            elif segment.lower() in ('last10','last_10'):
                keep = set(game_ids_ordered[-10:])
                rows_for = [r for r in rows_for if r['game_id'] in keep]
                rows_against = [r for r in rows_against if r['game_id'] in keep]
            # Strength filtering. Strength selector may be full form (5v5) OR aggregated PP/SH/Other.
            if strength != 'All':
                rows_for = [r for r in rows_for if self._strength_group_match(r.get('strength',''), strength, team, True)]
                rows_against = [r for r in rows_against if self._strength_group_match(r.get('strength',''), strength, team, False)]
            # Aggregate
            CF = sum(1 for r in rows_for if r['is_corsi'])
            CA = sum(1 for r in rows_against if r['is_corsi'])
            FF = sum(1 for r in rows_for if r['is_fenwick'])
            FA = sum(1 for r in rows_against if r['is_fenwick'])
            SF = sum(1 for r in rows_for if r['is_shot'])
            SA = sum(1 for r in rows_against if r['is_shot'])
            GF = sum(1 for r in rows_for if r['is_goal'])
            GA = sum(1 for r in rows_against if r['is_goal'])
            rows = rows_for  # for sample size representation we display FOR rows count (attempt rows) - can adjust later
        # Percentages / derived
        cfpct = self._pct(CF, CF+CA)
        ffpct = self._pct(FF, FF+FA)
        sfpct = self._pct(SF, SF+SA)
        gfpct = self._pct(GF, GF+GA)
        shpct = round(GF/SF*100,1) if SF>0 else None
        svpct = round((1 - GA/SA)*100,1) if SA>0 else None
        pdo = round((shpct or 0)+(svpct or 0),1) if shpct is not None and svpct is not None else None
        # xG aggregations
        def _xg_sum(rows_list):
            total = 0.0
            for rr in rows_list:
                xv = rr.get('xG')
                if xv is None or xv == '':
                    continue
                try:
                    total += float(xv)
                except Exception:
                    continue
            return round(total, 2)
        if team == 'All':
            xGF = _xg_sum(rows)
            xGA = xGF
        else:
            xGF = _xg_sum(rows_for)
            xGA = _xg_sum(rows_against)
        # Round xG values to 1 decimal for KPI display
        xGF = round(xGF, 1)
        xGA = round(xGA, 1)
        xgfpct = self._pct(xGF, xGF + xGA)
        return {
            'filters': {
                'team': team,
                'strength': strength,
                'season': season,
                'date_from': date_from,
                'date_to': date_to,
                'segment': segment,
                'perspective': perspective,
            },
            'sample': {
                'games': len({r['game_id'] for r in rows}),
                'attempt_rows': len(rows)
            },
            'metrics': {
                'CF': CF, 'CA': CA, 'CF%': cfpct,
                'FF': FF, 'FA': FA, 'FF%': ffpct,
                'SF': SF, 'SA': SA, 'SF%': sfpct,
                'xGF': xGF, 'xGA': xGA, 'xGF%': xgfpct,
                'GF': GF, 'GA': GA, 'GF%': gfpct,
                'Sh%': shpct, 'Sv%': svpct, 'PDO': pdo
            }
        }

    def shotmap(self, team: str='All', strength: str='All', season: str='All', date_from: str='', date_to: str='', segment: str='all', perspective: str='For', games=None, players=None, opponents=None, periods=None, events=None, strengths_multi=None, goalies=None, seasons_multi=None, onice=None, season_state: str='All', season_states_multi=None) -> Dict[str, Any]:
        self.load()
        # Convert comma-separated strings to lists (from Flask API)
        games = games.split(',') if isinstance(games, str) and games else (games or [])
        players = players.split(',') if isinstance(players, str) and players else (players or [])
        opponents = opponents.split(',') if isinstance(opponents, str) and opponents else (opponents or [])
        periods = periods.split(',') if isinstance(periods, str) and periods else (periods or [])
        events = events.split(',') if isinstance(events, str) and events else (events or [])
        strengths_multi = strengths_multi.split(',') if isinstance(strengths_multi, str) and strengths_multi else (strengths_multi or [])
        goalies = goalies.split(',') if isinstance(goalies, str) and goalies else (goalies or [])
        seasons_multi = seasons_multi.split(',') if isinstance(seasons_multi, str) and seasons_multi else (seasons_multi or [])
        season_states_multi = season_states_multi.split(',') if isinstance(season_states_multi, str) and season_states_multi else (season_states_multi or [])
        onice = onice.split(',') if isinstance(onice, str) and onice else (onice or [])
        rows = self.rows
        if team != 'All':
            if perspective.lower() == 'against':
                rows = [r for r in rows if r['team_against'] == team]
            elif perspective.lower() == 'all':
                rows = [r for r in rows if r['team_for'] == team or r['team_against'] == team]
            else:  # For
                rows = [r for r in rows if r['team_for'] == team]
        if strength != 'All':
            is_for_v = perspective.lower() != 'against'
            rows = [r for r in rows if self._strength_group_match(r.get('strength',''), strength, team, is_for_v)]
        if seasons_multi:
            rows = [r for r in rows if r['season'] in seasons_multi]
        elif season != 'All':
            rows = [r for r in rows if r['season'] == season]
        # Season State filter
        if season_states_multi:
            rows = [r for r in rows if r.get('state') in season_states_multi]
        elif season_state != 'All':
            rows = [r for r in rows if r.get('state') == season_state]
        if games:
            rows = [r for r in rows if r['game_id'] in games]
        if players:
            rows = [r for r in rows if r.get('shooter') in players]
        if opponents:
            rows = [r for r in rows if r['team_against'] in opponents or r['team_for'] in opponents]
        if periods:
            rows = [r for r in rows if r['period'] in periods]
        if events:
            rows = [r for r in rows if r['event'] in events]
        if strengths_multi:
            is_for_v = perspective.lower() != 'against'
            rows = [r for r in rows if any(self._strength_group_match(r.get('strength',''), sf, team, is_for_v) for sf in strengths_multi)]
        if goalies:
            rows = [r for r in rows if r.get('goalie') in goalies]
        if onice:
            rows = [r for r in rows if all(p in (r.get('on_ice_all') or []) for p in onice)]
        if date_from:
            rows = [r for r in rows if r['date'] >= date_from]
        if date_to:
            rows = [r for r in rows if r['date'] <= date_to]
        game_ids_ordered = sorted({r['game_id'] for r in rows}, key=lambda g: self.game_meta.get(g,{}).get('date',''))
        if segment.lower() in ('last5','last_5'):
            keep = set(game_ids_ordered[-5:])
            rows = [r for r in rows if r['game_id'] in keep]
        elif segment.lower() in ('last10','last_10'):
            keep = set(game_ids_ordered[-10:])
            rows = [r for r in rows if r['game_id'] in keep]
        # Build attempt list for plotting (Shots, Goals, Misses, Blocks) with coordinates
        attempts = []
        for r in rows:
            # Include Penalty for tooltip visualization if coordinates later desired (currently penalties lack coords so skipped by None check)
            if r['event'] not in ('Shot','Goal','Miss','Block','Penalty'):
                continue
            if r.get('x') is None or r.get('y') is None:
                continue
            attempts.append({
                'game_id': r.get('game_id', ''),
                'date': r.get('date', ''),
                'timestamp': r.get('timestamp', ''),
                'x': r['x'],  # raw
                'y': r['y'],
                'adj_x': r.get('adj_x'),  # oriented so offense for shooter is +X
                'adj_y': r.get('adj_y'),
                'event': r['event'],
                'goal': 1 if r['is_goal'] else 0,
                'strength': r['strength'],
                'period': r['period'],
                'forTeam': r['team_for'],
                'againstTeam': r['team_against'],
                'shooter': r.get('shooter'),
                'goalie': r.get('goalie'),
                'season': r.get('season'),
                'state': r.get('state'),
                'xG': r.get('xG'),
            })
        return {'count': len(attempts), 'games': len(game_ids_ordered), 'attempts': attempts}

    def pbp_rows(self, team: str='All', season: str='All', season_state: str='All', date_from: str='', date_to: str='', segment: str='all',
                 games=None, players=None, opponents=None, periods=None, events=None, strengths_multi=None, goalies=None, seasons_multi=None,
                 onice=None, strength: str='All', season_states_multi=None) -> List[Dict[str, Any]]:
        """Return filtered Play-by-Play rows for the Data page export.

        Team filter means participation: include rows where the selected team is either shooter (`team_for`) or opponent (`team_against`).
        Strength filter supports aggregated classes using row's own perspective.
        """
        self.load()
        # Normalize arrays from comma-separated strings
        games = games.split(',') if isinstance(games, str) and games else (games or [])
        players = players.split(',') if isinstance(players, str) and players else (players or [])
        opponents = opponents.split(',') if isinstance(opponents, str) and opponents else (opponents or [])
        periods = periods.split(',') if isinstance(periods, str) and periods else (periods or [])
        events = events.split(',') if isinstance(events, str) and events else (events or [])
        strengths_multi = strengths_multi.split(',') if isinstance(strengths_multi, str) and strengths_multi else (strengths_multi or [])
        goalies = goalies.split(',') if isinstance(goalies, str) and goalies else (goalies or [])
        seasons_multi = seasons_multi.split(',') if isinstance(seasons_multi, str) and seasons_multi else (seasons_multi or [])
        onice = onice.split(',') if isinstance(onice, str) and onice else (onice or [])
        season_states_multi = season_states_multi.split(',') if isinstance(season_states_multi, str) and season_states_multi else (season_states_multi or [])

        # Base: scope to participation if team selected
        rows = self.rows
        if team != 'All':
            rows = [r for r in rows if r['team_for'] == team or r['team_against'] == team]

        # Apply remaining filters using common helper (row_strength_independent=True allows PP/SH/EV by row POV)
        rows = self._apply_common_filters(
            rows,
            team=team,
            season=season,
            season_state=season_state,
            date_from=date_from,
            date_to=date_to,
            games=games,
            players=players,
            opponents=opponents,
            periods=periods,
            events=events,
            strengths_multi=strengths_multi,
            goalies=goalies,
            seasons_multi=seasons_multi,
            season_states_multi=season_states_multi,
            onice=onice,
            strength=strength,
            segment=segment,
            row_strength_independent=True
        )

        # Shape output for export
        out: List[Dict[str, Any]] = []
        for r in rows:
            out.append({
                'date': r.get('date',''),
                'season': r.get('season',''),
                'state': r.get('state',''),
                'game_id': r.get('game_id',''),
                'period': r.get('period',''),
                'timestamp': r.get('timestamp',''),
                'strength': r.get('strength',''),
                'score_state': r.get('score_state',''),
                'event': r.get('event',''),
                'team_for': r.get('team_for',''),
                'team_against': r.get('team_against',''),
                'shooter': r.get('shooter',''),
                'assist1': r.get('assist1',''),
                'assist2': r.get('assist2',''),
                'goalie': r.get('goalie',''),
                'x': r.get('x'),
                'y': r.get('y'),
                'adj_x': r.get('adj_x'),
                'adj_y': r.get('adj_y'),
                'xG': r.get('xG'),
                'on_ice_home': ' - '.join(r.get('on_ice_home') or []),
                'on_ice_away': ' - '.join(r.get('on_ice_away') or []),
                'video_url': r.get('video_url',''),
                'video_time': r.get('video_time','')
            })
        # Sort chronologically by game/date then by period order if possible
        def _sort_key(item):
            return (
                self.game_meta.get(item.get('game_id',''),{}).get('date','') or item.get('date',''),
                str(item.get('game_id','')),
                str(item.get('period','')),
            )
        out.sort(key=_sort_key)
        return out

    # ---------------- Video Events -----------------
    def video_events_list(self, team: str='All', season: str='All', season_state: str='All', games=None, periods=None, events=None, strengths=None, players=None, opponents=None, date_from: str='', date_to: str='') -> List[Dict[str, Any]]:
        """Return flat list of events that have usable video clips.

        Currently very light filtering: optional team (shooter team), season, season_state, games list.
        """
        self.load()
        games = games or []
        periods = periods or []
        events = events or []
        strengths = strengths or []
        players = players or []
        opponents = opponents or []
        rows = self.video_events
        if team != 'All':
            # Participation semantics: include events where selected team is shooter OR opponent
            rows = [r for r in rows if r['team'] == team or r.get('opponent') == team]
        if season != 'All':
            rows = [r for r in rows if r['season'] == season]
        if season_state != 'All':
            rows = [r for r in rows if r['state'] == season_state]
        if games:
            rows = [r for r in rows if r['game_id'] in games]
        if periods:
            periods_set = {str(p) for p in periods}
            rows = [r for r in rows if str(r.get('period')) in periods_set]
        if events:
            events_set = set(events)
            rows = [r for r in rows if r.get('event') in events_set]
        if strengths:
            rows = [r for r in rows if any(self._strength_group_match(r.get('strength',''), sf, 'All', True) for sf in strengths)]
        if players:
            players_set = set(players)
            rows = [r for r in rows if r.get('player') in players_set]
        if opponents:
            opp_set = set(opponents)
            rows = [r for r in rows if r.get('opponent') in opp_set]
        if date_from:
            rows = [r for r in rows if r.get('date','') >= date_from]
        if date_to:
            rows = [r for r in rows if r.get('date','') <= date_to]
        # Sort by game then video_time
        rows = sorted(rows, key=lambda r: (r['game_id'], r['video_time']))
        # Normalize response shape for frontend
        return [
            {
                'game_id': r['game_id'],
                'team': r['team'],
                'event': r['event'],
                'player': r['player'],
                'video_url': r['video_url'],
                'video_time': r['video_time'],
                'period': r.get('period'),
                'strength': r.get('strength')
            }
            for r in rows
        ]

    # ---------------- Table Aggregations -----------------
    def _apply_common_filters(self, rows, **kwargs):
        team = kwargs.get('team','All')
        season = kwargs.get('season','All')
        season_state = kwargs.get('season_state','All')
        date_from = kwargs.get('date_from','')
        date_to = kwargs.get('date_to','')
        games = kwargs.get('games') or []
        players = kwargs.get('players') or []
        opponents = kwargs.get('opponents') or []
        periods = kwargs.get('periods') or []
        events = kwargs.get('events') or []
        strengths_multi = kwargs.get('strengths_multi') or []
        goalies = kwargs.get('goalies') or []
        seasons_multi = kwargs.get('seasons_multi') or []
        season_states_multi = kwargs.get('season_states_multi') or []
        onice = kwargs.get('onice') or []
        strength = kwargs.get('strength','All')
        segment = kwargs.get('segment','all')
        row_strength_independent = kwargs.get('row_strength_independent', False)
        # base team scoping left to caller; here apply rest
        if seasons_multi:
            rows=[r for r in rows if r['season'] in seasons_multi]
        elif season!='All':
            rows=[r for r in rows if r['season']==season]
        # Season state: prefer multi if provided, else single
        if season_states_multi:
            rows=[r for r in rows if r.get('state') in season_states_multi]
        elif season_state != 'All':
            rows=[r for r in rows if r.get('state')==season_state]
        if games:
            rows=[r for r in rows if r['game_id'] in games]
        if players:
            rows=[r for r in rows if r.get('shooter') in players]
        if opponents:
            rows=[r for r in rows if r['team_against'] in opponents or r['team_for'] in opponents]
        if periods:
            rows=[r for r in rows if r['period'] in periods]
        if events:
            rows=[r for r in rows if r['event'] in events]
        if strengths_multi:
            rows=[r for r in rows if any(self._strength_group_match(r.get('strength',''), sf, team, True) for sf in strengths_multi)]
        if goalies:
            rows=[r for r in rows if r.get('goalie') in goalies]
        if onice:
            rows=[r for r in rows if all(p in (r.get('on_ice_all') or []) for p in onice)]
        if date_from:
            rows=[r for r in rows if r['date']>=date_from]
        if date_to:
            rows=[r for r in rows if r['date']<=date_to]
        # segment cutting
        game_ids_ordered=sorted({r['game_id'] for r in rows}, key=lambda g:self.game_meta.get(g,{}).get('date',''))
        if segment.lower() in ('last5','last_5'):
            keep=set(game_ids_ordered[-5:]); rows=[r for r in rows if r['game_id'] in keep]
        elif segment.lower() in ('last10','last_10'):
            keep=set(game_ids_ordered[-10:]); rows=[r for r in rows if r['game_id'] in keep]
        if strength!='All':
            if row_strength_independent:
                tmp=[]
                for r in rows:
                    # classify from row's own team_for perspective
                    s_class=self._classify_strength(r['strength'], r['team_for'], True)
                    if strength in ('PP','SH'):
                        # Include both PP and SH rows so PP GA counts SH goals and vice versa
                        if s_class in ('PP','SH'): tmp.append(r)
                    else:
                        if self._strength_group_match(r.get('strength',''), strength, r['team_for'], True):
                            tmp.append(r)
                rows=tmp
            else:
                # legacy vantage-based behavior (KPIs / heatmap contexts)
                if team!='All':
                    rows=[r for r in rows if self._strength_group_match(r.get('strength',''), strength, team, r['team_for']==team)]
                else:
                    rows=[r for r in rows if self._strength_group_match(r.get('strength',''), strength, 'All', True)]
        return rows

    def tables_skaters_individual(self, **kwargs):
        """Minimal skaters table: correct individual G, A, P with basic shooting stats.

        Intentionally ignores on-ice, strength splits, GF/GA, and complex filters
        to eliminate sources of inflation. Only deduplicates goal events so a
        duplicated goal row cannot inflate G/A.
        
        If by_game=True, returns one row per player per game with game details.
        """
        self.load()
        # Keep simple optional seasonal labels for UI consistency and now apply those filters
        season_filter = kwargs.get('season','All')
        season_state_filter = kwargs.get('season_state','All')
        strength_filter = kwargs.get('strength','All')
        by_game = kwargs.get('by_game', False)

        rows = self.rows
        if season_filter != 'All':
            rows = [r for r in rows if r.get('season') == season_filter]
        season_states_multi = kwargs.get('season_states_multi') or []
        if season_states_multi:
            rows = [r for r in rows if r.get('state') in season_states_multi]
        elif season_state_filter != 'All':
            rows = [r for r in rows if r.get('state') == season_state_filter]
        if strength_filter != 'All':
            rows = [r for r in rows if self._strength_group_match(r.get('strength',''), strength_filter, r.get('team_for',''), True)]
        
        # Initialize stats dictionaries based on mode
        stats_by_game: Dict[Tuple[str, str], Dict[str, Any]] = {}
        stats_agg: Dict[str, Any] = {}
        
        goalie_names = {r['goalie'] for r in rows if r.get('goalie')}

        def ensure_player(name: str, team: str, game_id = None):
            if by_game:
                key = (name, game_id)
                if key not in stats_by_game:
                    stats_by_game[key] = {
                        'player': name,
                        'team': team,
                        'game_id': game_id,
                        'opponent': '',
                        'date': '',
                        'venue': '',
                        'G':0,'A':0,'P':0,
                        'Shots':0,'Misses':0,'Shots_in_block':0,
                        'PEN_taken':0,'PEN_drawn':0,
                        'ixG': 0.0,
                    }
                return stats_by_game[key]
            else:
                return stats_agg.setdefault(name, {
                    'player': name,
                    'team': team,
                    'GP': set(),
                    'G':0,'A':0,'P':0,
                    'Shots':0,'Misses':0,'Shots_in_block':0,
                    'PEN_taken':0,'PEN_drawn':0,
                    'ixG': 0.0,
                })

        goal_keys=set()
        
        # Pre-populate all players from Supabase lineups to ensure players with no shot events are included
        # For aggregated mode, we need to track which games each player participated in based on TOI
        if by_game or not by_game:
            # Get all unique game IDs from filtered rows
            game_ids = {r['game_id'] for r in rows}
            for gid in game_ids:
                self._load_lineups_for_game(gid)
        
        # For aggregated mode, pre-populate GP from TOI data
        if not by_game:
            # Track games where each player has TOI
            for (gid, player_name), toi_secs in self.toi_lookup.items():
                if toi_secs > 0 and player_name not in goalie_names:
                    # Filter by Season and State
                    meta = self.game_meta.get(gid, {})
                    game_season = meta.get('season', '')
                    game_state = meta.get('state', '')
                    if season_filter != 'All' and game_season != season_filter:
                        continue
                    if season_state_filter != 'All' and game_state != season_state_filter:
                        continue
                    
                    # Determine the player's team from cached lineup detail
                    detail = self._lineup_detail.get((gid, player_name))
                    if detail:
                        player_team = detail.get('team', '')
                        p = ensure_player(player_name, player_team, None)
                        p['GP'].add(gid)
        
        # For by_game mode, pre-populate all players from Supabase lineups to ensure players with no shot events are included
        if by_game:
            # Get all unique game IDs from filtered rows
            game_ids = {r['game_id'] for r in rows}
            for gid in game_ids:
                self._load_lineups_for_game(gid)
                # Get game metadata
                meta = self.game_meta.get(gid, {})
                home_team = meta.get('home_team', '')
                away_team = meta.get('away_team', '')
                date = meta.get('date', '')
                season = meta.get('season', '')
                state = meta.get('state', '')
                
                # Pre-populate all players from this game's lineup
                for (lineup_gid, player_name), toi_secs in self.toi_lookup.items():
                    if lineup_gid != gid:
                        continue
                    if player_name in goalie_names:
                        continue
                    
                    # Determine team and venue from cached lineup detail
                    detail = self._lineup_detail.get((gid, player_name))
                    if detail:
                        player_team = detail.get('team', '')
                        venue_str = detail.get('venue', '')
                        
                        # Create player entry if not exists
                        p = ensure_player(player_name, player_team, gid)
                        if not p.get('date'):
                            p['date'] = date
                            p['Season'] = season
                            p['Season_State'] = state
                            p['Strength'] = strength_filter
                            p['venue'] = venue_str
                            
                            # Determine opponent
                            if player_team == home_team:
                                p['opponent'] = away_team
                            elif player_team == away_team:
                                p['opponent'] = home_team
        
        for r in rows:
            shooter = r.get('shooter')
            team = r.get('team_for')
            if not shooter or shooter in goalie_names or not team:
                continue
            gid = r['game_id']
            # Load TOI lineup data lazily
            self._load_lineups_for_game(gid)
            
            # For by_game mode, populate game metadata
            if by_game:
                s = ensure_player(shooter, team, gid)
                if not s.get('date'):
                    meta = self.game_meta.get(gid, {})
                    s['date'] = meta.get('date', '')
                    s['Season'] = meta.get('season', '') or r.get('season', '')
                    s['Season_State'] = meta.get('state', '') or r.get('state', '')
                    s['Strength'] = strength_filter
                    # Determine opponent and venue
                    home_team = meta.get('home_team', '')
                    away_team = meta.get('away_team', '')
                    if team == home_team:
                        s['opponent'] = away_team
                        s['venue'] = 'Home'
                    elif team == away_team:
                        s['opponent'] = home_team
                        s['venue'] = 'Away'
                    else:
                        s['opponent'] = ''
                        s['venue'] = ''
            
            # Shots / attempts
            if r['is_shot']:
                s = ensure_player(shooter, team, gid if by_game else None)
                if not by_game:
                    s['GP'].add(gid)
                s['Shots'] += 1
                xv = r.get('xG')
                if xv not in (None, ''):
                    try:
                        s['ixG'] += float(xv)
                    except Exception:
                        pass
            if r['is_miss']:
                s = ensure_player(shooter, team, gid if by_game else None)
                if not by_game:
                    s['GP'].add(gid)
                s['Misses'] += 1
            if r['is_block']:
                s = ensure_player(shooter, team, gid if by_game else None)
                s['Shots_in_block'] += 1
            # Goals (dedup)
            if r['is_goal']:
                gkey=(gid, r.get('period'), shooter, r.get('assist1'), r.get('assist2'), r.get('strength'), r.get('x'), r.get('y'))
                if gkey in goal_keys:
                    continue
                goal_keys.add(gkey)
                s = ensure_player(shooter, team, gid if by_game else None)
                if not by_game:
                    s['GP'].add(gid)
                s['G'] += 1
                xv = r.get('xG')
                if xv not in (None, ''):
                    try:
                        s['ixG'] += float(xv)
                    except Exception:
                        pass
                # Assists (only once per unique goal)
                for a_field in ('assist1','assist2'):
                    a = r.get(a_field)
                    if a and a not in goalie_names:
                        ap = ensure_player(a, team, gid if by_game else None)
                        if not by_game:
                            ap['GP'].add(gid)
                        ap['A'] += 1
                # On-ice 5v5 GF/GA attribution (basic plus/minus style): all skaters (non-goalies) on scoring side get GF, on opposing side GA
                strength_class = self._classify_strength(r.get('strength',''), r.get('team_for',''), True)
                if strength_class == '5v5':
                    home_on = r.get('on_ice_home') or []
                    away_on = r.get('on_ice_away') or []
                    scoring_team = r.get('team_for')
                    # Determine which list corresponds to scoring vs conceding
                    # We infer home team by presence of shooter in which list; fallback to team_for comparison to home/away in meta not stored here, so rely on on_ice lists containing shooter
                    shooter_in_home = shooter in home_on
                    if shooter_in_home:
                        gf_list, ga_list = home_on, away_on
                        gf_team, ga_team = scoring_team, r.get('team_against')
                    else:
                        gf_list, ga_list = away_on, home_on
                        gf_team, ga_team = scoring_team, r.get('team_against')
                    gf_team_str = gf_team or scoring_team or team
                    ga_team_str = ga_team or r.get('team_against') or ''
                    for pname in gf_list:
                        if pname and pname not in goalie_names and gf_team_str:
                            ps = ensure_player(pname, gf_team_str, gid if by_game else None)
                            ps['5v5_GF_onice'] = ps.get('5v5_GF_onice',0) + 1
                    for pname in ga_list:
                        if pname and pname not in goalie_names and ga_team_str:
                            ps = ensure_player(pname, ga_team_str, gid if by_game else None)
                            ps['5v5_GA_onice'] = ps.get('5v5_GA_onice',0) + 1
            # Penalties (taken only, optional)
            if r['event']=='Penalty':
                pen = r.get('shooter')
                if pen and pen not in goalie_names:
                    pstats = ensure_player(pen, team, gid if by_game else None)
                    if not by_game:
                        pstats['GP'].add(gid)
                    pstats['PEN_taken'] += 1

        # Finalize output
        out=[]
        stats_to_iterate = stats_by_game if by_game else stats_agg
        for rec in stats_to_iterate.values():
            if by_game:
                # For by_game mode, calculate TOI for this specific game
                gid = rec['game_id']
                toi_secs = self.toi_lookup.get((gid, rec['player']), 0)
                rec['TOI'] = round(toi_secs/60,1) if toi_secs else 0.0
            else:
                # Save the game set before converting GP to count
                filtered_games = rec['GP'] if isinstance(rec['GP'], set) else set()
                rec['GP'] = len(rec['GP'])
                # Filter TOI by games where player actually played (in GP set)
                total_toi_secs = sum(
                    secs for (gid, name), secs in self.toi_lookup.items()
                    if name == rec['player'] and gid in filtered_games
                )
                rec['TOI'] = round(total_toi_secs/60,1) if total_toi_secs else 0.0
            
            rec['P'] = rec['G'] + rec['A']
            rec['Sh%'] = round(rec['G']/rec['Shots']*100,1) if rec['Shots']>0 else 0
            # Round ixG for display
            rec['ixG'] = round(rec.get('ixG', 0.0), 2)
            # 5v5 on-ice derived: we compute GF_onice & GA_onice; present GF/GA as on-ice, and G+/- = GF_onice - GA_onice
            gf_on = rec.get('5v5_GF_onice', 0)
            ga_on = rec.get('5v5_GA_onice', 0)
            rec['5v5_GF'] = gf_on
            rec['5v5_GA'] = ga_on
            rec['5v5_G+/-'] = gf_on - ga_on
            # Add placeholder fields the frontend may expect (consistent schema)
            if not by_game:
                rec['Season'] = season_filter
                rec['Season_State'] = season_state_filter
                rec['Strength'] = strength_filter
            # Fill missing optional fields with defaults
            rec.setdefault('PEN_drawn', 0)
            # Skip players with 0 TOI in by_game mode
            if by_game and rec.get('TOI', 0) == 0:
                continue
            out.append(rec)

        out.sort(key=lambda x:(-x['P'], -x['G'], x['player']))
        return out

    def tables_skaters_onice(self, **kwargs):
        """Aggregate on-ice Corsi, Fenwick, Shots, Goals, xG, Sh%, Sv%, PDO per skater."""
        self.load()
        season_filter = kwargs.get('season', 'All')
        season_state_filter = kwargs.get('season_state', 'All')
        strength_filter = kwargs.get('strength', 'All')
        by_game = kwargs.get('by_game', False)

        def _norm_multi(val) -> List[str]:
            if val is None:
                return []
            if isinstance(val, str):
                return [v.strip() for v in val.split(',') if v.strip()]
            return [str(v).strip() for v in val if str(v).strip()]

        team_filter = kwargs.get('team', 'All')
        games_multi = _norm_multi(kwargs.get('games'))
        opponents_multi = _norm_multi(kwargs.get('opponents'))
        players_multi = _norm_multi(kwargs.get('players'))
        periods_multi = _norm_multi(kwargs.get('periods'))
        events_multi = _norm_multi(kwargs.get('events'))
        goalies_multi = _norm_multi(kwargs.get('goalies'))
        onice_multi = _norm_multi(kwargs.get('onice'))
        seasons_multi = _norm_multi(kwargs.get('seasons_multi'))
        season_states_multi = _norm_multi(kwargs.get('season_states_multi'))
        strengths_multi = _norm_multi(kwargs.get('strengths_multi'))
        date_from = kwargs.get('date_from', '')
        date_to = kwargs.get('date_to', '')

        rows = self.rows
        if seasons_multi:
            rows = [r for r in rows if r.get('season') in seasons_multi]
        elif season_filter != 'All':
            rows = [r for r in rows if r.get('season') == season_filter]
        if season_states_multi:
            rows = [r for r in rows if r.get('state') in season_states_multi]
        elif season_state_filter != 'All':
            rows = [r for r in rows if r.get('state') == season_state_filter]
        if date_from:
            rows = [r for r in rows if r.get('date', '') >= date_from]
        if date_to:
            rows = [r for r in rows if r.get('date', '') <= date_to]
        if games_multi:
            gset = set(games_multi)
            rows = [r for r in rows if r.get('game_id') in gset]
        if team_filter != 'All':
            rows = [r for r in rows if r.get('team_for') == team_filter or r.get('team_against') == team_filter]
        if opponents_multi:
            oset = set(opponents_multi)
            rows = [r for r in rows if r.get('team_against') in oset or r.get('team_for') in oset]
        if periods_multi:
            pset = {str(p) for p in periods_multi}
            rows = [r for r in rows if str(r.get('period')) in pset]
        if events_multi:
            eset = set(events_multi)
            rows = [r for r in rows if r.get('event') in eset]
        if players_multi:
            plset = set(players_multi)
            rows = [r for r in rows if r.get('shooter') in plset]
        if goalies_multi:
            glset = set(goalies_multi)
            rows = [r for r in rows if r.get('goalie') in glset]
        if onice_multi:
            rows = [r for r in rows if all(p in (r.get('on_ice_all') or []) for p in onice_multi)]

        # Identify goalies across filtered rows so they aren't mixed into skater rows
        goalie_names = {r.get('goalie') for r in self.rows if r.get('goalie')}

        # Pre-load lineups for matched games (used for official All-Strengths TOI)
        for gid in {r.get('game_id') for r in rows if r.get('game_id')}:
            self._load_lineups_for_game(gid)

        def _row_ok(sf_val: str, raw_strength: str, v_team: str, is_for: bool) -> bool:
            if not sf_val or sf_val == 'All':
                return True
            if sf_val.upper() == 'EV':
                return raw_strength in ('5v5', '4v4', '3v3')
            return self._strength_group_match(raw_strength, sf_val, v_team, is_for=is_for)

        def _ok_side(raw_strength: str, v_team: str, is_for: bool) -> bool:
            if strengths_multi:
                if any(s.lower() == 'all' for s in strengths_multi):
                    return True
                return any(_row_ok(sf, raw_strength, v_team, is_for) for sf in strengths_multi)
            return _row_ok(strength_filter, raw_strength, v_team, is_for)

        season_label = ','.join(seasons_multi) if seasons_multi else season_filter
        state_label = ','.join(season_states_multi) if season_states_multi else season_state_filter
        strength_label = ','.join(strengths_multi) if strengths_multi else strength_filter

        agg: Dict[Tuple[str, ...], Dict[str, Any]] = {}

        def _ensure(player: str, team: str, gid: Optional[str] = None, date: str = '', opp: str = '') -> Dict[str, Any]:
            key = (player, team, gid) if by_game else (player, team)
            rec = agg.get(key)
            if rec is None:
                rec = {
                    'player': player,
                    'team': team,
                    'GP': set(),
                    'CF': 0, 'CA': 0,
                    'FF': 0, 'FA': 0,
                    'SF': 0, 'SA': 0,
                    'GF': 0, 'GA': 0,
                    'xGF': 0.0, 'xGA': 0.0,
                }
                if by_game and gid:
                    rec['game_id'] = gid
                    rec['date'] = date
                    rec['opponent'] = opp
                    meta = self.game_meta.get(gid, {})
                    rec['season'] = meta.get('season', '')
                    rec['state'] = meta.get('state', '')
                    rec['strength'] = strength_label
                agg[key] = rec
            return rec

        for r in rows:
            if not r.get('is_corsi'):
                continue
            gid = r.get('game_id') or ''
            team_for = r.get('team_for') or ''
            team_ag = r.get('team_against') or ''
            raw_str = r.get('strength') or ''
            meta = self.game_meta.get(gid, {})
            home_team = meta.get('home_team', '')
            home_on = r.get('on_ice_home') or []
            away_on = r.get('on_ice_away') or []

            if home_team and team_for == home_team:
                for_list, ag_list = home_on, away_on
            elif home_team and team_ag == home_team:
                for_list, ag_list = away_on, home_on
            elif r.get('shooter') and r.get('shooter') in home_on:
                for_list, ag_list = home_on, away_on
            else:
                for_list, ag_list = away_on, home_on

            xg_val = 0.0
            xv = r.get('xG')
            if xv not in (None, ''):
                try:
                    xg_val = float(xv)
                except Exception:
                    xg_val = 0.0

            is_fen = bool(r.get('is_fenwick'))
            is_shot = bool(r.get('is_shot'))
            is_goal = bool(r.get('is_goal'))

            if team_for and (team_filter == 'All' or team_for == team_filter) and _ok_side(raw_str, team_for, True):
                for pname in for_list:
                    if not pname or pname in goalie_names:
                        continue
                    rec = _ensure(pname, team_for, gid if by_game else None, r.get('date', ''), team_ag)
                    rec['GP'].add(gid)
                    rec['CF'] += 1
                    if is_fen:
                        rec['FF'] += 1
                    if is_shot:
                        rec['SF'] += 1
                    if is_goal:
                        rec['GF'] += 1
                    rec['xGF'] += xg_val

            if team_ag and (team_filter == 'All' or team_ag == team_filter) and _ok_side(raw_str, team_ag, False):
                for pname in ag_list:
                    if not pname or pname in goalie_names:
                        continue
                    rec = _ensure(pname, team_ag, gid if by_game else None, r.get('date', ''), team_for)
                    rec['GP'].add(gid)
                    rec['CA'] += 1
                    if is_fen:
                        rec['FA'] += 1
                    if is_shot:
                        rec['SA'] += 1
                    if is_goal:
                        rec['GA'] += 1
                    rec['xGA'] += xg_val

        out: List[Dict[str, Any]] = []
        for rec in agg.values():
            if by_game:
                gid = rec['game_id']
                toi_secs = self.toi_lookup.get((gid, rec['player']), 0)
                rec['TOI'] = round(toi_secs / 60.0, 1) if toi_secs else 0.0
                rec['GP'] = 1
            else:
                gset_player = rec['GP']
                rec['GP'] = len(gset_player)
                total_secs = sum(
                    secs for (gid, name), secs in self.toi_lookup.items()
                    if name == rec['player'] and gid in gset_player
                )
                rec['TOI'] = round(total_secs / 60.0, 1) if total_secs else 0.0
                rec['Season'] = season_label
                rec['Season_State'] = state_label
                rec['Strength'] = strength_label

            cf, ca = rec['CF'], rec['CA']
            ff, fa = rec['FF'], rec['FA']
            sf, sa = rec['SF'], rec['SA']
            gf, ga = rec['GF'], rec['GA']
            xgf = round(rec['xGF'], 2)
            xga = round(rec['xGA'], 2)
            sh_pct = round(gf / sf * 100.0, 1) if sf > 0 else None
            sv_pct = round((1.0 - ga / sa) * 100.0, 1) if sa > 0 else None
            pdo = round((sh_pct or 0.0) + (sv_pct or 0.0), 1) if (sh_pct is not None and sv_pct is not None) else None

            rec['xGF'] = xgf
            rec['xGA'] = xga
            rec['CF%'] = self._pct(cf, cf + ca)
            rec['FF%'] = self._pct(ff, ff + fa)
            rec['SF%'] = self._pct(sf, sf + sa)
            rec['GF%'] = self._pct(gf, gf + ga)
            rec['xGF%'] = self._pct(xgf, xgf + xga)
            rec['Sh%'] = sh_pct
            rec['Sv%'] = sv_pct
            rec['PDO'] = pdo
            out.append(rec)

        out.sort(key=lambda r: (
            -(r['xGF%'] if r['xGF%'] is not None else -1.0),
            -(r['CF%'] if r['CF%'] is not None else -1.0),
            r['player'],
        ))
        return out

    def tables_goalies(self, **kwargs):
        """Minimal goaltender table.

        Columns: Name (goalie), Team, Season, State, Strength, GP, TOI, SA, GA, Sv%, xGA, xSv%, dSv%, GSAx
        SA: all shots on goal (is_shot) faced by goalie (includes goals)
        GA: goals allowed (is_goal) faced by goalie
        Sv% = (SA-GA)/SA * 100
        
        If by_game=True, returns one row per goalie per game with game details.
        """
        self.load()
        season_filter = kwargs.get('season','All')
        season_state_filter = kwargs.get('season_state','All')
        strength_filter = kwargs.get('strength','All')
        by_game = kwargs.get('by_game', False)

        rows = self.rows
        if season_filter != 'All':
            rows = [r for r in rows if r.get('season') == season_filter]
        season_states_multi = kwargs.get('season_states_multi') or []
        if season_states_multi:
            rows = [r for r in rows if r.get('state') in season_states_multi]
        elif season_state_filter != 'All':
            rows = [r for r in rows if r.get('state') == season_state_filter]
        if strength_filter != 'All':
            rows = [r for r in rows if self._strength_group_match(r.get('strength',''), strength_filter, r.get('team_for',''), True)]

        # Initialize stats dictionaries based on mode
        stats_by_game: Dict[Tuple[str, str], Dict[str, Any]] = {}
        stats_agg: Dict[str, Any] = {}

        def ensure_goalie(name: str, team: str, game_id = None):
            if by_game:
                key = (name, game_id)
                if key not in stats_by_game:
                    stats_by_game[key] = {
                        'player': name,
                        'team': team,
                        'game_id': game_id,
                        'opponent': '',
                        'date': '',
                        'venue': '',
                        'SA': 0,
                        'GA': 0,
                        'xGA': 0.0,
                    }
                return stats_by_game[key]
            else:
                return stats_agg.setdefault(name, {
                    'player': name,
                    'team': team,
                    'GP': set(),
                    'SA': 0,
                    'GA': 0,
                    'xGA': 0.0,
                })

        # For by_game mode, pre-populate all goalies from Supabase lineup data
        if by_game:
            # Get all unique game IDs from filtered rows
            game_ids = {r['game_id'] for r in rows}
            for gid in game_ids:
                self._load_lineups_for_game(gid)
                # Get game metadata
                meta = self.game_meta.get(gid, {})
                home_team = meta.get('home_team', '')
                away_team = meta.get('away_team', '')
                date = meta.get('date', '')
                season = meta.get('season', '')
                state = meta.get('state', '')
                
                # Pre-populate all goalies from this game's cached lineup detail
                for (lineup_gid, player_name), detail in self._lineup_detail.items():
                    if lineup_gid != gid:
                        continue
                    if detail.get('position', '') != 'G':
                        continue
                    goalie_team = detail.get('team', '')
                    venue_str = detail.get('venue', '')
                    
                    g = ensure_goalie(player_name, goalie_team, gid)
                    if not g.get('date'):
                        g['date'] = date
                        g['Season'] = season
                        g['Season_State'] = state
                        g['Strength'] = strength_filter
                        g['venue'] = venue_str
                        
                        if goalie_team == home_team:
                            g['opponent'] = away_team
                        elif goalie_team == away_team:
                            g['opponent'] = home_team

        for r in rows:
            g = r.get('goalie')
            if not g:
                continue
            team_against = r.get('team_against')  # goalie belongs to defending team
            if not team_against:
                continue
            gid = r['game_id']
            self._load_lineups_for_game(gid)
            
            rec = ensure_goalie(g, team_against, gid if by_game else None)
            
            # For by_game mode, populate game metadata
            if by_game and not rec.get('date'):
                meta = self.game_meta.get(gid, {})
                rec['date'] = meta.get('date', '')
                rec['Season'] = meta.get('season', '') or r.get('season', '')
                rec['Season_State'] = meta.get('state', '') or r.get('state', '')
                rec['Strength'] = strength_filter
                # Determine opponent and venue
                home_team = meta.get('home_team', '')
                away_team = meta.get('away_team', '')
                if team_against == home_team:
                    rec['opponent'] = away_team
                    rec['venue'] = 'Home'
                elif team_against == away_team:
                    rec['opponent'] = home_team
                    rec['venue'] = 'Away'
                else:
                    rec['opponent'] = ''
                    rec['venue'] = ''
            
            if not by_game:
                rec['GP'].add(r['game_id'])
            if r.get('is_shot'):
                rec['SA'] += 1
            if r.get('is_goal'):
                rec['GA'] += 1
            # Sum xGA from xG field on shots/goals against
            xv = r.get('xG')
            if xv not in (None, ''):
                try:
                    rec['xGA'] += float(xv)
                except Exception:
                    pass

        out=[]
        stats_to_iterate = stats_by_game if by_game else stats_agg
        for rec in stats_to_iterate.values():
            if by_game:
                # For by_game mode, calculate TOI for this specific game
                gid = rec['game_id']
                toi_secs = self.toi_lookup.get((gid, rec['player']), 0)
                rec['TOI'] = round(toi_secs/60,1) if toi_secs else 0.0
            else:
                # Save the game set before converting GP to count
                filtered_games = rec['GP'] if isinstance(rec['GP'], set) else set()
                rec['GP'] = len(rec['GP'])
                # Filter TOI by games where goalie actually played (in GP set)
                total_toi_secs = sum(
                    secs for (gid, name), secs in self.toi_lookup.items()
                    if name == rec['player'] and gid in filtered_games
                )
                rec['TOI'] = round(total_toi_secs/60,1) if total_toi_secs else 0.0
            
            sa = rec['SA']
            ga = rec['GA']
            rec['Sv%'] = round((sa-ga)/sa*100,1) if sa>0 else None
            # xSv% and differentials
            xga = rec.get('xGA', 0.0) or 0.0
            rec['xGA'] = round(xga, 2)
            rec['xSv%'] = round((1 - (xga/sa))*100,1) if sa>0 else None
            # dSv% = Sv% - xSv% (round to 1 decimal)
            rec['dSv%'] = round((rec['Sv%'] - rec['xSv%']), 1) if (rec['Sv%'] is not None and rec['xSv%'] is not None) else None
            # GSAx = xGA - GA
            rec['GSAx'] = round(xga - ga, 2)
            
            # Add placeholder fields the frontend may expect (consistent schema)
            if not by_game:
                rec['Season'] = season_filter
                rec['Season_State'] = season_state_filter
                rec['Strength'] = strength_filter
            # Skip goalies with 0 TOI in by_game mode
            if by_game and rec.get('TOI', 0) == 0:
                continue
            out.append(rec)
        # Sort: by Sv%, then GA ascending, then SA descending
        out.sort(key=lambda r: (-(r['Sv%'] if r['Sv%'] is not None else -1), r['GA'], -r['SA'], r['player']))
        return out

    def tables_teams(self, **kwargs):
        """Teams table aggregation.

        Columns: Team, Season, State, Strength, GP, CF, CA, CF%, FF, FA, FF%, SF, SA, SF%, GF, GA, GF%, xGF, xGA, xGF%, Sh%, Sv%, PDO

        Strength filter semantics:
          - season / season_state / strength passed in like other tables
          - When strength == 'EV' treat 5v5 + other even states (EV bucket) combined
          - When strength in ('PP','SH','5v5') use classified perspective from team POV
          - Otherwise if raw (e.g., '4v5') try to match directly
        """
        self.load()
        season_filter = kwargs.get('season','All')
        season_state_filter = kwargs.get('season_state','All')
        strength_filter = kwargs.get('strength','All')
        def _norm_multi(val) -> List[str]:
            if not val:
                return []
            if isinstance(val, str):
                return [v for v in val.split(',') if v]
            # assume list-like
            return [v for v in val if v]

        seasons_multi = _norm_multi(kwargs.get('seasons_multi'))
        strengths_multi = _norm_multi(kwargs.get('strengths_multi'))
        # We'll build per-team stats iterating once through rows and applying season/state filters up front
        rows = self.rows
        if seasons_multi and 'All' not in seasons_multi:
            rows = [r for r in rows if r.get('season') in seasons_multi]
        elif season_filter != 'All':
            rows = [r for r in rows if r.get('season') == season_filter]

        season_states_multi = _norm_multi(kwargs.get('season_states_multi'))
        if season_states_multi:
            rows = [r for r in rows if r.get('state') in season_states_multi]
        elif season_state_filter != 'All':
            rows = [r for r in rows if r.get('state') == season_state_filter]

        teams: Dict[str, Dict[str, Any]] = {}

        def ensure(team: str):
            def _display_single_or_all(multi_vals: List[str], fallback: str) -> str:
                vals = [v for v in (multi_vals or []) if v and v != 'All']
                if len(vals) == 1:
                    return vals[0]
                if len(vals) > 1:
                    return 'All'
                return fallback

            return teams.setdefault(team, {
                'Team': team,
                'Season': _display_single_or_all(seasons_multi, season_filter),
                'Season_State': _display_single_or_all(season_states_multi, season_state_filter),
                'Strength': _display_single_or_all(strengths_multi, strength_filter),
                'games': set(),
                'CF':0,'CA':0,'FF':0,'FA':0,'SF':0,'SA':0,'GF':0,'GA':0,
                'xGF':0.0,'xGA':0.0
            })

        for r in rows:
            team_for = r['team_for']
            team_against = r['team_against']
            gid = r['game_id']
            # Strength filtering per vantage team; we may need to know if row qualifies for team_for and team_against separately
            def _row_ok_for_strength(sf: str, v_team: str, is_for: bool) -> bool:
                return self._strength_group_match(r.get('strength',''), sf, v_team, is_for)

            def row_ok(v_team: str, is_for: bool) -> bool:
                if strengths_multi:
                    if 'All' in strengths_multi:
                        return True
                    return any(_row_ok_for_strength(sf, v_team, is_for) for sf in strengths_multi)
                return _row_ok_for_strength(strength_filter, v_team, is_for)
            # Team for side accumulation
            if team_for:
                if row_ok(team_for, True):
                    recf = ensure(team_for)
                    recf['games'].add(gid)
                    if r['is_corsi']:
                        recf['CF'] += 1
                    if r['is_fenwick']:
                        recf['FF'] += 1
                    if r['is_shot']:
                        recf['SF'] += 1
                    if r['is_goal']:
                        recf['GF'] += 1
                    xv = r.get('xG')
                    if xv not in (None, ''):
                        try:
                            recf['xGF'] += float(xv)
                        except Exception:
                            pass
            # Team against side accumulation (mirrored stats as Against for that team)
            if team_against:
                if row_ok(team_against, False):
                    reca = ensure(team_against)
                    reca['games'].add(gid)
                    if r['is_corsi']:
                        reca['CA'] += 1
                    if r['is_fenwick']:
                        reca['FA'] += 1
                    if r['is_shot']:
                        reca['SA'] += 1
                    if r['is_goal']:
                        reca['GA'] += 1
                    xv = r.get('xG')
                    if xv not in (None, ''):
                        try:
                            reca['xGA'] += float(xv)
                        except Exception:
                            pass

        out=[]
        for rec in teams.values():
            CF,CA,FF,FA,SF,SA,GF,GA = rec['CF'],rec['CA'],rec['FF'],rec['FA'],rec['SF'],rec['SA'],rec['GF'],rec['GA']
            cf_pct = self._pct(CF, CF+CA)
            ff_pct = self._pct(FF, FF+FA)
            sf_pct = self._pct(SF, SF+SA)
            gf_pct = self._pct(GF, GF+GA)
            sh_pct = round(GF/SF*100,1) if SF>0 else None
            sv_pct = round((1 - GA/SA)*100,1) if SA>0 else None
            pdo = round((sh_pct or 0)+(sv_pct or 0),1) if sh_pct is not None and sv_pct is not None else None
            xGF = round(rec.get('xGF', 0.0), 2)
            xGA = round(rec.get('xGA', 0.0), 2)
            xgf_pct = self._pct(xGF, xGF + xGA)
            out.append({
                'Team': rec['Team'],
                'team': rec['Team'],  # duplicate lowercase key for frontend consistency
                'Season': rec['Season'],
                'Season_State': rec['Season_State'],
                'Strength': rec['Strength'],
                'GP': len(rec['games']),
                'CF': CF,'CA': CA,'CF%': cf_pct,
                'FF': FF,'FA': FA,'FF%': ff_pct,
                'SF': SF,'SA': SA,'SF%': sf_pct,
                'GF': GF,'GA': GA,'GF%': gf_pct,
                'xGF': xGF,'xGA': xGA,'xGF%': xgf_pct,
                'Sh%': sh_pct,
                'Sv%': sv_pct,
                'PDO': pdo
            })
        # Sort: CF% desc then GF% desc then Team name
        out.sort(key=lambda r: (-(r['CF%'] if r['CF%'] is not None else -1), -(r['GF%'] if r['GF%'] is not None else -1), r['Team']))
        return out


report_store = ReportDataStore()