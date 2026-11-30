/**
 * PwhlShotPanel — Shared NHL-parity Shooting (Skaters) & Goaltending (Goalies) module
 * Frameless Aurora purple theme, blue-for-good (#6BB4F5) / red-for-bad (#F27D84),
 * zero emojis (SVGs only), interactive SVG zone heat map, high-DPI shot map,
 * Show Details filters + cross-filtering charts, Export PNG, and YouTube -7s/+3s
 * clip player with single-step clipLoadSeq auto-next guard.
 */
(function (global) {
  'use strict';

  const CLIP_PRE_SEC = 7;
  const CLIP_POST_SEC = 3;
  const SCORE_ORDER = ['-2+', '-1', '0', '1', '2+'];
  const STRENGTH_ORDER = ['5v5', 'PP', 'SH', 'Other'];
  const OUTCOME_ORDER = ['Block', 'Miss', 'On Net', 'Goal'];

  const SVG_ICONS = {
    sliders: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><line x1="4" y1="6" x2="20" y2="6"/><line x1="4" y1="12" x2="20" y2="12"/><line x1="4" y1="18" x2="20" y2="18"/><circle cx="9" cy="6" r="2" fill="currentColor"/><circle cx="15" cy="12" r="2" fill="currentColor"/><circle cx="11" cy="18" r="2" fill="currentColor"/></svg>',
    download: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>',
    play: '<svg viewBox="0 0 24 24" width="15" height="15" fill="currentColor" aria-hidden="true"><polygon points="6,4 20,12 6,20"/></svg>',
    prev: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><polyline points="15 18 9 12 15 6"/></svg>',
    next: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><polyline points="9 18 15 12 9 6"/></svg>',
    replay: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><polyline points="1 4 1 10 7 10"/><path d="M3.51 15a9 9 0 1 0 2.13-9.36L1 10"/></svg>',
  };

  let _zonesGeoCache = null;
  async function loadZonesGeoJson() {
    if (_zonesGeoCache) return _zonesGeoCache;
    try {
      const r = await fetch('/static/zones.json');
      if (!r.ok) throw new Error('zones.json fetch failed');
      _zonesGeoCache = await r.json();
    } catch (_) {
      _zonesGeoCache = { type: 'FeatureCollection', features: [] };
    }
    return _zonesGeoCache;
  }

  // Lazy-load YouTube IFrame Player API once globally
  let _ytApiPromise = null;
  function ensureYouTubeApi() {
    if (global.YT && global.YT.Player) return Promise.resolve(global.YT);
    if (_ytApiPromise) return _ytApiPromise;
    _ytApiPromise = new Promise((resolve) => {
      const prev = global.onYouTubeIframeAPIReady;
      global.onYouTubeIframeAPIReady = () => {
        if (typeof prev === 'function') {
          try { prev(); } catch (_) {}
        }
        resolve(global.YT);
      };
      if (!document.querySelector('script[src*="youtube.com/iframe_api"]')) {
        const s = document.createElement('script');
        s.src = 'https://www.youtube.com/iframe_api';
        document.head.appendChild(s);
      }
    });
    return _ytApiPromise;
  }

  function bucketStrength(str) {
    const s = String(str || '').trim();
    if (s === '5v5') return '5v5';
    if (s === '5v4' || s === '5v3' || s === '4v3') return 'PP';
    if (s === '4v5' || s === '3v5' || s === '3v4') return 'SH';
    return 'Other';
  }

  function bucketScoreState(raw) {
    const n = Number(raw);
    if (!Number.isFinite(n)) return '';
    if (n <= -2) return '-2+';
    if (n === -1) return '-1';
    if (n === 0) return '0';
    if (n === 1) return '1';
    return '2+';
  }

  function formatScoreBucketLabel(b) {
    if (b === '-2+') return 'Down 2+';
    if (b === '-1') return 'Down 1';
    if (b === '0') return 'Tied';
    if (b === '1') return 'Up 1';
    if (b === '2+') return 'Up 2+';
    return b;
  }

  function heatColorBlue(t) {
    if (t <= 0) return 'rgba(200,210,230,0.14)';
    const r = Math.round(200 - 142 * t);
    const g = Math.round(212 - 115 * t);
    const b = Math.round(250 - 15 * t);
    const a = 0.22 + 0.62 * t;
    return `rgba(${r},${g},${b},${a.toFixed(3)})`;
  }

  function escapeHtml(s) {
    return String(s == null ? '' : s)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function create(opts) {
    const mode = opts.mode === 'goalie' ? 'goalie' : 'skater';
    const isGoalie = mode === 'goalie';
    const root = opts.container;
    if (!root) throw new Error('PwhlShotPanel: container required');

    // Render panel skeleton inside container
    root.classList.add('ps-root');
    root.innerHTML = `
      <div class="ps-hd">
        <div class="ps-summary-wrap">
          <div class="ps-summary" data-role="summary"></div>
          <div class="ps-chips" data-role="chips" style="display:inline-flex;gap:0.4rem;flex-wrap:wrap;"></div>
        </div>
        <div class="ps-actions">
          <button type="button" class="ps-btn" data-role="btnDetails">${SVG_ICONS.sliders} <span>Show Details</span></button>
          <button type="button" class="ps-btn" data-role="btnExport">${SVG_ICONS.download} <span>Export PNG</span></button>
        </div>
      </div>

      <div class="ps-empty" data-role="empty">Loading ${isGoalie ? 'goaltending' : 'shooting'} data...</div>

      <div data-role="content" style="display:none;">
        <div class="ps-kpis">
          <div class="ps-kpi"><div class="lbl">${isGoalie ? 'SA' : 'Shots'}</div><div class="val" data-kpi="shots">0</div></div>
          <div class="ps-kpi"><div class="lbl">${isGoalie ? 'xGA' : 'xG'}</div><div class="val" data-kpi="xg">0.00</div></div>
          <div class="ps-kpi"><div class="lbl">${isGoalie ? 'GA' : 'Goals'}</div><div class="val" data-kpi="goals">0</div></div>
          <div class="ps-kpi"><div class="lbl">${isGoalie ? 'GSAx' : 'GAx'}</div><div class="val" data-kpi="diff">0.00</div></div>
          <div class="ps-kpi"><div class="lbl">${isGoalie ? 'Sv%' : 'Sh%'}</div><div class="val" data-kpi="pct">0.0%</div></div>
          <div class="ps-kpi"><div class="lbl">${isGoalie ? 'xSv%' : 'xSh%'}</div><div class="val" data-kpi="xpct">0.0%</div></div>
          <div class="ps-kpi"><div class="lbl">${isGoalie ? 'dSv%' : 'dSh%'}</div><div class="val" data-kpi="dpct">0.0%</div></div>
          <div class="ps-kpi"><div class="lbl">Shot Distance</div><div class="val" data-kpi="dist">-- ft</div></div>
        </div>

        <div class="ps-details" data-role="details">
          <div class="ps-details-filters">
            <label class="ps-detail-field">Opposing Team
              <select data-detail="opponent"><option value="">All teams</option></select>
            </label>
            <label class="ps-detail-field">Last Games
              <select data-detail="games">
                <option value="">All games</option>
                <option value="5">Last 5 games</option>
                <option value="10">Last 10 games</option>
                <option value="20">Last 20 games</option>
              </select>
            </label>
            <label class="ps-detail-field">Score State
              <select data-detail="scoreState"><option value="">All score states</option></select>
            </label>
          </div>
          <div class="ps-details-charts">
            <div class="ps-chart-box">
              <div class="ps-chart-head">
                <span>By Strength</span>
                <span class="ps-chart-hint">Click bar to filter</span>
              </div>
              <canvas class="ps-chart-canvas" data-chart="strength"></canvas>
            </div>
            <div class="ps-chart-box">
              <div class="ps-chart-head">
                <span>Shot Outcome</span>
                <span class="ps-chart-hint">Click slice to filter</span>
              </div>
              <canvas class="ps-chart-canvas" data-chart="outcome"></canvas>
            </div>
          </div>
        </div>

        <div class="ps-body">
          <div class="ps-left">
            <div class="ps-left-inner">
              <div class="ps-tbl-wrap">
                <table class="ps-tbl">
                  <thead>
                    <tr>
                      <th data-sort="name">${isGoalie ? 'Shooter' : 'Goalie'}</th>
                      <th class="num" data-sort="shots">${isGoalie ? 'SA' : 'Shots'}</th>
                      <th class="num" data-sort="xG">${isGoalie ? 'xGA' : 'xG'}</th>
                      <th class="num" data-sort="goals">${isGoalie ? 'GA' : 'Goals'}</th>
                      <th class="num" data-sort="diff">${isGoalie ? 'GSAx' : 'GAx'}</th>
                    </tr>
                  </thead>
                  <tbody data-role="tbody"></tbody>
                </table>
              </div>
              <div>
                <button type="button" class="ps-video-btn" data-role="btnVideo" disabled>
                  ${SVG_ICONS.play} <span data-role="btnVideoText">Video</span>
                </button>
              </div>
            </div>
          </div>

          <div class="ps-right">
            <div class="ps-seg-group" data-role="mapToggle">
              <button type="button" class="ps-seg-btn active" data-map="shot">Shot Map</button>
              <button type="button" class="ps-seg-btn" data-map="heat">Heat Map</button>
            </div>

            <div class="ps-rink-wrap" data-role="rinkWrap">
              <img src="/static/hockey-rink-half.png" alt="Offensive Zone Half Rink" data-role="rinkImg"/>
              <canvas class="ps-rink-canvas" data-role="shotCanvas"></canvas>
              <svg class="ps-heat-svg" data-role="heatSvg" viewBox="25 -42.5 75 85" preserveAspectRatio="xMidYMid meet" style="display:none;"></svg>
            </div>

            <div class="ps-seg-group" data-role="typeToggle">
              <button type="button" class="ps-seg-btn active" data-stype="all">All</button>
              ${isGoalie ? '' : '<button type="button" class="ps-seg-btn" data-stype="block">Blocked</button>'}
              <button type="button" class="ps-seg-btn" data-stype="shot">${isGoalie ? 'Saves' : 'On Net'}</button>
              <button type="button" class="ps-seg-btn" data-stype="goal">Goals</button>
            </div>

            <div class="ps-rink-legend" data-role="legend"></div>
          </div>
        </div>
      </div>
    `;

    // Floating tooltip & YouTube clip modal (once per page)
    let tooltipEl = document.getElementById('psFloatingTooltip');
    if (!tooltipEl) {
      tooltipEl = document.createElement('div');
      tooltipEl.id = 'psFloatingTooltip';
      tooltipEl.className = 'ps-tooltip';
      document.body.appendChild(tooltipEl);
    }

    let modalEl = document.getElementById('psVidOverlay');
    if (!modalEl) {
      modalEl = document.createElement('div');
      modalEl.id = 'psVidOverlay';
      modalEl.className = 'ps-vid-overlay';
      modalEl.innerHTML = `
        <div class="ps-vid-dialog" role="dialog" aria-modal="true" aria-label="Clip Video Player">
          <div class="ps-vid-hd">
            <div class="ps-vid-title" id="psVidTitle">Shot Clips</div>
            <div class="ps-vid-hd-right">
              <div class="ps-seg-group" id="psVidFilterGroup" style="display:none;">
                <button type="button" class="ps-seg-btn active" data-vfilter="all" style="padding:0.26rem 0.65rem;font-size:0.74rem;">All Clips</button>
                <button type="button" class="ps-seg-btn" data-vfilter="goals" style="padding:0.26rem 0.65rem;font-size:0.74rem;">Goals Only</button>
              </div>
              <button type="button" class="ps-vid-close" id="psVidClose" aria-label="Close">&times;</button>
            </div>
          </div>
          <div class="ps-vid-stage">
            <div id="psYtPlayerHost"></div>
          </div>
          <div class="ps-vid-ft">
            <div class="ps-vid-meta" id="psVidMeta">—</div>
            <div class="ps-vid-controls">
              <button type="button" class="ps-btn" id="psVidPrev" style="padding:0.36rem 0.65rem;">${SVG_ICONS.prev} Prev</button>
              <button type="button" class="ps-btn" id="psVidReplay" style="padding:0.36rem 0.65rem;">${SVG_ICONS.replay} Replay</button>
              <button type="button" class="ps-btn" id="psVidNext" style="padding:0.36rem 0.65rem;">Next ${SVG_ICONS.next}</button>
              <select class="ps-vid-select" id="psVidSelect" aria-label="Select clip"></select>
              <label class="ps-vid-auto">
                <input type="checkbox" id="psVidAutoNext" checked/> Auto-next
              </label>
            </div>
          </div>
        </div>
      `;
      document.body.appendChild(modalEl);
    }

    // Element refs
    const $ = (sel) => root.querySelector(sel);
    const summaryEl = $('[data-role="summary"]');
    const chipsEl = $('[data-role="chips"]');
    const btnDetails = $('[data-role="btnDetails"]');
    const btnExport = $('[data-role="btnExport"]');
    const emptyEl = $('[data-role="empty"]');
    const contentEl = $('[data-role="content"]');
    const tbodyEl = $('[data-role="tbody"]');
    const btnVideo = $('[data-role="btnVideo"]');
    const btnVideoText = $('[data-role="btnVideoText"]');
    const rinkWrap = $('[data-role="rinkWrap"]');
    const rinkImg = $('[data-role="rinkImg"]');
    const shotCanvas = $('[data-role="shotCanvas"]');
    const heatSvg = $('[data-role="heatSvg"]');
    const legendEl = $('[data-role="legend"]');
    const selOpponent = $('[data-detail="opponent"]');
    const selGames = $('[data-detail="games"]');
    const selScoreState = $('[data-detail="scoreState"]');
    const strengthChartCanvas = $('[data-chart="strength"]');
    const outcomeChartCanvas = $('[data-chart="outcome"]');

    // Panel state
    const state = {
      data: null,
      geo: null,
      slicerSummaryText: '',
      detailsVisible: false,
      mapMode: 'shot',       // 'shot' | 'heat'
      shotType: 'all',       // 'all' | 'block' | 'shot' | 'goal'
      activeOpponentPerson: null, // goalie name (skater mode) or shooter name (goalie mode)
      activeZone: null,
      sortKey: 'diff',
      sortDir: 'desc',
      detailFilters: { opponent: '', games: '', scoreState: '' },
      detailStrength: '',
      detailOutcome: '',
      shotPoints: [],
      strengthBars: [],
      outcomeSlices: [],
    };

    // ---------------- YouTube Clip Player (with clipLoadSeq anti-double-jump) ----------------
    const vid = {
      allClips: [],
      clips: [],
      filterMode: 'all',
      idx: 0,
      player: null,
      watchdog: null,
      loadSeq: 0,
      loadedAt: 0,
      hasPlayed: false,
      advancing: false,
    };

    function stopClipWatchdog() {
      if (vid.watchdog) {
        clearInterval(vid.watchdog);
        vid.watchdog = null;
      }
    }

    function advanceOrPauseClip(expectedSeq) {
      if (expectedSeq !== vid.loadSeq) return;
      if (vid.advancing) return;
      vid.advancing = true;
      stopClipWatchdog();
      const autoNext = document.getElementById('psVidAutoNext')?.checked;
      if (autoNext && vid.idx < vid.clips.length - 1) {
        loadClipAt(vid.idx + 1);
      } else {
        try { vid.player?.pauseVideo?.(); } catch (_) {}
      }
    }

    function startClipWatchdog(endSec, expectedSeq) {
      stopClipWatchdog();
      vid.watchdog = setInterval(() => {
        if (expectedSeq !== vid.loadSeq) { stopClipWatchdog(); return; }
        if (!vid.player || typeof vid.player.getCurrentTime !== 'function') return;
        let pState = -1;
        let cur = 0;
        try {
          pState = vid.player.getPlayerState();
          cur = Number(vid.player.getCurrentTime()) || 0;
        } catch (_) { return; }
        if (pState === 1 /* PLAYING */) {
          if (cur < endSec - 0.75 || (Date.now() - vid.loadedAt) > 1800) {
            vid.hasPlayed = true;
          }
          if (vid.hasPlayed && cur >= endSec) {
            advanceOrPauseClip(expectedSeq);
          }
        }
      }, 220);
    }

    function describeClip(c) {
      const parts = [];
      if (c.date) parts.push(c.date);
      if (c.period) parts.push(`P${c.period} ${c.timestamp || ''}`.trim());
      if (isGoalie) {
        parts.push(`${c.outcome === 'Goal' ? 'Goal Allowed' : c.outcome} vs ${c.shooter || 'Unknown'} (${c.opponentCode || ''})`);
      } else {
        parts.push(`${c.outcome} vs ${c.goalie || 'Empty Net'} (${c.opponentCode || ''})`);
      }
      if (c.strength) parts.push(c.strength);
      if (c.xG != null) parts.push(`xG ${Number(c.xG).toFixed(2)}`);
      return parts.join(' • ');
    }

    function updateClipUi() {
      const c = vid.clips[vid.idx];
      const metaEl = document.getElementById('psVidMeta');
      const prevBtn = document.getElementById('psVidPrev');
      const nextBtn = document.getElementById('psVidNext');
      const selEl = document.getElementById('psVidSelect');
      if (metaEl) {
        metaEl.textContent = c ? `Clip ${vid.idx + 1} / ${vid.clips.length} — ${describeClip(c)}` : 'No clips available';
      }
      if (prevBtn) prevBtn.disabled = vid.idx <= 0;
      if (nextBtn) nextBtn.disabled = vid.idx >= vid.clips.length - 1;
      if (selEl) selEl.value = String(vid.idx);
    }

    async function loadClipAt(index) {
      if (!vid.clips.length) return;
      vid.idx = Math.max(0, Math.min(index, vid.clips.length - 1));
      const c = vid.clips[vid.idx];
      const seq = ++vid.loadSeq;
      vid.loadedAt = Date.now();
      vid.hasPlayed = false;
      vid.advancing = false;
      stopClipWatchdog();
      updateClipUi();

      const t = Number(c.videoTime) || 0;
      const startSec = Math.max(0, Math.floor(t - CLIP_PRE_SEC));
      const endSec = Math.max(startSec + 4, Math.ceil(t + CLIP_POST_SEC));

      const YT = await ensureYouTubeApi();
      if (seq !== vid.loadSeq) return;

      if (!vid.player) {
        vid.player = new YT.Player('psYtPlayerHost', {
          videoId: c.videoId,
          playerVars: {
            autoplay: 1,
            rel: 0,
            modestbranding: 1,
            playsinline: 1,
            start: startSec,
            end: endSec,
          },
          events: {
            onReady: (ev) => {
              if (seq !== vid.loadSeq) return;
              try { ev.target.playVideo(); } catch (_) {}
              startClipWatchdog(endSec, seq);
            },
            onStateChange: (ev) => {
              const curSeq = vid.loadSeq;
              if (ev.data === YT.PlayerState.PLAYING) {
                let cur = 0;
                try { cur = Number(ev.target.getCurrentTime()) || 0; } catch (_) {}
                const activeClip = vid.clips[vid.idx];
                const activeEnd = activeClip ? Math.max(Math.max(0, Math.floor(activeClip.videoTime - CLIP_PRE_SEC)) + 4, Math.ceil(activeClip.videoTime + CLIP_POST_SEC)) : endSec;
                if (cur < activeEnd - 0.75 || (Date.now() - vid.loadedAt) > 1800) {
                  vid.hasPlayed = true;
                }
              } else if (ev.data === YT.PlayerState.ENDED) {
                if (vid.hasPlayed && (Date.now() - vid.loadedAt) > 900) {
                  advanceOrPauseClip(curSeq);
                }
              }
            },
          },
        });
      } else {
        try {
          vid.player.loadVideoById({
            videoId: c.videoId,
            startSeconds: startSec,
            endSeconds: endSec,
          });
        } catch (_) {}
        startClipWatchdog(endSec, seq);
      }
    }

    function rebuildClipSelect() {
      const selEl = document.getElementById('psVidSelect');
      if (!selEl) return;
      selEl.innerHTML = '';
      vid.clips.forEach((c, i) => {
        const opt = document.createElement('option');
        opt.value = String(i);
        opt.textContent = `${i + 1}. ${c.date || ''} ${c.outcome} vs ${isGoalie ? (c.shooter || 'Unknown') : (c.goalie || 'Empty Net')}`;
        selEl.appendChild(opt);
      });
    }

    function openVideoModal(clips, startIndex = 0) {
      if (!clips || !clips.length) return;
      vid.allClips = clips.slice();
      vid.filterMode = 'all';
      vid.clips = clips.slice();
      const titleEl = document.getElementById('psVidTitle');
      if (titleEl) {
        titleEl.textContent = `${state.data?.player || 'Player'} — ${isGoalie ? 'Goaltending Clips' : 'Shooting Clips'}`;
      }
      const hasGoals = clips.some((c) => c.goal === 1);
      const hasNonGoals = clips.some((c) => c.goal !== 1);
      const fg = document.getElementById('psVidFilterGroup');
      if (fg) {
        fg.style.display = (hasGoals && hasNonGoals) ? '' : 'none';
        fg.querySelectorAll('.ps-seg-btn').forEach((b) => b.classList.toggle('active', b.dataset.vfilter === 'all'));
      }
      rebuildClipSelect();
      modalEl.classList.add('open');
      loadClipAt(startIndex);
    }

    function closeVideoModal() {
      vid.loadSeq++;
      stopClipWatchdog();
      try { vid.player?.pauseVideo?.(); } catch (_) {}
      modalEl.classList.remove('open');
    }

    // Bind global modal events once
    if (!modalEl._bound) {
      modalEl._bound = true;
      document.getElementById('psVidClose')?.addEventListener('click', closeVideoModal);
      modalEl.addEventListener('click', (e) => { if (e.target === modalEl) closeVideoModal(); });
      document.getElementById('psVidPrev')?.addEventListener('click', () => loadClipAt(vid.idx - 1));
      document.getElementById('psVidNext')?.addEventListener('click', () => loadClipAt(vid.idx + 1));
      document.getElementById('psVidReplay')?.addEventListener('click', () => loadClipAt(vid.idx));
      document.getElementById('psVidSelect')?.addEventListener('change', (e) => loadClipAt(Number(e.target.value) || 0));
      document.getElementById('psVidFilterGroup')?.addEventListener('click', (e) => {
        const btn = e.target.closest('.ps-seg-btn');
        if (!btn) return;
        const modeVal = btn.dataset.vfilter || 'all';
        vid.filterMode = modeVal;
        document.querySelectorAll('#psVidFilterGroup .ps-seg-btn').forEach((b) => b.classList.toggle('active', b === btn));
        vid.clips = modeVal === 'goals' ? vid.allClips.filter((c) => c.goal === 1) : vid.allClips.slice();
        rebuildClipSelect();
        loadClipAt(0);
      });
      document.addEventListener('keydown', (e) => {
        if (!modalEl.classList.contains('open')) return;
        if (e.key === 'Escape') closeVideoModal();
        else if (e.key === 'ArrowLeft') loadClipAt(vid.idx - 1);
        else if (e.key === 'ArrowRight') loadClipAt(vid.idx + 1);
      });
    }

    // ---------------- Filtering Pipeline (NHL parity) ----------------
    function getRecentGameIds(evts, nStr) {
      const n = Number(nStr);
      if (!n || !Number.isFinite(n)) return null;
      const byGame = new Map();
      for (const e of evts) {
        const gid = e.gameId;
        if (gid == null) continue;
        const prev = byGame.get(gid) || '';
        if ((e.date || '') >= prev) byGame.set(gid, e.date || '');
      }
      const sorted = Array.from(byGame.entries()).sort((a, b) => String(b[1]).localeCompare(String(a[1])) || (Number(b[0]) - Number(a[0])));
      return new Set(sorted.slice(0, n).map(([gid]) => gid));
    }

    function getEvents(filterOpts = {}) {
      if (!state.data || !Array.isArray(state.data.events)) return [];
      let evts = state.data.events.slice();
      if (isGoalie) {
        evts = evts.filter((e) => e.outcome !== 'Block' && e.event !== 'Block');
      }

      if (!filterOpts.ignorePerson && state.activeOpponentPerson) {
        evts = evts.filter((e) => {
          const nm = isGoalie ? (e.shooter || 'Unknown') : (e.goalie || 'Empty Net');
          return nm === state.activeOpponentPerson;
        });
      }
      if (!filterOpts.ignoreZone && state.activeZone) {
        evts = evts.filter((e) => e.boxId === state.activeZone);
      }

      if (state.detailsVisible && !filterOpts.ignoreDetails) {
        if (state.detailFilters.games) {
          const recIds = getRecentGameIds(evts, state.detailFilters.games);
          if (recIds && recIds.size) evts = evts.filter((e) => recIds.has(e.gameId));
        }
        if (state.detailFilters.opponent) {
          evts = evts.filter((e) => (e.opponent || '') === state.detailFilters.opponent);
        }
        if (state.detailFilters.scoreState) {
          evts = evts.filter((e) => bucketScoreState(e.scoreState) === state.detailFilters.scoreState);
        }
        if (!filterOpts.ignoreDetailStrength && state.detailStrength) {
          evts = evts.filter((e) => bucketStrength(e.strength) === state.detailStrength);
        }
        if (!filterOpts.ignoreDetailOutcome && state.detailOutcome) {
          evts = evts.filter((e) => e.outcome === state.detailOutcome);
        }
      }

      if (!filterOpts.ignoreShotType) {
        if (state.shotType === 'goal') evts = evts.filter((e) => e.outcome === 'Goal');
        else if (state.shotType === 'shot') evts = evts.filter((e) => e.outcome === 'On Net');
        else if (state.shotType === 'block') evts = evts.filter((e) => e.outcome === 'Block');
        else if (state.shotType === 'miss') evts = evts.filter((e) => e.outcome === 'Miss');
      }

      return evts;
    }

    // ---------------- Populate Detail Controls ----------------
    function populateDetailControls() {
      const base = getEvents({ ignoreDetails: true, ignoreShotType: true });
      const opps = Array.from(new Set(base.map((e) => e.opponent).filter(Boolean))).sort((a, b) => a.localeCompare(b));
      const curOpp = state.detailFilters.opponent;
      selOpponent.innerHTML = '<option value="">All teams</option>';
      for (const o of opps) {
        const opt = document.createElement('option');
        opt.value = o;
        opt.textContent = o;
        selOpponent.appendChild(opt);
      }
      state.detailFilters.opponent = opps.includes(curOpp) ? curOpp : '';
      selOpponent.value = state.detailFilters.opponent;

      const scores = SCORE_ORDER.filter((b) => base.some((e) => bucketScoreState(e.scoreState) === b));
      const curSc = state.detailFilters.scoreState;
      selScoreState.innerHTML = '<option value="">All score states</option>';
      for (const b of scores) {
        const opt = document.createElement('option');
        opt.value = b;
        opt.textContent = formatScoreBucketLabel(b);
        selScoreState.appendChild(opt);
      }
      state.detailFilters.scoreState = scores.includes(curSc) ? curSc : '';
      selScoreState.value = state.detailFilters.scoreState;
    }

    // ---------------- Summary & Active Filter Chips ----------------
    function renderSummaryAndChips() {
      summaryEl.textContent = state.slicerSummaryText || '';
      chipsEl.innerHTML = '';
      const addChip = (label, onClear) => {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'ps-chip';
        btn.innerHTML = `${escapeHtml(label)} <span aria-hidden="true">&times;</span>`;
        btn.addEventListener('click', () => { onClear(); renderFull(); });
        chipsEl.appendChild(btn);
      };
      if (state.activeOpponentPerson) {
        addChip(`${isGoalie ? 'Shooter' : 'Goalie'}: ${state.activeOpponentPerson}`, () => { state.activeOpponentPerson = null; });
      }
      if (state.activeZone) {
        addChip(`Zone: ${state.activeZone}`, () => { state.activeZone = null; });
      }
      if (state.detailsVisible) {
        if (state.detailFilters.opponent) addChip(`Opp: ${state.detailFilters.opponent}`, () => { state.detailFilters.opponent = ''; selOpponent.value = ''; });
        if (state.detailFilters.games) addChip(`Last ${state.detailFilters.games}G`, () => { state.detailFilters.games = ''; selGames.value = ''; });
        if (state.detailFilters.scoreState) addChip(`Score: ${formatScoreBucketLabel(state.detailFilters.scoreState)}`, () => { state.detailFilters.scoreState = ''; selScoreState.value = ''; });
        if (state.detailStrength) addChip(`Strength: ${state.detailStrength}`, () => { state.detailStrength = ''; });
        if (state.detailOutcome) addChip(`Outcome: ${state.detailOutcome}`, () => { state.detailOutcome = ''; });
      }
    }

    // ---------------- 8-KPI Strip ----------------
    function computeKpis(evts) {
      // Match PWHL/NHL SOG stats (Shot + Goal) unless user explicitly selected Blocked/Missed
      const onlyNonSog = (state.shotType === 'block' || state.shotType === 'miss' || (state.detailsVisible && (state.detailOutcome === 'Block' || state.detailOutcome === 'Miss')));
      const kpiEvts = onlyNonSog ? evts : evts.filter((e) => e.shot === 1);
      let shots = 0, xg = 0, goals = 0, distSum = 0, distCnt = 0;
      for (const e of kpiEvts) {
        shots++;
        xg += Number(e.xG) || 0;
        if (e.goal) goals++;
        if (e.shotDistance != null && Number.isFinite(Number(e.shotDistance))) {
          distSum += Number(e.shotDistance);
          distCnt++;
        }
      }
      const pct = shots ? (isGoalie ? ((shots - goals) / shots * 100) : (goals / shots * 100)) : 0;
      const xpct = shots ? (isGoalie ? ((shots - xg) / shots * 100) : (xg / shots * 100)) : 0;
      const diff = isGoalie ? (xg - goals) : (goals - xg);
      const dpct = pct - xpct;
      return {
        shots,
        xg,
        goals,
        diff,
        pct,
        xpct,
        dpct,
        dist: distCnt ? (distSum / distCnt) : null,
      };
    }

    function renderKpis() {
      const evts = getEvents();
      const k = computeKpis(evts);
      const setVal = (key, txt, cls) => {
        const el = root.querySelector(`[data-kpi="${key}"]`);
        if (el) {
          el.textContent = txt;
          el.className = 'val' + (cls ? ' ' + cls : '');
        }
      };
      setVal('shots', String(k.shots));
      setVal('xg', k.xg.toFixed(2));
      setVal('goals', String(k.goals));
      setVal('diff', (k.diff >= 0 ? '+' : '') + k.diff.toFixed(2), k.diff >= 0 ? 'pos' : 'neg');
      setVal('pct', k.pct.toFixed(1) + '%');
      setVal('xpct', k.xpct.toFixed(1) + '%');
      setVal('dpct', (k.dpct >= 0 ? '+' : '') + k.dpct.toFixed(1) + '%', k.dpct >= 0 ? 'pos' : 'neg');
      setVal('dist', k.dist == null ? '-- ft' : `${k.dist.toFixed(1)} ft`);
    }

    // ---------------- Breakdown Table (Goalies Faced / Shooters Faced) ----------------
    function renderTable() {
      const evts = getEvents({ ignorePerson: true });
      const onlyNonSog = (state.shotType === 'block' || state.shotType === 'miss' || (state.detailsVisible && (state.detailOutcome === 'Block' || state.detailOutcome === 'Miss')));
      const tblEvts = onlyNonSog ? evts : evts.filter((e) => e.shot === 1);

      const agg = new Map();
      for (const e of tblEvts) {
        const nm = isGoalie ? (e.shooter || 'Unknown') : (e.goalie || 'Empty Net');
        if (!nm) continue;
        let rec = agg.get(nm);
        if (!rec) {
          rec = { name: nm, shots: 0, xG: 0, goals: 0 };
          agg.set(nm, rec);
        }
        rec.shots++;
        rec.xG += Number(e.xG) || 0;
        if (e.goal) rec.goals++;
      }

      const rows = Array.from(agg.values()).map((r) => ({
        ...r,
        xG: Math.round(r.xG * 100) / 100,
        diff: Math.round((isGoalie ? (r.xG - r.goals) : (r.goals - r.xG)) * 100) / 100,
      }));

      // Update sort header indicators
      root.querySelectorAll('.ps-tbl thead th[data-sort]').forEach((th) => {
        const base = th.dataset.base || th.textContent.replace(/[\s▲▼]+$/, '').trim();
        th.dataset.base = base;
        if (th.dataset.sort === state.sortKey) {
          th.textContent = base + (state.sortDir === 'desc' ? ' ▼' : ' ▲');
        } else {
          th.textContent = base;
        }
      });

      const dir = state.sortDir === 'desc' ? -1 : 1;
      rows.sort((a, b) => {
        const k = state.sortKey;
        if (k === 'name') return a.name.localeCompare(b.name) * dir;
        if (a[k] !== b[k]) return (a[k] - b[k]) * dir;
        return (b.shots - a.shots) || a.name.localeCompare(b.name);
      });

      tbodyEl.innerHTML = '';
      if (!rows.length) {
        tbodyEl.innerHTML = '<tr><td colspan="5" style="text-align:center;color:var(--ink-muted);padding:1.5rem 0.5rem;">No matching shots</td></tr>';
        return;
      }

      for (const r of rows) {
        const tr = document.createElement('tr');
        if (state.activeOpponentPerson === r.name) tr.classList.add('active');
        const diffCls = r.diff >= 0 ? 'ps-pos' : 'ps-neg';
        const diffStr = (r.diff >= 0 ? '+' : '') + r.diff.toFixed(2);
        tr.innerHTML = `
          <td title="${escapeHtml(r.name)}">${escapeHtml(r.name)}</td>
          <td class="num">${r.shots}</td>
          <td class="num">${r.xG.toFixed(2)}</td>
          <td class="num">${r.goals}</td>
          <td class="num"><span class="${diffCls}" style="font-weight:700;">${diffStr}</span></td>
        `;
        tr.addEventListener('click', () => {
          state.activeOpponentPerson = (state.activeOpponentPerson === r.name) ? null : r.name;
          renderFull();
        });
        tbodyEl.appendChild(tr);
      }
    }

    // ---------------- Video Button ----------------
    function getVideoEvents() {
      return getEvents().filter((e) => e.videoId && e.videoTime != null);
    }

    function updateVideoBtn() {
      const clips = getVideoEvents();
      btnVideo.disabled = clips.length === 0;
      const goalsCnt = clips.filter((c) => c.goal === 1).length;
      if (clips.length === 0) {
        btnVideoText.textContent = 'Video (No 2025/26 clips)';
      } else if (state.shotType === 'goal') {
        btnVideoText.textContent = `Watch Goal Clips (${clips.length})`;
      } else if (goalsCnt > 0 && goalsCnt < clips.length) {
        btnVideoText.textContent = `Watch Video Clips (${clips.length} • ${goalsCnt} ${goalsCnt === 1 ? 'Goal' : 'Goals'})`;
      } else {
        btnVideoText.textContent = `Watch Video Clips (${clips.length})`;
      }
    }

    // ---------------- Visuals: Shot Map & Heat Map ----------------
    function renderLegend() {
      if (state.mapMode === 'heat') {
        legendEl.innerHTML = `
          <span class="ps-legend-item">Click any zone to filter KPIs, table &amp; video clips</span>
        `;
        return;
      }
      const goalCol = isGoalie ? '#F27D84' : '#6BB4F5';
      const goalLbl = isGoalie ? 'Goal Allowed' : 'Goal';
      const shotCol = isGoalie ? '#6BB4F5' : '#D5CCFF';
      const shotLbl = isGoalie ? 'Save' : 'On Net';
      const blockLegendHtml = isGoalie ? '' : `
        <span class="ps-legend-item">
          <svg width="12" height="12" viewBox="0 0 12 12"><rect x="2.5" y="2.5" width="7" height="7" fill="none" stroke="#94A3B8" stroke-width="1.5"/></svg>
          Blocked
        </span>`;
      legendEl.innerHTML = `
        <span class="ps-legend-item">
          <svg width="12" height="12" viewBox="0 0 12 12"><polygon points="6,1 1,10.5 11,10.5" fill="${goalCol}" stroke="#ffffff" stroke-width="1"/></svg>
          ${goalLbl}
        </span>
        <span class="ps-legend-item">
          <svg width="12" height="12" viewBox="0 0 12 12"><circle cx="6" cy="6" r="4" fill="${shotCol}" fill-opacity="0.82" stroke="#0B0624" stroke-width="0.9"/></svg>
          ${shotLbl}
        </span>
        ${blockLegendHtml}
      `;
    }

    function renderShotMap() {
      const rect = rinkWrap.getBoundingClientRect();
      const W = rect.width || 460;
      const H = rect.height || 520;
      const dpr = Math.min(2, window.devicePixelRatio || 1);
      shotCanvas.width = Math.round(W * dpr);
      shotCanvas.height = Math.round(H * dpr);
      const ctx = shotCanvas.getContext('2d');
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, W, H);

      const evts = getEvents();
      const xMin = 25, xMax = 100, yMin = -42.5, yMax = 42.5;
      const scale = Math.min(W / (xMax - xMin), H / (yMax - yMin));
      const offX = (W - (xMax - xMin) * scale) / 2;
      const offY = (H - (yMax - yMin) * scale) / 2;
      const toPx = (x, y) => [offX + (x - xMin) * scale, offY + (yMax - y) * scale];

      const points = [];
      // Draw blocks first, then saves/shots, then goals on top
      const ordered = evts.slice().sort((a, b) => {
        const rank = (e) => e.outcome === 'Goal' ? 3 : (e.outcome === 'On Net' ? 2 : 1);
        return rank(a) - rank(b);
      });

      for (const e of ordered) {
        if (e.x == null || e.y == null) continue;
        const x = Number(e.x), y = Number(e.y);
        if (!Number.isFinite(x) || !Number.isFinite(y)) continue;
        if (x < xMin || x > xMax || y < yMin || y > yMax) continue;
        const [cx, cy] = toPx(x, y);
        ctx.save();
        if (e.outcome === 'Goal') {
          const s = 9.5;
          ctx.beginPath();
          ctx.moveTo(cx, cy - s);
          ctx.lineTo(cx - s * 0.92, cy + s * 0.72);
          ctx.lineTo(cx + s * 0.92, cy + s * 0.72);
          ctx.closePath();
          ctx.fillStyle = isGoalie ? '#F27D84' : '#6BB4F5';
          ctx.fill();
          ctx.lineWidth = 1.8;
          ctx.strokeStyle = '#ffffff';
          ctx.stroke();
        } else if (e.outcome === 'On Net') {
          ctx.beginPath();
          ctx.arc(cx, cy, 6.0, 0, Math.PI * 2);
          ctx.fillStyle = isGoalie ? 'rgba(107, 180, 245, 0.78)' : 'rgba(213, 204, 255, 0.78)';
          ctx.fill();
          ctx.lineWidth = 1.2;
          ctx.strokeStyle = 'rgba(11, 6, 36, 0.65)';
          ctx.stroke();
        } else {
          ctx.strokeStyle = 'rgba(148, 163, 184, 0.72)';
          ctx.lineWidth = 1.7;
          ctx.strokeRect(cx - 4.8, cy - 4.8, 9.6, 9.6);
        }
        ctx.restore();
        points.push({ cx, cy, r: 11, event: e });
      }
      state.shotPoints = points;
    }

    function renderHeatMap() {
      heatSvg.innerHTML = '';
      if (!state.geo) return;
      const heatEvts = getEvents({ ignoreZone: true });
      const counts = {};
      for (const e of heatEvts) {
        if (!e.boxId) continue;
        counts[e.boxId] = (counts[e.boxId] || 0) + 1;
      }
      const vals = Object.values(counts);
      const maxVal = Math.max(...vals, 1);

      const features = (state.geo.features || []).filter((f) => {
        const id = f.id || f.properties?.id || '';
        return id.startsWith('O');
      });

      for (const f of features) {
        const id = f.id || f.properties?.id || '';
        const coords = f.geometry?.coordinates?.[0];
        if (!coords) continue;
        const count = counts[id] || 0;
        const intensity = count / maxVal;
        const color = heatColorBlue(intensity);

        const poly = document.createElementNS('http://www.w3.org/2000/svg', 'polygon');
        poly.setAttribute('points', coords.map(([x, y]) => `${x},${-y}`).join(' '));
        poly.setAttribute('fill', color);
        poly.dataset.zoneId = id;
        if (state.activeZone === id) poly.classList.add('zone-selected');
        poly.addEventListener('click', () => {
          state.activeZone = (state.activeZone === id) ? null : id;
          renderFull();
        });
        heatSvg.appendChild(poly);

        // Label placement (exact NHL corner centroid adjustment)
        const xs = coords.map((c) => c[0]);
        const ys = coords.map((c) => c[1]);
        let cx, cy;
        if (id === 'O04' || id === 'O10') {
          cx = xs.reduce((a, b) => a + b, 0) / xs.length;
          cy = ys.reduce((a, b) => a + b, 0) / ys.length;
        } else {
          cx = (Math.min(...xs) + Math.max(...xs)) / 2;
          cy = (Math.min(...ys) + Math.max(...ys)) / 2;
        }
        if (Math.max(...xs) >= 99) cx = Math.min(cx, 92);
        if (Math.min(...ys) <= -41) cy = Math.max(cy, -38);
        if (Math.max(...ys) >= 41) cy = Math.min(cy, 38);

        const text = document.createElementNS('http://www.w3.org/2000/svg', 'text');
        text.setAttribute('x', cx);
        text.setAttribute('y', -cy);
        text.setAttribute('class', 'ps-zone-label' + (intensity > 0.58 ? ' on-dark' : ''));
        text.textContent = String(count);
        heatSvg.appendChild(text);
      }
    }

    function renderVisuals() {
      shotCanvas.style.display = state.mapMode === 'shot' ? '' : 'none';
      heatSvg.style.display = state.mapMode === 'heat' ? '' : 'none';
      renderLegend();
      if (state.mapMode === 'shot') renderShotMap();
      else renderHeatMap();
    }

    // ---------------- Detail Mini Charts (Custom Retina Canvas, Zero CDN deps) ----------------
    function renderDetailCharts() {
      if (!state.detailsVisible) return;
      renderStrengthBarChart();
      renderOutcomeDonutChart();
    }

    function renderStrengthBarChart() {
      const rect = strengthChartCanvas.getBoundingClientRect();
      const W = rect.width || 320;
      const H = rect.height || 185;
      const dpr = Math.min(2, window.devicePixelRatio || 1);
      strengthChartCanvas.width = Math.round(W * dpr);
      strengthChartCanvas.height = Math.round(H * dpr);
      const ctx = strengthChartCanvas.getContext('2d');
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, W, H);

      const evts = getEvents({ ignoreDetailStrength: true });
      const counts = {};
      for (const k of STRENGTH_ORDER) counts[k] = 0;
      for (const e of evts) counts[bucketStrength(e.strength)]++;
      const maxV = Math.max(...Object.values(counts), 1);

      const pad = { l: 34, r: 12, t: 18, b: 28 };
      const plotW = W - pad.l - pad.r;
      const plotH = H - pad.t - pad.b;

      // Subtle horizontal grid
      ctx.strokeStyle = 'rgba(167, 148, 255, 0.12)';
      ctx.lineWidth = 1;
      for (let i = 0; i <= 3; i++) {
        const py = pad.t + plotH * (1 - i / 3);
        ctx.beginPath(); ctx.moveTo(pad.l, py); ctx.lineTo(W - pad.r, py); ctx.stroke();
        ctx.fillStyle = 'rgba(203, 198, 232, 0.65)';
        ctx.font = '10px Inter, system-ui, sans-serif';
        ctx.textAlign = 'right';
        ctx.textBaseline = 'middle';
        ctx.fillText(String(Math.round(maxV * i / 3)), pad.l - 6, py);
      }

      const slotW = plotW / STRENGTH_ORDER.length;
      const barW = Math.min(46, slotW * 0.56);
      const hitBars = [];

      STRENGTH_ORDER.forEach((lbl, idx) => {
        const v = counts[lbl] || 0;
        const bh = (v / maxV) * plotH;
        const bx = pad.l + slotW * idx + (slotW - barW) / 2;
        const by = pad.t + plotH - bh;
        const isSel = state.detailStrength === lbl;
        ctx.fillStyle = isSel ? 'rgba(107, 180, 245, 0.95)' : 'rgba(107, 180, 245, 0.42)';
        ctx.strokeStyle = isSel ? '#6BB4F5' : 'rgba(107, 180, 245, 0.72)';
        ctx.lineWidth = 1.2;
        ctx.beginPath();
        ctx.roundRect(bx, by, barW, Math.max(1, bh), [6, 6, 0, 0]);
        ctx.fill();
        ctx.stroke();

        // Value label
        ctx.fillStyle = '#EAE4FF';
        ctx.font = '700 11px Inter, system-ui, sans-serif';
        ctx.textAlign = 'center';
        ctx.textBaseline = 'bottom';
        ctx.fillText(String(v), bx + barW / 2, Math.max(12, by - 3));

        // X label
        ctx.fillStyle = isSel ? '#ffffff' : 'rgba(203, 198, 232, 0.85)';
        ctx.font = '600 11px Inter, system-ui, sans-serif';
        ctx.textBaseline = 'top';
        ctx.fillText(lbl, bx + barW / 2, pad.t + plotH + 8);

        hitBars.push({ label: lbl, x: bx - 6, y: pad.t, w: barW + 12, h: plotH + 22 });
      });
      state.strengthBars = hitBars;
    }

    function renderOutcomeDonutChart() {
      const rect = outcomeChartCanvas.getBoundingClientRect();
      const W = rect.width || 320;
      const H = rect.height || 185;
      const dpr = Math.min(2, window.devicePixelRatio || 1);
      outcomeChartCanvas.width = Math.round(W * dpr);
      outcomeChartCanvas.height = Math.round(H * dpr);
      const ctx = outcomeChartCanvas.getContext('2d');
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, W, H);

      const evts = getEvents({ ignoreDetailOutcome: true, ignoreShotType: true });
      const palette = {
        Block: '#94A3B8',
        Miss: '#F59E0B',
        'On Net': isGoalie ? '#6BB4F5' : '#9B82FF',
        Goal: isGoalie ? '#F27D84' : '#6BB4F5',
      };
      const outcomeList = isGoalie ? OUTCOME_ORDER.filter((lbl) => lbl !== 'Block') : OUTCOME_ORDER;
      const items = outcomeList.map((lbl) => ({
        label: lbl,
        displayLabel: (isGoalie && lbl === 'On Net') ? 'Save' : lbl,
        count: evts.filter((e) => e.outcome === lbl).length,
        color: palette[lbl],
      })).filter((it) => it.count > 0);

      const total = items.reduce((s, it) => s + it.count, 0);
      const cx = Math.min(W * 0.34, 115);
      const cy = H / 2;
      const outerR = Math.min(cx - 14, H * 0.43);
      const innerR = outerR * 0.56;

      const slices = [];
      let ang = -Math.PI / 2;
      if (total > 0) {
        for (const it of items) {
          const sweep = (it.count / total) * Math.PI * 2;
          const isSel = state.detailOutcome === it.label;
          const rOut = isSel ? outerR + 4 : outerR;
          ctx.beginPath();
          ctx.arc(cx, cy, rOut, ang, ang + sweep);
          ctx.arc(cx, cy, innerR, ang + sweep, ang, true);
          ctx.closePath();
          ctx.fillStyle = it.color;
          ctx.globalAlpha = (!state.detailOutcome || isSel) ? 0.92 : 0.35;
          ctx.fill();
          ctx.globalAlpha = 1;
          ctx.strokeStyle = '#0B0624';
          ctx.lineWidth = 1.5;
          ctx.stroke();
          slices.push({ label: it.label, start: ang, end: ang + sweep, cx, cy, innerR, outerR: rOut });
          ang += sweep;
        }
      }

      // Center total
      ctx.fillStyle = '#ffffff';
      ctx.font = '800 16px Inter, system-ui, sans-serif';
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      ctx.fillText(String(total), cx, cy - 5);
      ctx.fillStyle = 'rgba(203, 198, 232, 0.72)';
      ctx.font = '600 10px Inter, system-ui, sans-serif';
      ctx.fillText('ATTEMPTS', cx, cy + 11);

      // Right legend (clickable too)
      const lx = cx + outerR + 24;
      const startY = Math.max(22, cy - (items.length * 24) / 2);
      items.forEach((it, idx) => {
        const ly = startY + idx * 26;
        const isSel = state.detailOutcome === it.label;
        ctx.fillStyle = it.color;
        ctx.beginPath();
        ctx.roundRect(lx, ly - 5, 11, 11, 3);
        ctx.fill();
        ctx.fillStyle = isSel ? '#ffffff' : '#DCD6F7';
        ctx.font = (isSel ? '700' : '500') + ' 12px Inter, system-ui, sans-serif';
        ctx.textAlign = 'left';
        ctx.textBaseline = 'middle';
        const pct = total ? ((it.count / total) * 100).toFixed(0) : '0';
        ctx.fillText(`${it.displayLabel || it.label}: ${it.count} (${pct}%)`, lx + 17, ly + 1);
        slices.push({ label: it.label, box: { x: lx - 4, y: ly - 10, w: W - lx, h: 22 } });
      });

      state.outcomeSlices = slices;
    }

    // ---------------- Export PNG (Frameless Dark-Purple Card) ----------------
    async function exportPng() {
      if (!state.data) return;
      const W = 1280, H = 980;
      const c = document.createElement('canvas');
      c.width = W; c.height = H;
      const ctx = c.getContext('2d');

      // Deep Aurora purple background gradient
      const bg = ctx.createLinearGradient(0, 0, W, H);
      bg.addColorStop(0, '#140B3B');
      bg.addColorStop(1, '#0A0520');
      ctx.fillStyle = bg;
      ctx.fillRect(0, 0, W, H);

      // Header: headshot + name + meta + slicer summary
      const prof = state.data.profile || {};
      const avatarEl = document.getElementById('playerAvatar');
      if (avatarEl && avatarEl.complete && avatarEl.naturalWidth > 0) {
        ctx.save();
        ctx.beginPath();
        ctx.arc(94, 84, 52, 0, Math.PI * 2);
        ctx.clip();
        ctx.drawImage(avatarEl, 42, 32, 104, 104);
        ctx.restore();
        ctx.strokeStyle = 'rgba(185, 167, 255, 0.45)';
        ctx.lineWidth = 3;
        ctx.beginPath(); ctx.arc(94, 84, 52, 0, Math.PI * 2); ctx.stroke();
      }

      ctx.fillStyle = '#ffffff';
      ctx.font = '800 38px Inter, system-ui, sans-serif';
      ctx.textAlign = 'left';
      ctx.fillText(state.data.player || 'Player', 170, 74);

      const metaParts = [];
      if (prof.jersey) metaParts.push('#' + prof.jersey);
      if (prof.position) metaParts.push(prof.position);
      if (prof.team) metaParts.push(prof.team);
      ctx.fillStyle = '#B8B1DC';
      ctx.font = '600 18px Inter, system-ui, sans-serif';
      ctx.fillText(metaParts.join('  •  '), 170, 104);

      ctx.fillStyle = 'rgba(185, 167, 255, 0.85)';
      ctx.font = 'italic 500 15px Inter, system-ui, sans-serif';
      ctx.fillText(state.slicerSummaryText || '', 170, 130);

      // 8 KPI cards
      const k = computeKpis(getEvents());
      const kpiItems = isGoalie ? [
        ['SA', String(k.shots), null],
        ['xGA', k.xg.toFixed(2), null],
        ['GA', String(k.goals), null],
        ['GSAx', (k.diff >= 0 ? '+' : '') + k.diff.toFixed(2), k.diff >= 0 ? '#6BB4F5' : '#F27D84'],
        ['Sv%', k.pct.toFixed(1) + '%', null],
        ['xSv%', k.xpct.toFixed(1) + '%', null],
        ['dSv%', (k.dpct >= 0 ? '+' : '') + k.dpct.toFixed(1) + '%', k.dpct >= 0 ? '#6BB4F5' : '#F27D84'],
        ['Avg Dist', k.dist == null ? '--' : `${k.dist.toFixed(1)} ft`, null],
      ] : [
        ['Shots', String(k.shots), null],
        ['xG', k.xg.toFixed(2), null],
        ['Goals', String(k.goals), null],
        ['GAx', (k.diff >= 0 ? '+' : '') + k.diff.toFixed(2), k.diff >= 0 ? '#6BB4F5' : '#F27D84'],
        ['Sh%', k.pct.toFixed(1) + '%', null],
        ['xSh%', k.xpct.toFixed(1) + '%', null],
        ['dSh%', (k.dpct >= 0 ? '+' : '') + k.dpct.toFixed(1) + '%', k.dpct >= 0 ? '#6BB4F5' : '#F27D84'],
        ['Avg Dist', k.dist == null ? '--' : `${k.dist.toFixed(1)} ft`, null],
      ];

      const kpiW = (W - 84 - 7 * 12) / 8;
      kpiItems.forEach(([lbl, val, col], idx) => {
        const kx = 42 + idx * (kpiW + 12);
        const ky = 166;
        ctx.fillStyle = 'rgba(255, 255, 255, 0.05)';
        ctx.strokeStyle = 'rgba(167, 148, 255, 0.18)';
        ctx.lineWidth = 1;
        ctx.beginPath(); ctx.roundRect(kx, ky, kpiW, 82, 10); ctx.fill(); ctx.stroke();

        ctx.fillStyle = '#A89FD0';
        ctx.font = '700 13px Inter, system-ui, sans-serif';
        ctx.textAlign = 'center';
        ctx.fillText(lbl.toUpperCase(), kx + kpiW / 2, ky + 27);

        ctx.fillStyle = col || '#ffffff';
        ctx.font = '800 26px Inter, system-ui, sans-serif';
        ctx.fillText(val, kx + kpiW / 2, ky + 62);
      });

      // Draw Shot Map (left) AND Heat Map (right) side-by-side in export!
      const rinkH = 600, rinkW = Math.round(rinkH * (75 / 85));
      const leftX = 95, rightX = W - 95 - rinkW, rinkY = 305;

      const drawRinkTitle = (txt, x) => {
        ctx.fillStyle = '#EAE4FF';
        ctx.font = '700 18px Inter, system-ui, sans-serif';
        ctx.textAlign = 'center';
        ctx.fillText(txt, x + rinkW / 2, rinkY - 16);
      };
      drawRinkTitle('Shot Map', leftX);
      drawRinkTitle('Heat Map', rightX);

      if (rinkImg.complete && rinkImg.naturalWidth > 0) {
        ctx.drawImage(rinkImg, leftX, rinkY, rinkW, rinkH);
        ctx.drawImage(rinkImg, rightX, rinkY, rinkW, rinkH);
      }

      // Draw shots onto left rink
      const evts = getEvents();
      const xMin = 25, xMax = 100, yMin = -42.5, yMax = 42.5;
      const toExportPx = (x, y, ox) => [ox + ((x - xMin) / 75) * rinkW, rinkY + ((yMax - y) / 85) * rinkH];
      for (const e of evts) {
        if (e.x == null || e.y == null) continue;
        const x = Number(e.x), y = Number(e.y);
        if (x < xMin || x > xMax || y < yMin || y > yMax) continue;
        const [px, py] = toExportPx(x, y, leftX);
        if (e.outcome === 'Goal') {
          const s = 8;
          ctx.beginPath();
          ctx.moveTo(px, py - s); ctx.lineTo(px - s * 0.9, py + s * 0.72); ctx.lineTo(px + s * 0.9, py + s * 0.72);
          ctx.closePath();
          ctx.fillStyle = isGoalie ? '#F27D84' : '#6BB4F5';
          ctx.fill();
          ctx.strokeStyle = '#ffffff'; ctx.lineWidth = 1.6; ctx.stroke();
        } else if (e.outcome === 'On Net') {
          ctx.beginPath(); ctx.arc(px, py, 4.8, 0, Math.PI * 2);
          ctx.fillStyle = isGoalie ? 'rgba(107,180,245,0.82)' : 'rgba(213,204,255,0.82)';
          ctx.fill();
        } else {
          ctx.strokeStyle = 'rgba(148,163,184,0.72)'; ctx.lineWidth = 1.5;
          ctx.strokeRect(px - 4, py - 4, 8, 8);
        }
      }

      // Draw heat polygons onto right rink
      if (state.geo) {
        const heatEvts = getEvents({ ignoreZone: true });
        const counts = {};
        for (const e of heatEvts) { if (e.boxId) counts[e.boxId] = (counts[e.boxId] || 0) + 1; }
        const maxVal = Math.max(...Object.values(counts), 1);
        const features = (state.geo.features || []).filter((f) => (f.id || f.properties?.id || '').startsWith('O'));
        for (const f of features) {
          const id = f.id || f.properties?.id || '';
          const coords = f.geometry?.coordinates?.[0];
          if (!coords) continue;
          const cnt = counts[id] || 0;
          const intensity = cnt / maxVal;
          ctx.beginPath();
          coords.forEach(([x, y], i) => {
            const [px, py] = toExportPx(x, y, rightX);
            if (i === 0) ctx.moveTo(px, py); else ctx.lineTo(px, py);
          });
          ctx.closePath();
          ctx.fillStyle = heatColorBlue(intensity);
          ctx.fill();
          ctx.strokeStyle = 'rgba(15,23,42,0.4)'; ctx.lineWidth = 1.2; ctx.stroke();

          const xs = coords.map((p) => p[0]), ys = coords.map((p) => p[1]);
          let lx = (id === 'O04' || id === 'O10') ? xs.reduce((a, b) => a + b, 0) / xs.length : (Math.min(...xs) + Math.max(...xs)) / 2;
          let ly = (id === 'O04' || id === 'O10') ? ys.reduce((a, b) => a + b, 0) / ys.length : (Math.min(...ys) + Math.max(...ys)) / 2;
          if (Math.max(...xs) >= 99) lx = Math.min(lx, 92);
          if (Math.min(...ys) <= -41) ly = Math.max(ly, -38);
          if (Math.max(...ys) >= 41) ly = Math.min(ly, 38);
          const [tx, ty] = toExportPx(lx, ly, rightX);
          ctx.font = '800 18px Inter, system-ui, sans-serif';
          ctx.textAlign = 'center'; ctx.textBaseline = 'middle';
          ctx.lineWidth = 3.5;
          ctx.strokeStyle = intensity > 0.58 ? 'rgba(11,6,36,0.7)' : 'rgba(255,255,255,0.75)';
          ctx.strokeText(String(cnt), tx, ty);
          ctx.fillStyle = intensity > 0.58 ? '#ffffff' : '#0f172a';
          ctx.fillText(String(cnt), tx, ty);
        }
      }

      // Footer attribution
      ctx.fillStyle = 'rgba(185, 167, 255, 0.7)';
      ctx.font = '600 14px Inter, system-ui, sans-serif';
      ctx.textAlign = 'right';
      ctx.fillText('PWHL Analytics  •  hockey-statistics.com', W - 42, H - 24);

      const link = document.createElement('a');
      const slug = (state.data.player || 'player').toLowerCase().replace(/[^a-z0-9]+/g, '_');
      link.download = `pwhl_${isGoalie ? 'goaltending' : 'shooting'}_${slug}.png`;
      link.href = c.toDataURL('image/png');
      link.click();
    }

    // ---------------- Render Orchestrator ----------------
    function renderFull() {
      if (!state.data) return;
      emptyEl.style.display = 'none';
      contentEl.style.display = '';
      populateDetailControls();
      renderSummaryAndChips();
      renderKpis();
      renderTable();
      renderVisuals();
      renderDetailCharts();
      updateVideoBtn();
    }

    // ---------------- Wire Interactive Events ----------------
    btnDetails.addEventListener('click', () => {
      state.detailsVisible = !state.detailsVisible;
      root.classList.toggle('details-visible', state.detailsVisible);
      btnDetails.classList.toggle('active', state.detailsVisible);
      btnDetails.querySelector('span').textContent = state.detailsVisible ? 'Hide Details' : 'Show Details';
      if (state.data) renderFull();
    });

    btnExport.addEventListener('click', exportPng);

    btnVideo.addEventListener('click', () => {
      const clips = getVideoEvents();
      if (clips.length) openVideoModal(clips, 0);
    });

    root.querySelectorAll('[data-role="mapToggle"] .ps-seg-btn').forEach((btn) => {
      btn.addEventListener('click', () => {
        root.querySelectorAll('[data-role="mapToggle"] .ps-seg-btn').forEach((b) => b.classList.remove('active'));
        btn.classList.add('active');
        state.mapMode = btn.dataset.map || 'shot';
        renderVisuals();
      });
    });

    root.querySelectorAll('[data-role="typeToggle"] .ps-seg-btn').forEach((btn) => {
      btn.addEventListener('click', () => {
        root.querySelectorAll('[data-role="typeToggle"] .ps-seg-btn').forEach((b) => b.classList.remove('active'));
        btn.classList.add('active');
        state.shotType = btn.dataset.stype || 'all';
        renderFull();
      });
    });

    root.querySelectorAll('.ps-tbl thead th[data-sort]').forEach((th) => {
      th.addEventListener('click', () => {
        const key = th.dataset.sort;
        if (state.sortKey === key) state.sortDir = state.sortDir === 'desc' ? 'asc' : 'desc';
        else { state.sortKey = key; state.sortDir = key === 'name' ? 'asc' : 'desc'; }
        renderTable();
      });
    });

    selOpponent.addEventListener('change', () => { state.detailFilters.opponent = selOpponent.value; renderFull(); });
    selGames.addEventListener('change', () => { state.detailFilters.games = selGames.value; renderFull(); });
    selScoreState.addEventListener('change', () => { state.detailFilters.scoreState = selScoreState.value; renderFull(); });

    // Shot Map Hover Tooltip + Click to watch clip
    function findNearestShot(clientX, clientY) {
      const rect = shotCanvas.getBoundingClientRect();
      const mx = clientX - rect.left;
      const my = clientY - rect.top;
      let best = null, bestD = 11;
      for (const p of state.shotPoints) {
        const d = Math.hypot(mx - p.cx, my - p.cy);
        if (d <= bestD) { bestD = d; best = p; }
      }
      return best;
    }

    shotCanvas.addEventListener('mousemove', (e) => {
      const hit = findNearestShot(e.clientX, e.clientY);
      if (!hit) {
        tooltipEl.style.display = 'none';
        shotCanvas.style.cursor = 'crosshair';
        return;
      }
      const ev = hit.event;
      const hasVid = !!(ev.videoId && ev.videoTime != null);
      shotCanvas.style.cursor = hasVid ? 'pointer' : 'default';
      const titleCol = ev.outcome === 'Goal' ? (isGoalie ? '#F27D84' : '#6BB4F5') : '#EAE4FF';
      tooltipEl.innerHTML = `
        <div style="font-weight:700;color:${titleCol};margin-bottom:2px;">${escapeHtml(ev.outcome === 'Goal' && isGoalie ? 'Goal Allowed' : ev.outcome)} (${escapeHtml(ev.strength || '')})</div>
        <div>${isGoalie ? 'Shooter' : 'Goalie'}: <strong>${escapeHtml(isGoalie ? (ev.shooter || 'Unknown') : (ev.goalie || 'Empty Net'))}</strong></div>
        <div>xG: <strong>${Number(ev.xG || 0).toFixed(3)}</strong>${ev.shotDistance != null ? ` • ${Number(ev.shotDistance).toFixed(1)} ft` : ''}</div>
        <div style="color:#A89FD0;font-size:0.7rem;margin-top:2px;">${escapeHtml(ev.date || '')} • P${escapeHtml(ev.period || '')} ${escapeHtml(ev.timestamp || '')} vs ${escapeHtml(ev.opponentCode || '')}</div>
        ${hasVid ? '<div style="color:#6BB4F5;font-size:0.7rem;margin-top:3px;font-weight:600;">Click dot to watch video clip</div>' : ''}
      `;
      tooltipEl.style.display = 'block';
      const pad = 14;
      const left = Math.min(window.innerWidth - 260, e.clientX + pad);
      const top = Math.min(window.innerHeight - 130, e.clientY + pad);
      tooltipEl.style.left = left + 'px';
      tooltipEl.style.top = top + 'px';
    });

    shotCanvas.addEventListener('mouseleave', () => { tooltipEl.style.display = 'none'; });

    shotCanvas.addEventListener('click', (e) => {
      const hit = findNearestShot(e.clientX, e.clientY);
      if (!hit || !hit.event.videoId || hit.event.videoTime == null) return;
      const clips = getVideoEvents();
      const idx = clips.findIndex((c) => c.gameId === hit.event.gameId && c.eventId === hit.event.eventId);
      openVideoModal(clips, idx >= 0 ? idx : 0);
    });

    // Detail chart clicks (cross-filtering!)
    strengthChartCanvas.addEventListener('click', (e) => {
      const rect = strengthChartCanvas.getBoundingClientRect();
      const mx = e.clientX - rect.left, my = e.clientY - rect.top;
      for (const b of state.strengthBars) {
        if (mx >= b.x && mx <= b.x + b.w && my >= b.y && my <= b.y + b.h) {
          state.detailStrength = (state.detailStrength === b.label) ? '' : b.label;
          renderFull();
          return;
        }
      }
    });

    outcomeChartCanvas.addEventListener('click', (e) => {
      const rect = outcomeChartCanvas.getBoundingClientRect();
      const mx = e.clientX - rect.left, my = e.clientY - rect.top;
      for (const s of state.outcomeSlices) {
        if (s.box) {
          if (mx >= s.box.x && mx <= s.box.x + s.box.w && my >= s.box.y && my <= s.box.y + s.box.h) {
            state.detailOutcome = (state.detailOutcome === s.label) ? '' : s.label;
            renderFull();
            return;
          }
        } else {
          const dx = mx - s.cx, dy = my - s.cy;
          const dist = Math.hypot(dx, dy);
          if (dist >= s.innerR && dist <= s.outerR) {
            let ang = Math.atan2(dy, dx);
            if (ang < -Math.PI / 2) ang += Math.PI * 2;
            if (ang >= s.start && ang <= s.end) {
              state.detailOutcome = (state.detailOutcome === s.label) ? '' : s.label;
              renderFull();
              return;
            }
          }
        }
      }
    });

    // Public API returned to host template
    return {
      async load(queryParams, summaryText) {
        state.slicerSummaryText = summaryText || '';
        emptyEl.textContent = `Loading ${isGoalie ? 'goaltending' : 'shooting'} data...`;
        emptyEl.style.display = '';
        contentEl.style.display = 'none';

        const endpoint = isGoalie ? '/api/goalies/goaltending' : '/api/skaters/shooting';
        const [resp, geo] = await Promise.all([
          fetch(`${endpoint}?${queryParams.toString()}`),
          loadZonesGeoJson(),
        ]);
        if (!resp.ok) {
          emptyEl.textContent = `Error loading ${isGoalie ? 'goaltending' : 'shooting'} data.`;
          return null;
        }
        const data = await resp.json();
        state.data = data;
        state.geo = geo;
        state.activeOpponentPerson = null;
        state.activeZone = null;
        state.detailFilters = { opponent: '', games: '', scoreState: '' };
        state.detailStrength = '';
        state.detailOutcome = '';
        selGames.value = '';
        renderFull();
        return data;
      },
      resize() {
        if (!state.data) return;
        renderVisuals();
        if (state.detailsVisible) renderDetailCharts();
      },
      getData() { return state.data; },
    };
  }

  global.PwhlShotPanel = { create };
})(window);
