/* PWHL Shared Card UI (Skaters, Goalies, Teams) — NHL App parity */
(function (global) {
  'use strict';

  function clamp(n, a, b) {
    return Math.max(a, Math.min(b, n));
  }

  // Minimum fill width (percent of the track) for percentile bars. A 0th
  // percentile has to stay visible as a very short, very red bar.
  const MIN_BAR_PCT = 4;

  function mixRgb(a, b, t) {
    const tt = clamp(Number(t) || 0, 0, 1);
    return {
      r: Math.round(a.r + (b.r - a.r) * tt),
      g: Math.round(a.g + (b.g - a.g) * tt),
      b: Math.round(a.b + (b.b - a.b) * tt),
    };
  }

  // Red (#F27D84) at 0 -> Soft Slate (#F0ECFC) at 50 -> Blue (#6BB4F5) at 100
  function pctToColor(pct) {
    const p = Number(pct);
    if (!Number.isFinite(p)) return 'rgba(255,255,255,0.20)';
    const c = clamp(p, 0, 100);
    const red = { r: 242, g: 125, b: 132 };
    const mid = { r: 240, g: 236, b: 252 };
    const blue = { r: 107, g: 180, b: 245 };
    const rgb = c <= 50 ? mixRgb(red, mid, c / 50) : mixRgb(mid, blue, (c - 50) / 50);
    return `rgb(${rgb.r},${rgb.g},${rgb.b})`;
  }

  function escHtml(s) {
    return String(s ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  const DOWNLOAD_SVG =
    '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' +
    '<path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/>' +
    '<polyline points="7 10 12 15 17 10"/>' +
    '<line x1="12" y1="15" x2="12" y2="3"/>' +
    '</svg>';

  function roundRectPath(ctx, x, y, w, h, r) {
    const rr = Math.min(r, w / 2, h / 2);
    ctx.beginPath();
    ctx.moveTo(x + rr, y);
    ctx.arcTo(x + w, y, x + w, y + h, rr);
    ctx.arcTo(x + w, y + h, x, y + h, rr);
    ctx.arcTo(x, y + h, x, y, rr);
    ctx.arcTo(x, y, x + w, y, rr);
    ctx.closePath();
  }

  function loadSameOriginImage(url) {
    return new Promise((resolve) => {
      if (!url) { resolve(null); return; }
      const img = new Image();
      img.onload = () => resolve(img.naturalWidth > 0 ? img : null);
      img.onerror = () => resolve(null);
      img.src = url;
    });
  }

  function renderMetricHtml(m) {
    const pct = Number(m?.pct);
    const hasPct = m?.pct !== null && m?.pct !== undefined && Number.isFinite(pct);
    // Keep the worst percentile visible: a 0th-percentile bar would otherwise
    // render at 0% width and disappear into the track.
    const width = hasPct ? Math.max(MIN_BAR_PCT, clamp(pct, 0, 100)).toFixed(1) : '0.0';
    const color = hasPct ? pctToColor(pct) : 'rgba(255,255,255,0.22)';
    const barTitle = hasPct ? `${Math.round(pct)}th percentile` : '';
    return (
      `<div class="pcard-metric">` +
        `<div class="pcard-metric-head">` +
          `<div class="pcard-metric-name" title="${escHtml(m?.name || '')}">${escHtml(m?.name || '')}</div>` +
          `<div class="pcard-metric-val">${escHtml(m?.display ?? '—')}</div>` +
        `</div>` +
        `<div class="pcard-metric-bar" title="${escHtml(barTitle)}">` +
          `<div class="pcard-metric-fill" style="width:${width}%;background:${color};"></div>` +
        `</div>` +
      `</div>`
    );
  }

  function mount(opts) {
    const container =
      typeof opts.containerId === 'string'
        ? document.getElementById(opts.containerId)
        : opts.container;
    if (!container) return null;

    const mode = String(opts.mode || 'skater').toLowerCase(); // 'skater' | 'goalie' | 'team'
    const rateOptions = mode === 'team'
      ? [
          { value: 'Totals', label: 'Totals' },
          { value: 'PerGame', label: 'Per Game' },
        ]
      : [
          { value: 'Totals', label: 'Totals' },
          { value: 'Per60', label: 'Per 60' },
          { value: 'PerGame', label: 'Per Game' },
        ];

    const storageKey = `pwhl_card_rates_${mode}`;
    let rates = 'Totals';
    try {
      const saved = localStorage.getItem(storageKey);
      if (saved && rateOptions.some((o) => o.value === saved)) rates = saved;
    } catch (_) { /* ignore */ }

    container.innerHTML =
      `<div class="pcard-wrap">` +
        `<div class="pcard-hd">` +
          `<div class="pcard-meta"></div>` +
          `<div class="pcard-actions">` +
            `<div class="pcard-seg" role="group" aria-label="Rate mode">` +
              rateOptions
                .map(
                  (o) =>
                    `<button type="button" class="pcard-seg-btn${o.value === rates ? ' active' : ''}" data-rate="${o.value}">${o.label}</button>`
                )
                .join('') +
            `</div>` +
            `<button type="button" class="pcard-export-btn">${DOWNLOAD_SVG}<span>Export PNG</span></button>` +
          `</div>` +
        `</div>` +
        `<div class="pcard-body"><div class="pcard-status">Loading card...</div></div>` +
      `</div>`;

    const metaEl = container.querySelector('.pcard-meta');
    const bodyEl = container.querySelector('.pcard-body');
    const segWrap = container.querySelector('.pcard-seg');
    const exportBtn = container.querySelector('.pcard-export-btn');

    let lastData = null;
    let reqSeq = 0;

    function endpointForMode() {
      if (mode === 'goalie') return '/api/goalies/card';
      if (mode === 'team') return '/api/teams/card';
      return '/api/skaters/card';
    }

    function syncMetaSummary(summary) {
      if (metaEl) metaEl.textContent = summary || '';
    }

    async function reload() {
      const mySeq = ++reqSeq;
      const p = (typeof opts.getParams === 'function' ? opts.getParams() : {}) || {};
      const summary = typeof opts.getSummary === 'function' ? opts.getSummary(rates) : '';
      syncMetaSummary(summary);

      const entityVal = mode === 'goalie' ? p.goalie : mode === 'team' ? p.team : p.player;
      if (!entityVal) {
        lastData = null;
        bodyEl.innerHTML = `<div class="pcard-status">Select a ${mode === 'team' ? 'team' : mode} to view Card.</div>`;
        return;
      }

      bodyEl.innerHTML = `<div class="pcard-status">Loading card...</div>`;

      const qs = new URLSearchParams();
      if (mode === 'goalie') qs.set('goalie', entityVal);
      else if (mode === 'team') qs.set('team', entityVal);
      else qs.set('player', entityVal);

      if (p.season && p.season !== 'all') qs.set('season', p.season);
      if (p.season_state && p.season_state !== 'all') qs.set('season_state', p.season_state);
      if (p.strength && p.strength !== 'all') qs.set('strength', p.strength);
      qs.set('rates', rates);

      try {
        const resp = await fetch(`${endpointForMode()}?${qs.toString()}`, { cache: 'no-store' });
        if (mySeq !== reqSeq) return;
        const data = await resp.json();
        if (mySeq !== reqSeq) return;
        if (!resp.ok) {
          bodyEl.innerHTML = `<div class="pcard-status">Error loading card (${resp.status}).</div>`;
          return;
        }
        if (data?.error === 'not_found') {
          lastData = null;
          bodyEl.innerHTML = `<div class="pcard-status">No data found for the selected filters.</div>`;
          if (typeof opts.onData === 'function') opts.onData(data);
          return;
        }
        if (data?.error) {
          lastData = null;
          bodyEl.innerHTML = `<div class="pcard-status">Error: ${escHtml(data.error)}</div>`;
          return;
        }

        lastData = data;
        if (typeof opts.onData === 'function') opts.onData(data);

        const cols = Array.isArray(data.columns) ? data.columns : [];
        const gridHtml =
          `<div class="pcard-grid">` +
          cols
            .map(
              (slots) =>
                `<div class="pcard-col">` +
                (slots || [])
                  .map(
                    (slot) =>
                      `<div class="pcard-slot">` +
                        `<h3>${escHtml(slot?.category || '')}</h3>` +
                        (slot?.metrics || []).map(renderMetricHtml).join('') +
                      `</div>`
                  )
                  .join('') +
                `</div>`
            )
            .join('') +
          `</div>`;

        const foot = data?.cohort?.label
          ? `<div class="pcard-foot">${escHtml(data.cohort.label)}</div>`
          : '';
        bodyEl.innerHTML = gridHtml + foot;
      } catch (err) {
        if (mySeq !== reqSeq) return;
        bodyEl.innerHTML = `<div class="pcard-status">Failed to load card data.</div>`;
      }
    }

    async function exportPng() {
      if (!lastData || !Array.isArray(lastData.columns)) return;
      const cols = lastData.columns;
      const info = (typeof opts.getHeaderInfo === 'function' ? opts.getHeaderInfo(lastData) : {}) || {};

      // Measure total rows per column so height fits cleanly with zero clipping
      const colHeight = (slots) => {
        let h = 0;
        for (const s of slots || []) {
          h += 38; // category header
          h += (s.metrics || []).length * 46;
          h += 18;
        }
        return h;
      };
      const maxColH = Math.max(420, ...cols.map(colHeight));
      const W = 1520;
      const headerH = 164;
      const footerH = 64;
      const H = headerH + maxColH + footerH;

      const canvas = document.createElement('canvas');
      canvas.width = W;
      canvas.height = H;
      const ctx = canvas.getContext('2d');

      // Aurora dark purple background gradient
      const bg = ctx.createLinearGradient(0, 0, W, H);
      bg.addColorStop(0, '#130936');
      bg.addColorStop(0.55, '#0B0624');
      bg.addColorStop(1, '#08041A');
      ctx.fillStyle = bg;
      ctx.fillRect(0, 0, W, H);

      // Subtle purple glow top-left
      const glow = ctx.createRadialGradient(220, 90, 20, 220, 90, 420);
      glow.addColorStop(0, 'rgba(138, 107, 255, 0.24)');
      glow.addColorStop(1, 'rgba(138, 107, 255, 0)');
      ctx.fillStyle = glow;
      ctx.fillRect(0, 0, W, H);

      const padX = 56;
      const prof = lastData.profile || {};
      const imgUrl = info.imageUrl || prof.headshotUrl || prof.logoUrl || '';
      const avatarImg = await loadSameOriginImage(imgUrl);

      // Avatar / team badge
      const avX = padX;
      const avY = 34;
      const avSize = 96;
      ctx.save();
      roundRectPath(ctx, avX, avY, avSize, avSize, mode === 'team' ? 16 : 48);
      ctx.fillStyle = '#140C38';
      ctx.fill();
      ctx.lineWidth = 2;
      ctx.strokeStyle = 'rgba(167, 148, 255, 0.35)';
      ctx.stroke();
      ctx.clip();
      if (avatarImg) {
        if (mode === 'team') {
          const pad = 10;
          const s = Math.min((avSize - pad * 2) / avatarImg.width, (avSize - pad * 2) / avatarImg.height);
          const dw = avatarImg.width * s;
          const dh = avatarImg.height * s;
          ctx.drawImage(avatarImg, avX + (avSize - dw) / 2, avY + (avSize - dh) / 2, dw, dh);
        } else {
          const s = Math.max(avSize / avatarImg.width, avSize / avatarImg.height);
          const dw = avatarImg.width * s;
          const dh = avatarImg.height * s;
          ctx.drawImage(avatarImg, avX + (avSize - dw) / 2, avY + (avSize - dh) / 2, dw, dh);
        }
      }
      ctx.restore();

      // Title + meta + slicer summary
      const textX = avX + avSize + 24;
      const titleText = info.title || lastData.player || lastData.goalie || lastData.team || 'PWHL Card';
      const subParts = [];
      if (prof.jersey) subParts.push('#' + prof.jersey);
      if (prof.position) subParts.push(prof.position);
      if (prof.team && prof.team !== titleText) subParts.push(prof.team);
      const rateLbl = rateOptions.find((o) => o.value === rates)?.label || rates;
      const summaryText = `${metaEl ? metaEl.textContent : ''} (${rateLbl})`.trim();

      ctx.fillStyle = '#FFFFFF';
      ctx.font = '800 34px Inter, Segoe UI, sans-serif';
      ctx.textBaseline = 'top';
      ctx.fillText(titleText, textX, 40);

      if (subParts.length) {
        ctx.fillStyle = '#C7BFEA';
        ctx.font = '600 18px Inter, Segoe UI, sans-serif';
        ctx.fillText(subParts.join('  •  '), textX, 82);
      }

      ctx.fillStyle = 'rgba(255, 255, 255, 0.86)';
      ctx.font = 'italic 700 17px Inter, Segoe UI, sans-serif';
      ctx.fillText(summaryText, textX, subParts.length ? 110 : 88);

      // Divider
      ctx.strokeStyle = 'rgba(167, 148, 255, 0.20)';
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(padX, headerH - 16);
      ctx.lineTo(W - padX, headerH - 16);
      ctx.stroke();

      // 3-column metrics
      const colGap = 44;
      const colW = (W - padX * 2 - colGap * 2) / 3;
      cols.forEach((slots, ci) => {
        const cx = padX + ci * (colW + colGap);
        let cy = headerH + 6;
        for (const slot of slots || []) {
          ctx.fillStyle = 'rgba(255,255,255,0.96)';
          ctx.font = '800 17px Inter, Segoe UI, sans-serif';
          ctx.textAlign = 'left';
          ctx.fillText(String(slot.category || '').toUpperCase(), cx, cy);

          ctx.strokeStyle = 'rgba(167, 148, 255, 0.22)';
          ctx.beginPath();
          ctx.moveTo(cx, cy + 26);
          ctx.lineTo(cx + colW, cy + 26);
          ctx.stroke();

          cy += 38;
          for (const m of slot.metrics || []) {
            const pct = Number(m?.pct);
            const hasPct = m?.pct !== null && m?.pct !== undefined && Number.isFinite(pct);
            const barColor = hasPct ? pctToColor(pct) : 'rgba(255,255,255,0.22)';

            ctx.textAlign = 'left';
            ctx.fillStyle = '#C7BFEA';
            ctx.font = '700 14px Inter, Segoe UI, sans-serif';
            ctx.fillText(String(m?.name || ''), cx, cy);

            ctx.textAlign = 'right';
            ctx.fillStyle = '#FFFFFF';
            ctx.font = '800 15px Inter, Segoe UI, sans-serif';
            ctx.fillText(String(m?.display ?? '—'), cx + colW, cy - 1);

            // Bar track + fill
            const by = cy + 22;
            const bh = 11;
            roundRectPath(ctx, cx, by, colW, bh, 5.5);
            ctx.fillStyle = 'rgba(255,255,255,0.07)';
            ctx.fill();
            ctx.strokeStyle = 'rgba(167,148,255,0.22)';
            ctx.lineWidth = 1;
            ctx.stroke();

            if (hasPct) {
              const fw = Math.max(8, (colW * clamp(pct, 0, 100)) / 100);
              roundRectPath(ctx, cx, by, fw, bh, 5.5);
              ctx.fillStyle = barColor;
              ctx.fill();
            }
            cy += 46;
          }
          cy += 18;
        }
      });

      // Footer
      ctx.textAlign = 'left';
      ctx.fillStyle = '#A9A1CC';
      ctx.font = '600 13px Inter, Segoe UI, sans-serif';
      ctx.fillText(lastData?.cohort?.label || '', padX, H - 36);

      ctx.textAlign = 'right';
      ctx.fillStyle = 'rgba(185, 167, 255, 0.88)';
      ctx.font = '700 14px Inter, Segoe UI, sans-serif';
      ctx.fillText('PWHL Analytics  •  hockey-statistics.com', W - padX, H - 36);

      const safeName = String(titleText).toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_|_$/g, '');
      const link = document.createElement('a');
      link.download = `${safeName || 'pwhl'}_card.png`;
      link.href = canvas.toDataURL('image/png');
      link.click();
    }

    segWrap?.addEventListener('click', (e) => {
      const btn = e.target.closest('.pcard-seg-btn[data-rate]');
      if (!btn) return;
      const next = btn.getAttribute('data-rate');
      if (!next || next === rates) return;
      rates = next;
      try { localStorage.setItem(storageKey, rates); } catch (_) { /* ignore */ }
      segWrap.querySelectorAll('.pcard-seg-btn').forEach((b) => {
        b.classList.toggle('active', b.getAttribute('data-rate') === rates);
      });
      reload();
    });

    exportBtn?.addEventListener('click', () => { exportPng(); });

    return {
      reload,
      getRates: () => rates,
    };
  }

  global.PwhlCard = {
    mount,
    pctToColor,
  };
})(window);
