/**
 * settings.js — 设置面板逻辑（全局设置 + 交易对管理）
 */

const SettingsManager = (() => {
  const IS_DEMO = window.location.pathname.startsWith('/demo');
  const APP_ENV = IS_DEMO ? 'paper' : 'live';
  let symbols = [];
  let modalInstance = null;
  let editingId = null;
  let monitorTimer = null;
  let settingsLoaded = false;

  function _esc(str) {
    if (str === null || str === undefined) return '';
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  const STRATEGY_MODE_DESCS = {
    balanced: '严格大周期三线+斜率+MA200顺势 · 2.0×HTF_ATR波段止损 · 1.0R锁+0.35R后阶梯追踪（1m/15m 建议确认K线=2~3）',
    breakout: '大周期均线强发散+MA99顺势 · 1m放量极速突破 · HTF_MA60结构止损 · 1.2R锁+0.35R后沿大周期均线追踪',
    ribbon:   '15m趋势共振+1m连续N根贴MA7单侧且未破MA25 · 0.9R起多级动态阶梯锁盈 · 深度破MA60±4.5×ATR保护（建议确认K线=2~3）',
    classic:  '经典三线排列+斜率确认 · 小周期MA60结构止损 · 按交易对触发R/保本%与小周期均线追踪（适合 1h/4h 大周期）'
  };

  function updateStrategyModeDesc() {
    const sel = document.getElementById('strategyMode');
    const desc = document.getElementById('strategyModeDesc');
    if (sel && desc) {
      desc.textContent = STRATEGY_MODE_DESCS[sel.value] || STRATEGY_MODE_DESCS.balanced;
    }
  }

  // ─── Collapsible Global Settings Sections (default collapsed) ────────
  function initCollapsibleSettingsSections() {
    const form = document.getElementById('globalSettingsForm');
    if (!form) return;
    form.querySelectorAll('.settings-section-box').forEach((box) => {
      if (box.dataset.collapsibleInit === '1') return;
      box.dataset.collapsibleInit = '1';
      box.classList.add('is-collapsible', 'is-collapsed');
      const header = box.querySelector('.settings-section-header');
      if (!header) return;
      const titleSpan = header.querySelector('span');
      if (titleSpan && !titleSpan.querySelector('.settings-section-chevron')) {
        const chev = document.createElement('i');
        chev.className = 'fa-solid fa-chevron-right settings-section-chevron';
        titleSpan.prepend(chev);
      }
      header.addEventListener('click', (e) => {
        // Don't toggle collapse when clicking switches, inputs, labels, or buttons inside header
        if (e.target.closest('input, button, select, a, .form-check')) return;
        box.classList.toggle('is-collapsed');
      });
    });
  }

  // ─── Init ────────────────────────────────────────────────────────────
  function init() {
    modalInstance = new bootstrap.Modal(document.getElementById('symbolModal'));
    initCollapsibleSettingsSections();

    // slider label
    document.getElementById('symConfirm').addEventListener('input', (e) => {
      document.getElementById('symConfirmVal').textContent = e.target.value;
    });

    // global settings form
    document.getElementById('globalSettingsForm').addEventListener('submit', saveGlobalSettings);
    const modeSel = document.getElementById('strategyMode');
    if (modeSel) {
      modeSel.addEventListener('change', updateStrategyModeDesc);
    }

    // add symbol
    document.getElementById('btnAddSymbol').addEventListener('click', openAddModal);
    document.getElementById('btnSaveSymbol').addEventListener('click', saveSymbol);

    // test telegram
    const btnTestTg = document.getElementById('btnTestTg');
    if (btnTestTg) {
      btnTestTg.addEventListener('click', testTelegramNotification);
    }

    // test wechat pushplus
    const btnTestWechat = document.getElementById('btnTestWechat');
    if (btnTestWechat) {
      btnTestWechat.addEventListener('click', testWechatNotification);
    }

    // AI advisor preset & test button
    const aiPreset = document.getElementById('aiProviderPreset');
    if (aiPreset) {
      aiPreset.addEventListener('change', () => {
        const presets = {
          sensenova_compat: { base: 'https://api.sensenova.cn/compatible-mode/v1', model: 'SenseNova-V6-Pro' },
          sensenova_token:  { base: 'https://token.sensenova.cn/v1', model: 'sensenova-6.8-flash-lite' },
          deepseek:         { base: 'https://api.deepseek.com/v1', model: 'deepseek-chat' },
          openai:           { base: 'https://api.openai.com/v1', model: 'gpt-4o-mini' },
        };
        const p = presets[aiPreset.value];
        if (p) {
          const baseEl = document.getElementById('aiApiBase');
          const modelEl = document.getElementById('aiModel');
          if (baseEl) baseEl.value = p.base;
          if (modelEl) modelEl.value = p.model;
        }
      });
    }
    const btnTestAi = document.getElementById('btnTestAi');
    if (btnTestAi) {
      btnTestAi.addEventListener('click', testAiConnection);
    }
    const btnSubHedge = document.getElementById('btnEnableSubHedgeMode');
    if (btnSubHedge) {
      btnSubHedge.addEventListener('click', enableSubAccountHedgeMode);
    }

    // server monitor polling (only while Settings tab is visible)
    const tabSettingsLink = document.querySelector('a[href="#tabSettings"]');
    if (tabSettingsLink) {
      tabSettingsLink.addEventListener('shown.bs.tab', startMonitorPolling);
      tabSettingsLink.addEventListener('hidden.bs.tab', stopMonitorPolling);
    }
    document.addEventListener('visibilitychange', () => {
      const pane = document.getElementById('tabSettings');
      if (document.hidden) {
        stopMonitorPolling();
      } else if (pane && pane.classList.contains('active')) {
        startMonitorPolling();
      }
    });

    // P1-6: Init nav tabs AFTER all shown.bs.tab listeners (app.js + monitor polling) are attached
    initNavTabsConfigUI();
  }

  // ─── Server Resource Monitor ─────────────────────────────────────────
  function _fmtUptime(sec) {
    const s = Math.max(0, Number(sec) || 0);
    const d = Math.floor(s / 86400);
    const h = Math.floor((s % 86400) / 3600);
    const m = Math.floor((s % 3600) / 60);
    if (d > 0) return `${d}d ${h}h`;
    if (h > 0) return `${h}h ${m}m`;
    return `${m}m`;
  }

  function _renderSparkline(svgId, values, color, avgVal) {
    const svg = document.getElementById(svgId);
    if (!svg) return;
    const W = 180;
    const H = 42;
    const pts = (values && values.length) ? values : [0];
    const norm = pts.length === 1 ? [pts[0], pts[0]] : pts;
    const step = W / (norm.length - 1);
    const coords = norm.map((v, i) => {
      const clamped = Math.max(0, Math.min(100, Number(v) || 0));
      const x = (i * step).toFixed(1);
      const y = (H - 4 - (clamped / 100) * (H - 8)).toFixed(1);
      return [x, y];
    });
    const lineD = coords.map(([x, y], i) => `${i === 0 ? 'M' : 'L'}${x},${y}`).join(' ');
    const areaD = `${lineD} L${W},${H} L0,${H} Z`;
    const avgClamped = Math.max(0, Math.min(100, Number(avgVal) || 0));
    const avgY = (H - 4 - (avgClamped / 100) * (H - 8)).toFixed(1);
    const gradId = `${svgId}_grad`;

    svg.innerHTML = `
      <defs>
        <linearGradient id="${gradId}" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stop-color="${color}" stop-opacity="0.28"/>
          <stop offset="100%" stop-color="${color}" stop-opacity="0.02"/>
        </linearGradient>
      </defs>
      <path d="${areaD}" fill="url(#${gradId})"/>
      <line x1="0" y1="${avgY}" x2="${W}" y2="${avgY}" stroke="currentColor" stroke-opacity="0.25" stroke-width="1" stroke-dasharray="3 3"/>
      <path d="${lineD}" fill="none" stroke="${color}" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>
    `;
  }

  async function loadSystemMetrics() {
    try {
      const res = await fetch('/api/system/metrics');
      if (!res.ok) return;
      const d = await res.json();
      const hist = d.history || [];

      // CPU
      const cpu = d.cpu || {};
      const cpuEl = document.getElementById('monCpuPct');
      if (cpuEl) cpuEl.textContent = cpu.pct != null ? Number(cpu.pct).toFixed(1) : '—';
      const cpuSub = document.getElementById('monCpuSub');
      if (cpuSub) {
        const ghzPart = cpu.ghz ? ` · ${Number(cpu.ghz).toFixed(2)} GHz` : '';
        cpuSub.textContent = `${cpu.cores || 1} Core${ghzPart}`;
      }
      const cpuAvg = document.getElementById('monCpuAvg');
      const cpuPeak = document.getElementById('monCpuPeak');
      if (cpuAvg) cpuAvg.textContent = cpu.avg != null ? `${cpu.avg}%` : '—';
      if (cpuPeak) cpuPeak.textContent = cpu.peak != null ? `${cpu.peak}%` : '—';
      _renderSparkline('sparkCpu', hist.map(p => p.cpu), '#409eff', cpu.avg);

      // Memory
      const mem = d.memory || {};
      const memEl = document.getElementById('monMemPct');
      if (memEl) memEl.textContent = mem.pct != null ? Number(mem.pct).toFixed(1) : '—';
      const memSub = document.getElementById('monMemSub');
      if (memSub) memSub.textContent = `${Number(mem.used_mb || 0).toFixed(2)} MB / ${Number(mem.total_mb || 0).toFixed(2)} MB`;
      const memAvg = document.getElementById('monMemAvg');
      const memPeak = document.getElementById('monMemPeak');
      if (memAvg) memAvg.textContent = mem.avg != null ? `${mem.avg}%` : '—';
      if (memPeak) memPeak.textContent = mem.peak != null ? `${mem.peak}%` : '—';
      const memColor = (mem.pct || 0) >= 85 ? '#e6a23c' : '#409eff';
      _renderSparkline('sparkMem', hist.map(p => p.mem), memColor, mem.avg);

      // Swap
      const swap = d.swap || {};
      const swapEl = document.getElementById('monSwapPct');
      if (swapEl) swapEl.textContent = swap.pct != null ? Number(swap.pct).toFixed(1) : '—';
      const swapSub = document.getElementById('monSwapSub');
      if (swapSub) swapSub.textContent = `${Number(swap.used_gb || 0).toFixed(2)} GB / ${Number(swap.total_gb || 0).toFixed(2)} GB`;
      const swapAvg = document.getElementById('monSwapAvg');
      const swapPeak = document.getElementById('monSwapPeak');
      if (swapAvg) swapAvg.textContent = swap.avg != null ? `${swap.avg}%` : '—';
      if (swapPeak) swapPeak.textContent = swap.peak != null ? `${swap.peak}%` : '—';
      _renderSparkline('sparkSwap', hist.map(p => p.swap), '#409eff', swap.avg);

      // Disk
      const disk = d.disk || {};
      const diskEl = document.getElementById('monDiskPct');
      if (diskEl) diskEl.textContent = disk.pct != null ? Number(disk.pct).toFixed(1) : '—';
      const diskSub = document.getElementById('monDiskSub');
      if (diskSub) diskSub.textContent = `${Number(disk.used_gb || 0).toFixed(2)} GB / ${Number(disk.total_gb || 0).toFixed(2)} GB`;
      const diskFree = document.getElementById('monDiskFree');
      const diskAvg = document.getElementById('monDiskAvg');
      if (diskFree) diskFree.textContent = disk.free_gb != null ? `${Number(disk.free_gb).toFixed(2)} GB` : '—';
      if (diskAvg) diskAvg.textContent = disk.avg != null ? `${disk.avg}%` : '—';
      _renderSparkline('sparkDisk', hist.map(p => p.disk), '#409eff', disk.avg);

      // Runtime
      const rt = d.runtime || {};
      const appUp = document.getElementById('monAppUptime');
      const osUp = document.getElementById('monOsUptime');
      const procMem = document.getElementById('monProcMem');
      const procThr = document.getElementById('monProcThreads');
      if (appUp) appUp.textContent = _fmtUptime(rt.app_uptime_sec);
      if (osUp) osUp.textContent = _fmtUptime(rt.os_uptime_sec);
      if (procMem) procMem.textContent = `${Number(rt.proc_mem_mb || 0).toFixed(2)} MB`;
      if (procThr) procThr.textContent = rt.proc_threads ?? '—';
    } catch (err) {
      console.warn('获取系统监控指标失败', err);
    }
  }

  function startMonitorPolling() {
    stopMonitorPolling();
    loadSystemMetrics();
    monitorTimer = setInterval(loadSystemMetrics, 4000);
  }

  function stopMonitorPolling() {
    if (monitorTimer) {
      clearInterval(monitorTimer);
      monitorTimer = null;
    }
  }

  // ─── Test Telegram Notification ──────────────────────────────────────
  async function testTelegramNotification() {
    const btn = document.getElementById('btnTestTg');
    const originalText = btn.innerHTML;
    btn.disabled = true;
    btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>测试中…';

    try {
      // 先保存一次当前填写的代理、token 和 chat_id
      const payload = {
        http_proxy:       (document.getElementById('httpProxy')?.value || '').trim(),
        telegram_token:   document.getElementById('telegramToken').value.trim(),
        telegram_chat_id: document.getElementById('telegramChatId').value.trim(),
      };
      await fetch(`/api/settings?env=${APP_ENV}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });

      const res = await fetch(`/api/settings/test-telegram?env=${APP_ENV}`, { method: 'POST' });
      const rawText = await res.text();
      let data = {};
      try {
        data = JSON.parse(rawText);
      } catch {
        const match = rawText.match(/<title>(.*?)<\/title>/i);
        throw new Error(`服务器网关异常 (HTTP ${res.status}): ${match ? match[1] : rawText.slice(0, 100)}`);
      }
      if (!res.ok) {
        throw new Error(data.detail || '测试发送失败');
      }

      if (data.chat_id) {
        document.getElementById('telegramChatId').value = data.chat_id;
      }
      alert('✅ ' + (data.message || 'Telegram 测试消息发送成功！'));
    } catch (err) {
      alert('❌ 发送失败:\n' + err.message);
    } finally {
      btn.disabled = false;
      btn.innerHTML = originalText;
    }
  }

  async function testWechatNotification() {
    const btn = document.getElementById('btnTestWechat');
    const originalText = btn.innerHTML;
    btn.disabled = true;
    btn.innerHTML = '<span class="spinner-border spinner-border-sm"></span>';

    try {
      const ppInput = document.getElementById('pushplusToken');
      const ppVal = ppInput ? ppInput.value.trim() : '';
      if (ppVal && !ppVal.startsWith('****') && !ppVal.startsWith('••••')) {
        await fetch(`/api/settings?env=${APP_ENV}`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ pushplus_token: ppVal })
        });
      }

      const res = await fetch('/api/settings/test-wechat', { method: 'POST' });
      const rawText = await res.text();
      let data = {};
      try {
        data = JSON.parse(rawText);
      } catch {
        throw new Error(`服务器异常 (HTTP ${res.status}): ${rawText.slice(0, 100)}`);
      }
      if (!res.ok) {
        throw new Error(data.detail || '测试发送失败');
      }
      if (data.wechat_quota) {
        _renderWechatQuota(data.wechat_quota);
      }
      alert('✅ ' + (data.message || 'PushPlus 微信测试消息发送成功！'));
    } catch (err) {
      alert('❌ 微信发送失败:\n' + err.message);
    } finally {
      btn.disabled = false;
      btn.innerHTML = originalText;
    }
  }

  function _renderWechatQuota(quota) {
    const badge = document.getElementById('wechatQuotaBadge');
    if (!badge || !quota) return;
    const sent = Number(quota.sent) || 0;
    const limit = Number(quota.limit) || 200;
    badge.textContent = `今日 ${sent}/${limit}`;
    badge.className = sent >= limit
      ? 'badge bg-danger-subtle text-danger border border-danger-subtle ms-1'
      : 'badge bg-secondary-subtle text-secondary border border-secondary-subtle ms-1';
  }

  // ─── Load global settings ────────────────────────────────────────────
  function loadGlobalSettings(data) {
    if (!data) return;
    const settings = (data.settings && typeof data.settings === 'object') ? data.settings : data;
    if (data.wechat_quota) {
      _renderWechatQuota(data.wechat_quota);
    }
    document.getElementById('binanceKey').value       = settings.binance_key      || '';
    document.getElementById('binanceSecret').value    = settings.binance_secret   || '';
    document.getElementById('httpProxy').value        = settings.http_proxy       || '';
    document.getElementById('telegramToken').value    = settings.telegram_token   || '';
    document.getElementById('telegramChatId').value   = settings.telegram_chat_id || '';
    const ppEl = document.getElementById('pushplusToken');
    if (ppEl) ppEl.value = settings.pushplus_token || '';
    document.getElementById('maxDailyLoss').value     = settings.max_daily_loss   || 5;
    const modeEl = document.getElementById('strategyMode');
    if (modeEl) {
      modeEl.value = settings.strategy_mode || 'balanced';
      updateStrategyModeDesc();
    }
    const cdEl = document.getElementById('cooldownBars');
    if (cdEl) {
      cdEl.value = (settings.cooldown_bars !== undefined && settings.cooldown_bars !== '') ? settings.cooldown_bars : '30';
    }
    const anomEnEl = document.getElementById('anomalyAlertEnabled');
    if (anomEnEl) {
      anomEnEl.checked = String(settings.anomaly_alert_enabled ?? '1') !== '0';
    }
    const anomWinEl = document.getElementById('anomalyWindowMinutes');
    if (anomWinEl) anomWinEl.value = settings.anomaly_window_minutes || '5';
    const anomAmpEl = document.getElementById('anomalyAmpThresholdPct');
    if (anomAmpEl) anomAmpEl.value = settings.anomaly_amp_threshold_pct || '8';
    const anomVolEl = document.getElementById('anomalyMinQuoteVolWan');
    if (anomVolEl) {
      const usdtVal = parseFloat(settings.anomaly_min_quote_vol_usdt ?? '10000000');
      anomVolEl.value = Number.isFinite(usdtVal) ? Math.round(usdtVal / 10000) : 1000;
    }
    const anomCdEl = document.getElementById('anomalyCooldownMinutes');
    if (anomCdEl) anomCdEl.value = settings.anomaly_cooldown_minutes || '15';

    // Independent Anomaly Auto-Trader settings (per-environment isolated)
    settingsLoaded = true;
    const aaEnEl = document.getElementById('anomalyAutoEnabled');
    if (aaEnEl) aaEnEl.checked = String(settings.anomaly_auto_enabled ?? '0') === '1';
    const aaSetVal = (id, key, def) => {
      const el = document.getElementById(id);
      if (el) el.value = (settings[key] !== undefined && settings[key] !== '') ? settings[key] : def;
    };
    aaSetVal('anomalyAutoMaxConcurrent', 'anomaly_auto_max_concurrent', '8');
    aaSetVal('anomalyAutoNotionalUsdt', 'anomaly_auto_notional_usdt', '100');
    aaSetVal('anomalyAutoLeverage', 'anomaly_auto_leverage', '2');
    aaSetVal('anomalyAutoSlPct', 'anomaly_auto_sl_pct', '45');
    aaSetVal('anomalyAutoTpHalfPct', 'anomaly_auto_tp_half_pct', '100');
    aaSetVal('anomalyAutoSlCooldownHours', 'anomaly_auto_sl_cooldown_hours', '2');
    aaSetVal('anomalyAutoVolSpikeRatio', 'anomaly_auto_vol_spike_ratio', '5');
    aaSetVal('anomalyAutoMaxPre24hAmpPct', 'anomaly_auto_max_pre_24h_amp_pct', '20');
    const aaBrkEl = document.getElementById('anomalyAutoRequireBreakout24h');
    if (aaBrkEl) aaBrkEl.checked = String(settings.anomaly_auto_require_breakout_24h ?? '1') !== '0';
    aaSetVal('anomalyAutoMax5mWickRetracePct', 'anomaly_auto_max_5m_wick_retrace_pct', '30');
    aaSetVal('anomalyAutoConfirmDelaySec', 'anomaly_auto_confirm_delay_sec', '45');
    aaSetVal('anomalyAutoMax5mGainPct', 'anomaly_auto_max_5m_gain_pct', '100');
    aaSetVal('anomalyAutoTrailDrawdownPct', 'anomaly_auto_trail_drawdown_pct', '25');
    aaSetVal('anomalyAutoHighFundingPct', 'anomaly_auto_high_funding_pct', '0.15');
    aaSetVal('anomalyAutoHighFundingStreak', 'anomaly_auto_high_funding_streak', '3');
    aaSetVal('anomalyAutoFundingProfitRatioPct', 'anomaly_auto_funding_profit_ratio_pct', '15');
    const aaStagEnEl = document.getElementById('anomalyAutoStagnationBeEnabled');
    if (aaStagEnEl) aaStagEnEl.checked = String(settings.anomaly_auto_stagnation_be_enabled ?? '1') !== '0';
    aaSetVal('anomalyAutoStagnationPeakPct', 'anomaly_auto_stagnation_peak_pct', '20');
    aaSetVal('anomalyAutoStagnationHours', 'anomaly_auto_stagnation_hours', '2');
    aaSetVal('anomalyAutoInstantBePeakPct', 'anomaly_auto_instant_be_peak_pct', '30');
    aaSetVal('anomalyAutoProfitLockPeakPct', 'anomaly_auto_profit_lock_peak_pct', '50');
    aaSetVal('anomalyAutoProfitLockSlPct', 'anomaly_auto_profit_lock_sl_pct', '15');
    const aaBoEnEl = document.getElementById('anomalyAutoBlowoffProtectEnabled');
    if (aaBoEnEl) aaBoEnEl.checked = String(settings.anomaly_auto_blowoff_protect_enabled ?? '1') !== '0';
    aaSetVal('anomalyAutoBlowoffMinGainPct', 'anomaly_auto_blowoff_min_gain_pct', '10');
    aaSetVal('anomalySubBinanceKey', 'anomaly_sub_binance_key', '');
    aaSetVal('anomalySubBinanceSecret', 'anomaly_sub_binance_secret', '');

    // Strategy 1 (Paper-only): Short Squeeze
    const sqEnEl = document.getElementById('squeezePaperEnabled');
    if (sqEnEl) sqEnEl.checked = String(settings.squeeze_paper_enabled ?? '1') !== '0';
    aaSetVal('squeezePaperMaxConcurrent', 'squeeze_paper_max_concurrent', '5');
    aaSetVal('squeezePaperNotionalUsdt', 'squeeze_paper_notional_usdt', '100');
    aaSetVal('squeezePaperLeverage', 'squeeze_paper_leverage', '3');
    aaSetVal('squeezePaperSlPct', 'squeeze_paper_sl_pct', '12');
    aaSetVal('squeezePaperTpHalfPct', 'squeeze_paper_tp_half_pct', '15');
    aaSetVal('squeezePaperTrailDdPct', 'squeeze_paper_trail_dd_pct', '6');
    aaSetVal('squeezePaperMinNegFundingPct', 'squeeze_paper_min_neg_funding_pct', '-0.25');
    aaSetVal('squeezePaperMaxNegFundingPct', 'squeeze_paper_max_neg_funding_pct', '-0.80');
    const sqVolEl = document.getElementById('squeezePaperMinVolWan');
    if (sqVolEl) {
      const sqVolVal = parseFloat(settings.squeeze_paper_min_vol_usdt ?? '10000000');
      sqVolEl.value = String(Number.isFinite(sqVolVal) ? Math.round(sqVolVal / 10000) : 1000);
    }
    aaSetVal('squeezePaperMinSettleMins', 'squeeze_paper_min_settle_mins', '15');

    // Strategy 2 (Paper + Sub-account Live): Blow-Off Short
    const boEnEl = document.getElementById('blowoffPaperEnabled');
    if (boEnEl) boEnEl.checked = String(settings.blowoff_paper_enabled ?? (IS_DEMO ? '1' : '0')) === '1';
    aaSetVal('blowoffPaperMaxConcurrent', 'blowoff_paper_max_concurrent', IS_DEMO ? '5' : '3');
    aaSetVal('blowoffPaperNotionalUsdt', 'blowoff_paper_notional_usdt', IS_DEMO ? '100' : '50');
    aaSetVal('blowoffPaperLeverage', 'blowoff_paper_leverage', IS_DEMO ? '3' : '2');
    aaSetVal('blowoffPaperSlPct', 'blowoff_paper_sl_pct', '12');
    aaSetVal('blowoffPaperTpHalfPct', 'blowoff_paper_tp_half_pct', '15');
    aaSetVal('blowoffPaperTrailDdPct', 'blowoff_paper_trail_dd_pct', '6');
    aaSetVal('blowoffPaperMin24hGainPct', 'blowoff_paper_min_24h_gain_pct', '35');
    aaSetVal('blowoffPaperFundingGuardPct', 'blowoff_paper_funding_guard_pct', '-0.30');
    aaSetVal('blowoffPaperMinPullbackPct', 'blowoff_paper_min_pullback_pct', '5');
    aaSetVal('blowoffPaperMaxPullbackPct', 'blowoff_paper_max_pullback_pct', '22');
    const boVolEl = document.getElementById('blowoffPaperMinVolWan');
    if (boVolEl) {
      const boVolVal = parseFloat(settings.blowoff_paper_min_vol_usdt ?? '20000000');
      boVolEl.value = String(Number.isFinite(boVolVal) ? Math.round(boVolVal / 10000) : 2000);
    }

    // AI Advisor settings
    const aiEnEl = document.getElementById('aiEnabled');
    if (aiEnEl) aiEnEl.checked = String(settings.ai_enabled ?? '0') === '1';
    const aiModeEl = document.getElementById('aiMode');
    if (aiModeEl) aiModeEl.value = settings.ai_mode || 'shadow';
    const aiBaseEl = document.getElementById('aiApiBase');
    const baseVal = settings.ai_api_base || 'https://api.sensenova.cn/compatible-mode/v1';
    if (aiBaseEl) aiBaseEl.value = baseVal;
    const aiKeyEl = document.getElementById('aiApiKey');
    if (aiKeyEl) aiKeyEl.value = settings.ai_api_key || '';
    const aiModelEl = document.getElementById('aiModel');
    if (aiModelEl) aiModelEl.value = settings.ai_model || 'SenseNova-V6-Pro';
    const aiConfEl = document.getElementById('aiMinConfidence');
    if (aiConfEl) aiConfEl.value = settings.ai_min_confidence || '0.70';
    const aiToEl = document.getElementById('aiTimeoutSec');
    if (aiToEl) aiToEl.value = settings.ai_timeout_sec || '5';
    const aiPresetEl = document.getElementById('aiProviderPreset');
    if (aiPresetEl) {
      if (baseVal.includes('api.sensenova.cn')) aiPresetEl.value = 'sensenova_compat';
      else if (baseVal.includes('token.sensenova.cn')) aiPresetEl.value = 'sensenova_token';
      else if (baseVal.includes('deepseek')) aiPresetEl.value = 'deepseek';
      else if (baseVal.includes('openai.com')) aiPresetEl.value = 'openai';
      else aiPresetEl.value = 'custom';
    }

    // Top navigation tabs visibility & order (per-env)
    _navTabsConfig = _normalizeNavTabsConfig(settings.ui_nav_tabs_config);
    renderNavTabsConfigEditor();
    applyNavTabsConfigToHeader(_navTabsConfig);
    try { localStorage.setItem(_NAV_STORAGE_KEY, JSON.stringify(_navTabsConfig)); } catch { /* ignore */ }
  }

  async function enableSubAccountHedgeMode() {
    if (IS_DEMO) return;
    const btn = document.getElementById('btnEnableSubHedgeMode');
    const resEl = document.getElementById('subHedgeModeResult');
    if (!btn) return;
    if (!confirm('将通过币安 API 检测并把虚拟子账户切换为「双向持仓模式（Hedge Mode）」。\n请确保子账户当前无持仓、无挂单，继续吗？')) return;
    const orig = btn.innerHTML;
    btn.disabled = true;
    btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>处理中…';
    if (resEl) { resEl.className = 'small text-secondary'; resEl.textContent = ''; }
    try {
      const res = await fetch('/api/settings/sub-account/hedge-mode?enable=true', { method: 'POST' });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(data.detail || `HTTP ${res.status}`);
      if (resEl) {
        resEl.className = data.hedge_mode ? 'small text-success fw-semibold' : 'small text-warning';
        resEl.textContent = data.hedge_mode ? '✓ 双向持仓已开启' : '单向持仓';
      }
      alert('✅ ' + (data.message || '操作成功'));
    } catch (err) {
      if (resEl) {
        resEl.className = 'small text-danger';
        resEl.textContent = '✗ 切换失败';
      }
      alert('❌ ' + err.message);
    } finally {
      btn.disabled = false;
      btn.innerHTML = orig;
    }
  }

  async function testAiConnection() {
    const btn = document.getElementById('btnTestAi');
    const resEl = document.getElementById('aiTestResult');
    if (!btn) return;
    const orig = btn.innerHTML;
    btn.disabled = true;
    btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>测试中…';
    if (resEl) { resEl.className = 'small text-secondary'; resEl.textContent = ''; }
    try {
      const res = await fetch('/api/settings/test-ai', { method: 'POST' });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(data.detail || `HTTP ${res.status}`);
      if (resEl) {
        resEl.className = 'small text-success fw-semibold';
        resEl.textContent = `✓ ${data.latency_ms}ms`;
      }
      alert('✅ ' + (data.message || 'AI 连接成功！'));
    } catch (err) {
      if (resEl) {
        resEl.className = 'small text-danger';
        resEl.textContent = '✗ 连接失败';
      }
      alert('❌ ' + err.message);
    } finally {
      btn.disabled = false;
      btn.innerHTML = orig;
    }
  }

  // ─── Save global settings ────────────────────────────────────────────
  async function saveGlobalSettings(e) {
    e.preventDefault();
    if (!settingsLoaded) {
      alert('⚠️ 设置尚未加载完成，请刷新页面后再保存，避免覆盖现有配置。');
      return;
    }
    const btn = document.querySelector('#globalSettingsForm button[type="submit"]');
    const originalText = btn ? btn.innerHTML : '';
    if (btn) {
      btn.disabled = true;
      btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>保存中…';
    }

    const payload = {
      http_proxy:       (document.getElementById('httpProxy')?.value || '').trim(),
      telegram_token:   document.getElementById('telegramToken').value.trim(),
      telegram_chat_id: document.getElementById('telegramChatId').value.trim(),
      max_daily_loss:   document.getElementById('maxDailyLoss').value.trim() || '5',
      cooldown_bars:    (document.getElementById('cooldownBars')?.value ?? '30').toString().trim() || '30',
      anomaly_auto_enabled: document.getElementById('anomalyAutoEnabled')?.checked ? '1' : '0',
      anomaly_auto_max_concurrent: (document.getElementById('anomalyAutoMaxConcurrent')?.value ?? '8').toString().trim() || '8',
      anomaly_auto_notional_usdt: (document.getElementById('anomalyAutoNotionalUsdt')?.value ?? '100').toString().trim() || '100',
      anomaly_auto_leverage: (document.getElementById('anomalyAutoLeverage')?.value ?? '2').toString().trim() || '2',
      anomaly_auto_sl_pct: (document.getElementById('anomalyAutoSlPct')?.value ?? '45').toString().trim() || '45',
      anomaly_auto_tp_half_pct: (document.getElementById('anomalyAutoTpHalfPct')?.value ?? '100').toString().trim() || '100',
      anomaly_auto_sl_cooldown_hours: (document.getElementById('anomalyAutoSlCooldownHours')?.value ?? '2').toString().trim() || '2',
      anomaly_auto_vol_spike_ratio: (document.getElementById('anomalyAutoVolSpikeRatio')?.value ?? '5').toString().trim() || '5',
      anomaly_auto_max_pre_24h_amp_pct: (document.getElementById('anomalyAutoMaxPre24hAmpPct')?.value ?? '20').toString().trim() || '20',
      anomaly_auto_require_breakout_24h: document.getElementById('anomalyAutoRequireBreakout24h')?.checked ? '1' : '0',
      anomaly_auto_max_5m_wick_retrace_pct: (document.getElementById('anomalyAutoMax5mWickRetracePct')?.value ?? '30').toString().trim() || '30',
      anomaly_auto_confirm_delay_sec: (document.getElementById('anomalyAutoConfirmDelaySec')?.value ?? '45').toString().trim() || '45',
      anomaly_auto_max_5m_gain_pct: (document.getElementById('anomalyAutoMax5mGainPct')?.value ?? '100').toString().trim() || '100',
      anomaly_auto_trail_drawdown_pct: (document.getElementById('anomalyAutoTrailDrawdownPct')?.value ?? '25').toString().trim() || '25',
      anomaly_auto_high_funding_pct: (document.getElementById('anomalyAutoHighFundingPct')?.value ?? '0.15').toString().trim() || '0.15',
      anomaly_auto_high_funding_streak: (document.getElementById('anomalyAutoHighFundingStreak')?.value ?? '3').toString().trim() || '3',
      anomaly_auto_funding_profit_ratio_pct: (document.getElementById('anomalyAutoFundingProfitRatioPct')?.value ?? '15').toString().trim() || '15',
      anomaly_auto_stagnation_be_enabled: document.getElementById('anomalyAutoStagnationBeEnabled')?.checked ? '1' : '0',
      anomaly_auto_stagnation_peak_pct: (document.getElementById('anomalyAutoStagnationPeakPct')?.value ?? '20').toString().trim() || '20',
      anomaly_auto_stagnation_hours: (document.getElementById('anomalyAutoStagnationHours')?.value ?? '2').toString().trim() || '2',
      anomaly_auto_instant_be_peak_pct: (document.getElementById('anomalyAutoInstantBePeakPct')?.value ?? '30').toString().trim() || '30',
      anomaly_auto_profit_lock_peak_pct: (document.getElementById('anomalyAutoProfitLockPeakPct')?.value ?? '50').toString().trim() || '50',
      anomaly_auto_profit_lock_sl_pct: (document.getElementById('anomalyAutoProfitLockSlPct')?.value ?? '15').toString().trim() || '15',
      anomaly_auto_blowoff_protect_enabled: document.getElementById('anomalyAutoBlowoffProtectEnabled')?.checked ? '1' : '0',
      anomaly_auto_blowoff_min_gain_pct: (document.getElementById('anomalyAutoBlowoffMinGainPct')?.value ?? '10').toString().trim() || '10',
      ui_nav_tabs_config: JSON.stringify(_navTabsConfig),
    };
    if (IS_DEMO) {
      payload.squeeze_paper_enabled = document.getElementById('squeezePaperEnabled')?.checked ? '1' : '0';
      payload.squeeze_paper_max_concurrent = (document.getElementById('squeezePaperMaxConcurrent')?.value ?? '5').toString().trim() || '5';
      payload.squeeze_paper_notional_usdt = (document.getElementById('squeezePaperNotionalUsdt')?.value ?? '100').toString().trim() || '100';
      payload.squeeze_paper_leverage = (document.getElementById('squeezePaperLeverage')?.value ?? '3').toString().trim() || '3';
      payload.squeeze_paper_sl_pct = (document.getElementById('squeezePaperSlPct')?.value ?? '12').toString().trim() || '12';
      payload.squeeze_paper_tp_half_pct = (document.getElementById('squeezePaperTpHalfPct')?.value ?? '15').toString().trim() || '15';
      payload.squeeze_paper_trail_dd_pct = (document.getElementById('squeezePaperTrailDdPct')?.value ?? '6').toString().trim() || '6';
      payload.squeeze_paper_min_neg_funding_pct = (document.getElementById('squeezePaperMinNegFundingPct')?.value ?? '-0.25').toString().trim() || '-0.25';
      payload.squeeze_paper_max_neg_funding_pct = (document.getElementById('squeezePaperMaxNegFundingPct')?.value ?? '-1.20').toString().trim() || '-1.20';
      payload.squeeze_paper_min_vol_usdt = String(Math.max(0, Math.round((parseFloat(document.getElementById('squeezePaperMinVolWan')?.value ?? '1000') || 0) * 10000)));
      payload.squeeze_paper_min_settle_mins = (document.getElementById('squeezePaperMinSettleMins')?.value ?? '15').toString().trim() || '15';
    }
    // Blow-Off Short is independently configurable in BOTH Paper and Live
    payload.blowoff_paper_enabled = document.getElementById('blowoffPaperEnabled')?.checked ? '1' : '0';
    payload.blowoff_paper_max_concurrent = (document.getElementById('blowoffPaperMaxConcurrent')?.value ?? (IS_DEMO ? '5' : '3')).toString().trim() || (IS_DEMO ? '5' : '3');
    payload.blowoff_paper_notional_usdt = (document.getElementById('blowoffPaperNotionalUsdt')?.value ?? (IS_DEMO ? '100' : '50')).toString().trim() || (IS_DEMO ? '100' : '50');
    payload.blowoff_paper_leverage = (document.getElementById('blowoffPaperLeverage')?.value ?? (IS_DEMO ? '3' : '2')).toString().trim() || (IS_DEMO ? '3' : '2');
    payload.blowoff_paper_sl_pct = (document.getElementById('blowoffPaperSlPct')?.value ?? '12').toString().trim() || '12';
    payload.blowoff_paper_tp_half_pct = (document.getElementById('blowoffPaperTpHalfPct')?.value ?? '15').toString().trim() || '15';
    payload.blowoff_paper_trail_dd_pct = (document.getElementById('blowoffPaperTrailDdPct')?.value ?? '6').toString().trim() || '6';
    payload.blowoff_paper_min_24h_gain_pct = (document.getElementById('blowoffPaperMin24hGainPct')?.value ?? '35').toString().trim() || '35';
    payload.blowoff_paper_funding_guard_pct = (document.getElementById('blowoffPaperFundingGuardPct')?.value ?? '-0.30').toString().trim() || '-0.30';
    payload.blowoff_paper_min_pullback_pct = (document.getElementById('blowoffPaperMinPullbackPct')?.value ?? '5').toString().trim() || '5';
    payload.blowoff_paper_max_pullback_pct = (document.getElementById('blowoffPaperMaxPullbackPct')?.value ?? '22').toString().trim() || '22';
    payload.blowoff_paper_min_vol_usdt = String(Math.max(0, Math.round((parseFloat(document.getElementById('blowoffPaperMinVolWan')?.value ?? '2000') || 0) * 10000)));
    if (!IS_DEMO) {
      payload.binance_key = document.getElementById('binanceKey').value.trim();
      payload.binance_secret = document.getElementById('binanceSecret').value.trim();
      const ppTokenEl = document.getElementById('pushplusToken');
      if (ppTokenEl) payload.pushplus_token = ppTokenEl.value.trim();
      payload.strategy_mode = document.getElementById('strategyMode')?.value || 'balanced';
      payload.anomaly_alert_enabled = document.getElementById('anomalyAlertEnabled')?.checked ? '1' : '0';
      payload.anomaly_window_minutes = (document.getElementById('anomalyWindowMinutes')?.value ?? '5').toString().trim() || '5';
      payload.anomaly_amp_threshold_pct = (document.getElementById('anomalyAmpThresholdPct')?.value ?? '8').toString().trim() || '8';
      payload.anomaly_min_quote_vol_usdt = String(Math.max(0, Math.round((parseFloat(document.getElementById('anomalyMinQuoteVolWan')?.value ?? '1000') || 0) * 10000)));
      payload.anomaly_cooldown_minutes = (document.getElementById('anomalyCooldownMinutes')?.value ?? '15').toString().trim() || '15';
      const subKey = (document.getElementById('anomalySubBinanceKey')?.value || '').trim();
      const subSec = (document.getElementById('anomalySubBinanceSecret')?.value || '').trim();
      if (subKey) payload.anomaly_sub_binance_key = subKey;
      if (subSec) payload.anomaly_sub_binance_secret = subSec;
      payload.ai_enabled = document.getElementById('aiEnabled')?.checked ? '1' : '0';
      payload.ai_mode = document.getElementById('aiMode')?.value || 'shadow';
      payload.ai_api_base = (document.getElementById('aiApiBase')?.value || '').trim();
      const aiKeyVal = (document.getElementById('aiApiKey')?.value || '').trim();
      if (aiKeyVal) payload.ai_api_key = aiKeyVal;
      payload.ai_model = (document.getElementById('aiModel')?.value || '').trim() || 'SenseNova-V6-Pro';
      payload.ai_min_confidence = (document.getElementById('aiMinConfidence')?.value ?? '0.70').toString().trim() || '0.70';
      payload.ai_timeout_sec = (document.getElementById('aiTimeoutSec')?.value ?? '5').toString().trim() || '5';
    }

    try {
      const res = await fetch(`/api/settings?env=${APP_ENV}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      const rawText = await res.text();
      let data = {};
      try {
        data = JSON.parse(rawText);
      } catch {
        const match = rawText.match(/<title>(.*?)<\/title>/i);
        throw new Error(`服务器网关异常 (HTTP ${res.status}): ${match ? match[1] : rawText.slice(0, 100)}`);
      }

      if (!res.ok) {
        throw new Error(data.detail || `HTTP ${res.status}: 数据库写入失败`);
      }

      // 重新加载回填确认
      loadGlobalSettings(data);

      const msg = document.getElementById('settingsSaveMsg');
      if (msg) {
        msg.className = 'mt-2 text-success small fw-bold';
        msg.textContent = '✓ 设置已成功保存并持久化至数据库！';
        msg.style.display = 'block';
        setTimeout(() => { msg.style.display = 'none'; }, 4000);
      }
      alert('✅ 全局设置已成功保存！\n刷新页面或重启服务均会持久生效。');
    } catch (err) {
      console.error('保存设置失败', err);
      alert('❌ 保存设置失败:\n' + err.message + '\n\n提示：如果是在 Ubuntu 服务器上，请检查 ma-trader/data 目录的读写权限：\nsudo chown -R $USER:$USER data && chmod 700 data');
    } finally {
      if (btn) {
        btn.disabled = false;
        btn.innerHTML = originalText;
      }
    }
  }

  // ─── Load symbols into sidebar + settings table ───────────────────────
  function loadSymbols(data) {
    symbols = data || [];
    renderSymbolTable();
    renderSidebarSymbols();
    updateBacktestSymbolSelect();
    updateStatsSymbolSelect();
  }

  // ─── Settings table ───────────────────────────────────────────────────
  function renderSymbolTable() {
    const tbody = document.getElementById('symbolTableBody');
    tbody.innerHTML = '';
    symbols.forEach(sym => {
      const tr = document.createElement('tr');
      const idNum = Number(sym.id) || 0;
      const trailR = sym.trailing_activate_r != null ? Number(sym.trailing_activate_r).toFixed(2) : '0.88';
      const beBufPct = sym.breakeven_buffer != null ? (Number(sym.breakeven_buffer) * 100).toFixed(2).replace(/0$/, '') : '0.3';
      const trailMa = (sym.trailing_ma || 'ma25').toUpperCase();
      tr.innerHTML = `
        <td class="fw-bold">${_esc(sym.symbol)}</td>
        <td>${_esc(sym.timeframe)}</td>
        <td>${_esc(sym.htf_timeframe)}</td>
        <td>${_esc(sym.confirm_candles)}</td>
        <td>${_esc(sym.leverage)}x</td>
        <td>${(Number(sym.risk_per_trade) * 100).toFixed(1)}%</td>
        <td>${_esc(sym.rr_ratio)}</td>
        <td class="small text-secondary">${trailR}R / +${beBufPct}% / ${_esc(trailMa)}</td>
        <td>${sym.enabled ? '<span style="color:#3fb950">✅</span>' : '<span style="color:#f85149">❌</span>'}</td>
        <td>
          <button class="btn btn-xs btn-outline-secondary me-1" onclick="SettingsManager.editSymbol(${idNum})">编辑</button>
          <button class="btn btn-xs btn-outline-danger" onclick="SettingsManager.deleteSymbol(${idNum})">删除</button>
        </td>
      `;
      tbody.appendChild(tr);
    });
  }

  // ─── Sidebar symbols ──────────────────────────────────────────────────
  function renderSidebarSymbols() {
    const list = document.getElementById('symbolList');
    list.innerHTML = '';
    symbols.forEach(sym => {
      const safeSym = _esc(sym.symbol);
      const li = document.createElement('li');
      li.className = 'symbol-item';
      li.dataset.symbol = sym.symbol;
      li.innerHTML = `
        <div class="flex-fill">
          <div class="symbol-name">${safeSym}</div>
          <div class="symbol-price" id="price-${safeSym}">—</div>
        </div>
        <div class="symbol-dir flat" id="dir-${safeSym}">—</div>
      `;
      li.addEventListener('click', () => AppController.switchSymbol(sym.symbol));
      list.appendChild(li);
    });
    // Activate first
    if (symbols.length) {
      list.querySelector('.symbol-item')?.classList.add('active');
    }
  }

  function getSymbolConfig(symbolName) {
    if (!symbolName) return null;
    const target = String(symbolName).toUpperCase().trim();
    return symbols.find(s => s.symbol === target) || null;
  }

  // ─── Update other selects ──────────────────────────────────────────────
  function updateBacktestSymbolSelect() {
    const sel = document.getElementById('btSymbol');
    sel.innerHTML = symbols.map(s => `<option value="${_esc(s.symbol)}">${_esc(s.symbol)}</option>`).join('');
    if (typeof BacktestManager !== 'undefined' && BacktestManager.syncSymbolParams) {
      BacktestManager.syncSymbolParams(sel.value);
    }
  }

  function updateStatsSymbolSelect() {
    const sel = document.getElementById('statsSymbol');
    sel.innerHTML = '<option value="">全部交易对</option>' +
      symbols.map(s => `<option value="${_esc(s.symbol)}">${_esc(s.symbol)}</option>`).join('');
  }

  // ─── Add modal ────────────────────────────────────────────────────────
  function openAddModal() {
    editingId = null;
    document.getElementById('symbolModalTitle').textContent = '添加交易对';
    document.getElementById('symbolId').value  = '';
    document.getElementById('symSymbol').value = '';
    document.getElementById('symTf').value     = '1m';
    document.getElementById('symHtf').value    = '15m';
    document.getElementById('symConfirm').value = 3;
    document.getElementById('symConfirmVal').textContent = '3';
    document.getElementById('symLeverage').value = 8;
    document.getElementById('symRisk').value     = 1.2;
    document.getElementById('symRR').value       = 1.5;
    document.getElementById('symTrailR').value   = 0.88;
    document.getElementById('symBeBuf').value    = 0.3;
    document.getElementById('symTrailingMa').value = 'ma25';
    document.getElementById('symEnabled').checked = true;
    document.getElementById('symSymbol').disabled = false;
    modalInstance.show();
  }

  function editSymbol(id) {
    const sym = symbols.find(s => s.id === id);
    if (!sym) return;
    editingId = id;
    document.getElementById('symbolModalTitle').textContent = '编辑交易对';
    document.getElementById('symbolId').value   = id;
    document.getElementById('symSymbol').value  = sym.symbol;
    document.getElementById('symTf').value      = sym.timeframe;
    document.getElementById('symHtf').value     = sym.htf_timeframe;
    document.getElementById('symConfirm').value = sym.confirm_candles;
    document.getElementById('symConfirmVal').textContent = sym.confirm_candles;
    document.getElementById('symLeverage').value = sym.leverage;
    document.getElementById('symRisk').value     = (sym.risk_per_trade * 100).toFixed(1);
    document.getElementById('symRR').value       = sym.rr_ratio;
    document.getElementById('symTrailR').value   = sym.trailing_activate_r != null ? sym.trailing_activate_r : 0.88;
    document.getElementById('symBeBuf').value    = sym.breakeven_buffer != null ? Number((sym.breakeven_buffer * 100).toFixed(3)) : 0.3;
    document.getElementById('symTrailingMa').value = (sym.trailing_ma || 'ma25').toLowerCase();
    document.getElementById('symEnabled').checked = Boolean(sym.enabled);
    document.getElementById('symSymbol').disabled = true;
    modalInstance.show();
  }

  async function deleteSymbol(id) {
    if (!confirm('确定要删除该交易对吗？')) return;
    const removed = symbols.find(s => s.id === id);
    try {
      const res = await fetch(`/api/symbols/${id}`, { method: 'DELETE' });
      if (res.ok) {
        symbols = symbols.filter(s => s.id !== id);
        renderSymbolTable();
        renderSidebarSymbols();
        updateBacktestSymbolSelect();
        updateStatsSymbolSelect();
        if (removed && symbols.length > 0 && typeof AppController !== 'undefined' && AppController.switchSymbol) {
          AppController.switchSymbol(symbols[0].symbol);
        }
      }
    } catch (err) {
      console.error('删除失败', err);
    }
  }

  async function saveSymbol() {
    const payload = {
      symbol:          document.getElementById('symSymbol').value.toUpperCase().trim(),
      is_paper:        IS_DEMO,
      timeframe:       document.getElementById('symTf').value,
      htf_timeframe:   document.getElementById('symHtf').value,
      confirm_candles: parseInt(document.getElementById('symConfirm').value),
      leverage:        parseInt(document.getElementById('symLeverage').value),
      risk_per_trade:  parseFloat(document.getElementById('symRisk').value) / 100,
      rr_ratio:        parseFloat(document.getElementById('symRR').value),
      trailing_activate_r: parseFloat(document.getElementById('symTrailR').value),
      breakeven_buffer:    parseFloat(document.getElementById('symBeBuf').value) / 100,
      trailing_ma:         document.getElementById('symTrailingMa')?.value || 'ma25',
      enabled:         Boolean(document.getElementById('symEnabled').checked)
    };

    try {
      let res;
      if (editingId) {
        res = await fetch(`/api/symbols/${editingId}`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload)
        });
      } else {
        res = await fetch('/api/symbols', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload)
        });
      }
      if (res.ok) {
        const data = await res.json();
        if (editingId) {
          symbols = symbols.map(s => s.id === editingId ? data : s);
        } else {
          symbols.push(data);
        }
        renderSymbolTable();
        renderSidebarSymbols();
        updateBacktestSymbolSelect();
        updateStatsSymbolSelect();
        modalInstance.hide();
      } else {
        const err = await res.json().catch(() => ({}));
        const detail = Array.isArray(err.detail)
          ? err.detail.map(d => d.msg || JSON.stringify(d)).join('; ')
          : (err.detail || `HTTP ${res.status}`);
        alert('保存交易对失败: ' + detail);
      }
    } catch (err) {
      console.error('保存交易对失败', err);
    }
  }

  // ─── Live update sidebar price / direction ────────────────────────────
  function updateSymbolPrice(symbol, price) {
    const el = document.getElementById(`price-${symbol}`);
    if (!el || price == null) return;
    const fmt = typeof window.fmtSmartPrice === 'function' ? window.fmtSmartPrice(price) : price.toLocaleString();
    el.textContent = fmt;
  }

  function updateSymbolDirection(symbol, direction) {
    const el = document.getElementById(`dir-${symbol}`);
    if (!el) return;
    el.className = 'symbol-dir';
    if (direction === 'long_aligned')  { el.classList.add('long');  el.textContent = '▲'; }
    else if (direction === 'short_aligned') { el.classList.add('short'); el.textContent = '▼'; }
    else { el.classList.add('flat'); el.textContent = '—'; }
  }

  // ─── Top Navigation Tabs Visibility & Order (Per-Env) ────────────────
  const _NAV_STORAGE_KEY = `ma_nav_tabs_${APP_ENV}`;
  const _ALL_NAV_TABS = [
    { id: 'tabChart', label: '实时图表', paperOnly: false },
    { id: 'tabTrades', label: '交易记录', paperOnly: false },
    { id: 'tabStats', label: '统计', paperOnly: false },
    { id: 'tabAnomalyLogs', label: '异动查询', paperOnly: false },
    { id: 'tabShortSqueeze', label: '负费率逼空', paperOnly: true },
    { id: 'tabBlowOffShort', label: '衰竭做空', paperOnly: false },
    { id: 'tabBacktest', label: '回测', paperOnly: true },
    { id: 'tabSettings', label: '设置', paperOnly: false, locked: true },
    { id: 'tabLogs', label: '日志', paperOnly: false },
    { id: 'tabStrategy', label: '策略说明', paperOnly: false },
  ];
  let _navTabsConfig = [];
  let _navDragIdx = -1;

  function _envAllowedNavTabs() {
    return _ALL_NAV_TABS.filter(t => IS_DEMO || !t.paperOnly);
  }

  function _normalizeNavTabsConfig(raw) {
    const allowed = _envAllowedNavTabs();
    const byId = new Map(allowed.map(t => [t.id, t]));
    let parsed = [];
    if (typeof raw === 'string' && raw.trim()) {
      try {
        const tmp = JSON.parse(raw);
        if (Array.isArray(tmp)) parsed = tmp;
      } catch { /* ignore */ }
    } else if (Array.isArray(raw)) {
      parsed = raw;
    }
    const seen = new Set();
    const out = [];
    parsed.forEach(item => {
      if (!item || typeof item.id !== 'string') return;
      const meta = byId.get(item.id);
      if (!meta || seen.has(meta.id)) return;
      seen.add(meta.id);
      out.push({ id: meta.id, visible: meta.locked ? true : Boolean(item.visible !== false) });
    });
    allowed.forEach(meta => {
      if (!seen.has(meta.id)) {
        out.push({ id: meta.id, visible: true });
      }
    });
    return out;
  }

  function applyNavTabsConfigToHeader(cfgList) {
    const navUl = document.getElementById('mainTabs');
    if (!navUl) return;
    const list = _normalizeNavTabsConfig(cfgList);
    const liByTabId = new Map();
    navUl.querySelectorAll(':scope > li.nav-item').forEach(li => {
      const a = li.querySelector('a.nav-link[href^="#"]');
      if (!a) return;
      const tid = a.getAttribute('href').slice(1);
      liByTabId.set(tid, li);
    });

    _ALL_NAV_TABS.forEach(meta => {
      if (!IS_DEMO && meta.paperOnly) {
        const li = liByTabId.get(meta.id);
        if (li) li.style.display = 'none';
      }
    });

    let activeHidden = false;
    let firstVisibleLink = null;
    list.forEach(item => {
      const li = liByTabId.get(item.id);
      if (!li) return;
      navUl.appendChild(li);
      li.style.display = item.visible ? '' : 'none';
      const a = li.querySelector('a.nav-link');
      if (item.visible && !firstVisibleLink && a) firstVisibleLink = a;
      if (!item.visible && a && a.classList.contains('active')) activeHidden = true;
    });

    if (activeHidden && firstVisibleLink && typeof bootstrap !== 'undefined') {
      bootstrap.Tab.getOrCreateInstance(firstVisibleLink).show();
    }
  }

  function renderNavTabsConfigEditor() {
    const box = document.getElementById('navTabsConfigList');
    if (!box) return;
    const metaById = new Map(_ALL_NAV_TABS.map(t => [t.id, t]));
    box.innerHTML = _navTabsConfig.map((item, idx) => {
      const meta = metaById.get(item.id) || { label: item.id, locked: false };
      const isFirst = idx === 0;
      const isLast = idx === _navTabsConfig.length - 1;
      const lockBadge = meta.locked
        ? '<span class="badge bg-secondary-subtle text-secondary ms-1" style="font-size:9px">必显</span>'
        : '';
      return `
        <div class="d-flex align-items-center justify-content-between px-2 py-1 rounded border border-secondary-subtle nav-tab-cfg-row"
             draggable="true" data-nav-idx="${idx}" style="cursor:grab;">
          <div class="d-flex align-items-center gap-2">
            <i class="fa-solid fa-grip-vertical text-secondary" style="font-size:11px;opacity:.7;"></i>
            <div class="form-check form-switch mb-0">
              <input class="form-check-input nav-tab-vis-chk" type="checkbox" role="switch"
                     data-nav-idx="${idx}" ${item.visible ? 'checked' : ''} ${meta.locked ? 'disabled' : ''} />
            </div>
            <span class="small">${meta.label}${lockBadge}</span>
          </div>
          <div class="btn-group btn-group-xs" role="group">
            <button type="button" class="btn btn-outline-secondary btn-xs py-0 px-1 nav-tab-move-btn" data-dir="-1" data-nav-idx="${idx}" ${isFirst ? 'disabled' : ''} title="上移">
              <i class="fa-solid fa-arrow-up fa-2xs"></i>
            </button>
            <button type="button" class="btn btn-outline-secondary btn-xs py-0 px-1 nav-tab-move-btn" data-dir="1" data-nav-idx="${idx}" ${isLast ? 'disabled' : ''} title="下移">
              <i class="fa-solid fa-arrow-down fa-2xs"></i>
            </button>
          </div>
        </div>
      `;
    }).join('');
  }

  function initNavTabsConfigUI() {
    let cached = '';
    try { cached = localStorage.getItem(_NAV_STORAGE_KEY) || ''; } catch { /* ignore */ }
    _navTabsConfig = _normalizeNavTabsConfig(cached);
    renderNavTabsConfigEditor();
    applyNavTabsConfigToHeader(_navTabsConfig);

    const box = document.getElementById('navTabsConfigList');
    if (box) {
      box.addEventListener('change', (e) => {
        const chk = e.target.closest('.nav-tab-vis-chk');
        if (!chk) return;
        const idx = Number(chk.getAttribute('data-nav-idx'));
        if (!Number.isInteger(idx) || !_navTabsConfig[idx]) return;
        if (_navTabsConfig[idx].id === 'tabSettings') {
          chk.checked = true;
          return;
        }
        _navTabsConfig[idx].visible = chk.checked;
        applyNavTabsConfigToHeader(_navTabsConfig);
      });
      box.addEventListener('click', (e) => {
        const btn = e.target.closest('.nav-tab-move-btn');
        if (!btn) return;
        const idx = Number(btn.getAttribute('data-nav-idx'));
        const dir = Number(btn.getAttribute('data-dir'));
        const target = idx + dir;
        if (target < 0 || target >= _navTabsConfig.length) return;
        const [moved] = _navTabsConfig.splice(idx, 1);
        _navTabsConfig.splice(target, 0, moved);
        renderNavTabsConfigEditor();
        applyNavTabsConfigToHeader(_navTabsConfig);
      });
      box.addEventListener('dragstart', (e) => {
        const row = e.target.closest('.nav-tab-cfg-row');
        if (!row) return;
        _navDragIdx = Number(row.getAttribute('data-nav-idx'));
        if (e.dataTransfer) {
          e.dataTransfer.effectAllowed = 'move';
          e.dataTransfer.setData('text/plain', String(_navDragIdx));
        }
        row.style.opacity = '0.5';
      });
      box.addEventListener('dragend', (e) => {
        const row = e.target.closest('.nav-tab-cfg-row');
        if (row) row.style.opacity = '';
        _navDragIdx = -1;
      });
      box.addEventListener('dragover', (e) => {
        if (_navDragIdx >= 0) e.preventDefault();
      });
      box.addEventListener('drop', (e) => {
        e.preventDefault();
        const row = e.target.closest('.nav-tab-cfg-row');
        if (!row || _navDragIdx < 0) return;
        const dropIdx = Number(row.getAttribute('data-nav-idx'));
        if (!Number.isInteger(dropIdx) || dropIdx === _navDragIdx) return;
        const [moved] = _navTabsConfig.splice(_navDragIdx, 1);
        _navTabsConfig.splice(dropIdx, 0, moved);
        _navDragIdx = -1;
        renderNavTabsConfigEditor();
        applyNavTabsConfigToHeader(_navTabsConfig);
      });
    }

    const btnReset = document.getElementById('btnResetNavTabsConfig');
    if (btnReset) {
      btnReset.addEventListener('click', () => {
        _navTabsConfig = _normalizeNavTabsConfig([]);
        renderNavTabsConfigEditor();
        applyNavTabsConfigToHeader(_navTabsConfig);
      });
    }
  }

  return {
    init, loadGlobalSettings, loadSymbols,
    editSymbol, deleteSymbol, getSymbolConfig,
    updateSymbolPrice, updateSymbolDirection,
    applyNavTabsConfigToHeader
  };
})();
