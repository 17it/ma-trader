/**
 * app.js — MA 自动交易系统主控制器 (AppController)
 * 协调图表、设置、回测、统计、实时行情与 WebSocket 通信
 */

const AppController = (() => {
  const IS_DEMO = window.location.pathname.startsWith('/demo');
  const APP_ENV = IS_DEMO ? 'paper' : 'live';

  function _fmtPx(val) {
    if (typeof window.fmtSmartPrice === 'function') return window.fmtSmartPrice(val);
    const n = Number(val);
    if (val == null || val === '' || isNaN(n)) return '—';
    const a = Math.abs(n);
    if (a >= 100) return n.toFixed(2);
    if (a >= 1) return n.toFixed(4).replace(/0{1,2}$/, '');
    return n.toFixed(6).replace(/0{1,2}$/, '');
  }

  // ─── State ─────────────────────────────────────────────────────────
  const state = {
    currentSymbol: 'BTCUSDT',
    currentTimeframe: '1m',
    currentPrice: null,
    symbols: [],
    trades: [],
    signalsByMode: {},
    botRunning: false,
    paperRunning: false,
    liveRunning: false,
    paperModes: { balanced: false, breakout: false, classic: false, ribbon: false },
    paperModalOpen: false,
    ws: null,
    wsPingInterval: null,
    wsReconnectTimeout: null,
    klinesData: [],
    isLoadingHistory: false,
    hasMoreHistory: true,
    tradingMode: APP_ENV,
    tradesMode: APP_ENV,
    tradesStrategies: ['balanced', 'breakout', 'ribbon', 'classic'],
    statsStrategies: ['balanced', 'breakout', 'ribbon', 'classic'],
    archives: [],
    activeArchiveDetail: null,
    archiveDetailStrategies: ['balanced', 'breakout', 'ribbon', 'classic'],
    tradesPage: 1,
    tradesPageSize: 20,
    tradesTimeRange: 'ALL',
    tradesTimeStart: '',
    tradesTimeEnd: '',
    logs: [],
    logsTypeFilter: '',
    logsPage: 1,
    logsPageSize: 20,
    logsTotal: 0,
    logsTotalPages: 1,
    sysLogs: [],
    sysLogsLevelFilter: '',
    sysLogsKeyword: '',
    sysLogsPage: 1,
    sysLogsPageSize: 20,
    sysLogsTotal: 0,
    sysLogsTotalPages: 1,
    anomalyLogs: [],
    anomalyLogsDirFilter: '',
    anomalyLogsDaysFilter: 30,
    anomalyLogsKeyword: '',
    anomalyLogsPage: 1,
    anomalyLogsPageSize: 20,
    anomalyLogsTotal: 0,
    anomalyLogsTotalPages: 1,
    anomalyTradesStatusFilter: 'active'
  };

  // ─── Initialization ────────────────────────────────────────────────
  async function init() {
    console.log('[App] Initializing MA Trader App...');

    // 0. Setup Theme (Day / Night mode)
    setupTheme();

    // 0.02 Apply single-environment layout (/ = live, /demo = paper)
    applyEnvironmentLayout();

    // 0.05 Setup collapsible sidebar (collapsed by default on small screens)
    setupSidebar();

    // 0.1 Check Authentication (protect frontend dashboard)
    if (typeof AuthManager !== 'undefined') {
      AuthManager.init();
      const authed = await AuthManager.checkAuth();
      if (!authed) {
        console.log('[App] User not authenticated. Displaying login overlay...');
        return;
      }
    }

    // 1. Setup DOM Event Listeners BEFORE SettingsManager.init() so shown.bs.tab triggers load on hidden-chart reload (P1-6)
    setupEventListeners();

    // 2. Init Sub-managers
    if (typeof ChartManager !== 'undefined') {
      ChartManager.init();
      ChartManager.setOnReachStart(() => {
        loadMoreHistoryKlines();
      });
    }
    if (typeof SettingsManager !== 'undefined') SettingsManager.init();
    if (typeof BacktestManager !== 'undefined') BacktestManager.init();

    // 3. Start Clock
    updateClock();
    setInterval(updateClock, 1000);

    // 4. Initial HTTP Data Load (isolated so one failure does not block the chart)
    try { await loadSettings(); } catch (e) { console.warn(e); }
    try { await loadSymbols(); } catch (e) { console.warn(e); }
    try { await checkBotStatus(); } catch (e) { console.warn(e); }
    try { await loadTrades(); } catch (e) { console.warn(e); }
    try { await loadArchivesList(); } catch (e) { console.warn(e); }
    try { await loadStats(); } catch (e) { console.warn(e); }
    try { await hydrateHomepageLogBox(); } catch (e) { console.warn(e); }

    // Ensure chart is loaded and resized once initial flex layout settles
    if (!state.klinesData || state.klinesData.length === 0) {
      try { await loadKlines(); } catch (e) { console.warn(e); }
    }
    if (typeof ChartManager !== 'undefined' && ChartManager.resize) {
      requestAnimationFrame(() => ChartManager.resize());
      setTimeout(() => ChartManager.resize(), 120);
    }

    // 5. Connect local WebSocket for trade alerts and bot status
    connectWS();

    // 6. Connect Binance official public Kline WebSocket for real-time live streaming (no polling)
    connectBinanceStream(state.currentSymbol, state.currentTimeframe);
  }

  // ─── DOM Event Listeners ───────────────────────────────────────────
  function setupEventListeners() {
    // Timeframe buttons
    document.querySelectorAll('#tfBtns .tf-btn').forEach(btn => {
      btn.addEventListener('click', (e) => {
        const tf = e.currentTarget.dataset.tf;
        switchTimeframe(tf);
      });
    });

    // Dual Bot Toggles (Paper & Live independent start / stop with Modal Confirm)
    const btnPaperToggle = document.getElementById('btnPaperToggle');
    const btnLiveToggle  = document.getElementById('btnLiveToggle');
    if (btnPaperToggle) btnPaperToggle.addEventListener('click', () => handleBotToggleClick('paper'));
    if (btnLiveToggle)  btnLiveToggle.addEventListener('click', () => handleBotToggleClick('live'));

    // Refresh symbols
    const btnRefSym = document.getElementById('btnRefreshSymbols');
    if (btnRefSym) btnRefSym.addEventListener('click', loadSymbols);

    // Refresh stats
    const btnRefStats = document.getElementById('btnRefreshStats');
    if (btnRefStats) btnRefStats.addEventListener('click', loadStats);

    // Stats filters change
    ['statsSymbol', 'statsDays', 'statsMode'].forEach(id => {
      const el = document.getElementById(id);
      if (el) el.addEventListener('change', loadStats);
    });
    _bindStrategyToggleGroup('statsStrategyBtns', () => state.statsStrategies, (next) => {
      state.statsStrategies = next;
      loadStats();
    });

    // Tab switch triggers
    const tabChartLink = document.querySelector('a[href="#tabChart"]');
    if (tabChartLink) {
      tabChartLink.addEventListener('shown.bs.tab', () => {
        if (typeof ChartManager !== 'undefined' && ChartManager.resize) {
          ChartManager.resize();
          setTimeout(() => ChartManager.resize(), 60);
        }
      });
    }
    const tabStatsLink = document.querySelector('a[href="#tabStats"]');
    if (tabStatsLink) {
      tabStatsLink.addEventListener('shown.bs.tab', () => {
        loadStats();
        if (typeof StatsCharts !== 'undefined' && StatsCharts.resize) {
          setTimeout(() => StatsCharts.resize(), 60);
        }
      });
    }
    const tabTradesLink = document.querySelector('a[href="#tabTrades"]');
    if (tabTradesLink) {
      tabTradesLink.addEventListener('shown.bs.tab', () => {
        loadTrades();
        if (typeof TradesEquityChart !== 'undefined') {
          setTimeout(() => TradesEquityChart.resize(), 60);
        }
      });
    }
    const tradesEqSym = document.getElementById('tradesEquitySymbol');
    if (tradesEqSym) {
      tradesEqSym.addEventListener('change', () => {
        state.tradesPage = 1;
        renderTradesView();
      });
    }
    const tradesTimeRange = document.getElementById('tradesTimeRange');
    const tradesCustomTimeWrap = document.getElementById('tradesCustomTimeWrap');
    const tradesTimeStart = document.getElementById('tradesTimeStart');
    const tradesTimeEnd = document.getElementById('tradesTimeEnd');
    const btnTradesTimeReset = document.getElementById('btnTradesTimeReset');
    if (tradesTimeRange) {
      tradesTimeRange.addEventListener('change', () => {
        state.tradesTimeRange = tradesTimeRange.value || 'ALL';
        if (tradesCustomTimeWrap) {
          const isCustom = state.tradesTimeRange === 'custom';
          tradesCustomTimeWrap.classList.toggle('d-none', !isCustom);
          tradesCustomTimeWrap.classList.toggle('d-flex', isCustom);
        }
        state.tradesPage = 1;
        renderTradesView();
      });
    }
    if (tradesTimeStart) {
      tradesTimeStart.addEventListener('change', () => {
        state.tradesTimeStart = tradesTimeStart.value || '';
        state.tradesPage = 1;
        renderTradesView();
      });
    }
    if (tradesTimeEnd) {
      tradesTimeEnd.addEventListener('change', () => {
        state.tradesTimeEnd = tradesTimeEnd.value || '';
        state.tradesPage = 1;
        renderTradesView();
      });
    }
    if (btnTradesTimeReset) {
      btnTradesTimeReset.addEventListener('click', () => {
        state.tradesTimeRange = 'ALL';
        state.tradesTimeStart = '';
        state.tradesTimeEnd = '';
        if (tradesTimeRange) tradesTimeRange.value = 'ALL';
        if (tradesTimeStart) tradesTimeStart.value = '';
        if (tradesTimeEnd) tradesTimeEnd.value = '';
        if (tradesCustomTimeWrap) {
          tradesCustomTimeWrap.classList.add('d-none');
          tradesCustomTimeWrap.classList.remove('d-flex');
        }
        state.tradesPage = 1;
        renderTradesView();
      });
    }
    _bindStrategyToggleGroup('tradesStrategyBtns', () => state.tradesStrategies, (next) => {
      state.tradesStrategies = next;
      state.tradesPage = 1;
      renderTradesView();
    });
    const tradesModeWrap = document.getElementById('tradesModeTabs');
    if (tradesModeWrap) {
      tradesModeWrap.querySelectorAll('button[data-mode]').forEach(btn => {
        btn.addEventListener('click', () => {
          state.tradesMode = btn.getAttribute('data-mode') || 'paper';
          state.tradesPage = 1;
          tradesModeWrap.querySelectorAll('button[data-mode]').forEach(b => {
            const isActive = b === btn;
            b.classList.toggle('active', isActive);
            if (isActive) {
              b.className = b.getAttribute('data-mode') === 'live'
                ? 'btn btn-danger active'
                : 'btn btn-primary active';
            } else {
              b.className = 'btn btn-outline-secondary';
            }
          });
          renderTradesView();
        });
      });
    }
    const tabSettingsLink = document.querySelector('a[href="#tabSettings"]');
    if (tabSettingsLink) {
      tabSettingsLink.addEventListener('shown.bs.tab', loadSettings);
    }

    const tabLogsLink = document.querySelector('a[href="#tabLogs"]');
    if (tabLogsLink) {
      tabLogsLink.addEventListener('shown.bs.tab', () => {
        const sysPane = document.getElementById('tabSystemLogs');
        if (sysPane && sysPane.classList.contains('active')) {
          loadSystemLogs();
        } else {
          loadOperationLogs();
        }
      });
    }
    const subTabOpLogsLink = document.querySelector('a[href="#subTabOpLogs"]');
    if (subTabOpLogsLink) {
      subTabOpLogsLink.addEventListener('shown.bs.tab', loadOperationLogs);
    }

    const logsTypeWrap = document.getElementById('logsTypeFilter');
    if (logsTypeWrap) {
      logsTypeWrap.querySelectorAll('button[data-log-type]').forEach(btn => {
        btn.addEventListener('click', () => {
          state.logsTypeFilter = btn.getAttribute('data-log-type') || '';
          state.logsPage = 1;
          logsTypeWrap.querySelectorAll('button[data-log-type]').forEach(b => {
            const isActive = b === btn;
            b.className = isActive ? 'btn btn-primary active' : 'btn btn-outline-secondary';
          });
          loadOperationLogs();
        });
      });
    }
    const btnRefreshLogs = document.getElementById('btnRefreshLogs');
    if (btnRefreshLogs) btnRefreshLogs.addEventListener('click', loadOperationLogs);
    const btnClearLogs = document.getElementById('btnClearLogs');
    if (btnClearLogs) btnClearLogs.addEventListener('click', clearOperationLogs);

    // Anomaly Logs tab & filters
    const tabAnomalyLogsLink = document.querySelector('a[href="#tabAnomalyLogs"]');
    if (tabAnomalyLogsLink) {
      tabAnomalyLogsLink.addEventListener('shown.bs.tab', () => {
        loadAnomalyTrades();
        loadAnomalyLogs();
        refreshStrategyArchiveCount('anomaly');
      });
    }
    const atStatusWrap = document.getElementById('anomalyTradesStatusFilter');
    if (atStatusWrap) {
      atStatusWrap.querySelectorAll('button[data-at-status]').forEach(btn => {
        btn.addEventListener('click', () => {
          state.anomalyTradesStatusFilter = btn.getAttribute('data-at-status') || 'all';
          state.anomalyTradesPage = 1;
          atStatusWrap.querySelectorAll('button[data-at-status]').forEach(b => {
            b.className = (b === btn) ? 'btn btn-primary active' : 'btn btn-outline-secondary';
          });
          loadAnomalyTrades();
        });
      });
    }
    const btnJumpAnomalyDocs = document.getElementById('btnJumpAnomalyDocs');
    if (btnJumpAnomalyDocs) {
      btnJumpAnomalyDocs.addEventListener('click', () => {
        const stratTab = document.querySelector('a[href="#tabStrategy"]');
        if (stratTab) {
          bootstrap.Tab.getOrCreateInstance(stratTab).show();
          setTimeout(() => {
            const card = document.getElementById('anomalyStrategyDocsCard');
            if (card) card.scrollIntoView({ behavior: 'smooth', block: 'start' });
          }, 180);
        }
      });
    }
    const btnRefreshAnomalyTrades = document.getElementById('btnRefreshAnomalyTrades');
    if (btnRefreshAnomalyTrades) btnRefreshAnomalyTrades.addEventListener('click', loadAnomalyTrades);
    const btnClearAnomalyTrades = document.getElementById('btnClearAnomalyTrades');
    if (btnClearAnomalyTrades) btnClearAnomalyTrades.addEventListener('click', clearClosedAnomalyTrades);

    // Delegated click handler for anomaly trades (symbol -> K-line popup, close button -> manual close)
    const _handleAnomalyTradeClick = async (e) => {
      const symBtn = e.target.closest('.anomaly-symbol-link');
      if (symBtn) {
        const sym = symBtn.getAttribute('data-symbol');
        const tid = Number(symBtn.getAttribute('data-trade-id') || 0);
        if (sym) openAnomalyTradeKlineModal(sym, tid);
        return;
      }
      const closeBtn = e.target.closest('.btn-close-anomaly-trade');
      if (closeBtn) {
        const tid = closeBtn.getAttribute('data-trade-id');
        if (!tid || !confirm(`确定按市价手动平仓异动单 #${tid} 吗？`)) return;
        try {
          const res = await fetch(`/api/anomaly-trades/${tid}/close?mode=${APP_ENV}`, { method: 'POST' });
          if (res.ok) {
            loadAnomalyTrades();
          } else {
            const errData = await res.json().catch(() => ({}));
            alert('❌ 异动单平仓失败：' + (errData.detail || `HTTP ${res.status}`));
          }
        } catch (err) {
          console.error('[App] Manual close anomaly trade error:', err);
          alert('❌ 异动单平仓请求异常：' + (err.message || err));
        }
      }
    };
    const atBodyEl = document.getElementById('anomalyTradesTableBody');
    const atMobileEl = document.getElementById('anomalyTradesMobileList');
    if (atBodyEl) atBodyEl.addEventListener('click', _handleAnomalyTradeClick);
    if (atMobileEl) atMobileEl.addEventListener('click', _handleAnomalyTradeClick);
    setupPaperAlphaUI();
    setupStrategyArchivesUI();
    const anomalyDirWrap = document.getElementById('anomalyLogsDirFilter');
    if (anomalyDirWrap) {
      anomalyDirWrap.querySelectorAll('button[data-anomaly-dir]').forEach(btn => {
        btn.addEventListener('click', () => {
          state.anomalyLogsDirFilter = btn.getAttribute('data-anomaly-dir') || '';
          state.anomalyLogsPage = 1;
          anomalyDirWrap.querySelectorAll('button[data-anomaly-dir]').forEach(b => {
            b.className = (b === btn) ? 'btn btn-primary active' : 'btn btn-outline-secondary';
          });
          loadAnomalyLogs();
        });
      });
    }
    const anomalyDaysSel = document.getElementById('anomalyLogsDaysFilter');
    if (anomalyDaysSel) {
      anomalyDaysSel.addEventListener('change', () => {
        state.anomalyLogsDaysFilter = parseInt(anomalyDaysSel.value, 10) || 0;
        state.anomalyLogsPage = 1;
        loadAnomalyLogs();
      });
    }
    const anomalyKwInput = document.getElementById('anomalyLogKeyword');
    let anomalyKwTimer = null;
    if (anomalyKwInput) {
      anomalyKwInput.addEventListener('input', () => {
        clearTimeout(anomalyKwTimer);
        anomalyKwTimer = setTimeout(() => {
          state.anomalyLogsKeyword = anomalyKwInput.value.trim();
          state.anomalyLogsPage = 1;
          loadAnomalyLogs();
        }, 300);
      });
      anomalyKwInput.addEventListener('keydown', (e) => {
        if (e.key === 'Enter') {
          e.preventDefault();
          clearTimeout(anomalyKwTimer);
          state.anomalyLogsKeyword = anomalyKwInput.value.trim();
          state.anomalyLogsPage = 1;
          loadAnomalyLogs();
        }
      });
    }
    const btnSearchAnomalyLogs = document.getElementById('btnSearchAnomalyLogs');
    if (btnSearchAnomalyLogs) {
      btnSearchAnomalyLogs.addEventListener('click', () => {
        state.anomalyLogsKeyword = (document.getElementById('anomalyLogKeyword')?.value || '').trim();
        state.anomalyLogsPage = 1;
        loadAnomalyLogs();
      });
    }
    const btnResetAnomalyLogKw = document.getElementById('btnResetAnomalyLogKw');
    if (btnResetAnomalyLogKw) {
      btnResetAnomalyLogKw.addEventListener('click', () => {
        const input = document.getElementById('anomalyLogKeyword');
        if (input) input.value = '';
        state.anomalyLogsKeyword = '';
        state.anomalyLogsPage = 1;
        loadAnomalyLogs();
      });
    }
    const btnRefreshAnomalyLogs = document.getElementById('btnRefreshAnomalyLogs');
    if (btnRefreshAnomalyLogs) btnRefreshAnomalyLogs.addEventListener('click', loadAnomalyLogs);
    const btnClearAnomalyLogs = document.getElementById('btnClearAnomalyLogs');
    if (btnClearAnomalyLogs) btnClearAnomalyLogs.addEventListener('click', clearAnomalyLogs);

    // System Logs tab & filters
    const tabSysLogsLink = document.querySelector('a[href="#tabSystemLogs"]');
    if (tabSysLogsLink) {
      tabSysLogsLink.addEventListener('shown.bs.tab', loadSystemLogs);
    }
    const sysLevelWrap = document.getElementById('sysLogsLevelFilter');
    if (sysLevelWrap) {
      sysLevelWrap.querySelectorAll('button[data-sys-level]').forEach(btn => {
        btn.addEventListener('click', () => {
          state.sysLogsLevelFilter = btn.getAttribute('data-sys-level') || '';
          state.sysLogsPage = 1;
          sysLevelWrap.querySelectorAll('button[data-sys-level]').forEach(b => {
            b.className = (b === btn) ? 'btn btn-primary active' : 'btn btn-outline-secondary';
          });
          loadSystemLogs();
        });
      });
    }
    const sysKwInput = document.getElementById('sysLogKeyword');
    let sysKwTimer = null;
    if (sysKwInput) {
      sysKwInput.addEventListener('input', () => {
        clearTimeout(sysKwTimer);
        sysKwTimer = setTimeout(() => {
          state.sysLogsKeyword = sysKwInput.value.trim();
          state.sysLogsPage = 1;
          loadSystemLogs();
        }, 300);
      });
      sysKwInput.addEventListener('keydown', (e) => {
        if (e.key === 'Enter') {
          e.preventDefault();
          clearTimeout(sysKwTimer);
          state.sysLogsKeyword = sysKwInput.value.trim();
          state.sysLogsPage = 1;
          loadSystemLogs();
        }
      });
    }
    const btnSearchSysLogs = document.getElementById('btnSearchSysLogs');
    if (btnSearchSysLogs) {
      btnSearchSysLogs.addEventListener('click', () => {
        state.sysLogsKeyword = (document.getElementById('sysLogKeyword')?.value || '').trim();
        state.sysLogsPage = 1;
        loadSystemLogs();
      });
    }
    const btnResetSysLogKw = document.getElementById('btnResetSysLogKw');
    if (btnResetSysLogKw) {
      btnResetSysLogKw.addEventListener('click', () => {
        const input = document.getElementById('sysLogKeyword');
        if (input) input.value = '';
        state.sysLogsKeyword = '';
        state.sysLogsPage = 1;
        loadSystemLogs();
      });
    }
    const btnRefreshSysLogs = document.getElementById('btnRefreshSysLogs');
    if (btnRefreshSysLogs) btnRefreshSysLogs.addEventListener('click', loadSystemLogs);
    const btnClearSysLogs = document.getElementById('btnClearSysLogs');
    if (btnClearSysLogs) btnClearSysLogs.addEventListener('click', clearSystemLogs);

    // Theme toggle (Day / Night mode)
    const btnThemeToggle = document.getElementById('btnThemeToggle');
    if (btnThemeToggle) {
      btnThemeToggle.addEventListener('click', toggleTheme);
    }

    // Sidebar collapse/expand toggle
    const btnToggleSidebar = document.getElementById('btnToggleSidebar');
    if (btnToggleSidebar) {
      btnToggleSidebar.addEventListener('click', toggleSidebar);
    }

    // Simulate Trade Buttons (if present in DOM)
    const btnSimLong = document.getElementById('btnSimLong');
    const btnSimShort = document.getElementById('btnSimShort');
    if (btnSimLong) btnSimLong.addEventListener('click', () => simulateTrade('long'));
    if (btnSimShort) btnSimShort.addEventListener('click', () => simulateTrade('short'));

    // Clear & Archive trades buttons
    const btnClearTrades = document.getElementById('btnClearTrades');
    if (btnClearTrades) btnClearTrades.addEventListener('click', clearAllTrades);
    const btnArchiveTrades = document.getElementById('btnArchiveTrades');
    if (btnArchiveTrades) btnArchiveTrades.addEventListener('click', openArchiveConfirmModal);
    const btnConfirmArchiveAction = document.getElementById('btnConfirmArchiveAction');
    if (btnConfirmArchiveAction) btnConfirmArchiveAction.addEventListener('click', executeArchiveTrades);
    const btnViewArchives = document.getElementById('btnViewArchives');
    if (btnViewArchives) btnViewArchives.addEventListener('click', openArchivesModal);
    const btnTradesKline = document.getElementById('btnTradesKline');
    if (btnTradesKline) btnTradesKline.addEventListener('click', openTradesKlineModal);
    const btnArchiveDetailKline = document.getElementById('btnArchiveDetailKline');
    if (btnArchiveDetailKline) btnArchiveDetailKline.addEventListener('click', openArchiveKlineModal);
    _bindArchiveDetailStrategyBtns();
  }

  function _bindStrategyToggleGroup(containerId, getSelected, onUpdate) {
    const wrap = document.getElementById(containerId);
    if (!wrap) return;
    wrap.querySelectorAll('button[data-strategy]').forEach(btn => {
      btn.addEventListener('click', () => {
        const key = btn.getAttribute('data-strategy');
        const cur = new Set(getSelected() || []);
        if (cur.has(key)) {
          cur.delete(key);
        } else {
          cur.add(key);
        }
        const next = ['balanced', 'breakout', 'ribbon', 'classic'].filter(k => cur.has(k));
        wrap.querySelectorAll('button[data-strategy]').forEach(b => {
          const bKey = b.getAttribute('data-strategy');
          const active = cur.has(bKey);
          b.className = active ? 'btn btn-sm btn-primary active' : 'btn btn-sm btn-outline-secondary';
          const icon = b.querySelector('.strat-check-icon');
          if (icon) icon.style.display = active ? 'inline-block' : 'none';
        });
        onUpdate(next);
      });
    });
  }

  function applyEnvironmentLayout() {
    document.title = IS_DEMO ? 'MA Trader — 模拟盘 (/demo)' : 'MA Trader — 实盘交易';

    const envBadge = document.getElementById('envBadge');
    if (envBadge) {
      envBadge.textContent = IS_DEMO ? '模拟盘' : '实盘';
      envBadge.className = IS_DEMO ? 'badge bg-primary' : 'badge bg-danger';
    }

    const switchBtn = document.getElementById('btnSwitchEnv');
    if (switchBtn) {
      if (IS_DEMO) {
        switchBtn.href = '/';
        switchBtn.className = 'btn btn-sm btn-outline-danger d-inline-flex align-items-center';
        switchBtn.title = '切换到实盘交易页面';
        switchBtn.innerHTML = '<i class="fa-solid fa-bolt me-1"></i><span class="d-none d-md-inline">前往实盘</span>';
      } else {
        switchBtn.href = '/demo';
        switchBtn.className = 'btn btn-sm btn-outline-primary d-inline-flex align-items-center';
        switchBtn.title = '切换到模拟盘演练页面';
        switchBtn.innerHTML = '<i class="fa-solid fa-flask me-1"></i><span class="d-none d-md-inline">前往模拟盘</span>';
      }
    }

    const paperToggle = document.getElementById('btnPaperToggle');
    const liveToggle  = document.getElementById('btnLiveToggle');
    if (paperToggle) {
      paperToggle.classList.toggle('d-none', !IS_DEMO);
      paperToggle.classList.toggle('d-inline-flex', IS_DEMO);
      paperToggle.hidden = !IS_DEMO;
    }
    if (liveToggle) {
      liveToggle.classList.toggle('d-none', IS_DEMO);
      liveToggle.classList.toggle('d-inline-flex', !IS_DEMO);
      liveToggle.hidden = IS_DEMO;
    }

    // Backtest Tab is only shown in /demo
    const navBt = document.getElementById('navBacktestItem');
    const tabBt = document.getElementById('tabBacktest');
    if (navBt) navBt.style.display = IS_DEMO ? '' : 'none';
    if (tabBt && !IS_DEMO) tabBt.classList.remove('active', 'show');

    // Strategy 1 (Short Squeeze) is Paper-only; Strategy 2 (Blow-Off Short) is available in BOTH Paper & Live
    ['navShortSqueezeItem', 'squeezePaperSettingsGroup'].forEach(id => {
      const el = document.getElementById(id);
      if (el) el.style.display = IS_DEMO ? '' : 'none';
    });
    if (!IS_DEMO) {
      const sqPane = document.getElementById('tabShortSqueeze');
      if (sqPane) sqPane.classList.remove('active', 'show');
    }
    const boEnvBadge = document.getElementById('boEnvBadge');
    if (boEnvBadge) {
      boEnvBadge.textContent = IS_DEMO ? '模拟盘 · 做空' : '子账户实盘 · 做空';
      boEnvBadge.className = IS_DEMO
        ? 'badge bg-info-subtle text-info border border-info-subtle ms-1'
        : 'badge bg-danger-subtle text-danger border border-danger-subtle ms-1';
    }
    const boToggleWrap = document.getElementById('boQuickToggleWrap');
    if (boToggleWrap) {
      boToggleWrap.title = IS_DEMO ? '开启/关闭妖币衰竭做空模拟自动开仓' : '开启/关闭妖币衰竭做空子账户实盘自动开仓';
    }

    // Sim order panel on homepage sidebar is only shown in /demo
    const simPanel = document.getElementById('simOrderPanel');
    if (simPanel) simPanel.style.display = IS_DEMO ? '' : 'none';

    // Trades mode tabs & Stats mode selector are locked to current environment
    const tradesModeTabs = document.getElementById('tradesModeTabs');
    if (tradesModeTabs) tradesModeTabs.style.display = 'none';
    const statsModeSel = document.getElementById('statsMode');
    if (statsModeSel) {
      statsModeSel.value = APP_ENV;
      statsModeSel.style.display = 'none';
    }

    // Settings visibility: hide live-only blocks & credentials on /demo
    const binanceBlk = document.getElementById('binanceSettingsBlock');
    const bkGrp = document.getElementById('binanceKeyGroup');
    const bsGrp = document.getElementById('binanceSecretGroup');
    const smGrp = document.getElementById('strategyModeGroup');
    const anomGrp = document.getElementById('anomalySettingsGroup');
    const ppGrp = document.getElementById('pushplusSettingsGroup');
    const aiGrp = document.getElementById('aiSettingsGroup');
    const subKeyGrp = document.getElementById('anomalySubKeyGroup');
    const subSecGrp = document.getElementById('anomalySubSecretGroup');
    const subHedgeGrp = document.getElementById('anomalySubHedgeGroup');
    const notifyTitle = document.getElementById('notifySettingsTitle');
    const btnClearAnomLogs = document.getElementById('btnClearAnomalyLogs');
    if (binanceBlk) binanceBlk.style.display = IS_DEMO ? 'none' : '';
    if (bkGrp) bkGrp.style.display = IS_DEMO ? 'none' : '';
    if (bsGrp) bsGrp.style.display = IS_DEMO ? 'none' : '';
    if (smGrp) smGrp.style.display = IS_DEMO ? 'none' : '';
    if (anomGrp) anomGrp.style.display = IS_DEMO ? 'none' : '';
    if (ppGrp) ppGrp.style.display = IS_DEMO ? 'none' : '';
    if (aiGrp) aiGrp.style.display = IS_DEMO ? 'none' : '';
    if (subKeyGrp) subKeyGrp.style.display = IS_DEMO ? 'none' : '';
    if (subSecGrp) subSecGrp.style.display = IS_DEMO ? 'none' : '';
    if (subHedgeGrp) {
      subHedgeGrp.classList.toggle('d-none', IS_DEMO);
      subHedgeGrp.classList.toggle('d-flex', !IS_DEMO);
    }
    if (btnClearAnomLogs) btnClearAnomLogs.style.display = IS_DEMO ? 'none' : '';
    if (notifyTitle && IS_DEMO) notifyTitle.textContent = '消息通知（TG）';
  }

  // ─── Sidebar Collapse / Expand ─────────────────────────────────────
  function setupSidebar() {
    const sidebar = document.getElementById('sidebar');
    if (!sidebar) return;
    const isSmallScreen = window.innerWidth < 1920;
    const saved = localStorage.getItem('ma_sidebar_collapsed');
    const shouldCollapse = isSmallScreen ? true : (saved === '1');
    sidebar.classList.toggle('collapsed', shouldCollapse);
  }

  function toggleSidebar() {
    const sidebar = document.getElementById('sidebar');
    if (!sidebar) return;
    const collapsed = sidebar.classList.toggle('collapsed');
    if (window.innerWidth >= 1920) {
      localStorage.setItem('ma_sidebar_collapsed', collapsed ? '1' : '0');
    }
    setTimeout(() => {
      window.dispatchEvent(new Event('resize'));
      if (typeof ChartManager !== 'undefined' && ChartManager.resize) ChartManager.resize();
      if (typeof StatsCharts !== 'undefined' && StatsCharts.resize) StatsCharts.resize();
      if (typeof TradesEquityChart !== 'undefined' && TradesEquityChart.resize) TradesEquityChart.resize();
    }, 220);
  }

  // ─── Theme Management (Day / Night Mode) ────────────────────────────
  function setupTheme() {
    const savedTheme = localStorage.getItem('ma_trader_theme') || 'dark';
    applyTheme(savedTheme, false);
  }

  function toggleTheme() {
    const active = document.documentElement.getAttribute('data-bs-theme') || 'dark';
    const next = active === 'dark' ? 'light' : 'dark';
    localStorage.setItem('ma_trader_theme', next);
    applyTheme(next, true);
  }

  function applyTheme(theme, notifyCharts = true) {
    document.documentElement.setAttribute('data-bs-theme', theme);
    document.documentElement.classList.toggle('dark', theme === 'dark');
    const icon = document.getElementById('themeIcon');
    const label = document.getElementById('themeLabel');
    if (theme === 'light') {
      if (icon) icon.className = 'fa-solid fa-moon';
      if (label) label.textContent = '夜间模式';
    } else {
      if (icon) icon.className = 'fa-solid fa-sun';
      if (label) label.textContent = '日间模式';
    }

    if (notifyCharts) {
      if (typeof ChartManager !== 'undefined' && ChartManager.updateTheme) {
        ChartManager.updateTheme();
      }
      if (typeof StatsCharts !== 'undefined' && StatsCharts.updateTheme) {
        StatsCharts.updateTheme();
      }
      if (typeof BacktestChart !== 'undefined' && BacktestChart.updateTheme) {
        BacktestChart.updateTheme();
      }
      if (typeof TradesEquityChart !== 'undefined' && TradesEquityChart.updateTheme) {
        TradesEquityChart.updateTheme();
      }
      if (typeof TradeKlineModal !== 'undefined' && TradeKlineModal.updateTheme) {
        TradeKlineModal.updateTheme();
      }
    }
  }

  // ─── Clock ─────────────────────────────────────────────────────────
  function updateClock() {
    const el = document.getElementById('clockDisplay');
    if (!el) return;
    const now = new Date();
    el.textContent = now.toTimeString().split(' ')[0] + ' UTC';
  }

  // ─── Navigation & Switching ────────────────────────────────────────
  function switchSymbol(symbol) {
    if (!symbol) return;
    symbol = symbol.toUpperCase();
    state.currentSymbol = symbol;
    state.hasMoreHistory = true;
    state.isLoadingHistory = false;

    const label = document.getElementById('chartSymbolLabel');
    if (label) label.textContent = symbol;

    // Update active class in sidebar
    document.querySelectorAll('#symbolList .symbol-item').forEach(item => {
      if (item.dataset.symbol === symbol) {
        item.classList.add('active');
      } else {
        item.classList.remove('active');
      }
    });

    // Update simulation price placeholder
    const simInput = document.getElementById('simEntryPrice');
    if (simInput && state.currentPrice) {
      simInput.placeholder = _fmtPx(state.currentPrice);
    }

    // Re-render or reset indicator displays for selected symbol
    _renderActiveSignalForCurrentSymbol();

    // Reload Klines base chart (one-off initial load)
    const p = loadKlines();

    // Switch Binance real-time WebSocket stream
    connectBinanceStream(symbol, state.currentTimeframe);
    return p;
  }

  function switchTimeframe(tf) {
    if (!tf) return;
    state.currentTimeframe = tf;
    state.hasMoreHistory = true;
    state.isLoadingHistory = false;

    document.querySelectorAll('#tfBtns .tf-btn').forEach(btn => {
      if (btn.dataset.tf === tf) {
        btn.classList.add('active');
      } else {
        btn.classList.remove('active');
      }
    });

    loadKlines();

    // Switch Binance real-time WebSocket stream
    connectBinanceStream(state.currentSymbol, tf);
  }

  // ─── HTTP API Calls ────────────────────────────────────────────────
  async function loadSettings() {
    try {
      const res = await fetch(`/api/settings?env=${APP_ENV}`);
      if (res.ok) {
        const data = await res.json();
        state.tradingMode = APP_ENV;
        if (typeof SettingsManager !== 'undefined') {
          SettingsManager.loadGlobalSettings(data);
        }
      }
    } catch (err) {
      console.warn('[App] Load settings error:', err);
    }
  }

  async function loadSymbols() {
    try {
      const res = await fetch(`/api/symbols?is_paper=${IS_DEMO}`);
      if (!res.ok) return;
      const symbols = await res.json();
      state.symbols = symbols;

      if (typeof SettingsManager !== 'undefined') {
        SettingsManager.loadSymbols(symbols);
      }

      // If active symbol not in list or default, select first
      if (symbols.length > 0) {
        const found = symbols.find(s => s.symbol === state.currentSymbol);
        if (!found) {
          await switchSymbol(symbols[0].symbol);
        } else {
          await switchSymbol(state.currentSymbol);
        }
      } else {
        await switchSymbol(state.currentSymbol || 'BTCUSDT');
      }
    } catch (err) {
      console.warn('[App] Load symbols error:', err);
    }
  }

  let _klinesInFlight = null;

  async function loadKlines(retryCount = 0) {
    if (!state.currentSymbol) return;
    const reqKey = `${state.currentSymbol}:${state.currentTimeframe}`;
    if (_klinesInFlight && _klinesInFlight.key === reqKey && retryCount === 0) {
      return _klinesInFlight.promise;
    }

    const runner = (async () => {
      try {
        const url = `/api/klines/${state.currentSymbol}?timeframe=${state.currentTimeframe}&limit=200`;
        const res = await fetch(url);
        if (!res.ok) {
          if (retryCount < 1) {
            await new Promise(r => setTimeout(r, 1200));
            return loadKlines(retryCount + 1);
          }
          return;
        }
        const body = await res.json();
        state.klinesData = body.data || [];

        // Pass matching trades to chart
        const symbolTrades = state.trades.filter(t => t.symbol === state.currentSymbol);
        if (typeof ChartManager !== 'undefined') {
          ChartManager.render(state.klinesData, symbolTrades);
        }

        // Update current price & indicators from latest candle if available
        if (state.klinesData.length > 0) {
          const lastCandle = state.klinesData[state.klinesData.length - 1];
          const lastClose = Array.isArray(lastCandle) ? lastCandle[4] : (lastCandle.close ?? lastCandle.c);
          if (lastClose) {
            updateCurrentPrice(Number(lastClose));
          }

          // Also update initial MA readings from candle
          if (lastCandle && !Array.isArray(lastCandle)) {
            const m7  = lastCandle.ma7;
            const m25 = lastCandle.ma25;
            const m60 = lastCandle.ma60;
            if (m7 != null)  document.getElementById('ma7Val').textContent  = _fmtPx(m7);
            if (m25 != null) document.getElementById('ma25Val').textContent = _fmtPx(m25);
            if (m60 != null) document.getElementById('ma60Val').textContent = _fmtPx(m60);

            const dir = document.getElementById('maDirection');
            if (dir && m7 != null && m25 != null && m60 != null) {
              if (m7 > m25 && m25 > m60) {
                dir.textContent = '▲ 多头排列';
                dir.className = 'direction-badge long';
              } else if (m7 < m25 && m25 < m60) {
                dir.textContent = '▼ 空头排列';
                dir.className = 'direction-badge short';
              } else {
                dir.textContent = '— 震荡/整理';
                dir.className = 'direction-badge flat';
              }
            }
          }
        }
      } catch (err) {
        console.warn('[App] Load klines error:', err);
        if (retryCount < 1) {
          await new Promise(r => setTimeout(r, 1200));
          return loadKlines(retryCount + 1);
        }
      } finally {
        if (_klinesInFlight && _klinesInFlight.key === reqKey) {
          _klinesInFlight = null;
        }
      }
    })();

    if (retryCount === 0) {
      _klinesInFlight = { key: reqKey, promise: runner };
    }
    return runner;
  }

  // ─── Lazy-load earlier history candles when user scrolls to leftmost edge ────
  async function loadMoreHistoryKlines() {
    if (state.isLoadingHistory || !state.hasMoreHistory) return;
    if (!state.klinesData || state.klinesData.length === 0) return;

    state.isLoadingHistory = true;
    try {
      const firstCandle = state.klinesData[0];
      const rawTime = Array.isArray(firstCandle) ? firstCandle[0] : (firstCandle.time ?? firstCandle.t);
      const oldestTs = typeof rawTime === 'string' ? new Date(rawTime).getTime() : Number(rawTime);
      if (!oldestTs || isNaN(oldestTs)) {
        state.isLoadingHistory = false;
        return;
      }

      const url = `/api/klines/${state.currentSymbol}?timeframe=${state.currentTimeframe}&limit=100&endTime=${oldestTs - 1}`;
      console.log(`[App] Requesting earlier history klines: endTime=${oldestTs - 1}`);

      const res = await fetch(url);
      if (!res.ok) {
        console.warn('[App] Load more history HTTP error:', res.status);
        state.isLoadingHistory = false;
        return;
      }

      const body = await res.json();
      const olderData = body.data || [];
      if (!olderData.length) {
        console.log('[App] No more history klines returned from exchange.');
        state.hasMoreHistory = false;
      } else {
        const added = ChartManager.prependHistory(olderData);
        if (added) {
          state.klinesData = [...olderData, ...state.klinesData];
          console.log(`[App] Loaded ${olderData.length} earlier candles. Total: ${state.klinesData.length}`);
        } else {
          state.hasMoreHistory = false;
        }
      }
    } catch (err) {
      console.warn('[App] Load more history exception:', err);
    } finally {
      // Small cooldown to prevent scroll bouncing
      setTimeout(() => {
        state.isLoadingHistory = false;
      }, 400);
    }
  }

  async function loadTrades() {
    try {
      const res = await fetch(`/api/trades?is_paper=${IS_DEMO}&limit=500`);
      if (!res.ok) return;
      const trades = await res.json();
      state.trades = trades;

      renderTradesView();

      // Update chart markers if on chart tab
      if (typeof ChartManager !== 'undefined' && state.klinesData.length > 0) {
        const symbolTrades = trades.filter(t => t.symbol === state.currentSymbol);
        ChartManager.render(state.klinesData, symbolTrades);
      }
    } catch (err) {
      console.warn('[App] Load trades error:', err);
    }
  }

  async function loadStats() {
    try {
      const sym = document.getElementById('statsSymbol')?.value || '';
      const days = document.getElementById('statsDays')?.value || '30';
      const selectedStrats = state.statsStrategies || [];

      let url = `/api/stats?days=${days}&is_paper=${IS_DEMO}`;
      if (sym) url += `&symbol=${encodeURIComponent(sym)}`;
      if (selectedStrats.length === 0) {
        url += '&strategy_modes=none';
      } else {
        if (selectedStrats.length < 4) {
          url += `&strategy_modes=${encodeURIComponent(selectedStrats.join(','))}`;
        }
        if (IS_DEMO) {
          url += `&initial_equity=${selectedStrats.length * 10000}`;
        }
      }

      const res = await fetch(url);
      if (!res.ok) return;
      const stats = await res.json();

      // Update Stat Cards
      const totalEl = document.getElementById('statTotal');
      const wrEl    = document.getElementById('statWinrate');
      const pnlEl   = document.getElementById('statPnl');
      const pfEl    = document.getElementById('statPF');

      if (totalEl) totalEl.textContent = stats.total_trades ?? 0;
      if (wrEl)    wrEl.textContent = `${(stats.win_rate ?? 0).toFixed(1)}%`;
      if (pnlEl) {
        const pnl = stats.total_pnl ?? 0;
        const sign = pnl >= 0 ? '+' : '';
        pnlEl.textContent = `${sign}$${pnl.toFixed(2)}`;
        pnlEl.className = 'stat-value ' + (pnl >= 0 ? 'text-success' : 'text-danger');
      }
      if (pfEl) {
        const pf = stats.profit_factor;
        pfEl.textContent = (pf === null || pf === undefined) ? '—' : pf.toFixed(2);
      }

      // Render Charts
      if (typeof StatsCharts !== 'undefined') {
        const daily = stats.daily_pnl || [];
        const dates = daily.map(d => d.date);
        const pnls  = daily.map(d => d.pnl);
        StatsCharts.renderDaily(dates, pnls);

        const bySym = stats.by_symbol || {};
        const symNames = Object.keys(bySym);
        const symPnls  = symNames.map(k => bySym[k].pnl);
        StatsCharts.renderSymbol(symNames, symPnls);
      }
    } catch (err) {
      console.warn('[App] Load stats error:', err);
    }
  }

  async function checkBotStatus() {
    try {
      const res = await fetch(`/api/trading/status?is_paper=${IS_DEMO}`);
      if (res.ok) {
        const status = await res.json();
        if (status.mode) {
          state.tradingMode = status.mode;
        }
        updateBotUI(status);
      }
    } catch (err) {
      console.warn('[App] Check bot status error:', err);
    }
  }

  // ─── Bot Start / Stop Toggle & Multi-Paper Control Modal ────────────
  let botConfirmModalInstance = null;

  const PAPER_STRATEGY_META = [
    { key: 'balanced', short: '方案A', name: '方案 A：高胜率均衡', desc: '双周期三线+极速单边+阶梯锁盈 · 独立$10,000模拟账户' },
    { key: 'breakout', short: '方案B', name: '方案 B：单边爆发',   desc: '大周期强发散+极速突破+阶梯锁盈 · 独立$10,000模拟账户' },
    { key: 'ribbon',   short: '方案C', name: '方案 C：双均线贴线', desc: '1m连续贴MA7单边+未破MA25+交叉离场 · 独立$10,000模拟账户' },
    { key: 'classic',  short: '经典',  name: '经典多均线',         desc: '三线排列+自定义触发R追踪 · 独立$10,000模拟账户' },
  ];

  function _strategyShortLabel(mode) {
    const m = String(mode || 'balanced').toLowerCase();
    if (m === 'breakout') return '方案B';
    if (m === 'ribbon') return '方案C';
    if (m === 'classic') return '经典';
    return '方案A';
  }

  function _renderPaperModalContent() {
    const titleEl = document.getElementById('botModalTitle');
    const bodyEl  = document.getElementById('botModalBody');
    const footerEl = document.getElementById('botModalFooter');
    if (!titleEl || !bodyEl || !footerEl) return;

    const pm = state.paperModes || { balanced: false, breakout: false, classic: false, ribbon: false };
    const totalSlots = PAPER_STRATEGY_META.length;
    const runningCount = PAPER_STRATEGY_META.filter(item => Boolean(pm[item.key])).length;

    titleEl.innerHTML = `<i class="fa-solid fa-flask text-primary"></i><span>模拟盘独立启停控制 (${runningCount}/${totalSlots} 运行中)</span>`;

    const rowsHtml = PAPER_STRATEGY_META.map(item => {
      const running = Boolean(pm[item.key]);
      const statusBadge = running
        ? '<span class="badge bg-success-subtle text-success border border-success-subtle">运行中</span>'
        : '<span class="badge bg-secondary-subtle text-secondary border border-secondary-subtle">已停止</span>';
      const btnCls = running ? 'btn-outline-danger' : 'btn-success';
      const btnIcon = running ? 'fa-stop' : 'fa-play';
      const btnText = running ? '停止' : '启动';
      return `
        <div class="d-flex align-items-center justify-content-between gap-2 p-2 rounded border border-secondary-subtle mb-2">
          <div class="me-2">
            <div class="d-flex align-items-center gap-2">
              <span class="fw-semibold small">${item.name}</span>
              ${statusBadge}
            </div>
            <div class="text-secondary" style="font-size:11px;margin-top:2px;">${item.desc}</div>
          </div>
          <button type="button" class="btn btn-sm ${btnCls} flex-shrink-0" data-paper-action="${running ? 'stop' : 'start'}" data-strategy-mode="${item.key}">
            <i class="fa-solid ${btnIcon} me-1"></i>${btnText}
          </button>
        </div>
      `;
    }).join('');

    bodyEl.innerHTML = `
      <div class="small text-secondary mb-2">
        四个模拟盘共享同一套实时行情与 K 线缓存（零重复内存与请求开销），各自独立持仓、独立风控与独立 $10,000 权益核算。
      </div>
      ${rowsHtml}
    `;

    bodyEl.querySelectorAll('button[data-paper-action]').forEach(btn => {
      btn.addEventListener('click', async () => {
        const act = btn.getAttribute('data-paper-action');
        const sm = btn.getAttribute('data-strategy-mode');
        btn.disabled = true;
        if (act === 'stop') {
          await stopBot('paper', sm);
        } else {
          await startBot('paper', sm);
        }
        _renderPaperModalContent();
      });
    });

    footerEl.innerHTML = `
      <div class="d-flex w-100 justify-content-between align-items-center gap-2">
        <div class="d-flex gap-2">
          <button type="button" class="btn btn-outline-success btn-sm" id="btnStartAllPaper" ${runningCount === totalSlots ? 'disabled' : ''}>
            <i class="fa-solid fa-play me-1"></i>全部启动
          </button>
          <button type="button" class="btn btn-outline-danger btn-sm" id="btnStopAllPaper" ${runningCount === 0 ? 'disabled' : ''}>
            <i class="fa-solid fa-stop me-1"></i>全部停止
          </button>
        </div>
        <button type="button" class="btn btn-secondary btn-sm" data-bs-dismiss="modal">关闭</button>
      </div>
    `;

    const btnStartAll = document.getElementById('btnStartAllPaper');
    const btnStopAll  = document.getElementById('btnStopAllPaper');
    if (btnStartAll) {
      btnStartAll.addEventListener('click', async () => {
        btnStartAll.disabled = true;
        await startBot('paper', 'all');
        _renderPaperModalContent();
      });
    }
    if (btnStopAll) {
      btnStopAll.addEventListener('click', async () => {
        btnStopAll.disabled = true;
        await stopBot('paper', 'all');
        _renderPaperModalContent();
      });
    }
  }

  async function handleBotToggleClick(mode = 'paper') {
    const modalEl = document.getElementById('botConfirmModal');
    if (!modalEl || typeof bootstrap === 'undefined') return;

    if (!botConfirmModalInstance) {
      botConfirmModalInstance = new bootstrap.Modal(modalEl);
      modalEl.addEventListener('hidden.bs.modal', () => {
        state.paperModalOpen = false;
      });
    }

    if (mode !== 'live') {
      state.paperModalOpen = true;
      _renderPaperModalContent();
      botConfirmModalInstance.show();
      return;
    }

    state.paperModalOpen = false;
    const titleEl  = document.getElementById('botModalTitle');
    const bodyEl   = document.getElementById('botModalBody');
    const footerEl = document.getElementById('botModalFooter');
    if (!titleEl || !bodyEl || !footerEl) return;

    footerEl.innerHTML = `
      <button type="button" class="btn btn-secondary btn-sm" data-bs-dismiss="modal">取消</button>
      <button type="button" class="btn btn-danger btn-sm" id="btnConfirmBotAction"></button>
    `;
    const newBtnAction = document.getElementById('btnConfirmBotAction');
    const isRunning = state.liveRunning;

    if (isRunning) {
      titleEl.innerHTML = '<i class="fa-solid fa-stop text-danger"></i><span>停止实盘自动交易监控</span>';
      bodyEl.innerHTML = `
        <div class="text-center my-2">
          <span class="badge bg-danger fs-6 px-3 py-1 mb-2">实盘运行中</span>
          <div class="text-secondary small mt-1">
            停止后系统将立即暂停<b>实盘</b>后台监控与自动开仓（不影响模拟盘），当前未平仓订单将保持现有止损保护状态。
          </div>
        </div>
        <div class="alert alert-warning py-2 px-3 small mb-0 mt-3 d-flex align-items-center">
          <i class="fa-solid fa-triangle-exclamation text-warning me-2 fs-5"></i>
          <div>确定要停止实盘自动交易吗？</div>
        </div>
      `;
      newBtnAction.innerHTML = '<i class="fa-solid fa-stop me-1"></i>确认停止实盘';
      newBtnAction.onclick = async () => {
        botConfirmModalInstance.hide();
        await stopBot('live');
      };
    } else {
      titleEl.innerHTML = '<i class="fa-solid fa-triangle-exclamation text-danger"></i><span>启动自动交易（实盘）</span>';
      bodyEl.innerHTML = `
        <div class="text-center my-2">
          <span class="badge bg-danger fs-6 px-3 py-1 mb-2">⚠️ 实盘模式 (LIVE)</span>
          <div class="text-secondary small mt-2">
            开启后<b>实盘机器人</b>将按照全局设置的策略信号通过 Binance API <b>使用真实资金下单交易</b>（可与各模拟盘同时运行，共享行情流）。
          </div>
        </div>
        <div class="alert alert-danger py-2 px-3 small mb-0 mt-3 d-flex align-items-center">
          <i class="fa-solid fa-circle-exclamation text-danger me-2 fs-5"></i>
          <div class="fw-bold">请确认已评估市场风险，确定启动实盘？</div>
        </div>
      `;
      newBtnAction.innerHTML = '<i class="fa-solid fa-play me-1"></i>确认启动实盘';
      newBtnAction.onclick = async () => {
        botConfirmModalInstance.hide();
        await startBot('live');
      };
    }

    botConfirmModalInstance.show();
  }

  async function startBot(mode = 'paper', strategyMode = '') {
    const label = mode === 'live'
      ? '实盘'
      : (strategyMode === 'all' ? '全部模拟盘' : `模拟(${_strategyShortLabel(strategyMode || 'balanced')})`);
    let url = `/api/trading/start?mode=${encodeURIComponent(mode)}`;
    if (mode === 'paper' && strategyMode) {
      url += `&strategy_mode=${encodeURIComponent(strategyMode)}`;
    }
    try {
      const res = await fetch(url, { method: 'POST' });
      if (res.ok) {
        await checkBotStatus();
        appendLog(`${label}交易监控已启动`, 'info');
      } else {
        const err = await res.json().catch(() => ({}));
        alert(`启动${label}失败: ` + (err.detail || '未知错误'));
      }
    } catch (err) {
      console.error(`启动${label}交易失败`, err);
    }
  }

  async function stopBot(mode = 'paper', strategyMode = '') {
    const label = mode === 'live'
      ? '实盘'
      : (strategyMode && strategyMode !== 'all' ? `模拟(${_strategyShortLabel(strategyMode)})` : '全部模拟盘');
    let url = `/api/trading/stop?mode=${encodeURIComponent(mode)}`;
    if (mode === 'paper' && strategyMode) {
      url += `&strategy_mode=${encodeURIComponent(strategyMode)}`;
    }
    try {
      const res = await fetch(url, { method: 'POST' });
      if (res.ok) {
        const data = await res.json().catch(() => ({}));
        await checkBotStatus();
        appendLog(`${label}交易监控已停止`, 'warning');
        if (data && data.warning) {
          appendLog(`⚠️ ${data.warning}`, 'warning');
          alert(`⚠️ ${data.warning}`);
        }
      } else {
        const err = await res.json().catch(() => ({}));
        alert(`停止${label}失败: ` + (err.detail || '未知错误'));
      }
    } catch (err) {
      console.error(`停止${label}交易失败`, err);
    }
  }

  async function simulateTrade(direction) {
    const priceInput = document.getElementById('simEntryPrice');
    let entryPrice = priceInput ? parseFloat(priceInput.value) : NaN;
    if (isNaN(entryPrice) || entryPrice <= 0) {
      entryPrice = state.currentPrice;
    }

    if (!entryPrice || entryPrice <= 0) {
      alert('请等待当前价格加载，或手动输入入场价格！');
      return;
    }

    const simModeEl = document.getElementById('simStrategyMode');
    const simMode = simModeEl ? simModeEl.value : 'balanced';

    const payload = {
      symbol: state.currentSymbol,
      direction: direction,
      entry_price: entryPrice,
      strategy_mode: simMode
    };

    try {
      const res = await fetch('/api/simulate', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });

      if (res.ok) {
        const trade = await res.json();
        appendLog(`[模拟开仓] ${direction.toUpperCase()} ${state.currentSymbol} 价格: ${entryPrice}`, 'success');
        await loadTrades();
      } else {
        const err = await res.json();
        alert('模拟开仓失败: ' + (err.detail || '未知错误'));
      }
    } catch (err) {
      console.error('模拟开仓请求失败', err);
    }
  }

  async function closeTrade(tradeId) {
    const trade = (state.trades || []).find(t => t.id === tradeId);
    const modeTip = trade && !trade.is_paper
      ? `确定要市价平仓这笔【实盘】订单 (ID: ${tradeId} / ${trade.symbol}) 吗？将立即向交易所下单平仓！`
      : `确定要平仓该笔交易 (ID: ${tradeId}) 吗？`;
    if (!confirm(modeTip)) return;
    try {
      // Delegate price resolution to backend so live & paper always use authoritative Futures price
      const res = await fetch(`/api/trades/${tradeId}/close`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({}),
      });
      if (res.ok) {
        appendLog(`[手动平仓] 订单 #${tradeId} 平仓成功`, 'info');
        await loadTrades();
        await loadStats();
      } else {
        const err = await res.json().catch(() => ({}));
        alert('平仓失败: ' + (err.detail || `HTTP ${res.status}`));
      }
    } catch (err) {
      console.error('平仓失败', err);
      alert('平仓请求失败: ' + err.message);
    }
  }

  async function deleteTrade(tradeId, status) {
    const tip = status === 'open'
      ? `订单 #${tradeId} 仍在持仓中，删除将同步移除监控状态，确定删除吗？`
      : `确定要删除交易记录 #${tradeId} 吗？`;
    if (!confirm(tip)) return;
    try {
      const res = await fetch(`/api/trades/${tradeId}/delete`, { method: 'POST' });
      if (res.ok) {
        appendLog(`[记录管理] 已删除交易记录 #${tradeId}`, 'info');
        await loadTrades();
        await loadStats();
      } else {
        const err = await res.json().catch(() => ({}));
        alert('删除失败: ' + (err.detail || res.statusText));
      }
    } catch (err) {
      alert('删除请求失败: ' + err.message);
    }
  }

  let archiveConfirmModalInstance = null;
  let archivesModalInstance = null;

  async function loadArchivesList() {
    try {
      const res = await fetch(`/api/trades/archives?is_paper=${IS_DEMO}`);
      if (!res.ok) return [];
      const list = await res.json();
      state.archives = Array.isArray(list) ? list : [];
      const badge = document.getElementById('archiveCountBadge');
      if (badge) badge.textContent = state.archives.length;
      return state.archives;
    } catch (err) {
      console.warn('[App] Load archives error:', err);
      return [];
    }
  }

  function openArchiveConfirmModal() {
    const allTrades = state.trades || [];
    const openLive = allTrades.filter(t => !t.is_paper && t.status === 'open');
    if (openLive.length > 0) {
      alert(`当前仍有 ${openLive.length} 笔持仓中的【实盘】订单，请先平仓后再执行存档！`);
      return;
    }
    if (allTrades.length === 0) {
      alert('当前暂无可存档的交易记录。');
      return;
    }

    const paperCnt = allTrades.filter(t => Boolean(t.is_paper)).length;
    const liveCnt = allTrades.length - paperCnt;
    const openPaperCnt = allTrades.filter(t => Boolean(t.is_paper) && t.status === 'open').length;
    const closedPnl = allTrades
      .filter(t => t.status === 'closed')
      .reduce((acc, t) => acc + Number(t.pnl || 0), 0);
    const pnlSign = closedPnl >= 0 ? '+' : '';
    const pnlCls = closedPnl >= 0 ? 'text-success' : 'text-danger';

    const summaryEl = document.getElementById('archiveConfirmSummary');
    if (summaryEl) {
      const openTip = openPaperCnt > 0
        ? `<div class="mt-2 text-warning"><i class="fa-solid fa-triangle-exclamation me-1"></i>当前包含 <b>${openPaperCnt}</b> 笔持仓中的模拟单，确认存档时将自动按实时市价结算并一并归档。</div>`
        : '';
      summaryEl.innerHTML = `
        <div class="p-2 rounded border border-secondary-subtle bg-body-tertiary">
          <div>即将归档交易记录：<b>${allTrades.length}</b> 笔（模拟 <b>${paperCnt}</b> 笔 / 实盘 <b>${liveCnt}</b> 笔）</div>
          <div class="mt-1">已平仓累计净盈亏：<span class="${pnlCls} fw-bold">${pnlSign}$${closedPnl.toFixed(2)}</span></div>
          ${openTip}
        </div>
      `;
    }

    const titleInput = document.getElementById('archiveTitleInput');
    if (titleInput) titleInput.value = '';

    const modalEl = document.getElementById('archiveConfirmModal');
    if (!modalEl || typeof bootstrap === 'undefined') return;
    if (!archiveConfirmModalInstance) {
      archiveConfirmModalInstance = new bootstrap.Modal(modalEl);
    }
    archiveConfirmModalInstance.show();
  }

  async function executeArchiveTrades() {
    const btn = document.getElementById('btnConfirmArchiveAction');
    const titleVal = document.getElementById('archiveTitleInput')?.value?.trim() || null;
    if (btn) btn.disabled = true;
    try {
      const res = await fetch(`/api/trades/archive?is_paper=${IS_DEMO}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ title: titleVal })
      });
      if (res.ok) {
        const arc = await res.json();
        if (archiveConfirmModalInstance) archiveConfirmModalInstance.hide();
        appendLog(`[交易存档] 已创建「${arc.title}」（共 ${arc.total_trades} 笔），当前状态已恢复初始值`, 'success');
        state.tradesPage = 1;
        await Promise.all([loadTrades(), loadStats(), loadArchivesList(), checkBotStatus()]);
      } else {
        const err = await res.json().catch(() => ({}));
        alert('存档失败: ' + (err.detail || res.statusText));
      }
    } catch (err) {
      alert('存档请求失败: ' + err.message);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  function _bindArchiveDetailStrategyBtns() {
    const wrap = document.getElementById('archiveDetailStrategyBtns');
    if (!wrap) return;
    wrap.querySelectorAll('button[data-arc-strat]').forEach(btn => {
      btn.addEventListener('click', () => {
        const k = btn.getAttribute('data-arc-strat');
        const cur = new Set(state.archiveDetailStrategies || []);
        if (cur.has(k)) cur.delete(k); else cur.add(k);
        state.archiveDetailStrategies = ['balanced', 'breakout', 'ribbon', 'classic'].filter(x => cur.has(x));
        wrap.querySelectorAll('button[data-arc-strat]').forEach(b => {
          const bk = b.getAttribute('data-arc-strat');
          const active = cur.has(bk);
          b.className = active ? 'btn btn-xs btn-primary active' : 'btn btn-xs btn-outline-secondary';
        });
        renderArchiveDetailPanel();
      });
    });
  }

  async function openArchivesModal() {
    const modalEl = document.getElementById('archivesModal');
    if (!modalEl || typeof bootstrap === 'undefined') return;
    if (!archivesModalInstance) {
      archivesModalInstance = new bootstrap.Modal(modalEl);
    }
    archivesModalInstance.show();
    const list = await loadArchivesList();
    renderArchivesTable(list);
    if (list.length > 0) {
      await viewArchiveDetail(list[0].id);
    } else {
      state.activeArchiveDetail = null;
      const wrap = document.getElementById('archiveDetailWrap');
      if (wrap) wrap.style.display = 'none';
    }
  }

  function renderArchivesTable(list) {
    const tbody = document.getElementById('archivesTableBody');
    const countEl = document.getElementById('archivesListCount');
    if (countEl) countEl.textContent = `共 ${(list || []).length} 个存档`;
    if (!tbody) return;
    if (!list || list.length === 0) {
      tbody.innerHTML = '<tr><td colspan="8" class="text-center text-secondary py-3">暂无存档记录</td></tr>';
      return;
    }
    const activeId = state.activeArchiveDetail?.archive?.id;
    tbody.innerHTML = list.map(a => {
      const idNum = Number(a.id) || 0;
      const pnl = Number(a.total_pnl || 0);
      const pnlSign = pnl >= 0 ? '+' : '';
      const pnlCls = pnl >= 0 ? 'text-success' : 'text-danger';
      const rangeStr = `${_fmtTradeTime(a.start_time)} ~ ${_fmtTradeTime(a.end_time)}`;
      const isSelected = activeId === idNum;
      return `
        <tr class="${isSelected ? 'table-active' : ''}" style="cursor:pointer" onclick="AppController.viewArchiveDetail(${idNum})">
          <td class="text-secondary small">#${idNum}</td>
          <td class="fw-semibold">${_escapeHtml(a.title)}</td>
          <td class="small text-secondary font-monospace">${_fmtLogTime(a.created_at)}</td>
          <td class="small text-secondary">${_escapeHtml(rangeStr)}</td>
          <td>${Number(a.total_trades || 0)} <span class="text-secondary small">(模${Number(a.paper_trades || 0)}/实${Number(a.live_trades || 0)})</span></td>
          <td>${Number(a.win_rate || 0).toFixed(1)}%</td>
          <td class="${pnlCls} fw-bold">${pnlSign}$${pnl.toFixed(2)}</td>
          <td class="text-end pe-3 text-nowrap" onclick="event.stopPropagation()">
            <button class="btn btn-xs btn-outline-primary" onclick="AppController.viewArchiveDetail(${idNum})">查看明细</button>
            <button class="btn btn-xs btn-outline-danger ms-1" onclick="AppController.deleteArchive(${idNum})" title="删除此存档">
              <i class="fa-solid fa-trash-can"></i>
            </button>
          </td>
        </tr>
      `;
    }).join('');
  }

  async function viewArchiveDetail(archiveId) {
    try {
      const res = await fetch(`/api/trades/archives/${archiveId}`);
      if (!res.ok) return;
      const detail = await res.json();
      state.activeArchiveDetail = detail;
      renderArchivesTable(state.archives || []);
      renderArchiveDetailPanel();
    } catch (err) {
      console.warn('[App] Load archive detail error:', err);
    }
  }

  function renderArchiveDetailPanel() {
    const wrap = document.getElementById('archiveDetailWrap');
    const titleEl = document.getElementById('archiveDetailTitle');
    const metaEl = document.getElementById('archiveDetailMeta');
    const tbody = document.getElementById('archiveDetailTradesBody');
    if (!wrap || !tbody) return;

    const detail = state.activeArchiveDetail;
    if (!detail || !detail.archive) {
      wrap.style.display = 'none';
      return;
    }
    wrap.style.display = 'block';
    const arc = detail.archive;
    const selStrats = state.archiveDetailStrategies || [];
    const trades = (detail.trades || []).filter(t => _matchTradeStrategy(t, selStrats));

    const subClosed = trades.filter(t => t.status === 'closed');
    const subWins = subClosed.filter(t => Number(t.pnl || 0) > 0).length;
    const subWr = subClosed.length > 0 ? (subWins / subClosed.length * 100).toFixed(1) : '0.0';
    const subPnl = subClosed.reduce((s, t) => s + Number(t.pnl || 0), 0);
    const subSign = subPnl >= 0 ? '+' : '';
    const subCls = subPnl >= 0 ? 'text-success' : 'text-danger';

    if (titleEl) titleEl.textContent = `#${arc.id} ${arc.title}`;
    if (metaEl) {
      metaEl.innerHTML = `筛选共 <b>${trades.length}</b> 笔 · 胜率 <b>${subWr}%</b> · 净盈亏 <span class="${subCls} fw-bold">${subSign}$${subPnl.toFixed(2)}</span>`;
    }

    if (trades.length === 0) {
      tbody.innerHTML = '<tr><td colspan="11" class="text-center text-secondary py-3">当前策略筛选下暂无归档明细</td></tr>';
      return;
    }

    tbody.innerHTML = trades.map(t => {
      const isLong = (t.direction || '').toLowerCase() === 'long';
      const dirBadge = isLong
        ? '<span class="badge bg-success-subtle text-success border border-success-subtle">多</span>'
        : '<span class="badge bg-danger-subtle text-danger border border-danger-subtle">空</span>';
      const pnlVal = Number(t.pnl || 0);
      const pSign = pnlVal >= 0 ? '+' : '';
      const pCls = pnlVal >= 0 ? 'text-success' : 'text-danger';
      const pctStr = t.pnl_pct != null ? ` (${t.pnl_pct >= 0 ? '+' : ''}${Number(t.pnl_pct).toFixed(2)}%)` : '';
      const stratShort = _strategyShortLabel(t.strategy_mode);
      const typeBadge = t.is_paper
        ? `<span class="badge el-tag-paper">模拟·${stratShort}</span>`
        : `<span class="badge bg-danger-subtle text-danger border border-danger-subtle">实盘·${stratShort}</span>`;
      const reasonBadge = _renderCloseReasonBadge(t.close_reason);
      return `
        <tr>
          <td class="text-secondary small">#${Number(t.id) || 0}</td>
          <td><strong>${_escapeHtml(t.symbol)}</strong></td>
          <td>${dirBadge}</td>
          <td>${t.entry_price != null ? _fmtPx(t.entry_price) : '—'}</td>
          <td>${t.exit_price != null ? _fmtPx(t.exit_price) : '—'}</td>
          <td class="text-secondary small">${t.stop_loss != null ? _fmtPx(t.stop_loss) : '—'}</td>
          <td class="${pCls} fw-bold">${pSign}$${pnlVal.toFixed(2)}${pctStr}</td>
          <td class="small text-secondary">${_fmtTradeTime(t.open_time)}</td>
          <td class="small text-secondary">${_fmtTradeTime(t.close_time)}</td>
          <td>${reasonBadge}</td>
          <td>${typeBadge}</td>
        </tr>
      `;
    }).join('');
  }

  async function deleteArchive(archiveId) {
    if (!confirm(`确定要永久删除存档 #${archiveId} 及其包含的全部归档交易明细吗？此操作不可恢复！`)) return;
    try {
      const res = await fetch(`/api/trades/archives/${archiveId}`, { method: 'DELETE' });
      if (res.ok) {
        const list = await loadArchivesList();
        if (state.activeArchiveDetail?.archive?.id === archiveId) {
          state.activeArchiveDetail = null;
        }
        renderArchivesTable(list);
        if (list.length > 0 && !state.activeArchiveDetail) {
          await viewArchiveDetail(list[0].id);
        } else {
          renderArchiveDetailPanel();
        }
      } else {
        const err = await res.json().catch(() => ({}));
        alert('删除存档失败: ' + (err.detail || res.statusText));
      }
    } catch (err) {
      alert('删除存档请求失败: ' + err.message);
    }
  }

  function openTradesKlineModal() {
    if (typeof TradeKlineModal === 'undefined') return;
    const allTrades = state.trades || [];
    const selectedStrats = state.tradesStrategies || [];
    const modeTrades = allTrades.filter(t =>
      (state.tradesMode === 'live' ? !t.is_paper : Boolean(t.is_paper)) && _matchTradeStrategy(t, selectedStrats)
    );
    const filtered = _filterTradesByOpenTime(modeTrades);
    const eqSym = document.getElementById('tradesEquitySymbol')?.value;
    const prefSym = (eqSym && eqSym !== 'ALL')
      ? eqSym
      : (filtered[0]?.symbol || state.currentSymbol || 'BTCUSDT');
    const symCfg = (state.symbols || []).find(s => s.symbol === prefSym);
    const tf = symCfg?.timeframe || state.currentTimeframe || '1m';
    const modeTitle = state.tradesMode === 'live' ? '实盘交易记录' : '模拟交易记录';
    TradeKlineModal.open({
      title: `${modeTitle} · K线买卖点复盘`,
      symbol: prefSym,
      timeframe: tf,
      trades: filtered,
    });
  }

  function openArchiveKlineModal() {
    if (typeof TradeKlineModal === 'undefined' || !state.activeArchiveDetail?.archive) return;
    const arc = state.activeArchiveDetail.archive;
    const selStrats = state.archiveDetailStrategies || [];
    const trades = (state.activeArchiveDetail.trades || []).filter(t => _matchTradeStrategy(t, selStrats));
    const prefSym = trades[0]?.symbol || state.currentSymbol || 'BTCUSDT';
    const symCfg = (state.symbols || []).find(s => s.symbol === prefSym);
    const tf = trades[0]?.timeframe || symCfg?.timeframe || state.currentTimeframe || '1m';
    TradeKlineModal.open({
      title: `存档 #${arc.id} ${arc.title} · K线买卖点复盘`,
      symbol: prefSym,
      timeframe: tf,
      trades,
    });
  }

  async function clearAllTrades() {
    if (!confirm('确定要清空当前未存档的全部交易记录吗？（已保存的历史存档不受影响）')) return;
    try {
      const res = await fetch(`/api/trades/clear?is_paper=${IS_DEMO}`, { method: 'POST' });
      if (res.ok) {
        appendLog('[记录管理] 已清空全部交易记录', 'info');
        await loadTrades();
        await loadStats();
      } else {
        const err = await res.json().catch(() => ({}));
        alert('清空失败: ' + (err.detail || res.statusText));
      }
    } catch (err) {
      alert('清空请求失败: ' + err.message);
    }
  }

  function highlightTrade(tradeId) {
    if (typeof ChartManager !== 'undefined') {
      ChartManager.highlightTrade(tradeId);
      // Switch to Chart Tab
      const tabLink = document.querySelector('a[href="#tabChart"]');
      if (tabLink) {
        bootstrap.Tab.getOrCreateInstance(tabLink).show();
      }
    }
  }

  // ─── UI Rendering ──────────────────────────────────────────────────
  function updateBotUI(statusOrBool) {
    let paperRunning = state.paperRunning;
    let liveRunning = state.liveRunning;
    const nextPaperModes = { ...(state.paperModes || { balanced: false, breakout: false, classic: false, ribbon: false }) };

    if (typeof statusOrBool === 'object' && statusOrBool !== null) {
      if (statusOrBool.paper_modes && typeof statusOrBool.paper_modes === 'object') {
        ['balanced', 'breakout', 'ribbon', 'classic'].forEach(k => {
          if (k in statusOrBool.paper_modes) nextPaperModes[k] = Boolean(statusOrBool.paper_modes[k]);
        });
        paperRunning = Object.values(nextPaperModes).some(Boolean);
      } else if (statusOrBool.paper_mode) {
        const pmKey = String(statusOrBool.paper_mode).toLowerCase();
        if (pmKey in nextPaperModes) {
          nextPaperModes[pmKey] = Boolean(statusOrBool.paper_mode_running);
        }
        paperRunning = Object.values(nextPaperModes).some(Boolean);
      } else if ('paper_running' in statusOrBool) {
        paperRunning = Boolean(statusOrBool.paper_running);
      }
      if ('live_running' in statusOrBool) liveRunning = Boolean(statusOrBool.live_running);
      if (!('paper_running' in statusOrBool) && !('live_running' in statusOrBool) && !statusOrBool.paper_modes && !statusOrBool.paper_mode) {
        paperRunning = Boolean(statusOrBool.running);
      }
    } else {
      paperRunning = Boolean(statusOrBool);
    }

    state.paperModes = nextPaperModes;
    const activePaperList = PAPER_STRATEGY_META.filter(m => Boolean(nextPaperModes[m.key]));
    const activeCount = activePaperList.length;
    const anyRunning = paperRunning || liveRunning;
    state.paperRunning = paperRunning;
    state.liveRunning = liveRunning;
    state.botRunning = anyRunning;

    const dot   = document.getElementById('statusDot');
    const label = document.getElementById('statusLabel');
    const paperBtn = document.getElementById('btnPaperToggle');
    const liveBtn  = document.getElementById('btnLiveToggle');

    const envRunning = IS_DEMO ? paperRunning : liveRunning;
    if (dot) dot.className = 'status-dot ' + (envRunning ? 'running' : 'stopped');
    if (label) {
      if (IS_DEMO) {
        const paperDesc = activeCount > 0
          ? `模拟(${activePaperList.map(m => m.short).join('/')})`
          : '模拟';
        label.textContent = paperRunning ? `${paperDesc}运行中` : '已停止';
      } else {
        label.textContent = liveRunning ? '实盘运行中' : '已停止';
      }
    }

    if (paperBtn) {
      const displayCls = IS_DEMO ? 'd-inline-flex align-items-center' : 'd-none';
      paperBtn.hidden = !IS_DEMO;
      if (paperRunning) {
        const cntSuffix = activeCount > 0 ? ` ${activeCount}/${PAPER_STRATEGY_META.length}` : '';
        paperBtn.className = `btn btn-sm btn-primary ${displayCls}`;
        paperBtn.innerHTML = `<i class="fa-solid fa-flask me-1"></i>模拟${cntSuffix}`;
        paperBtn.title = '模拟盘运行中，点击管理各策略启停';
      } else {
        paperBtn.className = `btn btn-sm btn-success ${displayCls}`;
        paperBtn.innerHTML = '<i class="fa-solid fa-play me-1"></i>模拟';
        paperBtn.title = '点击管理多策略模拟盘启停';
      }
    }

    if (liveBtn) {
      const displayCls = IS_DEMO ? 'd-none' : 'd-inline-flex align-items-center';
      liveBtn.hidden = IS_DEMO;
      if (liveRunning) {
        liveBtn.className = `btn btn-sm btn-danger ${displayCls}`;
        liveBtn.innerHTML = '<i class="fa-solid fa-stop me-1"></i>实盘';
        liveBtn.title = '实盘运行中，点击停止';
      } else {
        liveBtn.className = `btn btn-sm btn-outline-danger ${displayCls}`;
        liveBtn.innerHTML = '<i class="fa-solid fa-play me-1"></i>实盘';
        liveBtn.title = '点击启动实盘自动交易';
      }
    }

    if (state.paperModalOpen) {
      _renderPaperModalContent();
    }
  }

  function updateCurrentPrice(price) {
    if (!price) return;
    state.currentPrice = price;

    const el = document.getElementById('currentPrice');
    if (el) {
      const abs = Math.abs(price);
      const maxFrac = abs >= 100 ? 2 : (abs >= 1 ? 4 : (abs >= 0.01 ? 5 : 6));
      const minFrac = abs >= 100 ? 2 : 2;
      el.textContent = price.toLocaleString(undefined, { minimumFractionDigits: minFrac, maximumFractionDigits: maxFrac });
    }

    const simInput = document.getElementById('simEntryPrice');
    if (simInput && !simInput.value) {
      simInput.placeholder = _fmtPx(price);
    }
  }

  function resetSignalDisplay() {
    const info = document.getElementById('signalInfo');
    const wrap = document.getElementById('signalProgressWrap');
    const bar  = document.getElementById('signalProgressBar');
    if (info) info.textContent = '无信号';
    if (wrap) wrap.style.setProperty('display', 'none', 'important');
    if (bar)  bar.style.width = '0%';
  }

  function _renderActiveSignalForCurrentSymbol() {
    const sym = state.currentSymbol;
    const entries = Object.values(state.signalsByMode || {}).filter(s => s && s.symbol === sym);
    if (!entries.length) {
      resetSignalDisplay();
      return;
    }
    // Prefer the signal with highest confirmation ratio
    entries.sort((a, b) => ((b.confirm / (b.max_confirm || 1)) - (a.confirm / (a.max_confirm || 1))));
    const top = entries[0];
    const info = document.getElementById('signalInfo');
    const wrap = document.getElementById('signalProgressWrap');
    const bar  = document.getElementById('signalProgressBar');

    const isLong = top.direction === 'long';
    const dirText = isLong ? '多头信号' : '空头信号';
    const maxConf = top.max_confirm || 2;
    const pct = Math.min(100, Math.round((top.confirm / maxConf) * 100));
    const modePrefix = (IS_DEMO && top.strategy_mode) ? `[${_strategyShortLabel(top.strategy_mode)}] ` : '';
    const waitHint = (top.pending && top.confirm >= maxConf && top.pending_reason === 'htf_wait')
      ? ' <small class="text-warning">(待大周期共振)</small>'
      : (top.pending && top.confirm >= maxConf && top.pending_reason)
        ? ' <small class="text-warning">(过滤待命)</small>'
        : '';
    const extraCnt = entries.length > 1 ? ` <small class="text-secondary">(+${entries.length - 1})</small>` : '';

    if (info) {
      info.innerHTML = `${modePrefix}<span class="${isLong ? 'text-success' : 'text-danger'} fw-bold">${dirText}</span> 确认 ${top.confirm}/${maxConf}${waitHint}${extraCnt}`;
    }
    if (wrap) wrap.style.setProperty('display', 'flex', 'important');
    if (bar) {
      bar.style.width = `${pct}%`;
      bar.className = 'progress-bar signal-progress-bar ' + (isLong ? 'bg-success' : 'bg-danger');
    }
  }

  function _parseTradeTimestamp(isoStr) {
    if (!isoStr) return NaN;
    const s = String(isoStr).trim();
    const normalized = (s.includes('Z') || s.includes('+')) ? s : (s.replace(' ', 'T') + 'Z');
    return new Date(normalized).getTime();
  }

  function _getTradesOpenTimeBounds() {
    const preset = state.tradesTimeRange || 'ALL';
    if (preset === 'ALL') return { startMs: null, endMs: null };
    const now = new Date();
    if (preset === 'today') {
      const start = new Date(now.getFullYear(), now.getMonth(), now.getDate(), 0, 0, 0, 0);
      return { startMs: start.getTime(), endMs: null };
    }
    const dayMap = { '3d': 3, '7d': 7, '30d': 30 };
    if (dayMap[preset]) {
      return { startMs: now.getTime() - dayMap[preset] * 86400000, endMs: null };
    }
    if (preset === 'custom') {
      let startMs = null;
      let endMs = null;
      if (state.tradesTimeStart) {
        const ts = new Date(state.tradesTimeStart).getTime();
        if (!isNaN(ts)) startMs = ts;
      }
      if (state.tradesTimeEnd) {
        const te = new Date(state.tradesTimeEnd).getTime();
        if (!isNaN(te)) endMs = te + 59999; // include the selected minute
      }
      return { startMs, endMs };
    }
    return { startMs: null, endMs: null };
  }

  function _filterTradesByOpenTime(trades) {
    const { startMs, endMs } = _getTradesOpenTimeBounds();
    if (startMs === null && endMs === null) return trades || [];
    return (trades || []).filter(t => {
      const ms = _parseTradeTimestamp(t.open_time);
      if (isNaN(ms)) return false;
      if (startMs !== null && ms < startMs) return false;
      if (endMs !== null && ms > endMs) return false;
      return true;
    });
  }

  function _matchTradeStrategy(trade, selectedList) {
    if (!Array.isArray(selectedList) || selectedList.length === 0) return false;
    const tm = String(trade.strategy_mode || 'balanced').toLowerCase();
    return selectedList.includes(tm);
  }

  function renderTradesView() {
    const allTrades = state.trades || [];
    const selectedStrats = state.tradesStrategies || [];
    const paperTrades = allTrades.filter(t => Boolean(t.is_paper) && _matchTradeStrategy(t, selectedStrats));
    const liveTrades = allTrades.filter(t => !t.is_paper && _matchTradeStrategy(t, selectedStrats));

    const pBadge = document.getElementById('paperTradeBadge');
    const lBadge = document.getElementById('liveTradeBadge');
    if (pBadge) pBadge.textContent = paperTrades.length;
    if (lBadge) lBadge.textContent = liveTrades.length;

    const modeTrades = state.tradesMode === 'live' ? liveTrades : paperTrades;
    const filtered = _filterTradesByOpenTime(modeTrades);
    const countEl = document.getElementById('tradeCount');
    if (countEl) countEl.textContent = filtered.length;

    const totalPages = Math.max(1, Math.ceil(filtered.length / state.tradesPageSize));
    state.tradesPage = Math.max(1, Math.min(state.tradesPage || 1, totalPages));
    const startIdx = (state.tradesPage - 1) * state.tradesPageSize;
    const pageTrades = filtered.slice(startIdx, startIdx + state.tradesPageSize);

    renderTradesTable(pageTrades);
    if (typeof window.renderTablePagination === 'function') {
      window.renderTablePagination({
        infoEl: document.getElementById('tradesPageInfo'),
        ulEl: document.getElementById('tradesPagination'),
        page: state.tradesPage,
        totalPages,
        pageSize: state.tradesPageSize,
        total: filtered.length,
        onPageChange: (p) => {
          state.tradesPage = p;
          renderTradesView();
        }
      });
    }
    updateTradesEquitySymbols(modeTrades);
    renderTradesEquityCurve(filtered);
  }

  function updateTradesEquitySymbols(trades) {
    const sel = document.getElementById('tradesEquitySymbol');
    if (!sel) return;
    const prev = sel.value;
    const symSet = new Set();
    (state.symbols || []).forEach(s => { if (s.symbol) symSet.add(s.symbol); });
    (trades || []).forEach(t => { if (t.symbol) symSet.add(t.symbol); });

    const opts = ['<option value="ALL">全部币种</option>'];
    Array.from(symSet).sort().forEach(sym => {
      const safe = _escapeHtml(sym);
      opts.push(`<option value="${safe}">${safe}</option>`);
    });
    sel.innerHTML = opts.join('');

    if (prev && (prev === 'ALL' || symSet.has(prev))) {
      sel.value = prev;
    } else if (symSet.size > 0) {
      // Default to first available symbol (or BTCUSDT if present)
      sel.value = symSet.has('BTCUSDT') ? 'BTCUSDT' : Array.from(symSet).sort()[0];
    } else {
      sel.value = 'ALL';
    }
  }

  function renderTradesEquityCurve(trades) {
    if (typeof TradesEquityChart === 'undefined') return;
    const sel = document.getElementById('tradesEquitySymbol');
    const summaryEl = document.getElementById('tradesEquitySummary');
    const selectedSymbol = sel ? sel.value : 'ALL';

    const closed = (trades || [])
      .filter(t => t.status === 'closed' && (selectedSymbol === 'ALL' || t.symbol === selectedSymbol))
      .slice()
      .sort((a, b) => new Date(a.close_time || a.open_time) - new Date(b.close_time || b.open_time));

    if (closed.length === 0) {
      if (summaryEl) summaryEl.textContent = '暂无已平仓订单';
      TradesEquityChart.render([], [], []);
      return;
    }

    const selCount = Math.max(1, (state.tradesStrategies || []).length);
    const baseCapital = state.tradesMode === 'live' ? 0 : (selCount * 10000);
    let equity = baseCapital;
    const dates = ['起始'];
    const equities = [baseCapital];
    const pnls = [null];

    closed.forEach(t => {
      const p = Number(t.pnl || 0);
      equity += p;
      const tsStr = _fmtTradeTime(t.close_time || t.open_time) || `#${t.id}`;
      dates.push(`#${t.id} ${tsStr}`);
      equities.push(Number(equity.toFixed(2)));
      pnls.push(p);
    });

    const totalPnl = equity - baseCapital;
    const sign = totalPnl >= 0 ? '+' : '';
    const colorClass = totalPnl >= 0 ? 'text-success' : 'text-danger';
    if (summaryEl) {
      if (state.tradesMode === 'live') {
        summaryEl.innerHTML = `实盘已平仓 ${closed.length} 笔 · 累计净盈亏 <span class="${colorClass} fw-bold">${sign}$${totalPnl.toFixed(2)}</span>`;
      } else {
        summaryEl.innerHTML = `模拟已平仓 ${closed.length} 笔 · 累计盈亏 <span class="${colorClass} fw-bold">${sign}$${totalPnl.toFixed(2)}</span> · 当前权益 <b>$${equity.toFixed(2)}</b>`;
      }
    }

    TradesEquityChart.render(dates, equities, pnls);
  }

  function _fmtLogTime(isoStr) {
    if (!isoStr) return '—';
    const s = String(isoStr).trim();
    const normalized = (s.includes('Z') || s.includes('+')) ? s : (s.replace(' ', 'T') + 'Z');
    const d = new Date(normalized);
    if (isNaN(d.getTime())) return s.replace('T', ' ').slice(5, 19);
    const pad = (n) => String(n).padStart(2, '0');
    return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
  }

  function _escapeHtml(str) {
    return String(str ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  async function loadOperationLogs() {
    try {
      let url = `/api/logs?mode=${APP_ENV}&page=${state.logsPage}&page_size=${state.logsPageSize}`;
      if (state.logsTypeFilter) {
        url += `&log_type=${encodeURIComponent(state.logsTypeFilter)}`;
      }
      const res = await fetch(url);
      if (!res.ok) return;
      const data = await res.json();
      const items = Array.isArray(data?.items) ? data.items : (Array.isArray(data) ? data : []);
      state.logs = items;
      state.logsTotal = data?.total ?? items.length;
      state.logsPage = data?.page ?? state.logsPage;
      state.logsTotalPages = data?.total_pages ?? 1;
      renderOperationLogs(state.logs);
      renderLogsPagination();
    } catch (err) {
      console.warn('[App] Load operation logs error:', err);
    }
  }

  function goToLogsPage(page) {
    const target = Math.max(1, Math.min(page, state.logsTotalPages || 1));
    if (target === state.logsPage) return;
    state.logsPage = target;
    loadOperationLogs();
  }

  function renderLogsPagination() {
    if (typeof window.renderTablePagination === 'function') {
      window.renderTablePagination({
        infoEl: document.getElementById('logsPageInfo'),
        ulEl: document.getElementById('logsPagination'),
        page: state.logsPage || 1,
        totalPages: state.logsTotalPages || 1,
        pageSize: state.logsPageSize,
        total: state.logsTotal ?? 0,
        onPageChange: goToLogsPage
      });
    }
  }

  function renderOperationLogs(logs) {
    const tbody = document.getElementById('logsTableBody');
    const countEl = document.getElementById('logCount');
    if (countEl) countEl.textContent = `共 ${state.logsTotal ?? (logs || []).length} 条`;
    if (!tbody) return;

    if (!logs || logs.length === 0) {
      tbody.innerHTML = '<tr><td colspan="7" class="text-center text-secondary py-4">暂无操作日志</td></tr>';
      return;
    }

    const typeMeta = {
      open:    { label: '开仓',     cls: 'bg-primary-subtle text-primary border border-primary-subtle' },
      close:   { label: '平仓',     cls: 'bg-success-subtle text-success border border-success-subtle' },
      archive: { label: '交易存档', cls: 'bg-info-subtle text-info border border-info-subtle' },
      start:   { label: '系统启动', cls: 'bg-info-subtle text-info border border-info-subtle' },
      stop:    { label: '系统停止', cls: 'bg-warning-subtle text-warning border border-warning-subtle' }
    };

    tbody.innerHTML = logs.map(log => {
      const meta = typeMeta[log.log_type] || { label: _escapeHtml(log.log_type || '其他'), cls: 'bg-secondary-subtle text-secondary' };
      const modeBadge = log.mode === 'live'
        ? '<span class="badge bg-danger-subtle text-danger">实盘</span>'
        : (log.mode === 'paper'
            ? '<span class="badge bg-secondary-subtle text-secondary">模拟</span>'
            : '<span class="text-secondary">—</span>');
      const symText = log.symbol ? `<span class="fw-semibold">${_escapeHtml(log.symbol)}</span>` : '<span class="text-secondary">—</span>';
      return `
        <tr>
          <td class="ps-3 py-3 text-secondary">#${log.id}</td>
          <td class="py-3 text-secondary font-monospace small">${_fmtLogTime(log.created_at)}</td>
          <td class="py-3"><span class="badge ${meta.cls}">${meta.label}</span></td>
          <td class="py-3">${modeBadge}</td>
          <td class="py-3">${symText}</td>
          <td class="py-3 fw-medium">${_escapeHtml(log.title)}</td>
          <td class="pe-3 py-3 text-secondary small">${_escapeHtml(log.message)}</td>
        </tr>
      `;
    }).join('');
  }

  async function clearOperationLogs() {
    if (!confirm('确定清空所有操作日志吗？此操作不可撤销。')) return;
    try {
      const res = await fetch(`/api/logs/clear?mode=${APP_ENV}`, { method: 'POST' });
      if (res.ok) {
        state.logsPage = 1;
        loadOperationLogs();
      }
    } catch (err) {
      console.error('[App] Clear logs error:', err);
    }
  }

  // ─── Anomaly Logs (persistent market anomaly history with fuzzy search) ─
  function _fmtAnomalyPrice(p) {
    const num = Number(p);
    if (!isFinite(num)) return '—';
    if (num >= 100) return num.toFixed(2);
    if (num >= 1) return num.toFixed(4);
    return num.toFixed(6).replace(/0+$/, '').replace(/\.$/, '') || '0';
  }

  function _fmtAnomalyUsdt(val) {
    const num = Number(val);
    if (!isFinite(num) || num <= 0) return '—';
    if (num >= 1e8) return (num / 1e8).toFixed(2) + '亿';
    if (num >= 1e4) return Math.round(num / 1e4) + '万';
    return Math.round(num).toLocaleString();
  }

  async function loadAnomalyLogs() {
    try {
      let url = `/api/market-anomalies/history?mode=${APP_ENV}&page=${state.anomalyLogsPage}&page_size=${state.anomalyLogsPageSize}&days=${state.anomalyLogsDaysFilter}`;
      if (state.anomalyLogsDirFilter) {
        url += `&direction=${encodeURIComponent(state.anomalyLogsDirFilter)}`;
      }
      if (state.anomalyLogsKeyword) {
        url += `&keyword=${encodeURIComponent(state.anomalyLogsKeyword)}`;
      }
      const res = await fetch(url);
      if (!res.ok) return;
      const data = await res.json();
      const items = Array.isArray(data?.items) ? data.items : [];
      state.anomalyLogs = items;
      state.anomalyLogsTotal = data?.total ?? items.length;
      state.anomalyLogsPage = data?.page ?? state.anomalyLogsPage;
      state.anomalyLogsTotalPages = data?.total_pages ?? 1;
      renderAnomalyLogs(state.anomalyLogs);
      renderAnomalyLogsPagination();
    } catch (err) {
      console.warn('[App] Load anomaly logs error:', err);
    }
  }

  function goToAnomalyLogsPage(page) {
    const target = Math.max(1, Math.min(page, state.anomalyLogsTotalPages || 1));
    if (target === state.anomalyLogsPage) return;
    state.anomalyLogsPage = target;
    loadAnomalyLogs();
  }

  function renderAnomalyLogsPagination() {
    if (typeof window.renderTablePagination === 'function') {
      window.renderTablePagination({
        infoEl: document.getElementById('anomalyLogsPageInfo'),
        ulEl: document.getElementById('anomalyLogsPagination'),
        page: state.anomalyLogsPage || 1,
        totalPages: state.anomalyLogsTotalPages || 1,
        pageSize: state.anomalyLogsPageSize,
        total: state.anomalyLogsTotal ?? 0,
        onPageChange: goToAnomalyLogsPage
      });
    }
  }

  function renderAnomalyLogs(logs) {
    const tbody = document.getElementById('anomalyLogsTableBody');
    const mobileList = document.getElementById('anomalyLogsMobileList');
    const countEl = document.getElementById('anomalyLogCount');
    if (countEl) countEl.textContent = `共 ${state.anomalyLogsTotal ?? (logs || []).length} 条`;

    if (!logs || logs.length === 0) {
      if (tbody) tbody.innerHTML = '<tr><td colspan="8" class="text-center text-secondary py-4">暂无异动记录</td></tr>';
      if (mobileList) mobileList.innerHTML = '<div class="text-center text-secondary py-4 small">暂无异动记录</div>';
      return;
    }

    const kw = state.anomalyLogsKeyword || '';
    const rowsHtml = [];
    const cardsHtml = [];

    logs.forEach(item => {
      const isUp = item.direction === 'up';
      const dirBadge = isUp
        ? '<span class="badge bg-success-subtle text-success border border-success-subtle">急涨</span>'
        : '<span class="badge bg-danger-subtle text-danger border border-danger-subtle">急跌</span>';
      const netVal = Number(item.net_change_pct || 0);
      const netSign = netVal >= 0 ? '+' : '';
      const netCls = netVal >= 0 ? 'text-success' : 'text-danger';
      const ampVal = Number(item.amp_pct || 0).toFixed(2);
      const winMin = item.window_minutes || 5;

      const microParts = [];
      if (item.basis_pct != null) {
        const b = Number(item.basis_pct);
        microParts.push(`基差 ${b >= 0 ? '+' : ''}${b.toFixed(2)}%`);
      }
      if (item.funding_pct != null) {
        const f = Number(item.funding_pct);
        microParts.push(`费率 ${f >= 0 ? '+' : ''}${f.toFixed(4)}%`);
      }
      if (item.oi_usdt != null) {
        microParts.push(`持仓 ${_fmtAnomalyUsdt(item.oi_usdt)}`);
      }
      const microHtml = microParts.length
        ? `<div class="text-secondary" style="font-size:11px;">${_escapeHtml(microParts.join(' | '))}</div>`
        : '';

      const actionHtml = item.action
        ? `<div class="fw-medium">${_highlightKeyword(item.action, kw)}</div>`
        : '<div class="text-secondary">—</div>';
      const reasonHtml = item.reason
        ? `<div class="text-secondary small mt-1">${_highlightKeyword(item.reason, kw)}</div>`
        : '';

      rowsHtml.push(`
        <tr>
          <td class="ps-3 py-3 text-secondary">#${Number(item.id) || 0}</td>
          <td class="py-3 text-secondary font-monospace small">${_fmtLogTime(item.created_at)}</td>
          <td class="py-3 fw-semibold">${_highlightKeyword(item.symbol || '', kw)}</td>
          <td class="py-3">${dirBadge}</td>
          <td class="py-3 font-monospace small">
            <div class="fw-semibold">${_fmtAnomalyPrice(item.price)}</div>
            <div class="text-secondary" style="font-size:11px;">${_fmtAnomalyPrice(item.win_low)} ~ ${_fmtAnomalyPrice(item.win_high)}</div>
          </td>
          <td class="py-3 font-monospace small">
            <div class="fw-semibold">${winMin}m ${ampVal}%</div>
            <div class="${netCls}">${netSign}${netVal.toFixed(2)}%</div>
          </td>
          <td class="py-3 small">
            <div>${_fmtAnomalyUsdt(item.quote_vol_24h)} USDT</div>
            ${microHtml}
          </td>
          <td class="pe-3 py-3">${actionHtml}${reasonHtml}</td>
        </tr>
      `);

      cardsHtml.push(`
        <div class="anomaly-mobile-card">
          <div class="anomaly-mobile-card-top">
            <div class="d-flex align-items-center gap-2">
              <span class="fw-bold fs-6">${_highlightKeyword(item.symbol || '', kw)}</span>
              ${dirBadge}
            </div>
            <div class="text-end font-monospace">
              <div class="fw-semibold">${winMin}m ${ampVal}%</div>
              <div class="${netCls}" style="font-size:11px;">${netSign}${netVal.toFixed(2)}%</div>
            </div>
          </div>
          <div class="anomaly-mobile-grid">
            <div class="anomaly-mobile-kv">
              <div class="anomaly-mobile-k">现价 / 区间</div>
              <div class="anomaly-mobile-v fw-semibold">${_fmtAnomalyPrice(item.price)}</div>
              <div class="text-secondary font-monospace" style="font-size:11px;">${_fmtAnomalyPrice(item.win_low)} ~ ${_fmtAnomalyPrice(item.win_high)}</div>
            </div>
            <div class="anomaly-mobile-kv">
              <div class="anomaly-mobile-k">24h成交额 / 盘口</div>
              <div class="anomaly-mobile-v">${_fmtAnomalyUsdt(item.quote_vol_24h)} USDT</div>
              ${microHtml}
            </div>
          </div>
          <div class="anomaly-mobile-suggestion">
            ${actionHtml}
            ${reasonHtml}
          </div>
          <div class="anomaly-mobile-footer font-monospace">
            <span>#${Number(item.id) || 0}</span>
            <span>${_fmtLogTime(item.created_at)}</span>
          </div>
        </div>
      `);
    });

    if (tbody) tbody.innerHTML = rowsHtml.join('');
    if (mobileList) mobileList.innerHTML = cardsHtml.join('');
  }

  async function clearAnomalyLogs() {
    if (!confirm('确定清空所有异动查询记录吗？此操作不可撤销。')) return;
    try {
      const res = await fetch(`/api/market-anomalies/history/clear?mode=${APP_ENV}&confirm=true`, { method: 'POST' });
      if (res.ok) {
        state.anomalyLogsPage = 1;
        loadAnomalyLogs();
      }
    } catch (err) {
      console.error('[App] Clear anomaly logs error:', err);
    }
  }

  // ─── Independent Anomaly Auto-Trader Panel ──────────────────────────────
  async function loadAnomalyTrades() {
    try {
      const st = state.anomalyTradesStatusFilter || 'active';
      const res = await fetch(`/api/anomaly-trades?status=${encodeURIComponent(st)}&mode=${APP_ENV}&limit=500`);
      if (!res.ok) return;
      const data = await res.json();
      renderAnomalyTrades(data);
    } catch (err) {
      console.warn('[App] Load anomaly trades error:', err);
    }
  }

  function _buildAnomalyModalTrades(items) {
    const out = [];
    (items || []).forEach(t => {
      const sym = String(t.symbol || '').toUpperCase();
      if (!sym || !t.open_time) return;
      if (t.status === 'open') {
        out.push({
          id: t.id,
          symbol: sym,
          direction: 'long',
          open_time: t.open_time,
          close_time: null,
          entry_price: t.entry_price,
          exit_price: null,
          pnl: t.total_pnl,
          pnl_pct: t.roi_notional_pct,
          close_reason: '',
          status: 'open',
        });
      } else if (t.status === 'half_closed') {
        // Show entry (B) + TP-half sell marker (S)
        out.push({
          id: t.id,
          symbol: sym,
          direction: 'long',
          open_time: t.open_time,
          close_time: t.tp_half_time || null,
          entry_price: t.entry_price,
          exit_price: t.tp_half_price,
          pnl: t.tp_half_pnl,
          pnl_pct: t.roi_notional_pct,
          close_reason: '翻倍出半',
          status: t.tp_half_time ? 'closed' : 'open',
        });
      } else {
        // Closed trade: if tp_half happened before final close, emit both sell legs so both S markers show
        if (t.tp_half_done && t.tp_half_time) {
          out.push({
            id: `${t.id}-半`,
            symbol: sym,
            direction: 'long',
            open_time: t.open_time,
            close_time: t.tp_half_time,
            entry_price: t.entry_price,
            exit_price: t.tp_half_price,
            pnl: t.tp_half_pnl,
            pnl_pct: null,
            close_reason: '翻倍出半',
            status: 'closed',
          });
          out.push({
            id: t.id,
            symbol: sym,
            direction: 'long',
            open_time: t.open_time,
            close_time: t.close_time,
            entry_price: t.entry_price,
            exit_price: t.exit_price,
            pnl: t.realized_pnl,
            pnl_pct: t.roi_notional_pct,
            close_reason: t.close_reason || 'closed',
            status: 'closed',
          });
        } else {
          out.push({
            id: t.id,
            symbol: sym,
            direction: 'long',
            open_time: t.open_time,
            close_time: t.close_time,
            entry_price: t.entry_price,
            exit_price: t.exit_price,
            pnl: t.realized_pnl,
            pnl_pct: t.roi_notional_pct,
            close_reason: t.close_reason || 'closed',
            status: 'closed',
          });
        }
      }
    });
    return out;
  }

  function openAnomalyTradeKlineModal(symbol, tradeId) {
    if (typeof TradeKlineModal === 'undefined') return;
    const items = Array.isArray(state.anomalyTrades) ? state.anomalyTrades : [];
    const modalTrades = _buildAnomalyModalTrades(items);
    const symUpper = String(symbol || '').toUpperCase();
    const envLabel = APP_ENV === 'live' ? '实盘' : '模拟盘';
    const titlePrefix = tradeId ? `异动${envLabel} #${tradeId} ${symUpper}` : `异动${envLabel} ${symUpper}`;
    TradeKlineModal.open({
      title: `${titlePrefix} · K线买卖点`,
      symbol: symUpper,
      timeframe: '5m',
      trades: modalTrades,
    });
  }

  function renderAnomalyTrades(data) {
    const stBadge = document.getElementById('anomalyAutoStatusBadge');
    const slotBadge = document.getElementById('anomalyAutoSlotBadge');
    const pnlEl = document.getElementById('anomalyAutoTotalPnl');
    const wrEl = document.getElementById('anomalyAutoWinRate');
    const tbody = document.getElementById('anomalyTradesTableBody');
    const mobileList = document.getElementById('anomalyTradesMobileList');

    const items = Array.isArray(data.items) ? data.items : [];
    state.anomalyTrades = items;
    state.anomalyTradesLastData = data;
    const pageSize = 10;
    const totalPages = Math.max(1, Math.ceil(items.length / pageSize));
    const curPage = Math.min(Math.max(1, Number(state.anomalyTradesPage || 1)), totalPages);
    state.anomalyTradesPage = curPage;
    const pageItems = items.slice((curPage - 1) * pageSize, curPage * pageSize);

    const atPager = document.getElementById('anomalyTradesPagination');
    const atInfo = document.getElementById('anomalyTradesPageInfo');
    if (atPager && typeof window.renderTablePagination === 'function') {
      window.renderTablePagination({
        infoEl: atInfo,
        ulEl: atPager,
        page: curPage,
        totalPages,
        pageSize,
        total: items.length,
        onPageChange: (nextPage) => {
          state.anomalyTradesPage = nextPage;
          if (state.anomalyTradesLastData) renderAnomalyTrades(state.anomalyTradesLastData);
        },
      });
    }

    const isLiveEnv = APP_ENV === 'live';
    const modeMatchesEnv = Boolean(data.enabled);
    const needsSubKey = isLiveEnv && modeMatchesEnv && data.live_ready === false;
    if (stBadge) {
      if (needsSubKey) {
        stBadge.textContent = '待配子账户Key';
        stBadge.className = 'badge bg-warning-subtle text-warning border border-warning-subtle';
      } else if (modeMatchesEnv) {
        stBadge.textContent = '运行中';
        stBadge.className = 'badge bg-success-subtle text-success border border-success-subtle';
      } else {
        stBadge.textContent = '未启用';
        stBadge.className = 'badge bg-secondary-subtle text-secondary';
      }
    }
    if (slotBadge) {
      slotBadge.textContent = `持仓 ${data.active_count ?? 0} / ${data.max_concurrent ?? 8}`;
    }
    if (pnlEl) {
      const tp = Number(data.total_pnl || 0);
      pnlEl.textContent = `净盈亏 ${tp >= 0 ? '+' : ''}${tp.toFixed(2)} U`;
      pnlEl.className = `anomaly-total-pnl-pill ${tp >= 0 ? 'is-profit' : 'is-loss'}`;
    }
    if (wrEl) {
      wrEl.textContent = `胜率 ${Number(data.win_rate || 0).toFixed(1)}% (${data.win_count ?? 0}/${data.closed_count ?? 0})`;
    }

    if (items.length === 0) {
      if (tbody) tbody.innerHTML = '<tr><td colspan="10" class="text-center text-secondary py-4">暂无异动自动交易记录（可在「设置 → 异动自动交易」开启开关）</td></tr>';
      if (mobileList) mobileList.innerHTML = '<div class="text-center text-secondary py-4 small">暂无异动自动交易记录（可在「设置 → 异动自动交易」开启开关）</div>';
      return;
    }

    const rawSlPct = Number(data.sl_pct);
    const slPctDisplay = Number.isFinite(rawSlPct) && rawSlPct > 0 ? Number(rawSlPct.toFixed(2)) : 45;
    const reasonLabel = {
      stop_loss: `止损(-${slPctDisplay}%)`,
      liquidation: '交易所强平',
      breakeven_stop: '保本止损',
      trailing_stop: '回撤追踪止盈',
      funding_exhaustion_trailing: '高费率+衰减止盈',
      exchange_closed: '交易所已平仓',
      tp_half_sl_fail_close: '保本挂单失败平仓',
      sl_repair_failed_close: '止损重挂失败平仓',
      manual: '手动平仓'
    };

    const rowsHtml = [];
    const cardsHtml = [];

    pageItems.forEach(t => {
      let statusBadge = t.breakeven_armed
        ? '<span class="badge bg-success-subtle text-success border border-success-subtle">持仓中·已保本</span>'
        : '<span class="badge bg-primary-subtle text-primary">持仓中</span>';
      if (t.status === 'half_closed') {
        statusBadge = '<span class="badge bg-warning-subtle text-warning border border-warning-subtle">已出半长拿</span>';
      } else if (t.status === 'closed') {
        const rl = reasonLabel[t.close_reason] || (t.close_reason || '已平仓');
        statusBadge = `<span class="badge bg-secondary-subtle text-secondary">${_escapeHtml(rl)}</span>`;
      }
      const totalPnl = Number(t.total_pnl || 0);
      const isProfit = totalPnl >= 0;
      const pnlCls = isProfit ? 'text-success' : 'text-danger';
      const pnlStateCls = isProfit ? 'is-profit' : 'is-loss';
      const curOrExit = t.status === 'closed' ? t.exit_price : t.last_price;
      const priceDiffCls = Number(curOrExit || 0) >= Number(t.entry_price || 0) ? 'text-success' : 'text-danger';
      const volStr = t.vol_ratio != null ? `${Number(t.vol_ratio).toFixed(1)}x` : '—';
      const ampStr = t.pre_24h_amp_pct != null ? `${Number(t.pre_24h_amp_pct).toFixed(1)}%` : '—';
      const actionBtn = t.status !== 'closed'
        ? `<button class="btn btn-outline-danger btn-sm py-0 px-2 btn-close-anomaly-trade" data-trade-id="${Number(t.id)}">平仓</button>`
        : '<span class="text-secondary small">—</span>';

      const subTimeHtml = t.close_time
        ? `<div class="text-secondary" style="font-size:11px;">平 ${_fmtLogTime(t.close_time)}</div>`
        : (t.tp_half_time ? `<div class="text-success" style="font-size:11px;">出半 ${_fmtLogTime(t.tp_half_time)}</div>` : '');
      const subTimeInline = t.close_time
        ? ` · 平 ${_fmtLogTime(t.close_time)}`
        : (t.tp_half_time ? ` · 出半 ${_fmtLogTime(t.tp_half_time)}` : '');

      const fundingPnl = -Number(t.funding_paid || 0);
      const fundingDisplay = Math.abs(fundingPnl) < 0.005
        ? '0.00U'
        : `${fundingPnl > 0 ? '+' : ''}${fundingPnl.toFixed(2)}U`;

      const safeSym = _escapeHtml(t.symbol);
      const symBtnHtml = `<button type="button" class="anomaly-symbol-link" data-symbol="${safeSym}" data-trade-id="${Number(t.id)}" title="点击查看 ${safeSym} K线与买卖点">${safeSym}<i class="fa-solid fa-chart-line"></i></button>`;

      rowsHtml.push(`
        <tr>
          <td class="ps-3 py-2 text-secondary">#${Number(t.id)}</td>
          <td class="py-2 text-secondary font-monospace small">
            <div>开 ${_fmtLogTime(t.open_time)}</div>
            ${subTimeHtml}
          </td>
          <td class="py-2">${symBtnHtml}</td>
          <td class="py-2">${statusBadge}</td>
          <td class="py-2 font-monospace small">
            <div class="text-secondary" style="font-size:11px;">开 ${_fmtAnomalyPrice(t.entry_price)} · 峰 ${_fmtAnomalyPrice(t.peak_price)}</div>
            <div class="anomaly-live-price ${priceDiffCls}">${t.status === 'closed' ? '平' : '现'} ${_fmtAnomalyPrice(curOrExit)}</div>
          </td>
          <td class="py-2 font-monospace small">
            <div class="text-danger">SL ${_fmtAnomalyPrice(t.stop_loss_price)}</div>
            <div class="text-success" style="font-size:11px;">TP半 ${_fmtAnomalyPrice(t.tp_half_price)}${t.tp_half_done ? ' ✓' : ''}</div>
          </td>
          <td class="py-2 font-monospace small">
            <div>量比 ${volStr}</div>
            <div class="text-secondary" style="font-size:11px;">前24h ${ampStr}</div>
          </td>
          <td class="py-2 font-monospace small">
            <div>落袋 ${Number(t.tp_half_pnl || 0) >= 0 ? '+' : ''}${Number(t.tp_half_pnl || 0).toFixed(2)}U | 浮 ${Number(t.unrealized_pnl || 0) >= 0 ? '+' : ''}${Number(t.unrealized_pnl || 0).toFixed(2)}U</div>
            <div class="text-secondary" style="font-size:11px;">费率 ${fundingDisplay} (连高${Number(t.high_funding_streak || 0)}次)</div>
          </td>
          <td class="py-2 font-monospace ${pnlCls}">
            <div class="anomaly-row-pnl-main">${totalPnl >= 0 ? '+' : ''}${totalPnl.toFixed(2)} U</div>
            <span class="anomaly-row-pnl-pct ${pnlStateCls}">${Number(t.roi_notional_pct || 0) >= 0 ? '+' : ''}${Number(t.roi_notional_pct || 0).toFixed(1)}%</span>
          </td>
          <td class="pe-3 py-2">${actionBtn}</td>
        </tr>
      `);

      cardsHtml.push(`
        <div class="anomaly-mobile-card">
          <div class="anomaly-mobile-card-top">
            <div class="d-flex align-items-center gap-2 flex-wrap">
              <button type="button" class="anomaly-symbol-link fs-6" data-symbol="${safeSym}" data-trade-id="${Number(t.id)}" title="点击查看 ${safeSym} K线与买卖点">${safeSym}<i class="fa-solid fa-chart-line"></i></button>
              ${statusBadge}
            </div>
            <div class="d-flex align-items-center gap-2">
              <div class="text-end font-monospace ${pnlCls}">
                <div class="anomaly-row-pnl-main">${totalPnl >= 0 ? '+' : ''}${totalPnl.toFixed(2)} U</div>
                <span class="anomaly-row-pnl-pct ${pnlStateCls}">${Number(t.roi_notional_pct || 0) >= 0 ? '+' : ''}${Number(t.roi_notional_pct || 0).toFixed(1)}%</span>
              </div>
              ${t.status !== 'closed' ? actionBtn : ''}
            </div>
          </div>
          <div class="anomaly-mobile-grid">
            <div class="anomaly-mobile-kv">
              <div class="anomaly-mobile-k">开仓 / ${t.status === 'closed' ? '平仓' : '现价'}</div>
              <div class="anomaly-live-price font-monospace ${priceDiffCls}">${t.status === 'closed' ? '平' : '现'} ${_fmtAnomalyPrice(curOrExit)}</div>
              <div class="text-secondary font-monospace" style="font-size:11px;">开 ${_fmtAnomalyPrice(t.entry_price)} · 峰 ${_fmtAnomalyPrice(t.peak_price)}</div>
            </div>
            <div class="anomaly-mobile-kv">
              <div class="anomaly-mobile-k">止损 / 翻倍出半</div>
              <div class="anomaly-mobile-v text-danger">SL ${_fmtAnomalyPrice(t.stop_loss_price)}</div>
              <div class="text-success font-monospace" style="font-size:11px;">TP半 ${_fmtAnomalyPrice(t.tp_half_price)}${t.tp_half_done ? ' ✓' : ''}</div>
            </div>
            <div class="anomaly-mobile-kv">
              <div class="anomaly-mobile-k">起爆特征</div>
              <div class="anomaly-mobile-v">量比 ${volStr}</div>
              <div class="text-secondary font-monospace" style="font-size:11px;">前24h ${ampStr}</div>
            </div>
            <div class="anomaly-mobile-kv">
              <div class="anomaly-mobile-k">落袋 / 浮盈 / 费率</div>
              <div class="anomaly-mobile-v">落 ${Number(t.tp_half_pnl || 0) >= 0 ? '+' : ''}${Number(t.tp_half_pnl || 0).toFixed(2)} · 浮 ${Number(t.unrealized_pnl || 0) >= 0 ? '+' : ''}${Number(t.unrealized_pnl || 0).toFixed(2)}</div>
              <div class="text-secondary font-monospace" style="font-size:11px;">费 ${fundingDisplay} (连高${Number(t.high_funding_streak || 0)}次)</div>
            </div>
          </div>
          <div class="anomaly-mobile-footer font-monospace">
            <span>#${Number(t.id)}</span>
            <span>开 ${_fmtLogTime(t.open_time)}${subTimeInline}</span>
          </div>
        </div>
      `);
    });

    if (tbody) tbody.innerHTML = rowsHtml.join('');
    if (mobileList) mobileList.innerHTML = cardsHtml.join('');
  }

  async function clearClosedAnomalyTrades() {
    const envLabel = APP_ENV === 'live' ? '实盘' : '模拟盘';
    if (!confirm(`确定清空所有已平仓的异动${envLabel}记录吗？（持仓中的记录不会被删除）`)) return;
    try {
      const res = await fetch(`/api/anomaly-trades/clear?mode=${APP_ENV}&confirm=true`, { method: 'POST' });
      if (res.ok) loadAnomalyTrades();
    } catch (err) {
      console.error('[App] Clear anomaly trades error:', err);
    }
  }

  // ─── Paper-Only Alpha Strategies (Strategy 1: Short Squeeze, Strategy 2: Blow-Off Short) ───
  function _fmtAnomPrice(val) {
    const n = Number(val);
    if (!Number.isFinite(n) || n <= 0) return '—';
    if (n >= 100) return n.toFixed(2);
    if (n >= 1) return n.toFixed(4);
    return n.toFixed(6).replace(/0+$/, '').replace(/\.$/, '') || '0';
  }

  const _PA_META = {
    short_squeeze: {
      prefix: 'sq',
      tabHref: '#tabShortSqueeze',
      label: '负费率逼空',
      dirBadge: '<span class="badge bg-success-subtle text-success ms-1" style="font-size:10px">做多</span>',
      peakLabel: '峰',
    },
    blowoff_short: {
      prefix: 'bo',
      tabHref: '#tabBlowOffShort',
      label: '妖币衰竭做空',
      dirBadge: '<span class="badge bg-danger-subtle text-danger ms-1" style="font-size:10px">做空</span>',
      peakLabel: '低',
    },
  };
  const _paState = {
    short_squeeze: { statusFilter: 'active', decisionFilter: '', page: 1, tradesPage: 1, trades: [], lastTradesData: null },
    blowoff_short: { statusFilter: 'active', decisionFilter: '', page: 1, tradesPage: 1, trades: [], lastTradesData: null },
  };

  function _paModeFor(strat) {
    return (strat === 'blowoff_short' && !IS_DEMO) ? 'live' : 'paper';
  }

  function setupPaperAlphaUI() {
    Object.entries(_PA_META).forEach(([strat, m]) => {
      if (strat === 'short_squeeze' && !IS_DEMO) return;
      const p = m.prefix;
      const P = p.charAt(0).toUpperCase() + p.slice(1);
      const tabLink = document.querySelector(`a[href="${m.tabHref}"]`);
      if (tabLink) {
        tabLink.addEventListener('shown.bs.tab', () => {
          loadPaperAlphaTrades(strat);
          loadPaperAlphaSignals(strat);
          refreshStrategyArchiveCount(strat);
        });
      }

      const statusWrap = document.getElementById(`${p}TradesStatusFilter`);
      if (statusWrap) {
        statusWrap.querySelectorAll('button[data-pa-status]').forEach(btn => {
          btn.addEventListener('click', () => {
            _paState[strat].statusFilter = btn.getAttribute('data-pa-status') || 'all';
            _paState[strat].tradesPage = 1;
            statusWrap.querySelectorAll('button[data-pa-status]').forEach(b => {
              b.className = (b === btn) ? 'btn btn-primary active' : 'btn btn-outline-secondary';
            });
            loadPaperAlphaTrades(strat);
          });
        });
      }

      const quickToggle = document.getElementById(`${p}QuickToggle`);
      if (quickToggle) {
        quickToggle.addEventListener('change', async () => {
          const modeQ = _paModeFor(strat);
          if (modeQ === 'live' && quickToggle.checked) {
            if (!confirm('确认开启【妖币衰竭做空 · 子账户实盘】自动开仓吗？请确保币安子账户已配置独立 Key 并开启双向持仓模式。')) {
              quickToggle.checked = false;
              return;
            }
          }
          try {
            const res = await fetch(`/api/paper-alpha/${strat}/toggle?enabled=${quickToggle.checked ? 'true' : 'false'}&mode=${modeQ}`, { method: 'POST' });
            if (res.ok) {
              loadPaperAlphaTrades(strat);
            } else {
              quickToggle.checked = !quickToggle.checked;
            }
          } catch {
            quickToggle.checked = !quickToggle.checked;
          }
        });
      }

      const btnScan = document.getElementById(`btnScan${P}`);
      if (btnScan) {
        btnScan.addEventListener('click', async () => {
          const orig = btnScan.innerHTML;
          btnScan.disabled = true;
          btnScan.innerHTML = '<i class="fa-solid fa-spinner fa-spin me-1"></i>扫描中...';
          try {
            await fetch(`/api/paper-alpha/${strat}/scan`, { method: 'POST' });
            await Promise.all([loadPaperAlphaTrades(strat), loadPaperAlphaSignals(strat)]);
          } finally {
            btnScan.disabled = false;
            btnScan.innerHTML = orig;
          }
        });
      }

      const btnRefT = document.getElementById(`btnRefresh${P}Trades`);
      if (btnRefT) btnRefT.addEventListener('click', () => loadPaperAlphaTrades(strat));

      const btnClrT = document.getElementById(`btnClear${P}Trades`);
      if (btnClrT) {
        btnClrT.addEventListener('click', async () => {
          const modeQ = _paModeFor(strat);
          if (!confirm(`确定清空所有已平仓的${m.label}${modeQ === 'live' ? '实盘' : '模拟'}记录吗？`)) return;
          const res = await fetch(`/api/paper-alpha/${strat}/trades/clear?mode=${modeQ}&confirm=true`, { method: 'POST' });
          if (res.ok) loadPaperAlphaTrades(strat);
        });
      }

      // Trade row delegated clicks (symbol -> K-line popup, close btn -> manual close)
      const _onTradeClick = async (e) => {
        const symBtn = e.target.closest('.pa-symbol-link');
        if (symBtn) {
          const sym = symBtn.getAttribute('data-symbol');
          const tid = Number(symBtn.getAttribute('data-trade-id') || 0);
          if (sym) openPaperAlphaTradeKlineModal(strat, sym, tid);
          return;
        }
        const closeBtn = e.target.closest('.btn-close-pa-trade');
        if (closeBtn) {
          const tid = closeBtn.getAttribute('data-trade-id');
          const modeQ = _paModeFor(strat);
          if (!tid || !confirm(`确定按市价手动平仓${m.label}${modeQ === 'live' ? '实盘' : '模拟'}单 #${tid} 吗？`)) return;
          try {
            const res = await fetch(`/api/paper-alpha/${strat}/trades/${tid}/close?mode=${modeQ}`, { method: 'POST' });
            if (res.ok) {
              loadPaperAlphaTrades(strat);
            } else {
              const errData = await res.json().catch(() => ({}));
              alert('❌ 平仓失败：' + (errData.detail || `HTTP ${res.status}`));
            }
          } catch (err) {
            alert('❌ 平仓请求异常：' + (err.message || err));
          }
        }
      };
      const tBody = document.getElementById(`${p}TradesTableBody`);
      const tMob = document.getElementById(`${p}TradesMobileList`);
      if (tBody) tBody.addEventListener('click', _onTradeClick);
      if (tMob) tMob.addEventListener('click', _onTradeClick);

      // Signal filters
      const decWrap = document.getElementById(`${p}SignalDecisionFilter`);
      if (decWrap) {
        decWrap.querySelectorAll('button[data-pa-dec]').forEach(btn => {
          btn.addEventListener('click', () => {
            _paState[strat].decisionFilter = btn.getAttribute('data-pa-dec') || '';
            _paState[strat].page = 1;
            decWrap.querySelectorAll('button[data-pa-dec]').forEach(b => {
              b.className = (b === btn) ? 'btn btn-primary active' : 'btn btn-outline-secondary';
            });
            loadPaperAlphaSignals(strat);
          });
        });
      }
      const daysSel = document.getElementById(`${p}SignalDaysFilter`);
      if (daysSel) daysSel.addEventListener('change', () => { _paState[strat].page = 1; loadPaperAlphaSignals(strat); });
      const kwInput = document.getElementById(`${p}SignalKeyword`);
      if (kwInput) kwInput.addEventListener('keydown', (e) => { if (e.key === 'Enter') { _paState[strat].page = 1; loadPaperAlphaSignals(strat); } });
      const btnResetKw = document.getElementById(`btnReset${P}SignalKw`);
      if (btnResetKw && kwInput) btnResetKw.addEventListener('click', () => { kwInput.value = ''; _paState[strat].page = 1; loadPaperAlphaSignals(strat); });
      const btnSearch = document.getElementById(`btnSearch${P}Signals`);
      if (btnSearch) btnSearch.addEventListener('click', () => { _paState[strat].page = 1; loadPaperAlphaSignals(strat); });
      const btnRefS = document.getElementById(`btnRefresh${P}Signals`);
      if (btnRefS) btnRefS.addEventListener('click', () => loadPaperAlphaSignals(strat));
      const btnClrS = document.getElementById(`btnClear${P}Signals`);
      if (btnClrS) {
        btnClrS.addEventListener('click', async () => {
          if (!confirm(`确定清空所有${m.label}扫描记录吗？`)) return;
          const res = await fetch(`/api/paper-alpha/${strat}/signals/clear?confirm=true`, { method: 'POST' });
          if (res.ok) { _paState[strat].page = 1; loadPaperAlphaSignals(strat); }
        });
      }
    });
  }

  function openPaperAlphaTradeKlineModal(strat, symbol, tradeId) {
    if (typeof TradeKlineModal === 'undefined') return;
    const m = _PA_META[strat];
    const items = Array.isArray(_paState[strat]?.trades) ? _paState[strat].trades : [];
    const symUpper = String(symbol || '').toUpperCase();
    const modalTrades = [];
    items.forEach(t => {
      if (!t || !t.symbol || !t.open_time) return;
      const tpDone = Boolean(t.tp_half_done && t.tp_half_time);
      const isClosed = t.status === 'closed' && Boolean(t.close_time);
      modalTrades.push({
        id: t.id,
        symbol: t.symbol,
        direction: t.direction,
        open_time: t.open_time,
        entry_price: t.entry_price,
        close_time: isClosed ? t.close_time : (tpDone ? t.tp_half_time : null),
        exit_price: isClosed ? t.exit_price : (tpDone ? t.tp_half_price : null),
        pnl: isClosed ? t.realized_pnl : (tpDone ? t.tp_half_pnl : null),
        pnl_pct: t.pnl_pct,
        close_reason: isClosed ? t.close_reason : (tpDone ? 'tp_half' : null),
      });
      if (tpDone && isClosed) {
        modalTrades.push({
          id: `${t.id}-半`,
          symbol: t.symbol,
          direction: t.direction,
          open_time: t.open_time,
          entry_price: t.entry_price,
          close_time: t.tp_half_time,
          exit_price: t.tp_half_price,
          pnl: t.tp_half_pnl,
          pnl_pct: t.pnl_pct,
          close_reason: 'tp_half',
        });
      }
    });
    const envTag = _paModeFor(strat) === 'live' ? '实盘' : '模拟';
    TradeKlineModal.open({
      title: `${m.label}${envTag} #${tradeId || ''} ${symUpper} · 15m K线买卖点`,
      symbol: symUpper,
      timeframe: '15m',
      trades: modalTrades,
    });
  }

  async function loadPaperAlphaTrades(strat) {
    if (strat === 'short_squeeze' && !IS_DEMO) return;
    const st = _paState[strat]?.statusFilter || 'active';
    const modeQ = _paModeFor(strat);
    try {
      const res = await fetch(`/api/paper-alpha/${strat}/trades?status=${encodeURIComponent(st)}&mode=${modeQ}&limit=500`);
      if (!res.ok) return;
      const data = await res.json();
      renderPaperAlphaTrades(strat, data);
    } catch (err) {
      console.error(`[App] Load paper alpha trades (${strat}) error:`, err);
    }
  }

  function renderPaperAlphaTrades(strat, data) {
    const m = _PA_META[strat];
    if (!m || !data) return;
    const p = m.prefix;
    const stBadge = document.getElementById(`${p}StatusBadge`);
    const slotBadge = document.getElementById(`${p}SlotBadge`);
    const pnlEl = document.getElementById(`${p}TotalPnl`);
    const wrEl = document.getElementById(`${p}WinRate`);
    const quickToggle = document.getElementById(`${p}QuickToggle`);
    const tbody = document.getElementById(`${p}TradesTableBody`);
    const mobileList = document.getElementById(`${p}TradesMobileList`);

    const items = Array.isArray(data.items) ? data.items : [];
    _paState[strat].trades = items;
    _paState[strat].lastTradesData = data;
    const pageSize = 10;
    const totalPages = Math.max(1, Math.ceil(items.length / pageSize));
    const curPage = Math.min(Math.max(1, Number(_paState[strat].tradesPage || 1)), totalPages);
    _paState[strat].tradesPage = curPage;
    const pageItems = items.slice((curPage - 1) * pageSize, curPage * pageSize);

    const paPager = document.getElementById(`${p}TradesPagination`);
    const paInfo = document.getElementById(`${p}TradesPageInfo`);
    if (paPager && typeof window.renderTablePagination === 'function') {
      window.renderTablePagination({
        infoEl: paInfo,
        ulEl: paPager,
        page: curPage,
        totalPages,
        pageSize,
        total: items.length,
        onPageChange: (nextPage) => {
          _paState[strat].tradesPage = nextPage;
          if (_paState[strat].lastTradesData) renderPaperAlphaTrades(strat, _paState[strat].lastTradesData);
        },
      });
    }

    if (quickToggle) quickToggle.checked = Boolean(data.enabled);
    if (stBadge) {
      const needsKey = (data.mode === 'live') && Boolean(data.enabled) && data.live_ready === false;
      if (needsKey) {
        stBadge.textContent = '待配子账户Key';
        stBadge.className = 'badge bg-warning-subtle text-warning border border-warning-subtle';
      } else if (data.enabled) {
        stBadge.textContent = '运行中';
        stBadge.className = 'badge bg-success-subtle text-success border border-success-subtle';
      } else {
        stBadge.textContent = '已暂停';
        stBadge.className = 'badge bg-secondary-subtle text-secondary';
      }
    }
    if (slotBadge) slotBadge.textContent = `持仓 ${data.active_count ?? 0} / ${data.max_concurrent ?? 5}`;
    if (pnlEl) {
      const tp = Number(data.total_pnl || 0);
      pnlEl.textContent = `净盈亏 ${tp >= 0 ? '+' : ''}${tp.toFixed(2)} U`;
      pnlEl.className = `anomaly-total-pnl-pill ${tp >= 0 ? 'is-profit' : 'is-loss'}`;
    }
    if (wrEl) {
      wrEl.textContent = `胜率 ${Number(data.win_rate || 0).toFixed(1)}% (${data.win_count ?? 0}/${data.closed_count ?? 0})`;
    }

    if (items.length === 0) {
      const envTag = data.mode === 'live' ? '实盘' : '模拟';
      const emptyMsg = `暂无${m.label}${envTag}交易记录（每 60 秒自动扫描全市场，也可点击右上角「立即扫描」）`;
      if (tbody) tbody.innerHTML = `<tr><td colspan="10" class="text-center text-secondary py-4">${emptyMsg}</td></tr>`;
      if (mobileList) mobileList.innerHTML = `<div class="text-center text-secondary py-4 small">${emptyMsg}</div>`;
      return;
    }

    const reasonLabel = {
      stop_loss: '硬止损',
      breakeven_stop: '保本止损',
      trailing_stop: '追踪止盈',
      pre_settlement_protect: '结算前护盈平仓',
      manual: '手动平仓',
    };

    const rowsHtml = [];
    const cardsHtml = [];
    pageItems.forEach(t => {
      let statusBadge = t.breakeven_armed
        ? '<span class="badge bg-success-subtle text-success border border-success-subtle">持仓中·已保本</span>'
        : '<span class="badge bg-primary-subtle text-primary">持仓中</span>';
      if (t.status === 'half_closed') {
        statusBadge = '<span class="badge bg-info-subtle text-info">已出半·追踪中</span>';
      } else if (t.status === 'closed') {
        const lbl = reasonLabel[t.close_reason] || t.close_reason || '已平仓';
        const cls = Number(t.total_pnl || 0) >= 0 ? 'bg-success-subtle text-success' : 'bg-danger-subtle text-danger';
        statusBadge = `<span class="badge ${cls}">${_escapeHtml(lbl)}</span>`;
      }
      const tp = Number(t.total_pnl || 0);
      const pnlPct = Number(t.pnl_pct || 0);
      const pnlCls = tp >= 0 ? 'text-success' : 'text-danger';
      const pnlStr = `${tp >= 0 ? '+' : ''}${tp.toFixed(2)} U`;
      const pnlPctStr = `${pnlPct >= 0 ? '+' : ''}${pnlPct.toFixed(1)}%`;
      const curPrice = t.status === 'closed' ? (t.exit_price ?? t.last_price) : t.last_price;
      const isFav = t.direction === 'long'
        ? Number(curPrice || 0) >= Number(t.entry_price || 0)
        : Number(curPrice || 0) <= Number(t.entry_price || 0);
      const curPriceCls = isFav ? 'is-up' : 'is-down';
      const fundingVal = Number(t.funding_paid || 0);
      // funding_paid > 0 means paid, < 0 means earned
      const fundingDisplay = fundingVal < 0
        ? `+${Math.abs(fundingVal).toFixed(2)}U(赚)`
        : (fundingVal > 0 ? `-${fundingVal.toFixed(2)}U(付)` : '0.00U');
      const frEntry = t.entry_funding_pct !== null && t.entry_funding_pct !== undefined
        ? `${Number(t.entry_funding_pct) >= 0 ? '+' : ''}${Number(t.entry_funding_pct).toFixed(3)}%` : '—';
      const chg24 = t.entry_change_24h_pct !== null && t.entry_change_24h_pct !== undefined
        ? `${Number(t.entry_change_24h_pct) >= 0 ? '+' : ''}${Number(t.entry_change_24h_pct).toFixed(1)}%` : '—';
      const metaCol = strat === 'short_squeeze'
        ? `<div>费率 ${frEntry}</div><div class="text-secondary">24h ${chg24}</div>`
        : `<div>24h ${chg24}</div><div class="text-secondary">费率 ${frEntry}</div>`;
      const actionBtn = t.status !== 'closed'
        ? `<button type="button" class="btn btn-outline-danger btn-xs btn-close-pa-trade" data-trade-id="${Number(t.id)}" title="按市价手动平仓">平仓</button>`
        : '<span class="text-secondary small">—</span>';
      const subTime = t.close_time ? `<div class="text-secondary">平 ${_fmtLogTime(t.close_time)}</div>` : '';
      const symLink = `<button type="button" class="btn btn-link p-0 fw-semibold anomaly-symbol-link pa-symbol-link" data-symbol="${_escapeHtml(t.symbol)}" data-trade-id="${Number(t.id)}" title="点击查看 15m K线及买卖点">${_escapeHtml(t.symbol)}<i class="fa-solid fa-chart-line ms-1" style="font-size:11px;opacity:.75;"></i></button>`;

      rowsHtml.push(`
        <tr>
          <td class="ps-3 text-secondary small font-monospace">#${Number(t.id)}</td>
          <td class="small font-monospace"><div>开 ${_fmtLogTime(t.open_time)}</div>${subTime}</td>
          <td class="fw-semibold">${symLink}</td>
          <td>${statusBadge}</td>
          <td class="small font-monospace">
            <div class="text-secondary">开 ${_fmtAnomPrice(t.entry_price)} · ${m.peakLabel} ${_fmtAnomPrice(t.peak_price)}</div>
            <div class="anomaly-live-price ${curPriceCls}">${t.status === 'closed' ? '出' : '现'} ${_fmtAnomPrice(curPrice)}</div>
          </td>
          <td class="small font-monospace">
            <div class="text-danger">SL ${_fmtAnomPrice(t.stop_loss_price)}</div>
            <div class="text-success">TP半 ${_fmtAnomPrice(t.tp_half_price)}</div>
          </td>
          <td class="small font-monospace">${metaCol}</td>
          <td class="small font-monospace">
            <div>落袋 ${Number(t.tp_half_pnl || 0) >= 0 ? '+' : ''}${Number(t.tp_half_pnl || 0).toFixed(2)}U | 浮 ${Number(t.unrealized_pnl || 0) >= 0 ? '+' : ''}${Number(t.unrealized_pnl || 0).toFixed(2)}U</div>
            <div class="text-secondary">费率 ${fundingDisplay}</div>
          </td>
          <td class="font-monospace">
            <div class="anomaly-pnl-main ${pnlCls}">${pnlStr}</div>
            <span class="anomaly-pnl-pct-badge ${tp >= 0 ? 'is-profit' : 'is-loss'}">${pnlPctStr}</span>
          </td>
          <td class="pe-3">${actionBtn}</td>
        </tr>
      `);

      cardsHtml.push(`
        <div class="anomaly-mobile-card">
          <div class="anomaly-mobile-head">
            <div class="d-flex align-items-center gap-2 flex-wrap">${symLink}${statusBadge}</div>
            <div class="d-flex align-items-center gap-2">
              <div class="text-end font-monospace">
                <div class="anomaly-pnl-main ${pnlCls}" style="font-size:15px;">${pnlStr}</div>
                <span class="anomaly-pnl-pct-badge ${tp >= 0 ? 'is-profit' : 'is-loss'}">${pnlPctStr}</span>
              </div>
              ${actionBtn}
            </div>
          </div>
          <div class="anomaly-mobile-grid">
            <div>
              <div class="anomaly-mobile-k">开仓 / ${t.status === 'closed' ? '平仓' : '现价'}</div>
              <div class="anomaly-mobile-v">${_fmtAnomPrice(t.entry_price)} → <span class="anomaly-live-price ${curPriceCls}" style="font-size:13px;">${_fmtAnomPrice(curPrice)}</span></div>
              <div class="text-secondary font-monospace" style="font-size:11px;">${m.peakLabel} ${_fmtAnomPrice(t.peak_price)}</div>
            </div>
            <div>
              <div class="anomaly-mobile-k">止损 / 出半位</div>
              <div class="anomaly-mobile-v"><span class="text-danger">SL ${_fmtAnomPrice(t.stop_loss_price)}</span></div>
              <div class="text-success font-monospace" style="font-size:11px;">TP半 ${_fmtAnomPrice(t.tp_half_price)}</div>
            </div>
            <div>
              <div class="anomaly-mobile-k">费率 / 24h</div>
              <div class="anomaly-mobile-v">${frEntry}</div>
              <div class="text-secondary font-monospace" style="font-size:11px;">24h ${chg24}</div>
            </div>
            <div>
              <div class="anomaly-mobile-k">落袋 / 浮盈</div>
              <div class="anomaly-mobile-v">落 ${Number(t.tp_half_pnl || 0) >= 0 ? '+' : ''}${Number(t.tp_half_pnl || 0).toFixed(2)} · 浮 ${Number(t.unrealized_pnl || 0) >= 0 ? '+' : ''}${Number(t.unrealized_pnl || 0).toFixed(2)}</div>
              <div class="text-secondary font-monospace" style="font-size:11px;">费 ${fundingDisplay}</div>
            </div>
          </div>
          <div class="anomaly-mobile-footer font-monospace">
            <span>#${Number(t.id)}</span>
            <span>开 ${_fmtLogTime(t.open_time)}</span>
          </div>
        </div>
      `);
    });

    if (tbody) tbody.innerHTML = rowsHtml.join('');
    if (mobileList) mobileList.innerHTML = cardsHtml.join('');
  }

  async function loadPaperAlphaSignals(strat) {
    if (strat === 'short_squeeze' && !IS_DEMO) return;
    const m = _PA_META[strat];
    if (!m) return;
    const p = m.prefix;
    const st = _paState[strat];
    const kw = (document.getElementById(`${p}SignalKeyword`)?.value || '').trim();
    const days = document.getElementById(`${p}SignalDaysFilter`)?.value ?? '7';
    const params = new URLSearchParams({
      page: String(st.page || 1),
      page_size: '20',
      days: String(days),
    });
    if (st.decisionFilter) params.set('decision', st.decisionFilter);
    if (kw) params.set('keyword', kw);
    try {
      const res = await fetch(`/api/paper-alpha/${strat}/signals?${params.toString()}`);
      if (!res.ok) return;
      const data = await res.json();
      renderPaperAlphaSignals(strat, data);
    } catch (err) {
      console.error(`[App] Load paper alpha signals (${strat}) error:`, err);
    }
  }

  function renderPaperAlphaSignals(strat, data) {
    const m = _PA_META[strat];
    if (!m || !data) return;
    const p = m.prefix;
    const items = Array.isArray(data.items) ? data.items : [];
    const total = Number(data.total || 0);
    const page = Number(data.page || 1);
    const pageSize = Number(data.page_size || 20);
    const totalPages = Math.max(1, Math.ceil(total / pageSize));

    const cntEl = document.getElementById(`${p}SignalCount`);
    if (cntEl) cntEl.textContent = `共 ${total} 条`;
    const infoEl = document.getElementById(`${p}SignalsPageInfo`);
    if (infoEl) infoEl.textContent = `第 ${page} / ${totalPages} 页 · 共 ${total} 条 · 每页 ${pageSize} 条`;

    const tbody = document.getElementById(`${p}SignalsTableBody`);
    const mobileList = document.getElementById(`${p}SignalsMobileList`);
    if (items.length === 0) {
      const empty = '暂无候选扫描记录（可点击右上角「立即扫描」手动触发）';
      if (tbody) tbody.innerHTML = `<tr><td colspan="8" class="text-center text-secondary py-4">${empty}</td></tr>`;
      if (mobileList) mobileList.innerHTML = `<div class="text-center text-secondary py-4 small">${empty}</div>`;
    } else {
      const decBadgeMap = {
        opened: '<span class="badge bg-success-subtle text-success">已开仓</span>',
        watching: '<span class="badge bg-info-subtle text-info">观察中</span>',
        filtered: '<span class="badge bg-secondary-subtle text-secondary">已过滤</span>',
      };
      const rows = [];
      const cards = [];
      items.forEach(s => {
        const decBadge = decBadgeMap[s.decision] || `<span class="badge bg-secondary">${_escapeHtml(s.decision)}</span>`;
        const frStr = s.funding_pct !== null && s.funding_pct !== undefined
          ? `${Number(s.funding_pct) >= 0 ? '+' : ''}${Number(s.funding_pct).toFixed(3)}%` : '—';
        const chgStr = s.change_24h_pct !== null && s.change_24h_pct !== undefined
          ? `${Number(s.change_24h_pct) >= 0 ? '+' : ''}${Number(s.change_24h_pct).toFixed(1)}%` : '—';
        const oiStr = s.oi_change_pct !== null && s.oi_change_pct !== undefined
          ? `OI ${Number(s.oi_change_pct) >= 0 ? '+' : ''}${Number(s.oi_change_pct).toFixed(1)}%` : 'OI —';
        const col6 = strat === 'short_squeeze'
          ? `<div class="text-warning fw-semibold">${frStr}</div><div class="text-secondary">距结算 ${s.next_settle_mins != null ? Number(s.next_settle_mins).toFixed(0) + 'm' : '—'}</div>`
          : `<div class="text-success fw-semibold">${chgStr}</div><div class="text-secondary">回撤 ${s.pullback_pct != null ? Number(s.pullback_pct).toFixed(1) + '%' : '—'}</div>`;
        const col7 = strat === 'short_squeeze'
          ? `<div>24h ${chgStr}</div><div class="text-secondary">${oiStr}</div>`
          : `<div>费率 ${frStr}</div><div class="text-secondary">${oiStr}</div>`;

        rows.push(`
          <tr>
            <td class="ps-3 text-secondary small font-monospace">#${Number(s.id)}</td>
            <td class="small font-monospace">${_fmtLogTime(s.created_at)}</td>
            <td class="fw-semibold">${_escapeHtml(s.symbol)}</td>
            <td>${decBadge}</td>
            <td class="small font-monospace">${_fmtAnomPrice(s.price)}</td>
            <td class="small font-monospace">${col6}</td>
            <td class="small font-monospace">${col7}</td>
            <td class="pe-3 small">${_escapeHtml(s.reason || '—')}</td>
          </tr>
        `);
        cards.push(`
          <div class="anomaly-mobile-card">
            <div class="anomaly-mobile-head">
              <div class="d-flex align-items-center gap-2"><span class="fw-semibold">${_escapeHtml(s.symbol)}</span>${decBadge}</div>
              <span class="small font-monospace">${_fmtAnomPrice(s.price)}</span>
            </div>
            <div class="small text-secondary mb-1 font-monospace">费率 ${frStr} · 24h ${chgStr} · ${oiStr}</div>
            <div class="small">${_escapeHtml(s.reason || '—')}</div>
            <div class="anomaly-mobile-footer font-monospace"><span>#${Number(s.id)}</span><span>${_fmtLogTime(s.created_at)}</span></div>
          </div>
        `);
      });
      if (tbody) tbody.innerHTML = rows.join('');
      if (mobileList) mobileList.innerHTML = cards.join('');
    }

    const pager = document.getElementById(`${p}SignalsPagination`);
    if (pager && typeof window.renderTablePagination === 'function') {
      window.renderTablePagination({
        infoEl,
        ulEl: pager,
        page,
        totalPages,
        pageSize,
        total,
        onPageChange: (nextPage) => {
          _paState[strat].page = nextPage;
          loadPaperAlphaSignals(strat);
        },
      });
    }
  }

  // ─── Unified Strategy Trade Archives (anomaly / short_squeeze / blowoff_short) ───
  const _STRAT_ARCHIVE_CFG = {
    anomaly: {
      label: '异动自动交易',
      btnArchiveId: 'btnArchiveAnomalyTrades',
      btnViewId: 'btnViewAnomalyArchives',
      badgeId: 'anomalyArchiveCountBadge',
      klineTf: '5m',
      getMode: () => APP_ENV,
      getTrades: () => state.anomalyTrades || [],
      getLastData: () => state.anomalyTradesLastData || null,
      reload: () => loadAnomalyTrades(),
    },
    short_squeeze: {
      label: '负费率逼空',
      btnArchiveId: 'btnArchiveSqTrades',
      btnViewId: 'btnViewSqArchives',
      badgeId: 'sqArchiveCountBadge',
      klineTf: '15m',
      getMode: () => 'paper',
      getTrades: () => _paState.short_squeeze?.trades || [],
      getLastData: () => _paState.short_squeeze?.lastTradesData || null,
      reload: () => loadPaperAlphaTrades('short_squeeze'),
    },
    blowoff_short: {
      label: '妖币衰竭做空',
      btnArchiveId: 'btnArchiveBoTrades',
      btnViewId: 'btnViewBoArchives',
      badgeId: 'boArchiveCountBadge',
      klineTf: '15m',
      getMode: () => APP_ENV,
      getTrades: () => _paState.blowoff_short?.trades || [],
      getLastData: () => _paState.blowoff_short?.lastTradesData || null,
      reload: () => loadPaperAlphaTrades('blowoff_short'),
    },
  };
  let _activeArchiveScope = 'anomaly';
  let _activeArchiveDetailTrades = [];

  async function refreshStrategyArchiveCount(scope) {
    const cfg = _STRAT_ARCHIVE_CFG[scope];
    if (!cfg) return;
    try {
      const res = await fetch(`/api/strategy-archives?scope=${encodeURIComponent(scope)}&mode=${encodeURIComponent(cfg.getMode())}`);
      if (!res.ok) return;
      const list = await res.json();
      const badge = document.getElementById(cfg.badgeId);
      if (badge) badge.textContent = String(Array.isArray(list) ? list.length : 0);
    } catch { /* ignore */ }
  }

  function setupStrategyArchivesUI() {
    Object.entries(_STRAT_ARCHIVE_CFG).forEach(([scope, cfg]) => {
      const btnArc = document.getElementById(cfg.btnArchiveId);
      if (btnArc) {
        btnArc.addEventListener('click', () => openStrategyArchiveConfirm(scope));
      }
      const btnView = document.getElementById(cfg.btnViewId);
      if (btnView) {
        btnView.addEventListener('click', () => openStrategyArchivesModal(scope));
      }
    });

    const btnConfirm = document.getElementById('btnConfirmStratArchive');
    if (btnConfirm) {
      btnConfirm.addEventListener('click', async () => {
        const scope = _activeArchiveScope;
        const cfg = _STRAT_ARCHIVE_CFG[scope];
        if (!cfg) return;
        const titleInput = document.getElementById('stratArchiveTitleInput');
        const title = (titleInput?.value || '').trim();
        btnConfirm.disabled = true;
        try {
          const res = await fetch('/api/strategy-archives', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ scope, mode: cfg.getMode(), title }),
          });
          if (!res.ok) {
            const err = await res.json().catch(() => ({}));
            alert('❌ 存档失败：' + (err.detail || `HTTP ${res.status}`));
            return;
          }
          const modalEl = document.getElementById('strategyArchiveConfirmModal');
          if (modalEl) bootstrap.Modal.getOrCreateInstance(modalEl).hide();
          if (titleInput) titleInput.value = '';
          cfg.reload();
          refreshStrategyArchiveCount(scope);
        } catch (err) {
          alert('❌ 存档请求异常：' + (err.message || err));
        } finally {
          btnConfirm.disabled = false;
        }
      });
    }

    const archTbody = document.getElementById('stratArchivesTableBody');
    if (archTbody) {
      archTbody.addEventListener('click', async (e) => {
        const viewBtn = e.target.closest('.btn-view-strat-archive');
        if (viewBtn) {
          const aid = Number(viewBtn.getAttribute('data-archive-id') || 0);
          if (aid) loadStrategyArchiveDetail(aid);
          return;
        }
        const delBtn = e.target.closest('.btn-del-strat-archive');
        if (delBtn) {
          const aid = Number(delBtn.getAttribute('data-archive-id') || 0);
          const cfg = _STRAT_ARCHIVE_CFG[_activeArchiveScope];
          if (!aid || !cfg || !confirm(`确定删除存档 #${aid} 及其包含的历史交易明细吗？`)) return;
          delBtn.disabled = true;
          try {
            const url = `/api/strategy-archives/${aid}?scope=${encodeURIComponent(_activeArchiveScope)}&mode=${encodeURIComponent(cfg.getMode())}&confirm=true`;
            const res = await fetch(url, { method: 'DELETE' });
            if (res.ok) {
              const wrap = document.getElementById('stratArchiveDetailWrap');
              if (wrap) wrap.style.display = 'none';
              openStrategyArchivesModal(_activeArchiveScope);
              refreshStrategyArchiveCount(_activeArchiveScope);
            } else {
              const err = await res.json().catch(() => ({}));
              alert('❌ 删除存档失败：' + (err.detail || `HTTP ${res.status}`));
            }
          } catch (err) {
            alert('❌ 删除存档请求异常：' + (err.message || err));
          } finally {
            delBtn.disabled = false;
          }
        }
      });
    }

    const detBody = document.getElementById('stratArchiveDetailBody');
    if (detBody) {
      detBody.addEventListener('click', (e) => {
        const symBtn = e.target.closest('.archive-sym-kline-btn');
        if (!symBtn || typeof TradeKlineModal === 'undefined') return;
        const sym = symBtn.getAttribute('data-symbol');
        const cfg = _STRAT_ARCHIVE_CFG[_activeArchiveScope];
        if (!sym || !cfg) return;
        const modalTrades = (_activeArchiveDetailTrades || []).map(t => ({
          symbol: t.symbol,
          direction: t.direction || 'long',
          open_time: t.open_time,
          entry_price: t.entry_price,
          close_time: t.close_time,
          exit_price: t.exit_price,
          pnl: t.realized_pnl,
          close_reason: t.close_reason,
        }));
        TradeKlineModal.open({
          title: `${cfg.label}存档 · ${sym} K线买卖点`,
          symbol: sym,
          timeframe: cfg.klineTf,
          trades: modalTrades,
        });
      });
    }
  }

  function openStrategyArchiveConfirm(scope) {
    _activeArchiveScope = scope;
    const cfg = _STRAT_ARCHIVE_CFG[scope];
    if (!cfg) return;
    const titleInput = document.getElementById('stratArchiveTitleInput');
    if (titleInput) titleInput.value = '';
    const snap = cfg.getLastData ? cfg.getLastData() : null;
    const closedCount = snap && snap.closed_count !== undefined
      ? Number(snap.closed_count || 0)
      : (cfg.getTrades() || []).filter(t => t.status === 'closed').length;
    const titleEl = document.getElementById('stratArchiveConfirmTitle');
    const sumEl = document.getElementById('stratArchiveConfirmSummary');
    const btnConfirm = document.getElementById('btnConfirmStratArchive');
    if (titleEl) titleEl.textContent = `${cfg.label} · 存档确认`;
    if (closedCount === 0) {
      if (sumEl) sumEl.innerHTML = '<div class="alert alert-warning py-2 mb-0">当前没有可归档的「已平仓」记录（持仓中的记录会保留在当前列表）。</div>';
      if (btnConfirm) btnConfirm.disabled = true;
    } else {
      const wr = snap && snap.win_rate !== undefined
        ? Number(snap.win_rate || 0).toFixed(1)
        : '0.0';
      const realized = snap && snap.closed_realized_pnl !== undefined
        ? Number(snap.closed_realized_pnl || 0)
        : (snap && snap.realized_pnl !== undefined
          ? Number(snap.realized_pnl || 0)
          : (cfg.getTrades() || []).filter(t => t.status === 'closed').reduce((acc, t) => acc + Number(t.realized_pnl || 0), 0));
      const cls = realized >= 0 ? 'text-success' : 'text-danger';
      if (sumEl) {
        sumEl.innerHTML = `即将归档 <strong>${closedCount}</strong> 笔已平仓记录 · 胜率 <strong>${wr}%</strong> · 已实现盈亏 <strong class="${cls}">${realized >= 0 ? '+' : ''}${realized.toFixed(2)} U</strong>`;
      }
      if (btnConfirm) btnConfirm.disabled = false;
    }
    const modalEl = document.getElementById('strategyArchiveConfirmModal');
    if (modalEl) bootstrap.Modal.getOrCreateInstance(modalEl).show();
  }

  async function openStrategyArchivesModal(scope) {
    _activeArchiveScope = scope;
    const cfg = _STRAT_ARCHIVE_CFG[scope];
    if (!cfg) return;
    const titleEl = document.getElementById('stratArchivesModalTitle');
    const cntEl = document.getElementById('stratArchivesCount');
    const tbody = document.getElementById('stratArchivesTableBody');
    const wrap = document.getElementById('stratArchiveDetailWrap');
    if (titleEl) titleEl.textContent = `${cfg.label} · 历史存档记录`;
    if (wrap) wrap.style.display = 'none';
    if (tbody) tbody.innerHTML = '<tr><td colspan="8" class="text-center text-secondary py-3">加载中...</td></tr>';

    const modalEl = document.getElementById('strategyArchivesModal');
    if (modalEl) bootstrap.Modal.getOrCreateInstance(modalEl).show();

    try {
      const res = await fetch(`/api/strategy-archives?scope=${encodeURIComponent(scope)}&mode=${encodeURIComponent(cfg.getMode())}`);
      const list = res.ok ? await res.json() : [];
      if (cntEl) cntEl.textContent = `共 ${list.length} 个存档`;
      const badge = document.getElementById(cfg.badgeId);
      if (badge) badge.textContent = String(list.length);
      if (!list.length) {
        if (tbody) tbody.innerHTML = '<tr><td colspan="8" class="text-center text-secondary py-4">暂无历史存档</td></tr>';
        return;
      }
      if (tbody) {
        tbody.innerHTML = list.map(a => {
          const pnl = Number(a.total_pnl || 0);
          const pnlCls = pnl >= 0 ? 'text-success' : 'text-danger';
          return `
            <tr>
              <td class="ps-2 font-monospace text-secondary small">#${Number(a.id)}</td>
              <td class="fw-semibold small">${_escapeHtml(a.title)}</td>
              <td class="font-monospace small">${_fmtLogTime(a.created_at)}</td>
              <td class="font-monospace small">${Number(a.total_trades)} 笔</td>
              <td class="font-monospace small">${Number(a.win_rate || 0).toFixed(1)}%</td>
              <td class="font-monospace fw-semibold ${pnlCls}">${pnl >= 0 ? '+' : ''}${pnl.toFixed(2)} U</td>
              <td class="font-monospace small text-secondary">${Number(a.total_funding || 0).toFixed(2)} U</td>
              <td class="pe-2 text-end">
                <button type="button" class="btn btn-outline-primary btn-xs btn-view-strat-archive me-1" data-archive-id="${Number(a.id)}">明细</button>
                <button type="button" class="btn btn-outline-danger btn-xs btn-del-strat-archive" data-archive-id="${Number(a.id)}">删除</button>
              </td>
            </tr>
          `;
        }).join('');
      }
    } catch (err) {
      if (tbody) tbody.innerHTML = `<tr><td colspan="8" class="text-center text-danger py-3">加载失败：${_escapeHtml(err.message || err)}</td></tr>`;
    }
  }

  async function loadStrategyArchiveDetail(archiveId) {
    const wrap = document.getElementById('stratArchiveDetailWrap');
    const titleEl = document.getElementById('stratArchiveDetailTitle');
    const metaEl = document.getElementById('stratArchiveDetailMeta');
    const tbody = document.getElementById('stratArchiveDetailBody');
    if (wrap) wrap.style.display = '';
    if (tbody) tbody.innerHTML = '<tr><td colspan="6" class="text-center text-secondary py-3">加载明细...</td></tr>';
    try {
      const cfg = _STRAT_ARCHIVE_CFG[_activeArchiveScope];
      const q = cfg ? `?scope=${encodeURIComponent(_activeArchiveScope)}&mode=${encodeURIComponent(cfg.getMode())}` : '';
      const res = await fetch(`/api/strategy-archives/${archiveId}${q}`);
      if (!res.ok) return;
      const data = await res.json();
      _activeArchiveDetailTrades = Array.isArray(data.trades) ? data.trades : [];
      if (titleEl) titleEl.textContent = `#${data.id} ${data.title}`;
      const pnl = Number(data.total_pnl || 0);
      if (metaEl) metaEl.textContent = `${data.total_trades} 笔 · 胜率 ${Number(data.win_rate || 0).toFixed(1)}% · 总盈亏 ${pnl >= 0 ? '+' : ''}${pnl.toFixed(2)} U`;
      if (tbody) {
        tbody.innerHTML = _activeArchiveDetailTrades.map(t => {
          const tp = Number(t.realized_pnl || 0);
          const pnlCls = tp >= 0 ? 'text-success' : 'text-danger';
          const dirBadge = t.direction === 'short'
            ? '<span class="badge bg-danger-subtle text-danger me-1">空</span>'
            : '<span class="badge bg-success-subtle text-success me-1">多</span>';
          return `
            <tr>
              <td class="ps-2 font-monospace small text-secondary">#${Number(t.id)}</td>
              <td><button type="button" class="btn btn-link p-0 fw-semibold small archive-sym-kline-btn" data-symbol="${_escapeHtml(t.symbol)}">${_escapeHtml(t.symbol)} <i class="fa-solid fa-chart-line" style="font-size:10px;"></i></button></td>
              <td class="small">${dirBadge}<span class="text-secondary">${_escapeHtml(t.close_reason || 'closed')}</span></td>
              <td class="font-monospace small"><div>开 ${_fmtLogTime(t.open_time)}</div><div class="text-secondary">平 ${_fmtLogTime(t.close_time)}</div></td>
              <td class="font-monospace small">${_fmtAnomPrice(t.entry_price)} → ${_fmtAnomPrice(t.exit_price)}</td>
              <td class="font-monospace fw-semibold ${pnlCls}">${tp >= 0 ? '+' : ''}${tp.toFixed(2)} U</td>
            </tr>
          `;
        }).join('');
      }
    } catch { /* ignore */ }
  }

  // ─── System Logs (persistent homepage logs with pagination + keyword filter) ─
  let _sysLogsRefreshTimer = null;
  function _scheduleSystemLogsRefresh() {
    const parentPane = document.getElementById('tabLogs');
    const pane = document.getElementById('tabSystemLogs');
    if (!parentPane || !parentPane.classList.contains('active')) return;
    if (!pane || !pane.classList.contains('active')) return;
    clearTimeout(_sysLogsRefreshTimer);
    _sysLogsRefreshTimer = setTimeout(() => loadSystemLogs(), 250);
  }

  async function hydrateHomepageLogBox() {
    const box = document.getElementById('logBox');
    if (!box || box.children.length > 0) return;
    try {
      const res = await fetch(`/api/system-logs?mode=${APP_ENV}&page=1&page_size=25`);
      if (!res.ok) return;
      const data = await res.json();
      const items = Array.isArray(data?.items) ? data.items.slice().reverse() : [];
      items.forEach(item => {
        const line = document.createElement('div');
        const lvl = String(item.level || 'info').replace(/[^a-z0-9_-]/gi, '');
        const timeText = _fmtLogTime(item.created_at).slice(6); // HH:MM:SS
        line.className = 'log-line ' + lvl;
        line.innerHTML = `<span class="text-secondary">[${_escapeHtml(timeText)}]</span> ${_escapeHtml(item.message)}`;
        box.appendChild(line);
      });
      box.scrollTop = box.scrollHeight;
    } catch (err) {
      console.warn('[App] Hydrate homepage logBox error:', err);
    }
  }

  async function loadSystemLogs() {
    try {
      let url = `/api/system-logs?mode=${APP_ENV}&page=${state.sysLogsPage}&page_size=${state.sysLogsPageSize}`;
      if (state.sysLogsLevelFilter) {
        url += `&level=${encodeURIComponent(state.sysLogsLevelFilter)}`;
      }
      if (state.sysLogsKeyword) {
        url += `&keyword=${encodeURIComponent(state.sysLogsKeyword)}`;
      }
      const res = await fetch(url);
      if (!res.ok) return;
      const data = await res.json();
      const items = Array.isArray(data?.items) ? data.items : [];
      state.sysLogs = items;
      state.sysLogsTotal = data?.total ?? items.length;
      state.sysLogsPage = data?.page ?? state.sysLogsPage;
      state.sysLogsTotalPages = data?.total_pages ?? 1;
      renderSystemLogs(state.sysLogs);
      renderSystemLogsPagination();
    } catch (err) {
      console.warn('[App] Load system logs error:', err);
    }
  }

  function goToSystemLogsPage(page) {
    const target = Math.max(1, Math.min(page, state.sysLogsTotalPages || 1));
    if (target === state.sysLogsPage) return;
    state.sysLogsPage = target;
    loadSystemLogs();
  }

  function renderSystemLogsPagination() {
    if (typeof window.renderTablePagination === 'function') {
      window.renderTablePagination({
        infoEl: document.getElementById('sysLogsPageInfo'),
        ulEl: document.getElementById('sysLogsPagination'),
        page: state.sysLogsPage || 1,
        totalPages: state.sysLogsTotalPages || 1,
        pageSize: state.sysLogsPageSize,
        total: state.sysLogsTotal ?? 0,
        onPageChange: goToSystemLogsPage
      });
    }
  }

  function _highlightKeyword(text, kw) {
    const escaped = _escapeHtml(text);
    if (!kw) return escaped;
    const escapedKw = _escapeHtml(kw).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    return escaped.replace(new RegExp(`(${escapedKw})`, 'gi'), '<mark class="px-1 rounded">$1</mark>');
  }

  function renderSystemLogs(logs) {
    const tbody = document.getElementById('sysLogsTableBody');
    const countEl = document.getElementById('sysLogCount');
    if (countEl) countEl.textContent = `共 ${state.sysLogsTotal ?? (logs || []).length} 条`;
    if (!tbody) return;

    if (!logs || logs.length === 0) {
      tbody.innerHTML = '<tr><td colspan="5" class="text-center text-secondary py-4">暂无系统日志</td></tr>';
      return;
    }

    const levelMeta = {
      info:    { label: '信息', cls: 'bg-info-subtle text-info border border-info-subtle' },
      success: { label: '成功', cls: 'bg-success-subtle text-success border border-success-subtle' },
      warning: { label: '警告', cls: 'bg-warning-subtle text-warning border border-warning-subtle' },
      error:   { label: '错误', cls: 'bg-danger-subtle text-danger border border-danger-subtle' }
    };
    const kw = state.sysLogsKeyword || '';

    tbody.innerHTML = logs.map(log => {
      const meta = levelMeta[log.level] || levelMeta.info;
      const symHtml = log.symbol
        ? `<span class="fw-semibold">${_highlightKeyword(log.symbol, kw)}</span>`
        : '<span class="text-secondary">—</span>';
      return `
        <tr>
          <td class="ps-3 py-3 text-secondary">#${Number(log.id) || 0}</td>
          <td class="py-3 text-secondary font-monospace small">${_fmtLogTime(log.created_at)}</td>
          <td class="py-3"><span class="badge ${meta.cls}">${meta.label}</span></td>
          <td class="py-3">${symHtml}</td>
          <td class="pe-3 py-3 font-monospace small">${_highlightKeyword(log.message, kw)}</td>
        </tr>
      `;
    }).join('');
  }

  async function clearSystemLogs() {
    if (!confirm('确定清空所有系统日志吗？此操作不可撤销。')) return;
    try {
      const res = await fetch(`/api/system-logs/clear?mode=${APP_ENV}`, { method: 'POST' });
      if (res.ok) {
        state.sysLogsPage = 1;
        loadSystemLogs();
        const box = document.getElementById('logBox');
        if (box) box.innerHTML = '';
      }
    } catch (err) {
      console.error('[App] Clear system logs error:', err);
    }
  }

  function _fmtTradeTime(isoStr) {
    if (!isoStr) return '—';
    const s = String(isoStr).trim();
    // Backend stores UTC timestamps (sometimes naive); ensure 'Z' so browser converts to local time
    const normalized = (s.includes('Z') || s.includes('+')) ? s : (s.replace(' ', 'T') + 'Z');
    const d = new Date(normalized);
    if (isNaN(d.getTime())) return s.replace('T', ' ').slice(5, 16);
    const pad = (n) => String(n).padStart(2, '0');
    return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }

  function _renderCloseReasonBadge(closeReason) {
    const reasonMap = {
      stop_loss:        '<span class="badge bg-danger-subtle text-danger border border-danger-subtle">初始止损</span>',
      profit_lock_stop: '<span class="badge bg-success-subtle text-success border border-success-subtle">阶梯锁盈</span>',
      trailing_stop:    '<span class="badge bg-success-subtle text-success border border-success-subtle">移动止损</span>',
      ma7_ma25_cross:   '<span class="badge bg-info-subtle text-info border border-info-subtle">MA7/25交叉</span>',
      ma7_trailing:     '<span class="badge bg-success-subtle text-success border border-success-subtle">MA7 止盈</span>',
      ma25_trailing:    '<span class="badge bg-success-subtle text-success border border-success-subtle">MA25 止盈</span>',
      ma60_trailing:    '<span class="badge bg-success-subtle text-success border border-success-subtle">MA60 止盈</span>',
      htf_ma25_trailing:'<span class="badge bg-success-subtle text-success border border-success-subtle">大周期MA25止盈</span>',
      htf_ma60_trailing:'<span class="badge bg-success-subtle text-success border border-success-subtle">大周期MA60止盈</span>',
      ma60_cross:       '<span class="badge bg-warning-subtle text-warning border border-warning-subtle">MA60 穿线</span>',
      take_profit:      '<span class="badge bg-success-subtle text-success border border-success-subtle">目标止盈</span>',
      exchange_closed:  '<span class="badge bg-warning-subtle text-warning border border-warning-subtle">交易所平仓</span>',
      archived:         '<span class="badge bg-primary-subtle text-primary border border-primary-subtle">存档结算</span>',
      manual:           '<span class="badge el-tag-paper">手动平仓</span>',
      time_stop:        '<span class="badge el-tag-paper">超时平仓</span>',
    };
    return reasonMap[closeReason] || (closeReason ? `<span class="badge el-tag-paper">${_escapeHtml(closeReason)}</span>` : '<span class="text-secondary">—</span>');
  }

  function renderTradesTable(trades) {
    const tbody = document.getElementById('tradesTableBody');
    if (!tbody) return;
    tbody.innerHTML = '';

    if (!trades || trades.length === 0) {
      tbody.innerHTML = '<tr><td colspan="14" class="text-center text-secondary py-4">暂无交易记录</td></tr>';
      return;
    }

    trades.forEach(t => {
      const tr = document.createElement('tr');
      tr.style.cursor = 'pointer';
      tr.addEventListener('click', (e) => {
        // avoid trigger when clicking action buttons
        if (e.target.tagName === 'BUTTON' || e.target.closest('button')) return;
        highlightTrade(t.id);
      });

      const isLong = (t.direction || '').toLowerCase() === 'long';
      const dirBadge = isLong
        ? '<span class="badge bg-success-subtle text-success border border-success-subtle">多</span>'
        : '<span class="badge bg-danger-subtle text-danger border border-danger-subtle">空</span>';

      let statusBadge = '<span class="badge bg-secondary">未知</span>';
      if (t.status === 'open') {
        statusBadge = '<span class="badge bg-primary">持仓中</span>';
      } else if (t.status === 'closed') {
        statusBadge = '<span class="badge bg-success">已平仓</span>';
      } else if (t.status === 'stopped') {
        statusBadge = '<span class="badge bg-danger">止损平仓</span>';
      }

      let pnlText = '—';
      if (t.status === 'open') {
        const curPrice = (state.prices && state.prices[t.symbol]) || (t.symbol === state.currentSymbol ? state.currentPrice : null);
        if (curPrice && t.entry_price && t.quantity) {
          const isLong = (t.direction || '').toLowerCase() === 'long';
          const diff = isLong ? (curPrice - t.entry_price) : (t.entry_price - curPrice);
          const unrealizedPnl = diff * t.quantity;
          const unrealizedPct = (unrealizedPnl / (t.entry_price * t.quantity)) * 100;
          const sign = unrealizedPnl >= 0 ? '+' : '';
          const color = unrealizedPnl >= 0 ? 'text-success' : 'text-danger';
          pnlText = `<span class="${color} fw-bold open-pnl-cell" data-trade-id="${t.id}" data-symbol="${t.symbol}" data-dir="${t.direction}" data-entry="${t.entry_price}" data-qty="${t.quantity}">${sign}$${unrealizedPnl.toFixed(2)} (${sign}${unrealizedPct.toFixed(1)}%)</span> <span class="badge bg-primary-subtle text-primary border border-primary-subtle ms-1" style="font-size:10px;">持仓浮动</span>`;
        } else {
          pnlText = `<span class="text-secondary open-pnl-cell" data-trade-id="${t.id}" data-symbol="${t.symbol}" data-dir="${t.direction}" data-entry="${t.entry_price}" data-qty="${t.quantity}">浮动中...</span> <span class="badge bg-primary-subtle text-primary border border-primary-subtle ms-1" style="font-size:10px;">持仓浮动</span>`;
        }
      } else if (t.pnl !== null && t.pnl !== undefined) {
        const sign = t.pnl >= 0 ? '+' : '';
        const color = t.pnl >= 0 ? 'text-success' : 'text-danger';
        const pct = t.pnl_pct !== null && t.pnl_pct !== undefined ? ` (${t.pnl_pct >= 0 ? '+' : ''}${t.pnl_pct.toFixed(2)}%)` : '';
        pnlText = `<span class="${color} fw-bold">${sign}$${t.pnl.toFixed(2)}${pct}</span>`;
      }

      const stratShort = _strategyShortLabel(t.strategy_mode);
      const typeBadge = t.is_paper
        ? `<span class="badge el-tag-paper" title="模拟策略: ${stratShort}">模拟·${stratShort}</span>`
        : `<span class="badge bg-danger-subtle text-danger border border-danger-subtle" title="实盘策略: ${stratShort}">实盘·${stratShort}</span>`;

      const reasonBadge = t.status === 'open'
        ? '<span class="text-secondary">—</span>'
        : _renderCloseReasonBadge(t.close_reason);

      const openTimeStr = _fmtTradeTime(t.open_time);
      const closeTimeStr = t.status === 'open' ? '—' : _fmtTradeTime(t.close_time);
      const safeSym = _escapeHtml(t.symbol);
      const safeStatus = _escapeHtml(t.status);
      const idNum = Number(t.id) || 0;

      // Action column
      let actionBtn = `
        <button class="btn btn-xs btn-outline-secondary" onclick="AppController.highlightTrade(${idNum})" title="定位到图表">
          <i class="fa-solid fa-crosshairs"></i>
        </button>
        <button class="btn btn-xs btn-outline-danger ms-1" onclick="AppController.deleteTrade(${idNum}, '${safeStatus}')" title="删除记录">
          <i class="fa-solid fa-trash-can"></i>
        </button>
      `;
      if (t.status === 'open') {
        actionBtn = `
          <button class="btn btn-xs btn-danger me-1" onclick="AppController.closeTrade(${idNum})" title="平仓">
            平仓
          </button>
          ${actionBtn}
        `;
      }

      tr.innerHTML = `
        <td><span class="text-secondary small">#${idNum}</span></td>
        <td><strong>${safeSym}</strong></td>
        <td>${dirBadge}</td>
        <td>${t.entry_price != null ? _fmtPx(t.entry_price) : '—'}</td>
        <td>${t.exit_price ? _fmtPx(t.exit_price) : '—'}</td>
        <td class="text-secondary small">${t.stop_loss != null ? _fmtPx(t.stop_loss) : '—'}</td>
        <td class="text-secondary small">${(t.take_profit && Math.abs(t.take_profit - t.entry_price) > 1e-8) ? _fmtPx(t.take_profit) : 'MA25追踪'}</td>
        <td>${pnlText}</td>
        <td>${statusBadge}</td>
        <td class="small text-secondary">${openTimeStr}</td>
        <td class="small text-secondary">${closeTimeStr}</td>
        <td>${reasonBadge}</td>
        <td>${typeBadge}</td>
        <td class="text-end text-nowrap">${actionBtn}</td>
      `;
      tbody.appendChild(tr);
    });
  }

  function updateOpenTradesPnl(symbol, price) {
    if (!symbol || !price) return;
    const cells = document.querySelectorAll(`.open-pnl-cell[data-symbol="${symbol}"]`);
    cells.forEach(el => {
      const entry = parseFloat(el.getAttribute('data-entry'));
      const qty = parseFloat(el.getAttribute('data-qty'));
      const dir = (el.getAttribute('data-dir') || '').toLowerCase();
      if (!isNaN(entry) && !isNaN(qty) && entry > 0 && qty > 0) {
        const isLong = dir === 'long';
        const diff = isLong ? (price - entry) : (entry - price);
        const unrealizedPnl = diff * qty;
        const unrealizedPct = (unrealizedPnl / (entry * qty)) * 100;
        const sign = unrealizedPnl >= 0 ? '+' : '';
        const color = unrealizedPnl >= 0 ? 'text-success' : 'text-danger';
        el.className = `${color} fw-bold open-pnl-cell`;
        el.textContent = `${sign}$${unrealizedPnl.toFixed(2)} (${sign}${unrealizedPct.toFixed(1)}%)`;
      }
    });
  }

  function appendLog(msg, level = 'info') {
    const box = document.getElementById('logBox');
    if (!box) return;
    const time = new Date().toTimeString().split(' ')[0];
    const line = document.createElement('div');
    line.className = 'log-line ' + String(level || 'info').replace(/[^a-z0-9_-]/gi, '');
    line.innerHTML = `<span class="text-secondary">[${time}]</span> ${_escapeHtml(msg)}`;
    box.appendChild(line);

    // Keep max 100 lines
    while (box.children.length > 100) {
      box.removeChild(box.firstChild);
    }
    box.scrollTop = box.scrollHeight;
    _scheduleSystemLogsRefresh();
  }

  // ─── Binance Official Realtime Kline WebSocket ─────────────────────
  let binanceWs = null;
  let currentBinanceStream = null;
  let binanceReconnectTimer = null;
  let binanceWsUseSpotFallback = false;

  function connectBinanceStream(symbol, timeframe) {
    if (!symbol) return;
    const cleanSym = symbol.replace('/', '').replace(':USDT', '').toLowerCase();
    const streamName = `${cleanSym}@kline_${timeframe || '1m'}`;

    if (binanceWs && currentBinanceStream === streamName && binanceWs.readyState === WebSocket.OPEN) {
      return;
    }

    if (binanceWs) {
      try {
        binanceWs.onclose = null;
        binanceWs.onerror = null;
        binanceWs.close();
      } catch (_) {}
      binanceWs = null;
    }
    clearTimeout(binanceReconnectTimer);

    currentBinanceStream = streamName;
    const wsUrl = binanceWsUseSpotFallback
      ? `wss://stream.binance.com:9443/ws/${streamName}`
      : `wss://fstream.binance.com/ws/${streamName}`;
    console.log(`[Binance WS] Connecting real-time stream: ${wsUrl}`);

    try {
      binanceWs = new WebSocket(wsUrl);

      binanceWs.onopen = () => {
        if (!binanceWsUseSpotFallback) {
          console.log(`[Binance WS] ✅ Connected to official Futures live stream: ${streamName}`);
        } else {
          console.log(`[Binance WS] ⚠️ Connected to fallback stream: ${streamName}`);
          binanceWsUseSpotFallback = false;
        }
      };

      binanceWs.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data);
          if (msg && msg.e === 'kline' && msg.k) {
            const k = msg.k;
            const candle = {
              time: k.t,
              open: parseFloat(k.o),
              high: parseFloat(k.h),
              low: parseFloat(k.l),
              close: parseFloat(k.c),
              volume: parseFloat(k.v),
              isClosed: k.x,
            };

            // 1. Update current price display immediately
            updateCurrentPrice(candle.close);

            // 2. Update sidebar price if matching
            if (typeof SettingsManager !== 'undefined' && SettingsManager.updateSymbolPrice) {
              SettingsManager.updateSymbolPrice(state.currentSymbol, candle.close);
            }

            // 3. Update indicators (MA7 / MA25 / MA60 / Direction badge)
            updateIndicatorsFromLastBar(candle.close);

            // 4. Update live chart bar incrementally
            if (typeof ChartManager !== 'undefined') {
              ChartManager.appendCandle(candle);
            }
          }
        } catch (err) {
          console.warn('[Binance WS] Parse error:', err);
        }
      };

      binanceWs.onerror = (err) => {
        console.warn(`[Binance WS] Stream error (${streamName}), switching endpoint on retry...`, err);
        binanceWsUseSpotFallback = !binanceWsUseSpotFallback;
        try {
          binanceWs.close();
        } catch (_) {}
      };

      binanceWs.onclose = () => {
        console.log(`[Binance WS] Stream closed (${streamName}). Reconnecting in 3s...`);
        clearTimeout(binanceReconnectTimer);
        binanceReconnectTimer = setTimeout(() => {
          connectBinanceStream(state.currentSymbol, state.currentTimeframe);
        }, 3000);
      };
    } catch (e) {
      console.warn('[Binance WS] Connection failed:', e);
    }
  }

  function updateIndicatorsFromLastBar(liveClose) {
    if (!state.klinesData || state.klinesData.length < 7) return;
    const closes = state.klinesData.map(k => Array.isArray(k) ? +k[4] : +(k.close ?? k.c ?? 0));
    if (liveClose) closes[closes.length - 1] = liveClose;
    const n = closes.length;
    const m7  = closes.slice(-7).reduce((a, b) => a + b, 0) / 7;
    const m25 = n >= 25 ? (closes.slice(-25).reduce((a, b) => a + b, 0) / 25) : null;
    const m60 = n >= 60 ? (closes.slice(-60).reduce((a, b) => a + b, 0) / 60) : null;

    const el7  = document.getElementById('ma7Val');
    const el25 = document.getElementById('ma25Val');
    const el60 = document.getElementById('ma60Val');
    const dir  = document.getElementById('maDirection');

    if (el7 && m7 != null)   el7.textContent  = _fmtPx(m7);
    if (el25 && m25 != null) el25.textContent = _fmtPx(m25);
    if (el60 && m60 != null) el60.textContent = _fmtPx(m60);

    if (dir && m7 != null && m25 != null && m60 != null) {
      if (m7 > m25 && m25 > m60) {
        dir.textContent = '▲ 多头排列';
        dir.className = 'direction-badge long';
      } else if (m7 < m25 && m25 < m60) {
        dir.textContent = '▼ 空头排列';
        dir.className = 'direction-badge short';
      } else {
        dir.textContent = '— 震荡/整理';
        dir.className = 'direction-badge flat';
      }
    }
  }

  // ─── WebSocket ─────────────────────────────────────────────────────
  function connectWS() {
    if (state.ws) {
      try { state.ws.close(); } catch (_) {}
    }

    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const token = (typeof AuthManager !== 'undefined' && AuthManager.getToken) ? AuthManager.getToken() : '';
    const wsUrl = `${protocol}//${window.location.host}/ws`;
    const badge = document.getElementById('wsBadge');

    try {
      const ws = new WebSocket(wsUrl);
      state.ws = ws;

      ws.onopen = () => {
        // Send token + environment ('live' | 'paper') in first JSON frame
        ws.send(JSON.stringify({ type: 'auth', token, env: APP_ENV }));
        console.log('[WS] Connected to MA Trader stream');
        if (badge) {
          badge.className = 'badge bg-success-subtle text-success border border-success-subtle connected';
          badge.textContent = '已连接';
        }

        // Heartbeat ping
        clearInterval(state.wsPingInterval);
        state.wsPingInterval = setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify({ type: 'ping' }));
          }
        }, 20000);
      };

      ws.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data);
          handleWSMessage(msg);
        } catch (err) {
          console.warn('[WS] Parse message error:', err, event.data);
        }
      };

      ws.onerror = (err) => {
        console.warn('[WS] Connection error:', err);
      };

      ws.onclose = () => {
        console.log('[WS] Disconnected. Reconnecting in 3s...');
        if (badge) {
          badge.className = 'badge bg-warning-subtle text-warning border border-warning-subtle';
          badge.textContent = '重连中…';
        }
        clearInterval(state.wsPingInterval);
        clearTimeout(state.wsReconnectTimeout);
        state.wsReconnectTimeout = setTimeout(connectWS, 3000);
      };
    } catch (e) {
      console.error('[WS] Setup failed:', e);
      clearTimeout(state.wsReconnectTimeout);
      state.wsReconnectTimeout = setTimeout(connectWS, 5000);
    }
  }

  function handleWSMessage(msg) {
    if (!msg || !msg.type) return;

    switch (msg.type) {
      case 'anomaly_trades_update': {
        if (msg.mode && msg.mode !== APP_ENV) break;
        const snap = msg.data;
        if (!snap || typeof snap !== 'object') break;
        const st = state.anomalyTradesStatusFilter || 'active';
        const rawItems = Array.isArray(snap.items) ? snap.items : [];
        let filtered = rawItems;
        if (st === 'active') {
          filtered = rawItems.filter(r => r.status === 'open' || r.status === 'half_closed');
        } else if (st === 'closed') {
          filtered = rawItems.filter(r => r.status === 'closed');
        }
        renderAnomalyTrades({ ...snap, items: filtered });
        break;
      }

      case 'paper_alpha_update': {
        if (msg.mode && msg.mode !== APP_ENV) break;
        const strat = msg.strategy;
        if (strat === 'short_squeeze' && !IS_DEMO) break;
        const snap = msg.data;
        if (!strat || !_paState[strat] || !snap || typeof snap !== 'object') break;
        const st = _paState[strat].statusFilter || 'active';
        const rawItems = Array.isArray(snap.items) ? snap.items : [];
        let filtered = rawItems;
        if (st === 'active') {
          filtered = rawItems.filter(r => r.status === 'open' || r.status === 'half_closed');
        } else if (st === 'closed') {
          filtered = rawItems.filter(r => r.status === 'closed');
        }
        renderPaperAlphaTrades(strat, { ...snap, items: filtered });
        break;
      }

      case 'ticker': {
        state.prices = state.prices || {};
        state.prices[msg.symbol] = msg.price;
        // Update sidebar
        if (typeof SettingsManager !== 'undefined' && SettingsManager.updateSymbolPrice) {
          SettingsManager.updateSymbolPrice(msg.symbol, msg.price);
        }
        // If current symbol, update price
        if (msg.symbol === state.currentSymbol) {
          updateCurrentPrice(msg.price);
        }
        // Real-time floating PnL update for open trades
        updateOpenTradesPnl(msg.symbol, msg.price);
        break;
      }

      case 'ma_update': {
        if (typeof SettingsManager !== 'undefined' && SettingsManager.updateSymbolDirection) {
          SettingsManager.updateSymbolDirection(msg.symbol, msg.direction);
        }
        // A3-B5: Only overwrite right-hand MA panel when backend broadcast matches the chart's selected timeframe
        if (msg.symbol === state.currentSymbol && (!msg.timeframe || msg.timeframe === state.currentTimeframe)) {
          const m7  = document.getElementById('ma7Val');
          const m25 = document.getElementById('ma25Val');
          const m60 = document.getElementById('ma60Val');
          const dir = document.getElementById('maDirection');

          if (m7)  m7.textContent  = msg.ma7 != null  ? _fmtPx(msg.ma7)  : '—';
          if (m25) m25.textContent = msg.ma25 != null ? _fmtPx(msg.ma25) : '—';
          if (m60) m60.textContent = msg.ma60 != null ? _fmtPx(msg.ma60) : '—';

          if (dir) {
            if (msg.direction === 'long_aligned') {
              dir.textContent = '▲ 多头排列';
              dir.className = 'direction-badge long';
            } else if (msg.direction === 'short_aligned') {
              dir.textContent = '▼ 空头排列';
              dir.className = 'direction-badge short';
            } else {
              dir.textContent = '— 震荡/无方向';
              dir.className = 'direction-badge flat';
            }
          }
        }
        break;
      }

      case 'signal': {
        const modeKey = `${msg.symbol}:${msg.strategy_mode || 'default'}`;
        state.signalsByMode[modeKey] = {
          symbol: msg.symbol,
          strategy_mode: msg.strategy_mode || '',
          direction: msg.direction,
          confirm: msg.confirm,
          max_confirm: msg.max_confirm || 2,
          pending: Boolean(msg.pending),
          pending_reason: msg.pending_reason || '',
        };
        if (msg.symbol === state.currentSymbol) {
          _renderActiveSignalForCurrentSymbol();
        }
        const pendingReasonMap = {
          htf_wait: '（等待大周期趋势共振，暂缓开仓）',
          traded_cross: '（本轮均线交叉已交易，等待重新交叉）',
          low_vol: '（ATR波幅过低过滤，暂缓开仓）',
          spread_wait: '（均线开口未发散，暂缓开仓）',
          slope_wait: '（均线斜率未共振，暂缓开仓）',
          bias_wait: '（偏离均线过大防追单，暂缓开仓）',
          wick_wait: '（反向长影线过滤，等待下一根确认）',
        };
        let suffix = pendingReasonMap[msg.pending_reason] || (msg.blocked_by_wick ? '（反向长影线过滤，等待下一根确认）' : '');
        if (msg.cooldown_left_min && msg.cooldown_left_min > 0) {
          suffix += `（平仓冷却剩余 ${msg.cooldown_left_min}m，暂缓开仓）`;
        }
        const sigTag = msg.strategy_mode ? `·${_strategyShortLabel(msg.strategy_mode)}` : '';
        appendLog(`[信号${sigTag}] ${msg.symbol} ${msg.direction.toUpperCase()} 确认 ${msg.confirm}/${msg.max_confirm}${suffix}`, 'info');
        break;
      }

      case 'signal_reset': {
        if (msg.strategy_mode) {
          delete state.signalsByMode[`${msg.symbol}:${msg.strategy_mode}`];
        } else {
          Object.keys(state.signalsByMode).forEach(k => {
            if (k.startsWith(`${msg.symbol}:`)) delete state.signalsByMode[k];
          });
        }
        if (msg.symbol === state.currentSymbol) {
          _renderActiveSignalForCurrentSymbol();
        }
        break;
      }

      case 'trade_opened': {
        const trade = msg.trade;
        if (trade?.symbol) {
          delete state.signalsByMode[`${trade.symbol}:${trade.strategy_mode || 'default'}`];
          if (trade.symbol === state.currentSymbol) _renderActiveSignalForCurrentSymbol();
        }
        appendLog(`[开仓通知] ${trade.direction.toUpperCase()} ${trade.symbol} 价格:${trade.entry_price} 止损:${trade.stop_loss} 止盈:${trade.take_profit}`, 'success');
        loadTrades();
        break;
      }

      case 'trade_closed': {
        const trade = msg.trade;
        const pnl = trade.pnl ? `${trade.pnl >= 0 ? '+' : ''}$${trade.pnl.toFixed(2)}` : '';
        appendLog(`[平仓通知] ${trade.symbol} (${trade.close_reason || '平仓'}) 盈亏:${pnl}`, trade.pnl >= 0 ? 'success' : 'danger');
        loadTrades();
        loadStats();
        break;
      }

      case 'trades_archived': {
        loadTrades();
        loadStats();
        loadArchivesList();
        break;
      }

      case 'bot_status': {
        updateBotUI(msg);
        break;
      }

      case 'operation_log': {
        const tabLogsPane = document.getElementById('tabLogs');
        if (tabLogsPane && tabLogsPane.classList.contains('active')) {
          loadOperationLogs();
        }
        break;
      }

      case 'log': {
        appendLog(msg.message || '', msg.level || 'info');
        break;
      }
    }
  }

  // ─── Public API ────────────────────────────────────────────────────
  return {
    init,
    switchSymbol,
    switchTimeframe,
    startBot,
    stopBot,
    simulateTrade,
    closeTrade,
    deleteTrade,
    clearAllTrades,
    openArchiveConfirmModal,
    openArchivesModal,
    viewArchiveDetail,
    deleteArchive,
    highlightTrade,
    loadTrades,
    loadStats,
    loadSymbols
  };
})();

// Shared Element-style pagination renderer for Logs / Trades / Backtest History
window.renderTablePagination = function ({ infoEl, ulEl, page, totalPages, pageSize, total, onPageChange }) {
  const curPage = Math.max(1, page || 1);
  const maxPage = Math.max(1, totalPages || 1);
  const count = total ?? 0;

  if (infoEl) {
    infoEl.textContent = `第 ${curPage} / ${maxPage} 页 · 共 ${count} 条 · 每页 ${pageSize} 条`;
  }
  if (!ulEl) return;

  const buildItem = (label, targetPage, disabled, active) => {
    const cls = `el-page-btn${active ? ' active' : ''}`;
    if (disabled || active) {
      return `<li><button type="button" class="${cls}" ${disabled ? 'disabled' : ''}>${label}</button></li>`;
    }
    return `<li><button type="button" class="${cls}" data-page="${targetPage}">${label}</button></li>`;
  };

  const parts = [];
  parts.push(buildItem('上一页', curPage - 1, curPage <= 1, false));

  const pages = [];
  for (let p = 1; p <= maxPage; p++) {
    if (p === 1 || p === maxPage || Math.abs(p - curPage) <= 2) {
      pages.push(p);
    } else if (pages[pages.length - 1] !== '...') {
      pages.push('...');
    }
  }
  for (const p of pages) {
    if (p === '...') {
      parts.push('<li><span class="el-page-ellipsis">…</span></li>');
    } else {
      parts.push(buildItem(String(p), p, false, p === curPage));
    }
  }

  parts.push(buildItem('下一页', curPage + 1, curPage >= maxPage, false));
  ulEl.innerHTML = parts.join('');
  ulEl.querySelectorAll('button[data-page]').forEach(btn => {
    btn.addEventListener('click', () => {
      const target = parseInt(btn.getAttribute('data-page'), 10);
      if (!isNaN(target) && typeof onPageChange === 'function') {
        onPageChange(target);
      }
    });
  });
};

// Auto-run on DOM ready
document.addEventListener('DOMContentLoaded', () => {
  AppController.init();
});
