/* ═══════════════════════════════════════════════════════════════════════════
   MA Trader — Strategy Illustrated Guide Modal (strategy-guide.js)
   Strictly synchronized with backend/strategy.py & backend/trader.py
   ═══════════════════════════════════════════════════════════════════════════ */

(function () {
  'use strict';

  /* -----------------------------------------------------------------------
   * SVG Diagram 1: Entry Candlestick + Multi-MA + Guardrail Illustration
   * --------------------------------------------------------------------- */
  function renderEntrySvg(mode) {
    if (mode === 'balanced') {
      return `
        <svg viewBox="0 0 620 250" width="100%" height="236" role="img" aria-label="方案A买点与防坑示意图">
          <defs>
            <linearGradient id="exhaustZoneA" x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stop-color="#ef4444" stop-opacity="0.24"/>
              <stop offset="100%" stop-color="#ef4444" stop-opacity="0.03"/>
            </linearGradient>
          </defs>
          <!-- Grid -->
          <g stroke="#1e293b" stroke-width="1">
            <line x1="20" y1="52" x2="600" y2="52"/>
            <line x1="20" y1="102" x2="600" y2="102"/>
            <line x1="20" y1="152" x2="600" y2="152"/>
            <line x1="20" y1="202" x2="600" y2="202"/>
          </g>

          <!-- Anti-exhaustion cap zone (> max(10%, 6xHTF_ATR/MA200)) -->
          <rect x="20" y="10" width="580" height="38" fill="url(#exhaustZoneA)" rx="4"/>
          <line x1="20" y1="48" x2="600" y2="48" stroke="#ef4444" stroke-dasharray="4 3" stroke-width="1.2"/>
          <text x="28" y="29" fill="#fca5a5" font-size="11" font-weight="600">🚫 宏观过热禁开区：偏离 15m MA200 &gt; max(10%, 6×HTF_ATR/MA200) 防追高/防追空</text>

          <!-- HTF MA200 Lifeline -->
          <path d="M25,216 Q240,210 600,192" fill="none" stroke="#38bdf8" stroke-width="2" stroke-dasharray="6 4"/>
          <text x="30" y="232" fill="#38bdf8" font-size="11" font-weight="600">15m MA200 宏观牛熊分界线（顺势侧放行 · 支持早期反转豁免）</text>

          <!-- LTF MA60 / MA25 / MA7 -->
          <path d="M30,194 C170,188 300,170 585,134" fill="none" stroke="#a855f7" stroke-width="2"/>
          <path d="M30,184 C175,174 300,148 585,104" fill="none" stroke="#ec4899" stroke-width="2"/>
          <path d="M30,176 C175,162 290,126 585,78" fill="none" stroke="#f59e0b" stroke-width="2.2"/>

          <!-- Candlesticks: pullback & 3-line alignment -->
          <!-- Bar 1 -->
          <line x1="90" y1="162" x2="90" y2="184" stroke="#ef4444" stroke-width="1.5"/>
          <rect x="84" y="168" width="12" height="11" fill="#ef4444" rx="1"/>
          <!-- Bar 2 -->
          <line x1="135" y1="150" x2="135" y2="174" stroke="#10b981" stroke-width="1.5"/>
          <rect x="129" y="155" width="12" height="14" fill="#10b981" rx="1"/>
          <!-- Bar 3 (Confirm 1/2) -->
          <line x1="185" y1="136" x2="185" y2="160" stroke="#10b981" stroke-width="1.5"/>
          <rect x="179" y="141" width="12" height="14" fill="#10b981" rx="1"/>
          <text x="185" y="131" fill="#94a3b8" font-size="10" text-anchor="middle">确认1</text>

          <!-- Bar 4 (Confirm 2/2 -> Entry!) -->
          <line x1="235" y1="122" x2="235" y2="148" stroke="#10b981" stroke-width="1.8"/>
          <rect x="228" y="126" width="14" height="17" fill="#10b981" rx="1.5"/>
          <circle cx="235" cy="112" r="9" fill="#0ea5e9"/>
          <text x="235" y="116" fill="#fff" font-size="10" font-weight="700" text-anchor="middle">B</text>
          <text x="235" y="97" fill="#7dd3fc" font-size="10.5" font-weight="600" text-anchor="middle">常规共振开仓</text>

          <!-- Initial SL line for regular entry -->
          <line x1="205" y1="182" x2="310" y2="182" stroke="#f43f5e" stroke-width="1.6" stroke-dasharray="3 2"/>
          <text x="258" y="195" fill="#fda4af" font-size="10" text-anchor="middle">初始止损 max(2.0×15mATR, 0.8%)</text>

          <!-- Bar 5: Long upper wick blocked example -->
          <line x1="345" y1="74" x2="345" y2="124" stroke="#f59e0b" stroke-width="1.8"/>
          <rect x="339" y="112" width="12" height="8" fill="#10b981" rx="1"/>
          <text x="345" y="67" fill="#fcd34d" font-size="10" text-anchor="middle">⚠️反影&gt;1.5×实体 暂缓1根</text>

          <!-- Fast 1m Burst Override section -->
          <rect x="430" y="64" width="158" height="92" rx="6" fill="rgba(56,189,248,0.07)" stroke="#0284c7" stroke-dasharray="3 3"/>
          <line x1="462" y1="92" x2="462" y2="126" stroke="#10b981" stroke-width="1.6"/>
          <rect x="456" y="96" width="12" height="24" fill="#10b981" rx="1"/>
          <line x1="494" y1="78" x2="494" y2="108" stroke="#10b981" stroke-width="1.6"/>
          <rect x="488" y="81" width="12" height="22" fill="#10b981" rx="1"/>
          <text x="509" y="143" fill="#38bdf8" font-size="10.5" font-weight="600" text-anchor="middle">⚡1m 爆量极速通道</text>
          <text x="509" y="153" fill="#94a3b8" font-size="9.5" text-anchor="middle">5根≥3.8×ATR &amp; ≥0.5% · 量≥2x</text>
        </svg>`;
    }

    if (mode === 'breakout') {
      return `
        <svg viewBox="0 0 620 250" width="100%" height="236" role="img" aria-label="方案B强发散与极速突破图解">
          <g stroke="#1e293b" stroke-width="1">
            <line x1="20" y1="55" x2="600" y2="55"/>
            <line x1="20" y1="105" x2="600" y2="105"/>
            <line x1="20" y1="155" x2="600" y2="155"/>
            <line x1="20" y1="205" x2="600" y2="205"/>
          </g>

          <!-- Squeeze Chop Zone (Blocked) -->
          <rect x="28" y="128" width="175" height="58" rx="6" fill="rgba(148,163,184,0.09)" stroke="#64748b" stroke-dasharray="4 3"/>
          <text x="115" y="120" fill="#cbd5e1" font-size="10.5" font-weight="600" text-anchor="middle">🛑 盘整过滤区（不开仓）</text>
          <text x="115" y="199" fill="#94a3b8" font-size="10" text-anchor="middle">|HTF_MA7 - MA60| ≤ 0.6×HTF_ATR</text>

          <!-- HTF MA99 Lifeline -->
          <path d="M25,218 Q260,206 595,176" fill="none" stroke="#10b981" stroke-width="2" stroke-dasharray="6 4"/>
          <text x="415" y="200" fill="#34d399" font-size="11" font-weight="600">大周期 MA99 顺势生命线</text>

          <!-- MAs tightly pinched then fanning out -->
          <path d="M35,164 L195,160 C275,155 390,136 590,118" fill="none" stroke="#a855f7" stroke-width="2"/>
          <path d="M35,158 L195,154 C275,142 390,112 590,84" fill="none" stroke="#ec4899" stroke-width="2"/>
          <path d="M35,152 L195,148 C275,126 390,86 590,54" fill="none" stroke="#f59e0b" stroke-width="2.2"/>

          <!-- Spread callout arrow -->
          <line x1="340" y1="98" x2="340" y2="142" stroke="#34d399" stroke-width="1.6"/>
          <text x="348" y="123" fill="#6ee7b7" font-size="10.5" font-weight="600">强发散开口 &gt; 0.6×HTF_ATR</text>

          <!-- Choppy small bars -->
          <rect x="65" y="150" width="10" height="9" fill="#64748b"/>
          <rect x="105" y="148" width="10" height="11" fill="#64748b"/>
          <rect x="145" y="151" width="10" height="8" fill="#64748b"/>

          <!-- Breakout candles with volume -->
          <line x1="250" y1="118" x2="250" y2="152" stroke="#10b981" stroke-width="1.6"/>
          <rect x="243" y="123" width="14" height="24" fill="#10b981" rx="1.5"/>
          <line x1="292" y1="98" x2="292" y2="132" stroke="#10b981" stroke-width="1.8"/>
          <rect x="285" y="102" width="14" height="24" fill="#10b981" rx="1.5"/>
          <circle cx="292" cy="86" r="9" fill="#10b981"/>
          <text x="292" y="90" fill="#fff" font-size="10" font-weight="700" text-anchor="middle">B</text>
          <text x="292" y="71" fill="#6ee7b7" font-size="10.5" font-weight="600" text-anchor="middle">放量阳线突破切入</text>
          <text x="292" y="42" fill="#94a3b8" font-size="10" text-anchor="middle">紧贴 HTF_MA25 (≤1.8×HTF_ATR) · 近3根量≥0.85×MA20</text>

          <!-- HTF MA60 Structure Stop -->
          <line x1="240" y1="162" x2="345" y2="162" stroke="#f43f5e" stroke-width="1.6" stroke-dasharray="3 2"/>
          <text x="292" y="176" fill="#fda4af" font-size="10" text-anchor="middle">结构止损 clamp(max(|入-HTF_MA60|,1.8×ATR), 0.8%~1.4%)</text>

          <!-- Sensitive Fast Override Box -->
          <rect x="448" y="34" width="150" height="68" rx="6" fill="rgba(16,185,129,0.09)" stroke="#10b981" stroke-dasharray="3 3"/>
          <text x="523" y="54" fill="#34d399" font-size="10.5" font-weight="700" text-anchor="middle">⚡更灵敏 1m 极速通道</text>
          <text x="523" y="70" fill="#cbd5e1" font-size="10" text-anchor="middle">5根≥2.8×ATR &amp; ≥0.4%</text>
          <text x="523" y="85" fill="#94a3b8" font-size="9.5" text-anchor="middle">量≥1.7x · 无需等MA25&gt;MA60</text>
        </svg>`;
    }

    if (mode === 'ribbon') {
      return `
        <svg viewBox="0 0 620 250" width="100%" height="236" role="img" aria-label="方案C双均线贴线推进图解">
          <g stroke="#1e293b" stroke-width="1">
            <line x1="20" y1="55" x2="600" y2="55"/>
            <line x1="20" y1="105" x2="600" y2="105"/>
            <line x1="20" y1="155" x2="600" y2="155"/>
            <line x1="20" y1="205" x2="600" y2="205"/>
          </g>

          <!-- Ribbon shaded channel between MA7 and MA25 -->
          <path d="M55,188 C180,164 340,108 585,56 L585,88 C340,136 180,180 55,196 Z" fill="rgba(6,182,212,0.14)"/>

          <!-- MA60 (slow, still flat early!) / MA25 / MA7 -->
          <path d="M30,206 C200,204 360,180 585,138" fill="none" stroke="#a855f7" stroke-width="2"/>
          <path d="M30,198 C180,180 340,136 585,88" fill="none" stroke="#ec4899" stroke-width="2.2"/>
          <path d="M30,196 C180,164 340,108 585,56" fill="none" stroke="#f59e0b" stroke-width="2.4"/>

          <!-- Cross marker -->
          <circle cx="72" cy="190" r="5" fill="#22d3ee"/>
          <text x="72" y="222" fill="#67e8f9" font-size="10.5" font-weight="600" text-anchor="middle">MA7×MA25 金叉起点（本轮交叉周期限做 1 单）</text>

          <!-- Streak candles riding ABOVE MA7 with Low > MA25 -->
          <line x1="155" y1="146" x2="155" y2="170" stroke="#10b981" stroke-width="1.6"/>
          <rect x="149" y="150" width="12" height="14" fill="#10b981" rx="1"/>
          <text x="155" y="140" fill="#94a3b8" font-size="10" text-anchor="middle">贴线1</text>

          <line x1="205" y1="130" x2="205" y2="156" stroke="#10b981" stroke-width="1.6"/>
          <rect x="199" y="134" width="12" height="15" fill="#10b981" rx="1"/>
          <circle cx="205" cy="118" r="9" fill="#06b6d4"/>
          <text x="205" y="122" fill="#fff" font-size="10" font-weight="700" text-anchor="middle">B</text>
          <text x="205" y="102" fill="#67e8f9" font-size="10.5" font-weight="600" text-anchor="middle">连续N根收在MA7上 &amp; 影线不破MA25</text>

          <!-- Invalid wick piercing MA25 example -->
          <line x1="315" y1="104" x2="315" y2="154" stroke="#ef4444" stroke-width="1.7"/>
          <rect x="309" y="108" width="12" height="14" fill="#10b981" rx="1"/>
          <circle cx="315" cy="154" r="4" fill="#ef4444"/>
          <text x="315" y="169" fill="#fca5a5" font-size="10" text-anchor="middle">❌ 下影刺穿MA25 则重置计数</text>

          <!-- Noise cross immunity callout -->
          <rect x="408" y="108" width="192" height="74" rx="6" fill="rgba(6,182,212,0.08)" stroke="#0891b2" stroke-dasharray="3 3"/>
          <text x="504" y="127" fill="#67e8f9" font-size="10.5" font-weight="700" text-anchor="middle">🛡️ 免疫 1m 噪音假死叉</text>
          <text x="504" y="144" fill="#cbd5e1" font-size="10" text-anchor="middle">未锁盈前小回踩交叉不割肉</text>
          <text x="504" y="160" fill="#94a3b8" font-size="9.5" text-anchor="middle">仅跌穿 MA60 - 4.5×ATR 深崩才截断</text>
          <text x="504" y="174" fill="#94a3b8" font-size="9.5" text-anchor="middle">达 0.9R 后全靠紧凑阶梯锁盈离场</text>
        </svg>`;
    }

    // classic
    return `
      <svg viewBox="0 0 620 250" width="100%" height="236" role="img" aria-label="经典多均线版买点与结构止损图解">
        <g stroke="#1e293b" stroke-width="1">
          <line x1="20" y1="55" x2="600" y2="55"/>
          <line x1="20" y1="105" x2="600" y2="105"/>
          <line x1="20" y1="155" x2="600" y2="155"/>
          <line x1="20" y1="205" x2="600" y2="205"/>
        </g>

        <!-- HTF permissive banner -->
        <rect x="24" y="16" width="572" height="28" rx="5" fill="rgba(245,158,11,0.10)" stroke="#d97706" stroke-width="1"/>
        <text x="310" y="34" fill="#fcd34d" font-size="11" font-weight="600" text-anchor="middle">大周期（如 4h）非逆势即放行：顺向排列或均线交织过渡期均可做，仅拦截反向三线排列</text>

        <!-- Smooth 1h MA60 / MA25 / MA7 -->
        <path d="M35,204 C190,196 360,168 585,132" fill="none" stroke="#a855f7" stroke-width="2.3"/>
        <path d="M35,190 C190,174 360,136 585,96" fill="none" stroke="#ec4899" stroke-width="2.2"/>
        <path d="M35,178 C190,152 360,108 585,68" fill="none" stroke="#f59e0b" stroke-width="2.2"/>

        <!-- 3 strictly rising slope dots on MA7 & MA25 -->
        <circle cx="150" cy="158" r="3.5" fill="#f59e0b"/>
        <circle cx="195" cy="148" r="3.5" fill="#f59e0b"/>
        <circle cx="240" cy="137" r="3.5" fill="#f59e0b"/>
        <circle cx="150" cy="175" r="3.5" fill="#ec4899"/>
        <circle cx="195" cy="166" r="3.5" fill="#ec4899"/>
        <circle cx="240" cy="156" r="3.5" fill="#ec4899"/>

        <!-- 3 Confirm bars -->
        <rect x="144" y="140" width="12" height="14" fill="#10b981" rx="1"/>
        <rect x="189" y="128" width="12" height="15" fill="#10b981" rx="1"/>
        <rect x="233" y="114" width="14" height="17" fill="#10b981" rx="1.5"/>
        <circle cx="240" cy="100" r="9" fill="#f59e0b"/>
        <text x="240" y="104" fill="#111827" font-size="10" font-weight="800" text-anchor="middle">B</text>
        <text x="240" y="84" fill="#fde68a" font-size="10.5" font-weight="600" text-anchor="middle">连续确认 + MA7/25 严格3连升</text>

        <!-- LTF MA60 initial SL -->
        <line x1="185" y1="188" x2="310" y2="188" stroke="#f43f5e" stroke-width="1.8" stroke-dasharray="4 2"/>
        <line x1="240" y1="132" x2="240" y2="188" stroke="#f43f5e" stroke-width="1" stroke-dasharray="2 2"/>
        <text x="248" y="203" fill="#fda4af" font-size="10.5" text-anchor="middle">初始止损锚定本周期 MA60（保底 0.3%）</text>

        <!-- Ride MA25/MA60 trend wave -->
        <path d="M250,114 C330,92 430,86 520,70 L555,108" fill="none" stroke="#34d399" stroke-width="1.8" stroke-dasharray="3 2"/>
        <circle cx="555" cy="108" r="8" fill="#ef4444"/>
        <text x="555" y="112" fill="#fff" font-size="9.5" font-weight="700" text-anchor="middle">S</text>
        <text x="515" y="130" fill="#fca5a5" font-size="10.5" font-weight="600" text-anchor="middle">收盘跌破本周期 MA25/MA60 止盈离场</text>
      </svg>`;
  }

  /* -----------------------------------------------------------------------
   * SVG Diagram 2: R-Ratchet Profit Lock & Trailing Stop Progression
   * --------------------------------------------------------------------- */
  function renderExitSvg(mode) {
    const cfgMap = {
      balanced: {
        s1Trigger: '+1.0R', s1Lock: '锁 +0.35R (保底+0.2%)',
        s2Trigger: '+1.5R', s2Lock: '锁 +0.85R',
        s3Trigger: '≥ +2.0R', s3Lock: '最优价 - max(0.85R, 0.85%)',
        railNote: '同时开启 15m 大周期 MA25/MA60 轨道上移止损 & 破线离场',
        accent: '#38bdf8'
      },
      breakout: {
        s1Trigger: '+1.2R', s1Lock: '锁 +0.35R (晚锁博大浪)',
        s2Trigger: '+1.5R', s2Lock: '锁 +0.85R',
        s3Trigger: '≥ +2.0R', s3Lock: '最优价 - max(0.85R, 1.0%)',
        railNote: '放宽 1.0% 回撤缓冲抗大波动洗盘 + 15m 大周期均线追踪离场',
        accent: '#10b981'
      },
      ribbon: {
        s1Trigger: '+0.9R', s1Lock: '早锁 +0.38R (保底+0.25%)',
        s2Trigger: '+1.35R', s2Lock: '锁 +0.85R',
        s3Trigger: '≥ +1.8R', s3Lock: '紧贴 最优价 - max(0.60R, 0.60%)',
        railNote: '免疫普通 1m 均线假死叉，完全由紧凑 R-Ratchet 动态锁盈收割波段',
        accent: '#06b6d4'
      },
      classic: {
        s1Trigger: '自定义触发R (默认+0.88R)', s1Lock: '移至 入场价 + 保本% (默认+0.3%)',
        s2Trigger: '持仓推进期', s2Lock: '沿本周期 MA25 / MA60 单向上移止损',
        s3Trigger: '趋势终结', s3Lock: '已收盘 K 线跌破追踪均线平仓',
        railNote: '不设固定上方止盈天花板，适合 1h/4h 吃完整跨日主升/主跌浪',
        accent: '#f59e0b'
      }
    };
    const c = cfgMap[mode] || cfgMap.balanced;

    return `
      <svg viewBox="0 0 620 215" width="100%" height="205" role="img" aria-label="阶梯锁盈与追踪演进示意图">
        <!-- R-levels horizontal reference lines -->
        <line x1="55" y1="32"  x2="600" y2="32"  stroke="#1e293b" stroke-width="1"/>
        <line x1="55" y1="74"  x2="600" y2="74"  stroke="#1e293b" stroke-width="1"/>
        <line x1="55" y1="112" x2="600" y2="112" stroke="#1e293b" stroke-width="1"/>
        <line x1="55" y1="150" x2="600" y2="150" stroke="#475569" stroke-width="1.2" stroke-dasharray="4 3"/>
        <line x1="55" y1="188" x2="600" y2="188" stroke="#7f1d1d" stroke-width="1.2"/>

        <text x="48" y="36"  fill="#34d399" font-size="10.5" font-weight="600" text-anchor="end">+2.5R</text>
        <text x="48" y="78"  fill="#6ee7b7" font-size="10.5" text-anchor="end">+1.5R</text>
        <text x="48" y="116" fill="#93c5fd" font-size="10.5" text-anchor="end">+1.0R</text>
        <text x="48" y="154" fill="#e2e8f0" font-size="10.5" font-weight="600" text-anchor="end">入场 0R</text>
        <text x="48" y="192" fill="#fda4af" font-size="10.5" font-weight="600" text-anchor="end">-1.0R</text>

        <!-- Price trajectory (green curve) -->
        <path d="M65,150 L135,134 L195,110 L245,124 L320,72 L375,86 L475,28 L545,56" fill="none" stroke="#10b981" stroke-width="2.5"/>

        <!-- Stepwise Stop-Loss Ratchet trajectory (red/orange step line, NEVER moves down) -->
        <path d="M65,188 L195,188 L195,135 L320,135 L320,116 L430,116 L475,60 L560,60" fill="none" stroke="#f59e0b" stroke-width="2.4"/>

        <!-- Stage markers -->
        <circle cx="65" cy="188" r="4.5" fill="#ef4444"/>
        <text x="74" y="182" fill="#fca5a5" font-size="10">初始止损 (-1R)</text>

        <circle cx="195" cy="110" r="4.5" fill="${c.accent}"/>
        <circle cx="195" cy="135" r="4.5" fill="#f59e0b"/>
        <text x="195" y="100" fill="#e2e8f0" font-size="10" font-weight="600" text-anchor="middle">① 触达 ${c.s1Trigger}</text>
        <text x="252" y="147" fill="#fcd34d" font-size="9.8" text-anchor="middle">${c.s1Lock}</text>

        <circle cx="320" cy="72" r="4.5" fill="${c.accent}"/>
        <circle cx="320" cy="116" r="4.5" fill="#f59e0b"/>
        <text x="320" y="61" fill="#e2e8f0" font-size="10" font-weight="600" text-anchor="middle">② ${c.s2Trigger}</text>
        <text x="375" y="128" fill="#fcd34d" font-size="9.8" text-anchor="middle">${c.s2Lock}</text>

        <circle cx="475" cy="28" r="5" fill="#10b981"/>
        <text x="468" y="18" fill="#6ee7b7" font-size="10" font-weight="700" text-anchor="middle">③ ${c.s3Trigger}：${c.s3Lock}</text>

        <circle cx="545" cy="60" r="5.5" fill="#ef4444"/>
        <text x="545" y="80" fill="#fda4af" font-size="10" font-weight="700" text-anchor="middle">回撤触锁盈止损平仓</text>

        <!-- Footer note -->
        <text x="330" y="207" fill="#94a3b8" font-size="10.2" text-anchor="middle">💡 止损只升不降（多头）· 实盘先挂新 STOP_MARKET 再撤旧单零敞口 · ${c.railNote}</text>
      </svg>`;
  }

  /* -----------------------------------------------------------------------
   * Detailed Strategy Definitions (100% matched to strategy.py / trader.py)
   * --------------------------------------------------------------------- */
  const STRATEGIES = {
    balanced: {
      key: 'balanced',
      name: '方案 A：高胜率均衡版',
      code: 'balanced',
      badge: '默认推荐 · 全天候主力',
      badgeClass: 'bg-primary text-white',
      icon: 'fa-scale-balanced',
      colorClass: 'text-primary',
      tagline: '15m 严格趋势定方向与波段止损 + 1m 三线顺排精准切入 + 爆量极速通道补捉瀑布/暴拉 + 三段式阶梯锁盈',
      diagramNote: '双通道并行：平时等 15m+1m 共振稳健切入；突发瀑布/暴拉由 1m 极速通道免等慢均线切入，上方设 MA200 过热禁开区防追尾。',
      entryPaths: [
        {
          title: '通道一：常规双周期共振进场（主力高胜率信号）',
          badge: '常规通道',
          badgeCls: 'bg-primary-subtle text-primary border border-primary-subtle',
          items: [
            '<strong>大周期（15m）趋势共振</strong>：<code>MA7 &gt; MA25 &gt; MA60</code>（做空反之），且 <code>MA25</code>、<code>MA60</code> 较 2 根前同向倾斜发散；',
            '<strong>宏观 MA200 牛熊过滤 + V反切换 MA99</strong>：<code>15m 收盘价</code> 与 <code>MA60</code> 需位于 <code>MA200</code> 顺势侧；若遇<strong>大级别 V 型反转</strong>（收盘、<code>MA7</code>、<code>MA25</code> 均已跨过 <code>MA99</code>、<code>|MA7-MA60| ≥ 1.2×HTF_ATR</code>、<code>MA60</code> 斜率 <code>≥ 0.25×HTF_ATR</code> 且贴近 <code>MA25</code>），自动切换 <code>MA99</code> 接管，不再被慢速 <code>MA200</code> 压制；',
            '<strong>防追空 / 防追高 + 大单边中继放宽</strong>：常规偏离 <code>15m MA200</code> 上限 <code>max(10%, 6×HTF_ATR/MA200)</code>；若识别为<strong>大涨/大跌单边中继</strong>（<code>|MA7-MA60| ≥ 1.2×HTF_ATR</code> 且价格贴近 <code>MA25 ≤ 1.8×HTF_ATR</code>），上限自动放宽至 <code>max(18%, 9×HTF_ATR/MA200)</code>，既抓大单边又拦截底部远离均线追单；',
            '<strong>小周期（1m）精准切入</strong>：<code>收盘价 &gt; MA7 &gt; MA25 &gt; MA60</code>，<code>MA7</code> 与 <code>MA25</code> 较 2 根前向上，乖离 <code>|Close - MA25| ≤ 2.5×LTF_ATR14</code>，连续满足 <code>N</code> 根确认 K 线且当根无长反向影线（<code>≤ 1.5×实体</code>）。'
          ]
        },
        {
          title: '通道二：1m 爆量极速单边通道（自动豁免 15m 慢均线滞后）',
          badge: '极速通道',
          badgeCls: 'bg-info-subtle text-info border border-info-subtle',
          items: [
            '<strong>放量急跌/急拉触发</strong>：近 5 根 1m 均量 <code>≥ 2.0 × 前20根均量</code>，5 分钟累计涨跌幅 <code>≥ max(3.8×1m_ATR, 0.5%)</code>，且近 4 根至少 3 根同向、当根同向；',
            '<strong>大方向底线不妥协</strong>：价格必须已突破 <code>15m MA60</code> 与 <code>15m MA200</code>，且同样受上述 <code>max(10%, 6×HTF_ATR/MA200)</code> 宏观防过热上限约束；',
            '<strong>小周期加速排列 + 横盘低 ATR 保底</strong>：1m 三线顺排且 <code>MA7</code> 连续 3 根加速发散，乖离上限 <code>5.3 × max(1m_ATR, 0.08%价 [≥10x天量放宽至0.15%])</code>（避免横盘缩量后真突破被误判为插针）；',
            '<strong>极速响应特权</strong>：确认 K 线自动压至 <code>≤ 2</code> 根；若与上一笔刚平仓方向相反，<strong>自动豁免平仓冷却期</strong>直接反手切入。'
          ]
        }
      ],
      stopAndExit: [
        { label: '初始止损 (1R)', formula: '常规: max(2.0×HTF_ATR, 0.8%) ｜ 极速单: clamp(2.2×1mATR / MA60结构, 0.45%, 0.75%)', desc: '常规单用 15m 波段波动率做宽保护抗 1m 洗盘；极速单用紧凑止损博爆发盈亏比。' },
        { label: '一档锁盈 (≥1.0R)', formula: '浮盈峰值 ≥ 1.0R → 止损上移锁 +0.35R（保底 ±0.2%）', desc: '覆盖双边手续费并先落袋一部分确定性利润，这笔单子从此绝不亏损。' },
        { label: '二/三档阶梯 (≥1.5R / ≥2.0R)', formula: '1.5R 锁 +0.85R → ≥2.0R 按 最优价 - max(0.85R, 0.85%) 紧跟', desc: '利润越厚锁得越紧，大肉到手绝不坐过山车吐回。' },
        { label: '大周期均线追踪离场', formula: '激活后沿 15m MA25/MA60 (±0.1%) 推止损 + 15m 收盘破线平仓', desc: '不被 1m 小级别回踩洗下车，直到 15m 级别趋势真正走坏才离场。' }
      ],
      guards: [
        '<strong>反向长影线暂缓而非清零</strong>：开仓当根若遇长上影（多）/长下影（空）<code>&gt;1.5×实体</code>，仅暂缓本根开仓，保留确认进度等下一根修复。',
        '<strong>平仓冷却防反复挨耳光</strong>：平仓后默认冷却 <code>30</code> 根 K 线，震荡尾声不连续追进；但遇反向 1m 极速瀑布/暴拉自动豁免。'
      ],
      recommended: '周期 <code>1m / 15m</code>（或 <code>5m / 1h</code>） ｜ 确认K线 <code>2</code> 根 ｜ 追踪均线 <code>MA25</code> ｜ 冷却 <code>30</code> 根 ｜ 杠杆 <code>5x~8x</code> ｜ 单笔风险 <code>1.0%</code>'
    },

    breakout: {
      key: 'breakout',
      name: '方案 B：单边爆发版',
      code: 'breakout',
      badge: '强单边利器 · 高盈亏比',
      badgeClass: 'bg-success text-white',
      icon: 'fa-bolt',
      colorClass: 'text-success',
      tagline: '15m 强发散开口屏蔽盘整 + MA99 灵敏顺势 + 紧贴大周期 MA25 放量突破切入 + 1.2R 晚锁盈博取主升/主跌大浪',
      diagramNote: '相比方案 A 更克制：大周期均线粘合时坚决空仓；一旦开口强发散或出现 1m 放量突破（门槛比方案 A 更灵敏）则果断切入并拿住大波段。',
      entryPaths: [
        {
          title: '通道一：大周期强发散 + 小周期放量突破进场',
          badge: '强趋势通道',
          badgeCls: 'bg-success-subtle text-success border border-success-subtle',
          items: [
            '<strong>大周期强发散硬门槛</strong>：<code>15m MA7/25/60</code> 顺排 + 两根斜率同向，且三线开口必须满足 <code>|HTF_MA7 - HTF_MA60| &gt; 0.6 × HTF_ATR14</code>，直接把横盘粘合期全部挡在门外；',
            '<strong>MA99 宏观生命线 + 双重防追高</strong>：收盘位于 <code>15m MA99</code>（无则回退 <code>MA200</code>）顺势侧；大周期门禁要求 <code>|价 - HTF_MA25| ≤ 2.2×HTF_ATR</code>，小周期开仓再收紧至 <code>≤ 1.8×HTF_ATR</code>（只做刚启动或回踩 15m MA25 附近的单子）；',
            '<strong>小周期量价齐升验证</strong>：<code>Close &gt; MA7 &gt; MA25 &gt; MA60</code>、<code>MA7</code> 斜率向上、<strong>当根必须收同向实体线（多头阳线/空头阴线）</strong>，且近 3 根均量 <code>≥ 0.85 × 前20根均量</code>（拒绝无量虚破）。'
          ]
        },
        {
          title: '通道二：高灵敏 1m 极速突破通道（比方案 A 更早捕捉 V 反/破位）',
          badge: '灵敏极速',
          badgeCls: 'bg-info-subtle text-info border border-info-subtle',
          items: [
            '<strong>更低启动门槛</strong>：近 5 根均量 <code>≥ 1.7x</code>（方案A为2.0x），5 根累计波幅 <code>≥ max(2.8×1m_ATR, 0.4%)</code>（方案A为3.8×/0.5%）；',
            '<strong>免等慢速 MA25×MA60 交叉</strong>：只要突破 <code>15m MA60 &amp; MA99</code>，小周期满足 <code>Close &gt; MA7 &gt; MA25</code> 且站上 <code>MA60</code>、双线斜率向上即可切入，第一时间抓破位第一波；',
            '<strong>紧凑乖离保护 + 反向豁免冷却</strong>：乖离上限 <code>4.5 × eff_ATR</code>，反向极速行情同样无视冷却期立即反手。'
          ]
        }
      ],
      stopAndExit: [
        { label: '初始止损 (1R)', formula: '常规: clamp(max(|入场-HTF_MA60|, 1.8×HTF_ATR), 0.8%, 1.4%) ｜ 极速: [0.45%, 0.75%]', desc: '常规单直接锚定 15m MA60 结构防守位（封顶 1.4%），结构不破不轻易止损。' },
        { label: '一档锁盈 (≥1.2R)', formula: '浮盈峰值 ≥ 1.2R → 止损锁 +0.35R（比方案 A 晚 0.2R 激活）', desc: '给突破后的正常回踩确认留足呼吸空间，避免刚突破就被保本扫出局。' },
        { label: '二/三档阶梯 (≥1.5R / ≥2.0R)', formula: '1.5R 锁 +0.85R → ≥2.0R 按 最优价 - max(0.85R, 1.0%) 追踪', desc: '≥2.0R 回撤缓冲放宽至 1.0%（方案A为0.85%），更能扛住大行情途中的剧烈洗盘。' },
        { label: '大周期均线追踪离场', formula: '激活后沿 15m MA25/MA60 推止损 + 15m 收盘破线平仓', desc: '顺应单边主浪，吃尽整段趋势鱼身。' }
      ],
      guards: [
        '<strong>出手更少但质量更高</strong>：因要求 <code>0.6×HTF_ATR</code> 强发散 + 量能验证 + 紧贴 <code>HTF_MA25</code>，震荡市信号极少，适合专抓突破大行情。',
        '<strong>MA99 比 MA200 转向更快</strong>：在中级单边趋势切换时比 MA200 更早顺应新方向。'
      ],
      recommended: '周期 <code>1m / 15m</code> 或 <code>5m / 1h</code> ｜ 确认K线 <code>2 ~ 3</code> 根 ｜ 追踪均线 <code>MA25</code> ｜ 冷却 <code>30</code> 根 ｜ 杠杆 <code>5x~8x</code> ｜ 单笔风险 <code>1.0%</code>'
    },

    ribbon: {
      key: 'ribbon',
      name: '方案 C：双均线贴线版',
      code: 'ribbon',
      badge: 'MA7/25 单边波段 · 早切入',
      badgeClass: 'bg-info text-dark fw-bold',
      icon: 'fa-wave-square',
      colorClass: 'text-info',
      tagline: '15m 趋势发散护航 + 1m 连续贴 MA7 单侧推进（影线不破 MA25）+ 单轮金死叉限做 1 单 + 紧凑 R-Ratchet 收割',
      diagramNote: '专为「贴着均线一路小碎步单边推升/阴跌」设计：进场严卡影线不破 MA25，进场后免疫 1m 小死叉噪音，靠 0.9R/1.35R/1.8R 紧凑锁盈离场。',
      entryPaths: [
        {
          title: '第一步：大周期（15m）趋势发散过滤',
          badge: '大周期门禁',
          badgeCls: 'bg-info-subtle text-info border border-info-subtle',
          items: [
            '<strong>三线顺排 + 斜率共振 + MA200 顺势</strong>：<code>15m MA7/25/60</code> 同向排列、<code>MA25/MA60</code> 斜率同向且位于 <code>MA200</code> 顺势侧（同样支持早期宏观反转豁免）；',
            '<strong>发散度过滤盘整</strong>：要求 <code>|HTF_MA7 - HTF_MA60| &gt; 0.40 × HTF_ATR14</code>，屏蔽大周期横盘麻花区。'
          ]
        },
        {
          title: '第二步：1m 贴线连击确认 + 7 重挂起门禁（未过仅等待、不清零连击！）',
          badge: '贴线状态机',
          badgeCls: 'bg-primary-subtle text-primary border border-primary-subtle',
          items: [
            '<strong>贴线核心形态</strong>：<code>Close &gt; MA7 &gt; MA25 &gt; MA60</code>，且<strong>整根 K 线影线绝不触碰 MA25</strong>（做多 <code>最低价 &gt; MA25</code>，做空 <code>最高价 &lt; MA25</code>），连续满足 <code>N</code> 根确认；',
            '<strong>单轮交叉周期锁（防重入追尾）</strong>：每一轮 <code>1m MA7×MA25</code> 金叉/死叉周期内<strong>最多只允许开仓 1 次</strong>！止盈/止损后必须等双均线反向交叉重置，才解锁下一波；',
            '<strong>其余 6 重就绪校验</strong>：HTF 方向就绪 → <code>1m ATR/价 ≥ 0.09%</code>（拒死水盘）→ <code>|MA7-MA25|</code> 丝带开口较 2 根前扩大 → <code>MA7/25</code> 斜率双双向上 → 紧凑乖离 <code>|Close-MA25| ≤ 2.0×ATR</code> → 无反向长影线。任一未满足时保持满格确认挂起等待，一旦达标立即切入。'
          ]
        }
      ],
      stopAndExit: [
        { label: '初始止损 (1R)', formula: 'clamp(max(1.6×HTF_ATR, 1.5×|入场 - 1m_MA25|), 0.65%, 1.1%)', desc: '结合 15m 波动率与 1m MA25 贴线结构距离，控制在 0.65%~1.1% 适中带宽。' },
        { label: '未锁盈前抗噪音保护', formula: '仅当 MA7×MA25 交叉 且 跌穿 1m_MA60 ± 4.5×ATR 时提前止损', desc: '彻底解决传统双均线策略“1m 稍微回踩假死叉就割在最低点”的痛点。' },
        { label: '一/二档紧凑锁盈', formula: '≥0.9R 早锁 +0.38R（保底±0.25%）→ ≥1.35R 锁 +0.85R', desc: '比方案 A/B 更早锁定利润，契合贴线短波段节奏。' },
        { label: '三档紧贴收割 (≥1.8R)', formula: '峰值 ≥ 1.8R → 按 最优价 - max(0.60R, 0.60%) 紧贴追踪', desc: '锁盈激活后完全由 R-Ratchet 动态止损接管离场，干脆利落落袋。' }
      ],
      guards: [
        '<strong>挂起不丢进度机制</strong>：贴线连击满 N 根后若因乖离略大或等 15m 收线暂缓，只要 K 线仍贴在 MA7 上且未破 MA25，下一根达标即刻进场。',
        '<strong>严禁同一波反复追单</strong>：单轮交叉锁从机制上杜绝了一波行情止盈后在高位二次接盘。'
      ],
      recommended: '周期 <code>1m / 15m</code>（或 <code>5m / 1h</code>） ｜ 确认K线 <code>2 ~ 3</code> 根 ｜ 离场 <code>R-Ratchet 紧贴锁盈</code> ｜ 冷却 <code>20 ~ 30</code> 根 ｜ 杠杆 <code>5x~8x</code>'
    },

    classic: {
      key: 'classic',
      name: '经典多均线版',
      code: 'classic',
      badge: '1h / 4h 跨日长波段',
      badgeClass: 'bg-warning text-dark fw-bold',
      icon: 'fa-layer-group',
      colorClass: 'text-warning',
      tagline: '规则最纯粹透明：大周期不逆势即放行 + 本周期三线严格三连升发散 + 本周期 MA60 结构止损 + 自定义保本与均线追踪',
      diagramNote: '唯一完全尊重交易对自定义「追踪触发 R」与「保本缓冲 %」的策略，沿本周期 MA25/MA60 慢推止损，专为 1h/4h 低频长线趋势设计。',
      entryPaths: [
        {
          title: '第一步：大周期（如 4h）宽松非逆势门禁',
          badge: '宽松顺势',
          badgeCls: 'bg-warning-subtle text-warning border border-warning-subtle',
          items: [
            '<strong>不逆大势即放行</strong>：仅检查高级框架 <code>MA7 / MA25 / MA60</code> 是否构成<strong>反向</strong>三线排列；只要大周期处于顺向排列，或处于均线交织的趋势转换初期，均允许小周期寻找买点；',
            '<strong>设计初衷</strong>：在 <code>1h / 4h</code> 大周期下，若苦等 <code>4h MA200</code> 与三线斜率全部走好，往往已错过大半段行情，因此采用“大周期只拦逆势、本周期严卡形态”。'
          ]
        },
        {
          title: '第二步：本周期（如 1h）严格三线排列 + 连续 3 根斜率发散',
          badge: '标准形态',
          badgeCls: 'bg-primary-subtle text-primary border border-primary-subtle',
          items: [
            '<strong>严格三线顺排 + 逐根发散</strong>：<code>Close &gt; MA7 &gt; MA25 &gt; MA60</code>（空头反之），且最近连续 3 根 K 线的 <code>MA7</code> 与 <code>MA25</code> 必须<strong>严格逐根递增/递减</strong>（<code>t-2 &lt; t-1 &lt; t</code>）；',
            '<strong>防追高 + 防插针</strong>：<code>|Close - MA25| ≤ 2.5 × ATR14</code>，连续满足 <code>N</code> 根确认 K 线（推荐 <code>3</code> 根）且开仓当根无反向长影线。'
          ]
        }
      ],
      stopAndExit: [
        { label: '初始止损 (1R)', formula: '本周期 MA60（若 MA60 在不利侧取信号K线极值），保底距离 0.3%', desc: '完全按本周期均线技术结构定损，逻辑直观清晰。' },
        { label: '自定义触发保本', formula: '浮盈达交易对「追踪触发 R」(默认0.88R) → 止损移至 入场价 ± 保本%(默认0.3%)', desc: '可在交易对编辑弹窗中针对不同币种自由微调触发 R 与保本缓冲比例。' },
        { label: '本周期均线追踪上移', formula: '激活后每根已收盘本周期 K 线将止损推至 MA25 或 MA60 (±0.05%)', desc: '止损线随本周期均线稳步抬升，锁定波段浮盈。' },
        { label: '破线趋势终结平仓', formula: '本周期已收盘 K 线跌破（多）/ 涨破（空）所选追踪均线即平仓', desc: '不设固定止盈上限，单边大牛熊可一单拿数天吃满整段主浪。' }
      ],
      guards: [
        '<strong>唯一适配 1h / 4h 大周期的方案</strong>：方案 A/B/C 均针对短周期（1m/15m、5m/1h）设计了大周期 ATR 止损，大周期请务必选择经典版。',
        '<strong>完全可调参数</strong>：交易对设置中的「追踪触发 R」「保本缓冲 %」「追踪均线 MA25/MA60」在经典版下全部直接生效。'
      ],
      recommended: '周期 <code>1h / 4h</code> ｜ 确认K线 <code>3</code> 根 ｜ 追踪均线 <code>MA60</code>（稳）或 <code>MA25</code>（敏） ｜ 触发R <code>0.88~1.2R</code> ｜ 冷却 <code>0</code>（关闭） ｜ 杠杆 <code>3x~8x</code>'
    }
  };

  const MODE_ORDER = ['balanced', 'breakout', 'ribbon', 'classic'];

  function renderModalContent(mode) {
    const s = STRATEGIES[mode] || STRATEGIES.balanced;

    const tabsHtml = MODE_ORDER.map((k) => {
      const item = STRATEGIES[k];
      const activeCls = k === s.key ? 'active' : '';
      return `
        <button type="button" class="strat-tab-pill ${activeCls}" data-mode="${item.key}">
          <i class="fa-solid ${item.icon}"></i>
          <span>${item.name}</span>
        </button>`;
    }).join('');

    const pathsHtml = s.entryPaths.map((p, idx) => `
      <div class="strat-step-card mb-2">
        <div class="d-flex flex-wrap align-items-center justify-content-between gap-2 mb-2">
          <div class="fw-bold d-flex align-items-center">
            <span class="strat-step-num bg-primary text-white">${idx + 1}</span>
            <span>${p.title}</span>
          </div>
          <span class="badge ${p.badgeCls}">${p.badge}</span>
        </div>
        <ul class="small text-secondary mb-0 ps-3" style="line-height:1.68;">
          ${p.items.map((li) => `<li class="mb-1">${li}</li>`).join('')}
        </ul>
      </div>
    `).join('');

    const exitStepsHtml = s.stopAndExit.map((st, idx) => `
      <div class="col-md-6">
        <div class="strat-step-card">
          <div class="d-flex align-items-center mb-1">
            <span class="strat-step-num ${idx === 0 ? 'bg-danger text-white' : 'bg-success text-white'}">${idx + 1}</span>
            <strong class="small">${st.label}</strong>
          </div>
          <div class="mb-1"><span class="strat-formula-pill">${st.formula}</span></div>
          <div class="small text-secondary" style="line-height:1.55;">${st.desc}</div>
        </div>
      </div>
    `).join('');

    const guardsHtml = s.guards.map((g) => `
      <div class="col-md-6">
        <div class="strat-guard-chip text-secondary">${g}</div>
      </div>
    `).join('');

    return `
      <!-- Top quick switcher -->
      <div class="d-flex flex-wrap align-items-center justify-content-between gap-2 mb-3 pb-2 border-bottom border-secondary-subtle">
        <div class="strat-modal-tabs" id="stratModalTabs">${tabsHtml}</div>
        <span class="badge ${s.badgeClass}">${s.badge}</span>
      </div>

      <!-- One-line positioning banner -->
      <div class="strat-hero-banner mb-3">
        <div class="d-flex flex-wrap align-items-center gap-2 mb-1">
          <span class="fw-bold fs-6 ${s.colorClass}"><i class="fa-solid ${s.icon} me-1"></i>${s.name}</span>
          <code class="small">strategy_mode = "${s.code}"</code>
        </div>
        <div class="small text-secondary">${s.tagline}</div>
      </div>

      <!-- Section 1: Entry Diagram + Entry Conditions -->
      <div class="row g-3 mb-3 align-items-stretch">
        <div class="col-lg-6 d-flex flex-column">
          <div class="strat-diagram-box h-100 d-flex flex-column justify-content-between">
            <div class="strat-diagram-caption">
              <span class="fw-semibold text-light"><i class="fa-solid fa-chart-candlestick me-1 text-info"></i>图 1：开仓形态与过滤边界示意图</span>
              <span>
                <span class="strat-legend-dot"><span class="strat-legend-line" style="background:#f59e0b;"></span>MA7</span>
                <span class="strat-legend-dot"><span class="strat-legend-line" style="background:#ec4899;"></span>MA25</span>
                <span class="strat-legend-dot"><span class="strat-legend-line" style="background:#a855f7;"></span>MA60</span>
              </span>
            </div>
            ${renderEntrySvg(s.key)}
            <div class="small mt-1" style="color:#94a3b8;font-size:11.5px;line-height:1.5;">
              <i class="fa-solid fa-circle-info me-1 text-info"></i>${s.diagramNote}（注：图以做多为例，做空完全镜像对称，且仅读取<strong>已完整收盘 K 线</strong>）
            </div>
          </div>
        </div>
        <div class="col-lg-6 d-flex flex-column justify-content-between">
          ${pathsHtml}
        </div>
      </div>

      <!-- Section 2: Stop-Loss & R-Ratchet Exit Diagram + 4-stage Cards -->
      <div class="mb-3">
        <div class="fw-bold mb-2 d-flex align-items-center gap-2">
          <i class="fa-solid fa-stairs text-success"></i>
          <span>持仓保护、动态阶梯锁盈（R-Ratchet）与平仓离场全流程</span>
        </div>
        <div class="row g-3 align-items-stretch">
          <div class="col-lg-6">
            <div class="strat-diagram-box h-100">
              <div class="strat-diagram-caption">
                <span class="fw-semibold text-light"><i class="fa-solid fa-shield-heart me-1 text-warning"></i>图 2：止损上移与锁盈轨迹（1R = 初始止损距离）</span>
                <span>
                  <span class="strat-legend-dot"><span class="strat-legend-line" style="background:#10b981;"></span>价格浮盈</span>
                  <span class="strat-legend-dot"><span class="strat-legend-line" style="background:#f59e0b;"></span>动态止损线</span>
                </span>
              </div>
              ${renderExitSvg(s.key)}
            </div>
          </div>
          <div class="col-lg-6">
            <div class="row g-2 h-100">
              ${exitStepsHtml}
            </div>
          </div>
        </div>
      </div>

      <!-- Section 3: Anti-trap Guardrails & Recommended Config -->
      <div class="row g-2 mb-2">
        ${guardsHtml}
      </div>
      <div class="p-2 px-3 rounded border border-secondary-subtle small d-flex flex-wrap align-items-center justify-content-between gap-2" style="background:var(--bg-elevated);">
        <div><i class="fa-solid fa-sliders me-1 text-primary"></i><strong>推荐实战参数：</strong><span class="text-secondary">${s.recommended}</span></div>
        <span class="text-secondary" style="font-size:11.5px;">含双边手续费(0.08%)+滑点(0.02%)以损定仓</span>
      </div>
    `;
  }

  function openStrategyDetailModal(mode) {
    const modalEl = document.getElementById('strategyDetailModal');
    const bodyEl = document.getElementById('strategyDetailModalBody');
    if (!modalEl || !bodyEl) return;

    const targetMode = STRATEGIES[mode] ? mode : 'balanced';
    bodyEl.innerHTML = renderModalContent(targetMode);

    if (window.bootstrap && window.bootstrap.Modal) {
      const inst = window.bootstrap.Modal.getOrCreateInstance(modalEl);
      inst.show();
    }
  }

  function initStrategyGuide() {
    document.addEventListener('click', (ev) => {
      const triggerBtn = ev.target.closest('[data-strategy-detail]');
      if (triggerBtn) {
        ev.preventDefault();
        ev.stopPropagation();
        const mode = triggerBtn.getAttribute('data-strategy-detail');
        openStrategyDetailModal(mode);
        return;
      }

      const tabBtn = ev.target.closest('#stratModalTabs [data-mode]');
      if (tabBtn) {
        ev.preventDefault();
        const nextMode = tabBtn.getAttribute('data-mode');
        const bodyEl = document.getElementById('strategyDetailModalBody');
        if (bodyEl && STRATEGIES[nextMode]) {
          bodyEl.innerHTML = renderModalContent(nextMode);
        }
      }
    });
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initStrategyGuide);
  } else {
    initStrategyGuide();
  }

  window.openStrategyDetailModal = openStrategyDetailModal;
})();
