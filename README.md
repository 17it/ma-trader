# MA 均线单边趋势自动交易系统 (MA Auto Trader)

基于 FastAPI + WebSocket + CCXT + TradingView Lightweight Charts + ECharts 构建的加密货币自动化量化交易、多策略模拟演练与历史回测系统。支持 **实盘（`/`）与模拟盘（`/demo`）双环境隔离**、**四套均线趋势策略热切换与 4 路独立 `$10,000` 模拟盘并行对比** 以及 **全市场合约振幅异动监控推送**。

---

## 🌟 核心特性

1. **多指标周期自由切换**：支持 1分钟 (1m)、5分钟 (5m)、15分钟 (15m) 等周期检测与交易。
2. **多重假突破过滤与连续确认**：
   - 支持设置连续 $N$ 根 K 线（如连续 2~3 根）实体站稳均线同侧才触发信号。
   - 自动检测长影线（影线 > 实体 1.5 倍）进行假突破过滤。
   - 高时间框架（如 15m/1h/4h）大趋势对齐过滤，顺大势做小级别。
3. **多交易对并行观察**：支持同时监控 BTCUSDT、ETHUSDT、SOLUSDT 等多个标的，每个标的独立策略参数与确认计数。
4. **历史数据回测系统**：支持自定义日期区间拉取历史 K 线进行逐根回测，输出胜率、总收益、最大回撤、夏普比率及权益增长曲线。
5. **实时 Telegram 通知**：开仓、平仓（止损/止盈/超时）、信号确认等事件秒级推送至 Telegram。
6. **现代化 Web 控制面板**：
   - **实时图表**：ECharts K线蜡烛图 + MA7(黄)/MA25(粉)/MA60(紫) + 成交量 + 买卖标记点 (▲/▼/×)。
   - **在线设置**：界面直观调节均线周期、连续确认根数、杠杆、风险系数、止盈止损比。
   - **手动模拟下单**：一键模拟开多/开空，测试策略逻辑与资金曲线。
   - **收益率统计**：每日盈亏、胜率、利润因子、各交易对收益对比柱状图。
   - **交易记录追踪**：持仓明细展示，点击单笔订单一键跳转并在 K 线上定位高亮，支持手动一键平仓。

---

## 📁 项目目录结构

```
ma-trader/
├── backend/
│   ├── main.py              # FastAPI 入口、安全响应头与双环境 WebSocket 广播中心
│   ├── auth.py              # PBKDF2 密码哈希、会话 Token 与防暴力破解限流
│   ├── database.py          # SQLite WAL 数据库模型、自动迁移与复利权益核算
│   ├── models.py            # Pydantic API 请求与响应数据结构
│   ├── config.py            # 全局与模拟盘（paper:*）双环境配置缓存管理
│   ├── strategy.py          # 四套策略内核（方案A/方案B/方案C/经典）+ 动态阶梯锁盈引擎
│   ├── data_feed.py         # Binance 合约 K 线、账户总权益/可用保证金与行情模块
│   ├── binance_ws.py        # Binance 官方实时 Ticker WebSocket 流与代理管理
│   ├── market_anomaly.py    # 全市场 !miniTicker@arr 振幅异动实时扫描与 TG 推送
│   ├── executor.py          # 交易执行器（原生 Algo 条件止损同步、对账与模拟撮合）
│   ├── trader.py            # 多标的/多机器人异步调度与退出监控
│   ├── backtester.py        # 零未来函数历史回测引擎
│   ├── backtest_cache.py    # SQLite 历史已收盘 K 线增量缓存
│   ├── notifier.py          # Telegram 机器人推送通知（自动敏感信息脱敏）
│   └── routers/
│       ├── auth.py          # 登录、登出与改密路由
│       ├── settings.py      # 双环境设置、交易对管理与服务器资源监控 API
│       ├── trading.py       # 实盘/4路模拟盘启停、交易存档与 K 线复盘 API
│       ├── backtest.py      # 异步回测任务管理与详情 API
│       └── stats.py         # 收益率、利润因子与最大回撤统计 API
├── frontend/
│   ├── index.html           # Web 控制面板单页面（`/` 实盘与 `/demo` 模拟盘自适应）
│   ├── css/
│   │   └── style.css        # 响应式深色/浅色主题样式
│   └── js/
│       ├── auth.js          # 登录态拦截与强制改密控制
│       ├── app.js           # 前端主控制器、多模拟盘调度与 WebSocket 处理
│       ├── chart.js         # Lightweight Charts K线/买卖点复盘弹窗 & ECharts 统计图
│       ├── settings.js      # 全局设置、服务器监控与交易对管理
│       └── backtest.js      # 回测参数联动与结果渲染
├── tests/                   # 自动化安全与交易逻辑回归单测套件
├── data/                    # SQLite 数据库持久化目录 (0700)
├── logs/                    # 运行日志保存目录
├── requirements.txt         # Python 依赖清单
├── .env.example             # 环境变量示例
├── install.sh               # Ubuntu 一键安装与 Systemd 部署脚本
├── run.sh                   # 本地/生产启动脚本 (默认 127.0.0.1:8080)
└── README.md
```

---

## 🚀 Ubuntu 服务器一键极速部署（推荐）

进入项目目录后，直接执行内置的一键安装脚本，全自动安装依赖、创建虚拟环境并配置 Systemd 后台自启服务：

```bash
cd ma-trader

# 赋予执行权限并运行一键安装脚本
chmod +x install.sh
./install.sh
```

脚本默认仅监听 `127.0.0.1:8080`（避免明文 HTTP 直接暴露到公网）。请通过 **Nginx + HTTPS 反向代理** 或 **SSH 隧道**（`ssh -L 8080:127.0.0.1:8080 user@服务器IP` 后访问 `http://127.0.0.1:8080`）访问控制台。

> 🔐 **管理员凭证与安全策略**：
> - 初始账号：`admin`
> - 初始密码：可在 `.env` 中通过 `ADMIN_PASSWORD` 指定；如未指定，首次启动会自动生成随机强密码并写入 `data/admin_initial_password.txt`（仅当前用户可读 `0600`）。
> - 首次登录后系统会强制要求修改密码（至少 8 位且包含字母和数字）。

详细手动部署与 Nginx + HTTPS 反向代理配置见：[DEPLOY.md](DEPLOY.md)。

---

## 🔄 配置为 Ubuntu 后台守护服务 (systemd)

为了确保服务器重启后自动运行，且在异常退出时自动拉起，建议配置为 systemd 服务：

```bash
# 创建服务配置文件
sudo nano /etc/systemd/system/ma-trader.service
```

粘贴以下内容（将其中的 `/home/ubuntu/ma-trader` 替换为你的实际项目路径）：

```ini
[Unit]
Description=MA Auto Trader Web Service
After=network.target

[Service]
Type=simple
User=ubuntu
WorkingDirectory=/home/ubuntu/ma-trader
ExecStart=/home/ubuntu/ma-trader/run.sh
Restart=always
RestartSec=5
Environment=PYTHONUNBUFFERED=1

[Install]
WantedBy=multi-user.target
```

激活并启动服务：

```bash
sudo systemctl daemon-reload
sudo systemctl enable ma-trader
sudo systemctl start ma-trader

# 查看实时运行状态与日志
sudo systemctl status ma-trader
journalctl -u ma-trader -f
```

---

## ⚙️ 策略与风控逻辑说明

### 1. 四大内置策略方案
- **方案 A：高胜率均衡版（`balanced`，默认）**：高级框架 `MA7/25/60` 顺排 + 斜率向上 + `MA200` 顺势过滤，配合 `1m` 爆量极速单边通道与 `2.0×HTF_ATR` 波段止损。另有「防追空/追多」宏观偏离上限：常规偏离 15m `MA200` 超过 `max(10%, 6×HTF_ATR/MA200)` 时不开仓（含极速通道）；若识别为大涨/大跌单边中继（`|MA7-MA60|≥1.2×HTF_ATR` 且贴近 `MA25`）自动放宽至 `max(18%, 9×HTF_ATR/MA200)`，大级别 V 型反转跨过 `MA99` 时自动切换 `MA99` 接管。
- **方案 B：单边爆发版（`breakout`）**：高级框架均线强发散（`|MA7 - MA60| > 0.6×HTF_ATR`）+ `MA99` 顺势过滤 + `1m` 灵敏放量突破，专注流畅主升/主跌浪。
- **方案 C：双均线贴线版（`ribbon`）**：`15m` 趋势共振过滤 + `1m` 连续贴 `MA7` 单侧推进且不破 `MA25`（单轮交叉周期限做 1 单），提早捕捉波段初段。
- **经典多均线版（`classic`）**：标准双周期三线共振 + 小周期 `MA60` 结构止损，支持按交易对自定义触发 R 与均线轨道（适合 `1h/4h` 低频波段）。

### 2. 风控与动态阶梯锁盈（R-Ratchet）
- **含摩擦以损定仓**：将预估双边手续费与滑点计入单笔风险分母，实盘按账户总权益计风险额并用可用保证金限制最大名义仓位。
- **原生条件止损保护**：实盘开仓成交即挂币安 `STOP_MARKET (reduceOnly)` 条件单（挂单失败自动紧急市价平仓，移动止损“先挂新单、再撤旧单”零裸露窗口）。
- **无上限动态追踪止盈**：浮盈达激活阈值后自动锁定正收益，随浮盈峰值（`best_price` 持久化落库）逐级上移锁盈线，并结合大周期/本周期均线追踪吃满单边趋势。

---

## 📱 Telegram 机器人设置

1. 在 Telegram 中搜索 `@BotFather`，发送 `/newbot` 根据提示创建机器人并获取 `API Token`。
2. 将机器人加入你的通知群组或频道，或给机器人发送一条消息。
3. 访问 `https://api.telegram.org/bot<YOUR_TOKEN>/getUpdates` 获取你的 `chat_id`。
4. 在 Web 控制面板的【设置】选项卡中填入 Token 与 Chat ID 并点击保存，即可开启推送。
# ma-trader
