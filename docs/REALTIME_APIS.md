# A 股免费在线行情接口参考（实测整理）

> 实测日期：2026-12-07（周一 A 股盘中时段 09:24–10:41 实测）。  
> 本文档整理当前免 Token 可用的免费在线行情接口，写明适用场景、调用限制、解析细节和常见坑点，方便自部署看盘与多源容灾选型。

---

## 1. 接口总览与选型建议

| 数据源 | 接口类型 | 当前状态 | 单次批量 | 适用场景 |
| :--- | :--- | :---: | :---: | :--- |
| **腾讯 `qt.gtimg.cn`** | 实时五档快照 | ✅ 稳定 | ✅ 50–100 只 | **盘中批量盯盘主源**、自选实时报价 |
| **新浪 `hq.sinajs.cn`** | 实时五档快照 | ✅ 稳定 | ✅ 50–100 只 | **盘中批量盯盘备源**（必须带 `Referer`） |
| **腾讯 `ifzq.gtimg.cn`** | 分时 / 分钟 K / 日 K | ✅ 稳定 | 单股 | Web 盘中 `1m/5m/15m/30m/60m` 与日线补充 |
| **新浪 `money.finance.sina.com.cn`** | `5m/15m/30m/60m/日` K 线 | ✅ 可用 | 单股 | 分钟 K 线备源（不支持 `1m`） |
| **开盘啦 `apphq.longhuvip.com`** | 单股盘口 / 1m 分时 / 情绪 / 题材 | ✅ 部分可用 | 单股 / 榜单 | 当日分时均价、涨停/风险提示、短线情绪与题材强度 |
| **BaoStock** | 历史日线 / `5m–60m` K 线 | ✅ 稳定 | 单股串行 | 盘后历史数据兜底（**无盘中实时**） |
| **东方财富 `push2` / `push2his`** | 快照 / 分钟 K 线 | ⚠️ 极不稳定 | - | 当前频繁返回空回复断开，**不建议做主源** |
| **通达信 `pytdx`（TCP 7709）** | 快照 / 分钟 K 线 | ⚠️ 节点老化 | 批量 | 多数公开旧 IP 握手超时或返回空，需握手探活 + 备源 |

---

## 2. 可用接口详解与调用方法

### 2.1 腾讯实时快照（推荐盯盘主源）

- **地址**：`GET https://qt.gtimg.cn/q=<代码列表>`
- **代码格式**：交易所小写前缀 + 6 位代码，逗号分隔。支持沪市 `sh600519`、深市 `sz000001`、北交所 `bj920799`、指数 `sh000001` / `sz399001`。
- **返回格式**：`GBK` 编码文本，每只股票一行 `v_sz000001="51~平安银行~000001~..."`，按波浪线 `~` 切分（约 88 个字段）。

**调用示例：**

```bash
curl -sS "https://qt.gtimg.cn/q=sz000001,sh600519,bj920799,sh000001" | iconv -f gbk -t utf-8
```

```python
import httpx

def fetch_tencent_quotes(codes: list[str]) -> list[dict]:
    # codes 示例: ["sz000001", "sh600519", "bj920799"]
    url = f"https://qt.gtimg.cn/q={','.join(codes)}"
    resp = httpx.get(url, timeout=5.0)
    resp.raise_for_status()
    rows = []
    for line in resp.content.decode("gbk", errors="replace").splitlines():
        if '="' not in line:
            continue
        body = line.split('="', 1)[1].rsplit('"', 1)[0]
        f = body.split("~")
        if len(f) < 50 or not f[3]:
            continue
        rows.append({
            "name": f[1],
            "code": f[2],
            "last": float(f[3]),
            "pre_close": float(f[4]),
            "open": float(f[5]),
            "vol_lot": float(f[6]),          # 单位：手（×100 为股）
            "bid1": float(f[9]),
            "ask1": float(f[19]),
            "ts": f[30],                     # YYYYMMDDHHMMSS
            "pct_chg": float(f[32]),
            "high": float(f[33]),
            "low": float(f[34]),
            "amount_wan": float(f[37]),      # 单位：万元（f[35] 第三段为元）
            "turnover_pct": float(f[38] or 0),
            "vol_ratio": float(f[49] or 0),
        })
    return rows
```

- **调用限制**：免登录，建议单次不超过 60–80 只股票，轮询间隔 >= 3 秒；非交易时段自动休眠，避免无效请求。
- **注意点**：
  - 编码必须是 **`GBK`**，直接用 `UTF-8` 解码会报错；
  - 成交量 `f[6]` 单位为**手**，成交额 `f[37]` 单位为**万元**（如需精确到元，取 `f[35]` 按 `/` 切分后的第 3 段）；
  - 北交所自 2025 年起统一迁移至 `920xxx` 代码段（如 `bj920799`），旧 `83xxxx` 代码可能已停更。

---

### 2.2 腾讯分时、分钟 K 线与日 K 线

#### (1) 当日 1 分钟实时分时
- **地址**：`GET https://web.ifzq.gtimg.cn/appstock/app/minute/query?code=sz000001`
- **数据路径**：`data.<code_with_prefix>.data.data`
- **单条格式**：`"0931 12.15 32617 39608014.55"` → `HHMM`、价格、**当日累计成交量（手）**、**当日累计成交额（元）**。
- **注意点**：量额是当日累加值，计算单分钟量额必须与前一分钟做差分。

#### (2) 多周期实时分钟 K 线（`m1 / m5 / m15 / m30 / m60`）
- **地址**：`GET https://ifzq.gtimg.cn/appstock/app/kline/mkline?param=sz000001,m5,,320`
- **数据路径**：`data.<code_with_prefix>.<freq>`（同时附带 `qt` 实时快照）
- **单条格式**：`["202612071045", "12.09", "12.11", "12.12", "12.09", "4781.00", {}, "0.25"]`
  - 字段顺序为：**`[时间, open, close, high, low, vol(手), ...]`**（注意是 **O-C-H-L**，不是 O-H-L-C！）；
  - 盘中最后一根为未收盘的动态 K 线（例如 10:41 会返回标着 `1045` 的进行中 5m 柱）。

#### (3) 日 / 周 / 月 K 线
- **不复权地址**：`GET https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=sz000001,day,,,60,`
- **前复权地址**：`GET https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=sz000001,day,,,60,qfq`
- **数据路径**：不复权取 `data.<code_with_prefix>.day`，前复权取 `qfqday`；单条顺序同样为 `[YYYY-MM-DD, open, close, high, low, vol(手)]`。
- **注意点**：
  - 不复权请求**末尾必须保留空逗号**（`,,,60,`），漏写会返回 `{"code":1,"msg":"bad params"}`；
  - 仅用于临时看盘补充，**严禁将在线静态前复权结果写入本地历史行情湖**（历史回测应统一拿不复权原价 + 本地 `adj_factor` 动态计算）。
- **调用限制**：单股请求，单次通常返回最近几百根（常见上限 320–640 根），建议加本地短缓存（盘中 10–30 秒 TTL）避免重复拉取。

---

### 2.3 新浪实时快照与分钟 K 线（推荐备源）

#### (1) 批量实时快照
- **地址**：`GET https://hq.sinajs.cn/list=sz000001,sh600519,bj920799,sh000001`
- **必需请求头**：`Referer: https://finance.sina.com.cn/`（**不带直接返回 `403 Forbidden`**）
- **返回格式**：`GBK` 编码，每行 `var hq_str_sz000001="平安银行,12.150,12.190,12.110,..."`，逗号分隔：
  - `[0]` 名称、`[1]` 今开、`[2]` 昨收、`[3]` 现价、`[4]` 最高、`[5]` 最低、`[6]` 买一价、`[7]` 卖一价、`[8]` 成交量（**个股单位为股，指数单位为手**）、`[9]` 成交额（元）、`[10..29]` 买一~买五量/价与卖一~卖五量/价、`[30]` 日期、`[31]` 时间。

```bash
curl -sS -H "Referer: https://finance.sina.com.cn/" \
  "https://hq.sinajs.cn/list=sz000001,sh600519" | iconv -f gbk -t utf-8
```

#### (2) 分钟 / 日 K 线
- **地址**：`GET https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData?symbol=sz000001&scale=5&ma=no&datalen=100`
- **必需请求头**：`Referer: https://finance.sina.com.cn/`
- **参数说明**：`scale` 支持 `5 / 15 / 30 / 60 / 240`（**不支持 `1` 分钟**）；`datalen` 单次上限约 `1023`。
- **返回格式**：标准 JSON 数组 `[{"day":"2026-12-07 10:40:00","open":"12.080","high":"12.110","low":"12.070","close":"12.090","volume":"1799065"}]`（`volume` 单位为**股**）。
- **调用限制**：快照接口容忍度较高（3 秒一轮批量拉 50–100 只通常稳定）；K 线接口对高频请求较敏感，容易触发 `456` 或临时封 IP，建议仅作备源并控制单 IP 并发与频率。

---

### 2.4 开盘啦（`apphq.longhuvip.com` / `apphis.longhuvip.com`）

- **请求方式**：`POST` 表单（`application/x-www-form-urlencoded`）
- **通用地址**：
  - 当日实时：`https://apphq.longhuvip.com/w1/api/index.php`
  - 历史回溯：`https://apphis.longhuvip.com/w1/api/index.php`
- **建议请求头与公共参数**：
  - `User-Agent: lhb/5.13.0.9 (com.kaipanla.www; build:0; iOS 16.6.0) Alamofire/4.9.1`
  - 表单固定带上 `apiv=w35`、`PhoneOSNew=1`

#### 当前免登录实测可用接口

| 功能 | 表单参数（`POST`） | 返回要点 |
| :--- | :--- | :--- |
| **单股实时盘口 + 排雷提示** | `c=StockL2Data&a=GetStockPanKou&StockID=000001` | `real` 含毫秒时间、现价、高低开、分时均价、换手、量比、内外盘、涨跌停价、估值；顶层附带 `weituo` 五档、`ZTReason`（涨停原因）、`JianChiDetail`（减持）、`JieJinDetail`（解禁）、`PledgeReason`（质押） |
| **单股当日 1m 分时** | `c=StockL2Data&a=GetStockTrend&StockID=000001` | `trend` 数组每项 `[HH:MM, 价格, 分时均价, 成交量(手), 方向]`，顶层含 `preclose_px` / `begin_px` / `hprice` / `lprice` |
| **全市场实时成交额/情绪** | `c=HomeDingPan&a=MarketOverview` | `info.QuanA`（全A涨跌%、成交额元）、`info.DXQX`（短线情绪分） |
| **全市场涨停/连板高度** | 实时：`c=HomeDingPan&a=ChangeStatistics`<br>历史：`apphis` + `c=HisHomeDingPan&a=ChangeStatistics&Day=YYYY-MM-DD` | `info` 含 `ztjs`（涨停家数）、`df_num`（跌停/大面数）、`strong`（情绪强度）、`lbgd`（最高连板高度） |
| **实时题材板块强度榜** | `c=ZhiShuRanking&a=RealRankingInfo&ZSType=7&Order=1&Type=1&Index=0&st=20` | `list` 含板块代码、名称、强度分、涨跌幅、成交额、主力净流入等 |

```bash
curl -sS -X POST "https://apphq.longhuvip.com/w1/api/index.php" \
  -H "User-Agent: lhb/5.13.0.9 (com.kaipanla.www; build:0; iOS 16.6.0) Alamofire/4.9.1" \
  -d "c=StockL2Data&a=GetStockPanKou&StockID=000001&apiv=w35&PhoneOSNew=1"
```

- **调用限制与已确认的坑**：
  - `GetStockPanKou` / `GetStockTrend` **仅支持单股 6 位纯数字代码**，用逗号拼多股会直接返回 `{"errcode":"1017","errmsg":"数据格式不对！"}`，因此**不适合拿来做 3 秒轮询几十只自选股的盯盘主源**；
  - `HomeDingPan.DaBanList`（涨停梯队 / 炸板池）与 `ZhangTingExpression` 在**无登录态/签名**时会返回全为 `"longhuvip.com"` 的反爬占位数组；
  - 属于非官方移动端接口，App 升级时可能变更 `apiv` 或字段结构，建议低频按需调用（例如点开个股详情或每 1–5 分钟刷一次情绪/题材），不要高频暴力刷。

---

### 2.5 BaoStock（盘后免费历史兜底）

- **接入方式**：Python SDK `baostock`（`bs.login()` → `bs.query_history_k_data_plus(..., frequency="5", adjustflag="3")` → `bs.logout()`）。
- **覆盖范围**：历史日线及 `5 / 15 / 30 / 60` 分钟线，不复权参数为 `adjustflag="3"`。
- **调用限制**：
  - **无盘中实时数据**，当日数据通常在盘后 17:30–18:00 后入库；
  - 底层为单 TCP 会话，不支持多线程共享连接，适合低并发批处理补数。

---

## 3. 当前不稳定 / 易失效接口（避坑说明）

以下接口在 2026-12-07 盘中实测已出现明显可用性问题，接入时务必留备源：

1. **东方财富 `push2.eastmoney.com` / `push2his.eastmoney.com`**
   - 实测现象：高频或非浏览器客户端直接被断开连接（`RemoteProtocolError: Server disconnected without sending a response` / `curl (52) Empty reply from server`），即使补齐 `User-Agent`、`Referer` 与直连（`--noproxy`）仍频繁断流；
   - 额外解析坑：停牌或集合竞价未撮合时段价格字段会返回字符串 `"-"`，且 09:25 偶发返回 `close=0.0` 的异常分钟棒，解析时必须做安全数值转换与 `close <= 0` 过滤。
2. **通达信 `pytdx` 公共主站（TCP 7709）**
   - 实测现象：公开流传的 12 个老 IP 中 9 个 `pytdx` 协议握手超时，其余 3 个握手成功但 `get_security_quotes` 返回空列表；
   - 额外工程坑：TCP `connect` 连通不代表通达信应用层协议可用，探活必须测真实协议握手；遍历主站列表时必须对单个节点包 `try/except`，防止第一个死 IP 直接中断整个循环。

---

## 4. 通用接入注意事项

1. **单位与字段顺序必须归一**：
   - 成交量：腾讯快照 / 腾讯 K 线 / 开盘啦为**手**，新浪个股快照 / 新浪 K 线为**股**（新浪指数又为**手**）；
   - 成交额：新浪与开盘啦为**元**，腾讯快照 `f[37]` 为**万元**；
   - K 线列序：腾讯 `mkline` / `fqkline` 为 **`O-C-H-L`**，新浪 JSON 为显式键名。
2. **盘前、竞价与停牌脏数据防护**：
   - 09:15–09:25 集合竞价和停牌标的可能出现价格为 `0`、`"-"` 或空字符串，解析层不要直接裸调 `float()`，务必统一做容错转换并过滤 `last_price <= 0` 或 `close <= 0` 的无效帧。
3. **非交易时段自动休眠与缓存**：
   - 仅在交易日 `09:15–15:05` 拉取实时接口，盘后、午休、周末和法定节假日自动停止轮询；Web 端加 10–30 秒短时缓存，既防触发限流也省 NAS 带宽。
4. **国内直连分流**：
   - 上述行情接口均为国内站点，如部署环境有旁路由或代理，务必对 `gtimg.cn`、`sinajs.cn`、`sina.com.cn`、`longhuvip.com` 等域名走国内直连，避免绕道海外代理导致高延迟或被盾。
5. **合规与免责**：
   - 以上免费接口均由第三方站点公开提供，**无 SLA 保障**，随时可能限流、改版或停服；仅限个人低频学习研究与自用看盘，请勿高频抓取、转售数据或直接用于无风控的实盘自动下单。
