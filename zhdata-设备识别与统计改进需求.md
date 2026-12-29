# zhdata 设备识别与统计改进需求（R1–R3）

状态：**需求提案，未实现**。本文只提需求，不含代码改动；实现落地后应把定稿语义并回
`zhdata-核心接口文档.md` §3.6 与 s-ui 契约 `docs/zhdata-admin-api.md` §1.3/§8。

- 提出方：s-ui 面板（ZY15 onlines 工作，见 §7）。
- 相关契约（现状）：s-ui `docs/zhdata-admin-api.md` §1.3（`GET /v1/stats`）、§8
  （`GET /v1/sessions`）；核心侧 `zhdata-核心接口文档.md` §3.4（设备数定义与
  `max_devices`）、§3.6（admin API 实现说明）。
- 相关代码（仅供定位，本文不改）：`admin.go`（`adminUserStats`、`listSessions`）、
  `session.go`（`a.conns`，键 `uuid:device:slot`）。

## 1. 背景与谁在要

s-ui 面板要给每个用户展示「在线设备数」。对 zhdata 入站，面板**无法从连接自行推断设备**：
一个 zhdata 客户端进程默认把一台设备扇出成最多 32–64 条并发隧道连接
（zhenhanvn zhdata 节点默认 `conns=32`、`portspan=32`；slot 上限 64；
见 s-ui `docs/zhdata-admin-api.md` §3，约 183–190 行，及 `ZhDataExtraItem.cs` 默认值）。
所以设备数只能取核心自己的数：`GET /v1/stats` 里按 uuid 的 `devices`
（与 `max_devices` 强制用的同一张 device 表，接口文档 §3.4/§3.6）。

面板现有的取数路径（s-ui 契约 §8 末段）：zhdata 入站的在线设备数 =
该入站 `GET /v1/stats` 各 uuid `devices` 求和，装进 onlines JSON 的
`inboundCounts`。也就是说，**核心的 `devices` 数字直接上面板首页**。

## 2. 现状回顾（契约摘录）

- `GET /v1/stats`（契约 §1.3）→ `users[]` 每行
  `{uuid, devices, up, down, up_kbps, down_kbps}`；`devices` = 当前活跃
  device_id 数（重复 device 重连不增，新 device 超过 `max_devices` 被拒 reason 3）。
- `GET /v1/sessions[?limit=n]`（契约 §8）→ `sessions[]` 每行
  `{uuid, device, slot, remote, started_at, relay}`；`device` 为 32 位小写 hex，
  **zhv4/5/6 旧客户端握手没有 device_id → 空串 `""`**；`limit` 默认 50、钳到
  10–100，是头部截断不是分页；`total` 恒为全量。
- 设备语义（接口文档 §3.4）：`device_id` = 客户端每进程随机的 16 字节 ID，
  服务端键 `deviceKey = uuid + device_id`；同一进程所有 slot 共用一个 ID。

## 3. 问题陈述

### 3.1 旧客户端 device 为空 → `devices` 少计、会话列表并堆

zhv4/5/6 客户端握手不带 device_id，服务端只能落空串。空串是合法去重键
（契约 §8：「空 device 合法」），于是**多台物理设备共享同一个 `""` 键**。

出错示例：用户 X（`max_devices=4`）有两台设备都在跑 zhv6 客户端，各 `-conns 32`：

- `GET /v1/stats` 报 `devices=1`（实际 2 台）——少计；更糟的是 `max_devices`
  也对着同一个键比，第 3、第 4 台设备接入时**限额永远打不满**（Enforcement 也失真，
  但这属于 R1 的连带收益，非目标里不改强制语义本身）。
- `GET /v1/sessions` 返回 64 行，`device` 全是 `""`：面板既分不出哪 32 行属于
  哪台设备，也没法按设备聚合——现在只能靠猜（比如按 `remote` IP 猜，同一 NAT
  后面两台设备就猜错）。
- 混合场景同样错：一台 zhv7 + 一台 zhv6 时，`devices=2` 数字碰巧对，但会话列表里
  zhv6 那 32 行仍挤在 `""` 下，无法分设备展示。

### 3.2 面板想要「每用户并发连接数」，现在只能靠数 /v1/sessions 的行

面板想直接渲染「1 设备 × 32 连接」（加速扇出的可见性），而不是把整个会话列表拉回来
逐行数。现状的替代做法有硬伤：

- `GET /v1/sessions?limit=n` 有效区间 10–100：**4 台设备 × 32 连接 = 128 行时，
  limit=100 静默截断**，面板会显示「100 条连接」而不是 128（`total` 是全量没错，
  但 `total` 不分 uuid/设备，且面板本来就按 uuid 过滤）。
- 每用户要单独的数就得逐 uuid 拉全表再数，轮询成本随用户数线性涨。
- 数出来的还是「行数」，接管、GOAWAY、空闲回收窗口内的抖动全由面板侧消化。

### 3.3 `devices` 的边缘语义没有文档化

以下情形目前只在代码行为里，契约里查不到明文，面板只能按实现猜测：

- 空 device 的条目怎么计（§3.1 已展示后果）；
- relay 管道（`relay:true`）算不算该 uuid 的设备/连接；
- kick 之后、socket 关闭窗口期内 `devices` 是否已回退；
- 会话存活期间该 uuid 被 `PUT /v1/users` 移出用户集：字节还在计入 `users[]`
  （接口文档 §3.6：「被移除 uuid 的新连接被拒、既有会话等 kick 或自然结束」，
  且 uuid 仍出现在 `users[]` 以免丢字节增量），但 `devices` 计不计没有说。

## 4. 提议

三条彼此独立，可分别落地；全部是**增量**改动（旧字段语义不动，只加字段/加文档）。

### R1 每个握手版本都有稳定非空的设备身份

目标：`devices` 不再静默少计，/v1/sessions 不再出现多台设备挤在 `""` 下。

分层方案（按优先级）：

1. **客户端始终带 device_id**：zhv7 已带（每进程随机 16B）。zhv4/5/6 握手的
   升级路径属于协议改动，按非目标约束只做 R1 必需的最小扩展（如在旧握手尾追加
   可选字段），不新增帧类型。
2. **服务端派生回退（推荐，归服务端所有）**：旧客户端不可能强制升级，而面板只跟
   服务端说话，所以回退必须由**服务端**做：握手里没有任何可区分信息时，从握手中
   已有的稳定材料（如该版本握手携带的公钥）派生确定性 ID（截断 + hex），并标记
   `device_origin:"derived"`。同一台设备重连派生出同一个 ID（扇出仍算 1 台），
   不同设备派生出不同 ID（不再共享空键）。
3. **最后兜底**：连稳定材料都没有的握手，标 `device_origin:"unknown"` +
   `device_unknown` 前缀 + 每连接唯一 ID。此路会**多计**（一台设备 32 条连接算
   32 个），所以面板显示为「≥N 台未知」，且应在日志里 warning 提示存在无法识别
   身份的握手，推动客户端升级。

归属结论：**回退逻辑归服务端**（客户端升级是可选优化，不是前提）。`/v1/sessions`
每行增加 `device_origin`（`client` | `derived` | `unknown`，增量字段），`devices`
的计数口径不变（仍是去重 device 键数），只是键不再空。

示例（修复后，两台 zhv6 设备各 32 连接）：

```json
GET /v1/stats
{"ts":1732100000,"sessions_active":64,"users":[
  {"uuid":"abc…","devices":2,"up":102400,"down":988172,"up_kbps":0,"down_kbps":0}
]}

GET /v1/sessions?limit=100   // 摘录：每台设备各若干行，device 非空且可区分
{"ts":1732100000,"total":64,"sessions":[
  {"uuid":"abc…","device":"9f2c0a11…32hex…","slot":0,"remote":"1.2.3.4:51000","started_at":1732099900,"relay":false,"device_origin":"derived"},
  {"uuid":"abc…","device":"4c81ad5d…32hex…","slot":0,"remote":"5.6.7.8:51001","started_at":1732099901,"relay":false,"device_origin":"client"}
]}
```

### R2 `/v1/stats` 增加 `connections`（可选 `device_connections`）

每用户当前并发隧道连接数直接进 stats，面板不必拉 /v1/sessions 数行：

```json
{"ts":1732100000,"sessions_active":32,"users":[
  {"uuid":"abc…","devices":1,"connections":32,
   "device_connections":[{"device":"4c81ad5d…32hex…","connections":32}],
   "up":102400,"down":988172,"up_kbps":2000,"down_kbps":2000}
]}
```

- `connections` = 该 uuid 当前活隧道会话数，与 `/v1/sessions` 中 `relay:false`
  的行**同源同数**（`a.conns`，键 `uuid:device:slot`）。relay 管道不计入
  `connections`（relay 进程的口径见 R3 规则表）；要不要给 relay 管道单列
  `relay_pipes` 留给实现方决定。
- `device_connections`（可选）= 按 device 拆分的同口径计数，让面板渲染
  「1 设备 × 32 连接」而不必二次分组。
- 与 `sessions_active` 的关系：`Σ connections`（全部 uuid）应等于
  `sessions_active` 中非 relay 部分；两边同源就不会互相矛盾（沿用 §3.6
  「面板两边不会看到互相矛盾的数」原则）。
- 只读、无副作用、不产生日志行（面板秒级轮询）。

### R3 把 `devices`/`connections` 的计数规则写进契约

在 s-ui `docs/zhdata-admin-api.md` §1.3/§8 与核心接口文档 §3.6 增补一张规则表
（以下为提议口径，供评审）：

| 情形 | `devices` | `connections` |
|---|---|---|
| 空 device（R1 落地前的存量） | 共享空键计 1（现状不变；R1 后不应再出现） | 照常计入 |
| relay 管道（`relay:true`） | 不计（隧道终止侧才有设备表；relay 进程的 `devices` 仍按其本地表） | 不计入 `connections`（可选 `relay_pipes` 单列） |
| 被 kick 的会话 | kick 当次快照即回退（GOAWAY→关闭与 `a.conns` 移除同刀，沿用 §3.6「kick 之后两侧同时归零」） | 同左 |
| uuid 被 `PUT /v1/users` 移除但会话仍活 | 照计（会话是活的；与「字节仍计入 `users[]`」同口径）；可选手段 `removed:true` 供面板标注 | 照计 |

同批文档化：`devices` 与 `max_devices` 同源同表（改的是键的生成，不是强制语义）。

## 5. 验收标准

1. 旧客户端场景：2 台物理设备均跑 zhv6、各 `-conns 32` → `GET /v1/stats` 报
   `devices=2`；`GET /v1/sessions` 中这两个 uuid 的 64 行呈现 **2 个可区分的非空
   device id**，不再出现 `device:""`。
2. 扇出场景：单设备 `-conns 32` → 该 uuid `connections=32`，且与服务端
   `/v1/sessions` 中该 uuid 非 relay 行数一致；`devices` 仍为 1。
3. 向后兼容：全部新增字段（`connections`、`device_connections`、`device_origin`）
   为增量；旧面板不读新字段照常工作；现有字段（`devices`/`up`/`down`/`up_kbps`/
   `down_kbps`/`sessions` 行结构）名称与语义不变；纯 zhv7 部署的数字与改动前一致。
4. `GET /v1/stats`/`GET /v1/sessions` 保持只读快照：无副作用、无新日志行
   （§3.6「查询类端点不产生日志行」不变）。
5. 文档同步：落地同一版本内，s-ui `docs/zhdata-admin-api.md` 与核心接口文档 §3.6
   同时更新，不会出现一边有字段一边没有的窗口期。

## 6. 非目标

- 不改 `max_devices` 的强制语义（判定、reject reason 3、客户端提示文案均不变）。
- 协议改动仅限 R1 必需的最小集（旧握手可携带 device_id 的可选字段），不新增帧类型，
  不动流重组/GOAWAY/分桶。
- 不改 kick、`PUT /v1/users`、reload 的行为。
- 不改 `up`/`down` 字节计费点与带宽限速行为。
- 不做设备鉴权/防伪（device_id 仍是自报身份，本需求只解决「识别与计数」）。

## 7. 为什么是现在（why now）

s-ui 的 ZY15 onlines 工作定了硬不变量：**用户在线数 == 弹窗行数的对账关系**，
且 zhdata 入站的在线设备数 = `GET /v1/stats` 各 uuid `devices` 求和
（`inboundCounts`，契约 §8 末段）。这意味着核心的 `devices` 从「后台数字」变成了
**首页对用户可见的展示值**——`""` 空键合并导致的少计不再是数据瑕疵，而是用户能
直接看穿的空洞（两台设备显示成 1 台）。per-device 真值由此从 nice-to-have 变成了
展示需求，R1–R3 应随下一个功能版本排期。