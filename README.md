# 本地素材缓存代理 · 分批发布系统

用 TypeScript + Node.js（仅内置模块，**零运行时第三方依赖**）从零实现的一套预览环境素材分发系统：

- **模拟上游**：自带素材库，支持更新内容、版本号递增、按素材设置延迟响应；
- **发布器（控制面）**：维护发布单与批次状态机，持久化全部状态，重启后接手未完成的发布/回退；
- **本地素材缓存代理（数据面）**：可独立启停的 HTTP 代理，磁盘缓存跨重启保留，按路径配置决定素材指向与 TTL；
- **读取台账汇聚**：每个代理把每条读取（接入配置版本、素材修订、HIT/MISS/STALE/NO_ROUTE/ERROR）写入本地持久化 spool，并通过 HTTP 幂等上报发布器归档；代理离线、发布器重启后仍可按代理查询；发布器停机时代理继续服务，磁盘只留最近 300 条未确认记录，溢出区间以 gap 标记补报；回执丢失重传按稳定 id 只归档一次；
- **维护者 CLI**：指定批次、查看各代理实际生效版本、暂停/继续/回退、按素材确认缓存失效、更新上游、按代理查询持久化读取台账。

测试用真实子进程拉起整套拓扑（上游 + 发布器 + 3 个代理），`npm test` 一条命令约 **23 秒**跑完 **287** 项断言，覆盖分批切版、批次闸门、暂停收尾、部分回退、发布器/代理故障接手、缓存失效边界、重启缓存续用、在途请求与切换隔离、TTL、**读取台账断线溢出 / 重启补报 / 回执去重 / 跨切版慢请求归属**等。

---

## 1. 架构与数据流

```
                         维护者 (CLI / HTTP API)
                                  │
                                  ▼
                    ┌──────────────────────────┐
                    │   发布器 publisher :8787  │  发布单/批次状态机 + 失效边界(epoch)
                    │  state.json /            │  （每次变更同步原子落盘）
                    │  read-ledger.json 台账    │  （读取台账幂等归档 + 溢出 gap）
                    └───────────┬──────────────┘
              心跳上报实际生效版本/缓存 ◄───────┐  每个代理每 poll-ms 拉取一次命令
                                │  下发 apply / rollback / 失效记录
              读取台账批次 POST /control/reads ──►  （带稳定 id/seq；ack 后清理本地 spool）
        ┌───────────────────────┼───────────────────────┐
        ▼                       ▼                       ▼
 ┌─────────────┐         ┌─────────────┐         ┌─────────────┐
 │ proxy-1:9201│         │ proxy-2:9202│         │ proxy-3:9203│  可独立 kill/重启
 │ 磁盘缓存     │         │ 磁盘缓存     │         │ 磁盘缓存     │
 │ ledger-spool│         │ ledger-spool│         │ ledger-spool│  未确认台账≤300 条
 └──────┬──────┘         └──────┬──────┘         └──────┬──────┘
        │  MISS 时回源（单飞合并） │                        │
        └───────────────────────┼────────────────────────┘
                                 ▼
                    ┌──────────────────────────┐
                    │  模拟上游 upstream :9100  │  /assets/:id（X-Asset-Revision）
                    │  素材内容/版本/延迟        │  /__admin/assets/:id (PUT 更新)
                    └──────────────────────────┘
```

关键设计：

- **拉模式对账**：代理周期性 `POST /control/heartbeat`，上报自己**实际生效**的配置版本与缓存概况；发布器在响应里返回该代理此刻应执行的幂等命令（`apply` / `rollback` / `none`）和全量失效记录。发布器不需要反向连接代理，因此代理停机、换端口、发布器重启都能自然恢复。
- **批次闸门以“实际生效”为准**：某一批所有代理的心跳都上报与目标配置一致的 `configVersion` 后，游标才前进、下一批才会拿到目标命令。命令可重复下发，代理按 `configVersion` 去重。
- **请求接入快照**：代理每个请求在进入处理时取一次当前不可变配置引用（路由 + TTL），整次请求都用这份快照；配置切换是一次原子引用替换，**不会等待正在回源的请求**。
- **缓存按素材组织**：多个路径指向同一素材时共享同一份磁盘缓存；同一路径在不同版本可指向不同素材。
- **失效边界（epoch 栅栏）**：维护者按素材确认失效，发布器持久化单调递增 epoch；代理对账到新边界立即删除该素材旧缓存并推进水位。代理停机期间确认的边界不会丢，代理重启后的**首次对账先落实边界、再开始接流量**。
- **每次读取可分辨**：响应头 `X-Cache-Status: HIT|MISS|STALE|NONE|ERROR`、`X-Cache-Asset`、`X-Cache-Revision`、`X-Cache-Age-Seconds`、`X-Config-Version`；代理还有 `/__proxy/reads` 台账与 `/__proxy/status` 观测端点，并在 stdout 打印每请求一行。
- **读取台账汇聚与断线补报**：每条读取在请求完成时即分配代理内单调 `seq` 与稳定幂等键 `id=${proxyId}#${seq}`，写入代理磁盘 `ledger-spool.json`（只保留最近 **300** 条**未确认**记录；超限淘汰最旧记录并合并成连续的 `gap` 区间）。代理用事件防抖 + 250ms 兜底循环把整批记录/gap `POST /control/reads`；发布器在 `read-ledger.json` 中按 id 幂等归档（重传只归档一次），确认后代理才删除本次发出的内容。发布器停机时代理照常服务、记录积压在磁盘；恢复（或任一进程重启）后自动补报尚存记录与 gap，发布器重启则从台账文件恢复。追平且无新请求时上传循环不产生任何明细 HTTP。每条台账都携带**接入时刻**的 `configVersion/targetVersion` 快照，因此切版后才完成的慢请求仍归原接入版本。

---

## 2. 环境与安装

- Node.js **>= 22.6**（开发验证版本 v22.23.4；直接用内置 type-stripping 运行 `.ts`，无需编译）。
- 安装依赖（仅 TypeScript 类型检查工具，运行测试/服务不需要任何第三方包）：

```bash
cd /workspace
npm install
```

### 一条命令跑测试（80 秒内）

```bash
npm test
```

输出为分组的可读清单（`✓/✗`）、每组通过数、总计与 80 秒预算检查，失败时退出码非 0。测试会在系统临时目录创建独立运行目录（如 `/tmp/mc-cache-e2e-XXXX/`），内含每个进程的日志与数据；失败时运行器会打印各服务日志尾部。

也可以单独做类型检查：

```bash
npm run typecheck
```

---

## 3. 目录结构

```
/workspace
├── package.json            # 脚本：test / typecheck / upstream / publisher / proxy / cli / demo
├── tsconfig.json
├── examples/
│   ├── release.json        # 演示发布规格 v1（三批）
│   └── release-v2.json     # 演示发布规格 v2（路径互换素材，两批）
├── scripts/
│   ├── demo.sh             # 一键启动 上游+发布器+3代理（.run/demo）
│   └── stop-demo.sh        # 停止 demo.sh 启动的进程（保留数据）
├── src/
│   ├── shared/types.ts    # 领域模型与控制协议
│   ├── shared/util.ts      # 路由匹配、原子落盘、HTTP/等待工具
│   ├── upstream/            # 模拟上游（upstream.ts + main.ts）
│   ├── publisher/          # 发布器（engine 状态机 / store / ledger 台账存储 / server / main）
│   ├── proxy/              # 代理（runtime 请求与对账 / cache 磁盘缓存 / ledger-spool 未确认台账 / main）
│   └── cli/main.ts        # 维护者命令行
└── test/
    ├── run-all.ts          # 测试总入口（npm test）
    ├── harness.ts          # 真实子进程栈、端口分配、API/CLI 客户端
    ├── assert.ts           # 可读断言报告器
    └── suites/
        ├── batch-rollout.ts    # 分批/闸门/暂停继续/回退/可见性/延迟/CLI
        ├── takeover.ts          # 发布器重启接手发布与回退、代理重启续用
        ├── invalidation.ts      # 失效边界/停机失效/重启遵守/发布回退兼容/TTL/在途隔离
        └── ledger.ts           # 台账上报持久化/断线溢出 300/gap/重启补报/回执去重/跨切版慢请求
```

---

## 4. 快速启动演示（推荐先跑一遍）

```bash
bash scripts/demo.sh          # 或 npm run demo
```

脚本启动（固定端口，日志/PID/数据都在 `.run/demo/`）：

| 角色 | 地址 | 说明 |
| --- | --- | --- |
| 模拟上游 | http://127.0.0.1:9100 | 预置 `banner`/`logo`（rev=1）与 `slow`（延迟 500ms） |
| 发布器 | http://127.0.0.1:8787 | 状态在 `.run/demo/data/publisher` |
| 代理 proxy-1 | http://127.0.0.1:9201 | 缓存 `.run/demo/data/proxy-1` |
| 代理 proxy-2 | http://127.0.0.1:9202 | 同上 |
| 代理 proxy-3 | http://127.0.0.1:9203 | 同上 |

脚本可重复执行：已在运行的进程会跳过，已存在的素材不会重复建版本；想完全重来先 `bash scripts/stop-demo.sh` 并删除 `.run/demo/data`。

停止：

```bash
bash scripts/stop-demo.sh      # 优雅 SIGTERM，必要时 SIGKILL；数据与缓存保留
```

---

## 5. 手动分别启动三个角色（多终端）

所有命令都在 `/workspace` 下执行；`--port 0` 时会把实际端口写入 `--port-file`。

```bash
# 终端 A：模拟上游
npm run upstream -- --port 9100 --data-dir ./.run/manual/upstream

# 终端 B：发布器
npm run publisher -- --port 8787 --data-dir ./.run/manual/publisher

# 终端 C/D/E：三个可独立启停的代理（各自独立缓存目录）
npm run proxy -- --id proxy-1 --port 9201 \
  --publisher http://127.0.0.1:8787 --upstream http://127.0.0.1:9100 \
  --cache-dir ./.run/manual/proxy-1 --poll-ms 100
npm run proxy -- --id proxy-2 --port 9202 \
  --publisher http://127.0.0.1:8787 --upstream http://127.0.0.1:9100 \
  --cache-dir ./.run/manual/proxy-2 --poll-ms 100
npm run proxy -- --id proxy-3 --port 9203 \
  --publisher http://127.0.0.1:8787 --upstream http://127.0.0.1:9100 \
  --cache-dir ./.run/manual/proxy-3 --poll-ms 100
```

代理参数：`--id`（必填，发布批次按它引用）、`--port`、`--publisher`、`--upstream`、`--cache-dir`、`--poll-ms`（对账间隔，默认 200）、`--apply-delay-ms`（测试/演练用的启用延迟）、`--port-file`。

代理可以随时 `Ctrl-C` 或 `kill <pid>` 单独停机；重新执行同一条命令（同一 `--cache-dir`、同一 `--id`）即恢复：启动时先做一次对账再监听端口，已持久化的生效配置与缓存继续生效。

---

## 6. 维护者操作手册

CLI 通用形式：`npm run cli -- <命令> [参数]`（也可直接 `node --experimental-strip-types src/cli/main.ts ...`）。
默认 `--publisher http://127.0.0.1:8787`、`--upstream http://127.0.0.1:9100`，可用参数覆盖。

### 6.1 更新上游素材内容 / 设置延迟

```bash
# 更新文本内容（revision 自动 +1）
npm run cli -- upstream-update --asset banner \
  --content BANNER-CONTENT-v2 --upstream http://127.0.0.1:9100

# 从文件写入（适合较长内容），并把该素材的回源延迟设为 800ms
npm run cli -- upstream-update --asset banner \
  --content-file ./banner.txt --delay-ms 800

npm run cli -- upstream-list
```

延迟只作用于真实回源路径；缓存 HIT 不受影响。

### 6.2 编写发布规格

```jsonc
{
  "name": "可选的发布说明",
  "targetVersion": "v2",                 // 维护者可读版本标签，会展示在代理实际版本里
  "routes": [
    { "path": "/banner",        "assetId": "banner", "ttlSeconds": 60  },
    { "path": "/logo",          "assetId": "logo",   "ttlSeconds": 120 },
    { "path": "/assets/*",      "assetId": "bundle", "ttlSeconds": 300 }
  ],
  "batches": [
    ["proxy-1"],                 // 第 0 批
    ["proxy-2", "proxy-3"]      // 第 1 批：这两个都实际生效后才放行下一批
  ]
}
```

规则：

- `path` 必须以 `/` 开头；精确路径优先，`/*` 为前缀匹配（取最长前缀）。
- `assetId` 是上游素材 id；**多个路径可以指向同一素材**（共享缓存）；新版本可以把同一路径改指别的素材。
- `ttlSeconds` 是**该路径规则**的缓存新鲜期；每次读取按接入时生效的那条规则计算年龄。
- `batches` 非空，每个批次非空，同一代理不能出现在多个批次；代理 id 可以先写进批次、代理稍后才上线（发布机会一直等它的心跳）。
- 同一时刻只允许一个未结束的发布（`running/paused/rolling_back`）；`completed/rolled_back` 后可创建新发布。

### 6.3 创建发布并观察各代理实际生效版本

```bash
npm run cli -- release-create --file examples/release.json
# => 输出发布单 id（如 rel-1）、批次、每个代理阶段与事件流

npm run cli -- release-list
npm run cli -- release-get  --id rel-1
npm run cli -- proxies
```

`release-get` 同时给出持久化状态机视角（`phase: waiting/commanded/applied/rollback-commanded/rolled-back`、基线版本、事件）和代理最近心跳的实时视角（`online`、`targetVersion`、`configVersion`、缓存素材数、命中/回源计数）。

也可以直接查 HTTP API：

```bash
curl -s http://127.0.0.1:8787/admin/releases/rel-1 | jq .
curl -s http://127.0.0.1:8787/admin/proxies | jq .
curl -s http://127.0.0.1:9201/__proxy/status | jq .
curl -s 'http://127.0.0.1:9201/__proxy/reads?limit=20' | jq .
```

### 6.4 验证缓存命中与回源

```bash
curl -i http://127.0.0.1:9201/banner          # 第一次：X-Cache-Status: MISS
curl -i http://127.0.0.1:9201/banner          # 第二次：X-Cache-Status: HIT
curl -i http://127.0.0.1:9201/banner-alias    # 指向同一素材：HIT（共享缓存）
```

关键响应头：

| 头 | 含义 |
| --- | --- |
| `X-Cache-Status` | `HIT` 命中有效缓存；`MISS` 回源；`STALE` 回源失败时降级旧副本；`NONE` 无路由；`ERROR` 回源失败 |
| `X-Cache-Asset` / `X-Cache-Revision` | 实际服务的素材与上游版本 |
| `X-Cache-Age-Seconds` | 缓存年龄 |
| `X-Config-Version` | 处理该请求时接入的配置版本（证明按接入配置处理） |

### 6.5 暂停 / 继续 / 回退

```bash
npm run cli -- pause    --id rel-2
npm run cli -- resume   --id rel-2
npm run cli -- rollback --id rel-2
```

语义：

- **暂停**：置暂停标志后，当前开放批次中**已经发出的切换允许收尾**（代理侧启用延迟/慢心跳都不影响其完成）；当前批全部实际生效、游标到达下一批边界后，发布单进入 `paused`，下一批不再收到命令。
- **继续**：从当前批次边界恢复放行。
- **回退**：把所有**已被本发布触及**的代理恢复到各自发布前的配置快照（基线在首次向该代理下发命令时，从它当时的心跳实际上报配置原样捕获，因此不同代理的基线可以不同）；尚未轮到的代理不动。回退命令同样幂等、可分批由心跳驱动完成。
- 发布单状态：`running → paused → running → completed`；任意活动状态可 `rollback → rolling_back → rolled_back`；`completed` 的最近一次发布也允许回退。

### 6.6 上游更新后按素材确认缓存失效

```bash
# 1) 先更新上游素材（内容/版本）
npm run cli -- upstream-update --asset banner --content BANNER-CONTENT-v2
# 2) 维护者确认该素材的缓存失效边界（即使部分代理停机也能立即完成并持久化）
npm run cli -- invalidate --publisher http://127.0.0.1:8787 --asset banner \
  --reason "banner 文案更新"
npm run cli -- invalidations
# 3) 代理在下次对账（默认 ≤200ms；测试中 40ms）后清除旧缓存
curl -i http://127.0.0.1:9201/banner        # 必为 MISS，且内容/版本是边界之后的新结果
curl -i http://127.0.0.1:9201/banner        # 随后 HIT 新副本
```

边界保证：

1. 失效记录带全局单调 `epoch`，发布器持久化；代理本地保存每素材失效水位。
2. 代理应用新边界时**删除该素材全部旧缓存条目**；之后的回源结果才会被缓存。
3. 停机代理在重启后的**首次同步**中追平边界、清缓存，然后才监听端口，所以不会先服务旧副本。
4. 之后继续发布、回退、代理重启都不会越过该边界：回退只是恢复路由配置，缓存仍按素材与 TTL/失效水位判定；只要新副本在 TTL 内且未被新的失效边界清除，跨重启、跨路径复用都继续 HIT。
5. 未确认失效的素材，其缓存按当前路由 TTL 正常过期（TTL 到期才重新回源）。

### 6.7 查询各代理的读取台账（接入版本 / 素材修订 / 命中或回源）

代理把每条读取幂等上报到发布器并持久化在发布器数据目录的 `read-ledger.json`；代理离线或发布器重启后都可按代理查询：

```bash
# CLI：最近 50 条（最新在前），并列出该代理的溢出丢失区间
npm run cli -- reads --proxy p1 --limit 50
npm run cli -- reads --proxy p2 --limit 300 --publisher http://127.0.0.1:8787

# HTTP API
curl -s 'http://127.0.0.1:8787/admin/reads?proxyId=p1&limit=100' | jq .
curl -s 'http://127.0.0.1:8787/admin/ledger?proxyId=p2' | jq .        # 含 summary 与 missingRanges
curl -s  http://127.0.0.1:8787/admin/ledger/stats | jq .              # 全局/每代理上报与去重计数
# 代理侧观测持久化 spool（未确认条数、gap、待传序号）
curl -s http://127.0.0.1:9201/__proxy/ledger | jq .
curl -s 'http://127.0.0.1:9201/__proxy/status' | jq '.ledger'
```

每条台账记录包含：`seq`/`id`（`${proxyId}#${seq}` 稳定幂等键）、`path`、`assetId`、`revision`（素材修订）、`cache`（`HIT/MISS/STALE/NO_ROUTE/ERROR`）、`configVersion` 与 `targetVersion`（**请求接入时**的配置快照；切版后才完成的慢请求仍记原版本）、`at`/`atMs`/`durationMs` 等。响应中的 `gaps`（或 `lostRanges`）描述代理磁盘 300 条上限挤出的序号区间——发布器停机超过 300 条未确认读取时，幸存记录与 gap 在恢复同步后都可查询。

---

## 7. 故障与重启行为

| 故障 | 行为 |
| --- | --- |
| 发布器重启 | `publisher-state.json` 恢复全部发布单、代理状态、失效记录与 `bootCount`；代理心跳重建登记表；状态机以代理上报的实际版本为准继续推进未完成的发布/回退，命令可安全重发 |
| 代理停机 | 发布批次会等待该代理（闸门不跳过）；失效确认不受影响；代理重启后从 `applied-config.json` 与磁盘缓存恢复，先对账再接流量 |
| 代理与发布器短暂断连 | 代理继续用内存/磁盘当前配置与缓存服务请求；心跳重试，恢复后自动对账；**读取台账同样留在磁盘 spool 并自动补报** |
| 发布器长时间停机、台账积压超过 300 条 | 代理不停服务；磁盘 spool 只保留最近 300 条**未确认**记录，更旧的被挤出并合并为 `gap` 序号区间；发布器恢复（或代理/发布器任一重启）后，300 条幸存记录与 gap 一起补报，发布器可按代理查到明细与丢失区间 |
| 台账回执丢失 / 批次重传 | 代理未收到 200 就保留整批并重传；发布器按稳定记录 id 幂等归档，同一记录只入库一次（`duplicates` 计数可观测） |
| 台账已追平且无新请求 | 代理上传循环不发送任何明细 HTTP（仅 250ms 空轮询判断）；`/admin/ledger/stats` 的 `ingestRequests` 不再增长 |
| 回源超时/上游故障 | 有旧副本时返回 `X-Cache-Status: STALE`；否则 502 并计入 `stats.errors`；该次读取同样进台账（`STALE`/`ERROR`） |

测试 `test/suites/takeover.ts` 专门验证：发布卡在第二批代理启用窗口时杀掉发布器并同端口同数据目录重启，发布最终完成；回退途中杀发布器，重启后回退继续到 `rolled_back`；代理重启后配置版本与缓存 `fetchedAt` 保持、首个请求 HIT。

---

## 8. 测试说明

```bash
npm test
```

- 不依赖外部测试框架，自定义断言器输出每条 `✓/✗`；任何未捕获异常会打印堆栈与全部服务日志尾部。
- 每轮在 `/tmp/mc-cache-e2e-*` 下新建运行目录（端口动态分配、数据/缓存/日志隔离），结束后自动停止所有子进程（数据目录保留在临时目录供排查）。
- 四组场景：
  1. **分批切版**（85 项）：批次闸门的确定性窗口、`MISS/HIT` 与台账、多路径共享缓存、上游延迟、暂停收尾与边界暂停、继续、R3 部分回退与逐代理基线、CLI 冒烟；
  2. **故障接手**（39 项）：发布器重启接手发布、停机期间代理继续服务、`bootCount`、回退途中重启接手、代理重启配置/缓存续用与重新上线；
  3. **缓存失效**（69 项）：停机代理期间确认失效、停机代理重启遵守边界、运行代理追平、边界后强制回源、重启后有效期内 HIT、R5 切换与回退不破坏边界、二次失效、TTL=1s 的 `MISS→HIT→MISS` 台账、在途慢回源与配置切换隔离；
  4. **读取台账**（94 项）：跨切版慢请求在**发布器台账**中仍归原接入版本（精确版本键比对）、MISS/HIT/revision/代理字段查询、代理离线与发布器重启后查询、代理同目录重启恢复 spool、同一批次重传与故障注入丢回执下的端到端重传去重（只归档一次）、发布器停机期间 360 请求全服务且磁盘 spool 精确收敛到 300、60 条溢出形成 gap 区间、代理重启后补报、恢复同步后明细与 gap 在发布器可查、发布器再次重启持久化、追平后无新请求不再上传（ingest 计数不变）、CLI `reads` 冒烟。
- 连续多轮运行稳定，单轮墙钟约 22–24 秒（预算 80 秒，运行器末尾做预算断言）。

---

## 9. HTTP API 速览

发布器（默认 `:8787`）：

| 方法路径 | 角色 | 说明 |
| --- | --- | --- |
| `POST /control/heartbeat` | 代理 | 上报实际配置/缓存/统计，返回命令与失效列表 |
| `POST /control/reads`（别名 `/control/read-ledger`、`POST /admin/reads`） | 代理 | 上报读取台账批次 `{proxyId, records[], gaps[]}`；按记录 id 幂等归档，返回 `ReadLedgerAck` |
| `GET  /admin/reads?proxyId=…&limit=N&order=desc`（或 `/admin/reads/:proxyId`） | 维护者 | 按代理查询持久化台账（含接入版本/修订/命中回源）与 `gaps` 溢出区间 |
| `GET  /admin/ledger?proxyId=…` / `GET /admin/ledger/stats` / `GET /admin/ledger/:proxyId/reads` | 维护者 | 台账摘要（序号区间、missingRanges）/ 全局与每代理上报去重计数 |
| `GET  /healthz` | 全部 | 健康检查 |
| `POST /admin/releases` | 维护者 | 创建发布（规格见上） |
| `GET  /admin/releases` / `GET /admin/releases/:id` | 维护者 | 列表/详情（含代理实时心跳） |
| `POST /admin/releases/:id/pause\|resume\|rollback` | 维护者 | 状态操作 |
| `POST /admin/invalidations` | 维护者 | `{assetId, reason?}` 确认失效边界 |
| `GET  /admin/invalidations` | 维护者 | 失效记录 |
| `GET  /admin/proxies` / `GET /admin/state` | 维护者 | 代理登记表（含每代理台账摘要）/全量持久化状态与台账计数 |
| `POST /__test/ledger-fault` `{dropNextAck:N}` | 测试 | 故障注入：下 N 个台账批次归档后销毁连接不回 ack（仅 e2e 验证回执丢失去重） |

模拟上游（默认 `:9100`）：

| 方法路径 | 说明 |
| --- | --- |
| `GET /assets/:assetId` | 取素材；头 `X-Asset-Revision`；按素材延迟 |
| `PUT /__admin/assets/:assetId` | `{content?, contentType?, delayMs?}`，内容变更使 revision +1 |
| `POST /__admin/assets/:assetId/delay` | `{delayMs}` |
| `GET /__admin/assets` / `GET /healthz` | 素材元信息 / 健康 |

代理（默认示例端口 9201-9203）：

| 方法路径 | 说明 |
| --- | --- |
| `GET /<业务路径>` | 按接入配置路由，缓存/回源，带观测响应头 |
| `GET /__proxy/healthz` | 健康 + 当前配置版本 |
| `GET /__proxy/status` | 配置、失效水位、缓存条目、统计、同步状态、`ledger` spool 状态（pending/gaps/计数） |
| `GET /__proxy/reads?limit=N` | 最近读取台账内存环（最新在前，最多 300 条） |
| `GET /__proxy/ledger` | 持久化未确认 spool：待传记录（id/seq/关键字段）与溢出 gap |

---

## 10. 常见问题

- **`ERR_UNSUPPORTED_TYPESCRIPT_SYNTAX` 或 Node 版本过低**：请使用 Node ≥ 22.6（推荐 22.23+）；项目刻意只使用可擦除 TS 语法（无 enum/参数属性），由 `--experimental-strip-types` 直接执行。
- **端口被占用**：demo 端口可用环境变量覆盖，如 `PUBLISHER_PORT=8888 bash scripts/demo.sh`；测试始终使用动态空闲端口。
- **想彻底重置演示数据**：`bash scripts/stop-demo.sh && rm -rf .run/demo`。
- **测试失败如何排查**：看输出中失败项与运行器打印的 `/tmp/mc-cache-e2e-*/logs/*.log`；也可把单轮输出重定向：`npm test 2>&1 | tee /tmp/test.log`。
- **生产化方向**：控制面可加鉴权/TLS、代理与发布器之间可改为推送+拉取双轨、缓存可换为共享存储；当前实现以清晰、可测、可验证的语义为准。
