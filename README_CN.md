# factory-ai

Fusion 业务交付管线的控制平面：M0 基座（线索受理、项目生命周期、门禁、
审批、就绪探针、只追加审计日志）+ M1 交付闭环（无头 Agent 派发、产物回写、
成本记账、外发邮件草稿与验收）。单个 Go 二进制（`factory-ai`），
通过 **仅 Unix Domain Socket**（无 TCP 端口、不占用已登记端口）暴露
JSON-RPC 2.0 控制面。

自私有仓库 `dahai80-business/business`（`bizplane` 守护进程）抽取并更名为
`factory-ai`，作为独立公开仓库维护；抽取与改名记录见
`docs/superpowers/specs/2026-12-02-bizplane-to-factory-ai-design.md`。

## 架构

单进程，标准库 + 两个锁定依赖（`modernc.org/sqlite` 纯 Go 免 cgo 驱动、
`gopkg.in/yaml.v3`）：

| 包 | 职责 |
| --- | --- |
| `cmd/factory-ai` | 二进制装配：flag/env 解析、依赖构造、SIGINT/SIGTERM 优雅退出 |
| `internal/config` | 配置根加载（严格 YAML，未知字段直接失败）+ 校验 |
| `internal/seed` | 首启配置播种：向全新配置根写入内嵌模板（仅增量 —— 已存在文件绝不读取或覆盖）；让 PyPI/Homebrew 安装（不带配置目录）不至于在 fail-closed 启动上死锁 |
| `internal/store` | SQLite 句柄（WAL、外键、5s busy timeout）、内嵌前向迁移、schema v1 |
| `internal/events` | 基于 `events` 表的哈希链只追加事件日志（sha256 `prev_hash` 链） |
| `internal/tree` | 数据根下的落盘产物树；所有路径输入做包含性校验，绝不改写 |
| `internal/lead` | 线索受理前门：`(source, external_ref)` 去重、策略快照、raw/附件落盘、`lead.created` 事件 |
| `internal/sm` | 遍历声明阶段列表的状态机（M0 为 S0..S5 线性）；运行态叠加 `running/paused/error/blocked`，终态 `active/archived/rejected/lost_bid` |
| `internal/gates` | 确定性门禁求值器：`G0, G1, G1b, G2, G3, G4, G5a, G5b` —— 稳定产物行 + 评审结论 + 哈希绑定审批 + 交付验收 |
| `internal/approvals` | 审批请求/决定/列表；决定与其批准的载荷哈希绑定 |
| `internal/readiness` | P1-P5 探针：配置完整性（含 P1 邮件腿）、项目模板、团队绑定（agent-studio `teams.list`）、outbound 干跑渲染、平台来源状态 |
| `internal/sidecar` | 通道桥 sidecar 客户端 + 邮件轮询器：stdio JSON-RPC 传输、失败后下次调用重启、IMAP UID 游标轮询入库 `lead.create` |
| `internal/connector` | 平台连接器 v1（休眠）：OAuth2 客户端按合同 REST API 轮询、`adapters_state` 按条目游标、供给 readiness P5 与 `platform.status` |
| `internal/studioclient` | agent-studio 运行客户端：auth 引导（loopback key `factory-ai-m1`）、缓存 JWT 并在 401 时重登录、按调用方指定的超时执行 `teams.run_member` / `teams.run_usage` |
| `internal/dispatch` | 异步运行执行：写 `runs` 行 → goroutine（panic 兜底、30 分钟运行上限）→ `teams.run_member` → 产物回写到 `ai-XXXX/docs/` + 成本记账 |
| `internal/outbound` | 外发：渲染 RFC-5322 邮件到 `<data>/drafts/*.eml`、delivery 行（`package_hash`、`sent_at` NULL）、验收记录、经 sidecar 的哈希绑定审批发送（`outbound.transmit`，含草稿模式回落） |
| `internal/report` | 周商业报告：聚合（每项目阶段运行计数 + token 合计 + 业务视图：approved 报价、闸门计数、交付状态）、markdown 产物写入 `<config-root>/reports/`、红线检查（标题不得等于受理邮件主题）、经 sidecar 自发送给运营者 |
| `internal/rpc` | UDS JSON-RPC 2.0 服务：按行分帧、单连接内串行处理、panic 兜底、每次派发均有日志 |
| `scripts/start.sh` | 服务生命周期 `start/stop/status/restart`；pid 与日志位于 `<dir>/logs/` |

## 构建

```bash
go build ./...                                   # 编译
go build -o bin/factory-ai ./cmd/factory-ai   # 产出二进制
go vet ./...                                     # 静态检查
gofmt -l .                                       # 格式检查（tab；gofmt 优先）
go test ./...                                    # 单元 + e2e 冒烟测试
```

## 运行

直接前台运行：

```bash
./bin/factory-ai --dir ~/.fusion/factory-ai  # 配置根默认为 <dir>/config
```

服务生命周期（二进制缺失时自动构建，守护化，pid/日志写入 `<dir>/logs/`）：

```bash
./scripts/start.sh start | stop | status | restart
```

## TCP 控制面（P7）

除主 UDS JSON-RPC 通道外，守护进程还在仅回环绑定的 TCP HTTP 监听上提供
**相同的方法面与数字错误码**（`127.0.0.1:11519`，settlement P7 / issue #27）：
每个 HTTP `POST` body 承载一个 JSON-RPC 2.0 请求，返回一个响应。非 POST 一律
`405`；JSON-RPC 错误以 HTTP `200` + error 对象返回（数字错误码即失败可见信号，
与 UDS 协议完全一致）。请求体上限 1 MiB。

```bash
curl -s -X POST http://127.0.0.1:11519/ -d '{"jsonrpc":"2.0","id":1,"method":"rpc.hello","params":{}}'
```

绑定强制回环（`rpc.ListenHTTP` 拒绝空 host、`0.0.0.0` 及一切非回环地址——
该控制面与 UDS 同等权限，绝不可被主机外访问）。`--http-addr off`（或
`FUSION_FACTORY_AI_HTTP_ADDR=off`）可禁用 TCP 面，仅保留 UDS 部署。端口
11519 已登记于 monorepo `architecture/port-registry.yaml`（business 段）。

## Factory stage 面（cowork factory_ring 的 live source）

TCP 面同时承载一个小型 REST 翻译层 `POST /v1/factory/stages/{stage}`
（issue #30）：cowork `factory_ring` 模板的 live 模式向其投递
`{"payload": {...}}`，任何非 2xx 即失败可见。适配器是**纯翻译层**——每个请求
都在内部重放为映射后的 JSON-RPC 方法，校验、fail-closed 语义与错误码全部是
守护进程自身的：

| Stage | 映射 |
| --- | --- |
| `scout` | `lead.list`（只读；摄入仍由 email poller 自主完成） |
| `admit` | guard 守护进程 `guard.admit.material` 代理（blocked_scope = 422）；未接 guard 后端时为类型化拒绝 |
| `bid` / `build` / `deliver` / `accept` | `run.dispatch` stage `S1`/`S2`/`S3`/`S4`（payload 必须带 `project_id`） |
| `watch` | `project.get`（payload 带 `project_id`）或 `project.list` |

未知 stage 404；坏 body 400；JSON-RPC `-32602`/`-32601` 映射 422，`-32000`
映射 409。ring 直连本面（`FUSION_FACTORY_API_URL=http://127.0.0.1:11519`——
仅回环、免凭据；cowork node 不发送任何认证头）。适配器绝不推进状态机：
`project.transition` 仍是唯一变更路径。

## 安装（PyPI / Homebrew）

预编译发布走两个渠道，均自动解析 sidecar 解释器：

```bash
pip install fusion-factory-ai        # 分平台 wheel（命令名：factory-ai）
brew install dahai80/fusion-mlx/factory-ai   # Homebrew tap（tarball + venv sidecar）
```

wheel 的 `factory-ai` console script 以 `--dir ~/.fusion/factory-ai`
（可用 `FUSION_FACTORY_AI_DIR` 覆盖）启动内置 Go 二进制，并把
`FUSION_FACTORY_AI_SIDECAR_PYTHON` 固定到自身解释器。推送 `v*` tag 触发
`.github/workflows/release.yml` 构建 tarball 与 wheel，wheel 经 Trusted
Publishing 发布到 PyPI。发新版：改 `packaging/pyproject.toml` 版本 → 推
tag → 把 tarball sha256 回填 `packaging/homebrew/factory-ai.rb` 并更新
tap formula。

### Flag 与环境变量

| Flag | 默认值 | 解析顺序 |
| --- | --- | --- |
| `--dir` | `~/.fusion/factory-ai` | flag > `FUSION_FACTORY_AI_DIR` > 默认 |
| `--config-root` | `<dir>/config` | flag > 默认（`scripts/start.sh` 设置了 `FUSION_FACTORY_AI_CONFIG_ROOT` 时读取并转发） |
| `--socket` | `<dir>/factory-ai.sock` | flag > 派生（启动时清理残留 socket 文件） |
| `--http-addr` | `127.0.0.1:11519` | flag > `FUSION_FACTORY_AI_HTTP_ADDR` > 默认；字面值 `off` 禁用 TCP 面 |
| `--studio-sock` | `/tmp/fusion-studio.sock` | flag > `FUSION_STUDIO_SOCKET` > 默认 |

识别的环境变量：

- `FUSION_FACTORY_AI_DIR` — 数据根覆盖（`--dir` flag 存在时优先）
- `FUSION_FACTORY_AI_CONFIG_ROOT` — 由 `scripts/start.sh` 消费，转发为 `--config-root`
- `FUSION_STUDIO_SOCKET` — agent-studio UDS 路径覆盖（P3 就绪探针使用）
- `FUSION_FACTORY_AI_HTTP_ADDR` — 回环 TCP 控制面地址覆盖（`--http-addr` flag 存在时优先；`off` 禁用）

退出：`SIGTERM`/`SIGINT` 会关闭监听、排空 serve 循环、关闭存储并删除
socket 文件。

## 配置根布局

配置根（默认 `<dir>/config`）存放管线配置与 `ai-XXXX` 项目目录。
`factory-ai` 启动时读取它，**任何必需文件缺失或非法都会以非零退出**
（fail-closed）：

```
<config-root>/
  req-policy.md     # 需求策略正文；必须存在且非空
  team.yaml         # workers：name/cli/provider_policy/model_family/work_dir；
                    # provider_policy 取值 local-only | cloud-allowed-with-approval；
                    # 可选调优项（透传给 agent-studio 成员）：label/description/
                    # model_tier (cheap|strong)/budget_tokens/max_concurrency/
                    # permission_mode/tool_allowlist/context/run_timeout_minutes
                    # （可经 team.get/team.update 在线修改）
  pipeline.yaml     # gates（type: human | review | human+review）+ stages
                    # （id/role/gates/inputs/outputs/reviews）；stage 的 role 必须是
                    # 已声明 worker；引用的 gate 必须已声明
  sources/*.yaml    # 线索来源（每个来源一个文件），kind 取值：
                    # email | platform | upload | manual；至少一个
  ai-template/      # 项目脚手架模板；必须包含非空 docs/ 骨架与 deploy/ 目录
                    #（由探针 P2 检查；project.create 原样复制，缺失即失败）
  outbound.yaml     # P4 的 SMTP 通道 + 发送 + 报告自发送：smtp_host/smtp_port/
                    # from/credential（credential 必须是 keychain 引用，含 "://"
                    # 的内联值被拒绝）；可选 transmit 块（enabled/credential，
                    # 缺省 = 发送保持草稿模式）与 report 块（to/credential/
                    # interval，缺省 = 报告仅产物）
  budget.yaml       # 可选 token 预算上限：per_project_tokens、
                    # per_stage_tokens（stage id -> 上限）；0/缺省 = 不生效
  rates.yaml        # 可选复盘参考数据（M3a）：currency、variance_threshold_pct、
                    # roles（按角色的 hourly_rate/unit —— 原样记录进复盘，绝不参与
                    # 方差计算）；0/缺省 = 采用文档默认值
  reports/          # 周商业报告产物：report-<YYYY-MM-DD>.md
                    #（由报告服务创建，仅排他写入）```

严格性：YAML 文件解码时拒绝未知字段；重复的 worker/gate/stage id、未声明
的引用、非法枚举值都是启动错误。

**全新配置根在首次启动时由内嵌模板自动播种**（仅增量：已存在的文件绝不
读取、比较或覆盖 —— 占位符为休眠状态，就绪探针会指引操作员填入真实值）。
也可将 `--config-root`（`start.sh` 场景用 `FUSION_FACTORY_AI_CONFIG_ROOT`）
指向一个已准备好的目录。新的 `ai-XXXX` 项目目录由 `project.create`
**创建在配置根**（扫描现有 `ai-NNNN` 目录分配下一个可用编号，docs 骨架从
`ai-template/` 复制）。

## 数据根布局

所有可变数据位于数据根下（默认 `~/.fusion/factory-ai`，覆盖方式：`--dir` 或
`FUSION_FACTORY_AI_DIR`）：

```
<dir>/
  factory-ai.db          # SQLite 控制面存储（schema v5：leads、projects、
                       # stage_runs、artifacts、approvals、review_results、events、
                       # costs、adapters_state、delivery、runs、
                       # transmit_receipts、reports + schema_migrations）
  factory-ai.sock        # UDS 监听文件，正常退出时删除
  logs/                # 由 scripts/start.sh 创建：factory-ai.pid、factory-ai.log
  leads/<lead-id>/     # raw/<filename>、attachments/<filename>
  rejected/<lead-id>/  # 受理被拒的载荷隔离区
  drafts/              # 外发邮件草稿：<project>-<artifact>.eml
                       # （RFC-5322 渲染；仅在启用且凭据可用时经 sidecar 发送，
                       # 否则草稿模式回落）
```

## 灾难恢复

脚本：`scripts/backup.sh`、`scripts/restore.sh`、`scripts/verify-restore.sh`。
备份将数据根做成在线一致的 SQLite 快照（`VACUUM INTO`，守护进程运行期间
安全）外加数据根全部旁路文件（leads/、drafts/、rejected/、logs/），并完整
复制配置根（pipeline/team/sources/budget yaml、req-policy.md、outbound.yaml、
ai-XXXX 工件树、reports/），最后用 `manifest.sha256` 封存。备份目标目录必须
位于两个根之外（脚本会拒绝否则会自递归的路径）。耗时随配置根工件树规模
增长——当前部署（约 7 GB / 17 万个文件）备份约 7 分钟、恢复约 31 分钟，
恢复耗时较长属正常现象，并非卡死。

凌晨 3 点的恢复序列（同机；示例路径按默认部署）：

```bash
# 1. 快照（守护进程继续服务；对在线根只读）
factory-ai/scripts/backup.sh ~/.fusion/factory-ai ~/.fusion/factory-ai/config /tmp/factory-ai-backup

# 2. 恢复到全新根（先校验 manifest，再落盘）
factory-ai/scripts/restore.sh /tmp/factory-ai-backup /tmp/restored-data /tmp/restored-config

# 3. 证明恢复有效：manifest 复核 + config.validate + 完整事件哈希链回放；
#    成功时打印 "VERIFY OK <event-count>"
factory-ai/scripts/verify-restore.sh /tmp/restored-data /tmp/restored-config /tmp/factory-ai-backup
```

当目标数据根已存在 `factory-ai.db` 时 `restore.sh` 拒绝执行（exit 2）——覆盖
需要显式 `--allow-live` 标志，且即便如此也必须先停守护进程（覆盖守护进程
打开中的 db 会造成损坏）。要切换到恢复后的根：停守护进程 → 带
`--allow-live` 恢复 → 跑 `verify-restore.sh` → 用 `--dir` 指向恢复根重新
启动。

已知限制（有意为之，spec 2026-11-30-bizplane-m3a §6a.5）：

- **仅限同机。** 跨机恢复不在范围内：配置根中的 source 凭据是 macOS
  钥匙串裸服务名引用，在另一台机器上无法解析，因此 config 重校验只是
  同机验证步骤。
- **agent-studio 侧状态不在备份内。** 备份不覆盖 studio 守护进程——团队
  注册表、任务看板、收件箱/剧本状态都在 studio 侧。恢复后需重新注册团队
  （控制台 TeamPage 或 `create_team`），并在重新派发前补种流水线依赖的
  任务。
- **恢复后冒烟。** 恢复工单前，先探测幸存的 studio 守护进程 UDS
  （`teams.list` 必须应答），并通过一个重新注册的团队跑一次小型派发，
  确认恢复后的控制面真的能触达 agent——而不只是字节校验通过。
- **`--allow-live` 恢复是合并而非替换。** 对已存在的根做恢复只会覆盖备份中
  有的文件；备份之后新写入的内容（更新的 reports、leads、配置残片）会留下，
  且 `restore.sh` 和 `verify-restore.sh` 都不会标记，切换可能得到时间线混杂
  的根。优先恢复到全新根，再把守护进程切过去。

## API 表面

传输方式：Unix Domain Socket 上按行分帧的 JSON-RPC 2.0 —— 每行一个请求
`{"id":..., "method":"...", "params":{...}}`，每行一个响应
`{"jsonrpc":"2.0","id":...,"result":...}` 或
`{"error":{"code":...,"message":...}}`。未知方法返回 `-32601`；未知或非法
参数返回 `-32602`；处理器失败落入 `-32000` 服务端错误段（消息原样透出）。
M0 同一时刻只处理一条连接，连接内串行。

`rpc.hello` 是控制台偏斜守卫握手；返回
`{"name":"factory-ai","version":"0.1.0"}` 为控制器绑定值 —— 两个值不匹配时
控制台拒绝业务路由。

全部 37 个方法（M0 + M1 + M2 + M3a + M4a + M4b + M4c + M4d）：

| 方法 | 用途 |
| --- | --- |
| `rpc.hello` | 偏斜守卫握手（name + version 绑定） |
| `lead.create` | 受理一条线索（按 source + external_ref 去重，策略快照） |
| `lead.list` | 全部线索，旧到新 |
| `lead.get` | 按 id 取一条线索 |
| `project.create` | 分配下一个 `ai-XXXX` 编号，从 `ai-template/` 脚手架 docs，插入行 + 事件 |
| `project.list` | 全部项目，旧到新 |
| `project.get` | 按 id 取一个项目 |
| `project.transition` | 进入状态机的唯一变更路径：进入下一阶段、终态请求（`reject`/`lose`）、或 `archived` 收尾；运行门禁求值器，失败时透出门禁原因 |
| `project.resume` | 清除项目开放阶段运行上的暂停覆盖（预算上限暂停后的操作员恢复手段）；仅覆盖层 —— 不动 `projects.status`，下一次派发仍由操作员触发 |
| `project.finance_summary` | 面向控制台仪表盘的只读批量报价读取：每项目一行，含 `has_approved_quote`、最新已批准的项目级 `quote-approve` 价格（`quote_price` —— 缺失即 null，绝不为零）、来自 `rates.yaml` 的报价币种，以及每项目成本合计（`tokens_in`/`tokens_out`/`est_cost`，仅为派发成本 —— 不推断任何支付语义） |
| `approval.request` | 登记一个哈希绑定的审批对象（可选 `project_id` 绑定；未知项目 = `-32602`，不写行） |
| `approval.decide` | 决定一个审批（可选 `price_override` 字符串 —— 存入行快照的 G1 报价；RPC 边界校验，M3b） |
| `approval.list` | 全部审批 |
| `review.submit` | 记录评审结论；模型族独立性违规时 fail-closed（不写行，记录 `review.rejected` 事件） |
| `readiness.status` | 运行全部 P1-P5 探针，全部通过才 `open` |
| `readiness.probe` | 重跑单个探针（`P1`..`P5`） |
| `config.get` | 已加载配置快照 |
| `config.validate` | 重新校验配置；返回 `{valid}`，不抛错 |
| `audit.query` | 分页的哈希链事件流（entity/entity_id/after_seq/limit 过滤） |
| `costs.report` | costs 表明细 + token/成本合计，可按项目过滤 |
| `run.dispatch` | 异步派发一个阶段运行到 agent-studio（底层 `teams.run_member`）；立即返回 `{run_id, task_id, status:"running"}`，运行在后台完成；项目开放阶段运行处于暂停态时拒绝派发（M3b） |
| `run.list` | 某项目（省略 `project_id` 时为全部项目）的运行记录，新到旧 |
| `outbound.send` | 为阶段产物渲染 RFC-5322 邮件草稿到 `<data>/drafts/` + 插入 delivery 行（`package_hash` = 磁盘产物 sha256，`sent_at` NULL） |
| `outbound.accept` | 在项目 delivery 行上记录客户验收（`accepted_at`） |
| `outbound.transmit` | 经 sidecar 真实发送项目最近一笔交付 —— fail-closed 顺序：delivery 行存在、未验收、无既往回执、G5a 审批绑定当前磁盘 `delivery-package.md` 哈希、记录哈希未漂移；发送未启用/凭据缺失/sidecar 不可用一律回落 `{sent:false, draft_mode:true}`（不报错、不写回执）；成功写入 `transmit_receipts` 行 + `outbound.transmitted` 事件 |
| `outbound.list` | delivery 行（可按项目过滤），含回执状态 |
| `platform.status` | 平台连接器状态 + 详情（休眠 v1：无凭据时为 `disabled`） |
| `report.list` | 报告台账行（`id`、`generated_at`、`sent_at` —— 自发送完成前为空），新到旧 |
| `report.get {id}` | 单条报告行及其存储的 markdown（存储路径对 `<config-root>/reports/` 做包容检查） |
| `retro.get {project_id}` | 读取一个已归档项目的报价-实际复盘（`{retro}`）；项目不存在或未归档时返回 `-32000`（只有已归档项目会写入复盘） |
| `source.browse {source, limit}` | 按源浏览入站队列：email 源经 sidecar 只读 `list_email` 实时列出邮箱（新到旧；limit 默认 20，收敛到 1..50），每行按线索去重索引标注 `ingested`/`lead_id`；非 email 源返回其已入队的 leads 表行（`note:"queue rows"`）。纯只读 —— 不动游标/已读标记；未知源 `-32602`，sidecar 失败 `-32000`（绝不退化为带说明的空列表） |
| `source.ingest {source, uid}` | 操作员录取一条浏览到的邮箱消息：按 UID 经 sidecar 只读 `fetch_email` 取回，再走与轮询完全一致的入队路径（共享 `IngestEmail` 助手 —— 同样的 `lead.created` 事件与产物树写入）；按 `(source, external_ref)` 去重，重复消息返回已有线索且 `created:false`；仅 email 源；无 Message-ID 的消息拒绝 `-32602` |
| `source.feedback {source, external_ref, decision, snapshot, ingest}` | 操作员对一条浏览消息做标记（`accept` = 录取为线索，`reject` = 忽略）：按 (source, external_ref) 唯一键 UPSERT 进 `source_feedback` 表，并在同一事务内写 `source.feedback.recorded` 事件；`ingest:true` + `accept` 追加录取步骤（录取失败时标记行仍然成立 —— 错误信息同时披露两个事实）；仅 email 源（否则 `-32602`） |
| `source.rules.propose {source}` | 基于该源已标记样本的确定性规则归纳：主题 token（小写、≥2 字符）+ 完整发件地址 + 发件域名；候选需满足 ≥2 次接受且 0 次忽略；按 matched_accept 降序最多 5 条；已标记行不足 3 条时返回空 `rules`（`based_on` 携带标记计数）。纯只读 —— 不落任何状态 |
| `source.rules.apply {source, rules}` | 将操作员确认的规则写入 `<config-root>/sources/<source>.yaml`：field ∈ `subject|from|body`，`matches` 1..64 字符（否则 `-32602`）；yaml.Node 树编辑只替换 `rules` 键（注释、键序、其他键原样保留），tmp+rename 原子落盘；内存中的源配置即时重载，轮询器无需重启即应用新规则；`source.rules.updated` 事件记录规则数 |
| `outbound.config.get` | 读取 outbound.yaml 编辑器载荷（控制台 P4 编辑器用：SMTP host/port/from/username、凭证 + transmit 块，凭证一律以 keychain 引用字符串传递 —— 响应中绝不出现密钥明文；report 块只读附带）；outbound.yaml 缺失或不可解析为 fail-visible `-32000`，绝不返回捏造的默认值 |
| `outbound.config.update {smtp_host, smtp_port, from, username, credential, transmit}` | 先验证后原子重写 outbound.yaml：端口 1-65535、纯 keychain 凭证引用（无 scheme/无空白）、transmit 开启时 host+username 非空（否则 `-32602`）；yaml.Node 树编辑只触碰可编辑键（注释与 report 块逐字保留），编码结果在 tmp+rename 前先过共享 readiness 加载器验证，rename 成功后立即重新套用 sidecar 的实时发送配置（新 SMTP 账号无需重启即对 transmit 生效），重套或 `outbound.config.updated` 事件写入失败都以错误显式暴露 |

## M1 交付闭环

M1 激活管线的剩余环节：无头 Agent 执行、产物回写、成本记账、外发草稿与
验收。门禁求值本身未动 —— M1 补齐的是门禁的输入。

**异步派发（`run.dispatch {project_id, stage}`）。** 校验项目/阶段，写入
`runs` 行（status `running`）+ `run.dispatched` 事件，然后在 goroutine 中
执行 `teams.run_member`，立即返回 `{run_id, task_id, status:"running"}`；
客户端轮询 `run.list`。每次派发前先确保团队/任务映射就绪（`teams.register`
幂等执行，任务 id 为 `<project>-<stage>`）；团队注册表在 agent-studio
守护进程侧，仅存于内存。同一项目+阶段存在 pending/running 运行时再次派发
返回 `-32000`。每次运行受 **30 分钟上限** 约束，goroutine panic 会被兜底
为 `run.failed` 行 —— 派发失败不会带崩守护进程。

**产物回写 + 成本。** 运行成功后，每个声明阶段产物依据成员的
`artifact_ref` 文件内容（兜底：`result.summary`）写入
`ai-XXXX/docs/<name>.md`，落盘后计算 sha256 记入 `artifacts` 行 +
`artifact.recorded` 事件。**每个** 终态运行（ok、capped、error）都会依据
`teams.run_usage` 的 token 数记一条 `costs` 行，并更新
`stage_runs.spent_tokens`。capped/error 运行记成本但 **不写任何产物**
（fail closed —— 门禁会如实失败）。

**外发仅草稿（`outbound.send {project_id, channel, payload_ref}`）。**
依据阶段产物渲染 RFC-5322 邮件草稿到
`<data>/drafts/<project>-<artifact>.eml`，插入 `sent_at` NULL 的 delivery
行。**M1 不做 SMTP 拨号**（outbound.yaml 凭据保持占位；真实发送在 M2
通道桥）。`outbound.accept {project_id}` 在 delivery 行上设置
`accepted_at`（运营确认客户验收；重复验收返回 `-32000`）。

**门禁绑定。** 已部署的 `pipeline.yaml` 绑定全部门禁：G0（S0，
human+review）、G1/G1b（S1）、G2（S4）、G3（S3）、G5a/G5b（S5）；
S0 评审 `requirements-brief`，S5 产物包含 `delivery-package.md`。
`gate.failed` 事件携带 `gate_id` + `reason`，`review.submit` 会以提交时
磁盘产物 sha256 填充 `reviewed_hash`。M1 中评审运行仍为 **仅记录**：
门禁消费 `review.submit` 结论；真正派发评审运行在 M2。

**迁移 0002**（`internal/store/migrations/0002_m1_dispatch.sql`，仅前向）
新增 `runs` 表（`id, project_id, stage, role, task_id, status,
subagent_id, summary, artifact_ref, tokens_spent, error, created_at,
finished_at`），并在 `(project_id, stage)` 上建索引。

## 邮件通道（M2，channel-bridge sidecar）

邮件收发经由一个 Python sidecar（`sidecar/channel-bridge/main.py`），内部
复用 [fusion-channel](https://github.com/dahai80/fusion-channel) 的
`email_imap` 适配器（收件：IMAP 拉取 + MIME 解析；发件：SMTP 发送）。Go
侧按 fusion-console harness sidecar 的模式以 stdio JSON-RPC 2.0 首次使用
时拉起进程，失败后下次调用自动重启。

- **发件**：`outbound.transmit` 在凭据可用时经 sidecar 真实发送已审批的
  交付物（`outbound.yaml` 的 transmit 凭据引用，密钥由 sidecar 侧从 macOS
  钥匙串或 `FUSION_FACTORY_AI_*` 环境变量覆盖解析——IPC 上不传明文密钥）。
  发送受**哈希绑定审批门禁**约束（fail-closed 顺序）：delivery 行必须存在
  且未验收、无既往回执；必须存在绑定到当前磁盘 `delivery-package.md`
  哈希的 G5a `delivery-approve` 审批（审批后产物漂移即拒绝发送）；记录的
  `package_hash` 必须仍与磁盘文件一致；且待发送的草稿正文必须仍与已审批
  产物一致（手工改过的草稿正文会拒绝发送）。真实发送在一个事务内写入
  `transmit_receipts` 行（delivery id、message id、param hash、sent_at）
  与 `outbound.transmitted` 事件；已有回执的 delivery 再次发送会被拒绝。
  **收件人契约**：渲染出的草稿 To 恒为 `operator@local` 占位符（factory-ai
  不自行解析客户地址）——`outbound.transmit` 前须由人工把草稿 `.eml` 的
  `To:` 头改为真实收件人（即 M1 的"草稿由人搬运"环节）；带着未修改占位符
  （或空 `To:`）发送会被拒并回落草稿模式（`{sent:false, draft_mode:true}`，
  显著记日志、不写回执）。`outbound.yaml` 未启用 transmit（无 `transmit:`
  块）、凭据缺失或 sidecar 不可用时，发送同样回落草稿模式
  （`{sent:false, draft_mode:true}`——不报错、不写回执）。发送的回复以
  `In-Reply-To` 携带线索邮件的 `Message-ID` 实现线程归并。SMTP 登录用户名
  取 `outbound.yaml` 的 `username`（可选），缺省回落为 `from` 地址
  （fusion-channel 适配器要求用户名非空）。
- **收件**：当 `sources/email.yaml` 声明了 `credential`、`host`、
  `username` 且至少一条 `rules` 时，轮询器每分钟运行一次：IMAP 拉取 →
  MIME 解析 → 选择规则（`subject`/`from`/`body` 上的不区分大小写子串匹配，
  OR 组合；**无规则 = 不轮询**，fail-closed）→ message-id 去重 → 走既有
  `lead.create` 路径入库（`source=email`、`external_ref=Message-ID`、原始
  报文与附件落入 artifact tree）。重复邮件由 lead 服务的 UNIQUE 索引拦截。
  拉取侧维护持久化的**按文件夹 UID 游标**（存于 sidecar 轮询状态文件）：
  只拉取大于游标的 UNSEEN UID，按最旧优先取前 `poll_limit` 封——即使一次
  突发邮件超过 `poll_limit`，最旧的邮件也不会被永久饿死（只读方式 select
  永远不会打上 `\Seen` 标记，朴素的"最新 N 封 UNSEEN"窗口会饿死旧邮件）。
  游标只在整批拉取成功后推进：批中途崩溃则下一轮整批重拉，重复由 lead 的
  UNIQUE 索引拦截——正常路径不会静默丢失邮件。明确的 M2 取舍：每封邮件
  至少评估一次（正常路径恰好一次）——修改选择规则不会重扫已清完的历史。
  残余崩溃窗口（明确、已接受）：若在 sidecar 游标推进与 Go 侧
  `lead.create` 提交之间崩溃，该批邮件会丢失。
- **凭据引用一律为裸钥匙串服务名**（如 `email-imap`）：不允许
  `keychain:` 前缀，也不允许内嵌 `://` 的 URL。`sources/*.yaml` 与
  `outbound.yaml` 的校验都会拒绝其他写法——sidecar 用
  `security find-generic-password -s <ref> -w` 与 `FUSION_FACTORY_AI_*`
  环境变量覆盖解析密钥，引用必须是字面服务名。
- **就绪探测**：P1 的邮件分腿 = sidecar 健康检查 + IMAP 凭据静态探测
  （不做真实登录）。sidecar 宕机时仅该分腿降级；email 源缺选择规则同样
  降级（fail-closed）。
- **运维**：解释器解析顺序为 `FUSION_FACTORY_AI_SIDECAR_PYTHON` → 工作区
  `.venv` → `python3.12`/`python3`；脚本路径可用
  `FUSION_FACTORY_AI_SIDECAR_SCRIPT` 覆盖。钥匙串条目用
  `security add-generic-password -s <credential-ref> -a factory-ai -w`
  写入。sidecar 依赖见
  `factory-ai/sidecar/channel-bridge/requirements.txt`（fusion-channel 以
  editable 路径依赖引入）。
- **离线测试**：`pytest factory-ai/sidecar/channel-bridge/ -q`（mock
  IMAP/SMTP，无网络）。

## 平台连接器（M2，休眠 v1）

`internal/connector` 将平台线索来源以**刻意休眠的 v1** 形态交付：仅连接器
代码 + 合同测试，不激活。当 `sources/platform.yaml` 声明 `kind: platform`
且 `credential` 为空时，轮询器在启动时打一行日志并保持 disabled——不发
任何网络请求。

- **接线（激活时）**：OAuth2 authorization-code 客户端对接平台 REST API
  （`api_base` + `oauth` 块：client_id、authorize_url、token_url、scopes），
  按 `poll_interval`（默认 1m）轮询，每批 `poll_limit` 条，`selection.query`
  过滤。条目映射到线索契约：`source=platform`、`external_ref` = 平台实体
  id、原始载荷以 canonical JSON 落入 artifact tree。`adapters_state` 中
  持久化的按来源游标跳过不晚于它的条目；游标按条目、仅在入库成功后推进。
- **凭据门禁**：只填配置并不会激活可用来源——v1 的任何代码路径都不会
  填充 client secret 与初始 refresh token。激活需要：凭据注入
  （钥匙串/环境变量 + 初始 token 步骤）、在平台开发者门户注册 OAuth 应用、
  以及一个实现了已记录端点形状的合同服务器。
- **表面积**：`platform.status` 返回轮询器状态（`disabled` | `degraded` |
  `ok`）+ 详情；readiness **P5**（"平台来源"）在来源 disabled 时以
  `platform source dormant: ...` 通过，配置后的连接器降级时失败。

## 预算上限（M2）

可选的 token 消耗上限，来自配置根下的 `budget.yaml`：

```yaml
per_project_tokens: 5000000   # 0 / 缺省 = 无项目上限
per_stage_tokens: {}          # stage id -> 上限；0 / 缺省 = 无阶段上限
```

`run.dispatch` 在与 runs 行插入相同的事务内检查两级上限（对并发成本写入
保持一致快照）：项目上限汇总该项目的 `tokens_in + tokens_out`，阶段上限
汇总同一 `(project, stage)` 的合计。超限拒绝派发并返回 `-32000` 业务错误
（`budget: project cap exceeded (spent N > cap M)` /
`budget: stage <id> cap exceeded`）——不创建 runs 行、不启动任何 agent。
被上限截断（capped）与出错的运行仍记录 costs 行（真实消耗），但不写任何
产物（fail closed）。

触发上限时还会暂停该项目的开放阶段运行覆盖层（M3a：`stage_runs.state`
翻转为 `paused`，`projects.status` 保持 `active`），让操作员一眼看到被
阻塞的阶段；暂停是尽力而为，`-32000` 拒绝始终是权威的 fail-closed 响应。
`project.resume` 只清除暂停覆盖层 —— 下一次派发仍由操作员触发。

## 多项目并发（M3a）

派发在项目之间并行、单次派发内部保持串行：`run.dispatch` 在单个事务内
写入 runs 行（去重守卫 + 预算检查 + 事件追加共享该事务），代理运行在后台
goroutine 中执行，因此两个项目同时派发时其阶段运行是并行推进的。
single-open-run 索引按 `(project, stage)` 划分、绝非全局；一个项目的失败、
拒绝或预算触发不会波及其他项目的 runs、costs、artifacts 或事件链。
三点验证：三项目 S0-S5 负载场景（`TestE2ELoadThreeProjects`，逐项目链重放
+ 台账隔离断言）、`internal/dispatch/concurrency_test.go` 的交错测试，
以及 `finishRun` 对 `SQLITE_BUSY` / BUSY_SNAPSHOT 的整体事务重试
（5 次线性退避，保证并发收尾绝不遗留 `running` 行）。

暂停语义（spec §6a.4）：预算上限触发暂停的是任务而不是流水线 —— 拒绝将
该项目的 open `stage_runs.state` 翻为 `paused`，`projects.status` 保持
`active`，其他项目继续派发。暂停叠加层让 `run.dispatch`
（`dispatch: stage <id> is paused (resume before dispatch)`，M3b 起
强制）与 `project.transition`（"paused runs must be resumed first"）
双重 fail-closed；`project.resume` 只清除叠加层
（阶段回到 `running`、`stage.resumed` 事件、绝不自动重派发），在运营者
提高上限之前拒绝依然是权威守卫 —— `budget.yaml` 只在启动时读取一次，
所以运营者操作序列是：改上限 → 重启守护进程 → `project.resume` → 重派发。

## 项目绑定审批与 G1 价格（M3a）

`approval.request` 接受可选 `project_id`：存在时必须解析到已有项目
（否则 `-32602`，不写审批行），并存储在审批行（迁移 0006）与
`approval.requested` 事件载荷中；缺省保持旧的未绑定行。
`approval.decide` 接受可选 `price_override` 字符串，存入该行的 channel
快照：这是 G1 审批时运营者录入的报价 —— 项目的金额估算。该字符串在 RPC
边界校验（M3b）：字段缺省时行保持不变；仅含空白的值清除已存价格；其余
值在 trim 后必须匹配 `^\d{1,12}(\.\d{1,2})?$` 且解析后 > 0，否则 decide
以 `-32602 invalid param: price_override` 失败（存入的是 trim 后的值）。
已有行不做迁移。复盘通过
`LatestApprovedPrice(projectID, action)` 读取（最新 approved 行优先；
rejected 与无价格行跳过），因此重新审批幂等地覆盖旧价格，报价-实际
偏差有了真实的人工输入操作数。

## 迁移 0003-0005（M2）

仅前向、内嵌、启动时按序应用：

- `0003_runs_single_open.sql` —— open 状态 `(project_id, stage)` 运行上的
  部分 UNIQUE 索引；派发去重守卫的存储层兜底。
- `0004_transmit_receipts.sql` —— `transmit_receipts` 表（delivery id、
  message_id、param_hash、sent_at）；每笔 delivery 一条回执，重复发送
  守卫读取它。
- `0005_reports.sql` —— `reports` 表（id、path、generated_at、可空的
  sent_at），周报台账（schema v5）。

## 周商业报告（M2）

`internal/report` 将控制面聚合为一份人类可读的周度产物，并自发送给运营者。

- **构建节奏**：定时器按 `outbound.yaml` 的 `report.interval` 触发（Go
  duration，默认 `168h` = 每周；首次触发在一个完整周期之后）。构建失败或
  被拒绝都会显著记日志并在下个周期重试 —— 绝不致命。
- **聚合**：每项目 —— 内部编号（`ai-XXXX`）、运营者设置的内部线索标题、
  项目状态、各阶段运行计数（`runs` 表）、成本 token 合计（`costs` 表）。
- **业务视图（M3b）**：每项目一行业务摘要 —— `报价 <价格> <币种> ·
  闸门 <通过>/<驳回> · 已交付`。价格取自该项目最新一条 approved 的
  `quote-approve` 审批（`LatestApprovedPrice`），原样展示，币种标签取自
  `rates.yaml`（`currency:`；缺省为 `CNY`）；无审批则渲染 `未报价`
  （绝不出现假的 `报价 0`）。闸门计数来自该项目已
  决策的审批行；交付状态对应 archived 终态（active 期间为 `未交付`）。
  计数为项目全周期口径（构建无时间窗过滤，产物 `Window:` 行已注明）。
- **红线（fail-closed）**：报告只展示内部编号 + 运营者标题 —— 绝不出现
  受理邮件原始主题。任何写入之前，构建会从线索树
  （`<data>/leads/<id>/raw/`）恢复每条 email 线索的受理主题，一旦标题与
  受理主题原样相同即**拒绝整个构建**（错误信息点名红线规则；无产物、无
  台账行）。无法解析的原始文件跳过并显著记日志（无法证明相等）。
- **产物**：markdown 位于
  `<config-root>/reports/report-<YYYY-MM-DD>.md`，排他写入（O_EXCL ——
  同日报告已存在是显式拒绝，绝不覆盖），并在同一事务内写入 `reports` 表
  行（`id, path, generated_at, sent_at`）+ `report.generated` 事件；事务
  失败则删除文件。
- **自发送**：发送到运营者自己的固定地址（`outbound.yaml` 的
  `report.to`），走专用 sidecar 客户端，使用 `report.credential`
  （回落 transmit 凭据）。**豁免哈希绑定审批**（设计裁定 3 —— 收件人是
  运营者而非客户）。仅一次 `send_email` 尝试（非幂等，不重试）。sidecar
  宕机 / 无收件人 / 凭据缺失 → 仅产物 + 显著日志，`sent_at` 保持 NULL
  （fail-visible）；成功则盖 `sent_at` + `report.sent` 事件。
- **RPC**：`report.list` → `{reports: [{id, generated_at, sent_at}]}`，
  `report.get {id}` → `{id, generated_at, sent_at, markdown}`（存储路径对
  `<config-root>/reports/` 做包容检查，fail-closed）。
- **迁移 0005** 新增 `reports` 表（schema v5）。

## 报价-实际复盘（M3a）

`internal/retro` 记录项目的报价与实际花费对比，绝不编造数字。

- **报价采集（G1）**：操作员在 `approval.decide` 上输入的价格
  （`price_override`，存入 approvals 行快照）即项目的金额预估。
  `retro.BuildForProject` 通过 `LatestApprovedPrice(projectID,
  "quote-approve")` 读取 —— 以最新一次批准为准。
- **方差诚实原则**：方差 = 报价 vs 机器可读实际值，仅此两者。金额实际值
  取自 `costs` 行的 `SUM(est_cost)`（按派发成本记账原样记录的存储值）。
  在 studio issue #826 解决之前，子代理 token 实际值恒为零，金额实际值
  同样不存在，因此 `variance_pct` 保持 `null`，markdown 打印字面行
  `token actuals: missing (upstream #826)` —— 绝不出现猜测的百分比。
- **rates.yaml（可选，严格解析）**：`currency`（默认 `CNY`）、
  `variance_threshold_pct`（默认 `20`）、按角色参考费率
  （`roles.<role>.hourly_rate` / `unit`）。角色费率作为参考数据原样记录进
  复盘 markdown，绝不参与方差计算。文件缺失不是错误（零配置 → 文档默认
  值）；未知字段启动失败。
- **S2 方差提示**：当过闸转换离开 S2 工作计划阶段，且方差可计算并严格
  高于阈值时，追加一条 `retro.note` 事件（方差、报价、实际、阈值）。
  不可计算或未超阈值 = 无事件。提示写入失败只响亮记日志，绝不谎报转换
  失败（转换已提交 —— fail-visible，非 fail-closed）。
- **S5 归档产物（fail-closed）**：归档项目时，在同一归档事务内、提交之前
  构建并写入 `<config-root>/ai-XXXX/docs/retro.md`（O_EXCL 排他写、路径
  包容检查）并追加 `retro.recorded` 事件。复盘写失败会回滚整个归档：项目
  不被归档、失败响亮记日志、不残留任何 `project.archived` /
  `retro.recorded` 事件。若事务在 hook 已写入 `retro.md` 之后才失败，
  会尽力删除该孤儿文件（保留原始错误），归档重试永远不会被 O_EXCL
  复盘写入永久阻塞（M3b）。rejected / lost_bid 终态永不写复盘。
- **Markdown 内容**：仅内部编号 + 操作员设置的内部线索标题（满足红线，
  不含客户内容）、报价（`报价 <price> CNY`）、token 实际值（#826 未解决
  期间带缺失说明行）、方差行（或 `not computable (missing data)`）、以及
  原样记录的按角色参考费率表。
- **RPC**：`retro.get {project_id}` → `{retro: {project_id, code, title,
  quote_price, actual_cost, actual_spend{tokens_in,tokens_out}, variance_pct,
  generated_at}}`；项目不存在或未归档时返回 `-32000` 业务错误。

## 测试

```bash
go test ./... -count=1
```

单元测试覆盖每个包；`cmd/factory-ai/e2e_test.go` 用临时数据根启动真实二进制，
走通完整线上面（hello、线索创建/查询、项目创建/带门禁的流转、审批、评审
独立性、就绪、审计、成本）。

## 设计文档

- 管线设计规范：`docs/superpowers/specs/2026-11-27-business-delivery-pipeline-design.md`
  （fusion-console 仓库）
- M0 实施计划：`docs/plans/2026-11-27-bizplane-m0-control-plane.md`
- M1 交付闭环计划：`docs/superpowers/plans/2026-11-28-bizplane-m1-delivery-loop.md`
  （fusion-console 仓库）
- M2 计划：`docs/superpowers/plans/2026-11-29-bizplane-m2.md` +
  设计 `docs/superpowers/specs/2026-11-29-bizplane-m2-design.md`
上方历史计划/设计文档保留原始的 `bizplane` 文件名；它们存放在私有源仓库（以及注明处的 fusion-console 仓库），不在本仓库中。

## 限制（M0 + M1 + M2 + M3a + M3b）

- 缺少 channel-bridge sidecar（或凭据未解析）时外发仍为仅草稿：
  `.eml` 渲染 + delivery 行，transmit 回落草稿模式（见上文"邮件通道
  （M2）"）。渲染草稿的 To 恒为 `operator@local` 占位符：带着未修改占位符
  发送会被拒——操作者须在 `outbound.send` 与 `outbound.transmit` 之间手工
  修改草稿 `.eml` 的 `To:` 头。
- 真实发送成功后草稿 `.eml` 仍留在磁盘：同一项目+产物的下一次
  `outbound.send` 会因 O_EXCL 独占创建被拒，直到手工删除已发送草稿（由
  操作者删除或归档）。
- 评审运行在 M2 中仍为仅记录：门禁消费 `review.submit` 结论（M2 新增的是
  模型族独立性/自审批阻断，而非真实评审派发）。
- 团队注册表（`teams.register`）在 agent-studio 守护进程侧仅存于内存
  —— studio 守护进程重启后的重新注册是预期行为，且幂等。
- RPC 服务为串行：同一时刻一条连接，连接内请求顺序处理（派发工作本身
  在后台执行）。
- 配置播种未完成：默认配置根为空，需先手工创建必需文件。
- 不接入 fusion-supervisor：按规范由 `scripts/start.sh` 自管生命周期。
- 子代理用量/令牌记为 0：agent-studio 守护进程未向上回传
  `teams.run_member` 用量，成本行存在但预算核算在上游修复前不生效。
- 若 `finishRun` 事务失败，runs 行停留在 `running`，重复派发守卫会一直
  阻止该项目+阶段的再派发，需手工清理——失败会显著记日志（终审确认）。
- 守护进程回传的运行 `artifact_ref` 读取时不做路径包容检查
  （local-first 威胁模型：studio 守护进程与本服务同用户运行）。
- 项目终态为 `archived`；`delivered` 转移会被拒绝（fail-closed）。

## M3b 加固（报告业务视图 + fail-closed 修复）

M3b（分支 `feat/bizplane-m1`）交付周报业务视图（见上文周商业报告一节的
"业务视图（M3b）"）外加三个 fail-closed 加固修复：

- **暂停阶段派发拒绝**：当项目的开放阶段运行带 `paused` 叠加层时，
  `run.dispatch` 拒绝派发（`-32000`，
  `dispatch: stage <id> is paused (resume before dispatch)`）——
  先 resume 再 dispatch 的顺序在 RPC 边界强制执行，补上 M3a 中仅派发
  可绕过暂停的缺口。
- **孤儿复盘清理**：若归档事务在复盘 hook 已写入 `retro.md` 之后失败，
  会尽力删除该孤儿文件（保留原始归档错误），归档重试永远不会被 O_EXCL
  复盘写入永久阻塞。
- **`price_override` 校验**：`approval.decide` 在 RPC 边界校验价格 ——
  trim 后须匹配 `^\d{1,12}(\.\d{1,2})?$` 且解析后 > 0，否则返回
  `-32602 invalid param: price_override`；仅空白值清除已存价格，字段
  缺省保持不变（见上文"项目绑定审批与 G1 价格"）。

## 源浏览（M4a，按源页签）

M4a（分支 `feat/bizplane-m1`）打开面向操作员的入站表面，支撑 fusion-console
的 S0 源浏览页签：项目运行中，操作员可以查看真实邮箱，并有意识地把某条
消息拉入管线。两个 RPC，均由 channel-bridge sidecar 新增的只读方法
（`list_email` / `fetch_email` —— 纯 IMAP 读取；持久化的轮询 UID 游标与
`\Seen` 标记绝不触碰）支撑：

- **`source.browse {source, limit}`**：email 源实时列出邮箱、新到旧
  （limit 默认 20，收敛到 1..50），每行按线索去重索引标注
  `ingested`/`lead_id`；非 email 源返回其已入队的线索行。列表不过滤 ——
  选择规则只约束轮询器，不约束操作员视图。
- **`source.ingest {source, uid}`**：按 UID 取回一条浏览到的消息，走与
  轮询完全一致的入队路径（共享 `IngestEmail` 助手 —— 同样的
  `lead.created` 事件与产物树写入）；按 `(source, external_ref)` 去重，
  重复消息返回已有线索且 `created:false`。

Fail-closed：未知源、或 `source.ingest` 收到非 email 源返回 `-32602`，
sidecar 失败返回 `-32000` —— 浏览绝不退化为带说明的空列表。rpc `Service`
新增 `SetMailbox` 装配（与轮询器共用同一个 sidecar 客户端实例），未装配前
两个方法均 fail-closed。控制台侧（独立仓库）：按源浏览页签 + 录取按钮 +
已入队徽标。

## 反馈标记与规则归纳（M4b）

M4b 闭环筛选学习：操作员对浏览消息的接受/忽略决策成为轮询选择规则的训练
数据 —— 全程无 LLM，归纳是确定性的。

- **`source.feedback`**（migration 0008，`source_feedback` 表）：按
  `(source, external_ref)` 每键一行 UPSERT —— 最后一次决策生效；快照
  （主题/发件人/摘录）随行落库，归纳无需回源重新拉取邮箱。`ingest:true` +
  `accept` 串联常规录取步骤；录取失败时标记行仍然成立，错误同时披露两个
  事实。
- **`source.rules.propose`**：对已标记行的纯函数。候选为主题 token
  （unicode 字母/数字连续段、≥2 字符、小写化）、完整发件地址、发件域名。
  候选在 ≥2 条接受中出现且 0 条忽略即入选；按 matched accepts 取前 5。
  已标记行不足 3 条（`inductionMinLabels`）时提议为空 —— 不做冷启动猜测。
- **`source.rules.apply`**：经 yaml.Node 树编辑只替换 `rules` 键写入源
  yaml（注释与无关键逐字保留；空规则渲染为 `rules: []`），随后内存重载该
  单个源（`config.LoadSource`）—— 轮询器无需守护进程重启即应用新规则。

控制台侧（独立仓库）：每条浏览行的 忽略 按钮（携带行快照的 reject
标记），以及邮箱列表上方的规则提议卡（每次浏览刷新即拉取 propose，应用
按钮回传规则并重载 pipeline 配置）。

## 外发配置编辑器（M4c）

M4c（人工反馈 2026-12-01）把 outbound.yaml 通道配置暴露到控制台 P4 准备
详情：`outbound.config.get` 返回编辑器载荷（凭证仅以 keychain 引用字符串
传递），`outbound.config.update` 验证（端口范围、纯 keychain 引用、
transmit 开启时 host+username 非空）后经 yaml.Node 编辑重写文件 —— 注释与
report 块逐字保留，编码结果在原子重命名前先过共享 readiness 加载器。
report 块保持固定 —— 操作员地址按设计裁定豁免审批，故不开放编辑。控制台
侧（独立仓库）：P4 详情渲染表单，经 `POST /api/pipeline/outbound/config`
保存，P4 探针在下次刷新时按新配置重跑。rpc `SetConfigRoot` 现已在
`cmd/factory-ai/main.go` 装配（此前仅测试可用 —— `source.rules.apply` 在
线上同样不可用）。

## 商业控制平面（V2.2.1）

V2.2.1 商业层把 factory-ai 变成 auto-business 闭环的权威控制平面：访问
策略、商业意图、生产关联、持久化运营、外发合规审批、证据、资源所有权、
USD-minor 预算台账、试点工时导入与业务报表。在 M0-M4 方法集之上新增注册
51 个 RPC 方法（共 91 个），每个方法在后端未装配时都 fail-closed
（`-32000` 固定消息）—— daemon 主程序启动时全部装配。

- **访问策略**（`policy.publish` / `policy.authorize` / `policy.purge`）：
  本地发布流，乐观版本控制（`expected_previous`），合法模式
  `disabled|manual|read|prepare|execute`，强制 evidence 引用 + 审阅元数据
  + 过期时间。发布要求 `secure_delete=ON`（默认 DSN 已开启）。
- **商业意图**（`commercial.bid` / `delivery` / `external_action` /
  `transition` / `freeze` / `register_production`）：幂等键意图行；同键
  不同输入是类型化冲突，意图独占 opportunity/milestone 槽位，已接受交付
  不可变，freeze 需要 evidence + reason 并遵循 aggregate-version CAS。
- **运营**（`operation.reserve` .. `operation.expire_reviews`）：持久化
  执行状态机 —— reserve 消耗哈希绑定的流水线审批（状态 `approved` 且
  subject hash 匹配，仅一次）；preflight 绑定 target/payload/policy/rules
  版本；manual handoff 单赢家，由真实 `LatestPass` 合规检查守护（按纯
  策略 action 查询，`operation.action` 列见迁移 0020 —— `action_key`
  内嵌 intent id）；dispatch 要求已验证的生产能力；reconciliation 凭
  machine-stop 证据一次性结算；审阅窗口到期进入升级。
- **外发合规**（`compliance.scan` / `approve` / `recheck`，P2 结算切换）：
  fusion-guard 守护进程 `guard.compliance.scan/approve/recheck/latest_pass`
  之上的薄适配层（确定性 Tier-1 扫描器 + rules_v1 由 guard 携带，裁决在
  guard 侧持久化）。本地扫描器/规则引擎随切换退役 —— wire shape 与切换前
  逐字段一致（artifacts 在 `scan` 与 `recheck` 上均以 base64 `content_b64`
  传输；nil 内容 artifact 被拒绝）。approve 只承认与 guard 侧已持久化
  服务端扫描匹配的决策 —— 客户端提交的裁决永不被信任。guard 拒绝以类型化
  `-32012` 映射链到 `ErrNoValidPass`（fail-closed）。接线：
  `FUSION_GUARD_SOCK`（默认 `/tmp/fusion-guard.sock`）；仅当 socket 存在时
  才接线 backend，否则 compliance RPC 全部 fail-closed。鉴权为 guard 的
  peercred（同 uid）+ 逐调用租户授权。operations preflight（`LatestPass`）
  走同一 guard 面。
- **审批**（`approval.request` / `decide` / `list`，P3 结算切换）：
  fusion-harness gates CAS（dahai80/fusion-harness#474）为决策并发权威 ——
  每个请求打开一个 harness gate 并保存其一次性 CAS token（migration 0022）；
  每次 decide 必须先赢得 gate 的 compare-and-swap（恰好一个决策者胜出，
  败者在任何本地写入前被拒绝），本地行才翻转，事务内二次校验 pending 状态。
  持久化保留在 factory-ai 侧（SQLite 行、哈希绑定 subject、
  `LatestApprovedPrice` 背后的价格快照、list 动词、哈希链事件）—— harness
  仅在内存中保存 gates，因此 harness 重启自愈：对已丢失 gate 的 decide 会
  重建新 gate 并仍然恰好翻转一次。harness 宕机时 decide fail-closed 拒绝，
  行保持 pending。接线：`FUSION_HARNESS_SOCKET`（默认
  `$FUSION_HOME/run/harness.sock`，`FUSION_HOME` 默认 `~/.fusion`，与
  harness start.sh 一致）；无 socket 时保持切换前纯本地 decide 路径。
- **证据**（`evidence.publish` / `evidence.recover`）：`<data>/evidence`
  下按 sha256 寻址的 blob 存储，摘要不匹配即隔离；operations 与结算引用
  的就是这些 evidence。
- **所有权**（`ownership.declare` / `ownership.get`，P5 结算切换）：fusion-identity
  所有权权威（`/v1/ownership/declare` + `/v1/ownership/get`）之上的薄适配层。
  `declare` 执行单调 epoch 下限校验（回退即类型化 `epoch_below_floor` 失败并
  携带持久化 floor）；`get` 返回声明或结构化 `ownership_missing` 状态 ——
  绝不以 `-32000` 传输错误表达"未声明"（修复红队审计记录的缺陷：未声明
  资源曾表现为守护进程错误）。本地租约生命周期（`issue`/`renew`/`revoke`/
  `quarantine`/`reset`/`begin_drain`/`authorize`/`cutover_*`/`rollback`）随
  切换退役 —— 这些动词现为 `-32601`。接线：`FUSION_IDENTITY_URL`（默认
  `http://127.0.0.1:11470`）+ `FUSION_IDENTITY_SERVICE_TOKEN`；无 token 时
  ownership RPC 全部 fail-closed。本地休眠表（migration 0014）不再读写；
  数据迁移到 identity 为操作员步骤。
- **佣金**（`commission.quote` / `commission.bind`，P4 结算切换）：fusion-commerce
  佣金权威（`POST /v1/commission/quote` + `/v1/commission/bind`）之上的薄适配层。
  本地 `BindCommissionQuote` 阶梯计算随切换退役 —— 上游 `(tenant, client_ref)`
  绑定行及其审计流即台账记录；`bind` 按 `(tenant, client_ref)` 幂等（重放返回
  已存行）。租户经 `X-Fusion-Tenant` 头传递，绝不入 body。接线：
  `FUSION_COMMERCE_URL`（默认 `http://127.0.0.1:11512`）+ `FUSION_COMMERCE_TOKEN`；
  无 token 时 commission RPC 全部 fail-closed。注意：上游目前仅以 identity JWT
  守卫佣金路由（`internalAuth` service-token 模式尚未应用于该处 —— 已在
  dahai80/fusion-commerce 提 issue 跟踪）；落地前实际调用会以类型化错误透出
  上游 401。其余台账动词（`ledger.ensure_pool` .. `ledger.payment_fact`）保持
  本地：资金池/预留/结算/FX/支付事实暂无上游对应物。
- **台账**（`ledger.ensure_pool` .. `ledger.payment_fact`）：USD-minor
  资金池 + 预留腿（currency/quota/token），CAS 版本化结算并释放未用
  额度，FX 快照（fresh/cache/operator 三种来源）与追加式支付事实。并发
  下超额预留恰好拒绝一次，资金池永不过支。
- **试点 + 报表**（`pilot.import` / `pilot.labor` / `business.report`）：
  JSONL 工时事件导入带逐行字节 checkpoint（断点续传从最后持久行重放，
  冲突在冲突行暂停），业务规则隔离（坏行 fail-visible 跳过，绝不中断
  流）；报表按 opportunity 对账已确认回款（economic net 不重复计入
  已授标又已收款的工作），精确时薪要求已确认回款且单一币种，完整度按
  两侧去重 opportunity 计数，pending 以窗口末为界。

运维部署要点：daemon 启动时装配全部后端（`wireCommercial`）；方法清单
与 fail-closed 行为由 `TestCommercialMethodsFailClosedWithoutBackends`
覆盖。受控部署验收（全链路、重启持久性、线上故障矩阵）及其发现并修复
的缺陷见
[docs/auto-business-v2.2.1-acceptance.md](docs/auto-business-v2.2.1-acceptance.md)。
