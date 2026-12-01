# GroupFerry

GroupFerry 是一个用于实验网络的组播监听关系管理与接收者复制服务。它在普通用户权限下通过两个回环 UDP 端口运行：控制端口接收带校验和的 v1/v2 二进制成员报告，数据端口接收带组和源元数据的数据报，再按照接口成员、接收端世代、INCLUDE/EXCLUDE 源过滤和查询时钟生成不可变复制计划。每次交付都绑定计划代，运维侧能区分合法过滤、成员超时、转发失败和晚到旧回执。

本仓只拥有“谁可以接收这个来源发往这个组的数据”这一权威状态。它不计算单播路径，不做 QoS 调速，也不持久化消息消费偏移。

## 目录

- `control`：v1/v2 二进制控制帧、CRC 校验、未知 v2 记录保真和 64 序号重放窗。
- `listeners`：接口/组/接收端成员，成员世代、查询代、租约、变更原因和 v1/v2 快照。
- `filters`：INCLUDE/EXCLUDE 规则、增量源记录、裁决证据和整代复制计划。
- `queries`：一般查询、指定组查询、最后成员探测、重查合并、手动时钟和持久待办。
- `forward`：计划原子发布、数据帧、内存或真实回环 UDP 投递、代际回执日志（含坏尾恢复与分段轮换）。
- `monitor`：计划/权威成员/实际回执对账，差异分类和有界历史汇总；另有保留期管理的对账证据归档（编号帧段、CRC 尾损坏恢复、调查持有、计划代际钉读、超保留墓碑）。
- `cmd/groupferry`：服务、演示、帧检查、证据调查与保留清理入口。
- `examples`：v1 真实存量形态和重叠监听场景。

## 快速运行

```bash
go test ./...
go run ./cmd/groupferry demo -json
go run ./cmd/groupferry serve \
  -control 127.0.0.1:7351 \
  -data 127.0.0.1:7352 \
  -receivers alpha=127.0.0.1:7451,beta=127.0.0.1:7452
```

`serve` 只接受回环监听地址与回环接收端，避免测试服务意外暴露到外部网络。控制端的响应是 JSON 回执；数据端响应包含实际采用的计划代、逐接收端回执和对账差异。数据面仍复制原始 UDP payload，响应不替代接收端看到的真实字节。

## 控制语义

v1 报告没有接收端世代或源列表，加载时映射到 `legacy:<interface>`，默认任何源可用。v2 报告以 `interface/group/receiver` 为成员键，并携带成员代、查询代和序号：

- 更高成员代代表同名接收端的新会话，旧会话的延迟报告不能延长新会话租约。
- 同一代的重传由序号窗识别；事务提交失败时不会提前占用序号。
- INCLUDE 只允许列出的来源，EXCLUDE 允许未列出的来源；换代成员不会继承旧过滤器。
- 一个多记录控制帧先完成 CRC、长度、组地址和源地址检查，再进入服务锁，畸形尾记录不会留下前半帧成员。
- v2 不认识的记录保留原始字节，代理读写不会破坏新版本扩展。

## 查询、离开与超时

显式离开不会立即删除成员。查询调度器创建有界的最后成员探测，最后一次等待结束仍未看到新一代响应才按精确成员/查询代删除。刷新会取消旧探测；旧定时器即使与刷新同刻运行，也无法删除代际不匹配的新成员。一般查询、组查询和对账重查分别有独立作用域，同一差异的重复重查请求会合并。

持久查询记录保存“距当前还有多久”而不是旧进程的单调时钟值。v1 成员样本同时保留历史墙钟截止时间；迁移时从旧保存时刻计算剩余租约，并受配置上限约束，主机时钟跳变不会把历史成员永久续活。

## 复制与对账

源过滤器从权威成员快照构建完整 `Plan`，`PlanStore` 在一个临界区内替换整代。数据入口按接口、组、源查找计划，每个数据报 ID 在同一计划代只产生一次业务效果。一个接收端关闭只生成该接收端的失败回执，不阻止其他合格接收端收包。

对账器只把计划中的接收端计为期望收件人；因源过滤未入计划的接收端不会误报为丢包。晚到回执若属于旧计划，会同时留下“当前缺收”和“旧回执”两条可区分证据，不能用历史成功掩盖当前漏送。计划仍有接收端而权威成员已经为空时，报告 `orphan-plan`，调用方可以请求一次合并的对账查询。

## 持久状态

监听成员、源过滤和查询待办各自采用版本化 JSON。成员快照和过滤快照通过同目录临时文件、文件同步和原子改名写入；`listeners.SnapshotStore` 提供 `after-encode`、`after-sync` 两个受控故障点。复制计划的 `before-swap`、`after-staging` 故障点证明失败发布不会暴露半成品。回执可写入仅追加 JSONL，再按 `datagram/plan/receiver` 去重读回。

`examples/v1-members.json` 是旧格式存量：包含缺失接收端身份、超长墙钟租约和 IPv4/IPv6 组。原生迁移测试确认确定性世代、接收端补全和租约上限。

## 对账证据保留、调查读回与尾恢复

对账结论（当时的不可变计划、逐端收件回执、分类缺口）若长期全量保留会耗尽磁盘。`monitor.Archive` 把每条结论作为**自包含连贯束**写入 `<evidence-dir>/segments/seg-%06d.log` 编号段：帧为 16 字节头（`GFAR` 魔数、版本、帧类型、负载长度、CRC32-IEEE）加 JSON 负载；帧类型有结论、范围结束、调查持有、持有释放和清除墓碑。每帧写入后 `Sync`，段压缩走临时文件 + `Sync` + 原子改名 + 目录 fsync。它落地五条语义：

- **只清理已结束的对账范围**：`EndScope(PlanKey, reason)` 记录 `interface/group/source` 范围的结束时刻；`Purge(now)` 只清理结束已满 `RetentionPolicy.MaxAge`（默认 7 天）宽限期的范围，设置 `MaxRecordAge` 时还可按记录年龄兜底清扫从未显式结束的范围。清理顺序是**先为每个被删数据报写持久墓碑帧，再压缩段**：压缩原子重写各段、丢弃对应结论帧但保留全部控制帧；墓碑帧永不清理，进程在两步之间崩溃也不会丢失“已主动删除”的答案。
- **调查读回当时的计划、逐端收件与缺口**：`Record(datagramID, Report, receipts)` 在一个临界区内深拷贝并固化 `Report.Plan`（含每个接收端的过滤裁决）、全部 `Receipt` 和 `Report.Gaps`，三者同帧同序号。`Investigate`/`Lookup` 从跨所有段重建的索引返回 `Evidence`，读路径与写入、轮换、清理共用同一把锁，不会把不同时刻的计划、回执或缺口拼在一起。`InvestigateGeneration(id, gen)` 提供计划代钉住读取，请求其他代返回 `ErrEvidenceNotFound`。
- **调查持有保护在途证据**：`OpenInvestigation`（别名 `Hold`/`Pin`/`Protect`）写持久持有帧；`Purge` 跳过持有的数据报并在 `PurgeReport.HeldSkipped` 计数，`CloseInvestigation`（别名 `ReleaseHold`/`Unprotect`）写释放帧后该证据才可被后续清理。持有状态随段重开恢复，重启不丢失。
- **途中轮换不混用不同代证据**：段在超过 `WithSegmentMaxBytes`（`serve` 默认 4 MiB）或显式 `Rotate()` 时切分，轮换只切换活动段，绝不改写既有结论帧。每条结论自带 `PlanGeneration`，读回时计划代、回执代与报告代必须同代；压缩只按数据报 ID 整帧丢弃。测试以 8 个计划代跨尺寸轮换 + 显式轮换、重开归档后逐条校验代际一致。
- **日志尾损坏保留上一次可证明的完整结论**：打开归档时顺序扫描全部段，遇到魔数/长度/CRC 非法或被截断的帧即终止该段扫描，并把文件截断到该帧起点（只删损坏后缀）。`RecoveryReport` 给出段数、恢复帧数、修复明细以及最后一条完整结论的序号/数据报 ID/时间；`LastConclusion()` 返回它。`forward.Journal.Recover()` 对 JSONL 回执日志提供同样的坏行定位与截断修复，`Journal.Rotate()` 把旧回执滚动为 `<path>.001` 式编号分段。

**超出保留期必须显式回答，不能报告成“没有漏送”。** 被保留策略主动删除的数据报，`Lookup` 返回 `Status="beyond-retention"` 和持久 `Tombstone`（范围、计划代、原始记录时间、清除时间、原因）；`Investigate` 返回包装墓碑的 `*BeyondRetentionError`，可用 `errors.Is(err, monitor.ErrBeyondRetention)`（别名 `ErrRetentionExpired`）判定。只有从未记录过的 ID 才是 `LookupNotFound`/`ErrEvidenceNotFound`。两条路径都不会合成零缺口的空报告——CLI 对超保留期记录会额外打印 “evidence was actively removed by retention; this is not a clean/no-loss reconciliation”。

`Service.Send` 在对账并写入 Ledger 后同步 `Archive.Record`（归档失败会作为持久化错误返回）；`groupferry.Service` 提供 `InvestigateDatagram`、`StartInvestigation`、`FinishInvestigation`、`EndReconcileScope`、`RotateEvidenceLog`、`ApplyRetention` 门面；未配置归档时调查明确返回 `not-found`。

```bash
# 服务启用证据归档：范围结束 7 天后清理，段超过 4 MiB 轮换，每小时清扫一次
go run ./cmd/groupferry serve \
  -evidence-dir /var/lib/groupferry/evidence \
  -retention-max-age 168h \
  -segment-max-bytes 4194304 \
  -retention-sweep-interval 1h

# 调查一个数据报：保留态输出计划代/期望/送达/缺口/回执；
# 已清理输出 beyond-retention 与墓碑；从未记录输出 not-found
groupferry investigate -dir /var/lib/groupferry/evidence -datagram d-123 -json

# 手动执行保留清理（-now 便于确定性复现；-max-record-age 可按记录年龄兜底）
groupferry purge -dir /var/lib/groupferry/evidence \
  -max-age 168h -now 2026-12-02T00:00:00Z -json
```

库 API 速览：`monitor.NewArchive(dir, WithRetention(policy), WithClock(fn), WithSegmentMaxBytes(n))`；核心方法 `Record`（别名 `AppendConclusion`）、`Investigate`、`Lookup`、`InvestigateGeneration`、`LastConclusion`、`OpenInvestigation/CloseInvestigation`、`EndScope/CloseScope`、`Rotate`、`Purge`、`Recover/Recovery`、`Stats/Holds/Tombstones/Scopes/SegmentNames/Close`。同义词面包括 `Query/GetEvidence/ReadBack`、`Prune/Expire/DeleteExpired/GarbageCollect/Cleanup/ApplyRetention/Reap`、`MarkScopeEnded/FinishScope`、`Protect/Unprotect`、`Load`，以及状态常量 `StatusExpired/RetentionStatusKept/RetentionStatusExpired/RetentionStatusMissing`。

## 原生验证范围

测试覆盖控制帧往返与损坏拒绝、未知记录保真、重放窗、成员换代、精确到期、快照中断、v1 恢复、INCLUDE/EXCLUDE、查询合并与最后成员窗口、计划发布中断、部分复制、数据帧、代际对账、完整源特定流程以及真实回环 UDP 控制/数据入口。证据归档另覆盖：计划/回执/缺口连贯读回、结束范围清理后 `beyond-retention` 墓碑契约（绝不返回空干净报告）、调查持有阻塞与释放后清理、跨尺寸与显式轮换的 8 代不混代及代际钉读、垃圾后缀与撕裂尾帧的截断修复并保留最后完整结论、24  goroutine 并发记录、归档重开恢复，以及 Service 控制→计划→发送→归档→保留的端到端生命周期；回执日志覆盖坏行/截断行恢复和编号轮换。故障入口属于产品测试接口，不会在默认服务中自动启用。

## 运行限制

- 默认只绑定 `127.0.0.1`，接收端注册地址也必须是回环地址。
- 单控制帧最多 1 MiB、4096 条记录、每条 4096 个来源；单数据 payload 最多 60 KiB。
- 这是实验网络组件，不操作主机 IGMP/MLD，也不需要特权 socket。二进制报告模拟成员控制语义，实际业务结果由回环 UDP 接收矩阵验证。
- 服务进程负责定期调用查询时钟推进与状态保存；库层提供确定性手动推进，便于复现查询/报告/数据同刻交错。
