# 修复 Preempt-Escrow 的多轮迁移调度

请在当前 checkout 中直接定位问题、修改 Go 源码并运行小规模验证。仓库是 [Carudy/block-pmt-new](https://github.com/Carudy/block-pmt-new)，前期核查的版本是 `32110ae1dd596fb6ad1bbc8bfb090d32b7b85acb`。先记录当前分支和 commit。若与参考版本不同，请按函数名核对当前实现，保留已有改动。

**目标是让 `preempt_escrow` 在持续注入交易时，第一轮账户迁移完成后能够重新开始计块，并通过正常的客户端调度入口发起下一轮。FTL 和 Caravan 的配置、计块方式、迁移流程和停机行为应保持原样。** 保留现有 Credit/Flow、nonce、结算和交易执行语义。若发现必须改变协议语义，请先说明原因，交由我决定。

## 已核实的现象

两次运行均为 2 分片、500 TX/s、`nn=16`、最大块容量 2,000、CLPA、`OnlyOnce=100`、`MigrateBeforeInject=false`。两份归档的 `params/config.go` 仅 `Max_Commit_Block` 不同。

| 设置 | 两片首次出现 `mig1` | 本轮迁移账户数 | 目的分片全部完成 `debit, Settled` | 两片最终高度 |
|---|---:|---:|---:|---:|
| `mcb=25` | 27 | 1,009 | 34–35 | 76 |
| `mcb=50` | 52 | 987 | 59–60 | 78 |

两组均只有一轮非空迁移。`mcb=25` 在首轮最后一次 Debit 后仍出了 41 个块，第 50 块还有正常交易。可用这组验证下一轮能否调度。`mcb=50` 在首轮最后一次 Debit 后只剩 18 个块，这一组无需强求第二轮。原始结果目录为 `实验/链上测试/重跑preempt/res_all_202610231546(1)/`，两次运行分别以 `202610231444`、`202610231428` 结尾。保留原始目录，测试另存。

## 从这几处核查并修复

1. **先看客户端怎样放行下一轮。** `pbft/client.go` 的 `RunClient` 和 `cReply` 分支以 `Max_Commit_Block × Shard_num` 初始化倒计数，每份分片区块回报扣一次。现有触发条件还要求有已提交交易、轮次预算可用、两项未完成计数均为零。CLPA 生成计划后，客户端把 `num_of_unfinished_migration` 和 `num_of_unfinished_migrated_TXs` 都设为计划账户数。注意现有语义是上一轮完成后才重新计块，并不要求在单片高度 25、50 的整数倍发起迁移。[计数复位](https://github.com/Carudy/block-pmt-new/blob/32110ae1dd596fb6ad1bbc8bfb090d32b7b85acb/pbft/client.go#L409-L425) · [触发条件](https://github.com/Carudy/block-pmt-new/blob/32110ae1dd596fb6ad1bbc8bfb090d32b7b85acb/pbft/client.go#L457-L495) · [计划生成](https://github.com/Carudy/block-pmt-new/blob/32110ae1dd596fb6ad1bbc8bfb090d32b7b85acb/pbft/client.go#L622-L639)
2. **为 escrow 接通真实的轮次完成信号。** 旧计数由 NS、余额未变通知、待迁交易移交回执扣减。`preempt_escrow` 跳过旧 ANN 流程。客户端处理 `cEscrowTerm` 时更新分片终态并检查停机，没有据此重新开放调度。请把新逻辑限定在 `IsPreemptEscrow()` 路径。优先复用当前实现能核验的计划、迁移实例及终态，只在缺少必要信息时增加最小的 escrow 专用回报。不要通过恢复旧 ANN/NS、按时间清零，或绕开上一轮完成检查来触发第二轮。[旧回执与 escrow 回执](https://github.com/Carudy/block-pmt-new/blob/32110ae1dd596fb6ad1bbc8bfb090d32b7b85acb/pbft/client.go#L649-L720)
3. **分清“本轮已完成”和“整个实验可停机”。** `SendMigrateWanted` 会先广播 `EscrowStart`，此时 CLPA 的计划尚未确定。空闲分片可能先报 terminal；同时，分片现有的 busy 判定还包含普通交易队列。请以**本轮计划已确定、该计划的迁移实例已完成必要交接**为放行依据。成功路径至少核对到目的片应用 Debit 及本轮需要的后续交接；超时路径按现有恢复终态处理，单列 `Expired`。按轮次和实例去重，允许迟到或重复回报，每轮只重新装载一次倒计数。验证普通队列非空时也能推进下一轮，注入结束且系统排空时仍能正常退出。`OnlyOnce` 是预算上限；空初始映射或 CLPA 空计划不能算作一次实际迁移。[轮次启动顺序](https://github.com/Carudy/block-pmt-new/blob/32110ae1dd596fb6ad1bbc8bfb090d32b7b85acb/pbft/client.go#L823-L860) · [分片 busy/terminal](https://github.com/Carudy/block-pmt-new/blob/32110ae1dd596fb6ad1bbc8bfb090d32b7b85acb/pbft/escrow.go#L589-L607) · [客户端停机检查](https://github.com/Carudy/block-pmt-new/blob/32110ae1dd596fb6ad1bbc8bfb090d32b7b85acb/pbft/client.go#L864-L895)

## 如何验收

| 检查 | 请提供的证据 |
|---|---|
| **Preempt-Escrow 正常入口** | 用两分片、持续注入的可重复小工作负载，让 CLPA 在两个时点都有可迁账户。通过正常入口观察至少两轮非空计划，首轮完成后按原块回报口径走完间隔，第二轮出现新的 `lock` 并完成 `debit`。记录每轮计划账户数、源片 `lock` 数、目的片 `Settled/Expired` 数和对应块高。用计划和 `mig_id` 核对；同一轮分批入块、启动空映射、`migration.csv` 的行数都不足以证明发生了两轮。 |
| **轮次边界** | 用小测试覆盖计划发出前的空闲报告、仅部分实例完成、迟到或重复的旧轮回报、空计划，以及预算耗尽后的正常退出。验证不会提前开下一轮、重复计轮或因等待空计划而挂起。 |
| **FTL / Caravan 回归** | 两个 schema 各用同一份固定小输入及各自原有参数，比较改动前后是否沿旧路径触发、处理 ANN/NS 与待迁交易、遵守原有预算并正常结束。给出实际运行结果。按行为比较即可，墙钟时间和具体分区账户数允许自然波动。 |

请交付源码补丁、改动文件、实际执行的命令和简短结果表，并给出我在原环境复跑 `mcb=25/50` 的具体步骤。正式多轮性能实验由我手动运行，你只需完成最小正确性验证和两项基线回归。测试在隔离的工作目录运行，保留原有默认配置和历史日志。若环境或数据不足，明确列出已验证项、未验证项及复现命令，分别标明原始归档结果与修复后的新结果。
