# P6 原 DSL 并行批次与汇聚恢复验收记录

2026-11-23，分支 `feature/structured-loop-engine`。基于 `7a60df0` 及工作区中已验收的 P3～P5 改动。开始前 fetch 后与远程差异为 `0 0`。

## 使用方法

向既有 `POST /api/workflow/runs` 提交原 `definition` 或 `flowId`，在运行请求顶层设置 `"parallel": true`。省略该字段时使用 P2.1 的串行多后继调度。Java 调用方可使用 `WorkflowGraphExecutor.start` 的并行参数。该选择随运行保存，恢复时沿用原选择。原 `/api/workflow/chat`、Python 基线和历史 V2 保持原入口与行为。

## 对照样例及支持范围

对照使用 [parallel-fork.json](../core-workflow-java/src/test/resources/workflows/legacy/parallel-fork.json)。原 `ParallelWorkflowEngine` 等待静态前驱进入终态，正常与错误路由分别触发其后继，节点对象限制单次激活。原样例的两条路径各执行一次，汇聚执行一次，最终输出 `Result: seed`。测试还用同一份原格式图为左分支加入确定失败、一次重试及失败出口处理节点，对比两条入口的输出、每节点激活数和调用尝试数。错误出口与重试仍由原节点执行器决定。

并行模式按一次实际选中的出边组识别 fork 和 join。普通节点分别按成功边组和失败边组判断，IF_ELSE 按所选 `sourceHandle` 判断。支持组内各目标可经互不重叠的有向无环区域到达同一汇聚节点。分支内部可有互斥成功、失败或条件路径，每次只进入选中路径。汇聚可接收一条来自 fork 的直接边。并行区域可以串接，原 IF_ELSE 可以在整批汇聚后回到 fork。

交叉边、分支内部回跳、从区域外进入分支内部、嵌套或重叠的并行区域，以及汇聚前引用兄弟分支输出，均在创建运行前返回 1102。已经交付的串行语义仍可通过默认运行模式使用。P6 的并行支持范围是可识别的无重叠区域。

## 调度、变量和恢复

- 同一个 `WorkflowGraphRun` 使用原工作线程池执行兄弟分支，复用原 `NodeExecutionBridge` 和业务执行器。每一批的 ID 为触发 fork 的激活 ID。分支 ID 为该批的 fork 边索引；每条分支最多有一个保留执行。调度以有限批量向工作线程池投递，按调用完成顺序提交，每批投递收敛后领取下一层。调用和结果等待都在运行状态锁外。
- fork 冻结事务提交之后的变量和生产者 ID，剔除该区域之前轮次的值。每条分支读取这份基线和自己的已提交输出。引用的 executionId 从该分支视图取得。重试使用同一次激活的固定输入和视图。模型历史按独占的节点 ID 提交，继续保留跨轮会话上下文。
- 单条分支到达汇聚时保存真实到达令牌和局部输出，其他分支可继续推进。全部实际派发的分支到达后，按原边顺序合并各自的节点输出与生产者 ID，整块替换旧值。互斥出口依然只合并实际到达。JOIN 激活沿用原调度器的多到达记录，每批只运行一次。下一轮使用新的批次及到达 ID。
- 暂停请求关闭后续领取，等待已派发的逻辑与物理调用收敛。正常结果、错误出口决定、到达和新令牌仍可提交，下一分支节点或汇聚按暂停位置保留。断点和墙钟预算沿用 P3/P4 的规则。
- P5 所有权、版本和尝试检查在并行路径继续生效。接管时保留已提交分支，可继续处理 READY 和明确安全且有额度的重试。多个未知分支各有 incident，存在未解决 incident 时禁止 resume。人工处理后显式 resume。未处理的业务失败会保留已经派发的兄弟调用结果，之后结束运行并保留已提交的分支诊断。原错误出口正常参与汇聚。
- 快照版本 3 保存并行模式、当前批、fork 执行、分支令牌、保留激活、到达标志、失败及局部变量和生产者。事务仍通过原快照和租约表提交，数据库结构沿用 P5。版本 1 和 2 继续按原串行模式恢复。校验按令牌及执行链回溯到本批 fork，确认分支写入和到达来自同一批。

## 工作内容核对

| 计划项 | 可核查证据 |
| --- | --- |
| 原 DAG 对照 | `WorkflowParallelGraphTest.originalDagEnginesAgreeOnJoinAndSelectedFailureHandler` 对比正常及失败路由 |
| 实际并发和独立批次 | 线程锁闩观察两个物理调用重叠，原 IF_ELSE 回跳三轮，各轮批次与生产者 ID 独立 |
| 互斥及 AND 汇聚 | 互斥合并无需等待未选边，失败策略切换后汇聚只接收实际到达，每批一次 |
| 持久化部分到达 | H2 快照校验和 MySQL 三 JVM 探针，检查已到达、分支视图、剩余令牌、固定输入和执行 ID |
| 变量隔离与写入规则 | 兄弟分支看不到未合并的写入，汇聚从本轮生产者读取，失败轮不继承旧输出 |
| 暂停和故障恢复 | 并发 drain、暂停后继续、多未知分支独立 COMPLETE/RETRY、安全重试混合、旧所有者迟到隔离 |
| 结构限制 | Java 和 HTTP 启动前拒绝交叉，另覆盖分支回边，原串行入口仍执行同一交叉图 |

## 实际验证

新增 13 项测试。使用 Java 21 执行 `scripts/restart-java-workflow.sh --verify-only`，于 **2026-11-23 16:44:53 +08:00** 完成。391 项全部通过，失败、错误、跳过均为 0，生成 `core-workflow-java/target/workflow-java.jar`。日志保存在 `.local/p6-full-verify.log`。

真实 MySQL 8.0.42 与三个独立 Java 21 JVM 的部分汇聚恢复验证于 **2026-11-23 16:42:39 +08:00** 完成。运行 ID 为 `f4ecfb48-1a72-4341-b4e9-50ef29d81691`，批次 ID 为 `363002b0-8443-4d31-b324-80fccde815de`。

| JVM | 状态 | 已核实的行为 |
| --- | --- | --- |
| 114428 | PAUSED | 4 个执行，3 个已完成。左分支已到达，右分支的下一节点 READY，汇聚未启动 |
| 106052 | SUCCEEDED | 原批次和原 4 个执行 ID 保持。只调用 `mock::tail` 与 `mock::merge`，汇聚尝试一次，6 个执行，输出 `Result: seed` |
| 114352 | SUCCEEDED | 读取同一终态，没有调用任何节点 |

证据在 `.local/p6-real-restart/`，包含各进程的运行记录、数据库状态、快照、调用列表和清理结果。复现命令如下，JDBC 参数使用独立 Java 测试库。

```powershell
./core-workflow-java/scripts/verify-checkpoint-restart.ps1 -Parallel -Cleanup `
  -JdbcUrl $env:P6_JDBC_URL -JdbcUsername $env:P6_JDBC_USERNAME `
  -JdbcPassword $env:P6_JDBC_PASSWORD
```

同版代码复跑了 P4 原串行暂停重启和 P5 工具生效后 Java 强杀接管。P4 保留原执行 ID 和模型历史，重启后只调用一次模型。P5 人工确认仍为 1 次请求和 1 次效果，安全重试加循环仍为 3 次请求和 2 次效果。证据分别在 `.local/p6-p4-process-regression/summary.json` 和 `.local/p6-p5-process-regression/summary.json`。

脚本按 runId 清除了运行快照和关联租约。核查隔离库仅有工作流快照和租约两张空表后删除该库，并确认实例中已无此 schema。记录在 `.local/p6-database-cleanup.json`。工作区改动未提交、未推送。

本阶段验收使用独立的本地 MySQL 测试库和原 Mock 执行器。容器部署、MySQL 服务自身重启和真实外部供应商调用未纳入本次验证。P7 的原入口整合与历史 V2 收敛另行实施。
