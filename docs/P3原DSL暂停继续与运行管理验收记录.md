# P3 原 DSL 暂停、继续与运行管理验收记录

后续更新：P4 已在本阶段基础上交付事务快照与确认暂停后的跨进程恢复，见 [P4 验收记录](P4事务快照与跨进程恢复验收记录.md)。下文保留 P3 验收时点的实现、数字和边界，不将后续能力混入历史记录。

日期：2026-11-04。实现基线：`feature/structured-loop-engine` 的 `7a60df0`，实现前已 fetch，确认与远程一致，工作区干净。本阶段变更尚未提交或推送。

对应[原引擎最小改造实施计划](原引擎最小改造实施计划.md)的 P3。仅扩展 `core-workflow-java/` 及相关说明，Python 基线不修改。

## 1. 交付范围

在现有 `WorkflowGraphExecutor → NodeExecutionBridge → 原 NodeExecutor` 上增加进程内运行控制。保留原 WorkflowDSL、节点参数、输入引用、retryConfig、sourceHandle，以及 P2.1 的串行多成功／失败后继、实际到达合并和循环回边。

| 能力 | 本阶段行为 |
| --- | --- |
| 主动暂停 | RUNNING → PAUSING，停止新激活领取和派发；当前逻辑调用可按原重试规则完成，提交结果与全部已选择后继 |
| 暂停确认 | 推进步骤已退出、没有 RUNNING 激活、物理调用数为 0 时进入 PAUSED；READY 激活可以保留 |
| 排队调用 | 已提交工作池但尚未领取的 READY 调用撤回派发，不消耗尝试额度；原激活与固定输入保留；标准线程池中的撤回任务从队列移除 |
| 继续 | 仅从已确认 PAUSED 继续；使用原令牌或原 READY 激活，保留变量、模型历史、输入来源、重试记录和到达合并信息 |
| 节点前断点 | 可选 nodeId 集合，作用于每一次激活；首次停在 READY、尚无物理尝试；resume 放行本次激活，下一轮新激活重新触发 |
| 取消 | 运行进入 CANCELLED，失效 READY／RUNNING 激活并请求中断派发任务；非协作物理调用可迟到退出，其输出、历史和新事件不再提交 |
| 运行查询 | 返回脱离活动对象的运行、变量、执行与尝试、待执行令牌、当前保留令牌、到达来源、断点及物理调用数 |
| 事件查询 | 独立于 SSE，保存运行状态、激活、尝试及后继选择事件，使用递增 sequence 增量查询 |
| 连接断开 | 释放连接与消费者资源，运行继续；不会把 SSE 断开解释成 pause 或 cancel |

本阶段只交付**同一 Java 进程内暂停与继续**。没有数据库快照、跨进程恢复、未知结果接管、线程并行或旧入口默认切换。

## 2. 核心源码与协调方式

以下源码路径相对 `core-workflow-java/src/main/java/com/iflytek/astron/workflow/`：

| 文件 | 修改职责 |
| --- | --- |
| `engine/execution/WorkflowGraphRun.java` | 六种运行状态、暂停收敛、当前令牌保留、断点通过记录、派发句柄及查询快照 |
| `engine/execution/WorkflowGraphExecutor.java` | 保留 start／tick／execute 原调用形式，新增可选断点；暂停期间继续收敛；就绪激活继续时不重复计入预算 |
| `engine/execution/WorkflowRunContext.java` | 使用同一进程内状态锁协调控制、激活领取、变量提交与事件顺序；暂停只关闭新领取，取消或失败再关闭结果提交 |
| `engine/execution/NodeExecutionScope.java` | 记录尝试事件，将有效性检查与物理调用计数登记放在同一短临界区，继续复用原重试、回调和历史隔离 |
| `engine/execution/WorkflowRunEvent.java` | 不可变事件与身份关联；关键状态事件不依赖流式消息消费者 |
| `engine/execution/WorkflowRunSnapshot.java` | HTTP 查询 DTO，不暴露线程、Future、回调或运行对象图 |
| `engine/execution/WorkflowRunService.java` | 内存运行注册、异步推进、暂停后退出驱动、继续时唤醒、工作流回调及关闭时资源回收 |
| `controller/WorkflowRunController.java` | 原格式运行管理 HTTP 接口、事件游标校验、404／409／400 错误返回 |

运行状态与 `WorkflowRunContext` 使用同一个锁，避免“暂停已接受但工作线程又领取一个节点”的窗口。锁内不执行模型、插件、知识库请求、Future 等待或阻塞回调。暂停不会关闭当前激活的结果提交权限，取消与失败会关闭。

一次节点结果在桥接层提交，路由随后在 tick 中完成。PAUSING 必须等待整个推进步骤结束，不能因为节点已提交就提前确认 PAUSED。输出、路由和后继的数据库事务一致性仍属于 P4，当前进程内锁不能替代它。

已超时的旧调用仍计入物理调用数。即使原激活重试成功，只要旧调用没有退出，运行仍保持 PAUSING。不能把逻辑超时当作物理退出。

异步驱动在退出时重新检查运行状态，避免 resume 恰好发生在上一轮驱动退出期间而丢失唤醒。暂停不会发送旧工作流 flow_end 或调用 finished；终态只完成一次回调生命周期。

## 3. 运行管理接口

新增接口不影响原 `/api/workflow/chat`、原调试入口或历史 `/api/workflow/v2/runs`。

| 请求 | 结果 |
| --- | --- |
| `POST /api/workflow/runs` | 202，返回 `{"runId":"..."}` |
| `GET /api/workflow/runs/{runId}` | 200，运行与执行记录快照 |
| `POST /api/workflow/runs/{runId}/pause` | 202，表示请求已接受；需查询 PAUSED 确认 |
| `POST /api/workflow/runs/{runId}/resume` | 202；PAUSING 或终态返回 409 |
| `POST /api/workflow/runs/{runId}/cancel` | 202；重复取消保持原终态 |
| `GET /api/workflow/runs/{runId}/events?after=0&limit=100` | 200，返回 sequence 大于 after 的事件；limit 为 1～1000 |

创建请求选择 `definition` 或 `flowId` 其中之一。`definition` 就是原 WorkflowDSL 根对象；`flowId` 使用原 `WorkflowService.getWorkflowDSL`。额外参数与图定义分开：

```json
{
  "flowId": "184736",
  "chatId": "p3-review",
  "inputs": {"text": "seed"},
  "limits": {
    "maxNodeActivations": 100,
    "maxTotalActivations": 10000,
    "maxDurationMs": 300000
  },
  "breakpoints": ["spark-llm::generate"]
}
```

`flow_id` 是 `flowId` 的兼容别名。直接传原定义时使用 `{"definition": 原WorkflowDSL对象, "inputs": {...}, "breakpoints": [...]}`。不增加 dslVersion，不要求 LOOP／BACK／FORK／JOIN。

有效状态内重复 pause 为无操作；RUNNING 时重复 resume 为无操作，不能用 resume 越过 PAUSING。PAUSED 后再次到达新断点属于新的一次暂停。不存在的运行或 flowId 返回 404，输入或事件游标非法返回 400，驱动容量耗尽返回 503。

查询同时提供 `pending` 和 `currentToken`：断点或撤回派发可能已从就绪队列领取令牌，此时原令牌保留在 currentToken，并关联已有 READY 执行，不能只看 pending 判断运行位置。

事件包含 `sequence / timestamp / type / runId / executionId / activationId / nodeId / data`。运行级事件可以没有节点身份，节点、尝试和断点事件具有完整执行身份，尝试事件的 data 另含 attemptId／attemptNo。事件不包含 SSE 连接，当前不持久化完整流式片段。

内部 Java 调用可使用：

```java
WorkflowGraphRun run = graphExecutor.start(originalDsl, inputs, callback, limits,
        Set.of("spark-llm::generate"));
graphExecutor.runToCompletion(run);
run.resume();
graphExecutor.runToCompletion(run);
```

`runToCompletion` 在 PAUSED 或终态返回。start／tick 路径的父回调生命周期仍由调用方管理；使用 WorkflowRunService 时由服务发送一次工作流开始帧，并在终态发送结束帧与释放消费者。新 HTTP 事件接口为 JSON 轮询，不是新增 SSE 协议；旧 SSE 字段与展示格式继续保留。

## 4. 验收映射

测试位于 `core-workflow-java/src/test/java/com/iflytek/astron/workflow/engine/`。

| 计划要求 | 直接证据 |
| --- | --- |
| A09：调用中暂停、当前结果与后继只保留一次 | `WorkflowGraphControlTest.pauseCommitsTheCurrentOutcomeAndResumesEverySelectedSuccessorOnce`：成功、失败路由、自定义错误输出三组；`pausingAfterIfElseCommitKeepsAllTargetsOfTheChosenCase` |
| A10：每次激活断点，同次继续不重停 | `eachLoopActivationBreaksOnceAndResumePreservesInputsHistoryAndBudget`：真实原 LLM 的三轮模型替身，固定输入与历史保留，8 次激活；START／END 断点与汇聚断点另外验证 |
| 暂停期间原重试有效 | `pausingAnInvocationPreservesItsOriginalRetryAllowanceAndBackoff`：一个激活，两次尝试；继续不重置额度 |
| 不等待尚未派发的业务调用 | `aWorkerQueuedBeforePauseCannotClaimAndResumeUsesTheSameReadyExecution`：工作线程被其他任务占用，暂停撤回队列任务，无需释放那个线程即可 PAUSED，继续复用同 executionId |
| A11：物理收敛与迟到结果保护 | `pausingWaitsForTimedOutPhysicalCallsAndKeepsTheAcceptedRetry`、`cancelInvalidatesANonCooperativeInvocationWithoutWaitingForItsPhysicalExit`，及原 P1／P2 迟到回归 |
| END 与暂停收敛 | `pausingAfterEndCommitResumesToSuccessWithoutRepeatingEnd`：END 已提交、队列空时仍可暂停，继续后直接成功，不重跑 END |
| 不在回调期间锁住控制与查询 | `stateQueriesAndPauseDoNotBlockBehindTheTerminalCallback`：阻塞终态回调时，另一线程仍可 pause 和读取已提交结果 |
| 墙钟预算 | `pausedWallClockTimeCountsAndExpiredResumeDoesNotDispatch`、`pausingStillHonorsTheDeadlineWhileAnExternalCallIgnoresInterrupts` |
| A19：HTTP 与连接生命周期 | `WorkflowRunApiTest`：真实原 DSL、原执行器、异步服务和 MockMvc 管理接口；SSE completion 释放写入资源后运行成功；消费者异常仍可独立查询 |
| 旧流事件与终态生命周期 | `managedPauseDoesNotEndTheLegacyStreamAndTerminalLifecycleFinishesExactlyOnce`：三次暂停均不发送 flow_end、不 finished；最终只有一次 flow_start／flow_end／finished，事件名仍为 stream，业务结果完整保留 |
| 重复控制、唤醒与隔离 | 二十轮断点立即 resume；暂停一个运行不影响另一个运行；取消 READY 与运行中调用；终态查询与错误状态校验 |
| 事件关联与游标 | 顺序号连续、增量查询、事件不可修改、run／execution／activation／node／attempt 身份对应 |
| 旧能力兼容 | 原 P0～P2.1 以及原引擎、并行引擎、SSE 和历史 V2 回归全部保留 |

外部模型、插件、知识库客户端仍使用测试替身；业务执行器与本次调度链是真实源码。MockMvc 与模拟 SSE completion 验证的是进程内 HTTP 契约及资源生命周期，没有声称已完成真实网络、容器或外部服务验证。

## 5. 验证命令与结果

修改前已重新执行仓库完整脚本：293 项，失败、错误和跳过均为 0，打包成功，结束于 2026-11-04 10:39:43 +08:00。日志 `.local/p3-handoff-baseline-verify.log`。

新增测试命令：

```powershell
mvn -B -f core-workflow-java/pom.xml '-Dtest=WorkflowGraphControlTest,WorkflowRunApiTest' test
```

完整回归与打包按仓库脚本执行：

```powershell
$p3PreviousMavenArgs = $env:MAVEN_ARGS
try {
    $env:MAVEN_ARGS = '-o -s C:/Users/Administrator/.m2/settings.xml -Dmaven.repo.local=C:/Users/Administrator/.m2/repository -DargLine=-Djava.io.tmpdir=E:/Sheepxj/Code/PaiFlow-main/.local/p0-temp'
    & 'C:/Program Files/Git/bin/bash.exe' ./scripts/restart-java-workflow.sh --verify-only
} finally {
    $env:MAVEN_ARGS = $p3PreviousMavenArgs
}
```

使用 Java 21.0.10、Maven 3.9.10、本机已有离线缓存和工作区临时目录。重新编译时沙箱无法读取部分依赖 JAR，按既有阅读指引使用获授权的本机环境运行，不修改 POM 或跳过任何测试。初次新增 API 测试发现 Spring 测试注册调用签名错误，修正测试装配后继续验证。

最终完整脚本通过：**325 项，失败 0、错误 0、跳过 0**，Maven verify、JAR 及 Spring Boot repackage 成功，耗时 1 分 36 秒，结束于 **2026-11-04 11:25:59 +08:00**。原 293 项全部保留，P3 新增 32 项：WorkflowGraphControlTest 20 项，WorkflowRunApiTest 12 项。

最终日志 `.local/p3-final-verify.log`，结构化报告 `core-workflow-java/target/surefire-reports/`，产物 `core-workflow-java/target/workflow-java.jar`，均为本地生成物。当前通过的是本阶段代码修改后的完整验证，不使用交接时的历史测试数字替代。

## 6. 限制与 P4 进入条件

- 运行、执行、断点与事件保存在进程内，终态记录保留到服务关闭。服务退出后不能恢复；关闭服务会取消尚未结束的内存运行并释放回调资源。
- 当前预算继续从 start 开始按墙钟计算，暂停时间计入。已暂停运行到期后，在 resume 时失败，不延长原 deadline；PAUSING 中到期仍失败。
- 取消不保证外部副作用停止或撤销，不承诺跨进程幂等、所有权或未知结果处理。
- 没有新增运行变量编辑、任意代码行挂起、外部事件总线或线程并行。
- 未执行 Docker 部署、真实模型／工具／知识库调用、数据库快照或新 Java 进程恢复验证。P4／P5 的真实数据库与新进程验证不能用本阶段单元测试替代。
- 原 HTTP chat 与调试入口继续使用原引擎。新增管理接口显式使用原 DSL 增强路径；入口整合与默认路径切换留给 P7。

P4 必须保存原定义及版本／哈希、变量、模型历史、预算、执行与尝试、待执行及当前保留令牌、已消费标识、断点通过标记，并额外保存 WorkflowTokenScheduler 的遍历路径、反馈标记与合并到达。不能仅保存 nodeId 或 pending 列表。输出、执行状态、路由及后继生成仍须在数据库事务中一致提交；不能序列化当前内存对象中的 Future、线程或回调。
