# OPC UA Session 连接泄漏修复方案 Spec

## 1. 问题背景

线上出现 OPC UA 会话数量持续增长，设备端与服务器端都可观察到大量 ESTABLISHED 连接，且连接不随业务空闲及时回落，最终影响系统稳定性。

本次文档目标：
- 先完成根因分析与方案设计。
- 不在本轮直接改代码。
- 形成可审阅、可落地、可验证的修复规范。

## 2. 现场证据（Phase 1）

证据来源：Bugs 目录 3 张现场图。

观测结论：
- 同一 IoTGateway 进程（PID 5339）持有大量到 OPC UA 端口 49320 的 TCP 连接。
- 连接状态以 ESTABLISHED 为主，不是短时 TIME_WAIT 抖动。
- 单进程对应大量 FD（fd=4xx~6xx），说明连接对象在进程生命周期内未被及时释放。

对应图片：
- [Bugs/微信图片_20260807162951_93_6.jpg](Bugs/微信图片_20260807162951_93_6.jpg)
- [Bugs/微信图片_20260807162952_94_6.jpg](Bugs/微信图片_20260807162952_94_6.jpg)
- [Bugs/微信图片_20260807163004_96_6.jpg](Bugs/微信图片_20260807163004_96_6.jpg)

## 3. 复现与触发链路（Phase 1）

### 3.1 触发条件

当网络不稳定、设备读失败或 RPC 写入触发短周期连接切换时，会频繁进入 Connect/Close 路径。

关键调度点：
- 轮询线程重连入口：[Plugins/Plugin/DeviceThread.cs](Plugins/Plugin/DeviceThread.cs#L177)
- 轮询线程 Connect 调用：[Plugins/Plugin/DeviceThread.cs](Plugins/Plugin/DeviceThread.cs#L179)
- 全变量异常后 Close+Dispose：[Plugins/Plugin/DeviceThread.cs](Plugins/Plugin/DeviceThread.cs#L165)
- RPC 写入路径的临时 Connect/Close：[Plugins/Plugin/DeviceThread.cs](Plugins/Plugin/DeviceThread.cs#L604) 与 [Plugins/Plugin/DeviceThread.cs](Plugins/Plugin/DeviceThread.cs#L639)

### 3.2 驱动层行为

DeviceUaClient 将 Disconnect 放在 Task.Run 中异步执行，调用方不等待关闭完成：
- Connect 中对旧客户端异步断开：[Plugins/Drivers/OPC.UaClient/DeviceUaClient.cs](Plugins/Drivers/OPC.UaClient/DeviceUaClient.cs#L71)
- Close 异步断开：[Plugins/Drivers/OPC.UaClient/DeviceUaClient.cs](Plugins/Drivers/OPC.UaClient/DeviceUaClient.cs#L126)
- Dispose 异步断开：[Plugins/Drivers/OPC.UaClient/DeviceUaClient.cs](Plugins/Drivers/OPC.UaClient/DeviceUaClient.cs#L144)

该行为会放大并发窗口，使“旧实例断开”和“新实例建连”更容易交错执行。

## 4. 根因定位（Phase 1 结论）

根因不在单一 Close 调用缺失，而在会话池引用计数与会话替换的竞态一致性。

### 4.1 关键代码证据

会话池替换逻辑：
- AddOrUpdate 替换 Session：[Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs](Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs#L193)
- 替换时将 RefCount 重置为 1：[Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs](Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs#L202)

会话释放逻辑：
- 释放入口：[Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs](Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs#L1503)
- 对池中条目直接 Decrement：[Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs](Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs#L1513)
- 归零时 TryRemove 条目：[Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs](Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs#L1527)

### 4.2 失效机制（核心）

当旧会话 S1 不健康，某实例创建新会话 S2 并替换池条目后：
1. 池条目被更新为 S2，RefCount 被重置为 1。
2. 旧实例随后执行 Disconnect，仍根据 key 对当前池条目做 Decrement。
3. 该 Decrement 作用到 S2 的计数，而不是旧实例实际持有的 S1 计数。
4. 计数归零后旧实例可将 S2 的池条目移除。
5. S2 从此脱离池管理；后续释放时找不到条目，导致 S2 无法通过池路径关闭。
6. 随着重连次数增加，脱管 Session 累积，形成大量 ESTABLISHED 连接。

简化示意图：

```mermaid
sequenceDiagram
    participant H1 as Helper-Old (S1)
    participant Pool as SessionPool[key]
    participant H2 as Helper-New (S2)

    H1->>Pool: key -> S1, ref=1
    H2->>Pool: Connect, S1 unhealthy
    H2->>Pool: AddOrUpdate => key -> S2, ref=1
    H1->>Pool: Disconnect => Decrement(ref)
    Pool-->>H1: ref=0, remove key
    Note over H2,Pool: S2 still alive but no pool entry
    H2->>Pool: later Disconnect, key not found
    Note over H2: S2 not closed via pool path (leak risk)
```

## 5. 模式对比（Phase 2）

对比仓库内相对稳定驱动：
- OPC DA 驱动 Close 为同步断开：[Plugins/Drivers/OPC.DaClient/DeviceDaClient.cs](Plugins/Drivers/OPC.DaClient/DeviceDaClient.cs#L82)

OPC UA 当前实现的差异：
- 引入了全局 Session 池与引用计数，复杂度显著提高。
- 同时在驱动层使用 fire-and-forget 异步断开，扩大竞态窗口。
- 释放逻辑未校验“我递减的是不是我持有的那个 Session 版本”。

结论：当前问题是“池一致性 + 异步释放时序”的组合缺陷。

## 6. 修复目标

- 保证任何 Session 在生命周期结束时一定被显式关闭或被可证明地移交管理。
- 保证引用计数只影响同一 Session 实例（或同一代 Session）。
- 保证高频重连下连接数可收敛，不随时间单调增长。

## 7. 候选方案

### 方案 A（推荐）：会话池按 Session 实例隔离计数（代际保护）

核心原则：
- 计数与 Session 实例绑定，不允许旧实例递减新实例计数。

设计要点：
- SessionRef 增加 Generation（或唯一 SessionId）。
- 每个 OpcUaClientHelper 在获取 Session 时记录本地 generation。
- ReleaseLocalSession 递减前必须同时校验：
  - key 存在；
  - entry.Session 与 m_session 引用相同；
  - generation 相同。
- 若不匹配：不操作池计数，直接关闭本地 m_session（防止孤儿）。
- AddOrUpdate 替换新 Session 时创建新 generation，不复用旧计数语义。

优点：
- 保留连接复用收益。
- 从机制上消除“旧实例误删新条目”。

风险：
- 需要较严谨的并发单元测试覆盖。

### 方案 B：移除全局池，改为每驱动实例独占 Session

核心原则：
- 简化模型，用确定性生命周期替代共享池。

优点：
- 实现简单，竞态面最小。

风险：
- 若存在“同 URI 多设备共享连接”的性能诉求，连接复用收益下降。

### 方案 C：仅保留现有池，改为同步关闭并串行化 Close

核心原则：
- 不改池结构，仅收缩并发窗口。

优点：
- 改动小。

风险：
- 不能根治计数错配问题，只能降低复现概率，不建议单独采用。

## 8. 推荐方案与实施边界

推荐：方案 A + C 的最小组合。

实施边界：
- 必改：会话池计数与 Session 实例绑定校验。
- 建议：DeviceUaClient 的 Disconnect 改为可等待的有界关闭（例如超时等待），避免无界 fire-and-forget。
- 不做：与本问题无关的重构与功能性优化。

## 9. 验证计划（验收标准）

### 9.1 功能与稳定性验收

1. 基线采样
- 执行 ss/lsof 统计当前 49320 连接数。

2. 压力触发
- 模拟网络闪断、设备重连、RPC 高频写入 10~30 分钟。

3. 收敛判断
- 连接数应在波动后回落并稳定，不应持续增长。
- StopThread/设备停用后，连接应在可接受时间窗口内显著回落。

4. 回归验证
- 常规读写、批量读取、订阅、重连能力保持可用。

### 9.2 建议观察指标

- 当前 key 的活动 Session 数。
- 每次 Connect/Disconnect 的 SessionId 与 generation。
- RefCount 变化轨迹（+1/-1）与触发线程。
- 关闭耗时与超时次数。

## 10. 回滚策略

若修复后出现异常：
- 仅回退 OPC UA 会话池相关改动（单独提交）。
- 保留诊断日志增强，便于二次定位。

## 11. 本次结论

- 问题已定位为并发竞态导致的 Session 池一致性缺陷。
- 在高频重连场景下会导致新 Session 脱管，进而产生连接泄漏。
- 进入编码前建议你先审阅并确认方案 A 的落地方向与验收口径。
