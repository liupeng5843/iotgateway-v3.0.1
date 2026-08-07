# OPC UA 连接泄漏修复方案（最小侵入版）

## 1. 目标

在不改 DeviceThread 和 DeviceUaClient 行为的前提下，只修改会话池实现，根治“旧实例释放误伤新会话计数”导致的 Session 脱管与连接累积问题。

## 2. 适用范围

- 修改文件：Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs
- 不修改文件：
  - Plugins/Drivers/OPC.UaClient/DeviceUaClient.cs
  - Plugins/Plugin/DeviceThread.cs

## 3. 已确认根因

当前会话池按 endpoint key 管理 Session 与 RefCount，但释放路径只按 key 找当前池条目做 Decrement。

在并发重连时可能出现：
1. 新连接已把 key 指向新 Session。
2. 旧 helper 再执行释放。
3. 旧 helper 递减到的是“新 Session 所在条目”的计数。
4. 新条目被错误移除，导致新 Session 脱离池管理。
5. 之后关闭路径无法稳定命中新 Session，连接逐步累积。

## 3.1 为什么 endpoint 维度管理会放大孤儿连接风险

当前池模型是“一个 endpoint key 对应一个当前条目”。

这意味着：
1. 同一 endpoint 的会话代际（旧会话、新会话）不能同时被 key 直接索引。
2. 当新会话上位时，旧会话在 key 维度上会被覆盖，进入“非当前代”。
3. 旧会话后续能否被正确关闭，完全依赖旧 helper 手里的本地引用和释放时序。

如果释放逻辑仍然按 key 去找“当前条目”再做计数操作，就会出现语义错位：
- 旧 helper 要释放的是旧代，但 key 查到的是新代。
- 旧释放动作影响了新代计数，造成误删或脱管。

所以问题不在“endpoint 管理”本身，而在“endpoint 单槽 + 释放按当前 key 条目操作”这一组合。

## 3.2 孤儿连接是怎么产生的（分路径）

### 路径 A：代际覆盖 + 错减错删（主路径）

1. H1 持有旧会话 S1。
2. H2 在同一 endpoint 创建新会话 S2，并将池条目更新为 S2。
3. H1 再执行释放时，按 key 命中到 S2 条目并 Decrement。
4. S2 条目被误删或计数被破坏。
5. S2 仍可能存活，但已脱离池管理，后续无法通过池路径稳定回收。

该路径是“大量孤儿连接累积”的主因。

### 路径 B：旧会话关闭失败后的脱管

即使已尝试关闭旧会话（例如 AddOrUpdate 后 close oldSession），在网络异常下 close 可能超时或抛错。
若此时旧会话已不再是 key 当前代，且没有后续兜底关闭逻辑，就会成为孤儿连接，直到服务器超时回收。

### 路径 C：Release 错配时未主动关闭本地会话

当释放时 key 已缺失或已切换到别的条目，如果逻辑直接跳过而不处理 localSession，本地持有会话可能长期遗留。

## 3.3 这些孤儿连接是否都来自并发重连

不是全部都来自“多线程硬并发”，但高频重连叠加异步断开会显著放大概率。

可分为三类：
1. 必须有代际重叠才触发的
- 例如 S1 尚未完成释放时 S2 已上位。
- 这通常出现在并发重连、或异步断开导致的时序重叠。

2. 不需要严格并发也可能触发的
- 例如重连回调切换后旧会话关闭失败，后续无兜底回收。
- 即使单线程流程，只要经历“替换后关闭失败”，也可能留下孤儿。

3. 仅网络异常导致的短期孤儿
- 连接关闭报错或远端不可达时，旧会话在服务器侧暂存，最终靠 SessionTimeout 清理。
- 这类不是计数逻辑错误，但会放大观测到的连接峰值。

结论：
- “并发重连/时序重叠”是大量累积的主要放大器。
- 但孤儿连接并非只在并发场景才会产生。
- 因此修复必须同时覆盖：代际一致性、替换后旧会话回收、Release 错配兜底关闭。

## 4. 设计原则

1. 单文件改动，最小影响面。
2. 不引入全局锁。
3. 不改变对外 API。
4. 不改变 DeviceUaClient 的异步断开策略。
5. 把计数生命周期绑定到“SessionRef 对象实例”，而不是仅绑定 key。

## 5. 方案设计

## 5.1 关键思路

新增 helper 级私有字段，保存“当前 helper 绑定的 SessionRef 对象引用”。

释放时不再依据 key 的当前值直接递减，而是递减“我自己绑定的 SessionRef”。

只有当字典里当前 value 仍然是这个 SessionRef 时，才允许移除 key。

这样可保证：
- 旧 helper 只能影响旧 SessionRef 计数，不能误伤新 SessionRef。
- 新 helper 与新 SessionRef 的映射不会被旧释放逻辑删除。

## 5.2 结构改动

在 OpcUaClientHelper 中新增字段：
- private SessionRef _boundSessionRef;

说明：
- 该字段仅用于本 helper 实例的生命周期绑定，不暴露给外部。

## 5.3 Connect 路径改动

当前 AddOrUpdate 更新 old 对象并重置 old.RefCount 的做法，需要调整为“返回新的 SessionRef 对象”。

目标行为：
1. 复用路径：如果 key 对应条目可复用，Interlocked.Increment(entry.RefCount) 后，将 _boundSessionRef 指向 entry。
2. 新建路径：创建新 Session 后，通过 AddOrUpdate 返回一个新的 SessionRef 对象 instance（而不是原地改 old）。
3. helper 完成绑定时，_boundSessionRef = 该次绑定得到的 SessionRef。

注意：
- 旧 Session 关闭逻辑保持原意，但不能再依赖“复用 old 对象”的副作用。

## 5.4 ReleaseLocalSession 路径改动

释放顺序改为：
1. 本地保存 boundRef = _boundSessionRef、localSession = m_session、localKey = _endpointKey。
2. 先解绑本地字段：_boundSessionRef = null，m_session = null，_endpointKey = null。
3. 若 boundRef 为空：直接结束。
4. 对 boundRef.RefCount 做 Interlocked.Decrement。
5. 仅当 left <= 0 时进入关闭与移除流程：
   - 若 closeIfLast 为 true，优先关闭 localSession。
   - 只有在 s_sessionPool.TryGetValue(localKey, out current) 且 object.ReferenceEquals(current, boundRef) 时，才 TryRemove(localKey)。

这一步是根因修复核心：
- 即使 key 已经指向新条目，旧条目释放也不会删除新条目。

## 5.5 旧会话有界关闭（新增，必须）

为避免旧 Session 在替换后长期存活，增加三条关闭策略，均要求在无锁区执行，避免阻塞关键路径。

1. Connect 替换路径
- AddOrUpdate 前后捕获被替换的旧 Session（仅当 oldSession 与新 m_session 非同一引用）。
- 在字典更新完成后执行有界关闭尝试，例如 oldSession.Close(1000~3000)。
- 关闭异常吞掉但记录日志（key、old session hash、thread id）。

2. ReconnectComplete 切换路径
- 在 Server_ReconnectComplete 内先保存 oldSession，再切换 m_session。
- 切换完成后对 oldSession 做一次有界关闭（无锁执行）。
- 若 oldSession 与新 m_session 相同引用，则跳过关闭。

3. Release 错配兜底路径
- 当出现 key 缺失或 current != boundRef 的情况时，不允许改池计数。
- 若 localSession 明确不是池中当前活动会话，可执行一次有界关闭兜底，避免 helper 持有的旧会话长期遗留。

说明：
- 该机制目标是尽可能主动回收旧会话，降低孤儿连接长期存在概率。
- 在极端网络故障下，仍以服务器 DefaultSessionTimeout 作为最后兜底，不承诺 0 孤儿瞬时峰值。

## 6. 非目标

以下不在本方案内：
1. 调整 DeviceUaClient 的 Task.Run 断开策略。
2. 引入 pendingDisconnect 等冷却机制。
3. 调整 DeviceThread 的 Close + Dispose 调用习惯。
4. 引入 generation 字段或跨文件重构。
5. 通过新增后台守护线程做周期清理。

## 7. 风险评估

低风险点：
- 不涉及驱动接口变更。
- 不涉及线程模型重构。
- 仅改变池对象归属关系与删除条件。

主要关注点：
- 需要确认 AddOrUpdate 路径下旧 Session 关闭不会误关当前生效 Session。
- 需要确认 refcount 归零后旧 SessionRef 不再被引用，避免悬挂对象。
- 需要确认有界关闭参数不会在异常网络下放大线程池压力。

## 8. 验收标准

## 8.1 功能回归

1. OPC UA 读点、批量读、写 RPC 功能保持可用。
2. 断线后可重连。

## 8.2 泄漏收敛

在网络抖动和重连压力下：
1. ESTABLISHED 数量应在波动后回落。
2. 停止设备后连接数明显下降。
3. 不再出现“旧释放导致新条目消失”的行为轨迹。
4. 重连替换后旧 Session 不应长期停留在 ESTABLISHED（超出超时窗口后应被回收）。

## 8.3 并发一致性检查

至少验证以下场景：
1. A helper 持有旧会话，B helper 完成重连替换后，A 再释放。
2. 上述场景中，key 指向的新 SessionRef 必须保持存在。

## 9. 实施步骤

1. 修改 SessionRef 绑定字段与 Connect 绑定逻辑。
2. 修改 ReleaseLocalSession 的计数与移除判定。
3. 补充旧会话有界关闭逻辑（Connect 替换、ReconnectComplete、Release 错配兜底）。
4. 编译验证。
5. 做最小重连压测验证。

## 10. 回滚策略

若出现异常：
1. 仅回滚 OpcUaClientHelper.cs 本次提交。
2. 保留日志和复现步骤，继续做代际方案（更强一致性方案）评估。

## 11. 完成判定

满足以下条件才可判定完成：
1. 单文件改动已合入并通过编译。
2. 重连压测下连接数可收敛。
3. 未出现新功能回归。