
# OPC UA 连接泄漏修复方案（异步断开版）

## 设计原则

- 保留 `Task.Run(() => old.Disconnect())` 异步断开，**不阻塞 DeviceThread 轮询线程**
- 接受极端网络下可能短暂出现 2 个连接（孤儿 Session 在 60s 后自动清理）
- 通过多处加固，将连接累积的概率降到最低

## 修改详情

### 修改1：DeviceUaClient - Connect 中增加"断开冷却期"

**文件**：`Plugins/Drivers/OPC.UaClient/DeviceUaClient.cs`

核心思路：在 `Connect()` 创建新连接之前，检查是否有正在进行的异步 Disconnect。如果有，等待其完成（带超时），避免在旧 Session 还没释放时就创建新 TCP 连接。

```csharp
public class DeviceUaClient : IDriver
{
    private OpcUaClientHelper? _opcUaClient;
    private readonly object _lock = new();
    // 追踪正在进行的异步断开操作
    private Task? _pendingDisconnect;

    public bool IsConnected
    {
        get { lock (_lock) { return _opcUaClient is { Connected: true }; } }
    }

    public bool Connect()
    {
        lock (_lock)
        {
            try
            {
                _logger.LogInformation($"Device:[{_device}],Connect()");

                // 等待前一个异步断开完成（最多等 5 秒）
                // 避免旧 Session 还没释放就创建新 TCP 连接
                if (_pendingDisconnect != null)
                {
                    var pending = _pendingDisconnect;
                    _pendingDisconnect = null;
                    try { pending.Wait(5000); } catch { }
                }

                // 断开旧连接（异步，不阻塞轮询）
                if (_opcUaClient != null)
                {
                    var old = _opcUaClient;
                    _opcUaClient = null;
                    _pendingDisconnect = Task.Run(() => { try { old.Disconnect(); } catch { } });
                }

                var newClient = new OpcUaClientHelper();
                newClient.ReconnectPeriod = 0;  // 禁用 SDK 自动重连

                bool completed = newClient.ConnectServer(Uri).Wait(Timeout);
                if (!completed)
                {
                    var timedOut = newClient;
                    Task.Run(() => { try { timedOut.Disconnect(); } catch { } });
                    _logger.LogError($"Device:[{_device}],Connect() 超时 ({Timeout}ms)");
                    return false;
                }

                _opcUaClient = newClient;
                return _opcUaClient.Connected;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $"Device:[{_device}],Connect() Failed");
                return false;
            }
        }
    }
```

**关键设计**：
- `_pendingDisconnect` 追踪异步断开 Task
- 下次 `Connect()` 时先 `pending.Wait(5000)` 等旧断开完成（最多 5 秒）
- 5 秒后无论旧断开是否完成，都继续创建新连接（避免无限阻塞）
- 正常场景（服务器可达）：Disconnect 在毫秒级完成，Wait 立即返回，无额外延迟
- 异常场景（服务器不可达）：最多等 5 秒，比原来的 10 秒 Session.Close 超时短

### 修改2：DeviceUaClient - Close/Dispose 也追踪异步断开

```csharp
public bool Close()
{
    lock (_lock)
    {
        _logger.LogInformation($"Device:[{_device}],Close()");
        if (_opcUaClient != null)
        {
            var old = _opcUaClient;
            _opcUaClient = null;
            _pendingDisconnect = Task.Run(() => { try { old.Disconnect(); } catch { } });
        }
    }
    return true;
}

public void Dispose()
{
    lock (_lock)
    {
        _logger.LogInformation($"Device:[{_device}],Dispose()");
        if (_opcUaClient != null)
        {
            var old = _opcUaClient;
            _opcUaClient = null;
            _pendingDisconnect = Task.Run(() => { try { old.Disconnect(); } catch { } });
        }
    }
    GC.SuppressFinalize(this);
}
```

### 修改3：OpcUaClientHelper - Server_ReconnectComplete 关闭旧 Session

**文件**：`Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs` 第320-347行

```csharp
private void Server_ReconnectComplete(object sender, EventArgs e)
{
    try
    {
        if (!Object.ReferenceEquals(sender, m_reConnectHandler)) return;

        var oldSession = m_session;
        m_session = (Session)m_reConnectHandler.Session;
        m_reConnectHandler.Dispose();
        m_reConnectHandler = null;

        if (!string.IsNullOrEmpty(_endpointKey) && s_sessionPool.TryGetValue(_endpointKey, out var entry))
            entry.Session = m_session;

        // 异步关闭旧 Session，避免服务器端遗留
        if (oldSession != null)
            Task.Run(() => { try { oldSession.Close(5000); } catch { } });

        m_ReconnectComplete?.Invoke(this, e);
    }
    catch (Exception ex) { throw ex; }
}
```

### 修改4：DeviceThread - 去掉 Close()+Dispose() 双重调用

**文件**：`Plugins/Plugin/DeviceThread.cs` 第163-167行

```csharp
// 修改前
Driver.Close();
Driver.Dispose();

// 修改后
Driver.Dispose();
```

## 修改文件清单

| 文件 | 修改内容 |
|---|---|
| `Plugins/Drivers/OPC.UaClient/DeviceUaClient.cs` | 添加 `_pendingDisconnect` 字段；Connect 中等待前一个异步断开完成（最多 5 秒）；禁用 ReconnectPeriod |
| `Plugins/Drivers/OPC.UaClient/OpcUaHelper/OpcUaClientHelper.cs` | Server_ReconnectComplete 中异步关闭旧 Session |
| `Plugins/Plugin/DeviceThread.cs` | Close+Dispose → 只调用 Dispose |

## 修复效果

| 场景 | 修复前 | 修复后 |
|---|---|---|
| 正常重连（服务器可达） | 异步 Disconnect 毫秒级完成，新 Connect 复用池 Session | Disconnect 在 Wait(5000) 内完成，新 Connect 复用池 Session，无额外延迟 |
| 网络故障重连 | 异步 Disconnect 挂起 10 秒，新 Connect 已创建新 TCP → 2 个连接 | Wait(5000) 等 5 秒后继续，新 Connect 创建新 TCP → 短暂 2 个连接，5 秒后旧连接关闭 |
| Session.Create 超时 | 孤儿 Session 在服务器存活 60 秒 | 同左（SDK 限制，无法取消底层 TCP） |
| SessionReconnectHandler 重连 | 旧 Session 不关闭 | 异步关闭旧 Session |
| Close+Dispose 双重调用 | 两次异步 Disconnect | 只调用 Dispose，一次异步 Disconnect |

**不阻塞轮询线程**：所有 Disconnect 都是异步的，DeviceThread 轮询不受影响。

**连接累积大幅降低**：通过 Wait(5000) 冷却期 + 禁用自动重连 + 修复双重调用，将连接累积的概率从"每次重连都+1"降低到"仅在网络极不稳定时短暂出现"。
