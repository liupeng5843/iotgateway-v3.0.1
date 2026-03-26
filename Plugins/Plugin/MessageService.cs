using IoTGateway.Model;
using Microsoft.Extensions.Logging;
using MQTTnet.Extensions.ManagedClient;
using PluginInterface.IoTSharp;
using PluginInterface;
using IoTGateway.DataAccess;
using MQTTnet.Client;
using MQTTnet.Formatter;
using MQTTnet;
using MQTTnet.Protocol;
using Plugin.PlatformHandler;
using Newtonsoft.Json;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.EntityFrameworkCore;

namespace Plugin
{
    public class MessageService
    {
        private readonly ILogger<MessageService> _logger;
        private IPlatformHandler _platformHandler;
        private SystemConfig _systemConfig;
        private ManagedMqttClientOptions _options;
        private IManagedMqttClient? Client { get; set; }

        public bool IsConnected => Client?.IsConnected ?? false;

        public event EventHandler<RpcRequest>? OnExcRpc;
        public event EventHandler<ISAttributeResponse>? OnReceiveAttributes;

        private readonly string _tbRpcTopic = "v1/gateway/rpc";

        // 使用线程安全的集合确保并发访问安全
        private readonly ConcurrentDictionary<string, List<PayLoad>> _lastTelemetrys = new();
        // 在类中新增一个字典，专门记录上次强制归档的时间
        private readonly ConcurrentDictionary<string, long> _lastEnforceTimes = new();

        /// <summary>
        /// 比较两个值是否相等，支持跨数值类型比较（如 int vs long, float vs double）。
        /// </summary>
        private static bool ValuesEqual(object? value1, object? value2)
        {
            if (value1 == null && value2 == null) return true;
            if (value1 == null || value2 == null) return false;
            
            // 如果类型相同，直接比较
            if (value1.GetType() == value2.GetType())
                return value1.Equals(value2);

            // 处理数值类型的跨类型比较
            if (IsNumericType(value1) && IsNumericType(value2))
            {
                try
                {
                    // 统一转换为 double 进行比较（处理 int/long/float/double/decimal 等）
                    double d1 = Convert.ToDouble(value1);
                    double d2 = Convert.ToDouble(value2);
                    
                    // 处理浮点精度问题
                    if (double.IsNaN(d1) && double.IsNaN(d2)) return true;
                    if (double.IsInfinity(d1) || double.IsInfinity(d2)) return d1.Equals(d2);
                    
                    // 对于浮点数，使用更宽松的容差（float 精度约 6-7 位有效数字）
                    // 使用绝对误差和相对误差结合的方式
                    const double absoluteEpsilon = 1e-6;  // 绝对误差
                    const double relativeEpsilon = 1e-5;  // 相对误差
                    
                    double diff = Math.Abs(d1 - d2);
                    
                    // 如果绝对差值很小，直接认为相等
                    if (diff < absoluteEpsilon) return true;
                    
                    // 否则使用相对误差
                    double maxAbs = Math.Max(Math.Abs(d1), Math.Abs(d2));
                    if (maxAbs > 0 && diff / maxAbs < relativeEpsilon) return true;
                    
                    return false;
                }
                catch
                {
                    return false;
                }
            }

            // 字符串比较
            if (value1 is string s1 && value2 is string s2)
                return s1.Equals(s2, StringComparison.Ordinal);

            // 其他类型使用默认 Equals
            return value1.Equals(value2);
        }

        /// <summary>
        /// 判断是否为数值类型
        /// </summary>
        private static bool IsNumericType(object value)
        {
            return value is sbyte or byte or short or ushort or int or uint 
                or long or ulong or float or double or decimal;
        }

        /// <summary>
        /// 深拷贝 PayLoad 列表，避免引用共享导致比较失效
        /// </summary>
        private static List<PayLoad> DeepCopyPayLoads(List<PayLoad> source)
        {
            if (source == null) return null;
            
            var copy = new List<PayLoad>(source.Count);
            foreach (var payload in source)
            {
                var newPayload = new PayLoad
                {
                    TS = payload.TS,
                    DeviceStatus = payload.DeviceStatus,
                    Values = payload.Values != null 
                        ? new Dictionary<string, object>(payload.Values) 
                        : null
                };
                copy.Add(newPayload);
            }
            return copy;
        }

        public MessageService(ILogger<MessageService> logger)
        {
            _logger = logger;
            // 异步启动客户端，避免构造函数阻塞
            _ = StartClientAsync();
        }

        public async Task StartClientAsync()
        {
            try
            {
                if (Client != null)
                {
                    await Client.StopAsync().ConfigureAwait(false);
                    Client.Dispose();
                }

                Client = new MqttFactory().CreateManagedMqttClient();

                // 使用 using 声明，确保资源及时释放
                await using var dc = new DataContext(IoTBackgroundService.connnectSetting, IoTBackgroundService.DbType);
                _systemConfig = await dc.Set<SystemConfig>().FirstOrDefaultAsync().ConfigureAwait(false)
                                ?? throw new Exception("系统配置未找到");

                #region ClientOptions
                _options = new ManagedMqttClientOptionsBuilder()
                    .WithAutoReconnectDelay(TimeSpan.FromSeconds(5))
                    .WithMaxPendingMessages(100000)
                    .WithClientOptions(new MqttClientOptionsBuilder()
                        .WithClientId(string.IsNullOrEmpty(_systemConfig.ClientId) ? Guid.NewGuid().ToString() : _systemConfig.ClientId)
                        .WithTcpServer(_systemConfig.MqttIp, _systemConfig.MqttPort)
                        .WithCredentials(_systemConfig.MqttUName, _systemConfig.MqttUPwd)
                        .WithTimeout(TimeSpan.FromSeconds(30))
                        .WithKeepAlivePeriod(TimeSpan.FromSeconds(60))
                        .WithProtocolVersion(MqttProtocolVersion.V311)
                        .WithCleanSession(true)
                        .Build())
                    .Build();
                #endregion

                Client.ConnectedAsync += Client_ConnectedAsync;
                Client.DisconnectedAsync += Client_DisconnectedAsync;
                Client.ApplicationMessageReceivedAsync += Client_ApplicationMessageReceivedAsync;

                await Client.StartAsync(_options).ConfigureAwait(false);

                // 使用工厂模式创建对应平台的处理器
                _platformHandler = PlatformHandlerFactory.CreateHandler(_systemConfig.IoTPlatformType, Client, _logger, OnExcRpc);
                _platformHandler.OnExcRpc += (sender, request) => OnExcRpc?.Invoke(sender, request);

                _logger.LogInformation("MQTT WAITING FOR APPLICATION MESSAGES");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "StartClientAsync FAILED");
            }
        }

        public async Task Client_ConnectedAsync(MqttClientConnectedEventArgs arg)
        {
            _logger.LogInformation("MQTT CONNECTED WITH SERVER");
            try
            {
                await _platformHandler.ClientConnected().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "MQTT Subscribe FAILED");
            }
        }

        public Task Client_DisconnectedAsync(MqttClientDisconnectedEventArgs arg)
        {
            _logger.LogError("MQTT DISCONNECTED WITH SERVER");
            return Task.CompletedTask;
        }

        public async Task Client_ApplicationMessageReceivedAsync(MqttApplicationMessageReceivedEventArgs e)
        {
            _logger.LogDebug($"ApplicationMessageReceived Topic: {e.ApplicationMessage.Topic}");
            try
            {
                _platformHandler.ReceiveRpc(e);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $"ClientId:{e.ClientId} Topic:{e.ApplicationMessage.Topic}");
            }
        }

        /// <summary>
        /// 判断是否需要发布遥测数据（仅在数据有更新或超过规定时间间隔时发布）。
        /// </summary>
        private bool CanPubTelemetry(string deviceName, Device device, Dictionary<string, List<PayLoad>> sendModel, out Dictionary<string, List<PayLoad>> changedVriablesSendModel)
        {
            // 1. 初始化输出字典（浅拷贝）
            changedVriablesSendModel = new Dictionary<string, List<PayLoad>>(sendModel);

            try
            {
                if (!sendModel.TryGetValue(deviceName, out var newTelemetry) || newTelemetry.Count == 0)
                {
                    return false;
                }

                // 获取上次的值快照（用于比对值变化）
                if (!_lastTelemetrys.TryGetValue(deviceName, out var lastTelemetry))
                {
                    _lastTelemetrys[deviceName] = DeepCopyPayLoads(newTelemetry);
                    long initTs = newTelemetry[0].TS;
                    if (initTs > 100000000000000L) initTs /= 10000;
                    _lastEnforceTimes[deviceName] = initTs; // 初始化时间(ms)
                    return true; // 第一次全量
                }

                // 获取上次强制归档时间（用于比对周期）
                if (!_lastEnforceTimes.TryGetValue(deviceName, out var lastEnforceTime))
                {
                    lastEnforceTime = 0;
                }

                var newPayload = newTelemetry[0];
                var lastPayload = lastTelemetry[0];

                if (device.CgUpload)
                {
                    // 修正逻辑 1：使用独立的时间变量 lastEnforceTime 计算周期
                    // 修正逻辑 2：统一转换为 ms 进行对比
                    // Current Unix MS ~ 1.7e12. Current Ticks ~ 6.3e17. Threshold 1e14.
                    long currentTsMs = newPayload.TS;
                    if (currentTsMs > 100000000000000L)
                    {
                        currentTsMs /= 10000; // Convert Ticks to ms
                    }

                    // lastEnforceTime 已经是 ms
                    long timeDiff = currentTsMs - lastEnforceTime;
                    long enforcePeriodVal = device.EnforcePeriod; // Configured in ms
                    
                    bool isEnforcePeriod = device.EnforcePeriod > 0 && timeDiff > enforcePeriodVal;

                    if (isEnforcePeriod)
                    {
                        // 强制归档：发送全量，无需逐项比较
                        _lastTelemetrys[deviceName] = DeepCopyPayLoads(newTelemetry);
                        _lastEnforceTimes[deviceName] = currentTsMs;
                        // changedVriablesSendModel 中已包含全量
                        return true;
                    }

                    // 非强制归档：一次遍历完成变化检测和增量包构建
                    var changedPayload = new PayLoad
                    {
                        TS = newPayload.TS,
                        DeviceStatus = newPayload.DeviceStatus,
                        Values = new Dictionary<string, object>()
                    };

                    // 检测新增或变化的值
                    foreach (var kvp in newPayload.Values)
                    {
                        if (!lastPayload.Values.TryGetValue(kvp.Key, out var oldValue) || !ValuesEqual(kvp.Value, oldValue))
                        {
                            changedPayload.Values[kvp.Key] = kvp.Value;
                        }
                    }

                    // 检测被删除的键（可选，根据业务需要）
                    // foreach (var key in lastPayload.Values.Keys)
                    // {
                    //     if (!newPayload.Values.ContainsKey(key))
                    //         changedPayload.Values[key] = null; // 标记为删除
                    // }

                    if (changedPayload.Values.Count > 0)
                    {
                        // 有变化才发送
                        _lastTelemetrys[deviceName] = DeepCopyPayLoads(newTelemetry);
                        changedVriablesSendModel[deviceName] = new List<PayLoad> { changedPayload };
                        return true;
                    }

                    // 无变化，不发送
                }
                else
                {
                    // 非 CgUpload 模式
                    _lastTelemetrys[deviceName] = DeepCopyPayLoads(newTelemetry);
                    long currentTs = newPayload.TS;
                    if (currentTs > 100000000000000L) currentTs /= 10000;
                    _lastEnforceTimes[deviceName] = currentTs;
                    return true;
                }
            }
            catch (Exception e)
            {
                _logger.LogError(e, "Error in CanPubTelemetry");
                changedVriablesSendModel = sendModel; // 出错时降级为发送原始数据
                return true;
            }

            return false;
        }

        public async Task PublishTelemetryAsync(string deviceName, Device device, Dictionary<string, List<PayLoad>> sendModel)
        {
            if (CanPubTelemetry(deviceName, device, sendModel, out var changedModel))
            {
                // 使用筛选后的 changedModel 发送
                await _platformHandler.PublishTelemetryAsync(deviceName, device, changedModel).ConfigureAwait(false);
            }
        }

        public async Task UploadAttributeAsync(string deviceName, object obj) =>
            await _platformHandler.UploadAttributeAsync(deviceName, obj).ConfigureAwait(false);

        public async Task DeviceConnected(string deviceName, Device device) =>
            await _platformHandler.DeviceConnected(deviceName, device).ConfigureAwait(false);

        public async Task DeviceDisconnected(string deviceName, Device device) =>
            await _platformHandler.DeviceDisconnected(deviceName, device).ConfigureAwait(false);

        public async Task ResponseRpcAsync(RpcResponse rpcResponse) =>
            await _platformHandler.ResponseRpcAsync(rpcResponse).ConfigureAwait(false);

        public async Task RequestAttributes(string deviceName, bool anySide, params string[] args) =>
            await _platformHandler.RequestAttributes(deviceName, anySide, args).ConfigureAwait(false);

        public async Task DeviceAdded(Device device) =>
            await _platformHandler.DeviceAdded(device).ConfigureAwait(false);

        public async Task DeviceDeleted(Device device) =>
            await _platformHandler.DeviceDeleted(device).ConfigureAwait(false);
    }
}
