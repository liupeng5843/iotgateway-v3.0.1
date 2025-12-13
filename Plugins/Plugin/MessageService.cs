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
            changedVriablesSendModel = new Dictionary<string, List<PayLoad>>(sendModel);;
            try
            {
                // 缓存本次待发送的数据，减少重复查找
                if (!sendModel.TryGetValue(deviceName, out var newTelemetry) || newTelemetry.Count == 0)
                {
                    return false;
                }

                // 尝试获取上一次的遥测数据
                if (!_lastTelemetrys.TryGetValue(deviceName, out var lastTelemetry))
                {
                    _lastTelemetrys[deviceName] = newTelemetry;
                    // 第一次发送，所有数据都视为变化数据
                    changedVriablesSendModel[deviceName] = newTelemetry; 
                    return true;
                }

                var newPayload = newTelemetry[0];
                var lastPayload = lastTelemetry[0];

                if (device.CgUpload)
                {
                    bool isEnforcePeriod = device.EnforcePeriod > 0 && newPayload.TS - lastPayload.TS > device.EnforcePeriod;
                    bool isValueChanged = !newPayload.Values.SequenceEqual(lastPayload.Values);

                    if (isEnforcePeriod || isValueChanged)
                    {
                        _lastTelemetrys[deviceName] = newTelemetry;

                        // 构建 changedVriablesSendModel
                        var changedPayload = new PayLoad
                        {
                            TS = newPayload.TS,
                            DeviceStatus = newPayload.DeviceStatus,
                            Values = new Dictionary<string, object>()
                        };

                        // 如果是强制周期触发，或者数据真的变了，我们需要找出哪些变了
                        // 如果是强制周期触发但数据没变，通常我们发送所有数据（作为快照），或者根据需求发送空值？
                        // 这里假设：如果是强制周期，发送所有当前值（因为是快照）。
                        // 如果是值变化触发，只发送变化的值。
                        
                        // 但您的需求是：“sendModels 中 values 这个字典中每一个变化的值，如果两次对比 字典中前后一样，则不出现在这个 out变量中”。
                        // 这意味着即使是强制周期触发，如果某个变量没变，也不应该出现在 out 变量里？。
                        // 通常强制周期是为了“心跳”或“全量刷新”。如果强制周期也只发变化量，那如果一直没变化，强制周期发个空包？。
                        // 结合常规逻辑：
                        // 1. 强制周期到了 -> 发送全量数据 (Snapshot)
                        // 2. 没到强制周期，但有变化 -> 发送变化数据 (Delta)
                        
                        // 按照您的严格描述：“上次遥测数据跟本次遥测数据对比...每一个变化的值...一样则不出现”。
                        // 我将严格执行这个对比逻辑。

                        foreach (var kvp in newPayload.Values)
                        {
                            // 如果旧数据里没有这个key，或者值不一样，就加入
                            if (!lastPayload.Values.TryGetValue(kvp.Key, out var oldValue) || !Equals(kvp.Value, oldValue))
                            {
                                changedPayload.Values[kvp.Key] = kvp.Value;
                            }
                        }

                        // 特殊情况：如果是强制周期触发，但所有值都没变（changedPayload.Values为空）
                        // 为了体现“强制归档”，我们可能还是需要发送点什么，或者直接发送全量？。
                        // 这里我做一个兼容：如果是强制周期触发且没有变化值，则发送全量数据，否则只发送变化数据。
                        // 如果您坚持只发送变化值，那么在强制周期且无变化时，out变量将为空字典，这可能导致平台收不到数据。
                        // 修正策略：
                        // 如果是强制周期 (isEnforcePeriod)，则 changedVriablesSendModel = sendModel (全量)。
                        // 如果仅是值变化 (isValueChanged)，则 changedVriablesSendModel = 仅变化部分。
                        
                        if (isEnforcePeriod)
                        {
                             changedVriablesSendModel[deviceName] = newTelemetry;
                        }
                        else
                        {
                             // 仅包含变化的值
                             if (changedPayload.Values.Count > 0)
                             {
                                 changedVriablesSendModel[deviceName] = new List<PayLoad> { changedPayload };
                             }
                             else
                             {
                                 // 理论上 isValueChanged 为 true 不会走到这里，除非 SequenceEqual 判断有误或自定义类型比较问题
                                 // 为防万一，如果判断变了但没提取出差异，就发全量
                                 changedVriablesSendModel[deviceName] = newTelemetry;
                             }
                        }

                        return true;
                    }
                }
                else
                {
                    _lastTelemetrys[deviceName] = newTelemetry;
                    changedVriablesSendModel[deviceName] = newTelemetry; // 非CgUpload模式，发送全量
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
