using PluginInterface;
using System.Reflection;
using System.Text;
using IoTGateway.DataAccess;
using IoTGateway.Model;
using DynamicExpresso;
using MQTTnet.Server;
using Newtonsoft.Json;
using Microsoft.Extensions.Logging;
using MQTTnet;

namespace Plugin
{
    public class DeviceThread : IDisposable
    {
        private readonly MqttServer _mqttServer;
        private readonly ILogger _logger;
        public readonly Device Device;
        public readonly IDriver Driver;
        private readonly string _projectId;
        private readonly MessageService _messageService;
        private Interpreter? _interpreter;
        // 缓存所有标记 MethodAttribute 的方法委托，避免每次调用反射
        public readonly Dictionary<string, Func<DriverAddressIoArgModel, DriverReturnValueModel>> MethodDelegates;
        private Task? _task;
        private readonly DateTime _tsStartDt = new(1970, 1, 1);
        private readonly CancellationTokenSource _tokenSource = new CancellationTokenSource();
        private readonly ManualResetEventSlim _resetEvent = new ManualResetEventSlim(true);

        public DeviceThread(Device device, IDriver driver, string projectId, MessageService messageService,
            MqttServer mqttServer, ILogger logger)
        {
            _messageService = messageService;
            _messageService.OnExcRpc += MyMqttClient_OnExcRpc;
            Device = device;
            Driver = driver;
            _projectId = projectId;
            _interpreter = new Interpreter();
            _logger = logger;
            _mqttServer = mqttServer;
            MethodDelegates = new Dictionary<string, Func<DriverAddressIoArgModel, DriverReturnValueModel>>();

            // 将带有 MethodAttribute 的单个读取方法转换为委托，存入字典，提升调用效率
            foreach (var methodInfo in Driver.GetType().GetMethods().Where(x => x.GetCustomAttribute(typeof(MethodAttribute)) != null))
            {
                try
                {
                    // 检查方法签名是否为单个读取方法：参数为 DriverAddressIoArgModel，返回值为 DriverReturnValueModel
                    var parameters = methodInfo.GetParameters();
                    var returnType = methodInfo.ReturnType;

                    if (parameters.Length == 1 &&
                        parameters[0].ParameterType == typeof(DriverAddressIoArgModel) &&
                        returnType == typeof(DriverReturnValueModel))
                    {
                        var del = (Func<DriverAddressIoArgModel, DriverReturnValueModel>)Delegate.CreateDelegate(
                            typeof(Func<DriverAddressIoArgModel, DriverReturnValueModel>), Driver, methodInfo);
                        MethodDelegates[methodInfo.Name] = del;
                    }
                    else
                    {
                        // 跳过批量读取方法，它们有不同的签名
                        _logger.LogDebug($"跳过批量方法 {methodInfo.Name}，签名不匹配单个读取方法");
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, $"无法创建委托 DeviceId: {Driver.DeviceId} for method {methodInfo.Name}");
                }
            }

            if (Device.AutoStart)
            {
                _logger.LogInformation($"线程已启动:{Device.DeviceName}");
                if (Device.DeviceVariables != null)
                {
                    foreach (var item in Device.DeviceVariables)
                    {
                        item.StatusType = VaribaleStatusTypeEnum.Bad;
                        if (string.IsNullOrWhiteSpace(item.Alias))
                            item.Alias = string.Empty;
                    }
                }
                _task = CreateThreadAsync(_tokenSource.Token);
            }
        }

        private async Task CreateThreadAsync(CancellationToken token)
        {
            try
            {
                await Task.Delay(5000, token);
                // 上传客户端属性
                foreach (var group in Device.DeviceVariables!.GroupBy(x => x.Alias))
                {
                    var deviceName = string.IsNullOrWhiteSpace(group.Key) ? Device.DeviceName : group.Key;
                    var configDict = Device.DeviceConfigs
                        .Where(x => x.DataSide == DataSide.ClientSide || x.DataSide == DataSide.AnySide)
                        .ToDictionary(x => x.DeviceConfigName, x => x.Value);
                    await _messageService.UploadAttributeAsync(deviceName, configDict);
                }

                while (!token.IsCancellationRequested)
                {
                    _resetEvent.Wait(token);
                    try
                    {
                        if (Driver.IsConnected)
                        {
                            var startTime = DateTime.Now;

                            foreach (var group in Device.DeviceVariables
                                     .Where(x => x.ProtectType != ProtectTypeEnum.WriteOnly)
                                     .GroupBy(x => x.Alias))
                            {
                                var deviceName = string.IsNullOrWhiteSpace(group.Key) ? Device.DeviceName : group.Key;
                                var sendModel = new Dictionary<string, List<PayLoad>>
                                {
                                    { deviceName, new List<PayLoad>() }
                                };

                                if (group.Any())
                                {
                                    var payLoadTrigger = new PayLoad() { Values = new Dictionary<string, object>() };
                                    bool canPub = false;
                                    var triggerVariables = group.Where(x => x.IsTrigger).ToList();
                                    await ReadVariablesAsync(triggerVariables, payLoadTrigger, _mqttServer, token);
                                    var triggerValues = triggerVariables.ToDictionary(x => x.Name, x => x.CookedValue);

                                    var payLoadUnTrigger = new PayLoad() { Values = new Dictionary<string, object>() };
                                    if (triggerValues.Values.Any(x => x is true) || !triggerVariables.Any())
                                    {
                                        var nonTriggerVars = group.Where(x => !triggerVariables.Select(y => y.ID).Contains(x.ID)).ToList();
                                        await ReadVariablesAsync(nonTriggerVars, payLoadUnTrigger, _mqttServer, token);
                                        canPub = true;
                                    }

                                    if (canPub)
                                    {
                                        var payLoad = new PayLoad()
                                        {
                                            Values = group
                                                .Where(x => x.StatusType == VaribaleStatusTypeEnum.Good && x.IsUpload)
                                                .ToDictionary(x => x.Name, x => x.CookedValue),
                                            DeviceStatus = payLoadTrigger.DeviceStatus
                                        };
                                        payLoad.TS = (long)(DateTime.UtcNow - _tsStartDt).TotalMilliseconds;
                                        payLoad.DeviceStatus = DeviceStatusTypeEnum.Good;
                                        sendModel[deviceName] = new List<PayLoad> { payLoad };
                                        await (_messageService?.PublishTelemetryAsync(deviceName, Device, sendModel) ?? Task.CompletedTask);
                                    }

                                    if (group.Any(x => x.StatusType == VaribaleStatusTypeEnum.Bad))
                                        _messageService?.DeviceDisconnected(deviceName, Device);
                                }
                            }

                            // 记录循环耗时
                            var cycleTime = (long)(DateTime.Now - startTime).TotalMilliseconds;
                            _logger.LogDebug($"设备[{Device.DeviceName}]读取周期耗时: {cycleTime}ms");

                            // 若所有变量状态异常且连接仍正常，则关闭连接
                            if (Device.DeviceVariables.All(x => x.StatusType != VaribaleStatusTypeEnum.Good) && Driver.IsConnected)
                            {
                                Driver.Close();
                                Driver.Dispose();
                            }
                        }
                        else
                        {
                            foreach (var group in Device.DeviceVariables!.GroupBy(x => x.Alias))
                            {
                                var deviceName = string.IsNullOrWhiteSpace(group.Key) ? Device.DeviceName : group.Key;
                                _messageService?.DeviceDisconnected(deviceName, Device);
                            }

                            _logger.LogInformation($"Device:[{Device.DeviceName}],Start To Connect()");

                            if (Driver.Connect())
                            {
                                foreach (var group in Device.DeviceVariables!.GroupBy(x => x.Alias))
                                {
                                    var deviceName = string.IsNullOrWhiteSpace(group.Key) ? Device.DeviceName : group.Key;
                                    _messageService?.DeviceConnected(deviceName, Device);
                                    _logger.LogInformation($"Device:[{deviceName}],Connect() Success");
                                }
                            }
                            else
                            {
                                _logger.LogError($"Device:[{Device.DeviceName}],Connect() Failed ");
                                await Task.Delay(5000, token); // 连接失败，等待一段时间再重试
                            }
                        }
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, $"线程循环异常,{Device.DeviceName}");
                    }
                    await Task.Delay(Device.DeviceVariables!.Any() ? (int)Driver.MinPeriod : 10000, token);
                }
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation($"线程取消:{Device.DeviceName}");
            }
        }

        private async Task ReadVariablesAsync(List<DeviceVariable> variables, PayLoad payLoad, MqttServer mqttServer, CancellationToken token)
        {
            if (!variables.Any())
                return;

            var totalVariables = variables.Count;

            // 优化策略选择：
            // 1. 变量数量 > 阈值 且 支持批量读取 -> 使用批量读取
            // 2. 变量数量 > 阈值 但不支持批量读取 -> 使用优化的并行读取  
            // 3. 变量数量 <= 阈值 -> 使用普通并行读取

            if (totalVariables > PerformanceConfig.OptimizationThreshold && SupportsBlockRead())
            {
                await ReadVariablesInBatchAsync(variables, payLoad, mqttServer, token);
            }
            else
            {
                await ReadVariablesInParallelAsync(variables, payLoad, mqttServer, token);
            }
        }

        private bool SupportsBlockRead()
        {
            // 检查驱动是否支持批量读取
            if (!Device.DeviceVariables.Any())
                return false;

            // 首先检查变量数量是否达到优化阈值
            var totalVariables = Device.DeviceVariables.Count(x => x.ProtectType != ProtectTypeEnum.WriteOnly);
            if (totalVariables <= PerformanceConfig.OptimizationThreshold)
            {
                return false;
            }

            // 获取所有不同的Method
            var methods = Device.DeviceVariables
                .Where(x => x.ProtectType != ProtectTypeEnum.WriteOnly)
                .Select(x => x.Method)
                .Distinct()
                .ToList();

            // 检查是否至少有一个方法支持批量读取
            var supportedMethods = new List<string>();
            foreach (var method in methods)
            {
                var batchMethodName = GetBatchMethodName(method);
                if (TryGetBatchMethod(batchMethodName, out _))
                {
                    supportedMethods.Add($"{method}->{batchMethodName}");
                }
            }

            var hasBatchSupport = supportedMethods.Any();

            if (hasBatchSupport)
            {
                _logger.LogInformation($"设备[{Device.DeviceName}]启用批量读取 - 变量数:{totalVariables}");
            }

            return hasBatchSupport;
        }

        private async Task ReadVariablesInBatchAsync(List<DeviceVariable> variables, PayLoad payLoad, MqttServer mqttServer, CancellationToken token)
        {
            // 按照 Method 分组，支持不同的读取方法
            var methodGroups = variables.Where(x => !string.IsNullOrEmpty(x.Method)).GroupBy(v => v.Method).ToList();

            foreach (var methodGroup in methodGroups)
            {
                var method = methodGroup.Key;
                var methodVariables = methodGroup.ToList();

                // 尝试找到对应的批量读取方法
                var batchMethodName = GetBatchMethodName(method);
                var hasBatchMethod = TryGetBatchMethod(batchMethodName, out var batchMethodDelegate);

                if (hasBatchMethod && batchMethodDelegate != null)
                {
                    // 使用批量读取方法
                    await ExecuteBatchRead(methodVariables, batchMethodDelegate, payLoad, mqttServer, token);
                }
                else
                {
                    // 回退到单个读取的并行方式
                    await ReadVariablesInParallelByMethod(methodVariables, method, payLoad, mqttServer, token);
                }
            }
        }

        /// <summary>
        /// 根据单个读取方法名获取对应的批量读取方法名
        /// </summary>
        private string GetBatchMethodName(string singleMethodName)
        {
            // 使用配置中的映射规则
            var batchMethodMapping = PerformanceConfig.GetBatchMethodMappings();

            return batchMethodMapping.TryGetValue(singleMethodName, out var batchMethod)
                ? batchMethod
                : singleMethodName + "s"; // 默认规则：在方法名后加 "s"
        }

        /// <summary>
        /// 尝试获取批量读取方法的委托
        /// </summary>
        private bool TryGetBatchMethod(string batchMethodName, out Func<List<DriverAddressIoArgModel>, List<DriverReturnValueModel>>? batchDelegate)
        {
            batchDelegate = null;

            try
            {
                var batchMethodInfo = Driver.GetType().GetMethod(batchMethodName);
                if (batchMethodInfo != null)
                {
                    // 检查方法签名是否正确
                    var parameters = batchMethodInfo.GetParameters();
                    var returnType = batchMethodInfo.ReturnType;

                    if (parameters.Length == 1 &&
                        parameters[0].ParameterType == typeof(List<DriverAddressIoArgModel>) &&
                        returnType == typeof(List<DriverReturnValueModel>))
                    {
                        batchDelegate = (Func<List<DriverAddressIoArgModel>, List<DriverReturnValueModel>>)
                            Delegate.CreateDelegate(typeof(Func<List<DriverAddressIoArgModel>, List<DriverReturnValueModel>>), Driver, batchMethodInfo);
                        return true;
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, $"无法创建批量方法委托: {batchMethodName}");
            }

            return false;
        }

        /// <summary>
        /// 执行批量读取
        /// </summary>
        private async Task ExecuteBatchRead(List<DeviceVariable> variables,
            Func<List<DriverAddressIoArgModel>, List<DriverReturnValueModel>> batchMethod,
            PayLoad payLoad, MqttServer mqttServer, CancellationToken token)
        {
            try
            {
                var ioArgs = variables.Select(v => new DriverAddressIoArgModel
                {
                    ID = v.ID,
                    Address = v.DeviceAddress,
                    ValueType = v.DataType,
                    EndianType = v.EndianType
                }).ToList();

                var results = batchMethod(ioArgs);

                // 处理批量读取结果
                if (results != null)
                {
                    for (int i = 0; i < variables.Count && i < results.Count; i++)
                    {
                        var item = variables[i];
                        var ret = results[i];
                        ret.Timestamp = DateTime.Now;

                        ProcessVariableResult(item, ret, payLoad, mqttServer, token);
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $"批量读取执行失败，回退到并行读取");
                await ReadVariablesInParallelByMethod(variables, variables.First().Method, payLoad, mqttServer, token);
            }
        }

        /// <summary>
        /// 按方法并行读取变量（单个读取的并行版本）
        /// </summary>
        private async Task ReadVariablesInParallelByMethod(List<DeviceVariable> variables, string method,
            PayLoad payLoad, MqttServer mqttServer, CancellationToken token)
        {
            if (!MethodDelegates.TryGetValue(method, out var methodDelegate))
            {
                _logger.LogWarning($"未找到方法委托: {method}");
                return;
            }

            var driverTypeName = Driver.GetType().Name;
            var batchSize = PerformanceConfig.GetRecommendedBatchSize(driverTypeName);
            var delayMs = PerformanceConfig.GetRecommendedDelay(driverTypeName);

            var variableBatches = variables.OrderBy(x => x.Index)
                .Select((item, index) => new { item, index })
                .GroupBy(x => x.index / batchSize)
                .Select(g => g.Select(x => x.item).ToList())
                .ToList();

            foreach (var batch in variableBatches)
            {
                // 并行读取一批变量
                var readTasks = batch.Select(item => Task.Run(() =>
                {
                    var ret = new DriverReturnValueModel();
                    var ioarg = new DriverAddressIoArgModel
                    {
                        ID = item.ID,
                        Address = item.DeviceAddress,
                        ValueType = item.DataType,
                        EndianType = item.EndianType
                    };

                    try
                    {
                        ret = methodDelegate(ioarg);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, $"调用方法 {method} 异常");
                        ret.StatusType = VaribaleStatusTypeEnum.MethodError;
                    }

                    ret.Timestamp = DateTime.Now;
                    return new { Variable = item, Result = ret };
                }, token)).ToArray();

                // 等待当前批次完成
                var batchResults = await Task.WhenAll(readTasks);

                // 处理结果
                foreach (var result in batchResults)
                {
                    ProcessVariableResult(result.Variable, result.Result, payLoad, mqttServer, token);
                }

                // 批次间的小延时，避免过载设备
                if (variableBatches.Count > 1)
                    await Task.Delay(delayMs, token);
            }
        }

        private void ProcessVariableResult(DeviceVariable item, DriverReturnValueModel ret, PayLoad payLoad, MqttServer mqttServer, CancellationToken token)
        {
            item.EnqueueVariable(ret.Value);

            // 表达式处理
            if (ret.StatusType == VaribaleStatusTypeEnum.Good && !string.IsNullOrWhiteSpace(item.Expressions?.Trim()))
            {
                var expressionText = DealMysqlStr(item.Expressions)
                    .Replace("raw",
                        item.Values[0] is bool
                            ? $"Convert.ToBoolean(\"{item.Values[0]}\")"
                            : item.Values[0]?.ToString())
                    .Replace("$v",
                        item.Values[0] is bool
                            ? $"Convert.ToBoolean(\"{item.Values[0]}\")"
                            : item.Values[0]?.ToString())
                    .Replace("$pv",
                        item.Values[1] is bool
                            ? $"Convert.ToBoolean(\"{item.Values[1]}\")"
                            : item.Values[1]?.ToString())
                    .Replace("$ppv",
                        item.Values[2] is bool
                            ? $"Convert.ToBoolean(\"{item.Values[2]}\")"
                            : item.Values[2]?.ToString());

                try
                {
                    ret.CookedValue = _interpreter!.Eval(expressionText);
                }
                catch (Exception)
                {
                    ret.Message = $"表达式错误：{expressionText}";
                    ret.StatusType = VaribaleStatusTypeEnum.ExpressionError;
                }
            }
            else
            {
                ret.CookedValue = ret.Value;
            }

            item.EnqueueCookedVariable(ret.CookedValue);
            if (payLoad.Values != null)
                payLoad.Values[item.Name] = ret.CookedValue;
            ret.VarId = item.ID;
            item.Value = ret.Value;
            item.CookedValue = ret.CookedValue;
            item.StatusType = ret.StatusType;
            item.Timestamp = ret.Timestamp;
            item.Message = ret.Message;

            // 当变量值发生变化时，通过 MQTT 推送消息（用于前端展示）
            if (JsonConvert.SerializeObject(item.Values[1]) != JsonConvert.SerializeObject(item.Values[0]) ||
                JsonConvert.SerializeObject(item.CookedValues[1]) != JsonConvert.SerializeObject(item.CookedValues[0]))
            {
                var msgInternal = new InjectedMqttApplicationMessage(
                    new MqttApplicationMessage()
                    {
                        Topic = $"internal/v1/gateway/telemetry/{Device.DeviceName}/{item.Name}",
                        PayloadSegment = Encoding.UTF8.GetBytes(JsonConvert.SerializeObject(ret))
                    });
                // 异步注入消息，不等待结果
                _ = Task.Run(() => mqttServer.InjectApplicationMessage(msgInternal), token);
            }
        }

        private async Task ReadVariablesInParallelAsync(List<DeviceVariable> variables, PayLoad payLoad, MqttServer mqttServer, CancellationToken token)
        {
            var driverTypeName = Driver.GetType().Name;
            var batchSize = PerformanceConfig.GetRecommendedBatchSize(driverTypeName);
            var delayMs = PerformanceConfig.GetRecommendedDelay(driverTypeName);

            var variableBatches = variables.OrderBy(x => x.Index)
                .Select((item, index) => new { item, index })
                .GroupBy(x => x.index / batchSize)
                .Select(g => g.Select(x => x.item).ToList())
                .ToList();

            foreach (var batch in variableBatches)
            {
                // 并行读取一批变量
                var readTasks = batch.Select(item => Task.Run(() =>
                {
                    var ret = new DriverReturnValueModel();
                    var ioarg = new DriverAddressIoArgModel
                    {
                        ID = item.ID,
                        Address = item.DeviceAddress,
                        ValueType = item.DataType,
                        EndianType = item.EndianType
                    };

                    if (!MethodDelegates.TryGetValue(item.Method, out var methodDelegate))
                    {
                        ret.StatusType = VaribaleStatusTypeEnum.MethodError;
                    }
                    else
                    {
                        try
                        {
                            ret = methodDelegate(ioarg);
                        }
                        catch (Exception ex)
                        {
                            _logger.LogError(ex, $"调用方法 {item.Method} 异常");
                            ret.StatusType = VaribaleStatusTypeEnum.MethodError;
                        }
                    }

                    ret.Timestamp = DateTime.Now;
                    return new { Variable = item, Result = ret };
                }, token)).ToArray();

                // 等待当前批次完成
                var batchResults = await Task.WhenAll(readTasks);

                // 处理结果
                foreach (var result in batchResults)
                {
                    ProcessVariableResult(result.Variable, result.Result, payLoad, mqttServer, token);
                }

                // 批次间的小延时，避免过载设备
                if (variableBatches.Count > 1)
                    await Task.Delay(delayMs, token);
            }
        }

        public async void MyMqttClient_OnExcRpc(object? sender, RpcRequest e)
        {
            if (e.DeviceName == Device.DeviceName || Device.DeviceVariables.Select(x => x.Alias).Contains(e.DeviceName))
            {
                var rpcLog = new RpcLog
                {
                    DeviceId = Device.ID,
                    StartTime = DateTime.Now,
                    Method = e.Method,
                    RpcSide = RpcSide.ServerSide,
                    Params = JsonConvert.SerializeObject(e.Params)
                };

                _logger.LogInformation($"{e.DeviceName}收到RPC,{e}");
                var rpcResponse = new RpcResponse
                {
                    DeviceName = e.DeviceName,
                    RequestId = e.RequestId,
                    IsSuccess = false,
                    Method = e.Method
                };

                if (e.Method.ToLower() == "write")
                {
                    _resetEvent.Reset();
                    bool rpcConnected = false;
                    if (!Driver.IsConnected)
                    {
                        if (Driver.Connect())
                            rpcConnected = true;
                    }

                    if (Driver.IsConnected)
                    {
                        foreach (var para in e.Params ?? new Dictionary<string, object>())
                        {
                            DeviceVariable? deviceVariable;
                            if (e.DeviceName == Device.DeviceName)
                                deviceVariable = Device.DeviceVariables.FirstOrDefault(x => x.Name == para.Key);
                            else
                                deviceVariable = Device.DeviceVariables.FirstOrDefault(x => x.Name == para.Key && x.Alias == e.DeviceName);

                            if (deviceVariable != null && deviceVariable.ProtectType != ProtectTypeEnum.ReadOnly)
                            {
                                var ioArgModel = new DriverAddressIoArgModel
                                {
                                    Address = deviceVariable.DeviceAddress,
                                    Value = para.Value,
                                    ValueType = deviceVariable.DataType,
                                    EndianType = deviceVariable.EndianType
                                };
                                var writeResponse = await Driver.WriteAsync(e.RequestId, deviceVariable.Method, ioArgModel);
                                rpcResponse.IsSuccess = writeResponse.IsSuccess;
                                if (!writeResponse.IsSuccess)
                                    rpcResponse.Description += writeResponse.Description;
                            }
                            else
                            {
                                rpcResponse.IsSuccess = false;
                                rpcResponse.Description += $"未能找到支持写入的变量:{para.Key},";
                            }
                        }
                        if (rpcConnected)
                            Driver.Close();
                    }
                    else
                    {
                        rpcResponse.IsSuccess = false;
                        rpcResponse.Description = $"{e.DeviceName} 连接失败";
                    }
                    _resetEvent.Set();
                }
                else
                {
                    rpcResponse.IsSuccess = false;
                    rpcResponse.Description = $"方法:{e.Method}暂未实现";
                }

                await _messageService.ResponseRpcAsync(rpcResponse);
                rpcLog.IsSuccess = rpcResponse.IsSuccess;
                rpcLog.Description = rpcResponse.Description;
                rpcLog.EndTime = DateTime.Now;

                await using var dc = new DataContext(IoTBackgroundService.connnectSetting, IoTBackgroundService.DbType);
                dc.Set<RpcLog>().Add(rpcLog);
                await dc.SaveChangesAsync();
            }
        }

        public void StopThread()
        {
            _logger.LogInformation($"线程停止:{Device.DeviceName}");
            if (Device.DeviceVariables != null && Device.DeviceVariables.Any())
            {
                foreach (var group in Device.DeviceVariables.GroupBy(x => x.Alias))
                {
                    var deviceName = string.IsNullOrWhiteSpace(group.Key) ? Device.DeviceName : group.Key;
                    _messageService?.DeviceDisconnected(deviceName, Device);
                }
            }
            if (_messageService != null)
                _messageService.OnExcRpc -= MyMqttClient_OnExcRpc;
            _tokenSource.Cancel();
            Driver.Close();
        }

        public void Dispose()
        {
            Driver.Dispose();
            _interpreter = null;
            MethodDelegates.Clear();
            _tokenSource.Dispose();
            _resetEvent.Dispose();
            _logger.LogInformation($"线程释放,{Device.DeviceName}");
        }

        // 处理 MySQL 转义符问题
        private string DealMysqlStr(string expression)
        {
            return expression.Replace("&lt;", "<")
                             .Replace("&gt;", ">")
                             .Replace("&amp;", "&")
                             .Replace("&quot;", "\"");
        }
    }
}
