using Opc.Ua;
using OpcUaHelper;
using PluginInterface;
using Microsoft.Extensions.Logging;
using System.Net;

namespace OPC.UaClient
{
    [DriverSupported("OPCUaClient")]
    [DriverInfo("OPCUaClient", "V1.0.0", "Copyright IoTGateway.net 20230220")]
    public class DeviceUaClient : IDriver
    {
        private OpcUaClientHelper? _opcUaClient;
        private readonly object _lock = new();
        public ILogger _logger { get; set; }
        private readonly string _device;

        #region 配置参数

        [ConfigParameter("设备Id")] public string DeviceId { get; set; }

        [ConfigParameter("uri")]
        public string Uri { get; set; } = "opc.tcp://localhost:62541/Quickstarts/ReferenceServer";

        [ConfigParameter("超时时间ms")] public int Timeout { get; set; } = 3000;

        [ConfigParameter("最小通讯周期ms")] public uint MinPeriod { get; set; } = 3000;

        #endregion

        #region 生命周期

        /// <summary>
        /// 反射构造函数
        /// </summary>
        /// <param name="device"></param>
        /// <param name="logger"></param>
        public DeviceUaClient(string device, ILogger logger)
        {
            _device = device;
            _logger = logger;

            _logger.LogInformation($"Device:[{_device}],Create()");
        }

        /// <summary>
        /// 连接状态
        /// </summary>
        public bool IsConnected { get { lock (_lock) { return _opcUaClient is { Connected: true }; } } }

        /// <summary>
        /// 连接
        /// </summary>
        /// <returns></returns>
        public bool Connect()
        {
            lock (_lock)
            {
                // 声明在 try 外，确保超时和异常两条路径都能清理
                OpcUaClientHelper? newClient = null;
                try
                {
                    _logger.LogInformation($"Device:[{_device}],Connect()");

                    // 先断开并释放旧连接，避免 KeepAlive 处理器和引用计数泄漏
                    // 在后台断开，避免网络故障时 Disconnect() 挂起并长期持有 _lock
                    if (_opcUaClient != null)
                    {
                        var old = _opcUaClient;
                        _opcUaClient = null;
                        Task.Run(() => { try { old.Disconnect(); } catch { } });
                    }

                    newClient = new OpcUaClientHelper();
                    bool completed = newClient.ConnectServer(Uri).Wait(Timeout);
                    if (!completed)
                    {
                        // 超时：在后台释放资源，避免 socket/连接泄漏
                        var timedOut = newClient;
                        newClient = null;
                        Task.Run(() => { try { timedOut.Disconnect(); } catch { } });
                        _logger.LogError($"Device:[{_device}],Connect() 连接超时 ({Timeout}ms)");
                        return false;
                    }

                    _opcUaClient = newClient;
                    newClient = null; // 所有权已转移给 _opcUaClient，不再由此处管理
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, $"Device:[{_device}],Connect() Failed");
                    // 异常路径：newClient 可能已建立了部分连接，在后台清理
                    if (newClient != null)
                    {
                        var failed = newClient;
                        newClient = null;
                        Task.Run(() => { try { failed.Disconnect(); } catch { } });
                    }
                    return false;
                }

                bool connected = _opcUaClient is { Connected: true };
                if (!connected)
                {
                    _logger.LogError($"Device:[{_device}],Connect() 连接后状态仍为未连接");
                }
                return connected;
            }
        }

        /// <summary>
        /// 断开
        /// </summary>
        /// <returns></returns>
        public bool Close()
        {
            OpcUaClientHelper? old;
            lock (_lock)
            {
                _logger.LogInformation($"Device:[{_device}],Close()");
                old = _opcUaClient;
                _opcUaClient = null;  // 锁内只做引用置空，立即释放锁
            }
            // 实际断开在锁外执行，避免网络故障时 Disconnect() 挂起并阻塞读取线程
            if (old != null)
                Task.Run(() => { try { old.Disconnect(); } catch { } });
            return true;
        }

        /// <summary>
        /// 释放
        /// </summary>
        public void Dispose()
        {
            OpcUaClientHelper? old;
            lock (_lock)
            {
                _logger.LogInformation($"Device:[{_device}],Dispose()");
                old = _opcUaClient;
                _opcUaClient = null;  // 锁内只做引用置空，立即释放锁
            }
            // 实际断开在锁外执行，避免网络故障时 Disconnect() 挂起
            if (old != null)
                Task.Run(() => { try { old.Disconnect(); } catch { } });

            GC.SuppressFinalize(this);
        }



        #endregion

        [Method("批量读OPCUa", description: "批量读取多个OPCUa节点")]
        public List<DriverReturnValueModel> ReadNodes(List<DriverAddressIoArgModel> ioArgs)
        {
            var results = new List<DriverReturnValueModel>();

            // 快照模式：在锁内取引用后立即释放锁，避免在持锁时执行网络 I/O
            OpcUaClientHelper? client;
            lock (_lock) { client = _opcUaClient; }

            if (client is not { Connected: true })
            {
                return ioArgs.Select(arg => new DriverReturnValueModel 
                { 
                    StatusType = VaribaleStatusTypeEnum.Bad,
                    Message = "连接失败" 
                }).ToList();
            }

            try
            {
                // 准备节点ID列表
                var nodeIds = ioArgs.Select(arg => new NodeId(WebUtility.HtmlDecode(arg.Address))).ToList();
                
                // 批量读取
                var dataValues = client.ReadNodes(nodeIds.ToArray());
                
                if (dataValues != null)
                {
                    for (int i = 0; i < ioArgs.Count; i++)
                    {
                        var ret = new DriverReturnValueModel { StatusType = VaribaleStatusTypeEnum.Good };
                        
                        if (i < dataValues.Count && DataValue.IsGood(dataValues[i]))
                        {
                            ret.Value = dataValues[i]?.Value ?? string.Empty;
                        }
                        else
                        {
                            ret.StatusType = VaribaleStatusTypeEnum.Bad;
                            ret.Message = $"读取节点失败: {ioArgs[i].Address}";
                        }
                        
                        results.Add(ret);
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "批量读取节点失败");
                return ioArgs.Select(arg => new DriverReturnValueModel 
                { 
                    StatusType = VaribaleStatusTypeEnum.Bad,
                    Message = $"批量读取失败,{ex.Message}" 
                }).ToList();
            }

            return results;
        }

        [Method("批量读取", description: "通用批量读取方法")]
        public List<DriverReturnValueModel> ReadBatch(List<DriverAddressIoArgModel> ioArgs)
        {
            // 复用 ReadNodes 的实现
            return ReadNodes(ioArgs);
        }

        [Method("读OPCUa", description: "读OPCUa节点")]
        public DriverReturnValueModel ReadNode(DriverAddressIoArgModel ioArg)
        {
            var ret = new DriverReturnValueModel { StatusType = VaribaleStatusTypeEnum.Good };

            // 快照模式：在锁内取引用后立即释放锁，避免在持锁时执行网络 I/O
            OpcUaClientHelper? client;
            lock (_lock) { client = _opcUaClient; }

            if (client is { Connected: true })
            {
                try
                {
                    var address = WebUtility.HtmlDecode(ioArg.Address);
                    var dataValue = client.ReadNode(new NodeId(address));
                    if (DataValue.IsGood(dataValue))
                        ret.Value = dataValue?.Value ?? string.Empty;
                }
                catch (Exception ex)
                {
                    ret.StatusType = VaribaleStatusTypeEnum.Bad;
                    ret.Message = $"读取失败,{ex.Message}";
                }
            }
            else
            {
                ret.StatusType = VaribaleStatusTypeEnum.Bad;
                ret.Message = "连接失败";
            }

            return ret;
        }

        [Method("测试方法", description: "测试方法，返回当前时间")]
        public DriverReturnValueModel Read(DriverAddressIoArgModel ioArg)
        {
            var ret = new DriverReturnValueModel { StatusType = VaribaleStatusTypeEnum.Good };

            if (IsConnected)
                ret.Value = DateTime.Now;
            else
            {
                ret.StatusType = VaribaleStatusTypeEnum.Bad;
                ret.Message = "连接失败";
            }

            return ret;
        }

        public async Task<RpcResponse> WriteAsync(string requestId, string method, DriverAddressIoArgModel ioArg)
        {
            RpcResponse rpcResponse = new() { IsSuccess = false, Description = "设备驱动内未实现写入功能" };
            await Task.CompletedTask;
            return rpcResponse;
        }
    }
}