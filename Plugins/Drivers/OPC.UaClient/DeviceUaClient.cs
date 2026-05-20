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
        /// 连接状态,test
        /// </summary>
        public bool IsConnected => _opcUaClient is { Connected: true };

        /// <summary>
        /// 连接
        /// </summary>
        /// <returns></returns>
        public bool Connect()
        {
            try
            {
                _logger.LogInformation($"Device:[{_device}],Connect()");

                // 先断开并释放旧连接，避免 KeepAlive 处理器和引用计数泄漏
                if (_opcUaClient != null)
                {
                    var old = _opcUaClient;
                    _opcUaClient = null;
                    try { old.Disconnect(); } catch { }
                }

                _opcUaClient = new OpcUaClientHelper();
                _opcUaClient.ConnectServer(Uri).Wait(Timeout);
            }
            catch (Exception ex)
            {
                _logger.LogError($"Device:[{_device}],Connect() Failed + {ex.ToString()}");
                return false;
            }
            if(!IsConnected)
            {
                _logger.LogError($"Device:[{_device}],Connect() Failed 222 ");
            }

            return IsConnected;
        }

        /// <summary>
        /// 断开
        /// </summary>
        /// <returns></returns>
        public bool Close()
        {
            try
            {
                _logger.LogInformation($"Device:[{_device}],Close()");

                _opcUaClient?.Disconnect();
                return !IsConnected;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $"Device:[{_device}],Close(),Error");
                return false;
            }
        }

        /// <summary>
        /// 释放
        /// </summary>
        public void Dispose()
        {
            try
            {
                _logger.LogInformation($"Device:[{_device}],Dispose()");
                // 断开连接后再置空，确保引用计数正确递减
                if (_opcUaClient != null)
                {
                    var old = _opcUaClient;
                    _opcUaClient = null;
                    try { old.Disconnect(); } catch { }
                }

                // Suppress finalization.
                GC.SuppressFinalize(this);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $"Device:[{_device}],Dispose(),Error");
            }
        }



        #endregion

        [Method("批量读OPCUa", description: "批量读取多个OPCUa节点")]
        public List<DriverReturnValueModel> ReadNodes(List<DriverAddressIoArgModel> ioArgs)
        {
            var results = new List<DriverReturnValueModel>();
            
            if (!IsConnected)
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
                var dataValues = _opcUaClient?.ReadNodes(nodeIds.ToArray());
                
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

            if (IsConnected)
            {
                try
                {
                    var address = WebUtility.HtmlDecode(ioArg.Address);
                    var dataValue = _opcUaClient?.ReadNode(new NodeId(address));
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