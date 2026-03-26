using IoTGateway.Model;
using Microsoft.Extensions.Logging;
using Moq;
using PluginInterface;
using System.Reflection;
using Xunit;

namespace Plugin.Tests
{
    public class MessageServiceTests
    {
        private readonly Mock<ILogger<MessageService>> _mockLogger;
        
        // 通过反射访问私有方法
        private readonly MethodInfo _canPubTelemetryMethod;
        private readonly MethodInfo _valuesEqualMethod;
        private readonly FieldInfo _lastTelemetrysField;
        private readonly FieldInfo _lastEnforceTimesField;

        public MessageServiceTests()
        {
            _mockLogger = new Mock<ILogger<MessageService>>();
            
            // 获取私有方法的反射信息
            var messageServiceType = typeof(MessageService);
            _canPubTelemetryMethod = messageServiceType.GetMethod("CanPubTelemetry", 
                BindingFlags.NonPublic | BindingFlags.Instance)!;
            _valuesEqualMethod = messageServiceType.GetMethod("ValuesEqual", 
                BindingFlags.NonPublic | BindingFlags.Static)!;
            _lastTelemetrysField = messageServiceType.GetField("_lastTelemetrys", 
                BindingFlags.NonPublic | BindingFlags.Instance)!;
            _lastEnforceTimesField = messageServiceType.GetField("_lastEnforceTimes", 
                BindingFlags.NonPublic | BindingFlags.Instance)!;
        }

        #region ValuesEqual 方法测试

        [Fact]
        public void ValuesEqual_BothNull_ReturnsTrue()
        {
            var result = (bool)_valuesEqualMethod.Invoke(null, new object?[] { null, null })!;
            Assert.True(result);
        }

        [Fact]
        public void ValuesEqual_OneNull_ReturnsFalse()
        {
            var result = (bool)_valuesEqualMethod.Invoke(null, new object?[] { 1, null })!;
            Assert.False(result);
        }

        [Fact]
        public void ValuesEqual_SameIntValue_ReturnsTrue()
        {
            var result = (bool)_valuesEqualMethod.Invoke(null, new object?[] { 100, 100 })!;
            Assert.True(result);
        }

        [Fact]
        public void ValuesEqual_IntVsLong_SameValue_ReturnsTrue()
        {
            // 这是之前 bug 的核心场景：int 和 long 类型不同但值相同
            int intVal = 100;
            long longVal = 100L;
            var result = (bool)_valuesEqualMethod.Invoke(null, new object?[] { intVal, longVal })!;
            Assert.True(result);
        }

        [Fact]
        public void ValuesEqual_FloatVsDouble_SameValue_ReturnsTrue()
        {
            float floatVal = 3.14f;
            double doubleVal = 3.14;
            var result = (bool)_valuesEqualMethod.Invoke(null, new object?[] { floatVal, doubleVal })!;
            // 注意：由于浮点精度问题，3.14f != 3.14d，使用相对误差比较
            Assert.True(result);
        }

        [Fact]
        public void ValuesEqual_DifferentIntValues_ReturnsFalse()
        {
            var result = (bool)_valuesEqualMethod.Invoke(null, new object?[] { 100, 200 })!;
            Assert.False(result);
        }

        [Fact]
        public void ValuesEqual_SameStringValue_ReturnsTrue()
        {
            var result = (bool)_valuesEqualMethod.Invoke(null, new object?[] { "hello", "hello" })!;
            Assert.True(result);
        }

        [Fact]
        public void ValuesEqual_DifferentStringValues_ReturnsFalse()
        {
            var result = (bool)_valuesEqualMethod.Invoke(null, new object?[] { "hello", "world" })!;
            Assert.False(result);
        }

        [Fact]
        public void ValuesEqual_BoolValues_ReturnsCorrectly()
        {
            Assert.True((bool)_valuesEqualMethod.Invoke(null, new object?[] { true, true })!);
            Assert.True((bool)_valuesEqualMethod.Invoke(null, new object?[] { false, false })!);
            Assert.False((bool)_valuesEqualMethod.Invoke(null, new object?[] { true, false })!);
        }

        [Fact]
        public void ValuesEqual_DecimalVsDouble_SameValue_ReturnsTrue()
        {
            decimal decVal = 123.456m;
            double doubleVal = 123.456;
            var result = (bool)_valuesEqualMethod.Invoke(null, new object?[] { decVal, doubleVal })!;
            Assert.True(result);
        }

        [Fact]
        public void ValuesEqual_ByteVsInt_SameValue_ReturnsTrue()
        {
            byte byteVal = 50;
            int intVal = 50;
            var result = (bool)_valuesEqualMethod.Invoke(null, new object?[] { byteVal, intVal })!;
            Assert.True(result);
        }

        #endregion

        #region CanPubTelemetry 方法测试 - 使用测试辅助类

        /// <summary>
        /// 创建用于测试的 MessageService 实例（跳过 MQTT 初始化）
        /// </summary>
        private MessageService CreateTestableMessageService()
        {
            // 注意：由于构造函数会启动 MQTT，这里我们用反射创建未初始化的实例
            var service = (MessageService)System.Runtime.Serialization.FormatterServices
                .GetUninitializedObject(typeof(MessageService));
            
            // 设置必要的私有字段
            var loggerField = typeof(MessageService).GetField("_logger", BindingFlags.NonPublic | BindingFlags.Instance)!;
            loggerField.SetValue(service, _mockLogger.Object);

            // 初始化 ConcurrentDictionary 字段
            var lastTelemetrysField = typeof(MessageService).GetField("_lastTelemetrys", BindingFlags.NonPublic | BindingFlags.Instance)!;
            lastTelemetrysField.SetValue(service, new System.Collections.Concurrent.ConcurrentDictionary<string, List<PayLoad>>());

            var lastEnforceTimesField = typeof(MessageService).GetField("_lastEnforceTimes", BindingFlags.NonPublic | BindingFlags.Instance)!;
            lastEnforceTimesField.SetValue(service, new System.Collections.Concurrent.ConcurrentDictionary<string, long>());

            return service;
        }

        private Device CreateTestDevice(bool cgUpload = true, uint enforcePeriod = 0)
        {
            return new Device
            {
                DeviceName = "TestDevice",
                CgUpload = cgUpload,
                EnforcePeriod = enforcePeriod
            };
        }

        private Dictionary<string, List<PayLoad>> CreateSendModel(string deviceName, Dictionary<string, object> values, long ts = 0)
        {
            if (ts == 0) ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            
            return new Dictionary<string, List<PayLoad>>
            {
                [deviceName] = new List<PayLoad>
                {
                    new PayLoad
                    {
                        TS = ts,
                        DeviceStatus = DeviceStatusTypeEnum.Good,
                        Values = values
                    }
                }
            };
        }

        private bool InvokeCanPubTelemetry(MessageService service, string deviceName, Device device, 
            Dictionary<string, List<PayLoad>> sendModel, out Dictionary<string, List<PayLoad>> changedModel)
        {
            var parameters = new object?[] { deviceName, device, sendModel, null };
            var result = (bool)_canPubTelemetryMethod.Invoke(service, parameters)!;
            changedModel = (Dictionary<string, List<PayLoad>>)parameters[3]!;
            return result;
        }

        [Fact]
        public void CanPubTelemetry_FirstCall_ReturnsTrue_FullData()
        {
            // 第一次调用应该返回 true，发送全量数据
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);
            var sendModel = CreateSendModel("TestDevice", new Dictionary<string, object>
            {
                ["Temperature"] = 25.5,
                ["Humidity"] = 60
            });

            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel, out var changedModel);

            Assert.True(result);
            Assert.True(changedModel.ContainsKey("TestDevice"));
        }

        [Fact]
        public void CanPubTelemetry_CgUpload_SameValue_ReturnsFalse()
        {
            // CgUpload=true, EnforcePeriod=0, 值不变 => 不发送
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);
            
            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var values = new Dictionary<string, object> { ["Temperature"] = 25.5 };

            // 第一次调用
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次调用，值不变（关键测试点！）
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts + 1000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out _);

            Assert.False(result); // 应该不发送
        }

        [Fact]
        public void CanPubTelemetry_CgUpload_SingleValue_NoChange_ReturnsFalse()
        {
            // 只有一个信号，值不变 => 不发送（这是用户报告的 bug 场景）
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            
            // 第一次调用
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Signal1"] = 100 }, ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次调用，同一个信号，同一个值
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Signal1"] = 100 }, ts + 1000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out _);

            Assert.False(result); // 应该不发送
        }

        [Fact]
        public void CanPubTelemetry_CgUpload_SingleValue_IntToLong_NoChange_ReturnsFalse()
        {
            // 只有一个信号，类型从 int 变成 long 但值相同 => 不发送
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            
            // 第一次调用 - int 类型
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Signal1"] = (int)100 }, ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次调用 - long 类型，但值相同
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Signal1"] = (long)100 }, ts + 1000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out _);

            Assert.False(result); // 应该不发送（修复后的行为）
        }

        [Fact]
        public void CanPubTelemetry_CgUpload_ValueChanged_ReturnsTrue()
        {
            // CgUpload=true, 值变化 => 发送
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // 第一次调用
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temperature"] = 25.5 }, ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次调用，值变化
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temperature"] = 26.0 }, ts + 1000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out var changedModel);

            Assert.True(result);
            Assert.Single(changedModel["TestDevice"][0].Values); // 只有变化的值
        }

        [Fact]
        public void CanPubTelemetry_CgUpload_PartialChange_OnlyChangedValuesSent()
        {
            // 多个值中只有部分变化 => 只发送变化的值
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // 第一次调用
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object>
            {
                ["Temperature"] = 25.5,
                ["Humidity"] = 60,
                ["Pressure"] = 1013
            }, ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次调用，只有 Temperature 变化
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object>
            {
                ["Temperature"] = 26.0,  // 变化
                ["Humidity"] = 60,        // 不变
                ["Pressure"] = 1013       // 不变
            }, ts + 1000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out var changedModel);

            Assert.True(result);
            var changedValues = changedModel["TestDevice"][0].Values;
            Assert.Single(changedValues); // 只有一个变化的值
            Assert.True(changedValues.ContainsKey("Temperature"));
            Assert.Equal(26.0, changedValues["Temperature"]);
        }

        [Fact]
        public void CanPubTelemetry_CgUpload_EnforcePeriod_SendsFull()
        {
            // CgUpload=true, 超过 EnforcePeriod => 发送全量
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 5000); // 5秒

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // 第一次调用
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object>
            {
                ["Temperature"] = 25.5,
                ["Humidity"] = 60
            }, ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次调用，值不变但超过 EnforcePeriod
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object>
            {
                ["Temperature"] = 25.5,  // 不变
                ["Humidity"] = 60         // 不变
            }, ts + 6000); // 6秒后
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out var changedModel);

            Assert.True(result);
            var changedValues = changedModel["TestDevice"][0].Values;
            Assert.Equal(2, changedValues.Count); // 全量发送
        }

        [Fact]
        public void CanPubTelemetry_NoCgUpload_AlwaysSends()
        {
            // CgUpload=false => 总是发送
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: false, enforcePeriod: 0);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // 第一次调用
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temperature"] = 25.5 }, ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次调用，值不变
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temperature"] = 25.5 }, ts + 1000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out _);

            Assert.True(result); // CgUpload=false 时总是发送
        }

        [Fact]
        public void CanPubTelemetry_EmptyValues_ReturnsFalse()
        {
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);
            var sendModel = new Dictionary<string, List<PayLoad>>
            {
                ["TestDevice"] = new List<PayLoad>()  // 空列表
            };

            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel, out _);

            Assert.False(result);
        }

        [Fact]
        public void CanPubTelemetry_DeviceNotInSendModel_ReturnsFalse()
        {
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);
            var sendModel = CreateSendModel("OtherDevice", new Dictionary<string, object> { ["Temp"] = 25 });

            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel, out _);

            Assert.False(result);
        }

        #endregion

        #region 排列组合测试 - CgUpload × EnforcePeriod × 值变化 × 时间

        /// <summary>
        /// 测试矩阵：
        /// | CgUpload | EnforcePeriod | 值变化 | 超时 | 预期结果 | 发送内容 |
        /// |----------|---------------|--------|------|----------|----------|
        /// | false    | 0             | -      | -    | 发送     | 全量     |
        /// | false    | >0            | -      | -    | 发送     | 全量     |
        /// | true     | 0             | 是     | -    | 发送     | 增量     |
        /// | true     | 0             | 否     | -    | 不发送   | -        |
        /// | true     | >0            | 是     | 否   | 发送     | 增量     |
        /// | true     | >0            | 否     | 否   | 不发送   | -        |
        /// | true     | >0            | 是     | 是   | 发送     | 全量     |
        /// | true     | >0            | 否     | 是   | 发送     | 全量     |
        /// </summary>

        [Theory]
        [InlineData(false, 0)]      // CgUpload=false, EnforcePeriod=0
        [InlineData(false, 5000)]   // CgUpload=false, EnforcePeriod=5000
        public void Combination_CgUploadFalse_AlwaysSendsFullData(bool cgUpload, uint enforcePeriod)
        {
            // CgUpload=false 时，无论 EnforcePeriod 如何设置，都应该发送全量数据
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: cgUpload, enforcePeriod: enforcePeriod);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var values = new Dictionary<string, object> { ["Temp"] = 25.0, ["Humidity"] = 60 };

            // 第一次调用
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts);
            var result1 = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out var changed1);
            Assert.True(result1, "首次调用应该发送");
            Assert.Equal(2, changed1["TestDevice"][0].Values!.Count);

            // 第二次调用，值不变
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts + 1000);
            var result2 = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out var changed2);
            Assert.True(result2, "CgUpload=false 时应该总是发送");
            Assert.Equal(2, changed2["TestDevice"][0].Values!.Count);
        }

        [Fact]
        public void Combination_CgUploadTrue_EnforcePeriod0_ValueChanged_SendsIncremental()
        {
            // CgUpload=true, EnforcePeriod=0, 值变化 => 发送增量
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // 第一次
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object> 
            { 
                ["Temp"] = 25.0, 
                ["Humidity"] = 60 
            }, ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次，只有 Temp 变化
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object> 
            { 
                ["Temp"] = 26.0,      // 变化
                ["Humidity"] = 60     // 不变
            }, ts + 1000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out var changed);

            Assert.True(result, "值变化应该发送");
            Assert.Single(changed["TestDevice"][0].Values!); // 只有变化的值
            Assert.True(changed["TestDevice"][0].Values!.ContainsKey("Temp"));
        }

        [Fact]
        public void Combination_CgUploadTrue_EnforcePeriod0_ValueUnchanged_DoesNotSend()
        {
            // CgUpload=true, EnforcePeriod=0, 值不变 => 不发送
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var values = new Dictionary<string, object> { ["Temp"] = 25.0, ["Humidity"] = 60 };

            // 第一次
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次，值完全不变
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts + 1000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out _);

            Assert.False(result, "值不变且 EnforcePeriod=0 时不应该发送");
        }

        [Fact]
        public void Combination_CgUploadTrue_EnforcePeriodPositive_ValueChanged_NotTimeout_SendsIncremental()
        {
            // CgUpload=true, EnforcePeriod>0, 值变化, 未超时 => 发送增量
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 10000); // 10秒

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // 第一次
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object> 
            { 
                ["Temp"] = 25.0, 
                ["Humidity"] = 60 
            }, ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次，值变化，但未超过 EnforcePeriod (只过了2秒)
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object> 
            { 
                ["Temp"] = 26.0,      // 变化
                ["Humidity"] = 60     // 不变
            }, ts + 2000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out var changed);

            Assert.True(result, "值变化应该发送");
            Assert.Single(changed["TestDevice"][0].Values!); // 增量，只有变化的值
            Assert.True(changed["TestDevice"][0].Values!.ContainsKey("Temp"));
        }

        [Fact]
        public void Combination_CgUploadTrue_EnforcePeriodPositive_ValueUnchanged_NotTimeout_DoesNotSend()
        {
            // CgUpload=true, EnforcePeriod>0, 值不变, 未超时 => 不发送
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 10000); // 10秒

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var values = new Dictionary<string, object> { ["Temp"] = 25.0, ["Humidity"] = 60 };

            // 第一次
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次，值不变，未超时 (只过了2秒)
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts + 2000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out _);

            Assert.False(result, "值不变且未超时时不应该发送");
        }

        [Fact]
        public void Combination_CgUploadTrue_EnforcePeriodPositive_ValueChanged_Timeout_SendsFull()
        {
            // CgUpload=true, EnforcePeriod>0, 值变化, 超时 => 发送全量
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 5000); // 5秒

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // 第一次
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object> 
            { 
                ["Temp"] = 25.0, 
                ["Humidity"] = 60 
            }, ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次，值变化，超过 EnforcePeriod (过了6秒)
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object> 
            { 
                ["Temp"] = 26.0,      // 变化
                ["Humidity"] = 60     // 不变
            }, ts + 6000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out var changed);

            Assert.True(result, "超时应该发送");
            Assert.Equal(2, changed["TestDevice"][0].Values!.Count); // 全量发送
        }

        [Fact]
        public void Combination_CgUploadTrue_EnforcePeriodPositive_ValueUnchanged_Timeout_SendsFull()
        {
            // CgUpload=true, EnforcePeriod>0, 值不变, 超时 => 发送全量（强制归档）
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 5000); // 5秒

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var values = new Dictionary<string, object> { ["Temp"] = 25.0, ["Humidity"] = 60 };

            // 第一次
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次，值不变，但超过 EnforcePeriod (过了6秒)
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts + 6000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out var changed);

            Assert.True(result, "超时应该强制归档发送");
            Assert.Equal(2, changed["TestDevice"][0].Values!.Count); // 全量发送
        }

        #endregion

        #region 边界条件测试

        [Fact]
        public void EdgeCase_EnforcePeriod_ExactlyAtBoundary_DoesNotTrigger()
        {
            // 测试恰好等于 EnforcePeriod 时不应该触发（因为条件是 > 而不是 >=）
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 5000);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var values = new Dictionary<string, object> { ["Temp"] = 25.0 };

            // 第一次
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次，恰好 5000ms
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts + 5000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out _);

            Assert.False(result, "恰好等于 EnforcePeriod 时不应该触发（使用 > 判断）");
        }

        [Fact]
        public void EdgeCase_EnforcePeriod_JustOverBoundary_Triggers()
        {
            // 测试刚超过 EnforcePeriod 时应该触发
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 5000);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var values = new Dictionary<string, object> { ["Temp"] = 25.0 };

            // 第一次
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次，5001ms（刚超过）
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object>(values), ts + 5001);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out _);

            Assert.True(result, "刚超过 EnforcePeriod 时应该触发");
        }

        [Fact]
        public void EdgeCase_MultipleDevices_IndependentTracking()
        {
            // 测试多个设备的状态是否独立跟踪
            var service = CreateTestableMessageService();
            var device1 = CreateTestDevice(cgUpload: true, enforcePeriod: 0);
            var device2 = CreateTestDevice(cgUpload: true, enforcePeriod: 0);
            device2.DeviceName = "Device2";

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // 设备1 第一次
            var sendModel1 = new Dictionary<string, List<PayLoad>>
            {
                ["Device1"] = new List<PayLoad> { new PayLoad { TS = ts, Values = new Dictionary<string, object> { ["Temp"] = 25.0 } } }
            };
            InvokeCanPubTelemetry(service, "Device1", device1, sendModel1, out _);

            // 设备2 第一次
            var sendModel2 = new Dictionary<string, List<PayLoad>>
            {
                ["Device2"] = new List<PayLoad> { new PayLoad { TS = ts, Values = new Dictionary<string, object> { ["Temp"] = 30.0 } } }
            };
            InvokeCanPubTelemetry(service, "Device2", device2, sendModel2, out _);

            // 设备1 第二次，值不变
            var sendModel1b = new Dictionary<string, List<PayLoad>>
            {
                ["Device1"] = new List<PayLoad> { new PayLoad { TS = ts + 1000, Values = new Dictionary<string, object> { ["Temp"] = 25.0 } } }
            };
            var result1 = InvokeCanPubTelemetry(service, "Device1", device1, sendModel1b, out _);

            // 设备2 第二次，值变化
            var sendModel2b = new Dictionary<string, List<PayLoad>>
            {
                ["Device2"] = new List<PayLoad> { new PayLoad { TS = ts + 1000, Values = new Dictionary<string, object> { ["Temp"] = 31.0 } } }
            };
            var result2 = InvokeCanPubTelemetry(service, "Device2", device2, sendModel2b, out _);

            Assert.False(result1, "设备1 值不变不应发送");
            Assert.True(result2, "设备2 值变化应发送");
        }

        [Fact]
        public void EdgeCase_NewVariable_Added_ShouldSend()
        {
            // 测试新增变量应该被发送
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // 第一次只有 Temp
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temp"] = 25.0 }, ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第二次新增 Humidity
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object> 
            { 
                ["Temp"] = 25.0,      // 不变
                ["Humidity"] = 60     // 新增
            }, ts + 1000);
            var result = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out var changed);

            Assert.True(result, "新增变量应该发送");
            Assert.Single(changed["TestDevice"][0].Values!);
            Assert.True(changed["TestDevice"][0].Values!.ContainsKey("Humidity"));
        }

        [Fact]
        public void EdgeCase_ConsecutiveChanges_AllTrackedCorrectly()
        {
            // 测试连续多次变化是否都能正确跟踪
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 0);

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // 第1次: Temp=25
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temp"] = 25.0 }, ts);
            var r1 = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);
            Assert.True(r1, "第1次应发送");

            // 第2次: Temp=26 (变化)
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temp"] = 26.0 }, ts + 1000);
            var r2 = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out _);
            Assert.True(r2, "第2次值变化应发送");

            // 第3次: Temp=26 (不变)
            var sendModel3 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temp"] = 26.0 }, ts + 2000);
            var r3 = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel3, out _);
            Assert.False(r3, "第3次值不变不应发送");

            // 第4次: Temp=27 (变化)
            var sendModel4 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temp"] = 27.0 }, ts + 3000);
            var r4 = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel4, out _);
            Assert.True(r4, "第4次值变化应发送");
        }

        [Fact]
        public void EdgeCase_EnforcePeriod_OnlyUpdatesOnTimeout_NotOnValueChange()
        {
            // 测试：值变化发送时不应重置 EnforcePeriod 计时器
            var service = CreateTestableMessageService();
            var device = CreateTestDevice(cgUpload: true, enforcePeriod: 10000); // 10秒

            long ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

            // 第1次: 初始化
            var sendModel1 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temp"] = 25.0 }, ts);
            InvokeCanPubTelemetry(service, "TestDevice", device, sendModel1, out _);

            // 第2次: 3秒后值变化
            var sendModel2 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temp"] = 26.0 }, ts + 3000);
            var r2 = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel2, out var c2);
            Assert.True(r2);
            Assert.Single(c2["TestDevice"][0].Values!); // 增量

            // 第3次: 再过3秒(总6秒)值变化
            var sendModel3 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temp"] = 27.0 }, ts + 6000);
            var r3 = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel3, out var c3);
            Assert.True(r3);
            Assert.Single(c3["TestDevice"][0].Values!); // 仍然是增量

            // 第4次: 再过5秒(总11秒，超过初始10秒)值不变
            var sendModel4 = CreateSendModel("TestDevice", new Dictionary<string, object> { ["Temp"] = 27.0 }, ts + 11000);
            var r4 = InvokeCanPubTelemetry(service, "TestDevice", device, sendModel4, out var c4);
            Assert.True(r4, "超过 EnforcePeriod 应触发强制归档");
            Assert.Single(c4["TestDevice"][0].Values!); // 全量（只有1个变量）
        }

        #endregion
    }
}
