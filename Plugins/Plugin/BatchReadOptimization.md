# 驱动批量读取优化指南

## 概述

为了提高大量变量设备的数据采集性能，框架支持驱动的批量读取功能。系统会自动检测驱动是否支持批量读取，并根据变量数量和性能阈值智能选择最优的读取策略。

## 优化策略

### 1. 智能策略选择
系统根据以下条件自动选择读取策略：

```
if (变量数 > 阈值 && 支持批量读取方法) {
    使用批量读取策略
} else if (变量数 > 阈值) {
    使用优化并行读取策略  
} else {
    使用标准并行读取策略
}
```

### 2. 批量读取条件
**必须同时满足两个条件才启用批量读取：**
- ✅ 变量数量 > 优化阈值（默认100个）
- ✅ 驱动实现了对应的批量读取方法

### 3. 自动方法映射
系统会根据变量的 `Method` 属性，自动查找对应的批量读取方法：

```csharp
// 单个读取方法 -> 批量读取方法的映射
ReadNode -> ReadNodes           // OPC UA
ReadCoil -> ReadCoils          // Modbus 线圈
ReadHoldingRegister -> ReadHoldingRegisters  // Modbus 保持寄存器
ReadS7 -> ReadS7Batch          // 西门子S7
ReadMC -> ReadMCBatch          // 三菱MC
Read -> ReadBatch              // 通用批量读取
```

## 性能配置

### 1. 不同协议的推荐配置

| 协议类型 | 批量大小 | 延时(ms) | 优化阈值 | 说明 |
|---------|----------|----------|----------|------|
| OPC UA | 100 | 5 | 100 | 支持大批量读取 |
| Modbus | 50 | 10 | 50 | 中等批量 |
| 西门子S7 | 60 | 20 | 80 | 需要适当延时 |
| 三菱MC | 40 | 30 | 60 | 较小批量 |
| 欧姆龙FINS | 30 | 25 | 50 | 小批量 |
| 串口设备 | 20 | 50 | 40 | 小批量，长延时 |

### 2. 动态配置示例

```csharp
// 调整全局阈值
PerformanceConfig.OptimizationThreshold = 150;

// 启用详细日志
PerformanceConfig.EnableDetailedLogging = true;

// 调整特定协议的批量大小
// 系统会自动根据驱动类型选择合适的配置
```

## 如何为驱动添加批量读取支持

### 1. 在驱动中添加批量读取方法

```csharp
[Method("批量读取", description: "批量读取多个变量")]
public List<DriverReturnValueModel> ReadBatch(List<DriverAddressIoArgModel> ioArgs)
{
    var results = new List<DriverReturnValueModel>();
    
    try
    {
        // 实现批量读取逻辑
        foreach (var arg in ioArgs)
        {
            // 批量读取实现
            var result = new DriverReturnValueModel
            {
                StatusType = VaribaleStatusTypeEnum.Good,
                Value = ReadSingleValue(arg.Address) // 实际的读取逻辑
            };
            results.Add(result);
        }
    }
    catch (Exception ex)
    {
        // 错误处理
        return ioArgs.Select(arg => new DriverReturnValueModel 
        { 
            StatusType = VaribaleStatusTypeEnum.Bad,
            Message = ex.Message 
        }).ToList();
    }
    
    return results;
}
```

### 2. 方法签名要求

批量读取方法必须满足以下签名：
- 参数：`List<DriverAddressIoArgModel> ioArgs`
- 返回值：`List<DriverReturnValueModel>`
- 方法名：按照命名规则（如：Read -> ReadBatch）

### 3. 添加到配置映射

在 `PerformanceConfig.GetBatchMethodMappings()` 中添加新的映射规则：

```csharp
// 自定义协议
{ "ReadCustom", "ReadCustomBatch" },
{ "ReadMyProtocol", "ReadMyProtocolBatch" },
```

## 示例：Modbus 驱动批量读取

```csharp
[Method("批量读保持寄存器", description: "批量读取保持寄存器")]
public List<DriverReturnValueModel> ReadHoldingRegisters(List<DriverAddressIoArgModel> ioArgs)
{
    var results = new List<DriverReturnValueModel>();
    
    if (!IsConnected)
    {
        return ioArgs.Select(arg => new DriverReturnValueModel 
        { 
            StatusType = VaribaleStatusTypeEnum.Bad,
            Message = "设备未连接" 
        }).ToList();
    }

    try
    {
        // 按地址范围分组，优化读取
        var addressGroups = GroupByAddressRange(ioArgs);
        
        foreach (var group in addressGroups)
        {
            var startAddress = group.Min(x => ParseAddress(x.Address));
            var count = group.Count();
            
            // 批量读取一个连续地址范围
            var values = _modbusClient.ReadHoldingRegisters(startAddress, count);
            
            for (int i = 0; i < group.Count; i++)
            {
                results.Add(new DriverReturnValueModel
                {
                    StatusType = VaribaleStatusTypeEnum.Good,
                    Value = values[i]
                });
            }
        }
    }
    catch (Exception ex)
    {
        _logger.LogError(ex, "批量读取保持寄存器失败");
        return ioArgs.Select(arg => new DriverReturnValueModel 
        { 
            StatusType = VaribaleStatusTypeEnum.Bad,
            Message = $"读取失败: {ex.Message}" 
        }).ToList();
    }
    
    return results;
}
```

## 性能优化建议

### 1. 变量分组策略
- 按 Method 分组：不同的读取方法分别处理
- 按地址范围分组：对于支持连续地址读取的协议
- 按数据类型分组：某些协议对不同数据类型有不同的读取方式

### 2. 错误处理
- 单个变量读取失败不应影响整批
- 提供详细的错误信息
- 支持部分成功的结果

### 3. 性能监控
- 记录批量读取的耗时
- 监控成功率
- 自动调整批量大小

## 性能监控和分析

### 1. 实时性能监控
系统会自动记录以下性能指标：
- 读取耗时
- 变量数量
- 批量读取使用率
- 成功率

### 2. 性能报告
使用 `PerformanceMonitor.GeneratePerformanceReport()` 生成详细的性能报告：

```csharp
// 生成性能报告
var report = PerformanceMonitor.GeneratePerformanceReport(logger);
Console.WriteLine(report);
```

报告包含：
- 总体统计信息
- 设备详细统计
- 性能评级（优秀/良好/一般/较差/很差）
- 优化建议
- 潜力分析

### 3. 日志输出示例
```
设备[PLC001]启用批量读取优化 - 变量数:500, 支持的批量方法:[ReadNode->ReadNodes]
设备[PLC001]使用批量读取策略，变量数: 500
设备[PLC001]读取完成: 150ms, 变量数:500, 批量读取:是
```

## 调试和故障排除

### 1. 常见问题

**Q: 为什么变量很多但没有使用批量读取？**
A: 检查以下条件：
1. 变量数是否超过阈值（默认100）
2. 驱动是否实现了批量读取方法
3. 方法名映射是否正确

**Q: 如何确认批量读取是否生效？**
A: 查看日志输出：
- `启用批量读取优化` - 表示检测到批量方法
- `使用批量读取策略` - 表示采用批量读取
- `批量读取:是` - 表示实际使用了批量读取

**Q: 性能没有明显提升怎么办？**
A: 可能的原因：
1. 网络延迟是瓶颈，非读取本身
2. 批量大小设置不合适
3. 设备本身响应慢

### 2. 性能调优步骤

1. **启用详细日志**
```csharp
PerformanceConfig.EnableDetailedLogging = true;
```

2. **生成性能报告**
```csharp
var report = PerformanceMonitor.GeneratePerformanceReport();
```

3. **根据报告调整配置**
- 调整批量大小
- 修改延时设置
- 优化阈值

4. **持续监控**
- 定期查看性能报告
- 关注耗时警告日志
- 分析批量读取使用率

## 扩展和自定义

### 1. 添加新协议支持
在 `PerformanceConfig.GetBatchMethodMappings()` 中添加映射规则：

```csharp
{ "ReadCustomProtocol", "ReadCustomProtocolBatch" }
```

### 2. 自定义性能配置
```csharp
// 根据具体设备调整
PerformanceConfig.GetRecommendedBatchSize("CustomDriver"); // 返回推荐批量大小
PerformanceConfig.GetRecommendedDelay("CustomDriver");     // 返回推荐延时
```

### 3. 性能统计集成
```csharp
// 记录自定义性能数据
PerformanceConfig.Statistics.RecordReadOperation(deviceName, variableCount, durationMs, usedBatch);

// 获取设备性能指标
var metrics = PerformanceConfig.Statistics.GetMetrics(deviceName);
```
