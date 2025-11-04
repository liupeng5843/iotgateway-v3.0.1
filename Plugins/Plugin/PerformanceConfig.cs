using System;

namespace Plugin
{
    /// <summary>
    /// 性能优化配置
    /// </summary>
    public static class PerformanceConfig
    {
        /// <summary>
        /// 批量读取的变量数量，可根据设备性能调整
        /// - OPC UA: 建议 50-100
        /// - Modbus TCP: 建议 20-50  
        /// - 串口设备: 建议 10-20
        /// </summary>
        public static int BatchSize { get; set; } = 50;

        /// <summary>
        /// 批次间延时(ms)，避免过载设备
        /// </summary>
        public static int BatchDelayMs { get; set; } = 10;

        /// <summary>
        /// 并行读取的最大线程数
        /// </summary>
        public static int MaxParallelTasks { get; set; } = Environment.ProcessorCount * 2;

        /// <summary>
        /// 变量数量阈值，超过此值启用优化策略
        /// </summary>
        public static int OptimizationThreshold { get; set; } = 15;

        /// <summary>
        /// 根据驱动类型获取推荐的批量大小
        /// </summary>
        public static int GetRecommendedBatchSize(string driverTypeName)
        {
            return driverTypeName.ToLower() switch
            {
                var name when name.Contains("opcua") || name.Contains("uaclient") => 100,
                var name when name.Contains("modbus") => 50,
                var name when name.Contains("siemens") || name.Contains("s7") => 60,
                var name when name.Contains("mitsubishi") || name.Contains("mc") => 40,
                var name when name.Contains("omron") || name.Contains("fins") => 30,
                var name when name.Contains("serial") || name.Contains("rs485") || name.Contains("rs232") => 20,
                var name when name.Contains("tcp") || name.Contains("ethernet") => 75,
                var name when name.Contains("mqtt") => 200,
                var name when name.Contains("http") || name.Contains("rest") => 30,
                _ => BatchSize
            };
        }

        /// <summary>
        /// 根据驱动类型获取推荐的延时
        /// </summary>
        public static int GetRecommendedDelay(string driverTypeName)
        {
            return driverTypeName.ToLower() switch
            {
                var name when name.Contains("opcua") || name.Contains("uaclient") => 10,
                var name when name.Contains("modbus") => 10,
                var name when name.Contains("siemens") || name.Contains("s7") => 20,
                var name when name.Contains("mitsubishi") || name.Contains("mc") => 30,
                var name when name.Contains("omron") || name.Contains("fins") => 25,
                var name when name.Contains("serial") || name.Contains("rs485") || name.Contains("rs232") => 50,
                var name when name.Contains("mqtt") => 1,
                var name when name.Contains("http") || name.Contains("rest") => 100,
                _ => BatchDelayMs
            };
        }

        /// <summary>
        /// 获取常见的批量方法映射规则
        /// </summary>
        public static Dictionary<string, string> GetBatchMethodMappings()
        {
            return new Dictionary<string, string>
            {
                // OPC UA
                { "ReadNode", "ReadNodes" },
                { "ReadOPCUa", "ReadNodes" },
                
                // Modbus
                { "ReadCoil", "ReadCoils" },
                { "ReadHoldingRegister", "ReadHoldingRegisters" },
                { "ReadInputRegister", "ReadInputRegisters" },
                { "ReadDiscreteInput", "ReadDiscreteInputs" },
                
                // 西门子 S7
                { "ReadS7", "ReadS7Batch" },
                { "ReadDB", "ReadDBBatch" },
                
                // 三菱
                { "ReadMC", "ReadMCBatch" },
                { "ReadD", "ReadDBatch" },
                { "ReadM", "ReadMBatch" },
                
                // 欧姆龙
                { "ReadFins", "ReadFinsBatch" },
                { "ReadDM", "ReadDMBatch" },
                
                // 通用
                { "Read", "ReadBatch" },
                { "ReadData", "ReadDataBatch" },
                { "ReadValue", "ReadValues" },
                { "GetData", "GetDataBatch" }
            };
        }
    }
}
