# examples/industrial — 工业现场场景测试用例

> 一组**可直接运行、可逐字节复现**的工业场景用例：设备/产线数据流经 moonflux 的算子与规则，
> 完成监测告警、复杂规则判定、数据管道与补全、窗口聚合分析。每例 = 冻结输入 + spec + 预期输出 + 说明；
> 统一门禁 [`scripts/e2e-p78-industrial-scenarios.sh`](../../scripts/e2e-p78-industrial-scenarios.sh)。
> 对应 eKuiper 工业物联网用例图里的"数据 → 过滤/分发/监控/诊断/预测/告警 → 模型"链路中**不依赖图像处理与算法推理**的那部分能力。

| 用例 | 场景类型 | 演示的能力 | 输入 → 输出 |
| :--- | :--- | :--- | :--- |
| [01-wastewater-cod-alert](01-wastewater-cod-alert/) | 监测告警 | 事件时间分桶连续超标告警 + 恢复、质量字段与重复样本处理（`keyfield` → `threshold-run`） | 2 排口 5 分钟采样 → 4 条告警事件 |
| [02-pump-complex-rules](02-pump-complex-rules/) | 复杂规则判定 | 多条件布尔组合 + 跨样本温升（`lag`）+ 检修/停机抑制 + 三元分级（`keyfield` → `analytic` → `mbel-record`） | 2 台泵 6 条遥测 → 4 条风险事件 |
| [03-telemetry-enrichment](03-telemetry-enrichment/) | 数据管道 + 数据补全 | 多源 `join` 设备台账补全缺失温度/单位；无台账设备显式兜底标记（`join` → `mbel-record`） | 4 条遥测 + 3 条台账 → 4 条补全记录 |
| [04-line-load-aggregate](04-line-load-aggregate/) | 聚合分析 | 10 分钟 tumbling 窗口 count/avg/max/min + HAVING + 分级；迟到样本按名拒绝 | 14 条电表读数 → 4 条窗口摘要（+ 迟到拒绝腿） |

## 运行

```bash
scripts/build-operators.sh
scripts/e2e-p78-industrial-scenarios.sh
```

单例运行方式见各用例 README（用 `pipeline run --spec ... --data-dir $(mktemp -d)`）。

## 边界（如实）

- **不做图像处理 / AI 推理 / 视频分析**：这些需要算法基础与模型运行时（eKuiper 用 Python/ONNX/TFLite 插件），
  当前能力未覆盖；本目录只演示数据接入后的规则、聚合与补全。
- **协议栈**：不做 Modbus/OPC-UA/CAN 采集；现场由网关（如 Neuron/自建采集）转成 HTTP/MQTT/文件后接入。
- **本目录是单轮批处理**：文件源耗尽即退出；按周期触发已由任务文档 `schedule` + runner 实现
  （见 [`docs/cron-batch-tasks.md`](../../docs/cron-batch-tasks.md)，门禁 `scripts/e2e-p109-cron-batch.sh`），本目录的用例不依赖触发时间，保持可重复。
- **无 idle/定时器**：告警与窗口都只在数据到达时推进（数据驱动），没有数据不会产生周期性输出。
- **至少一次**：这些用例是一次性文件源，输出逐字节确定；接上真实流式源后交付语义为至少一次（下游按 `alertId` 等业务键幂等）。
