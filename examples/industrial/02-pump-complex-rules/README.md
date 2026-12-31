# 02 泵站机组风险判定（复杂规则判定）

**场景**：泵站每台泵按分钟上传运行数据（压力 bar、温度 ℃、振动 mm/s、流量 m³/h、是否运行、是否检修）。风险规则不是单一阈值，而是**多条件组合 + 跨样本趋势**：

- 只对“运行中且不在检修”的样本判定；
- 命中条件 = `压力 ≥ 9.0 且 (温度 ≥ 80 或 振动 ≥ 4.5)`，**或** `相邻样本温升 ≥ 8℃`；
- 严重级：`压力 ≥ 11.0 或 温度 ≥ 95` 为 `CRITICAL`，其余 `WARN`；
- 输出一条带 `condition`（`HIGH_PRESSURE_TEMP` / `HIGH_PRESSURE_VIBRATION` / `FAST_TEMP_RISE`）和 `prev_temp_c` 的事件。

**数据**：[telemetry.jsonl](telemetry.jsonl) 覆盖三条路径与两类抑制（检修中、停机）。

**运行**：

```bash
_build/native/debug/build/apps/moonflux/moonflux.exe pipeline run \
  --spec examples/industrial/02-pump-complex-rules/spec.json --data-dir "$(mktemp -d)"
```

**预期**（[expected.txt](expected.txt)，4 条）：`P-01` 两条（WARN / CRITICAL 的高压高温 + 一条高压振动）、`P-02` 一条快速温升（检修和停机样本被排除）。

**用到的能力**：`operator-keyfield` → `operator-analytic`（`lag` 取上一个样本温度，键控状态）→ `mbel-record`（组合布尔条件过滤 + 三元表达式派生 severity/condition + 字段投影）。

**边界**：`lag` 按到达顺序而非事件时间排序（文档事实）；判定不用 SQL、不读时钟。
