# 01 污水出水 COD 连续超标告警（监测告警）

**场景**：园区污水处理站两个出水口（`OUT-A` / `OUT-B`）每 5 分钟报送一次 COD 在线监测值。业务规则：
连续 3 个采样桶的 COD 均 `> 300 mg/L` 时发一次 `FIRING` 告警；之后出现正常值（或质量不合格的样本打断连续段）时发一次 `RESOLVED`。

**数据**（[samples.jsonl](samples.jsonl)）刻意包含现场常见的脏情况：

- `OUT-A` 第 2 个超标桶里有一条同桶重复样本（345）——同桶重复不应推进连续计数；
- `OUT-B` 连续 3 个桶超标后，来了一条 `quality=bad` 的样本——坏质量不是达标证据，而是结束当前连续段并关闭告警；
- 两个排口各自维护独立状态。

**运行**：

```bash
_build/native/debug/build/apps/moonflux/moonflux.exe pipeline run \
  --spec examples/industrial/01-wastewater-cod-alert/spec.json --data-dir "$(mktemp -d)"
```

**预期**（[expected.txt](expected.txt)，4 条）：`OUT-A` FIRING → RESOLVED；`OUT-B` FIRING → RESOLVED。
每条告警带 `alertId`（点位 + 连续段锚点，供接收端幂等）、`value`、`threshold`、`count`、`firstAt`、`lastAt`。

**用到的能力**：`operator-keyfield` + `operator-threshold-run`（事件时间分桶、连续计数、质量字段、on-transition 输出、状态主题）。

**边界**：告警 shape 是 `moonflux.alert.v1`（`metric` 固定为 `COD`）；窗口推进只由数据驱动，没有新数据就不会有 idle 告警。
