# 04 产线负荷 10 分钟窗口聚合（聚合分析）

**场景**：两条产线（`L1` / `L2`）的电表按分钟上报 `load_kw`。按 **10 分钟滚动（tumbling，窗口长 600000 ms）** 聚合每条产线的样本数、平均/峰值/最低负荷；只输出峰值超过 `55 kW` 的窗口，并按峰值分级（`≥ 75` 为 `CRITICAL`，否则 `HIGH`）。

**数据**：

- [meter.jsonl](meter.jsonl)：`L1` 第 1 窗峰值 46（被 HAVING 过滤）、第 2 窗峰值 62（输出）、第 3 窗峰值 57（输出）；`L2` 第 1 窗峰值 76（CRITICAL）、第 2 窗峰值 60（输出）；两个产线各留一个**未关闭的尾部窗口**——数据驱动关闭，未关闭不产出；
- [late.jsonl](late.jsonl)：先来后到倒序的迟到样本（若关闭窗口后又来旧窗口样本），由 `spec-late.json` 复现“按名拒绝”。

**运行**：

```bash
# 正常聚合（4 条窗口输出）
_build/native/debug/build/apps/moonflux/moonflux.exe pipeline run \
  --spec examples/industrial/04-line-load-aggregate/spec.json --data-dir "$(mktemp -d)"

# 迟到样本：退出非零、stdout 为空，错误含 "late record for L1"
_build/native/debug/build/apps/moonflux/moonflux.exe pipeline run \
  --spec examples/industrial/04-line-load-aggregate/spec-late.json --data-dir "$(mktemp -d)"
```

**预期**（[expected.txt](expected.txt)，4 条）：`L1` 两个窗口（60/62/58 与 56.5/57/56），`L2` 两个窗口（74/76/72 与 57.5/60/55）；顺序为窗口关闭顺序。

**用到的能力**：`operator-keyfield` → `operator-aggregate`（tumbling、事件时间、count/avg/max/min、`late:"reject"`）→ `mbel-record`（HAVING + 分级 + 投影）。

**边界**：无时钟、无 idle 定时器——窗口只在更晚事件到来时关闭；尾部未关闭窗口不输出；聚合 key 是 `<line>@<window_start>`，输出里投影为 `group`。
