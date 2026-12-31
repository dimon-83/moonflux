# 03 设备遥测数据补全（数据管道 + 数据补全）

**场景**：现场网关上报的遥测字段不齐（缺温度、缺单位、只有设备号），需要按**设备台账**（型号、产线、额定温度、单位）做左连接补全；台账里没有的设备用安全默认值兜底并明确标记 `completion:"defaults"`，不静默伪装成台账记录。

**数据**：

- [telemetry.jsonl](telemetry.jsonl)：`D-01` 正常；`D-02` 的 `temp_c` 为 `null`（用台账的 `rated_temp_c` 回填）；`D-03` 缺单位（用台账的 `unit`）；`D-04` 台账里不存在（默认值 + 标记）；
- [devices.jsonl](devices.jsonl)：设备台账（作为 join 的右侧源）。

**运行**：

```bash
_build/native/debug/build/apps/moonflux/moonflux.exe pipeline run \
  --spec examples/industrial/03-telemetry-enrichment/spec.json --data-dir "$(mktemp -d)"
```

**预期**（[expected.txt](expected.txt)，4 条）：D-01/D-02/D-03 的 `completion` 为 `master`，D-02 温度补成 80、D-03 单位补成 `C`；D-04 为 `UNKNOWN`/`unassigned`/`C`/`defaults`。

**用到的能力**：多源 `spec.sources` + `join`（left、事件时间窗口、持久 join 状态）→ `mbel-record`（`??` 空值回退、三元表达式、投影）。

**边界**：台账侧是有限文件源（本轮一次读完）；实际部署中台账可以走 topic/file 源并按轮次刷新，join 状态要配 `spec.state.topic`。没有台账条目的设备不会自动外推额定值，只给默认值 + 标记。
