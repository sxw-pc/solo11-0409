# 在线请求对冲预算与副作用归并台

本项目离线模拟在线写请求的幂等契约、对冲额度与下游效果回执。主业务结果是给客户端一个有提交证明的唯一响应；先返回但尚未提交的回执没有获胜资格。

```powershell
python -m hedge_merge demo --fixture fixtures/demo-ok.json --db demo.sqlite3
python -m hedge_merge demo --fixture fixtures/demo-double-effect.json --db conflict.sqlite3
python -m pytest -q
```

`contract` 和 `budget` 各自可在空库独立运行。`ticket` 根据契约副作用等级、首尝试状态、阈值、截止期与租户窗口发尝试许可。`receipt` 固定下游效果 ID 和提交状态，`result` 在受权尝试中归并，`report` 从效果回执重算决定。`cancel` 回收尚未完成的票据，重复取消不重复归还。所有例子均为合成数据，不调用真实网关或外部支付服务。

## 语义补偿（独立本地目标库）

`target.py` 提供与《对冲台》分开的本地目标库，只支持计数增量和带版本条件的字段赋值。目标记录每次效果提交的意图、实际前后状态和提交序号。`.results.receipt` 在迟到且不同的 `committed` 效果出现后，依据该效果自身的前后状态制定补偿：

- 计数目标：补偿只提交与被证明多余的那次增量等量的负增量，合法请求和最终响应所属效果保留。
- 字段目标：补偿按“多加的那次赋值”的版本条件做局部逆操作；若之后有合法写入推进了版本，条件不成立，补偿被拒绝，债务保留。

`compensate` 使用确定性目标提交 ID：补偿已到达目标但确认丢失时，重试先查目标提交并确认，不会二次抵扣；补偿未落地或条件失败时，债务保持。`report.py` 只根据目标库里的真实效果提交和补偿提交重算债务与是否解决，不照搬 `late_effect_incidents` 或账本状态。

```powershell
# 所有动作都接受 --target 指向独立目标库；目标动作请求形状如下
# target-object: {"object": {"ref": "...", "kind": "counter"|"field", "value": 0}}
# target:        {"commit": {"commit_id": "...", "contract_id": "...", "object_ref": "...",
#                            "kind": "effect"|"compensation", "intent": {...}, ...}}
# compensate:    {"receipt_id": "...", "at": 60}
python -m hedge_merge compensate --fixture x.json --db hedge.sqlite3 --target target.sqlite3
```

`receipt` 可携带 `object_ref` 与 `intent`（计数为 `{"op":"increment","delta":N}`，字段为 `{"op":"assign","value":V,"base_version":B}`），使其提交落到目标库并记录意图与前后状态；均为合成数据，不连接外部支付或网关。
