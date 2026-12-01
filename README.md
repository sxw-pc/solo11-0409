# 在线请求对冲预算与副作用归并台

本项目离线模拟在线写请求的幂等契约、对冲额度与下游效果回执。主业务结果是给客户端一个有提交证明的唯一响应；先返回但尚未提交的回执没有获胜资格。

```powershell
python -m hedge_merge demo --fixture fixtures/demo-ok.json --db demo.sqlite3
python -m hedge_merge demo --fixture fixtures/demo-double-effect.json --db conflict.sqlite3
python -m pytest -q
```

`contract` 和 `budget` 各自可在空库独立运行。`ticket` 根据契约副作用等级、首尝试状态、阈值、截止期与租户窗口发尝试许可。`receipt` 固定下游效果 ID 和提交状态，`result` 在受权尝试中归并，`report` 从效果回执重算决定。`cancel` 回收尚未完成的票据，重复取消不重复归还。所有例子均为合成数据，不调用真实网关或外部支付服务。

## 分段流交付

`results.py` 在整份 JSON 归并之上提供真实分段流，`receiver.py` 是独立持久的客户端接收器（单独一个 sqlite 文件，与服务端库物理隔离）。每个分段携带偏移、内容摘要（`body_digest`）和效果提交证明；接收器只接受满足全部条件的分段：

- 请求意图一致：分段与接收器钉住的 `body_hash` 相同；
- 效果已提交：检查点必须引用服务端已落库的 `committed` 回执快照（`receipt_proof`），`accepted` 等未提交证明一律拒收，快响应不能抢先外发；
- 偏移连续：新分段必须恰好接在已证连续前缀之后，缺段时后到的尾段拒绝落盘，不会被拼接；
- 同偏移唯一：`(contract_id, offset)` 为主键，两个尝试在同一偏移重发相同字节记为 `duplicate`，不同字节记为 `same-offset-divergent-bytes` 拒绝，原前缀字节不变；
- 效果连续：可见前缀内不允许切换 `effect_id`；检查点在尝试间切换时，只有两个检查点共同覆盖且字节一致的连续区间才能成为可见前缀。

接收器以 `(请求, 偏移)` 幂等落盘。重连时 `stream-resume` 先读接收器已证连续偏移：已覆盖的帧跳过、缺失的帧按序重投，确认丢失不会导致重复字节也不会跳过一段；两个尝试无法拼出从未被合法检查点覆盖的内容。`recv-finalize` 只有在终段到达、整段前缀被检查点覆盖且只含一个已证效果时才返回 `complete`，流未结束一律 `stream-open`。

`cancel` 接到 `budgets.py` 的真实票据：取消同时通知接收器（`receiver_cancelled_tickets`），被取消票据的新分段在服务端和接收器两侧都被拒，取消不复活新发送；该票据迟到的异效果已提交回执不能获胜，但作为 `late_effect_incidents` 事件留证。

```powershell
python -m pytest -q tests/test_stream_delivery.py
```

