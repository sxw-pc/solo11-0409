# 在线请求对冲预算与副作用归并台

本项目离线模拟在线写请求的幂等契约、对冲额度与下游效果回执。主业务结果是给客户端一个有提交证明的唯一响应；先返回但尚未提交的回执没有获胜资格。

```powershell
python -m hedge_merge demo --fixture fixtures/demo-ok.json --db demo.sqlite3
python -m hedge_merge demo --fixture fixtures/demo-double-effect.json --db conflict.sqlite3
python -m pytest -q
```

`contract` 和 `budget` 各自可在空库独立运行。`ticket` 根据契约副作用等级、首尝试状态、阈值、截止期与租户窗口发尝试许可。`receipt` 固定下游效果 ID 和提交状态，`result` 在受权尝试中归并，`report` 从效果回执重算决定。`cancel` 回收尚未完成的票据，重复取消不重复归还。所有例子均为合成数据，不调用真实网关或外部支付服务。
