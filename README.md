# 在线请求对冲预算与副作用归并台

本项目离线模拟在线写请求的幂等契约、对冲额度与下游效果回执。主业务结果是给客户端一个有提交证明的唯一响应；先返回但尚未提交的回执没有获胜资格。

```powershell
python -m hedge_merge demo --fixture fixtures/demo-ok.json --db demo.sqlite3
python -m hedge_merge demo --fixture fixtures/demo-double-effect.json --db conflict.sqlite3
python -m pytest -q
```

`contract` 和 `budget` 各自可在空库独立运行。`ticket` 根据契约副作用等级、首尝试状态、阈值、截止期与租户窗口发尝试许可。`receipt` 固定下游效果 ID 和提交状态，`result` 在受权尝试中归并，`report` 从效果回执重算决定。`cancel` 回收尚未完成的票据，重复取消不重复归还。所有例子均为合成数据，不调用真实网关或外部支付服务。

## 双执行器共享预算开工协议

`hedge_merge/budgets.py` 在原有票据模型之外，实现了一套落在三份**独立 sqlite 库**上的可持久推进协议，回放见 `tests/test_budget_escrow.py`：

- `center.db` 额度台：持有窗口容量、center 授权台账、托管批次、撤销与结算证据；
- `execA.db` / `execB.db` 两个执行器：各自持有本地授权台账、托管份额镜像和 `effect_receipts` 结束事实。

授权状态机只允许前进：`reserved → started → committed|failed`，或 `reserved → revoked`。关键规则：

- **有效授权守恒**：窗口内「总已开工（含已结算/失败的永久占座）+ 仍可开工」恒等于有效授权总数且不超过窗口容量，`window_accounting` 同时给出 `invariant_holds` / `start_invariant_holds` / `accounting_balances` 三个自检位。
- **已开工不可回收**：`revoke-center` / 撤销证据只对 `reserved` 生效；执行器离线或开工确认晚到，都不会让一份已开工许可被回收后再授予另一请求。开工确认丢失靠 `(grant_id, fence_token)` 幂等重传，不产生第二份授权。
- **中心模式**：执行器在开工点必须拿到额度台持久化的 `authorize-start` 围栏令牌；额度台离线时执行器只能得到 `need-center-authorization`，本地无法自行开工。
- **托管模式**：额度台先把可证明守恒的份额 `escrow-hold` 扣减给执行器，执行器离线时可用本地已拥有份额 `escrow-local-reserve/start` 继续开工；离线份额中心不得再授出，未开工席位经可验证撤销/`escrow-return` 才归还，重复归还不双退。
- **结束事实只来自执行器**：`finish` 复用 `results.receipt` 落真实回执，已开工失败按原费用规则结算且不释放席位；中心 `settle-center` 无法对未知票据或哈希不符的回执单方面记免费。
- **窗口隔离**：撤销、结算、旧取消确认都不跨窗口冲抵；一个请求收到最终提交后，旧执行器恢复也不能拿旧授权在新窗口开工，新窗口只能用自身容量。

协议动作均已接入命令行（如 `reserve-center`、`authorize-start`、`escrow-hold`、`finish`、`accounting` 等），每个动作在独立 `connect()` 事务内落库，函数返回后重开库即可读到持久状态。
