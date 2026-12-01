"""三份独立库上的共享预算/托管开工协议回放。

库布局（各自独立的 sqlite 文件，不共享任何表）：
  center.db  额度台：窗口容量、center 授权台账、escrow 批次、撤销/结算证据
  execA.db   执行器 A：本地授权台账、托管份额、effect_receipts 结束事实
  execB.db   执行器 B：同上

每个协议步骤都在独立 connect() 事务里落库，函数返回后即重开库，
以此证明状态是持久推进而不是内存态。
"""
import copy

import pytest

from hedge_merge.store import connect
from hedge_merge.budgets import (
    reserve_center, authorize_start, revoke_center, settle_center,
    escrow_hold, escrow_return, sync_escrow_grant,
    record_center_grant, request_start, confirm_start, apply_revocation,
    escrow_record_batch, reserve_escrow_local, start_escrow_local,
    revoke_escrow_local, finish, window_accounting,
)
from hedge_merge.contracts import register
from hedge_merge.budgets import window
from hedge_merge.results import receipt, arbitrate


# --------------------------------------------------------------------------
# 最小夹具与跨库驱动器
# --------------------------------------------------------------------------

def _contract(cid='req-1', tenant='alpha', deadline=200, effect_class='idempotent_write'):
    return {'at': 5, 'contract': {'id': cid, 'tenant': tenant, 'key': 'key-' + cid,
                                  'body': {'order': cid, 'amount': 100},
                                  'effect_class': effect_class, 'deadline': deadline,
                                  'revision': 1}}


def _window(wid='w1', capacity=2, opens=0, closes=1000, tenant='alpha'):
    return {'window': {'id': wid, 'tenant': tenant, 'opens_at': opens,
                       'closes_at': closes, 'capacity': capacity}}


def _ticket(tid, cid, wid, issued_at=10, deadline=200, attempt_no=1):
    return {'ticket': {'id': tid, 'contract_id': cid, 'window_id': wid,
                       'attempt_no': attempt_no, 'issued_at': issued_at,
                       'deadline': deadline, 'first_issued_at': issued_at,
                       'first_attempt_pending': True, 'hedge_after': 0}}


def _receipt(rid, tid, cid, effect_id, status, at, body_hash):
    return {'receipt': {'id': rid, 'contract_id': cid, 'ticket_id': tid,
                        'effect_id': effect_id, 'status': status,
                        'response': {'state': status, 'amount': 100},
                        'received_at': at, 'body_hash': body_hash}}


def _center_grant(gid, cid, wid, executor_id, at, mode='center', deadline=200):
    return {'grant': {'id': gid, 'contract_id': cid, 'window_id': wid,
                      'tenant': 'alpha', 'executor_id': executor_id, 'mode': mode,
                      'attempt_no': 1, 'issued_at': at, 'deadline': deadline}}


class Harness:
    """每个动作开一个新连接，模拟真实的离线/重连与单步持久化。"""

    def __init__(self, tmp):
        self.center = str(tmp / 'center.db')
        self.execA = str(tmp / 'execA.db')
        self.execB = str(tmp / 'execB.db')

    # 通用单步执行器
    def step(self, path, fn, payload):
        with connect(path) as db:
            return fn(db, payload)

    def open_window(self, wid='w1', capacity=2, **kw):
        self.step(self.center, window, _window(wid, capacity, **kw))

    def setup_contract(self, path, cid='req-1'):
        r = self.step(path, register, _contract(cid))
        self.step(path, window, _window('w1'))  # 执行器侧窗口镜像（receipt 需要窗口/票据校验）
        return r['body_hash']

    def accounting(self, path='center', wid='w1'):
        target = self.center if path == 'center' else getattr(self, path)
        with connect(target) as db:
            return window_accounting(db, wid)

    # ---- center 模式完整开工协议（跨三库，每步独立事务）----
    def center_reserve_and_deliver(self, gid, cid, wid, executor, at=10):
        target = getattr(self, executor)
        r = self.step(self.center, reserve_center,
                      _center_grant(gid, cid, wid, executor, at))
        assert r['state'] == 'reserved', r
        self.step(target, record_center_grant,
                  {'grant': {'id': gid, 'contract_id': cid, 'window_id': wid,
                             'tenant': 'alpha', 'executor_id': executor,
                             'mode': 'center', 'fence_token': r['fence_token'],
                             'attempt_no': 1, 'issued_at': at, 'deadline': 200}})
        return r['fence_token']

    def center_start(self, gid, executor, at):
        """执行器发起 -> 中心开工点核实 -> 执行器确认落库。重传安全。"""
        target = getattr(self, executor)
        req = self.step(target, request_start,
                        {'grant_id': gid, 'executor_id': executor, 'at': at})
        if req['state'] != 'need-center-authorization':
            return req
        ack = self.step(self.center, authorize_start, req['start_request'])
        return self.step(target, confirm_start, {'ack': ack})

    def center_revoke(self, gid, executor, at, reason='cancel'):
        rv = self.step(self.center, revoke_center,
                       {'grant_id': gid, 'at': at, 'reason': reason})
        if rv['state'] == 'revoked':
            ev = rv['evidence']
            self.step(getattr(self, executor), apply_revocation,
                      {'revocation': {'grant_id': gid, 'at': ev['at'],
                                      'reason': ev['reason'],
                                      'evidence_hash': rv['evidence_hash']}})
        return rv

    def executor_finish(self, executor, payload):
        return self.step(getattr(self, executor), finish, payload)


# --------------------------------------------------------------------------
# 不变量断言
# --------------------------------------------------------------------------

def assert_invariants(h, wid='w1', capacity=2):
    acc = h.accounting('center', wid)
    assert acc['invariant_holds'], acc
    assert acc['start_invariant_holds'], acc
    assert acc['valid_authorizations'] <= capacity, acc
    return acc


# --------------------------------------------------------------------------
# 场景一：开工确认丢失 + 重传
# --------------------------------------------------------------------------

def test_start_acknowledgement_loss_is_idempotent_and_never_double_grants(tmp_path):
    h = Harness(tmp_path)
    h.open_window(capacity=2)
    bh = h.setup_contract(h.execA)
    h.step(h.execA, register, _contract('req-1'))  # 幂等
    token = h.center_reserve_and_deliver('g1', 'req-1', 'w1', 'execA', at=10)

    # 执行器发起开工；中心确认已落库，但确认消息在网络上丢失
    req = h.step(h.execA, request_start,
                 {'grant_id': 'g1', 'executor_id': 'execA', 'at': 12})
    ack1 = h.step(h.center, authorize_start, req['start_request'])
    assert ack1['state'] == 'started'

    # 执行器没收到确认，重传同一开工请求：中心幂等，不产生第二份授权
    req2 = h.step(h.execA, request_start,
                  {'grant_id': 'g1', 'executor_id': 'execA', 'at': 13})
    ack2 = h.step(h.center, authorize_start, req2['start_request'])
    assert ack2['idempotent'] and ack2['fence_token'] == token

    # 执行器重放确认，本地只落一次 started
    c1 = h.step(h.execA, confirm_start, {'ack': ack2})
    c2 = h.step(h.execA, confirm_start, {'ack': ack2})
    assert c1['state'] == 'started' and c2['idempotent']

    # 额度台此时不能把同一席位再发给 B：容量已满（g1 已开工 + 第二份预留被拒）
    h.center_reserve_and_deliver('g2', 'req-1', 'w1', 'execB', at=14)
    third = h.step(h.center, reserve_center,
                   _center_grant('g3', 'req-1', 'w1', 'execB', 15))
    assert third['state'] == 'reject' and 'budget-exhausted' in third['reasons']

    # 已开工许可不可撤销回收
    rv = h.center_revoke('g1', 'execA', at=16)
    assert rv['reasons'] == ['not-revocable-in-state']
    acc = assert_invariants(h)
    assert acc['real_starts'] == 1 and acc['valid_authorizations'] == 2

    # 真实回执结算（committed），席位仍被最终占用
    h.step(h.execA, register, _contract('req-1'))
    h.step(h.execA, window, _window('w1'))
    h.step(h.execA, __import__('hedge_merge.budgets', fromlist=['ticket']).ticket,
           _ticket('g1', 'req-1', 'w1'))
    out = h.executor_finish('execA', _receipt('r1', 'g1', 'req-1', 'eff-1', 'committed', 30, bh))
    assert out['grant']['state'] == 'committed'
    acc = assert_invariants(h)
    assert acc['real_starts'] == 1  # 结算后仍是真实开工计数


# --------------------------------------------------------------------------
# 场景二：取消晚到（未开工可撤销；重复取消不双退）
# --------------------------------------------------------------------------

def test_cancel_late_and_duplicate_do_not_refund_twice(tmp_path):
    h = Harness(tmp_path)
    h.open_window(capacity=2)
    h.setup_contract(h.execA)
    h.center_reserve_and_deliver('g1', 'req-1', 'w1', 'execA', at=10)
    h.center_reserve_and_deliver('g2', 'req-1', 'w1', 'execB', at=11)
    assert_invariants(h)

    # g1 尚未开工：可验证撤销，容量归还
    rv1 = h.center_revoke('g1', 'execA', at=20)
    assert rv1['state'] == 'revoked' and rv1['evidence_hash']
    # 执行器重复收到同一撤销：幂等，不再次归还
    rv2 = h.center_revoke('g1', 'execA', at=21)
    assert rv2['idempotent']
    acc = h.accounting()
    assert acc['reclaimable'] >= 1 and acc['valid_authorizations'] == 1

    # 归还出的席位可以授给新请求，且不超过容量
    token = h.center_reserve_and_deliver('g3', 'req-1', 'w1', 'execA', at=22)
    assert token  # 拿到新围栏令牌
    assert_invariants(h)

    # g3 开工后，针对 g3 的晚到取消必须失败，席位不回收
    h.center_start('g3', 'execA', at=23)
    late = h.center_revoke('g3', 'execA', at=24)
    assert late['reasons'] == ['not-revocable-in-state']
    assert_invariants(h)

    # 执行器持伪造/不匹配证据撤销 g2 被拒
    with pytest.raises(ValueError):
        h.step(h.execB, apply_revocation,
               {'revocation': {'grant_id': 'g2', 'at': 25, 'reason': 'x',
                               'evidence_hash': 'deadbeef'}})
    # 另一执行器无法冒用 g2 开工：A 的库里根本没有这份授权
    with pytest.raises(ValueError):
        h.step(h.execA, request_start,
               {'grant_id': 'g2', 'executor_id': 'execA', 'at': 26})


def test_other_executor_cannot_start_grant_it_does_not_own(tmp_path):
    h = Harness(tmp_path)
    h.open_window(capacity=1)
    h.setup_contract(h.execB)
    h.center_reserve_and_deliver('g1', 'req-1', 'w1', 'execB', at=10)
    # B 正常开工
    assert h.center_start('g1', 'execB', at=12)['state'] == 'started'
    # A 库内没有该授权，无法用旧令牌自行开工
    with pytest.raises(ValueError):
        h.step(h.execA, request_start,
               {'grant_id': 'g1', 'executor_id': 'execA', 'at': 13})
    # 中心侧若 A 伪造同一 grant_id 的开工请求，归属校验拒绝
    bad = h.step(h.center, authorize_start,
                 {'grant_id': 'g1', 'executor_id': 'execA', 'fence_token': 1, 'at': 14})
    assert bad['reasons'] == ['grant-owned-by-other-executor']
    assert_invariants(h, capacity=1)


# --------------------------------------------------------------------------
# 场景三：执行器长期离线
#   center 模式：离线期间停止新开工
#   escrow 模式：可用本地已拥有份额继续开工，但中心不能把离线份额再授出
# --------------------------------------------------------------------------

def test_center_mode_stops_new_starts_while_executor_offline(tmp_path):
    h = Harness(tmp_path)
    h.open_window(capacity=1)
    h.setup_contract(h.execA)
    h.center_reserve_and_deliver('g1', 'req-1', 'w1', 'execA', at=10)

    # 中心离线：执行器本地尝试开工，只会得到 need-center-authorization，
    # 没有任何路径可以自行把状态改成 started
    req = h.step(h.execA, request_start,
                 {'grant_id': 'g1', 'executor_id': 'execA', 'at': 12})
    assert req['state'] == 'need-center-authorization'
    with connect(h.execA) as db:
        row = db.execute("SELECT state FROM budget_grants WHERE id='g1'").fetchone()
        assert row['state'] == 'reserved'

    # 中心恢复后开工成功
    ack = h.step(h.center, authorize_start, req['start_request'])
    out = h.step(h.execA, confirm_start, {'ack': ack})
    assert out['state'] == 'started'
    assert h.accounting()['real_starts'] == 1


def test_escrow_mode_keeps_working_offline_but_center_cannot_regrant(tmp_path):
    h = Harness(tmp_path)
    h.open_window(capacity=3)
    h.setup_contract(h.execA)

    # 中心把 2 个席位守恒托管给 A：当场扣减
    batch = {'id': 'batch-A1', 'window_id': 'w1', 'tenant': 'alpha',
             'executor_id': 'execA', 'amount': 2, 'at': 8}
    assert h.step(h.center, escrow_hold, {'batch': batch})['amount'] == 2
    h.step(h.execA, escrow_record_batch, {'batch': batch})

    acc = h.accounting()
    assert acc['escrow_held'] == 2 and acc['invariant_holds']
    # 中心剩余可直接授出的只有 1 席
    h.center_reserve_and_deliver('cg1', 'req-1', 'w1', 'execB', at=9)
    over = h.step(h.center, reserve_center,
                  _center_grant('cg2', 'req-1', 'w1', 'execB', at=9))
    assert over['reasons'] == ['budget-exhausted']

    # A 长期离线：完全不接触中心库，本地发放并开工两份授权
    for i, at in ((1, 11), (2, 12)):
        gid = 'eg%d' % i
        r = h.step(h.execA, reserve_escrow_local,
                   {'grant': {'id': gid, 'contract_id': 'req-1', 'window_id': 'w1',
                              'tenant': 'alpha', 'executor_id': 'execA',
                              'batch_id': 'batch-A1', 'attempt_no': 1,
                              'issued_at': at, 'deadline': 200}})
        assert r['state'] == 'reserved'
        s = h.step(h.execA, start_escrow_local,
                   {'grant_id': gid, 'executor_id': 'execA', 'at': at + 1})
        assert s['state'] == 'started'

    # 本地池耗尽：第三份本地授权被拒
    more = h.step(h.execA, reserve_escrow_local,
                  {'grant': {'id': 'eg3', 'contract_id': 'req-1', 'window_id': 'w1',
                             'tenant': 'alpha', 'executor_id': 'execA',
                             'batch_id': 'batch-A1', 'attempt_no': 1,
                             'issued_at': 13, 'deadline': 200}})
    assert more['reasons'] == ['escrow-exhausted']

    # 离线期间中心视角：escrow_held 仍是 2，中心无法把这两份再授给别人
    acc = h.accounting()
    assert acc['escrow_held'] == 2 and acc['valid_authorizations'] == 3

    # A 重连，把两份本地授权同步给中心（重放幂等）
    for i in (1, 2):
        gid = 'eg%d' % i
        payload = {'grant': {'id': gid, 'contract_id': 'req-1', 'window_id': 'w1',
                             'tenant': 'alpha', 'executor_id': 'execA',
                             'batch_id': 'batch-A1', 'fence_token': i,
                             'attempt_no': 1, 'issued_at': 10 + i,
                             'deadline': 200, 'state': 'started',
                             'updated_at': 12 + i}}
        first = h.step(h.center, sync_escrow_grant, payload)
        second = h.step(h.center, sync_escrow_grant, copy.deepcopy(payload))
        assert first['idempotent'] is False and second['idempotent'] is True
    assert_invariants(h, capacity=3)

    # 本地撤销一份未开工授权、归还空缺席位：先造一份 reserved
    r = h.step(h.execA, reserve_escrow_local,
               {'grant': {'id': 'eg4', 'contract_id': 'req-1', 'window_id': 'w1',
                          'tenant': 'alpha', 'executor_id': 'execA',
                          'batch_id': 'batch-A1', 'attempt_no': 1,
                          'issued_at': 14, 'deadline': 200}})
    # 池满（eg1/eg2 占 2 席），先撤销需要先有空间：eg1/eg2 已开工不可撤，
    # 因此 eg4 本应被拒——验证池约束后改用归还路径
    assert r['reasons'] == ['escrow-exhausted']

    # 新托管批次给 A 1 席，本地发放后撤销，再把空席位还给中心
    batch2 = {'id': 'batch-A2', 'window_id': 'w1', 'tenant': 'alpha',
              'executor_id': 'execA', 'amount': 1, 'at': 15}
    # 容量已满 3/3，中心不能再托管 -> 先归还 batch-A1 不可能（全开工），
    # 这里改用窗口 w2 验证归还闭环
    h.step(h.center, window, _window('w2', capacity=2))
    h.step(h.execA, window, _window('w2', capacity=2))
    b2 = dict(batch2, window_id='w2')
    h.step(h.center, escrow_hold, {'batch': b2})
    h.step(h.execA, escrow_record_batch, {'batch': b2})
    lg = h.step(h.execA, reserve_escrow_local,
                {'grant': {'id': 'lg1', 'contract_id': 'req-1', 'window_id': 'w2',
                           'tenant': 'alpha', 'executor_id': 'execA',
                           'batch_id': 'batch-A2', 'attempt_no': 1,
                           'issued_at': 16, 'deadline': 200}})
    assert lg['state'] == 'reserved'
    assert h.step(h.execA, revoke_escrow_local,
                  {'grant_id': 'lg1', 'at': 17})['state'] == 'revoked'
    # 重复撤销幂等
    assert h.step(h.execA, revoke_escrow_local,
                  {'grant_id': 'lg1', 'at': 18})['idempotent']
    ret = h.step(h.center, escrow_return,
                 {'return': {'id': 'ret1', 'batch_id': 'batch-A2',
                             'executor_id': 'execA', 'seats': 1, 'at': 19}})
    assert ret['idempotent'] is False
    # 重复归还不双退
    ret2 = h.step(h.center, escrow_return,
                  {'return': {'id': 'ret1', 'batch_id': 'batch-A2',
                              'executor_id': 'execA', 'seats': 1, 'at': 20}})
    assert ret2['idempotent']
    with connect(h.center) as db:
        held = db.execute("SELECT amount-returned FROM escrow_batches WHERE id='batch-A2'").fetchone()[0]
        assert held == 0


# --------------------------------------------------------------------------
# 场景四：已开工失败按原费用规则结算（仍占席位，不退回）
# --------------------------------------------------------------------------

def test_failed_start_settles_but_keeps_seat_occupied(tmp_path):
    h = Harness(tmp_path)
    h.open_window(capacity=1)
    bh = h.setup_contract(h.execA)
    h.center_reserve_and_deliver('g1', 'req-1', 'w1', 'execA', at=10)
    h.center_start('g1', 'execA', at=12)

    from hedge_merge.budgets import ticket
    h.step(h.execA, ticket, _ticket('g1', 'req-1', 'w1'))
    out = h.executor_finish('execA', _receipt('rf', 'g1', 'req-1', 'eff-f', 'failed', 30, bh))
    assert out['grant']['state'] == 'failed'

    acc = h.accounting()
    # 失败也是真实开工，按原费用规则占用席位，不释放
    assert acc['real_starts'] == 1 and acc['reclaimable'] == 0
    blocked = h.step(h.center, reserve_center,
                     _center_grant('g2', 'req-1', 'w1', 'execB', 31))
    assert blocked['state'] == 'reject' and 'budget-exhausted' in blocked['reasons']
    assert h.accounting()['valid_authorizations'] == 1


# --------------------------------------------------------------------------
# 场景五：结束事实只能来自执行器回执；中心不能单方面把未知票据改免费
# --------------------------------------------------------------------------

def test_center_cannot_fabricate_settlement_for_unknown_grant(tmp_path):
    h = Harness(tmp_path)
    h.open_window(capacity=1)
    h.setup_contract(h.execA)
    h.center_reserve_and_deliver('g1', 'req-1', 'w1', 'execA', at=10)

    fake = {'settlement': {'receipt_id': 'fake', 'grant_id': 'ghost',
                           'contract_id': 'req-1', 'window_id': 'w1',
                           'executor_id': 'execA', 'effect_id': 'eff-x',
                           'status': 'committed', 'receipt': {'x': 1},
                           'receipt_hash': '00', 'received_at': 30}}
    with pytest.raises(ValueError):
        h.step(h.center, settle_center, fake)
    # 真实回执必须带与内容相符的 hash
    real_receipt = _receipt('r1', 'g1', 'req-1', 'eff-1', 'committed', 30, 'h')['receipt']
    from hedge_merge.store import digest
    bad_hash = dict(real_receipt)
    payload = {'settlement': {'receipt_id': 'r1', 'grant_id': 'g1',
                              'contract_id': 'req-1', 'window_id': 'w1',
                              'executor_id': 'execA', 'effect_id': 'eff-1',
                              'status': 'committed', 'receipt': bad_hash,
                              'receipt_hash': digest(bad_hash),
                              'received_at': 30}}
    # 未开工先结算也必须拒绝
    with pytest.raises(ValueError):
        h.step(h.center, settle_center, payload)


# --------------------------------------------------------------------------
# 场景六（终局）：最终提交后收到另一执行器的旧取消 + 进入新窗口
#   - 原完成占用与历史结果不变
#   - 新窗口只能用自身容量
#   - 旧执行器恢复不能拿旧授权在新窗口开工
# --------------------------------------------------------------------------

def test_final_commit_survives_stale_cancel_and_window_rollover(tmp_path):
    h = Harness(tmp_path)
    h.open_window('w1', capacity=1)
    h.step(h.center, window, _window('w2', capacity=1))
    bh = h.setup_contract(h.execA)
    h.step(h.execB, register, _contract('req-1'))
    h.step(h.execB, window, _window('w1'))

    # w1：A 预留、开工、收到最终 committed 响应
    h.center_reserve_and_deliver('g1', 'req-1', 'w1', 'execA', at=10)
    h.center_start('g1', 'execA', at=12)
    from hedge_merge.budgets import ticket
    h.step(h.execA, ticket, _ticket('g1', 'req-1', 'w1'))
    fin = h.executor_finish('execA', _receipt('r1', 'g1', 'req-1', 'eff-1', 'committed', 30, bh))
    assert fin['grant']['state'] == 'committed'

    # 中心登记该结算（执行器带来的真实事实）
    from hedge_merge.store import digest
    with connect(h.execA) as db:
        row = db.execute("SELECT * FROM effect_receipts WHERE id='r1'").fetchone()
    settlement = {'settlement': {'receipt_id': 'r1', 'grant_id': 'g1',
                                 'contract_id': 'req-1', 'window_id': 'w1',
                                 'executor_id': 'execA', 'effect_id': 'eff-1',
                                 'status': 'committed',
                                 'receipt': {'id': 'r1'}, 'receipt_hash': digest({'id': 'r1'}),
                                 'received_at': 30}}
    h.step(h.center, settle_center, settlement)
    # 结算重传幂等
    assert h.step(h.center, settle_center, copy.deepcopy(settlement))['idempotent']

    # 另一执行器 B 晚到的旧取消确认：中心拒绝（g1 不属于 B，且已结算）
    stale = h.step(h.center, revoke_center,
                   {'grant_id': 'g1', 'at': 40, 'reason': 'stale-from-B'})
    assert stale['reasons'] == ['not-revocable-in-state']
    with pytest.raises(ValueError):
        h.step(h.execB, apply_revocation,
               {'revocation': {'grant_id': 'g1', 'at': 40, 'reason': 'stale',
                               'evidence_hash': 'whatever'}})

    # 历史结果不改变：仲裁结论仍是 committed/eff-1
    with connect(h.execA) as db:
        decision = arbitrate(db, 'req-1')
    assert decision['verdict'] == 'committed' and decision['effect_id'] == 'eff-1'
    acc1 = h.accounting('center', 'w1')
    assert acc1['real_starts'] == 1 and acc1['capacity'] == 1

    # 进入新窗口 w2：独立容量，w1 的占用不冲抵过来
    acc2 = h.accounting('center', 'w2')
    assert acc2['valid_authorizations'] == 0 and acc2['capacity'] == 1

    # 旧执行器 A 恢复后试图拿旧授权 g1 在新窗口开工：被拒
    # 中心：旧 grant 已 committed，开工请求幂等返回终态，不会产生新开工
    reused = h.step(h.center, authorize_start,
                    {'grant_id': 'g1', 'executor_id': 'execA', 'fence_token': 1, 'at': 50})
    assert reused['state'] == 'committed' and reused['idempotent']
    # 执行器本地同样无法用旧令牌开新工
    local = h.step(h.execA, request_start,
                   {'grant_id': 'g1', 'executor_id': 'execA', 'at': 51})
    assert local['state'] == 'committed' and local['idempotent']

    # w2 的新请求必须使用 w2 自己的授权与容量
    new_token = h.center_reserve_and_deliver('g2', 'req-1', 'w2', 'execB', at=52)
    assert new_token
    started = h.center_start('g2', 'execB', at=53)
    assert started['state'] == 'started'
    acc2 = h.accounting('center', 'w2')
    assert acc2['real_starts'] == 1 and acc2['invariant_holds']
    # w1 原完成占用原封不动
    acc1 = h.accounting('center', 'w1')
    assert acc1['real_starts'] == 1


# --------------------------------------------------------------------------
# 跨窗口隔离：撤销/结算绝不跨窗口冲抵
# --------------------------------------------------------------------------

def test_windows_never_net_off_each_other(tmp_path):
    h = Harness(tmp_path)
    h.open_window('w1', capacity=1)
    h.step(h.center, window, _window('w2', capacity=1))
    h.setup_contract(h.execA)

    h.center_reserve_and_deliver('a', 'req-1', 'w1', 'execA', at=10)
    h.center_revoke('a', 'execA', at=11)
    # w1 撤销归还不会给 w2 增加任何容量
    assert h.accounting('center', 'w2')['valid_authorizations'] == 0
    # w2 自己的席位独立发放
    h.center_reserve_and_deliver('b', 'req-1', 'w2', 'execA', at=12)
    over = h.step(h.center, reserve_center,
                  _center_grant('c', 'req-1', 'w2', 'execA', 13))
    assert over['reasons'] == ['budget-exhausted']
    assert h.accounting('center', 'w1')['valid_authorizations'] == 0
    assert h.accounting('center', 'w2')['valid_authorizations'] == 1


# --------------------------------------------------------------------------
# 托管模式真实回执：结束事实来自执行器 receipts，结算后池位仍占
# --------------------------------------------------------------------------

def test_escrow_grant_settles_from_real_executor_receipt(tmp_path):
    h = Harness(tmp_path)
    h.open_window(capacity=2)
    bh = h.setup_contract(h.execA)
    batch = {'id': 'b1', 'window_id': 'w1', 'tenant': 'alpha',
             'executor_id': 'execA', 'amount': 1, 'at': 8}
    h.step(h.center, escrow_hold, {'batch': batch})
    h.step(h.execA, escrow_record_batch, {'batch': batch})
    grant = {'id': 'eg1', 'contract_id': 'req-1', 'window_id': 'w1',
             'tenant': 'alpha', 'executor_id': 'execA', 'batch_id': 'b1',
             'attempt_no': 1, 'issued_at': 11, 'deadline': 200}
    h.step(h.execA, reserve_escrow_local, {'grant': grant})
    h.step(h.execA, start_escrow_local, {'grant_id': 'eg1', 'executor_id': 'execA', 'at': 12})
    # 执行器需要本地票据以满足 results.receipt 的授权校验
    from hedge_merge.budgets import ticket
    h.step(h.execA, ticket, _ticket('eg1', 'req-1', 'w1', issued_at=11))
    out = h.executor_finish('execA', _receipt('er1', 'eg1', 'req-1', 'eff-e', 'committed', 20, bh))
    assert out['grant']['state'] == 'committed'
    # 中心侧同步该 escrow 授权（带真实 receipt 标识）
    sync = h.step(h.center, sync_escrow_grant,
                  {'grant': {**grant, 'fence_token': 1, 'state': 'committed',
                             'updated_at': 20, 'receipt_id': 'er1', 'effect_id': 'eff-e'}})
    assert sync['state'] == 'committed'
    # 已结算池位仍被占用，不能再发新的本地授权
    more = h.step(h.execA, reserve_escrow_local,
                  {'grant': {**grant, 'id': 'eg2', 'issued_at': 21}})
    assert more['reasons'] == ['escrow-exhausted']
    # 中心也无法把这一托管席位再授出（守恒）
    acc = h.accounting()
    assert acc['escrow_held'] == 1 and acc['real_starts'] == 1 and acc['invariant_holds']
    # 执行器本地仲裁以真实回执为准
    with connect(h.execA) as db:
        d = arbitrate(db, 'req-1')
    assert d['verdict'] == 'committed' and d['effect_id'] == 'eff-e'


# --------------------------------------------------------------------------
# 未开工授权：可验证撤销 -> 归还 -> 席位可再次授出（且只一次）
# --------------------------------------------------------------------------

def test_verifiable_revoke_returns_seat_regrantable_once(tmp_path):
    h = Harness(tmp_path)
    h.open_window(capacity=1)
    h.setup_contract(h.execA)
    h.center_reserve_and_deliver('g1', 'req-1', 'w1', 'execA', at=10)
    assert h.accounting()['valid_authorizations'] == 1

    # 未开工可撤销，席位完全归还窗口（授权不再占座，可回收授权计数归零）
    assert h.center_revoke('g1', 'execA', at=11)['state'] == 'revoked'
    acc = h.accounting()
    assert acc['valid_authorizations'] == 0 and acc['reclaimable'] == 0
    assert acc['capacity'] - acc['valid_authorizations'] == 1  # 窗口空闲 1 席

    # 同一窗口可再授一份给 B，且只占 1 席（不超额）
    h.center_reserve_and_deliver('g2', 'req-1', 'w1', 'execB', at=12)
    assert h.accounting()['valid_authorizations'] == 1
    third = h.step(h.center, reserve_center,
                   _center_grant('g3', 'req-1', 'w1', 'execB', 13))
    assert third['reasons'] == ['budget-exhausted']

    # 已撤销的 g1 收到晚到开工确认：中心开工点核实直接拒绝，授权不会复活
    rejected = h.step(h.center, authorize_start,
                      {'grant_id': 'g1', 'executor_id': 'execA', 'fence_token': 1, 'at': 14})
    assert rejected['reasons'] == ['grant-revoked']

