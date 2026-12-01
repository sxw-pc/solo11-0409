"""Semantic compensation against an independent local target.

The scenarios follow the three-step timeline from the task:

  1. the request's own effect writes value 1;
  2. a competing late effect adds its own effect, taking the value to 2;
  3. a legitimate later request writes value 3.

A compensation may only cancel the excess in step 2.  It must keep step 1 (the
effect behind the final response) and must never erase step 3.  For a counter
that means subtracting exactly the excess increment; for a versioned field the
restore is conditioned on the version the excess produced, so a later write
makes it refuse rather than overwrite.  Debt stays visible until the target
proves the compensation landed.
"""
import json
from pathlib import Path

import pytest

from hedge_merge.__main__ import run
from hedge_merge.store import connect

ROOT = Path(__file__).parents[1]


class Env:
    """A hedge database and an independent target database on disk."""

    def __init__(self, tmp_path):
        self.db = tmp_path / 'hedge.db'
        self.target = tmp_path / 'target.db'
        self.body_hash = None

    def hedge(self, action, fixture, target=True):
        return run(str(self.db), action, fixture, str(self.target) if target else None)

    def object(self, ref, kind, value, version=0):
        return self.hedge('target-object', {'object': {'ref': ref, 'kind': kind,
                                                       'value': value, 'version': version}})

    def state(self, ref):
        return self.hedge('target-state', {'ref': ref})['object']

    def write(self, commit_id, ref, value, base_version, contract_id='req-other', at=50):
        return self.hedge('target', {'commit': {'commit_id': commit_id, 'contract_id': contract_id,
                                                'object_ref': ref, 'kind': 'effect',
                                                'effect_id': commit_id,
                                                'intent': {'op': 'assign', 'value': value,
                                                           'base_version': base_version},
                                                'applied_at': at}})


def contract(effect_class='idempotent_write', cid='req-1', key='pay-order-1'):
    return {'at': 10, 'contract': {'id': cid, 'tenant': 'alpha', 'key': key,
                                   'body': {'order': 'o1', 'amount': 100},
                                   'effect_class': effect_class, 'deadline': 80, 'revision': 1}}


def window(capacity=2):
    return {'window': {'id': 'window-1', 'tenant': 'alpha', 'opens_at': 0,
                       'closes_at': 100, 'capacity': capacity}}


def ticket(no, cid='req-1', tid=None):
    return {'ticket': {'id': tid or f't-{no}', 'contract_id': cid, 'window_id': 'window-1',
                       'attempt_no': no, 'issued_at': 10 + 25 * (no - 1), 'deadline': 80,
                       'first_issued_at': 10, 'first_attempt_pending': True, 'hedge_after': 20}}


def receipt(rid, tid, eid, obj, value, at, op='increment', delta=1, base_version=None):
    intent = {'op': 'increment', 'delta': delta} if op == 'increment' else \
        {'op': 'assign', 'value': value, 'base_version': base_version}
    return {'receipt': {'id': rid, 'contract_id': 'req-1', 'ticket_id': tid,
                        'effect_id': eid, 'status': 'committed', 'received_at': at,
                        'response': {'state': 'committed', 'value': value},
                        'object_ref': obj, 'intent': intent}}


def open_contract(env, capacity=2, effect_class='idempotent_write'):
    r = env.hedge('contract', contract(effect_class))
    env.body_hash = r['body_hash']
    env.hedge('budget', window(capacity))
    env.hedge('ticket', ticket(1))
    env.hedge('ticket', ticket(2))
    return r


def send(env, body):
    body['receipt']['body_hash'] = env.body_hash
    return env.hedge('receipt', body)


def report(env, cid='req-1'):
    return env.hedge('report', {'contract_id': cid})


def compensation(env, cid='req-1'):
    return {c['receipt_id']: c for c in report(env, cid)['compensation']}


# ---------------------------------------------------------------------------
# counter: step 1 -> 2, excess is step 2 only; later legitimate increment stays
# -------------------------------------------------------------------------
def test_counter_compensation_removes_only_the_excess_increment(tmp_path):
    env = Env(tmp_path)
    open_contract(env)
    env.object('account', 'counter', 0)
    # Step 1: the final response's own effect, 0 -> 1.
    send(env, receipt('r1', 't-1', 'effect-final', 'account', 1, 40))
    assert env.hedge('result', {'contract_id': 'req-1'})['effect_id'] == 'effect-final'
    # Step 2: late distinct effect, 1 -> 2 (must be undone).
    send(env, receipt('r2', 't-2', 'effect-excess', 'account', 2, 45))
    assert env.state('account')['value'] == 2
    # Step 3: a legitimate later request, 2 -> 3 (must survive).
    env.hedge('target', {'commit': {'commit_id': 'legit-1', 'contract_id': 'req-99',
                                    'object_ref': 'account', 'kind': 'effect', 'effect_id': 'legit-1',
                                    'intent': {'op': 'increment', 'delta': 1}, 'applied_at': 50}})
    assert env.state('account')['value'] == 3

    c = compensation(env)['r2']
    assert c['debt_units'] == 1 and not c['settled']

    applied = env.hedge('compensate', {'receipt_id': 'r2', 'at': 60})
    assert applied['state'] == 'applied'
    # Exactly the excess unit is removed; step 1 and step 3 remain.
    assert env.state('account')['value'] == 2
    # Commit order: final(+1), excess(+1), legit(+1), compensation(-1) => v4.
    assert env.state('account')['version'] == 4

    c = compensation(env)['r2']
    assert c['settled'] and c['debt_units'] == 0 and c['debt'] == []
    assert c['preserved_effect_id'] == 'effect-final'
    assert c['commit_order'] == {'excess_effect_id': 'effect-excess', 'excess_seq': 2,
                                 'preserved_effect_id': 'effect-final', 'preserved_seq': 1}
    assert c['target_confirmed']


def test_counter_repeated_compensation_does_not_double_deduct(tmp_path):
    env = Env(tmp_path)
    open_contract(env)
    env.object('account', 'counter', 0)
    send(env, receipt('r1', 't-1', 'effect-final', 'account', 1, 40))
    env.hedge('result', {'contract_id': 'req-1'})
    send(env, receipt('r2', 't-2', 'effect-excess', 'account', 2, 45))
    first = env.hedge('compensate', {'receipt_id': 'r2', 'at': 60})
    assert first['incremented_target']
    value_after_first = env.state('account')['value']
    again = env.hedge('compensate', {'receipt_id': 'r2', 'at': 61})
    assert again['idempotent'] and not again['incremented_target']
    assert env.state('account')['value'] == value_after_first
    with connect(str(env.target)) as t:
        comps = [dict(r) for r in t.execute(
            "SELECT * FROM target_commits WHERE kind='compensation' AND compensates_effect_id='effect-excess'")]
    assert len(comps) == 1


# ---------------------------------------------------------------------------
# field: 1 -> 2 excess, then a legitimate request takes it to 3
# -------------------------------------------------------------------------------
def test_field_compensation_conditioned_on_version_preserves_later_write(tmp_path):
    env = Env(tmp_path)
    open_contract(env)
    env.object('order-status', 'field', 1, version=1)
    # Step 1: final response effect, 1 -> 2 at version 1.
    send(env, receipt('r1', 't-1', 'effect-final', 'order-status', 2, 40,
                      op='assign', base_version=1))
    env.hedge('result', {'contract_id': 'req-1'})
    assert env.state('order-status')['value'] == 2
    # Step 2: the late distinct effect is a second 1 -> 2 assignment at version 1.
    send(env, receipt('r2', 't-2', 'effect-excess', 'order-status', 2, 45,
                      op='assign', base_version=1))
    assert env.state('order-status') == {'ref': 'order-status', 'kind': 'field',
                                         'value': 2, 'version': 3}
    # Step 3: a legitimate request assigns 3 at the current version.
    env.write('legit-1', 'order-status', 3, base_version=3)
    assert env.state('order-status')['value'] == 3

    c = compensation(env)['r2']
    assert c['debt_units'] == 1 and not c['settled']
    result = env.hedge('compensate', {'receipt_id': 'r2', 'at': 60})
    # The restore was conditioned on the version the excess produced; the later
    # legitimate write advanced past it, so the inverse refuses instead of
    # clobbering step 3.
    assert result['state'] == 'blocked'
    assert result['target']['reason'] == 'stale-base-version'
    assert result['target']['observed_version'] == 4
    assert env.state('order-status')['value'] == 3

    c = compensation(env)['r2']
    assert c['settled'] is False and c['debt_units'] == 1
    assert 'uncompensated-excess-effect' in c['debt']
    assert 'stale-base-version' in c['debt']
    assert not c['target_confirmed']
    assert c['target_state']['value'] == 3


def test_field_compensation_restores_when_no_later_write(tmp_path):
    env = Env(tmp_path)
    open_contract(env)
    env.object('order-status', 'field', 1, version=1)
    send(env, receipt('r1', 't-1', 'effect-final', 'order-status', 3, 40,
                      op='assign', base_version=1))
    env.hedge('result', {'contract_id': 'req-1'})
    assert env.state('order-status')['value'] == 3
    # Late excess assignment goes 3 -> 2; its inverse is 2 -> 3 at its version.
    send(env, receipt('r2', 't-2', 'effect-excess', 'order-status', 2, 45,
                      op='assign', base_version=2))
    assert env.state('order-status')['value'] == 2
    result = env.hedge('compensate', {'receipt_id': 'r2', 'at': 60})
    assert result['state'] == 'applied'
    # The excess assignment is undone, leaving exactly the final response's value.
    assert env.state('order-status')['value'] == 3
    c = compensation(env)['r2']
    assert c['settled'] and c['debt_units'] == 0 and c['debt'] == []


# ---------------------------------------------------------------------------
# lost confirmation, partial failure and restart
# ---------------------------------------------------------------------------------
def test_lost_confirmation_reports_debt_then_confirms_from_target(tmp_path):
    env = Env(tmp_path)
    open_contract(env)
    env.object('account', 'counter', 0)
    send(env, receipt('r1', 't-1', 'effect-final', 'account', 1, 40))
    env.hedge('result', {'contract_id': 'req-1'})
    send(env, receipt('r2', 't-2', 'effect-excess', 'account', 2, 45))
    assert env.state('account')['value'] == 2

    # The compensation only reaches the local target; its confirmation is lost
    # on the way back to the hedge ledger.
    env.hedge('target', {'commit': {'commit_id': 'compensate-effect:effect-excess',
                                    'contract_id': 'req-1', 'object_ref': 'account',
                                    'kind': 'compensation', 'effect_id': 'effect-excess',
                                    'compensates_effect_id': 'effect-excess',
                                    'intent': {'op': 'increment', 'delta': -1}, 'applied_at': 60}})
    with connect(str(env.db)) as db:
        db.execute("UPDATE compensation_ledger SET state='unconfirmed' WHERE incident_receipt_id='r2'")
    assert env.state('account')['value'] == 1

    # The report sees the compensation in the target and settles the debt.
    c = compensation(env)['r2']
    assert c['settled'] and c['target_confirmed'] and c['debt_units'] == 0

    # Advancing again confirms without deducting a second time.
    result = env.hedge('compensate', {'receipt_id': 'r2', 'at': 61})
    assert result['state'] == 'applied' and result['idempotent']
    assert not result['incremented_target']
    assert env.state('account')['value'] == 1


def test_ledger_claim_without_target_commit_is_not_settlement(tmp_path):
    env = Env(tmp_path)
    open_contract(env)
    env.object('account', 'counter', 0)
    send(env, receipt('r1', 't-1', 'effect-final', 'account', 1, 40))
    env.hedge('result', {'contract_id': 'req-1'})
    send(env, receipt('r2', 't-2', 'effect-excess', 'account', 2, 45))
    # Mark the hedge ledger "applied" as if the confirmation were assumed.
    with connect(str(env.db)) as db:
        db.execute("UPDATE compensation_ledger SET state='applied' WHERE incident_receipt_id='r2'")
    assert env.state('account')['value'] == 2
    c = compensation(env)['r2']
    # The target has no compensation commit, so the excess debt remains.
    assert not c['settled'] and c['debt_units'] == 1
    assert 'uncompensated-excess-effect' in c['debt']


def test_partial_failure_is_visible_debt_not_success(tmp_path):
    env = Env(tmp_path)
    open_contract(env)
    env.object('account', 'counter', 0)
    send(env, receipt('r1', 't-1', 'effect-final', 'account', 1, 40))
    env.hedge('result', {'contract_id': 'req-1'})
    # The late effect increments by two; the counter can only bear one.
    send(env, receipt('r2', 't-2', 'effect-excess', 'account', 3, 45, delta=2))
    assert env.state('account')['value'] == 3
    # Roll the local target back to 1: a full two-unit inverse would now take
    # the counter negative and would also eat the preserved step-1 unit.
    with connect(str(env.target)) as t:
        t.execute("UPDATE target_objects SET value=1 WHERE ref='account'")
    result = env.hedge('compensate', {'receipt_id': 'r2', 'at': 60})
    assert result['state'] == 'blocked'
    assert result['target']['reason'] == 'counter-would-go-negative'
    assert env.state('account')['value'] == 1
    c = compensation(env)['r2']
    # The excess is reported as debt; no phantom success is recorded.
    assert c['debt_units'] == 1 and not c['settled']
    assert 'uncompensated-excess-effect' in c['debt']
    assert 'counter-would-go-negative' in c['debt']


def test_field_excess_over_later_legitimate_value_is_preserved(tmp_path):
    """The 1 -> 2 -> 3 timeline for a field: restore must not undo 3."""
    env = Env(tmp_path)
    open_contract(env)
    env.object('balance', 'field', 1, version=1)
    send(env, receipt('r1', 't-1', 'effect-final', 'balance', 2, 40,
                      op='assign', base_version=1))
    env.hedge('result', {'contract_id': 'req-1'})
    send(env, receipt('r2', 't-2', 'effect-excess', 'balance', 2, 45,
                      op='assign', base_version=1))
    assert env.state('balance') == {'ref': 'balance', 'kind': 'field',
                                    'value': 2, 'version': 3}
    # Step 3: a genuine later request builds on the excess' value, 2 -> 3.
    env.write('legit-1', 'balance', 3, base_version=3)
    assert env.state('balance')['value'] == 3
    result = env.hedge('compensate', {'receipt_id': 'r2', 'at': 60})
    assert result['state'] == 'blocked'
    assert result['target']['reason'] == 'stale-base-version'
    assert env.state('balance')['value'] == 3
    c = compensation(env)['r2']
    assert not c['settled'] and c['debt_units'] == 1
    assert 'uncompensated-excess-effect' in c['debt']


def test_field_compensation_is_noop_when_excess_was_redundant(tmp_path):
    env = Env(tmp_path)
    open_contract(env)
    env.object('status', 'field', 1, version=1)
    send(env, receipt('r1', 't-1', 'effect-final', 'status', 1, 40,
                      op='assign', base_version=1))
    env.hedge('result', {'contract_id': 'req-1'})
    # Late excess assigns the same value again: a fact, but no extra change.
    send(env, receipt('r2', 't-2', 'effect-excess', 'status', 1, 45,
                      op='assign', base_version=2))
    assert env.state('status')['value'] == 1
    result = env.hedge('compensate', {'receipt_id': 'r2', 'at': 60})
    assert result['state'] == 'applied'
    assert env.state('status') == {'ref': 'status', 'kind': 'field',
                                   'value': 1, 'version': 3}
    assert compensation(env)['r2']['settled']


def test_restart_keeps_settled_debt_closed_and_new_write_uncovered(tmp_path):
    env = Env(tmp_path)
    open_contract(env)
    env.object('final-ledger', 'counter', 0)
    env.object('order-status', 'field', 1, version=1)
    send(env, receipt('r1', 't-1', 'effect-final', 'final-ledger', 1, 40))
    env.hedge('result', {'contract_id': 'req-1'})
    original = report(env)
    assert original['decision']['response'] == {'state': 'committed', 'value': 1}
    # Late excess 1 -> 2, compensated; then a new legitimate write 2 -> 3.
    send(env, receipt('r2', 't-2', 'effect-excess', 'order-status', 2, 45,
                      op='assign', base_version=1))
    assert env.hedge('compensate', {'receipt_id': 'r2', 'at': 50})['state'] == 'applied'
    assert env.state('order-status')['value'] == 1
    env.write('legit-1', 'order-status', 3, base_version=2)
    assert env.state('order-status')['value'] == 3

    # Everything is read from fresh connections: this is a process restart.
    c = compensation(env)['r2']
    assert c['settled'] and c['debt_units'] == 0 and c['debt'] == []
    assert report(env)['decision']['response'] == {'state': 'committed', 'value': 1}

    # Replaying the original settled compensation must not reach into the new
    # write, and a retransmitted late receipt must not reopen the incident.
    retry = env.hedge('compensate', {'receipt_id': 'r2', 'at': 70})
    assert retry['idempotent'] and not retry['incremented_target']
    assert env.state('order-status')['value'] == 3
    replay = receipt('r3', 't-2', 'effect-excess', 'order-status', 2, 80,
                     op='assign', base_version=1)
    replay['receipt']['body_hash'] = env.body_hash
    assert send(env, replay)['idempotent']
    rep = report(env)
    assert len(rep['late_effect_incidents']) == 1
    assert compensation(env)['r2']['settled']
    assert rep['decision']['response'] == {'state': 'committed', 'value': 1}
    assert env.state('order-status')['value'] == 3


def test_report_recomputes_debt_from_target_not_incident_state(tmp_path):
    env = Env(tmp_path)
    open_contract(env)
    env.object('account', 'counter', 0)
    send(env, receipt('r1', 't-1', 'effect-final', 'account', 1, 40))
    env.hedge('result', {'contract_id': 'req-1'})
    send(env, receipt('r2', 't-2', 'effect-excess', 'account', 2, 45))
    # Tamper the ledger to claim success without touching the target.
    with connect(str(env.db)) as db:
        db.execute("UPDATE compensation_ledger SET state='applied', debt='[]' WHERE incident_receipt_id='r2'")
    c = compensation(env)['r2']
    assert c['ledger_state'] == 'applied'
    assert not c['settled'] and c['debt_units'] == 1
    assert 'uncompensated-excess-effect' in c['debt']
