import json

from .store import canonical, event
from .target import apply_target_commit


def _commit_record(db, contract_id, effect_id, object_ref, kind, intent, before, after, commit_id, seq, at, receipt_id):
    db.execute(
        'INSERT OR REPLACE INTO effect_commits VALUES (?,?,?,?,?,?,?,?,?,?,?)',
        (effect_id, contract_id, receipt_id, object_ref, kind, canonical(intent),
         canonical(before), canonical(after), commit_id, seq, at))


def _apply_effect(db, target_db, r):
    """Apply one downstream committed effect to the independent local target.

    Without a target (legacy callers) the effect is only recorded in the hedge
    ledger.  With a target, the effect commit carries its intent, the observed
    before state, the resulting after state and its target commit sequence.
    """
    if target_db is None or not r.get('object_ref'):
        return {'status': 'skipped', 'reason': 'no-local-target'}
    obj = target_db.execute('SELECT * FROM target_objects WHERE ref=?', (r['object_ref'],)).fetchone()
    if not obj:
        return {'status': 'rejected', 'reason': 'unknown-target-object'}
    intent = r.get('intent')
    if intent is None:
        if obj['kind'] == 'counter':
            intent = {'op': 'increment', 'delta': int(r.get('delta', 1))}
        else:
            return {'status': 'rejected', 'reason': 'missing-assignment-intent'}
    commit_id = r.get('commit_id') or 'effect:' + r['effect_id']
    commit = {'commit_id': commit_id, 'contract_id': r['contract_id'],
              'object_ref': r['object_ref'], 'kind': 'effect',
              'intent': intent, 'effect_id': r['effect_id'],
              'applied_at': r['received_at']}
    applied = apply_target_commit(target_db, commit)
    if applied['status'] in ('applied', 'idempotent'):
        if not db.execute('SELECT 1 FROM effect_commits WHERE effect_id=?', (r['effect_id'],)).fetchone():
            _commit_record(db, r['contract_id'], r['effect_id'], r['object_ref'], obj['kind'],
                           intent, applied['before'], applied['after'], commit_id,
                           applied['seq'], r['received_at'], r['id'])
        event(db, 'effect-applied', r['effect_id'], r, 'applied',
              {'object_ref': r['object_ref'], 'before': applied['before'],
               'after': applied['after'], 'target_seq': applied['seq'], 'commit_id': commit_id})
    else:
        event(db, 'effect-apply-reject', r['effect_id'], r, 'rejected', applied)
    return applied


def _plan_compensation(db, r, final):
    """Record a compensation plan after a late distinct committed effect.

    The plan is derived from the excess effect's own before/after pair and the
    preserved (final response) effect, never from a blind write-back.
    """
    excess = db.execute('SELECT * FROM effect_commits WHERE effect_id=?', (r['effect_id'],)).fetchone()
    preserved = db.execute('SELECT * FROM effect_commits WHERE effect_id=?', (final['effect_id'],)).fetchone()
    if not excess or not preserved:
        return None
    before = json.loads(excess['before_state'])
    after = json.loads(excess['after_state'])
    if excess['kind'] == 'counter':
        surplus = after['value'] - before['value']
        if surplus <= 0:
            return None
        intent = {'op': 'increment', 'delta': -surplus}
        expected_base_version = None
    elif excess['kind'] == 'field':
        # Local inverse, conditioned on the exact target version the excess
        # effect produced.  Any later legitimate assignment advances that
        # version, so the inverse is refused instead of clobbering it.
        intent = {'op': 'assign', 'value': before['value'], 'base_version': after['version']}
        expected_base_version = after['version']
    else:
        return None
    compensation_id = 'comp:' + r['id']
    target_commit_id = 'compensate-effect:' + r['effect_id']
    order = {'excess_effect_id': r['effect_id'], 'excess_seq': excess['target_seq'],
             'preserved_effect_id': final['effect_id'], 'preserved_seq': preserved['target_seq']}
    db.execute(
        'INSERT OR REPLACE INTO compensation_ledger('
        'compensation_id,incident_receipt_id,contract_id,object_ref,kind,excess_effect_id,'
        'preserved_effect_id,preserved_commit_seq,excess_before_state,excess_after_state,'
        'preserved_before_state,preserved_after_state,commit_order,intent,expected_base_version,'
        'target_commit_id,state,attempts,debt,blocked_seq,last_error) '
        'VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
        (compensation_id, r['id'], r['contract_id'], excess['object_ref'], excess['kind'],
         r['effect_id'], final['effect_id'], preserved['target_seq'],
         excess['before_state'], excess['after_state'],
         preserved['before_state'], preserved['after_state'],
         canonical(order), canonical(intent), expected_base_version, target_commit_id,
         'pending', 0, canonical(['compensation-not-confirmed']), None, None))
    event(db, 'compensation-planned', compensation_id, r, 'planned',
          {'excess_effect_id': r['effect_id'], 'preserved_effect_id': final['effect_id'],
           'intent': intent, 'target_commit_id': target_commit_id, 'commit_order': order})
    return compensation_id


def receipt(db, f, target_db=None):
    r = f['receipt']
    old = db.execute('SELECT * FROM effect_receipts WHERE id=?', (r['id'],)).fetchone()
    if old:
        return {'id': r['id'], 'status': old['status'], 'idempotent': True}
    ticket = db.execute('SELECT * FROM attempt_tickets WHERE id=?', (r['ticket_id'],)).fetchone()
    contract = db.execute('SELECT * FROM request_contracts WHERE id=?', (r['contract_id'],)).fetchone()
    reasons = []
    if not contract:
        reasons.append('unknown-contract')
    if not ticket:
        reasons.append('unlicensed-attempt')
    if ticket and ticket['contract_id'] != r['contract_id']:
        reasons.append('ticket-contract-mismatch')
    if ticket and ticket['state'] == 'cancelled':
        reasons.append('cancelled-ticket')
    if contract and r['body_hash'] != contract['body_hash']:
        reasons.append('request-intent-mismatch')
    if r['status'] not in ('accepted', 'committed', 'failed'):
        reasons.append('unknown-effect-status')
    if reasons:
        result = {'id': r['id'], 'state': 'rejected', 'reasons': reasons}
        event(db, 'receipt-reject', r['id'], f, 'rejected', result)
        return result
    if r['status'] == 'committed':
        # Retransmission of an effect already committed for this contract is a
        # replay, not a new effect: it must not touch the target again, and a
        # settled incident must not be re-opened.
        replay = db.execute(
            "SELECT * FROM effect_receipts WHERE contract_id=? AND effect_id=? AND status='committed'",
            (r['contract_id'], r['effect_id'])).fetchone()
        if replay:
            result = {'id': r['id'], 'state': 'recorded', 'effect_status': 'committed',
                      'effect_id': r['effect_id'], 'idempotent': True, 'replayed_receipt': replay['id']}
            event(db, 'receipt-replay', r['id'], f, 'committed', result)
            return result
    db.execute('INSERT INTO effect_receipts VALUES (?,?,?,?,?,?,?)',
               (r['id'], r['contract_id'], r['ticket_id'], r['effect_id'], r['status'],
                canonical(r['response']), r['received_at']))
    applied = None
    if r['status'] == 'committed':
        applied = _apply_effect(db, target_db, r)
    final = db.execute('SELECT * FROM result_decisions WHERE contract_id=?', (r['contract_id'],)).fetchone()
    if final and r['status'] == 'committed' and final['effect_id'] != r['effect_id']:
        db.execute('INSERT OR REPLACE INTO late_effect_incidents VALUES (?,?,?,?,?)',
                   (r['id'], r['contract_id'], final['effect_id'], r['effect_id'],
                    'late-distinct-committed-effect'))
        if target_db is not None and applied and applied.get('status') in ('applied', 'idempotent'):
            _plan_compensation(db, r, final)
    if r['status'] in ('committed', 'failed'):
        db.execute("UPDATE attempt_tickets SET state='completed' WHERE id=? AND state='reserved'", (r['ticket_id'],))
    result = {'id': r['id'], 'state': 'recorded', 'effect_status': r['status'], 'effect_id': r['effect_id']}
    event(db, 'receipt', r['id'], f, r['status'], result)
    return result


def _ledger_compensation_commit(row, at):
    return {'commit_id': row['target_commit_id'], 'contract_id': row['contract_id'],
            'object_ref': row['object_ref'], 'kind': 'compensation',
            'effect_id': row['excess_effect_id'],
            'compensates_effect_id': row['excess_effect_id'],
            'intent': json.loads(row['intent']), 'applied_at': at}


def compensate(db, target_db, receipt_id, at):
    """Advance one planned compensation exactly once against the local target.

    The target commit ID is deterministic.  A retry after a lost confirmation
    first looks for that commit in the target; finding it confirms the
    compensation without applying a second deduction.  A missing condition is
    reported as explicit debt, never as success.
    """
    row = db.execute('SELECT * FROM compensation_ledger WHERE incident_receipt_id=?', (receipt_id,)).fetchone()
    if not row:
        raise ValueError('no compensation planned for receipt')
    if target_db is None:
        raise ValueError('a local target is required for compensation')
    commit = _ledger_compensation_commit(row, at)
    prior_target = target_db.execute('SELECT * FROM target_commits WHERE commit_id=?', (row['target_commit_id'],)).fetchone()
    if prior_target:
        db.execute("UPDATE compensation_ledger SET state='applied',debt=?,last_error=NULL WHERE compensation_id=?",
                   (canonical([]), row['compensation_id']))
        event(db, 'compensation-confirmed', row['compensation_id'], commit, 'applied',
              {'target_commit_id': row['target_commit_id'], 'seq': prior_target['seq'],
               'before': json.loads(prior_target['before_state']),
               'after': json.loads(prior_target['after_state'])})
        return {'compensation_id': row['compensation_id'], 'state': 'applied',
                'confirmed': True, 'idempotent': True, 'target_commit_id': row['target_commit_id'],
                'incremented_target': False}
    if row['state'] == 'applied':
        # The target is the source of truth: an "applied" ledger row without a
        # target commit is not a settlement and must not trigger a blind retry.
        debt = canonical(['compensation-evidence-missing'])
        db.execute("UPDATE compensation_ledger SET state='unconfirmed',debt=?,last_error=? WHERE compensation_id=?",
                   (debt, 'target-compensation-missing', row['compensation_id']))
        event(db, 'compensation-unconfirmed', row['compensation_id'], commit, 'unconfirmed',
              {'reason': 'target-compensation-missing', 'debt': json.loads(debt)})
        return {'compensation_id': row['compensation_id'], 'state': 'unconfirmed',
                'confirmed': False, 'debt': json.loads(debt), 'incremented_target': False}
    attempts = row['attempts'] + 1
    applied = apply_target_commit(target_db, commit)
    if applied['status'] in ('applied', 'idempotent'):
        db.execute("UPDATE compensation_ledger SET state='applied',debt=?,attempts=?,blocked_seq=NULL,last_error=NULL WHERE compensation_id=?",
                   (canonical([]), attempts, row['compensation_id']))
        event(db, 'compensation-applied', row['compensation_id'], commit, 'applied',
              {'target_commit_id': row['target_commit_id'], 'target': applied})
        return {'compensation_id': row['compensation_id'], 'state': 'applied', 'confirmed': True,
                'target_commit_id': row['target_commit_id'], 'target': applied,
                'incremented_target': applied['status'] == 'applied'}
    debt = ['compensation-condition-failed']
    if applied.get('reason') in ('stale-base-version', 'no-op-assignment', 'counter-would-go-negative',
                                 'effect-may-only-increment', 'no-op-increment'):
        debt.append(applied['reason'])
    blocked_seq = applied.get('observed_version')
    db.execute("UPDATE compensation_ledger SET state='blocked',debt=?,attempts=?,blocked_seq=?,last_error=? WHERE compensation_id=?",
               (canonical(debt), attempts, blocked_seq, applied.get('reason'), row['compensation_id']))
    event(db, 'compensation-blocked', row['compensation_id'], commit, 'blocked',
          {'target': applied, 'debt': debt})
    return {'compensation_id': row['compensation_id'], 'state': 'blocked', 'confirmed': False,
            'debt': debt, 'target': applied, 'incremented_target': False}


def arbitrate(db, contract_id):
    old = db.execute('SELECT * FROM result_decisions WHERE contract_id=?', (contract_id,)).fetchone()
    if old:
        return {'contract_id': contract_id, 'verdict': old['verdict'], 'reason': old['reason'],
                'effect_id': old['effect_id'], 'idempotent': True}
    contract = db.execute('SELECT * FROM request_contracts WHERE id=?', (contract_id,)).fetchone()
    if not contract:
        raise ValueError('unknown contract')
    rows = db.execute("SELECT * FROM effect_receipts WHERE contract_id=? ORDER BY received_at,id", (contract_id,)).fetchall()
    committed = [r for r in rows if r['status'] == 'committed']
    effect_ids = sorted({r['effect_id'] for r in committed})
    if len(effect_ids) > 1:
        verdict = 'conflict'; reason = 'multiple-committed-effects'; chosen = None
    elif len(effect_ids) == 1:
        verdict = 'committed'; reason = 'single-proven-effect'; chosen = committed[0]
    else:
        verdict = 'pending'; reason = 'no-committed-effect'; chosen = None
    if verdict == 'pending':
        return {'contract_id': contract_id, 'verdict': verdict, 'reason': reason, 'receipt_count': len(rows)}
    evidence = {'receipts': [{'id': r['id'], 'ticket': r['ticket_id'], 'effect_id': r['effect_id'],
                              'status': r['status'], 'received_at': r['received_at']} for r in rows],
                'contract_body_hash': contract['body_hash'], 'effect_ids': effect_ids}
    response = chosen['response'] if chosen else None
    db.execute('INSERT INTO result_decisions VALUES (?,?,?,?,?,?)',
               (contract_id, verdict, chosen['effect_id'] if chosen else None, response, reason, canonical(evidence)))
    result = {'contract_id': contract_id, 'verdict': verdict, 'reason': reason,
              'effect_id': chosen['effect_id'] if chosen else None,
              'response': None if response is None else json.loads(response), 'evidence': evidence}
    event(db, 'arbitrate', contract_id, {'contract_id': contract_id, 'receipts': evidence['receipts']}, verdict, result)
    return result
