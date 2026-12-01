import json

from .target import object_state


def _effect_commit(target_db, effect_id):
    row = target_db.execute("SELECT * FROM target_commits WHERE kind='effect' AND effect_id=? ORDER BY seq",
                            (effect_id,)).fetchone()
    return None if row is None else dict(row)


def _compensation_commits(target_db, excess_effect_id):
    return [dict(r) for r in target_db.execute(
        "SELECT * FROM target_commits WHERE kind='compensation' AND compensates_effect_id=? ORDER BY seq",
        (excess_effect_id,))]


def _burden(target_db, ledger):
    """Debt derived from the target's commits, never from the ledger's claim.

    ``debt_units`` counts how much of the excess effect remains unoffset:
      * counter: excess increment minus the deltas of confirmed compensations
      * field: 1 until the version-conditioned inverse committed, then 0
    A compensation row in the hedge ledger proves nothing on its own; only a
    matching ``target_commits`` row confirms it.
    """
    excess = _effect_commit(target_db, ledger['excess_effect_id'])
    state = object_state(target_db, ledger['object_ref'])
    comps = _compensation_commits(target_db, ledger['excess_effect_id'])
    confirmed = next((c for c in comps if c['commit_id'] == ledger['target_commit_id']), None)
    out = {'object_ref': ledger['object_ref'], 'excess_effect_id': ledger['excess_effect_id'],
           'preserved_effect_id': ledger['preserved_effect_id'],
           'commit_order': json.loads(ledger['commit_order']),
           'excess_applied': excess is not None, 'excess_removed': False,
           'debt_units': 0, 'compensated': confirmed is not None,
           'target_confirmed': confirmed is not None, 'condition_current': False,
           'target_state': state,
           'compensation_commits': [c['commit_id'] for c in comps]}
    if excess is None:
        out['debt_units'] = 1
        out['settled'] = False
        out['debt'] = ['excess-effect-evidence-missing']
        return out
    before = json.loads(excess['before_state'])
    after = json.loads(excess['after_state'])
    if excess['kind'] == 'counter':
        surplus = after['value'] - before['value']
        offset = sum(-json.loads(c['intent'])['delta'] for c in comps
                     if json.loads(c['intent']).get('op') == 'increment')
        out['debt_units'] = max(0, surplus - offset)
        # True while the target is still at the value the excess produced
        # (adjusted only by confirmed compensation deltas).
        if state is not None:
            out['condition_current'] = state['value'] == after['value'] - offset
    else:
        out['condition_current'] = (state is not None and state['value'] == after['value']
                                    and state['version'] == after['version'])
        # Only a confirmed conditional inverse discharges a field excess.  A
        # later legitimate write makes the condition stale; the debt stays.
        out['debt_units'] = 0 if confirmed is not None else 1
    out['excess_removed'] = out['debt_units'] == 0
    debt = []
    if out['debt_units'] > 0:
        debt.append('uncompensated-excess-effect')
        for reason in json.loads(ledger['debt']):
            if reason != 'uncompensated-excess-effect' and reason not in debt:
                debt.append(reason)
    elif not out['target_confirmed']:
        debt.append('compensation-not-confirmed')
    out['debt'] = debt
    out['settled'] = out['debt_units'] == 0 and out['target_confirmed']
    return out


def report(db, contract_id, target_db=None):
    contract = db.execute('SELECT * FROM request_contracts WHERE id=?', (contract_id,)).fetchone()
    if not contract:
        return {'contract_id': contract_id, 'found': False}
    tickets = [dict(r) for r in db.execute('SELECT * FROM attempt_tickets WHERE contract_id=? ORDER BY attempt_no,id', (contract_id,))]
    receipts = [dict(r) for r in db.execute('SELECT * FROM effect_receipts WHERE contract_id=? ORDER BY received_at,id', (contract_id,))]
    row = db.execute('SELECT * FROM result_decisions WHERE contract_id=?', (contract_id,)).fetchone()
    decision = None if not row else {**dict(row), 'evidence': json.loads(row['evidence']),
                                     'response': json.loads(row['response']) if row['response'] else None}
    incidents = [dict(r) for r in db.execute('SELECT * FROM late_effect_incidents WHERE contract_id=? ORDER BY receipt_id', (contract_id,))]
    committed = sorted({r['effect_id'] for r in receipts if r['status'] == 'committed'})
    recomputed = 'conflict' if len(committed) > 1 else 'committed' if committed else 'pending'
    evidence_ok = (decision is None and recomputed == 'pending') or (
        decision is not None and decision['verdict'] == recomputed
        and decision['evidence']['effect_ids'] == committed
        and decision['evidence']['contract_body_hash'] == contract['body_hash'])
    if decision and decision['verdict'] == 'committed' and recomputed == 'conflict' and incidents:
        incident_effects = {x['new_effect_id'] for x in incidents}
        evidence_ok = (set(committed) - {decision['effect_id']} == incident_effects
                       and decision['evidence']['contract_body_hash'] == contract['body_hash'])
    compensation = []
    if target_db is not None:
        for inc in incidents:
            ledger = db.execute('SELECT * FROM compensation_ledger WHERE incident_receipt_id=?',
                                (inc['receipt_id'],)).fetchone()
            if ledger is None:
                compensation.append({'receipt_id': inc['receipt_id'], 'new_effect_id': inc['new_effect_id'],
                                     'state': 'unplanned', 'ledger_state': None, 'settled': False,
                                     'debt_units': 1, 'target_confirmed': False,
                                     'debt': ['compensation-not-planned']})
                continue
            burden = _burden(target_db, ledger)
            compensation.append({'receipt_id': inc['receipt_id'], 'new_effect_id': inc['new_effect_id'],
                                 'ledger_state': ledger['state'], **burden})
    return {'contract': dict(contract), 'tickets': tickets, 'receipts': receipts, 'decision': decision,
            'late_effect_incidents': incidents, 'recomputed_verdict': recomputed,
            'evidence_ok': evidence_ok, 'compensation': compensation}
