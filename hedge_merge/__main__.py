import argparse, json
from pathlib import Path
from .store import connect
from .target import connect_target, ensure_object, apply_target_commit, object_state
from .contracts import register, revoke
from .budgets import window, ticket, cancel
from .results import receipt, arbitrate, compensate
from .reports import report


class _NoTarget:
    def __enter__(self):
        return None
    def __exit__(self, *a):
        return False


def run(db_path, action, f, target_path=None):
    with connect(db_path) as db, (connect_target(target_path) if target_path else _NoTarget()) as target_db:
        if action == 'contract':
            return register(db, f)
        if action == 'revoke-contract':
            return revoke(db, f['contract_id'], f['at'])
        if action == 'budget':
            return window(db, f)
        if action == 'ticket':
            return ticket(db, f)
        if action == 'cancel':
            return cancel(db, f['ticket_id'], f['at'])
        if action == 'target-object':
            if target_db is None:
                raise ValueError('a local target is required')
            return ensure_object(target_db, f)
        if action == 'target':
            if target_db is None:
                raise ValueError('a local target is required')
            return apply_target_commit(target_db, f['commit'])
        if action == 'target-state':
            if target_db is None:
                raise ValueError('a local target is required')
            return {'object': object_state(target_db, f['ref'])}
        if action == 'receipt':
            return receipt(db, f, target_db)
        if action == 'compensate':
            return compensate(db, target_db, f['receipt_id'], f['at'])
        if action == 'result':
            return arbitrate(db, f['contract_id'])
        if action == 'report':
            return report(db, f['contract_id'], target_db)
        if action == 'demo':
            c = register(db, f['contract']); w = window(db, f['window'])
            tickets = [ticket(db, x) for x in f['tickets']]
            receipts = []
            for x in f['receipts']:
                x = dict(x); x['receipt'] = dict(x['receipt'])
                x['receipt']['body_hash'] = c['body_hash']
                if target_path:
                    for k in ('object_ref', 'intent', 'commit_id', 'delta'):
                        if k not in x['receipt'] and k in x:
                            x['receipt'][k] = x[k]
                receipts.append(receipt(db, x, target_db))
            decision = arbitrate(db, f['contract']['contract']['id'])
            return {'contract': c, 'window': w, 'tickets': tickets, 'receipts': receipts,
                    'decision': decision, 'report': report(db, f['contract']['contract']['id'], target_db)}
        raise ValueError(action)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('action', choices=['contract', 'revoke-contract', 'budget', 'ticket', 'cancel',
                                      'receipt', 'compensate', 'target-object', 'target', 'target-state',
                                      'result', 'report', 'demo'])
    p.add_argument('--fixture', default='fixtures/demo-ok.json')
    p.add_argument('--db', default='hedge.sqlite3')
    p.add_argument('--target', default=None)
    a = p.parse_args(); f = json.loads(Path(a.fixture).read_text(encoding='utf-8'))
    print(json.dumps(run(a.db, a.action, f, a.target), ensure_ascii=False, sort_keys=True))


if __name__ == '__main__':
    main()
