"""Independent local effect target.

The target is deliberately a separate SQLite database.  It understands one
counter increment and one versioned field assignment.  Effect commits are
facts observed on the downstream: they carry intent, the actual before and
after state, and an auto-incrementing commit sequence.  Compensation commits
are the only mutations allowed to write backwards, and their field assignment
is conditioned on the exact target version the excess effect produced.  A
assignment whose condition no longer holds is refused instead of clobbering a
later legitimate write.

``commit_id`` is the idempotency key: replaying a commit that already landed
returns the original row and never mutates the object twice.
"""
import contextlib, json, sqlite3

from .store import canonical

TARGET_DDL = """
CREATE TABLE IF NOT EXISTS target_objects(ref TEXT PRIMARY KEY,kind TEXT NOT NULL,value INTEGER NOT NULL,version INTEGER NOT NULL,updated_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS target_commits(seq INTEGER PRIMARY KEY AUTOINCREMENT,commit_id TEXT NOT NULL UNIQUE,contract_id TEXT NOT NULL,effect_id TEXT,object_ref TEXT NOT NULL,kind TEXT NOT NULL,intent TEXT NOT NULL,before_state TEXT NOT NULL,after_state TEXT NOT NULL,applied_at INTEGER NOT NULL,compensates_effect_id TEXT);
"""


@contextlib.contextmanager
def connect_target(path):
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript(TARGET_DDL)
    try:
        db.execute('BEGIN IMMEDIATE')
        yield db
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def object_state(target_db, ref):
    row = target_db.execute('SELECT * FROM target_objects WHERE ref=?', (ref,)).fetchone()
    if not row:
        return None
    return {'ref': row['ref'], 'kind': row['kind'], 'value': row['value'], 'version': row['version']}


def ensure_object(target_db, f):
    """Create the target object once; repeated calls are identity checks."""
    o = f['object']
    prior = target_db.execute('SELECT * FROM target_objects WHERE ref=?', (o['ref'],)).fetchone()
    if prior:
        if prior['kind'] != o['kind']:
            raise ValueError('target object kind changed')
        return {'ref': o['ref'], 'kind': prior['kind'], 'value': prior['value'],
                'version': prior['version'], 'idempotent': True}
    if o['kind'] not in ('counter', 'field'):
        raise ValueError('unknown target object kind')
    target_db.execute('INSERT INTO target_objects VALUES (?,?,?,?,?)',
                      (o['ref'], o['kind'], int(o['value']), int(o.get('version', 0)), int(o.get('updated_at', 0))))
    return {'ref': o['ref'], 'kind': o['kind'], 'value': int(o['value']), 'version': int(o.get('version', 0))}


def _reject(reason, **detail):
    return {'status': 'rejected', 'reason': reason, **detail}


def apply_target_commit(target_db, commit):
    """Apply one effect or compensation commit to the local target.

    Supported intents:
      * ``{'op': 'increment', 'delta': +/-N}`` on a counter
      * ``{'op': 'assign', 'value': V}`` on a field (effects)
      * ``{'op': 'assign', 'value': V, 'base_version': B}`` on a field (compensation)

    An effect is downstream fact: it is applied unconditionally and its actual
    before/after state is recorded.  A compensation (``kind == 'compensation'``)
    may decrement a counter or restore a field, and the field restore only
    applies while the target is still at ``base_version``.
    """
    cid = commit['commit_id']
    prior = target_db.execute('SELECT * FROM target_commits WHERE commit_id=?', (cid,)).fetchone()
    if prior:
        return {'commit_id': cid, 'status': 'idempotent', 'seq': prior['seq'],
                'before': json.loads(prior['before_state']), 'after': json.loads(prior['after_state'])}

    obj = target_db.execute('SELECT * FROM target_objects WHERE ref=?', (commit['object_ref'],)).fetchone()
    if not obj:
        return _reject('unknown-target-object', object_ref=commit['object_ref'])

    intent = commit['intent']
    op = intent.get('op')
    kind = commit.get('kind', 'effect')
    compensating = kind == 'compensation'

    if obj['kind'] == 'counter':
        if op != 'increment':
            return _reject('unsupported-target-operation', operation=op)
        delta = int(intent['delta'])
        if delta == 0:
            return _reject('no-op-increment')
        if not compensating and delta < 0:
            return _reject('effect-may-only-increment')
        new_value = obj['value'] + delta
        if new_value < 0:
            return _reject('counter-would-go-negative', value=obj['value'], delta=delta)
        before = {'value': obj['value'], 'version': obj['version']}
        after = {'value': new_value, 'version': obj['version'] + 1}
    elif obj['kind'] == 'field':
        if op != 'assign':
            return _reject('unsupported-target-operation', operation=op)
        new_value = int(intent['value'])
        before = {'value': obj['value'], 'version': obj['version']}
        if compensating:
            # A conditional inverse may only remove the excess assignment.  If
            # a later legitimate write moved the object past the excess effect's
            # version, the inverse is refused and the debt stays visible.
            if int(intent['base_version']) != obj['version']:
                return _reject('stale-base-version', observed_version=obj['version'],
                               base_version=int(intent['base_version']), value=obj['value'])
            if new_value == obj['value']:
                # Already back at the preserved value: confirm without bumping
                # the version or inventing a write.
                after = dict(before)
            else:
                after = {'value': new_value, 'version': obj['version'] + 1}
        else:
            # An effect is a downstream fact.  A redundant assignment is still a
            # committed effect and advances its version, but never invents a
            # value change.
            after = {'value': new_value, 'version': obj['version'] + 1}
    else:
        return _reject('unsupported-target-object', kind=obj['kind'])

    target_db.execute('UPDATE target_objects SET value=?,version=?,updated_at=? WHERE ref=?',
                      (after['value'], after['version'], int(commit.get('applied_at', 0)), commit['object_ref']))
    target_db.execute(
        'INSERT INTO target_commits(commit_id,contract_id,effect_id,object_ref,kind,intent,before_state,after_state,applied_at,compensates_effect_id) VALUES (?,?,?,?,?,?,?,?,?,?)',
        (cid, commit['contract_id'], commit.get('effect_id'), commit['object_ref'],
         kind, canonical(intent), canonical(before), canonical(after),
         int(commit.get('applied_at', 0)), commit.get('compensates_effect_id')))
    seq = target_db.execute('SELECT seq FROM target_commits WHERE commit_id=?', (cid,)).fetchone()['seq']
    return {'commit_id': cid, 'status': 'applied', 'seq': seq, 'before': before,
            'after': after, 'object_ref': commit['object_ref'], 'intent': intent}
