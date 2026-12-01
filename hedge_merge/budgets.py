from .store import event
from . import receiver as recv_mod
def window(db,f):
 w=f['window'];old=db.execute('SELECT * FROM budget_windows WHERE id=?',(w['id'],)).fetchone()
 if old:
  if old['capacity']!=w['capacity'] or old['tenant']!=w['tenant']:raise ValueError('budget window identity changed')
  return {'id':w['id'],'capacity':old['capacity'],'used':old['used'],'idempotent':True}
 if w['capacity']<0 or w['opens_at']>=w['closes_at']:raise ValueError('invalid budget window')
 db.execute('INSERT INTO budget_windows VALUES (?,?,?,?,?,?)',(w['id'],w['tenant'],w['opens_at'],w['closes_at'],w['capacity'],0))
 result={'id':w['id'],'capacity':w['capacity'],'used':0}
 event(db,'window',w['id'],f,'open',result)
 return result
def ticket(db,f):
 t=f['ticket'];prior=db.execute('SELECT * FROM attempt_tickets WHERE id=?',(t['id'],)).fetchone()
 if prior:return {'id':t['id'],'state':prior['state'],'idempotent':True}
 w=db.execute('SELECT * FROM budget_windows WHERE id=?',(t['window_id'],)).fetchone()
 contract=db.execute('SELECT * FROM request_contracts WHERE id=?',(t['contract_id'],)).fetchone()
 permit=db.execute('SELECT * FROM effect_permits WHERE contract_id=?',(t['contract_id'],)).fetchone()
 reasons=[]
 if not w:reasons.append('unknown-budget-window')
 if w and not w['opens_at']<=t['issued_at']<w['closes_at']:reasons.append('outside-budget-window')
 if w and w['used']>=w['capacity']:reasons.append('budget-exhausted')
 if contract and contract['state']!='effective':reasons.append('contract-not-effective')
 if t['attempt_no']>1 and (not permit or not permit['hedge_allowed']):reasons.append('effect-class-not-hedgeable')
 if t['attempt_no']>1 and not t.get('first_attempt_pending',False):reasons.append('first-attempt-already-settled')
 deadline=contract['deadline'] if contract else t['deadline']
 if t['issued_at']>=deadline:reasons.append('deadline-passed')
 if t['attempt_no']>1 and t['issued_at']-t['first_issued_at']<t['hedge_after']:reasons.append('hedge-too-early')
 if w and contract and w['tenant']!=contract['tenant']:reasons.append('wrong-tenant-budget')
 verdict='reject' if reasons else 'reserved'
 if verdict=='reserved':
  db.execute('UPDATE budget_windows SET used=used+1 WHERE id=?',(w['id'],))
  db.execute('INSERT INTO attempt_tickets VALUES (?,?,?,?,?,?,?)',(t['id'],t['contract_id'],t['window_id'],t['attempt_no'],t['issued_at'],deadline,'reserved'))
 result={'id':t['id'],'state':verdict,'reasons':reasons,'deadline':deadline}
 event(db,'ticket',t['id'],f,verdict,result)
 return result
def cancel(db,ticket_id,at,client_db=None):
 t=db.execute('SELECT * FROM attempt_tickets WHERE id=?',(ticket_id,)).fetchone()
 if not t:raise ValueError('unknown ticket')
 if t['state']=='cancelled':
  if client_db is not None:recv_mod.ticket_cancelled(client_db,{'at':at,'ticket':{'contract_id':t['contract_id'],'ticket_id':ticket_id}})
  return {'id':ticket_id,'state':'cancelled','idempotent':True}
 if t['state']=='completed':return {'id':ticket_id,'state':'completed','reason':'already-completed'}
 db.execute("UPDATE attempt_tickets SET state='cancelled' WHERE id=?",(ticket_id,))
 db.execute('UPDATE budget_windows SET used=used-1 WHERE id=?',(t['window_id'],))
 if client_db is not None:recv_mod.ticket_cancelled(client_db,{'at':at,'ticket':{'contract_id':t['contract_id'],'ticket_id':ticket_id}})
 result={'id':ticket_id,'state':'cancelled','at':at}
 event(db,'ticket-cancel',ticket_id,result,'cancelled',result)
 return result
