from .store import digest,event
EFFECTS={'read':(True,0),'idempotent_write':(True,1),'unsafe_write':(False,1)}
def register(db,f):
 c=f['contract'];body_hash=digest(c['body'])
 prior=db.execute('SELECT * FROM request_contracts WHERE id=?',(c['id'],)).fetchone()
 if prior:
  if prior['body_hash']!=body_hash:raise ValueError('contract ID reused for a changed body')
  return {'id':c['id'],'state':prior['state'],'idempotent':True}
 conflict=db.execute("SELECT * FROM request_contracts WHERE tenant=? AND idempotency_key=? AND state='effective'",(c['tenant'],c['key'])).fetchone()
 reasons=[]
 if c['effect_class'] not in EFFECTS:reasons.append('unknown-effect-class')
 if c['deadline']<=f['at']:reasons.append('deadline-already-passed')
 if conflict and conflict['body_hash']!=body_hash:reasons.append('same-key-different-intent')
 if conflict and conflict['effect_class']!=c['effect_class']:reasons.append('same-key-different-effect-class')
 state='conflicted' if reasons else 'effective'
 allowed,max_effects=EFFECTS.get(c['effect_class'],(False,0))
 db.execute('INSERT INTO request_contracts VALUES (?,?,?,?,?,?,?,?)',(c['id'],c['tenant'],c['key'],body_hash,c['effect_class'],c['deadline'],c['revision'],state))
 db.execute('INSERT INTO effect_permits VALUES (?,?,?,?)',(c['id'],int(allowed),max_effects,'parallel-safe' if allowed else 'unsafe-to-hedge'))
 result={'id':c['id'],'state':state,'reasons':reasons,'body_hash':body_hash,'hedge_allowed':allowed}
 event(db,'contract',c['id'],f,state,result)
 return result
def revoke(db,contract_id,at):
 old=db.execute('SELECT * FROM request_contracts WHERE id=?',(contract_id,)).fetchone()
 if not old:raise ValueError('unknown contract')
 db.execute("UPDATE request_contracts SET state='revoked' WHERE id=?",(contract_id,))
 result={'id':contract_id,'state':'revoked','at':at}
 event(db,'contract-revoke',contract_id,result,'revoked',result)
 return result
