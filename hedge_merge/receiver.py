from .store import as_bytes,bdigest,canonical
def pin_intent(db,f):
 c=f['contract'];body_hash=c['body_hash'];old=db.execute('SELECT * FROM receiver_intent WHERE contract_id=?',(c['id'],)).fetchone()
 if old:
  if old['body_hash']!=body_hash:raise ValueError('receiver intent pinned to a different request body')
  return {'contract_id':c['id'],'body_hash':old['body_hash'],'idempotent':True}
 db.execute('INSERT INTO receiver_intent VALUES (?,?,?)',(c['id'],body_hash,f['at']))
 db.execute('INSERT INTO receiver_events(contract_id,offset,ticket_id,reason,evidence,at) VALUES (?,?,?,?,?,?)',(c['id'],None,None,'intent-pinned',canonical({'body_hash':body_hash}),f['at']))
 return {'contract_id':c['id'],'body_hash':body_hash}
def record_checkpoint(db,f):
 p=f['checkpoint'];old=db.execute('SELECT * FROM receiver_checkpoints WHERE contract_id=? AND receipt_id=?',(p['contract_id'],p['receipt_id'],)).fetchone()
 if old:
  if old['effect_id']!=p['effect_id'] or old['ticket_id']!=p['ticket_id']:raise ValueError('checkpoint identity changed for receipt')
  if old['through_offset']==p['through_offset']:return {'contract_id':p['contract_id'],'receipt_id':p['receipt_id'],'through_offset':old['through_offset'],'idempotent':True}
  if p['through_offset']>old['through_offset']:
   db.execute('UPDATE receiver_checkpoints SET through_offset=? WHERE contract_id=? AND receipt_id=?',(p['through_offset'],p['contract_id'],p['receipt_id']))
   verdict='extended';new_end=p['through_offset']
  else:
   db.execute('INSERT INTO receiver_events(contract_id,offset,ticket_id,reason,evidence,at) VALUES (?,?,?,?,?,?)',(p['contract_id'],None,p.get('ticket_id'),'checkpoint-narrower-assertion-kept',canonical({'held':old['through_offset'],'seen':p['through_offset']}),f['at']))
   verdict='idempotent';new_end=old['through_offset']
  return {'contract_id':p['contract_id'],'receipt_id':p['receipt_id'],'effect_id':p['effect_id'],'through_offset':new_end,'state':verdict}
 intent=db.execute('SELECT * FROM receiver_intent WHERE contract_id=?',(p['contract_id'],)).fetchone()
 reasons=[]
 if not intent:reasons.append('unknown-receiver-intent')
 if intent and intent['body_hash']!=p['body_hash']:reasons.append('request-intent-mismatch')
 proof=p.get('receipt_proof')
 if not proof:reasons.append('missing-server-receipt-proof')
 elif proof.get('status')!='committed':reasons.append('effect-not-committed')
 elif proof.get('id')!=p['receipt_id'] or proof.get('contract_id')!=p['contract_id'] or proof.get('ticket_id')!=p['ticket_id'] or proof.get('effect_id')!=p['effect_id']:reasons.append('receipt-proof-identity-mismatch')
 if p['through_offset']<0:reasons.append('bad-offset')
 if reasons:
  db.execute('INSERT INTO receiver_events(contract_id,offset,ticket_id,reason,evidence,at) VALUES (?,?,?,?,?,?)',(p['contract_id'],None,p.get('ticket_id'),'checkpoint-rejected:'+','.join(reasons),canonical({k:v for k,v in p.items() if k!='receipt_proof'}),f['at']))
  return {'contract_id':p['contract_id'],'receipt_id':p['receipt_id'],'state':'rejected','reasons':reasons}
 db.execute('INSERT INTO receiver_checkpoints VALUES (?,?,?,?,?,?,?)',(p['contract_id'],p['receipt_id'],p['ticket_id'],p['effect_id'],p['body_hash'],p['through_offset'],f['at']))
 db.execute('INSERT INTO receiver_events(contract_id,offset,ticket_id,reason,evidence,at) VALUES (?,?,?,?,?,?)',(p['contract_id'],None,p['ticket_id'],'checkpoint',canonical({'receipt_id':p['receipt_id'],'effect_id':p['effect_id'],'through_offset':p['through_offset']} ),f['at']))
 return {'contract_id':p['contract_id'],'receipt_id':p['receipt_id'],'effect_id':p['effect_id'],'through_offset':p['through_offset'],'state':'recorded'}
def ticket_cancelled(db,f):
 p=f['ticket'];key=(p['contract_id'],p['ticket_id'])
 if db.execute('SELECT * FROM receiver_cancelled_tickets WHERE contract_id=? AND ticket_id=?',key).fetchone():
  return {'contract_id':p['contract_id'],'ticket_id':p['ticket_id'],'state':'cancelled','idempotent':True}
 db.execute('INSERT INTO receiver_cancelled_tickets VALUES (?,?,?)',(p['contract_id'],p['ticket_id'],f['at']))
 db.execute('INSERT INTO receiver_events(contract_id,offset,ticket_id,reason,evidence,at) VALUES (?,?,?,?,?,?)',(p['contract_id'],None,p['ticket_id'],'ticket-cancelled',canonical(p),f['at']))
 return {'contract_id':p['contract_id'],'ticket_id':p['ticket_id'],'state':'cancelled'}
def deliver(db,f):
 s=f['segment'];body=as_bytes(s['body']);length=len(body);dig=bdigest(body);offset=s['offset']
 reasons=[]
 intent=db.execute('SELECT * FROM receiver_intent WHERE contract_id=?',(s['contract_id'],)).fetchone()
 if not intent:reasons.append('unknown-receiver-intent')
 elif intent['body_hash']!=s.get('body_hash'):reasons.append('request-intent-mismatch')
 held=db.execute('SELECT * FROM receiver_segments WHERE contract_id=? AND offset=?',(s['contract_id'],offset)).fetchone()
 if held:
  if held['body']!=body:
   db.execute('INSERT INTO receiver_events(contract_id,offset,ticket_id,reason,evidence,at) VALUES (?,?,?,?,?,?)',(s['contract_id'],offset,s.get('ticket_id'),'same-offset-divergent-bytes',canonical({'held_digest':held['body_digest'],'new_digest':dig,'offset':offset}),f['at']))
   return {'contract_id':s['contract_id'],'offset':offset,'state':'rejected','reasons':['same-offset-divergent-bytes']}
  return {'contract_id':s['contract_id'],'offset':offset,'length':length,'state':'duplicate','receipt_id':held['receipt_id']}
 if db.execute('SELECT * FROM receiver_cancelled_tickets WHERE contract_id=? AND ticket_id=?',(s['contract_id'],s['ticket_id'])).fetchone():reasons.append('cancelled-ticket')
 cp=db.execute('SELECT * FROM receiver_checkpoints WHERE contract_id=? AND receipt_id=?',(s['contract_id'],s['receipt_id'])).fetchone()
 if not cp:reasons.append('unproven-effect')
 elif cp['effect_id']!=s['effect_id']:reasons.append('checkpoint-effect-mismatch')
 elif cp['body_hash']!=s.get('body_hash'):reasons.append('request-intent-mismatch')
 elif cp['through_offset']<offset+length:reasons.append('checkpoint-does-not-cover-offset')
 if dig!=s['body_digest']:reasons.append('body-digest-mismatch')
 if offset<0 or length<=0:reasons.append('bad-offset-range')
 contiguous_end=_contiguous_end(db,s['contract_id'])
 if offset!=contiguous_end:reasons.append('non-contiguous-offset')
 prev=db.execute('SELECT effect_id FROM receiver_segments WHERE contract_id=? AND offset+length<=? ORDER BY offset DESC LIMIT 1',(s['contract_id'],offset)).fetchone()
 if prev and prev['effect_id']!=s['effect_id']:reasons.append('effect-switch-inside-prefix')
 if reasons:
  db.execute('INSERT INTO receiver_events(contract_id,offset,ticket_id,reason,evidence,at) VALUES (?,?,?,?,?,?)',(s['contract_id'],offset,s.get('ticket_id'),'segment-rejected:'+','.join(reasons),canonical({'offset':offset,'digest':dig,'ticket_id':s.get('ticket_id'),'receipt_id':s.get('receipt_id')}),f['at']))
  return {'contract_id':s['contract_id'],'offset':offset,'state':'rejected','reasons':reasons}
 db.execute('INSERT INTO receiver_segments VALUES (?,?,?,?,?,?,?,?,?,?)',(s['contract_id'],offset,length,body,dig,s['effect_id'],s['ticket_id'],s['receipt_id'],s.get('end_marker',0),f['at']))
 db.execute('INSERT INTO receiver_events(contract_id,offset,ticket_id,reason,evidence,at) VALUES (?,?,?,?,?,?)',(s['contract_id'],offset,s['ticket_id'],'segment-delivered',canonical({'offset':offset,'length':length,'effect_id':s['effect_id'],'receipt_id':s['receipt_id']}),f['at']))
 return {'contract_id':s['contract_id'],'offset':offset,'length':length,'state':'delivered','contiguous_end':offset+length,'effect_id':s['effect_id']}
def _contiguous_end(db,contract_id):
 end=0
 while True:
  row=db.execute('SELECT length FROM receiver_segments WHERE contract_id=? AND offset=?',(contract_id,end)).fetchone()
  if not row:return end
  end+=row['length']
def prefix(db,contract_id):
 rows=db.execute('SELECT * FROM receiver_segments WHERE contract_id=? ORDER BY offset',(contract_id,)).fetchall()
 end=_contiguous_end(db,contract_id);out=b'';proven=[]
 for r in rows:
  if r['offset']>=end:break
  out+=r['body'];proven.append({'offset':r['offset'],'length':r['length'],'effect_id':r['effect_id'],'ticket_id':r['ticket_id'],'receipt_id':r['receipt_id'],'body_digest':r['body_digest']})
 effects=sorted({p['effect_id'] for p in proven})
 return {'contract_id':contract_id,'contiguous_end':end,'bytes':out,'length':len(out),'segments':proven,'effect_ids':effects,'single_effect':len(effects)<=1}
def finalize(db,contract_id):
 end=_contiguous_end(db,contract_id);term=db.execute('SELECT * FROM receiver_segments WHERE contract_id=? AND end_marker=1',(contract_id,)).fetchone()
 p=prefix(db,contract_id)
 if not term:return {'contract_id':contract_id,'state':'stream-open','contiguous_end':end,'bytes':p['bytes'],'length':p['length']}
 if term['offset']+term['length']!=end:return {'contract_id':contract_id,'state':'stream-open','contiguous_end':end,'bytes':p['bytes'],'length':p['length'],'reason':'terminal-segment-not-reached'}
 cps=db.execute('SELECT * FROM receiver_checkpoints WHERE contract_id=? ORDER BY recorded_at,receipt_id',(contract_id,)).fetchall()
 covering=[c for c in cps if c['through_offset']>=end]
 if not covering:return {'contract_id':contract_id,'state':'stream-open','contiguous_end':end,'bytes':p['bytes'],'length':p['length'],'reason':'no-checkpoint-covers-full-prefix'}
 if not p['single_effect']:return {'contract_id':contract_id,'state':'stream-open','contiguous_end':end,'bytes':p['bytes'],'length':p['length'],'reason':'multiple-effects-in-visible-prefix'}
 if term['effect_id'] not in p['effect_ids']:return {'contract_id':contract_id,'state':'stream-open','contiguous_end':end,'bytes':p['bytes'],'length':p['length'],'reason':'terminal-effect-outside-prefix'}
 effect=term['effect_id']
 return {'contract_id':contract_id,'state':'complete','effect_id':effect,'contiguous_end':end,'bytes':p['bytes'],'length':p['length'],'proven_by':[c['receipt_id'] for c in covering],'evidence':{'effect_ids':p['effect_ids'],'segments':p['segments'],'checkpoints':[{'receipt_id':c['receipt_id'],'effect_id':c['effect_id'],'through_offset':c['through_offset']} for c in cps]}}
