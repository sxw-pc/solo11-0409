from .store import canonical,event
def receipt(db,f):
 r=f['receipt'];old=db.execute('SELECT * FROM effect_receipts WHERE id=?',(r['id'],)).fetchone()
 if old:return {'id':r['id'],'status':old['status'],'idempotent':True}
 ticket=db.execute('SELECT * FROM attempt_tickets WHERE id=?',(r['ticket_id'],)).fetchone()
 contract=db.execute('SELECT * FROM request_contracts WHERE id=?',(r['contract_id'],)).fetchone()
 reasons=[]
 if not contract:reasons.append('unknown-contract')
 if not ticket:reasons.append('unlicensed-attempt')
 if ticket and ticket['contract_id']!=r['contract_id']:reasons.append('ticket-contract-mismatch')
 if ticket and ticket['state']=='cancelled':reasons.append('cancelled-ticket')
 if contract and r['body_hash']!=contract['body_hash']:reasons.append('request-intent-mismatch')
 if r['status'] not in ('accepted','committed','failed'):reasons.append('unknown-effect-status')
 if reasons:
  result={'id':r['id'],'state':'rejected','reasons':reasons}
  event(db,'receipt-reject',r['id'],f,'rejected',result)
  return result
 db.execute('INSERT INTO effect_receipts VALUES (?,?,?,?,?,?,?)',(r['id'],r['contract_id'],r['ticket_id'],r['effect_id'],r['status'],canonical(r['response']),r['received_at']))
 final=db.execute('SELECT * FROM result_decisions WHERE contract_id=?',(r['contract_id'],)).fetchone()
 if final and r['status']=='committed' and final['effect_id']!=r['effect_id']:
  db.execute('INSERT INTO late_effect_incidents VALUES (?,?,?,?,?)',(r['id'],r['contract_id'],final['effect_id'],r['effect_id'],'late-distinct-committed-effect'))
 if r['status'] in ('committed','failed'):
  db.execute("UPDATE attempt_tickets SET state='completed' WHERE id=? AND state='reserved'",(r['ticket_id'],))
 result={'id':r['id'],'state':'recorded','effect_status':r['status'],'effect_id':r['effect_id']}
 event(db,'receipt',r['id'],f,r['status'],result)
 return result
def arbitrate(db,contract_id):
 old=db.execute('SELECT * FROM result_decisions WHERE contract_id=?',(contract_id,)).fetchone()
 if old:return {'contract_id':contract_id,'verdict':old['verdict'],'reason':old['reason'],'effect_id':old['effect_id'],'idempotent':True}
 contract=db.execute('SELECT * FROM request_contracts WHERE id=?',(contract_id,)).fetchone()
 if not contract:raise ValueError('unknown contract')
 rows=db.execute("SELECT * FROM effect_receipts WHERE contract_id=? ORDER BY received_at,id",(contract_id,)).fetchall()
 committed=[r for r in rows if r['status']=='committed']
 effect_ids=sorted({r['effect_id'] for r in committed})
 if len(effect_ids)>1:
  verdict='conflict';reason='multiple-committed-effects';chosen=None
 elif len(effect_ids)==1:
  verdict='committed';reason='single-proven-effect';chosen=committed[0]
 else:
  verdict='pending';reason='no-committed-effect';chosen=None
 if verdict=='pending':
  return {'contract_id':contract_id,'verdict':verdict,'reason':reason,'receipt_count':len(rows)}
 evidence={'receipts':[{'id':r['id'],'ticket':r['ticket_id'],'effect_id':r['effect_id'],'status':r['status'],'received_at':r['received_at']} for r in rows],
           'contract_body_hash':contract['body_hash'],'effect_ids':effect_ids}
 response=chosen['response'] if chosen else None
 db.execute('INSERT INTO result_decisions VALUES (?,?,?,?,?,?)',(contract_id,verdict,chosen['effect_id'] if chosen else None,response,reason,canonical(evidence)))
 result={'contract_id':contract_id,'verdict':verdict,'reason':reason,'effect_id':chosen['effect_id'] if chosen else None,
         'response':None if response is None else __import__('json').loads(response),'evidence':evidence}
 event(db,'arbitrate',contract_id,{'contract_id':contract_id,'receipts':evidence['receipts']},verdict,result)
 return result
