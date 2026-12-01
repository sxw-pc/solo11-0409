from .store import as_bytes,bdigest,canonical,event
from . import receiver as recv_mod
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
  if 'cancelled-ticket' in reasons and r['status']=='committed':
   db.execute('INSERT OR IGNORE INTO late_effect_incidents VALUES (?,?,?,?,?)',(r['id'],r['contract_id'],None,r['effect_id'],'cancelled-ticket-late-committed-effect'))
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
def open_stream(db,f):
 cid=f['contract_id'];old=db.execute('SELECT * FROM stream_registry WHERE contract_id=?',(cid,)).fetchone()
 if old:return {'contract_id':cid,'state':old['state'],'idempotent':True}
 contract=db.execute('SELECT * FROM request_contracts WHERE id=?',(cid,)).fetchone()
 if not contract:raise ValueError('unknown contract')
 db.execute('INSERT INTO stream_registry VALUES (?,?,?,?,?)',(cid,contract['body_hash'],f['at'],'open',None))
 result={'contract_id':cid,'state':'open','body_hash':contract['body_hash'],'opened_at':f['at']}
 event(db,'stream-open',cid,f,'open',result)
 return result
def offer_segment(db,f):
 s=f['segment'];cid=s['contract_id'];body=as_bytes(s['body']);length=len(body);dig=bdigest(body);offset=s['offset']
 stream=db.execute('SELECT * FROM stream_registry WHERE contract_id=?',(cid,)).fetchone()
 reasons=[]
 if not stream:reasons.append('stream-not-open')
 elif stream['body_hash']!=s['body_hash']:reasons.append('request-intent-mismatch')
 ticket=db.execute('SELECT * FROM attempt_tickets WHERE id=?',(s['ticket_id'],)).fetchone()
 if not ticket:reasons.append('unlicensed-attempt')
 elif ticket['contract_id']!=cid:reasons.append('ticket-contract-mismatch')
 elif ticket['state']=='cancelled':reasons.append('cancelled-ticket')
 receipt_row=db.execute('SELECT * FROM effect_receipts WHERE id=?',(s['receipt_id'],)).fetchone()
 if not receipt_row:reasons.append('unknown-effect-receipt')
 elif receipt_row['contract_id']!=cid:reasons.append('receipt-contract-mismatch')
 elif receipt_row['ticket_id']!=s['ticket_id']:reasons.append('receipt-ticket-mismatch')
 elif receipt_row['status']!='committed':reasons.append('effect-not-committed')
 elif receipt_row['effect_id']!=s['effect_id']:reasons.append('receipt-effect-mismatch')
 if dig!=s['body_digest']:reasons.append('body-digest-mismatch')
 if offset<0 or length<=0:reasons.append('bad-offset-range')
 held=db.execute('SELECT * FROM stream_frames WHERE contract_id=? AND offset=? AND ticket_id=?',(cid,offset,s['ticket_id'])).fetchone()
 if held and held['body_digest']!=dig:reasons.append('same-offset-divergent-bytes')
 if reasons:
  if held and held['state']=='rejected':
   db.execute('UPDATE stream_frames SET state=?,reason=?,offered_at=? WHERE contract_id=? AND offset=? AND ticket_id=?',('rejected',canonical(reasons),f['at'],cid,offset,s['ticket_id']))
  event(db,'stream-offer',cid+':'+str(offset),f,'rejected',{'reasons':reasons})
  return {'contract_id':cid,'offset':offset,'state':'rejected','reasons':reasons}
 if held:return {'contract_id':cid,'offset':offset,'length':length,'state':held['state'],'idempotent':True,'body_digest':dig}
 end_marker=1 if s.get('end_marker') else 0
 db.execute('INSERT INTO stream_frames VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',(cid,offset,s['ticket_id'],length,body,dig,s['effect_id'],s['receipt_id'],end_marker,'accepted',None,f['at']))
 if end_marker:db.execute("UPDATE stream_registry SET end_offset=?,state='complete' WHERE contract_id=?",(offset+length,cid))
 result={'contract_id':cid,'offset':offset,'length':length,'state':'accepted','body_digest':dig,'effect_id':s['effect_id'],'receipt_id':s['receipt_id'],'ticket_id':s['ticket_id'],'end_marker':end_marker}
 event(db,'stream-offer',cid+':'+str(offset),f,'accepted',result)
 return result
def establish_checkpoint(db,client_db,f):
 r=db.execute('SELECT * FROM effect_receipts WHERE id=?',(f['receipt_id'],)).fetchone()
 if not r:raise ValueError('unknown effect receipt')
 proof={'id':r['id'],'contract_id':r['contract_id'],'ticket_id':r['ticket_id'],'effect_id':r['effect_id'],'status':r['status']}
 return recv_mod.record_checkpoint(client_db,{'at':f['at'],'checkpoint':{'contract_id':r['contract_id'],'receipt_id':r['id'],'ticket_id':r['ticket_id'],'effect_id':r['effect_id'],'body_hash':f['body_hash'],'through_offset':f['through_offset'],'receipt_proof':proof}})
def resume_stream(db,client_db,f):
 cid=f['contract_id'];at=f['at']
 stream=db.execute('SELECT * FROM stream_registry WHERE contract_id=?',(cid,)).fetchone()
 if not stream:raise ValueError('unknown stream')
 intent=client_db.execute('SELECT * FROM receiver_intent WHERE contract_id=?',(cid,)).fetchone()
 if not intent:raise ValueError('receiver has no pinned intent')
 if intent['body_hash']!=stream['body_hash']:raise ValueError('request intent mismatch across peers')
 ack_end=recv_mod._contiguous_end(client_db,cid)
 frames=db.execute("SELECT * FROM stream_frames WHERE contract_id=? AND state='accepted' ORDER BY offset,offered_at",(cid,)).fetchall()
 resent=[];skipped=[]
 for fr in frames:
  if fr['offset']+fr['length']<=ack_end:
   skipped.append({'offset':fr['offset'],'length':fr['length'],'reason':'already-in-proven-prefix'});continue
  cp=client_db.execute('SELECT * FROM receiver_checkpoints WHERE contract_id=? AND receipt_id=?',(cid,fr['receipt_id'])).fetchone()
  through=f['checkpoint_through'][fr['receipt_id']]
  if not cp or cp['through_offset']<fr['offset']+fr['length']:
   r=db.execute('SELECT * FROM effect_receipts WHERE id=?',(fr['receipt_id'],)).fetchone()
   recv_mod.record_checkpoint(client_db,{'at':at,'checkpoint':{'contract_id':cid,'receipt_id':r['id'],'ticket_id':r['ticket_id'],'effect_id':r['effect_id'],'body_hash':stream['body_hash'],'through_offset':through,'receipt_proof':{'id':r['id'],'contract_id':r['contract_id'],'ticket_id':r['ticket_id'],'effect_id':r['effect_id'],'status':r['status']}}})
  d=recv_mod.deliver(client_db,{'at':at,'segment':{'contract_id':cid,'offset':fr['offset'],'length':fr['length'],'body':fr['body'],'body_digest':fr['body_digest'],'effect_id':fr['effect_id'],'ticket_id':fr['ticket_id'],'receipt_id':fr['receipt_id'],'body_hash':stream['body_hash'],'end_marker':fr['end_marker']}})
  resent.append({'offset':fr['offset'],'length':fr['length'],'state':d['state'],'reasons':d.get('reasons',[])})
 new_end=recv_mod._contiguous_end(client_db,cid)
 result={'contract_id':cid,'receiver_proven_end_before':ack_end,'receiver_proven_end_after':new_end,'resent':resent,'skipped':skipped}
 event(db,'stream-resume',cid,f,'resumed',{k:v for k,v in result.items() if k!='contract_id'})
 return result
def stream_report(db,contract_id):
 stream=db.execute('SELECT * FROM stream_registry WHERE contract_id=?',(contract_id,)).fetchone()
 if not stream:return {'contract_id':contract_id,'found':False}
 frames=[dict(r) for r in db.execute('SELECT * FROM stream_frames WHERE contract_id=? ORDER BY offset,ticket_id',(contract_id,))]
 return {'contract_id':contract_id,'stream':dict(stream),'frames':frames}

