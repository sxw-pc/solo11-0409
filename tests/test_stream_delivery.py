import copy,json
from pathlib import Path
import pytest
from hedge_merge.__main__ import run
from hedge_merge.store import connect,bdigest
from hedge_merge import receiver
from hedge_merge.results import open_stream,offer_segment,resume_stream,stream_report
from hedge_merge.budgets import cancel
ROOT=Path(__file__).parents[1]
def fixture(name):return json.loads((ROOT/'fixtures'/name).read_text(encoding='utf-8'))
def setup_server(server_db,tmp_path,capacity=2):
 f=fixture('demo-ok.json')
 c=run(server_db,'contract',f['contract']);run(server_db,'budget',f['window'])
 run(server_db,'ticket',f['tickets'][0]);run(server_db,'ticket',f['tickets'][1])
 return f,c
def committed_receipt(f,ticket_id,receipt_id,effect_id,at,body_hash,extra=None):
 base=copy.deepcopy(f['receipts'][0])['receipt']
 base.update(id=receipt_id,ticket_id=ticket_id,effect_id=effect_id,status='committed',received_at=at,body_hash=body_hash,response={'state':'paid','amount':100})
 if extra:base.update(extra)
 return {'receipt':base}
def frame(contract_id,offset,body,ticket_id,receipt_id,effect_id,body_hash,end=False):
 if isinstance(body,str):body=body.encode('utf-8')
 return {'segment':{'contract_id':contract_id,'offset':offset,'body':body,'length':len(body),'body_digest':bdigest(body),'ticket_id':ticket_id,'receipt_id':receipt_id,'effect_id':effect_id,'body_hash':body_hash,'end_marker':1 if end else 0}}
def checkpoint(contract_id,receipt_id,ticket_id,effect_id,body_hash,through_offset,at):
 return {'at':at,'checkpoint':{'contract_id':contract_id,'receipt_id':receipt_id,'ticket_id':ticket_id,'effect_id':effect_id,'body_hash':body_hash,'status':'committed','through_offset':through_offset}}
def deliver_with(server_db,client_db,fr,at,through):
 with connect(server_db) as sdb:
  offer=offer_segment(sdb,{'at':at,'segment':fr['segment']})
  proof_row=sdb.execute('SELECT * FROM effect_receipts WHERE id=?',(fr['segment']['receipt_id'],)).fetchone()
 proof={'id':proof_row['id'],'contract_id':proof_row['contract_id'],'ticket_id':proof_row['ticket_id'],'effect_id':proof_row['effect_id'],'status':proof_row['status']}
 with connect(client_db) as cdb:
  cp=checkpoint(fr['segment']['contract_id'],fr['segment']['receipt_id'],fr['segment']['ticket_id'],fr['segment']['effect_id'],fr['segment']['body_hash'],through,at)
  cp['checkpoint']['receipt_proof']=proof
  rcp=receiver.record_checkpoint(cdb,cp)
  assert rcp['state'] in ('recorded','extended','idempotent')
  d=receiver.deliver(cdb,{'at':at,'segment':fr['segment']})
 return offer,d
def test_restart_with_lost_ack_keeps_byte_uniqueness(tmp_path):
 server_db=tmp_path/'server.db';client_db=tmp_path/'receiver.db'
 f,c=setup_server(server_db,tmp_path)
 r1=committed_receipt(f,'t-1','rcpt-a','effect-1',40,c['body_hash'])
 r2=committed_receipt(f,'t-2','rcpt-b','effect-1',45,c['body_hash'])
 run(server_db,'receipt',r1);run(server_db,'receipt',r2)
 with connect(server_db) as sdb:open_stream(sdb,{'at':46,'contract_id':'req-1'})
 with connect(client_db) as cdb:
  receiver.pin_intent(cdb,{'at':47,'contract':{'id':'req-1','body_hash':c['body_hash']}})
 full=b'0123456789ABCDEFGHIJ'
 parts=[full[0:10],full[10:15],full[15:20]]
 f0=frame('req-1',0,parts[0],'t-1','rcpt-a','effect-1',c['body_hash'])
 offer,d0=deliver_with(server_db,client_db,f0,48,10)
 assert offer['state']=='accepted' and d0['state']=='delivered' and d0['contiguous_end']==10
 # server exits right after sending; ack is lost. Re-open both databases (simulated restart).
 f1=frame('req-1',10,parts[1],'t-2','rcpt-b','effect-1',c['body_hash'])
 f2=frame('req-1',15,parts[2],'t-2','rcpt-b','effect-1',c['body_hash'],end=True)
 deliver_with(server_db,client_db,f1,52,15)
 deliver_with(server_db,client_db,f2,53,20)
 with connect(client_db) as cdb:
  p=receiver.prefix(cdb,'req-1');fin=receiver.finalize(cdb,'req-1')
 assert p['bytes']==full and p['contiguous_end']==20
 assert fin['state']=='complete' and fin['effect_id']=='effect-1'
 # reconnect: server only knows receiver's durable contiguous evidence; replay must be idempotent
 with connect(server_db) as sdb,connect(client_db) as cdb2:
  resume=resume_stream(sdb,cdb2,{'at':60,'contract_id':'req-1','checkpoint_through':{'rcpt-a':10,'rcpt-b':20}})
 assert resume['receiver_proven_end_before']==20
 assert all(x['reason']=='already-in-proven-prefix' for x in resume['skipped'])
 assert resume['resent']==[]
 with connect(client_db) as cdb:
  assert receiver.prefix(cdb,'req-1')['bytes']==full
  assert receiver.finalize(cdb,'req-1')['length']==20
def test_missing_segment_holds_prefix_and_no_partial_success(tmp_path):
 server_db=tmp_path/'server.db';client_db=tmp_path/'receiver.db'
 f,c=setup_server(server_db,tmp_path)
 run(server_db,'receipt',committed_receipt(f,'t-2','rcpt-b','effect-1',45,c['body_hash']))
 with connect(server_db) as sdb:open_stream(sdb,{'at':46,'contract_id':'req-1'})
 with connect(client_db) as cdb:receiver.pin_intent(cdb,{'at':47,'contract':{'id':'req-1','body_hash':c['body_hash']}})
 f0=frame('req-1',0,b'0123456789','t-2','rcpt-b','effect-1',c['body_hash'])
 f2=frame('req-1',15,b'KLMNO','t-2','rcpt-b','effect-1',c['body_hash'],end=True)
 _,d0=deliver_with(server_db,client_db,f0,48,10)
 assert d0['state']=='delivered'
 _,d2=deliver_with(server_db,client_db,f2,50,20)
 assert d2['state']=='rejected' and 'non-contiguous-offset' in d2['reasons']
 with connect(client_db) as cdb:
  p=receiver.prefix(cdb,'req-1');fin=receiver.finalize(cdb,'req-1')
 assert p['bytes']==b'0123456789' and p['contiguous_end']==10
 assert fin['state']=='stream-open'
 # fill the gap; prefix advances only to the end of the middle segment, the tail is still missing
 f1=frame('req-1',10,b'ABCDE','t-2','rcpt-b','effect-1',c['body_hash'])
 _,d1=deliver_with(server_db,client_db,f1,55,15)
 assert d1['state']=='delivered'
 with connect(client_db) as cdb:
  p=receiver.prefix(cdb,'req-1')
  assert p['contiguous_end']==15 and p['bytes']==b'0123456789ABCDE'
  assert receiver.finalize(cdb,'req-1')['state']=='stream-open'
  # re-send the earlier-rejected tail now that continuity reaches its offset
  d2b=receiver.deliver(cdb,{'at':56,'segment':f2['segment']})
  assert d2b['state']=='delivered'
  fin=receiver.finalize(cdb,'req-1')
 assert fin['state']=='complete' and fin['bytes']==b'0123456789ABCDEKLMNO'
def test_same_offset_different_bytes_cannot_overwrite(tmp_path):
 server_db=tmp_path/'server.db';client_db=tmp_path/'receiver.db'
 f,c=setup_server(server_db,tmp_path)
 run(server_db,'receipt',committed_receipt(f,'t-1','rcpt-a','effect-1',40,c['body_hash']))
 run(server_db,'receipt',committed_receipt(f,'t-2','rcpt-b','effect-1',45,c['body_hash']))
 with connect(server_db) as sdb:open_stream(sdb,{'at':46,'contract_id':'req-1'})
 with connect(client_db) as cdb:receiver.pin_intent(cdb,{'at':47,'contract':{'id':'req-1','body_hash':c['body_hash']}})
 good=frame('req-1',0,b'0123456789','t-1','rcpt-a','effect-1',c['body_hash'])
 _,dg=deliver_with(server_db,client_db,good,48,10)
 assert dg['state']=='delivered'
 evil=frame('req-1',0,b'XXXXXXXXXX','t-2','rcpt-b','effect-1',c['body_hash'])
 with connect(server_db) as sdb:
  o=offer_segment(sdb,{'at':49,'segment':evil['segment']})
 assert o['state']=='accepted'
 with connect(client_db) as cdb:
  cp=checkpoint('req-1','rcpt-b','t-2','effect-1',c['body_hash'],10,49)
  with connect(server_db) as sdb:
   rr=sdb.execute("SELECT * FROM effect_receipts WHERE id='rcpt-b'").fetchone()
  cp['checkpoint']['receipt_proof']={'id':rr['id'],'contract_id':rr['contract_id'],'ticket_id':rr['ticket_id'],'effect_id':rr['effect_id'],'status':rr['status']}
  receiver.record_checkpoint(cdb,cp)
  de=receiver.deliver(cdb,{'at':49,'segment':evil['segment']})
 assert de['state']=='rejected' and 'same-offset-divergent-bytes' in de['reasons']
 with connect(client_db) as cdb:
  assert receiver.prefix(cdb,'req-1')['bytes']==b'0123456789'
  # exact re-send of the original is still idempotent
  again=receiver.deliver(cdb,{'at':50,'segment':good['segment']})
 assert again['state']=='duplicate'
 with connect(client_db) as cdb:assert receiver.prefix(cdb,'req-1')['bytes']==b'0123456789'
def test_checkpoint_switch_between_attempts_keeps_one_prefix(tmp_path):
 server_db=tmp_path/'server.db';client_db=tmp_path/'receiver.db'
 f,c=setup_server(server_db,tmp_path)
 run(server_db,'receipt',committed_receipt(f,'t-1','rcpt-a','effect-1',40,c['body_hash']))
 run(server_db,'receipt',committed_receipt(f,'t-2','rcpt-b','effect-1',48,c['body_hash']))
 with connect(server_db) as sdb:open_stream(sdb,{'at':49,'contract_id':'req-1'})
 with connect(client_db) as cdb:receiver.pin_intent(cdb,{'at':50,'contract':{'id':'req-1','body_hash':c['body_hash']}})
 a0=frame('req-1',0,b'01234','t-1','rcpt-a','effect-1',c['body_hash'])
 _,d=deliver_with(server_db,client_db,a0,51,5);assert d['state']=='delivered'
 a1=frame('req-1',5,b'56789','t-1','rcpt-a','effect-1',c['body_hash'])
 _,d=deliver_with(server_db,client_db,a1,52,10);assert d['state']=='delivered'
 # hedge attempt t-2 loses contact after checkpoint 10, then re-emerges; switch provenance at offset 10
 b2=frame('req-1',10,b'ABCDE','t-2','rcpt-b','effect-1',c['body_hash'])
 _,d=deliver_with(server_db,client_db,b2,56,15);assert d['state']=='delivered'
 b3=frame('req-1',15,b'FGHIJ','t-2','rcpt-b','effect-1',c['body_hash'],end=True)
 _,d=deliver_with(server_db,client_db,b3,57,20);assert d['state']=='delivered'
 with connect(client_db) as cdb:
  p=receiver.prefix(cdb,'req-1');fin=receiver.finalize(cdb,'req-1')
 assert p['bytes']==b'0123456789ABCDEFGHIJ' and p['single_effect']
 assert fin['state']=='complete' and fin['effect_id']=='effect-1'
 # late out-of-order duplicate from the old attempt at a covered offset is absorbed
 late=frame('req-1',5,b'56789','t-1','rcpt-a','effect-1',c['body_hash'])
 with connect(client_db) as cdb:
  dup=receiver.deliver(cdb,{'at':60,'segment':late['segment']})
 assert dup['state']=='duplicate'
 with connect(client_db) as cdb:assert receiver.prefix(cdb,'req-1')['length']==20
def test_uncommitted_fast_response_cannot_be_exposed(tmp_path):
 server_db=tmp_path/'server.db';client_db=tmp_path/'receiver.db'
 f,c=setup_server(server_db,tmp_path)
 accepted=copy.deepcopy(f['receipts'][0]);accepted['receipt'].update(id='rcpt-fast',ticket_id='t-1',effect_id='effect-1',status='accepted',received_at=38,body_hash=c['body_hash'])
 run(server_db,'receipt',accepted)
 with connect(server_db) as sdb:open_stream(sdb,{'at':39,'contract_id':'req-1'})
 fast=frame('req-1',0,b'0123456789','t-1','rcpt-fast','effect-1',c['body_hash'])
 with connect(server_db) as sdb:
  o=offer_segment(sdb,{'at':40,'segment':fast['segment']})
 assert o['state']=='rejected' and 'effect-not-committed' in o['reasons']
 with connect(client_db) as cdb:
  receiver.pin_intent(cdb,{'at':41,'contract':{'id':'req-1','body_hash':c['body_hash']}})
  forged=checkpoint('req-1','rcpt-fast','t-1','effect-1',c['body_hash'],10,42)
  no_proof=receiver.record_checkpoint(cdb,forged)
 assert no_proof['state']=='rejected' and 'missing-server-receipt-proof' in no_proof['reasons']
 # even carrying the real server receipt, an 'accepted' (uncommitted) effect cannot back a checkpoint
 with connect(server_db) as sdb:
  rr=sdb.execute("SELECT * FROM effect_receipts WHERE id='rcpt-fast'").fetchone()
 with connect(client_db) as cdb:
  forged['checkpoint']['receipt_proof']={'id':rr['id'],'contract_id':rr['contract_id'],'ticket_id':rr['ticket_id'],'effect_id':rr['effect_id'],'status':rr['status']}
  bad_cp=receiver.record_checkpoint(cdb,forged)
 assert bad_cp['state']=='rejected' and 'effect-not-committed' in bad_cp['reasons']
 # even a forged frame carrying that receipt id is refused by the receiver
 with connect(client_db) as cdb:
  d=receiver.deliver(cdb,{'at':43,'segment':fast['segment']})
 assert d['state']=='rejected' and 'unproven-effect' in d['reasons']
 with connect(client_db) as cdb:assert receiver.finalize(cdb,'req-1')['state']=='stream-open'
def test_two_attempts_cannot_stitch_unproven_content(tmp_path):
 server_db=tmp_path/'server.db';client_db=tmp_path/'receiver.db'
 f,c=setup_server(server_db,tmp_path)
 run(server_db,'receipt',committed_receipt(f,'t-1','rcpt-a','effect-1',40,c['body_hash']))
 run(server_db,'receipt',committed_receipt(f,'t-2','rcpt-b','effect-1',45,c['body_hash']))
 with connect(server_db) as sdb:open_stream(sdb,{'at':46,'contract_id':'req-1'})
 with connect(client_db) as cdb:receiver.pin_intent(cdb,{'at':47,'contract':{'id':'req-1','body_hash':c['body_hash']}})
 a0=frame('req-1',0,b'01234','t-1','rcpt-a','effect-1',c['body_hash'])
 _,d=deliver_with(server_db,client_db,a0,48,5);assert d['state']=='delivered'
 # t-2 checkpoint only proves through offset 10, so offset 15 is beyond any legal checkpoint
 b2=frame('req-1',10,b'ABCDE','t-2','rcpt-b','effect-1',c['body_hash'])
 b3=frame('req-1',15,b'FGHIJ','t-2','rcpt-b','effect-1',c['body_hash'],end=True)
 deliver_with(server_db,client_db,b2,50,10)
 with connect(server_db) as sdb:
  o=offer_segment(sdb,{'at':51,'segment':b3['segment']})
 assert o['state']=='accepted'
 # rcpt-b checkpoint (through 10) already established by the b2 delivery above; offset 15 exceeds it
 with connect(client_db) as cdb:
  d3=receiver.deliver(cdb,{'at':52,'segment':b3['segment']})
 assert d3['state']=='rejected' and 'checkpoint-does-not-cover-offset' in d3['reasons']
 with connect(client_db) as cdb:
  p=receiver.prefix(cdb,'req-1')
  assert p['contiguous_end']==5 and p['bytes']==b'01234'
  assert receiver.finalize(cdb,'req-1')['state']=='stream-open'
def test_cancel_couples_to_real_ticket_and_late_segments_stay_dead(tmp_path):
 server_db=tmp_path/'server.db';client_db=tmp_path/'receiver.db'
 f,c=setup_server(server_db,tmp_path)
 run(server_db,'receipt',committed_receipt(f,'t-1','rcpt-a','effect-1',40,c['body_hash']))
 with connect(server_db) as sdb:open_stream(sdb,{'at':46,'contract_id':'req-1'})
 with connect(client_db) as cdb:receiver.pin_intent(cdb,{'at':47,'contract':{'id':'req-1','body_hash':c['body_hash']}})
 a0=frame('req-1',0,b'01234','t-1','rcpt-a','effect-1',c['body_hash'])
 _,d=deliver_with(server_db,client_db,a0,48,5);assert d['state']=='delivered'
 # client read a committed checkpoint under t-1; now cancel the other hedge ticket
 with connect(server_db) as sdb,connect(client_db) as cdb:
  r=cancel(sdb,'t-2',52,cdb)
 assert r['state']=='cancelled'
 with connect(server_db) as sdb:
  assert sdb.execute("SELECT used FROM budget_windows WHERE id='window-1'").fetchone()[0]==1
  # cancellation cannot revive any new send under t-2
  late=frame('req-1',5,b'56789','t-2','rcpt-b','effect-1',c['body_hash'])
  o=offer_segment(sdb,{'at':55,'segment':late['segment']})
 assert o['state']=='rejected' and 'cancelled-ticket' in o['reasons']
 with connect(client_db) as cdb:
  d=receiver.deliver(cdb,{'at':56,'segment':late['segment']})
 assert d['state']=='rejected' and 'cancelled-ticket' in d['reasons']
 # prefix under the surviving attempt is unchanged
 with connect(client_db) as cdb:assert receiver.prefix(cdb,'req-1')['bytes']==b'01234'
 # late distinct committed receipt on the cancelled ticket is kept as incident evidence, not a win
 other=committed_receipt(f,'t-2','rcpt-late','effect-other',60,c['body_hash'])
 rr=run(server_db,'receipt',other)
 assert 'cancelled-ticket' in rr['reasons']
 with connect(server_db) as sdb:
  inc=sdb.execute("SELECT * FROM late_effect_incidents WHERE receipt_id='rcpt-late'").fetchone()
  assert inc is not None and inc['new_effect_id']=='effect-other' and inc['reason']=='cancelled-ticket-late-committed-effect'
  assert sdb.execute("SELECT verdict FROM result_decisions WHERE contract_id='req-1'").fetchone() is None
 decision=run(server_db,'result',{'contract_id':'req-1'})
 assert decision['verdict']=='committed' and decision['effect_id']=='effect-1'
 report=run(server_db,'report',{'contract_id':'req-1'})
 assert report['recomputed_verdict']=='committed' and report['evidence_ok']
 assert report['late_effect_incidents'][0]['new_effect_id']=='effect-other'
 # surviving attempt finishes the stream; cancel never changed the original prefix
 a1=frame('req-1',5,b'56789','t-1','rcpt-a','effect-1',c['body_hash'],end=True)
 _,d=deliver_with(server_db,client_db,a1,62,10);assert d['state']=='delivered'
 with connect(client_db) as cdb:
  fin=receiver.finalize(cdb,'req-1')
 assert fin['state']=='complete' and fin['bytes']==b'0123456789'
def test_resume_after_restart_replays_only_missing_and_preserves_order(tmp_path):
 server_db=tmp_path/'server.db';client_db=tmp_path/'receiver.db'
 f,c=setup_server(server_db,tmp_path)
 run(server_db,'receipt',committed_receipt(f,'t-1','rcpt-a','effect-1',40,c['body_hash']))
 run(server_db,'receipt',committed_receipt(f,'t-2','rcpt-b','effect-1',45,c['body_hash']))
 with connect(server_db) as sdb:open_stream(sdb,{'at':46,'contract_id':'req-1'})
 with connect(client_db) as cdb:receiver.pin_intent(cdb,{'at':47,'contract':{'id':'req-1','body_hash':c['body_hash']}})
 full=b'0123456789ABCDEFGHIJ'
 # offer everything out of order on the server side
 fr=[frame('req-1',10,full[10:15],'t-2','rcpt-b','effect-1',c['body_hash']),
     frame('req-1',0,full[0:10],'t-1','rcpt-a','effect-1',c['body_hash']),
     frame('req-1',15,full[15:20],'t-2','rcpt-b','effect-1',c['body_hash'],end=True)]
 with connect(server_db) as sdb:
  for x in fr:assert offer_segment(sdb,{'at':48,'segment':x['segment']})['state']=='accepted'
 # receiver only got the first ten bytes before losing contact (ack lost on the server's side)
 with connect(server_db) as sdb:
  rr=sdb.execute("SELECT * FROM effect_receipts WHERE id='rcpt-a'").fetchone()
 proof={'id':rr['id'],'contract_id':rr['contract_id'],'ticket_id':rr['ticket_id'],'effect_id':rr['effect_id'],'status':rr['status']}
 with connect(client_db) as cdb:
  cp=checkpoint('req-1','rcpt-a','t-1','effect-1',c['body_hash'],10,49);cp['checkpoint']['receipt_proof']=proof
  assert receiver.record_checkpoint(cdb,cp)['state']=='recorded'
  d=receiver.deliver(cdb,{'at':49,'segment':fr[1]['segment']});assert d['state']=='delivered'
 # full restart of both databases, then server replays from receiver's durable contiguous proof
 with connect(server_db) as sdb,connect(client_db) as cdb:
  resume=resume_stream(sdb,cdb,{'at':70,'contract_id':'req-1','checkpoint_through':{'rcpt-a':10,'rcpt-b':20}})
 assert resume['receiver_proven_end_before']==10 and resume['receiver_proven_end_after']==20
 assert [x['offset'] for x in resume['resent']]==[10,15]
 assert all(x['state']=='delivered' for x in resume['resent'])
 assert [x['offset'] for x in resume['skipped']]==[0]
 with connect(client_db) as cdb:
  fin=receiver.finalize(cdb,'req-1')
 assert fin['state']=='complete' and fin['bytes']==full
 # a second resume is a pure no-op: bytes stay unique
 with connect(server_db) as sdb,connect(client_db) as cdb:
  again=resume_stream(sdb,cdb,{'at':71,'contract_id':'req-1','checkpoint_through':{'rcpt-a':10,'rcpt-b':20}})
 assert again['resent']==[] and again['receiver_proven_end_after']==20
 with connect(client_db) as cdb:assert receiver.prefix(cdb,'req-1')['bytes']==full
