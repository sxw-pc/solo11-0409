import copy,json
from pathlib import Path
import pytest
import hedge_merge.store as source_module
from hedge_merge.__main__ import run
from hedge_merge.store import connect
ROOT=Path(__file__).parents[1]
def fixture(name):return json.loads((ROOT/'fixtures'/name).read_text(encoding='utf-8'))
def test_local_module():
 print(source_module.__file__)
 assert str(ROOT) in source_module.__file__

def test_committed_receipt_beats_earlier_accepted_response(tmp_path):
 r=run(tmp_path/'a.db','demo',fixture('demo-ok.json'))
 assert r['receipts'][0]['effect_status']=='accepted'
 assert r['decision']['verdict']=='committed'
 assert r['decision']['response']['state']=='paid'
 assert r['report']['evidence_ok']

def test_two_distinct_committed_effects_are_conflict(tmp_path):
 r=run(tmp_path/'a.db','demo',fixture('demo-double-effect.json'))
 assert r['decision']['verdict']=='conflict'
 assert r['decision']['response'] is None

def test_same_key_different_amount_is_not_a_retry(tmp_path):
 db=tmp_path/'a.db';run(db,'contract',fixture('contract-ok.json'))
 r=run(db,'contract',fixture('contract-conflict.json'))
 assert r['state']=='conflicted'
 assert 'same-key-different-intent' in r['reasons']

def test_unsafe_write_never_gets_second_ticket(tmp_path):
 db=tmp_path/'a.db';f=fixture('demo-ok.json')
 f['contract']['contract']['effect_class']='unsafe_write'
 run(db,'contract',f['contract']);run(db,'budget',f['window'])
 assert run(db,'ticket',f['tickets'][0])['state']=='reserved'
 r=run(db,'ticket',f['tickets'][1])
 assert r['state']=='reject' and 'effect-class-not-hedgeable' in r['reasons']

def test_too_early_or_after_deadline_does_not_spend_budget(tmp_path):
 db=tmp_path/'a.db';f=fixture('demo-ok.json')
 run(db,'contract',f['contract']);run(db,'budget',f['window'])
 run(db,'ticket',f['tickets'][0])
 early=copy.deepcopy(f['tickets'][1]);early['ticket'].update(id='too-early',issued_at=15)
 assert 'hedge-too-early' in run(db,'ticket',early)['reasons']
 late=copy.deepcopy(f['tickets'][1]);late['ticket'].update(id='too-late',issued_at=80)
 assert 'deadline-passed' in run(db,'ticket',late)['reasons']
 with connect(db) as conn:assert conn.execute('SELECT used FROM budget_windows').fetchone()[0]==1

def test_budget_exhausted_blocks_higher_attempt(tmp_path):
 db=tmp_path/'a.db';f=fixture('demo-ok.json');f['window']['window']['capacity']=1
 run(db,'contract',f['contract']);run(db,'budget',f['window']);run(db,'ticket',f['tickets'][0])
 assert 'budget-exhausted' in run(db,'ticket',f['tickets'][1])['reasons']

def test_cancel_returns_capacity_exactly_once(tmp_path):
 db=tmp_path/'a.db';f=fixture('demo-ok.json');run(db,'contract',f['contract']);run(db,'budget',f['window']);run(db,'ticket',f['tickets'][0])
 assert run(db,'cancel',{'ticket_id':'t-1','at':20})['state']=='cancelled'
 assert run(db,'cancel',{'ticket_id':'t-1','at':21})['idempotent']
 with connect(db) as conn:assert conn.execute('SELECT used FROM budget_windows').fetchone()[0]==0

def test_cancelled_ticket_late_receipt_cannot_win(tmp_path):
 db=tmp_path/'a.db';f=fixture('demo-ok.json');c=run(db,'contract',f['contract']);run(db,'budget',f['window']);run(db,'ticket',f['tickets'][0]);run(db,'cancel',{'ticket_id':'t-1','at':20})
 receipt=copy.deepcopy(f['receipts'][0]);receipt['receipt'].update(status='committed',body_hash=c['body_hash'])
 assert 'cancelled-ticket' in run(db,'receipt',receipt)['reasons']
 assert run(db,'result',{'contract_id':'req-1'})['verdict']=='pending'

def test_wrong_intent_hash_and_unlicensed_ticket_rejected(tmp_path):
 db=tmp_path/'a.db';f=fixture('demo-ok.json');run(db,'contract',f['contract']);run(db,'budget',f['window']);run(db,'ticket',f['tickets'][0])
 receipt=copy.deepcopy(f['receipts'][0]);receipt['receipt']['body_hash']='wrong'
 assert 'request-intent-mismatch' in run(db,'receipt',receipt)['reasons']
 receipt['receipt'].update(id='other',body_hash='wrong',ticket_id='invented')
 assert 'unlicensed-attempt' in run(db,'receipt',receipt)['reasons']

def test_contract_revocation_blocks_new_ticket_but_retains_result(tmp_path):
 db=tmp_path/'a.db';f=fixture('demo-ok.json');run(db,'demo',f)
 run(db,'revoke-contract',{'contract_id':'req-1','at':60})
 new=copy.deepcopy(f['tickets'][1]);new['ticket']['id']='t-3';new['ticket']['issued_at']=65
 assert 'contract-not-effective' in run(db,'ticket',new)['reasons']
 assert run(db,'report',{'contract_id':'req-1'})['decision']['verdict']=='committed'

def test_subsystems_have_independent_state(tmp_path):
 assert run(tmp_path/'contracts.db','contract',fixture('contract-ok.json'))['state']=='effective'
 assert run(tmp_path/'budget.db','budget',fixture('budget-ok.json'))['capacity']==2
 with connect(tmp_path/'contracts.db') as conn:assert conn.execute('SELECT COUNT(*) FROM budget_windows').fetchone()[0]==0
 with connect(tmp_path/'budget.db') as conn:assert conn.execute('SELECT COUNT(*) FROM request_contracts').fetchone()[0]==0

def test_report_detects_tampered_decision(tmp_path):
 db=tmp_path/'a.db';run(db,'demo',fixture('demo-ok.json'))
 with connect(db) as conn:conn.execute("UPDATE result_decisions SET verdict='conflict' WHERE contract_id='req-1'")
 r=run(db,'report',{'contract_id':'req-1'})
 assert r['recomputed_verdict']=='committed' and not r['evidence_ok']

def test_late_distinct_effect_is_incident_without_changing_client_response(tmp_path):
 db=tmp_path/'a.db';f=fixture('demo-ok.json');result=run(db,'demo',f)
 late=copy.deepcopy(f['receipts'][0]);late['receipt'].update(id='rcpt-late',ticket_id='t-1',effect_id='effect-other',status='committed',received_at=70,body_hash=result['contract']['body_hash'])
 assert run(db,'receipt',late)['state']=='recorded'
 report=run(db,'report',{'contract_id':'req-1'})
 assert report['decision']['effect_id']=='effect-1'
 assert report['late_effect_incidents'][0]['new_effect_id']=='effect-other'
 assert report['evidence_ok']
