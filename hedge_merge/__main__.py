import argparse,json
from pathlib import Path
from .store import connect
from .contracts import register,revoke
from .budgets import (
 window,ticket,cancel,
 reserve_center,authorize_start,revoke_center,settle_center,
 escrow_hold,escrow_return,sync_escrow_grant,
 record_center_grant,request_start,confirm_start,apply_revocation,
 escrow_record_batch,reserve_escrow_local,start_escrow_local,
 revoke_escrow_local,finish,window_accounting,
)
from .results import receipt,arbitrate
from .reports import report

_ACTIONS={
 'contract':lambda db,f:register(db,f),
 'revoke-contract':lambda db,f:revoke(db,f['contract_id'],f['at']),
 'budget':lambda db,f:window(db,f),
 'ticket':lambda db,f:ticket(db,f),
 'cancel':lambda db,f:cancel(db,f['ticket_id'],f['at']),
 'receipt':lambda db,f:receipt(db,f),
 'result':lambda db,f:arbitrate(db,f['contract_id']),
 'report':lambda db,f:report(db,f['contract_id']),
 # 双执行器共享预算/托管开工协议
 'reserve-center':lambda db,f:reserve_center(db,f),
 'authorize-start':lambda db,f:authorize_start(db,f),
 'revoke-center':lambda db,f:revoke_center(db,f),
 'settle-center':lambda db,f:settle_center(db,f),
 'escrow-hold':lambda db,f:escrow_hold(db,f),
 'escrow-return':lambda db,f:escrow_return(db,f),
 'escrow-sync':lambda db,f:sync_escrow_grant(db,f),
 'exec-record-grant':lambda db,f:record_center_grant(db,f),
 'exec-request-start':lambda db,f:request_start(db,f),
 'exec-confirm-start':lambda db,f:confirm_start(db,f),
 'exec-apply-revocation':lambda db,f:apply_revocation(db,f),
 'escrow-record-batch':lambda db,f:escrow_record_batch(db,f),
 'escrow-local-reserve':lambda db,f:reserve_escrow_local(db,f),
 'escrow-local-start':lambda db,f:start_escrow_local(db,f),
 'escrow-local-revoke':lambda db,f:revoke_escrow_local(db,f),
 'finish':lambda db,f:finish(db,f),
 'accounting':lambda db,f:window_accounting(db,f['window_id']),
}

def run(db_path,action,f):
 with connect(db_path) as db:
  if action=='demo':
   c=register(db,f['contract']);w=window(db,f['window'])
   tickets=[ticket(db,x) for x in f['tickets']]
   receipts=[]
   for x in f['receipts']:
    x=dict(x);x['receipt']=dict(x['receipt']);x['receipt']['body_hash']=c['body_hash']
    receipts.append(receipt(db,x))
   decision=arbitrate(db,f['contract']['contract']['id'])
   return {'contract':c,'window':w,'tickets':tickets,'receipts':receipts,'decision':decision,
           'report':report(db,f['contract']['contract']['id'])}
  if action not in _ACTIONS:
   raise ValueError(action)
  return _ACTIONS[action](db,f)
def main():
 p=argparse.ArgumentParser()
 p.add_argument('action',choices=sorted(set(_ACTIONS)|{'demo'}))
 p.add_argument('--fixture',default='fixtures/demo-ok.json');p.add_argument('--db',default='hedge.sqlite3')
 a=p.parse_args();f=json.loads(Path(a.fixture).read_text(encoding='utf-8'))
 print(json.dumps(run(a.db,a.action,f),ensure_ascii=False,sort_keys=True))
if __name__=='__main__':main()
