import argparse,json
from pathlib import Path
from .store import connect
from .contracts import register,revoke
from .budgets import window,ticket,cancel
from .results import receipt,arbitrate
from .reports import report
def run(db_path,action,f):
 with connect(db_path) as db:
  if action=='contract':return register(db,f)
  if action=='revoke-contract':return revoke(db,f['contract_id'],f['at'])
  if action=='budget':return window(db,f)
  if action=='ticket':return ticket(db,f)
  if action=='cancel':return cancel(db,f['ticket_id'],f['at'])
  if action=='receipt':return receipt(db,f)
  if action=='result':return arbitrate(db,f['contract_id'])
  if action=='report':return report(db,f['contract_id'])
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
 raise ValueError(action)
def main():
 p=argparse.ArgumentParser();p.add_argument('action',choices=['contract','revoke-contract','budget','ticket','cancel','receipt','result','report','demo'])
 p.add_argument('--fixture',default='fixtures/demo-ok.json');p.add_argument('--db',default='hedge.sqlite3')
 a=p.parse_args();f=json.loads(Path(a.fixture).read_text(encoding='utf-8'))
 print(json.dumps(run(a.db,a.action,f),ensure_ascii=False,sort_keys=True))
if __name__=='__main__':main()
