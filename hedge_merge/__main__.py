import argparse,json
from pathlib import Path
from .store import connect
from .contracts import register,revoke
from .budgets import window,ticket,cancel
from .results import receipt,arbitrate,open_stream,offer_segment,establish_checkpoint,resume_stream,stream_report
from .receiver import pin_intent,record_checkpoint,ticket_cancelled,deliver,prefix,finalize
from .reports import report
def run(db_path,action,f,client_path=None):
 with connect(db_path) as db:
  if action=='contract':return register(db,f)
  if action=='revoke-contract':return revoke(db,f['contract_id'],f['at'])
  if action=='budget':return window(db,f)
  if action=='ticket':return ticket(db,f)
  if action=='cancel':
   if client_path is None:return cancel(db,f['ticket_id'],f['at'])
   with connect(client_path) as cdb:return cancel(db,f['ticket_id'],f['at'],cdb)
  if action=='receipt':return receipt(db,f)
  if action=='result':return arbitrate(db,f['contract_id'])
  if action=='report':return report(db,f['contract_id'])
  if action=='stream-open':return open_stream(db,f)
  if action=='stream-offer':return offer_segment(db,f)
  if action=='stream-report':return stream_report(db,f['contract_id'])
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
  if action.startswith('recv-') or action=='stream-resume':
   pass
  else:raise ValueError(action)
 if client_path is None:raise ValueError(action+' requires a receiver database')
 with connect(client_path) as cdb:
  if action=='recv-pin':return pin_intent(cdb,f)
  if action=='recv-checkpoint':return record_checkpoint(cdb,f)
  if action=='recv-cancel':return ticket_cancelled(cdb,f)
  if action=='recv-deliver':return deliver(cdb,f)
  if action=='recv-prefix':return prefix(cdb,f['contract_id'])
  if action=='recv-finalize':return finalize(cdb,f['contract_id'])
 with connect(db_path) as db2,connect(client_path) as cdb2:
  if action=='stream-resume':return resume_stream(db2,cdb2,f)
  if action=='recv-checkpoint-from-server':return establish_checkpoint(db2,cdb2,f)
 raise ValueError(action)
def main():
 p=argparse.ArgumentParser();p.add_argument('action',choices=['contract','revoke-contract','budget','ticket','cancel','receipt','result','report','demo','stream-open','stream-offer','stream-resume','stream-report','recv-pin','recv-checkpoint','recv-checkpoint-from-server','recv-cancel','recv-deliver','recv-prefix','recv-finalize'])
 p.add_argument('--fixture',default='fixtures/demo-ok.json');p.add_argument('--db',default='hedge.sqlite3');p.add_argument('--client-db',default='receiver.sqlite3')
 a=p.parse_args();f=json.loads(Path(a.fixture).read_text(encoding='utf-8'))
 print(json.dumps(run(a.db,a.action,f,a.client_db),ensure_ascii=False,sort_keys=True))
if __name__=='__main__':main()
