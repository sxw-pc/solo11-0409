from .store import digest,event
from . import results as _results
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
def cancel(db,ticket_id,at):
 t=db.execute('SELECT * FROM attempt_tickets WHERE id=?',(ticket_id,)).fetchone()
 if not t:raise ValueError('unknown ticket')
 if t['state']=='cancelled':return {'id':ticket_id,'state':'cancelled','idempotent':True}
 if t['state']=='completed':return {'id':ticket_id,'state':'completed','reason':'already-completed'}
 db.execute("UPDATE attempt_tickets SET state='cancelled' WHERE id=?",(ticket_id,))
 db.execute('UPDATE budget_windows SET used=used-1 WHERE id=?',(t['window_id'],))
 result={'id':ticket_id,'state':'cancelled','at':at}
 event(db,'ticket-cancel',ticket_id,result,'cancelled',result)
 return result

# ---------------------------------------------------------------------------
# 双执行器开工协议：中心模式(center)与托管模式(escrow)
#
# 每个库都执行同一份 DDL，但写入方不同：
#   中心库  ：窗口容量、center 授权台账、escrow_batches、撤销与结算证据
#   执行器库：本地 grant 台账、escrow_batches 镜像、effect_receipts(结束事实)
#
# 授权状态机只允许前进：
#   reserved -> started -> committed | failed
#   reserved -> revoked
# 已开工(started)的席位不可回收；只有可验证撤销的 reserved 席位能归还容量。
# ---------------------------------------------------------------------------

MODES=('center','escrow')
LIVE_STATES=('reserved','started')          # 有效授权（仍占席位）
TERMINAL_STATES=('committed','failed','revoked')
# 状态序，防止晚到/重传消息把授权状态回退
_RANK={'reserved':1,'revoked':2,'started':3,'committed':4,'failed':4}


def _grant(db,grant_id):
 return db.execute('SELECT * FROM budget_grants WHERE id=?',(grant_id,)).fetchone()


def _window(db,window_id):
 return db.execute('SELECT * FROM budget_windows WHERE id=?',(window_id,)).fetchone()


def _next_fence(db,window_id,executor_id):
 row=db.execute('SELECT COALESCE(MAX(fence_token),0)+1 AS n FROM budget_grants WHERE window_id=?',(window_id,)).fetchone()
 return int(row['n'])


def _center_live(db,window_id):
 # 中心模式占座：除已可验证撤销外的全部授权。已开工/已结算（含失败）的席位
 # 按原费用规则保留占用，只有 reserved 被撤销后才归还，因此这里必须含终态。
 row=db.execute("SELECT COUNT(*) AS n FROM budget_grants WHERE window_id=? AND mode='center' AND state!='revoked'",(window_id,)).fetchone()
 return int(row['n'])


def _escrow_held(db,window_id):
 # 托管给执行器的份额：批次创建即守恒扣减，归还前中心不得再授出
 row=db.execute('SELECT COALESCE(SUM(amount-returned),0) AS n FROM escrow_batches WHERE window_id=?',(window_id,)).fetchone()
 return int(row['n'])


def _batch_used(db,batch_id):
 # 批次内仍占座的授权：除可验证撤销外的全部状态（终态也永久占座，失败不释放）
 return int(db.execute("SELECT COUNT(*) AS n FROM budget_grants WHERE batch_id=? AND state!='revoked'",(batch_id,)).fetchone()['n'])


def _insert_grant(db,*,grant_id,window_id,tenant,executor_id,contract_id,mode,state,token,attempt_no,issued_at,deadline,batch_id):
 db.execute(
  'INSERT INTO budget_grants(id,window_id,tenant,executor_id,contract_id,mode,state,fence_token,attempt_no,issued_at,deadline,updated_at,batch_id,receipt_id,effect_id)'
  ' VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
  (grant_id,window_id,tenant,executor_id,contract_id,mode,state,token,attempt_no,issued_at,deadline,issued_at,batch_id,None,None))


def _advance_state(db,g,new_state,at):
 if _RANK[new_state]>_RANK[g['state']]:
  db.execute('UPDATE budget_grants SET state=?,updated_at=? WHERE id=?',(new_state,at,g['id']))
  return True
 return False


# ============================ 中心模式：额度台侧 ============================

def reserve_center(db,f):
 """预留：额度台在自己的库里发一份 center 授权（尚未开工，可被可验证撤销）。"""
 g=f['grant'];w=_window(db,g['window_id'])
 prior=_grant(db,g['id'])
 if prior:
  return {'id':g['id'],'state':prior['state'],'fence_token':prior['fence_token'],'idempotent':True}
 reasons=[]
 if not w:
  reasons.append('unknown-budget-window')
 elif w['tenant']!=g['tenant']:
  reasons.append('wrong-tenant-budget')
 elif not w['opens_at']<=g['issued_at']<w['closes_at']:
  reasons.append('outside-budget-window')
 if g['mode']!='center':
  reasons.append('not-center-mode')
 if g['issued_at']>=g['deadline']:
  reasons.append('deadline-passed')
 if not reasons and _center_live(db,g['window_id'])+_escrow_held(db,g['window_id'])>=w['capacity']:
  reasons.append('budget-exhausted')
 if reasons:
  result={'id':g['id'],'state':'reject','reasons':reasons}
  event(db,'grant-reserve',g['id'],f,'reject',result)
  return result
 token=_next_fence(db,g['window_id'],g['executor_id'])
 _insert_grant(db,grant_id=g['id'],window_id=g['window_id'],tenant=g['tenant'],executor_id=g['executor_id'],
               contract_id=g['contract_id'],mode='center',state='reserved',token=token,
               attempt_no=g.get('attempt_no',1),issued_at=g['issued_at'],deadline=g['deadline'],batch_id=None)
 result={'id':g['id'],'state':'reserved','fence_token':token}
 event(db,'grant-reserve',g['id'],f,'reserved',result)
 return result


def authorize_start(db,f):
 """开工点核实：只有中心持久确认 started 之后，执行器才被允许实际开工。

 开工确认丢失时执行器重传同一 (grant_id, fence_token, at)，返回幂等结果，
 不会产生第二份授权；已撤销授权在开工点被拒绝。"""
 grant_id=f['grant_id'];at=f['at']
 g=_grant(db,grant_id)
 if not g:
  raise ValueError('unknown grant')
 if g['mode']!='center':
  raise ValueError('not a center-mode grant')
 if g['executor_id']!=f['executor_id']:
  result={'id':grant_id,'state':'reject','reasons':['grant-owned-by-other-executor']}
  event(db,'grant-start',grant_id,f,'reject',result)
  return result
 token=f['fence_token']
 if token!=g['fence_token']:
  result={'id':grant_id,'state':'reject','reasons':['fence-token-mismatch']}
  event(db,'grant-start',grant_id,f,'reject',result)
  return result
 if g['state'] in ('started','committed','failed'):
  # 重传的开工确认：已开工/已结算，幂等返回同一份令牌（载荷与首次确认同构）
  return {'grant_id':grant_id,'executor_id':g['executor_id'],'state':g['state'],
          'fence_token':token,'at':g['updated_at'],'idempotent':True}
 if g['state']=='revoked':
  result={'id':grant_id,'state':'reject','reasons':['grant-revoked']}
  event(db,'grant-start',grant_id,f,'reject',result)
  return result
 _advance_state(db,g,'started',at)
 result={'grant_id':grant_id,'executor_id':g['executor_id'],'state':'started',
         'fence_token':token,'at':at}
 event(db,'grant-start',grant_id,f,'started',result)
 return result


def revoke_center(db,f):
 """可验证撤销：只对未开工(reserved)授权生效，落库撤销证据。

 已开工许可不会被回收，因此离线/晚到确认不可能让同一份席位被再授一次。"""
 grant_id=f['grant_id'];at=f['at'];reason=f.get('reason','cancelled')
 g=_grant(db,grant_id)
 if not g:
  raise ValueError('unknown grant')
 prior=db.execute('SELECT * FROM grant_revocations WHERE grant_id=?',(grant_id,)).fetchone()
 if prior:
  evidence={'grant_id':grant_id,'window_id':g['window_id'],'executor_id':g['executor_id'],
            'fence_token':g['fence_token'],'at':prior['at'],'reason':prior['reason']}
  return {'id':grant_id,'state':'revoked','evidence':evidence,
          'evidence_hash':prior['evidence_hash'],'idempotent':True}
 if g['state']!='reserved':
  result={'id':grant_id,'state':g['state'],'reasons':['not-revocable-in-state']}
  event(db,'grant-revoke',grant_id,f,'reject',result)
  return result
 evidence={'grant_id':grant_id,'window_id':g['window_id'],'executor_id':g['executor_id'],
           'fence_token':g['fence_token'],'at':at,'reason':reason}
 h=digest(evidence)
 db.execute('INSERT INTO grant_revocations VALUES (?,?,?,?)',(grant_id,at,reason,h))
 _advance_state(db,g,'revoked',at)
 result={'id':grant_id,'state':'revoked','evidence':evidence,'evidence_hash':h}
 event(db,'grant-revoke',grant_id,f,'revoked',result)
 return result


def settle_center(db,f):
 """中心登记执行器的真实结束事实。

 中心不能凭空把未知票据改成免费：grant 必须是自己发过的，回执必须由执行器
 带来且状态为终态(committed/failed)，重复回执按 receipt_id 幂等去重。"""
 s=f['settlement']
 prior=db.execute('SELECT * FROM grant_settlements WHERE receipt_id=?',(s['receipt_id'],)).fetchone()
 if prior:
  return {'receipt_id':s['receipt_id'],'grant_id':s['grant_id'],'state':prior['status'],'idempotent':True}
 g=_grant(db,s['grant_id'])
 if not g:
  raise ValueError('unknown grant')
 if g['window_id']!=s['window_id'] or g['executor_id']!=s['executor_id'] or g['contract_id']!=s['contract_id']:
  raise ValueError('settlement does not match grant')
 if s['status'] not in ('committed','failed'):
  raise ValueError('only terminal receipts settle a grant')
 if g['state'] in ('committed','failed'):
  # 同一 grant 的另一条终态回执：不覆盖首个结束事实，仅登记（归并由 results 层仲裁）
  pass
 if g['state']=='revoked':
  raise ValueError('revoked grant cannot settle')
 if g['state']=='reserved':
  raise ValueError('grant never started')
 if s['receipt_hash']!=digest(s['receipt']):
  raise ValueError('receipt hash mismatch')
 db.execute('INSERT INTO grant_settlements VALUES (?,?,?,?,?,?,?,?,?)',
            (s['receipt_id'],s['grant_id'],s['contract_id'],s['window_id'],s['executor_id'],
             s['effect_id'],s['status'],s['receipt_hash'],s['received_at']))
 if g['state']=='started':
  _advance_state(db,g,s['status'],s['received_at'])
 db.execute('UPDATE budget_grants SET receipt_id=?,effect_id=?,updated_at=? WHERE id=?',
            (s['receipt_id'],s['effect_id'],s['received_at'],s['grant_id']))
 result={'receipt_id':s['receipt_id'],'grant_id':s['grant_id'],'state':s['status']}
 event(db,'grant-settle',s['grant_id'],f,s['status'],result)
 return result


def escrow_hold(db,f):
 """托管：把可证明守恒的一份份额交给执行器，中心当场扣减并不得再授出。"""
 b=f['batch'];w=_window(db,b['window_id'])
 prior=db.execute('SELECT * FROM escrow_batches WHERE id=?',(b['id'],)).fetchone()
 if prior:
  return {'id':b['id'],'amount':prior['amount'],'returned':prior['returned'],'idempotent':True}
 if not w:
  raise ValueError('unknown budget window')
 if b['amount']<=0:
  raise ValueError('escrow amount must be positive')
 if w['tenant']!=b['tenant']:
  raise ValueError('wrong-tenant-budget')
 if _center_live(db,b['window_id'])+_escrow_held(db,b['window_id'])+b['amount']>w['capacity']:
  raise ValueError('escrow exceeds window capacity')
 db.execute('INSERT INTO escrow_batches VALUES (?,?,?,?,?,?,?)',
            (b['id'],b['window_id'],b['tenant'],b['executor_id'],b['amount'],0,b['at']))
 result={'id':b['id'],'amount':b['amount'],'returned':0}
 event(db,'escrow-hold',b['id'],f,'held',result)
 return result


def escrow_return(db,f):
 """归还托管份额：中心只接受执行器证明仍可回收(reserved)的席位。"""
 r=f['return']
 prior=db.execute('SELECT * FROM escrow_returns WHERE id=?',(r['id'],)).fetchone()
 if prior:
  return {'id':r['id'],'idempotent':True,'seats':prior['seats']}
 b=db.execute('SELECT * FROM escrow_batches WHERE id=?',(r['batch_id'],)).fetchone()
 if not b:
  raise ValueError('unknown escrow batch')
 if b['executor_id']!=r['executor_id']:
  raise ValueError('batch owned by other executor')
 live=_batch_used(db,r['batch_id'])
 free=b['amount']-b['returned']-int(live)
 if r['seats']<=0 or r['seats']>free:
  raise ValueError('return exceeds reclaimable escrow seats')
 db.execute('INSERT INTO escrow_returns VALUES (?,?,?,?,?)',(r['id'],r['batch_id'],r['executor_id'],r['seats'],r['at']))
 db.execute('UPDATE escrow_batches SET returned=returned+? WHERE id=?',(r['seats'],r['batch_id']))
 result={'id':r['id'],'seats':r['seats'],'batch_id':r['batch_id'],'idempotent':False}
 event(db,'escrow-return',r['id'],f,'returned',result)
 return result


def sync_escrow_grant(db,f):
 """执行器重连后同步本地 escrow 授权（状态只能前进，幂等）。"""
 g=f['grant'];prior=_grant(db,g['id'])
 if not prior:
  b=db.execute('SELECT * FROM escrow_batches WHERE id=?',(g['batch_id'],)).fetchone()
  if not b:
   raise ValueError('unknown escrow batch')
  used=_batch_used(db,g['batch_id'])
  if used>=b['amount']-b['returned']:
   raise ValueError('escrow batch exhausted')
  if b['window_id']!=g['window_id'] or b['executor_id']!=g['executor_id']:
   raise ValueError('grant does not match escrow batch')
  _insert_grant(db,grant_id=g['id'],window_id=g['window_id'],tenant=g['tenant'],executor_id=g['executor_id'],
                contract_id=g['contract_id'],mode='escrow',state=g['state'],token=g['fence_token'],
                attempt_no=g.get('attempt_no',1),issued_at=g['issued_at'],deadline=g['deadline'],
                batch_id=g['batch_id'])
  db.execute('UPDATE budget_grants SET updated_at=? WHERE id=?',(g.get('updated_at',g['issued_at']),g['id']))
  result={'id':g['id'],'state':g['state'],'idempotent':False}
  event(db,'escrow-sync',g['id'],f,'synced',result)
  return result
 if g['state'] not in _RANK:
  raise ValueError('unknown grant state')
 changed=_advance_state(db,prior,g['state'],g.get('updated_at',prior['updated_at']))
 # 仅当执行器带来真实回执标识时才补登记结算，避免合成主键与真实 receipt_id 冲突
 if g['state'] in ('committed','failed') and g.get('receipt_id'):
  db.execute('INSERT OR IGNORE INTO grant_settlements VALUES (?,?,?,?,?,?,?,?,?)',
             (g['receipt_id'],g['id'],g['contract_id'],g['window_id'],g['executor_id'],
              g.get('effect_id') or '',g['state'],'',g.get('updated_at',prior['updated_at'])))
 result={'id':g['id'],'state':g['state'],'idempotent':not changed}
 event(db,'escrow-sync',g['id'],f,g['state'],result)
 return result


# ============================ 执行器侧 ============================

def record_center_grant(db,f):
 """执行器把额度台发来的 center 授权（含围栏令牌）落到自己的库。"""
 g=f['grant'];prior=_grant(db,g['id'])
 if prior:
  return {'id':g['id'],'state':prior['state'],'idempotent':True}
 if g['mode']!='center':
  raise ValueError('not a center-mode grant')
 _insert_grant(db,grant_id=g['id'],window_id=g['window_id'],tenant=g['tenant'],executor_id=g['executor_id'],
               contract_id=g['contract_id'],mode='center',state='reserved',token=g['fence_token'],
               attempt_no=g.get('attempt_no',1),issued_at=g['issued_at'],deadline=g['deadline'],batch_id=None)
 result={'id':g['id'],'state':'reserved'}
 event(db,'exec-grant-record',g['id'],f,'reserved',result)
 return result


def request_start(db,f):
 """执行器开工请求：返回要带给额度台的开工点核实载荷。

 中心模式下执行器本地不能自行开工——额度台离线时本函数直接拒绝，
 因此离线期间不会产生新的实际开工。"""
 g=_grant(db,f['grant_id'])
 if not g:
  raise ValueError('unknown grant')
 if g['executor_id']!=f['executor_id']:
  raise ValueError('grant owned by other executor')
 if g['mode']!='center':
  raise ValueError('not a center-mode grant')
 if g['state']=='revoked':
  return {'id':g['id'],'state':'reject','reasons':['grant-revoked']}
 if g['state'] in ('started','committed','failed'):
  return {'id':g['id'],'state':g['state'],'fence_token':g['fence_token'],'idempotent':True}
 return {'id':g['id'],'state':'need-center-authorization',
         'start_request':{'grant_id':g['id'],'executor_id':g['executor_id'],
                          'fence_token':g['fence_token'],'window_id':g['window_id'],'at':f['at']}}


def confirm_start(db,f):
 """执行器凭额度台的持久开工确认落本地 started；撤销/错令牌一律拒绝。"""
 ack=f['ack'];g=_grant(db,ack['grant_id'])
 if not g:
  raise ValueError('unknown grant')
 if g['executor_id']!=ack['executor_id']:
  raise ValueError('grant owned by other executor')
 if ack['fence_token']!=g['fence_token']:
  raise ValueError('fence-token-mismatch')
 if g['state']=='revoked':
  return {'id':g['id'],'state':'reject','reasons':['grant-revoked']}
 if g['state'] in ('started','committed','failed'):
  return {'id':g['id'],'state':g['state'],'idempotent':True}
 if ack['state']!='started':
  raise ValueError('center did not authorize start')
 _advance_state(db,g,'started',ack['at'])
 result={'id':g['id'],'state':'started','fence_token':g['fence_token'],'at':ack['at']}
 event(db,'exec-start',g['id'],f,'started',result)
 return result


def apply_revocation(db,f):
 """执行器核验中心签名的撤销证据后才释放未开工席位；已开工拒绝撤销。"""
 rv=f['revocation'];g=_grant(db,rv['grant_id'])
 if not g:
  raise ValueError('unknown grant')
 want=digest({'grant_id':rv['grant_id'],'window_id':g['window_id'],'executor_id':g['executor_id'],
              'fence_token':g['fence_token'],'at':rv['at'],'reason':rv['reason']})
 if rv['evidence_hash']!=want:
  raise ValueError('revocation evidence not verifiable')
 prior=db.execute('SELECT 1 FROM grant_revocations WHERE grant_id=?',(rv['grant_id'],)).fetchone()
 if prior:
  return {'id':rv['grant_id'],'state':'revoked','idempotent':True}
 if g['state']!='reserved':
  return {'id':rv['grant_id'],'state':g['state'],'reasons':['not-revocable-in-state']}
 db.execute('INSERT INTO grant_revocations VALUES (?,?,?,?)',(rv['grant_id'],rv['at'],rv['reason'],want))
 _advance_state(db,g,'revoked',rv['at'])
 result={'id':rv['grant_id'],'state':'revoked'}
 event(db,'exec-revoke',rv['grant_id'],f,'revoked',result)
 return result


def escrow_record_batch(db,f):
 """执行器镜像记录中心已托管给本执行器的份额。"""
 b=f['batch'];prior=db.execute('SELECT * FROM escrow_batches WHERE id=?',(b['id'],)).fetchone()
 if prior:
  return {'id':b['id'],'idempotent':True,'amount':prior['amount'],'returned':prior['returned']}
 db.execute('INSERT INTO escrow_batches VALUES (?,?,?,?,?,?,?)',
            (b['id'],b['window_id'],b['tenant'],b['executor_id'],b['amount'],0,b['at']))
 return {'id':b['id'],'amount':b['amount'],'returned':0}


def reserve_escrow_local(db,f):
 """托管模式本地发放：执行器离线也能从自己已拥有的份额里发授权。"""
 g=f['grant'];prior=_grant(db,g['id'])
 if prior:
  return {'id':g['id'],'state':prior['state'],'fence_token':prior['fence_token'],'idempotent':True}
 b=db.execute('SELECT * FROM escrow_batches WHERE id=?',(g['batch_id'],)).fetchone()
 if not b:
  raise ValueError('unknown escrow batch')
 if b['window_id']!=g['window_id'] or b['executor_id']!=g['executor_id']:
  raise ValueError('grant does not match escrow batch')
 live=_batch_used(db,g['batch_id'])
 if live>=b['amount']-b['returned']:
  result={'id':g['id'],'state':'reject','reasons':['escrow-exhausted']}
  event(db,'escrow-local-reserve',g['id'],f,'reject',result)
  return result
 token=_next_fence(db,g['window_id'],g['executor_id'])
 _insert_grant(db,grant_id=g['id'],window_id=g['window_id'],tenant=g['tenant'],executor_id=g['executor_id'],
               contract_id=g['contract_id'],mode='escrow',state='reserved',token=token,
               attempt_no=g.get('attempt_no',1),issued_at=g['issued_at'],deadline=g['deadline'],
               batch_id=g['batch_id'])
 result={'id':g['id'],'state':'reserved','fence_token':token}
 event(db,'escrow-local-reserve',g['id'],f,'reserved',result)
 return result


def start_escrow_local(db,f):
 """托管模式本地开工点：在执行器自己的库核实授权后开工，无需中心在线。"""
 grant_id=f['grant_id'];g=_grant(db,grant_id)
 if not g:
  raise ValueError('unknown grant')
 if g['executor_id']!=f['executor_id']:
  raise ValueError('grant owned by other executor')
 if g['mode']!='escrow':
  raise ValueError('not an escrow-mode grant')
 if g['state']=='revoked':
  return {'id':grant_id,'state':'reject','reasons':['grant-revoked']}
 if g['state'] in ('started','committed','failed'):
  return {'id':grant_id,'state':g['state'],'fence_token':g['fence_token'],'idempotent':True}
 _advance_state(db,g,'started',f['at'])
 result={'id':grant_id,'state':'started','fence_token':g['fence_token'],'at':f['at']}
 event(db,'escrow-local-start',grant_id,f,'started',result)
 return result


def revoke_escrow_local(db,f):
 """托管模式撤销未开工的本地授权，份额回到本地池（无中心证据、不可跨库冒用）。"""
 grant_id=f['grant_id'];at=f['at']
 g=_grant(db,grant_id)
 if not g:
  raise ValueError('unknown grant')
 prior=db.execute('SELECT 1 FROM grant_revocations WHERE grant_id=?',(grant_id,)).fetchone()
 if prior:
  return {'id':grant_id,'state':'revoked','idempotent':True}
 if g['state']!='reserved':
  return {'id':grant_id,'state':g['state'],'reasons':['not-revocable-in-state']}
 evidence={'grant_id':grant_id,'window_id':g['window_id'],'executor_id':g['executor_id'],
           'fence_token':g['fence_token'],'at':at,'reason':f.get('reason','local-cancel')}
 h=digest(evidence)
 db.execute('INSERT INTO grant_revocations VALUES (?,?,?,?)',(grant_id,at,f.get('reason','local-cancel'),h))
 _advance_state(db,g,'revoked',at)
 result={'id':grant_id,'state':'revoked'}
 event(db,'escrow-local-revoke',grant_id,f,'revoked',result)
 return result


def finish(db,f):
 """执行器按 results.receipt 落真实回执；终态回执同时结算对应授权。

 已开工失败按原费用规则结算（仍占席位）；中心永远无法单方面修改这里的事实。"""
 r=_results.receipt(db,f)
 if r.get('state')!='recorded':
  return {'receipt':r,'grant':None}
 rr=f['receipt']
 row=db.execute('SELECT * FROM effect_receipts WHERE id=?',(rr['id'],)).fetchone()
 g=_grant(db,rr['ticket_id'])
 if not g:
  return {'receipt':r,'grant':None}
 if g['state']=='revoked':
  # 已可验证撤销并归还的席位，晚到回执不能让授权复活
  return {'receipt':r,'grant':{'id':g['id'],'state':'revoked','settled':False}}
 if rr['status'] in ('committed','failed') and g['state']=='started':
  _advance_state(db,g,rr['status'],rr['received_at'])
  db.execute('UPDATE budget_grants SET receipt_id=?,effect_id=?,updated_at=? WHERE id=?',
             (rr['id'],rr['effect_id'],rr['received_at'],g['id']))
  evidence={'receipt':rr}
  db.execute('INSERT OR IGNORE INTO grant_settlements VALUES (?,?,?,?,?,?,?,?,?)',
             (rr['id'],g['id'],g['contract_id'],g['window_id'],g['executor_id'],
              rr['effect_id'],rr['status'],digest(evidence),rr['received_at']))
 g2=_grant(db,g['id'])
 return {'receipt':r,'grant':{'id':g2['id'],'state':g2['state'],'receipt_id':g2['receipt_id']}}


# ============================ 对账视图 ============================

def window_accounting(db,window_id):
 """窗口台账：有效授权、真实开工数、可回收份额，以及守恒不变量。

 席位只有两个去向：
   center_live  : 中心模式占座 = 除可验证撤销外的全部授权（reserved/started/
                  committed/failed）。已开工或已结算的席位按原费用规则保留，
                  失败也不释放；只有 reserved 被撤销才归还。
   escrow_held  : 托管给执行器的池位(amount-returned)，托管即守恒扣减，
                  再细分为已发本地授权(escrow_live)与尚未发授的池位(unissued)

 守恒配平：总已开工(含终态占用) + 仍可开工 == 有效授权总数 <= 窗口容量。
 """
 w=_window(db,window_id)
 if not w:
  raise ValueError('unknown budget window')
 def count(where,args=()):
  return int(db.execute('SELECT COUNT(*) AS n FROM budget_grants WHERE window_id=? '+where,(window_id,*args)).fetchone()['n'])
 center_reserved=count("AND mode='center' AND state='reserved'")
 center_started=count("AND mode='center' AND state='started'")
 center_terminal=count("AND mode='center' AND state IN ('committed','failed')")
 center_live=center_reserved+center_started+center_terminal
 escrow_reserved=count("AND mode='escrow' AND state='reserved'")
 escrow_started=count("AND mode='escrow' AND state='started'")
 escrow_terminal=count("AND mode='escrow' AND state IN ('committed','failed')")
 escrow_live=escrow_reserved+escrow_started+escrow_terminal
 rows=db.execute('SELECT amount,returned FROM escrow_batches WHERE window_id=?',(window_id,)).fetchall()
 escrow_held=sum(b['amount']-b['returned'] for b in rows)
 escrow_unissued=escrow_held-escrow_live          # 池中尚未发授的席位
 real_starts=center_started+center_terminal+escrow_started+escrow_terminal  # 总已开工（含终态占用）
 startable=center_reserved+escrow_reserved+escrow_unissued                  # 仍可开工
 valid=center_live+escrow_held                     # 有效授权（占座）总数
 reclaimable=startable                             # 未开工者皆可凭撤销/归还回收
 return {'window_id':window_id,'capacity':w['capacity'],
         'valid_authorizations':valid,
         'center_live':center_live,'escrow_held':escrow_held,
         'escrow_live':escrow_live,'escrow_unissued':escrow_unissued,
         'real_starts':real_starts,'startable':startable,
         'reclaimable':reclaimable,
         'invariant_holds':valid<=w['capacity'],
         'start_invariant_holds':real_starts+startable<=w['capacity'],
         'accounting_balances':real_starts+startable==valid}
