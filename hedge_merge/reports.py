import json
def report(db,contract_id):
 contract=db.execute('SELECT * FROM request_contracts WHERE id=?',(contract_id,)).fetchone()
 if not contract:return {'contract_id':contract_id,'found':False}
 tickets=[dict(r) for r in db.execute('SELECT * FROM attempt_tickets WHERE contract_id=? ORDER BY attempt_no,id',(contract_id,))]
 receipts=[dict(r) for r in db.execute('SELECT * FROM effect_receipts WHERE contract_id=? ORDER BY received_at,id',(contract_id,))]
 row=db.execute('SELECT * FROM result_decisions WHERE contract_id=?',(contract_id,)).fetchone()
 decision=None if not row else {**dict(row),'evidence':json.loads(row['evidence']),'response':json.loads(row['response']) if row['response'] else None}
 incidents=[dict(r) for r in db.execute('SELECT * FROM late_effect_incidents WHERE contract_id=? ORDER BY receipt_id',(contract_id,))]
 committed=sorted({r['effect_id'] for r in receipts if r['status']=='committed'})
 recomputed='conflict' if len(committed)>1 else 'committed' if committed else 'pending'
 evidence_ok=(decision is None and recomputed=='pending') or (decision is not None and decision['verdict']==recomputed and decision['evidence']['effect_ids']==committed and decision['evidence']['contract_body_hash']==contract['body_hash'])
 if decision and decision['verdict']=='committed' and recomputed=='conflict' and incidents:
  incident_effects={x['new_effect_id'] for x in incidents}
  evidence_ok=(set(committed)-{decision['effect_id']}==incident_effects and decision['evidence']['contract_body_hash']==contract['body_hash'])
 return {'contract':dict(contract),'tickets':tickets,'receipts':receipts,'decision':decision,'late_effect_incidents':incidents,'recomputed_verdict':recomputed,'evidence_ok':evidence_ok}
