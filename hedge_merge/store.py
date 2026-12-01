import contextlib,hashlib,json,sqlite3
DDL="""
CREATE TABLE IF NOT EXISTS request_contracts(id TEXT PRIMARY KEY,tenant TEXT NOT NULL,idempotency_key TEXT NOT NULL,body_hash TEXT NOT NULL,effect_class TEXT NOT NULL,deadline INTEGER NOT NULL,revision INTEGER NOT NULL,state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS effect_permits(contract_id TEXT PRIMARY KEY,hedge_allowed INTEGER NOT NULL,max_effects INTEGER NOT NULL,reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS budget_windows(id TEXT PRIMARY KEY,tenant TEXT NOT NULL,opens_at INTEGER NOT NULL,closes_at INTEGER NOT NULL,capacity INTEGER NOT NULL,used INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS attempt_tickets(id TEXT PRIMARY KEY,contract_id TEXT NOT NULL,window_id TEXT NOT NULL,attempt_no INTEGER NOT NULL,issued_at INTEGER NOT NULL,deadline INTEGER NOT NULL,state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS effect_receipts(id TEXT PRIMARY KEY,contract_id TEXT NOT NULL,ticket_id TEXT NOT NULL,effect_id TEXT NOT NULL,status TEXT NOT NULL,response TEXT NOT NULL,received_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS result_decisions(contract_id TEXT PRIMARY KEY,verdict TEXT NOT NULL,effect_id TEXT,response TEXT,reason TEXT NOT NULL,evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS late_effect_incidents(receipt_id TEXT PRIMARY KEY,contract_id TEXT NOT NULL,committed_effect_id TEXT,new_effect_id TEXT NOT NULL,reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS effect_commits(effect_id TEXT PRIMARY KEY,contract_id TEXT NOT NULL,receipt_id TEXT NOT NULL,object_ref TEXT NOT NULL,kind TEXT NOT NULL,intent TEXT NOT NULL,before_state TEXT NOT NULL,after_state TEXT NOT NULL,commit_id TEXT NOT NULL,target_seq INTEGER,applied_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS compensation_ledger(compensation_id TEXT PRIMARY KEY,incident_receipt_id TEXT NOT NULL,contract_id TEXT NOT NULL,object_ref TEXT NOT NULL,kind TEXT NOT NULL,excess_effect_id TEXT NOT NULL,preserved_effect_id TEXT,preserved_commit_seq INTEGER,excess_before_state TEXT NOT NULL,excess_after_state TEXT NOT NULL,preserved_before_state TEXT NOT NULL,preserved_after_state TEXT NOT NULL,commit_order TEXT NOT NULL,intent TEXT NOT NULL,expected_base_version INTEGER,target_commit_id TEXT NOT NULL,state TEXT NOT NULL,attempts INTEGER NOT NULL,debt TEXT NOT NULL,blocked_seq INTEGER,last_error TEXT);
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT,kind TEXT NOT NULL,object_id TEXT NOT NULL,input_hash TEXT NOT NULL,verdict TEXT NOT NULL,evidence TEXT NOT NULL);
"""
def canonical(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'))
def digest(x):return hashlib.sha256(canonical(x).encode()).hexdigest()
@contextlib.contextmanager
def connect(path):
 db=sqlite3.connect(path);db.row_factory=sqlite3.Row;db.executescript(DDL)
 try:
  db.execute('BEGIN IMMEDIATE');yield db;db.commit()
 except Exception:db.rollback();raise
 finally:db.close()
def event(db,kind,oid,source,verdict,evidence):
 db.execute('INSERT INTO events(kind,object_id,input_hash,verdict,evidence) VALUES (?,?,?,?,?)',(kind,oid,digest(source),verdict,canonical(evidence)))
