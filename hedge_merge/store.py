import contextlib,hashlib,json,sqlite3
DDL="""
CREATE TABLE IF NOT EXISTS request_contracts(id TEXT PRIMARY KEY,tenant TEXT NOT NULL,idempotency_key TEXT NOT NULL,body_hash TEXT NOT NULL,effect_class TEXT NOT NULL,deadline INTEGER NOT NULL,revision INTEGER NOT NULL,state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS effect_permits(contract_id TEXT PRIMARY KEY,hedge_allowed INTEGER NOT NULL,max_effects INTEGER NOT NULL,reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS budget_windows(id TEXT PRIMARY KEY,tenant TEXT NOT NULL,opens_at INTEGER NOT NULL,closes_at INTEGER NOT NULL,capacity INTEGER NOT NULL,used INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS attempt_tickets(id TEXT PRIMARY KEY,contract_id TEXT NOT NULL,window_id TEXT NOT NULL,attempt_no INTEGER NOT NULL,issued_at INTEGER NOT NULL,deadline INTEGER NOT NULL,state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS effect_receipts(id TEXT PRIMARY KEY,contract_id TEXT NOT NULL,ticket_id TEXT NOT NULL,effect_id TEXT NOT NULL,status TEXT NOT NULL,response TEXT NOT NULL,received_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS result_decisions(contract_id TEXT PRIMARY KEY,verdict TEXT NOT NULL,effect_id TEXT,response TEXT,reason TEXT NOT NULL,evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS late_effect_incidents(receipt_id TEXT PRIMARY KEY,contract_id TEXT NOT NULL,committed_effect_id TEXT,new_effect_id TEXT NOT NULL,reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS budget_grants(id TEXT PRIMARY KEY,window_id TEXT NOT NULL,tenant TEXT NOT NULL,executor_id TEXT NOT NULL,contract_id TEXT NOT NULL,mode TEXT NOT NULL,state TEXT NOT NULL,fence_token INTEGER NOT NULL,attempt_no INTEGER NOT NULL,issued_at INTEGER NOT NULL,deadline INTEGER NOT NULL,updated_at INTEGER NOT NULL,batch_id TEXT,receipt_id TEXT,effect_id TEXT,UNIQUE(window_id,executor_id,fence_token));
CREATE TABLE IF NOT EXISTS grant_revocations(grant_id TEXT PRIMARY KEY,at INTEGER NOT NULL,reason TEXT NOT NULL,evidence_hash TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS grant_settlements(receipt_id TEXT PRIMARY KEY,grant_id TEXT NOT NULL,contract_id TEXT NOT NULL,window_id TEXT NOT NULL,executor_id TEXT NOT NULL,effect_id TEXT NOT NULL,status TEXT NOT NULL,receipt_hash TEXT NOT NULL,received_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS escrow_batches(id TEXT PRIMARY KEY,window_id TEXT NOT NULL,tenant TEXT NOT NULL,executor_id TEXT NOT NULL,amount INTEGER NOT NULL,returned INTEGER NOT NULL,created_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS escrow_returns(id TEXT PRIMARY KEY,batch_id TEXT NOT NULL,executor_id TEXT NOT NULL,seats INTEGER NOT NULL,at INTEGER NOT NULL);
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
