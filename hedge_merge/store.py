import contextlib,hashlib,json,sqlite3
DDL="""
CREATE TABLE IF NOT EXISTS request_contracts(id TEXT PRIMARY KEY,tenant TEXT NOT NULL,idempotency_key TEXT NOT NULL,body_hash TEXT NOT NULL,effect_class TEXT NOT NULL,deadline INTEGER NOT NULL,revision INTEGER NOT NULL,state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS effect_permits(contract_id TEXT PRIMARY KEY,hedge_allowed INTEGER NOT NULL,max_effects INTEGER NOT NULL,reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS budget_windows(id TEXT PRIMARY KEY,tenant TEXT NOT NULL,opens_at INTEGER NOT NULL,closes_at INTEGER NOT NULL,capacity INTEGER NOT NULL,used INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS attempt_tickets(id TEXT PRIMARY KEY,contract_id TEXT NOT NULL,window_id TEXT NOT NULL,attempt_no INTEGER NOT NULL,issued_at INTEGER NOT NULL,deadline INTEGER NOT NULL,state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS effect_receipts(id TEXT PRIMARY KEY,contract_id TEXT NOT NULL,ticket_id TEXT NOT NULL,effect_id TEXT NOT NULL,status TEXT NOT NULL,response TEXT NOT NULL,received_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS result_decisions(contract_id TEXT PRIMARY KEY,verdict TEXT NOT NULL,effect_id TEXT,response TEXT,reason TEXT NOT NULL,evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS late_effect_incidents(receipt_id TEXT PRIMARY KEY,contract_id TEXT NOT NULL,committed_effect_id TEXT,new_effect_id TEXT NOT NULL,reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS stream_registry(contract_id TEXT PRIMARY KEY,body_hash TEXT NOT NULL,opened_at INTEGER NOT NULL,state TEXT NOT NULL,end_offset INTEGER);
CREATE TABLE IF NOT EXISTS stream_frames(contract_id TEXT NOT NULL,offset INTEGER NOT NULL,ticket_id TEXT NOT NULL,length INTEGER NOT NULL,body BLOB NOT NULL,body_digest TEXT NOT NULL,effect_id TEXT NOT NULL,receipt_id TEXT NOT NULL,end_marker INTEGER NOT NULL,state TEXT NOT NULL,reason TEXT,offered_at INTEGER NOT NULL,PRIMARY KEY(contract_id,offset,ticket_id));
CREATE TABLE IF NOT EXISTS receiver_intent(contract_id TEXT PRIMARY KEY,body_hash TEXT NOT NULL,pinned_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS receiver_checkpoints(contract_id TEXT NOT NULL,receipt_id TEXT NOT NULL,ticket_id TEXT NOT NULL,effect_id TEXT NOT NULL,body_hash TEXT NOT NULL,through_offset INTEGER NOT NULL,recorded_at INTEGER NOT NULL,PRIMARY KEY(contract_id,receipt_id));
CREATE TABLE IF NOT EXISTS receiver_cancelled_tickets(contract_id TEXT NOT NULL,ticket_id TEXT NOT NULL,notified_at INTEGER NOT NULL,PRIMARY KEY(contract_id,ticket_id));
CREATE TABLE IF NOT EXISTS receiver_segments(contract_id TEXT NOT NULL,offset INTEGER NOT NULL,length INTEGER NOT NULL,body BLOB NOT NULL,body_digest TEXT NOT NULL,effect_id TEXT NOT NULL,ticket_id TEXT NOT NULL,receipt_id TEXT NOT NULL,end_marker INTEGER NOT NULL,delivered_at INTEGER NOT NULL,PRIMARY KEY(contract_id,offset));
CREATE TABLE IF NOT EXISTS receiver_events(seq INTEGER PRIMARY KEY AUTOINCREMENT,contract_id TEXT,offset INTEGER,ticket_id TEXT,reason TEXT NOT NULL,evidence TEXT NOT NULL,at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY AUTOINCREMENT,kind TEXT NOT NULL,object_id TEXT NOT NULL,input_hash TEXT NOT NULL,verdict TEXT NOT NULL,evidence TEXT NOT NULL);
"""
def canonical(x):
 class Enc(json.JSONEncoder):
  def default(self,o):
   if isinstance(o,(bytes,bytearray)):return {'__bytes__':hashlib.sha256(bytes(o)).hexdigest()}
   return super().default(o)
 return Enc(ensure_ascii=False,sort_keys=True,separators=(',',':')).encode(x)
def digest(x):return hashlib.sha256(canonical(x).encode()).hexdigest()
def bdigest(x):return hashlib.sha256(x if isinstance(x,bytes) else x.encode('utf-8')).hexdigest()
def as_bytes(x):return x if isinstance(x,bytes) else x.encode('utf-8')
@contextlib.contextmanager
def connect(path):
 db=sqlite3.connect(path);db.row_factory=sqlite3.Row;db.executescript(DDL)
 try:
  db.execute('BEGIN IMMEDIATE');yield db;db.commit()
 except Exception:db.rollback();raise
 finally:db.close()
def event(db,kind,oid,source,verdict,evidence):
 db.execute('INSERT INTO events(kind,object_id,input_hash,verdict,evidence) VALUES (?,?,?,?,?)',(kind,oid,digest(source),verdict,canonical(evidence)))
