-- =====================================================================================
-- MRF ingestion - 02 objects (tables, parser, worker/dispatcher, views, task, alert)
-- Run as ACCOUNTADMIN or a schema-owning role after 01_admin_setup.sql, then run 03_grants.sql
-- (03 hands procedure/task ownership to MRF_PLATFORM_ADMIN / MRF_JOB_ROLE).
-- =====================================================================================
USE SCHEMA PROVIDENCE_MRF_POC.MRF;

-- =====================================================================================
-- 1. Tables
-- =====================================================================================
-- Tier routing + parallelism. Change MAX_PARALLEL / thresholds here, then CALL SETUP_MRF_WORKERS().
CREATE TABLE IF NOT EXISTS MRF_CONFIG (
  TIER STRING, TIER_RANK NUMBER, MAX_GZ_BYTES NUMBER, PARSE_WH STRING, FLATTEN_WH STRING,
  MAX_PARALLEL NUMBER, PREWARM_MIN_CLUSTERS NUMBER, LEASE_MINUTES NUMBER);
MERGE INTO MRF_CONFIG t USING (
  SELECT * FROM VALUES
    ('XS', 1, 50000000,        'WH_MRF_XS', 'WH_MRF_XS', 8,  1, 30),
    ('M',  2, 500000000,       'WH_MRF_M',  'WH_MRF_M',  10, 1, 90),
    ('L',  3, 999999999999999, 'WH_MRF_M',  'WH_MRF_L',  3,  1, 240)
  AS v(TIER, TIER_RANK, MAX_GZ_BYTES, PARSE_WH, FLATTEN_WH, MAX_PARALLEL, PREWARM_MIN_CLUSTERS, LEASE_MINUTES)) s
ON t.TIER = s.TIER
WHEN NOT MATCHED THEN INSERT VALUES (s.TIER, s.TIER_RANK, s.MAX_GZ_BYTES, s.PARSE_WH, s.FLATTEN_WH, s.MAX_PARALLEL, s.PREWARM_MIN_CLUSTERS, s.LEASE_MINUTES);

CREATE TABLE IF NOT EXISTS MRF_QUEUE (
  FILE_ID STRING, FILE_KEY STRING, PAYER STRING, URL STRING, GZ_BYTES NUMBER, TIER STRING,
  STATUS STRING DEFAULT 'NEW',            -- NEW | CLAIMED | DONE | FAILED
  ATTEMPTS NUMBER DEFAULT 0, CLAIMED_BY STRING, LEASE_UNTIL TIMESTAMP_LTZ,
  ENQUEUED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(), STARTED_AT TIMESTAMP_LTZ, FINISHED_AT TIMESTAMP_LTZ,
  PARSE_SEC NUMBER(10,1), FLATTEN_SEC NUMBER(10,1), ROWS_RATES NUMBER, PARSE_WH STRING, FLATTEN_WH STRING,
  ERROR STRING, SPILL_REMOTE_BYTES NUMBER, NEXT_RUN_TIER STRING, TIER_HISTORY STRING);

CREATE TABLE IF NOT EXISTS MRF_WORKERS (WORKER STRING, TIER STRING, STATE STRING, HEARTBEAT TIMESTAMP_LTZ, FILES_DONE NUMBER DEFAULT 0);

CREATE TABLE IF NOT EXISTS MRF_AUDIT (
  RUN_ID STRING, FILE_ID STRING, MODE STRING, STATUS STRING, WAREHOUSE STRING, ROWS_RATES NUMBER, ROWS_PROV NUMBER,
  START_TS TIMESTAMP_LTZ, END_TS TIMESTAMP_LTZ, SECONDS NUMBER(10,1), ERROR STRING);

CREATE TRANSIENT TABLE IF NOT EXISTS RAW_ITEMS (RUN_ID STRING, FILE_ID STRING, SECTION STRING, SEQ NUMBER, ITEM VARIANT) CLUSTER BY (FILE_ID);

CREATE TABLE IF NOT EXISTS MRF_HEADER (RUN_ID STRING, FILE_ID STRING, KEY STRING, VALUE VARIANT, LOADED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());

CREATE TABLE IF NOT EXISTS PROVIDER_GROUPS (
  RUN_ID STRING, FILE_ID STRING, PROVIDER_GROUP_ID NUMBER, NETWORK_NAME ARRAY, NPI ARRAY,
  TIN_TYPE STRING, TIN_VALUE STRING, BUSINESS_NAME STRING, LOADED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());

CREATE TABLE IF NOT EXISTS RATES (
  RUN_ID STRING, FILE_ID STRING, NEGOTIATION_ARRANGEMENT STRING, NAME STRING, DESCRIPTION STRING,
  BILLING_CODE_TYPE STRING, BILLING_CODE_TYPE_VERSION STRING, BILLING_CODE STRING,
  PROVIDER_REFERENCES ARRAY, PROVIDER_GROUPS_INLINE VARIANT, NEGOTIATED_TYPE STRING, NEGOTIATED_RATE NUMBER(18,2),
  EXPIRATION_DATE STRING, BILLING_CLASS STRING, SETTING STRING, SERVICE_CODE ARRAY, BILLING_CODE_MODIFIER ARRAY,
  ADDITIONAL_INFORMATION STRING, LOADED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP());

-- Provisioning audit: written only by the owner-rights SP (job role gets SELECT only)
CREATE TABLE IF NOT EXISTS WH_PROVISION_LOG (
  TS TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(), CALLER_ROLE STRING, CALLER_USER STRING, ACTION STRING, WH_NAME STRING,
  SIZE STRING, MIN_CLUSTERS NUMBER, MAX_CLUSTERS NUMBER, STATUS STRING, MESSAGE STRING);
-- Caller-side request log (job role gets INSERT + SELECT only)
CREATE TABLE IF NOT EXISTS WH_PROVISION_REQUESTS (
  TS TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(), CALLER_ROLE STRING, CALLER_USER STRING, QUERY_ID STRING, ACTION STRING,
  WH_NAME STRING, SIZE STRING, MIN_CLUSTERS NUMBER, MAX_CLUSTERS NUMBER, RESULT STRING);

CREATE TABLE IF NOT EXISTS MRF_ALERT_LOG (
  TS TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(), TIER STRING, FAILED NUMBER, STALE_LEASES NUMBER, BACKLOG NUMBER,
  OLDEST_WAITING_SINCE TIMESTAMP_LTZ, DETAIL VARIANT);

-- =====================================================================================
-- 2. Download helpers + in-stream parser
-- =====================================================================================
CREATE OR REPLACE FUNCTION MRF_HEAD_SIZE(URL VARCHAR)
RETURNS NUMBER LANGUAGE PYTHON RUNTIME_VERSION = '3.11' PACKAGES = ('requests') HANDLER = 'f'
EXTERNAL_ACCESS_INTEGRATIONS = (MRF_EAI) AS
$$
import requests
H = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Chrome/124.0", "Accept": "*/*"}
def f(url):
    try:
        r = requests.head(url, allow_redirects=True, timeout=30, headers=H)
        n = r.headers.get("Content-Length")
        if r.status_code == 200 and n:
            return int(n)
        r = requests.get(url, stream=True, timeout=30, headers=H)
        n = r.headers.get("Content-Length"); r.close()
        return int(n) if n else None
    except Exception:
        return None
$$;

-- Streams the MRF over HTTPS, gunzips (multi-member), finds item boundaries with the C JSON scanner and
-- returns raw JSON text per header field / provider_references item / in_network item. Snowflake does the
-- JSON parsing (PARSE_JSON). Resumes dropped downloads with HTTP Range. Items > 14 MB are split by negotiated_rates.
CREATE OR REPLACE FUNCTION PARSE_MRF_FAST(URL STRING)
RETURNS TABLE (SECTION STRING, SEQ NUMBER, ITEM_TEXT STRING)
LANGUAGE PYTHON RUNTIME_VERSION = '3.11' PACKAGES = ('requests') HANDLER = 'MrfFast'
EXTERNAL_ACCESS_INTEGRATIONS = (MRF_EAI) AS
$$
import codecs, json, time, zlib, requests

H = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Chrome/124.0", "Accept": "*/*"}
ARRAYS = {"in_network", "provider_references"}
MAX_ITEM = 14 * 1024 * 1024
DEC = json.JSONDecoder()
WS = " \t\r\n"

class ResumableText:
    """HTTPS -> gunzip (multi-member) -> utf-8 text, resuming with HTTP Range after dropped connections."""
    def __init__(self, url, retries=8):
        self.url, self.retries, self.comp = url, retries, 0
        self.gz = url.split("?")[0].endswith(".gz")
        self.z = zlib.decompressobj(16 + zlib.MAX_WBITS) if self.gz else None
        self.u = codecs.getincrementaldecoder("utf-8")()
        self._open()
    def _open(self):
        h = dict(H)
        if self.comp:
            h["Range"] = f"bytes={self.comp}-"
        self.r = requests.get(self.url, stream=True, timeout=(30, 300), headers=h)
        self.r.raise_for_status()
        if self.comp and self.r.status_code != 206:
            raise RuntimeError("server ignored Range; cannot resume")
        self.it = self.r.iter_content(8 << 20)
    def _gunzip(self, chunk):
        out = []
        while chunk:
            out.append(self.z.decompress(chunk))
            if self.z.eof:                       # next gzip member
                chunk = self.z.unused_data
                self.z = zlib.decompressobj(16 + zlib.MAX_WBITS)
            else:
                break
        return b"".join(out)
    def read(self):
        while True:
            for attempt in range(self.retries + 1):
                try:
                    chunk = next(self.it, None)
                    break
                except Exception:
                    if attempt == self.retries:
                        raise
                    time.sleep(2 ** attempt)
                    try: self.r.close()
                    except Exception: pass
                    self._open()
            if chunk is None:
                s = self.u.decode(b"", final=True)
                return s if s else None
            self.comp += len(chunk)
            s = self.u.decode(self._gunzip(chunk) if self.gz else chunk)
            if s:
                return s
    def close(self):
        try: self.r.close()
        except Exception: pass

class MrfFast:
    def process(self, url):
        src = ResumableText(url)
        buf, pos, eof = "", 0, False
        def more():
            nonlocal buf, pos, eof
            s = src.read()
            if s is None:
                eof = True; return False
            buf = buf[pos:] + s; pos = 0
            return True
        def skip(chars):
            nonlocal pos
            while True:
                while pos < len(buf) and buf[pos] in chars: pos += 1
                if pos < len(buf) or not more(): return
        def decode_value(scalar_guard):
            nonlocal pos
            while True:
                try:
                    _, end = DEC.raw_decode(buf, pos)
                    if scalar_guard and end >= len(buf) and not eof:
                        raise ValueError("maybe truncated")
                    s = buf[pos:end]; pos = end
                    return s
                except ValueError:
                    if not more():
                        raise
        skip(WS)
        if buf[pos] != "{": raise ValueError("MRF root is not a JSON object")
        pos += 1
        seq = 0
        while True:
            skip(WS + ",")
            if eof and pos >= len(buf): break
            if buf[pos] == "}": break
            key = json.loads(decode_value(False))
            skip(WS)
            pos += 1                       # ':'
            skip(WS)
            if key in ARRAYS and buf[pos] == "[":
                pos += 1
                while True:
                    skip(WS + ",")
                    if buf[pos] == "]":
                        pos += 1; break
                    txt = decode_value(False)
                    for row in self._emit(key, seq, txt):
                        yield row
                    seq += 1
            else:
                txt = decode_value(True)
                yield ("header", 0, json.dumps({"key": key, "value": json.loads(txt)}))
        src.close()

    def _emit(self, section, seq, txt):
        if len(txt) <= MAX_ITEM or section != "in_network":
            yield (section, seq, txt)
            return
        obj = json.loads(txt)              # rare: split oversized billing code by negotiated_rates
        rates = obj.pop("negotiated_rates", [])
        for nr in rates:
            part = dict(obj); part["negotiated_rates"] = [nr]
            yield (section, seq, json.dumps(part))
$$;

-- =====================================================================================
-- 3. Relational load (Providence rules plug in at RATES_BY_PROVIDER_V or after FLATTEN_MRF)
-- =====================================================================================
CREATE OR REPLACE PROCEDURE FLATTEN_MRF(P_RUN_ID VARCHAR, P_FILE_ID VARCHAR)
RETURNS VARIANT LANGUAGE SQL EXECUTE AS CALLER AS
$$
DECLARE
  n_rates NUMBER DEFAULT 0;
  n_prov NUMBER DEFAULT 0;
  rates_qid STRING;
BEGIN
  DELETE FROM MRF_HEADER      WHERE FILE_ID = :P_FILE_ID;
  DELETE FROM PROVIDER_GROUPS WHERE FILE_ID = :P_FILE_ID;
  DELETE FROM RATES           WHERE FILE_ID = :P_FILE_ID;

  INSERT INTO MRF_HEADER (RUN_ID, FILE_ID, KEY, VALUE)
    SELECT :P_RUN_ID, FILE_ID, item:key::STRING, item:value FROM RAW_ITEMS
    WHERE FILE_ID = :P_FILE_ID AND SECTION = 'header';

  INSERT INTO PROVIDER_GROUPS (RUN_ID, FILE_ID, PROVIDER_GROUP_ID, NETWORK_NAME, NPI, TIN_TYPE, TIN_VALUE, BUSINESS_NAME)
    SELECT :P_RUN_ID, r.FILE_ID, r.item:provider_group_id::NUMBER, r.item:network_name::ARRAY,
           g.value:npi::ARRAY, g.value:tin:type::STRING, g.value:tin:value::STRING, g.value:tin:business_name::STRING
    FROM RAW_ITEMS r, LATERAL FLATTEN(r.item:provider_groups) g
    WHERE r.FILE_ID = :P_FILE_ID AND r.SECTION = 'provider_references';
  n_prov := SQLROWCOUNT;

  INSERT INTO RATES (RUN_ID, FILE_ID, NEGOTIATION_ARRANGEMENT, NAME, DESCRIPTION, BILLING_CODE_TYPE, BILLING_CODE_TYPE_VERSION,
                     BILLING_CODE, PROVIDER_REFERENCES, PROVIDER_GROUPS_INLINE, NEGOTIATED_TYPE, NEGOTIATED_RATE, EXPIRATION_DATE,
                     BILLING_CLASS, SETTING, SERVICE_CODE, BILLING_CODE_MODIFIER, ADDITIONAL_INFORMATION)
    SELECT :P_RUN_ID, r.FILE_ID, r.item:negotiation_arrangement::STRING, r.item:name::STRING, r.item:description::STRING,
           r.item:billing_code_type::STRING, r.item:billing_code_type_version::STRING, r.item:billing_code::STRING,
           nr.value:provider_references::ARRAY, nr.value:provider_groups,
           np.value:negotiated_type::STRING, np.value:negotiated_rate::NUMBER(18,2), np.value:expiration_date::STRING,
           np.value:billing_class::STRING, np.value:setting::STRING, np.value:service_code::ARRAY,
           np.value:billing_code_modifier::ARRAY, np.value:additional_information::STRING
    FROM RAW_ITEMS r,
         LATERAL FLATTEN(r.item:negotiated_rates) nr,
         LATERAL FLATTEN(nr.value:negotiated_prices) np
    WHERE r.FILE_ID = :P_FILE_ID AND r.SECTION = 'in_network';
  n_rates := SQLROWCOUNT;
  rates_qid := LAST_QUERY_ID();

  DELETE FROM RAW_ITEMS WHERE FILE_ID = :P_FILE_ID;
  RETURN OBJECT_CONSTRUCT('rates', :n_rates, 'provider_rows', :n_prov, 'rates_query_id', :rates_qid);
END;
$$;

-- =====================================================================================
-- 4. Queue: enqueue with size + history based tiering
-- =====================================================================================
CREATE OR REPLACE PROCEDURE ENQUEUE_MRF(P_FILE_ID VARCHAR, P_PAYER VARCHAR, P_URL VARCHAR)
RETURNS VARIANT LANGUAGE SQL EXECUTE AS CALLER AS
$$
DECLARE
  sz NUMBER;
  fkey STRING;
  t_size STRING;
  t_hist STRING;
  t_final STRING;
BEGIN
  IF (NOT REGEXP_LIKE(:P_FILE_ID, '^[A-Za-z0-9_\\-]{1,100}$')) THEN
    RETURN OBJECT_CONSTRUCT('status', 'REJECTED', 'error', 'invalid FILE_ID');
  END IF;
  sz := (SELECT MRF_HEAD_SIZE(:P_URL));
  -- stable key across months: file name without query string and leading YYYY-MM-DD_
  fkey := REGEXP_REPLACE(SPLIT_PART(SPLIT_PART(:P_URL, '?', 1), '/', -1), '^[0-9]{4}-[0-9]{2}-[0-9]{2}_', '');
  -- 1. size-based tier
  t_size := (SELECT TIER FROM MRF_CONFIG WHERE MAX_GZ_BYTES >= COALESCE(:sz, 0) ORDER BY TIER_RANK LIMIT 1);
  -- 2. history: tier this file key finally needed last time (escalations + remote-spill promotions stick)
  t_hist := (SELECT c.TIER FROM MRF_QUEUE q JOIN MRF_CONFIG c ON c.TIER = COALESCE(q.NEXT_RUN_TIER, q.TIER)
             WHERE q.FILE_KEY = :fkey AND q.STATUS = 'DONE' ORDER BY q.FINISHED_AT DESC LIMIT 1);
  t_final := (SELECT TIER FROM MRF_CONFIG WHERE TIER IN (:t_size, COALESCE(:t_hist, :t_size)) ORDER BY TIER_RANK DESC LIMIT 1);
  -- unknown size: be safe and use M
  IF (:sz IS NULL AND :t_hist IS NULL) THEN t_final := 'M'; END IF;

  DELETE FROM MRF_QUEUE WHERE FILE_ID = :P_FILE_ID AND STATUS IN ('NEW', 'FAILED', 'DONE');
  INSERT INTO MRF_QUEUE (FILE_ID, FILE_KEY, PAYER, URL, GZ_BYTES, TIER)
    VALUES (:P_FILE_ID, :fkey, :P_PAYER, :P_URL, :sz, :t_final);
  RETURN OBJECT_CONSTRUCT('file_id', :P_FILE_ID, 'gz_bytes', :sz, 'size_tier', :t_size, 'history_tier', :t_hist, 'tier', :t_final);
END;
$$;

-- =====================================================================================
-- 5. Worker: loops claiming files for one tier; parse on PARSE_WH, flatten on FLATTEN_WH
-- =====================================================================================
CREATE OR REPLACE PROCEDURE MRF_WORKER(P_TIER VARCHAR, P_WORKER VARCHAR, P_MAX_MINUTES NUMBER DEFAULT 180)
RETURNS VARIANT LANGUAGE SQL EXECUTE AS CALLER AS
$$
DECLARE
  t_start TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP();
  done_cnt NUMBER DEFAULT 0;
  fail_cnt NUMBER DEFAULT 0;
  claimed NUMBER;
  fid STRING; furl STRING; fattempts NUMBER;
  pwh STRING; fwh STRING; lease_min NUMBER;
  ctl_wh STRING DEFAULT 'WH_MRF_CTL';
  t0 TIMESTAMP_LTZ; t1 TIMESTAMP_LTZ;
  res VARIANT;
  spill NUMBER;
  err STRING; next_tier STRING; escalate BOOLEAN;
  run_id STRING DEFAULT 'Q_' || TO_CHAR(CURRENT_DATE(), 'YYYYMMDD');
BEGIN
  -- the procedure body runs on the control WH; only parse/flatten statements run on pool WHs,
  -- so a pool statement timeout cancels that file's statement (handled below), not the whole worker
  EXECUTE IMMEDIATE 'USE WAREHOUSE ' || :ctl_wh;
  SELECT PARSE_WH, FLATTEN_WH, LEASE_MINUTES INTO :pwh, :fwh, :lease_min FROM MRF_CONFIG WHERE TIER = :P_TIER;
  MERGE INTO MRF_WORKERS w USING (SELECT :P_WORKER AS WORKER) s ON w.WORKER = s.WORKER
    WHEN MATCHED THEN UPDATE SET STATE = 'RUNNING', HEARTBEAT = CURRENT_TIMESTAMP(), TIER = :P_TIER
    WHEN NOT MATCHED THEN INSERT (WORKER, TIER, STATE, HEARTBEAT) VALUES (:P_WORKER, :P_TIER, 'RUNNING', CURRENT_TIMESTAMP());

  LOOP
    IF (DATEDIFF('minute', :t_start, CURRENT_TIMESTAMP()) >= :P_MAX_MINUTES) THEN BREAK; END IF;

    -- atomic claim: largest waiting file first (longest-processing-time first balances the tier)
    UPDATE MRF_QUEUE SET STATUS = 'CLAIMED', CLAIMED_BY = :P_WORKER, ATTEMPTS = ATTEMPTS + 1,
                         LEASE_UNTIL = DATEADD('minute', :lease_min, CURRENT_TIMESTAMP()), STARTED_AT = CURRENT_TIMESTAMP(), ERROR = NULL,
                         TIER_HISTORY = COALESCE(TIER_HISTORY || '>', '') || TIER
     WHERE STATUS = 'NEW' AND TIER = :P_TIER
       AND FILE_ID = (SELECT FILE_ID FROM MRF_QUEUE WHERE STATUS = 'NEW' AND TIER = :P_TIER
                      ORDER BY GZ_BYTES DESC NULLS LAST, ENQUEUED_AT LIMIT 1);
    claimed := SQLROWCOUNT;
    IF (:claimed = 0) THEN
      IF (NOT EXISTS (SELECT 1 FROM MRF_QUEUE WHERE STATUS = 'NEW' AND TIER = :P_TIER)) THEN BREAK; END IF;
      CONTINUE;  -- lost a race with another worker; try again
    END IF;

    SELECT FILE_ID, URL, ATTEMPTS INTO :fid, :furl, :fattempts FROM MRF_QUEUE
     WHERE STATUS = 'CLAIMED' AND CLAIMED_BY = :P_WORKER ORDER BY STARTED_AT DESC LIMIT 1;

    BEGIN
      t0 := CURRENT_TIMESTAMP();
      DELETE FROM RAW_ITEMS WHERE FILE_ID = :fid;
      -- step 1: on-the-fly parse (single stream, low memory) on the parse warehouse
      EXECUTE IMMEDIATE 'USE WAREHOUSE ' || :pwh;
      INSERT INTO RAW_ITEMS
        SELECT :run_id, :fid, p.section, p.seq, PARSE_JSON(p.item_text) FROM TABLE(PARSE_MRF_FAST(:furl)) p;
      EXECUTE IMMEDIATE 'USE WAREHOUSE ' || :ctl_wh;
      t1 := CURRENT_TIMESTAMP();
      UPDATE MRF_QUEUE SET LEASE_UNTIL = DATEADD('minute', :lease_min, CURRENT_TIMESTAMP()) WHERE FILE_ID = :fid;
      UPDATE MRF_WORKERS SET HEARTBEAT = CURRENT_TIMESTAMP() WHERE WORKER = :P_WORKER;
      -- step 2: distributed flatten on the flatten warehouse (XL for tier L); FLATTEN_MRF runs on the caller's current WH
      EXECUTE IMMEDIATE 'USE WAREHOUSE ' || :fwh;
      CALL FLATTEN_MRF(:run_id, :fid) INTO :res;
      EXECUTE IMMEDIATE 'USE WAREHOUSE ' || :ctl_wh;

      -- telemetry only: remote spill on the rates insert means this file outgrew its tier -> promote it next run
      BEGIN
        spill := (SELECT COALESCE(SUM(OPERATOR_STATISTICS:spilling:bytes_spilled_remote_storage::NUMBER), 0)
                    FROM TABLE(GET_QUERY_OPERATOR_STATS(:res:rates_query_id::STRING)));
      EXCEPTION
        WHEN OTHER THEN spill := NULL;
      END;
      next_tier := (SELECT c2.TIER FROM MRF_CONFIG c1 JOIN MRF_CONFIG c2 ON c2.TIER_RANK = c1.TIER_RANK + 1 WHERE c1.TIER = :P_TIER);

      UPDATE MRF_QUEUE SET STATUS = 'DONE', FINISHED_AT = CURRENT_TIMESTAMP(), LEASE_UNTIL = NULL,
             PARSE_SEC = DATEDIFF('millisecond', :t0, :t1)/1000,
             FLATTEN_SEC = DATEDIFF('millisecond', :t1, CURRENT_TIMESTAMP())/1000,
             ROWS_RATES = :res:rates::NUMBER, PARSE_WH = :pwh, FLATTEN_WH = :fwh,
             SPILL_REMOTE_BYTES = :spill, NEXT_RUN_TIER = IFF(COALESCE(:spill, 0) > 0 AND :next_tier IS NOT NULL, :next_tier, TIER)
       WHERE FILE_ID = :fid;
      INSERT INTO MRF_AUDIT (RUN_ID, FILE_ID, MODE, STATUS, WAREHOUSE, ROWS_RATES, ROWS_PROV, START_TS, END_TS, SECONDS)
        SELECT :run_id, :fid, 'QUEUE_' || :P_TIER, 'SUCCESS', :pwh || '/' || :fwh, :res:rates::NUMBER, :res:provider_rows::NUMBER,
               :t0, CURRENT_TIMESTAMP(), DATEDIFF('millisecond', :t0, CURRENT_TIMESTAMP())/1000;
      done_cnt := done_cnt + 1;
    EXCEPTION
      WHEN OTHER THEN
        err := LEFT(SQLERRM, 4000);
        EXECUTE IMMEDIATE 'USE WAREHOUSE ' || :ctl_wh;
        DELETE FROM RAW_ITEMS WHERE FILE_ID = :fid;
        -- escalate one tier on memory / timeout / cancel style failures; retry on same tier otherwise
        next_tier := (SELECT c2.TIER FROM MRF_CONFIG c1 JOIN MRF_CONFIG c2 ON c2.TIER_RANK = c1.TIER_RANK + 1 WHERE c1.TIER = :P_TIER);
        escalate := (:next_tier IS NOT NULL AND REGEXP_LIKE(:err, '.*(memory|timeout|timed out|exceeded|cancel).*', 'is'));
        UPDATE MRF_QUEUE SET
            STATUS = IFF(:fattempts >= 3, 'FAILED', 'NEW'),
            TIER = IFF(:fattempts < 3 AND :escalate, :next_tier, TIER),
            CLAIMED_BY = NULL, LEASE_UNTIL = NULL, ERROR = :err
         WHERE FILE_ID = :fid;
        INSERT INTO MRF_AUDIT (RUN_ID, FILE_ID, MODE, STATUS, WAREHOUSE, START_TS, END_TS, SECONDS, ERROR)
          SELECT :run_id, :fid, 'QUEUE_' || :P_TIER, 'FAILED', :pwh || '/' || :fwh, :t0, CURRENT_TIMESTAMP(),
                 DATEDIFF('millisecond', :t0, CURRENT_TIMESTAMP())/1000, :err;
        fail_cnt := fail_cnt + 1;
    END;
    UPDATE MRF_WORKERS SET HEARTBEAT = CURRENT_TIMESTAMP(), FILES_DONE = FILES_DONE + 1 WHERE WORKER = :P_WORKER;
  END LOOP;

  UPDATE MRF_WORKERS SET STATE = 'IDLE', HEARTBEAT = CURRENT_TIMESTAMP() WHERE WORKER = :P_WORKER;
  RETURN OBJECT_CONSTRUCT('worker', :P_WORKER, 'tier', :P_TIER, 'done', :done_cnt, 'failed', :fail_cnt);
END;
$$;

-- Creates MAX_PARALLEL standalone worker tasks per tier (GA standalone tasks, no task graph).
-- Rerun after changing MRF_CONFIG.MAX_PARALLEL. Must run as MRF_JOB_ROLE so the tasks are owned by it.
CREATE OR REPLACE PROCEDURE SETUP_MRF_WORKERS()
RETURNS VARIANT LANGUAGE PYTHON RUNTIME_VERSION = '3.11' PACKAGES = ('snowflake-snowpark-python') HANDLER = 'run' EXECUTE AS CALLER AS
$$
import re
DB = "PROVIDENCE_MRF_POC.MRF"
CTL_WH = "WH_MRF_CTL"   # worker procedure bodies run here; MRF_WORKER switches to pool WHs per statement
SAFE = re.compile(r"^[A-Z0-9_]+$")
def run(session):
    made = []
    for t in session.sql(f"SHOW TASKS LIKE 'MRF\\\\_W\\\\_%' IN SCHEMA {DB}").collect():
        session.sql(f"DROP TASK IF EXISTS {DB}.{t['name']}").collect()
    session.sql(f"DELETE FROM {DB}.MRF_WORKERS").collect()
    for c in session.sql(f"SELECT TIER, MAX_PARALLEL FROM {DB}.MRF_CONFIG ORDER BY TIER_RANK").collect():
        tier, n = c["TIER"], int(c["MAX_PARALLEL"])
        if not SAFE.match(tier):
            raise ValueError("bad MRF_CONFIG value")
        for i in range(n):
            name = f"MRF_W_{tier}_{i:02d}"
            session.sql(f"""CREATE OR REPLACE TASK {DB}.{name} WAREHOUSE={CTL_WH} USER_TASK_TIMEOUT_MS=14400000
                            COMMENT='MRF worker tier {tier}' AS CALL {DB}.MRF_WORKER('{tier}', '{name}', 180)""").collect()
            session.sql(f"INSERT INTO {DB}.MRF_WORKERS (WORKER, TIER, STATE) VALUES ('{name}', '{tier}', 'IDLE')").collect()
            made.append(name)
    return {"workers": len(made), "names": made}
$$;

-- =====================================================================================
-- 6. Dispatcher: reclaims dead leases (one tier up), frees stuck worker slots, wakes idle workers
-- =====================================================================================
CREATE OR REPLACE PROCEDURE MRF_DISPATCHER()
RETURNS VARIANT LANGUAGE PYTHON RUNTIME_VERSION = '3.11' PACKAGES = ('snowflake-snowpark-python') HANDLER = 'run' EXECUTE AS CALLER AS
$$
DB = "PROVIDENCE_MRF_POC.MRF"

def run(session):
    # 1. Reclaim files whose worker died (task killed / timed out before its handler ran).
    #    A dead worker usually means the file outgrew its tier, so retry it one tier up.
    reclaimed = session.sql(f"""
        UPDATE {DB}.MRF_QUEUE q SET
            STATUS = IFF(q.ATTEMPTS >= 3, 'FAILED', 'NEW'),
            TIER = IFF(q.ATTEMPTS < 3, COALESCE(nxt.TIER, q.TIER), q.TIER),
            CLAIMED_BY = NULL, LEASE_UNTIL = NULL,
            ERROR = 'lease expired on tier ' || q.TIER || ' (worker ' || COALESCE(q.CLAIMED_BY, '?') || ' stopped)'
        FROM {DB}.MRF_CONFIG cur LEFT JOIN {DB}.MRF_CONFIG nxt ON nxt.TIER_RANK = cur.TIER_RANK + 1
        WHERE cur.TIER = q.TIER AND q.STATUS = 'CLAIMED' AND q.LEASE_UNTIL < CURRENT_TIMESTAMP()""").collect()[0][0]

    # 2. Free worker slots whose task stopped without marking itself idle
    session.sql(f"""
        UPDATE {DB}.MRF_WORKERS w SET STATE = 'IDLE'
        FROM {DB}.MRF_CONFIG c
        WHERE c.TIER = w.TIER
          AND ((w.STATE = 'RUNNING'  AND w.HEARTBEAT < DATEADD('minute', -c.LEASE_MINUTES, CURRENT_TIMESTAMP()))
            OR (w.STATE = 'STARTING' AND w.HEARTBEAT < DATEADD('minute', -10, CURRENT_TIMESTAMP())))""").collect()

    # 3. Start idle workers up to MAX_PARALLEL per tier, but never more than the tier's backlog
    tiers = session.sql(f"""
        SELECT c.TIER, c.MAX_PARALLEL,
               (SELECT COUNT(*) FROM {DB}.MRF_QUEUE q WHERE q.TIER = c.TIER AND q.STATUS = 'NEW') AS BACKLOG,
               (SELECT COUNT(*) FROM {DB}.MRF_WORKERS w WHERE w.TIER = c.TIER AND w.STATE IN ('RUNNING','STARTING')) AS ACTIVE
        FROM {DB}.MRF_CONFIG c ORDER BY c.TIER_RANK""").collect()
    started = {}
    for t in tiers:
        need = min(int(t["BACKLOG"]), int(t["MAX_PARALLEL"])) - int(t["ACTIVE"])
        if need <= 0:
            continue
        idle = session.sql(f"SELECT WORKER FROM {DB}.MRF_WORKERS WHERE TIER = ? AND STATE = 'IDLE' ORDER BY WORKER LIMIT {int(need)}",
                           params=[t["TIER"]]).collect()
        names = []
        for w in idle:
            session.sql(f"UPDATE {DB}.MRF_WORKERS SET STATE='STARTING', HEARTBEAT=CURRENT_TIMESTAMP() WHERE WORKER = ?",
                        params=[w["WORKER"]]).collect()
            session.sql(f"EXECUTE TASK {DB}.{w['WORKER']}").collect()
            names.append(w["WORKER"])
        started[t["TIER"]] = names
    return {"reclaimed": reclaimed, "started": started, "tiers": [r.as_dict() for r in tiers]}
$$;

-- =====================================================================================
-- 7. Guarded resize / prewarm of the existing pools (no warehouse is created or dropped at runtime)
-- =====================================================================================
-- Owner-rights: runs as MRF_PLATFORM_ADMIN, which owns the 4 pools (see 01/03). Owning a warehouse is enough to
-- ALTER it, so no CREATE WAREHOUSE privilege exists anywhere. Callers should use PROVISION_WH below.
CREATE OR REPLACE PROCEDURE PROVISION_WAREHOUSE(P_ACTION VARCHAR, P_WH VARCHAR, P_SIZE VARCHAR DEFAULT 'MEDIUM', P_MIN_CLUSTERS NUMBER DEFAULT 1, P_MAX_CLUSTERS NUMBER DEFAULT 4)
RETURNS VARCHAR LANGUAGE SQL
COMMENT = 'Guardrailed resize / prewarm of the existing MRF pool warehouses for MRF_JOB_ROLE (no create / drop)'
EXECUTE AS OWNER
AS
$$
DECLARE
  act STRING DEFAULT UPPER(P_ACTION);
  wh  STRING DEFAULT UPPER(P_WH);
  sz  STRING DEFAULT UPPER(P_SIZE);
  msg STRING DEFAULT '';
  ok BOOLEAN DEFAULT TRUE;
BEGIN
  -- every check is NULL-safe: a NULL comparison would otherwise slip past an IF as "not true"
  IF (COALESCE(:act, '') NOT IN ('RESIZE', 'PREWARM')) THEN
    ok := FALSE; msg := 'action must be RESIZE or PREWARM (warehouses are not created or dropped at runtime)';
  ELSEIF (COALESCE(:wh, '') NOT IN ('WH_MRF_XS', 'WH_MRF_M', 'WH_MRF_L', 'WH_MRF_CTL')) THEN
    ok := FALSE; msg := 'warehouse must be one of WH_MRF_XS, WH_MRF_M, WH_MRF_L, WH_MRF_CTL';
  ELSEIF (:act = 'RESIZE' AND COALESCE(:sz, '') NOT IN ('XSMALL', 'SMALL', 'MEDIUM', 'LARGE', 'XLARGE')) THEN
    ok := FALSE; msg := 'size must be XSMALL..XLARGE';
  ELSEIF (:act = 'RESIZE' AND NOT COALESCE(:P_MIN_CLUSTERS >= 1 AND :P_MAX_CLUSTERS <= 10 AND :P_MIN_CLUSTERS <= :P_MAX_CLUSTERS, FALSE)) THEN
    ok := FALSE; msg := 'clusters must satisfy 1 <= min <= max <= 10';
  ELSEIF (:act = 'PREWARM' AND NOT COALESCE(:P_MIN_CLUSTERS BETWEEN 1 AND 10, FALSE)) THEN
    ok := FALSE; msg := 'prewarm min clusters must be 1..10';
  END IF;

  IF (NOT :ok) THEN
    INSERT INTO WH_PROVISION_LOG (CALLER_ROLE, CALLER_USER, ACTION, WH_NAME, SIZE, MIN_CLUSTERS, MAX_CLUSTERS, STATUS, MESSAGE)
      SELECT CURRENT_ROLE(), CURRENT_USER(), :act, :wh, :sz, :P_MIN_CLUSTERS, :P_MAX_CLUSTERS, 'REJECTED', :msg;
    RETURN 'REJECTED: ' || :msg;
  END IF;

  -- inputs are validated above (fixed warehouse list, size and integer ranges) before being concatenated
  IF (:act = 'RESIZE') THEN
    EXECUTE IMMEDIATE 'ALTER WAREHOUSE ' || :wh || ' SET WAREHOUSE_SIZE=''' || :sz ||
      ''' MIN_CLUSTER_COUNT=' || :P_MIN_CLUSTERS || ' MAX_CLUSTER_COUNT=' || :P_MAX_CLUSTERS;
  ELSE
    EXECUTE IMMEDIATE 'ALTER WAREHOUSE ' || :wh || ' SET MIN_CLUSTER_COUNT=' || :P_MIN_CLUSTERS;
  END IF;

  INSERT INTO WH_PROVISION_LOG (CALLER_ROLE, CALLER_USER, ACTION, WH_NAME, SIZE, MIN_CLUSTERS, MAX_CLUSTERS, STATUS, MESSAGE)
    SELECT CURRENT_ROLE(), CURRENT_USER(), :act, :wh, :sz, :P_MIN_CLUSTERS, :P_MAX_CLUSTERS, 'OK', NULL;
  RETURN 'OK: ' || :act || ' ' || :wh;
END;
$$;

-- Job-facing entry point (caller rights): logs the real caller and keeps the caller on its own session warehouse
CREATE OR REPLACE PROCEDURE PROVISION_WH(P_ACTION STRING, P_WH STRING, P_SIZE STRING DEFAULT 'MEDIUM', P_MIN_CLUSTERS NUMBER DEFAULT 1, P_MAX_CLUSTERS NUMBER DEFAULT 4)
RETURNS STRING LANGUAGE SQL
COMMENT = 'Job-facing entry point: calls guarded PROVISION_WAREHOUSE (owner rights), logs the real caller, restores the session warehouse'
EXECUTE AS CALLER
AS
$$
DECLARE
  caller_role STRING DEFAULT CURRENT_ROLE();
  prev_wh STRING DEFAULT CURRENT_WAREHOUSE();
  res STRING;
BEGIN
  CALL PROVIDENCE_MRF_POC.MRF.PROVISION_WAREHOUSE(:P_ACTION, :P_WH, :P_SIZE, :P_MIN_CLUSTERS, :P_MAX_CLUSTERS) INTO :res;
  -- keep the caller on its own warehouse after the owner-rights call
  IF (:prev_wh IS NOT NULL) THEN
    EXECUTE IMMEDIATE 'USE WAREHOUSE ' || :prev_wh;
  END IF;
  INSERT INTO PROVIDENCE_MRF_POC.MRF.WH_PROVISION_REQUESTS (CALLER_ROLE, CALLER_USER, ACTION, WH_NAME, SIZE, MIN_CLUSTERS, MAX_CLUSTERS, RESULT)
    SELECT :caller_role, CURRENT_USER(), UPPER(:P_ACTION), UPPER(:P_WH), UPPER(:P_SIZE), :P_MIN_CLUSTERS, :P_MAX_CLUSTERS, :res;
  RETURN :res;
END;
$$;

-- =====================================================================================
-- 8. Views
-- =====================================================================================
CREATE OR REPLACE VIEW MRF_PIPELINE_HEALTH_V
COMMENT = 'Per-tier backlog, in-flight, failures, stale leases and throughput for the MRF queue'
AS
SELECT c.TIER, c.TIER_RANK, c.PARSE_WH, c.FLATTEN_WH, c.MAX_PARALLEL,
       COUNT_IF(q.STATUS = 'NEW')                                                    AS BACKLOG,
       COUNT_IF(q.STATUS = 'CLAIMED')                                                AS IN_FLIGHT,
       COUNT_IF(q.STATUS = 'CLAIMED' AND q.LEASE_UNTIL < CURRENT_TIMESTAMP())        AS STALE_LEASES,
       COUNT_IF(q.STATUS = 'FAILED')                                                 AS FAILED,
       COUNT_IF(q.STATUS = 'DONE' AND q.FINISHED_AT >= DATEADD('hour', -24, CURRENT_TIMESTAMP())) AS DONE_24H,
       MIN(IFF(q.STATUS = 'NEW', q.ENQUEUED_AT, NULL))                               AS OLDEST_WAITING_SINCE,
       ROUND(AVG(IFF(q.STATUS = 'DONE', q.PARSE_SEC, NULL)), 1)                      AS AVG_PARSE_SEC,
       ROUND(AVG(IFF(q.STATUS = 'DONE', q.FLATTEN_SEC, NULL)), 1)                    AS AVG_FLATTEN_SEC,
       COUNT_IF(q.STATUS = 'DONE' AND q.NEXT_RUN_TIER <> q.TIER)                     AS PROMOTED_NEXT_RUN,
       (SELECT COUNT(*) FROM PROVIDENCE_MRF_POC.MRF.MRF_WORKERS w WHERE w.TIER = c.TIER AND w.STATE IN ('RUNNING','STARTING')) AS ACTIVE_WORKERS
FROM PROVIDENCE_MRF_POC.MRF.MRF_CONFIG c
LEFT JOIN PROVIDENCE_MRF_POC.MRF.MRF_QUEUE q ON q.TIER = c.TIER
GROUP BY c.TIER, c.TIER_RANK, c.PARSE_WH, c.FLATTEN_WH, c.MAX_PARALLEL;

-- Providence proprietary rules hook: rates exploded to provider TIN / NPI
CREATE OR REPLACE VIEW RATES_BY_PROVIDER_V
COMMENT = 'Hook for Providence proprietary rules: rates exploded to provider TIN/NPI'
AS
WITH r AS (
  SELECT r.*, ref.value::NUMBER AS PROVIDER_GROUP_ID
  FROM PROVIDENCE_MRF_POC.MRF.RATES r, LATERAL FLATTEN(r.PROVIDER_REFERENCES) ref
), pg AS (
  SELECT pg.FILE_ID, pg.PROVIDER_GROUP_ID, pg.TIN_TYPE, pg.TIN_VALUE, pg.BUSINESS_NAME, n.value::STRING AS NPI
  FROM PROVIDENCE_MRF_POC.MRF.PROVIDER_GROUPS pg, LATERAL FLATTEN(pg.NPI) n
)
SELECT r.FILE_ID, h.VALUE::STRING AS REPORTING_ENTITY_NAME, r.BILLING_CODE_TYPE, r.BILLING_CODE, r.NAME,
       r.NEGOTIATION_ARRANGEMENT, r.NEGOTIATED_TYPE, r.NEGOTIATED_RATE, r.BILLING_CLASS, r.SETTING,
       r.SERVICE_CODE, r.BILLING_CODE_MODIFIER, r.EXPIRATION_DATE,
       r.PROVIDER_GROUP_ID, pg.TIN_TYPE, pg.TIN_VALUE, pg.BUSINESS_NAME, pg.NPI
FROM r
JOIN pg ON pg.FILE_ID = r.FILE_ID AND pg.PROVIDER_GROUP_ID = r.PROVIDER_GROUP_ID
LEFT JOIN PROVIDENCE_MRF_POC.MRF.MRF_HEADER h ON h.FILE_ID = r.FILE_ID AND h.KEY = 'reporting_entity_name';

-- =====================================================================================
-- 9. Scheduling + monitoring (created suspended; see RUNBOOK.md to start)
-- =====================================================================================
-- Dispatcher: serverless, every minute. Must be owned by MRF_JOB_ROLE (03_grants.sql transfers it).
CREATE TASK IF NOT EXISTS MRF_DISPATCH_TASK
  SCHEDULE = '1 MINUTE'
  USER_TASK_MANAGED_INITIAL_WAREHOUSE_SIZE = 'XSMALL'
  COMMENT = 'Wakes MRF worker tasks for queued files'
AS CALL PROVIDENCE_MRF_POC.MRF.MRF_DISPATCHER();

-- Health alert: logs failures / stale leases / > 2h backlog to MRF_ALERT_LOG.
-- To email instead, add a notification integration and call SYSTEM$SEND_EMAIL in the THEN clause.
CREATE ALERT IF NOT EXISTS MRF_HEALTH_ALERT
  WAREHOUSE = WH_MRF_CTL
  SCHEDULE = '15 MINUTE'
  IF (EXISTS (
    SELECT 1 FROM MRF_QUEUE
     WHERE (STATUS = 'FAILED' AND COALESCE(FINISHED_AT, STARTED_AT, ENQUEUED_AT) >= SNOWFLAKE.ALERT.LAST_SUCCESSFUL_SCHEDULED_TIME())
        OR (STATUS = 'CLAIMED' AND LEASE_UNTIL < CURRENT_TIMESTAMP())
        OR (STATUS = 'NEW' AND ENQUEUED_AT < DATEADD('hour', -2, CURRENT_TIMESTAMP()))))
  THEN
    INSERT INTO MRF_ALERT_LOG (TIER, FAILED, STALE_LEASES, BACKLOG, OLDEST_WAITING_SINCE, DETAIL)
      SELECT TIER, FAILED, STALE_LEASES, BACKLOG, OLDEST_WAITING_SINCE,
             (SELECT ARRAY_AGG(OBJECT_CONSTRUCT('file_id', FILE_ID, 'status', STATUS, 'error', LEFT(ERROR, 300)))
                FROM MRF_QUEUE q WHERE q.TIER = h.TIER AND q.STATUS IN ('FAILED', 'CLAIMED'))
      FROM MRF_PIPELINE_HEALTH_V h
      WHERE FAILED > 0 OR STALE_LEASES > 0 OR (BACKLOG > 0 AND OLDEST_WAITING_SINCE < DATEADD('hour', -2, CURRENT_TIMESTAMP()));
