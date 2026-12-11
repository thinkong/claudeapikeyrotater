//! SQLite persistence. All writes go through one writer thread (batched in transactions)
//! so request handling never waits on disk; reads use a separate connection.

use crate::pricing::Usage;
use anyhow::{Context, Result};
use parking_lot::Mutex;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::mpsc;
use std::thread::JoinHandle;

#[derive(Debug, Clone)]
pub struct RequestRow {
    pub request_id: String,
    pub ts_ms: i64,
    pub client: String,
    pub key_name: Option<String>,
    pub method: String,
    pub path: String,
    pub model: Option<String>,
    pub status: u16,
    pub streamed: bool,
    pub usage: Usage,
    pub cost_usd: Option<f64>,
    pub upstream_request_id: Option<String>,
    /// `batch_id:custom_id` for batch results; makes re-downloads idempotent.
    pub batch_item: Option<String>,
    pub attempts: u32,
    pub error: Option<String>,
}

/// An upstream key as persisted. `deleted_ms` keeps a tombstone so config seeds don't resurrect it.
#[derive(Debug, Clone, Default)]
pub struct KeyRow {
    pub name: String,
    pub secret: String,
    pub enabled: bool,
    pub created_ms: i64,
    pub balance_usd: Option<f64>,
    pub balance_set_ms: i64,
    pub cooldown_until_ms: i64,
    pub reason: Option<String>,
    pub exhausted_ms: Option<i64>,
    pub deleted_ms: Option<i64>,
    /// A reset moment set by hand: every month on its day of the month and time of day.
    /// Without it, the reset is guessed from refills.
    pub reset_at_ms: Option<i64>,
    /// The monthly budget set by hand. Without it, it is learned from spend.
    pub monthly_budget_usd: Option<f64>,
}

/// A client as persisted. Only a SHA-256 of the token is stored.
#[derive(Debug, Clone, Default)]
pub struct ClientRow {
    pub name: String,
    pub token_hash: String,
    pub token_hint: String,
    pub enabled: bool,
    pub budget_usd: Option<f64>,
    pub created_ms: i64,
    pub deleted_ms: Option<i64>,
}

/// A credit period: from when a key was funded (added, or a refill was detected) until
/// it ran out of credits. Spend and request counts are derived from `requests`.
#[derive(Debug, Clone)]
pub struct OpenPeriod {
    pub started_ms: i64,
    pub start_reason: String,
    /// The refill happened after this moment (last failed check / credit error) and before `started_ms`.
    pub refilled_after_ms: Option<i64>,
}

enum Op {
    Request(Box<RequestRow>),
    Pin(String, String, i64),
    Key(KeyRow),
    Client(ClientRow),
    PeriodStart(String, OpenPeriod),
    PeriodEnd(String, i64, String),
    Shutdown,
}

pub struct Loaded {
    pub keys: Vec<KeyRow>,
    pub clients: Vec<ClientRow>,
    /// resource id -> (key name, last used).
    pub pins: HashMap<String, (String, i64)>,
    pub key_spend: HashMap<String, f64>,
    pub client_spend: HashMap<String, f64>,
    pub open_periods: HashMap<String, OpenPeriod>,
}

pub type OnInsert = Box<dyn Fn(&RequestRow) + Send + 'static>;

pub struct Store {
    tx: mpsc::Sender<Op>,
    rx: Mutex<Option<mpsc::Receiver<Op>>>,
    writer: Mutex<Option<JoinHandle<()>>>,
    path: String,
    read: Mutex<Connection>,
}

const SCHEMA: &str = r#"
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
CREATE TABLE IF NOT EXISTS requests (
    id INTEGER PRIMARY KEY,
    request_id TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    client TEXT NOT NULL,
    key_name TEXT,
    method TEXT NOT NULL,
    path TEXT NOT NULL,
    model TEXT,
    status INTEGER NOT NULL,
    streamed INTEGER NOT NULL,
    input_tokens INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    cache_read_tokens INTEGER NOT NULL,
    cache_write_5m_tokens INTEGER NOT NULL,
    cache_write_1h_tokens INTEGER NOT NULL,
    web_search_requests INTEGER NOT NULL,
    fast INTEGER NOT NULL,
    us_geo INTEGER NOT NULL,
    cost_usd REAL,
    upstream_request_id TEXT,
    batch_item TEXT UNIQUE,
    attempts INTEGER NOT NULL,
    error TEXT
);
CREATE INDEX IF NOT EXISTS requests_request_id ON requests(request_id);
CREATE INDEX IF NOT EXISTS requests_ts ON requests(ts_ms);
CREATE INDEX IF NOT EXISTS requests_key_ts ON requests(key_name, ts_ms);
CREATE TABLE IF NOT EXISTS pins (
    resource_id TEXT PRIMARY KEY,
    key_name TEXT NOT NULL,
    ts_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS upstream_keys (
    name TEXT PRIMARY KEY,
    secret TEXT NOT NULL,
    enabled INTEGER NOT NULL,
    created_ms INTEGER NOT NULL,
    balance_usd REAL,
    balance_set_ms INTEGER NOT NULL,
    cooldown_until_ms INTEGER NOT NULL,
    reason TEXT,
    exhausted_ms INTEGER,
    deleted_ms INTEGER,
    reset_at_ms INTEGER,
    monthly_budget_usd REAL
);
CREATE TABLE IF NOT EXISTS clients (
    name TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL,
    token_hint TEXT NOT NULL,
    enabled INTEGER NOT NULL,
    budget_usd REAL,
    created_ms INTEGER NOT NULL,
    deleted_ms INTEGER
);
CREATE TABLE IF NOT EXISTS settings (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS credit_periods (
    id INTEGER PRIMARY KEY,
    key_name TEXT NOT NULL,
    started_ms INTEGER NOT NULL,
    start_reason TEXT NOT NULL,
    refilled_after_ms INTEGER,
    ended_ms INTEGER,
    end_reason TEXT
);
CREATE INDEX IF NOT EXISTS credit_periods_key ON credit_periods(key_name, started_ms);
"#;

impl Store {
    pub fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path).with_context(|| format!("opening database {path}"))?;
        conn.execute_batch(SCHEMA).context("creating schema")?;
        // Columns added after the first release; databases created before them get them here.
        for (table, col, ty) in [("upstream_keys", "reset_at_ms", "INTEGER"), ("upstream_keys", "monthly_budget_usd", "REAL")] {
            let has: bool = conn
                .prepare(&format!("SELECT 1 FROM pragma_table_info('{table}') WHERE name = ?1"))?
                .exists(params![col])?;
            if !has {
                conn.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN {col} {ty}")).with_context(|| format!("adding {table}.{col}"))?;
            }
        }
        let (tx, rx) = mpsc::channel();
        Ok(Store { tx, rx: Mutex::new(Some(rx)), writer: Mutex::new(None), path: path.to_string(), read: Mutex::new(conn) })
    }

    pub fn load(&self, pin_retention_days: u64) -> Result<Loaded> {
        let c = self.read.lock();
        let cutoff = crate::now_ms() - (pin_retention_days as i64) * 86_400_000;
        c.execute("DELETE FROM pins WHERE ts_ms < ?1", params![cutoff])?;

        let mut st = c.prepare(
            "SELECT name, secret, enabled, created_ms, balance_usd, balance_set_ms, cooldown_until_ms, reason, exhausted_ms, deleted_ms,
                    reset_at_ms, monthly_budget_usd
             FROM upstream_keys ORDER BY created_ms, name",
        )?;
        let keys = st
            .query_map([], |r| {
                Ok(KeyRow {
                    name: r.get(0)?,
                    secret: r.get(1)?,
                    enabled: r.get(2)?,
                    created_ms: r.get(3)?,
                    balance_usd: r.get(4)?,
                    balance_set_ms: r.get(5)?,
                    cooldown_until_ms: r.get(6)?,
                    reason: r.get(7)?,
                    exhausted_ms: r.get(8)?,
                    deleted_ms: r.get(9)?,
                    reset_at_ms: r.get(10)?,
                    monthly_budget_usd: r.get(11)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut st = c.prepare(
            "SELECT name, token_hash, token_hint, enabled, budget_usd, created_ms, deleted_ms FROM clients ORDER BY created_ms, name",
        )?;
        let clients = st
            .query_map([], |r| {
                Ok(ClientRow {
                    name: r.get(0)?,
                    token_hash: r.get(1)?,
                    token_hint: r.get(2)?,
                    enabled: r.get(3)?,
                    budget_usd: r.get(4)?,
                    created_ms: r.get(5)?,
                    deleted_ms: r.get(6)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut pins = HashMap::new();
        let mut st = c.prepare("SELECT resource_id, key_name, ts_ms FROM pins")?;
        for r in st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?)))? {
            let (id, key, ts) = r?;
            pins.insert(id, (key, ts));
        }
        let sums = |sql: &str| -> Result<HashMap<String, f64>> {
            let mut m = HashMap::new();
            let mut st = c.prepare(sql)?;
            for r in st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?)))? {
                let (k, v) = r?;
                m.insert(k, v);
            }
            Ok(m)
        };
        let key_spend = sums("SELECT key_name, SUM(cost_usd) FROM requests WHERE key_name IS NOT NULL AND cost_usd IS NOT NULL GROUP BY key_name")?;
        let client_spend = sums("SELECT client, SUM(cost_usd) FROM requests WHERE cost_usd IS NOT NULL GROUP BY client")?;
        let mut open_periods = HashMap::new();
        let mut st = c.prepare("SELECT key_name, started_ms, start_reason, refilled_after_ms FROM credit_periods WHERE ended_ms IS NULL")?;
        for r in st.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, OpenPeriod { started_ms: r.get(1)?, start_reason: r.get(2)?, refilled_after_ms: r.get(3)? }))
        })? {
            let (k, v) = r?;
            open_periods.insert(k, v);
        }
        Ok(Loaded { keys, clients, pins, key_spend, client_spend, open_periods })
    }

    /// Per key, what the proxy spent during the most recent full credit cycle: the latest
    /// period that started with a refill and ran out of credits, not older than the key's
    /// current secret. A key's first period (added or tracking started mid-cycle) holds an
    /// unknown remainder rather than a refill, and cycles in which only the credit check got
    /// through (flapping) say nothing about the refill size, so both are skipped.
    pub fn last_cycle_spend(&self) -> Result<HashMap<String, f64>> {
        let c = self.read.lock();
        let mut st = c.prepare(
            "SELECT p.key_name, p.started_ms, COALESCE(SUM(r.cost_usd), 0)
             FROM credit_periods p
             LEFT JOIN requests r ON r.key_name = p.key_name AND r.ts_ms >= p.started_ms AND r.ts_ms <= p.ended_ms
             WHERE p.end_reason = 'out of credits' AND p.start_reason LIKE 'refill%'
               AND p.started_ms >= COALESCE((SELECT MAX(q.started_ms) FROM credit_periods q
                    WHERE q.key_name = p.key_name AND q.start_reason IN ('key added', 'key replaced')), 0)
             GROUP BY p.id
             HAVING COUNT(CASE WHEN r.status BETWEEN 200 AND 299 AND r.client <> '_key_check' THEN 1 END) > 0
             ORDER BY p.started_ms",
        )?;
        let mut out = HashMap::new();
        for r in st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, f64>(2)?)))? {
            let (k, v) = r?;
            out.insert(k, v); // ordered by start, so the newest cycle wins
        }
        Ok(out)
    }

    /// Per key, the refills seen since its current secret, oldest first: each happened after
    /// `refilled_after_ms` and by `started_ms`. A refill that only the credit check ever got
    /// through (and then real traffic failed) was a false alarm and is skipped; one still in
    /// progress counts.
    pub fn refills(&self) -> Result<HashMap<String, Vec<crate::budget::Refill>>> {
        let c = self.read.lock();
        let mut st = c.prepare(
            "SELECT p.key_name, p.refilled_after_ms, p.started_ms
             FROM credit_periods p
             WHERE p.start_reason LIKE 'refill%'
               AND p.started_ms >= COALESCE((SELECT MAX(q.started_ms) FROM credit_periods q
                    WHERE q.key_name = p.key_name AND q.start_reason IN ('key added', 'key replaced')), 0)
               AND (p.ended_ms IS NULL OR EXISTS (SELECT 1 FROM requests r
                    WHERE r.key_name = p.key_name AND r.ts_ms >= p.started_ms AND r.ts_ms <= p.ended_ms
                      AND r.status BETWEEN 200 AND 299 AND r.client <> '_key_check'))
             ORDER BY p.started_ms",
        )?;
        let mut out: HashMap<String, Vec<crate::budget::Refill>> = HashMap::new();
        for r in st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?, r.get::<_, i64>(2)?)))? {
            let (k, after_ms, at_ms) = r?;
            out.entry(k).or_default().push(crate::budget::Refill { after_ms, at_ms });
        }
        Ok(out)
    }

    /// Spend on a key in the budget cycle [from, to), and whether the key got through that
    /// cycle without reaching its limit: the proxy tracked its current secret for the whole
    /// cycle, it had credit a day in (a day's grace for an imprecise reset time), and it
    /// didn't run out after that.
    pub fn quiet_cycle(&self, key: &str, from: i64, to: i64) -> Result<(f64, bool)> {
        const GRACE_MS: i64 = 86_400_000;
        let c = self.read.lock();
        Ok(c.query_row(
            "SELECT
                (SELECT COALESCE(SUM(cost_usd), 0) FROM requests WHERE key_name = ?1 AND ts_ms >= ?2 AND ts_ms < ?3),
                COALESCE((SELECT MAX(started_ms) FROM credit_periods
                          WHERE key_name = ?1 AND start_reason IN ('key added', 'key replaced', 'tracking started')) <= ?2, 0)
                AND EXISTS (SELECT 1 FROM credit_periods WHERE key_name = ?1 AND started_ms <= ?4 AND (ended_ms IS NULL OR ended_ms > ?4))
                AND NOT EXISTS (SELECT 1 FROM credit_periods WHERE key_name = ?1 AND end_reason = 'out of credits'
                                AND ended_ms >= ?4 AND ended_ms < ?3)",
            params![key, from, to, from + GRACE_MS],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    }

    /// Price requests that were logged without a cost because their model was missing from
    /// the price table at the time (e.g. a model released after this build). Every token
    /// count is stored, so the cost is the same as if the price had been known. Runs at
    /// startup, before spend totals are loaded. Returns how many rows were priced.
    pub fn reprice_unpriced(&self, pricing: &crate::pricing::Pricing) -> Result<usize> {
        let mut c = self.read.lock();
        let tx = c.transaction()?;
        let rows: Vec<(i64, String, Usage, bool)> = {
            let mut st = tx.prepare(
                "SELECT id, model, input_tokens, output_tokens, cache_read_tokens, cache_write_5m_tokens,
                        cache_write_1h_tokens, web_search_requests, fast, us_geo, batch_item IS NOT NULL
                 FROM requests WHERE cost_usd IS NULL AND model IS NOT NULL AND status BETWEEN 200 AND 299",
            )?;
            let it = st.query_map([], |r| {
                let (w5, w1): (i64, i64) = (r.get(5)?, r.get(6)?);
                let usage = Usage {
                    input: r.get::<_, i64>(2)? as u64,
                    output: r.get::<_, i64>(3)? as u64,
                    cache_read: r.get::<_, i64>(4)? as u64,
                    cache_creation_total: (w5 + w1) as u64,
                    cache_write_5m: Some(w5 as u64),
                    cache_write_1h: Some(w1 as u64),
                    web_search_requests: r.get::<_, i64>(7)? as u64,
                    fast: r.get(8)?,
                    us_geo: r.get(9)?,
                };
                Ok((r.get(0)?, r.get(1)?, usage, r.get(10)?))
            })?;
            it.collect::<rusqlite::Result<_>>()?
        };
        let mut n = 0;
        for (id, model, usage, batch) in rows {
            if let Some(cost) = pricing.cost(&model, &usage, batch) {
                tx.execute("UPDATE requests SET cost_usd = ?2 WHERE id = ?1", params![id, cost])?;
                n += 1;
            }
        }
        tx.commit()?;
        Ok(n)
    }

    /// Spend recorded for a key since `since_ms`.
    pub fn key_spend_since(&self, key: &str, since_ms: i64) -> Result<f64> {
        let c = self.read.lock();
        Ok(c.query_row(
            "SELECT COALESCE(SUM(cost_usd), 0) FROM requests WHERE key_name = ?1 AND ts_ms >= ?2",
            params![key, since_ms],
            |r| r.get(0),
        )?)
    }

    pub fn get_setting(&self, k: &str) -> Result<Option<String>> {
        let c = self.read.lock();
        Ok(c.query_row("SELECT v FROM settings WHERE k = ?1", params![k], |r| r.get(0)).optional()?)
    }

    pub fn put_setting(&self, k: &str, v: &str) -> Result<()> {
        let c = self.read.lock();
        c.execute("INSERT INTO settings (k, v) VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = excluded.v", params![k, v])?;
        Ok(())
    }

    pub fn delete_setting(&self, k: &str) -> Result<()> {
        self.read.lock().execute("DELETE FROM settings WHERE k = ?1", params![k])?;
        Ok(())
    }

    pub fn start_writer(&self, on_insert: OnInsert) -> Result<()> {
        let rx = self.rx.lock().take().context("writer already started")?;
        let conn = Connection::open(&self.path)?;
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;")?;
        let handle = std::thread::Builder::new().name("store-writer".into()).spawn(move || writer_loop(conn, rx, on_insert))?;
        *self.writer.lock() = Some(handle);
        Ok(())
    }

    pub fn record_request(&self, row: RequestRow) {
        let _ = self.tx.send(Op::Request(Box::new(row)));
    }
    pub fn save_pin(&self, resource_id: String, key_name: String) {
        let _ = self.tx.send(Op::Pin(resource_id, key_name, crate::now_ms()));
    }
    pub fn save_key(&self, k: KeyRow) {
        let _ = self.tx.send(Op::Key(k));
    }
    pub fn save_client(&self, c: ClientRow) {
        let _ = self.tx.send(Op::Client(c));
    }
    pub fn start_period(&self, key: &str, p: OpenPeriod) {
        let _ = self.tx.send(Op::PeriodStart(key.to_string(), p));
    }
    pub fn end_period(&self, key: &str, ended_ms: i64, reason: &str) {
        let _ = self.tx.send(Op::PeriodEnd(key.to_string(), ended_ms, reason.to_string()));
    }

    /// Credit periods, newest first, with the spend and requests recorded during each.
    pub fn credit_periods(&self, key: Option<&str>, limit: u32) -> Result<Value> {
        let c = self.read.lock();
        let mut st = c.prepare(
            "SELECT p.key_name, p.started_ms, p.start_reason, p.refilled_after_ms, p.ended_ms, p.end_reason,
                    COALESCE(SUM(r.cost_usd), 0),
                    COUNT(CASE WHEN r.status BETWEEN 200 AND 299 AND r.model IS NOT NULL AND r.client <> '_key_check' THEN 1 END),
                    COALESCE(SUM(r.input_tokens + r.cache_read_tokens + r.cache_write_5m_tokens + r.cache_write_1h_tokens), 0),
                    COALESCE(SUM(r.output_tokens), 0)
             FROM credit_periods p
             LEFT JOIN requests r ON r.key_name = p.key_name AND r.ts_ms >= p.started_ms
                  AND (p.ended_ms IS NULL OR r.ts_ms <= p.ended_ms)
             WHERE (?1 IS NULL OR p.key_name = ?1)
             GROUP BY p.id ORDER BY p.started_ms DESC, p.id DESC LIMIT ?2",
        )?;
        let rows = st
            .query_map(params![key, limit], |r| {
                Ok(json!({
                    "key": r.get::<_, String>(0)?,
                    "started_ms": r.get::<_, i64>(1)?,
                    "start_reason": r.get::<_, String>(2)?,
                    "refilled_after_ms": r.get::<_, Option<i64>>(3)?,
                    "ended_ms": r.get::<_, Option<i64>>(4)?,
                    "end_reason": r.get::<_, Option<String>>(5)?,
                    "spend_usd": (r.get::<_, f64>(6)? * 1e6).round() / 1e6,
                    "requests": r.get::<_, i64>(7)?,
                    "input_tokens": r.get::<_, i64>(8)?,
                    "output_tokens": r.get::<_, i64>(9)?,
                }))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(Value::Array(rows))
    }

    /// Flush pending writes and stop the writer thread.
    pub fn shutdown(&self) {
        let _ = self.tx.send(Op::Shutdown);
        if let Some(h) = self.writer.lock().take() {
            let _ = h.join();
        }
    }

    pub fn get_request(&self, request_id: &str) -> Result<Option<Value>> {
        let c = self.read.lock();
        let mut st = c.prepare(
            "SELECT request_id, ts_ms, client, key_name, method, path, model, status, streamed,
                    input_tokens, output_tokens, cache_read_tokens, cache_write_5m_tokens, cache_write_1h_tokens,
                    web_search_requests, fast, us_geo, cost_usd, upstream_request_id, attempts, error
             FROM requests WHERE request_id = ?1 AND batch_item IS NULL ORDER BY id LIMIT 1",
        )?;
        let Some(mut row) = st.query_row(params![request_id], request_json).optional()? else { return Ok(None) };
        // A batch results download is logged as this row plus one row per result item it
        // metered. Report the items' totals here.
        let (items, unpriced, cost, sums): (i64, i64, Option<f64>, [i64; 6]) = c.query_row(
            "SELECT COUNT(*), COALESCE(SUM(cost_usd IS NULL), 0), ROUND(SUM(cost_usd), 6),
                    COALESCE(SUM(input_tokens), 0), COALESCE(SUM(output_tokens), 0), COALESCE(SUM(cache_read_tokens), 0),
                    COALESCE(SUM(cache_write_5m_tokens), 0), COALESCE(SUM(cache_write_1h_tokens), 0),
                    COALESCE(SUM(web_search_requests), 0)
             FROM requests WHERE request_id = ?1 AND batch_item IS NOT NULL",
            params![request_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, [r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?, r.get(7)?, r.get(8)?])),
        )?;
        if items > 0 {
            for (field, v) in [
                "input_tokens",
                "output_tokens",
                "cache_read_input_tokens",
                "cache_write_5m_input_tokens",
                "cache_write_1h_input_tokens",
                "web_search_requests",
            ]
            .into_iter()
            .zip(sums)
            {
                row["usage"][field] = json!(v);
            }
            row["cost_usd"] = json!(cost);
            row["batch_items"] = json!(items);
            row["unpriced_batch_items"] = json!(unpriced);
        }
        Ok(Some(row))
    }

    /// Most recent requests, newest first.
    pub fn recent_requests(&self, limit: u32) -> Result<Value> {
        let c = self.read.lock();
        let mut st = c.prepare(
            "SELECT request_id, ts_ms, client, key_name, method, path, model, status, streamed,
                    input_tokens, output_tokens, cache_read_tokens, cache_write_5m_tokens, cache_write_1h_tokens,
                    web_search_requests, fast, us_geo, cost_usd, upstream_request_id, attempts, error
             FROM requests WHERE batch_item IS NULL ORDER BY id DESC LIMIT ?1",
        )?;
        let rows = st.query_map(params![limit], request_json)?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(Value::Array(rows))
    }

    /// Aggregated usage since `since_ms`, grouped by one of key|client|model|day.
    /// `split` (key|client|model) adds a second grouping column, e.g. day x model for charts.
    /// `tz_offset_min` shifts the day buckets into the caller's local time (minutes east of UTC).
    pub fn usage_summary(
        &self,
        since_ms: i64,
        group_by: &str,
        split: Option<&str>,
        tz_offset_min: i64,
        client: Option<&str>,
    ) -> Result<Value> {
        let column = |g: &str| -> Result<&'static str> {
            Ok(match g {
                "key" => "COALESCE(key_name, '')",
                "client" => "client",
                "model" => "COALESCE(model, '')",
                "day" => "strftime('%Y-%m-%d', (ts_ms / 1000) + ?3 * 60, 'unixepoch')",
                _ => anyhow::bail!("group_by must be key, client, model or day"),
            })
        };
        let col = column(group_by)?;
        let split = match split {
            None | Some("") => None,
            Some(s) if s == group_by || s == "day" => anyhow::bail!("split must be key, client or model and differ from group_by"),
            Some(s) => Some((s.to_string(), column(s)?)),
        };
        let split_col = split.as_ref().map(|(_, c)| *c).unwrap_or("''");
        let tz = tz_offset_min.clamp(-16 * 60, 16 * 60);
        // `?3 = ?3` keeps ?3 bound when the day column (its only other use) is not selected.
        let sql = format!(
            "SELECT {col} AS k, {split_col} AS s, COUNT(*), SUM(input_tokens), SUM(output_tokens), SUM(cache_read_tokens),
                    SUM(cache_write_5m_tokens), SUM(cache_write_1h_tokens), SUM(web_search_requests),
                    COALESCE(SUM(cost_usd), 0), SUM(CASE WHEN cost_usd IS NULL AND model IS NOT NULL AND status < 300 THEN 1 ELSE 0 END),
                    SUM(CASE WHEN status >= 400 THEN 1 ELSE 0 END)
             FROM requests WHERE ts_ms >= ?1 AND (?2 IS NULL OR client = ?2) AND ?3 = ?3 GROUP BY k, s ORDER BY k, s"
        );
        let c = self.read.lock();
        let mut st = c.prepare(&sql)?;
        let rows = st
            .query_map(params![since_ms, client, tz], |r| {
                let mut v = json!({
                    group_by: r.get::<_, String>(0)?,
                    "requests": r.get::<_, i64>(2)?,
                    "input_tokens": r.get::<_, i64>(3)?,
                    "output_tokens": r.get::<_, i64>(4)?,
                    "cache_read_input_tokens": r.get::<_, i64>(5)?,
                    "cache_write_5m_input_tokens": r.get::<_, i64>(6)?,
                    "cache_write_1h_input_tokens": r.get::<_, i64>(7)?,
                    "web_search_requests": r.get::<_, i64>(8)?,
                    "cost_usd": r.get::<_, f64>(9)?,
                    "unpriced_requests": r.get::<_, i64>(10)?,
                    "errors": r.get::<_, i64>(11)?,
                });
                if let Some((name, _)) = &split {
                    v[name.as_str()] = json!(r.get::<_, String>(1)?);
                }
                Ok(v)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(Value::Array(rows))
    }
}

fn request_json(r: &rusqlite::Row) -> rusqlite::Result<Value> {
    Ok(json!({
        "request_id": r.get::<_, String>(0)?,
        "ts_ms": r.get::<_, i64>(1)?,
        "client": r.get::<_, String>(2)?,
        "key": r.get::<_, Option<String>>(3)?,
        "method": r.get::<_, String>(4)?,
        "path": r.get::<_, String>(5)?,
        "model": r.get::<_, Option<String>>(6)?,
        "status": r.get::<_, i64>(7)?,
        "streamed": r.get::<_, bool>(8)?,
        "usage": {
            "input_tokens": r.get::<_, i64>(9)?,
            "output_tokens": r.get::<_, i64>(10)?,
            "cache_read_input_tokens": r.get::<_, i64>(11)?,
            "cache_write_5m_input_tokens": r.get::<_, i64>(12)?,
            "cache_write_1h_input_tokens": r.get::<_, i64>(13)?,
            "web_search_requests": r.get::<_, i64>(14)?,
            "fast": r.get::<_, bool>(15)?,
            "us_geo": r.get::<_, bool>(16)?,
        },
        "cost_usd": r.get::<_, Option<f64>>(17)?,
        "upstream_request_id": r.get::<_, Option<String>>(18)?,
        "attempts": r.get::<_, i64>(19)?,
        "error": r.get::<_, Option<String>>(20)?,
    }))
}

fn writer_loop(mut conn: Connection, rx: mpsc::Receiver<Op>, on_insert: OnInsert) {
    let mut done = false;
    while !done {
        let Ok(first) = rx.recv() else { break };
        let mut batch = vec![first];
        while batch.len() < 512 {
            match rx.try_recv() {
                Ok(op) => batch.push(op),
                Err(_) => break,
            }
        }
        let mut inserted = Vec::new();
        let res = (|| -> rusqlite::Result<()> {
            let tx = conn.transaction()?;
            for op in batch {
                match op {
                    Op::Request(row) => {
                        let (w5, w1) = row.usage.cache_writes();
                        let n = tx.execute(
                            "INSERT OR IGNORE INTO requests (request_id, ts_ms, client, key_name, method, path, model, status,
                                streamed, input_tokens, output_tokens, cache_read_tokens, cache_write_5m_tokens,
                                cache_write_1h_tokens, web_search_requests, fast, us_geo, cost_usd, upstream_request_id,
                                batch_item, attempts, error)
                             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22)",
                            params![
                                row.request_id,
                                row.ts_ms,
                                row.client,
                                row.key_name,
                                row.method,
                                row.path,
                                row.model,
                                row.status,
                                row.streamed,
                                row.usage.input as i64,
                                row.usage.output as i64,
                                row.usage.cache_read as i64,
                                w5 as i64,
                                w1 as i64,
                                row.usage.web_search_requests as i64,
                                row.usage.fast,
                                row.usage.us_geo,
                                row.cost_usd,
                                row.upstream_request_id,
                                row.batch_item,
                                row.attempts,
                                row.error,
                            ],
                        )?;
                        if n == 1 {
                            inserted.push(row);
                        }
                    }
                    Op::Pin(id, key, ts) => {
                        tx.execute(
                            "INSERT INTO pins (resource_id, key_name, ts_ms) VALUES (?1, ?2, ?3)
                             ON CONFLICT(resource_id) DO UPDATE SET key_name = excluded.key_name, ts_ms = excluded.ts_ms",
                            params![id, key, ts],
                        )?;
                    }
                    Op::Key(k) => {
                        tx.execute(
                            "INSERT INTO upstream_keys (name, secret, enabled, created_ms, balance_usd, balance_set_ms,
                                cooldown_until_ms, reason, exhausted_ms, deleted_ms, reset_at_ms, monthly_budget_usd)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
                             ON CONFLICT(name) DO UPDATE SET secret = excluded.secret, enabled = excluded.enabled,
                                created_ms = excluded.created_ms, balance_usd = excluded.balance_usd,
                                balance_set_ms = excluded.balance_set_ms, cooldown_until_ms = excluded.cooldown_until_ms,
                                reason = excluded.reason, exhausted_ms = excluded.exhausted_ms, deleted_ms = excluded.deleted_ms,
                                reset_at_ms = excluded.reset_at_ms, monthly_budget_usd = excluded.monthly_budget_usd",
                            params![
                                k.name,
                                k.secret,
                                k.enabled,
                                k.created_ms,
                                k.balance_usd,
                                k.balance_set_ms,
                                k.cooldown_until_ms,
                                k.reason,
                                k.exhausted_ms,
                                k.deleted_ms,
                                k.reset_at_ms,
                                k.monthly_budget_usd
                            ],
                        )?;
                    }
                    Op::Client(c) => {
                        tx.execute(
                            "INSERT INTO clients (name, token_hash, token_hint, enabled, budget_usd, created_ms, deleted_ms)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                             ON CONFLICT(name) DO UPDATE SET token_hash = excluded.token_hash, token_hint = excluded.token_hint,
                                enabled = excluded.enabled, budget_usd = excluded.budget_usd, created_ms = excluded.created_ms,
                                deleted_ms = excluded.deleted_ms",
                            params![c.name, c.token_hash, c.token_hint, c.enabled, c.budget_usd, c.created_ms, c.deleted_ms],
                        )?;
                    }
                    Op::PeriodStart(key, p) => {
                        tx.execute(
                            "INSERT INTO credit_periods (key_name, started_ms, start_reason, refilled_after_ms) VALUES (?1, ?2, ?3, ?4)",
                            params![key, p.started_ms, p.start_reason, p.refilled_after_ms],
                        )?;
                    }
                    Op::PeriodEnd(key, ended_ms, reason) => {
                        tx.execute(
                            "UPDATE credit_periods SET ended_ms = ?2, end_reason = ?3 WHERE key_name = ?1 AND ended_ms IS NULL",
                            params![key, ended_ms, reason],
                        )?;
                    }
                    Op::Shutdown => done = true,
                }
            }
            tx.commit()
        })();
        match res {
            Ok(()) => {
                for row in &inserted {
                    on_insert(row);
                }
            }
            Err(e) => tracing::error!("database write failed: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn pins_still_in_use_outlive_the_retention_period() {
        let dir = std::env::temp_dir().join(format!("ckr-store-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("t.db");
        let db = db.to_str().unwrap();
        let day = 86_400_000;
        let age_pins = |days: i64| {
            let s = Store::open(db).unwrap();
            s.read.lock().execute("UPDATE pins SET ts_ms = ts_ms - ?1", params![days * day]).unwrap();
        };
        {
            let s = Store::open(db).unwrap();
            s.start_writer(Box::new(|_| {})).unwrap();
            s.save_pin("file_used".into(), "k".into());
            s.save_pin("file_idle".into(), "k".into());
            s.shutdown();
        }
        age_pins(80);
        {
            // Restart 80 days in: both pins are kept, and one of them gets used.
            let s = Arc::new(Store::open(db).unwrap());
            let cfg: crate::config::Config = toml::from_str("").unwrap();
            let pool = crate::pool::Pool::new(&cfg, vec![], vec![], s.clone()).unwrap();
            s.start_writer(Box::new(|_| {})).unwrap();
            assert_eq!(pool.pinned("file_used").as_deref(), Some("k"));
            s.shutdown();
        }
        age_pins(20);
        // 100 days after both were created: only the unused one is forgotten.
        let pins = Store::open(db).unwrap().load(90).unwrap().pins;
        assert!(pins.contains_key("file_used"), "{pins:?}");
        assert!(!pins.contains_key("file_idle"), "{pins:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
