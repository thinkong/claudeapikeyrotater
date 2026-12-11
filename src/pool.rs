//! Upstream key pool and client registry. Both live in memory (authoritative) and are
//! persisted through the store, so the admin UI can change them while the proxy runs.

use crate::budget::{self, Refill, ResetGuess};
use crate::config::{Config, Cooldowns, SeedClient, SeedKey};
use crate::now_ms;
use crate::store::{ClientRow, KeyRow, OpenPeriod, RequestRow, Store};
use anyhow::{bail, Context, Result};
use parking_lot::Mutex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

struct KeyInfo {
    row: KeyRow,
    spend: f64,
    spend_since_balance: f64,
    requests: u64,
    last_used_ms: i64,
    last_error: Option<String>,
    /// The current credit period (funded since), if the key has credit.
    period: Option<OpenPeriod>,
    period_spend: f64,
    /// Last time the key was seen without credit (credit error or failed check).
    last_credit_fail_ms: Option<i64>,
    /// Came back through a 1-token check and no real request has succeeded since.
    probation: bool,
    /// What the proxy spent during the last full credit cycle (refill until out of credits).
    last_cycle_spend: Option<f64>,
    /// Multiplier on the credit re-check interval; doubles when a key that passed a check
    /// immediately fails real traffic again, resets once real traffic succeeds.
    check_backoff: u32,
    /// Refills seen since the current secret (oldest first), and the monthly reset guessed from them.
    refills: Vec<Refill>,
    reset: Option<ResetGuess>,
    /// The reset in use: set by hand (`row.reset_at_ms`), else the guess. Every month on its
    /// day of the month and time of day.
    anchor: Option<i64>,
    /// The current budget cycle: from the last reset until `next_reset_ms`.
    cycle_start_ms: i64,
    next_reset_ms: Option<i64>,
    cycle_spend: f64,
    /// Spend in the previous cycle, if the key got through all of it without running out:
    /// it hadn't reached its limit, so the budget is at least this.
    quiet_cycle_spend: Option<f64>,
}

impl KeyInfo {
    fn new(row: KeyRow) -> Self {
        KeyInfo {
            row,
            spend: 0.0,
            spend_since_balance: 0.0,
            requests: 0,
            last_used_ms: 0,
            last_error: None,
            period: None,
            period_spend: 0.0,
            last_credit_fail_ms: None,
            probation: false,
            check_backoff: 1,
            last_cycle_spend: None,
            refills: Vec::new(),
            reset: None,
            anchor: None,
            cycle_start_ms: 0,
            next_reset_ms: None,
            cycle_spend: 0.0,
            quiet_cycle_spend: None,
        }
    }

    /// Re-guess the reset from the refills, pick the reset in use, and load the current and
    /// previous cycle from the store.
    fn sync_cycle(&mut self, store: &Store, now: i64) {
        self.reset = budget::guess(&self.refills);
        self.anchor = self.row.reset_at_ms.or(self.reset.map(|g| g.anchor_ms));
        self.cycle_spend = 0.0;
        self.quiet_cycle_spend = None;
        let Some(anchor) = self.anchor else {
            self.cycle_start_ms = 0;
            self.next_reset_ms = None;
            return;
        };
        let (prev, next) = budget::cycle(anchor, now);
        self.cycle_start_ms = prev;
        self.next_reset_ms = Some(next);
        self.cycle_spend = store.key_spend_since(&self.row.name, prev).unwrap_or(0.0);
        let (before, _) = budget::cycle(anchor, prev - 1);
        if let Ok((spend, true)) = store.quiet_cycle(&self.row.name, before, prev) {
            self.quiet_cycle_spend = Some(spend);
        }
    }

    /// Past the reset, a new cycle starts; an out-of-credits key is due for a credit check
    /// right away instead of at its next scheduled one.
    fn roll(&mut self, store: &Store, now: i64) {
        if self.next_reset_ms.map_or(true, |next| now < next) {
            return;
        }
        self.sync_cycle(store, now);
        if self.row.exhausted_ms.is_some() {
            self.row.cooldown_until_ms = self.row.cooldown_until_ms.min(now);
        }
    }

    /// Spend that counts against the budget now: since the last reset if there is one,
    /// else since the key was last funded.
    fn spend_now(&self) -> f64 {
        if self.anchor.is_some() {
            self.cycle_spend
        } else {
            self.period_spend
        }
    }

    /// The monthly budget and where it comes from: set by hand; learned from the last full
    /// cycle (refill until out of credits), or more if a later cycle spent more; or only a
    /// lower bound, from a cycle the key got through without reaching its limit.
    fn budget(&self) -> Option<(f64, &'static str)> {
        if let Some(b) = self.row.monthly_budget_usd {
            return Some((b, "set"));
        }
        let spent = self.spend_now();
        match (self.last_cycle_spend, self.quiet_cycle_spend) {
            (Some(l), q) => Some((l.max(q.unwrap_or(0.0)).max(spent), "learned")),
            (None, Some(q)) => Some((q.max(spent), "at_least")),
            (None, None) => None,
        }
    }

    fn credit_left_estimate(&self) -> Option<f64> {
        if self.row.exhausted_ms.is_some() {
            return Some(0.0);
        }
        self.budget().map(|(b, _)| (b - self.spend_now()).max(0.0))
    }
}

/// Re-check interval cap for a key that keeps flapping.
const MAX_CHECK_INTERVAL_SECS: u64 = 86_400;

struct ClientInfo {
    row: ClientRow,
}

/// A resource pinned to the key that created it. `touched_ms` is when it was last used, so
/// `pin_retention_days` only forgets pins nobody uses.
struct PinInfo {
    key: String,
    touched_ms: i64,
}

/// A pin's stored last-use time is refreshed at most this often.
const PIN_TOUCH_EVERY_MS: i64 = 86_400_000;

struct Inner {
    keys: BTreeMap<String, KeyInfo>,
    clients: BTreeMap<String, ClientInfo>,
    by_hash: HashMap<String, String>,
    pins: HashMap<String, PinInfo>,
    client_spend: HashMap<String, f64>,
    /// Keys with a background credit check in flight.
    checking: HashSet<String>,
}

pub struct Pool {
    inner: Mutex<Inner>,
    store: Arc<Store>,
    cooldowns: Cooldowns,
    prefer_soonest_reset: bool,
}

/// A key chosen for one upstream attempt.
#[derive(Clone, Debug)]
pub struct Picked {
    pub name: String,
    pub secret: String,
}

#[derive(Debug)]
pub struct Unavailable {
    pub retry_after_secs: u64,
    pub all_out_of_credit: bool,
    pub no_keys: bool,
}

/// Why a key named by a pin or `x-proxy-key` can't serve a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotUsable {
    Unknown,
    Disabled,
}

/// An authenticated client.
pub struct ClientAuth {
    pub name: String,
    pub over_budget: bool,
}

pub fn round6(x: f64) -> f64 {
    (x * 1e6).round() / 1e6
}

pub fn hash_token(token: &str) -> String {
    hex(&Sha256::digest(token.as_bytes()))
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub fn new_client_token() -> String {
    format!("sk-ckr-{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple())
}

pub fn hint(secret: &str) -> String {
    let tail: String = secret.chars().rev().take(4).collect::<Vec<_>>().into_iter().rev().collect();
    format!("…{tail}")
}

/// Why a stored key can't be sent: it has to fit in an `x-api-key` header.
pub const UNSENDABLE_SECRET: &str =
    "the stored API key contains characters that can't be sent in an HTTP header; replace it in the web UI";

/// A new upstream API key must be non-empty visible ASCII, as API keys are: that also keeps it
/// sendable in an `x-api-key` header, and catches a paste with a line break or a typographic character.
pub fn validate_secret(secret: &str) -> Result<()> {
    if secret.is_empty() {
        bail!("the API key is empty");
    }
    if !secret.bytes().all(|b| b.is_ascii_graphic()) {
        bail!("the API key can only contain visible ASCII characters: no spaces, line breaks or typographic characters");
    }
    Ok(())
}

pub fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 64 || !name.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c)) {
        bail!("names must be 1-64 characters: letters, digits, '-', '_' or '.'");
    }
    Ok(())
}

impl Pool {
    pub fn new(cfg: &Config, seed_keys: Vec<SeedKey>, seed_clients: Vec<SeedClient>, store: Arc<Store>) -> Result<Self> {
        let loaded = store.load(cfg.routing.pin_retention_days)?;
        let now = now_ms();
        let mut known_keys: HashSet<String> = loaded.keys.iter().map(|k| k.name.clone()).collect();
        let known_clients: HashSet<String> = loaded.clients.iter().map(|c| c.name.clone()).collect();

        let mut key_rows = loaded.keys;
        for s in seed_keys {
            if known_keys.insert(s.name.clone()) {
                // Checked only on import: a seed imported long ago may since have been replaced in the UI.
                let secret = s.secret.trim().to_string();
                validate_secret(&secret).with_context(|| format!("key {} in the config", s.name))?;
                tracing::info!("importing key {} from config", s.name);
                let row = KeyRow {
                    name: s.name,
                    secret,
                    enabled: true,
                    created_ms: now,
                    balance_usd: s.balance_usd,
                    balance_set_ms: now,
                    ..Default::default()
                };
                store.save_key(row.clone());
                key_rows.push(row);
            }
        }
        let mut client_rows = loaded.clients;
        for s in seed_clients {
            if !known_clients.contains(&s.name) {
                tracing::info!("importing client {} from config", s.name);
                let row = ClientRow {
                    name: s.name,
                    token_hash: hash_token(&s.token),
                    token_hint: hint(&s.token),
                    enabled: true,
                    budget_usd: s.budget_usd,
                    created_ms: now,
                    deleted_ms: None,
                };
                store.save_client(row.clone());
                client_rows.push(row);
            }
        }

        let mut open_periods = loaded.open_periods;
        let mut last_cycle = store.last_cycle_spend()?;
        let mut refills = store.refills()?;
        let mut keys = BTreeMap::new();
        for row in key_rows.into_iter().filter(|r| r.deleted_ms.is_none()) {
            let mut k = KeyInfo::new(row);
            k.spend_since_balance =
                if k.row.balance_usd.is_some() { store.key_spend_since(&k.row.name, k.row.balance_set_ms)? } else { 0.0 };
            k.spend = loaded.key_spend.get(&k.row.name).copied().unwrap_or(0.0);
            k.last_credit_fail_ms = k.row.exhausted_ms;
            k.last_cycle_spend = last_cycle.remove(&k.row.name);
            k.refills = refills.remove(&k.row.name).unwrap_or_default();
            k.sync_cycle(&store, now);
            let open = open_periods.remove(&k.row.name);
            match (k.row.exhausted_ms, open) {
                (None, Some(p)) => {
                    k.period_spend = store.key_spend_since(&k.row.name, p.started_ms)?;
                    k.period = Some(p);
                }
                (None, None) => {
                    // Funded key from before credit tracking existed: start tracking now.
                    let p = OpenPeriod { started_ms: now, start_reason: "tracking started".into(), refilled_after_ms: None };
                    store.start_period(&k.row.name, p.clone());
                    k.period = Some(p);
                }
                (Some(at), Some(_)) => store.end_period(&k.row.name, at, "out of credits"),
                (Some(_), None) => {}
            }
            keys.insert(k.row.name.clone(), k);
        }
        let mut clients = BTreeMap::new();
        let mut by_hash = HashMap::new();
        for row in client_rows.into_iter().filter(|r| r.deleted_ms.is_none()) {
            by_hash.insert(row.token_hash.clone(), row.name.clone());
            clients.insert(row.name.clone(), ClientInfo { row });
        }
        let pins = loaded.pins.into_iter().map(|(id, (key, touched_ms))| (id, PinInfo { key, touched_ms })).collect();
        Ok(Pool {
            inner: Mutex::new(Inner { keys, clients, by_hash, pins, client_spend: loaded.client_spend, checking: HashSet::new() }),
            store,
            cooldowns: cfg.cooldowns.clone(),
            prefer_soonest_reset: cfg.routing.prefer_soonest_reset,
        })
    }

    /// Usable for routing. An out-of-credits key stays out until a credit check
    /// (background or Refresh) succeeds; its timer only says when to check next.
    fn available(k: &KeyInfo, now: i64) -> bool {
        k.row.enabled && k.row.exhausted_ms.is_none() && k.row.cooldown_until_ms <= now
    }

    pub fn key_count(&self) -> usize {
        self.inner.lock().keys.len()
    }

    pub fn client_count(&self) -> usize {
        self.inner.lock().clients.len()
    }

    // ---------------------------------------------------------------- routing

    /// With `prefer_soonest_reset`, the healthy key whose budget resets soonest; keys with
    /// no guessed reset come after. Ties (and everything, with the option off) go by
    /// rendezvous hash: the same affinity always maps to the same healthy key, and when that
    /// key cools down only its share of traffic moves elsewhere.
    pub fn pick(&self, affinity: &[u8], exclude: &[String]) -> Result<Picked, Unavailable> {
        let now = now_ms();
        let mut inner = self.inner.lock();
        inner.keys.values_mut().for_each(|k| k.roll(&self.store, now));
        let prefer = self.prefer_soonest_reset;
        let best = inner
            .keys
            .values()
            .filter(|k| !exclude.contains(&k.row.name) && Self::available(k, now))
            .max_by_key(|k| {
                let mut h = Sha256::new();
                h.update(affinity);
                h.update([0u8]);
                h.update(k.row.name.as_bytes());
                let reset = if prefer { k.next_reset_ms.unwrap_or(i64::MAX) } else { 0 };
                (std::cmp::Reverse(reset), u64::from_be_bytes(h.finalize()[..8].try_into().unwrap()))
            })
            .map(|k| k.row.name.clone());
        match best {
            Some(name) => {
                let k = inner.keys.get_mut(&name).unwrap();
                k.requests += 1;
                k.last_used_ms = now;
                Ok(Picked { name, secret: k.row.secret.clone() })
            }
            None => Err(Self::unavailable(&inner, exclude, now)),
        }
    }

    /// A specific key for a credit check, enabled or not, regardless of cooldown.
    pub fn get(&self, name: &str) -> Option<Picked> {
        self.named(name, false).ok()
    }

    /// The key a client request names (pinned resource or `x-proxy-key`), regardless of
    /// cooldown. A disabled key serves no client traffic, named or not.
    pub fn get_for_request(&self, name: &str) -> Result<Picked, NotUsable> {
        self.named(name, true)
    }

    fn named(&self, name: &str, require_enabled: bool) -> Result<Picked, NotUsable> {
        let mut inner = self.inner.lock();
        let k = inner.keys.get_mut(name).ok_or(NotUsable::Unknown)?;
        if require_enabled && !k.row.enabled {
            return Err(NotUsable::Disabled);
        }
        k.requests += 1;
        k.last_used_ms = now_ms();
        Ok(Picked { name: name.to_string(), secret: k.row.secret.clone() })
    }

    fn unavailable(inner: &Inner, exclude: &[String], now: i64) -> Unavailable {
        let mut soonest = i64::MAX;
        let mut all_credit = !inner.keys.is_empty();
        for k in inner.keys.values() {
            if exclude.contains(&k.row.name) && Self::available(k, now) {
                all_credit = false;
                continue;
            }
            if !k.row.enabled {
                continue;
            }
            soonest = soonest.min(k.row.cooldown_until_ms);
            if k.row.exhausted_ms.is_none() {
                all_credit = false;
            }
        }
        let retry_after_secs = if soonest == i64::MAX { 1 } else { ((soonest - now).max(1000) / 1000) as u64 };
        let no_keys = !inner.keys.values().any(|k| k.row.enabled);
        Unavailable { retry_after_secs, all_out_of_credit: all_credit && !no_keys, no_keys }
    }

    /// The key a resource is pinned to. A hit counts as a use, so a pin that is still in use
    /// doesn't expire.
    pub fn pinned(&self, resource_id: &str) -> Option<String> {
        let now = now_ms();
        let mut inner = self.inner.lock();
        let p = inner.pins.get_mut(resource_id)?;
        let key = p.key.clone();
        let touch = now - p.touched_ms >= PIN_TOUCH_EVERY_MS;
        if touch {
            p.touched_ms = now;
        }
        drop(inner);
        if touch {
            self.store.save_pin(resource_id.to_string(), key.clone());
        }
        Some(key)
    }

    pub fn has_pins(&self) -> bool {
        !self.inner.lock().pins.is_empty()
    }

    pub fn pin(&self, resource_id: &str, key: &str) {
        let now = now_ms();
        let mut inner = self.inner.lock();
        if let Some(p) = inner.pins.get(resource_id) {
            if p.key == key && now - p.touched_ms < PIN_TOUCH_EVERY_MS {
                return;
            }
        }
        inner.pins.insert(resource_id.to_string(), PinInfo { key: key.to_string(), touched_ms: now });
        drop(inner);
        self.store.save_pin(resource_id.to_string(), key.to_string());
    }

    // ---------------------------------------------------------------- health

    fn update_key(&self, name: &str, f: impl FnOnce(&mut KeyInfo)) {
        let mut inner = self.inner.lock();
        let Some(k) = inner.keys.get_mut(name) else { return };
        f(k);
        let row = k.row.clone();
        drop(inner);
        self.store.save_key(row);
    }

    fn cooldown(&self, name: &str, secs: u64, reason: String) {
        let until = now_ms() + secs as i64 * 1000;
        self.update_key(name, |k| {
            k.last_error = Some(reason.clone());
            if until > k.row.cooldown_until_ms {
                k.row.cooldown_until_ms = until;
                k.row.reason = Some(reason);
            }
        });
    }

    /// Out of credits: no routing until a credit check succeeds; next check in
    /// `credit_exhausted_secs`.
    pub fn on_credit_exhausted(&self, name: &str, message: &str) {
        let now = now_ms();
        let mut first = false;
        let mut flapped = false;
        let mut ended = false;
        let mut interval = 0;
        self.update_key(name, |k| {
            first = k.row.exhausted_ms.is_none();
            if first && k.probation {
                // Passed a 1-token check, then failed real traffic: trust checks on this key less.
                flapped = true;
                k.check_backoff = k.check_backoff.saturating_mul(2);
                // ...and that "refill" wasn't one.
                if k.period.as_ref().map_or(false, |p| k.refills.last().map(|r| r.at_ms) == Some(p.started_ms)) {
                    k.refills.pop();
                    k.sync_cycle(&self.store, now);
                }
            }
            k.probation = false;
            interval = self.check_interval_secs(k);
            k.row.exhausted_ms.get_or_insert(now);
            k.row.cooldown_until_ms = now + interval as i64 * 1000;
            k.row.reason = Some(format!("out of credits: {message}"));
            k.last_error = k.row.reason.clone();
            k.last_credit_fail_ms = Some(now);
            if let Some(p) = k.period.take() {
                ended = true;
                // Only a cycle that began with a refill and saw real traffic tells us how far a
                // refill goes; a first period holds whatever was left when the key was added.
                if p.start_reason.starts_with("refill") && !flapped {
                    k.last_cycle_spend = Some(k.period_spend);
                }
            }
            k.period_spend = 0.0;
        });
        if ended {
            self.store.end_period(name, now, "out of credits");
        }
        if flapped {
            tracing::warn!(key = %name, "passed a credit check but real traffic failed again; next check in {interval}s");
        } else if first {
            tracing::warn!(key = %name, "out of credits; held out of rotation, re-checking every {interval}s");
        }
    }

    fn check_interval_secs(&self, k: &KeyInfo) -> u64 {
        (self.cooldowns.credit_exhausted_secs.saturating_mul(k.check_backoff as u64)).min(MAX_CHECK_INTERVAL_SECS.max(self.cooldowns.credit_exhausted_secs))
    }

    /// Out-of-credit keys whose next check is due (marked in flight), up to `max` running at once.
    pub fn due_credit_checks(&self, max: usize) -> Vec<String> {
        let now = now_ms();
        let mut inner = self.inner.lock();
        inner.keys.values_mut().for_each(|k| k.roll(&self.store, now));
        let room = max.saturating_sub(inner.checking.len());
        let due: Vec<String> = inner
            .keys
            .values()
            .filter(|k| k.row.enabled && k.row.exhausted_ms.is_some() && k.row.cooldown_until_ms <= now)
            .map(|k| k.row.name.clone())
            .filter(|n| !inner.checking.contains(n))
            .take(room)
            .collect();
        inner.checking.extend(due.iter().cloned());
        due
    }

    /// After a credit check: if the key is still out of credits but the check didn't
    /// schedule the next one (e.g. the check hit a 5xx), schedule it now so it isn't retried in a loop.
    pub fn finish_credit_check(&self, name: &str) {
        let now = now_ms();
        self.inner.lock().checking.remove(name);
        let due = self.inner.lock().keys.get(name).map_or(false, |k| k.row.exhausted_ms.is_some() && k.row.cooldown_until_ms <= now);
        if due {
            self.update_key(name, |k| {
                let interval = self.check_interval_secs(k);
                k.row.cooldown_until_ms = now + interval as i64 * 1000;
            });
        }
    }

    pub fn on_auth_failed(&self, name: &str, message: &str) {
        tracing::warn!(key = %name, "authentication failed: {message}");
        self.cooldown(name, self.cooldowns.auth_failure_secs, format!("authentication failed: {message}"));
    }

    pub fn on_rate_limited(&self, name: &str, retry_after: Option<u64>) {
        let secs = retry_after.unwrap_or(self.cooldowns.rate_limit_secs).max(1);
        tracing::info!(key = %name, "rate limited; cooling down for {secs}s");
        self.cooldown(name, secs, "rate limited".into());
    }

    pub fn on_overloaded(&self, name: &str, status: u16) {
        if self.cooldowns.overloaded_secs > 0 {
            self.cooldown(name, self.cooldowns.overloaded_secs, format!("upstream {status}"));
        }
    }

    /// A successful billable call. On an out-of-credits key it proves a refill: the key
    /// rejoins rotation and a new credit period starts. `via_check` = the 1-token credit check.
    pub fn on_success(&self, name: &str, via_check: bool) {
        let now = now_ms();
        let (exhausted, probation) = {
            let inner = self.inner.lock();
            let Some(k) = inner.keys.get(name) else { return };
            (k.row.exhausted_ms.is_some(), k.probation)
        };
        if exhausted {
            tracing::info!(key = %name, "credit refill detected; key is back in rotation");
            let mut started = None;
            self.update_key(name, |k| {
                k.row.exhausted_ms = None;
                k.row.reason = None;
                k.row.cooldown_until_ms = 0;
                k.last_error = None;
                k.probation = via_check;
                if !via_check {
                    k.check_backoff = 1;
                }
                let p = OpenPeriod {
                    started_ms: now,
                    start_reason: if via_check { "refill detected by credit check" } else { "refill detected by a request" }.into(),
                    refilled_after_ms: k.last_credit_fail_ms,
                };
                k.refills.push(Refill { after_ms: p.refilled_after_ms, at_ms: now });
                k.sync_cycle(&self.store, now);
                k.period = Some(p.clone());
                k.period_spend = 0.0;
                started = Some(p);
            });
            if let Some(p) = started {
                self.store.start_period(name, p);
            }
        } else if probation && !via_check {
            let mut inner = self.inner.lock();
            if let Some(k) = inner.keys.get_mut(name) {
                k.probation = false;
                k.check_backoff = 1;
            }
        }
    }

    /// Called by the store writer after a request row is durably inserted.
    pub fn on_insert(&self, row: &RequestRow) {
        let Some(cost) = row.cost_usd else { return };
        let mut inner = self.inner.lock();
        *inner.client_spend.entry(row.client.clone()).or_default() += cost;
        if let Some(k) = row.key_name.as_deref().and_then(|n| inner.keys.get_mut(n)) {
            k.spend += cost;
            if k.row.balance_usd.is_some() && row.ts_ms >= k.row.balance_set_ms {
                k.spend_since_balance += cost;
            }
            if k.period.as_ref().map_or(false, |p| row.ts_ms >= p.started_ms) {
                k.period_spend += cost;
            }
            // The reset in use, set by hand or guessed: the same one `spend_now` reads.
            if k.anchor.is_some() && row.ts_ms >= k.cycle_start_ms {
                k.cycle_spend += cost;
            }
        }
    }

    // ---------------------------------------------------------------- clients

    pub fn authenticate(&self, token: &str) -> Option<ClientAuth> {
        let hash = hash_token(token);
        let inner = self.inner.lock();
        let name = inner.by_hash.get(&hash)?;
        let c = inner.clients.get(name)?;
        if !c.row.enabled {
            return None;
        }
        let spend = inner.client_spend.get(name).copied().unwrap_or(0.0);
        Some(ClientAuth { name: name.clone(), over_budget: c.row.budget_usd.map_or(false, |b| spend >= b) })
    }

    pub fn client_spend(&self, client: &str) -> f64 {
        self.inner.lock().client_spend.get(client).copied().unwrap_or(0.0)
    }

    pub fn client_budget(&self, client: &str) -> Option<f64> {
        self.inner.lock().clients.get(client).and_then(|c| c.row.budget_usd)
    }

    /// Create a client and return its token (shown once; only the hash is stored).
    pub fn add_client(&self, name: &str, budget_usd: Option<f64>) -> Result<String> {
        validate_name(name)?;
        let token = new_client_token();
        let mut inner = self.inner.lock();
        if inner.clients.contains_key(name) {
            bail!("a client named {name} already exists");
        }
        let row = ClientRow {
            name: name.to_string(),
            token_hash: hash_token(&token),
            token_hint: hint(&token),
            enabled: true,
            budget_usd,
            created_ms: now_ms(),
            deleted_ms: None,
        };
        inner.by_hash.insert(row.token_hash.clone(), name.to_string());
        inner.clients.insert(name.to_string(), ClientInfo { row: row.clone() });
        drop(inner);
        self.store.save_client(row);
        Ok(token)
    }

    /// Replace a client's token; the old one stops working immediately.
    pub fn rotate_client(&self, name: &str) -> Result<String> {
        let token = new_client_token();
        let mut inner = self.inner.lock();
        let Some(c) = inner.clients.get_mut(name) else { bail!("unknown client {name}") };
        let old = std::mem::replace(&mut c.row.token_hash, hash_token(&token));
        c.row.token_hint = hint(&token);
        let row = c.row.clone();
        inner.by_hash.remove(&old);
        inner.by_hash.insert(row.token_hash.clone(), name.to_string());
        drop(inner);
        self.store.save_client(row);
        Ok(token)
    }

    pub fn update_client(&self, name: &str, enabled: Option<bool>, budget_usd: Option<Option<f64>>) -> Result<()> {
        let mut inner = self.inner.lock();
        let Some(c) = inner.clients.get_mut(name) else { bail!("unknown client {name}") };
        if let Some(e) = enabled {
            c.row.enabled = e;
        }
        if let Some(b) = budget_usd {
            c.row.budget_usd = b;
        }
        let row = c.row.clone();
        drop(inner);
        self.store.save_client(row);
        Ok(())
    }

    pub fn remove_client(&self, name: &str) -> Result<()> {
        let mut inner = self.inner.lock();
        let Some(c) = inner.clients.remove(name) else { bail!("unknown client {name}") };
        inner.by_hash.remove(&c.row.token_hash);
        drop(inner);
        let mut row = c.row;
        row.enabled = false;
        row.deleted_ms = Some(now_ms());
        self.store.save_client(row);
        Ok(())
    }

    pub fn clients_json(&self) -> Value {
        let inner = self.inner.lock();
        let list: Vec<Value> = inner
            .clients
            .values()
            .map(|c| {
                let spend = inner.client_spend.get(&c.row.name).copied().unwrap_or(0.0);
                json!({
                    "name": c.row.name,
                    "token_hint": c.row.token_hint,
                    "enabled": c.row.enabled,
                    "budget_usd": c.row.budget_usd,
                    "spend_usd": round6(spend),
                    "remaining_budget_usd": c.row.budget_usd.map(|b| round6(b - spend)),
                    "created_ms": c.row.created_ms,
                })
            })
            .collect();
        Value::Array(list)
    }

    // ---------------------------------------------------------------- key admin

    pub fn add_key(&self, name: &str, secret: &str, balance_usd: Option<f64>) -> Result<()> {
        validate_name(name)?;
        let secret = secret.trim();
        validate_secret(secret)?;
        let now = now_ms();
        let mut inner = self.inner.lock();
        if inner.keys.contains_key(name) {
            bail!("a key named {name} already exists");
        }
        if inner.keys.values().any(|k| k.row.secret == secret) {
            bail!("this API key is already in the pool");
        }
        let row = KeyRow {
            name: name.to_string(),
            secret: secret.to_string(),
            enabled: true,
            created_ms: now,
            balance_usd,
            balance_set_ms: now,
            ..Default::default()
        };
        // Spend from an earlier key of the same name stays in history but not in this key's totals.
        let period = OpenPeriod { started_ms: now, start_reason: "key added".into(), refilled_after_ms: None };
        let mut k = KeyInfo::new(row.clone());
        k.period = Some(period.clone());
        inner.keys.insert(name.to_string(), k);
        drop(inner);
        self.store.save_key(row);
        self.store.start_period(name, period);
        Ok(())
    }

    /// Change a key. `balance_usd: Some(x)` records a known balance now (x = None clears it).
    pub fn edit_key(&self, name: &str, secret: Option<&str>, enabled: Option<bool>, balance_usd: Option<Option<f64>>) -> Result<()> {
        let mut inner = self.inner.lock();
        if let Some(s) = secret.map(str::trim) {
            validate_secret(s)?;
            if inner.keys.values().any(|k| k.row.secret == s && k.row.name != name) {
                bail!("this API key is already in the pool");
            }
        }
        let Some(k) = inner.keys.get_mut(name) else { bail!("unknown key {name}") };
        let now = now_ms();
        let mut period_change = None;
        if let Some(s) = secret {
            // A new secret is a new credential: forget its predecessor's failures.
            k.row.secret = s.trim().to_string();
            k.row.cooldown_until_ms = 0;
            k.row.reason = None;
            k.row.exhausted_ms = None;
            k.last_error = None;
            k.last_credit_fail_ms = None;
            k.probation = false;
            k.check_backoff = 1;
            let had = k.period.is_some();
            k.last_cycle_spend = None;
            k.refills.clear();
            k.sync_cycle(&self.store, now);
            let p = OpenPeriod { started_ms: now, start_reason: "key replaced".into(), refilled_after_ms: None };
            k.period = Some(p.clone());
            k.period_spend = 0.0;
            period_change = Some((had, p));
        }
        if let Some(e) = enabled {
            k.row.enabled = e;
        }
        if let Some(b) = balance_usd {
            k.row.balance_usd = b;
            k.row.balance_set_ms = now_ms();
            k.spend_since_balance = 0.0;
            if b.map_or(false, |b| b > 0.0) && k.row.exhausted_ms.is_some() {
                // A top-up: check the key now instead of waiting for the next scheduled check.
                k.row.cooldown_until_ms = 0;
            }
        }
        let row = k.row.clone();
        drop(inner);
        self.store.save_key(row);
        if let Some((had, p)) = period_change {
            if had {
                self.store.end_period(name, now, "key replaced");
            }
            self.store.start_period(name, p);
        }
        Ok(())
    }

    /// Set or clear (`Some(None)`) the reset moment and the monthly budget by hand. A cleared
    /// value goes back to being guessed or learned.
    pub fn set_budget(&self, name: &str, reset_at_ms: Option<Option<i64>>, budget_usd: Option<Option<f64>>) -> Result<()> {
        let now = now_ms();
        let mut inner = self.inner.lock();
        let Some(k) = inner.keys.get_mut(name) else { bail!("unknown key {name}") };
        if let Some(r) = reset_at_ms {
            k.row.reset_at_ms = r;
        }
        if let Some(b) = budget_usd {
            k.row.monthly_budget_usd = b;
        }
        k.sync_cycle(&self.store, now);
        if k.row.exhausted_ms.is_some() && k.cycle_start_ms > k.row.exhausted_ms.unwrap_or(i64::MAX) {
            // A reset has passed since it ran out: check it now.
            k.row.cooldown_until_ms = k.row.cooldown_until_ms.min(now);
        }
        let row = k.row.clone();
        drop(inner);
        self.store.save_key(row);
        Ok(())
    }

    pub fn remove_key(&self, name: &str) -> Result<()> {
        let mut inner = self.inner.lock();
        let Some(k) = inner.keys.remove(name) else { bail!("unknown key {name}") };
        drop(inner);
        if k.period.is_some() {
            self.store.end_period(name, now_ms(), "key removed");
        }
        let mut row = k.row;
        row.enabled = false;
        row.deleted_ms = Some(now_ms());
        self.store.save_key(row);
        Ok(())
    }

    /// Clear cooldowns before a manual check. An out-of-credits key stays out of
    /// rotation until that check succeeds, so a failed or inconclusive check can't
    /// put an empty key back into traffic.
    pub fn reset_key(&self, name: &str) -> Result<()> {
        if !self.inner.lock().keys.contains_key(name) {
            bail!("unknown key {name}");
        }
        self.update_key(name, |k| {
            k.row.cooldown_until_ms = 0;
            if k.row.exhausted_ms.is_none() {
                k.row.reason = None;
            }
        });
        Ok(())
    }

    pub fn keys_json(&self) -> Value {
        let now = now_ms();
        let mut inner = self.inner.lock();
        inner.keys.values_mut().for_each(|k| k.roll(&self.store, now));
        // Routing order by reset among keys that can take traffic now.
        let mut by_reset: Vec<(i64, &str)> = inner
            .keys
            .values()
            .filter(|k| Self::available(k, now))
            .filter_map(|k| k.next_reset_ms.map(|r| (r, k.row.name.as_str())))
            .collect();
        by_reset.sort();
        let rank = |name: &str| by_reset.iter().position(|(_, n)| *n == name).map(|i| i + 1);
        let secs_left = |until: i64| if until > now { (until - now + 999) / 1000 } else { 0 };
        let list: Vec<Value> = inner
            .keys
            .values()
            .map(|k| {
                let cooling = k.row.cooldown_until_ms > now;
                let state = if !k.row.enabled {
                    "disabled"
                } else if k.row.exhausted_ms.is_some() {
                    "out_of_credits"
                } else if cooling {
                    "cooling_down"
                } else {
                    "available"
                };
                json!({
                    "name": k.row.name,
                    "key_hint": hint(&k.row.secret),
                    "enabled": k.row.enabled,
                    "state": state,
                    "available": Self::available(k, now),
                    "cooldown_secs": secs_left(k.row.cooldown_until_ms),
                    "reason": if cooling || k.row.exhausted_ms.is_some() { k.row.reason.clone() } else { None },
                    "last_error": k.last_error,
                    "funded_since_ms": k.period.as_ref().map(|p| p.started_ms),
                    "funded_reason": k.period.as_ref().map(|p| p.start_reason.clone()),
                    "refilled_after_ms": k.period.as_ref().and_then(|p| p.refilled_after_ms),
                    "spend_this_period_usd": k.period.as_ref().map(|_| round6(k.period_spend)),
                    "last_cycle_spend_usd": k.last_cycle_spend.map(round6),
                    "estimated_left_this_cycle_usd": match (&k.period, k.last_cycle_spend) {
                        (Some(_), Some(last)) => Some(round6(last - k.period_spend)),
                        _ => None,
                    },
                    "reset": k.anchor.map(|_| json!({
                        "source": if k.row.reset_at_ms.is_some() { "set" } else { "assumed" },
                        "last_reset_ms": k.cycle_start_ms,
                        "next_reset_ms": k.next_reset_ms,
                    })),
                    "reset_set_ms": k.row.reset_at_ms,
                    "reset_guess": k.reset.map(|g| json!({
                        "next_reset_ms": budget::cycle(g.anchor_ms, now).1,
                        "uncertainty_hours": g.window_ms.map(|w| (w as f64 / 2.0 / 360_000.0).round() / 10.0),
                        "refills_seen": g.seen,
                    })),
                    "spend_this_budget_cycle_usd": k.anchor.map(|_| round6(k.cycle_spend)),
                    "monthly_budget_usd": k.budget().map(|(b, _)| round6(b)),
                    "monthly_budget_source": k.budget().map(|(_, src)| src),
                    "monthly_budget_set_usd": k.row.monthly_budget_usd,
                    "limit_not_reached_last_cycle": k.quiet_cycle_spend.is_some(),
                    "estimated_credit_left_usd": k.credit_left_estimate().map(round6),
                    "reset_order": if self.prefer_soonest_reset { rank(&k.row.name) } else { None },
                    "on_probation": k.probation,
                    "credit_check_interval_secs": self.check_interval_secs(k),
                    "out_of_credits_since_ms": k.row.exhausted_ms,
                    "balance_usd": k.row.balance_usd,
                    "balance_set_ms": k.row.balance_set_ms,
                    "spend_since_balance_usd": round6(k.spend_since_balance),
                    "estimated_remaining_usd": k.row.balance_usd.map(|b| round6(b - k.spend_since_balance)),
                    "spend_usd": round6(k.spend),
                    "requests_since_start": k.requests,
                    "last_used_ms": if k.last_used_ms > 0 { Some(k.last_used_ms) } else { None },
                    "created_ms": k.row.created_ms,
                })
            })
            .collect();
        Value::Array(list)
    }

    pub fn status(&self) -> Value {
        let pins = self.inner.lock().pins.len();
        json!({ "keys": self.keys_json(), "clients": self.clients_json(), "pins": pins })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool(dir: &std::path::Path) -> (Pool, Arc<Store>) {
        let db = dir.join("t.db");
        let store = Arc::new(Store::open(db.to_str().unwrap()).unwrap());
        let mut cfg: Config = toml::from_str("").unwrap();
        cfg.cooldowns.credit_exhausted_secs = 100;
        let pool = Pool::new(&cfg, vec![], vec![], store.clone()).unwrap();
        store.start_writer(Box::new(|_| {})).unwrap();
        (pool, store)
    }

    fn key(p: &Pool, name: &str) -> Value {
        p.keys_json().as_array().unwrap().iter().find(|k| k["name"] == name).unwrap().clone()
    }

    #[test]
    fn credit_periods_and_flap_backoff() {
        let dir = std::env::temp_dir().join(format!("ckr-pool-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (p, store) = pool(&dir);
        p.add_key("k", "sk-test", None).unwrap();
        assert_eq!(key(&p, "k")["funded_reason"], "key added");

        // Runs out: period ends, key held out.
        p.on_credit_exhausted("k", "Your credit balance is too low");
        let k = key(&p, "k");
        assert_eq!(k["state"], "out_of_credits");
        assert!(k["funded_since_ms"].is_null());
        assert_eq!(k["credit_check_interval_secs"], 100);
        assert!(k["last_cycle_spend_usd"].is_null(), "the first period is not a refill");

        // A credit check passes: back in rotation, stale error cleared, new period, on probation.
        p.on_success("k", true);
        let k = key(&p, "k");
        assert_eq!(k["state"], "available");
        assert!(k["last_error"].is_null());
        assert_eq!(k["funded_reason"], "refill detected by credit check");
        assert!(k["refilled_after_ms"].is_i64());
        assert_eq!(k["on_probation"], true);

        // Real traffic fails right away: flapping, so checks back off (x2).
        p.on_credit_exhausted("k", "Your credit balance is too low");
        assert_eq!(key(&p, "k")["credit_check_interval_secs"], 200);
        assert!(key(&p, "k")["cooldown_secs"].as_i64().unwrap() > 150);
        assert!(key(&p, "k")["last_cycle_spend_usd"].is_null(), "a flapping cycle is not a full one");

        // Check passes again, and this time a real request succeeds: backoff resets.
        p.on_success("k", true);
        p.on_success("k", false);
        let k = key(&p, "k");
        assert_eq!(k["on_probation"], false);
        assert_eq!(k["credit_check_interval_secs"], 100);
        assert!(k["estimated_left_this_cycle_usd"].is_null());

        store.shutdown();
        let periods = store.credit_periods(Some("k"), 10).unwrap();
        let periods = periods.as_array().unwrap();
        assert_eq!(periods.len(), 3, "{periods:?}");
        assert!(periods[0]["ended_ms"].is_null());
        assert_eq!(periods[1]["end_reason"], "out of credits");
        assert_eq!(periods[2]["start_reason"], "key added");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn unpriced_requests_get_priced_once_the_model_is_known() {
        let dir = std::env::temp_dir().join(format!("ckr-pool-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (_p, store) = pool(&dir);
        let row = |model: &str, cost: Option<f64>| RequestRow {
            request_id: uuid::Uuid::new_v4().to_string(),
            ts_ms: now_ms(),
            client: "c".into(),
            key_name: Some("k".into()),
            method: "POST".into(),
            path: "/v1/messages".into(),
            model: Some(model.into()),
            status: 200,
            streamed: true,
            usage: crate::pricing::Usage { input: 1_000_000, output: 1_000_000, cache_read: 1_000_000, ..Default::default() },
            cost_usd: cost,
            upstream_request_id: None,
            batch_item: None,
            attempts: 1,
            error: None,
        };
        store.record_request(row("claude-future-9", None));
        store.record_request(row("claude-opus-5-5", Some(1.0)));
        store.shutdown();
        let builtin = crate::pricing::Pricing::load(None).unwrap();
        assert_eq!(store.reprice_unpriced(&builtin).unwrap(), 0, "still unknown: left unpriced");
        let over = dir.join("prices.toml");
        std::fs::write(&over, "[models.\"claude-future-9\"]
input = 2.0
output = 10.0
").unwrap();
        let pricing = crate::pricing::Pricing::load(Some(over.to_str().unwrap())).unwrap();
        assert_eq!(store.reprice_unpriced(&pricing).unwrap(), 1, "only the unpriced row is touched");
        // 2 input + 10 output + 0.2 cache read
        assert!((store.key_spend_since("k", 0).unwrap() - 13.2).abs() < 1e-9);
        assert_eq!(store.reprice_unpriced(&pricing).unwrap(), 0, "idempotent");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn keys_resetting_soonest_go_first() {
        let dir = std::env::temp_dir().join(format!("ckr-pool-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let day = 86_400_000;
        let now = now_ms();
        {
            let (_p, store) = pool(&dir);
            for name in ["late", "soon", "unknown"] {
                store.save_key(KeyRow { name: name.into(), secret: format!("sk-{name}"), enabled: true, ..Default::default() });
            }
            // Refills seen 20 days ago (next reset in ~10 days) and 5 days ago (~25 days).
            let refill = |key: &str, ago: i64| {
                let at = now - ago * day;
                store.start_period(
                    key,
                    OpenPeriod { started_ms: at, start_reason: "refill detected by a request".into(), refilled_after_ms: Some(at - 3_600_000) },
                );
            };
            refill("soon", 20);
            refill("late", 5);
            store.shutdown();
        }
        let (p, store) = pool(&dir);
        let (soon, late, unknown) = (key(&p, "soon"), key(&p, "late"), key(&p, "unknown"));
        // The refill window's midpoint, a month later: 8 to 11 days from now, by month length.
        let next = soon["reset_guess"]["next_reset_ms"].as_i64().unwrap();
        assert_eq!(next, budget::cycle(now - 20 * day - 1_800_000, now).1, "{soon}");
        assert!(next > now + 7 * day && next < now + 12 * day, "{soon}");
        assert_eq!(soon["reset_guess"]["uncertainty_hours"], 0.5);
        assert_eq!(soon["reset_order"], 1);
        assert_eq!(late["reset_order"], 2);
        assert!(unknown["reset_guess"].is_null() && unknown["reset_order"].is_null());
        for i in 0..20u8 {
            assert_eq!(p.pick(&[i], &[]).unwrap().name, "soon");
        }
        assert_eq!(p.pick(b"x", &["soon".into()]).unwrap().name, "late");
        assert_eq!(p.pick(b"x", &["soon".into(), "late".into()]).unwrap().name, "unknown");

        // A refill seen now moves "unknown" to the back of the line (next reset in a month)...
        p.on_credit_exhausted("unknown", "Your credit balance is too low");
        p.on_success("unknown", false);
        let u = key(&p, "unknown");
        assert_eq!(u["reset_order"], 3);
        assert_eq!(u["reset_guess"]["refills_seen"], 1);
        // ...and a "refill" that only the credit check saw, then real traffic failed, is dropped.
        p.on_credit_exhausted("soon", "Your credit balance is too low");
        p.on_success("soon", true);
        assert_eq!(key(&p, "soon")["reset_guess"]["refills_seen"], 1, "today is not the same day of the month");
        p.on_credit_exhausted("soon", "Your credit balance is too low");
        let s = key(&p, "soon");
        let again = s["reset_guess"]["next_reset_ms"].as_i64().unwrap();
        assert_eq!(again, next, "back to the earlier guess: {s}");
        assert_eq!(s["estimated_credit_left_usd"], 0.0, "out of credits");
        assert!(key(&p, "late")["estimated_credit_left_usd"].is_null(), "no full cycle seen yet");
        store.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reset_and_budget_can_be_set_and_a_quiet_month_means_not_at_limit() {
        let dir = std::env::temp_dir().join(format!("ckr-pool-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let day = 86_400_000;
        let now = now_ms();
        let spend = |store: &Store, ts_ms: i64, cost: f64| {
            store.record_request(RequestRow {
                request_id: uuid::Uuid::new_v4().to_string(),
                ts_ms,
                client: "c".into(),
                key_name: Some("q".into()),
                method: "POST".into(),
                path: "/v1/messages".into(),
                model: Some("claude-haiku-5-5".into()),
                status: 200,
                streamed: false,
                usage: Default::default(),
                cost_usd: Some(cost),
                upstream_request_id: None,
                batch_item: None,
                attempts: 1,
                error: None,
            })
        };
        {
            let (_p, store) = pool(&dir);
            store.save_key(KeyRow { name: "q".into(), secret: "sk-q".into(), enabled: true, ..Default::default() });
            store.start_period("q", OpenPeriod { started_ms: now - 70 * day, start_reason: "key added".into(), refilled_after_ms: None });
            store.end_period("q", now - 50 * day, "out of credits");
            // Refilled 45 days ago and never ran out since: the assumed reset ~15 days ago passed quietly.
            store.start_period(
                "q",
                OpenPeriod { started_ms: now - 45 * day, start_reason: "refill detected by a request".into(), refilled_after_ms: Some(now - 45 * day - 3_600_000) },
            );
            spend(&store, now - 40 * day, 40.0);
            spend(&store, now - 5 * day, 10.0);
            store.shutdown();
        }
        {
            let (p, store) = pool(&dir);
            let q = key(&p, "q");
            assert_eq!(q["reset"]["source"], "assumed");
            // A month after the refill 45 days ago: 14 to 17 days ago, by month length.
            let last = q["reset"]["last_reset_ms"].as_i64().unwrap();
            assert_eq!(last, budget::cycle(now - 45 * day - 1_800_000, now).0, "{q}");
            assert!(last > now - 18 * day && last < now - 13 * day, "{q}");
            assert_eq!(q["limit_not_reached_last_cycle"], true, "{q}");
            assert_eq!(q["monthly_budget_source"], "at_least");
            assert_eq!(q["monthly_budget_usd"], 40.0);
            assert_eq!(q["spend_this_budget_cycle_usd"], 10.0);
            assert_eq!(q["estimated_credit_left_usd"], 30.0);

            // Set by hand: reset 3 days ago (so next in ~a month), budget $100.
            p.set_budget("q", Some(Some(now - 3 * day)), Some(Some(100.0))).unwrap();
            let q = key(&p, "q");
            assert_eq!(q["reset"]["source"], "set");
            // A month after 3 days ago: 25 to 28 days from now, by month length.
            let next = q["reset"]["next_reset_ms"].as_i64().unwrap();
            assert_eq!(next, budget::cycle(now - 3 * day, now).1, "{q}");
            assert!(next > now + 24 * day && next < now + 29 * day, "{q}");
            assert_eq!(q["monthly_budget_source"], "set");
            assert_eq!(q["estimated_credit_left_usd"], 100.0);
            assert!(q["reset_guess"]["next_reset_ms"].is_i64(), "the guess is still shown");
            store.shutdown();
        }
        // Kept across a restart; clearing goes back to the guesses.
        let (p, store) = pool(&dir);
        assert_eq!(key(&p, "q")["reset"]["source"], "set");
        assert_eq!(key(&p, "q")["monthly_budget_usd"], 100.0);
        p.set_budget("q", Some(None), Some(None)).unwrap();
        let q = key(&p, "q");
        assert_eq!(q["reset"]["source"], "assumed");
        assert_eq!(q["monthly_budget_source"], "at_least");
        assert!(q["reset_set_ms"].is_null() && q["monthly_budget_set_usd"].is_null());
        store.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn disabled_keys_serve_no_named_requests_and_unsendable_secrets_are_refused() {
        let dir = std::env::temp_dir().join(format!("ckr-pool-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (p, store) = pool(&dir);
        for bad in ["sk-a\nb", "sk-ä", " "] {
            assert!(p.add_key("bad", bad, None).is_err(), "{bad:?}");
        }
        p.add_key("d", " sk-d\n", None).unwrap();
        assert_eq!(p.get_for_request("d").unwrap().secret, "sk-d", "surrounding whitespace is trimmed");
        assert!(p.edit_key("d", Some("sk-\u{1}"), None, None).is_err());
        p.edit_key("d", None, Some(false), None).unwrap();
        assert_eq!(p.get_for_request("d").unwrap_err(), NotUsable::Disabled);
        assert_eq!(p.get_for_request("nope").unwrap_err(), NotUsable::Unknown);
        assert!(p.get("d").is_some(), "an admin check can still use a disabled key");
        store.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn spend_counts_against_a_reset_set_by_hand_without_a_guess() {
        let dir = std::env::temp_dir().join(format!("ckr-pool-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (p, store) = pool(&dir);
        p.add_key("h", "sk-h", None).unwrap();
        p.set_budget("h", Some(Some(now_ms() - 3 * 86_400_000)), Some(Some(100.0))).unwrap();
        assert!(key(&p, "h")["reset_guess"].is_null(), "no refill seen, so nothing is guessed");
        p.on_insert(&RequestRow {
            request_id: "r".into(),
            ts_ms: now_ms(),
            client: "c".into(),
            key_name: Some("h".into()),
            method: "POST".into(),
            path: "/v1/messages".into(),
            model: Some("claude-haiku-5-5".into()),
            status: 200,
            streamed: false,
            usage: Default::default(),
            cost_usd: Some(5.0),
            upstream_request_id: None,
            batch_item: None,
            attempts: 1,
            error: None,
        });
        let h = key(&p, "h");
        assert_eq!(h["spend_this_budget_cycle_usd"], 5.0, "{h}");
        assert_eq!(h["estimated_credit_left_usd"], 95.0, "{h}");
        store.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn estimate_left_from_last_full_cycle() {
        let dir = std::env::temp_dir().join(format!("ckr-pool-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let spend = |p: &Pool, store: &Store, client: &str, cost: f64| {
            std::thread::sleep(std::time::Duration::from_millis(5));
            let row = RequestRow {
                request_id: uuid::Uuid::new_v4().to_string(),
                ts_ms: now_ms(),
                client: client.into(),
                key_name: Some("k".into()),
                method: "POST".into(),
                path: "/v1/messages".into(),
                model: Some("claude-haiku-5-5".into()),
                status: 200,
                streamed: false,
                usage: Default::default(),
                cost_usd: Some(cost),
                upstream_request_id: None,
                batch_item: None,
                attempts: 1,
                error: None,
            };
            p.on_insert(&row);
            store.record_request(row);
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        {
            let (p, store) = pool(&dir);
            p.add_key("k", "sk-test", None).unwrap();
            spend(&p, &store, "c", 7.0);
            p.on_credit_exhausted("k", "Your credit balance is too low");
            assert!(key(&p, "k")["last_cycle_spend_usd"].is_null(), "the first period is not a refill");
            p.on_success("k", false);
            spend(&p, &store, "c", 1.5);
            p.on_credit_exhausted("k", "Your credit balance is too low");
            assert_eq!(key(&p, "k")["last_cycle_spend_usd"], 1.5);
            spend(&p, &store, "_key_check", 0.0001);
            p.on_success("k", true);
            spend(&p, &store, "c", 0.5);
            p.on_success("k", false);
            assert_eq!(key(&p, "k")["estimated_left_this_cycle_usd"], 1.0);
            store.shutdown();
        }
        // Restart: the last cycle comes back from the database.
        let (p, store) = pool(&dir);
        let k = key(&p, "k");
        assert_eq!(k["last_cycle_spend_usd"], 1.5);
        assert_eq!(k["estimated_left_this_cycle_usd"], 1.0);
        store.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
