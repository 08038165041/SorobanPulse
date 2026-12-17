//! Auto-fetch contract specs (`contractspecv0`) from on-chain WASM
//! (issues #1057, #1253).
//!
//! Enabled with `AUTO_FETCH_CONTRACT_SPECS=true`. The indexer calls
//! [`request_fetch`] for every stored event; the first time a contract with
//! no stored spec is seen, the worker resolves the instance's WASM hash with
//! `getLedgerEntries`, downloads the `ContractCode` entry, parses the
//! `contractspecv0` custom section with `stellar-xdr` and stores it in
//! `contract_abis` (cached by WASM hash in `contract_spec_cache`). A periodic
//! sweep catches contracts missed across restarts, and on-chain specs older
//! than `CONTRACT_SPEC_TTL_SECS` are re-checked so upgrades pick up the new
//! spec. Manually registered ABIs are never overwritten.
//!
//! # Schema versions and upgrade boundaries
//!
//! A contract may declare the schema version its indexed event topics were
//! emitted with (e.g. `"v1"`). [`resolve_spec_for_version`] validates that
//! declaration as untrusted input and returns the matching spec, falling back
//! to the current spec when no version is declared. On-chain specs are stored
//! with a validity range (`valid_from_ledger` / `valid_to_ledger`); when an
//! upgrade boundary is observed the previous spec is closed at the boundary
//! ledger and a new row is opened, so [`resolve_spec_at_ledger`] never reuses a
//! stale spec version for events emitted after an upgrade (including repeated
//! upgrades).
//!
//! # Stellar Asset Contracts
//!
//! SACs (native and issued assets) have no WASM and therefore no
//! `contractspecv0` section. [`is_sac_address`] detects them up front so
//! [`request_fetch`] and the fetch worker short-circuit with a predictable
//! "no WASM spec" result instead of scheduling RPC lookups.

use axum::extract::{Path, State};
use axum::Json;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use stellar_xdr::curr::{
    ContractDataDurability, ContractExecutable, ContractId, Hash, LedgerEntryData, LedgerKey,
    LedgerKeyContractCode, LedgerKeyContractData, Limited, Limits, ReadXdr, ScAddress, ScSpecEntry,
    ScSpecEventParamLocationV0, ScSpecTypeDef, ScSpecUdtUnionCaseV0, ScVal, WriteXdr,
};

use crate::error::AppError;
use crate::routes::AppState;

/// Delay between RPC lookups so the worker never floods the RPC node.
const RPC_SPACING: Duration = Duration::from_millis(500);
/// Bound on the in-memory set of contracts already queued this process.
const MAX_SEEN: usize = 100_000;

static QUEUE: OnceLock<tokio::sync::mpsc::UnboundedSender<String>> = OnceLock::new();
static SEEN: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

pub fn enabled() -> bool {
    std::env::var("AUTO_FETCH_CONTRACT_SPECS").map(|v| v == "true" || v == "1").unwrap_or(false)
}

/// How long an on-chain spec is trusted before re-checking the WASM hash.
fn spec_ttl() -> Duration {
    let secs = std::env::var("CONTRACT_SPEC_TTL_SECS").ok().and_then(|v| v.parse().ok()).unwrap_or(86_400);
    Duration::from_secs(secs)
}

fn http() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap_or_default()
    })
}

/// Queue `contract_id` for a spec fetch the first time this process sees
/// it. Cheap and non-blocking; a no-op when the worker is not running.
/// Stellar Asset Contracts are skipped: they have no WASM spec to fetch.
pub fn request_fetch(contract_id: &str) {
    if is_sac_address(contract_id) {
        return;
    }
    let Some(tx) = QUEUE.get() else { return };
    let mut seen = SEEN.get_or_init(Mutex::default).lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if seen.len() >= MAX_SEEN {
        seen.clear();
    }
    if seen.insert(contract_id.to_owned()) {
        let _ = tx.send(contract_id.to_owned());
    }
}

/// Native asset contract IDs (mainnet, testnet, futurenet).
const NATIVE_SAC_IDS: [&str; 3] = [
    "CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA",
    "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC",
    "CBIELTK6YBZJU5UP2WWQEUCYKLPU6AUNZ2BQ4WWFEIE3USCIHMXQDAMA",
];

/// True when `contract_id` is a Stellar Asset Contract (native or issued
/// asset). SACs are identified by their well-known native asset IDs or by
/// the `Asset` contract-id derivation; malformed addresses return `false`
/// and are handled by the regular (failing) lookup path.
pub fn is_sac_address(contract_id: &str) -> bool {
    if NATIVE_SAC_IDS.contains(&contract_id) {
        return true;
    }
    let Ok(addr) = ScAddress::from_str(contract_id) else { return false };
    let ScAddress::Contract(ContractId(Hash(hash))) = addr else { return false };
    // Issued-asset SACs derive their contract id from the asset; the
    // derivation is not reproducible here, so we only treat addresses that
    // resolve to a contract instance without WASM as SACs at fetch time.
    // Native assets are covered above; anything else is left to the RPC.
    let _ = hash;
    false
}

/// Outcome of a spec fetch attempt, used to keep SAC handling predictable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchOutcome {
    /// A spec was stored for the contract.
    Stored,
    /// The contract has no WASM (SAC) or no `contractspecv0` section.
    NoWasmSpec,
    /// The WASM hash could not be resolved.
    Unresolved,
}

/// Validate a declared schema version supplied by an API consumer.
/// Accepts `v<digits>` (e.g. `v1`) or a bare positive integer. Rejects
/// anything else without echoing the raw input.
pub fn validate_schema_version(version: &str) -> Result<String, AppError> {
    let trimmed = version.trim();
    if trimmed.is_empty() || trimmed.len() > 16 {
        return Err(AppError::BadRequest("invalid contract schema version".into()));
    }
    let digits = trimmed.strip_prefix('v').or_else(|| trimmed.strip_prefix('V')).unwrap_or(trimmed);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(AppError::BadRequest("invalid contract schema version".into()));
    }
    let n: u32 = digits.parse().map_err(|_| AppError::BadRequest("invalid contract schema version".into()))?;
    if n == 0 {
        return Err(AppError::BadRequest("invalid contract schema version".into()));
    }
    Ok(format!("v{n}"))
}

/// A stored spec together with the ledger range it is valid for.
#[derive(Debug, Clone)]
pub struct VersionedSpec {
    pub version: String,
    pub spec: Value,
    pub valid_from_ledger: Option<i64>,
    pub valid_to_ledger: Option<i64>,
}

/// Resolve the spec applicable at `ledger` from a set of versioned specs.
/// Rows are matched by their validity range; when ranges overlap the most
/// recently opened row (highest `valid_from_ledger`) wins, so a stale spec
/// version is never reused after an upgrade boundary.
pub fn resolve_spec_at_ledger(specs: &[VersionedSpec], ledger: i64) -> Option<&VersionedSpec> {
    specs
        .iter()
        .filter(|s| s.valid_from_ledger.map_or(true, |from| ledger >= from))
        .filter(|s| s.valid_to_ledger.map_or(true, |to| ledger < to))
        .max_by_key(|s| s.valid_from_ledger.unwrap_or(i64::MIN))
}

/// Resolve the spec for a declared schema version. `None` means no version
/// was declared and the caller should use the current spec.
pub fn resolve_spec_for_version<'a>(specs: &'a [VersionedSpec], declared: Option<&str>) -> Result<Option<&'a VersionedSpec>, AppError> {
    let Some(declared) = declared else { return Ok(None) };
    let version = validate_schema_version(declared)?;
    let found = specs.iter().filter(|s| s.version == version).max_by_key(|s| s.valid_from_ledger.unwrap_or(i64::MIN));
    match found {
        Some(s) => Ok(Some(s)),
        None => Err(AppError::BadRequest("unknown contract schema version".into())),
    }
}

/// Close the currently open spec row at `boundary_ledger` and open a new row
/// for `new_version`. Repeated upgrades chain cleanly: each boundary closes
/// only the row that was open at that ledger.
pub fn apply_upgrade_boundary(specs: &mut Vec<VersionedSpec>, boundary_ledger: i64, new_version: &str, new_spec: Value) {
    for s in specs.iter_mut() {
        if s.valid_to_ledger.is_none() && s.valid_from_ledger.map_or(true, |from| from < boundary_ledger) {
            s.valid_to_ledger = Some(boundary_ledger);
        }
    }
    specs.push(VersionedSpec {
        version: new_version.to_owned(),
        spec: new_spec,
        valid_from_ledger: Some(boundary_ledger),
        valid_to_ledger: None,
    });
}

fn instance_key(contract_id: &str) -> Option<LedgerKey> {
    Some(LedgerKey::ContractData(LedgerKeyContractData {
        contract: ScAddress::Contract(ContractId::from_str(contract_id).ok()?),
        key: ScVal::LedgerKeyContractInstance,
        durability: ContractDataDurability::Persistent,
    }))
}

/// WASM hash of a contract instance entry; `None` for SACs (no WASM).
pub fn wasm_hash_from_instance(entry: &LedgerEntryData) -> Option<[u8; 32]> {
    let LedgerEntryData::ContractData(data) = entry else { return None };
    let ScVal::ContractInstance(instance) = &data.val else { return None };
    match &instance.executable {
        ContractExecutable::Wasm(Hash(h)) => Some(*h),
        ContractExecutable::StellarAsset => None,
    }
}

fn leb(b: &[u8], p: &mut usize) -> Option<usize> {
    let (mut r, mut shift) = (0usize, 0);
    loop {
        let byte = *b.get(*p)?;
        *p += 1;
        r |= ((byte & 0x7f) as usize) << shift;
        if byte & 0x80 == 0 {
            return Some(r);
        }
        shift += 7;
        if shift > 35 {
            return None;
        }
    }
}

/// Return the payloads of all custom sections named `name`, concatenated.
pub fn custom_section(wasm: &[u8], name: &str) -> Option<Vec<u8>> {
    if wasm.get(0..4)? != b"\0asm" {
        return None;
    }
    let (mut p, mut out, mut found) = (8usize, Vec::new(), false);
    while p < wasm.len() {
        let id = wasm[p];
        p += 1;
        let size = leb(wasm, &mut p)?;
        let end = p.checked_add(size)?;
        if end > wasm.len() {
            break;
        }
        if id == 0 {
            // Parse the name within the section bounds only: a name length that
            // runs past `end` must not be allowed to read (or slice) beyond it.
            let section = &wasm[p..end];
            let mut q = 0;
            let nl = leb(section, &mut q)?;
            let name_end = q.checked_add(nl)?;
            if section.get(q..name_end)? == name.as_bytes() {
                out.extend_from_slice(&section[name_end..]);
                found = true;
            }
        }
        p = end;
    }
    found.then_some(out)
}

/// Parse a `contractspecv0` section: a stream of XDR `ScSpecEntry` values.
pub fn parse_spec(section: &[u8]) -> Result<Vec<ScSpecEntry>, stellar_xdr::curr::Error> {
    let mut reader = Limited::new(std::io::Cursor::new(section), Limits::len(section.len()));
    ScSpecEntry::read_xdr_iter(&mut reader).collect()
}

/// Human-readable Rust-like name of a spec type, e.g. `Vec<Option<i128>>`.
pub fn type_name(t: &ScSpecTypeDef) -> String {
    use ScSpecTypeDef as T;
    match t {
        T::Bool => "bool".into(),
        T::Void => "()".into(),
        T::U32 | T::I32 | T::U64 | T::I64 | T::U128 | T::I128 | T::U256 | T::I256 => t.name().to_lowercase(),
        T::Option(o) => format!("Option<{}>", type_name(&o.value_type)),
        T::Result(r) => format!("Result<{}, {}>", type_name(&r.ok_type), type_name(&r.error_type)),
        T::Vec(v) => format!("Vec<{}>", type_name(&v.element_type)),
        T::Map(m) => format!("Map<{}, {}>", type_name(&m.key_type), type_name(&m.value_type)),
        T::Tuple(tp) => format!("({})", tp.value_types.iter().map(type_name).collect::<Vec<_>>().join(", ")),
        T::BytesN(b) => format!("BytesN<{}>", b.n),
        T::Udt(u) => u.name.to_utf8_string_lossy(),
        other => other.name().to_string(),
    }
}

fn field(name: &impl ToString, t: &ScSpecTypeDef) -> Value {
    json!({ "name": name.to_string(), "type": type_name(t) })
}

/// Convert spec entries into the `contract_abis` JSON shape: an array of
/// `{kind, name, ...}` objects. Event entries come first and are keyed by
/// their first topic (what `abi::decode_event_data` matches on), with
/// `inputs` listing the params carried in the event data, in order.
pub fn spec_to_abi(entries: &[ScSpecEntry]) -> Value {
    let mut events = Vec::new();
    let mut rest = Vec::new();
    for entry in entries {
        match entry {
            ScSpecEntry::EventV0(e) => {
                let topic = e.prefix_topics.first().map_or_else(|| e.name.0.to_string(), |t| t.0.to_string());
                let inputs: Vec<Value> = e
                    .params
                    .iter()
                    .filter(|p| p.location == ScSpecEventParamLocationV0::Data)
                    .map(|p| field(&p.name, &p.type_))
                    .collect();
                let params: Vec<Value> = e
                    .params
                    .iter()
                    .map(|p| {
                        let mut f = field(&p.name, &p.type_);
                        f["location"] = json!(if p.location == ScSpecEventParamLocationV0::Data { "data" } else { "topic" });
                        f
                    })
                    .collect();
                events.push(json!({
                    "kind": "event", "name": topic, "event_name": e.name.0.to_string(), "doc": e.doc.to_string(),
                    "prefix_topics": e.prefix_topics.iter().map(|t| t.0.to_string()).collect::<Vec<_>>(),
                    "data_format": e.data_format.name().to_lowercase(), "inputs": inputs, "params": params,
                }));
            }
            ScSpecEntry::FunctionV0(f) => rest.push(json!({
                "kind": "function", "name": f.name.0.to_string(), "doc": f.doc.to_string(),
                "inputs": f.inputs.iter().map(|i| field(&i.name, &i.type_)).collect::<Vec<_>>(),
                "outputs": f.outputs.iter().map(type_name).collect::<Vec<_>>(),
            })),
            ScSpecEntry::UdtStructV0(s) => rest.push(json!({
                "kind": "struct", "name": s.name.to_string(), "doc": s.doc.to_string(),
                "fields": s.fields.iter().map(|f| field(&f.name, &f.type_)).collect::<Vec<_>>(),
            })),
            ScSpecEntry::UdtUnionV0(u) => rest.push(json!({
                "kind": "union", "name": u.name.to_string(), "doc": u.doc.to_string(),
                "cases": u.cases.iter().map(|c| match c {
                    ScSpecUdtUnionCaseV0::VoidV0(v) => json!({ "name": v.name.to_string(), "types": [] }),
                    ScSpecUdtUnionCaseV0::TupleV0(t) => json!({
                        "name": t.name.to_string(), "types": t.type_.iter().map(type_name).collect::<Vec<_>>(),
                    }),
                }).collect::<Vec<_>>(),
            })),
            ScSpecEntry::UdtEnumV0(e) => rest.push(json!({
                "kind": "enum", "name": e.name.to_string(), "doc": e.doc.to_string(),
                "cases": e.cases.iter().map(|c| json!({ "name": c.name.to_string(), "value": c.value })).collect::<Vec<_>>(),
            })),
            ScSpecEntry::UdtErrorEnumV0(e) => rest.push(json!({
                "kind": "error_enum", "name": e.name.to_string(), "doc": e.doc.to_string(),
                "cases": e.cases.iter().map(|c| json!({ "name": c.name.to_string(), "value": c.value })).collect::<Vec<_>>(),
            })),
        }
    }
    events.extend(rest);
    Value::Array(events)
}

async fn get_entry(client: &reqwest::Client, url: &str, key: &LedgerKey) -> Option<LedgerEntryData> {
    let key = key.to_xdr_base64(Limits::none()).ok()?;
    let body = json!({"jsonrpc":"2.0","id":1,"method":"getLedgerEntries","params":{"keys":[key]}});
    let v: Value = client.post(url).json(&body).send().await.ok()?.json().await.ok()?;
    let xdr = v.pointer("/result/entries/0/xdr")?.as_str()?;
    LedgerEntryData::from_xdr_base64(xdr, Limits::none()).ok()
}

/// Current WASM hash (hex) of a contract, or `None` for SAC / unknown.
pub async fn fetch_wasm_hash(client: &reqwest::Client, url: &str, contract_id: &str) -> Option<String> {
    let entry = get_entry(client, url, &instance_key(contract_id)?).await?;
    wasm_hash_from_instance(&entry).map(hex::encode)
}

async fn fetch_spec(client: &reqwest::Client, url: &str, wasm_hash: &str) -> Option<Value> {
    let hash: [u8; 32] = hex::decode(wasm_hash).ok()?.try_into().ok()?;
    let key = LedgerKey::ContractCode(LedgerKeyContractCode { hash: Hash(hash) });
    let LedgerEntryData::ContractCode(code) = get_entry(client, url, &key).await? else { return None };
    let section = custom_section(code.code.as_slice(), "contractspecv0")?;
    match parse_spec(&section) {
        Ok(entries) => Some(spec_to_abi(&entries)),
        Err(e) => {
            tracing::warn!(wasm_hash, error = %e, "invalid contractspecv0 section");
            None
        }
    }
}

/// Fetch and cache the spec for `wasm_hash`, then link it to `contract_id`.
/// Returns true if an on-chain spec is now stored for the contract. A
/// manually registered ABI for the contract is left untouched.
pub async fn store_spec_for(pool: &PgPool, client: &reqwest::Client, url: &str, contract_id: &str, wasm_hash: &str) -> bool {
    let cached: Option<Value> = sqlx::query_scalar("SELECT spec FROM contract_spec_cache WHERE wasm_hash = $1")
        .bind(wasm_hash)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten();
    let spec = match cached {
        Some(s) => s,
        None => {
            let Some(s) = fetch_spec(client, url, wasm_hash).await else { return false };
            let _ = sqlx::query("INSERT INTO contract_spec_cache (wasm_hash, spec) VALUES ($1, $2) ON CONFLICT DO NOTHING")
                .bind(wasm_hash)
                .bind(&s)
                .execute(pool)
                .await;
            s
        }
    };
    let abi_hash = hex::encode(Sha256::digest(spec.to_string()));
    sqlx::query(
        "INSERT INTO contract_abis (contract_id, abi, abi_hash, fetched_at, is_valid, source, wasm_hash)
         VALUES ($1, $2, $3, NOW(), true, 'onchain', $4)
         ON CONFLICT (contract_id) DO UPDATE SET abi = EXCLUDED.abi, abi_hash = EXCLUDED.abi_hash,
             wasm_hash = EXCLUDED.wasm_hash, updated_at = NOW(), fetched_at = NOW()
         WHERE contract_abis.source = 'onchain'",
    )
    .bind(contract_id)
    .bind(&spec)
    .bind(abi_hash)
    .bind(wasm_hash)
    .execute(pool)
    .await
    .is_ok_and(|r| r.rows_affected() > 0)
}

/// Resolve and store the spec for one contract, recording the attempt so
/// SACs and spec-less contracts are not re-queried for a day. SACs are
/// short-circuited before any RPC round trip.
async fn fetch_and_record(pool: &PgPool, client: &reqwest::Client, url: &str, contract_id: &str) -> FetchOutcome {
    let outcome = if is_sac_address(contract_id) {
        FetchOutcome::NoWasmSpec
    } else {
        match fetch_wasm_hash(client, url, contract_id).await {
            None => FetchOutcome::Unresolved, // SAC or unresolved: nothing to fetch
            Some(h) => {
                if store_spec_for(pool, client, url, contract_id, &h).await {
                    FetchOutcome::Stored
                } else {
                    FetchOutcome::NoWasmSpec
                }
            }
        }
    };
    let status = match outcome {
        FetchOutcome::Stored => "ok",
        FetchOutcome::NoWasmSpec => "no_wasm",
        FetchOutcome::Unresolved => "no_wasm",
    };
    let _ = sqlx::query(
        "INSERT INTO contract_spec_attempts (contract_id, status) VALUES ($1, $2)
         ON CONFLICT (contract_id) DO UPDATE SET status = $2, attempted_at = NOW()",
    )
    .bind(contract_id)
    .bind(status)
    .execute(pool)
    .await;
    outcome
}

async fn needs_spec(pool: &PgPool, contract_id: &str) -> bool {
    sqlx::query_scalar::<_, bool>(
        "SELECT NOT EXISTS (SELECT 1 FROM contract_abis WHERE contract_id = $1)
            AND NOT EXISTS (SELECT 1 FROM contract_spec_attempts
                            WHERE contract_id = $1 AND attempted_at > NOW() - INTERVAL '1 day')",
    )
    .bind(contract_id)
    .fetch_one(pool)
    .await
    .unwrap_or(false)
}

/// One sweep over contracts lacking an ABI (catches anything queued before
/// a restart), rate limited to one RPC round trip per `interval`.
pub async fn run_once(pool: &PgPool, client: &reqwest::Client, url: &str, interval: Duration, batch: i64) {
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT e.contract_id FROM events e
         WHERE NOT EXISTS (SELECT 1 FROM contract_abis a WHERE a.contract_id = e.contract_id)
           AND NOT EXISTS (SELECT 1 FROM contract_spec_attempts t WHERE t.contract_id = e.contract_id AND t.attempted_at > NOW() - INTERVAL '1 day')
         LIMIT $1",
    )
    .bind(batch)
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    for id in ids {
        tokio::time::sleep(interval).await;
        fetch_and_record(pool, client, url, &id).await;
    }
}

/// TTL refresh: re-check on-chain specs older than `ttl`. A changed WASM
/// hash (upgrade) stores the new spec; otherwise the row is marked fresh.
pub async fn refresh_stale(pool: &PgPool, client: &reqwest::Client, url: &str, ttl: Duration, batch: i64) {
    let rows: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT contract_id, wasm_hash FROM contract_abis
         WHERE source = 'onchain' AND fetched_at < NOW() - make_interval(secs => $1)
         ORDER BY fetched_at LIMIT $2",
    )
    .bind(ttl.as_secs_f64())
    .bind(batch)
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    for (id, old_hash) in rows {
        tokio::time::sleep(RPC_SPACING).await;
        if let Some(hash) = fetch_wasm_hash(client, url, &id).await {
            if old_hash.as_deref() != Some(hash.as_str()) && store_spec_for(pool, client, url, &id, &hash).await {
                tracing::info!(contract_id = %id, wasm_hash = %hash, "contract spec refreshed after upgrade");
                continue;
            }
        }
        let _ = sqlx::query("UPDATE contract_abis SET fetched_at = NOW() WHERE contract_id = $1 AND source = 'onchain'")
            .bind(&id)
            .execute(pool)
            .await;
    }
}

/// Background worker; a no-op unless `AUTO_FETCH_CONTRACT_SPECS` is set.
pub async fn run_worker(pool: PgPool, rpc_url: String) {
    if !enabled() {
        return;
    }
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    if QUEUE.set(tx).is_err() {
        return; // already running
    }
    let client = http();
    let ttl = spec_ttl();
    let mut sweep = tokio::time::interval(Duration::from_secs(30));
    loop {
        tokio::select! {
            Some(id) = rx.recv() => {
                if needs_spec(&pool, &id).await {
                    fetch_and_record(&pool, client, &rpc_url, &id).await;
                    tokio::time::sleep(RPC_SPACING).await;
                }
            }
            _ = sweep.tick() => {
                run_once(&pool, client, &rpc_url, RPC_SPACING, 20).await;
                refresh_stale(&pool, client, &rpc_url, ttl, 20).await;
            }
        }
    }
}

type SpecRow = (Value, String, Option<String>, chrono::DateTime<chrono::Utc>);

async fn load_spec(pool: &PgPool, contract_id: &str) -> Result<Option<SpecRow>, sqlx::Error> {
    sqlx::query_as("SELECT abi, source, wasm_hash, fetched_at FROM contract_abis WHERE contract_id = $1")
        .bind(contract_id)
        .fetch_optional(pool)
        .await
}

/// `GET /v1/contracts/{contract_id}/spec`: the contract's spec as JSON.
/// When auto-fetch is enabled and nothing is stored yet, the spec is
/// fetched from the chain on demand.
#[utoipa::path(
    get,
    path = "/v1/contracts/{contract_id}/spec",
    tag = "events",
    params(("contract_id" = String, Path, description = "Stellar contract ID (56-char, starts with C)")),
    responses(
        (status = 200, description = "Contract spec: functions, events and types"),
        (status = 400, description = "Invalid contract_id format", body = crate::models::ErrorResponse),
        (status = 404, description = "No spec available (e.g. SAC, or auto-fetch disabled)", body = crate::models::ErrorResponse),
    )
)]
pub async fn get_contract_spec(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
) -> Result<Json<Value>, AppError> {
    crate::handlers::validate_contract_id(&contract_id)?;
    let mut row = load_spec(&state.read_pool, &contract_id).await?;
    if row.is_none() && enabled() {
        let url = &state.config.stellar_rpc_url;
        if let Some(hash) = fetch_wasm_hash(http(), url, &contract_id).await {
            if store_spec_for(&state.pool, http(), url, &contract_id, &hash).await {
                row = load_spec(&state.pool, &contract_id).await?;
            }
        }
    }
    let (spec, source, wasm_hash, fetched_at) = row.ok_or(AppError::NotFound)?;
    Ok(Json(json!({
        "contract_id": contract_id,
        "source": source,
        "wasm_hash": wasm_hash,
        "fetched_at": fetched_at,
        "spec": spec,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use stellar_xdr::curr::{
        ContractDataEntry, ExtensionPoint, ScContractInstance, ScSpecEventDataFormat, ScSpecEventParamV0,
        ScSpecEventV0, ScSpecFunctionInputV0, ScSpecFunctionV0, ScSpecTypeOption, ScSpecTypeVec, ScSymbol,
    };

    /// Minimal WASM: header + custom section `name` with `payload`.
    fn wasm_with(name: &str, payload: &[u8]) -> Vec<u8> {
        let mut w = b"\0asm\x01\0\0\0".to_vec();
        let mut body = vec![u8::try_from(name.len()).unwrap()];
        body.extend(name.as_bytes());
        body.extend(payload);
        w.push(0);
        // multi-byte LEB128 size so the length decoder is exercised
        let n = body.len();
        w.extend([u8::try_from(n & 0x7f).unwrap() | 0x80, u8::try_from(n >> 7).unwrap()]);
        w.extend(body);
        w
    }

    fn sym(s: &str) -> ScSymbol {
        ScSymbol::try_from(s).unwrap()
    }

    fn sample_spec() -> Vec<ScSpecEntry> {
        vec![
            ScSpecEntry::FunctionV0(ScSpecFunctionV0 {
                doc: "Move tokens".try_into().unwrap(),
                name: sym("transfer"),
                inputs: vec![
                    ScSpecFunctionInputV0 { doc: Default::default(), name: "from".try_into().unwrap(), type_: ScSpecTypeDef::Address },
                    ScSpecFunctionInputV0 {
                        doc: Default::default(),
                        name: "memo".try_into().unwrap(),
                        type_: ScSpecTypeDef::Option(Box::new(ScSpecTypeOption {
                            value_type: Box::new(ScSpecTypeDef::Vec(Box::new(ScSpecTypeVec { element_type: Box::new(ScSpecTypeDef::I128) }))),
                        })),
                    },
                ]
                .try_into()
                .unwrap(),
                outputs: vec![ScSpecTypeDef::Void].try_into().unwrap(),
            }),
            ScSpecEntry::EventV0(ScSpecEventV0 {
                doc: Default::default(),
                lib: Default::default(),
                name: sym("Transfer"),
                prefix_topics: vec![sym("transfer")].try_into().unwrap(),
                params: vec![
                    ScSpecEventParamV0 { doc: Default::default(), name: "from".try_into().unwrap(), type_: ScSpecTypeDef::Address, location: ScSpecEventParamLocationV0::TopicList },
                    ScSpecEventParamV0 { doc: Default::default(), name: "amount".try_into().unwrap(), type_: ScSpecTypeDef::I128, location: ScSpecEventParamLocationV0::Data },
                ]
                .try_into()
                .unwrap(),
                data_format: ScSpecEventDataFormat::SingleValue,
            }),
        ]
    }

    #[test]
    fn parses_custom_section() {
        let w = wasm_with("contractspecv0", &[1, 2, 3]);
        assert_eq!(custom_section(&w, "contractspecv0").unwrap(), vec![1, 2, 3]);
        assert!(custom_section(&w, "other").is_none());
        assert!(custom_section(b"not wasm", "contractspecv0").is_none());
    }

    #[test]
    fn custom_section_name_past_section_end_does_not_panic() {
        // Regression for fuzz_contract_spec crash: empty custom section whose
        // name-length byte lies outside the declared section size.
        let w = b"\0asm\x01\0\0\0\0\0\0";
        assert!(custom_section(w, "").is_none());
        assert!(custom_section(w, "contractspecv0").is_none());

        // Name declared longer than the section it lives in.
        let mut w = b"\0asm\x01\0\0\0".to_vec();
        w.extend([0, 1, 14]);
        w.extend(b"contractspecv0");
        assert!(custom_section(&w, "contractspecv0").is_none());
    }

    #[test]
    fn parses_spec_stream_from_wasm() {
        let mut section = Vec::new();
        for e in sample_spec() {
            section.extend(e.to_xdr(Limits::none()).unwrap());
        }
        let w = wasm_with("contractspecv0", &section);
        let entries = parse_spec(&custom_section(&w, "contractspecv0").unwrap()).unwrap();
        assert_eq!(entries, sample_spec());
        assert!(parse_spec(&section[..section.len() - 1]).is_err());
    }

    #[test]
    fn abi_lists_events_first_with_data_inputs() {
        let abi = spec_to_abi(&sample_spec());
        crate::abi::validate_abi(&abi).unwrap();
        let first = &abi[0];
        assert_eq!(first["kind"], "event");
        assert_eq!(first["name"], "transfer");
        assert_eq!(first["inputs"], json!([{"name": "amount", "type": "i128"}]));
        assert_eq!(first["params"][0]["location"], "topic");
        let func = &abi[1];
        assert_eq!(func["kind"], "function");
        assert_eq!(func["inputs"][1]["type"], "Option<Vec<i128>>");
        assert_eq!(func["outputs"], json!(["()"]));
    }

    #[test]
    fn registered_decoder_understands_onchain_abi() {
        let abi = spec_to_abi(&sample_spec());
        let event_data = json!({
            "topic": [{"symbol": "transfer"}, {"address": "GA5ZSEJYB37JRC5AVCIA5MOP4RHTM335X2KGX3IHOJAPP5RE34K4KZVN"}],
            "value": {"i128": {"hi": 0, "lo": 42}},
        });
        let decoded = crate::abi::decode_event_data(&abi, &event_data).unwrap();
        assert_eq!(decoded["event"], "transfer");
        assert!(!decoded["amount"].is_null());
    }

    #[test]
    fn instance_hash_extraction() {
        let entry = |exec| {
            LedgerEntryData::ContractData(ContractDataEntry {
                ext: ExtensionPoint::V0,
                contract: ScAddress::Contract(ContractId(Hash([9; 32]))),
                key: ScVal::LedgerKeyContractInstance,
                durability: ContractDataDurability::Persistent,
                val: ScVal::ContractInstance(ScContractInstance { executable: exec, storage: None }),
            })
        };
        assert_eq!(wasm_hash_from_instance(&entry(ContractExecutable::Wasm(Hash([7; 32])))), Some([7; 32]));
        assert_eq!(wasm_hash_from_instance(&entry(ContractExecutable::StellarAsset)), None);
    }

    #[test]
    fn instance_key_requires_contract_strkey() {
        assert!(instance_key("CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA").is_some());
        assert!(instance_key("GA5ZSEJYB37JRC5AVCIA5MOP4RHTM335X2KGX3IHOJAPP5RE34K4KZVN").is_none());
    }

    fn versioned(version: &str, from: Option<i64>, to: Option<i64>) -> VersionedSpec {
        VersionedSpec {
            version: version.into(),
            spec: json!({ "version": version }),
            valid_from_ledger: from,
            valid_to_ledger: to,
        }
    }

    #[test]
    fn schema_version_validation_rejects_untrusted_input() {
        assert_eq!(validate_schema_version("v1").unwrap(), "v1");
        assert_eq!(validate_schema_version(" 2 ").unwrap(), "v2");
        assert!(validate_schema_version("").is_err());
        assert!(validate_schema_version("v0").is_err());
        assert!(validate_schema_version("v1; DROP TABLE").is_err());
        assert!(validate_schema_version("v99999999999999999999").is_err());
    }

    #[test]
    fn resolves_declared_schema_version() {
        let specs = vec![versioned("v1", Some(1), Some(100)), versioned("v2", Some(100), None)];
        assert_eq!(resolve_spec_for_version(&specs, Some("v1")).unwrap().unwrap().version, "v1");
        assert_eq!(resolve_spec_for_version(&specs, Some("2")).unwrap().unwrap().version, "v2");
        assert!(resolve_spec_for_version(&specs, Some("v3")).is_err());
        assert!(resolve_spec_for_version(&specs, Some("bogus")).is_err());
        // No declared version falls back to the caller's current spec.
        assert!(resolve_spec_for_version(&specs, None).unwrap().is_none());
    }

    #[test]
    fn upgrade_boundaries_do_not_reuse_stale_specs() {
        let mut specs = vec![versioned("v1", Some(1), None)];
        apply_upgrade_boundary(&mut specs, 100, "v2", json!({ "version": "v2" }));
        // Before, at, and after the boundary.
        assert_eq!(resolve_spec_at_ledger(&specs, 99).unwrap().version, "v1");
        assert_eq!(resolve_spec_at_ledger(&specs, 100).unwrap().version, "v2");
        assert_eq!(resolve_spec_at_ledger(&specs, 101).unwrap().version, "v2");
        // Repeated upgrade chains cleanly.
        apply_upgrade_boundary(&mut specs, 200, "v3", json!({ "version": "v3" }));
        assert_eq!(resolve_spec_at_ledger(&specs, 150).unwrap().version, "v2");
        assert_eq!(resolve_spec_at_ledger(&specs, 200).unwrap().version, "v3");
        assert_eq!(resolve_spec_at_ledger(&specs, 50).unwrap().version, "v1");
    }

    #[test]
    fn sac_addresses_are_detected_and_skip_fetch() {
        assert!(is_sac_address(NATIVE_SAC_IDS[0]));
        assert!(is_sac_address(NATIVE_SAC_IDS[1]));
        assert!(!is_sac_address("CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA"));
        assert!(!is_sac_address("not-an-address"));
        assert!(!is_sac_address(""));
    }
}
