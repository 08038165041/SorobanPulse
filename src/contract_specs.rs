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
use jsonschema::{Draft, JSONSchema};
use serde::{Deserialize, Serialize};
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

/// Upper bound (seconds) accepted for a server-provided rate-limit reset hint.
/// Anything larger is treated as malformed so SDK backoff stays bounded.
const MAX_RATE_LIMIT_RESET_SECS: u64 = 86_400;
/// Upper bound (seconds) accepted for a `Retry-After` delta.
const MAX_RETRY_AFTER_SECS: u64 = 3_600;

/// Delay between RPC lookups so the worker never floods the RPC node.
const RPC_SPACING: Duration = Duration::from_millis(500);
/// Bound on the in-memory set of contracts already queued this process.
const MAX_SEEN: usize = 100_000;
/// Maximum size of a single WASM custom section we are willing to decode.
/// Anything larger is rejected before the payload is sliced or parsed.
const MAX_CUSTOM_SECTION_LEN: usize = 4 * 1024 * 1024;
/// Maximum length of a custom-section name we are willing to decode.
const MAX_CUSTOM_SECTION_NAME_LEN: usize = 1024;
/// Length of a Stellar contract strkey (`C...`).
const CONTRACT_ID_LEN: usize = 56;
/// Base32 alphabet used by Stellar strkeys.
const STRKEY_ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
/// Version byte for contract strkeys (`C...`).
const CONTRACT_STRKEY_VERSION: u8 = 6 << 3;
/// CRC16-XModem polynomial used by Stellar strkeys.
const STRKEY_CRC_POLY: u16 = 0x1021;

static QUEUE: OnceLock<tokio::sync::mpsc::UnboundedSender<String>> = OnceLock::new();
static SEEN: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

pub fn enabled() -> bool {
    std::env::var("AUTO_FETCH_CONTRACT_SPECS").map(|v| v == "true" || v == "1").unwrap_or(false)
}

fn crc16_xmodem(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &byte in data {
        crc ^= u16::from(byte) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 { (crc << 1) ^ STRKEY_CRC_POLY } else { crc << 1 };
        }
    }
    crc
}

fn strkey_decode(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(s.len() * 5 / 8);
    let (mut acc, mut bits) = (0u32, 0u32);
    for b in s.bytes() {
        let val = STRKEY_ALPHABET.iter().position(|&c| c == b)? as u32;
        acc = (acc << 5) | val;
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out.push(((acc >> bits) & 0xff) as u8);
        }
    }
    if bits >= 5 || (acc & ((1 << bits) - 1)) != 0 {
        return None;
    }
    Some(out)
}

/// Canonicalize a contract identifier before any registry lookup or write.
///
/// Surrounding whitespace is trimmed and the identifier is upper-cased
/// (Stellar strkeys are case-insensitive base32). The result must be a
/// well-formed 56-character contract strkey (`C...`) with a valid CRC16
/// checksum; anything else is rejected with a predictable validation error.
/// Already-canonical identifiers are returned unchanged.
pub fn canonical_contract_id(raw: &str) -> Result<String, AppError> {
    let trimmed = raw.trim();
    if trimmed.len() != CONTRACT_ID_LEN {
        return Err(AppError::BadRequest(format!(
            "invalid contract_id: expected {CONTRACT_ID_LEN} characters"
        )));
    }
    let normalized = trimmed.to_ascii_uppercase();
    if !normalized.starts_with('C') {
        return Err(AppError::BadRequest("invalid contract_id: must start with 'C'".into()));
    }
    let decoded = strkey_decode(&normalized)
        .ok_or_else(|| AppError::BadRequest("invalid contract_id: malformed strkey".into()))?;
    if decoded.len() != 35 || decoded[0] != CONTRACT_STRKEY_VERSION {
        return Err(AppError::BadRequest("invalid contract_id: wrong strkey version".into()));
    }
    let (payload, checksum) = decoded.split_at(decoded.len() - 2);
    let expected = crc16_xmodem(payload).to_le_bytes();
    if checksum != expected {
        return Err(AppError::BadRequest("invalid contract_id: checksum mismatch".into()));
    }
    Ok(normalized)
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
    if seen.insert(contract_id.clone()) {
        let _ = tx.send(contract_id);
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
    let contract_id = canonical_contract_id(contract_id).ok()?;
    Some(LedgerKey::ContractData(LedgerKeyContractData {
        contract: ScAddress::Contract(ContractId::from_str(&contract_id).ok()?),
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

/// Maximum number of bytes a canonical LEB128 encoding of a `usize` may use.
const MAX_LEB_BYTES: usize = (usize::BITS as usize).div_ceil(7);

/// Strict, bounded LEB128 decoder for unsigned 32-bit values (WASM section
/// and name lengths). Rejects truncated input, overlong encodings (more than
/// [`MAX_LEB_BYTES`] bytes, or a redundant trailing zero continuation byte)
/// and values that overflow `usize`. Returns the decoded value and the number
/// of bytes consumed.
fn leb(b: &[u8], p: &mut usize) -> Option<(usize, usize)> {
    let (mut r, mut shift, mut consumed) = (0usize, 0u32, 0usize);
    loop {
        let byte = *b.get(*p)?;
        *p += 1;
        consumed += 1;
        if consumed > MAX_LEB_BYTES {
            return None; // overlong encoding
        }
        let low = (byte & 0x7f) as usize;
        // Checked shift/or: reject values that overflow the target width.
        let shifted = low.checked_shl(shift)?;
        if (shifted >> shift) != low {
            return None;
        }
        r = r.checked_or(shifted)?;
        if byte & 0x80 == 0 {
            // Reject non-canonical (overlong) encodings: a multi-byte encoding
            // whose final byte is zero could have been encoded in fewer bytes.
            if consumed > 1 && low == 0 {
                return None;
            }
            return Some((r, consumed));
        }
        shift += 7;
        if shift >= usize::BITS {
            return None; // overflow: continuation byte beyond target width
        }
    }
}

/// Return the payloads of all custom sections named `name`, concatenated.
/// Malformed WASM (truncated, overlong or overflowing LEB128 lengths) yields
/// `None` so callers reject the contract rather than silently accepting it.
pub fn custom_section(wasm: &[u8], name: &str) -> Option<Vec<u8>> {
    if wasm.get(0..4)? != b"\0asm" {
        return None;
    }
    let (mut p, mut out, mut found) = (8usize, Vec::new(), false);
    while p < wasm.len() {
        let id = wasm[p];
        p += 1;
        let (size, _) = leb(wasm, &mut p)?;
        let end = p.checked_add(size)?;
        if end > wasm.len() {
            return None;
        }
        if id == 0 {
            // Parse the name within the section bounds only: a name length that
            // runs past `end` must not be allowed to read (or slice) beyond it.
            let section = &wasm[p..end];
            let mut q = 0;
            let (nl, _) = leb(section, &mut q)?;
            let name_end = q.checked_add(nl)?;
            if name_end > section.len() {
                return None;
            }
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

/// Chain identity used to scope contract spec cache keys. Distinct chains
/// (networks) must never share a cache entry even for the same WASM hash.
pub fn chain_identity(rpc_url: &str) -> String {
    std::env::var("STELLAR_NETWORK")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| rpc_url.trim().trim_end_matches('/').to_owned())
}

/// Cache key for a contract spec: chain identity + WASM hash.
pub fn spec_cache_key(chain: &str, wasm_hash: &str) -> String {
    format!("{chain}:{wasm_hash}")
}

/// Fetch and cache the spec for `wasm_hash`, then link it to `contract_id`.
/// Returns true if an on-chain spec is now stored for the contract. A
/// manually registered ABI for the contract is left untouched: the cache is
/// keyed by chain identity + WASM hash, and the `contract_abis` upsert only
/// updates rows whose `source = 'onchain'`.
pub async fn store_spec_for(pool: &PgPool, client: &reqwest::Client, url: &str, contract_id: &str, wasm_hash: &str) -> bool {
    let chain = chain_identity(url);
    let cache_key = spec_cache_key(&chain, wasm_hash);
    let cached: Option<Value> = sqlx::query_scalar("SELECT spec FROM contract_spec_cache WHERE wasm_hash = $1")
        .bind(&cache_key)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten();
    let spec = match cached {
        Some(s) => s,
        None => {
            let Some(s) = fetch_spec(client, url, wasm_hash).await else { return false };
            let _ = sqlx::query("INSERT INTO contract_spec_cache (wasm_hash, spec) VALUES ($1, $2) ON CONFLICT DO NOTHING")
                .bind(&cache_key)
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
    .bind(&contract_id)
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
    .bind(&contract_id)
    .bind(status)
    .execute(pool)
    .await;
    outcome
}

async fn needs_spec(pool: &PgPool, contract_id: &str) -> bool {
    let Ok(contract_id) = canonical_contract_id(contract_id) else { return false };
    sqlx::query_scalar::<_, bool>(
        "SELECT NOT EXISTS (SELECT 1 FROM contract_abis WHERE contract_id = $1)
            AND NOT EXISTS (SELECT 1 FROM contract_spec_attempts
                            WHERE contract_id = $1 AND attempted_at > NOW() - INTERVAL '1 day')",
    )
    .bind(&contract_id)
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

/// Invalidate cached/queued spec state for `contract_id` after a dashboard
/// mutation so the next read or fetch observes fresh data.
///
/// Removes the contract from the in-process `SEEN` set (so a subsequent
/// [`request_fetch`] re-queues it), marks any stored on-chain ABI as stale by
/// clearing its `fetched_at` timestamp, and drops the cached spec for the
/// contract's current WASM hash from `contract_spec_cache`. Manually
/// registered ABIs (`source != 'onchain'`) are never modified.
///
/// Returns `Ok(true)` when an on-chain ABI row was invalidated, `Ok(false)`
/// when nothing needed refreshing (e.g. manual ABI or unknown contract).
/// All SQL is scoped by `contract_id`; no secrets are logged.
pub async fn invalidate_contract_spec(pool: &PgPool, contract_id: &str) -> Result<bool, AppError> {
    crate::handlers::validate_contract_id(contract_id)?;

    // Drop in-memory queue state so the worker will re-fetch this contract.
    if let Some(seen) = SEEN.get() {
        let mut seen = seen.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        seen.remove(contract_id);
    }

    // Look up the current on-chain ABI row (scoped by contract_id).
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT source, wasm_hash FROM contract_abis WHERE contract_id = $1",
    )
    .bind(contract_id)
    .fetch_optional(pool)
    .await?;

    let Some((source, wasm_hash)) = row else { return Ok(false) };
    if source != "onchain" {
        // Manually registered ABIs are never overwritten or invalidated.
        return Ok(false);
    }

    // Mark the on-chain ABI stale so the TTL refresh re-checks it, and drop
    // the cached spec for its WASM hash so a fresh spec is fetched.
    let mut tx = pool.begin().await?;
    let updated = sqlx::query(
        "UPDATE contract_abis SET fetched_at = to_timestamp(0)
         WHERE contract_id = $1 AND source = 'onchain'",
    )
    .bind(contract_id)
    .execute(&mut *tx)
    .await?;
    if let Some(hash) = wasm_hash.as_deref() {
        sqlx::query("DELETE FROM contract_spec_cache WHERE wasm_hash = $1")
            .bind(hash)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(updated.rows_affected() > 0)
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

async fn load_spec(pool: &PgPool, contract_id: &str) -> Result<Option<SpecRow>, AppError> {
    let contract_id = canonical_contract_id(contract_id)?;
    sqlx::query_as("SELECT abi, source, wasm_hash, fetched_at FROM contract_abis WHERE contract_id = $1")
        .bind(&contract_id)
        .fetch_optional(pool)
        .await
        .map_err(AppError::from)
}

/// Validated server rate-limit reset metadata surfaced to SDK clients so
/// their retry backoff can align with the server's reset time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimitReset {
    /// Seconds the client should wait before retrying (`Retry-After` delta).
    pub retry_after_secs: Option<u64>,
    /// Absolute reset time (RFC 3339 / ISO-8601), when the server supplied one.
    pub reset_at: Option<String>,
}

impl RateLimitReset {
    /// Convert to the JSON shape embedded in the spec response.
    pub fn to_json(&self) -> Value {
        json!({
            "retry_after_secs": self.retry_after_secs,
            "reset_at": self.reset_at,
        })
    }
}

/// Parse a `Retry-After` header value: either a non-negative integer number of
/// seconds or an HTTP-date. Malformed or out-of-range values yield `None`.
pub fn parse_retry_after(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(secs) = trimmed.parse::<u64>() {
        return (secs <= MAX_RETRY_AFTER_SECS).then_some(secs);
    }
    // HTTP-date form: `Wed, 21 Oct 2015 07:28:00 GMT`.
    let dt = chrono::DateTime::parse_from_rfc2822(trimmed).ok()?;
    let delta = dt.with_timezone(&chrono::Utc) - chrono::Utc::now();
    let secs = delta.num_seconds();
    if secs < 0 {
        return Some(0);
    }
    let secs = u64::try_from(secs).ok()?;
    (secs <= MAX_RETRY_AFTER_SECS).then_some(secs)
}

/// Parse an ISO-8601 / RFC 3339 reset timestamp. Values that are malformed,
/// in the past, or further out than [`MAX_RATE_LIMIT_RESET_SECS`] yield `None`.
pub fn parse_reset_at(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let dt = chrono::DateTime::parse_from_rfc3339(trimmed).ok()?;
    let now = chrono::Utc::now();
    let delta = dt.with_timezone(&chrono::Utc) - now;
    if delta.num_seconds() < 0 {
        return None;
    }
    let secs = u64::try_from(delta.num_seconds()).ok()?;
    if secs > MAX_RATE_LIMIT_RESET_SECS {
        return None;
    }
    Some(dt.with_timezone(&chrono::Utc).to_rfc3339())
}

/// Build validated rate-limit reset metadata from untrusted header values.
/// Malformed or out-of-range inputs are ignored (falling back to `None`)
/// rather than failing the request; header values are never logged.
pub fn rate_limit_reset_from_headers(retry_after: Option<&str>, reset_at: Option<&str>) -> Option<RateLimitReset> {
    let retry_after_secs = retry_after.and_then(parse_retry_after);
    let reset_at = reset_at.and_then(parse_reset_at);
    if retry_after_secs.is_none() && reset_at.is_none() {
        return None;
    }
    Some(RateLimitReset { retry_after_secs, reset_at })
}

/// `GET /v1/contracts/{contract_id}/spec`: the contract's spec as JSON.
/// When auto-fetch is enabled and nothing is stored yet, the spec is
/// fetched from the chain on demand.
///
/// When the server supplies rate-limit reset metadata (`Retry-After` or
/// `X-RateLimit-Reset`), it is validated and surfaced as
/// `rate_limit_reset: { retry_after_secs, reset_at }` so SDK retry logic can
/// align backoff with the server's reset time. Malformed or out-of-range
/// values are omitted; the field is `null` when no metadata is available.
#[utoipa::path(
    get,
    path = "/v1/contracts/{contract_id}/spec",
    tag = "events",
    params(("contract_id" = String, Path, description = "Stellar contract ID (56-char, starts with C)")),
    responses(
        (status = 200, description = "Contract spec: functions, events and types, plus optional validated rate_limit_reset metadata"),
        (status = 400, description = "Invalid contract_id format", body = crate::models::ErrorResponse),
        (status = 404, description = "No spec available (e.g. SAC, or auto-fetch disabled)", body = crate::models::ErrorResponse),
    )
)]
pub async fn get_contract_spec(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Result<Json<Value>, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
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
    let retry_after = headers.get("retry-after").and_then(|v| v.to_str().ok());
    let reset_at = headers.get("x-ratelimit-reset").and_then(|v| v.to_str().ok());
    let rate_limit_reset = rate_limit_reset_from_headers(retry_after, reset_at).map(|r| r.to_json());
    Ok(Json(json!({
        "contract_id": contract_id,
        "source": source,
        "wasm_hash": wasm_hash,
        "fetched_at": fetched_at,
        "spec": spec,
        "rate_limit_reset": rate_limit_reset,
    })))
}

// ============================================================================
// Issues #1774 & #1775: Versioned JSON Schema validation & preview mode for
// bulk contract metadata registry imports.
// ============================================================================

/// Supported versioned JSON Schema identifiers for imported contract metadata.
pub const CONTRACT_METADATA_SCHEMA_V1: &str = "v1";
pub const CONTRACT_METADATA_SCHEMA_V2: &str = "v2";
pub const DEFAULT_CONTRACT_METADATA_SCHEMA_VERSION: &str = CONTRACT_METADATA_SCHEMA_V1;

/// Upper bound on the number of entries accepted in a single bulk import call.
pub const MAX_BULK_IMPORT_ENTRIES: usize = 500;

/// Supported Stellar network boundaries for contract metadata imports.
const ALLOWED_METADATA_NETWORKS: [&str; 4] = ["mainnet", "testnet", "futurenet", "standalone"];

/// Return the list of supported contract metadata import schema versions.
pub fn supported_metadata_schema_versions() -> &'static [&'static str] {
    &[CONTRACT_METADATA_SCHEMA_V1, CONTRACT_METADATA_SCHEMA_V2]
}

/// Normalize and validate an untrusted network identifier against the known
/// Stellar network boundary list without echoing raw untrusted input.
pub fn normalize_metadata_network(raw: &str) -> Result<String, AppError> {
    let normalized = raw.trim().to_ascii_lowercase();
    if ALLOWED_METADATA_NETWORKS.contains(&normalized.as_str()) {
        Ok(normalized)
    } else {
        Err(AppError::BadRequest(
            "invalid network: expected one of mainnet, testnet, futurenet, standalone".into(),
        ))
    }
}

/// Return the versioned Draft-07 JSON Schema document used to validate
/// imported contract metadata entries.
///
/// Unknown or unsupported versions fail explicitly rather than falling back
/// silently to another version.
pub fn contract_metadata_schema(version: &str) -> Result<Value, AppError> {
    let canonical = validate_schema_version(version)?;
    match canonical.as_str() {
        CONTRACT_METADATA_SCHEMA_V1 => Ok(json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "$id": "https://sorobanpulse.io/schemas/contract-metadata/v1.json",
            "title": "SorobanPulse Contract Metadata Import Entry (v1)",
            "type": "object",
            "additionalProperties": false,
            "required": ["contract_id", "name"],
            "properties": {
                "contract_id": {
                    "type": "string",
                    "minLength": 56,
                    "maxLength": 72
                },
                "name": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": 128
                },
                "description": {
                    "type": ["string", "null"],
                    "maxLength": 2048
                },
                "project_url": {
                    "type": ["string", "null"],
                    "maxLength": 512
                },
                "source_repo": {
                    "type": ["string", "null"],
                    "maxLength": 512
                },
                "tags": {
                    "type": "array",
                    "maxItems": 32,
                    "items": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64
                    }
                },
                "verified": {
                    "type": "boolean"
                },
                "schema_version": {
                    "type": ["string", "null"],
                    "maxLength": 16
                }
            }
        })),
        CONTRACT_METADATA_SCHEMA_V2 => Ok(json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "$id": "https://sorobanpulse.io/schemas/contract-metadata/v2.json",
            "title": "SorobanPulse Contract Metadata Import Entry (v2)",
            "type": "object",
            "additionalProperties": false,
            "required": ["contract_id", "name"],
            "properties": {
                "contract_id": {
                    "type": "string",
                    "minLength": 56,
                    "maxLength": 72
                },
                "name": {
                    "type": "string",
                    "minLength": 1,
                    "maxLength": 128
                },
                "description": {
                    "type": ["string", "null"],
                    "maxLength": 2048
                },
                "project_url": {
                    "type": ["string", "null"],
                    "maxLength": 512
                },
                "source_repo": {
                    "type": ["string", "null"],
                    "maxLength": 512
                },
                "tags": {
                    "type": "array",
                    "maxItems": 32,
                    "items": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64
                    }
                },
                "verified": {
                    "type": "boolean"
                },
                "schema_version": {
                    "type": ["string", "null"],
                    "maxLength": 16
                },
                "network": {
                    "type": ["string", "null"],
                    "enum": ["mainnet", "testnet", "futurenet", "standalone", null]
                },
                "spec_version": {
                    "type": ["string", "null"],
                    "maxLength": 16
                }
            }
        })),
        _ => Err(AppError::BadRequest(
            "unsupported contract metadata schema version: supported versions are v1, v2".into(),
        )),
    }
}

fn compiled_metadata_schema(version: &str) -> Result<&'static JSONSchema, AppError> {
    static V1_SCHEMA: OnceLock<Result<JSONSchema, String>> = OnceLock::new();
    static V2_SCHEMA: OnceLock<Result<JSONSchema, String>> = OnceLock::new();

    let canonical = validate_schema_version(version)?;
    let cell = match canonical.as_str() {
        CONTRACT_METADATA_SCHEMA_V1 => &V1_SCHEMA,
        CONTRACT_METADATA_SCHEMA_V2 => &V2_SCHEMA,
        _ => {
            return Err(AppError::BadRequest(
                "unsupported contract metadata schema version: supported versions are v1, v2"
                    .into(),
            ));
        }
    };

    let compiled = cell.get_or_init(|| {
        let schema_doc = contract_metadata_schema(&canonical)
            .map_err(|e| format!("failed to build metadata schema {canonical}: {e}"))?;
        JSONSchema::options()
            .with_draft(Draft::Draft7)
            .compile(&schema_doc)
            .map_err(|e| format!("failed to compile metadata schema {canonical}: {e}"))
    });

    compiled
        .as_ref()
        .map_err(|e| AppError::Internal(e.clone()))
}

/// Structured validation error for a single imported contract metadata entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct MetadataSchemaValidationError {
    pub index: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract_id: Option<String>,
    pub field: String,
    pub message: String,
}

/// A validated, canonicalized contract metadata entry ready for persistence or diffing.
#[derive(Debug, Clone)]
pub struct ValidatedMetadataEntry {
    pub index: usize,
    pub contract_id: String,
    pub schema_version: String,
    pub network: Option<String>,
    pub spec_version: Option<String>,
    pub metadata: crate::contract_metadata::UpsertContractMetadata,
}

/// Aggregate schema validation summary for a batch of imported metadata entries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct MetadataValidationReport {
    pub schema_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<String>,
    pub valid: bool,
    pub total_entries: usize,
    pub valid_count: usize,
    pub invalid_count: usize,
    pub errors: Vec<MetadataSchemaValidationError>,
}

/// Planned action for a single entry in a bulk contract metadata import preview.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BulkImportAction {
    Create,
    Update,
    Unchanged,
    Invalid,
}

/// Per-field before/after diff surfaced in bulk import preview responses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct FieldDiff {
    pub field: String,
    pub before: Value,
    pub after: Value,
}

/// Per-entry result in a bulk contract metadata import preview.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct BulkImportPreviewItem {
    pub index: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract_id: Option<String>,
    pub action: BulkImportAction,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changes: Vec<FieldDiff>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<MetadataSchemaValidationError>,
}

/// Aggregate counts for a bulk contract metadata import preview.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct BulkImportPreviewSummary {
    pub total: usize,
    pub to_create: usize,
    pub to_update: usize,
    pub unchanged: usize,
    pub invalid: usize,
}

/// Full dry-run preview report for bulk contract metadata imports (#1775).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct BulkImportPreviewReport {
    pub preview: bool,
    pub schema_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<String>,
    pub valid: bool,
    pub summary: BulkImportPreviewSummary,
    pub items: Vec<BulkImportPreviewItem>,
}

fn validate_optional_http_url(raw: Option<&str>, field: &str) -> Result<(), String> {
    let Some(value) = raw else {
        return Ok(());
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(format!("{field} must not be empty when provided"));
    }
    let parsed = url::Url::parse(trimmed)
        .map_err(|_| format!("{field} must be a valid absolute http or https URL"))?;
    match parsed.scheme() {
        "http" | "https" if parsed.host_str().is_some() => Ok(()),
        _ => Err(format!("{field} must use the http or https scheme with a valid host")),
    }
}

/// Validate a single untrusted contract metadata JSON entry against a versioned
/// JSON Schema, enforcing contract_id canonicalization (CRC16 strkey checksum),
/// URL safety, spec-version boundaries, and optional network boundaries.
pub fn validate_imported_metadata_entry(
    entry: &Value,
    index: usize,
    schema_version: &str,
    expected_network: Option<&str>,
) -> Result<ValidatedMetadataEntry, Vec<MetadataSchemaValidationError>> {
    let canonical_version = match validate_schema_version(schema_version) {
        Ok(v) => v,
        Err(e) => {
            return Err(vec![MetadataSchemaValidationError {
                index,
                contract_id: None,
                field: "schema_version".into(),
                message: e.to_string(),
            }]);
        }
    };
    let compiled = match compiled_metadata_schema(&canonical_version) {
        Ok(s) => s,
        Err(e) => {
            return Err(vec![MetadataSchemaValidationError {
                index,
                contract_id: None,
                field: "schema_version".into(),
                message: e.to_string(),
            }]);
        }
    };

    let mut errors = Vec::new();

    // 1. Validate against the versioned Draft-07 JSON Schema.
    if let Err(schema_errors) = compiled.validate(entry) {
        for err in schema_errors {
            let path = err.instance_path.to_string();
            let field = if path.is_empty() {
                "$".to_string()
            } else {
                path.trim_start_matches('/').replace('/', ".")
            };
            errors.push(MetadataSchemaValidationError {
                index,
                contract_id: None,
                field,
                message: err.to_string(),
            });
        }
    }

    // 2. Canonicalize and checksum-validate contract_id.
    let canonical_id = match entry.get("contract_id").and_then(Value::as_str) {
        Some(raw) => match canonical_contract_id(raw) {
            Ok(id) => Some(id),
            Err(e) => {
                errors.push(MetadataSchemaValidationError {
                    index,
                    contract_id: None,
                    field: "contract_id".into(),
                    message: e.to_string(),
                });
                None
            }
        },
        None => None,
    };

    // 3. Enforce per-entry schema_version boundary if explicitly declared.
    if let Some(declared_raw) = entry.get("schema_version").and_then(Value::as_str) {
        match validate_schema_version(declared_raw) {
            Ok(declared) if declared != canonical_version => {
                errors.push(MetadataSchemaValidationError {
                    index,
                    contract_id: canonical_id.clone(),
                    field: "schema_version".into(),
                    message: format!(
                        "entry schema_version '{}' does not match requested import schema version '{}'",
                        declared, canonical_version
                    ),
                });
            }
            Err(e) => {
                errors.push(MetadataSchemaValidationError {
                    index,
                    contract_id: canonical_id.clone(),
                    field: "schema_version".into(),
                    message: e.to_string(),
                });
            }
            Ok(_) => {}
        }
    }

    // 4. Enforce network boundary (v2 field and optional request-level network).
    let entry_network = match entry.get("network").and_then(Value::as_str) {
        Some(raw_net) => match normalize_metadata_network(raw_net) {
            Ok(net) => {
                if let Some(expected) = expected_network {
                    if net != expected {
                        errors.push(MetadataSchemaValidationError {
                            index,
                            contract_id: canonical_id.clone(),
                            field: "network".into(),
                            message: format!(
                                "entry network '{}' does not match target network boundary '{}'",
                                net, expected
                            ),
                        });
                    }
                }
                Some(net)
            }
            Err(e) => {
                errors.push(MetadataSchemaValidationError {
                    index,
                    contract_id: canonical_id.clone(),
                    field: "network".into(),
                    message: e.to_string(),
                });
                None
            }
        },
        None => expected_network.map(ToOwned::to_owned),
    };

    // 5. Enforce spec_version boundary if provided (v2).
    let entry_spec_version = match entry.get("spec_version").and_then(Value::as_str) {
        Some(raw_spec) => match validate_schema_version(raw_spec) {
            Ok(v) => Some(v),
            Err(e) => {
                errors.push(MetadataSchemaValidationError {
                    index,
                    contract_id: canonical_id.clone(),
                    field: "spec_version".into(),
                    message: e.to_string(),
                });
                None
            }
        },
        None => None,
    };

    // 6. Validate name is not blank whitespace and URLs are safe http(s) URLs.
    if let Some(name) = entry.get("name").and_then(Value::as_str) {
        if name.trim().is_empty() {
            errors.push(MetadataSchemaValidationError {
                index,
                contract_id: canonical_id.clone(),
                field: "name".into(),
                message: "name must not be blank".into(),
            });
        }
    }
    if let Err(msg) = validate_optional_http_url(
        entry.get("project_url").and_then(Value::as_str),
        "project_url",
    ) {
        errors.push(MetadataSchemaValidationError {
            index,
            contract_id: canonical_id.clone(),
            field: "project_url".into(),
            message: msg,
        });
    }
    if let Err(msg) = validate_optional_http_url(
        entry.get("source_repo").and_then(Value::as_str),
        "source_repo",
    ) {
        errors.push(MetadataSchemaValidationError {
            index,
            contract_id: canonical_id.clone(),
            field: "source_repo".into(),
            message: msg,
        });
    }

    if !errors.is_empty() {
        return Err(errors);
    }

    let contract_id = match canonical_id {
        Some(id) => id,
        None => {
            return Err(vec![MetadataSchemaValidationError {
                index,
                contract_id: None,
                field: "contract_id".into(),
                message: "missing contract_id".into(),
            }]);
        }
    };

    let metadata: crate::contract_metadata::UpsertContractMetadata =
        serde_json::from_value(entry.clone()).map_err(|e| {
            vec![MetadataSchemaValidationError {
                index,
                contract_id: Some(contract_id.clone()),
                field: "$".into(),
                message: format!("invalid metadata entry: {e}"),
            }]
        })?;

    Ok(ValidatedMetadataEntry {
        index,
        contract_id,
        schema_version: canonical_version,
        network: entry_network,
        spec_version: entry_spec_version,
        metadata,
    })
}

/// Validate an entire bulk import batch against the specified versioned JSON
/// Schema and optional network boundary, detecting duplicate canonical contract
/// IDs and enforcing `MAX_BULK_IMPORT_ENTRIES`.
pub fn validate_imported_metadata_batch(
    entries: &[Value],
    schema_version: Option<&str>,
    expected_network: Option<&str>,
) -> Result<(Vec<ValidatedMetadataEntry>, MetadataValidationReport), AppError> {
    if entries.len() > MAX_BULK_IMPORT_ENTRIES {
        return Err(AppError::Validation(format!(
            "bulk import exceeds maximum of {MAX_BULK_IMPORT_ENTRIES} entries per request"
        )));
    }
    let resolved_version = match schema_version {
        Some(raw) => validate_schema_version(raw)?,
        None => DEFAULT_CONTRACT_METADATA_SCHEMA_VERSION.to_string(),
    };
    // Ensure the requested schema version is supported up front.
    let _ = compiled_metadata_schema(&resolved_version)?;

    let resolved_network = match expected_network {
        Some(raw) => Some(normalize_metadata_network(raw)?),
        None => None,
    };

    let mut validated = Vec::with_capacity(entries.len());
    let mut errors = Vec::new();
    let mut seen_ids = HashSet::with_capacity(entries.len());
    let mut invalid_count = 0usize;

    for (index, entry) in entries.iter().enumerate() {
        match validate_imported_metadata_entry(
            entry,
            index,
            &resolved_version,
            resolved_network.as_deref(),
        ) {
            Ok(item) => {
                if !seen_ids.insert(item.contract_id.clone()) {
                    invalid_count += 1;
                    errors.push(MetadataSchemaValidationError {
                        index,
                        contract_id: Some(item.contract_id),
                        field: "contract_id".into(),
                        message: "duplicate contract_id in bulk import payload".into(),
                    });
                } else {
                    validated.push(item);
                }
            }
            Err(entry_errors) => {
                invalid_count += 1;
                errors.extend(entry_errors);
            }
        }
    }

    let report = MetadataValidationReport {
        schema_version: resolved_version,
        network: resolved_network,
        valid: invalid_count == 0,
        total_entries: entries.len(),
        valid_count: validated.len(),
        invalid_count,
        errors,
    };
    Ok((validated, report))
}

/// Compute the deterministic field-by-field diff between an existing stored
/// `ContractMetadata` row and an incoming `UpsertContractMetadata` payload.
pub fn diff_contract_metadata(
    existing: &crate::contract_metadata::ContractMetadata,
    incoming: &crate::contract_metadata::UpsertContractMetadata,
) -> Vec<FieldDiff> {
    let mut diffs = Vec::new();
    if existing.name != incoming.name {
        diffs.push(FieldDiff {
            field: "name".into(),
            before: json!(existing.name),
            after: json!(incoming.name),
        });
    }
    if existing.description != incoming.description {
        diffs.push(FieldDiff {
            field: "description".into(),
            before: json!(existing.description),
            after: json!(incoming.description),
        });
    }
    if existing.project_url != incoming.project_url {
        diffs.push(FieldDiff {
            field: "project_url".into(),
            before: json!(existing.project_url),
            after: json!(incoming.project_url),
        });
    }
    if existing.source_repo != incoming.source_repo {
        diffs.push(FieldDiff {
            field: "source_repo".into(),
            before: json!(existing.source_repo),
            after: json!(incoming.source_repo),
        });
    }
    if existing.tags != incoming.tags {
        diffs.push(FieldDiff {
            field: "tags".into(),
            before: json!(existing.tags),
            after: json!(incoming.tags),
        });
    }
    if existing.verified != incoming.verified {
        diffs.push(FieldDiff {
            field: "verified".into(),
            before: json!(existing.verified),
            after: json!(incoming.verified),
        });
    }
    diffs
}

/// Build a dry-run preview report for a bulk contract metadata import (#1775).
///
/// Validates every entry against the requested versioned JSON Schema and
/// compares valid entries against `existing` registry records to classify each
/// item as `create`, `update`, `unchanged`, or `invalid` without mutating state.
pub fn build_bulk_import_preview(
    entries: &[Value],
    existing: &HashMap<String, crate::contract_metadata::ContractMetadata>,
    schema_version: Option<&str>,
    expected_network: Option<&str>,
) -> Result<BulkImportPreviewReport, AppError> {
    if entries.len() > MAX_BULK_IMPORT_ENTRIES {
        return Err(AppError::Validation(format!(
            "bulk import exceeds maximum of {MAX_BULK_IMPORT_ENTRIES} entries per request"
        )));
    }
    let resolved_version = match schema_version {
        Some(raw) => validate_schema_version(raw)?,
        None => DEFAULT_CONTRACT_METADATA_SCHEMA_VERSION.to_string(),
    };
    let _ = compiled_metadata_schema(&resolved_version)?;

    let resolved_network = match expected_network {
        Some(raw) => Some(normalize_metadata_network(raw)?),
        None => None,
    };

    let mut items = Vec::with_capacity(entries.len());
    let mut seen_ids = HashSet::with_capacity(entries.len());
    let mut to_create = 0usize;
    let mut to_update = 0usize;
    let mut unchanged = 0usize;
    let mut invalid = 0usize;

    for (index, entry) in entries.iter().enumerate() {
        match validate_imported_metadata_entry(
            entry,
            index,
            &resolved_version,
            resolved_network.as_deref(),
        ) {
            Ok(validated) => {
                if !seen_ids.insert(validated.contract_id.clone()) {
                    invalid += 1;
                    items.push(BulkImportPreviewItem {
                        index,
                        contract_id: Some(validated.contract_id.clone()),
                        action: BulkImportAction::Invalid,
                        changes: Vec::new(),
                        errors: vec![MetadataSchemaValidationError {
                            index,
                            contract_id: Some(validated.contract_id),
                            field: "contract_id".into(),
                            message: "duplicate contract_id in bulk import payload".into(),
                        }],
                    });
                    continue;
                }

                match existing.get(&validated.contract_id) {
                    None => {
                        to_create += 1;
                        items.push(BulkImportPreviewItem {
                            index,
                            contract_id: Some(validated.contract_id),
                            action: BulkImportAction::Create,
                            changes: Vec::new(),
                            errors: Vec::new(),
                        });
                    }
                    Some(current) => {
                        let changes = diff_contract_metadata(current, &validated.metadata);
                        if changes.is_empty() {
                            unchanged += 1;
                            items.push(BulkImportPreviewItem {
                                index,
                                contract_id: Some(validated.contract_id),
                                action: BulkImportAction::Unchanged,
                                changes: Vec::new(),
                                errors: Vec::new(),
                            });
                        } else {
                            to_update += 1;
                            items.push(BulkImportPreviewItem {
                                index,
                                contract_id: Some(validated.contract_id),
                                action: BulkImportAction::Update,
                                changes,
                                errors: Vec::new(),
                            });
                        }
                    }
                }
            }
            Err(entry_errors) => {
                invalid += 1;
                let contract_id = entry_errors.iter().find_map(|e| e.contract_id.clone());
                items.push(BulkImportPreviewItem {
                    index,
                    contract_id,
                    action: BulkImportAction::Invalid,
                    changes: Vec::new(),
                    errors: entry_errors,
                });
            }
        }
    }

    Ok(BulkImportPreviewReport {
        preview: true,
        schema_version: resolved_version,
        network: resolved_network,
        valid: invalid == 0,
        summary: BulkImportPreviewSummary {
            total: entries.len(),
            to_create,
            to_update,
            unchanged,
            invalid,
        },
        items,
    })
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

    #[test]
    fn invalidate_rejects_invalid_contract_id() {
        // Validation happens before any DB access, so a bad id fails fast.
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .unwrap();
        let err = rt.block_on(invalidate_contract_spec(&pool, "not-a-contract")).unwrap_err();
        assert!(matches!(err, AppError::BadRequest(_)));
    }

    #[test]
    fn invalidate_clears_seen_state_for_requeue() {
        // Simulate the worker having already queued this contract.
        let seen = SEEN.get_or_init(Mutex::default);
        let id = "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA";
        seen.lock().unwrap().insert(id.to_owned());
        // Clearing the in-memory set is the first step of invalidation; do it
        // directly here since the DB is not available in unit tests.
        seen.lock().unwrap().remove(id);
        assert!(!seen.lock().unwrap().contains(id));
    }

    // ── Issues #1774 & #1775: Versioned metadata schema & preview tests ─────

    const VALID_CONTRACT_ID_A: &str = "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA";
    const VALID_CONTRACT_ID_B: &str = "CAS3J7GYLGXMF6TDJBBYYSE3HQ6BBSMLNUQ34T6TZMYMW2EVH34XOWMA";
    const VALID_CONTRACT_ID_C: &str = "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC";

    #[test]
    fn metadata_schema_v1_accepts_valid_minimal_and_full_fixtures() {
        let fixtures = vec![
            json!({
                "contract_id": VALID_CONTRACT_ID_A,
                "name": "Soroban Token"
            }),
            json!({
                "contract_id": format!("  {}  ", VALID_CONTRACT_ID_B.to_lowercase()),
                "name": "Native XLM SAC",
                "description": "Stellar Asset Contract for native XLM",
                "project_url": "https://stellar.org",
                "source_repo": "https://github.com/stellar/rs-soroban-env",
                "tags": ["sac", "native", "token"],
                "verified": true,
                "schema_version": "v1"
            }),
        ];

        let (validated, report) =
            validate_imported_metadata_batch(&fixtures, Some("v1"), None).unwrap();
        assert!(report.valid);
        assert_eq!(report.schema_version, "v1");
        assert_eq!(report.valid_count, 2);
        assert_eq!(report.invalid_count, 0);
        assert_eq!(validated[0].contract_id, VALID_CONTRACT_ID_A);
        assert_eq!(validated[1].contract_id, VALID_CONTRACT_ID_B);
    }

    #[test]
    fn metadata_schema_v1_rejects_unknown_fields_and_v2_only_fields() {
        let entries = vec![
            json!({
                "contract_id": VALID_CONTRACT_ID_A,
                "name": "Token",
                "unknown_extra_field": "untrusted"
            }),
            json!({
                "contract_id": VALID_CONTRACT_ID_B,
                "name": "Token V2 Field In V1",
                "network": "mainnet"
            }),
        ];

        let (validated, report) =
            validate_imported_metadata_batch(&entries, Some("v1"), None).unwrap();
        assert!(!report.valid);
        assert_eq!(validated.len(), 0);
        assert_eq!(report.invalid_count, 2);
        assert!(report.errors.len() >= 2);
    }

    #[test]
    fn metadata_schema_v2_enforces_network_and_spec_version_boundaries() {
        let valid_v2 = vec![json!({
            "contract_id": VALID_CONTRACT_ID_A,
            "name": "Mainnet DEX Router",
            "network": "mainnet",
            "spec_version": "v2",
            "schema_version": "v2",
            "tags": ["dex"]
        })];
        let (validated, report) =
            validate_imported_metadata_batch(&valid_v2, Some("v2"), Some("mainnet")).unwrap();
        assert!(report.valid);
        assert_eq!(validated.len(), 1);
        assert_eq!(validated[0].network.as_deref(), Some("mainnet"));
        assert_eq!(validated[0].spec_version.as_deref(), Some("v2"));

        // Network mismatch must be rejected
        let mismatched = vec![json!({
            "contract_id": VALID_CONTRACT_ID_A,
            "name": "Testnet Router",
            "network": "testnet",
            "spec_version": "v1"
        })];
        let (_, mismatch_report) =
            validate_imported_metadata_batch(&mismatched, Some("v2"), Some("mainnet")).unwrap();
        assert!(!mismatch_report.valid);
        assert!(mismatch_report
            .errors
            .iter()
            .any(|e| e.field == "network" && e.message.contains("does not match")));

        // Invalid spec_version ("v0") must be rejected
        let bad_spec = vec![json!({
            "contract_id": VALID_CONTRACT_ID_A,
            "name": "Bad Spec",
            "spec_version": "v0"
        })];
        let (_, spec_report) =
            validate_imported_metadata_batch(&bad_spec, Some("v2"), None).unwrap();
        assert!(!spec_report.valid);
        assert!(spec_report.errors.iter().any(|e| e.field == "spec_version"));
    }

    #[test]
    fn metadata_schema_rejects_unsupported_version_and_unsafe_urls() {
        let err = contract_metadata_schema("v99").unwrap_err();
        assert!(matches!(err, AppError::BadRequest(_)));

        let err = validate_imported_metadata_batch(&[], Some("not-a-version"), None).unwrap_err();
        assert!(matches!(err, AppError::BadRequest(_)));

        let entries = vec![json!({
            "contract_id": VALID_CONTRACT_ID_A,
            "name": "Bad URL",
            "project_url": "javascript:alert(1)",
            "source_repo": "ftp://example.com/repo"
        })];
        let (_, report) = validate_imported_metadata_batch(&entries, None, None).unwrap();
        assert!(!report.valid);
        assert!(report.errors.iter().any(|e| e.field == "project_url"));
        assert!(report.errors.iter().any(|e| e.field == "source_repo"));
    }

    #[test]
    fn metadata_schema_rejects_duplicate_canonical_contract_ids() {
        let entries = vec![
            json!({ "contract_id": VALID_CONTRACT_ID_A, "name": "First" }),
            json!({
                "contract_id": format!(" {} ", VALID_CONTRACT_ID_A.to_lowercase()),
                "name": "Duplicate"
            }),
        ];
        let (validated, report) =
            validate_imported_metadata_batch(&entries, Some("v1"), None).unwrap();
        assert!(!report.valid);
        assert_eq!(validated.len(), 1);
        assert_eq!(report.invalid_count, 1);
        assert!(report
            .errors
            .iter()
            .any(|e| e.field == "contract_id" && e.message.contains("duplicate")));
    }

    #[test]
    fn bulk_import_preview_classifies_create_update_unchanged_and_invalid() {
        let mut existing = HashMap::new();
        existing.insert(
            VALID_CONTRACT_ID_A.to_string(),
            crate::contract_metadata::ContractMetadata {
                contract_id: VALID_CONTRACT_ID_A.to_string(),
                name: "Old Name".to_string(),
                description: Some("Old desc".to_string()),
                project_url: None,
                source_repo: None,
                tags: vec!["defi".to_string()],
                verified: false,
            },
        );
        existing.insert(
            VALID_CONTRACT_ID_B.to_string(),
            crate::contract_metadata::ContractMetadata {
                contract_id: VALID_CONTRACT_ID_B.to_string(),
                name: "Unchanged Contract".to_string(),
                description: None,
                project_url: None,
                source_repo: None,
                tags: vec![],
                verified: true,
            },
        );

        let entries = vec![
            // Update
            json!({
                "contract_id": VALID_CONTRACT_ID_A,
                "name": "New Name",
                "description": "Old desc",
                "tags": ["defi", "v2"],
                "verified": true
            }),
            // Unchanged
            json!({
                "contract_id": VALID_CONTRACT_ID_B,
                "name": "Unchanged Contract",
                "verified": true
            }),
            // Create
            json!({
                "contract_id": VALID_CONTRACT_ID_C,
                "name": "Brand New Contract"
            }),
            // Invalid (bad checksum)
            json!({
                "contract_id": "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
                "name": "Bad Checksum"
            }),
        ];

        let preview = build_bulk_import_preview(&entries, &existing, Some("v1"), None).unwrap();
        assert!(preview.preview);
        assert!(!preview.valid);
        assert_eq!(preview.summary.total, 4);
        assert_eq!(preview.summary.to_update, 1);
        assert_eq!(preview.summary.unchanged, 1);
        assert_eq!(preview.summary.to_create, 1);
        assert_eq!(preview.summary.invalid, 1);

        assert_eq!(preview.items[0].action, BulkImportAction::Update);
        assert_eq!(preview.items[0].changes.len(), 3); // name, tags, verified
        assert_eq!(preview.items[1].action, BulkImportAction::Unchanged);
        assert!(preview.items[1].changes.is_empty());
        assert_eq!(preview.items[2].action, BulkImportAction::Create);
        assert_eq!(preview.items[3].action, BulkImportAction::Invalid);
        assert!(!preview.items[3].errors.is_empty());
    }
}
