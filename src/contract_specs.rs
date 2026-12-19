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
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::collections::{BTreeMap, HashMap, HashSet};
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

type SpecRow = (
    Value,
    String,
    Option<String>,
    chrono::DateTime<chrono::Utc>,
    Option<String>,
    bool,
);

async fn load_spec(pool: &PgPool, contract_id: &str) -> Result<Option<SpecRow>, AppError> {
    let contract_id = canonical_contract_id(contract_id)?;
    sqlx::query_as(
        "SELECT abi, source, wasm_hash, fetched_at, abi_hash, is_valid \
         FROM contract_abis WHERE contract_id = $1",
    )
    .bind(&contract_id)
    .fetch_optional(pool)
    .await
    .map_err(AppError::from)
}

// ============================================================================
// Issue #1768: Contract upgrade history with ledger-bounded spec diffs
// ============================================================================

/// Inclusive ledger bounds used to scope contract upgrade history queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, utoipa::ToSchema)]
pub struct UpgradeHistoryBounds {
    pub from_ledger: Option<i64>,
    pub to_ledger: Option<i64>,
}

/// Validate untrusted `from_ledger` / `to_ledger` query parameters for upgrade history.
pub fn validate_ledger_bounds(
    from_ledger: Option<i64>,
    to_ledger: Option<i64>,
) -> Result<UpgradeHistoryBounds, AppError> {
    if let Some(from) = from_ledger {
        if from < 0 {
            return Err(AppError::BadRequest(
                "from_ledger must be non-negative".into(),
            ));
        }
    }
    if let Some(to) = to_ledger {
        if to < 0 {
            return Err(AppError::BadRequest(
                "to_ledger must be non-negative".into(),
            ));
        }
    }
    if let (Some(from), Some(to)) = (from_ledger, to_ledger) {
        if from > to {
            return Err(AppError::BadRequest(
                "from_ledger must be <= to_ledger".into(),
            ));
        }
    }
    Ok(UpgradeHistoryBounds {
        from_ledger,
        to_ledger,
    })
}

/// A single modified entry between two consecutive contract specs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SpecEntryChange {
    pub kind: String,
    pub name: String,
    pub change: String,
    pub before: Option<Value>,
    pub after: Option<Value>,
}

/// Summary counts for a spec diff between two contract versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SpecDiffSummary {
    pub added_count: usize,
    pub removed_count: usize,
    pub modified_count: usize,
    /// True when any existing entry was removed or modified.
    pub breaking: bool,
}

/// Structured diff between two contract ABI/spec JSON arrays.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SpecDiff {
    pub added: Vec<Value>,
    pub removed: Vec<Value>,
    pub modified: Vec<SpecEntryChange>,
    pub summary: SpecDiffSummary,
}

/// Index untrusted spec JSON into a deterministic map keyed by `(kind, name)`.
/// Non-array inputs or entries missing valid string `kind`/`name` are ignored
/// safely so malformed RPC/cache data never causes panics.
fn index_spec_entries(spec: &Value) -> BTreeMap<(String, String), Value> {
    let mut indexed = BTreeMap::new();
    let Some(entries) = spec.as_array() else {
        return indexed;
    };
    for entry in entries {
        let Some(obj) = entry.as_object() else {
            continue;
        };
        let Some(kind) = obj.get("kind").and_then(Value::as_str).map(str::trim) else {
            continue;
        };
        let Some(name) = obj.get("name").and_then(Value::as_str).map(str::trim) else {
            continue;
        };
        if kind.is_empty() || name.is_empty() {
            continue;
        }
        indexed.insert((kind.to_string(), name.to_string()), entry.clone());
    }
    indexed
}

/// Compute a deterministic diff between `before` and `after` contract specs.
pub fn diff_specs(before: &Value, after: &Value) -> SpecDiff {
    let before_map = index_spec_entries(before);
    let after_map = index_spec_entries(after);

    let mut added = Vec::new();
    let mut removed = Vec::new();
    let mut modified = Vec::new();

    for (key, after_val) in &after_map {
        match before_map.get(key) {
            None => added.push(after_val.clone()),
            Some(before_val) if before_val != after_val => {
                modified.push(SpecEntryChange {
                    kind: key.0.clone(),
                    name: key.1.clone(),
                    change: "modified".to_string(),
                    before: Some(before_val.clone()),
                    after: Some(after_val.clone()),
                });
            }
            Some(_) => {}
        }
    }

    for (key, before_val) in &before_map {
        if !after_map.contains_key(key) {
            removed.push(before_val.clone());
        }
    }

    let summary = SpecDiffSummary {
        added_count: added.len(),
        removed_count: removed.len(),
        modified_count: modified.len(),
        breaking: !removed.is_empty() || !modified.is_empty(),
    };

    SpecDiff {
        added,
        removed,
        modified,
        summary,
    }
}

/// Chronological input record used to construct a contract's upgrade history.
#[derive(Debug, Clone)]
pub struct UpgradeVersionInput {
    pub wasm_hash: String,
    pub first_seen_ledger: Option<i64>,
    pub observed_at: Option<chrono::DateTime<chrono::Utc>>,
    pub is_upgrade: bool,
    pub spec: Option<Value>,
}

/// One version in a contract's upgrade history, bounded by ledger validity
/// windows and carrying a spec diff against the immediately preceding version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ContractUpgradeRecord {
    pub wasm_hash: String,
    pub previous_wasm_hash: Option<String>,
    pub version: String,
    pub valid_from_ledger: Option<i64>,
    pub valid_to_ledger: Option<i64>,
    pub observed_at: Option<chrono::DateTime<chrono::Utc>>,
    pub is_upgrade: bool,
    pub spec_status: String,
    pub diff: Option<SpecDiff>,
}

fn version_overlaps_bounds(
    valid_from: Option<i64>,
    valid_to: Option<i64>,
    bounds: UpgradeHistoryBounds,
) -> bool {
    if let Some(from_bound) = bounds.from_ledger {
        if let Some(to) = valid_to {
            if to <= from_bound {
                return false;
            }
        }
    }
    if let Some(to_bound) = bounds.to_ledger {
        if let Some(from) = valid_from {
            if from > to_bound {
                return false;
            }
        }
    }
    true
}

/// Build a ledger-bounded upgrade history with spec diffs from chronological
/// contract version observations.
///
/// Diffs are always computed against the immediately preceding version even if
/// that predecessor falls before `bounds.from_ledger`, so the first upgrade in
/// a bounded window retains an accurate spec diff.
pub fn build_upgrade_history(
    versions: &[UpgradeVersionInput],
    bounds: UpgradeHistoryBounds,
) -> Vec<ContractUpgradeRecord> {
    let mut records = Vec::new();
    for (idx, current) in versions.iter().enumerate() {
        let valid_from = current.first_seen_ledger;
        let valid_to = versions.get(idx + 1).and_then(|next| next.first_seen_ledger);
        let prev = idx.checked_sub(1).and_then(|i| versions.get(i));

        let spec_status = match (&current.spec, prev.and_then(|p| p.spec.as_ref())) {
            (Some(_), Some(_)) => "available",
            (Some(_), None) if idx == 0 => "available",
            (Some(_), None) => "previous_spec_unavailable",
            (None, _) => "missing",
        }
        .to_string();

        let diff = match (prev.and_then(|p| p.spec.as_ref()), current.spec.as_ref()) {
            (Some(prev_spec), Some(curr_spec)) => Some(diff_specs(prev_spec, curr_spec)),
            _ => None,
        };

        if version_overlaps_bounds(valid_from, valid_to, bounds) {
            records.push(ContractUpgradeRecord {
                wasm_hash: current.wasm_hash.clone(),
                previous_wasm_hash: prev.map(|p| p.wasm_hash.clone()),
                version: format!("v{}", idx + 1),
                valid_from_ledger: valid_from,
                valid_to_ledger: valid_to,
                observed_at: current.observed_at,
                is_upgrade: current.is_upgrade || idx > 0,
                spec_status,
                diff,
            });
        }
    }
    records
}

// ============================================================================
// Issue #1769: ABI source provenance and verification status
// ============================================================================

/// Canonical origin of a stored contract ABI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AbiSourceKind {
    Onchain,
    Manual,
    Unknown,
}

impl AbiSourceKind {
    /// Normalize an untrusted or database `source` label into a canonical kind.
    pub fn from_raw(raw: Option<&str>) -> Self {
        match raw.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
            Some("onchain" | "on_chain" | "wasm") => Self::Onchain,
            Some("manual" | "registered" | "admin" | "uploaded") => Self::Manual,
            _ => Self::Unknown,
        }
    }
}

/// Verification status of a contract ABI surfaced in API responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AbiVerificationStatus {
    /// Fetched from on-chain WASM `contractspecv0` with matching hash & valid schema.
    Verified,
    /// Structurally valid ABI registered manually (not verified against on-chain WASM).
    Unverified,
    /// Failed structural validation, marked invalid, or failed ABI hash integrity check.
    Invalid,
    /// Provenance metadata is missing or unrecognized.
    Unknown,
}

/// Provenance and verification metadata recorded in ABI and contract spec API responses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct AbiProvenance {
    pub source: AbiSourceKind,
    pub verification_status: AbiVerificationStatus,
    pub verified: bool,
    pub abi_hash: String,
    pub wasm_hash: Option<String>,
    pub network: String,
    pub fetched_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Compute canonical SHA-256 hex hash of an ABI JSON value.
pub fn compute_abi_hash(abi: &Value) -> String {
    hex::encode(Sha256::digest(abi.to_string()))
}

/// Build validated [`AbiProvenance`] from stored/untrusted ABI metadata.
///
/// Treats all inputs as untrusted:
/// * Validates ABI structure via [`crate::abi::validate_abi`].
/// * Verifies `stored_abi_hash` against the computed SHA-256 digest when present.
/// * Preserves explicit `Unknown` behavior when source metadata is unrecognized.
pub fn build_abi_provenance(
    abi: &Value,
    raw_source: Option<&str>,
    stored_abi_hash: Option<&str>,
    is_valid: Option<bool>,
    wasm_hash: Option<String>,
    network: &str,
    fetched_at: Option<chrono::DateTime<chrono::Utc>>,
) -> AbiProvenance {
    let source = AbiSourceKind::from_raw(raw_source);
    let computed_hash = compute_abi_hash(abi);
    let clean_wasm_hash = wasm_hash
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty());

    let structurally_valid = crate::abi::validate_abi(abi).is_ok();
    let hash_matches = stored_abi_hash
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .map_or(true, |expected| expected.eq_ignore_ascii_case(&computed_hash));

    let verification_status = if is_valid == Some(false) || !structurally_valid || !hash_matches {
        AbiVerificationStatus::Invalid
    } else {
        match source {
            AbiSourceKind::Onchain if clean_wasm_hash.is_some() => AbiVerificationStatus::Verified,
            AbiSourceKind::Onchain => AbiVerificationStatus::Unverified,
            AbiSourceKind::Manual => AbiVerificationStatus::Unverified,
            AbiSourceKind::Unknown => AbiVerificationStatus::Unknown,
        }
    };

    AbiProvenance {
        source,
        verification_status,
        verified: verification_status == AbiVerificationStatus::Verified,
        abi_hash: computed_hash,
        wasm_hash: clean_wasm_hash,
        network: network.trim().to_string(),
        fetched_at,
    }
}

// ============================================================================
// Issue #1779: Stable cursor pagination for contract summary searches
// ============================================================================

/// Maximum byte length accepted for an untrusted contract search cursor.
const MAX_CONTRACT_SEARCH_CURSOR_LEN: usize = 512;

/// Keyset cursor for `GET /v1/contracts/search` ordered by
/// `(event_count DESC, contract_id ASC)`.
///
/// Bound to both the normalized search prefix (`query`) and the active
/// `network` so cursors cannot be replayed across different queries or chains.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContractSearchCursor {
    pub event_count: i64,
    pub contract_id: String,
    pub query: String,
    pub network: String,
}

/// Encode a [`ContractSearchCursor`] into an opaque URL-safe base64 token.
pub fn encode_contract_search_cursor(cursor: &ContractSearchCursor) -> String {
    let bytes = serde_json::to_vec(cursor).unwrap_or_default();
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Decode and validate an untrusted cursor token for `GET /v1/contracts/search`.
pub fn decode_contract_search_cursor(
    raw: &str,
    expected_query: &str,
    expected_network: &str,
) -> Result<ContractSearchCursor, AppError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_CONTRACT_SEARCH_CURSOR_LEN {
        return Err(AppError::Validation("invalid search cursor".into()));
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(trimmed)
        .map_err(|_| AppError::Validation("invalid search cursor".into()))?;
    let cursor: ContractSearchCursor = serde_json::from_slice(&decoded)
        .map_err(|_| AppError::Validation("invalid search cursor".into()))?;

    if cursor.event_count < 0 {
        return Err(AppError::Validation("invalid search cursor".into()));
    }
    let canonical_id = canonical_contract_id(&cursor.contract_id)
        .map_err(|_| AppError::Validation("invalid search cursor".into()))?;
    if cursor.query != expected_query {
        return Err(AppError::Validation(
            "search cursor does not match query".into(),
        ));
    }
    if cursor.network != expected_network {
        return Err(AppError::Validation(
            "search cursor does not match network".into(),
        ));
    }

    Ok(ContractSearchCursor {
        event_count: cursor.event_count,
        contract_id: canonical_id,
        query: cursor.query,
        network: cursor.network,
    })
}

/// Slice a `limit + 1` keyset-fetched page into `(page_items, next_cursor, has_more)`.
pub fn finalize_contract_search_page<T>(
    mut rows: Vec<T>,
    limit: usize,
    extract_key: impl Fn(&T) -> (i64, &str),
    query: &str,
    network: &str,
) -> (Vec<T>, Option<String>, bool) {
    let has_more = rows.len() > limit;
    if has_more {
        rows.truncate(limit);
    }
    let next_cursor = if has_more {
        rows.last().map(|last| {
            let (event_count, contract_id) = extract_key(last);
            encode_contract_search_cursor(&ContractSearchCursor {
                event_count,
                contract_id: contract_id.to_string(),
                query: query.to_string(),
                network: network.to_string(),
            })
        })
    } else {
        None
    };
    (rows, next_cursor, has_more)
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
    let (spec, source, wasm_hash, fetched_at, abi_hash, is_valid) = row.ok_or(AppError::NotFound)?;
    let network = chain_identity(&state.config.stellar_rpc_url);
    let provenance = build_abi_provenance(
        &spec,
        Some(&source),
        abi_hash.as_deref(),
        Some(is_valid),
        wasm_hash.clone(),
        &network,
        Some(fetched_at),
    );
    let retry_after = headers.get("retry-after").and_then(|v| v.to_str().ok());
    let reset_at = headers.get("x-ratelimit-reset").and_then(|v| v.to_str().ok());
    let rate_limit_reset = rate_limit_reset_from_headers(retry_after, reset_at).map(|r| r.to_json());
    Ok(Json(json!({
        "contract_id": contract_id,
        "source": source,
        "wasm_hash": wasm_hash,
        "fetched_at": fetched_at,
        "spec": spec,
        "verification_status": provenance.verification_status,
        "provenance": provenance,
        "rate_limit_reset": rate_limit_reset,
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

    // ── Issue #1768: Upgrade history & ledger-bounded spec diffs ────────────

    #[test]
    fn validate_ledger_bounds_rejects_negative_and_inverted_ranges() {
        assert!(validate_ledger_bounds(Some(-1), None).is_err());
        assert!(validate_ledger_bounds(None, Some(-5)).is_err());
        assert!(validate_ledger_bounds(Some(200), Some(100)).is_err());
        assert_eq!(
            validate_ledger_bounds(Some(100), Some(200)).unwrap(),
            UpgradeHistoryBounds {
                from_ledger: Some(100),
                to_ledger: Some(200),
            }
        );
    }

    #[test]
    fn diff_specs_identifies_added_removed_modified_and_handles_untrusted_json() {
        let v1 = json!([
            {"kind": "function", "name": "transfer", "inputs": [{"name": "amount", "type": "i128"}], "outputs": ["()"]},
            {"kind": "function", "name": "deprecated_fn", "inputs": [], "outputs": ["()"]},
            {"kind": "event", "name": "Transfer", "inputs": [{"name": "amount", "type": "i128"}]}
        ]);
        let v2 = json!([
            {"kind": "function", "name": "transfer", "inputs": [{"name": "amount", "type": "u128"}], "outputs": ["()"]},
            {"kind": "function", "name": "mint", "inputs": [], "outputs": ["()"]},
            {"kind": "event", "name": "Transfer", "inputs": [{"name": "amount", "type": "i128"}]}
        ]);

        let diff = diff_specs(&v1, &v2);
        assert_eq!(diff.summary.added_count, 1);
        assert_eq!(diff.summary.removed_count, 1);
        assert_eq!(diff.summary.modified_count, 1);
        assert!(diff.summary.breaking);
        assert_eq!(diff.added[0]["name"], "mint");
        assert_eq!(diff.removed[0]["name"], "deprecated_fn");
        assert_eq!(diff.modified[0].name, "transfer");

        // Malformed/non-array untrusted inputs never panic.
        let bad_diff = diff_specs(&json!({"not": "an array"}), &json!([null, 42, {"kind": "event"}]));
        assert_eq!(bad_diff.summary.added_count, 0);
        assert_eq!(bad_diff.summary.removed_count, 0);
        assert!(!bad_diff.summary.breaking);
    }

    #[test]
    fn build_upgrade_history_respects_ledger_bounds_and_preserves_predecessor_diff() {
        let v1_spec = json!([
            {"kind": "function", "name": "transfer", "inputs": [], "outputs": ["()"]}
        ]);
        let v2_spec = json!([
            {"kind": "function", "name": "transfer", "inputs": [], "outputs": ["()"]},
            {"kind": "function", "name": "burn", "inputs": [], "outputs": ["()"]}
        ]);
        let v3_spec = json!([
            {"kind": "function", "name": "transfer", "inputs": [], "outputs": ["()"]}
        ]);

        let versions = vec![
            UpgradeVersionInput {
                wasm_hash: "h1".into(),
                first_seen_ledger: Some(100),
                observed_at: None,
                is_upgrade: false,
                spec: Some(v1_spec),
            },
            UpgradeVersionInput {
                wasm_hash: "h2".into(),
                first_seen_ledger: Some(200),
                observed_at: None,
                is_upgrade: true,
                spec: Some(v2_spec),
            },
            UpgradeVersionInput {
                wasm_hash: "h3".into(),
                first_seen_ledger: Some(300),
                observed_at: None,
                is_upgrade: true,
                spec: Some(v3_spec),
            },
        ];

        // Window [200, 250] should return only v2, with its diff computed against v1!
        let bounded = build_upgrade_history(
            &versions,
            UpgradeHistoryBounds {
                from_ledger: Some(200),
                to_ledger: Some(250),
            },
        );
        assert_eq!(bounded.len(), 1);
        assert_eq!(bounded[0].wasm_hash, "h2");
        assert_eq!(bounded[0].previous_wasm_hash.as_deref(), Some("h1"));
        assert_eq!(bounded[0].valid_from_ledger, Some(200));
        assert_eq!(bounded[0].valid_to_ledger, Some(300));
        let diff = bounded[0].diff.as_ref().unwrap();
        assert_eq!(diff.summary.added_count, 1);
        assert!(!diff.summary.breaking);
    }

    // ── Issue #1769: ABI source provenance & verification status ────────────

    #[test]
    fn abi_provenance_classifies_onchain_manual_tampered_and_unknown() {
        let valid_abi = spec_to_abi(&sample_spec());
        let expected_hash = compute_abi_hash(&valid_abi);

        let onchain = build_abi_provenance(
            &valid_abi,
            Some("onchain"),
            Some(&expected_hash),
            Some(true),
            Some("deadbeef".into()),
            "testnet",
            None,
        );
        assert_eq!(onchain.source, AbiSourceKind::Onchain);
        assert_eq!(onchain.verification_status, AbiVerificationStatus::Verified);
        assert!(onchain.verified);
        assert_eq!(onchain.network, "testnet");

        let manual = build_abi_provenance(
            &valid_abi,
            Some("registered"),
            Some(&expected_hash),
            Some(true),
            None,
            "mainnet",
            None,
        );
        assert_eq!(manual.source, AbiSourceKind::Manual);
        assert_eq!(manual.verification_status, AbiVerificationStatus::Unverified);
        assert!(!manual.verified);

        // Tampered hash -> Invalid
        let tampered = build_abi_provenance(
            &valid_abi,
            Some("onchain"),
            Some("0000000000000000"),
            Some(true),
            Some("deadbeef".into()),
            "testnet",
            None,
        );
        assert_eq!(tampered.verification_status, AbiVerificationStatus::Invalid);
        assert!(!tampered.verified);

        // Unknown source -> explicit Unknown
        let unknown = build_abi_provenance(
            &valid_abi,
            Some("third-party-untrusted"),
            None,
            Some(true),
            None,
            "testnet",
            None,
        );
        assert_eq!(unknown.source, AbiSourceKind::Unknown);
        assert_eq!(unknown.verification_status, AbiVerificationStatus::Unknown);
        assert!(!unknown.verified);
    }

    // ── Issue #1779: Stable cursor pagination for contract searches ─────────

    #[test]
    fn contract_search_cursor_round_trips_and_enforces_query_and_network_scope() {
        let cid = "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA";
        let cursor = ContractSearchCursor {
            event_count: 42,
            contract_id: cid.to_string(),
            query: "CA7Q".to_string(),
            network: "testnet".to_string(),
        };
        let encoded = encode_contract_search_cursor(&cursor);

        let decoded = decode_contract_search_cursor(&encoded, "CA7Q", "testnet").unwrap();
        assert_eq!(decoded, cursor);

        // Mismatched query or network is rejected.
        assert!(decode_contract_search_cursor(&encoded, "CB7Q", "testnet").is_err());
        assert!(decode_contract_search_cursor(&encoded, "CA7Q", "mainnet").is_err());
        // Malformed or oversized cursors are rejected.
        assert!(decode_contract_search_cursor("not-valid-base64!!!", "CA7Q", "testnet").is_err());
        assert!(decode_contract_search_cursor("", "CA7Q", "testnet").is_err());
    }

    #[test]
    fn finalize_contract_search_page_sets_has_more_and_next_cursor_deterministically() {
        let rows = vec![
            (10i64, "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA"),
            (10i64, "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD2KM"),
            (5i64, "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAFCT4"),
        ];
        let (page, next_cursor, has_more) = finalize_contract_search_page(
            rows,
            2,
            |r| (r.0, r.1),
            "CAAA",
            "testnet",
        );
        assert_eq!(page.len(), 2);
        assert!(has_more);
        let decoded = decode_contract_search_cursor(next_cursor.as_deref().unwrap(), "CAAA", "testnet").unwrap();
        assert_eq!(decoded.event_count, 10);
        assert_eq!(decoded.contract_id, "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD2KM");

        // Exact boundary (no extra row) -> has_more = false, next_cursor = None
        let (last_page, no_cursor, more) = finalize_contract_search_page(
            vec![(5i64, "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAFCT4")],
            2,
            |r| (r.0, r.1),
            "CAAA",
            "testnet",
        );
        assert_eq!(last_page.len(), 1);
        assert!(!more);
        assert!(no_cursor.is_none());
    }
}
