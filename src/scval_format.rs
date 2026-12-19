//! `format=native|json|xdr` rendering for ScVal event data (#1064).
//!
//! Event `event_data` (and each `topic` entry) is stored as stellar-xdr's
//! serde JSON representation. Consumers can ask for three renderings:
//!
//! - `json` (default, backward compatible): the raw stellar-xdr serde JSON
//!   as stored.
//! - `native`: a friendly JSON shape with `i128`/`u128`/`i64`/`u64` as
//!   strings and addresses as strkeys, easy to consume without knowing the
//!   XDR type tags.
//! - `xdr`: the base64-encoded XDR bytes for the value.

use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use stellar_xdr::curr::{Limits, ReadXdr, ScVal, WriteXdr};

/// Maximum JSON nesting depth accepted before an ScVal is decoded.
///
/// Decoding, native rendering and XDR encoding all recurse once per level,
/// so deeply nested `vec`/`map` input could overflow the stack (issue #1226).
pub const MAX_SCVAL_JSON_DEPTH: usize = 64;

/// Returns `true` when `value` nests deeper than [`MAX_SCVAL_JSON_DEPTH`].
/// Iterative, so it is safe to call on arbitrarily deep input.
pub fn exceeds_max_depth(value: &Value) -> bool {
    let mut stack = vec![(value, 1usize)];
    while let Some((v, depth)) = stack.pop() {
        if depth > MAX_SCVAL_JSON_DEPTH {
            return true;
        }
        match v {
            Value::Array(items) => stack.extend(items.iter().map(|i| (i, depth + 1))),
            Value::Object(map) => stack.extend(map.values().map(|i| (i, depth + 1))),
            _ => {}
        }
    }
    false
}

/// Decode a stellar-xdr serde JSON value as an `ScVal`, refusing input that
/// nests deeper than [`MAX_SCVAL_JSON_DEPTH`].
pub fn decode_scval(value: &Value) -> Option<ScVal> {
    if exceeds_max_depth(value) {
        return None;
    }
    serde_json::from_value::<ScVal>(value.clone()).ok()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ScValFormat {
    /// stellar-xdr's own serde JSON representation (current default).
    #[default]
    Json,
    /// Friendly JSON: i128/u128/i64/u64 as strings, addresses as strkeys.
    Native,
    /// Base64-encoded raw XDR bytes.
    Xdr,
}

impl std::str::FromStr for ScValFormat {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "json" => Ok(ScValFormat::Json),
            "native" => Ok(ScValFormat::Native),
            "xdr" => Ok(ScValFormat::Xdr),
            other => Err(format!(
                "invalid format '{other}': expected one of native, json, xdr"
            )),
        }
    }
}

/// Render a stored ScVal JSON value (stellar-xdr serde JSON) in the
/// requested format. Falls back to returning the value unchanged if it does
/// not parse as an `ScVal` (e.g. already-decoded/anonymized event data).
pub fn render(value: &Value, format: ScValFormat) -> Value {
    match format {
        ScValFormat::Json => value.clone(),
        ScValFormat::Native => match decode_scval(value) {
            Some(scval) => to_native(&scval),
            None => value.clone(),
        },
        ScValFormat::Xdr => match decode_scval(value) {
            Some(scval) => match scval.to_xdr_base64(Limits::none()) {
                Ok(b64) => json!(b64),
                Err(_) => value.clone(),
            },
            None => value.clone(),
        },
    }
}

/// Render `event_data.value` and every `event_data.topic` entry using the
/// requested format, leaving other fields untouched.
pub fn render_event_data(event_data: &Value, format: ScValFormat) -> Value {
    if format == ScValFormat::Json {
        return event_data.clone();
    }
    let mut out = event_data.clone();
    if let Some(obj) = out.as_object_mut() {
        if let Some(v) = obj.get("value") {
            obj.insert("value".to_string(), render(v, format));
        }
        if let Some(Value::Array(topics)) = obj.get("topic").cloned() {
            let rendered: Vec<Value> = topics.iter().map(|t| render(t, format)).collect();
            obj.insert("topic".to_string(), Value::Array(rendered));
        }
    }
    out
}

fn to_native(value: &ScVal) -> Value {
    match value {
        ScVal::Bool(v) => json!(*v),
        ScVal::Void => Value::Null,
        ScVal::U32(v) => json!(*v),
        ScVal::I32(v) => json!(*v),
        ScVal::U64(v) => json!(v.to_string()),
        ScVal::I64(v) => json!(v.to_string()),
        ScVal::Timepoint(t) => json!(t.0.to_string()),
        ScVal::Duration(d) => json!(d.0.to_string()),
        ScVal::U128(v) => json!(((v.hi as u128) << 64 | v.lo as u128).to_string()),
        ScVal::I128(v) => {
            let combined = ((v.hi as i128) << 64) | (v.lo as i128);
            json!(combined.to_string())
        }
        ScVal::U256(v) => json!(format_u256_decimal(v)),
        ScVal::I256(v) => json!(format_i256_decimal(v)),
        ScVal::Bytes(b) => json!(base64::engine::general_purpose::STANDARD.encode(b.as_slice())),
        ScVal::String(s) => json!(s.to_string()),
        ScVal::Symbol(s) => json!(s.to_string()),
        ScVal::Vec(Some(vals)) => Value::Array(vals.0.iter().map(to_native).collect()),
        ScVal::Vec(None) => Value::Array(Vec::new()),
        ScVal::Map(Some(entries)) => {
            let mut obj = serde_json::Map::new();
            for entry in entries.0.iter() {
                let key = match to_native(&entry.key) {
                    Value::String(s) => s,
                    other => other.to_string(),
                };
                obj.insert(key, to_native(&entry.val));
            }
            Value::Object(obj)
        }
        ScVal::Map(None) => Value::Object(serde_json::Map::new()),
        ScVal::Address(addr) => json!(addr.to_string()),
        other => serde_json::to_value(other).unwrap_or(Value::Null),
    }
}

/// Format four big-endian `u64` limbs (`[hi_hi, hi_lo, lo_hi, lo_lo]`) as a
/// base-10 unsigned decimal string without external bignum dependencies.
fn limbs_to_decimal(mut limbs: [u64; 4]) -> String {
    if limbs == [0, 0, 0, 0] {
        return "0".to_string();
    }
    let mut digits = Vec::with_capacity(78);
    while limbs != [0, 0, 0, 0] {
        let mut rem: u128 = 0;
        for limb in &mut limbs {
            let cur = (rem << 64) | u128::from(*limb);
            *limb = (cur / 10) as u64;
            rem = cur % 10;
        }
        digits.push(b'0' + (rem as u8));
    }
    digits.reverse();
    String::from_utf8(digits).unwrap_or_else(|_| "0".to_string())
}

/// Format an unsigned 256-bit Soroban integer (`UInt256Parts`) as an exact
/// base-10 decimal string.
pub fn format_u256_decimal(v: &stellar_xdr::curr::UInt256Parts) -> String {
    limbs_to_decimal([v.hi_hi, v.hi_lo, v.lo_hi, v.lo_lo])
}

/// Format a signed 256-bit Soroban integer (`Int256Parts`) as an exact
/// base-10 decimal string (handling two's complement negatives including MIN).
pub fn format_i256_decimal(v: &stellar_xdr::curr::Int256Parts) -> String {
    if v.hi_hi >= 0 {
        return limbs_to_decimal([v.hi_hi as u64, v.hi_lo, v.lo_hi, v.lo_lo]);
    }
    // Two's complement negation on 4 big-endian u64 limbs: bitwise NOT + 1.
    let mut limbs = [
        !(v.hi_hi as u64),
        !v.hi_lo,
        !v.lo_hi,
        !v.lo_lo,
    ];
    let mut carry = 1u128;
    for limb in limbs.iter_mut().rev() {
        let sum = u128::from(*limb) + carry;
        *limb = sum as u64;
        carry = sum >> 64;
    }
    format!("-{}", limbs_to_decimal(limbs))
}

/// Resource bounds applied when rendering untrusted Soroban `ScVal` composite
/// values for human-readable API output (Issue #1772).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompositeRenderLimits {
    /// Maximum nesting depth before composite children are explicitly truncated.
    pub max_depth: usize,
    /// Maximum elements/entries rendered per `Vec` or `Map` container.
    pub max_elements: usize,
    /// Maximum raw byte count rendered inline before hex preview truncation.
    pub max_bytes_preview: usize,
}

impl Default for CompositeRenderLimits {
    fn default() -> Self {
        Self {
            max_depth: 16,
            max_elements: 256,
            max_bytes_preview: 64,
        }
    }
}

impl CompositeRenderLimits {
    /// Clamp caller-supplied limits to safe hard upper bounds so untrusted
    /// inputs cannot exhaust stack or response memory.
    pub fn clamped(self) -> Self {
        Self {
            max_depth: self.max_depth.clamp(1, MAX_SCVAL_JSON_DEPTH),
            max_elements: self.max_elements.clamp(1, 1024),
            max_bytes_preview: self.max_bytes_preview.clamp(4, 4096),
        }
    }
}

fn format_bytes_preview(bytes: &[u8], max_preview: usize) -> (String, bool) {
    if bytes.len() <= max_preview {
        (format!("0x{}", hex::encode(bytes)), false)
    } else {
        let omitted = bytes.len() - max_preview;
        (
            format!("0x{}... (+{omitted} bytes)", hex::encode(&bytes[..max_preview])),
            true,
        )
    }
}

fn render_scval_human_inner(value: &ScVal, limits: CompositeRenderLimits, depth: usize) -> (Value, String) {
    if depth > limits.max_depth {
        let display = "<truncated: max depth exceeded>".to_string();
        let node = json!({
            "kind": "truncated",
            "reason": "max_depth_exceeded",
            "max_depth": limits.max_depth,
            "display": display,
        });
        return (node, display);
    }

    match value {
        ScVal::Bool(v) => (json!({"kind": "bool", "value": *v, "display": v.to_string()}), v.to_string()),
        ScVal::Void => (json!({"kind": "void", "value": Value::Null, "display": "()"}), "()".to_string()),
        ScVal::U32(v) => (json!({"kind": "u32", "value": *v, "display": v.to_string()}), v.to_string()),
        ScVal::I32(v) => (json!({"kind": "i32", "value": *v, "display": v.to_string()}), v.to_string()),
        ScVal::U64(v) => {
            let s = v.to_string();
            (json!({"kind": "u64", "value": s, "display": s}), s)
        }
        ScVal::I64(v) => {
            let s = v.to_string();
            (json!({"kind": "i64", "value": s, "display": s}), s)
        }
        ScVal::U128(v) => {
            let s = ((u128::from(v.hi) << 64) | u128::from(v.lo)).to_string();
            (json!({"kind": "u128", "value": s, "display": s}), s)
        }
        ScVal::I128(v) => {
            let s = ((i128::from(v.hi) << 64) | i128::from(v.lo)).to_string();
            (json!({"kind": "i128", "value": s, "display": s}), s)
        }
        ScVal::U256(v) => {
            let s = format_u256_decimal(v);
            (json!({"kind": "u256", "value": s, "display": s}), s)
        }
        ScVal::I256(v) => {
            let s = format_i256_decimal(v);
            (json!({"kind": "i256", "value": s, "display": s}), s)
        }
        ScVal::Timepoint(t) => {
            let iso = i64::try_from(t.0)
                .ok()
                .and_then(|secs| chrono::DateTime::<chrono::Utc>::from_timestamp(secs, 0))
                .map(|dt| dt.to_rfc3339());
            let display = iso.clone().unwrap_or_else(|| format!("timepoint({})", t.0));
            (
                json!({
                    "kind": "timepoint",
                    "unix_seconds": t.0.to_string(),
                    "iso8601": iso,
                    "display": display,
                }),
                display,
            )
        }
        ScVal::Duration(d) => {
            let display = format!("{}s", d.0);
            (
                json!({
                    "kind": "duration",
                    "seconds": d.0.to_string(),
                    "display": display,
                }),
                display,
            )
        }
        ScVal::Bytes(b) => {
            let (preview, truncated) = format_bytes_preview(b.as_slice(), limits.max_bytes_preview);
            let node = json!({
                "kind": "bytes",
                "byte_length": b.len(),
                "hex": preview,
                "truncated": truncated,
                "display": preview,
            });
            (node, preview)
        }
        ScVal::String(s) => {
            let text = s.to_string();
            let display = format!("{text:?}");
            (json!({"kind": "string", "value": text, "display": display}), display)
        }
        ScVal::Symbol(s) => {
            let text = s.to_string();
            (json!({"kind": "symbol", "value": text, "display": text}), text)
        }
        ScVal::Address(addr) => {
            let text = addr.to_string();
            (json!({"kind": "address", "value": text, "display": text}), text)
        }
        ScVal::Error(err) => {
            let display = format!("Error({err:?})");
            let xdr_json = serde_json::to_value(err).unwrap_or(Value::Null);
            (
                json!({
                    "kind": "error",
                    "error": xdr_json,
                    "display": display,
                }),
                display,
            )
        }
        ScVal::LedgerKeyContractInstance => {
            let display = "LedgerKey::ContractInstance".to_string();
            (json!({"kind": "ledger_key_contract_instance", "display": display}), display)
        }
        ScVal::LedgerKeyNonce(nonce) => {
            let display = format!("LedgerKey::Nonce({})", nonce.nonce);
            (
                json!({
                    "kind": "ledger_key_nonce",
                    "nonce": nonce.nonce.to_string(),
                    "display": display,
                }),
                display,
            )
        }
        ScVal::Vec(opt_vals) => {
            let slice: &[ScVal] = opt_vals.as_ref().map(|v| v.0.as_slice()).unwrap_or(&[]);
            let total = slice.len();
            let take = total.min(limits.max_elements);
            let mut items = Vec::with_capacity(take);
            let mut display_parts = Vec::with_capacity(take);
            for item in &slice[..take] {
                let (rendered, disp) = render_scval_human_inner(item, limits, depth + 1);
                items.push(rendered);
                display_parts.push(disp);
            }
            let truncated = total > take;
            if truncated {
                display_parts.push(format!("... (+{} more)", total - take));
            }
            let display = format!("[{}]", display_parts.join(", "));
            let node = json!({
                "kind": "vec",
                "total_elements": total,
                "truncated": truncated,
                "omitted_elements": total.saturating_sub(take),
                "items": items,
                "display": display,
            });
            (node, display)
        }
        ScVal::Map(opt_entries) => {
            let slice = opt_entries.as_ref().map(|m| m.0.as_slice()).unwrap_or(&[]);
            let total = slice.len();
            let take = total.min(limits.max_elements);
            let mut entries = Vec::with_capacity(take);
            let mut display_parts = Vec::with_capacity(take);
            for entry in &slice[..take] {
                let (k_val, k_disp) = render_scval_human_inner(&entry.key, limits, depth + 1);
                let (v_val, v_disp) = render_scval_human_inner(&entry.val, limits, depth + 1);
                display_parts.push(format!("{k_disp}: {v_disp}"));
                entries.push(json!({
                    "key": k_val,
                    "key_display": k_disp,
                    "value": v_val,
                    "value_display": v_disp,
                }));
            }
            let truncated = total > take;
            if truncated {
                display_parts.push(format!("... (+{} more)", total - take));
            }
            let display = format!("{{{}}}", display_parts.join(", "));
            let node = json!({
                "kind": "map",
                "total_entries": total,
                "truncated": truncated,
                "omitted_entries": total.saturating_sub(take),
                "entries": entries,
                "display": display,
            });
            (node, display)
        }
        ScVal::ContractInstance(instance) => {
            let exec_display = match &instance.executable {
                stellar_xdr::curr::ContractExecutable::Wasm(hash) => {
                    format!("wasm:{}", hex::encode(hash.0))
                }
                stellar_xdr::curr::ContractExecutable::StellarAsset => "stellar_asset".to_string(),
            };
            let storage = instance.storage.as_ref().map(|map| {
                let (rendered, _) =
                    render_scval_human_inner(&ScVal::Map(Some(map.clone())), limits, depth + 1);
                rendered
            });
            let storage_count = instance.storage.as_ref().map_or(0, |m| m.0.len());
            let display = format!("ContractInstance({exec_display}, storage_entries={storage_count})");
            let node = json!({
                "kind": "contract_instance",
                "executable": exec_display,
                "storage_entries": storage_count,
                "storage": storage,
                "display": display,
            });
            (node, display)
        }
        other => {
            let display = "<unknown scval variant>".to_string();
            let node = json!({
                "kind": "unknown",
                "variant": format!("{:?}", other.discriminant()),
                "display": display,
            });
            (node, display)
        }
    }
}

/// Render a Soroban `ScVal` (including nested composite `Vec`, `Map`,
/// `ContractInstance`, `Error`, `U256`/`I256`, etc.) into a deterministic,
/// human-readable JSON representation bounded by `limits` (Issue #1772).
pub fn render_human_readable_scval(value: &ScVal, limits: &CompositeRenderLimits) -> Value {
    let clamped = limits.clamped();
    let (node, _) = render_scval_human_inner(value, clamped, 0);
    node
}

/// Render a stored untrusted `ScVal` JSON or base64 XDR value into a
/// human-readable composite representation. Unknown or malformed inputs
/// produce an explicit `"unknown"` descriptor instead of panicking or echoing
/// raw untrusted payloads.
pub fn render_human_readable_stored(value: &Value, limits: &CompositeRenderLimits) -> Value {
    if exceeds_max_depth(value) {
        return json!({
            "kind": "truncated",
            "reason": "max_depth_exceeded",
            "max_depth": MAX_SCVAL_JSON_DEPTH,
            "display": "<truncated: max depth exceeded>",
        });
    }
    match parse_stored(value) {
        Some(scval) => render_human_readable_scval(&scval, limits),
        None => json!({
            "kind": "unknown",
            "reason": "unrecognized_scval",
            "display": "<unknown scval>",
        }),
    }
}

/// Parse a `format` query parameter, defaulting to `json` when absent so
/// existing callers keep their current behaviour.
pub fn parse_format(raw: Option<&str>) -> Result<ScValFormat, String> {
    match raw {
        None => Ok(ScValFormat::Json),
        Some(s) => s.parse(),
    }
}

/// Decode a stored topic/value entry into an `ScVal`. Events indexed from
/// RPC `getEvents` keep the base64 XDR strings the RPC returns; other paths
/// store stellar-xdr's serde JSON. Returns `None` for anything else.
pub fn parse_stored(value: &Value) -> Option<ScVal> {
    match value {
        Value::String(s) => ScVal::from_xdr_base64(s, Limits::none()).ok(),
        Value::Null => None,
        other => serde_json::from_value(other.clone()).ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn json_format_is_identity() {
        let v = json!({"i128": {"hi": 0, "lo": 42}});
        assert_eq!(render(&v, ScValFormat::Json), v);
    }

    #[test]
    fn native_renders_bool_and_void() {
        assert_eq!(render(&serde_json::to_value(ScVal::Bool(true)).unwrap(), ScValFormat::Native), json!(true));
        assert_eq!(render(&serde_json::to_value(ScVal::Void).unwrap(), ScValFormat::Native), Value::Null);
    }

    #[test]
    fn parse_format_rejects_unknown() {
        assert!(parse_format(Some("yaml")).is_err());
    }

    #[test]
    fn parse_format_defaults_to_json() {
        assert_eq!(parse_format(None).unwrap(), ScValFormat::Json);
    }

    /// Fuzz regression (#1236): non-ScVal JSON, extreme 128-bit parts and
    /// nested containers must render in every format without panicking.
    /// Regression for #1377 (fuzz_xdr_scval): deeply nested and malformed
    /// input is rejected / passed through in every format without panicking.
    #[test]
    fn fuzz_xdr_scval_regression_deep_and_malformed() {
        let deep: Value = serde_json::from_str(&format!("{}{}", "[".repeat(120), "]".repeat(120))).unwrap();
        assert!(decode_scval(&deep).is_none());
        for v in [deep, json!({"i128": {"hi": i64::MIN, "lo": 0}}), json!({"vec": null}), json!("")] {
            for f in [ScValFormat::Json, ScValFormat::Native, ScValFormat::Xdr] {
                let _ = render(&v, f);
            }
            assert_eq!(decode_scval(&v).is_some(), decode_scval(&v).is_some());
        }
    }

    #[test]
    fn render_edge_cases_never_panic() {
        let cases = [
            json!(null),
            json!(42),
            json!("not an scval"),
            json!({"unknown_tag": 1}),
            serde_json::to_value(ScVal::I128(stellar_xdr::curr::Int128Parts { hi: i64::MIN, lo: u64::MAX })).unwrap(),
            serde_json::to_value(ScVal::U128(stellar_xdr::curr::UInt128Parts { hi: u64::MAX, lo: u64::MAX })).unwrap(),
            serde_json::to_value(ScVal::Vec(None)).unwrap(),
            serde_json::to_value(ScVal::Map(None)).unwrap(),
        ];
        for v in &cases {
            for format in [ScValFormat::Json, ScValFormat::Native, ScValFormat::Xdr] {
                let _ = render(v, format);
            }
        }
    }

    #[test]
    fn native_renders_extreme_i128_and_u128() {
        let min = ScVal::I128(stellar_xdr::curr::Int128Parts { hi: i64::MIN, lo: 0 });
        let max = ScVal::U128(stellar_xdr::curr::UInt128Parts { hi: u64::MAX, lo: u64::MAX });
        assert_eq!(render(&serde_json::to_value(min).unwrap(), ScValFormat::Native), json!(i128::MIN.to_string()));
        assert_eq!(render(&serde_json::to_value(max).unwrap(), ScValFormat::Native), json!(u128::MAX.to_string()));
    }

    #[test]
    fn u256_and_i256_render_as_exact_decimals() {
        let u_zero = stellar_xdr::curr::UInt256Parts { hi_hi: 0, hi_lo: 0, lo_hi: 0, lo_lo: 0 };
        assert_eq!(format_u256_decimal(&u_zero), "0");

        let u_small = stellar_xdr::curr::UInt256Parts { hi_hi: 0, hi_lo: 0, lo_hi: 1, lo_lo: 0 };
        assert_eq!(format_u256_decimal(&u_small), "18446744073709551616");

        let i_neg_one = stellar_xdr::curr::Int256Parts {
            hi_hi: -1,
            hi_lo: u64::MAX,
            lo_hi: u64::MAX,
            lo_lo: u64::MAX,
        };
        assert_eq!(format_i256_decimal(&i_neg_one), "-1");

        let i_min = stellar_xdr::curr::Int256Parts {
            hi_hi: i64::MIN,
            hi_lo: 0,
            lo_hi: 0,
            lo_lo: 0,
        };
        assert_eq!(
            format_i256_decimal(&i_min),
            "-57896044618658097711785492504343953926634992332820282019728792003956564819968"
        );
    }

    #[test]
    fn human_readable_composite_renders_nested_vec_map_and_truncates() {
        use stellar_xdr::curr::{ScMap, ScMapEntry, ScSymbol, ScVec};

        let inner_vec = ScVal::Vec(Some(ScVec(vec![ScVal::U32(1), ScVal::U32(2), ScVal::U32(3)].try_into().unwrap())));
        let map = ScVal::Map(Some(ScMap(vec![
            ScMapEntry {
                key: ScVal::Symbol(ScSymbol::try_from("amounts").unwrap()),
                val: inner_vec,
            },
            ScMapEntry {
                key: ScVal::Vec(Some(ScVec(vec![ScVal::I32(10), ScVal::I32(20)].try_into().unwrap()))),
                val: ScVal::Bool(true),
            },
        ].try_into().unwrap())));

        let rendered = render_human_readable_scval(&map, &CompositeRenderLimits::default());
        assert_eq!(rendered["kind"], "map");
        assert_eq!(rendered["total_entries"], 2);
        assert_eq!(rendered["truncated"], false);
        assert_eq!(rendered["entries"][0]["key_display"], "amounts");
        assert_eq!(rendered["entries"][0]["value_display"], "[1, 2, 3]");
        assert_eq!(rendered["entries"][1]["key_display"], "[10, 20]");
        assert_eq!(rendered["display"], "{amounts: [1, 2, 3], [10, 20]: true}");

        // Element limit truncation
        let tight = CompositeRenderLimits { max_depth: 4, max_elements: 1, max_bytes_preview: 8 };
        let truncated = render_human_readable_scval(&map, &tight);
        assert_eq!(truncated["truncated"], true);
        assert_eq!(truncated["omitted_entries"], 1);
        assert!(truncated["display"].as_str().unwrap().contains("+1 more"));

        // Depth limit truncation
        let shallow = CompositeRenderLimits { max_depth: 1, max_elements: 10, max_bytes_preview: 8 };
        let depth_capped = render_human_readable_scval(&map, &shallow);
        assert_eq!(depth_capped["entries"][0]["value"]["items"][0]["kind"], "truncated");
        assert_eq!(depth_capped["entries"][0]["value"]["items"][0]["reason"], "max_depth_exceeded");
    }

    #[test]
    fn human_readable_stored_handles_unknown_and_excessive_depth() {
        let unknown = render_human_readable_stored(&json!({"not_an_scval": 123}), &CompositeRenderLimits::default());
        assert_eq!(unknown["kind"], "unknown");
        assert_eq!(unknown["reason"], "unrecognized_scval");

        let deep: Value = serde_json::from_str(&format!("{}{}", "[".repeat(80), "]".repeat(80))).unwrap();
        let capped = render_human_readable_stored(&deep, &CompositeRenderLimits::default());
        assert_eq!(capped["kind"], "truncated");
        assert_eq!(capped["reason"], "max_depth_exceeded");
    }

    proptest! {
        /// Issue #1064 acceptance criterion: xdr -> json -> xdr round-trips
        /// losslessly for simple scalar ScVals.
        #[test]
        fn xdr_json_xdr_round_trips(n in any::<i32>()) {
            let scval = ScVal::I32(n);
            let xdr_b64 = scval.to_xdr_base64(Limits::none()).unwrap();
            let json_val = serde_json::to_value(&scval).unwrap();
            let scval_back: ScVal = serde_json::from_value(json_val).unwrap();
            let xdr_b64_back = scval_back.to_xdr_base64(Limits::none()).unwrap();
            prop_assert_eq!(xdr_b64, xdr_b64_back);
        }
    }
}
