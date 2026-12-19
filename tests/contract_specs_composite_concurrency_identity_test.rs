//! Fixture-backed regression tests for:
//! - #1772: Expanded human-readable rendering for Soroban ScVal composite values
//! - #1781: Contract metadata revision tracking with optimistic concurrency
//! - #1782: Network-aware contract identity across client models and SDKs

use serde_json::json;
use soroban_pulse::contract_metadata::{
    check_optimistic_concurrency, parse_if_match_revision, resolve_expected_revision,
    ContractMetadata,
};
use soroban_pulse::contract_specs::{
    normalize_network_id, render_composite_scval_with_spec, render_stored_composite_scval,
    validate_metadata_revision_update, ContractIdentity,
};
use soroban_pulse::scval_format::{
    format_i256_decimal, format_u256_decimal, render_human_readable_scval, CompositeRenderLimits,
};
use stellar_xdr::curr::{
    ContractExecutable, Hash, Int128Parts, Int256Parts, Limits, ScContractInstance, ScMap,
    ScMapEntry, ScSpecEntry, ScSpecTypeDef, ScSpecTypeOption, ScSpecTypeTuple, ScSpecTypeUdt,
    ScSpecUdtEnumCaseV0, ScSpecUdtEnumV0, ScSpecUdtStructFieldV0, ScSpecUdtStructV0,
    ScSpecUdtUnionCaseTupleV0, ScSpecUdtUnionCaseV0, ScSpecUdtUnionCaseVoidV0, ScSpecUdtUnionV0,
    ScSymbol, ScVal, ScVec, UInt256Parts, WriteXdr,
};

const FIXTURE_CONTRACT_ID: &str = "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA";

fn sym(s: &str) -> ScSymbol {
    ScSymbol::try_from(s).unwrap()
}

fn fixture_udt_specs() -> Vec<ScSpecEntry> {
    vec![
        ScSpecEntry::UdtStructV0(ScSpecUdtStructV0 {
            doc: Default::default(),
            lib: Default::default(),
            name: "PoolState".try_into().unwrap(),
            fields: vec![
                ScSpecUdtStructFieldV0 {
                    doc: Default::default(),
                    name: "reserve_a".try_into().unwrap(),
                    type_: ScSpecTypeDef::I128,
                },
                ScSpecUdtStructFieldV0 {
                    doc: Default::default(),
                    name: "fee_bps".try_into().unwrap(),
                    type_: ScSpecTypeDef::U32,
                },
            ]
            .try_into()
            .unwrap(),
        }),
        ScSpecEntry::UdtUnionV0(ScSpecUdtUnionV0 {
            doc: Default::default(),
            lib: Default::default(),
            name: "Action".try_into().unwrap(),
            cases: vec![
                ScSpecUdtUnionCaseV0::VoidV0(ScSpecUdtUnionCaseVoidV0 {
                    doc: Default::default(),
                    name: "Pause".try_into().unwrap(),
                }),
                ScSpecUdtUnionCaseV0::TupleV0(ScSpecUdtUnionCaseTupleV0 {
                    doc: Default::default(),
                    name: "Swap".try_into().unwrap(),
                    type_: vec![ScSpecTypeDef::I128, ScSpecTypeDef::U32]
                        .try_into()
                        .unwrap(),
                }),
            ]
            .try_into()
            .unwrap(),
        }),
        ScSpecEntry::UdtEnumV0(ScSpecUdtEnumV0 {
            doc: Default::default(),
            lib: Default::default(),
            name: "Status".try_into().unwrap(),
            cases: vec![
                ScSpecUdtEnumCaseV0 {
                    doc: Default::default(),
                    name: "Active".try_into().unwrap(),
                    value: 0,
                },
                ScSpecUdtEnumCaseV0 {
                    doc: Default::default(),
                    name: "Frozen".try_into().unwrap(),
                    value: 1,
                },
            ]
            .try_into()
            .unwrap(),
        }),
    ]
}

#[test]
fn issue_1772_renders_composite_struct_union_enum_instance_and_xdr_fixture() {
    let udts = fixture_udt_specs();
    let limits = CompositeRenderLimits::default();

    // Composite Map matching UdtStructV0 with an extra unknown field
    let struct_val = ScVal::Map(Some(ScMap(
        vec![
            ScMapEntry {
                key: ScVal::Symbol(sym("reserve_a")),
                val: ScVal::I128(Int128Parts { hi: 0, lo: 1_000_000 }),
            },
            ScMapEntry {
                key: ScVal::Symbol(sym("fee_bps")),
                val: ScVal::U32(30),
            },
            ScMapEntry {
                key: ScVal::Symbol(sym("unmodeled_field")),
                val: ScVal::Bool(false),
            },
        ]
        .try_into()
        .unwrap(),
    )));
    let struct_ty = ScSpecTypeDef::Udt(ScSpecTypeUdt {
        name: "PoolState".try_into().unwrap(),
    });
    let rendered = render_composite_scval_with_spec(
        &struct_val,
        Some(&struct_ty),
        &udts,
        &limits,
        "mainnet",
        Some("v2"),
    );
    assert_eq!(rendered.rendered["kind"], "struct");
    assert_eq!(rendered.rendered["name"], "PoolState");
    assert_eq!(rendered.rendered["fields"][0]["unknown_field"], false);
    assert_eq!(rendered.rendered["fields"][2]["unknown_field"], true);
    assert_eq!(rendered.schema_version.as_deref(), Some("v2"));
    assert_eq!(rendered.network, "mainnet");
    assert!(!rendered.truncated);

    // Base64 XDR composite round-trip via untrusted stored path
    let union_val = ScVal::Vec(Some(ScVec(
        vec![
            ScVal::Symbol(sym("Swap")),
            ScVal::I128(Int128Parts { hi: 0, lo: 250 }),
            ScVal::U32(5),
        ]
        .try_into()
        .unwrap(),
    )));
    let union_xdr = json!(union_val.to_xdr_base64(Limits::none()).unwrap());
    let union_ty = ScSpecTypeDef::Udt(ScSpecTypeUdt {
        name: "Action".try_into().unwrap(),
    });
    let union_res = render_stored_composite_scval(
        &union_xdr,
        Some(&union_ty),
        &udts,
        &limits,
        "testnet",
        Some("v1"),
    );
    assert_eq!(union_res.rendered["kind"], "union");
    assert_eq!(union_res.display, "Action::Swap(250, 5)");

    // Option<Tuple<(Symbol, U32)>> rendering
    let opt_tuple_ty = ScSpecTypeDef::Option(Box::new(ScSpecTypeOption {
        value_type: Box::new(ScSpecTypeDef::Tuple(Box::new(ScSpecTypeTuple {
            value_types: vec![ScSpecTypeDef::Symbol, ScSpecTypeDef::U32]
                .try_into()
                .unwrap(),
        }))),
    }));
    let none_res = render_composite_scval_with_spec(
        &ScVal::Void,
        Some(&opt_tuple_ty),
        &udts,
        &limits,
        "mainnet",
        None,
    );
    assert_eq!(none_res.display, "None");

    // ContractInstance composite rendering
    let instance = ScVal::ContractInstance(ScContractInstance {
        executable: ContractExecutable::Wasm(Hash([0xab; 32])),
        storage: None,
    });
    let inst_rendered = render_human_readable_scval(&instance, &limits);
    assert_eq!(inst_rendered["kind"], "contract_instance");
    assert!(inst_rendered["executable"]
        .as_str()
        .unwrap()
        .starts_with("wasm:abab"));

    // Exact 256-bit decimal rendering
    assert_eq!(
        format_u256_decimal(&UInt256Parts {
            hi_hi: 0,
            hi_lo: 0,
            lo_hi: 0,
            lo_lo: 42
        }),
        "42"
    );
    assert_eq!(
        format_i256_decimal(&Int256Parts {
            hi_hi: -1,
            hi_lo: u64::MAX,
            lo_hi: u64::MAX,
            lo_lo: u64::MAX - 9
        }),
        "-10"
    );
}

#[test]
fn issue_1781_metadata_revisions_and_optimistic_concurrency_boundaries() {
    let identity = ContractIdentity::new(FIXTURE_CONTRACT_ID, "mainnet").unwrap();

    // Initial create with expected_revision = 0 succeeds and advances to 1
    assert_eq!(
        check_optimistic_concurrency(FIXTURE_CONTRACT_ID, None, Some(0)).unwrap(),
        1
    );

    // Concurrent create fails with conflict
    let create_conflict =
        check_optimistic_concurrency(FIXTURE_CONTRACT_ID, Some(1), Some(0)).unwrap_err();
    assert_eq!(create_conflict.current_revision, Some(1));

    // ETag round-trip into If-Match header
    let meta = ContractMetadata {
        contract_id: FIXTURE_CONTRACT_ID.to_string(),
        name: "DEX Router".to_string(),
        description: Some("Primary router".to_string()),
        project_url: None,
        source_repo: None,
        tags: vec!["dex".to_string()],
        verified: true,
        revision: 3,
        network: Some("mainnet".to_string()),
        etag: None,
    }
    .with_revision_metadata(None);
    let etag = meta.etag.as_deref().unwrap();
    assert_eq!(parse_if_match_revision(Some(etag)).unwrap(), Some(3));
    assert_eq!(
        resolve_expected_revision(Some(3), Some(etag)).unwrap(),
        Some(3)
    );

    // Matching revision advances; stale revision rejects with conflict
    assert_eq!(
        validate_metadata_revision_update(&identity, Some(3), None, Some(etag)).unwrap(),
        4
    );
    assert!(validate_metadata_revision_update(&identity, Some(4), None, Some(etag)).is_err());
}

#[test]
fn issue_1782_network_aware_contract_identity_isolation() {
    let mainnet = ContractIdentity::new(&FIXTURE_CONTRACT_ID.to_lowercase(), "pubnet").unwrap();
    let testnet = ContractIdentity::new(FIXTURE_CONTRACT_ID, "testnet").unwrap();

    assert_eq!(mainnet.network, "mainnet");
    assert_eq!(mainnet.contract_id, FIXTURE_CONTRACT_ID);
    assert_eq!(
        mainnet.qualified_id,
        format!("mainnet:{FIXTURE_CONTRACT_ID}")
    );
    assert_eq!(testnet.network, "testnet");
    assert!(!mainnet.same_scope(&testnet));

    let parsed = ContractIdentity::parse_qualified(&testnet.qualified_id).unwrap();
    assert_eq!(parsed, testnet);

    // Passphrase hash validation
    let with_hash = mainnet
        .clone()
        .with_passphrase_hash(&"a".repeat(64))
        .unwrap();
    assert_eq!(with_hash.network_passphrase_hash.as_deref(), Some("a".repeat(64).as_str()));
    assert!(mainnet.with_passphrase_hash("not-hex").is_err());

    // Untrusted network names are rejected
    assert!(normalize_network_id(" ").is_err());
    assert!(normalize_network_id("mainnet:injected").is_err());
}
