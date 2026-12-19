//! CLI utility to generate a deterministic database schema drift report
//! (Issue #1755).
//!
//! Usage:
//!   cargo run --features dev-tools --bin schema_drift_report -- \
//!     --expected <sql-file-or-dir> \
//!     --actual <sql-file-or-dir> \
//!     [--out-md <path>] \
//!     [--out-json <path>] \
//!     [--fail-on-drift]

use soroban_pulse::warehouse::schema_drift::{compare_schemas, parse_sql_schema};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

fn load_sql_source(path: &Path) -> Result<String, String> {
    if path.is_file() {
        return fs::read_to_string(path)
            .map_err(|e| format!("failed to read SQL file '{}': {e}", path.display()));
    }
    if path.is_dir() {
        let mut entries: Vec<PathBuf> = fs::read_dir(path)
            .map_err(|e| format!("failed to read directory '{}': {e}", path.display()))?
            .filter_map(|res| res.ok().map(|e| e.path()))
            .filter(|p| {
                p.is_file()
                    && p.extension().and_then(|ext| ext.to_str()) == Some("sql")
                    && !p
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.ends_with(".down.sql"))
            })
            .collect();
        entries.sort();

        let mut combined = String::new();
        for file in entries {
            let content = fs::read_to_string(&file)
                .map_err(|e| format!("failed to read migration '{}': {e}", file.display()))?;
            combined.push_str(&content);
            combined.push('\n');
        }
        return Ok(combined);
    }
    Err(format!(
        "path '{}' is neither a file nor a directory",
        path.display()
    ))
}

fn write_output(path: &Path, content: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| {
                format!(
                    "failed to create parent directory '{}': {e}",
                    parent.display()
                )
            })?;
        }
    }
    fs::write(path, content)
        .map_err(|e| format!("failed to write '{}': {e}", path.display()))
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut expected_path: Option<PathBuf> = None;
    let mut actual_path: Option<PathBuf> = None;
    let mut out_md: Option<PathBuf> = None;
    let mut out_json: Option<PathBuf> = None;
    let mut fail_on_drift = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--expected" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    expected_path = Some(PathBuf::from(v));
                }
            }
            "--actual" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    actual_path = Some(PathBuf::from(v));
                }
            }
            "--out-md" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    out_md = Some(PathBuf::from(v));
                }
            }
            "--out-json" => {
                i += 1;
                if let Some(v) = args.get(i) {
                    out_json = Some(PathBuf::from(v));
                }
            }
            "--fail-on-drift" => {
                fail_on_drift = true;
            }
            "-h" | "--help" => {
                println!(
                    "Usage: schema_drift_report --expected <path> --actual <path> [--out-md <path>] [--out-json <path>] [--fail-on-drift]"
                );
                return ExitCode::SUCCESS;
            }
            unknown => {
                eprintln!("Unknown argument: {unknown}");
                return ExitCode::from(2);
            }
        }
        i += 1;
    }

    let (Some(exp_path), Some(act_path)) = (expected_path, actual_path) else {
        eprintln!("Both --expected and --actual are required.");
        return ExitCode::from(2);
    };

    let exp_sql = match load_sql_source(&exp_path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Error: {e}");
            return ExitCode::FAILURE;
        }
    };
    let act_sql = match load_sql_source(&act_path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Error: {e}");
            return ExitCode::FAILURE;
        }
    };

    let expected_snap = parse_sql_schema(&exp_sql);
    let actual_snap = parse_sql_schema(&act_sql);
    let report = compare_schemas(
        &expected_snap,
        &actual_snap,
        exp_path.display().to_string(),
        act_path.display().to_string(),
    );

    let markdown = report.to_markdown();
    let json = match report.to_json() {
        Ok(j) => j,
        Err(e) => {
            eprintln!("Error serializing drift report JSON: {e}");
            return ExitCode::FAILURE;
        }
    };

    if let Some(md_path) = out_md {
        if let Err(e) = write_output(&md_path, &markdown) {
            eprintln!("Error: {e}");
            return ExitCode::FAILURE;
        }
    } else {
        print!("{markdown}");
    }

    if let Some(json_path) = out_json {
        if let Err(e) = write_output(&json_path, &json) {
            eprintln!("Error: {e}");
            return ExitCode::FAILURE;
        }
    }

    if fail_on_drift && report.has_drift {
        eprintln!("Schema drift detected.");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}
