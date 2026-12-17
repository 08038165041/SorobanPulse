use std::process::Command;

fn command_output(cmd: &str, args: &[&str]) -> String {
    Command::new(cmd)
        .args(args)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default()
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=GIT_SHA");

    let git_sha = std::env::var("GIT_SHA")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| command_output("git", &["rev-parse", "HEAD"]));
    println!("cargo:rustc-env=GIT_SHA={git_sha}");

    let build_timestamp = command_output("date", &["-u", "+%Y-%m-%dT%H:%M:%SZ"]);
    println!("cargo:rustc-env=BUILD_TIMESTAMP={build_timestamp}");

    let rustc_version = command_output("rustc", &["--version"]);
    println!("cargo:rustc-env=RUSTC_VERSION={rustc_version}");

    let mut features: Vec<String> = std::env::vars()
        .filter_map(|(k, v)| {
            k.strip_prefix("CARGO_FEATURE_")
                .map(|name| name.to_ascii_lowercase().replace('_', "-"))
                .filter(|_| v == "1")
        })
        .collect();
    features.sort();
    println!("cargo:rustc-env=ENABLED_FEATURES={}", features.join(","));
}
