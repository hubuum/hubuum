use std::process::{Command, Output};

fn assert_command_succeeded(output: &Output) {
    assert!(
        output.status.success(),
        "command failed with {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
fn server_binary_exposes_help() {
    let output = Command::new(env!("CARGO_BIN_EXE_hubuum-server"))
        .arg("--help")
        .output()
        .expect("hubuum-server --help should run");

    assert_command_succeeded(&output);
    assert!(String::from_utf8_lossy(&output.stdout).contains("Hubuum server"));
}

#[rstest::rstest]
#[case::command_line(true)]
#[case::environment(false)]
fn server_rejects_aws_cold_retrieval_at_startup(#[case] command_line: bool) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_hubuum-server"));
    let profile = "aws-glacier-flexible-retrieval";
    if command_line {
        command.args(["--archive-cold-retrieval", profile]);
    } else {
        command.env("HUBUUM_ARCHIVE_COLD_RETRIEVAL", profile);
    }
    let output = command.output().unwrap();
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--archive-cold-retrieval"));
    assert!(stderr.contains("possible values: disabled"));
}

#[test]
fn admin_binary_exposes_version() {
    let output = Command::new(env!("CARGO_BIN_EXE_hubuum-admin"))
        .arg("--version")
        .output()
        .expect("hubuum-admin --version should run");

    assert_command_succeeded(&output);
    assert!(String::from_utf8_lossy(&output.stdout).contains(env!("CARGO_PKG_VERSION")));
}

#[test]
fn openapi_binary_emits_a_valid_document() {
    let output = Command::new(env!("CARGO_BIN_EXE_hubuum-openapi"))
        .output()
        .expect("hubuum-openapi should run");

    assert_command_succeeded(&output);
    let document: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("valid OpenAPI JSON");
    assert_eq!(document["openapi"], "3.1.0");
    assert_eq!(document["info"]["title"], "Hubuum REST API");
}

#[rstest::rstest]
#[case("/api/v1/tasks", "get")]
#[case("/api/v1/tasks/acknowledge", "post")]
fn task_filter_descriptions_cover_profile_outputs(#[case] path: &str, #[case] method: &str) {
    let output = Command::new(env!("CARGO_BIN_EXE_hubuum-openapi"))
        .output()
        .unwrap();
    assert_command_succeeded(&output);
    let document: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let params = document["paths"][path][method]["parameters"]
        .as_array()
        .unwrap();
    let description = |name: &str| {
        params.iter().find(|param| param["name"] == name).unwrap()["description"]
            .as_str()
            .unwrap()
    };
    for kind in hubuum_domain::TaskKind::ALL {
        assert!(description("kind").contains(kind.as_str()), "{kind:?}");
    }
    assert!(description("output_state").contains("schema profiling"));
}

#[rstest::rstest]
#[case(env!("CARGO_BIN_EXE_hubuum-server"))]
#[case(env!("CARGO_BIN_EXE_hubuum-admin"))]
fn binary_help_documents_secret_source_options(
    #[case] binary: &str,
    #[values("-h", "--help")] flag: &str,
) {
    use hubuum::config::environment::{APP_CONFIG_ENVIRONMENT, Exposure, PROCESS_ENVIRONMENT};
    const MARKER: &str = "synthetic-secret-in-help";
    let secrets = APP_CONFIG_ENVIRONMENT
        .iter()
        .chain(PROCESS_ENVIRONMENT)
        .filter(|variable| variable.exposure == Exposure::Secret)
        .map(|variable| (variable.name, MARKER));
    let output = Command::new(binary)
        .envs(secrets)
        .env("HUBUUM_CONTROL_RECOVERY_DIRECTORY", MARKER)
        .env("HUBUUM_CONTROL_RECOVERY_KEY", MARKER)
        .arg(flag)
        .output()
        .unwrap();
    for stream in [&output.stdout, &output.stderr] {
        assert!(
            !String::from_utf8_lossy(stream).contains(MARKER),
            "{binary} {flag} disclosed a secret"
        );
    }
    assert_command_succeeded(&output);
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(help.contains("--secret-source"));
    assert!(help.contains("--secret-file-root"));
}

#[rstest::rstest]
#[case(env!("CARGO_BIN_EXE_hubuum-server"), None)]
#[case(env!("CARGO_BIN_EXE_hubuum-admin"), Some("--database-ready"))]
fn file_source_requires_a_root_before_connecting(
    #[case] binary: &str,
    #[case] operation: Option<&str>,
) {
    let mut command = Command::new(binary);
    command
        .env_remove("HUBUUM_SECRET_FILE_ROOT")
        .args(["--secret-source", "file"]);
    if let Some(operation) = operation {
        command.arg(operation);
    }
    let output = command.output().unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("HUBUUM_SECRET_FILE_ROOT is required")
    );
}

fn isolated_server() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_hubuum-server"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("HUBUUM_") {
            command.env_remove(name);
        }
    }
    command
}

#[rstest::rstest]
#[case("api", None, None)]
#[case("worker", Some("fixture"), None)]
#[case("all", Some("fixture"), Some("invalid-key-material"))]
fn server_refuses_to_start_without_a_usable_encryption_key(
    #[case] role: &str,
    #[case] alias: Option<&str>,
    #[case] key: Option<&str>,
) {
    let mut command = isolated_server();
    command.args([
        "--runtime-role",
        role,
        "--database-url",
        "postgres://127.0.0.1:1/unused",
    ]);
    if let Some(alias) = alias {
        command.env("HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF", alias);
    }
    if let Some(key) = key {
        command.env("HUBUUM_RUNTIME_SETTINGS_KEY_FIXTURE", key);
    }
    let output = command.output().unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF"),
        "{error}"
    );
    assert!(!error.contains("invalid-key-material"));
}

#[rstest::rstest]
#[case("api", "environment")]
#[case("worker", "file")]
#[case("all", "environment")]
fn validation_uses_selected_key_source_without_binding(#[case] role: &str, #[case] source: &str) {
    let directory = std::env::temp_dir().join(format!("hubuum-validate-{}", uuid::Uuid::new_v4()));
    let occupied = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let mut command = isolated_server();
    command.args([
        "--validate",
        "--storage-backend",
        "memory",
        "--runtime-role",
        role,
        "--secret-source",
        source,
        "--runtime-settings-encryption-key-ref",
        "fixture",
        "--port",
        &occupied.local_addr().unwrap().port().to_string(),
    ]);
    if source == "file" {
        std::fs::create_dir_all(directory.join("runtime-settings")).unwrap();
        std::fs::write(directory.join("runtime-settings/fixture"), [0xab; 32]).unwrap();
        command.arg("--secret-file-root").arg(&directory);
    } else {
        command.env(
            "HUBUUM_RUNTIME_SETTINGS_KEY_FIXTURE",
            "base64:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=",
        );
    }
    let output = command.output().unwrap();
    if source == "file" {
        std::fs::remove_dir_all(directory).unwrap();
    }
    assert_command_succeeded(&output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("validated"));
    assert!(!stdout.contains("AQEBAQE"));
}
