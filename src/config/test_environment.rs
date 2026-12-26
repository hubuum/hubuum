use super::*;

/// Parse the same options and validation rules as server startup, without
/// consuming libtest flags or allocating a production-sized pool per fixture.
pub(super) fn get_config_from_env() -> Result<AppConfig, ApiError> {
    environment::validate_registry().map_err(ApiError::BadRequest)?;
    let matches = AppConfig::command()
        .mut_arg("db_pool_size", |arg| arg.default_value("2"))
        .try_get_matches_from(["hubuum-server"])
        .map_err(|error| ApiError::BadRequest(error.to_string()))?;
    AppConfig::from_cli_matches(&matches)
        .map_err(|error| ApiError::BadRequest(error.to_string()))?
        .validate()
}

/// Run just the current libtest case with its fixture environment installed
/// before process startup. Only the child executes the body of the test.
#[cfg(test)]
#[must_use]
pub(super) fn in_test_environment(values: &[(&str, Option<&str>)]) -> bool {
    use std::process::Command;
    const CHILD: &str = "RUST_TEST_ENVIRONMENT_CASE";
    let thread = std::thread::current();
    let name = thread.name().expect("libtest test name");
    if std::env::var(CHILD).as_deref() == Ok(name) {
        return true;
    }
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", name, "--nocapture"])
        .env(CHILD, name);
    for &(key, value) in values {
        if let Some(value) = value {
            command.env(key, value);
        } else {
            command.env_remove(key);
        }
    }
    let output = command.output().expect("start isolated test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    false
}
