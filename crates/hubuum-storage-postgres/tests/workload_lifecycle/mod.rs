//! Run focused fixtures against the same SQL as the offline upgrade.
//! Individual sections are test inputs, never separate migration versions.

pub const UP: &str = include_str!("../../migrations/2026-12-29-000001_workload_lifecycle/up.sql");
pub const DOWN: &str =
    include_str!("../../migrations/2026-12-29-000001_workload_lifecycle/down.sql");

pub fn up(name: &str) -> &'static str {
    section(UP, name)
}

pub fn down(name: &str) -> &'static str {
    section(DOWN, name)
}

fn section(script: &'static str, name: &str) -> &'static str {
    let (_, tail) = script
        .split_once(&format!("-- Begin {name}\n"))
        .unwrap_or_else(|| panic!("Missing migration section {name}"));
    let (sql, _) = tail
        .split_once(&format!("\n-- End {name}\n"))
        .unwrap_or_else(|| panic!("Unterminated migration section {name}"));
    sql
}
