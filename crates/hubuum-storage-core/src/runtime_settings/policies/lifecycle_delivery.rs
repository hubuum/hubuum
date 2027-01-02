//! Capacity for lifecycle notifications, independent of transport attempts.
use super::*;

// The delivery-status contract uses integers that JSON consumers can represent exactly.
const MAX_COUNT: u64 = 9_007_199_254_740_991;
const ENVELOPE_BYTES: u64 = 8 * 1024;

policy! { StorageLifecycleDeliveryLimits {
    row_limit: u64 => ("Maximum retained lifecycle delivery rows across the deployment, including terminal rows until purge.", number(1, MAX_COUNT)),
    payload_byte_limit: u64 => ("Deployment capacity in reserved bytes. Each retained delivery reserves 8192 bytes.", number(ENVELOPE_BYTES, MAX_COUNT)),
    scope_row_limit: u64 => ("Maximum retained lifecycle delivery rows for one collection or the system scope.", number(1, MAX_COUNT)),
    scope_payload_byte_limit: u64 => ("Reserved payload bytes per scope. Only whole 8192-byte reservations fit.", number(ENVELOPE_BYTES, MAX_COUNT)),
    gap_slot_limit: u64 => ("Maximum subscription gap slots across the deployment, including retained deletion tombstones.", number(1, MAX_COUNT)),
    delivery_visibility_seconds: u64 => ("Visibility window in seconds for terminal lifecycle deliveries. Capacity is released only on purge.", number(1, 2147483647)),
    gap_visibility_seconds: u64 => ("Visibility window in seconds for lifecycle gaps and subscription deletion tombstones.", number(1, 2147483647)),
} validate |_: &StorageLifecycleDeliveryLimits| Ok::<_, StorageValidationError>(()) }

impl StorageLifecycleDeliveryLimits {
    /// Number of additional envelopes that fit in both budgets. Count every
    /// retained row exactly once, including in-flight, succeeded and dead rows.
    /// Adapters must read both counts and persist admission in one transaction.
    /// Inconsistent counts admit no new rows.
    #[must_use]
    pub fn remaining_deliveries(&self, deployment_rows: u64, scope_rows: u64) -> u64 {
        if scope_rows > deployment_rows {
            return 0;
        }
        // Divide before subtracting so even a lowered or exhausted byte limit
        // cannot overflow a multiplication by the fixed envelope reservation.
        let remaining = |rows: u64, bytes: u64, used: u64| {
            rows.min(bytes / ENVELOPE_BYTES).saturating_sub(used)
        };
        remaining(self.row_limit, self.payload_byte_limit, deployment_rows).min(remaining(
            self.scope_row_limit,
            self.scope_payload_byte_limit,
            scope_rows,
        ))
    }

    /// Count each stable subscription once, including its retained tombstone.
    #[must_use]
    pub fn remaining_gap_slots(&self, retained_slots: u64) -> u64 {
        self.gap_slot_limit.saturating_sub(retained_slots)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    fn limits() -> Value {
        json!({
            "row_limit": 10, "payload_byte_limit": 81920,
            "scope_row_limit": 5, "scope_payload_byte_limit": 40960,
            "gap_slot_limit": 3, "delivery_visibility_seconds": 3600,
            "gap_visibility_seconds": 86400
        })
    }

    #[rstest]
    #[case::rows("row_limit", 0)]
    #[case::scope_rows("scope_row_limit", 0)]
    #[case::bytes("payload_byte_limit", 8191)]
    #[case::scope_bytes("scope_payload_byte_limit", 8191)]
    #[case::slots("gap_slot_limit", 0)]
    #[case::delivery_window("delivery_visibility_seconds", 0)]
    #[case::gap_window("gap_visibility_seconds", 0)]
    #[case::inexact_json("payload_byte_limit", MAX_COUNT + 1)]
    #[case::excessive_window("gap_visibility_seconds", 2147483648)]
    #[case::unknown_field("extra_limit", 1)]
    fn rejects_invalid_limits(#[case] field: &str, #[case] value: u64) {
        let mut document = limits();
        document[field] = json!(value);
        assert!(StorageLifecycleDeliveryLimits::deserialize(document).is_err());
    }

    #[rstest]
    #[case::deployment_rows("row_limit", 8, 6, 1, 2)]
    #[case::deployment_bytes("payload_byte_limit", 65535, 6, 1, 1)]
    #[case::scope_rows("scope_row_limit", 4, 3, 3, 1)]
    #[case::scope_bytes("scope_payload_byte_limit", 16383, 3, 1, 0)]
    #[case::one_envelope("scope_payload_byte_limit", 8192, 0, 0, 1)]
    #[case::lowered_limit("row_limit", 2, 3, 0, 0)]
    #[case::inconsistent_counts("row_limit", 10, 1, 2, 0)]
    #[case::overflow("payload_byte_limit", MAX_COUNT, u64::MAX, 0, 0)]
    fn counts_only_whole_envelopes_in_both_budgets(
        #[case] field: &str,
        #[case] limit: u64,
        #[case] deployment: u64,
        #[case] scope: u64,
        #[case] expected: u64,
    ) {
        let mut document = limits();
        document[field] = json!(limit);
        let policy = StorageLifecycleDeliveryLimits::deserialize(document).unwrap();
        assert_eq!(policy.remaining_deliveries(deployment, scope), expected);
    }

    #[rstest]
    #[case::available(2, 1)]
    #[case::full(3, 0)]
    #[case::draining(4, 0)]
    fn gap_slots_are_independent_of_delivery_rows(#[case] retained: u64, #[case] expected: u64) {
        let policy = StorageLifecycleDeliveryLimits::deserialize(limits()).unwrap();
        assert_eq!(policy.remaining_gap_slots(retained), expected);
    }
}
