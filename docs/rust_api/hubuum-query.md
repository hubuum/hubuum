# `hubuum-query` Rust API Policy

Status: experimental public API in the storage SDK `0.11` release train.

## Purpose and Callers

`hubuum-query` owns database-neutral parsing and bounded query option types.
Applications and backend crates may consume its public parsers and value types.
It does not construct SQL or authorize a query.

## Compatibility

The crate follows the lockstep versioning, exact dependency, MSRV, deprecation,
and release rules in the
[Storage Adapter SDK Compatibility policy](../storage_adapter_sdk.md). The
release-train MSRV is Rust 1.88. There are no feature flags.

Parser behavior, accepted operators, and public validation errors are part of
the supported API. Rust values are not a separate serialized wire contract.

## Errors, Runtime, and Security

Untrusted query text returns crate-owned parse errors and must not cause a
panic. Parsing is synchronous, performs no I/O, uses no global state, and has no
runtime or cancellation requirement. Query debug output must remain bounded and
must not reveal filter values where a type promises redaction.

`QueryOptions` has a private representation. Its `QueryFilters`, `QuerySort`,
and `QueryCursor` components validate their bounds and expose only
invariant-preserving mutation. `SortParam` remains a leaf DTO with public fields. `ParsedQueryParam` has a
private representation: its fallible constructors validate portable regex
operands with `hubuum-regex` and retain the resulting proof. Read accessors and
`with_field` preserve it across alias and related-field remapping. Moving a
regex between plain and JSON operand formats requires a new constructor.
Bounded collections additionally perform collection-level validation.
Scalar inference uses application-neutral value categories. SQL expressions,
column names, and database type identifiers belong to adapters and are not part
of this crate's API.

`QueryContinuation` carries validated sort values for internal storage paging
without encoding a client token. It is mutually exclusive with `QueryCursor` in
`QueryOptions`. Adapters consuming ordinary cursor pages must resolve either
form through `QueryOptions::cursor_values` using the normalized execution sort.
The legacy `cursor()` accessor returns only client tokens; `has_cursor()` covers
both forms. Internal continuation does not relax client token byte limits or
scalar validation. Capability-specific cursor formats retain their own codecs.

`CursorValue` equality follows its ordering. Equivalent decimals and numbers
inside JSON compare equal even when the spellings differ. Cursor encoding,
decoding and typed continuations all validate and normalize decimal values.
Callers that previously supplied malformed decimals must handle the error at
encoding time.

## Ownership and Verification

Hubuum maintainers own the crate. `hubuum-storage-core`, the root application,
and parser benchmarks verify its behavior. CI packages it, builds rustdoc with
warnings denied, and compares it with the latest crates.io release when a
baseline exists.
