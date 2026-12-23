## Evidence snapshot

12 evidence units gathered at abc123

## What this package covers

Find how configuration is loaded.

Scope: `crates/app`, `Cargo.toml`

## Code

### ev-2 `crates/app/src/lib.rs`:10-12

```rust
10: pub fn load_config() {
11:     parse_config();
12: }
```

### ev-13 `crates/app/src/lib.rs`:10-13

**Extent: UNVERIFIED — showing lines 10-13; total lines and completeness were not recorded.**

```rust
[UNVERIFIED EXTENT: snippet completeness was not recorded; do not treat this as the complete contents of the file]
10: pub fn load_config() {
11:     let raw = read_config();
12:     parse_config(&raw);
13: }
```

### ev-3 `crates/app/src/lib.rs`:40-42: `parse_config` (function)

Container chain: `config`

```
fn parse_config(input: &str) -> Config
```

### ev-8 `crates/app/src/main.rs`:3-5

**Extent: UNVERIFIED — showing lines 3-5; total lines and completeness were not recorded.**

```rust
[UNVERIFIED EXTENT: snippet completeness was not recorded; do not treat this as the complete contents of the file]
3: fn main() {
4:     app::load_config();
5: }
```

### ev-9 `crates/app/src/main.rs`:3-6: `main` (function)

```
fn main()
```

## Relations

- `ev-4` calls `load_config at crates/app/src/lib.rs:11` -> `parse_config at crates/app/src/lib.rs:40`
- `ev-10` ~imports `main at crates/app/src/main.rs:4` -> `app at crates/app/src/lib.rs:1`

## Git facts

### ev-5 commit `HEAD` `crates/app/src/lib.rs` lines 10-12

```text
abc123 Add config loader
```

### ev-11 diffstat `HEAD~1..HEAD`

```text
 crates/app/src/lib.rs | 4 ++--
```

## Search traces

- `ev-6` semantic query `load config`: hits=3, kept=[ev-2, ev-3], lane_status=`semantic:ready`
- `ev-12` regex query `parse_config`: hits=1, kept=[ev-3], lane_status=`regex:complete`

## Coverage manifest

- `ev-7` budget: integration tests: Token budget reserved for implementation paths.

---
Evidence above is pinned to commit abc123; describe it as that snapshot if the live tree has moved.
