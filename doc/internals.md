# Memento Redis Internals and Wire Protocol

This document describes the internal architecture, binary wire formats, Lua scripts, load-coordination state machine, and distributed secondary-ID invalidation protocol of Memento Redis.

For usage and configuration, see the [User Manual](../README.md).

## Topology and Eviction Constraints

- **Writable primary required (no read-only replicas):** Read scripts (`fetch.lua` and `invalidation-statuses.lua`) lazily `SREM` expired active-invalidation record keys from `active_invalidation_records_key` when encountered (`HLEN == 0`), and `fetch.lua` installs load markers and refreshes `fade` TTLs (`PEXPIRE`). Read-only replicas reject write commands inside Lua scripts.
- **No Redis Cluster:** Multi-key Lua scripts (`sec-index-finalize.lua`, `clean-up-expired.lua`, `fetch.lua`, `invalidation-statuses.lua`, `put-value*.lua`, `finish-load*.lua`) dynamically discover reverse-index hashes, entry keys, and active-invalidation hashes stored inside Redis sets/hashes rather than declaring every touched key in `KEYS[]` within a single hash slot.
- **`maxmemory-policy noeviction`:** Correctness of secondary-ID invalidation depends on metadata keys (`sec_id_epochs_key`, forward index sets, per-entry reverse hashes, and TTL-leased active-invalidation hashes) outliving or co-existing with the cached entries they govern. `allkeys-*` policies can evict index or epoch keys while leaving stale cached values readable; `volatile-*` policies can evict leased active-invalidation records before the enclosing `with-invalidation` write finishes.

## Binary Key Format and Canonical Encoding

See `memento.redis.keys` for the implementation.

### Default Wire Framing (Format Version 1)

All keys produced by `default-keys-generator` are wrapped in `ByteKey` (a value-equal wrapper over `byte[]` implementing Carmine's `IByteStr`). Every wire key begins with Carmine's 2-byte raw-binary marker (`0x00 0x3C`, i.e. `\u0000<`) followed by a 1-byte format/policy header:

```text
wire    = [0x00 0x3C] payload
payload = [header] [equibytes(prefix)] [kind] ...
```

- Leading `0x00 0x3C` makes Carmine decode `SCAN`, `KEYS`, `SMEMBERS`, and `HKEYS` replies back as exact `byte[]` payloads (with the 2-byte marker stripped) while leaving custom `String`-based `KeysGenerator` implementations unaffected.
- Leading payload byte `header` encodes the format version (`0x01`) in the low nibble and the Equibytes `:numbers` policy in the high nibble: `0x01` (`:value`), `0x11` (`:clojure`, default), and `0x21` (`:strict`). This separates entry keyspaces and secondary-index domains across `:numbers` policies and guarantees payloads never start with `"NPY"`, avoiding Carmine's legacy Nippy header probe.

### Equibytes Encoding and SHA-256 Tails

Key components are encoded with [Equibytes](https://github.com/RokLenarcic/equibytes) (`equibytes.core/write-to`), which produces a compact, strictly prefix-free, one-way canonical byte representation:

- Numeric equivalence is controlled by Equibytes' `:numbers` policy (configured via `:memento.redis/numbers` or the optional `opts` map on `default-keys-generator`): `:clojure` (default, Clojure `=` numeric categories), `:value` (transitive `==` via reduced rationals), or `:strict` (concrete JVM numeric types and `BigDecimal` scale).
- Sequential collections share one tag; unordered maps and sets are sorted by canonical element/entry bytes; records preserve class identity; `IObj` metadata is ignored.

Prefix fields (`prefix`, `cache-name`, `segment-id`, `token`) are written uncompressed so prefix matching works directly on wire bytes. Variable tails (`args-key`, `secondary-id`) are preceded by a 1-byte mode tag (`0x00` raw Equibytes, `0x01` 32-byte SHA-256 digest of Equibytes). Tails exceeding 128 bytes spill over in streaming fashion (`memento.redis.TailOutputStream`) into SHA-256, leaving the uncompressed prefix intact for `SCAN MATCH` globs (which escape `*`, `?`, `[`, and `\` across all prefix bytes before appending `*`).

### Redis Key Kinds and Structures

Default key kinds (where `space` defaults to `"M^"`, `sec` defaults to `"MS^"`, and `header` is `0x01` for `:value`, `0x11` for `:clojure`, or `0x21` for `:strict`):

| Kind | Method / Role | Payload after `[0x00 0x3C]` | Redis Type |
| :--- | :--- | :--- | :--- |
| `0x01` | `entry-key` | `[header][equibytes(space)][0x01][equibytes(cache-name)][equibytes(segment-id)][tail(args)]` | String |
| `0x02` | `epoch-key` | `[header][equibytes(sec)][0x02]` | String (integer counter) |
| `0x03` | `sec-id-epochs-key` | `[header][equibytes(sec)][0x03]` | Hash (recent ID epochs + cutoff) |
| `0x04` | `active-invalidation-records-key` | `[header][equibytes(sec)][0x04]` | Set of active record keys |
| `0x05` | `active-invalidation-key` | `[header][equibytes(sec)][0x05][equibytes(token)]` | Hash (leased invalidation record) |
| `0x06` | `sec-indexes-key` | `[header][equibytes(sec)][0x06]` | Set of non-empty `id_key`s |
| `0x07` | `sec-index-id-key` (`id_key`) | `[header][equibytes(sec)][0x07][tail(sec-id)]` | Set of `entry_indexes_key`s |
| `0x08` | `entry-sec-index-key` (`entry_indexes_key`) | `[header][equibytes(sec)][0x08][entry-key-payload-bytes]` | Hash (reverse index for one entry) |

Each `entry_indexes_key` reverse hash has the shape:

```text
__memento_entry__ -> entry_key
id_key_1          -> 1
id_key_2          -> 1
```

`__memento_entry__` is a reserved field pointing back to the entry key; the remaining fields record every secondary-ID set currently indexing that entry. Keeping both in one hash lets invalidation and replacement read all memberships with a single `HGETALL`/`HKEYS` and remove reverse metadata with a single `DEL`/`UNLINK`.

 Note that Redis stores numbers as strings; Lua scripts receive `INCR` replies as numbers and `GET`/`HGET` replies as strings, converting read values with `tonumber` before epoch comparisons.

### Custom `KeysGenerator` Contract

Custom implementations of `memento.redis.keys/KeysGenerator` (configured via `:memento.redis/keygen`) must satisfy the following invariants:

1. **Collision-free keyspace:** Entry keys (`entry-key`), reverse-index keys (`entry-sec-index-key`), secondary-ID set keys (`sec-index-id-key`), active-invalidation keys (`active-invalidation-key`), and singleton coordination keys (`epoch-key`, `sec-id-epochs-key`, `active-invalidation-records-key`, `sec-indexes-key`) must never collide.
2. **Ownership predicates filter `SCAN` matches:** `entry-key?`, `cache-key?`, and `segment-key?` are applied both to locally tracked keys and to Carmine-decoded `SCAN` batches during `as-map`, `memo-clear!`, and `memo-clear-cache!`. Metadata keys must **never** satisfy `entry-key?` or `cache-key?`.
3. **Consistent argument sequence encoding:** With Memento's default `key-fn`, `args-key` is `nil` for 0-arg calls or an `ISeq` whose concrete class varies across direct calls (`ArraySeq`), `apply`, `if-cached` (`PersistentList`), and `memo-add!`. Encode equal argument sequences identically.
4. **Domain-scoped secondary indexes:** Secondary-index and invalidation keys do not take `cache-name`; they are shared across all cache names using that connection and key generator, while `cache-name` isolates entry keys and `memo-clear-cache!` only.
5. **`base-wildcard-keys`:** Must return glob pattern(s) matching every entry and metadata key created by the generator so `memento.redis/nuke!!` can wipe the domain cleanly.

## Entry Value Wire Protocol

Every value stored under an `entry-key` begins with a single discriminator byte (`memento.redis.EntryEnvelope` and `memento.redis.poll.Load`):

| Byte | Shape | Wire Layout |
| :--- | :--- | :--- |
| `0x01` | Plain entry | `[0x01][nippy(value)][optional keyMeta]` |
| `0x02` | Indexed entry | `[0x02][nippy(secIds)][nippy(value)][optional keyMeta]` |
| `0x03` | Load marker | `[0x03][16-byte big-endian UUID]` (17 bytes total) |
| `0x04` | Deflated plain entry | `[0x04][4B compLen][raw-deflate(nippy(value))][optional keyMeta]` |
| `0x05` | Deflated indexed entry | `[0x05][4B compLen][raw-deflate(nippy(secIds) + nippy(value))][optional keyMeta]` |

- `EntryMeta` wrappers are unwrapped at serialization time (`EntryEnvelope.writeEnvelope`): plain entries serialize the value, indexed entries serialize the secondary-ID set followed by the value, and `do-not-cache` results are never written to Redis. Value payloads exceeding 2 KB are automatically compressed with raw DEFLATE (`Deflater.BEST_SPEED`, `nowrap=true`) into `0x04`/`0x05` whenever compression shrinks the total framed payload.
- Because Equibytes keys are one-way, cache writes append `[segment-id args-key]` serialized via `nippy/freeze-to-out!` prefixed with a 1-byte mode tag (`0x00` raw, `0x01` raw DEFLATE when over 2 KB and smaller) at the end of the envelope so `as-map` can recover segment IDs and projected argument keys without reversible Redis keys. Hot-path reads (`EntryEnvelope.readEnvelope`) stop immediately after decoding `value` and never read the trailing metadata. If `[segment-id args-key]` contains a type Nippy cannot freeze, the trailing metadata is omitted and `as-map` falls back to the Redis key.
- Stored indexed envelopes do not carry a write epoch; epochs validate in-flight completions only, while secondary-index deletion removes already-stored entries.
- **Legacy plain-indexed entries:** Versions prior to 3.0.40 wrote indexed entries with `0x01` envelopes and recorded secondary IDs only in `entry_indexes_key`. `fetch.lua` detects `first_byte == 0x01` with an existing `entry_indexes_key` (`legacy_indexed == 1`), allowing `Loader.readEntry` to return the value locally while wrapping it in `EntryMeta.doNotCache` so composed upstream tiers cannot cache a copy lacking secondary IDs.
- Unknown discriminators, invalid compressed framing, and payloads that fail with EOF or invalid DEFLATE data are treated as misses. The loader deletes the unreadable entry only if Redis still holds the exact bytes it read.

## Load Coordination and Local State Machine

### Load Markers

Load markers coalesce concurrent cache misses across threads and JVMs without distributed locks that could hang permanently on process crash:

- `fetch.lua` claims a missing key by writing `[0x03][16B UUID]` with `PX load-ms` (`memento.redis.load_marker_fade`, default 5s) and returning the current `epoch_key` as `validation_epoch`.
- Before **every** fetch attempt, `Load.prepareFetch()` generates a fresh UUID claim token and clears `validationEpoch`. Retries on the same `Load` never reuse a previous token.
- Other JVMs observing byte `0x03` wait via the daemon maintenance loop rather than invoking the user function.
- `refresh-load-markers.lua`, `finish-load.lua`, `finish-load-w-sec.lua`, `abandon-load.lua`, `abandon-load-w-sec.lua`, and `remove-load-markers.lua` all compare the current Redis value against the caller's exact 17-byte marker before extending, publishing, or deleting. Observing a foreign marker or invalidation block immediately calls `clearLoadMarker()` locally so waiters never refresh another owner's lease.

### Local Owner, Joiners, and `MaintenanceWait`

Within a JVM, `Loader.maint` maps `conn -> (entry-key -> Load)`. The first local thread inserts a `Load` and becomes its owner; subsequent local threads for the same key join `Load.getPromise()` (`RedisPromise`).

One local owner keeps the same `Load` and `RedisPromise` across Redis fetches, maintenance waits, and recomputation retries:

| `MaintenanceWait` Subclass | Condition the Owner Awaits | Timeout |
| :--- | :--- | :--- |
| `MaintenanceWait.ForeignLoad` | Entry key in Redis is no longer a `0x03` load marker | None (interruptible) |
| `MaintenanceWait.InvalidationRecord` | Specific active invalidation record returned by `fetch.lua` clears | `invalidation_wait_timeout` (60s default) |
| `MaintenanceWait.SecondaryIds` | All active invalidations matching a rejected load's secondary IDs clear | `invalidation_wait_timeout` (60s default) |

- Maintenance polling is **status-only**: it never transfers entry values, removes `Load` instances, or completes/rejects `RedisPromise`. It only wakes the waiting owner (`MaintenanceWait.complete`), which then loops back through full `fetch.lua`.
- Local joiners remain parked on `RedisPromise` until the owner delivers a final value, throws an exception, is explicitly invalidated (`Loader.invalidate` / `invalidateByPred`, which delivers `EntryMeta.absent` so `RedisCache.cached` retries), or is cancelled on shutdown (`remove-load-markers!`, which aborts with `CancellationException`).
- **Linearization:** Successful results linearize at the `fetch.lua` call that returns a hit or at the `finish-load*.lua` call that publishes a computed value. Callers already attached to that local `Load` share that result (or validated `do-not-cache` transient result, after removing the `Load` from `loads` so new callers cannot join). Later Redis invalidations affect subsequent calls after `Load` removal, not already-completed loads.

### Why Computations Can Run More Than Once

Load markers provide best-effort single-flight coalescing rather than at-most-once execution:

1. **In-flight secondary-ID invalidation:** If a returned secondary ID is active (`-2`) or its epoch advanced past `validation_epoch` (`-1`), `Loader.get` discards the computed value and retries on the same `Load`.
2. **Unchecked candidate `UNLINK` during secondary invalidation:** `sec-index-finalize.lua` unlinks candidate entry keys from reverse indexes without reading each entry key first. If an indexed entry expired or was cleared and a new load claimed the same key before periodic index cleanup (~4s) pruned the stale reverse record, invalidating the old secondary ID deletes the new load's marker. Another JVM can then claim the miss concurrently while the first loader finishes, sees `COMPLETE_LOAD_MARKER_MISMATCH` (`0`), backs off briefly, and re-fetches.
3. **Epoch-history cutoff pruning:** If more than 16,384 secondary-ID transitions occur while a load is in flight, `sec_id_epochs_key` advances its cutoff field, causing `has_stale_sec_id_epoch` to reject and retry the load even if its specific secondary IDs were not among the invalidated ones.
4. **Direct invalidation or `memo-add!`:** `memo-clear!`, `memo-clear-cache!`, and `putEntries` overwrite or `DEL` the entry key directly, superseding any in-flight marker in other JVMs (or an uninterruptible local calculation).
5. **Lease expiration:** If GC pauses or network partitions prevent the daemon from refreshing a marker within `load_marker_fade`, the marker expires in Redis and another caller claims a new load.

## Read, `ifCached`, and `putEntries` Paths

### `fetch.lua` Reply Protocol

After RESP2 / Carmine `car/parse-raw` decoding (`Lua true -> 1`, `Lua false -> nil`, strings -> `byte[]`), `fetch.lua` returns one of four positional vectors:

| Reply Length | Outcome | Elements (0-indexed) |
| :--- | :--- | :--- |
| `1` | Miss with loading disabled (`load=0`) | `[nil]` |
| `2` | Blocked by active invalidation | `[nil, invalidation-record-key-bytes]` |
| `3` | Existing entry or foreign load marker | `[1, value-or-marker-bytes, legacy-indexed-flag]` |
| `3` | Newly claimed miss | `[nil, our-load-marker-bytes, validation-epoch]` |

 Lua `false` is used instead of `nil` because `nil` truncates Lua array replies in Redis. Callers check `count == 2` before testing slot `0`.

For indexed hits (`0x02`, `0x05`, or `0x01` with `legacy_indexed == 1`), if `active_invalidation_records_key` is non-empty, `fetch.lua` checks whether any of the entry's secondary IDs (from `entry_indexes_key`) appear in an active invalidation hash—adapting between `HKEYS` and 500-key batched `HMGET` based on cardinality—and returns `[nil, invalidation]` instead of serving stale data.

### `ifCached`

`Loader.ifCached` first inspects any local `Load` via `RedisPromise.getNow()` without blocking (returning `EntryMeta.absent` if pending, failed, invalidated, or `do-not-cache`). Otherwise it calls `fetch.lua` with `load=0`: misses never install load markers, foreign `0x03` markers and active-invalidation blocks return `EntryMeta.absent` immediately, and valid hits refresh `fade` if configured.

### `addEntries` / `putEntries`

`Loader.putEntries` writes plain entries in batches of 100 grouped by expiry (`bulk-set.lua` / `put-value.lua`) and writes indexed entries individually via `put-value-w-sec.lua`. Every write clears obsolete reverse-index memberships first (`clear-old-indexes.lua` or `write_value_and_index`) so stale index pointers cannot later delete a replacement value. `put-value-w-sec.lua` checks `invalidation_active` and silently skips (`-2`) if any of the entry's secondary IDs are currently locked by `with-invalidation`.

## Secondary-Index Invalidation Protocol

Secondary-ID invalidation combines three Redis mechanisms:

| Mechanism | Purpose |
| :--- | :--- |
| Secondary indexes (`id_key` <-> `entry_indexes_key`) | Delete already-stored entries matching invalidated IDs. |
| Secondary-ID epochs (`epoch_key` + `sec_id_epochs_key`) | Reject in-flight indexed loads that started before an invalidation transition. |
| Active invalidation records (`active_invalidation_records_key`) | Withhold matching cached hits and block publication during `with-invalidation` write intervals. |

### Start and Finalize Scripts

- **`sec-index-start.lua`** (used when entering `with-invalidation`):
  1. Increments `epoch_key`.
  2. Records the new epoch for each invalidated ID in `sec_id_epochs_key` (pruning if over `16,384` fields).
  3. Populates a leased hash `invalidation` containing the affected `id_key`s, adds it to `active_invalidation_records_key`, and sets `PEXPIRE active-fade-ms`.
- **`sec-index-finalize.lua`** (used when exiting `with-invalidation` or running `memo-clear-sec-id!`):
  1. In normal finalization, checks whether the active-invalidation hash still exists. Startup rollback skips this check.
  2. Increments `epoch_key` and records the new epoch for all affected IDs (even when `invalidate=0` on a failed `with-invalidation` body, ensuring overlapping loads still detect the interval after the active record is removed).
  3. When `invalidate=1`: collects distinct `entry_indexes_key`s from all invalidated `id_key` sets, reads each reverse hash with `HGETALL`, verifies it still references at least one invalidated ID, unlinks matching entry keys and reverse hashes in batches of 500, removes reverse pointers from surviving `id_key` sets (cleaning up newly empty sets from `indexes_key`), and unlinks the invalidated `id_key` sets.
  4. Removes the invalidated IDs from the `invalidation` hash and removes `invalidation` from `active_invalidation_records_key` when empty. Returns the new epoch and the lease status so the caller can report a lost lease after cleanup.

### Bounded Epoch History

`record-sec-id-epochs.lua` bounds `sec_id_epochs_key` to `16,384` secondary-ID fields plus one cutoff field keyed by `sec_id_epochs_key` itself:

- When adding a transition would exceed `16,384` fields, the hash is cleared and rebuilt with only the current transition's IDs and the cutoff set to `epoch - 1` (or just the cutoff set to `epoch` if the single transition itself exceeds `16,384` IDs).
- `has_stale_sec_id_epoch` checks both the cutoff field and the load's returned `id_key`s in batched `HMGET` calls, rejecting whenever any value is strictly greater than `validation_epoch`.

### In-Flight Completion Validation

When an indexed load finishes computing, `finish-load-w-sec.lua` (or `abandon-load-w-sec.lua` for indexed `do-not-cache` results) executes atomically:

1. If `GET k ~= load_marker`, return `0` (`COMPLETE_LOAD_MARKER_MISMATCH`).
2. If `invalidation_active` matches any returned secondary ID, return `-2` (`COMPLETE_LOAD_ACTIVE_INVALIDATION`) **without** deleting the load marker—keeping foreign JVMs coalesced behind this owner while it awaits `MaintenanceWait.SecondaryIds`, abandons its marker, and retries.
3. If `has_stale_sec_id_epoch` is true, `DEL k` and return `-1` (`COMPLETE_LOAD_STALE_SEC_ID`) so the owner retries immediately.
4. Otherwise write the envelope and update forward/reverse indexes (`write_value_and_index`) or delete the marker (`abandon-load-w-sec.lua`), returning `1` (`COMPLETE_LOAD_STORED`).

## Maintenance Daemon and Domain Lifecycle

`memento.redis.poll.daemon` runs a single daemon thread (`"Memento Daemon"`) waking every `daemon_interval` (default 40ms). Startup validates that `daemon_interval` does not exceed one third of either `load_marker_fade` or `active_invalidation_fade` so leases receive multiple refresh opportunities before expiry.

On each tick, due tasks run across active connections (using `util/run-parallel!` when multiple connections are active):

1. **Active-invalidation lease refresh** (every `active_invalidation_fade / 3`): extends `PEXPIRE` on every `with-invalidation` record owned by this JVM. A missing lease is logged if its domain is still registered under that invalidation token after rechecking under the lifecycle lock.
2. **Foreign-load polling & load-marker refresh** (every tick; marker refresh every `1000` ms):
   - Refreshes non-null owned/candidate markers via `refresh-load-markers.lua` in batches of 1,000.
   - Polls `MaintenanceWait.ForeignLoad` keys via `cached-entries.lua`, which inspects only byte 1 (`GETRANGE key 0 0`) and returns 1-based indices of keys no longer holding `0x03`, avoiding value payload copies.
3. **Invalidation-wait polling** (every `invalidation_poll`, default 40ms): groups `InvalidationRecord` and `SecondaryIds` waits by connection and `active_invalidation_records_key`, deduplicates watched record keys and `id_key`s, and checks them in one atomic `invalidation-statuses.lua` call per domain. Waits are signaled only if both the `Load` and `MaintenanceWait` references still match.
4. **Secondary-index cleanup** (every `sec_index_interval`, default 4071ms): runs off the daemon loop in at most one background `future` at a time. `clean-up-expired.lua` samples index sets (`SRANDMEMBER`) and deletes reverse hashes whose referenced entry key no longer exists; if over 20% of sampled memberships are stale, it immediately re-samples until the backlog drains.

### Connection Target Registration

`memento.redis.sec-index` tracks invalidation and cleanup domains by `[conn-target sec-indexes-key]`, where `conn-target` normalizes a Carmine `:spec` down to `{:host :port :db}` (ignoring pool objects, credentials, timeouts, and SSL/instrumentation callbacks):

- Cache creation eagerly resolves and registers its initial non-nil connection so write-only invalidator JVMs participate in `memo-clear-sec-id!` and `with-invalidation` before any cache read occurs.
- Resolvers that returned `nil` at cache creation are held weakly until registration and checked again before secondary-ID invalidation starts.
- Replacing a closed Carmine `ConnectionPool` with a fresh pool for the same `{:host :port :db}` updates the domain's connection in place (including lazily from registered `IDeref`/fn sources if invalidation runs before the next cache read).
- `memento.redis/retire-conn!` increments `retirement-epoch` and removes all domain/index registrations for that `conn-target` so closed pools are never contacted again unless re-registered by a subsequent live cache call.
