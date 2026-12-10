# Memento Redis repository review

**Reviewed:** `f252eac` on `main`, three commits ahead of `origin/main`.

Fix key identity and invalidation before releasing 3.1. Ordinary calls and lookups can disagree about the key, the digest helpers can return another input’s cached value, and a custom key generator can cause a clear to delete another function’s entries.

The initial review ran the existing suite against isolated Redis instances: **144 tests and 937 assertions passed**, and it reproduced the five original runtime findings separately. The follow-up compiled the current Java sources with `--release 11` and ran targeted checks without Redis for argument keys, `if-cached` (with a stubbed Redis reply), predicate truthiness, digest inputs, and Carmine’s connection error handling. The full suite was not rerun for the follow-up.

## Findings

### High: Equal secondary IDs can invalidate different Redis keys

Cache a result under `(array-map :a 1 :b 2)`, change the source, then call `memo-clear-sec-id!` with `(array-map :b 2 :a 1)`. The next call still returns the old value. The maps are equal in Clojure, but their Nippy bytes differ. Use a canonical encoding for supported secondary IDs.

The same mismatch occurs with equal values such as `(int 1)` and `(long 1)`, hash sets and sorted sets with the same members, and collections that differ only in metadata. Because lockout and epoch checks use these same encoded IDs, they can miss an active invalidation as well as a completed clear. Define the supported equality semantics before changing the wire format, and cover nested values in the regression tests.

[`src/memento/redis/keys.clj:402–407`](src/memento/redis/keys.clj#L402-L407)

### High: Invocation, `if-cached`, and explicit writes can use different keys

`(f 1)` and `(apply f (list 1))` compute twice. After `(memo-clear! f 1)`, the `apply` form still returns its previously cached result. A direct call supplies an `ArraySeq`, whereas the public `if-cached` macro supplies a `PersistentList`; `(seq args)` preserves that difference, and Nippy writes different bytes. Thus `(if-cached [v (f 1)] v :miss)` can miss immediately after `(f 1)`. Likewise, `memo-add!` with a list argument key can seed a different entry than the equivalent vector key. Normalize the outer sequence across invocation, lookup, add, and clear, and check the default path without a custom `key-fn`.

[`src/memento/redis/cache.clj:115–121`](src/memento/redis/cache.clj#L115-L121) · [`src/memento/redis/keys.clj:371–378`](src/memento/redis/keys.clj#L371-L378)

The outer-sequence fix does not address equality inside key material. For example, if one memoized function uses `mr/hit-detect?` and returns a vector, feeding that value into another Redis-memoized function can create separate entries for the marked hit and the unmarked miss. Non-string segment IDs and cache names also use Nippy serialization. Decide which parts of the default key should follow Clojure equality, and verify `as-map` still exposes usable keys after that change.

[`src/memento/redis/keys.clj:145–161`](src/memento/redis/keys.clj#L145-L161) · [`java/memento/redis/poll/Loader.java:187–204`](java/memento/redis/poll/Loader.java#L187-L204)

### High: The digest helpers give distinct inputs the same cache key

Both `mr/sha1` and `mr/sha256` give `123` and `"123"` the same digest because they hash Carmine’s Redis argument bytes, which stringify numbers. Both also throw on strings beginning with a NUL, even though Nippy can serialize those strings. A key function that hashes a single mixed-type argument can therefore return the cached result for a different input. Hash a type-preserving serialization that matches the documented behavior, and account for the resulting change to existing digest-based keys.

[`src/memento/redis/keys.clj:66–70`](src/memento/redis/keys.clj#L66-L70) · [`src/memento/redis.clj:45–75`](src/memento/redis.clj#L45-L75)

### High: A segment clear can delete neighboring segments

With a custom wildcard matching both `a` and `ab`, `(memo-clear! a)` empties both. `as-map` already handles this case by applying `segment-key?`; the Redis deletion path sends every `SCAN` match to `DEL`. Apply the ownership predicate before deleting, for both segment and cache clears.

The cache-wide version can also delete metadata if the wildcard matches it and `cache-key?` would exclude it. The local cancellation path has a related mismatch: `invalidateByPred` accepts only `Boolean.TRUE`, so a predicate returning a truthy match from `re-find` leaves the load registered. Use Clojure truthiness for both paths.

[`src/memento/redis/cache.clj:29–34`](src/memento/redis/cache.clj#L29-L34) · [`src/memento/redis/cache.clj:55–60`](src/memento/redis/cache.clj#L55-L60) · [`src/memento/redis/util.clj:94–98`](src/memento/redis/util.clj#L94-L98) · [`java/memento/redis/poll/Loader.java:470–484`](java/memento/redis/poll/Loader.java#L470-L484)

### Medium: A supported one-second load lease can expire before renewal

With `memento.redis.load_marker_fade=1`, a single caller’s 2.5-second computation was discarded and run again. Refresh is scheduled every 1,000 ms or later, leaving no margin before expiry. The daemon tick is currently validated against the active invalidation lease only: a 6-second tick can pass with a 30-second invalidation lease even though the default load lease is 5 seconds. Derive the marker refresh cadence from its lease and validate the daemon tick against both refresh deadlines.

[`src/memento/redis/poll/daemon.clj:19–27`](src/memento/redis/poll/daemon.clj#L19-L27) · [`src/memento/redis/poll/daemon.clj:120–131`](src/memento/redis/poll/daemon.clj#L120-L131)

### Medium: `remove-load-markers!` can strand a caller during graceful shutdown

The helper clears the entire maintenance map, including callers waiting for markers owned by another JVM. After the foreign marker was removed, the local caller remained blocked: its wait has no timeout and the daemon no longer tracks it. An owner retrying after its own marker was deleted also keeps using the detached per-connection map and can get stranded on its next foreign wait. Keep the load maps registered until owners exit, or cancel and release detached loads so retries register again. Marker removal should also attempt the remaining connections when one connection fails, then report the failures.

[`src/memento/redis/loader.clj:183–207`](src/memento/redis/loader.clj#L183-L207) · [`java/memento/redis/poll/Loader.java:238–259`](java/memento/redis/poll/Loader.java#L238-L259)

### Medium: A retired Redis connection can break unrelated invalidations

A dynamic `mr/conn` registers each new connection map, but invalidation keeps using every historical connection. If an application replaces and closes an explicitly supplied Carmine pool, subsequent `memo-clear-sec-id!` and `with-invalidation` calls still try the closed pool. Carmine reports `Pool not open`, which aborts the global invalidation start even when a replacement pool can reach the same Redis database. Distinguish an invalidation domain from the pool used to reach it, and provide a way to retire a domain when it is no longer in use. The maintenance loops also schedule work for retained connections with empty load maps; filter those out before dispatching.

[`src/memento/redis/sec_index.clj:31–38`](src/memento/redis/sec_index.clj#L31-L38) · [`src/memento/redis/sec_index.clj:133–167`](src/memento/redis/sec_index.clj#L133-L167) · [`src/memento/redis/loader.clj:90–94`](src/memento/redis/loader.clj#L90-L94) · [`src/memento/redis/loader.clj:168–174`](src/memento/redis/loader.clj#L168-L174)

### Medium: External interruption can prevent marker cleanup

The loader clears an interrupt sent by its own invalidator before abandoning a marker. If application code restores an externally delivered interrupt before throwing, cleanup can instead reach Carmine with the flag still set. An interrupted pool borrow can consume that flag and fail before the marker is deleted, leaving foreign callers waiting for expiry. Preserve external interruption across cleanup. `ifCached` also turns a failed borrow into an ordinary miss without restoring the flag; Carmine wraps the underlying `InterruptedException`, so handling only a direct exception would miss that path.

[`java/memento/redis/poll/Loader.java:391–412`](java/memento/redis/poll/Loader.java#L391-L412) · [`java/memento/redis/poll/Loader.java:426–458`](java/memento/redis/poll/Loader.java#L426-L458) · [`java/memento/redis/poll/RedisPromise.java:88–99`](java/memento/redis/poll/RedisPromise.java#L88-L99)

## Lower-priority findings

- [`nuke!!`](src/memento/redis.clj#L91-L105) silently returns without clearing anything when called on a function with a composed cache, even if one tier is Redis. Document the direct-Redis requirement or explicitly support composed caches.
- [`Loader.ifCached`](java/memento/redis/poll/Loader.java#L426-L449) returns Redis hits without applying `markCached`, despite the [`hit-detect?` contract](src/memento/redis.clj#L115-L118).
- [`complete-load`](src/memento/redis/loader.clj#L254-L267) registers the index namespace for periodic cleanup even if indexed completion was rejected and wrote nothing. Match the success check used by `put-value`.
- The [default ownership predicates](src/memento/redis/keys.clj#L359-L380) re-encode the same prefix per scanned key. Hoist that work per scan if profiling shows it matters.
- [`compile-java`](build.clj#L13-L20) can use `--release 11` to check the JDK 11 API surface and create its default basis without pulling in the test alias during dependency preparation.

## Test coverage

- The public `if-cached` test configures `mc/key-fn vec`, while the default-path tests use `b/if-cached` with `(seq [2])`. Add a public macro test with the default key function, alongside coverage for direct versus `apply` calls, list-keyed `memo-add!`, and the equality and digest cases above. [`test/memento/redis/cache_test.clj:202–212`](test/memento/redis/cache_test.clj#L202-L212) · [`test/memento/redis/cache_test.clj:442–476`](test/memento/redis/cache_test.clj#L442-L476)
- Extend the existing over-matching custom key generator test to cover clear operations, and add a shutdown test with a real waiting owner. The current marker-removal test asserts that the map is emptied without any live waiters. [`test/memento/redis/cache_test.clj:214–265`](test/memento/redis/cache_test.clj#L214-L265) · [`test/memento/redis/loader_test.clj:175–209`](test/memento/redis/loader_test.clj#L175-L209)
- Add coverage for replacing a closed pool and for external interruption during marker cleanup. The existing interruption regression covers cancellation initiated by the loader’s own invalidator. [`test/memento/redis/foreign_wait_test.clj:158–188`](test/memento/redis/foreign_wait_test.clj#L158-L188)
- The coalescing test evaluates its `every?` result without asserting it. The bulk-write TTL check does assert equality, but puts the observed TTL status in the expected map, reversing the failure output. [`test/memento/redis/cache_test.clj:180–188`](test/memento/redis/cache_test.clj#L180-L188) · [`test/memento/redis/loader_test.clj:894–899`](test/memento/redis/loader_test.clj#L894-L899)

## Upgrade guide

The [3.1 upgrade instructions](doc/upgrade.md#upgrading-to-31x) describe a cold cache, but the format change also separates the old and new invalidation keys. During a rolling deployment, a write handled by a 3.0 process can leave a 3.1 entry stale even after the last 3.0 process stops. Put the coordinated-stop requirement in the main 3.1 instructions, alongside the cold-cache note.

The upgraded `nuke!!` cannot find the old keys. Document using the 3.0 cleanup helper before cutover, and add a [3.1 changelog entry](CHANGELOG.md) that points to the upgrade guide.
