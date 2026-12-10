-- finish load with secondary indexes
-- keys are [k, indexes-key, epoch-key, sec-id-epochs-key, active-invalidation-records-key,
--           entry-sec-index-key, id-key1, id-key2, ....]
-- values are a map
local ttl = tonumber(_:ttl-ms)
local k = KEYS[1]
local indexes = KEYS[2]
local sec_id_epochs_key = KEYS[4]
local active_invalidations_key = KEYS[5]
local entry_indexes = KEYS[6]

-- Loader path: we placed a load marker in `k` via fetch.lua and captured the
-- cache's validation_epoch at that moment. Only finalize if the load marker
-- is still ours (no one invalidated/overwrote in between) AND no secondary ID was
-- invalidated since we started loading.
if redis.call('get', k) ~= _:load-marker then
  return 0
end
local validation_epoch = tonumber(_:validation-epoch)
if invalidation_active(active_invalidations_key, 7) then
  return -2
end
if has_stale_sec_id_epoch(sec_id_epochs_key, validation_epoch, 7) then
  -- A secondary ID we depend on was invalidated mid-load. Drop our load marker so
  -- joiners stop waiting on it.
  redis.call('del', k)
  return -1
end
write_value_and_index(k, indexes, entry_indexes, _:v, ttl, 7)
return 1
