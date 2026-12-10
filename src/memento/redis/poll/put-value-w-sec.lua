-- explicit put with secondary indexes
-- keys are [k, indexes-key, epoch-key, sec-id-epochs-key, active-invalidation-records-key,
--           entry-sec-index-key, id-key1, id-key2, ....]
local ttl = tonumber(_:ttl-ms)
local k = KEYS[1]
local indexes = KEYS[2]
local active_invalidations_key = KEYS[5]
local entry_indexes = KEYS[6]

if invalidation_active(active_invalidations_key, 7) then
  return -2
end

write_value_and_index(k, indexes, entry_indexes, _:v, ttl, 7)
return 1
