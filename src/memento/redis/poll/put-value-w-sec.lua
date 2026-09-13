-- explicit put with secondary indexes
-- keys are [k, indexes-key, epoch-key, sec-id-epochs-key, active-invalidation-records-key,
--           entry-sec-index-key, id-key1, id-key2, ....]
local ttl = tonumber(_:ttl-ms)
local k = KEYS[1]
local indexes = KEYS[2]
local active_invalidations_key = KEYS[5]
local entry_indexes = KEYS[6]
local entry_field = '__memento_entry__'

if redis.call('scard', active_invalidations_key) > 0 then
  local active_invalidations = redis.call('smembers', active_invalidations_key)
  for i = 1, #active_invalidations do
    local invalidation = active_invalidations[i]
    if redis.call('exists', invalidation) == 0 then
      redis.call('srem', active_invalidations_key, invalidation)
    else
      for j = 7, #KEYS do
        if redis.call('hexists', invalidation, KEYS[j]) == 1 then
          return -2
        end
      end
    end
  end
end

local old_indexes = redis.call('hkeys', entry_indexes)
for i = 1, #old_indexes do
  local old_index = old_indexes[i]
  if old_index ~= entry_field then
    redis.call('srem', old_index, entry_indexes)
    if redis.call('scard', old_index) == 0 then
      redis.call('del', old_index)
      redis.call('srem', indexes, old_index)
    end
  end
end
if #old_indexes > 0 then
  redis.call('del', entry_indexes)
end

if ttl > 0 then
  redis.call('set', k, _:v, 'PX', _:ttl-ms)
else
  redis.call('set', k, _:v)
end

redis.call('hset', entry_indexes, entry_field, k)
for i = 7, #KEYS do
  redis.call('sadd', KEYS[i], entry_indexes)
  redis.call('sadd', indexes, KEYS[i])
  redis.call('hset', entry_indexes, KEYS[i], 1)
end

return 1;
