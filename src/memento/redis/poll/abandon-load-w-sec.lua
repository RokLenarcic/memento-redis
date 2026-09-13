-- abandon an indexed no-cache load only if the marker is still ours and no secondary ID
-- was invalidated since fetch.lua captured validation_epoch
local k = KEYS[1]
local sec_id_epochs_key = KEYS[4]
local active_invalidations_key = KEYS[5]
local batch_size = 500

if redis.call('get', k) ~= _:load-marker then
  return 0
end

-- SMEMBERS also handles an empty set. Check active invalidations before epochs:
-- an active match must retain our marker while the caller waits for completion.
local active_invalidations = redis.call('smembers', active_invalidations_key)
for i = 1, #active_invalidations do
  local invalidation = active_invalidations[i]
  if redis.call('exists', invalidation) == 0 then
    redis.call('srem', active_invalidations_key, invalidation)
  else
    for first = 7, #KEYS, batch_size do
      local memberships = redis.call('hmget', invalidation,
        unpack(KEYS, first, math.min(first + batch_size - 1, #KEYS)))
      for j = 1, #memberships do
        if memberships[j] then
          return -2
        end
      end
    end
  end
end

-- Fetch epochs in bounded batches to avoid per-ID commands and unpack limits.
local validation_epoch = tonumber(_:validation-epoch)
for first = 7, #KEYS, batch_size do
  local epochs = redis.call('hmget', sec_id_epochs_key,
    unpack(KEYS, first, math.min(first + batch_size - 1, #KEYS)))
  for i = 1, #epochs do
    if tonumber(epochs[i] or '-1') > validation_epoch then
      redis.call('del', k)
      return -1
    end
  end
end

redis.call('del', k)
return 1
