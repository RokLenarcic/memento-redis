-- abandon an indexed no-cache load only if the marker is still ours and no secondary ID
-- was invalidated since fetch.lua captured validation_epoch
local k = KEYS[1]
local sec_id_epochs_key = KEYS[4]
local active_invalidations_key = KEYS[5]

if redis.call('get', k) ~= _:load-marker then
  return 0
end

-- Check active invalidations before epochs: an active match must retain our
-- marker while the caller waits for completion.
if invalidation_active(active_invalidations_key, 7) then
  return -2
end

local validation_epoch = tonumber(_:validation-epoch)
if has_stale_sec_id_epoch(sec_id_epochs_key, validation_epoch, 7) then
  redis.call('del', k)
  return -1
end

redis.call('del', k)
return 1
