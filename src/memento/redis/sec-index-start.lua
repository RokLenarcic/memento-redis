if #KEYS < 5 then
  return tonumber(redis.call('get', KEYS[1]) or '0')
end

local epoch = redis.call('incr', KEYS[1])
local sec_id_epochs_key = KEYS[2]
local active_invalidations = KEYS[3]
local invalidation = KEYS[4]

record_sec_id_epochs(sec_id_epochs_key, epoch, 5, tonumber(_:sec-id-epoch-limit))
hset_keys_in_batches(invalidation, 1, 5)

redis.call('sadd', active_invalidations, invalidation)
redis.call('pexpire', invalidation, tonumber(_:active-fade-ms))
return epoch
