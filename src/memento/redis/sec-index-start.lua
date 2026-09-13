local epoch = redis.call('incr', KEYS[1])
local sec_id_epochs_key = KEYS[2]
local active_invalidations = KEYS[3]
local invalidation = KEYS[4]

for i = 5, #KEYS do
  redis.call('hset', sec_id_epochs_key, KEYS[i], epoch)
  redis.call('hset', invalidation, KEYS[i], 1)
end

redis.call('sadd', active_invalidations, invalidation)
redis.call('pexpire', invalidation, tonumber(_:active-fade-ms))
return epoch
