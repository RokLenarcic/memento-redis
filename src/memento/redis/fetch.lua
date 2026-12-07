-- Reply shapes after RESP2/Carmine decoding (Java indexes are zero-based):
-- 1 element:  [null]                         missing, loading disabled
-- 2 elements: [null, record-key-bytes]        blocked by active invalidation
-- 3 elements: [1, value-or-marker-bytes, legacy-indexed (0 or 1)] existing key
--             [null, our-marker-bytes, epoch] newly claimed miss
-- Check length 2 before interpreting the presence flag. Lua false preserves a
-- null array element; Lua nil would truncate the reply at that position.
local load_marker = _:load-marker;
local fade = tonumber(_:fade-ms)
local ret = redis.call('get', _:k)

if ret then
  if ret:byte(1) ~= 0x03 then
    if redis.call('scard', _:active-invalidation-records-key) > 0 then
        local active_invalidations = redis.call('smembers', _:active-invalidation-records-key)
      for i = 1, #active_invalidations do
        local invalidation = active_invalidations[i]
        if redis.call('exists', invalidation) == 0 then
          redis.call('srem', _:active-invalidation-records-key, invalidation)
        else
          local sec_ids = redis.call('hkeys', invalidation)
          for j = 1, #sec_ids do
            if redis.call('sismember', sec_ids[j], _:entry-indexes-key) == 1 then
              return {false, invalidation}
            end
          end
        end
      end
    end
    if fade > 0 then
      -- if both ttl and fade are set, then fade cannot extend expire after write expiration
      -- fade must be smaller than ttl otherwise fade is useless, enforce this elsewhere though
      redis.call('pexpire', _:k, fade)
    end
  end
  -- Earlier versions wrote indexed loads as plain envelopes, with IDs only in
  -- the reverse index. Tell callers that the value cannot be promoted to another tier.
  local legacy_indexed = 0
  if ret:byte(1) == 0x01 then
    legacy_indexed = redis.call('hexists', _:entry-indexes-key, '__memento_entry__')
  end
  return {true, ret, legacy_indexed}
else
  if _:load == "0" then
    return {false}
  else
    local validation_epoch = tonumber(redis.call('get', _:epoch-key) or '0')
    redis.call('set', _:k, load_marker, 'PX', tonumber(_:load-ms))
    return {false, load_marker, validation_epoch}
  end
end
