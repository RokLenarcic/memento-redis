-- Reply shapes after RESP2/Carmine decoding (Java indexes are zero-based):
-- 1 element:  [null]                         missing, loading disabled
-- 2 elements: [null, record-key-bytes]        blocked by active invalidation
-- 3 elements: [1, value-or-marker-bytes, legacy-indexed (0 or 1)] existing key
--             [null, our-marker-bytes, epoch] newly claimed miss
-- Check length 2 before interpreting the presence flag. Lua false preserves a
-- null array element; Lua nil would truncate the reply at that position.
local load_marker = _:load-marker
local fade = tonumber(_:fade-ms)
local entry_field = '__memento_entry__'
local batch_size = 500
local ret = redis.call('get', _:k)

if ret then
  local first_byte = ret:byte(1)
  local legacy_indexed = 0
  if first_byte ~= 0x03 then
    -- Earlier versions wrote indexed loads as plain envelopes, with IDs only in
    -- the reverse index. Tell callers that the value cannot be promoted to another tier.
    local indexed = (first_byte == 0x02 or first_byte == 0x05)
    if first_byte == 0x01 then
      legacy_indexed = redis.call('hexists', _:entry-indexes-key, entry_field)
      indexed = (legacy_indexed == 1)
    end
    if indexed then
      local active_invalidations = redis.call('smembers', _:active-invalidation-records-key)
      if #active_invalidations > 0 then
        local entry_len = redis.call('hlen', _:entry-indexes-key)
        if entry_len > 1 then
          local entry_id_count = entry_len - 1
          local entry_sec_ids = nil
          for i = 1, #active_invalidations do
            local invalidation = active_invalidations[i]
            local inv_len = redis.call('hlen', invalidation)
            if inv_len == 0 then
              redis.call('srem', _:active-invalidation-records-key, invalidation)
            elseif inv_len < entry_id_count then
              local inv_ids = redis.call('hkeys', invalidation)
              if #inv_ids == 1 then
                if redis.call('hexists', _:entry-indexes-key, inv_ids[1]) == 1 then
                  return {false, invalidation}
                end
              else
                for first = 1, #inv_ids, batch_size do
                  local memberships = redis.call('hmget', _:entry-indexes-key,
                    unpack(inv_ids, first, math.min(first + batch_size - 1, #inv_ids)))
                  for j = 1, #memberships do
                    if memberships[j] then
                      return {false, invalidation}
                    end
                  end
                end
              end
            else
              if not entry_sec_ids then
                local entry_fields = redis.call('hkeys', _:entry-indexes-key)
                entry_sec_ids = {}
                for j = 1, #entry_fields do
                  local field = entry_fields[j]
                  if field ~= entry_field then
                    entry_sec_ids[#entry_sec_ids + 1] = field
                  end
                end
              end
              if #entry_sec_ids == 1 then
                if redis.call('hexists', invalidation, entry_sec_ids[1]) == 1 then
                  return {false, invalidation}
                end
              else
                for first = 1, #entry_sec_ids, batch_size do
                  local memberships = redis.call('hmget', invalidation,
                    unpack(entry_sec_ids, first, math.min(first + batch_size - 1, #entry_sec_ids)))
                  for j = 1, #memberships do
                    if memberships[j] then
                      return {false, invalidation}
                    end
                  end
                end
              end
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
