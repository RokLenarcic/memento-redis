local batch_size = 500

local function hset_keys_in_batches(hash_key, value, first_id, extra_field, extra_value)
  if first_id == #KEYS and extra_field == nil then
    redis.call('hset', hash_key, KEYS[first_id], value)
    return
  end
  local first_extra = extra_field ~= nil
  for first = first_id, #KEYS, batch_size do
    local last = math.min(first + batch_size - 1, #KEYS)
    local fields = {}
    if first_extra then
      fields[1] = extra_field
      fields[2] = extra_value
      first_extra = false
    end
    for i = first, last do
      fields[#fields + 1] = KEYS[i]
      fields[#fields + 1] = value
    end
    redis.call('hset', hash_key, unpack(fields))
  end
  if first_extra then
    redis.call('hset', hash_key, extra_field, extra_value)
  end
end

local function record_sec_id_epochs(epochs_key, epoch, first_id, limit)
  -- The hash key itself is a reserved field for the cutoff. It cannot also
  -- be a secondary ID's Redis key: those keys hold sets, not this hash.
  local keep_current_ids = #KEYS - first_id + 1 <= limit
  local cutoff = epoch
  if keep_current_ids then
    hset_keys_in_batches(epochs_key, epoch, first_id)
    local size = redis.call('hlen', epochs_key)
    if size <= limit or (size == limit + 1 and redis.call('hexists', epochs_key, epochs_key) == 1) then
      return
    end
    -- Keep the current transition's IDs. All discarded epochs are older.
    cutoff = epoch - 1
  end

  redis.call('unlink', epochs_key)
  if keep_current_ids then
    hset_keys_in_batches(epochs_key, epoch, first_id, epochs_key, cutoff)
  else
    redis.call('hset', epochs_key, epochs_key, cutoff)
  end
end
