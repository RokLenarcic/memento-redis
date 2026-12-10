local entry_field = '__memento_entry__'
local batch_size = 500

local function call_in_batches(command, key, values)
  for first = 1, #values, batch_size do
    redis.call(command, key, unpack(values, first, math.min(first + batch_size - 1, #values)))
  end
end

local function hset_list_in_batches(hash_key, list, extra_field, extra_value)
  local first_extra = extra_field ~= nil
  for first = 1, #list, batch_size do
    local last = math.min(first + batch_size - 1, #list)
    local fields = {}
    if first_extra then
      fields[1] = extra_field
      fields[2] = extra_value
      first_extra = false
    end
    for i = first, last do
      fields[#fields + 1] = list[i]
      fields[#fields + 1] = 1
    end
    redis.call('hset', hash_key, unpack(fields))
  end
  if first_extra then
    redis.call('hset', hash_key, extra_field, extra_value)
  end
end

local function invalidation_active(active_invalidations_key, first_id)
  local active_invalidations = redis.call('smembers', active_invalidations_key)
  if #active_invalidations == 0 then
    return false
  end
  local id_count = #KEYS - first_id + 1
  if id_count <= 0 then
    return false
  end
  local key_set = nil
  for i = 1, #active_invalidations do
    local invalidation = active_invalidations[i]
    local inv_len = redis.call('hlen', invalidation)
    if inv_len == 0 then
      redis.call('srem', active_invalidations_key, invalidation)
    elseif inv_len < id_count then
      if not key_set then
        key_set = {}
        for j = first_id, #KEYS do
          key_set[KEYS[j]] = true
        end
      end
      local inv_ids = redis.call('hkeys', invalidation)
      for j = 1, #inv_ids do
        if key_set[inv_ids[j]] then
          return true
        end
      end
    elseif id_count == 1 then
      if redis.call('hexists', invalidation, KEYS[first_id]) == 1 then
        return true
      end
    else
      for first = first_id, #KEYS, batch_size do
        local memberships = redis.call('hmget', invalidation,
          unpack(KEYS, first, math.min(first + batch_size - 1, #KEYS)))
        for j = 1, #memberships do
          if memberships[j] then
            return true
          end
        end
      end
    end
  end
  return false
end

local function has_stale_sec_id_epoch(sec_id_epochs_key, validation_epoch, first_id)
  -- The hash key itself stores the cutoff for discarded epochs. Both cutoff and
  -- per-ID epochs reject when strictly greater than validation_epoch, so check
  -- the cutoff inside the first HMGET batch.
  if first_id > #KEYS then
    return tonumber(redis.call('hget', sec_id_epochs_key, sec_id_epochs_key) or '-1') > validation_epoch
  end
  local first_last = math.min(first_id + batch_size - 2, #KEYS)
  local epochs = redis.call('hmget', sec_id_epochs_key, sec_id_epochs_key,
    unpack(KEYS, first_id, first_last))
  for i = 1, #epochs do
    if tonumber(epochs[i] or '-1') > validation_epoch then
      return true
    end
  end
  for first = first_last + 1, #KEYS, batch_size do
    local batch_epochs = redis.call('hmget', sec_id_epochs_key,
      unpack(KEYS, first, math.min(first + batch_size - 1, #KEYS)))
    for i = 1, #batch_epochs do
      if tonumber(batch_epochs[i] or '-1') > validation_epoch then
        return true
      end
    end
  end
  return false
end

local function write_value_and_index(k, indexes, entry_indexes, v, ttl, first_id)
  local old_indexes = redis.call('hkeys', entry_indexes)
  if ttl > 0 then
    redis.call('set', k, v, 'PX', ttl)
  else
    redis.call('set', k, v)
  end

  if #old_indexes == 0 then
    for i = first_id, #KEYS do
      redis.call('sadd', KEYS[i], entry_indexes)
    end
    for first = first_id, #KEYS, batch_size do
      local last = math.min(first + batch_size - 1, #KEYS)
      redis.call('sadd', indexes, unpack(KEYS, first, last))
      local fields = {}
      if first == first_id then
        fields[1] = entry_field
        fields[2] = k
      end
      for i = first, last do
        fields[#fields + 1] = KEYS[i]
        fields[#fields + 1] = 1
      end
      redis.call('hset', entry_indexes, unpack(fields))
    end
    return
  end

  local new_set = {}
  local new_list = {}
  for i = first_id, #KEYS do
    local id = KEYS[i]
    if not new_set[id] then
      new_set[id] = true
      new_list[#new_list + 1] = id
    end
  end

  local has_entry_field = false
  local old_id_count = 0
  local kept_set = {}
  local removed = {}
  for i = 1, #old_indexes do
    local old_index = old_indexes[i]
    if old_index == entry_field then
      has_entry_field = true
    else
      old_id_count = old_id_count + 1
      if new_set[old_index] then
        kept_set[old_index] = true
      else
        removed[#removed + 1] = old_index
      end
    end
  end

  if #removed > 0 then
    local empty_indexes = {}
    for i = 1, #removed do
      local old_index = removed[i]
      redis.call('srem', old_index, entry_indexes)
      if redis.call('scard', old_index) == 0 then
        empty_indexes[#empty_indexes + 1] = old_index
      end
    end
    if #empty_indexes > 0 then
      call_in_batches('srem', indexes, empty_indexes)
    end
  end

  if #removed == old_id_count then
    redis.call('unlink', entry_indexes)
    for i = 1, #new_list do
      redis.call('sadd', new_list[i], entry_indexes)
    end
    call_in_batches('sadd', indexes, new_list)
    hset_list_in_batches(entry_indexes, new_list, entry_field, k)
    return
  end

  if #removed > 0 then
    call_in_batches('hdel', entry_indexes, removed)
  end

  local added = {}
  for i = 1, #new_list do
    local id = new_list[i]
    if not kept_set[id] then
      added[#added + 1] = id
    end
  end

  if #added > 0 then
    for i = 1, #added do
      redis.call('sadd', added[i], entry_indexes)
    end
    call_in_batches('sadd', indexes, added)
  end

  if #added > 0 or not has_entry_field then
    if has_entry_field then
      hset_list_in_batches(entry_indexes, added)
    else
      hset_list_in_batches(entry_indexes, added, entry_field, k)
    end
  end
end
