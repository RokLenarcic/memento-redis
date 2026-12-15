local epoch_key = KEYS[1]
local sec_id_epochs_key = KEYS[2]
local active_invalidations = KEYS[3]
local invalidation = KEYS[4]
local indexes = KEYS[5]
local lease_present = 1
if _:require-lease == "1" then
  lease_present = redis.call('exists', invalidation)
end
local epoch = redis.call('incr', epoch_key)
local entry_field = '__memento_entry__'

local function call_in_batches(command, key, values)
  for i = 1, #values, batch_size do
    redis.call(command, key, unpack(values, i, math.min(i + batch_size - 1, #values)))
  end
end

local function unlink_in_batches(values)
  for i = 1, #values, batch_size do
    redis.call('unlink', unpack(values, i, math.min(i + batch_size - 1, #values)))
  end
end

local invalidated_indexes = {}
local invalidated_index_keys = {}
record_sec_id_epochs(sec_id_epochs_key, epoch, 6, tonumber(_:sec-id-epoch-limit))
for i = 6, #KEYS do
  local sec_id = KEYS[i]
  if not invalidated_indexes[sec_id] then
    invalidated_indexes[sec_id] = true
    invalidated_index_keys[#invalidated_index_keys + 1] = sec_id
  end
end

if _:invalidate == "1" then
  local candidate_keys
  if #invalidated_index_keys == 1 then
    candidate_keys = redis.call('smembers', invalidated_index_keys[1])
  else
    local candidates = {}
    candidate_keys = {}
    for i = 1, #invalidated_index_keys do
      local entry_indexes = redis.call('smembers', invalidated_index_keys[i])
      for j = 1, #entry_indexes do
        local reverse = entry_indexes[j]
        if not candidates[reverse] then
          candidates[reverse] = true
          candidate_keys[#candidate_keys + 1] = reverse
        end
      end
    end
  end

  local keys_to_delete = {}
  local removals = {}
  for i = 1, #candidate_keys do
    local reverse = candidate_keys[i]
    local reverse_fields = redis.call('hgetall', reverse)
    local current = false
    local entry = nil
    for j = 1, #reverse_fields, 2 do
      local field = reverse_fields[j]
      if field == entry_field then
        entry = reverse_fields[j + 1]
      elseif invalidated_indexes[field] then
        current = true
      end
      if entry and current then
        break
      end
    end

    if current then
      if entry then
        keys_to_delete[#keys_to_delete + 1] = entry
      end
      keys_to_delete[#keys_to_delete + 1] = reverse
      if not (#reverse_fields == 4 and entry) then
        for j = 1, #reverse_fields, 2 do
          local entry_index = reverse_fields[j]
          if entry_index ~= entry_field and not invalidated_indexes[entry_index] then
            local members = removals[entry_index]
            if not members then
              members = {}
              removals[entry_index] = members
            end
            members[#members + 1] = reverse
          end
        end
      end
    end
  end

  unlink_in_batches(keys_to_delete)

  local empty_indexes = {}
  for entry_index, members in pairs(removals) do
    call_in_batches('srem', entry_index, members)
    if redis.call('scard', entry_index) == 0 then
      empty_indexes[#empty_indexes + 1] = entry_index
    end
  end
  if #empty_indexes > 0 then
    call_in_batches('srem', indexes, empty_indexes)
  end

  unlink_in_batches(invalidated_index_keys)
  call_in_batches('srem', indexes, invalidated_index_keys)
end

call_in_batches('hdel', invalidation, invalidated_index_keys)

if redis.call('hlen', invalidation) == 0 then
  redis.call('srem', active_invalidations, invalidation)
end
return {epoch, lease_present}
