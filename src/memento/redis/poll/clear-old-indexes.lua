local entry_field = '__memento_entry__'
local batch_size = 500

local function clear_old_indexes(entry_indexes, indexes)
  local old_indexes = redis.call('hkeys', entry_indexes)
  if #old_indexes == 0 then
    return
  end
  local empty_indexes = {}
  for i = 1, #old_indexes do
    local old_index = old_indexes[i]
    if old_index ~= entry_field then
      redis.call('srem', old_index, entry_indexes)
      if redis.call('scard', old_index) == 0 then
        empty_indexes[#empty_indexes + 1] = old_index
      end
    end
  end
  for first = 1, #empty_indexes, batch_size do
    redis.call('srem', indexes,
      unpack(empty_indexes, first, math.min(first + batch_size - 1, #empty_indexes)))
  end
  redis.call('unlink', entry_indexes)
end
