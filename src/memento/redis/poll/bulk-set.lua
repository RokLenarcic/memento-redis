if #KEYS < 2 then
  return
end

local ttl = tonumber(ARGV[#ARGV])
local indexes = KEYS[1]
local entry_field = '__memento_entry__'
local batch_size = 500

local function call_in_batches(command, key, values)
  for first = 1, #values, batch_size do
    redis.call(command, key, unpack(values, first, math.min(first + batch_size - 1, #values)))
  end
end

local reverse_keys = {}
for i = 3, #KEYS, 2 do
  reverse_keys[#reverse_keys + 1] = KEYS[i]
end

local existing_reverses = {}
local existing_reverse_set = {}
local function collect_existing_reverses(first, last, present)
  if present == 0 then
    return
  end
  if present == last - first + 1 then
    for i = first, last do
      local rev = reverse_keys[i]
      if not existing_reverse_set[rev] then
        existing_reverse_set[rev] = true
        existing_reverses[#existing_reverses + 1] = rev
      end
    end
    return
  end
  local mid = math.floor((first + last) / 2)
  local left_present = redis.call('exists', unpack(reverse_keys, first, mid))
  collect_existing_reverses(first, mid, left_present)
  collect_existing_reverses(mid + 1, last, present - left_present)
end

for first = 1, #reverse_keys, batch_size do
  local last = math.min(first + batch_size - 1, #reverse_keys)
  local present = redis.call('exists', unpack(reverse_keys, first, last))
  collect_existing_reverses(first, last, present)
end

if #existing_reverses > 0 then
  local removals = {}
  for i = 1, #existing_reverses do
    local entry_indexes = existing_reverses[i]
    local old_indexes = redis.call('hkeys', entry_indexes)
    for j = 1, #old_indexes do
      local old_index = old_indexes[j]
      if old_index ~= entry_field then
        local members = removals[old_index]
        if not members then
          members = {}
          removals[old_index] = members
        end
        members[#members + 1] = entry_indexes
      end
    end
  end

  local empty_indexes = {}
  for old_index, members in pairs(removals) do
    call_in_batches('srem', old_index, members)
    if redis.call('scard', old_index) == 0 then
      empty_indexes[#empty_indexes + 1] = old_index
    end
  end
  if #empty_indexes > 0 then
    call_in_batches('srem', indexes, empty_indexes)
  end
  for first = 1, #existing_reverses, batch_size do
    redis.call('unlink', unpack(existing_reverses, first, math.min(first + batch_size - 1, #existing_reverses)))
  end
end

if ttl <= 0 then
  local entry_count = (#KEYS - 1) / 2
  for first = 1, entry_count, batch_size do
    local last = math.min(first + batch_size - 1, entry_count)
    local writes = {}
    for idx = first, last do
      writes[#writes + 1] = KEYS[idx * 2]
      writes[#writes + 1] = ARGV[idx]
    end
    redis.call('mset', unpack(writes))
  end
else
  local value_index = 1
  for i = 2, #KEYS, 2 do
    redis.call('set', KEYS[i], ARGV[value_index], 'PX', ttl)
    value_index = value_index + 1
  end
end
