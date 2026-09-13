local cnt = #ARGV
local ttl = tonumber(ARGV[cnt])
local indexes = KEYS[1]
local entry_field = ARGV[cnt - 1]

-- The common unlimited-TTL plain-to-plain batch has no reverse records. Avoid
-- one HKEYS and one SET per entry by checking all reverse hashes at once and
-- publishing the batch with MSET. Any reverse record needs eager index cleanup.
if ttl <= 0 then
  local reverse_keys = {}
  for i = 3, #KEYS, 2 do
    reverse_keys[#reverse_keys + 1] = KEYS[i]
  end
  if redis.call('exists', unpack(reverse_keys)) == 0 then
    local writes = {}
    local value_index = 1
    for i = 2, #KEYS, 2 do
      writes[#writes + 1] = KEYS[i]
      writes[#writes + 1] = ARGV[value_index]
      value_index = value_index + 1
    end
    redis.call('mset', unpack(writes))
    return
  end
end

local value_index = 1
for i = 2, #KEYS, 2 do
  local k = KEYS[i]
  local entry_indexes = KEYS[i + 1]
  local old_indexes = redis.call('hkeys', entry_indexes)
  for j = 1, #old_indexes do
    local old_index = old_indexes[j]
    if old_index ~= entry_field then
      redis.call('srem', old_index, entry_indexes)
      if redis.call('scard', old_index) == 0 then
        redis.call('del', old_index)
        redis.call('srem', indexes, old_index)
      end
    end
  end
  if #old_indexes > 0 then
    redis.call('del', entry_indexes)
  end
  if ttl > 0 then
    redis.call('set', k, ARGV[value_index], 'PX', ttl)
  else
    redis.call('set', k, ARGV[value_index])
  end
  value_index = value_index + 1
end
