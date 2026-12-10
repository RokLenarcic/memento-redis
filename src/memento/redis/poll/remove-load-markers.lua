if #KEYS == 0 then
  return 0
end
local batch_size = 500
local deleted = 0
for first = 1, #KEYS, batch_size do
  local last = math.min(first + batch_size - 1, #KEYS)
  local values = redis.call('mget', unpack(KEYS, first, last))
  local to_del = {}
  for i = 1, #values do
    local key_idx = first + i - 1
    if values[i] == ARGV[key_idx] then
      -- only remove load marker if it is still ours
      to_del[#to_del + 1] = KEYS[key_idx]
    end
  end
  if #to_del > 0 then
    deleted = deleted + redis.call('del', unpack(to_del))
  end
end
return deleted
