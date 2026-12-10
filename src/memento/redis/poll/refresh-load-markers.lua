if #KEYS == 0 then
  return
end
local batch_size = 500
local fade_sec = tonumber(ARGV[#ARGV])
for first = 1, #KEYS, batch_size do
  local last = math.min(first + batch_size - 1, #KEYS)
  local values = redis.call('mget', unpack(KEYS, first, last))
  for i = 1, #values do
    local key_idx = first + i - 1
    if values[i] == ARGV[key_idx] then
      -- only refresh load marker if it is still ours
      redis.call('expire', KEYS[key_idx], fade_sec)
    end
  end
end
