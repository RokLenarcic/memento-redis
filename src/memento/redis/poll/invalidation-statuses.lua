-- KEYS: [active-records-set, record keys..., secondary-index keys...].
-- ARGV[1] is the number of record keys. Return one active flag per requested key.
local record_count = tonumber(ARGV[1])
local statuses = {}
local exists = {}
for i = 2, record_count + 1 do
  local record = KEYS[i]
  exists[record] = redis.call('exists', record)
  statuses[#statuses + 1] = exists[record]
end

if #KEYS > record_count + 1 then
  -- Scan each leased record once for all secondary-ID waiters in this batch.
  local active_ids = {}
  local records = redis.call('smembers', KEYS[1])
  for i = 1, #records do
    local record = records[i]
    local present = exists[record]
    if present == nil then present = redis.call('exists', record) end
    if present == 0 then
      redis.call('srem', KEYS[1], record)
    else
      local ids = redis.call('hkeys', record)
      for j = 1, #ids do active_ids[ids[j]] = true end
    end
  end
  for i = record_count + 2, #KEYS do
    statuses[#statuses + 1] = active_ids[KEYS[i]] and 1 or 0
  end
end
return statuses
