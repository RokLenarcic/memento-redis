-- KEYS: [active-records-set, record keys..., secondary-index keys...].
-- ARGV[1] is the number of record keys. Return one active flag per requested key.
local batch_size = 500
-- Redis hashes up to hash-max-listpack-entries (default 512) are listpacks,
-- where HMGET scans linearly per probed key. Prefer one HKEYS scan once the
-- remaining watched set exceeds a small probe threshold.
local listpack_max = 512
local listpack_probe_limit = 16
local record_count = tonumber(ARGV[1])
local statuses = {}
local exists = {}

if record_count == 1 then
  local record = KEYS[2]
  local present = redis.call('exists', record)
  exists[record] = present
  statuses[1] = present
elseif record_count > 1 then
  local function fill_record_exists(first, last, present)
    local count = last - first + 1
    if present == 0 or present == count then
      local flag = present == 0 and 0 or 1
      for i = first, last do
        local record = KEYS[i]
        exists[record] = flag
        statuses[i - 1] = flag
      end
      return
    end
    local mid = math.floor((first + last) / 2)
    local left_present = redis.call('exists', unpack(KEYS, first, mid))
    fill_record_exists(first, mid, left_present)
    fill_record_exists(mid + 1, last, present - left_present)
  end

  local record_last = record_count + 1
  for first = 2, record_last, batch_size do
    local last = math.min(first + batch_size - 1, record_last)
    local present = redis.call('exists', unpack(KEYS, first, last))
    fill_record_exists(first, last, present)
  end
end

local first_id = record_count + 2
if first_id <= #KEYS then
  local records = redis.call('smembers', KEYS[1])
  if #records == 0 then
    for i = first_id, #KEYS do
      statuses[#statuses + 1] = 0
    end
  else
    local remaining_set = {}
    local remaining_count = 0
    for i = first_id, #KEYS do
      local id = KEYS[i]
      if not remaining_set[id] then
        remaining_set[id] = true
        remaining_count = remaining_count + 1
      end
    end
    local remaining_ids = nil

    for i = 1, #records do
      local record = records[i]
      local present = exists[record]
      if present == 0 then
        redis.call('srem', KEYS[1], record)
      elseif remaining_count > 0 then
        if remaining_count == 1 then
          local id = next(remaining_set)
          if redis.call('hexists', record, id) == 1 then
            remaining_set[id] = nil
            remaining_count = 0
            remaining_ids = nil
          elseif present == nil and redis.call('exists', record) == 0 then
            redis.call('srem', KEYS[1], record)
          end
        else
          local rec_len = redis.call('hlen', record)
          if rec_len == 0 then
            redis.call('srem', KEYS[1], record)
          elseif rec_len <= remaining_count or (rec_len <= listpack_max and remaining_count > listpack_probe_limit) then
            local ids = redis.call('hkeys', record)
            for j = 1, #ids do
              local id = ids[j]
              if remaining_set[id] then
                remaining_set[id] = nil
                remaining_count = remaining_count - 1
                remaining_ids = nil
              end
            end
          else
            if not remaining_ids then
              remaining_ids = {}
              for id in pairs(remaining_set) do
                remaining_ids[#remaining_ids + 1] = id
              end
            end
            local matched = false
            for first = 1, #remaining_ids, batch_size do
              local last = math.min(first + batch_size - 1, #remaining_ids)
              local memberships = redis.call('hmget', record, unpack(remaining_ids, first, last))
              for j = 1, #memberships do
                if memberships[j] then
                  local id = remaining_ids[first + j - 1]
                  remaining_set[id] = nil
                  remaining_count = remaining_count - 1
                  matched = true
                end
              end
            end
            if matched then
              remaining_ids = nil
            end
          end
        end
      end
    end

    for i = first_id, #KEYS do
      statuses[#statuses + 1] = remaining_set[KEYS[i]] and 0 or 1
    end
  end
end
return statuses
