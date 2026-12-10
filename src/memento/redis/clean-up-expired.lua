local entry_field = '__memento_entry__'
local batch_size = 500

-- Collect reverse-record removals per secondary-index set.
local function add_removal(removals, index, reverse)
  local members = removals[index]
  if not members then
    members = {}
    removals[index] = members
  end
  members[#members + 1] = reverse
end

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

-- Sample secondary-index sets from the master set, then sample their reverse
-- records. A reverse record can appear in more than one sampled index.
local index_keys = redis.call('srandmember', _:indexes, _:sampleindexes)
local sampled_indexes_by_reverse = {}
local reverse_keys = {}
local total = 0
local empty_indexes = {}

for i = 1, #index_keys do
  local index = index_keys[i]
  local reverses = redis.call('srandmember', index, _:sampleentries)
  total = total + #reverses
  if #reverses == 0 then
    empty_indexes[index] = true
  else
    for j = 1, #reverses do
      local reverse = reverses[j]
      local sampled_indexes = sampled_indexes_by_reverse[reverse]
      if not sampled_indexes then
        sampled_indexes = {}
        sampled_indexes_by_reverse[reverse] = sampled_indexes
        reverse_keys[#reverse_keys + 1] = reverse
      end
      sampled_indexes[index] = true
    end
  end
end

-- A missing reverse hash is stale. Otherwise group reverse records by their
-- value key so a shared entry requires only one existence check.
local stale_reverses = {}
local entry_reverses = {}
local entry_keys = {}

for i = 1, #reverse_keys do
  local reverse = reverse_keys[i]
  local entry = redis.call('hget', reverse, entry_field)
  if entry then
    local reverses = entry_reverses[entry]
    if not reverses then
      reverses = {}
      entry_reverses[entry] = reverses
      entry_keys[#entry_keys + 1] = entry
    end
    reverses[#reverses + 1] = reverse
  else
    stale_reverses[#stale_reverses + 1] = reverse
  end
end

local function add_stale_entry(entry)
  local reverses = entry_reverses[entry]
  for j = 1, #reverses do
    stale_reverses[#stale_reverses + 1] = reverses[j]
  end
end

-- All-live and all-expired ranges need only one EXISTS; mixed ranges binary-split
-- by querying the left half and inferring the right half's count by subtraction.
local function collect_missing_entries(first, last, present)
  if present == 0 then
    for i = first, last do
      add_stale_entry(entry_keys[i])
    end
    return
  end
  if present == last - first + 1 then
    return
  end
  local mid = math.floor((first + last) / 2)
  local left_present = redis.call('exists', unpack(entry_keys, first, mid))
  collect_missing_entries(first, mid, left_present)
  collect_missing_entries(mid + 1, last, present - left_present)
end

for first = 1, #entry_keys, batch_size do
  local last = math.min(first + batch_size - 1, #entry_keys)
  local present = redis.call('exists', unpack(entry_keys, first, last))
  collect_missing_entries(first, last, present)
end

-- Delete reverse records before removing their set memberships. HKEYS still
-- exposes memberships not included in this sample, allowing their immediate cleanup.
local removals = {}
local expired = 0

for i = 1, #stale_reverses do
  local reverse = stale_reverses[i]
  local sampled_indexes = sampled_indexes_by_reverse[reverse]
  for index in pairs(sampled_indexes) do
    add_removal(removals, index, reverse)
    expired = expired + 1
  end

  -- If the reverse record remains, all of its memberships are stale because its
  -- value is gone. Remove them now instead of rediscovering them in later samples.
  local reverse_fields = redis.call('hkeys', reverse)
  for j = 1, #reverse_fields do
    local index = reverse_fields[j]
    if index ~= entry_field and not sampled_indexes[index] then
      add_removal(removals, index, reverse)
    end
  end
end

-- Remove stale reverse hashes, then their memberships and now-empty index sets.
unlink_in_batches(stale_reverses)

for index, members in pairs(removals) do
  call_in_batches('srem', index, members)
  if redis.call('scard', index) == 0 then
    empty_indexes[index] = true
  end
end

local empty_index_keys = {}
for index in pairs(empty_indexes) do
  empty_index_keys[#empty_index_keys + 1] = index
end
if #empty_index_keys > 0 then
  call_in_batches('srem', _:indexes, empty_index_keys)
end

-- Return sampled memberships and expired sampled memberships for the caller's
-- decision to repeat maintenance when expired entries are common.
return {total, expired}
