-- KEYS layout: [k1, k2, ...]
-- Returns 1-based input indices for keys that are no longer load markers
-- (either a value is present or the key is absent). Still-loading keys are
-- omitted so polling does not allocate or transmit no-op entries.
-- Uses GETRANGE 0 0 so large cached values are never copied into Lua.
local load_marker_prefix = string.char(0x03)
local ret = {}
for i = 1, #KEYS do
  if redis.call('getrange', KEYS[i], 0, 0) ~= load_marker_prefix then
    ret[#ret + 1] = i
  end
end
return ret
