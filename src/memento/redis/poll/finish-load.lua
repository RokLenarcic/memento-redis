-- conditionally set our token
local ttl = tonumber(_:ttl-ms)
if redis.call('get', _:k) == _:load-marker then
  local old_indexes = redis.call('hkeys', _:entry-indexes-key)
  for i = 1, #old_indexes do
    local old_index = old_indexes[i]
    if old_index ~= _:entryfield then
      redis.call('srem', old_index, _:entry-indexes-key)
      if redis.call('scard', old_index) == 0 then
        redis.call('del', old_index)
        redis.call('srem', _:indexes-key, old_index)
      end
    end
  end
  if #old_indexes > 0 then
    redis.call('del', _:entry-indexes-key)
  end
  if ttl > 0 then
    redis.call('set', _:k, _:v, 'PX', _:ttl-ms)
  else
    redis.call('set', _:k, _:v)
  end
  return 1;
end
return 0;
