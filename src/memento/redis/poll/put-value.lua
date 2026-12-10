local ttl = tonumber(_:ttl-ms)
clear_old_indexes(_:entry-indexes-key, _:indexes-key)
if ttl > 0 then
  redis.call('set', _:k, _:v, 'PX', ttl)
else
  redis.call('set', _:k, _:v)
end
return 1
