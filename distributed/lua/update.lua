local active = redis.call('HGET', KEYS[1], 'version')
local next = ARGV[1]
if active then
  if active == next then
    if redis.call('HGET', KEYS[1], 'snapshot') == ARGV[2] then return 1 end
    return -2
  end
  if #active > #next or (#active == #next and active > next) then return -1 end
end

-- Build a replacement hash before swapping it in, so a failure writing the
-- snapshot leaves the current rules available.
redis.call('DEL', KEYS[2])
redis.call('HSET', KEYS[2], 'version', next, 'snapshot', ARGV[2])
redis.call('PEXPIRE', KEYS[2], 60000)
for index = 3, #ARGV, 2 do
  redis.call('HSET', KEYS[2], ARGV[index], ARGV[index + 1])
end
redis.call('PERSIST', KEYS[2])
redis.call('RENAME', KEYS[2], KEYS[1])
return 1
