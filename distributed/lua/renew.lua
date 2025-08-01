local mask = tonumber(redis.call('GET', KEYS[1]))
if not mask or mask ~= tonumber(ARGV[3]) then return 0 end
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local expires = now + tonumber(ARGV[2])
local global = mask == 1 or mask == 3
local endpoint = mask >= 2

for index = 2, 3 do
  if (index == 2 and global) or (index == 3 and endpoint) then
    local score = tonumber(redis.call('ZSCORE', KEYS[index], ARGV[1]))
    if not score or score <= now then return 0 end
  end
end
for index = 2, 3 do
  if (index == 2 and global) or (index == 3 and endpoint) then
    local key = KEYS[index]
    redis.call('ZADD', key, expires, ARGV[1])
    local last = redis.call('ZREVRANGE', key, 0, 0, 'WITHSCORES')
    redis.call('PEXPIREAT', key, last[2])
  end
end
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return 1
