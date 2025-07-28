local version = redis.call('HGET', KEYS[1], 'version')
if not version then return {-2, ''} end
local seen = ARGV[3]
if #version < #seen or (#version == #seen and version < seen) then
  return {-2, version}
end

-- Keep the first grant unchanged if a client retries an ambiguous response.
local existing = redis.call('GET', KEYS[4])
if existing then return {tonumber(existing), version} end

local global_rule = redis.call('HGET', KEYS[1], 'global')
local endpoint_rule = redis.call('HGET', KEYS[1], ARGV[4])
local global = tonumber(global_rule)
local endpoint = tonumber(endpoint_rule)
if (global_rule and not global) or (endpoint_rule and not endpoint) then
  return {-2, version}
end
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local expires = now + tonumber(ARGV[2])
local mask = 0

-- Check all limits before adding a member to either set.
if global then
  if redis.call('ZCOUNT', KEYS[2], '(' .. now, '+inf') >= global then return {-1, version} end
  mask = mask + 1
end
if endpoint then
  if redis.call('ZCOUNT', KEYS[3], '(' .. now, '+inf') >= endpoint then return {-1, version} end
  mask = mask + 2
end

for index = 2, 3 do
  if (index == 2 and global) or (index == 3 and endpoint) then
    local key = KEYS[index]
    redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
    redis.call('ZADD', key, expires, ARGV[1])
    local last = redis.call('ZREVRANGE', key, 0, 0, 'WITHSCORES')
    redis.call('PEXPIREAT', key, last[2])
  end
end
if mask > 0 then
  redis.call('SET', KEYS[4], mask, 'PX', ARGV[2])
end
return {mask, version}
