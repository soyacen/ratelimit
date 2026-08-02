local key = KEYS[1]
local request_id = ARGV[1]
local longest = tonumber(ARGV[2])
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

redis.call('ZREMRANGEBYSCORE', key, '-inf', string.format('%.0f', now - longest))
-- A command retried after a lost reply can refer to an already admitted request.
if redis.call('ZSCORE', key, request_id) then return 1 end

for i = 3, #ARGV, 2 do
  local cutoff = '(' .. string.format('%.0f', now - tonumber(ARGV[i]))
  local count = redis.call('ZCOUNT', key, cutoff, '+inf')
  if count >= tonumber(ARGV[i + 1]) then return 0 end
end

redis.call('ZADD', key, string.format('%.0f', now), request_id)
redis.call('PEXPIRE', key, ARGV[2])
return 1
