-- clear_recruitment.lua

local streamKey = KEYS[1]
local retryKey = KEYS[2]
local groupName = ARGV[1]
local recordId = ARGV[2]

redis.call('XACK', streamKey, groupName, recordId)
redis.call('XDEL', streamKey, recordId)
redis.call('DEL', retryKey)

return 1