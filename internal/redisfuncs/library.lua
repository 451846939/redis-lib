#!lua name=redislib
-- 条件 + HSET/HINCRBY + HDEL + TTL + 采集


local function tonumber_safe(v)
    if v == false or v == nil or v == '' then return 0 end
    local n = tonumber(v); if n == nil then return 0 end; return n
end

-- 比较：op ∈ EQ, NE, GT, GE, LT, LE, EX, NEX
local function check_condition(cur, op, val, typ)
    if op == 'EX'  then return cur ~= false and cur ~= nil end
    if op == 'NEX' then return cur == false or cur == nil end
    if typ == 'n' then
        local c = tonumber_safe(cur); local v = tonumber_safe(val)
        if op == 'EQ' then return c == v end
        if op == 'NE' then return c ~= v end
        if op == 'GT' then return c >  v end
        if op == 'GE' then return c >= v end
        if op == 'LT' then return c <  v end
        if op == 'LE' then return c <= v end
    else
        local c = cur or ''; local v = val or ''
        if op == 'EQ' then return c == v end
        if op == 'NE' then return c ~= v end
    end
    return false
end

local function expire_by_mode(mode, ttl_ms, key)
    if not ttl_ms or ttl_ms <= 0 then return end
    if mode == 'SET' then
        redis.call('PEXPIRE', key, ttl_ms)
    elseif mode == 'SET_NX' then
        redis.call('PEXPIRE', key, ttl_ms, 'NX')
    elseif mode == 'EXTEND_GT' then
        redis.call('PEXPIRE', key, ttl_ms, 'NX')
        redis.call('PEXPIRE', key, ttl_ms, 'GT')
    end
end

-- KEYS: 业务 Hash 键列表（同槽保证多键原子）
-- ARGV:
--   [1]=ttl_ms, [2]=ttlmode (SET|SET_NX|EXTEND_GT), [3]=opcnt,
--   之后为每个 op：
--     keyIndex
--     condN,   (op, field, value, type)*condN
--     setN,    (field, value)*setN
--     incrN,   (field, delta)*incrN
--     delN,    (field)*delN                      <-- 新增段
--     collectN,(field)*collectN
local function hash_batch_apply_cb(keys, args)
    local unpack = unpack or table.unpack
    local ttl_ms  = tonumber(args[1]) or 0
    local ttlmode = args[2]
    local opcnt   = tonumber(args[3]) or 0
    local idx     = 4

    local exec = {}
    local out  = {}

    for i = 1, opcnt do
        local kidx = tonumber(args[idx]) or 0; idx = idx + 1
        local key  = keys[kidx]

        local condN = tonumber(args[idx]) or 0; idx = idx + 1
        local ok = true
        for _ = 1, condN do
            local op   = args[idx]; local field = args[idx+1]; local val = args[idx+2]; local typ = args[idx+3]; idx = idx + 4
            local cur  = redis.call('HGET', key, field)
            if not check_condition(cur, op, val, typ) then ok = false end
        end

        local setN = tonumber(args[idx]) or 0; idx = idx + 1
        local setPairs = {}
        for _ = 1, setN do
            local f = args[idx]; local v = args[idx+1]; idx = idx + 2
            if ok then table.insert(setPairs, f); table.insert(setPairs, v) end
        end

        local incrN = tonumber(args[idx]) or 0; idx = idx + 1
        local incrPairs = {}
        for _ = 1, incrN do
            local f = args[idx]; local d = tonumber(args[idx+1]) or 0; idx = idx + 2
            if ok then table.insert(incrPairs, f); table.insert(incrPairs, d) end
        end

        -- 新增：删除字段段
        local delN = tonumber(args[idx]) or 0; idx = idx + 1
        local delFields = {}
        for _ = 1, delN do
            local f = args[idx]; idx = idx + 1
            if ok then table.insert(delFields, f) end
        end

        local collectN = tonumber(args[idx]) or 0; idx = idx + 1
        local collectFields = {}
        for _ = 1, collectN do
            local f = args[idx]; idx = idx + 1
            table.insert(collectFields, f)
        end

        if ok then
            if #setPairs > 0 then redis.call('HSET', key, unpack(setPairs)) end
            for j = 1, #incrPairs, 2 do
                redis.call('HINCRBY', key, incrPairs[j], incrPairs[j+1])
            end
            if #delFields > 0 then redis.call('HDEL', key, unpack(delFields)) end
            expire_by_mode(ttlmode, ttl_ms, key)
            for _, cf in ipairs(collectFields) do
                local v = redis.call('HGET', key, cf)
                if v ~= false and v ~= nil then table.insert(out, v) end
            end
            exec[i] = 1
        else
            exec[i] = 0
        end
    end

    return { exec, out }
end

-- 显式注册
redis.register_function('hash_batch_apply', hash_batch_apply_cb)