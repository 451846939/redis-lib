#!lua name=redislib
-- 条件(steps) + HSET/HINCRBY + HDEL + TTL + 采集（带诊断；唯一协议：Groups）
-- KEYS: 业务 Hash 键列表（同槽保证多键原子）
-- ARGV:
--   [1]=ttl_ms, [2]=ttlmode (SET|SET_NX|EXTEND_GT), [3]=opcnt, [4]=stop_on_first(0/1), [5]=diag_mode(0/1)
--   对每个 op：
--     keyIndex
--     stepN,
--       对每个 step：
--         negate(0/1),
--         groupN,
--           对每组：condN, (op, field, value, type)*condN   -- 组内 AND，组间 OR
--     setN,    (field, value)*setN
--     incrN,   (field, delta)*incrN
--     delN,    (field)*delN
--     collectN,(field)*collectN
--     noexpire (0/1)

-- ========= 工具 =========

local function tonumber_safe(v)
    if v == false or v == nil or v == '' then return 0 end
    local n = tonumber(v); if n == nil then return 0 end; return n
end

-- 比较：op ∈ EQ, NE, GT, GE, LT, LE, EX, NEX；typ ∈ 'n' | 's'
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

local function read_int(args, idx, def)
    local v = tonumber(args[idx]) or def or 0
    return v, idx + 1
end

local function read_cond_list(args, idx, n)
    local list = {}
    for _ = 1, n do
        local op = args[idx]; local f = args[idx+1]; local v = args[idx+2]; local t = args[idx+3]
        list[#list+1] = {op,f,v,t}
        idx = idx + 4
    end
    return list, idx
end

local function read_set_pairs(args, idx, n)
    local pairs = {}
    for _ = 1, n do
        local f = args[idx]; local v = args[idx+1]
        pairs[#pairs+1] = f; pairs[#pairs+1] = v
        idx = idx + 2
    end
    return pairs, idx
end

local function read_incr_map(args, idx, n)
    local m = {}
    for _ = 1, n do
        local f = args[idx]; local d = tonumber(args[idx+1]) or 0
        m[f] = (m[f] or 0) + d
        idx = idx + 2
    end
    return m, idx
end

local function read_field_list(args, idx, n)
    local fs = {}
    for _ = 1, n do
        fs[#fs+1] = args[idx]; idx = idx + 1
    end
    return fs, idx
end

-- 收集 HMGET 字段（去重）
local function collect_read_fields(steps)
    local uniq, order = {}, {}
    local function add(f) if not uniq[f] then uniq[f]=true; order[#order+1]=f end end
    for s = 1, #steps do
        local groups = steps[s].groups or {}
        for g = 1, #groups do
            local conds = groups[g]
            for j = 1, #conds do add(conds[j][2]) end
        end
    end
    return order
end

-- 计算一个 step：groups 间 OR；每组内 AND；最后按 negate 取反
local function eval_step(st, cur)
    local any = false
    local groups = st.groups or {}
    if #groups == 0 then
        any = true -- 空组恒真
    else
        for g = 1, #groups do
            local conds = groups[g]
            local ok = true
            for j = 1, #conds do
                local c = conds[j]
                if not check_condition(cur[c[2]], c[1], c[3], c[4]) then ok = false; break end
            end
            if ok then any = true; break end
        end
    end
    if st.neg == 1 then return not any else return any end
end

-- ========= 主函数 =========

local function hash_batch_apply_cb(keys, args)
    local unpack = unpack or table.unpack

    local ttl_ms, idx   = read_int(args, 1, 0)
    local ttlmode       = args[2]
    local opcnt         = tonumber(args[3]) or 0
    local stop_on_first = tonumber(args[4]) or 0
    local diag_mode     = tonumber(args[5]) or 0
    idx = 6

    local exec, diag, out = {}, {}, {}

    for i = 1, opcnt do
        local kidx; kidx, idx = read_int(args, idx, 0)
        local key = keys[kidx]

        if key == nil then
            -- 跳过本 op 的参数
            local stepN; stepN, idx = read_int(args, idx, 0)
            for _=1, stepN do
                idx = idx + 1 -- negate
                local gN; gN, idx = read_int(args, idx, 0)
                for _g=1, gN do
                    local condN; condN, idx = read_int(args, idx, 0); idx = idx + condN*4
                end
            end
            local setN; setN, idx = read_int(args, idx, 0); idx = idx + setN*2
            local incN; incN, idx = read_int(args, idx, 0); idx = idx + incN*2
            local delN; delN, idx = read_int(args, idx, 0); idx = idx + delN
            local colN; colN, idx = read_int(args, idx, 0); idx = idx + colN
            idx = idx + 1 -- noexpire
            exec[i] = 0; diag[i] = 1
        else
            -- 1) steps
            local stepN; stepN, idx = read_int(args, idx, 0)
            local steps = {}
            for _=1, stepN do
                local neg;  neg,  idx = read_int(args, idx, 0)
                local gN;   gN,   idx = read_int(args, idx, 0)
                local groups = {}
                for _g=1, gN do
                    local condN; condN, idx = read_int(args, idx, 0)
                    local conds; conds, idx = read_cond_list(args, idx, condN)
                    groups[#groups+1] = conds
                end
                steps[#steps+1] = {neg=neg, groups=groups}
            end

            -- 2) HMGET
            local need = collect_read_fields(steps)
            local cur = {}
            if #need > 0 then
                local vals = redis.call('HMGET', key, unpack(need))
                for j=1,#need do cur[need[j]] = vals[j] end
            end

            -- 3) 执行 steps
            local ok, fail_step = true, 0
            for s=1,#steps do
                if not eval_step(steps[s], cur) then ok=false; fail_step=s; break end
            end

            -- 4) 写入/采集
            local setN; setN, idx = read_int(args, idx, 0)
            local setPairs = {}
            if ok and setN > 0 then setPairs, idx = read_set_pairs(args, idx, setN)
            else idx = idx + setN*2 end

            local incN; incN, idx = read_int(args, idx, 0)
            local incrMap = {}
            if ok and incN > 0 then incrMap, idx = read_incr_map(args, idx, incN)
            else idx = idx + incN*2 end

            local delN; delN, idx = read_int(args, idx, 0)
            local delFields = {}
            if ok and delN > 0 then delFields, idx = read_field_list(args, idx, delN)
            else idx = idx + delN end

            local colN; colN, idx = read_int(args, idx, 0)
            local collectFields = {}
            if colN > 0 then collectFields, idx = read_field_list(args, idx, colN) end

            local noexp; noexp, idx = read_int(args, idx, 0)

            if ok then
                if #setPairs > 0 then redis.call('HSET', key, unpack(setPairs)) end
                for f,d in pairs(incrMap) do if d ~= 0 then redis.call('HINCRBY', key, f, d) end end
                if #delFields > 0 then redis.call('HDEL', key, unpack(delFields)) end
                if noexp == 0 then expire_by_mode(ttlmode, ttl_ms, key) end
                if #collectFields > 0 then
                    local vals = redis.call('HMGET', key, unpack(collectFields))
                    for j=1,#vals do local v=vals[j]; if v ~= false and v ~= nil then out[#out+1] = v end end
                end
                exec[i] = 1; diag[i] = 0
                if stop_on_first == 1 then
                    for k=i+1,opcnt do exec[k]=0; diag[k]=0 end
                    break
                end
            else
                exec[i] = 0; diag[i] = fail_step
                if stop_on_first == 1 then
                    for k=i+1,opcnt do exec[k]=0; diag[k]=0 end
                    break
                end
            end
        end
    end

    if diag_mode == 1 then
        return { exec, diag, out }
    else
        return { exec, out }
    end
end

redis.register_function('hash_batch_apply', hash_batch_apply_cb)