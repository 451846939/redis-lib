package redisfuncs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

/*********** 基元类型/DSL ***********/

type Op string

const (
	OpEQ  Op = "EQ"
	OpNE  Op = "NE"
	OpGT  Op = "GT"
	OpGE  Op = "GE"
	OpLT  Op = "LT"
	OpLE  Op = "LE"
	OpEX  Op = "EX"
	OpNEX Op = "NEX"
)

type ValType string

const (
	TypeStr ValType = "s"
	TypeNum ValType = "n"
)

type Condition struct {
	Field string
	Value string
	Op    Op
	Type  ValType
}

type FieldValue struct{ Field, Value string }
type FieldDelta struct {
	Field string
	Delta int64
}

type TTLMode string

const (
	TTLSet    TTLMode = "SET"
	TTLSetNX  TTLMode = "SET_NX"
	TTLExtend TTLMode = "EXTEND_GT"
)

/*********** Step：组内 AND，组间 OR；可取反 ***********/

type Step struct {
	Negate bool
	Groups [][]Condition // 空组=恒真；每组 AND，多组 OR
}

/*********** 函数名 ***********/

type FuncNames struct {
	HashBatchApply string
}

func DefaultFuncNames() FuncNames { return FuncNames{HashBatchApply: "hash_batch_apply"} }

/*********** Engine ***********/

type Engine struct {
	rdb             redis.UniversalClient
	fn              FuncNames
	requireSameTag  bool // 要求所有 key 的 {tag} 一致且非空（默认 true）
	strictSlotCheck bool // 进一步通过 CLUSTER KEYSLOT 校验同槽（默认 false）
}

func NewEngine(rdb redis.UniversalClient) *Engine {
	return &Engine{
		rdb: rdb,
		fn:  DefaultFuncNames(),
		//requireSameTag: true,
	}
}
func (e *Engine) WithFuncNames(fn FuncNames) *Engine { e.fn = fn; return e }
func (e *Engine) WithRequireSameTag(v bool) *Engine  { e.requireSameTag = v; return e }
func (e *Engine) WithStrictSlotCheck(v bool) *Engine { e.strictSlotCheck = v; return e }
func (e *Engine) Redis() redis.UniversalClient       { return e.rdb }

/*********** 请求/返回 ***********/

type BatchOp struct {
	// 直接给真实 Redis Key；Engine 自动收集到 KEYS[...] 并映射
	Key string

	Steps []Step

	Sets     []FieldValue
	Incrs    []FieldDelta
	Dels     []string
	Collect  []string
	NoExpire bool
}

type BatchRequest struct {
	// 可选：预置 KEYS（优先保留顺序；与 Ops[*].Key 合并去重）
	Keys        []string
	TTL         time.Duration
	TTLMode     TTLMode
	Ops         []BatchOp
	StopOnFirst bool // 命中或失败一个 op 就停止处理后续 op
	Diag        bool // 返回 diag：0=成功；>0=失败 step 序号
}

type BatchResult struct {
	Executed  []bool
	Diag      []int
	Collected []string
}

func (e *Engine) HashBatchApply(ctx context.Context, r BatchRequest) (BatchResult, error) {
	if len(r.Ops) == 0 {
		return BatchResult{}, errors.New("empty ops")
	}

	// 1) 汇总 KEYS：先放 r.Keys，再补 Ops[*].Key（去重）
	keys := make([]string, 0, len(r.Keys)+len(r.Ops))
	keys = append(keys, r.Keys...)

	keyToIdx := make(map[string]int, len(keys))
	for i, k := range keys {
		if k == "" {
			return BatchResult{}, fmt.Errorf("empty key in preset Keys[%d]", i)
		}
		keyToIdx[k] = i + 1 // 1-based
	}
	for i, op := range r.Ops {
		if op.Key == "" {
			return BatchResult{}, fmt.Errorf("op[%d] missing Key", i)
		}
		if _, ok := keyToIdx[op.Key]; !ok {
			keyToIdx[op.Key] = len(keys) + 1
			keys = append(keys, op.Key)
		}
	}

	// 2) 同槽保护：标签/槽位规则
	if e.requireSameTag {
		// 允许两种合法形态：
		//   A) 全部都带非空标签，且标签相同
		//   B) 全部都不带标签
		var (
			tag         string
			haveTagAny  bool
			taggedCount int
		)
		for _, k := range keys {
			if t, ok := extractHashTag(k); ok {
				if !haveTagAny {
					tag = t
					haveTagAny = true
				} else if t != tag {
					return BatchResult{}, fmt.Errorf("keys have different hash tags: %q vs %q", tag, t)
				}
				taggedCount++
			}
		}
		if haveTagAny && taggedCount != len(keys) {
			// 混用“带标签/不带标签”会让同槽不可预期，直接报错
			return BatchResult{}, fmt.Errorf("mixed tagged and untagged keys; either tag all keys with the same {tag} or none")
		}
		// 如果全部不带标签（taggedCount==0），允许继续。
	}

	// 3) 严格同槽校验（可选）：CLUSTER KEYSLOT
	if e.strictSlotCheck {
		var slot int64 = -1
		for _, k := range keys {
			num, err := e.rdb.Do(ctx, "CLUSTER", "KEYSLOT", k).Int64()
			if err != nil {
				return BatchResult{}, fmt.Errorf("CLUSTER KEYSLOT %q: %w", k, err)
			}
			if slot == -1 {
				slot = num
			} else if num != slot {
				return BatchResult{}, fmt.Errorf("keys map to different slots: want %d got %d for key %q", slot, num, k)
			}
		}
	}

	// 4) 为每个 op 解析其 key 的 1-based 下标
	opIdx := make([]int, len(r.Ops))
	for i, op := range r.Ops {
		opIdx[i] = keyToIdx[op.Key] // 一定存在
	}

	// 5) 组 ARGV
	argv := make([]interface{}, 0, 128)
	argv = append(argv,
		int64(r.TTL/time.Millisecond),
		string(r.TTLMode),
		len(r.Ops),
		bool01(r.StopOnFirst),
		bool01(r.Diag),
	)

	for i, op := range r.Ops {
		argv = append(argv, opIdx[i])

		// steps：negate, groupN, 每组 condN + (op,field,value,type)...
		argv = append(argv, len(op.Steps))
		for _, st := range op.Steps {
			argv = append(argv, bool01(st.Negate))
			argv = append(argv, len(st.Groups))
			for _, grp := range st.Groups {
				argv = append(argv, len(grp))
				for _, cd := range grp {
					argv = append(argv, string(cd.Op), cd.Field, cd.Value, string(cd.Type))
				}
			}
		}

		argv = append(argv, len(op.Sets))
		for _, s := range op.Sets {
			argv = append(argv, s.Field, s.Value)
		}
		argv = append(argv, len(op.Incrs))
		for _, d := range op.Incrs {
			argv = append(argv, d.Field, d.Delta)
		}
		argv = append(argv, len(op.Dels))
		for _, f := range op.Dels {
			argv = append(argv, f)
		}
		argv = append(argv, len(op.Collect))
		for _, f := range op.Collect {
			argv = append(argv, f)
		}
		argv = append(argv, bool01(op.NoExpire))
	}

	// 6) FCALL
	cmd := make([]interface{}, 0, 4+len(keys)+len(argv))
	cmd = append(cmd, "FCALL", e.fn.HashBatchApply, len(keys))
	for _, k := range keys {
		cmd = append(cmd, k)
	}
	cmd = append(cmd, argv...)

	raw, err := e.rdb.Do(ctx, cmd...).Result()
	if err != nil {
		return BatchResult{}, err
	}

	// 7) 解析返回
	top, ok := raw.([]interface{})
	if !ok || (len(top) != 2 && len(top) != 3) {
		return BatchResult{}, fmt.Errorf("unexpected reply: %#v", raw)
	}

	// exec
	flagArr, _ := top[0].([]interface{})
	executed := make([]bool, 0, len(flagArr))
	for _, v := range flagArr {
		executed = append(executed, toInt64(v) == 1)
	}

	// diag（可选）
	var diag []int
	valIdx := 1
	if len(top) == 3 {
		dArr, _ := top[1].([]interface{})
		diag = make([]int, 0, len(dArr))
		for _, v := range dArr {
			diag = append(diag, int(toInt64(v)))
		}
		valIdx = 2
	}

	// collected
	valArr, _ := top[valIdx].([]interface{})
	collected := make([]string, 0, len(valArr))
	for _, v := range valArr {
		switch t := v.(type) {
		case string:
			collected = append(collected, t)
		case []byte:
			collected = append(collected, string(t))
		default:
			collected = append(collected, fmt.Sprintf("%v", t))
		}
	}

	return BatchResult{Executed: executed, Diag: diag, Collected: collected}, nil
}

/*********** 小工具 ***********/

func bool01(b bool) int {
	if b {
		return 1
	}
	return 0
}

func toInt64(v any) int64 {
	switch t := v.(type) {
	case int64:
		return t
	case int:
		return int64(t)
	case string:
		n, _ := strconv.ParseInt(t, 10, 64)
		return n
	case []byte:
		n, _ := strconv.ParseInt(string(t), 10, 64)
		return n
	default:
		return 0
	}
}

// ===== 替换 extractHashTag 实现（去掉正则，按 Redis 算法解析） =====
func extractHashTag(key string) (string, bool) {
	i := strings.IndexByte(key, '{')
	if i == -1 {
		return "", false
	}
	j := strings.IndexByte(key[i+1:], '}')
	if j == -1 {
		return "", false
	}
	if j == 0 {
		// "{}" 空内容按 Redis 规则等同于无标签
		return "", false
	}
	return key[i+1 : i+1+j], true
}
