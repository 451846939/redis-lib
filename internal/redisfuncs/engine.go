package redisfuncs

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

/*********** 公共类型 / DSL 基元 ***********/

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
	Field, Value string
	Op           Op
	Type         ValType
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

/*********** 函数名常量 ***********/

type FuncNames struct {
	HashBatchApply string
}

func DefaultFuncNames() FuncNames {
	return FuncNames{
		HashBatchApply: "hash_batch_apply",
	}
}

/*********** Engine ***********/

type Engine struct {
	rdb redis.UniversalClient
	fn  FuncNames
}

func NewEngine(rdb redis.UniversalClient) *Engine {
	return &Engine{rdb: rdb, fn: DefaultFuncNames()}
}
func (e *Engine) WithFuncNames(fn FuncNames) *Engine {
	e.fn = fn
	return e
}
func (e *Engine) Redis() redis.UniversalClient { return e.rdb }

/*********** Batch API (+ HDEL 支持) ***********/

type BatchOp struct {
	KeyIndex int
	Conds    []Condition
	Sets     []FieldValue
	Incrs    []FieldDelta
	Dels     []string // 新增：要删除的字段（满足条件时执行 HDEL）
	Collect  []string
}
type BatchRequest struct {
	Keys    []string
	TTL     time.Duration
	TTLMode TTLMode
	Ops     []BatchOp
}
type BatchResult struct {
	Executed  []bool   // 每个 op 是否执行
	Collected []string // 采集到的字段值（按 op 顺序 / 字段顺序）
}

func (e *Engine) HashBatchApply(ctx context.Context, r BatchRequest) (BatchResult, error) {
	if len(r.Keys) == 0 || len(r.Ops) == 0 {
		return BatchResult{}, fmt.Errorf("empty keys/ops")
	}
	argv := make([]interface{}, 0, 64)
	argv = append(argv, int64(r.TTL/time.Millisecond), string(r.TTLMode), len(r.Ops))
	for _, op := range r.Ops {
		argv = append(argv, op.KeyIndex)

		argv = append(argv, len(op.Conds))
		for _, cd := range op.Conds {
			argv = append(argv, string(cd.Op), cd.Field, cd.Value, string(cd.Type))
		}

		argv = append(argv, len(op.Sets))
		for _, s := range op.Sets {
			argv = append(argv, s.Field, s.Value)
		}

		argv = append(argv, len(op.Incrs))
		for _, d := range op.Incrs {
			argv = append(argv, d.Field, d.Delta)
		}

		// 新增：删除字段段
		argv = append(argv, len(op.Dels))
		for _, f := range op.Dels {
			argv = append(argv, f)
		}

		argv = append(argv, len(op.Collect))
		for _, f := range op.Collect {
			argv = append(argv, f)
		}
	}

	// 组 FCALL
	cmd := make([]interface{}, 0, 4+len(r.Keys)+len(argv))
	cmd = append(cmd, "FCALL", e.fn.HashBatchApply, len(r.Keys))
	for _, k := range r.Keys {
		cmd = append(cmd, k)
	}
	cmd = append(cmd, argv...)

	raw, err := e.rdb.Do(ctx, cmd...).Result()
	if err != nil {
		return BatchResult{}, err
	}

	top, ok := raw.([]interface{})
	if !ok || len(top) != 2 {
		return BatchResult{}, fmt.Errorf("unexpected reply: %#v", raw)
	}

	flagArr, _ := top[0].([]interface{})
	executed := make([]bool, 0, len(flagArr))
	for _, v := range flagArr {
		executed = append(executed, toInt64(v) == 1)
	}

	valArr, _ := top[1].([]interface{})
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
	return BatchResult{Executed: executed, Collected: collected}, nil
}

/*********** utils ***********/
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
