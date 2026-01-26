package redisfuncs

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

/************* helpers *************/

func redisClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Skipf("skip: redis not available at %s: %v", addr, err)
	}
	_ = rdb.FlushDB(context.Background()).Err()
	return rdb
}

func mustLoad(t *testing.T, rdb *redis.Client) {
	t.Helper()
	if err := NewLoader().Load(context.Background(), rdb); err != nil {
		t.Fatalf("FUNCTION LOAD: %v", err)
	}
}

func i64s(v int64) string { return strconv.FormatInt(v, 10) }

/************* tests *************/

// 纯 AND（用单 group 表达）
func TestBatch_AND_AndDiag(t *testing.T) {
	ctx := context.Background()
	rdb := redisClient(t)
	defer rdb.Close()
	mustLoad(t, rdb)

	eng := NewEngine(rdb) // 默认 requireSameTag=true
	key := "match:player:{pid:u1}:game:g1"

	// init
	if err := rdb.HSet(ctx, key, "status", "matching").Err(); err != nil {
		t.Fatalf("HSET init: %v", err)
	}

	now := time.Now().Unix()
	br, err := eng.HashBatchApply(ctx, BatchRequest{
		// Keys 可空，直接在 Op 里给 Key
		TTL:         time.Minute,
		TTLMode:     TTLSetNX,
		StopOnFirst: false,
		Diag:        true,
		Ops: []BatchOp{{
			Key: key,
			Steps: []Step{
				{Groups: [][]Condition{
					{{Field: "status", Op: OpEQ, Value: "matching", Type: TypeStr}},
				}},
			},
			Sets:    []FieldValue{{Field: "updated_at", Value: i64s(now)}},
			Collect: []string{"ticket_id"},
		}},
	})
	if err != nil {
		t.Fatalf("HashBatchApply: %v", err)
	}
	if len(br.Executed) != 1 || !br.Executed[0] {
		t.Fatalf("expected executed=true, got %#v", br.Executed)
	}
	if len(br.Diag) != 1 || br.Diag[0] != 0 {
		t.Fatalf("expected diag[0]=0, got %#v", br.Diag)
	}

	// 改为不匹配 → 失败
	if err := rdb.HSet(ctx, key, "status", "finished").Err(); err != nil {
		t.Fatalf("HSET: %v", err)
	}
	br2, err := eng.HashBatchApply(ctx, BatchRequest{
		TTL:         time.Minute,
		TTLMode:     TTLSetNX,
		StopOnFirst: true,
		Diag:        true,
		Ops: []BatchOp{{
			Key: key,
			Steps: []Step{
				{Groups: [][]Condition{
					{{Field: "status", Op: OpEQ, Value: "matching", Type: TypeStr}},
				}},
			},
			Sets: []FieldValue{{Field: "updated_at", Value: i64s(now + 1)}},
		}},
	})
	if err != nil {
		t.Fatalf("HashBatchApply2: %v", err)
	}
	if br2.Executed[0] || br2.Diag[0] != 1 {
		t.Fatalf("expected fail step=1, got exec=%v diag=%v", br2.Executed, br2.Diag)
	}
}

// OR 组： (status==matching OR status==finished)
func TestBatch_OR_Step(t *testing.T) {
	ctx := context.Background()
	rdb := redisClient(t)
	defer rdb.Close()
	mustLoad(t, rdb)
	eng := NewEngine(rdb)

	key := "match:player:{pid:x}:game:or"
	if err := rdb.HSet(ctx, key, "status", "finished").Err(); err != nil {
		t.Fatalf("HSET: %v", err)
	}

	br, err := eng.HashBatchApply(ctx, BatchRequest{
		TTL:     time.Minute,
		TTLMode: TTLSetNX,
		Diag:    true,
		Ops: []BatchOp{{
			Key: key,
			Steps: []Step{
				{
					Groups: [][]Condition{
						{{Field: "status", Op: OpEQ, Value: "matching", Type: TypeStr}},
						{{Field: "status", Op: OpEQ, Value: "finished", Type: TypeStr}},
					},
				},
			},
			Sets: []FieldValue{{Field: "ok", Value: "1"}},
		}},
	})
	if err != nil {
		t.Fatalf("OR apply: %v", err)
	}
	if len(br.Executed) != 1 || !br.Executed[0] || (len(br.Diag) > 0 && br.Diag[0] != 0) {
		t.Fatalf("OR unexpected: exec=%v diag=%v", br.Executed, br.Diag)
	}
	got, _ := rdb.HGet(ctx, key, "ok").Result()
	if got != "1" {
		t.Fatalf("OR write failed, ok=%q", got)
	}
}

// Set/Incr/Del/Collect（含同字段增量合并）
func TestBatch_SetIncrDelCollect(t *testing.T) {
	ctx := context.Background()
	rdb := redisClient(t)
	defer rdb.Close()
	mustLoad(t, rdb)
	eng := NewEngine(rdb)

	key := "match:player:{pid:x}:game:sidc"
	if err := rdb.HSet(ctx, key, "a", "1", "b", "2", "c", "3").Err(); err != nil {
		t.Fatalf("HSET: %v", err)
	}

	br, err := eng.HashBatchApply(ctx, BatchRequest{
		TTL:     time.Minute,
		TTLMode: TTLSetNX,
		Diag:    true,
		Ops: []BatchOp{{
			Key:   key,
			Steps: []Step{{Groups: [][]Condition{{}}}}, // 空 group = 恒真
			Sets: []FieldValue{
				{Field: "x", Value: "alpha"},
				{Field: "y", Value: "beta"},
			},
			Incrs: []FieldDelta{
				{Field: "a", Delta: 3},
				{Field: "a", Delta: 2}, // 合并→ +5
				{Field: "b", Delta: -1},
			},
			Dels:    []string{"c"},
			Collect: []string{"a", "b", "c", "x"},
		}},
	})
	if err != nil {
		t.Fatalf("sidc: %v", err)
	}
	if !br.Executed[0] || (len(br.Diag) > 0 && br.Diag[0] != 0) {
		t.Fatalf("sidc exec/diag unexpected: %v %v", br.Executed, br.Diag)
	}
	a, _ := rdb.HGet(ctx, key, "a").Int64()
	b, _ := rdb.HGet(ctx, key, "b").Int64()
	_, errC := rdb.HGet(ctx, key, "c").Result()
	x, _ := rdb.HGet(ctx, key, "x").Result()
	if a != 6 || b != 1 || errC == nil || x != "alpha" {
		t.Fatalf("values unexpected: a=%d b=%d cExists=%v x=%q", a, b, errC == nil, x)
	}
	if len(br.Collected) != 3 {
		t.Fatalf("collected unexpected: %v", br.Collected)
	}
}

// 多 key + 同槽校验 + StopOnFirst 行为
func TestBatch_MultiKeys_StopOnFirst(t *testing.T) {
	ctx := context.Background()
	rdb := redisClient(t)
	defer rdb.Close()
	mustLoad(t, rdb)
	eng := NewEngine(rdb) // requireSameTag=true

	k1 := "match:player:{pid:u2}:game:g1" // KEYS[1]
	k2 := "match:player:{pid:u2}:game:g2" // KEYS[2]

	_ = rdb.HSet(ctx, k1, "status", "matching").Err()
	_ = rdb.HSet(ctx, k2, "status", "finished").Err()

	br, err := eng.HashBatchApply(ctx, BatchRequest{
		TTL:         time.Minute,
		TTLMode:     TTLSetNX,
		StopOnFirst: true, // op1 失败就不跑 op2
		Diag:        true,
		Ops: []BatchOp{
			{
				Key: k1,
				Steps: []Step{{
					Groups: [][]Condition{
						{{Field: "status", Op: OpEQ, Value: "finished", Type: TypeStr}}, // 故意失败
					},
				}},
				Sets: []FieldValue{{Field: "mark", Value: "x"}},
			},
			{
				Key: k2,
				Steps: []Step{{
					Groups: [][]Condition{
						{{Field: "status", Op: OpEQ, Value: "finished", Type: TypeStr}},
					},
				}},
				Sets: []FieldValue{{Field: "mark", Value: "y"}},
			},
		},
	})
	if err != nil {
		t.Fatalf("multi stop: %v", err)
	}
	// op1 失败、diag=1；StopOnFirst=true → op2 不执行（即使它本可成功）
	if want := []bool{false, false}; len(br.Executed) != 2 || br.Executed[0] != want[0] || br.Executed[1] != want[1] {
		t.Fatalf("executed unexpected: %v", br.Executed)
	}
	if len(br.Diag) != 2 || br.Diag[0] != 1 || br.Diag[1] != 0 {
		t.Fatalf("diag unexpected: %v", br.Diag)
	}
}
