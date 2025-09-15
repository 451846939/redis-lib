package redisfuncs

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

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

func TestLoaderAndBatch(t *testing.T) {
	ctx := context.Background()
	rdb := redisClient(t)
	defer rdb.Close()

	// load functions
	if err := (Loader{}).Load(ctx, rdb); err != nil {
		t.Fatalf("FUNCTION LOAD: %v", err)
	}

	eng := NewEngine(rdb)

	key := "match:player:{pid:u1}:game:g1"
	// prepare: set initial status=matching, updated_at=0
	if err := rdb.HSet(ctx, key, "status", "matching").Err(); err != nil {
		t.Fatalf("HSET init: %v", err)
	}

	// 1) Batch: condition status==matching, set updated_at=now, collect ticket_id (empty)
	now := time.Now().Unix()
	br, err := eng.HashBatchApply(ctx, BatchRequest{
		Keys:    []string{key},
		TTL:     2 * time.Minute,
		TTLMode: TTLSetNX,
		Ops: []BatchOp{{
			KeyIndex: 1,
			Conds:    []Condition{{Field: "status", Op: OpEQ, Value: "matching", Type: TypeStr}},
			Sets:     []FieldValue{{Field: "updated_at", Value: int64ToStr(now)}},
			Collect:  []string{"ticket_id"},
		}},
	})
	if err != nil {
		t.Fatalf("HashBatchApply: %v", err)
	}
	if len(br.Executed) != 1 || !br.Executed[0] {
		t.Fatalf("expected executed=true, got %#v", br.Executed)
	}

	// 2) When status!=matching, op should not execute
	if err := rdb.HSet(ctx, key, "status", "finished").Err(); err != nil {
		t.Fatalf("HSET: %v", err)
	}
	br2, err := eng.HashBatchApply(ctx, BatchRequest{
		Keys:    []string{key},
		TTL:     time.Minute,
		TTLMode: TTLSetNX,
		Ops: []BatchOp{{
			KeyIndex: 1,
			Conds:    []Condition{{Field: "status", Op: OpEQ, Value: "matching", Type: TypeStr}},
			Sets:     []FieldValue{{Field: "updated_at", Value: int64ToStr(now + 1)}},
		}},
	})
	if err != nil {
		t.Fatalf("HashBatchApply 2: %v", err)
	}
	if len(br2.Executed) != 1 || br2.Executed[0] {
		t.Fatalf("expected executed=false, got %#v", br2.Executed)
	}
}

func int64ToStr(v int64) string {
	return strconv.FormatInt(v, 10)
}
