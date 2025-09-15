package synchronizer

import (
	"context"
	"os"
	"redis-lib/internal/redisfuncs"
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

func TestStore_FullFlow(t *testing.T) {
	ctx := context.Background()
	rdb := redisClient(t)
	defer rdb.Close()

	// load functions
	if err := (redisfuncs.Loader{}).Load(ctx, rdb); err != nil {
		t.Fatalf("FUNCTION LOAD: %v", err)
	}

	s := NewStore(rdb, "")

	// upsert three games
	now := time.Now().Unix()
	for _, gid := range []string{"g-1", "g-2", "g-3"} {
		pg := &PlayerGame{
			PlayerID:  "u42",
			GameID:    gid,
			Status:    StatusMatching,
			UpdatedAt: now,
			TicketID:  "tid-" + gid,
		}
		if err := s.UpsertPlayerGame(ctx, pg, 3*time.Minute); err != nil {
			t.Fatalf("upsert %s: %v", gid, err)
		}
	}

	// claim g-1
	code, err := s.ClaimPlayerGame(ctx, PGKey{"u42", "g-1"}, "match-xyz", 2*time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if code != 1 {
		t.Fatalf("claim want 1, got %d", code)
	}

	// release g-1
	if err := s.ReleasePlayerClaim(ctx, PGKey{"u42", "g-1"}, "match-xyz", 2*time.Minute); err != nil {
		t.Fatalf("release: %v", err)
	}

	// finish winner=g-1, cancel g-2,g-3
	tids, err := s.FinishAndCancel(ctx, "u42", "g-1", []string{"g-2", "g-3"}, 3*time.Minute)
	if err != nil {
		t.Fatalf("finish&cancel: %v", err)
	}
	// 两个被取消的 ticket_id 应当返回
	if len(tids) != 2 {
		t.Fatalf("want 2 tids, got %v", tids)
	}
}

func rcStore(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Skipf("skip: redis not available at %s", addr)
	}
	_ = rdb.FlushDB(context.Background()).Err()
	return rdb
}

func TestStore_Flow(t *testing.T) {
	ctx := context.Background()
	rdb := rcStore(t)
	defer rdb.Close()

	if err := (redisfuncs.Loader{}).Load(ctx, rdb); err != nil {
		t.Fatalf("FUNCTION LOAD: %v", err)
	}
	s := NewStore(rdb, "")

	// upsert 三局
	now := time.Now().Unix()
	mks := []string{"g-1", "g-2", "g-3"}
	for _, gid := range mks {
		pg := &PlayerGame{
			PlayerID:  "u42",
			GameID:    gid,
			Status:    StatusMatching,
			UpdatedAt: now,
			TicketID:  "tid-" + gid,
		}
		if err := s.UpsertPlayerGame(ctx, pg, 2*time.Minute); err != nil {
			t.Fatalf("upsert %s: %v", gid, err)
		}
	}

	// claim 成功
	code, err := s.ClaimPlayerGame(ctx, PGKey{"u42", "g-1"}, "match-xyz", time.Minute)
	if err != nil || code != 1 {
		t.Fatalf("claim want 1, got %d (%v)", code, err)
	}

	// 重入（同 match）
	code2, err := s.ClaimPlayerGame(ctx, PGKey{"u42", "g-1"}, "match-xyz", time.Minute)
	if err != nil || code2 != 1 {
		t.Fatalf("reclaim want 1, got %d (%v)", code2, err)
	}

	// 被他人占用
	code3, err := s.ClaimPlayerGame(ctx, PGKey{"u42", "g-1"}, "match-abc", time.Minute)
	if err != nil || code3 != -2 {
		t.Fatalf("claim occupied want -2, got %d (%v)", code3, err)
	}

	// 改状态为 finished → 再 claim 应该 -1
	k := playerGameKey("", "u42", "g-1")
	if err := rdb.HSet(ctx, k, "status", StatusFinished).Err(); err != nil {
		t.Fatal(err)
	}
	code4, _ := s.ClaimPlayerGame(ctx, PGKey{"u42", "g-1"}, "match-xyz", time.Minute)
	if code4 != -1 {
		t.Fatalf("status mismatch want -1, got %d", code4)
	}

	// release
	if err := s.ReleasePlayerClaim(ctx, PGKey{"u42", "g-1"}, "match-xyz", time.Minute); err != nil {
		t.Fatalf("release: %v", err)
	}

	// finish winner=g-2, cancel g-3
	tids, err := s.FinishAndCancel(ctx, "u42", "g-2", []string{"g-3"}, time.Minute)
	if err != nil {
		t.Fatalf("finish&cancel: %v", err)
	}
	if len(tids) != 1 || tids[0] != "tid-g-3" {
		t.Fatalf("collect tids want [tid-g-3], got %#v", tids)
	}
}
