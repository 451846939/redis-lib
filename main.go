package main

import (
	"context"
	"fmt"
	"log"
	"os"
	synchronizer "redis-lib/internal"
	"redis-lib/internal/redisfuncs"
	"time"

	"github.com/redis/go-redis/v9"
)

//TIP <p>To run your code, right-click the code and select <b>Run</b>.</p> <p>Alternatively, click
// the <icon src="AllIcons.Actions.Execute"/> icon in the gutter and select the <b>Run</b> menu item from here.</p>

func main() {
	ctx := context.Background()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}

	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()

	// 加载函数
	if err := (redisfuncs.Loader{}).Load(ctx, rdb); err != nil {
		log.Fatalf("FUNCTION LOAD: %v", err)
	}
	fmt.Println("✅ functions loaded")

	s := synchronizer.NewStore(rdb, "")

	// Upsert
	pg := &synchronizer.PlayerGame{
		PlayerID:  "u42",
		GameID:    "g-1001",
		Status:    synchronizer.StatusMatching,
		UpdatedAt: time.Now().Unix(),
		TicketID:  "tid-777",
		PartyID:   "party-A",
	}
	if err := s.UpsertPlayerGame(ctx, pg, 3*time.Minute); err != nil {
		log.Fatalf("Upsert: %v", err)
	}
	fmt.Println("✅ upsert ok")

	// Claim / Release / Finish&Cancel
	k := synchronizer.PGKey{PlayerID: "u42", GameID: "g-1001"}
	code, _ := s.ClaimPlayerGame(ctx, k, "match-xyz", 2*time.Minute)
	fmt.Println("claim:", code)
	_ = s.ReleasePlayerClaim(ctx, k, "match-xyz", 2*time.Minute)

	// 准备两个待取消
	for _, gid := range []string{"g-1002", "g-1003"} {
		_ = s.UpsertPlayerGame(ctx, &synchronizer.PlayerGame{
			PlayerID:  "u42",
			GameID:    gid,
			Status:    synchronizer.StatusMatching,
			UpdatedAt: time.Now().Unix(),
			TicketID:  "tid-" + gid,
		}, 3*time.Minute)
	}
	tids, _ := s.FinishAndCancel(ctx, "u42", "g-1001", []string{"g-1002", "g-1003"}, 3*time.Minute)
	fmt.Println("canceled tids:", tids)
}
