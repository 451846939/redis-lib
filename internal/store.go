package synchronizer

import (
	"context"
	"errors"
	"fmt"
	"redis-lib/internal/redisfuncs"
	"time"

	"github.com/redis/go-redis/v9"
)

const KeyPlayerGameHashFmt = "match:player:{pid:%s}:game:%s"

func playerGameKey(prefix, pid, gid string) string {
	return fmt.Sprintf(prefix+KeyPlayerGameHashFmt, pid, gid)
}

type PGKey struct{ PlayerID, GameID string }

type PlayerGame struct {
	PlayerID  string `redis:"-"` // 只用于构 key
	GameID    string `redis:"game_id"`
	Status    string `redis:"status"`
	UpdatedAt int64  `redis:"updated_at"`
	TicketID  string `redis:"ticket_id"`
	PartyID   string `redis:"party_id"`
	ClaimID   string `redis:"claim_id"`
}

const (
	StatusMatching = "matching"
	StatusFinished = "finished"
	StatusCanceled = "canceled"
)

type Store struct {
	eng         *redisfuncs.Engine
	RedisPrefix string
}

func NewStore(rdb redis.UniversalClient, prefix string) *Store {
	return &Store{eng: redisfuncs.NewEngine(rdb), RedisPrefix: prefix}
}

// Upsert: 直接把结构体里非零字段写入（不做版本控制）
func (s *Store) UpsertPlayerGame(ctx context.Context, pg *PlayerGame, ttl time.Duration) error {
	if pg == nil {
		return errors.New("nil PlayerGame")
	}
	if pg.PlayerID == "" || pg.GameID == "" {
		return errors.New("missing PlayerID/GameID")
	}
	key := playerGameKey(s.RedisPrefix, pg.PlayerID, pg.GameID)
	if pg.Status == "" {
		pg.Status = StatusMatching
	}
	if pg.UpdatedAt == 0 {
		pg.UpdatedAt = time.Now().Unix()
	}

	sets := redisfuncs.SetFromStruct(*pg)
	_, err := s.eng.HashBatchApply(ctx, redisfuncs.BatchRequest{
		Keys:    []string{key},
		TTL:     ttl,
		TTLMode: redisfuncs.TTLSetNX,
		Ops: []redisfuncs.BatchOp{{
			KeyIndex: 1,
			Sets:     sets,
		}},
	})
	return err
}

// Claim: status==matching 且 claim_id 不存在 → 写入 claim_id；重入（等于自己）允许续期；否则 -1/-2
func (s *Store) ClaimPlayerGame(ctx context.Context, key PGKey, matchID string, ttl time.Duration) (int64, error) {
	if key.PlayerID == "" || key.GameID == "" || matchID == "" {
		return 0, errors.New("missing playerId/gameId/matchId")
	}
	rkey := playerGameKey(s.RedisPrefix, key.PlayerID, key.GameID)
	now := time.Now().Unix()

	// 1) 抢占
	br, err := s.eng.HashBatchApply(ctx, redisfuncs.BatchRequest{
		Keys:    []string{rkey},
		TTL:     ttl,
		TTLMode: redisfuncs.TTLSetNX,
		Ops: []redisfuncs.BatchOp{{
			KeyIndex: 1,
			Conds: []redisfuncs.Condition{
				redisfuncs.EQ[PlayerGame](func(p *PlayerGame) any { return &p.Status }, StatusMatching),
				redisfuncs.NEX[PlayerGame](func(p *PlayerGame) any { return &p.ClaimID }),
			},
			Sets: []redisfuncs.FieldValue{
				redisfuncs.Set[PlayerGame](func(p *PlayerGame) any { return &p.ClaimID }, matchID),
				redisfuncs.Set[PlayerGame](func(p *PlayerGame) any { return &p.UpdatedAt }, now),
			},
		}},
	})
	if err != nil {
		return 0, err
	}
	if len(br.Executed) == 1 && br.Executed[0] {
		return 1, nil
	}

	// 2) 重入（自己）
	br2, err := s.eng.HashBatchApply(ctx, redisfuncs.BatchRequest{
		Keys:    []string{rkey},
		TTL:     ttl,
		TTLMode: redisfuncs.TTLSetNX,
		Ops: []redisfuncs.BatchOp{{
			KeyIndex: 1,
			Conds: []redisfuncs.Condition{
				redisfuncs.EQ[PlayerGame](func(p *PlayerGame) any { return &p.Status }, StatusMatching),
				redisfuncs.EQ[PlayerGame](func(p *PlayerGame) any { return &p.ClaimID }, matchID),
			},
			Sets: []redisfuncs.FieldValue{
				redisfuncs.Set[PlayerGame](func(p *PlayerGame) any { return &p.UpdatedAt }, now),
			},
		}},
	})
	if err != nil {
		return 0, err
	}
	if len(br2.Executed) == 1 && br2.Executed[0] {
		return 1, nil
	}

	// 3) 区分 -1 / -2
	statusTag := redisfuncs.FieldTag[PlayerGame](func(p *PlayerGame) any { return &p.Status })
	st, _ := s.eng.Redis().HGet(ctx, rkey, statusTag).Result()
	if st != StatusMatching {
		return -1, nil
	}
	return -2, nil
}

func (s *Store) ReleasePlayerClaim(ctx context.Context, key PGKey, matchID string, ttl time.Duration) error {
	if key.PlayerID == "" || key.GameID == "" || matchID == "" {
		return errors.New("missing playerId/gameId/matchId")
	}
	rkey := playerGameKey(s.RedisPrefix, key.PlayerID, key.GameID)

	_, err := s.eng.HashBatchApply(ctx, redisfuncs.BatchRequest{
		Keys:    []string{rkey},
		TTL:     ttl,
		TTLMode: redisfuncs.TTLSetNX,
		Ops: []redisfuncs.BatchOp{{
			KeyIndex: 1,
			Conds: []redisfuncs.Condition{
				redisfuncs.EQ[PlayerGame](func(p *PlayerGame) any { return &p.ClaimID }, matchID),
			},
			Dels: []string{
				redisfuncs.FieldTag[PlayerGame](func(p *PlayerGame) any { return &p.ClaimID }),
			},
		}},
	})
	return err
}

func (s *Store) FinishAndCancel(ctx context.Context, pid string, winner string, cancels []string, ttl time.Duration) ([]string, error) {
	if pid == "" || winner == "" {
		return nil, errors.New("missing pid/winner")
	}
	keys := make([]string, 0, 1+len(cancels))
	keys = append(keys, playerGameKey(s.RedisPrefix, pid, winner))
	for _, g := range cancels {
		keys = append(keys, playerGameKey(s.RedisPrefix, pid, g))
	}
	now := time.Now().Unix()

	tStatus := redisfuncs.FieldTag[PlayerGame](func(p *PlayerGame) any { return &p.Status })
	tUpdated := redisfuncs.FieldTag[PlayerGame](func(p *PlayerGame) any { return &p.UpdatedAt })
	tTid := redisfuncs.FieldTag[PlayerGame](func(p *PlayerGame) any { return &p.TicketID })

	ops := make([]redisfuncs.BatchOp, 0, 1+len(cancels))
	ops = append(ops, redisfuncs.BatchOp{
		KeyIndex: 1,
		Conds:    []redisfuncs.Condition{redisfuncs.EQ[PlayerGame](func(p *PlayerGame) any { return &p.Status }, StatusMatching)},
		Sets: []redisfuncs.FieldValue{
			{Field: tStatus, Value: StatusFinished},
			{Field: tUpdated, Value: fmt.Sprintf("%d", now)},
		},
	})
	for i := range cancels {
		ops = append(ops, redisfuncs.BatchOp{
			KeyIndex: 2 + i,
			Conds:    []redisfuncs.Condition{redisfuncs.EQ[PlayerGame](func(p *PlayerGame) any { return &p.Status }, StatusMatching)},
			Sets: []redisfuncs.FieldValue{
				{Field: tStatus, Value: StatusCanceled},
				{Field: tUpdated, Value: fmt.Sprintf("%d", now)},
			},
			Collect: []string{tTid},
		})
	}

	br, err := s.eng.HashBatchApply(ctx, redisfuncs.BatchRequest{
		Keys:    keys,
		TTL:     ttl,
		TTLMode: redisfuncs.TTLSetNX,
		Ops:     ops,
	})
	if err != nil {
		return nil, err
	}
	return br.Collected, nil
}
