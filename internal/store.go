package synchronizer

import (
	"context"
	"errors"
	"fmt"
	"redis-lib/internal/redisfuncs"
	"strconv"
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

// Upsert：写结构体非零值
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
		TTL:     ttl,
		TTLMode: redisfuncs.TTLSetNX,
		Ops: []redisfuncs.BatchOp{{
			Key:   key,
			Steps: []redisfuncs.Step{{Groups: [][]redisfuncs.Condition{{}}}}, // 恒真
			Sets:  sets,
		}},
	})
	return err
}

// Claim：step1: status==matching（失败→-1）
// step2: 允许不存在 OR 等于我（OR-group） → 成功则写入 claim_id 与 updated_at
func (s *Store) ClaimPlayerGame(ctx context.Context, key PGKey, matchID string, ttl time.Duration) (int64, error) {
	if key.PlayerID == "" || key.GameID == "" || matchID == "" {
		return 0, errors.New("missing playerId/gameId/matchId")
	}
	rkey := playerGameKey(s.RedisPrefix, key.PlayerID, key.GameID)
	nowStr := strconv.FormatInt(time.Now().Unix(), 10)

	tClaim := redisfuncs.FieldTag[PlayerGame](func(p *PlayerGame) any { return &p.ClaimID })
	tUpdated := redisfuncs.FieldTag[PlayerGame](func(p *PlayerGame) any { return &p.UpdatedAt })

	br, err := s.eng.HashBatchApply(ctx, redisfuncs.BatchRequest{
		TTL:         ttl,
		TTLMode:     redisfuncs.TTLSetNX,
		StopOnFirst: true,
		Diag:        true,
		Ops: []redisfuncs.BatchOp{{
			Key: rkey,
			Steps: []redisfuncs.Step{
				{ // step1: status==matching
					Groups: [][]redisfuncs.Condition{
						{redisfuncs.EQ[PlayerGame](func(p *PlayerGame) any { return &p.Status }, StatusMatching)},
					},
				},
				{ // step2: (NEX claim_id) OR (claim_id == matchID)
					Groups: [][]redisfuncs.Condition{
						{redisfuncs.NEX[PlayerGame](func(p *PlayerGame) any { return &p.ClaimID })},
						{redisfuncs.EQ[PlayerGame](func(p *PlayerGame) any { return &p.ClaimID }, matchID)},
					},
				},
			},
			Sets: []redisfuncs.FieldValue{
				{Field: tClaim, Value: matchID}, // 幂等
				{Field: tUpdated, Value: nowStr},
			},
		}},
	})
	if err != nil {
		return 0, err
	}
	if len(br.Executed) != 1 {
		return 0, fmt.Errorf("unexpected reply")
	}
	if br.Executed[0] {
		return 1, nil
	}
	// 失败：Diag[0] 是第几步挂了
	if len(br.Diag) == 1 {
		switch br.Diag[0] {
		case 1:
			return -1, nil // status 不匹配
		case 2:
			return -2, nil // 已被别人占
		}
	}
	return 0, nil
}

func (s *Store) ReleasePlayerClaim(ctx context.Context, key PGKey, matchID string, ttl time.Duration) error {
	if key.PlayerID == "" || key.GameID == "" || matchID == "" {
		return errors.New("missing playerId/gameId/matchId")
	}
	rkey := playerGameKey(s.RedisPrefix, key.PlayerID, key.GameID)

	_, err := s.eng.HashBatchApply(ctx, redisfuncs.BatchRequest{
		TTL:     ttl,
		TTLMode: redisfuncs.TTLSetNX,
		Ops: []redisfuncs.BatchOp{{
			Key: rkey,
			Steps: []redisfuncs.Step{
				{Groups: [][]redisfuncs.Condition{
					{redisfuncs.EQ[PlayerGame](func(p *PlayerGame) any { return &p.ClaimID }, matchID)},
				}},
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

	now := time.Now().Unix()

	tStatus := redisfuncs.FieldTag[PlayerGame](func(p *PlayerGame) any { return &p.Status })
	tUpdated := redisfuncs.FieldTag[PlayerGame](func(p *PlayerGame) any { return &p.UpdatedAt })
	tTid := redisfuncs.FieldTag[PlayerGame](func(p *PlayerGame) any { return &p.TicketID })

	ops := make([]redisfuncs.BatchOp, 0, 1+len(cancels))
	// winner: matching -> finished
	ops = append(ops, redisfuncs.BatchOp{
		Key: playerGameKey(s.RedisPrefix, pid, winner),
		Steps: []redisfuncs.Step{
			{Groups: [][]redisfuncs.Condition{
				{redisfuncs.EQ[PlayerGame](func(p *PlayerGame) any { return &p.Status }, StatusMatching)},
			}},
		},
		Sets: []redisfuncs.FieldValue{
			{Field: tStatus, Value: StatusFinished},
			{Field: tUpdated, Value: fmt.Sprintf("%d", now)},
		},
	})
	// cancels: matching -> canceled（并收集 ticket_id）
	for _, g := range cancels {
		ops = append(ops, redisfuncs.BatchOp{
			Key: playerGameKey(s.RedisPrefix, pid, g),
			Steps: []redisfuncs.Step{
				{Groups: [][]redisfuncs.Condition{
					{redisfuncs.EQ[PlayerGame](func(p *PlayerGame) any { return &p.Status }, StatusMatching)},
				}},
			},
			Sets: []redisfuncs.FieldValue{
				{Field: tStatus, Value: StatusCanceled},
				{Field: tUpdated, Value: fmt.Sprintf("%d", now)},
			},
			Collect: []string{tTid},
		})
	}

	br, err := s.eng.HashBatchApply(ctx, redisfuncs.BatchRequest{
		TTL:     ttl,
		TTLMode: redisfuncs.TTLSetNX,
		Ops:     ops, // 直接给 Key，Engine 自动收集 KEYS 并做同槽校验
	})
	if err != nil {
		return nil, err
	}
	return br.Collected, nil
}
