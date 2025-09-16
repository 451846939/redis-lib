package redisfuncs

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/redis/go-redis/v9"
)

//go:embed library.lua
var LibraryLua string

// Loader 只管把 Functions 加载/替换到 Redis 里。
type Loader struct{}

// Load loads/updates functions atomically (REPLACE) so you can ship new versions safely.
func (Loader) Load(ctx context.Context, rdb *redis.Client) error {
	_, err := rdb.Do(ctx, "FUNCTION", "LOAD", "REPLACE", LibraryLua).Result()
	return err
}

// EnsureFunctionsLoaded 支持 *redis.Client / *redis.ClusterClient / *redis.Ring 通过 UniversalClient 传入。
func (Loader) EnsureFunctionsLoaded(ctx context.Context, uni redis.UniversalClient) error {
	switch c := uni.(type) {
	case *redis.Client:
		return c.FunctionLoadReplace(ctx, LibraryLua).Err()

	case *redis.ClusterClient:
		// 在每个 master 节点加载
		return c.ForEachMaster(ctx, func(ctx context.Context, shard *redis.Client) error {
			return shard.FunctionLoadReplace(ctx, LibraryLua).Err()
		})

	case *redis.Ring:
		// 遍历分片：注意要对 shard 调用，而不是 c
		return c.ForEachShard(ctx, func(ctx context.Context, shard *redis.Client) error {
			return shard.FunctionLoadReplace(ctx, LibraryLua).Err()
		})

	default:
		return fmt.Errorf("unsupported client type: %T", uni)
	}
}
