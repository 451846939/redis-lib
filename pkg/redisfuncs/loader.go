package redisfuncs

import (
	"context"
	_ "embed"
	"fmt"
	"io/fs"
	"sort"
	"strings"

	"github.com/redis/go-redis/v9"
)

//
// ===== 默认内置 libraries =====
//

//go:embed library.lua
var LibraryLua string

// 以后如果你要加新的默认库，只需要：
//   1. go:embed 一个新 lua
//   2. 在 defaultLibraries() 里加一行
//
// 例如：
// //go:embed library_ext.lua
// var LibraryExtLua string

func defaultLibraries() []string {
	return []string{
		LibraryLua,
		// LibraryExtLua,
	}
}

//
// ===== Loader =====
//

type Loader struct {
	// 默认内置 libraries（可多个）
	DefaultLibraries []string

	// 额外直接传入的 libraries
	ExtraLibraries []string

	// 可选：从目录加载 *.lua
	FS  fs.FS
	Dir string
}

// NewLoader 默认：加载所有内置 libraries
func NewLoader() Loader {
	return Loader{
		DefaultLibraries: defaultLibraries(),
	}
}

// WithExtras 追加额外 library（字符串形式）
func (l Loader) WithExtras(libs ...string) Loader {
	l.ExtraLibraries = append(l.ExtraLibraries, libs...)
	return l
}

// WithDir 从目录加载 *.lua（与默认库并存）
func (l Loader) WithDir(fsys fs.FS, dir string) Loader {
	l.FS = fsys
	l.Dir = dir
	return l
}

// WithoutDefaults 不加载任何默认库（一般不需要，用于测试/特殊场景）
func (l Loader) WithoutDefaults() Loader {
	l.DefaultLibraries = nil
	return l
}

//
// ===== 对外入口 =====
//

// Load：兼容你之前直接对 *redis.Client 调用的方式
func (l Loader) Load(ctx context.Context, rdb *redis.Client) error {
	return l.EnsureFunctionsLoaded(ctx, rdb)
}

// EnsureFunctionsLoaded：支持 Client / Cluster / Ring
func (l Loader) EnsureFunctionsLoaded(ctx context.Context, uni redis.UniversalClient) error {
	libs, err := l.collectLibraries()
	if err != nil {
		return err
	}

	loadAll := func(ctx context.Context, c *redis.Client) error {
		for _, lua := range libs {
			if err := c.FunctionLoadReplace(ctx, lua).Err(); err != nil {
				return err
			}
		}
		return nil
	}

	switch c := uni.(type) {
	case *redis.Client:
		return loadAll(ctx, c)

	case *redis.ClusterClient:
		return c.ForEachMaster(ctx, func(ctx context.Context, shard *redis.Client) error {
			return loadAll(ctx, shard)
		})

	case *redis.Ring:
		return c.ForEachShard(ctx, func(ctx context.Context, shard *redis.Client) error {
			return loadAll(ctx, shard)
		})

	default:
		return fmt.Errorf("unsupported client type: %T", uni)
	}
}

//
// ===== 内部：收集所有 libraries =====
//

func (l Loader) collectLibraries() ([]string, error) {
	var out []string

	appendLib := func(src string, idx int, s string) error {
		if strings.TrimSpace(s) == "" {
			return fmt.Errorf("%s library[%d] is empty", src, idx)
		}
		out = append(out, s)
		return nil
	}

	// 1️⃣ 默认库
	for i, s := range l.DefaultLibraries {
		if err := appendLib("default", i, s); err != nil {
			return nil, err
		}
	}

	// 2️⃣ 目录库
	if l.FS != nil && l.Dir != "" {
		matches, err := fs.Glob(l.FS, l.Dir+"/*.lua")
		if err != nil {
			return nil, fmt.Errorf("glob %q: %w", l.Dir, err)
		}
		sort.Strings(matches)

		for _, p := range matches {
			b, err := fs.ReadFile(l.FS, p)
			if err != nil {
				return nil, fmt.Errorf("read %q: %w", p, err)
			}
			if err := appendLib("dir:"+p, 0, string(b)); err != nil {
				return nil, err
			}
		}
	}

	// 3️⃣ 额外字符串库
	for i, s := range l.ExtraLibraries {
		if err := appendLib("extra", i, s); err != nil {
			return nil, err
		}
	}

	if len(out) == 0 {
		return nil, fmt.Errorf("no redis function libraries to load")
	}
	return out, nil
}
