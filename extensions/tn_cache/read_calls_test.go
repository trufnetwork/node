package tn_cache

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/trufnetwork/kwil-db/common"
	"github.com/trufnetwork/kwil-db/core/log"
	"github.com/trufnetwork/kwil-db/node/types/sql"
)

type stubDB struct {
	sql.DB
	mode sql.AccessMode
}

func (s stubDB) AccessMode() sql.AccessMode { return s.mode }

// TestMethodsServeReadCalls checks that the cache serves read calls.
func TestMethodsServeReadCalls(t *testing.T) {
	previous := GetExtension()
	t.Cleanup(func() { SetExtension(previous) })
	SetExtension(NewExtension(log.DiscardLogger, nil, nil, nil, nil, nil, nil, true))

	ctxWith := func(chain *common.ChainContext) *common.EngineContext {
		return &common.EngineContext{TxContext: &common.TxContext{
			Ctx:          context.Background(),
			BlockContext: &common.BlockContext{Height: 1, ChainContext: chain},
		}}
	}
	chain := &common.ChainContext{ChainID: "test-chain"}
	writes, reads := &common.App{DB: stubDB{mode: sql.ReadWrite}}, &common.App{DB: stubDB{mode: sql.ReadOnly}}

	for name, tc := range map[string]struct {
		ctx    *common.EngineContext
		app    *common.App
		served bool
	}{
		"ReadOnlyConnection": {ctxWith(chain), reads, true},
		"NoChain":            {ctxWith(nil), writes, true},
		"NoChainID":          {ctxWith(&common.ChainContext{}), writes, true},
		"Block":              {ctxWith(chain), writes, false},
	} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, HandleIsEnabled(tc.ctx, tc.app, nil, func(row []any) error {
				require.Equal(t, []any{tc.served}, row)
				return nil
			}))

			called := false
			err := readOnlyMethod(func(*common.EngineContext, *common.App, []any, func([]any) error) error {
				called = true
				return nil
			})(tc.ctx, tc.app, nil, nil)
			require.Equal(t, tc.served, called)
			if tc.served {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errCacheDisabled)
			}
		})
	}

	// Every other method has the same limit.
	precompile, err := InitializeCachePrecompile(context.Background(), nil, nil, "", nil)
	require.NoError(t, err)
	for _, method := range precompile.Methods {
		if method.Name != "is_enabled" {
			require.ErrorIs(t, method.Handler(ctxWith(chain), writes, nil, nil), errCacheDisabled, method.Name)
		}
	}
}
