//go:build kwiltest

package tn_lp_rewards

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/trufnetwork/kwil-db/common"
	coreauth "github.com/trufnetwork/kwil-db/core/crypto/auth"
	kwilTesting "github.com/trufnetwork/kwil-db/testing"
	"github.com/trufnetwork/node/internal/migrations"
	testutils "github.com/trufnetwork/node/tests/streams/utils"
)

func TestEndBlockHookReadsConfigFromBlock(t *testing.T) {
	testutils.RunSchemaTest(t, kwilTesting.SchemaTest{
		Name:           "LP_REWARDS_END_BLOCK_HOOK",
		SeedStatements: migrations.GetSeedScriptStatements(),
		FunctionTests: []kwilTesting.TestFunc{
			testSampledHeights(t),
			testNoConfigRow(t),
			testConfigReadError(t),
		},
	}, testutils.GetTestOptionsWithCache())
}

func execSQL(ctx context.Context, t *testing.T, platform *kwilTesting.Platform, stmt string) {
	t.Helper()
	tx := &common.TxContext{
		Ctx:           ctx,
		BlockContext:  &common.BlockContext{Height: 1},
		Signer:        platform.Deployer,
		Caller:        "0x0000000000000000000000000000000000000000",
		TxID:          platform.Txid(),
		Authenticator: coreauth.EthPersonalSignAuth,
	}
	require.NoError(t, platform.Engine.Execute(&common.EngineContext{TxContext: tx, OverrideAuthz: true},
		platform.DB, stmt, nil, nil), stmt)
}

// recordSamples replaces the sampler with one that logs the arguments of each call.
func recordSamples(ctx context.Context, t *testing.T, platform *kwilTesting.Platform) {
	t.Helper()
	execSQL(ctx, t, platform, `CREATE TABLE lp_sample_log (block INT8 PRIMARY KEY, market_limit INT8 NOT NULL)`)
	execSQL(ctx, t, platform, `CREATE OR REPLACE ACTION sample_all_active_lp_rewards($block INT8, $market_limit INT) PRIVATE {
		INSERT INTO lp_sample_log (block, market_limit) VALUES ($block, $market_limit);
	}`)
}

type sample struct{ block, limit int64 }

func takeSamples(ctx context.Context, t *testing.T, platform *kwilTesting.Platform) []sample {
	t.Helper()
	var got []sample
	require.NoError(t, platform.Engine.ExecuteWithoutEngineCtx(ctx, platform.DB,
		`SELECT block, market_limit FROM lp_sample_log ORDER BY block`, nil,
		func(r *common.Row) error {
			got = append(got, sample{r.Values[0].(int64), r.Values[1].(int64)})
			return nil
		}))
	execSQL(ctx, t, platform, `DELETE FROM lp_sample_log`)
	return got
}

// testSampledHeights checks which heights are sampled, and with which limit, for
// several config rows.
func testSampledHeights(t *testing.T) func(context.Context, *kwilTesting.Platform) error {
	return func(ctx context.Context, platform *kwilTesting.Platform) error {
		recordSamples(ctx, t, platform)
		app := &common.App{DB: platform.DB, Engine: platform.Engine}

		for _, c := range []struct {
			row    string
			height int64
			want   []sample
		}{
			{"enabled = true, sampling_interval_blocks = 50, max_markets_per_run = 1000", 1050, []sample{{1050, 1000}}},
			{"enabled = true, sampling_interval_blocks = 50, max_markets_per_run = 1000", 1051, nil},
			{"enabled = true, sampling_interval_blocks = 7, max_markets_per_run = 3", 1106, []sample{{1106, 3}}},
			{"enabled = true, sampling_interval_blocks = 7, max_markets_per_run = 3", 1110, nil},
			{"enabled = false, sampling_interval_blocks = 50, max_markets_per_run = 1000", 1250, nil},
		} {
			execSQL(ctx, t, platform, "UPDATE lp_rewards_config SET "+c.row+" WHERE id = 1")
			require.NoError(t, endBlockHook(ctx, app, &common.BlockContext{Height: c.height}))
			require.Equal(t, c.want, takeSamples(ctx, t, platform), "%s, height %d", c.row, c.height)
		}
		return nil
	}
}

// testNoConfigRow covers blocks that have no config row, or no config table yet.
// They were executed with an interval of 10 and must stay so.
func testNoConfigRow(t *testing.T) func(context.Context, *kwilTesting.Platform) error {
	return func(ctx context.Context, platform *kwilTesting.Platform) error {
		recordSamples(ctx, t, platform)
		app := &common.App{DB: platform.DB, Engine: platform.Engine}

		for _, stmt := range []string{`DELETE FROM lp_rewards_config`, `DROP TABLE lp_rewards_config`} {
			execSQL(ctx, t, platform, stmt)
			for h := int64(1); h <= 30; h++ {
				require.NoError(t, endBlockHook(ctx, app, &common.BlockContext{Height: h}))
			}
			require.Equal(t, []sample{{10, 1000}, {20, 1000}, {30, 1000}}, takeSamples(ctx, t, platform), stmt)
		}
		return nil
	}
}

// testConfigReadError checks that a failed read fails the block.
func testConfigReadError(t *testing.T) func(context.Context, *kwilTesting.Platform) error {
	return func(ctx context.Context, platform *kwilTesting.Platform) error {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		app := &common.App{DB: platform.DB, Engine: platform.Engine}
		require.ErrorIs(t, endBlockHook(canceled, app, &common.BlockContext{Height: 1001}), context.Canceled)
		return nil
	}
}
