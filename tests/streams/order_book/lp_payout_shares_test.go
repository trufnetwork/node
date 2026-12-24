//go:build kwiltest

package order_book

import (
	"context"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/trufnetwork/kwil-db/common"
	kwilTypes "github.com/trufnetwork/kwil-db/core/types"
	erc20bridge "github.com/trufnetwork/kwil-db/node/exts/erc20-bridge/erc20"
	kwilTesting "github.com/trufnetwork/kwil-db/testing"
	"github.com/trufnetwork/node/internal/migrations"
	testutils "github.com/trufnetwork/node/tests/streams/utils"
	"github.com/trufnetwork/sdk-go/core/util"
)

// TestLPPayoutShares checks how distribute_fees splits the LP part of a fee:
// each LP gets its sampled share rounded down, and one LP also gets the
// remainder.
func TestLPPayoutShares(t *testing.T) {
	testutils.RunSchemaTest(t, kwilTesting.SchemaTest{
		Name:           "ORDER_BOOK_LPPayoutShares",
		SeedStatements: migrations.GetSeedScriptStatements(),
		FunctionTests: []kwilTesting.TestFunc{
			testLPPayoutShares(t),
		},
	}, testutils.GetTestOptionsWithCache())
}

func testLPPayoutShares(t *testing.T) func(context.Context, *kwilTesting.Platform) error {
	// Shares are in hundredths of a percent, one row per sampled block and one
	// column per LP.
	cases := []struct {
		name    string
		fee     string
		lpPart  string
		samples [][]int64
	}{
		{"equal shares", "2", "2", [][]int64{{2500, 2500, 2500, 2500}}},
		{"two sampled blocks", "10000000000000000000", "7500000000000000000", [][]int64{{3333, 3333, 3333}, {5000, 2500, 2500}}},
		{"all shares at 0.00", "2", "2", [][]int64{{0, 0}}},
		{"no samples", "10000000000000000000", "7500000000000000000", nil},
	}

	return func(ctx context.Context, platform *kwilTesting.Platform) error {
		lastBalancePoint = nil
		lastTrufBalancePoint = nil
		require.NoError(t, erc20bridge.ForTestingInitializeExtension(ctx, platform))

		// The creator is the data provider of every market and is not an LP.
		creator := util.Unsafe_NewEthereumAddressFromString("0x1111111111111111111111111111111111111111")
		require.NoError(t, giveBalanceChained(ctx, platform, creator.Address(), "1000000000000000000000"))

		var lps []util.EthereumAddress
		for i := 1; i <= 4; i++ {
			lp := util.Unsafe_NewEthereumAddressFromString(fmt.Sprintf("0x%040x", 0xa0+i))
			irExec(t, ctx, platform, `INSERT INTO main.ob_participants (id, wallet_address) VALUES ($1, $2)`, int64(i), lp.Bytes())
			lps = append(lps, lp)
		}

		for i, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				queryComponents, err := encodeQueryComponentsForTests(creator.Address(), fmt.Sprintf("st%030d", i), "get_record", nil)
				require.NoError(t, err)
				var marketID int
				require.NoError(t, callCreateMarket(ctx, platform, &creator, queryComponents, time.Now().Add(24*time.Hour).Unix(), 5, 20,
					func(row *common.Row) error {
						marketID = int(row.Values[0].(int64))
						return nil
					}))
				// Lock some collateral to ensure bridge liquidity for payouts
				require.NoError(t, callPlaceSplitLimitOrder(ctx, platform, &creator, marketID, 50, 100))

				total := int64(0)
				sums := make([]int64, len(lps))
				for block, shares := range tc.samples {
					for lp, share := range shares {
						irExec(t, ctx, platform,
							`INSERT INTO main.ob_rewards (query_id, participant_id, block, reward_percent) VALUES ($1, $2, $3, $4::numeric / 100)`,
							int64(marketID), int64(lp+1), int64(block+1), share)
						sums[lp] += share
						total += share
					}
				}

				before := lpBalances(t, ctx, platform, lps)
				require.NoError(t, fundVaultAndDistributeFees(t, ctx, platform, &creator, marketID, bigInt(t, tc.fee), true))
				paid := lpBalances(t, ctx, platform, lps)
				paidTotal := new(big.Int)
				for lp := range lps {
					paid[lp].Sub(paid[lp], before[lp])
					paidTotal.Add(paidTotal, paid[lp])
				}
				t.Logf("LP part %s, paid %s = %s", tc.lpPart, paid, paidTotal)

				lpPart := bigInt(t, tc.lpPart)
				require.True(t, paidTotal.Cmp(lpPart) <= 0, "LPs got %s of an LP part of %s", paidTotal, lpPart)
				require.Equal(t, paidTotal.String(), recordedLPFees(t, ctx, platform, marketID), "the distribution record must match the payouts")

				if tc.samples == nil {
					require.Zero(t, paidTotal.Sign(), "without samples the LP part stays in the vault")
					return
				}

				require.Equal(t, lpPart.String(), paidTotal.String(), "the LP part is paid out in full")
				if total == 0 {
					require.Equal(t, lpPart.String(), paid[0].String(), "the LP with the lowest id gets all of it")
					return
				}
				withRemainder := 0
				for lp, sum := range sums {
					share := new(big.Int).Mul(lpPart, big.NewInt(sum))
					share.Div(share, big.NewInt(total))
					remainder := new(big.Int).Sub(paid[lp], share)
					if remainder.Sign() == 0 {
						continue
					}
					withRemainder++
					require.True(t, remainder.Sign() > 0 && remainder.Cmp(big.NewInt(int64(len(tc.samples[0])))) < 0,
						"LP %d got %s for a share of %s", lp+1, paid[lp], share)
				}
				require.LessOrEqual(t, withRemainder, 1, "one LP gets the remainder")
			})
		}
		return nil
	}
}

func bigInt(t *testing.T, s string) *big.Int {
	t.Helper()
	n, ok := new(big.Int).SetString(s, 10)
	require.True(t, ok, "invalid integer %q", s)
	return n
}

func lpBalances(t *testing.T, ctx context.Context, platform *kwilTesting.Platform, lps []util.EthereumAddress) []*big.Int {
	t.Helper()
	balances := make([]*big.Int, len(lps))
	for i, lp := range lps {
		balance, err := getUSDCBalance(ctx, platform, lp.Address())
		require.NoError(t, err)
		balances[i] = balance
	}
	return balances
}

// recordedLPFees reads the LP fees of a market's one distribution record.
func recordedLPFees(t *testing.T, ctx context.Context, platform *kwilTesting.Platform, marketID int) string {
	t.Helper()
	var recorded []string
	res, err := platform.Engine.CallWithoutEngineCtx(ctx, platform.DB, "main", "get_distribution_summary", []any{marketID},
		func(row *common.Row) error {
			recorded = append(recorded, row.Values[1].(*kwilTypes.Decimal).String())
			return nil
		})
	require.NoError(t, err)
	require.NoError(t, res.Error)
	require.Len(t, recorded, 1)
	return recorded[0]
}
