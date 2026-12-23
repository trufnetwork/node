//go:build kwiltest

package order_book

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/trufnetwork/kwil-db/common"
	kwilTesting "github.com/trufnetwork/kwil-db/testing"
	"github.com/trufnetwork/node/internal/migrations"
	testutils "github.com/trufnetwork/node/tests/streams/utils"
	"github.com/trufnetwork/sdk-go/core/util"
)

// TestRowLimits checks how many rows the paged read actions return without a
// limit and for a given one.
func TestRowLimits(t *testing.T) {
	owner := util.Unsafe_NewEthereumAddressFromString("0x1111111111111111111111111111111111111111")
	testutils.RunSchemaTest(t, kwilTesting.SchemaTest{
		Name:           "ROW_LIMITS",
		SeedStatements: migrations.GetSeedScriptStatements(),
		Owner:          owner.Address(),
		FunctionTests:  []kwilTesting.TestFunc{testRowLimits(t)},
	}, testutils.GetTestOptionsWithCache())
}

func testRowLimits(t *testing.T) kwilTesting.TestFunc {
	return func(ctx context.Context, platform *kwilTesting.Platform) error {
		require.NoError(t, richlistSetup(ctx, platform))
		insert := func(stmt string, args map[string]any) {
			t.Helper()
			require.NoError(t, platform.Engine.ExecuteWithoutEngineCtx(ctx, platform.DB, "{main}"+stmt, args, nil))
		}

		const rows = 5001
		ids := make([]int64, rows)
		hashes := make([][]byte, rows)
		names := make([]string, rows)
		addrs := make([][]byte, rows)
		wallets := make([]string, rows)
		for i := range ids {
			ids[i] = int64(i + 1)
			hashes[i] = binary.BigEndian.AppendUint64(make([]byte, 24), uint64(i+1))
			names[i] = fmt.Sprintf("%064x", i+1)
			addrs[i] = hashes[i][12:]
			wallets[i] = fmt.Sprintf("0x%040x", i+1)
		}
		for _, wallet := range wallets[:51] {
			require.NoError(t, seedTrufBalance(ctx, platform, wallet, "1000000000000000000"))
		}
		insert(`INSERT INTO attestations (request_tx_id, attestation_hash, requester, result_canonical, created_height)
			SELECT u.n, u.h, $addr, $addr, 1 FROM UNNEST($names, $hashes) AS u(n, h)`,
			map[string]any{"names": names, "hashes": hashes, "addr": addrs[0]})
		insert(`INSERT INTO roles (owner, role_name, display_name, role_type, created_at) VALUES ($o, 'readers', 'Readers', 'user', 1)`,
			map[string]any{"o": wallets[0]})
		insert(`INSERT INTO role_members (owner, role_name, wallet, granted_at, granted_by)
			SELECT $o, 'readers', u.w, 1, $o FROM UNNEST($wallets) AS u(w)`,
			map[string]any{"o": wallets[0], "wallets": wallets[:101]})
		insert(`INSERT INTO maa_rules (rule_id, restricted_addr, rules_hash, fee_mode, created_at)
			SELECT u.h, $addr, u.h, 'bps', 1 FROM UNNEST($hashes) AS u(h)`,
			map[string]any{"hashes": hashes[:101], "addr": addrs[0]})
		insert(`INSERT INTO maa_instances (maa_address, rule_id, unrestricted_addr, created_at)
			SELECT u.a, $rule, $addr, 1 FROM UNNEST($addrs) AS u(a)`,
			map[string]any{"addrs": addrs[:101], "rule": hashes[0], "addr": addrs[0]})
		insert(`INSERT INTO maa_events (id, rule_id, event_type, actor_role, actor_addr, tx_hash, block_height, block_timestamp)
			SELECT u.i, $rule, 'JOIN', 'unrestricted', $addr, $rule, 1, 1 FROM UNNEST($ids) AS u(i)`,
			map[string]any{"ids": ids[:101], "rule": hashes[0], "addr": addrs[0]})
		insert(`INSERT INTO ob_participants (id, wallet_address) VALUES (1, $addr)`, map[string]any{"addr": addrs[0]})
		insert(`INSERT INTO ob_queries (id, hash, query_components, settle_time, created_at, creator, bridge)
			VALUES (1, $rule, $rule, 1, 1, $addr, 'hoodi_tt2')`, map[string]any{"rule": hashes[0], "addr": addrs[0]})
		insert(`INSERT INTO ob_order_events (id, tx_hash, query_id, participant_id, event_type, outcome, price, amount, block_height, block_timestamp)
			SELECT u.i, $rule, 1, 1, 'buy_placed', true, 40, 1, 1, 1 FROM UNNEST($ids) AS u(i)`,
			map[string]any{"ids": ids[:1001], "rule": hashes[0]})

		count := func(action string, args ...any) (n int, err error) {
			err = callActionQueries(ctx, platform, richlistReader(), action, args, func(*common.Row) error { n++; return nil })
			return n, err
		}
		for _, tc := range []struct {
			action string
			args   func(limit any) []any
			unset  int   // rows for a NULL limit
			limit  int64 // a limit above unset
			want   int   // rows for that limit
		}{
			{"get_ordered_balances", func(l any) []any { return []any{"TRUF", false, l, nil} }, 1, 51, 50},
			{"list_attestations", func(l any) []any { return []any{nil, nil, nil, nil, l, nil, nil} }, 5000, 5001, 5000},
			{"list_role_members", func(l any) []any { return []any{wallets[0], "readers", l, nil} }, 100, 101, 101},
			{"maa_list_by_restricted", func(l any) []any { return []any{wallets[0], l, nil} }, 100, 101, 101},
			{"maa_list_by_unrestricted", func(l any) []any { return []any{wallets[0], l, nil} }, 100, 101, 101},
			{"maa_list_instances_by_rule", func(l any) []any { return []any{hashes[0], l, nil} }, 100, 101, 101},
			{"maa_get_events", func(l any) []any { return []any{hashes[0], l, nil} }, 100, 101, 101},
			{"get_order_events_by_wallet", func(l any) []any { return []any{wallets[0], nil, l, nil} }, 100, 1000, 1000},
		} {
			got, err := count(tc.action, tc.args(nil)...)
			require.NoError(t, err, tc.action)
			assert.Equal(t, tc.unset, got, "%s without a limit", tc.action)
			got, err = count(tc.action, tc.args(tc.limit)...)
			require.NoError(t, err, tc.action)
			assert.Equal(t, tc.want, got, "%s with limit %d", tc.action, tc.limit)
		}
		_, err := count("get_order_events_by_wallet", wallets[0], nil, int64(1001), nil)
		assert.ErrorContains(t, err, "limit cannot exceed 1000")
		_, err = count("get_active_markets_for_sampling", nil)
		assert.ErrorContains(t, err, "limit must be >= 1")
		return nil
	}
}
