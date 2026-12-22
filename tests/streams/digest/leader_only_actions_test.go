//go:build kwiltest

package tests

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	"github.com/trufnetwork/kwil-db/common"
	"github.com/trufnetwork/kwil-db/core/crypto"
	coreauth "github.com/trufnetwork/kwil-db/core/crypto/auth"
	extauth "github.com/trufnetwork/kwil-db/extensions/auth"
	kwilTesting "github.com/trufnetwork/kwil-db/testing"

	"github.com/trufnetwork/node/internal/migrations"
	testutils "github.com/trufnetwork/node/tests/streams/utils"
	"github.com/trufnetwork/node/tests/streams/utils/setup"
)

// TestLeaderOnlyActionsAcceptOnlyTheLeader runs each action behind
// check_leader_authorization as senders that are not the block leader, and then
// as the leader.
func TestLeaderOnlyActionsAcceptOnlyTheLeader(t *testing.T) {
	testutils.RunSchemaTest(t, kwilTesting.SchemaTest{
		Name:           "leader_only_actions",
		SeedStatements: migrations.GetSeedScriptStatements(),
		FunctionTests:  []kwilTesting.TestFunc{WithPruneStream(testLeaderOnlyActions(t))},
	}, testutils.GetTestOptionsWithCache())
}

func testLeaderOnlyActions(t *testing.T) func(context.Context, *kwilTesting.Platform) error {
	return func(ctx context.Context, platform *kwilTesting.Platform) error {
		const height = int64(1000)
		streamRef, err := setup.GetStreamIdForDeployer(ctx, platform, pruneStreamName)
		if err != nil {
			return errors.Wrap(err, "resolve stream ref")
		}

		leaderKey, _, err := crypto.GenerateSecp256k1Key(nil)
		require.NoError(t, err)
		leaderPub := leaderKey.Public().(*crypto.Secp256k1PublicKey)
		_, edPub, err := crypto.GenerateEd25519Key(nil)
		require.NoError(t, err)
		_, otherGeneric, err := crypto.GenerateSecp256k1Key(nil)
		require.NoError(t, err)
		otherPub := otherGeneric.(*crypto.Secp256k1PublicKey)

		owner, err := newCtxKit(ctx, platform, true)
		require.NoError(t, err)
		exec := func(sql string, args map[string]any) {
			require.NoError(t, platform.Engine.Execute(owner.eng, platform.DB, sql, args, func(*common.Row) error { return nil }), sql)
		}
		count := func(table string) int {
			n, err := queryCount(ctx, platform, "SELECT COUNT(*) FROM "+table, map[string]any{})
			require.NoError(t, err)
			return n
		}
		seed := func() {
			for _, table := range []string{"ob_order_events", "transaction_events", "pending_prune_days"} {
				exec("DELETE FROM "+table, map[string]any{})
			}
			require.NoError(t, clearPruneRecords(ctx, platform, streamRef))
			exec(`INSERT INTO ob_queries (id, hash, query_components, settle_time, created_at, creator, bridge)
				VALUES (1, decode('01','hex'), decode('01','hex'), 9999999999, 1, decode('01','hex'), 'hoodi_tt2') ON CONFLICT DO NOTHING`, map[string]any{})
			exec(`INSERT INTO ob_participants (id, wallet_address) VALUES (1, decode('01','hex')) ON CONFLICT DO NOTHING`, map[string]any{})
			for i := int64(1); i <= 3; i++ {
				exec(`INSERT INTO ob_order_events (id, tx_hash, query_id, participant_id, event_type, outcome, price, amount, block_height, block_timestamp)
					VALUES ($id, decode('01','hex'), 1, 1, 'buy_placed', true, 50, 1, $h, 1)`, map[string]any{"$id": i, "$h": int64(1)})
				exec(`INSERT INTO transaction_events (tx_id, block_height, method_id, caller, fee_amount)
					VALUES ($id, $h, 2, '0x0000000000000000000000000000000000000001', 1::NUMERIC(78,0))`, map[string]any{"$id": string(rune('a' + i)), "$h": int64(1)})
			}
			// Day 1 holds six distinct values inside one day; days 2 to 5 restate one value.
			var records []pruneRecord
			for i, v := range []string{"5", "9", "4", "1", "3", "7"} {
				records = append(records, pruneRecord{Day: daySecs + int64(i)*3600, Value: v, Seconds: true})
			}
			for day := int64(2); day <= 5; day++ {
				records = append(records, pruneRecord{Day: day, Value: "20"})
			}
			require.NoError(t, seedPruneRecords(ctx, platform, streamRef, records))
			require.NoError(t, insertPendingDay(ctx, platform, streamRef, 1))
		}

		call := func(authenticator string, signer []byte, action string, args []any) error {
			caller, err := extauth.GetIdentifier(authenticator, signer)
			require.NoError(t, err)
			res, err := platform.Engine.Call(&common.EngineContext{TxContext: &common.TxContext{
				Ctx:           ctx,
				BlockContext:  &common.BlockContext{Height: height, Timestamp: time.Now().Unix(), Proposer: leaderPub},
				Signer:        signer,
				Caller:        caller,
				TxID:          platform.Txid(),
				Authenticator: authenticator,
			}}, platform.DB, "", action, args, func(*common.Row) error { return nil })
			if err != nil {
				return err
			}
			return res.Error
		}

		actions := []struct {
			name, table string
			args        []any
		}{
			{"trim_order_events", "ob_order_events", []any{int64(100), int64(1000)}},
			{"trim_transaction_events", "transaction_events", []any{int64(100), int64(1000)}},
			{"batch_digest", "primitive_events", []any{[]int{streamRef}, []int{1}, 1000, 0}},
			{"auto_digest", "primitive_events", []any{1000, 24, 0}},
			{"batch_prune_duplicates", "primitive_events", []any{[]int{streamRef}, 30 * daySecs, 1000}},
			{"auto_prune_duplicates", "primitive_events", []any{1000, 100, 30}},
		}

		var accepted []string
		for _, s := range []struct {
			authenticator string
			signer        []byte
		}{
			{coreauth.EthPersonalSignAuth, crypto.EthereumAddressFromPubKey(otherPub)},
			{coreauth.Secp256k1Auth, otherPub.Bytes()},
			{coreauth.Ed25519Auth, edPub.Bytes()},
		} {
			for _, a := range actions {
				seed()
				before := count(a.table)
				err := call(s.authenticator, s.signer, a.name, a.args)
				after := count(a.table)
				t.Logf("%-13s non-leader %-24s %s rows %d -> %d err=%v", s.authenticator, a.name, a.table, before, after, err)
				if err == nil || !strings.Contains(err.Error(), "Only the current block leader") || after != before {
					accepted = append(accepted, s.authenticator+" "+a.name)
				}
			}
		}
		require.Empty(t, accepted, "a sender that is not the leader ran a leader-only action")

		// The leader still runs each of them, under both schemes its key can sign with.
		for _, s := range []struct {
			authenticator string
			signer        []byte
		}{
			{coreauth.EthPersonalSignAuth, crypto.EthereumAddressFromPubKey(leaderPub)},
			{coreauth.Secp256k1Auth, leaderPub.Bytes()},
		} {
			for _, a := range actions {
				seed()
				require.NoError(t, call(s.authenticator, s.signer, a.name, a.args), "%s %s refused the leader", s.authenticator, a.name)
			}
		}
		return nil
	}
}
