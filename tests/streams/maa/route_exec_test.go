//go:build kwiltest

package maa

import (
	"context"
	"encoding/hex"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/trufnetwork/kwil-db/common"
	"github.com/trufnetwork/kwil-db/core/crypto"
	coreauth "github.com/trufnetwork/kwil-db/core/crypto/auth"
	"github.com/trufnetwork/kwil-db/core/log"
	kwilTypes "github.com/trufnetwork/kwil-db/core/types"
	authExt "github.com/trufnetwork/kwil-db/extensions/auth"
	"github.com/trufnetwork/kwil-db/node/accounts"
	erc20bridge "github.com/trufnetwork/kwil-db/node/exts/erc20-bridge/erc20"
	"github.com/trufnetwork/kwil-db/node/txapp"
	kwilTesting "github.com/trufnetwork/kwil-db/testing"
	"github.com/trufnetwork/node/internal/migrations"
	testutils "github.com/trufnetwork/node/tests/streams/utils"
	"github.com/trufnetwork/sdk-go/core/util"
)

// This file drives the real maa_exec route: a signed transaction goes through TxApp.Execute,
// so the payload decoding, the nonce, the role and allow-list checks, the caller rewrite and
// the nested database transaction are the ones a node runs. The other files in this package
// reproduce only the context the route builds for the inner call.

const maaRouteChainID = "maa-route-test"

func TestMAAExecRoute(t *testing.T) {
	testutils.RunSchemaTest(t, kwilTesting.SchemaTest{
		Name:           "MAA_ExecRoute",
		SeedStatements: migrations.GetSeedScriptStatements(),
		FunctionTests: []kwilTesting.TestFunc{
			testExecRouteRunsAllowedActions(t),
			testExecRouteRefusesTokenMoves(t),
			testExecRouteBridgeTokens(t),
			testCreateRuleRefusesTokenMoves(t),
			testRuleActionsAreTheStoredList(t),
		},
	}, testutils.GetTestOptionsWithCache())
}

// tokenMoves are pairs that no rule lets a wallet run: every namespace but main, and the
// per-bridge transfer actions. The owner exits with maa_withdraw and maa_bridge_out.
var tokenMoves = [][2]string{
	{wdBridge, "transfer"},
	{wdBridge, "lock"},
	{wdBridge, "bridge"},
	{"HOODI_TT2", "Transfer"}, // the engine resolves names in lower case
	{"kwil_erc20_meta", "transfer"},
	{"main", "hoodi_tt2_transfer"},
	{"main", "HOODI_TT2_Transfer"},
}

// maaKey is a key pair that signs transactions, with its next nonce.
type maaKey struct {
	signer *coreauth.EthPersonalSigner
	addr   util.EthereumAddress
	nonce  uint64
}

func newMAAKey(t *testing.T) *maaKey {
	t.Helper()
	priv, pub, err := crypto.GenerateSecp256k1Key(nil)
	require.NoError(t, err)
	addr, err := util.NewEthereumAddressFromBytes(crypto.EthereumAddressFromPubKey(pub.(*crypto.Secp256k1PublicKey)))
	require.NoError(t, err)
	return &maaKey{
		signer: &coreauth.EthPersonalSigner{Key: *priv.(*crypto.Secp256k1PrivateKey)},
		addr:   addr,
	}
}

// maaRoute executes transactions as a block with the given proposer does.
type maaRoute struct {
	app    *txapp.TxApp
	block  *common.BlockContext
	leader string
}

func newMAARoute(t *testing.T, ctx context.Context, platform *kwilTesting.Platform) *maaRoute {
	t.Helper()
	acctStore, err := accounts.InitializeAccountStore(ctx, platform.DB, log.DiscardLogger)
	require.NoError(t, err)
	app, err := txapp.NewTxApp(ctx, platform.DB, platform.Engine, nil, nil,
		&common.Service{Logger: log.DiscardLogger}, acctStore, platform.Validators)
	require.NoError(t, err)
	leader, leaderAddr := daLeader(t)
	return &maaRoute{
		app: app,
		block: &common.BlockContext{
			Height:    1,
			Timestamp: lpMarketBlock,
			Proposer:  leader,
			ChainContext: &common.ChainContext{
				ChainID: maaRouteChainID,
				NetworkParameters: &common.NetworkParameters{
					DisabledGasCosts:    true, // as on mainnet
					MAAActivationHeight: 1,
				},
			},
		},
		leader: leaderAddr,
	}
}

// exec signs a maa_exec transaction with key and executes it in a block.
func (r *maaRoute) exec(t *testing.T, ctx context.Context, platform *kwilTesting.Platform, key *maaKey, maa []byte, namespace, action string, args ...any) error {
	t.Helper()
	encoded := make([]*kwilTypes.EncodedValue, len(args))
	for i, arg := range args {
		v, err := kwilTypes.EncodeValue(arg)
		require.NoError(t, err)
		encoded[i] = v
	}
	key.nonce++
	tx, err := kwilTypes.CreateTransaction(&kwilTypes.MAAExec{
		MAAAddress: maa,
		Namespace:  namespace,
		Action:     action,
		Arguments:  encoded,
	}, maaRouteChainID, key.nonce)
	require.NoError(t, err)
	tx.Body.Fee = big.NewInt(0)
	require.NoError(t, tx.Sign(key.signer))

	caller, err := authExt.GetIdentifier(tx.Signature.Type, tx.Sender)
	require.NoError(t, err)
	hash := tx.Hash()
	res := r.app.Execute(&common.TxContext{
		Ctx:           ctx,
		TxID:          hash.String(),
		Signer:        tx.Sender,
		Authenticator: tx.Signature.Type,
		Caller:        caller,
		BlockContext:  r.block,
	}, platform.DB, tx)
	return res.Error
}

// splitPairs turns (namespace, action) pairs into the parallel arrays a rule is made from.
func splitPairs(pairs [][2]string) (namespaces, actions []string) {
	namespaces, actions = make([]string, len(pairs)), make([]string, len(pairs))
	for i, pair := range pairs {
		namespaces[i], actions[i] = pair[0], pair[1]
	}
	return namespaces, actions
}

// createRule registers a bps rule with the given allow-list, signed by the agent.
func createRule(t *testing.T, ctx context.Context, platform *kwilTesting.Platform, agent util.EthereumAddress, salt byte, allow [][2]string) ([]byte, error) {
	t.Helper()
	namespaces, actions := splitPairs(allow)
	var ruleID []byte
	err := callAs(ctx, platform, agent, "maa_create_rule", []any{
		repeat(salt, 32), "bps", int64(250), dec(t, "0"), namespaces, actions, make([][]byte, len(allow)),
	}, func(row *common.Row) error {
		ruleID = append([]byte(nil), row.Values[0].([]byte)...)
		return nil
	})
	return ruleID, err
}

// tnUtils calls a tn_utils method that returns one hash.
func tnUtils(t *testing.T, ctx context.Context, platform *kwilTesting.Platform, method string, args ...any) []byte {
	t.Helper()
	var out []byte
	_, err := platform.Engine.CallWithoutEngineCtx(ctx, platform.DB, "tn_utils", method, args,
		func(row *common.Row) error { out = append([]byte(nil), row.Values[0].([]byte)...); return nil })
	require.NoError(t, err)
	return out
}

// storeRule writes a rule to the tables without maa_create_rule, as they hold a rule made
// before maa_create_rule refused some of its pairs.
func storeRule(t *testing.T, ctx context.Context, platform *kwilTesting.Platform, agent util.EthereumAddress, allow [][2]string) []byte {
	t.Helper()
	namespaces, actions := splitPairs(allow)
	rulesHash := tnUtils(t, ctx, platform, "compute_rules_hash", "bps", int64(250), "0", namespaces, actions, make([][]byte, len(allow)))
	ruleID := tnUtils(t, ctx, platform, "derive_rule_id", agent.Bytes(), rulesHash, nil)
	require.NoError(t, platform.Engine.ExecuteWithoutEngineCtx(ctx, platform.DB,
		`{main}INSERT INTO maa_rules (rule_id, restricted_addr, rules_hash, fee_mode, fee_bps, created_at) VALUES ($rule, $agent, $hash, 'bps', 250, 1)`,
		map[string]any{"rule": ruleID, "agent": agent.Bytes(), "hash": rulesHash}, nil))
	for _, pair := range allow {
		require.NoError(t, platform.Engine.ExecuteWithoutEngineCtx(ctx, platform.DB,
			`{main}INSERT INTO maa_allowed_actions (rule_id, namespace, action) VALUES ($rule, $ns, $act)`,
			map[string]any{"rule": ruleID, "ns": pair[0], "act": pair[1]}, nil))
	}
	return ruleID
}

// listPairs returns the (namespace, action) pairs a getter lists for a rule.
func listPairs(t *testing.T, ctx context.Context, platform *kwilTesting.Platform, getter string, ruleID []byte) [][2]string {
	t.Helper()
	var pairs [][2]string
	require.NoError(t, callAs(ctx, platform, util.Unsafe_NewEthereumAddressFromString(restrictedHex), getter, []any{ruleID},
		func(row *common.Row) error {
			pairs = append(pairs, [2]string{row.Values[0].(string), row.Values[1].(string)})
			return nil
		}))
	return pairs
}

// testExecRouteRunsAllowedActions: the actions agents run keep working through the route. The
// trading actions lock and unlock collateral, the data actions pay their fee to the leader from
// one call deep (create_streams, insert_records) and two (insert_record), and the owner withdraws.
func testExecRouteRunsAllowedActions(t *testing.T) func(context.Context, *kwilTesting.Platform) error {
	return func(ctx context.Context, platform *kwilTesting.Platform) error {
		agent, owner := newMAAKey(t), newMAAKey(t)
		marketMaker := util.Unsafe_NewEthereumAddressFromString("0x3333333333333333333333333333333333333333")
		platform.Deployer = agent.addr.Bytes()
		require.NoError(t, erc20bridge.ForTestingInitializeExtension(ctx, platform))
		lpResetFunding()
		route := newMAARoute(t, ctx, platform)

		lpFundTRUF(t, ctx, platform, marketMaker.Address(), "10000000000000000000")
		marketID := int64(createOBMarket(t, ctx, platform, marketMaker, "stexecroute000000000000000000000"))

		ruleID, err := createRule(t, ctx, platform, agent.addr, 0x01, [][2]string{
			{"main", "place_buy_order"}, {"main", "cancel_order"},
			{"main", "create_streams"}, {"main", "insert_record"}, {"main", "insert_records"},
		})
		require.NoError(t, err)
		maa := joinRule(t, ctx, platform, owner.addr, ruleID)
		maaAddr := addrFromBytes(maa)
		wallet := maaAddr.Address()
		lpFundUSDC(t, ctx, platform, wallet, "100000000000000000000")
		lpFundTRUF(t, ctx, platform, wallet, "350000000000000000000")

		require.NoError(t, route.exec(t, ctx, platform, agent, maa, "main", "place_buy_order", marketID, true, int64(40), int64(100)))
		require.Equal(t, "60000000000000000000", balance(t, ctx, platform, wallet), "the order locks 40")
		require.NoError(t, route.exec(t, ctx, platform, agent, maa, "main", "cancel_order", marketID, true, int64(-40)))
		require.Equal(t, "100000000000000000000", balance(t, ctx, platform, wallet), "the cancel returns 40")

		// Three streams in one transaction: the fee has no fixed maximum.
		streams := []string{"stexecroute000000000000000000001", "stexecroute000000000000000000002", "stexecroute000000000000000000003"}
		require.NoError(t, route.exec(t, ctx, platform, agent, maa, "main", "create_streams", streams, []string{"primitive", "primitive", "primitive"}))
		require.Equal(t, "300000000000000000000", balanceTRUF(t, ctx, platform, route.leader), "100 per stream")
		require.NoError(t, route.exec(t, ctx, platform, agent, maa, "main", "insert_records",
			[]string{wallet}, []string{streams[0]}, []int64{100}, []*kwilTypes.Decimal{dec36(t, "1.5")}))
		require.NoError(t, route.exec(t, ctx, platform, agent, maa, "main", "insert_record",
			wallet, streams[0], int64(200), dec36(t, "2.5")))
		require.Equal(t, "302000000000000000000", balanceTRUF(t, ctx, platform, route.leader), "1 per insert")

		require.Error(t, route.exec(t, ctx, platform, agent, maa, "main", "maa_withdraw", wdBridge, dec(t, "100000000000000000000")),
			"the agent does not withdraw")
		require.NoError(t, route.exec(t, ctx, platform, owner, maa, "main", "maa_withdraw", wdBridge, dec(t, "100000000000000000000")))
		require.Equal(t, "0", balance(t, ctx, platform, wallet))
		require.Equal(t, "97500000000000000000", balance(t, ctx, platform, owner.addr.Address()))
		require.Equal(t, "2500000000000000000", balance(t, ctx, platform, agent.addr.Address()))
		return nil
	}
}

// testExecRouteRefusesTokenMoves: a stored rule that lists a token move does not let its wallet
// run it, for either key.
func testExecRouteRefusesTokenMoves(t *testing.T) func(context.Context, *kwilTesting.Platform) error {
	return func(ctx context.Context, platform *kwilTesting.Platform) error {
		agent, owner := newMAAKey(t), newMAAKey(t)
		platform.Deployer = agent.addr.Bytes()
		require.NoError(t, erc20bridge.ForTestingInitializeExtension(ctx, platform))
		lpResetFunding()
		route := newMAARoute(t, ctx, platform)

		ruleID := storeRule(t, ctx, platform, agent.addr, append([][2]string{{"main", "cancel_order"}}, tokenMoves...))
		maa := joinRule(t, ctx, platform, owner.addr, ruleID)
		maaAddr := addrFromBytes(maa)
		wallet := maaAddr.Address()
		full, amount := "250000000000000000000", "1000000000000000000"
		lpFundUSDC(t, ctx, platform, wallet, full)

		var bridgeID *kwilTypes.UUID
		_, err := platform.Engine.CallWithoutEngineCtx(ctx, platform.DB, "kwil_erc20_meta", "id", []any{wdChain, wdEscrow},
			func(row *common.Row) error { bridgeID = row.Values[0].(*kwilTypes.UUID); return nil })
		require.NoError(t, err)

		for _, key := range []*maaKey{agent, owner} {
			for _, pair := range tokenMoves {
				var args []any
				switch {
				case pair[1] == "lock":
					args = []any{dec(t, amount)}
				case pair[0] == "kwil_erc20_meta":
					args = []any{bridgeID, owner.addr.Address(), dec(t, amount)}
				case pair[0] == "main":
					args = []any{owner.addr.Address(), amount} // the wrappers take the amount as text
				default:
					args = []any{owner.addr.Address(), dec(t, amount)}
				}
				err := route.exec(t, ctx, platform, key, maa, pair[0], pair[1], args...)
				require.ErrorContains(t, err, "is not in the allow-list", "%s.%s", pair[0], pair[1])
				require.Equal(t, full, balance(t, ctx, platform, wallet), "%s.%s", pair[0], pair[1])
			}
		}

		// The rule's other entries are still listed.
		require.Equal(t, [][2]string{{"main", "cancel_order"}}, listPairs(t, ctx, platform, "maa_get_allowed_actions", ruleID))
		return nil
	}
}

// testExecRouteBridgeTokens: a rule may list a per-bridge bridge_tokens action. The token
// boundary refuses its bridge call for the agent, at any spelling and recipient.
func testExecRouteBridgeTokens(t *testing.T) func(context.Context, *kwilTesting.Platform) error {
	return func(ctx context.Context, platform *kwilTesting.Platform) error {
		agent, owner := newMAAKey(t), newMAAKey(t)
		platform.Deployer = agent.addr.Bytes()
		require.NoError(t, erc20bridge.ForTestingInitializeExtension(ctx, platform))
		lpResetFunding()
		route := newMAARoute(t, ctx, platform)

		bridgeActions := []string{"hoodi_tt2_bridge_tokens", "HOODI_TT2_BRIDGE_TOKENS"}
		ruleID, err := createRule(t, ctx, platform, agent.addr, 0x01, [][2]string{
			{"main", bridgeActions[0]}, {"main", bridgeActions[1]},
		})
		require.NoError(t, err)
		maa := joinRule(t, ctx, platform, owner.addr, ruleID)
		maaAddr := addrFromBytes(maa)
		full := "250000000000000000000"
		lpFundUSDC(t, ctx, platform, maaAddr.Address(), full)

		for _, action := range bridgeActions {
			for _, recipient := range []string{route.leader, agent.addr.Address(), owner.addr.Address()} {
				err := route.exec(t, ctx, platform, agent, maa, "main", action, recipient, full)
				require.ErrorContains(t, err, "bridge is not allowed under a restricted agent (MAA) execution", action)
				require.Equal(t, full, balance(t, ctx, platform, maaAddr.Address()), action)
			}
		}
		return nil
	}
}

// testCreateRuleRefusesTokenMoves: maa_create_rule names the pair it refuses, and takes the
// actions whose names only resemble one.
func testCreateRuleRefusesTokenMoves(t *testing.T) func(context.Context, *kwilTesting.Platform) error {
	return func(ctx context.Context, platform *kwilTesting.Platform) error {
		agent := newMAAKey(t)
		platform.Deployer = agent.addr.Bytes()
		for _, pair := range tokenMoves {
			_, err := createRule(t, ctx, platform, agent.addr, 0x01, [][2]string{{"main", "cancel_order"}, pair})
			require.ErrorContains(t, err, "action cannot be allow-listed: "+pair[0]+"."+pair[1])
		}
		_, err := createRule(t, ctx, platform, agent.addr, 0x01, [][2]string{
			{"main", "transfer_stream_ownership"}, {"main", "place_sell_order"},
		})
		require.NoError(t, err)
		_, err = createRule(t, ctx, platform, agent.addr, 0x01, nil)
		require.NoError(t, err, "an empty allow-list is a valid rule")
		return nil
	}
}

// testRuleActionsAreTheStoredList: maa_get_rule_actions returns every pair the rule stored, so
// a reader recomputes the rule's hash from it.
func testRuleActionsAreTheStoredList(t *testing.T) func(context.Context, *kwilTesting.Platform) error {
	return func(ctx context.Context, platform *kwilTesting.Platform) error {
		agent := newMAAKey(t)
		platform.Deployer = agent.addr.Bytes()
		stored := append([][2]string{{"main", "cancel_order"}}, tokenMoves...)
		ruleID := storeRule(t, ctx, platform, agent.addr, stored)

		listed := listPairs(t, ctx, platform, "maa_get_rule_actions", ruleID)
		require.ElementsMatch(t, stored, listed)

		namespaces, actions := splitPairs(listed)
		var rulesHash string
		require.NoError(t, callAs(ctx, platform, agent.addr, "maa_get_rule", []any{ruleID},
			func(row *common.Row) error { rulesHash = row.Values[2].(string); return nil }))
		computed := tnUtils(t, ctx, platform, "compute_rules_hash", "bps", int64(250), "0", namespaces, actions, make([][]byte, len(listed)))
		require.Equal(t, rulesHash, "0x"+hex.EncodeToString(computed))

		require.Empty(t, listPairs(t, ctx, platform, "maa_get_rule_actions", repeat(0xee, 32)), "an unknown rule has no rows")
		return nil
	}
}
