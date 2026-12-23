package tn_attestation

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/trufnetwork/kwil-db/common"
	"github.com/trufnetwork/kwil-db/config"
	kwilcrypto "github.com/trufnetwork/kwil-db/core/crypto"
	"github.com/trufnetwork/kwil-db/core/crypto/auth"
	"github.com/trufnetwork/kwil-db/core/log"
	jsonrpc "github.com/trufnetwork/kwil-db/core/rpc/json"
	userjson "github.com/trufnetwork/kwil-db/core/rpc/json/user"
	ktypes "github.com/trufnetwork/kwil-db/core/types"
	nodesql "github.com/trufnetwork/kwil-db/node/types/sql"
)

// fakeMempool admits a transaction only when it carries the account's next
// nonce, as the node's mempool does, and reports the pending nonce.
type fakeMempool struct {
	t     *testing.T
	nonce int64 // nonce of the last admitted transaction

	beforeBroadcast func(call int) // runs before each nonce check
	broadcastErr    error          // returned instead of admitting a transaction
	accountErr      error          // returned instead of the pending nonce

	calls    int
	admitted []string // request_tx_id of every admitted signature, in order
}

func (m *fakeMempool) BroadcastTx(_ context.Context, tx *ktypes.Transaction, _ uint8) (ktypes.Hash, *ktypes.TxResult, error) {
	m.calls++
	if m.beforeBroadcast != nil {
		m.beforeBroadcast(m.calls)
	}
	if m.broadcastErr != nil {
		return ktypes.Hash{}, nil, m.broadcastErr
	}
	if tx.Body.Nonce != uint64(m.nonce)+1 {
		return ktypes.Hash{}, nil, fmt.Errorf("%w: got %d, expected %d", ktypes.ErrInvalidNonce, tx.Body.Nonce, m.nonce+1)
	}
	m.nonce++

	var action ktypes.ActionExecution
	require.NoError(m.t, action.UnmarshalBinary(tx.Body.Payload))
	m.admitted = append(m.admitted, decodeStringArg(m.t, action.Arguments[0][0], "request_tx_id"))
	return ktypes.Hash{}, nil, nil
}

func (m *fakeMempool) GetAccount(_ context.Context, account *ktypes.AccountID, status ktypes.AccountStatus) (*ktypes.Account, error) {
	require.Equal(m.t, ktypes.AccountStatusPending, status)
	if m.accountErr != nil {
		return nil, m.accountErr
	}
	return &ktypes.Account{ID: account, Nonce: m.nonce}, nil
}

func (m *fakeMempool) TxQuery(context.Context, ktypes.Hash) (*ktypes.TxQueryResponse, error) {
	return &ktypes.TxQueryResponse{Height: 1, Result: &ktypes.TxResult{Code: uint32(ktypes.CodeOk)}}, nil
}

// unsignedEngine serves attestations that stay unsigned, as they do for the
// block in which their signatures are broadcast.
type unsignedEngine struct {
	stubEngine
	byHash map[string]*common.Row
}

func (e *unsignedEngine) ExecuteWithoutEngineCtx(ctx context.Context, db nodesql.DB, statement string, params map[string]any, fn func(*common.Row) error) error {
	if hash, ok := params["hash"].([]byte); ok {
		return fn(e.byHash[hex.EncodeToString(hash)])
	}
	return e.stubEngine.ExecuteWithoutEngineCtx(ctx, db, statement, params, fn)
}

// setupLeader makes this node the leader at height 1 with one queued hash per
// attestation, "0xreq0" to "0xreqN". The ledger holds ledgerNonce and the
// mempool holds pendingNonce for the node's account.
func setupLeader(t *testing.T, ledgerNonce, pendingNonce int64, attestations int) (*common.App, *fakeMempool) {
	t.Helper()

	privateKey, _, err := kwilcrypto.GenerateSecp256k1Key(nil)
	require.NoError(t, err)
	require.NoError(t, InitializeValidatorSigner(privateKey))
	t.Cleanup(ResetValidatorSignerForTesting)

	original := getExtension()
	mempool := &fakeMempool{t: t, nonce: pendingNonce}
	ext := &signerExtension{
		logger:             log.DiscardLogger,
		scanIntervalBlocks: 100,
		scanBatchLimit:     100,
	}
	ext.setNodeSigner(auth.GetNodeSigner(privateKey))
	ext.setBroadcaster(mempool)
	ext.setTxQueryClient(mempool)
	ext.startStatusWorker()
	SetExtension(ext)

	engine := &unsignedEngine{byHash: make(map[string]*common.Row)}
	app := &common.App{
		Engine:   engine,
		DB:       stubDB{},
		Accounts: &stubAccounts{acct: &ktypes.Account{Nonce: ledgerNonce}},
		Service: &common.Service{
			Logger:        log.DiscardLogger,
			GenesisConfig: &config.GenesisConfig{ChainID: "test-chain"},
			LocalConfig:   &config.Config{},
		},
	}
	onLeaderAcquire(context.Background(), app, &common.BlockContext{Height: 1})

	queue := GetAttestationQueue()
	t.Cleanup(func() {
		close(ext.statusQueue)
		queue.Clear()
		SetExtension(original)
	})
	for i := range attestations {
		canonical := BuildCanonicalPayload(1, 0, 100,
			bytes.Repeat([]byte{0x55}, 20),
			bytes.Repeat([]byte{byte(i + 1)}, 32),
			5, []byte{0x01}, []byte{0xAA})
		payload, err := ParseCanonicalPayload(canonical)
		require.NoError(t, err)
		hash := computeAttestationHash(payload)
		hashHex := hex.EncodeToString(hash[:])

		engine.byHash[hashHex] = &common.Row{Values: []any{
			fmt.Sprintf("0xreq%d", i), hash[:], []byte("requester"), canonical, int64(100),
		}}
		engine.hashRows = append(engine.hashRows, &common.Row{Values: []any{hashHex}})
		queue.Enqueue(hashHex)
	}
	return app, mempool
}

func endBlock(app *common.App, height int64) {
	onLeaderEndBlock(context.Background(), app, &common.BlockContext{Height: height})
}

func TestRefusedNonceIsRetried(t *testing.T) {
	t.Run("StaleCounter", func(t *testing.T) {
		app, mempool := setupLeader(t, 7, 7, 1)
		getExtension().nonceInitialized = true
		getExtension().pendingNonce = 5

		endBlock(app, 2)
		require.Equal(t, 2, mempool.calls)
		require.Equal(t, []string{"0xreq0"}, mempool.admitted)
	})

	t.Run("AnotherSenderInTheSameBlock", func(t *testing.T) {
		// The other sender has two transactions that the ledger does not show
		// yet, and gets one more in while the queue is being processed.
		app, mempool := setupLeader(t, 7, 9, 4)
		mempool.beforeBroadcast = func(call int) {
			if call == 3 {
				mempool.nonce++
			}
		}

		endBlock(app, 2)
		require.Equal(t, []string{"0xreq0", "0xreq1", "0xreq2", "0xreq3"}, mempool.admitted)
		require.Equal(t, 5, mempool.calls, "only the signature that met the other sender is sent again")
	})

	t.Run("OncePerSignatureInAScanBlock", func(t *testing.T) {
		app, mempool := setupLeader(t, 7, 9, 3)
		getExtension().nonceInitialized = true
		getExtension().pendingNonce = 8

		endBlock(app, 101)
		require.Equal(t, int64(101), getExtension().LastScanHeight())
		require.Equal(t, []string{"0xreq0", "0xreq1", "0xreq2"}, mempool.admitted)
	})

	t.Run("FailedInAScanBlock", func(t *testing.T) {
		app, mempool := setupLeader(t, 7, 7, 2)
		mempool.broadcastErr = ktypes.ErrMempoolFull
		mempool.beforeBroadcast = func(call int) {
			if call == 2 {
				mempool.broadcastErr = nil
			}
		}

		endBlock(app, 101)
		require.Equal(t, []string{"0xreq1", "0xreq0"}, mempool.admitted, "the scan sends only the one that failed")
	})

	t.Run("PendingNonceUnavailable", func(t *testing.T) {
		app, mempool := setupLeader(t, 7, 7, 1)
		mempool.accountErr = fmt.Errorf("account info error")

		endBlock(app, 2)
		require.Equal(t, []string{"0xreq0"}, mempool.admitted, "the ledger nonce is the fallback")
	})
}

func TestRefusedSignatureWaitsForScan(t *testing.T) {
	for name, tc := range map[string]struct {
		err   error
		calls int
	}{
		"NonceRefusedEveryTime": {err: ktypes.ErrInvalidNonce, calls: maxNonceAttempts},
		"OtherError":            {err: ktypes.ErrMempoolFull, calls: 1},
	} {
		t.Run(name, func(t *testing.T) {
			app, mempool := setupLeader(t, 7, 7, 1)
			mempool.broadcastErr = tc.err

			endBlock(app, 2)
			require.Equal(t, tc.calls, mempool.calls)

			// Nothing is carried over to the blocks before the next scan.
			mempool.broadcastErr = nil
			endBlock(app, 3)
			require.Equal(t, tc.calls, mempool.calls)

			endBlock(app, 101)
			require.Equal(t, []string{"0xreq0"}, mempool.admitted)
		})

		t.Run(name+"ThenLeadershipLost", func(t *testing.T) {
			app, mempool := setupLeader(t, 7, 7, 1)
			mempool.broadcastErr = tc.err
			endBlock(app, 2)

			mempool.broadcastErr = nil
			onLeaderLose(context.Background(), app, &common.BlockContext{Height: 3})
			endBlock(app, 3)
			endBlock(app, 101)
			require.Equal(t, tc.calls, mempool.calls)
		})
	}
}

// TestJSONRPCBroadcasterNonce checks the two answers of the node's RPC server the
// retry depends on: the type of a refused nonce and the pending account nonce.
func TestJSONRPCBroadcasterNonce(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.Method == "user.broadcast" {
			data, _ := json.Marshal(userjson.BroadcastError{ErrCode: uint32(ktypes.CodeInvalidNonce)})
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":%d,"message":"broadcast error","data":%s}}`,
				req.ID, jsonrpc.ErrorBroadcastRejected, data)
			return
		}
		nonce := 7
		if strings.Contains(string(req.Params), `"status":1`) {
			nonce = 9
		}
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"balance":"0","nonce":%d}}`, req.ID, nonce)
	}))
	defer server.Close()

	u, err := url.Parse(server.URL)
	require.NoError(t, err)
	broadcaster, client := makeBroadcasterFromURL(u)

	_, _, err = broadcaster.BroadcastTx(context.Background(), &ktypes.Transaction{Body: &ktypes.TransactionBody{}}, 0)
	require.ErrorIs(t, err, ktypes.ErrInvalidNonce)

	account, err := client.GetAccount(context.Background(), &ktypes.AccountID{
		Identifier: []byte{0x01},
		KeyType:    kwilcrypto.KeyTypeSecp256k1,
	}, ktypes.AccountStatusPending)
	require.NoError(t, err)
	require.Equal(t, int64(9), account.Nonce)
}
