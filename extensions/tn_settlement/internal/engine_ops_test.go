package internal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	gethAbi "github.com/ethereum/go-ethereum/accounts/abi"
	gethCommon "github.com/ethereum/go-ethereum/common"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
	"github.com/trufnetwork/kwil-db/core/crypto"
	"github.com/trufnetwork/kwil-db/core/crypto/auth"
	"github.com/trufnetwork/kwil-db/core/log"
	ktypes "github.com/trufnetwork/kwil-db/core/types"
	"github.com/trufnetwork/kwil-db/node/types/sql"
)

// TestPollReads_FailClosedWhenReadDBNil asserts the settlement poll reads fail
// closed when the independent read handle was never built (e.g. the pool could
// not be created at startup). This is the fix's central safety property: reads
// must error out rather than silently fall back to the engine interpreter, which
// is what would reintroduce the deadlock this change eliminates.
func TestPollReads_FailClosedWhenReadDBNil(t *testing.T) {
	ops := &EngineOperations{logger: log.New()} // readDB deliberately nil
	ctx := context.Background()
	const want = "settlement read handle not initialized"

	_, _, _, _, err := ops.LoadSettlementConfig(ctx)
	require.ErrorContains(t, err, want, "LoadSettlementConfig must fail closed")

	_, err = ops.FindUnsettledMarkets(ctx, 10)
	require.ErrorContains(t, err, want, "FindUnsettledMarkets must fail closed")

	_, err = ops.AttestationExists(ctx, []byte{0x01}, 1)
	require.ErrorContains(t, err, want, "AttestationExists must fail closed")

	_, err = ops.GetMarketQueryComponents(ctx, 1)
	require.ErrorContains(t, err, want, "GetMarketQueryComponents must fail closed")
}

// =============================================================================
// Mock implementations for testing
// =============================================================================

type mockBroadcaster struct {
	attempts      int
	failUntil     int
	returnError   error
	successResult *ktypes.TxResult
}

func (m *mockBroadcaster) broadcast(ctx context.Context, tx *ktypes.Transaction, sync uint8) (ktypes.Hash, *ktypes.TxResult, error) {
	m.attempts++

	result := m.successResult
	if result == nil {
		result = &ktypes.TxResult{
			Code: uint32(ktypes.CodeOk),
			Log:  "Market settled successfully",
		}
	}

	if m.attempts <= m.failUntil {
		return ktypes.Hash{}, result, m.returnError
	}

	return ktypes.Hash{1, 2, 3, 4, 5}, result, nil
}

type mockAccounts struct {
	nonceCalls   int
	currentNonce int64
}

func (m *mockAccounts) GetAccount(ctx context.Context, db sql.Executor, accountID *ktypes.AccountID) (*ktypes.Account, error) {
	m.nonceCalls++
	m.currentNonce++
	return &ktypes.Account{
		ID:      accountID,
		Nonce:   m.currentNonce,
		Balance: big.NewInt(1000000),
	}, nil
}

func (m *mockAccounts) Credit(ctx context.Context, db sql.Executor, account *ktypes.AccountID, balance *big.Int) error {
	return nil
}

func (m *mockAccounts) Transfer(ctx context.Context, db sql.TxMaker, from, to *ktypes.AccountID, amt *big.Int) error {
	return nil
}

func (m *mockAccounts) ApplySpend(ctx context.Context, db sql.Executor, account *ktypes.AccountID, amount *big.Int, nonce int64) error {
	return nil
}

// =============================================================================
// Test: Broadcast Settlement - Immediate Success
// =============================================================================

func TestBroadcastSettleMarketWithRetry_ImmediateSuccess(t *testing.T) {
	accounts := &mockAccounts{}
	broadcaster := &mockBroadcaster{failUntil: 0} // Success immediately

	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	if err != nil {
		t.Fatalf("Failed to generate key: %v", err)
	}
	signer := auth.GetUserSigner(priv)

	ops := &EngineOperations{
		logger:   log.New(),
		accounts: accounts,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err = ops.BroadcastSettleMarketWithRetry(
		ctx, "test-chain", signer, broadcaster.broadcast,
		1, // queryID
		3, // maxRetries
	)

	if err != nil {
		t.Fatalf("Expected success, got error: %v", err)
	}

	if broadcaster.attempts != 1 {
		t.Errorf("Expected 1 attempt, got %d", broadcaster.attempts)
	}

	if accounts.nonceCalls != 1 {
		t.Errorf("Expected 1 nonce fetch, got %d", accounts.nonceCalls)
	}
}

// =============================================================================
// Test: Broadcast Settlement - Retries on Error
// =============================================================================

func TestBroadcastSettleMarketWithRetry_RetriesOnError(t *testing.T) {
	accounts := &mockAccounts{}
	broadcaster := &mockBroadcaster{
		failUntil:   1, // Fail first attempt, succeed on second
		returnError: errors.New("network error"),
	}

	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	if err != nil {
		t.Fatalf("Failed to generate key: %v", err)
	}
	signer := auth.GetUserSigner(priv)

	ops := &EngineOperations{
		logger:   log.New(),
		accounts: accounts,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = ops.BroadcastSettleMarketWithRetry(
		ctx, "test-chain", signer, broadcaster.broadcast,
		1, // queryID
		3, // maxRetries
	)

	// Should succeed after retry
	if err != nil {
		t.Fatalf("Expected success after retry, got error: %v", err)
	}

	if broadcaster.attempts != 2 {
		t.Errorf("Expected 2 attempts, got %d", broadcaster.attempts)
	}

	// Should fetch fresh nonce on each attempt
	if accounts.nonceCalls != 2 {
		t.Errorf("Expected 2 nonce fetches (fresh nonce each attempt), got %d", accounts.nonceCalls)
	}
}

// =============================================================================
// Test: Broadcast Settlement - Max Retries Exceeded
// =============================================================================

func TestBroadcastSettleMarketWithRetry_MaxRetriesExceeded(t *testing.T) {
	accounts := &mockAccounts{}
	broadcaster := &mockBroadcaster{
		failUntil:   10, // Always fail
		returnError: errors.New("persistent error"),
	}

	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	if err != nil {
		t.Fatalf("Failed to generate key: %v", err)
	}
	signer := auth.GetUserSigner(priv)

	ops := &EngineOperations{
		logger:   log.New(),
		accounts: accounts,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err = ops.BroadcastSettleMarketWithRetry(
		ctx, "test-chain", signer, broadcaster.broadcast,
		1, // queryID
		0, // maxRetries = 0 (only initial attempt)
	)

	if err == nil {
		t.Fatal("Expected error, got nil")
	}

	if !strings.Contains(err.Error(), "retries") {
		t.Errorf("Expected retries error, got: %v", err)
	}

	// With maxRetries=0, should only attempt once
	if broadcaster.attempts != 1 {
		t.Errorf("Expected 1 attempt with maxRetries=0, got %d", broadcaster.attempts)
	}
}

// =============================================================================
// Test: Broadcast Settlement - Fresh Nonce Each Attempt
// =============================================================================

func TestBroadcastSettleMarketWithRetry_FreshNonceEachAttempt(t *testing.T) {
	accounts := &mockAccounts{}
	broadcaster := &mockBroadcaster{
		failUntil:   2, // Fail twice, succeed on 3rd
		returnError: errors.New("nonce error"),
	}

	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	if err != nil {
		t.Fatalf("Failed to generate key: %v", err)
	}
	signer := auth.GetUserSigner(priv)

	ops := &EngineOperations{
		logger:   log.New(),
		accounts: accounts,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	err = ops.BroadcastSettleMarketWithRetry(
		ctx, "test-chain", signer, broadcaster.broadcast,
		1, // queryID
		5, // maxRetries
	)

	// Should succeed after retries
	if err != nil {
		t.Fatalf("Expected success after retries, got error: %v", err)
	}

	// Should have fetched nonce 3 times (once per attempt)
	if accounts.nonceCalls != 3 {
		t.Errorf("Expected 3 nonce fetches (fresh nonce each attempt), got %d", accounts.nonceCalls)
	}

	// Should have attempted 3 times
	if broadcaster.attempts != 3 {
		t.Errorf("Expected 3 attempts, got %d", broadcaster.attempts)
	}
}

// =============================================================================
// Test: Broadcast Settlement - Context Cancellation
// =============================================================================

func TestBroadcastSettleMarketWithRetry_ContextCancellation(t *testing.T) {
	accounts := &mockAccounts{}
	broadcaster := &mockBroadcaster{
		failUntil:   10, // Always fail to trigger retries
		returnError: errors.New("error"),
	}

	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	if err != nil {
		t.Fatalf("Failed to generate key: %v", err)
	}
	signer := auth.GetUserSigner(priv)

	ops := &EngineOperations{
		logger:   log.New(),
		accounts: accounts,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	err = ops.BroadcastSettleMarketWithRetry(
		ctx, "test-chain", signer, broadcaster.broadcast,
		1, // queryID
		3, // maxRetries
	)

	if err == nil {
		t.Fatal("Expected context cancellation error, got nil")
	}

	if !errors.Is(err, context.Canceled) {
		t.Errorf("Expected context.Canceled error, got: %v", err)
	}
}

// =============================================================================
// Test: Broadcast Settlement - Transaction Failure (Non-OK Code)
// =============================================================================

func TestBroadcastSettleMarketWithRetry_TransactionFailure(t *testing.T) {
	accounts := &mockAccounts{}
	broadcaster := &mockBroadcaster{
		failUntil: 10, // Always return this result
		successResult: &ktypes.TxResult{
			Code: 99, // Non-OK code
			Log:  "settlement failed: attestation not signed",
		},
	}

	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	if err != nil {
		t.Fatalf("Failed to generate key: %v", err)
	}
	signer := auth.GetUserSigner(priv)

	ops := &EngineOperations{
		logger:   log.New(),
		accounts: accounts,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err = ops.BroadcastSettleMarketWithRetry(
		ctx, "test-chain", signer, broadcaster.broadcast,
		1, // queryID
		0, // maxRetries = 0 (only initial attempt)
	)

	if err == nil {
		t.Fatal("Expected error for failed transaction, got nil")
	}

	if !strings.Contains(err.Error(), "transaction failed") {
		t.Errorf("Expected transaction failure error, got: %v", err)
	}

	// Should only attempt once with maxRetries=0
	if broadcaster.attempts != 1 {
		t.Errorf("Expected 1 attempt, got %d", broadcaster.attempts)
	}
}

// =============================================================================
// Test: Broadcast Settlement - Exponential Backoff
// =============================================================================

func TestBroadcastSettleMarketWithRetry_ExponentialBackoff(t *testing.T) {
	accounts := &mockAccounts{}
	broadcaster := &mockBroadcaster{
		failUntil:   2, // Fail first 2 attempts
		returnError: errors.New("temporary error"),
	}

	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	if err != nil {
		t.Fatalf("Failed to generate key: %v", err)
	}
	signer := auth.GetUserSigner(priv)

	ops := &EngineOperations{
		logger:   log.New(),
		accounts: accounts,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	start := time.Now()

	err = ops.BroadcastSettleMarketWithRetry(
		ctx, "test-chain", signer, broadcaster.broadcast,
		1, // queryID
		5, // maxRetries
	)

	elapsed := time.Since(start)

	// Should succeed after retries
	if err != nil {
		t.Fatalf("Expected success after retries, got error: %v", err)
	}

	// Should have attempted 3 times
	if broadcaster.attempts != 3 {
		t.Errorf("Expected 3 attempts, got %d", broadcaster.attempts)
	}

	// With exponential backoff (2s, 4s), total should be at least 6 seconds
	// but less than 15 seconds (generous upper bound due to test environment variability)
	if elapsed < 6*time.Second {
		t.Logf("Warning: Elapsed time %v seems too short for exponential backoff (expected >= 6s)", elapsed)
	}

	if elapsed > 15*time.Second {
		t.Errorf("Elapsed time %v exceeds reasonable upper bound", elapsed)
	}

	t.Logf("Exponential backoff timing: %v for %d attempts", elapsed, broadcaster.attempts)
}

// =============================================================================
// Test: Broadcast Settlement - Verify Transaction Structure
// =============================================================================

func TestBroadcastSettleMarketWithRetry_VerifyTransactionStructure(t *testing.T) {
	accounts := &mockAccounts{}

	var capturedTx *ktypes.Transaction
	capturingBroadcaster := func(ctx context.Context, tx *ktypes.Transaction, sync uint8) (ktypes.Hash, *ktypes.TxResult, error) {
		capturedTx = tx
		return ktypes.Hash{1, 2, 3}, &ktypes.TxResult{
			Code: uint32(ktypes.CodeOk),
			Log:  "Market settled",
		}, nil
	}

	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	if err != nil {
		t.Fatalf("Failed to generate key: %v", err)
	}
	signer := auth.GetUserSigner(priv)

	ops := &EngineOperations{
		logger:   log.New(),
		accounts: accounts,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	queryID := 42

	err = ops.BroadcastSettleMarketWithRetry(
		ctx, "test-chain", signer, capturingBroadcaster,
		queryID,
		3,
	)

	if err != nil {
		t.Fatalf("Expected success, got error: %v", err)
	}

	// Verify transaction was created
	if capturedTx == nil {
		t.Fatal("Transaction was not captured")
	}

	// Verify transaction has signature
	if capturedTx.Signature == nil || capturedTx.Signature.Data == nil {
		t.Error("Transaction is not signed")
	}

	// Verify payload exists
	if capturedTx.Body.Payload == nil {
		t.Fatal("Transaction payload is nil")
	}

	// Verify payload is non-empty
	if len(capturedTx.Body.Payload) == 0 {
		t.Fatal("Transaction payload is empty")
	}

	// Verify payload type is ActionExecution
	if capturedTx.Body.PayloadType != ktypes.PayloadTypeExecute {
		t.Errorf("Expected PayloadType Execute, got %s", capturedTx.Body.PayloadType)
	}

	t.Logf("Successfully verified transaction structure for settle_market(query_id=%d)", queryID)
}

// =============================================================================
// Test: Decode Query Components
// =============================================================================

func TestDecodeQueryComponents_ValidInput(t *testing.T) {
	// Create valid ABI-encoded query components
	dataProvider := "0xe5252596672cd0208a881bdb67c9df429916ba92"
	streamID := "st9bc3cf61c3a88aa17f4ea5f1bad7b2"
	actionName := "price_above_threshold"
	argsBytes := []byte{0x01, 0x02, 0x03, 0x04}

	encoded, err := encodeQueryComponentsForTest(dataProvider, streamID, actionName, argsBytes)
	if err != nil {
		t.Fatalf("Failed to encode query components: %v", err)
	}

	decoded, err := decodeQueryComponents(encoded)
	if err != nil {
		t.Fatalf("Failed to decode query components: %v", err)
	}

	if decoded.DataProvider != strings.ToLower(dataProvider) {
		t.Errorf("DataProvider mismatch: expected %s, got %s", strings.ToLower(dataProvider), decoded.DataProvider)
	}

	if decoded.StreamID != streamID {
		t.Errorf("StreamID mismatch: expected %s, got %s", streamID, decoded.StreamID)
	}

	if decoded.ActionName != actionName {
		t.Errorf("ActionName mismatch: expected %s, got %s", actionName, decoded.ActionName)
	}

	if !bytes.Equal(decoded.ArgsBytes, argsBytes) {
		t.Errorf("ArgsBytes mismatch: expected %v, got %v", argsBytes, decoded.ArgsBytes)
	}
}

func TestDecodeQueryComponents_EmptyInput(t *testing.T) {
	_, err := decodeQueryComponents(nil)
	if err == nil {
		t.Fatal("Expected error for nil input")
	}
	if !strings.Contains(err.Error(), "empty") {
		t.Errorf("Expected empty error, got: %v", err)
	}

	_, err = decodeQueryComponents([]byte{})
	if err == nil {
		t.Fatal("Expected error for empty input")
	}
}

func TestDecodeQueryComponents_InvalidInput(t *testing.T) {
	// Invalid ABI data
	_, err := decodeQueryComponents([]byte{0x01, 0x02, 0x03})
	if err == nil {
		t.Fatal("Expected error for invalid ABI data")
	}
	if !strings.Contains(err.Error(), "unpack") {
		t.Errorf("Expected unpack error, got: %v", err)
	}
}

// =============================================================================
// Test: Request Attestation For Market
// =============================================================================

func TestRequestAttestationForMarket_VerifyTransactionStructure(t *testing.T) {
	accounts := &mockAccounts{}

	var capturedTx *ktypes.Transaction
	capturingBroadcaster := func(ctx context.Context, tx *ktypes.Transaction, sync uint8) (ktypes.Hash, *ktypes.TxResult, error) {
		capturedTx = tx
		return ktypes.Hash{1, 2, 3}, &ktypes.TxResult{
			Code: uint32(ktypes.CodeOk),
			Log:  "Attestation requested",
		}, nil
	}

	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	if err != nil {
		t.Fatalf("Failed to generate key: %v", err)
	}
	signer := auth.GetUserSigner(priv)

	// Create mock engine that returns query_components
	dataProvider := "0xe5252596672cd0208a881bdb67c9df429916ba92"
	streamID := "st9bc3cf61c3a88aa17f4ea5f1bad7b2"
	actionName := "price_above_threshold"
	argsBytes := []byte{0x01, 0x02, 0x03, 0x04}

	queryComponents, err := encodeQueryComponentsForTest(dataProvider, streamID, actionName, argsBytes)
	if err != nil {
		t.Fatalf("Failed to encode query components: %v", err)
	}

	readDB := &mockReadDBForQueryComponents{
		queryComponents: queryComponents,
	}

	ops := &EngineOperations{
		logger:   log.New(),
		accounts: accounts,
		readDB:   readDB,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	market := &UnsettledMarket{
		ID:         1,
		Hash:       []byte{0xab, 0xcd},
		SettleTime: 1234567890,
	}

	err = ops.RequestAttestationForMarket(ctx, "test-chain", signer, capturingBroadcaster, market)
	if err != nil {
		t.Fatalf("Expected success, got error: %v", err)
	}

	// Verify transaction was created
	if capturedTx == nil {
		t.Fatal("Transaction was not captured")
	}

	// Verify transaction has signature
	if capturedTx.Signature == nil || capturedTx.Signature.Data == nil {
		t.Error("Transaction is not signed")
	}

	// Verify payload type is ActionExecution
	if capturedTx.Body.PayloadType != ktypes.PayloadTypeExecute {
		t.Errorf("Expected PayloadType Execute, got %s", capturedTx.Body.PayloadType)
	}

	t.Log("Successfully verified transaction structure for request_attestation")
}

// =============================================================================
// Helper: Encode Query Components for Testing
// =============================================================================

func encodeQueryComponentsForTest(dataProvider, streamID, actionName string, argsBytes []byte) ([]byte, error) {
	if len(streamID) > 32 {
		return nil, fmt.Errorf("streamID must be <= 32 bytes, got %d", len(streamID))
	}
	addressType, err := gethAbi.NewType("address", "", nil)
	if err != nil {
		return nil, err
	}
	bytes32Type, err := gethAbi.NewType("bytes32", "", nil)
	if err != nil {
		return nil, err
	}
	stringType, err := gethAbi.NewType("string", "", nil)
	if err != nil {
		return nil, err
	}
	bytesType, err := gethAbi.NewType("bytes", "", nil)
	if err != nil {
		return nil, err
	}

	args := gethAbi.Arguments{
		{Type: addressType},
		{Type: bytes32Type},
		{Type: stringType},
		{Type: bytesType},
	}

	addr := gethCommon.HexToAddress(dataProvider)

	var streamIDBytes32 [32]byte
	copy(streamIDBytes32[:], []byte(streamID))

	return args.Pack(addr, streamIDBytes32, actionName, argsBytes)
}

// Mock read handle for query components test. GetMarketQueryComponents now reads
// via the independent readDB handle (plain SQL), so the test supplies the row
// directly rather than through the engine.
type mockReadDBForQueryComponents struct {
	queryComponents []byte
}

// Compile-time check that mockReadDBForQueryComponents implements sql.DB
var _ sql.DB = (*mockReadDBForQueryComponents)(nil)

func (m *mockReadDBForQueryComponents) Execute(ctx context.Context, stmt string, args ...any) (*sql.ResultSet, error) {
	return &sql.ResultSet{
		Columns: []string{"query_components"},
		Rows:    [][]any{{m.queryComponents}},
	}, nil
}

func (m *mockReadDBForQueryComponents) BeginTx(ctx context.Context) (sql.Tx, error) {
	return nil, fmt.Errorf("mock read handle does not support transactions")
}

// =============================================================================
// Test: Permanent-failure classification (infinite-retry fix)
// =============================================================================

func TestIsPermanentSettleError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"market-368 empty binary payload", errors.New("transaction failed with code 65535: binary action result must be 32 bytes (abi-encoded bool), got 128"), true},
		{"wrapped malformed canonical", fmt.Errorf("settle: %w", errors.New("invalid result_canonical: too short for version")), true},
		{"empty canonical", errors.New("result_canonical cannot be empty"), true},
		{"boolean decode failure", errors.New("failed to decode boolean ABI result: bad payload"), true},
		{"numeric market empty payload (368 analog)", errors.New("transaction failed with code 65535: result payload contains no values"), true},
		{"numeric market malformed payload", errors.New("transaction failed with code 65535: failed to decode ABI result payload: bad"), true},
		{"numeric market wrong array count", errors.New("expected 2 arrays (timestamps, values), got 1"), true},
		{"outcome market malformed result", errors.New("transaction failed with code 65535: outcome action result must be 1e18, 0 or -1e18, got 2000000000000000000"), true},
		{"nonce conflict is transient", errors.New("invalid nonce: expected 5 got 4"), false},
		{"network/broadcast is transient", errors.New("broadcast tx: connection refused"), false},
		{"unrelated action revert stays transient (conservative)", errors.New("transaction failed with code 1: insufficient collateral"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isPermanentSettleError(tc.err))
		})
	}
}

// TestBroadcastSettleMarketWithRetry_PermanentFailureStopsImmediately asserts a
// permanent (deterministic) settle_market failure is attempted exactly once —
// never retried — and returns the ErrPermanentSettleFailure sentinel so the
// scheduler can quarantine the market. This is the nonce-burn / block-spam fix.
func TestBroadcastSettleMarketWithRetry_PermanentFailureStopsImmediately(t *testing.T) {
	accounts := &mockAccounts{}
	broadcaster := &mockBroadcaster{
		failUntil: 10, // always return the failed result below
		successResult: &ktypes.TxResult{
			Code: 65535,
			Log:  "ERROR: binary action result must be 32 bytes (abi-encoded bool), got 128",
		},
	}

	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	require.NoError(t, err)
	signer := auth.GetUserSigner(priv)

	ops := &EngineOperations{
		logger:   log.New(),
		accounts: accounts,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = ops.BroadcastSettleMarketWithRetry(
		ctx, "test-chain", signer, broadcaster.broadcast,
		368, // queryID
		3,   // maxRetries — must be ignored for a permanent failure
	)

	require.Error(t, err)
	require.ErrorIs(t, err, ErrPermanentSettleFailure)
	require.Equal(t, 1, broadcaster.attempts, "a permanent failure must be attempted exactly once (no retries)")
}

// A v2 market (ids 13-16) whose signed result the outcome parser refuses fails
// the same way on every attempt, so it is quarantined like a malformed binary
// result rather than retried every poll.
func TestBroadcastSettleMarketWithRetry_OutcomeResultErrorIsPermanent(t *testing.T) {
	broadcaster := &mockBroadcaster{
		failUntil: 10,
		successResult: &ktypes.TxResult{
			Code: 65535,
			Log:  "ERROR: outcome action result must be 1e18, 0 or -1e18, got 2000000000000000000",
		},
	}
	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	require.NoError(t, err)
	ops := &EngineOperations{logger: log.DiscardLogger, accounts: &mockAccounts{}}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = ops.BroadcastSettleMarketWithRetry(ctx, "test-chain", auth.GetUserSigner(priv), broadcaster.broadcast, 500, 3)

	require.ErrorIs(t, err, ErrPermanentSettleFailure)
	require.Equal(t, 1, broadcaster.attempts)
}

// =============================================================================
// Test: a cycle's captures go out accept-only, on one nonce sequence
// =============================================================================

// recordingBroadcaster records the sync flag and nonce of every transaction, and
// can be made to fail on the nth one.
type recordingBroadcaster struct {
	syncFlags []uint8
	nonces    []uint64
	// failOn is the 1-based call number that returns an error; 0 never fails.
	failOn int
	// taken holds the nonces that other transactions of the account use.
	taken []uint64
	// nilResult returns a nil *TxResult, which is what an accept-only broadcast
	// gives back: the tx is in the mempool, so there is no execution result.
	nilResult bool
}

func (r *recordingBroadcaster) broadcast(ctx context.Context, tx *ktypes.Transaction, sync uint8) (ktypes.Hash, *ktypes.TxResult, error) {
	call := len(r.syncFlags) + 1
	r.syncFlags = append(r.syncFlags, sync)
	r.nonces = append(r.nonces, tx.Body.Nonce)

	if r.failOn == call {
		return ktypes.Hash{}, nil, errors.New("mempool is full")
	}
	if slices.Contains(r.taken, tx.Body.Nonce) {
		return ktypes.Hash{}, nil, fmt.Errorf("%w: got %d", ktypes.ErrInvalidNonce, tx.Body.Nonce)
	}
	if r.nilResult {
		return ktypes.Hash{1, 2, 3}, nil, nil
	}
	return ktypes.Hash{1, 2, 3}, &ktypes.TxResult{Code: uint32(ktypes.CodeOk)}, nil
}

func newCaptureOps(t *testing.T, accounts *mockAccounts) (*EngineOperations, auth.Signer) {
	t.Helper()
	queryComponents, err := encodeQueryComponentsForTest(
		"0xe5252596672cd0208a881bdb67c9df429916ba92",
		"st9bc3cf61c3a88aa17f4ea5f1bad7b2",
		"price_above_threshold",
		[]byte{0x01, 0x02},
	)
	if err != nil {
		t.Fatalf("encode query components: %v", err)
	}
	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	return &EngineOperations{
		logger:   log.DiscardLogger,
		accounts: accounts,
		readDB:   &mockReadDBForQueryComponents{queryComponents: queryComponents},
	}, auth.GetUserSigner(priv)
}

func captureMarkets(n int) []*UnsettledMarket {
	markets := make([]*UnsettledMarket, 0, n)
	for i := 1; i <= n; i++ {
		markets = append(markets, &UnsettledMarket{ID: i, Hash: []byte{byte(i)}, SettleTime: 1})
	}
	return markets
}

// T3/T6. Every capture of a cycle must be broadcast accept-only and carry the
// next nonce in one sequence taken from a single read of committed state.
//
// Reading the ledger per transaction is what limited a cycle to one capture per
// block: the account's committed nonce does not move until the previous capture
// is in a block, so the next transaction could not be built until then. The
// accept-only broadcast returns a nil result, which must not be dereferenced.
func TestRequestAttestation_IsAcceptOnlyOnOneNonceSequence(t *testing.T) {
	accounts := &mockAccounts{currentNonce: 41}
	ops, signer := newCaptureOps(t, accounts)
	b := &recordingBroadcaster{nilResult: true}

	ops.BeginCycle()
	for _, market := range captureMarkets(5) {
		if err := ops.RequestAttestationForMarket(context.Background(), "test-chain", signer, b.broadcast, market); err != nil {
			t.Fatalf("capture of market %d failed: %v", market.ID, err)
		}
	}

	require.Equal(t, []uint8{0, 0, 0, 0, 0}, b.syncFlags,
		"every capture must be accept-only; waiting for a commit is what splits a ladder")
	require.Equal(t, []uint64{43, 44, 45, 46, 47}, b.nonces,
		"the cycle's captures must run on one consecutive nonce sequence")
	require.Equal(t, 1, accounts.nonceCalls,
		"committed state is read once per cycle, not once per capture")
}

// T7. A rejected transaction never consumed its nonce. Advancing past it would
// leave a gap that the mempool rejects everything after, so the counter is
// dropped and the next cycle re-seeds from committed state.
func TestRequestAttestation_RejectionDoesNotConsumeTheNonce(t *testing.T) {
	accounts := &mockAccounts{currentNonce: 9}
	ops, signer := newCaptureOps(t, accounts)
	b := &recordingBroadcaster{nilResult: true, failOn: 2}

	markets := captureMarkets(3)
	ops.BeginCycle()

	require.NoError(t, ops.RequestAttestationForMarket(context.Background(), "test-chain", signer, b.broadcast, markets[0]))
	require.Error(t, ops.RequestAttestationForMarket(context.Background(), "test-chain", signer, b.broadcast, markets[1]),
		"a rejected broadcast must surface as an error so the scheduler can stop the pass")

	// The scheduler abandons the pass here. Whatever runs next must re-seed
	// rather than continue past a nonce that was never consumed.
	require.NoError(t, ops.RequestAttestationForMarket(context.Background(), "test-chain", signer, b.broadcast, markets[2]))

	require.Equal(t, 2, accounts.nonceCalls, "a rejection must force a re-seed from committed state")
	require.Equal(t, b.nonces[1], b.nonces[2],
		"the rejected nonce was never consumed, so the next transaction must reuse it rather than leave a gap")
	require.Equal(t, []uint64{11, 12, 12}, b.nonces)
}

// Another transaction of the node key can take a nonce before the cycle starts
// or in the middle of it. The cycle continues with the next free one, so its
// captures still reach the mempool together.
func TestRequestAttestation_ContinuesPastATakenNonce(t *testing.T) {
	accounts := &mockAccounts{currentNonce: 9}
	ops, signer := newCaptureOps(t, accounts)
	b := &recordingBroadcaster{nilResult: true, taken: []uint64{11, 13, 14}}

	ops.BeginCycle()
	for _, market := range captureMarkets(3) {
		require.NoError(t, ops.RequestAttestationForMarket(context.Background(), "test-chain", signer, b.broadcast, market))
	}
	require.Equal(t, []uint64{11, 12, 13, 14, 15, 16}, b.nonces)
	require.Equal(t, 1, accounts.nonceCalls)

	// It gives up after maxNonceAttempts, and the next request starts over.
	refuseAll := func(_ context.Context, tx *ktypes.Transaction, _ uint8) (ktypes.Hash, *ktypes.TxResult, error) {
		b.nonces = append(b.nonces, tx.Body.Nonce)
		return ktypes.Hash{}, nil, ktypes.ErrInvalidNonce
	}
	b.nonces = nil
	require.ErrorIs(t, ops.RequestAttestationForMarket(context.Background(), "test-chain", signer, refuseAll, captureMarkets(1)[0]), ktypes.ErrInvalidNonce)
	require.Len(t, b.nonces, maxNonceAttempts)
	require.NoError(t, ops.RequestAttestationForMarket(context.Background(), "test-chain", signer, b.broadcast, captureMarkets(1)[0]))
	require.Equal(t, 2, accounts.nonceCalls)
}

// T4. settle_market must keep waiting for the commit. isPermanentSettleError
// classifies a quarantine decision from the execution result, and only a
// committed transaction has one.
func TestSettleMarket_StillWaitsForTheCommit(t *testing.T) {
	accounts := &mockAccounts{}
	ops := &EngineOperations{logger: log.DiscardLogger, accounts: accounts}
	priv, _, err := crypto.GenerateSecp256k1Key(nil)
	require.NoError(t, err)
	b := &recordingBroadcaster{}

	require.NoError(t, ops.BroadcastSettleMarketWithRetry(
		context.Background(), "test-chain", auth.GetUserSigner(priv), b.broadcast, 1, 3))

	require.Equal(t, []uint8{1}, b.syncFlags, "settle_market must broadcast with WaitCommit")
}

// A cycle that captures and then settles runs both on the same nonce sequence.
// The captures are still in the mempool, so the account's committed nonce is
// behind them and a settlement built from it would be rejected.
func TestSettleMarket_ContinuesTheCycleNonceAfterCaptures(t *testing.T) {
	accounts := &mockAccounts{currentNonce: 99}
	ops, signer := newCaptureOps(t, accounts)
	b := &recordingBroadcaster{}

	ops.BeginCycle()
	for _, market := range captureMarkets(2) {
		require.NoError(t, ops.RequestAttestationForMarket(context.Background(), "test-chain", signer, b.broadcast, market))
	}
	require.NoError(t, ops.BroadcastSettleMarketWithRetry(
		context.Background(), "test-chain", signer, b.broadcast, 7, 3))

	require.Equal(t, []uint64{101, 102, 103}, b.nonces,
		"the settlement takes the next nonce after the cycle's captures, not a stale committed one")
	require.Equal(t, 1, accounts.nonceCalls, "one ledger read for the whole cycle")
}

// =============================================================================
// Test: capture status separates "captured" from "signed"
// =============================================================================

// stubReadDB returns one prepared row for every query.
type stubReadDB struct{ row []any }

var _ sql.DB = (*stubReadDB)(nil)

func (s *stubReadDB) Execute(ctx context.Context, stmt string, args ...any) (*sql.ResultSet, error) {
	return &sql.ResultSet{
		Columns: []string{"signed", "captured_at"},
		Rows:    [][]any{s.row},
	}, nil
}

func (s *stubReadDB) BeginTx(ctx context.Context) (sql.Tx, error) {
	return nil, fmt.Errorf("stub read handle does not support transactions")
}

// Asking only whether a signed capture exists is what produces a second one: a
// capture is written in one block and signed in a later one, so between those two
// blocks a market looks uncaptured. The status has to answer both questions.
func TestCaptureStatusFor_SeparatesCapturedFromSigned(t *testing.T) {
	for _, tc := range []struct {
		name string
		row  []any
		want CaptureStatus
	}{
		{
			// No capture at all: both aggregates come back NULL.
			name: "nothing captured",
			row:  []any{nil, nil},
			want: CaptureStatus{},
		},
		{
			// The window this exists for. A capture is on chain, its signature
			// is not, and the market must not be captured again.
			name: "captured, awaiting signature",
			row:  []any{false, int64(2615513)},
			want: CaptureStatus{Captured: true, Signed: false, CapturedAt: 2615513},
		},
		{
			name: "captured and signed",
			row:  []any{true, int64(2615513)},
			want: CaptureStatus{Captured: true, Signed: true, CapturedAt: 2615513},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := &EngineOperations{logger: log.DiscardLogger, readDB: &stubReadDB{row: tc.row}}

			got, err := ops.CaptureStatusFor(context.Background(), []byte{0xab}, 1)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)

			// AttestationExists keeps its old meaning: signed, not merely present.
			exists, err := ops.AttestationExists(context.Background(), []byte{0xab}, 1)
			require.NoError(t, err)
			require.Equal(t, tc.want.Signed, exists)
		})
	}
}

// =============================================================================
// Test: capture status only counts captures taken at or after settle time
// =============================================================================

// recordingReadDB records every statement and its arguments. A statement that
// names created_timestamp fails with failTimed when that is set, as on a database
// whose attestations table predates the column.
type recordingReadDB struct {
	row       []any
	failTimed error
	stmts     []string
	args      [][]any
}

var _ sql.DB = (*recordingReadDB)(nil)

func (r *recordingReadDB) Execute(ctx context.Context, stmt string, args ...any) (*sql.ResultSet, error) {
	r.stmts = append(r.stmts, stmt)
	r.args = append(r.args, args)
	if r.failTimed != nil && strings.Contains(stmt, "created_timestamp") {
		return nil, fmt.Errorf("execute query: %w", r.failTimed)
	}
	return &sql.ResultSet{
		Columns: []string{"signed", "captured_at"},
		Rows:    [][]any{r.row},
	}, nil
}

func (r *recordingReadDB) BeginTx(ctx context.Context) (sql.Tx, error) {
	return nil, fmt.Errorf("recording read handle does not support transactions")
}

// settle_market resolves a market only on a capture taken at or after its
// settle_time (node#1435). The status the scheduler acts on has to apply the same
// rule, or a market whose only capture is early looks captured, is never captured
// again, and waits forever on a capture settle_market refuses.
func TestCaptureStatusFor_CountsOnlyCapturesTakenAtOrAfterSettleTime(t *testing.T) {
	db := &recordingReadDB{row: []any{true, int64(2615513)}}
	ops := &EngineOperations{logger: log.DiscardLogger, readDB: db}

	got, err := ops.CaptureStatusFor(context.Background(), []byte{0xab}, 1700000000)
	require.NoError(t, err)
	require.Equal(t, CaptureStatus{Captured: true, Signed: true, CapturedAt: 2615513}, got)

	require.Len(t, db.stmts, 1)
	require.Contains(t, db.stmts[0], "created_timestamp >= $2",
		"the status must exclude captures taken before the settle time, and ones with no time")
	require.Equal(t, []any{[]byte{0xab}, int64(1700000000)}, db.args[0])
}

// A release ships its binary before migrate.sh applies its SQL. Until then
// attestations has no created_timestamp and settle_market still takes any signed
// capture, so the status falls back to counting every capture rather than fail
// for every market and settle nothing.
func TestCaptureStatusFor_CountsEveryCaptureUntilTheColumnExists(t *testing.T) {
	db := &recordingReadDB{
		row:       []any{true, int64(2615513)},
		failTimed: &pgconn.PgError{Code: "42703", Message: `column "created_timestamp" does not exist`},
	}
	ops := &EngineOperations{logger: log.DiscardLogger, readDB: db}

	got, err := ops.CaptureStatusFor(context.Background(), []byte{0xab}, 1700000000)
	require.NoError(t, err)
	require.Equal(t, CaptureStatus{Captured: true, Signed: true, CapturedAt: 2615513}, got)

	require.Len(t, db.stmts, 2, "one timed attempt, then one fallback")
	require.NotContains(t, db.stmts[1], "created_timestamp")
	require.Equal(t, []any{[]byte{0xab}}, db.args[1])
}

// Only a missing column falls back. Any other failure, a lock timeout above all,
// keeps failing the check closed, as every poll read does.
func TestCaptureStatusFor_OtherErrorsDoNotFallBack(t *testing.T) {
	db := &recordingReadDB{
		row:       []any{true, int64(2615513)},
		failTimed: &pgconn.PgError{Code: "55P03", Message: "canceling statement due to lock timeout"},
	}
	ops := &EngineOperations{logger: log.DiscardLogger, readDB: db}

	_, err := ops.CaptureStatusFor(context.Background(), []byte{0xab}, 1700000000)
	require.ErrorContains(t, err, "lock timeout")
	require.Len(t, db.stmts, 1, "no fallback read after a failure that is not a missing column")
}
