package tn_lp_rewards

import (
	"context"
	"errors"
	"fmt"

	"github.com/trufnetwork/kwil-db/common"
	"github.com/trufnetwork/kwil-db/core/log"
	"github.com/trufnetwork/kwil-db/extensions/hooks"
	"github.com/trufnetwork/kwil-db/extensions/precompiles"
	"github.com/trufnetwork/kwil-db/node/engine"
	sql "github.com/trufnetwork/kwil-db/node/types/sql"
)

const (
	ExtensionName = "tn_lp_rewards"

	// Values used while lp_rewards_config has no row to read, which is the case
	// for blocks before migration 042 created it. They are part of how those
	// blocks were executed, so they stay as they are even though the migration
	// seeds an interval of 50.
	DefaultSamplingIntervalBlocks = 10
	DefaultMaxMarketsPerRun       = 1000
)

// samplingConfig is the lp_rewards_config row.
type samplingConfig struct {
	enabled          bool
	intervalBlocks   int64
	maxMarketsPerRun int64
}

// InitializeExtension registers hooks needed by this extension
func InitializeExtension() {
	// Register precompile to make extension visible in logs
	err := precompiles.RegisterInitializer(ExtensionName, initializePrecompile)
	if err != nil {
		panic(fmt.Sprintf("failed to register %s initializer: %v", ExtensionName, err))
	}

	// Register end-block hook for KEYLESS internal sampling
	// This hook runs on ALL nodes during block finalisation.
	if err := hooks.RegisterEndBlockHook(ExtensionName+"_end_block", endBlockHook); err != nil {
		panic(fmt.Sprintf("failed to register %s end block hook: %v", ExtensionName, err))
	}
}

// initializePrecompile makes the extension visible in logs
func initializePrecompile(ctx context.Context, service *common.Service, db sql.DB, alias string, metadata map[string]any) (precompiles.Precompile, error) {
	return precompiles.Precompile{}, nil
}

// endBlockHook is called on every node at the end of each block.
// It performs reward sampling as a consensus rule (no keys/nonces needed).
//
// The block's height and the lp_rewards_config row, read through the block's
// transaction (app.DB), decide whether and what to sample.
func endBlockHook(ctx context.Context, app *common.App, block *common.BlockContext) error {
	if block == nil {
		return nil
	}

	cfg, err := readConfig(ctx, app)
	if err != nil {
		return fmt.Errorf("read LP rewards config at block %d: %w", block.Height, err)
	}

	// Check if it's time to sample (every N blocks)
	if !cfg.enabled || cfg.intervalBlocks <= 0 || block.Height%cfg.intervalBlocks != 0 {
		return nil
	}

	performInternalSampling(ctx, app, block.Height, cfg.maxMarketsPerRun)
	return nil
}

// readConfig reads the lp_rewards_config row through the block's transaction.
// Without a row or a table it returns the default values.
func readConfig(ctx context.Context, app *common.App) (samplingConfig, error) {
	cfg := samplingConfig{
		enabled:          true,
		intervalBlocks:   DefaultSamplingIntervalBlocks,
		maxMarketsPerRun: DefaultMaxMarketsPerRun,
	}

	err := app.Engine.ExecuteWithoutEngineCtx(ctx, app.DB,
		`SELECT enabled, sampling_interval_blocks, max_markets_per_run
		 FROM main.lp_rewards_config WHERE id = 1`, nil,
		func(row *common.Row) error {
			if len(row.Values) != 3 {
				return fmt.Errorf("expected 3 columns, got %d", len(row.Values))
			}
			enabled, ok1 := row.Values[0].(bool)
			interval, ok2 := row.Values[1].(int64)
			maxMarkets, ok3 := row.Values[2].(int64)
			if !ok1 || !ok2 || !ok3 {
				return fmt.Errorf("unexpected column types %T, %T, %T", row.Values[0], row.Values[1], row.Values[2])
			}
			cfg = samplingConfig{enabled: enabled, intervalBlocks: interval, maxMarketsPerRun: maxMarkets}
			return nil
		})
	if err != nil && !errors.Is(err, engine.ErrUnknownTable) {
		return samplingConfig{}, err
	}
	return cfg, nil
}

// performInternalSampling executes sampling logic for all active markets in a single batch.
// This runs within the block execution transaction.
func performInternalSampling(ctx context.Context, app *common.App, blockHeight int64, maxMarketsPerRun int64) {
	logger := log.DiscardLogger
	if app.Service != nil {
		logger = app.Service.Logger
	}
	logger.Info("performing batch LP rewards sampling",
		"block", blockHeight,
		"limit", maxMarketsPerRun)

	// Call sample_all_active_lp_rewards directly via Engine (Internal execution)
	// This performs the entire sampling loop inside a single SQL context for efficiency.
	res, err := app.Engine.CallWithoutEngineCtx(ctx, app.DB, "main", "sample_all_active_lp_rewards", []any{
		blockHeight,
		maxMarketsPerRun,
	}, nil)

	if err != nil {
		// We don't return the error, to avoid halting the network on logic issues
		logger.Error("batch internal sampling failed", "error", err)
		return
	}

	if res.Error != nil {
		logger.Warn("batch sampling execution error", "error", res.Error)
	} else {
		logger.Info("batch internal LP rewards sampling completed", "block", blockHeight)
	}
}
