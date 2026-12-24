package tn_utils

import (
	"math"

	"github.com/trufnetwork/kwil-db/extensions/precompiles"
	blockprocessor "github.com/trufnetwork/kwil-db/node/block_processor"
	pggenerate "github.com/trufnetwork/kwil-db/node/engine/pg_generate"
	"github.com/trufnetwork/kwil-db/node/txapp"
)

// engineUpgradeHeights holds, for each chain ID, the first block that runs two
// engine rules from kwil-db: blocks generate their SQL with
// pggenerate.GenerateSQL instead of pggenerate.GenerateLegacySQL, and calls that
// precompile methods make through their engine are limited by the method's
// namespace and access modifiers. Blocks below the height run as before, so
// every node of a chain must run a release with this map before the chain
// reaches its height. A chain that is not listed keeps the earlier rules at
// every height.
var engineUpgradeHeights = map[string]int64{
	"tn-v2.1":    3115000,  // mainnet
	"testnet-v1": 15500000, // testnet
}

// rawStatementHeights holds, for each chain ID, the height that init passes to
// txapp.SetOwnerRawStatementsHeight and blockprocessor.SetBlockSignaturesHeight.
// As with engineUpgradeHeights, every node of a chain must run a release with
// this map before the chain reaches its height. A chain that is not listed has
// no height.
var rawStatementHeights = map[string]int64{
	"tn-v2.1":    3470000,  // mainnet
	"testnet-v1": 16257000, // testnet
}

// heightIn returns a function that gives a chain's height in the map, or
// math.MaxInt64 for a chain that is not listed.
func heightIn(heights map[string]int64) func(chainID string) int64 {
	return func(chainID string) int64 {
		if height, ok := heights[chainID]; ok {
			return height
		}
		return math.MaxInt64
	}
}

func init() {
	txapp.SetOwnerRawStatementsHeight(heightIn(rawStatementHeights))
	blockprocessor.SetBlockSignaturesHeight(heightIn(rawStatementHeights))
	pggenerate.SetUpgradeHeights(heightIn(engineUpgradeHeights))
	for chainID, height := range engineUpgradeHeights {
		precompiles.SetNestedCallChecksHeight(chainID, height)
	}
}
