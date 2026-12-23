package tn_utils

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/trufnetwork/kwil-db/extensions/precompiles"
	pggenerate "github.com/trufnetwork/kwil-db/node/engine/pg_generate"
)

// The package's init sets both engine heights from engineUpgradeHeights.
func TestEngineUpgradeHeights(t *testing.T) {
	// The live chain IDs and the heights the v2.6.5 release announces.
	require.Equal(t, map[string]int64{"tn-v2.1": 3115000, "testnet-v1": 15500000}, engineUpgradeHeights)
	for chainID, height := range engineUpgradeHeights {
		require.True(t, pggenerate.LegacyAt(chainID, height-1), chainID)
		require.False(t, pggenerate.LegacyAt(chainID, height), chainID)

		got, ok := precompiles.NestedCallChecksHeight(chainID)
		require.True(t, ok, chainID)
		require.Equal(t, height, got, chainID)
	}

	// A chain that is not listed keeps the legacy generator and no nested-call
	// checks at every height.
	require.True(t, pggenerate.LegacyAt("some-other-chain", math.MaxInt64-1))
	_, ok := precompiles.NestedCallChecksHeight("some-other-chain")
	require.False(t, ok)
}

func TestRawStatementHeights(t *testing.T) {
	require.Equal(t, map[string]int64{"tn-v2.1": 3470000, "testnet-v1": 16257000}, rawStatementHeights)
	height := heightIn(rawStatementHeights)
	require.Equal(t, int64(3470000), height("tn-v2.1"))
	require.Equal(t, int64(16257000), height("testnet-v1"))
	require.Equal(t, int64(math.MaxInt64), height("some-other-chain"))
}
