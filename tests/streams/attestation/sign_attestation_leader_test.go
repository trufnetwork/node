//go:build kwiltest

package tests

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/trufnetwork/kwil-db/common"
	kcrypto "github.com/trufnetwork/kwil-db/core/crypto"
	"github.com/trufnetwork/kwil-db/core/crypto/auth"
	extauth "github.com/trufnetwork/kwil-db/extensions/auth"
	kwilTesting "github.com/trufnetwork/kwil-db/testing"
	"github.com/trufnetwork/node/internal/migrations"
	testutils "github.com/trufnetwork/node/tests/streams/utils"
)

// TestSignAttestationAcceptsOnlyTheLeader signs an attestation as senders that
// are not the block leader, and then as the leader.
func TestSignAttestationAcceptsOnlyTheLeader(t *testing.T) {
	const actionName = "get_sign_leader_attestation"
	addrs := NewTestAddresses()
	testutils.RunSchemaTest(t, kwilTesting.SchemaTest{
		Name:           "sign_attestation_leader",
		SeedStatements: migrations.GetSeedScriptStatements(),
		Owner:          addrs.Owner.Address(),
		FunctionTests: []kwilTesting.TestFunc{func(ctx context.Context, platform *kwilTesting.Platform) error {
			platform.Deployer = addrs.Owner.Bytes()
			h := NewAttestationTestHelper(t, ctx, platform)
			require.NoError(t, h.SetupTestAction(actionName, TestActionIDGet))
			txID, _ := h.RequestAttestation(actionName, 7)

			_, otherPub, err := kcrypto.GenerateSecp256k1Key(nil)
			require.NoError(t, err)
			_, edPub, err := kcrypto.GenerateEd25519Key(nil)
			require.NoError(t, err)
			sign := func(authenticator string, signer []byte) error {
				caller, err := extauth.GetIdentifier(authenticator, signer)
				require.NoError(t, err)
				res, err := platform.Engine.Call(&common.EngineContext{TxContext: &common.TxContext{
					Ctx:           ctx,
					BlockContext:  &common.BlockContext{Height: 2, Proposer: h.leaderPub},
					Signer:        signer,
					Caller:        caller,
					TxID:          platform.Txid(),
					Authenticator: authenticator,
				}}, platform.DB, "", "sign_attestation", []any{txID, []byte("not a signature")},
					func(*common.Row) error { return nil })
				require.NoError(t, err)
				return res.Error
			}
			ethAddr := func(pub kcrypto.PublicKey) []byte {
				return kcrypto.EthereumAddressFromPubKey(pub.(*kcrypto.Secp256k1PublicKey))
			}

			var accepted []string
			for _, s := range []struct {
				authenticator string
				signer        []byte
			}{
				{auth.EthPersonalSignAuth, ethAddr(otherPub)},
				{auth.Secp256k1Auth, otherPub.Bytes()},
				{auth.Ed25519Auth, edPub.Bytes()},
			} {
				err := sign(s.authenticator, s.signer)
				t.Logf("%s non-leader: %v", s.authenticator, err)
				if err == nil {
					accepted = append(accepted, s.authenticator)
				}
			}
			err = sign(auth.EthPersonalSignAuth, ethAddr(h.leaderPub))
			t.Logf("leader: %v", err)
			require.Empty(t, accepted, "a sender that is not the leader signed the attestation")
			require.NoError(t, err, "the leader must still be able to sign")
			return nil
		}},
	}, testutils.GetTestOptionsWithCache())
}
