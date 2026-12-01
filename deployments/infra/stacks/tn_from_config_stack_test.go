package stacks

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/aws/aws-cdk-go/awscdk/v2"
	"github.com/aws/aws-cdk-go/awscdk/v2/assertions"
	"github.com/aws/jsii-runtime-go"
	"github.com/stretchr/testify/require"

	"github.com/trufnetwork/node/infra/tests/testdata"
	"github.com/trufnetwork/node/infra/tests/testutil"
)

// The account and region of the VPC and hosted zone lookups in cdk.context.json.
const (
	lookupAccount = "344375646931"
	lookupRegion  = "us-east-2"
)

var kgwDomainLine = regexp.MustCompile(`Environment="DOMAIN=([^"]*)"`)

// cdkAppContext returns the context the cdk CLI hands the app: the context in
// cdk.json, the lookups in cdk.context.json, then the given -c values.
func cdkAppContext(t *testing.T, values map[string]interface{}) map[string]interface{} {
	t.Helper()
	ctx := map[string]interface{}{}
	var cdkJSON struct {
		Context map[string]interface{} `json:"context"`
	}
	readJSONFile(t, "../cdk.json", &cdkJSON)
	for k, v := range cdkJSON.Context {
		ctx[k] = v
	}
	var lookups map[string]interface{}
	readJSONFile(t, "../cdk.context.json", &lookups)
	for k, v := range lookups {
		ctx[k] = v
	}
	for k, v := range values {
		ctx[k] = v
	}
	return ctx
}

func readJSONFile(t *testing.T, path string, v interface{}) {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, v))
}

// The gateway signs clients in for the domain in DOMAIN, and the kwil-db
// gateway client refuses a domain other than the host it dialed. So DOMAIN is
// the public host that config/alternative-domains.yaml points at the gateway,
// or the gateway's own host on a stack that has none.
func TestGatewayDomainIsThePublicHost(t *testing.T) {
	// The compose file adds the scheme kgw needs, so DOMAIN is a bare host.
	compose, err := os.ReadFile("../../gateway/gateway-compose.yaml")
	require.NoError(t, err)
	require.Contains(t, string(compose), "DOMAIN: https://${DOMAIN:?}")

	t.Setenv("CHAIN_ID", "test-data")
	t.Setenv("KWILD_CLI_PATH", "kwild")
	t.Setenv("CDK_DOCKER", "docker")
	t.Setenv("INCLUDE_OBSERVER", "false")
	t.Setenv("GENESIS_PATH", filepath.Join(testdata.TestdataPath(), "genesis.json"))
	t.Setenv("NODE_PUBLIC_KEYS", strings.Join([]string{
		"0318fee25baf7d1f0220bcf80e2bd19f1a0cf75097cdcdd1245a4dddf9dc45f5b0",
		"02592530bfe441fd1c4f49902589374f21b0d34aeda9cb0e277cf3d3e2078917db",
		"02e733d890a3deec9944ca1fb4f3f8c4ff911fa5edd49edaa89163a746b3d122a2",
	}, ","))

	cases := []struct {
		name    string
		context map[string]interface{}
		want    string
	}{
		{
			name:    "mainnet",
			context: map[string]interface{}{"stage": "prod", "stackSuffix": "prod"},
			want:    "gateway.mainnet.truf.network",
		},
		{
			name:    "testnet",
			context: map[string]interface{}{"stage": "dev", "devPrefix": "testnet", "stackSuffix": "testnet"},
			want:    "gateway.testnet.truf.network",
		},
		{
			name:    "dev stack with no public host",
			context: map[string]interface{}{"stage": "dev", "devPrefix": "alice"},
			want:    "gateway.alice.infra.truf.network",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.context["altDomainConfigPath"] = "../config/alternative-domains.yaml"
			ctx := cdkAppContext(t, tc.context)
			app := awscdk.NewApp(&awscdk.AppProps{Context: &ctx})
			stack := TnFromConfigStack(app, "TN-From-Config-Test-Stack", &TnFromConfigStackProps{
				StackProps: awscdk.StackProps{Env: &awscdk.Environment{
					Account: jsii.String(lookupAccount),
					Region:  jsii.String(lookupRegion),
				}},
			})

			template := assertions.Template_FromStack(stack, nil)
			launchTemplates := testutil.Resources(template, "AWS::EC2::LaunchTemplate")
			kgwIDs := testutil.LogicalIDsContaining(launchTemplates, "KGWLaunchTemplate")
			require.Len(t, kgwIDs, 1)
			userData := testutil.LaunchTemplateUserData(launchTemplates[kgwIDs[0]])

			lines := kgwDomainLine.FindAllStringSubmatch(userData, -1)
			require.Len(t, lines, 1, "the gateway unit sets DOMAIN once")
			t.Logf("gateway DOMAIN: %s", lines[0][1])
			require.Equal(t, tc.want, lines[0][1])
		})
	}
}
