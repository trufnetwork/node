package stacks

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const apiConfigDir = "../../indexer-api"
const apiStandbyDir = "../../indexer-standby"

// Same rule as PLACEHOLDER in api_config.py and API_SECRET_NAME_RE in
// scripts/ssm-secrets.sh.
var apiPlaceholder = regexp.MustCompile(`^\{\{ssm:([a-z0-9_-]+(?:/[A-Za-z0-9_.-]+)*)\}\}$`)

// The committed config holds no secret: every database URL, RPC URL and
// private key is a {{ssm:<name>}} placeholder, and only the signer's key has
// a private key. A price file is used exactly when api-compose.yaml passes it.
func TestAPIConfigHoldsNoSecret(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(apiConfigDir, "*.json"))
	require.NoError(t, err)
	docs := map[string]interface{}{}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		require.NoError(t, err)
		var doc interface{}
		require.NoError(t, json.Unmarshal(raw, &doc), f)
		docs[filepath.Base(f)] = doc
	}
	require.Contains(t, docs, "networks.json")
	require.Contains(t, docs, "credentials.json")

	// The standby runs only mainnet, from its own networks.json. It carries no
	// credentials, so check it for secrets the same way as the main file.
	standbyNetworks, err := os.ReadFile(filepath.Join(apiStandbyDir, "networks.json"))
	require.NoError(t, err)
	var standbyDoc interface{}
	require.NoError(t, json.Unmarshal(standbyNetworks, &standbyDoc), "indexer-standby/networks.json")
	docs["indexer-standby/networks.json"] = standbyDoc

	secretField := regexp.MustCompile(`(_database|^l1_rpc|^private_key)$`)
	for name, doc := range docs {
		walkStrings(doc, "", func(key, value string) {
			if strings.Contains(value, "{{") || secretField.MatchString(key) {
				require.Regexp(t, apiPlaceholder, value, "%s: %s must be a {{ssm:<name>}} placeholder", name, key)
			}
			require.NotRegexp(t, `://[^/\s]*@`, value, "%s: %s holds a URL with a password", name, key)
		})
	}

	cred := docs["credentials.json"].(map[string]interface{})
	signer := cred["signer_kid"].(string)
	for _, k := range cred["keys"].([]interface{}) {
		key := k.(map[string]interface{})
		if key["kid"] == signer {
			require.Equal(t, "{{ssm:keys/"+signer+"/private_key}}", key["private_key"])
		} else {
			require.Nil(t, key["private_key"], "only the signer's key has a private key")
		}
		require.Regexp(t, `^[A-Za-z0-9+/]{43}=$`, key["public_key"], "public_key of %v", key["kid"])
	}

	compose, err := os.ReadFile(filepath.Join(apiConfigDir, "api-compose.yaml"))
	require.NoError(t, err)
	_, priced := docs["prices.json"]
	require.Equal(t, priced, strings.Contains(string(compose), `"--prices", "/app/api/prices.json"`))
}

// serve refuses to start, for every network, when a record repeats an id
// or offers a namespace outside its eight or offers one twice. Catch that
// here rather than on the host. The standby's file is checked the same way, and
// both files are held to the two keys that must stay absent (metadata_writes,
// and the serve-only curated_source_database).
func TestAPINetworksOfferKnownNamespaces(t *testing.T) {
	known := map[string]bool{"agents": true, "bridge": true, "chain": true, "health": true,
		"markets": true, "metadata": true, "streams": true, "tx": true}
	for _, path := range []string{
		filepath.Join(apiConfigDir, "networks.json"),
		filepath.Join(apiStandbyDir, "networks.json"),
	} {
		checkNetworksFile(t, path, known)
	}
}

func checkNetworksFile(t *testing.T, path string, known map[string]bool) {
	raw, err := os.ReadFile(path)
	require.NoError(t, err)

	// metadata_writes would make curated-copy refuse after the first signed edit;
	// curated_source_database is read only by serve and belongs in SSM, not here.
	require.NotContains(t, string(raw), `"metadata_writes"`, "%s must not offer metadata_writes", path)
	require.NotContains(t, string(raw), `"curated_source_database"`, "%s must not name curated_source_database", path)

	var doc struct {
		Networks []struct {
			ID         string    `json:"id"`
			Namespaces *[]string `json:"namespaces"`
		} `json:"networks"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	require.NotEmpty(t, doc.Networks)
	ids := map[string]bool{}
	for _, n := range doc.Networks {
		require.False(t, ids[n.ID], "%s: network %q is listed twice", path, n.ID)
		ids[n.ID] = true
		require.NotNil(t, n.Namespaces, "%s: network %q: namespaces is required", path, n.ID)
		seen := map[string]bool{}
		for _, ns := range *n.Namespaces {
			require.True(t, known[ns], "%s: network %q: %q is not a namespace serve knows", path, n.ID, ns)
			require.False(t, seen[ns], "%s: network %q: %q is listed twice", path, n.ID, ns)
			seen[ns] = true
		}
	}
}

func walkStrings(v interface{}, key string, fn func(key, value string)) {
	switch t := v.(type) {
	case map[string]interface{}:
		for k, c := range t {
			walkStrings(c, k, fn)
		}
	case []interface{}:
		for _, c := range t {
			walkStrings(c, key, fn)
		}
	case string:
		fn(key, t)
	}
}
