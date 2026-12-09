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
// here rather than on the host.
func TestAPINetworksOfferKnownNamespaces(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(apiConfigDir, "networks.json"))
	require.NoError(t, err)
	var doc struct {
		Networks []struct {
			ID         string    `json:"id"`
			Namespaces *[]string `json:"namespaces"`
		} `json:"networks"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	require.NotEmpty(t, doc.Networks)
	known := map[string]bool{"agents": true, "bridge": true, "chain": true, "health": true,
		"markets": true, "metadata": true, "streams": true, "tx": true}
	ids := map[string]bool{}
	for _, n := range doc.Networks {
		require.False(t, ids[n.ID], "network %q is listed twice", n.ID)
		ids[n.ID] = true
		require.NotNil(t, n.Namespaces, "network %q: namespaces is required", n.ID)
		seen := map[string]bool{}
		for _, ns := range *n.Namespaces {
			require.True(t, known[ns], "network %q: %q is not a namespace serve knows", n.ID, ns)
			require.False(t, seen[ns], "network %q: %q is listed twice", n.ID, ns)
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
