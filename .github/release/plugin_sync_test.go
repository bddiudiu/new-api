// Run from the repository root with a local checkout of new-api-plugins:
// PLUGIN_REPOSITORY=$(cd ../new-api-plugins && pwd) go test -count=1 ./.github/release
package release

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/pkg/jsplugin"
	"github.com/QuantumNous/new-api/plugins"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type indexedFile struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

type version struct {
	indexedFile
	Version   string      `json:"version"`
	Changelog indexedFile `json:"changelog"`
}

type entry struct {
	Key      string      `json:"key"`
	Latest   string      `json:"latest"`
	Versions []version   `json:"versions"`
	Icon     indexedFile `json:"iconFile"`
}

func checkIndexedFile(t *testing.T, repo *os.Root, file indexedFile, wantPath string) []byte {
	t.Helper()
	require.Equal(t, wantPath, file.Path, "index.json path")
	data, err := repo.ReadFile(wantPath)
	require.NoError(t, err)
	require.NotEmpty(t, data, "%s is empty", wantPath)
	assert.Equal(t, fmt.Sprintf("%x", sha256.Sum256(data)), file.SHA256, "%s has a stale index.json digest", wantPath)
	return data
}

func TestPluginSync(t *testing.T) {
	dir := os.Getenv("PLUGIN_REPOSITORY")
	require.NotEmpty(t, dir, "set PLUGIN_REPOSITORY to the new-api-plugins checkout")
	repo, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer repo.Close()

	data, err := repo.ReadFile("index.json")
	require.NoError(t, err)
	var index struct {
		IndexVersion int     `json:"indexVersion"`
		Plugins      []entry `json:"plugins"`
	}
	require.NoError(t, common.Unmarshal(data, &index))
	require.Equal(t, 1, index.IndexVersion)
	byKey := make(map[string]entry, len(index.Plugins))
	for _, p := range index.Plugins {
		_, exists := byKey[p.Key]
		require.False(t, exists, "duplicate index key %q", p.Key)
		byKey[p.Key] = p
	}

	// Coocare ships these plugins privately. Pin the version and exact source
	// from rc.52 (2a0350781) and reject a future marketplace key collision.
	speech := map[string]struct{ version, digest string }{
		"alibaba-speech":    {"1.0.0", "6f20ed82b89411db9de3c3170824cbde829e14f0686911303fb532db9da99dad"},
		"minimax-tts":       {"1.0.2", "e89920eca06d106c9a2337d8be6f8bd1098d36182b95d10fc4bd5cfa86e2754f"},
		"volcengine-speech": {"1.0.0", "0f67963b616f1a65eba5ba88f5432b410d4c25038a3fb02104040e3b49b1beb1"},
	}
	generation := jsplugin.DefaultRegistry.Generation()
	for key := range speech {
		_, ok := generation.Get(key)
		require.True(t, ok, "missing built-in speech plugin %s", key)
	}

	// The host compiled and registered the embedded modules at startup. Treat
	// the marketplace as data only. It also contains plugins we don't bundle.
	builtins := generation.Plugins()
	require.NotEmpty(t, builtins)
	for _, plugin := range builtins {
		key, want := plugin.Meta.Key, plugin.Meta.Version
		t.Run(key+"@"+want, func(t *testing.T) {
			source, err := plugins.Source(key)
			require.NoError(t, err)
			if pin, local := speech[key]; local {
				_, published := byKey[key]
				require.False(t, published, "review marketplace ownership of %s", key)
				_, _, hasIcon := plugins.Icon(key)
				assert.False(t, hasIcon, "review and pin the new sidecar icon for %s", key)
				require.Equal(t, pin.version, want)
				assert.Equal(t, pin.digest, fmt.Sprintf("%x", sha256.Sum256([]byte(source))), "review the private plugin and update its release pin")
				return
			}

			p, ok := byKey[key]
			require.True(t, ok, "missing plugin %s in index.json", key)
			require.Equal(t, want, p.Latest, "marketplace latest must match the built-in version")
			var matches []version
			for _, v := range p.Versions {
				if v.Version == want {
					matches = append(matches, v)
				}
			}
			require.Len(t, matches, 1, "expected exactly one index entry for %s@%s", key, want)
			v := matches[0]
			base := path.Join("plugins/tasks", key)
			published := checkIndexedFile(t, repo, v.indexedFile, path.Join(base, want, "plugin.js"))
			// Upstream #7311 changed only the Veo count field after the 1.2.0
			// marketplace snapshot. Match that exact pair until the catalog catches up.
			const googleCatalog = "deb68290adbda09cf98314260df661439e35d8bd912ec42cd475dab714d00179"
			const googleWithSampleCount = "bec683ebb55bc16a40511ab50cd59118414aa06744546ab52cc228d900566cd8"
			if key == "google" && want == "1.2.0" && v.SHA256 == googleCatalog {
				assert.Equal(t, googleWithSampleCount, fmt.Sprintf("%x", sha256.Sum256([]byte(source))), "unexpected changes to the Google 1.2.0 source")
			} else {
				assert.True(t, source == string(published), "%s differs from the built-in source. Publish changes under a new version.", v.Path)
			}
			checkIndexedFile(t, repo, v.Changelog, path.Join(base, want, "CHANGELOG.md"))

			if mediaType, icon, ok := plugins.Icon(key); ok {
				name := "icon.svg"
				if mediaType == "image/png" {
					name = "icon.png"
				}
				logo := checkIndexedFile(t, repo, p.Icon, path.Join(base, name))
				assert.Equal(t, sha256.Sum256(icon), sha256.Sum256(logo), "%s differs from the built-in icon", p.Icon.Path)
			}
		})
	}

	// The speech protocol extends all three v1 files. Check both sides:
	// the fork contract is pinned independently of the official catalog,
	// which may still be at 18cb3a3 or have caught up to main 6a39352e3.
	contracts := map[string]struct{ coocare, catalog, upstream string }{
		"v1.md": {
			coocare:  "ff3ee533726cc6829dca1602d71f93d3bbc7be8041cf2427ca8e010ba2dbce49",
			catalog:  "78dc783173b86ad6594ab049d56c6414bef1e9e02de787f45cf40d231fd1e72a",
			upstream: "e802a62dba5f6d94b856b99778e379f2ddc49229cc87419825a5afa52ba363c6",
		},
		"v1.d.ts": {
			coocare:  "c6450eebbc42de5bf8e0ac99b77e9df455bc69059e16b311cfcf8364e7ac6f29",
			catalog:  "be241caee7ca365724d78e4eb4924eb0669c32747561545362a18cef90a3ca45",
			upstream: "4842cf0259315ee5c2073e3d1d1e6450f9408ff46d343d117bddf40a583aa0af",
		},
		"v1.schema.json": {
			coocare:  "4aab62091f796694eeec62ac2782b12aae1bdc36513b21f21ae09f4f3e1520a1",
			catalog:  "56c11235ee261d48f68639b3d0d2951c697e2820144d155d9d56b613bb31e80d",
			upstream: "4977fff0df6dfd890d51b1dc6f6e9728bef9f24dca58cdd7d1696cffe18f0a84",
		},
	}
	for name, pin := range contracts {
		t.Run(name, func(t *testing.T) {
			source, err := os.ReadFile(filepath.Join("..", "..", "pluginkit", name))
			require.NoError(t, err)
			published, err := repo.ReadFile(path.Join("docs/plugin-api", name))
			require.NoError(t, err)
			assert.Equal(t, pin.coocare, fmt.Sprintf("%x", sha256.Sum256(source)), "review the fork's pluginkit/%s changes", name)
			assert.Contains(t, []string{pin.catalog, pin.upstream}, fmt.Sprintf("%x", sha256.Sum256(published)), "review upstream docs/plugin-api/%s before releasing", name)
		})
	}
}
