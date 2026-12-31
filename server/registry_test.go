package server

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/docker/cli/cli/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func useDockerConfig(t *testing.T, content string) {
	t.Helper()

	previous := config.Dir()
	dir := t.TempDir()
	if content != "" {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "config.json"), []byte(content), 0o600))
	}
	config.SetDir(dir)
	t.Cleanup(func() { config.SetDir(previous) })
}

func TestRegistryCredentials(t *testing.T) {
	auth := base64.StdEncoding.EncodeToString([]byte("user:pass"))

	tests := []struct {
		name         string
		config       string
		registryHost string
		requestHost  string
		username     string
		secret       string
	}{
		{
			name:         "private registry",
			config:       `{"auths":{"ghcr.io":{"auth":"` + auth + `"}}}`,
			registryHost: "ghcr.io",
			requestHost:  "ghcr.io",
			username:     "user",
			secret:       "pass",
		},
		{
			name:         "registry saved as a URL",
			config:       `{"auths":{"https://ghcr.io/v2/":{"auth":"` + auth + `"}}}`,
			registryHost: "ghcr.io",
			requestHost:  "ghcr.io",
			username:     "user",
			secret:       "pass",
		},
		{
			name:         "Docker Hub",
			config:       `{"auths":{"https://index.docker.io/v1/":{"auth":"` + auth + `"}}}`,
			registryHost: "docker.io",
			requestHost:  "registry-1.docker.io",
			username:     "user",
			secret:       "pass",
		},
		{
			name:         "identity token",
			config:       `{"auths":{"ghcr.io":{"identitytoken":"token"}}}`,
			registryHost: "ghcr.io",
			requestHost:  "ghcr.io",
			secret:       "token",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			useDockerConfig(t, tt.config)

			creds, err := registryCredentials(tt.registryHost)
			require.NoError(t, err)
			require.NotNil(t, creds)

			username, secret, err := creds(tt.requestHost)
			require.NoError(t, err)
			assert.Equal(t, tt.username, username)
			assert.Equal(t, tt.secret, secret)

			_, secret, err = creds("other.example.com")
			assert.Error(t, err)
			assert.Empty(t, secret)
		})
	}
}

func TestRegistryCredentials_None(t *testing.T) {
	for name, content := range map[string]string{
		"no config file":      "",
		"different registry":  `{"auths":{"ghcr.io":{"auth":"dXNlcjpwYXNz"}}}`,
		"only registry token": `{"auths":{"registry.example.com":{"registrytoken":"token"}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			useDockerConfig(t, content)

			creds, err := registryCredentials("registry.example.com")
			assert.NoError(t, err)
			assert.Nil(t, creds)
		})
	}
}

func TestRegistryCredentials_InvalidConfig(t *testing.T) {
	useDockerConfig(t, `{`)

	_, err := registryCredentials("ghcr.io")
	assert.Error(t, err)
}

func TestNewRegistryResolver_SendsCredentials(t *testing.T) {
	const digest = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if username, password, ok := r.BasicAuth(); !ok || username != "user" || password != "pass" {
			w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
		w.Header().Set("Docker-Content-Digest", digest)
		w.Header().Set("Content-Length", "2")
	}))
	defer server.Close()

	host := strings.TrimPrefix(server.URL, "http://")
	useDockerConfig(t, `{"auths":{"`+host+`":{"auth":"dXNlcjpwYXNz"}}}`)

	resolver, err := newRegistryResolver(context.Background(), host)
	require.NoError(t, err)

	_, descriptor, err := resolver.Resolve(context.Background(), host+"/runner:latest")
	require.NoError(t, err)
	assert.Equal(t, digest, descriptor.Digest.String())
}
