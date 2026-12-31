package server

import (
	"context"
	"fmt"

	"github.com/containerd/containerd/remotes"
	"github.com/containerd/containerd/remotes/docker"
	dockerconfig "github.com/containerd/containerd/remotes/docker/config"
	"github.com/containerd/log"
	"github.com/docker/cli/cli/config"
	"github.com/docker/cli/cli/config/credentials"
	"github.com/docker/cli/cli/config/types"
)

// dockerHubIndexServer is the key of Docker Hub credentials in ~/.docker/config.json.
const dockerHubIndexServer = "https://index.docker.io/v1/"

// newRegistryResolver returns a resolver that pulls from the registry with the credentials
// in the Docker config file. It has the same behavior as nerdctl's dockerconfigresolver.New,
// which is not used because it depends on github.com/docker/docker. That module has no fixed
// release for its open security advisories.
func newRegistryResolver(ctx context.Context, registryHost string) (remotes.Resolver, error) {
	options, err := registryHostOptions(registryHost)
	if err != nil {
		return nil, err
	}

	return docker.NewResolver(docker.ResolverOptions{
		Hosts: dockerconfig.ConfigureHosts(ctx, *options),
	}), nil
}

func registryHostOptions(registryHost string) (*dockerconfig.HostOptions, error) {
	creds, err := registryCredentials(registryHost)
	if err != nil {
		return nil, err
	}

	options := &dockerconfig.HostOptions{Credentials: creds}

	isLocalhost, err := docker.MatchLocalhost(registryHost)
	if err != nil {
		return nil, err
	}
	if isLocalhost {
		options.DefaultScheme = "http"
	}

	return options, nil
}

// registryCredentials returns a function that gives the Docker config credentials for
// registryHost. The function is nil when the config has no credentials for it.
func registryCredentials(registryHost string) (func(string) (string, string, error), error) {
	// Load does not return an error when the file does not exist.
	configFile, err := config.Load("")
	if err != nil {
		return nil, err
	}

	// Docker Hub images use "docker.io", but requests go to "registry-1.docker.io".
	requestHost, err := docker.DefaultHost(registryHost)
	if err != nil {
		return nil, err
	}

	configKeys := []string{registryHost}
	if registryHost == "docker.io" || registryHost == "registry-1.docker.io" {
		configKeys = []string{dockerHubIndexServer, registryHost}
	}

	for _, configKey := range configKeys {
		auth, err := configFile.GetAuthConfig(configKey)
		if err != nil {
			log.L.WithError(err).Warnf("cannot get registry credentials for %q", configKey)
			continue
		}

		if auth.IdentityToken == "" && auth.Username == "" && auth.Password == "" {
			if auth.RegistryToken != "" {
				log.L.Warnf("registry token for %q is not supported", configKey)
			}
			continue
		}

		if err := checkServerAddress(auth, configKey); err != nil {
			return nil, err
		}

		return func(host string) (string, string, error) {
			// Never send credentials to a different host.
			if host != requestHost {
				return "", "", fmt.Errorf("expected registry host %q, got %q", requestHost, host)
			}
			if auth.IdentityToken != "" {
				return "", auth.IdentityToken, nil
			}
			return auth.Username, auth.Password, nil
		}, nil
	}

	return nil, nil
}

// checkServerAddress makes sure that the credentials belong to the registry they were read for.
func checkServerAddress(auth types.AuthConfig, configKey string) error {
	// Some credential helpers, such as Amazon ECR, do not set the address.
	if auth.ServerAddress == "" {
		return nil
	}

	expected, actual := configKey, auth.ServerAddress
	if configKey != dockerHubIndexServer {
		actual = credentials.ConvertToHostname(auth.ServerAddress)
	}
	if actual != expected {
		return fmt.Errorf("expected credentials for %q, got credentials for %q", expected, actual)
	}

	return nil
}
