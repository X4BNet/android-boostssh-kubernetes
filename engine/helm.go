package kubernetes

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"helm.sh/helm/v4/pkg/action"
	helmchart "helm.sh/helm/v4/pkg/chart"
	"helm.sh/helm/v4/pkg/chart/loader"
	"helm.sh/helm/v4/pkg/cli"
	"helm.sh/helm/v4/pkg/kube"
	"helm.sh/helm/v4/pkg/registry"
	helmrelease "helm.sh/helm/v4/pkg/release"
	"helm.sh/helm/v4/pkg/storage"
	"helm.sh/helm/v4/pkg/storage/driver"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"oras.land/oras-go/v2/registry/remote/auth"
	"sigs.k8s.io/yaml"
)

type helmGetter struct {
	config    *rest.Config
	namespace string
}

func (g helmGetter) ToRESTConfig() (*rest.Config, error) { return rest.CopyConfig(g.config), nil }
func (g helmGetter) ToDiscoveryClient() (discovery.CachedDiscoveryInterface, error) {
	d, e := discovery.NewDiscoveryClientForConfig(g.config)
	if e != nil {
		return nil, e
	}
	return memory.NewMemCacheClient(d), nil
}
func (g helmGetter) ToRESTMapper() (meta.RESTMapper, error) {
	d, e := g.ToDiscoveryClient()
	if e != nil {
		return nil, e
	}
	return restmapper.NewDeferredDiscoveryRESTMapper(d), nil
}
func (g helmGetter) ToRawKubeConfigLoader() clientcmd.ClientConfig {
	// The supplied REST config is authoritative, including its app-owned tunnel.
	return staticClientConfig{config: g.config, namespace: g.namespace}
}

type staticClientConfig struct {
	config    *rest.Config
	namespace string
}

func (g staticClientConfig) RawConfig() (clientcmdapi.Config, error) {
	return clientcmdapi.Config{}, nil
}
func (g staticClientConfig) ClientConfig() (*rest.Config, error) {
	return rest.CopyConfig(g.config), nil
}
func (g staticClientConfig) Namespace() (string, bool, error)     { return g.namespace, true, nil }
func (g staticClientConfig) ConfigAccess() clientcmd.ConfigAccess { return nil }

func (s *Session) helm(ctx context.Context, arguments []byte) (interface{}, error) {
	var r struct {
		Action, Namespace, Name, Chart, Repository, Version, Values, Archive, Username, Password, CacheDirectory string
		TimeoutSeconds                                                                                           int
		Revision                                                                                                 int
		ExpectedRevision                                                                                         int
		ExpectedRelease                                                                                          *helmIdentity
		DryRun                                                                                                   bool
		ExpectedChartDigest                                                                                      string
	}
	if e := json.Unmarshal(arguments, &r); e != nil {
		return nil, e
	}
	timeout := 5 * time.Minute
	if r.TimeoutSeconds > 0 {
		if r.TimeoutSeconds > 600 {
			return nil, errors.New("Helm timeout cannot exceed 600 seconds")
		}
		timeout = time.Duration(r.TimeoutSeconds) * time.Second
	}
	store := &helmSecrets{SecretInterface: s.typed.CoreV1().Secrets(r.Namespace), ctx: ctx, seen: map[string]helmIdentity{}}
	config := s.configSnapshot()
	baseWrap := config.WrapTransport
	config.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		if baseWrap != nil {
			rt = baseWrap(rt)
		}
		return contextTransport{ctx: ctx, base: helmGuardTransport{base: helmReadRetryTransport{base: rt}, store: store}}
	}
	cfg := action.NewConfiguration()
	if e := cfg.Init(helmGetter{config: config, namespace: r.Namespace}, r.Namespace, "secret"); e != nil {
		return nil, e
	}
	cfg.Releases = storage.Init(driver.NewSecrets(store))
	if !r.DryRun && (r.Action == "upgrade" || r.Action == "rollback" || r.Action == "uninstall") {
		if r.ExpectedRevision > 0 && r.ExpectedRelease == nil {
			return nil, errors.New("Review the Helm release again before changing it")
		}
		current, e := action.NewGet(cfg).Run(r.Name)
		if e != nil {
			return nil, e
		}
		access, e := helmrelease.NewAccessor(current)
		if e != nil {
			return nil, e
		}
		if r.ExpectedRevision > 0 && access.Version() != r.ExpectedRevision {
			return nil, errors.New("Helm release changed after review; refresh and preview again")
		}
		if err := store.bind(fmt.Sprintf("sh.helm.release.v1.%s.v%d", r.Name, access.Version()), r.ExpectedRelease); err != nil {
			return nil, err
		}
	}
	switch r.Action {
	case "list":
		a := action.NewList(cfg)
		a.AllNamespaces = r.Namespace == ""
		a.StateMask = action.ListAll
		a.Limit = 200
		releases, err := a.Run()
		if releases == nil && err == nil {
			return []interface{}{}, nil
		}
		return releases, err
	case "get":
		release, err := action.NewGet(cfg).Run(r.Name)
		if err != nil {
			return nil, err
		}
		access, err := helmrelease.NewAccessor(release)
		if err != nil {
			return nil, err
		}
		identity, err := store.identity(fmt.Sprintf("sh.helm.release.v1.%s.v%d", r.Name, access.Version()))
		if err != nil {
			return nil, err
		}
		return helmReviewed(release, identity)
	case "history":
		return action.NewHistory(cfg).Run(r.Name)
	case "rollback":
		a := action.NewRollback(cfg)
		a.WaitStrategy = kube.StatusWatcherStrategy
		a.WaitOptions = []kube.WaitOption{kube.WithWaitContext(ctx)}
		a.Version = r.Revision
		a.Timeout = timeout
		if r.DryRun {
			a.DryRunStrategy = action.DryRunServer
		}
		e := a.Run(r.Name)
		return map[string]string{"result": "Rollback requested"}, e
	case "uninstall":
		a := action.NewUninstall(cfg)
		a.WaitStrategy = kube.StatusWatcherStrategy
		a.WaitOptions = []kube.WaitOption{kube.WithWaitContext(ctx)}
		a.Timeout = timeout
		a.DryRun = r.DryRun
		return a.Run(r.Name)
	case "install", "upgrade":
		var chartData []byte
		if r.Archive != "" {
			var e error
			chartData, e = base64.StdEncoding.DecodeString(r.Archive)
			if e != nil {
				return nil, e
			}
		}
		if chartData == nil && !strings.HasPrefix(r.Chart, "oci://") {
			var e error
			chartData, e = httpsChart(ctx, r.Chart, r.Repository, r.Version, r.Username, r.Password, r.CacheDirectory)
			if e != nil {
				return nil, e
			}
		}
		if chartData == nil {
			if r.CacheDirectory == "" {
				return nil, errors.New("Private chart cache directory required")
			}
			if !strings.HasPrefix(r.Chart, "oci://") && !strings.HasPrefix(r.Chart, "https://") && !strings.HasPrefix(r.Repository, "https://") {
				return nil, errors.New("Use an HTTPS chart repository, HTTPS archive, or OCI chart")
			}
			settings := cli.New()
			settings.RepositoryCache = r.CacheDirectory
			settings.RepositoryConfig = r.CacheDirectory + "/repositories.yaml"
			settings.RegistryConfig = r.CacheDirectory + "/registry.json"
			registryURL, _ := url.Parse(r.Chart)
			registryHTTP := &http.Client{Timeout: 60 * time.Second, Transport: boundedChartTransport{base: contextTransport{ctx: ctx, base: http.DefaultTransport}, limit: 64 * 1024 * 1024}, CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if req.URL.Scheme != "https" {
					return errors.New("Registry redirects must use HTTPS")
				}
				if len(via) > 8 {
					return errors.New("Too many registry redirects")
				}
				return nil
			}}
			authorizer := auth.Client{Client: registryHTTP, Credential: func(_ context.Context, host string) (auth.Credential, error) {
				if registryURL != nil && strings.EqualFold(host, registryURL.Host) {
					return auth.Credential{Username: r.Username, Password: r.Password}, nil
				}
				return auth.EmptyCredential, nil
			}}
			registryClient, e := registry.NewClient(registry.ClientOptCredentialsFile(settings.RegistryConfig), registry.ClientOptHTTPClient(registryHTTP), registry.ClientOptAuthorizer(authorizer))
			if e != nil {
				return nil, e
			}
			options := action.ChartPathOptions{RepoURL: r.Repository, Version: r.Version, Username: r.Username, Password: r.Password}
			locator := action.NewInstall(cfg)
			locator.ChartPathOptions = options
			locator.SetRegistryClient(registryClient)
			path, e := locator.LocateChart(r.Chart, settings)
			if e != nil {
				return nil, e
			}
			file, e := os.Open(path)
			if e != nil {
				return nil, e
			}
			defer file.Close()
			chartData, e = io.ReadAll(io.LimitReader(file, 64*1024*1024+1))
			if e != nil {
				return nil, e
			}
		}
		if len(chartData) > 64*1024*1024 {
			return nil, errors.New("Chart archive exceeds 64 MiB")
		}
		chartDigest := fmt.Sprintf("%x", sha256.Sum256(chartData))
		if !r.DryRun && r.ExpectedChartDigest != "" && chartDigest != r.ExpectedChartDigest {
			return nil, errors.New("Chart archive changed after preview; preview the new chart before applying")
		}
		chart, e := loader.LoadArchive(bytes.NewReader(chartData))
		if e != nil {
			return nil, e
		}
		accessor, e := helmchart.NewAccessor(chart)
		if e != nil {
			return nil, e
		}
		if e = action.CheckDependencies(chart, accessor.MetaDependencies()); e != nil {
			return nil, fmt.Errorf("Chart dependencies are missing; import an archive containing its dependencies: %w", e)
		}
		values := map[string]interface{}{}
		if r.Values != "" {
			if e = yaml.Unmarshal([]byte(r.Values), &values); e != nil {
				return nil, e
			}
		}
		if r.Action == "install" {
			a := action.NewInstall(cfg)
			a.WaitStrategy = kube.StatusWatcherStrategy
			a.WaitOptions = []kube.WaitOption{kube.WithWaitContext(ctx)}
			a.ReleaseName = r.Name
			a.Namespace = r.Namespace
			a.Timeout = timeout
			if r.DryRun {
				a.DryRunStrategy = action.DryRunServer
			}
			// Helm 4.3.1's outer context listener races its hook worker when
			// recording failure. Cancel the waiters and HTTP requests instead,
			// then let RunWithContext join the worker before touching release data.
			release, e := a.RunWithContext(context.WithoutCancel(ctx), chart, values)
			if e != nil || !r.DryRun {
				return release, e
			}
			return helmPreview(release, "", 0, chartDigest, helmIdentity{})
		}
		before, e := action.NewGet(cfg).Run(r.Name)
		if e != nil {
			return nil, e
		}
		access, e := helmrelease.NewAccessor(before)
		if e != nil {
			return nil, e
		}
		if !r.DryRun && r.ExpectedRevision > 0 && access.Version() != r.ExpectedRevision {
			return nil, errors.New("Helm release changed after review; preview again")
		}
		identity, e := store.identity(fmt.Sprintf("sh.helm.release.v1.%s.v%d", r.Name, access.Version()))
		if e != nil {
			return nil, e
		}
		a := action.NewUpgrade(cfg)
		a.WaitStrategy = kube.StatusWatcherStrategy
		a.WaitOptions = []kube.WaitOption{kube.WithWaitContext(ctx)}
		a.Namespace = r.Namespace
		a.Timeout = timeout
		if r.DryRun {
			a.DryRunStrategy = action.DryRunServer
		}
		release, e := a.RunWithContext(context.WithoutCancel(ctx), r.Name, chart, values)
		if e != nil || !r.DryRun {
			return release, e
		}
		return helmPreview(release, access.Manifest(), access.Version(), chartDigest, identity)
	default:
		return nil, errors.New("Unsupported Helm action")
	}
}

func helmPreview(release interface{}, before string, revision int, chartDigest string, identity helmIdentity) (interface{}, error) {
	data, e := json.Marshal(release)
	if e != nil {
		return nil, e
	}
	var preview map[string]interface{}
	if e = json.Unmarshal(data, &preview); e != nil {
		return nil, e
	}
	preview["beforeManifest"] = before
	preview["reviewedRevision"] = revision
	preview["chartDigest"] = chartDigest
	preview["reviewedRelease"] = identity
	return preview, nil
}

type contextTransport struct {
	ctx  context.Context
	base http.RoundTripper
}

func (t contextTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancel(req.Context())
	stop := context.AfterFunc(t.ctx, cancel)
	response, err := t.base.RoundTrip(req.WithContext(ctx))
	if err != nil {
		stop()
		cancel()
		return nil, err
	}
	response.Body = &contextBody{ReadCloser: response.Body, cleanup: func() { stop(); cancel() }}
	return response, nil
}

type contextBody struct {
	io.ReadCloser
	cleanup func()
}

func (b *contextBody) Close() error { defer b.cleanup(); return b.ReadCloser.Close() }
