package stateless

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"k8s.io/client-go/rest"
)

// ServerVersion is a bounded, read-only bootstrap request. Android exposes it
// only from an app-UID probe worker, never from the isolated parser service.
// It uses the same TLS identity, credentials and SSH route as the live engine.
func ServerVersion(configuration, key []byte) (string, error) {
	var c struct {
		Server, Token, CA, Certificate, ServerName, Proxy, DialAddress string
		Insecure                                                       bool
	}
	if err := json.Unmarshal(configuration, &c); err != nil {
		return "", errors.New("Invalid cluster configuration")
	}
	u, err := url.Parse(c.Server)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("An HTTPS Kubernetes server URL is required")
	}
	cfg := &rest.Config{Host: c.Server, BearerToken: c.Token, UserAgent: "BoostSSH/VersionProbe",
		TLSClientConfig: rest.TLSClientConfig{CAData: []byte(c.CA), CertData: []byte(c.Certificate),
			KeyData: append([]byte(nil), key...), ServerName: c.ServerName, Insecure: c.Insecure}}
	defer func() {
		for i := range cfg.KeyData {
			cfg.KeyData[i] = 0
		}
	}()
	if c.Insecure {
		cfg.CAData = nil
	}
	if c.Proxy != "" {
		proxy, e := url.Parse(c.Proxy)
		if e != nil || proxy.Host == "" {
			return "", errors.New("Invalid proxy URL")
		}
		cfg.Proxy = http.ProxyURL(proxy)
	}
	if c.DialAddress != "" {
		if _, _, e := net.SplitHostPort(c.DialAddress); e != nil {
			return "", errors.New("Invalid tunnel endpoint")
		}
		port := u.Port()
		if port == "" {
			port = "443"
		}
		destination := net.JoinHostPort(u.Hostname(), port)
		cfg.Proxy = nil
		cfg.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			if !strings.EqualFold(address, destination) {
				return nil, errors.New("Tunnel destination mismatch")
			}
			return (&net.Dialer{Timeout: 15 * time.Second}).DialContext(ctx, network, c.DialAddress)
		}
	}
	client, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return "", err
	}
	client.Timeout = 20 * time.Second
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return errors.New("Kubernetes API redirects are not followed")
	}
	defer client.CloseIdleConnections()
	u.Path = strings.TrimRight(u.Path, "/") + "/version"
	request, err := http.NewRequest(http.MethodGet, u.String(), nil)
	if err != nil {
		return "", err
	}
	response, err := client.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Kubernetes version discovery failed (HTTP %d)", response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 65537))
	if err != nil {
		return "", err
	}
	if len(body) > 65536 {
		return "", errors.New("Kubernetes version response is too large")
	}
	var version struct {
		GitVersion string `json:"gitVersion"`
	}
	if json.Unmarshal(body, &version) != nil || version.GitVersion == "" || len(version.GitVersion) > 128 {
		return "", errors.New("Kubernetes server did not report a version")
	}
	return version.GitVersion, nil
}
