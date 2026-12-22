package kubernetes

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	repo "helm.sh/helm/v4/pkg/repo/v1"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

type boundedChartTransport struct {
	base  http.RoundTripper
	limit int64
}

func (t boundedChartTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := t.base.RoundTrip(request)
	if err != nil {
		return response, err
	}
	if response.ContentLength > t.limit {
		response.Body.Close()
		return nil, errors.New("Chart download exceeds its size limit")
	}
	response.Body = &boundedChartBody{ReadCloser: response.Body, remaining: t.limit}
	return response, nil
}

type boundedChartBody struct {
	io.ReadCloser
	remaining int64
}

func (b *boundedChartBody) Read(buffer []byte) (int, error) {
	if len(buffer) == 0 {
		return 0, nil
	}
	if b.remaining == 0 {
		var extra [1]byte
		n, err := b.ReadCloser.Read(extra[:])
		if n > 0 {
			return 0, errors.New("Chart download exceeds its size limit")
		}
		return 0, err
	}
	if int64(len(buffer)) > b.remaining {
		buffer = buffer[:b.remaining]
	}
	n, err := b.ReadCloser.Read(buffer)
	b.remaining -= int64(n)
	return n, err
}

func chartURL(raw string) (*url.URL, error) {
	u, e := url.Parse(raw)
	if e != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("Charts require an HTTPS URL without embedded credentials")
	}
	return u, nil
}

func downloadChartHTTPS(ctx context.Context, raw, credentialHost, username, password string, limit int64, transport http.RoundTripper) ([]byte, error) {
	u, e := chartURL(raw)
	if e != nil {
		return nil, e
	}
	client := http.Client{Timeout: 60 * time.Second, Transport: transport, CheckRedirect: func(next *http.Request, via []*http.Request) error {
		if _, e := chartURL(next.URL.String()); e != nil {
			return e
		}
		if len(via) >= 8 {
			return errors.New("Too many chart redirects")
		}
		if !strings.EqualFold(next.URL.Host, credentialHost) {
			next.Header.Del("Authorization")
		}
		return nil
	}}
	request, e := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if e != nil {
		return nil, e
	}
	if strings.EqualFold(u.Host, credentialHost) && username != "" {
		request.SetBasicAuth(username, password)
	}
	response, e := client.Do(request)
	if e != nil {
		return nil, e
	}
	defer response.Body.Close()
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	if response.StatusCode != 200 {
		return nil, fmt.Errorf("Chart download returned HTTP %d", response.StatusCode)
	}
	if response.ContentLength > limit {
		return nil, errors.New("Chart download exceeds its size limit")
	}
	data, e := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if e != nil {
		return nil, e
	}
	if int64(len(data)) > limit {
		return nil, errors.New("Chart download exceeds its size limit")
	}
	return data, nil
}

func httpsChart(ctx context.Context, chart, repository, version, username, password, cache string) ([]byte, error) {
	if strings.HasPrefix(chart, "https://") {
		u, e := chartURL(chart)
		if e != nil {
			return nil, e
		}
		return downloadChartHTTPS(ctx, chart, u.Host, username, password, 64*1024*1024, nil)
	}
	base, e := chartURL(strings.TrimRight(repository, "/") + "/")
	if e != nil {
		return nil, e
	}
	indexURL := base.ResolveReference(&url.URL{Path: "index.yaml"})
	data, e := downloadChartHTTPS(ctx, indexURL.String(), base.Host, username, password, 16*1024*1024, nil)
	if e != nil {
		return nil, e
	}
	if e = os.MkdirAll(cache, 0700); e != nil {
		return nil, e
	}
	temporary, e := os.CreateTemp(cache, "index-*.yaml")
	if e != nil {
		return nil, e
	}
	defer os.Remove(temporary.Name())
	if _, e = temporary.Write(data); e != nil {
		temporary.Close()
		return nil, e
	}
	if e = temporary.Close(); e != nil {
		return nil, e
	}
	index, e := repo.LoadIndexFile(temporary.Name())
	if e != nil {
		return nil, e
	}
	entry, e := index.Get(chart, version)
	if e != nil {
		return nil, e
	}
	if len(entry.URLs) == 0 {
		return nil, errors.New("Chart version has no download URL")
	}
	relative, e := url.Parse(entry.URLs[0])
	if e != nil {
		return nil, e
	}
	resolved := base.ResolveReference(relative)
	archive, e := downloadChartHTTPS(ctx, resolved.String(), base.Host, username, password, 64*1024*1024, nil)
	if e != nil {
		return nil, e
	}
	if entry.Digest != "" && !strings.EqualFold(strings.TrimPrefix(entry.Digest, "sha256:"), fmt.Sprintf("%x", sha256.Sum256(archive))) {
		return nil, errors.New("Chart archive does not match the repository digest")
	}
	return archive, nil
}
