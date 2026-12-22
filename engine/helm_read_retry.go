package kubernetes

import (
	"errors"
	"net"
	"net/http"
	"strings"
	"time"
)

// Helm performs API reads while preparing mutations. A failed initial TCP dial
// can be retried without replaying the install, upgrade or any individual write.
type helmReadRetryTransport struct{ base http.RoundTripper }

func (t helmReadRetryTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := t.base.RoundTrip(request)
	var dial *net.OpError
	safeRead := (request.Method == http.MethodGet || request.Method == http.MethodHead) &&
		(request.Body == nil || request.Body == http.NoBody) && request.Header.Get("Upgrade") == "" &&
		!strings.Contains(strings.ToLower(request.Header.Get("Connection")), "upgrade")
	if err == nil || !safeRead || !errors.As(err, &dial) || dial.Op != "dial" || !dial.Timeout() {
		return response, err
	}
	if response != nil && response.Body != nil {
		response.Body.Close()
	}
	ctx := request.Context()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	timer := time.NewTimer(150 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
	}
	return t.base.RoundTrip(request.Clone(ctx))
}
