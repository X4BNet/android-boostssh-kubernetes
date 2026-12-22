package kubernetes

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/streaming/pkg/httpstream"
	streamspdy "k8s.io/streaming/pkg/httpstream/spdy"
	"strings"
)

func httpstreamFallback(err error) bool {
	var upgrade *httpstream.UpgradeFailureError
	if errors.As(err, &upgrade) {
		// An HTTP authorization failure is authoritative, including plain-text
		// responses from gateways. Only protocol negotiation may fall back.
		if apierrors.IsUnauthorized(upgrade.Cause) || apierrors.IsForbidden(upgrade.Cause) ||
			strings.Contains(upgrade.Cause.Error(), "(401 ") || strings.Contains(upgrade.Cause.Error(), "(403 ") {
			return false
		}
		return true
	}
	return httpstream.IsHTTPSProxyError(err)
}

type streamRequest struct {
	Namespace, Pod, Container, UID            string
	Command                                   []string
	Attach, TTY, Previous, Follow, Timestamps bool
	Tail                                      int64
	SinceTime                                 string
}

// Stream applies backpressure through pipes; it never buffers an unbounded log
// or terminal transcript in the Go heap.
type Stream struct {
	read          *io.PipeReader
	write         *io.PipeWriter
	input         *io.PipeWriter
	resize        chan remotecommand.TerminalSize
	resizeMu      sync.Mutex
	cancel        context.CancelFunc
	once          sync.Once
	inputComplete atomic.Bool
}

func (st *Stream) Read(maximum int) ([]byte, error) {
	if maximum < 1 || maximum > 65536 {
		maximum = 32768
	}
	b := make([]byte, maximum)
	n, e := st.read.Read(b)
	if n > 0 {
		return b[:n], nil
	}
	return nil, bindingError(e)
}
func (st *Stream) Write(b []byte) (int, error) {
	if st.input == nil {
		return 0, errors.New("This stream is read-only")
	}
	n, err := st.input.Write(b)
	return n, bindingError(err)
}
func (st *Stream) Resize(columns, rows int) {
	if columns < 1 || rows < 1 || columns > 65535 || rows > 65535 {
		return
	}
	st.resizeMu.Lock()
	defer st.resizeMu.Unlock()
	// Rotation and IME animation can produce several sizes before the remote
	// resize channel is read. Preserve the newest dimensions, not the first.
	select {
	case <-st.resize:
	default:
	}
	select {
	case st.resize <- remotecommand.TerminalSize{Width: uint16(columns), Height: uint16(rows)}:
	default:
	}
}
func (st *Stream) SendEOF() {
	if st.input != nil {
		st.inputComplete.Store(true)
		st.input.Close()
	}
}
func (st *Stream) Close() {
	st.once.Do(func() {
		st.cancel()
		st.read.Close()
		st.write.Close()
		if st.input != nil {
			st.input.Close()
		}
	})
}

type sizeQueue struct {
	ctx     context.Context
	channel <-chan remotecommand.TerminalSize
}

func (q *sizeQueue) Next() *remotecommand.TerminalSize {
	select {
	case size := <-q.channel:
		return &size
	case <-q.ctx.Done():
		return nil
	}
}

// client-go's WebSocket and SPDY upgrade helpers do not use rest.Config.Dial.
// Route their TCP endpoint explicitly while preserving TLS identity and HTTP
// authority. The ordinary REST config and its destination guard stay unchanged.
func (s *Session) streamRoute(endpoint *url.URL) (*rest.Config, *url.URL) {
	if s.tunnelAddress == "" {
		return s.configSnapshot(), endpoint
	}
	cfg := s.configSnapshot()
	routed := *endpoint
	authority := endpoint.Host
	destination := net.JoinHostPort(endpoint.Hostname(), endpoint.Port())
	if endpoint.Port() == "" {
		destination = net.JoinHostPort(endpoint.Hostname(), "443")
	}
	routed.Host = s.tunnelAddress
	if cfg.ServerName == "" {
		cfg.ServerName = endpoint.Hostname()
	}
	cfg.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	cfg.Dial = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address != s.tunnelAddress {
			return nil, errors.New("Tunnel destination mismatch")
		}
		return s.config.Dial(ctx, network, destination)
	}
	wrap := cfg.WrapTransport
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		if wrap != nil {
			rt = wrap(rt)
		}
		return streamAuthorityTransport{base: rt, endpoint: s.tunnelAddress, authority: authority}
	}
	return cfg, &routed
}

type streamAuthorityTransport struct {
	base                http.RoundTripper
	endpoint, authority string
}

func (t streamAuthorityTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Host != t.endpoint {
		return nil, errors.New("Tunnel destination mismatch")
	}
	copy := req.Clone(req.Context())
	copy.Host = t.authority
	// Gorilla's WebSocket dialer consumes Host from headers, unlike net/http.
	copy.Header.Set("Host", t.authority)
	return t.base.RoundTrip(copy)
}

func (s *Session) executor(r streamRequest, stdin bool) (remotecommand.Executor, error) {
	return s.executorContext(r, stdin, nil, nil)
}

// Keep the lifetime context on the upgrade request, without wrapping its duplex body.
type streamContextTransport struct {
	base  http.RoundTripper
	ctx   context.Context
	ready func()
}

func (t streamContextTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	// Gorilla observes cancellation while dialing, but its HTTP upgrade read
	// only observes socket deadlines. Close that socket if opening is cancelled.
	var mu sync.Mutex
	var stops []func() bool
	defer func() {
		mu.Lock()
		defer mu.Unlock()
		for _, stop := range stops {
			stop()
		}
	}()
	ctx := t.ctx
	if ctx == nil {
		ctx = r.Context()
	}
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		mu.Lock()
		defer mu.Unlock()
		stops = append(stops, context.AfterFunc(ctx, func() { info.Conn.Close() }))
	}}
	response, err := t.base.RoundTrip(r.WithContext(httptrace.WithClientTrace(ctx, trace)))
	if err == nil && response.StatusCode == http.StatusSwitchingProtocols && t.ready != nil {
		t.ready()
	}
	return response, err
}

// Upstream SPDY uses a raw HTTP upgrade read without a cancellation hook.
// Retain its TLS/proxy dialing and stream implementation, but interrupt that read.
type cancellableSPDY struct {
	*streamspdy.SpdyRoundTripper
	conn net.Conn
	stop func() bool
}

func (s *cancellableSPDY) RoundTrip(request *http.Request) (*http.Response, error) {
	req := request.Clone(request.Context())
	req.Header.Add(httpstream.HeaderConnection, httpstream.HeaderUpgrade)
	req.Header.Add(httpstream.HeaderUpgrade, streamspdy.HeaderSpdy31)
	conn, err := s.Dial(req)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(req.Context(), func() { conn.Close() })
	response, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		stop()
		conn.Close()
		return nil, err
	}
	s.conn = conn
	s.stop = stop
	return response, nil
}
func (s *cancellableSPDY) NewConnection(response *http.Response) (httpstream.Connection, error) {
	defer s.stop()
	if response.StatusCode != http.StatusSwitchingProtocols ||
		!strings.Contains(strings.ToLower(response.Header.Get(httpstream.HeaderConnection)), strings.ToLower(httpstream.HeaderUpgrade)) ||
		!strings.Contains(strings.ToLower(response.Header.Get(httpstream.HeaderUpgrade)), strings.ToLower(streamspdy.HeaderSpdy31)) {
		defer s.conn.Close()
		return s.SpdyRoundTripper.NewConnection(response)
	}
	return streamspdy.NewClientConnectionWithPings(s.conn, 5*time.Second)
}
func spdyTransport(config *rest.Config) (http.RoundTripper, spdy.Upgrader, error) {
	tls, err := rest.TLSConfigFor(config)
	if err != nil {
		return nil, nil, err
	}
	proxy := config.Proxy
	if proxy == nil {
		proxy = http.ProxyFromEnvironment
	}
	base, err := streamspdy.NewRoundTripperWithConfig(streamspdy.RoundTripperConfig{TLS: tls, Proxier: proxy, PingPeriod: 5 * time.Second})
	if err != nil {
		return nil, nil, err
	}
	upgrade := &cancellableSPDY{SpdyRoundTripper: base}
	wrapper, err := rest.HTTPWrappersForConfig(config, upgrade)
	if err != nil {
		return nil, nil, err
	}
	return wrapper, spdy.NewUpgraderForStreaming(upgrade), nil
}
func streamingConfig(config *rest.Config, ctx context.Context, ready func()) *rest.Config {
	cfg := rest.CopyConfig(config)
	wrap := cfg.WrapTransport
	cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		if wrap != nil {
			rt = wrap(rt)
		}
		return streamContextTransport{rt, ctx, ready}
	}
	return cfg
}
func (s *Session) executorContext(r streamRequest, stdin bool, ctx context.Context, ready func()) (remotecommand.Executor, error) {
	req := s.typed.CoreV1().RESTClient().Post().Resource("pods").Name(r.Pod).Namespace(r.Namespace)
	if r.Attach {
		req = req.SubResource("attach").VersionedParams(&core.PodAttachOptions{Container: r.Container, Stdin: stdin, Stdout: true, Stderr: !r.TTY, TTY: r.TTY}, scheme.ParameterCodec)
	} else {
		req = req.SubResource("exec").VersionedParams(&core.PodExecOptions{Container: r.Container, Command: r.Command, Stdin: stdin, Stdout: true, Stderr: !r.TTY, TTY: r.TTY}, scheme.ParameterCodec)
	}
	cfg, endpoint := s.streamRoute(req.URL())
	cfg = streamingConfig(cfg, ctx, ready)
	ws, e := remotecommand.NewWebSocketExecutor(cfg, http.MethodGet, endpoint.String())
	if e != nil {
		return nil, e
	}
	transport, upgrader, e := spdyTransport(cfg)
	if e != nil {
		return nil, e
	}
	legacy, e := remotecommand.NewSPDYExecutorRejectRedirects(transport, upgrader, http.MethodPost, endpoint)
	if e != nil {
		return nil, e
	}
	return remotecommand.NewFallbackExecutor(ws, legacy, func(err error) bool { return httpstreamFallback(err) })
}

func (s *Session) checkPod(ctx context.Context, r streamRequest) error {
	pod, e := s.typed.CoreV1().Pods(r.Namespace).Get(ctx, r.Pod, metav1.GetOptions{})
	if e != nil {
		return e
	}
	if r.UID == "" || string(pod.UID) != r.UID {
		return errors.New("Pod identity changed; reopen the resource")
	}
	return nil
}
func (s *Session) Exec(arguments []byte) (boundResult *Stream, boundError error) {
	defer func() { boundError = bindingError(boundError) }()
	return s.exec(s.ctx, arguments)
}

func (s *Session) ExecOperation(id string, arguments []byte) (boundResult *Stream, boundError error) {
	defer func() { boundError = bindingError(boundError) }()

	ctx, done := s.operation(id)
	defer done()
	return s.exec(ctx, arguments)
}

func (s *Session) exec(opening context.Context, arguments []byte) (*Stream, error) {
	var r streamRequest
	if e := json.Unmarshal(arguments, &r); e != nil {
		return nil, e
	}
	if !r.Attach && len(r.Command) == 0 {
		r.Command = []string{"sh"}
	}
	ctx, cancel := context.WithCancel(s.ctx)
	unlink := context.AfterFunc(opening, cancel)
	defer unlink()
	timer := time.AfterFunc(30*time.Second, cancel)
	fail := func(err error) (*Stream, error) { timer.Stop(); cancel(); return nil, err }
	if opening.Err() != nil {
		return fail(opening.Err())
	}
	if e := s.checkPod(ctx, r); e != nil {
		return fail(e)
	}
	executor, e := s.executorContext(r, true, ctx, func() { timer.Stop() })
	if e != nil {
		return fail(e)
	}
	reader, writer := io.Pipe()
	inputReader, inputWriter := io.Pipe()
	st := &Stream{read: reader, write: writer, input: inputWriter, resize: make(chan remotecommand.TerminalSize, 1), cancel: cancel}
	go func() {
		defer inputReader.Close()
		defer timer.Stop()
		defer cancel()
		e := executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: inputReader, Stdout: writer, Stderr: writer, Tty: r.TTY, TerminalSizeQueue: &sizeQueue{ctx: ctx, channel: st.resize}})
		writer.CloseWithError(e)
	}()
	return st, nil
}

func (s *Session) Logs(arguments []byte) (boundResult *Stream, boundError error) {
	defer func() { boundError = bindingError(boundError) }()
	return s.logs(s.ctx, arguments)
}

func (s *Session) LogsOperation(id string, arguments []byte) (boundResult *Stream, boundError error) {
	defer func() { boundError = bindingError(boundError) }()
	opening, done := s.operation(id)
	defer done()
	return s.logs(opening, arguments)
}

func (s *Session) logs(opening context.Context, arguments []byte) (*Stream, error) {
	var r streamRequest
	if e := json.Unmarshal(arguments, &r); e != nil {
		return nil, e
	}
	ctx, cancel := context.WithCancel(s.ctx)
	unlink := context.AfterFunc(opening, cancel)
	defer unlink()
	timer := time.AfterFunc(30*time.Second, cancel)
	defer timer.Stop()
	if e := opening.Err(); e != nil {
		cancel()
		return nil, e
	}
	if e := s.checkPod(ctx, r); e != nil {
		cancel()
		return nil, e
	}
	if r.Tail <= 0 {
		r.Tail = 1000
	}
	options := &core.PodLogOptions{Container: r.Container, Previous: r.Previous, Follow: r.Follow, Timestamps: r.Timestamps, TailLines: &r.Tail}
	if r.SinceTime != "" {
		parsed, err := time.Parse(time.RFC3339Nano, r.SinceTime)
		if err != nil {
			cancel()
			return nil, errors.New("Invalid log checkpoint")
		}
		options.SinceTime = &metav1.Time{Time: parsed}
		options.TailLines = nil
	}
	input, e := s.typed.CoreV1().Pods(r.Namespace).GetLogs(r.Pod, options).Stream(ctx)
	if e != nil {
		cancel()
		return nil, e
	}
	reader, writer := io.Pipe()
	st := &Stream{read: reader, write: writer, resize: make(chan remotecommand.TerminalSize, 1), cancel: cancel}
	go func() { defer input.Close(); defer cancel(); _, e := io.Copy(writer, input); writer.CloseWithError(e) }()
	return st, nil
}

func (s *Session) Watch(arguments []byte) (boundResult *Stream, boundError error) {
	return s.watch(s.ctx, arguments)
}

func (s *Session) WatchOperation(id string, arguments []byte) (boundResult *Stream, boundError error) {
	ctx, done := s.operation(id)
	defer done()
	return s.watch(ctx, arguments)
}

func (s *Session) watch(opening context.Context, arguments []byte) (boundResult *Stream, boundError error) {
	defer func() { boundError = bindingError(boundError) }()

	var r request
	if e := json.Unmarshal(arguments, &r); e != nil {
		return nil, e
	}
	ctx, cancel := context.WithCancel(s.ctx)
	unlink := context.AfterFunc(opening, cancel)
	defer unlink()
	openingTimer := time.AfterFunc(30*time.Second, cancel)
	defer openingTimer.Stop()
	watch, e := s.watchResources(ctx, r, metav1.ListOptions{ResourceVersion: r.ResourceVersion, LabelSelector: r.Selector, FieldSelector: r.FieldSelector, AllowWatchBookmarks: true})
	if e != nil {
		cancel()
		return nil, e
	}
	reader, writer := io.Pipe()
	st := &Stream{read: reader, write: writer, resize: make(chan remotecommand.TerminalSize, 1), cancel: cancel}
	go func() {
		defer watch.Stop()
		defer cancel()
		encoder := json.NewEncoder(writer)
		for {
			select {
			case <-ctx.Done():
				writer.CloseWithError(ctx.Err())
				return
			case event, ok := <-watch.ResultChan():
				if !ok {
					writer.Close()
					return
				}
				event = summaryEvent(r, event)
				if r.Summary {
					data, err := marshalSummary(map[string]interface{}{"type": event.Type, "object": event.Object})
					if err == nil {
						_, err = writer.Write(append(data, '\n'))
					}
					if err != nil {
						writer.CloseWithError(err)
						return
					}
					continue
				}
				if e := encoder.Encode(map[string]interface{}{"type": event.Type, "object": event.Object}); e != nil {
					writer.CloseWithError(e)
					return
				}
			}
		}
	}()
	return st, nil
}

type Forward struct {
	forwarder *portforward.PortForwarder
	cancel    context.CancelFunc
	port      int
	mu        sync.Mutex
	state     string
	message   string
}

func (f *Forward) Port() int { return f.port }
func (f *Forward) Close() {
	f.cancel()
	f.forwarder.Close()
	f.mu.Lock()
	if f.state != "Failed" {
		f.state = "Stopped"
	}
	f.mu.Unlock()
}
func (f *Forward) State() string { f.mu.Lock(); defer f.mu.Unlock(); return f.state }
func (f *Forward) Error() string { f.mu.Lock(); defer f.mu.Unlock(); return f.message }
func (s *Session) Forward(arguments []byte) (boundResult *Forward, boundError error) {
	defer func() { boundError = bindingError(boundError) }()
	return s.forward(s.ctx, arguments)
}

func (s *Session) ForwardOperation(id string, arguments []byte) (boundResult *Forward, boundError error) {
	defer func() { boundError = bindingError(boundError) }()

	ctx, done := s.operation(id)
	defer done()
	return s.forward(ctx, arguments)
}

func (s *Session) forward(opening context.Context, arguments []byte) (*Forward, error) {
	var r struct {
		Namespace, Pod, Service, UID string
		LocalPort, RemotePort        int
	}
	if e := json.Unmarshal(arguments, &r); e != nil {
		return nil, e
	}
	ctx, cancel := context.WithCancel(s.ctx)
	unlink := context.AfterFunc(opening, cancel)
	defer unlink()
	openingTimer := time.AfterFunc(30*time.Second, cancel)
	defer openingTimer.Stop()
	stage := "verify pod"
	fail := func(e error) (*Forward, error) { cancel(); return nil, fmt.Errorf("Forward %s: %w", stage, e) }
	if opening.Err() != nil {
		return fail(opening.Err())
	}
	if r.Service != "" {
		stage = "resolve service"
		service, e := s.typed.CoreV1().Services(r.Namespace).Get(ctx, r.Service, metav1.GetOptions{})
		if e != nil {
			return fail(e)
		}
		if string(service.UID) != r.UID {
			return fail(errors.New("Service identity changed"))
		}
		if len(service.Spec.Selector) == 0 {
			return fail(errors.New("Service has no pod selector"))
		}
		selector := metav1.FormatLabelSelector(&metav1.LabelSelector{MatchLabels: service.Spec.Selector})
		var servicePort *core.ServicePort
		for i := range service.Spec.Ports {
			p := &service.Spec.Ports[i]
			if int(p.Port) == r.RemotePort && p.Protocol == core.ProtocolTCP {
				servicePort = p
				break
			}
		}
		if servicePort == nil {
			return fail(errors.New("Select a TCP port exposed by this service"))
		}
		pods, e := s.typed.CoreV1().Pods(r.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if e != nil {
			return fail(e)
		}
		for _, p := range pods.Items {
			isReady := false
			for _, c := range p.Status.Conditions {
				if c.Type == core.PodReady && c.Status == core.ConditionTrue {
					isReady = true
				}
			}
			if p.Status.Phase == core.PodRunning && isReady && p.DeletionTimestamp == nil {
				if servicePort.TargetPort.IntVal > 0 {
					r.RemotePort = int(servicePort.TargetPort.IntVal)
				} else {
					resolved := false
					for _, c := range p.Spec.Containers {
						for _, cp := range c.Ports {
							if cp.Name == servicePort.TargetPort.StrVal && cp.Protocol == core.ProtocolTCP {
								r.RemotePort = int(cp.ContainerPort)
								resolved = true
							}
						}
					}
					if !resolved {
						continue
					}
				}
				r.Pod = p.Name
				break
			}
		}
		if r.Pod == "" {
			return fail(errors.New("No ready pod exposes this service target port"))
		}
	} else if e := s.checkPod(ctx, streamRequest{Namespace: r.Namespace, Pod: r.Pod, UID: r.UID}); e != nil {
		return fail(e)
	}
	stage = "validate ports"
	if r.LocalPort < 0 || r.LocalPort > 65535 || r.RemotePort < 1 || r.RemotePort > 65535 {
		return fail(errors.New("Invalid forwarding port"))
	}
	stage = "prepare stream"
	endpoint := s.typed.CoreV1().RESTClient().Post().Namespace(r.Namespace).Resource("pods").Name(r.Pod).SubResource("portforward").URL()
	cfg, endpoint := s.streamRoute(endpoint)
	cfg = streamingConfig(cfg, ctx, nil)
	transport, upgrader, e := spdyTransport(cfg)
	if e != nil {
		return fail(e)
	}
	legacy := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, endpoint)
	ws, e := portforward.NewSPDYOverWebsocketDialer(endpoint, cfg)
	if e != nil {
		return fail(e)
	}
	dialer := portforward.NewFallbackDialer(ws, legacy, httpstreamFallback)
	ready := make(chan struct{})
	forward, e := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"}, []string{fmt.Sprintf("%d:%d", r.LocalPort, r.RemotePort)}, ctx.Done(), ready, io.Discard, io.Discard)
	if e != nil {
		return fail(e)
	}
	stage = "open stream"
	result := make(chan error, 1)
	handle := &Forward{forwarder: forward, cancel: cancel, state: "Starting"}
	go func() {
		err := forward.ForwardPorts()
		handle.mu.Lock()
		if ctx.Err() != nil {
			handle.state = "Stopped"
		} else {
			handle.state = "Failed"
			if err != nil {
				handle.message = err.Error()
			} else {
				handle.message = "Forward connection ended"
			}
		}
		handle.mu.Unlock()
		result <- err
	}()
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()
	select {
	case <-ready:
		ports, e := forward.GetPorts()
		if e != nil {
			return fail(e)
		}
		if len(ports) == 0 {
			return fail(errors.New("Forward did not open a local port"))
		}
		handle.mu.Lock()
		handle.port = int(ports[0].Local)
		if handle.state == "Starting" {
			handle.state = "Listening"
		}
		handle.mu.Unlock()
		return handle, nil
	case e := <-result:
		if e == nil {
			e = errors.New("Forward stopped before opening a local port")
		}
		return fail(e)
	case <-timer.C:
		return fail(errors.New("Timed out opening the port forward"))
	case <-ctx.Done():
		return fail(ctx.Err())
	}
}
