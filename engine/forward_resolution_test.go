package kubernetes

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestServiceForwardResolutionMatrix(t *testing.T) {
	for _, tc := range []struct {
		name, ports, containers, status, selector, uid string
		handshake                                      bool
	}{
		{"udp-first-numeric", `{"name":"udp","port":53,"protocol":"UDP","targetPort":9999},{"name":"tcp","port":53,"protocol":"TCP","targetPort":8080}`, `{"name":"shell","ports":[]}`, `{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}`, `{"app":"fixture"}`, "original", true},
		{"tcp-first-numeric", `{"name":"tcp","port":53,"protocol":"TCP","targetPort":8080},{"name":"udp","port":53,"protocol":"UDP","targetPort":"udp-only"}`, `{"name":"shell","ports":[]}`, `{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}`, `{"app":"fixture"}`, "original", true},
		{"udp-first-named-multiple-containers", `{"name":"udp","port":53,"protocol":"UDP","targetPort":9999},{"name":"tcp","port":53,"protocol":"TCP","targetPort":"http"}`, `{"name":"udp","ports":[{"name":"http","protocol":"UDP","containerPort":9999}]},{"name":"web","ports":[{"name":"http","protocol":"TCP","containerPort":8080}]}`, `{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}`, `{"app":"fixture"}`, "original", true},
		{"tcp-first-named", `{"name":"tcp","port":53,"protocol":"TCP","targetPort":"http"},{"name":"udp","port":53,"protocol":"UDP","targetPort":9999}`, `{"name":"web","ports":[{"name":"http","protocol":"TCP","containerPort":8080}]}`, `{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}`, `{"app":"fixture"}`, "original", true},
		{"wrong-container-protocol", `{"name":"tcp","port":53,"protocol":"TCP","targetPort":"http"}`, `{"name":"udp","ports":[{"name":"http","protocol":"UDP","containerPort":9999}]}`, `{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}`, `{"app":"fixture"}`, "original", false},
		{"no-tcp-port", `{"name":"udp","port":53,"protocol":"UDP","targetPort":9999}`, `{"name":"shell"}`, `{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}`, `{"app":"fixture"}`, "original", false},
		{"not-ready", `{"name":"tcp","port":53,"protocol":"TCP","targetPort":8080}`, `{"name":"shell"}`, `{"phase":"Running","conditions":[{"type":"Ready","status":"False"}]}`, `{"app":"fixture"}`, "original", false},
		{"pending", `{"name":"tcp","port":53,"protocol":"TCP","targetPort":8080}`, `{"name":"shell"}`, `{"phase":"Pending"}`, `{"app":"fixture"}`, "original", false},
		{"selectorless", `{"name":"tcp","port":53,"protocol":"TCP","targetPort":8080}`, `{"name":"shell"}`, `{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}`, `{}`, "original", false},
		{"replaced-service", `{"name":"tcp","port":53,"protocol":"TCP","targetPort":8080}`, `{"name":"shell"}`, `{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}`, `{"app":"fixture"}`, "replacement", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var handshakes atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if strings.HasSuffix(r.URL.Path, "/portforward") {
					handshakes.Add(1)
					http.Error(w, "fixture handshake reached", 403)
					return
				}
				if strings.Contains(r.URL.Path, "/services/") {
					fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Service","metadata":{"name":"fixture","namespace":"default","uid":%q},"spec":{"selector":%s,"ports":[%s]}}`, tc.uid, tc.selector, tc.ports)
					return
				}
				fmt.Fprintf(w, `{"apiVersion":"v1","kind":"PodList","items":[{"metadata":{"name":"pod","uid":"pod-original"},"spec":{"containers":[%s]},"status":%s}]}`, tc.containers, tc.status)
			}))
			defer server.Close()
			session := sessionFor(t, server, nil)
			defer session.Close()
			request, _ := json.Marshal(map[string]any{"namespace": "default", "service": "fixture", "uid": "original", "remotePort": 53, "localPort": 0})
			handle, err := session.Forward(request)
			if handle != nil {
				handle.Close()
			}
			if (handshakes.Load() > 0) != tc.handshake {
				t.Fatalf("handshake=%d expected=%v error=%v", handshakes.Load(), tc.handshake, err)
			}
			if err == nil {
				t.Fatal("Denied fixture handshake or invalid selection cannot succeed")
			}
		})
	}
}

func TestServiceForwardSkipsReadyPodWithoutNamedTargetPort(t *testing.T) {
	var selected atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/portforward"):
			if strings.Contains(r.URL.Path, "/pods/second/") {
				selected.Add(1)
			}
			http.Error(w, "fixture handshake reached", 403)
		case strings.Contains(r.URL.Path, "/services/"):
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"Service","metadata":{"name":"fixture","namespace":"default","uid":"original"},"spec":{"selector":{"app":"fixture"},"ports":[{"name":"tcp","port":53,"protocol":"TCP","targetPort":"http"}]}}`)
		default:
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"PodList","items":[{"metadata":{"name":"first"},"spec":{"containers":[{"name":"other"}]},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}},{"metadata":{"name":"second"},"spec":{"containers":[{"name":"web","ports":[{"name":"http","protocol":"TCP","containerPort":8080}]}]},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}]}`)
		}
	}))
	defer server.Close()
	session := sessionFor(t, server, nil)
	defer session.Close()
	request := []byte(`{"namespace":"default","service":"fixture","uid":"original","remotePort":53,"localPort":0}`)
	handle, _ := session.Forward(request)
	if handle != nil {
		handle.Close()
	}
	if selected.Load() != 1 {
		t.Fatal("forward did not select the later compatible Ready Pod")
	}
}
