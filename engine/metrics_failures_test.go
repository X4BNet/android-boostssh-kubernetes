package kubernetes

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsFailuresRemainDistinctFromEmptyUsage(t *testing.T) {
	for _, status := range []int{403, 404, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if strings.Contains(r.URL.Path, "metrics.k8s.io") {
					w.WriteHeader(status)
					fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","code":%d,"message":"metrics unavailable"}`, status)
					return
				}
				fmt.Fprint(w, `{"kind":"List","apiVersion":"v1","items":[]}`)
			}))
			defer server.Close()
			s := sessionFor(t, server, nil)
			raw, err := s.Call("overview", "overview", []byte(`{"namespace":"default"}`))
			if err != nil {
				t.Fatal(err)
			}
			var overview map[string]map[string]any
			if err = json.Unmarshal(raw, &overview); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"nodeMetrics", "podMetrics"} {
				if overview[key]["unavailable"] == nil {
					t.Fatalf("%s silently became zero usage: %s", key, raw)
				}
			}
			if overview["pods"]["items"] == nil {
				t.Fatal("Metrics failure hid workloads")
			}
		})
	}
	for _, tc := range []struct {
		name, body string
		status     int
		failed     bool
	}{
		{"empty", `{"status":"success","data":{"resultType":"matrix","result":[]}}`, 200, false},
		{"query-error", `{"status":"error","errorType":"bad_data","error":"fixture-secret-query"}`, 200, true},
		{"malformed", `{`, 200, true}, {"missing-data", `{"status":"success"}`, 200, true},
		{"denied", "fixture-secret-body", 403, true}, {"absent", "", 404, true}, {"unavailable", "", 503, true},
		{"oversize", strings.Repeat("x", 8*1024*1024+1), 200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(tc.status); fmt.Fprint(w, tc.body) }))
			defer server.Close()
			s := sessionFor(t, server, nil)
			_, err := s.Call("query", "prometheus", []byte(`{"namespace":"default","service":"metrics","port":"9090","query":"up"}`))
			if (err != nil) != tc.failed {
				t.Fatalf("Unexpected query result: %v", err)
			}
			if err != nil && strings.Contains(err.Error(), "fixture-secret") {
				t.Fatal("Query failure exposed response contents")
			}
		})
	}
}
