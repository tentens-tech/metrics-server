package processor

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAllowQuerySemicolons(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/test", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if got, want := q.Get("a"), "1"; got != want {
			t.Errorf("param a = %q, want %q", got, want)
		}
		if got, want := q.Get("b"), "2"; got != want {
			t.Errorf("param b = %q, want %q", got, want)
		}
		w.WriteHeader(http.StatusOK)
	})
	handler := http.AllowQuerySemicolons(mux)
	req := httptest.NewRequest("GET", "/test?a=1;b=2", nil)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	if status := rr.Result().StatusCode; status != http.StatusOK {
		t.Fatalf("handler status = %d, want %d", status, http.StatusOK)
	}
}
