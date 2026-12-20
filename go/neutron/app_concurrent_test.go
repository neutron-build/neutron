package neutron

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// Handler registers the default routes on first use. Several goroutines asking
// for it at once used to race to register them and panic.
func TestHandlerIsSafeForConcurrentFirstUse(t *testing.T) {
	for round := 0; round < 50; round++ {
		app := New()
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				rec := httptest.NewRecorder()
				app.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
				if rec.Code != http.StatusOK {
					t.Errorf("GET /health = %d, want 200", rec.Code)
				}
			}()
		}
		close(start)
		wg.Wait()
	}
}
