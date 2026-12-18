package server

import (
	"sync"
	"testing"
)

func TestLiveSnapshotIsolation(t *testing.T) {
	s := &handler{}
	const admin = `{"revision":18446744073709551615,"users":[{}]}`
	const viewer = `{"revision":18446744073709551615}`
	view := s.decodeLive([]byte(admin))
	if view == nil || view != s.decodeLive([]byte(admin)) || string(view.fields["revision"]) != `"18446744073709551615"` {
		t.Fatal("lost exact revision or missed identical view")
	}
	if s.decodeLive([]byte("null")) != nil {
		t.Fatal("invalid response reused a prior view")
	}
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			body := viewer
			if i%2 == 0 {
				body = admin
			}
			_, hasUsers := s.decodeLive([]byte(body)).fields["users"]
			if hasUsers != (body == admin) {
				t.Error("crossed authorized snapshot views")
			}
		})
	}
	wg.Wait()
}
