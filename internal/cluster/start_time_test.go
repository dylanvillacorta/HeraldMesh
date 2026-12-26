package cluster

import (
	"net/http"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// C6: se acepta una petición enviada en el mismo milisegundo en que arrancó el proceso y se rechaza
// la del milisegundo anterior.
func TestStartTimeMillisecondResolution_C6(t *testing.T) {
	_, nodes, _ := newTestClusterNodes(t, "n1", "n2")
	n1, n2 := nodes[0], nodes[1]
	base := time.Date(2026, 3, 1, 10, 0, 0, 500*int(time.Millisecond)+900*int(time.Microsecond), time.UTC)
	n2.clock.Set(base)
	cl, err := New(Options{
		NodeID: n2.id, Keyring: n2.kr, PrivateKey: n2.priv, State: n2.cfg, Store: n2.st, Now: n2.clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	restarted := &testNode{id: n2.id, url: n2.url, mux: http.NewServeMux()}
	restarted.mux.Handle("/sync", cl)

	digest := ConfigDigestRequest{Entries: []model.DigestEntry{}}
	same, _ := makeValidEnvelope(t, n1.kr, "n1", "n2", base.Add(50*time.Microsecond), OpConfigDigest, digest)
	resp := postRawEnvelope(t, restarted, same)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("petición del mismo milisegundo: %d", resp.StatusCode)
	}
	before, _ := makeValidEnvelope(t, n1.kr, "n1", "n2", base.Add(-time.Millisecond), OpConfigDigest, digest)
	assertIdentical404(t, "petición anterior al arranque", postRawEnvelope(t, restarted, before))
}
