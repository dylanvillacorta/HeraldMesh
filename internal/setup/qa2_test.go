package setup

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// TestQA2_6_OrphanedSQLiteSidecarsBackedUp: alguien borró heraldmesh.db, pero quedaron -wal y -shm con
// datos de esa base. Si la base nueva se renombra junto a ellos, SQLite le aplica el WAL viejo (S8).
func TestQA2_6_OrphanedSQLiteSidecarsBackedUp(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, store.DBFileName)
	oldClient := "cl_00000000000000000000000000000001"
	leftovers := orphanSidecars(t, dbPath, oldClient)

	if unconf, err := store.DetectUnconfigured(dir); err != nil || !unconf {
		t.Fatalf("preparación: debía detectarse como sin configurar (unconf=%v err=%v)", unconf, err)
	}
	svc, err := New(Options{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.Create(context.Background(), CreateRequest{
		Code: svc.CurrentCode(), Username: "dylan", Password: "super-secret-password-123", NodeID: "n1",
	})
	if err != nil {
		t.Fatalf("Create con restos -wal/-shm falló: %v", err)
	}
	if _, ok := res.Node.State.Snapshot().ClientByID(oldClient); ok {
		t.Error("la base nueva contiene datos del WAL viejo")
	}
	want := len(res.Node.State.Snapshot().AllRecords())
	res.Node.Cluster.Stop()
	if err := res.Node.Store.Close(); err != nil {
		t.Fatal(err)
	}

	for suffix, content := range leftovers {
		baks, err := filepath.Glob(dbPath + suffix + ".*.bak")
		if err != nil || len(baks) != 1 {
			t.Errorf("esperaba un %s apartado con la fecha en el nombre, hay %v (err=%v)", suffix, baks, err)
			continue
		}
		if got, err := os.ReadFile(baks[0]); err != nil || !bytes.Equal(got, content) {
			t.Errorf("el %s apartado no conserva su contenido (err=%v)", suffix, err)
		}
	}

	// La base nueva debe estar sana y completa después de reabrirla, como tras un reinicio.
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(dbPath))
	if err != nil {
		t.Fatal(err)
	}
	var check string
	err = db.QueryRow("PRAGMA integrity_check").Scan(&check)
	_ = db.Close()
	if err != nil || check != "ok" {
		t.Fatalf("integrity_check de la base nueva: %q, %v", check, err)
	}
	kr, err := keyring.LoadFile(filepath.Join(dir, keyring.FileName))
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(store.Options{Path: dbPath, Keyring: kr})
	if err != nil {
		t.Fatalf("reabrir la base nueva: %v", err)
	}
	defer st.Close()
	if recs, err := st.LoadRecords(); err != nil || len(recs) != want {
		t.Fatalf("la base nueva tenía %d registros y al reabrirla hay %d (err=%v)", want, len(recs), err)
	}
}

// orphanSidecars deja junto a dbPath el -wal y el -shm de una base real de HeraldMesh con un cliente
// que solo está en el WAL, y borra la base.
func orphanSidecars(t *testing.T, dbPath, clientID string) map[string][]byte {
	t.Helper()
	key, err := keyring.GenerateClusterKey()
	if err != nil {
		t.Fatal(err)
	}
	kr, err := keyring.New(1, "viejo", key, nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(store.Options{Path: dbPath, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(model.ClientData{Name: "Cliente viejo", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SaveRecords([]model.Record{{
		Kind: model.KindClient, ID: clientID, Version: 1, NodeID: "viejo", UpdatedAt: model.FormatTime(time.Now()),
		Lineage: []model.LineageEntry{{Version: 1, NodeID: "viejo"}}, Data: data,
	}}); err != nil {
		t.Fatal(err)
	}
	// Al cerrar, SQLite vuelca y borra el WAL: se copia con la base abierta, como lo dejaría un corte.
	out := make(map[string][]byte)
	for _, suffix := range []string{"-wal", "-shm"} {
		content, err := os.ReadFile(dbPath + suffix)
		if err != nil || len(content) == 0 {
			t.Fatalf("preparación: %s vacío o ilegible (err=%v)", suffix, err)
		}
		out[suffix] = content
	}
	if !bytes.Contains(out["-wal"], []byte(clientID)) {
		t.Fatal("preparación: el cliente debía estar en el WAL")
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dbPath); err != nil {
		t.Fatal(err)
	}
	for suffix, content := range out {
		if err := os.WriteFile(dbPath+suffix, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return out
}
