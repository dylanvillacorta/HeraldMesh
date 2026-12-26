package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func openAt(t *testing.T, path string, kr *keyring.Keyring) *Store {
	t.Helper()
	st, err := Open(Options{Path: path, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func mustFlush(t *testing.T, st *Store) {
	t.Helper()
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func payloadOf(t *testing.T, st *Store, id string) string {
	t.Helper()
	var enc string
	if err := st.db.QueryRow(`SELECT payload_enc FROM messages WHERE id = ?`, id).Scan(&enc); err != nil {
		t.Fatal(err)
	}
	return enc
}

// S9: una cola grande se escribe por partes, y ni el pico deja un -wal de su tamaño.
func TestLargeQueueIsWrittenInBatches_S9(t *testing.T) {
	path := filepath.Join(t.TempDir(), DBFileName)
	batches := 0
	st, err := Open(Options{Path: path, Keyring: newTestKeyring(t), WriteHook: func() error { batches++; return nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	const count, size = 400, 60_000 // 24 MB
	now := model.FormatTime(time.Now())
	st.mu.Lock() // que el escritor lo encuentre todo de una vez
	for i := range count {
		m := testMessage(fmt.Sprintf("m-%04d", i), "tk_1", now, model.DeliveryPending)
		m.Message = strings.Repeat("x", size)
		st.nextSeq++
		st.dirty[m.ID], st.dirtySeq[m.ID] = m, st.nextSeq
	}
	st.mu.Unlock()
	mustFlush(t, st)
	if want := count * size / maxBatchBytes; batches < want {
		t.Errorf("%d transacciones, se esperaban al menos %d", batches, want)
	}
	if pending, err := st.LoadPendingMessages(); err != nil || len(pending) != count {
		t.Fatalf("se guardaron %d de %d: %v", len(pending), count, err)
	}
	fi, err := os.Stat(path + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() > 12<<20 {
		t.Errorf("el -wal ocupa %d MB", fi.Size()>>20)
	}
}

// S9: el -wal que deja una transacción grande vuelve a su tope con las escrituras siguientes.
func TestWALShrinksAfterPeak_S9(t *testing.T) {
	path := filepath.Join(t.TempDir(), DBFileName)
	st := openAt(t, path, newTestKeyring(t))
	tx, err := st.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`CREATE TABLE peak (x BLOB); INSERT INTO peak VALUES (randomblob(20000000))`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		st.EnqueueMessage(testMessage(fmt.Sprintf("m-%d", i), "tk_1", model.FormatTime(time.Now()), model.DeliveryPending))
		mustFlush(t, st)
	}
	if fi, err := os.Stat(path + "-wal"); err != nil || fi.Size() > 8<<20 {
		t.Errorf("el -wal sigue ocupando %d MB (err=%v)", fi.Size()>>20, err)
	}
}

// S9: un cambio de estado no vuelve a cifrar ni a escribir el contenido. M14: si el guardado no se puede
// leer, el siguiente guardado completo sí lo repone.
func TestStateChangeKeepsPayload_S9_M14(t *testing.T) {
	st := openAt(t, filepath.Join(t.TempDir(), DBFileName), newTestKeyring(t))
	m := testMessage("m-1", "tk_1", model.FormatTime(time.Now()), model.DeliveryPending)
	st.EnqueueMessage(m)
	mustFlush(t, st)
	before := payloadOf(t, st, m.ID)

	m.Owner, m.Turn = "n9", 3
	m.Deliveries[0].Attempts = 5
	st.EnqueueMessage(m)
	mustFlush(t, st)
	if payloadOf(t, st, m.ID) != before {
		t.Error("se volvió a escribir el contenido")
	}
	got, ok, err := st.GetMessage(m.ID)
	if err != nil || !ok || got.Owner != "n9" || got.Turn != 3 || got.Deliveries[0].Attempts != 5 || got.Message != m.Message {
		t.Fatalf("estado guardado: %+v, %v", got, err)
	}

	if _, err := st.db.Exec(`UPDATE messages SET payload_enc = 'roto:AAAA' WHERE id = ?`, m.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := st.LoadPendingMessages(); err != nil {
		t.Fatal(err)
	}
	st.EnqueueMessage(m)
	mustFlush(t, st)
	if got, _, err := st.GetMessage(m.ID); err != nil || got.Message != m.Message {
		t.Fatalf("no se repuso el contenido ilegible: %v", err)
	}
}

// S5 y S9: la purga borra por lotes, no toca lo pendiente y su espacio se reutiliza.
func TestPurgeInBatches_S5_S9(t *testing.T) {
	st := openAt(t, filepath.Join(t.TempDir(), DBFileName), newTestKeyring(t))
	fill := func(prefix string, created time.Time) {
		for i := range 3*purgeBatch + 7 {
			status := model.DeliverySent
			if i%100 == 0 {
				status = model.DeliveryPending
			}
			st.EnqueueMessage(testMessage(fmt.Sprintf("%s-%04d", prefix, i), "tk_1", model.FormatTime(created), status))
		}
		mustFlush(t, st)
	}
	pages := func() (n int) {
		if err := st.db.QueryRow(`PRAGMA page_count`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	now := time.Now()
	fill("viejo", now.AddDate(0, 0, -40))
	size := pages()
	deleted, err := st.PurgeMessages(now.AddDate(0, 0, -30))
	if err != nil || deleted != 3*purgeBatch {
		t.Fatalf("borrados %d, se esperaban %d: %v", deleted, 3*purgeBatch, err)
	}
	if pending, err := st.LoadPendingMessages(); err != nil || len(pending) != 7 {
		t.Fatalf("pendientes tras la purga: %d, %v", len(pending), err)
	}
	fill("nuevo", now)
	if grown := pages(); grown > size+size/10 {
		t.Errorf("la base pasó de %d a %d páginas en vez de reutilizar el espacio", size, grown)
	}
}
