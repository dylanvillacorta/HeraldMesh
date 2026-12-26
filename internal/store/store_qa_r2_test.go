package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// Hallazgo 5 (L4 y L10): el turno al que pertenecen los estados de entrega debe
// sobrevivir un reinicio aunque msg.Turn haya subido por msg_lease.
func TestQA2_DeliveryTurnPersistsAcrossRestart_L4_L10(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, DBFileName)
	kr := newTestKeyring(t)

	st, err := Open(Options{Path: dbPath, Keyring: kr})
	if err != nil {
		t.Fatalf("Open 1: %v", err)
	}

	now := time.Now().UTC()
	nowStr := model.FormatTime(now)
	errTxt := "403"
	m := model.Message{
		ID:             "l4-restart",
		TokenID:        "tk_1",
		IdempotencyKey: "k-l4",
		BodyHash:       model.BodyHash("T", "M", "c"),
		Title:          "T",
		Message:        "M",
		Category:       "c",
		CreatedAt:      nowStr,
		ExpiresAt:      model.FormatTime(now.Add(24 * time.Hour)),
		Owner:          "n1",
		Turn:           0,
		Deliveries: []model.Delivery{{
			DestinationID: "ds_1",
			Status:        model.DeliveryFailed,
			Attempts:      1,
			LastError:     &errTxt,
			NextAt:        nowStr,
			UpdatedAt:     nowStr,
			Turn:          0,
		}},
	}
	st.EnqueueMessage(m)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush 1: %v", err)
	}

	// Simular HandleMsgLease subiendo Turn=1 y Owner=n2 sin cambiar estado (sigue siendo turno 0).
	m.Owner = "n2"
	m.Turn = 1
	st.EnqueueMessageState(m)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush 2: %v", err)
	}
	_ = st.Close()

	// Reiniciar.
	st2, err := Open(Options{Path: dbPath, Keyring: kr})
	if err != nil {
		t.Fatalf("Open 2: %v", err)
	}
	defer func() { _ = st2.Close() }()

	keys, err := st2.LoadRecentMessageKeys(now.Add(-time.Hour))
	if err != nil {
		t.Fatalf("LoadRecentMessageKeys: %v", err)
	}
	if len(keys) != 1 {
		t.Fatalf("expected 1 key, got %d", len(keys))
	}
	if keys[0].Turn != 1 {
		t.Fatalf("expected msg Turn=1, got %d", keys[0].Turn)
	}
	if len(keys[0].Deliveries) != 1 || keys[0].Deliveries[0].Turn != 0 {
		t.Fatalf("expected delivery Turn=0 after lease+restart, got %+v", keys[0].Deliveries)
	}
}

// Hallazgo 9 (M5): lo pendiente del mensaje archivado debe quedar fallido con
// motivo caducado en SQLite para que un reinicio no lo vuelva a enviar.
func TestQA2_ArchiveMarksPendingAsExpired_M5(t *testing.T) {
	st := openTestStoreQA(t)
	now := time.Now().UTC()
	oldTime := now.Add(-25 * time.Hour)
	oldStr := model.FormatTime(oldTime)
	nowStr := model.FormatTime(now)

	oldMsg := model.Message{
		ID:             "m5-old",
		TokenID:        "tk_1",
		IdempotencyKey: "k-m5",
		BodyHash:       model.BodyHash("Old", "body", "c"),
		Title:          "Old",
		Message:        "body",
		Category:       "c",
		CreatedAt:      oldStr,
		ExpiresAt:      model.FormatTime(oldTime.Add(24 * time.Hour)),
		Owner:          "n1",
		Turn:           0,
		Deliveries: []model.Delivery{
			{DestinationID: "ds_1", Status: model.DeliveryPending, NextAt: oldStr, UpdatedAt: oldStr},
			{DestinationID: "ds_2", Status: model.DeliverySent, NextAt: oldStr, UpdatedAt: oldStr},
		},
	}
	st.EnqueueMessage(oldMsg)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush old: %v", err)
	}

	archivedID := model.ArchivedMessageID(oldMsg.ID, oldTime)
	newMsg := oldMsg
	newMsg.Title = "New"
	newMsg.CreatedAt = nowStr
	newMsg.ExpiresAt = model.FormatTime(now.Add(24 * time.Hour))
	newMsg.Deliveries = []model.Delivery{
		{DestinationID: "ds_1", Status: model.DeliveryPending, NextAt: nowStr, UpdatedAt: nowStr},
	}
	st.EnqueueArchiveAndReplace(oldMsg.ID, archivedID, newMsg)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush archive: %v", err)
	}

	arch, found, err := st.GetMessage(archivedID)
	if err != nil || !found {
		t.Fatalf("GetMessage(archived): found=%v err=%v", found, err)
	}
	for _, d := range arch.Deliveries {
		switch d.DestinationID {
		case "ds_1":
			if d.Status != model.DeliveryFailed || d.LastError == nil || *d.LastError != "caducado" {
				t.Fatalf("ds_1 del archivado debe quedar failed/caducado, got %+v", d)
			}
		case "ds_2":
			if d.Status != model.DeliverySent {
				t.Fatalf("ds_2 ya enviado debe seguir sent, got %+v", d)
			}
		}
	}

	pending, err := st.LoadPendingMessages()
	if err != nil {
		t.Fatalf("LoadPendingMessages: %v", err)
	}
	for _, pm := range pending {
		if pm.ID == archivedID {
			t.Fatalf("el mensaje archivado %s no debe aparecer en LoadPendingMessages", archivedID)
		}
	}
}

// S4, L4 y L10: una base anterior a la columna del turno se migra sin perder nada, y en
// modo de solo lectura (S3) se lee igual aunque no se pueda migrar.
func TestQA2_MigrationAddsDeliveryTurn_S4_L10(t *testing.T) {
	for _, readOnly := range []bool{false, true} {
		dbPath := filepath.Join(t.TempDir(), DBFileName)
		kr := newTestKeyring(t)
		payload, err := kr.Encrypt("m-v1", []byte(`{"title":"T","message":"M","category":"c"}`))
		if err != nil {
			t.Fatal(err)
		}
		db, err := sql.Open("sqlite", sqliteDSN(dbPath, false))
		if err != nil {
			t.Fatal(err)
		}
		nowStr := model.FormatTime(time.Now())
		expires := model.FormatTime(time.Now().Add(24 * time.Hour))
		for _, q := range []struct {
			sql  string
			args []any
		}{
			{`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TEXT NOT NULL DEFAULT '')`, nil},
			{migrations[0].sql, nil},
			{`INSERT INTO schema_migrations (version, name) VALUES (1, 'inicial')`, nil},
			{`INSERT INTO messages (id, token_id, idempotency_key, body_hash, payload_enc, category, owner, turn, created_at, expires_at) VALUES ('m-v1', 'tk_1', 'k', 'h', ?, 'c', 'n1', 3, ?, ?)`, []any{payload, nowStr, expires}},
			{`INSERT INTO deliveries (message_id, destination_id, status, next_at, updated_at) VALUES ('m-v1', 'ds_1', 'pending', ?, ?)`, []any{nowStr, nowStr}},
		} {
			if _, err := db.Exec(q.sql, q.args...); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}

		st, err := Open(Options{Path: dbPath, Keyring: kr, ReadOnly: readOnly})
		if err != nil {
			t.Fatalf("abrir base v1 (solo lectura %v): %v", readOnly, err)
		}
		pending, err := st.LoadPendingMessages()
		if err != nil || len(pending) != 1 {
			t.Fatalf("solo lectura %v: %d pendientes, err=%v", readOnly, len(pending), err)
		}
		m := pending[0]
		if m.Message != "M" || m.Turn != 3 || len(m.Deliveries) != 1 || m.Deliveries[0].Turn != 3 {
			t.Fatalf("solo lectura %v: mensaje leído %+v", readOnly, m)
		}
		want := LatestSchemaVersion
		if readOnly {
			want = 1
		}
		if got, err := schemaVersion(st.db); err != nil || got != want {
			t.Fatalf("solo lectura %v: esquema v%d, se esperaba v%d (err=%v)", readOnly, got, want, err)
		}
		_ = st.Close()
	}
}

// M5: al archivar un mensaje del que quedaba un cambio de estado sin escribir, ese cambio
// es del archivado, no del nuevo que hereda su ID.
func TestQA2_ArchiveKeepsUnwrittenStateApart_M5(t *testing.T) {
	var blocked atomic.Bool
	st, err := Open(Options{
		Path: filepath.Join(t.TempDir(), DBFileName), Keyring: newTestKeyring(t),
		WriteHook: func() error {
			if blocked.Load() {
				return errors.New("disco ocupado")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	created := time.Now().UTC().Add(-25 * time.Hour)
	old := testMessage("m-state", "tk_1", model.FormatTime(created), model.DeliveryPending)
	st.EnqueueMessage(old)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	blocked.Store(true)
	sent := old.Clone()
	sent.Deliveries[0].Status = model.DeliverySent
	st.EnqueueMessageState(sent)

	fresh := testMessage("m-state", "tk_1", model.FormatTime(time.Now()), model.DeliveryPending)
	fresh.Message = "nuevo"
	archivedID := model.ArchivedMessageID(old.ID, created)
	st.EnqueueArchiveAndReplace(old.ID, archivedID, fresh)
	blocked.Store(false)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	arch, found, err := st.GetMessage(archivedID)
	if err != nil || !found || arch.Status() != model.MessageSent {
		t.Fatalf("archivado: found=%v err=%v %+v", found, err, arch.Deliveries)
	}
	got, found, err := st.GetMessage(fresh.ID)
	if err != nil || !found || got.Message != "nuevo" || got.Status() != model.MessagePending {
		t.Fatalf("nuevo: found=%v err=%v %+v", found, err, got)
	}
}

// L10 y M5: en disco, un destino enviado no vuelve atrás, pero el mensaje nuevo que
// reutiliza la clave empieza de cero. Un archivado repetido no atasca la escritura.
func TestQA2_SentIsFinalOnDiskAndArchiveRepeats_L10_M5(t *testing.T) {
	st := openTestStoreQA(t)
	flush := func() {
		t.Helper()
		if err := st.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	created := time.Now().UTC().Add(-25 * time.Hour)
	old := testMessage("m-final", "tk_1", model.FormatTime(created), model.DeliverySent)
	st.EnqueueMessage(old)
	flush()
	late := old.Clone()
	late.Deliveries[0].Status = model.DeliveryFailed
	st.EnqueueMessageState(late)
	flush()
	if m, _, err := st.GetMessage(old.ID); err != nil || m.Status() != model.MessageSent {
		t.Fatalf("L10: el enviado pasó a %s (err=%v)", m.Status(), err)
	}

	archivedID := model.ArchivedMessageID(old.ID, created)
	fresh := testMessage("m-final", "tk_1", model.FormatTime(time.Now()), model.DeliveryPending)
	for round := range 2 {
		st.EnqueueArchiveAndReplace(old.ID, archivedID, fresh)
		flush()
		pending, err := st.LoadPendingMessages()
		if err != nil || len(pending) != 1 || pending[0].ID != fresh.ID {
			t.Fatalf("ronda %d: el mensaje nuevo no quedó pendiente en disco: %+v (err=%v)", round, pending, err)
		}
		if m, found, err := st.GetMessage(archivedID); err != nil || !found || m.Status() != model.MessageSent {
			t.Fatalf("ronda %d: archivado found=%v estado=%s err=%v", round, found, m.Status(), err)
		}
	}
}

// S3: tras un corte quedan -wal y -shm, y SQLite abre sin error una base que no se puede
// escribir. Debe quedar en modo degradado y conservar lo que solo estaba en el -wal.
func TestQA2_ReadOnlyVolumeAfterCrash_S3(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("a root no le afectan los permisos")
	}
	kr := newTestKeyring(t)
	source := filepath.Join(t.TempDir(), DBFileName)
	st, err := Open(Options{Path: source, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	st.EnqueueMessage(testMessage("m-corte", "tk_1", model.FormatTime(time.Now()), model.DeliveryPending))
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Copia con la base en marcha, como la dejaría un corte. Windows tiene bloqueado el
	// -shm: se crea abriendo la copia antes de quitarle la escritura.
	dir := t.TempDir()
	crashed := filepath.Join(dir, DBFileName)
	for _, suf := range []string{"", "-wal"} {
		if err := copyFile(source+suf, crashed+suf); err != nil {
			t.Fatal(err)
		}
	}
	if err := copyFile(source+"-shm", crashed+"-shm"); err != nil {
		if err := os.WriteFile(crashed+"-shm", make([]byte, 32768), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if fi, err := os.Stat(crashed + "-wal"); err != nil || fi.Size() == 0 {
		t.Fatalf("la copia no tiene -wal: %v", err)
	}
	setMode := func(dirMode, fileMode os.FileMode) {
		for _, suf := range []string{"", "-wal", "-shm"} {
			if err := os.Chmod(crashed+suf, fileMode); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Chmod(dir, dirMode); err != nil {
			t.Fatal(err)
		}
	}
	setMode(0o500, 0o400)
	defer setMode(0o700, 0o600)

	ro, err := Open(Options{Path: crashed, Keyring: kr})
	if err != nil {
		t.Fatalf("abrir: %v", err)
	}
	defer func() { _ = ro.Close() }()
	if !ro.IsReadOnly() || ro.DiskStatus().OK || !ro.DiskStatus().ReadOnly {
		t.Fatalf("S3: no quedó en modo degradado: %+v", ro.DiskStatus())
	}
	pending, err := ro.LoadPendingMessages()
	if err != nil || len(pending) != 1 || pending[0].Message != "Contenido secreto" {
		t.Fatalf("S3: se perdió lo que había en el -wal: %+v (err=%v)", pending, err)
	}
	if err := ro.SaveRecords(nil); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("SaveRecords en modo degradado: %v", err)
	}
}

// S3: tras un cierre limpio no hay -wal, y en una carpeta de solo lectura SQLite no puede
// crearlo. También es modo degradado, no un fallo al arrancar.
func TestQA2_ReadOnlyVolumeAfterCleanClose_S3(t *testing.T) {
	if os.Geteuid() == 0 || runtime.GOOS == "windows" {
		t.Skip("hace falta una carpeta en la que no se puedan crear archivos")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, DBFileName)
	kr := newTestKeyring(t)
	st, err := Open(Options{Path: path, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	st.EnqueueMessage(testMessage("m-limpio", "tk_1", model.FormatTime(time.Now()), model.DeliveryPending))
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(os.Chmod(path, 0o400), os.Chmod(dir, 0o500)); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(dir, 0o700) }()

	ro, err := Open(Options{Path: path, Keyring: kr})
	if err != nil {
		t.Fatalf("abrir: %v", err)
	}
	defer func() { _ = ro.Close() }()
	if pending, err := ro.LoadPendingMessages(); err != nil || len(pending) != 1 || !ro.IsReadOnly() {
		t.Fatalf("S3: solo lectura %v, %d pendientes, err=%v", ro.IsReadOnly(), len(pending), err)
	}
}
