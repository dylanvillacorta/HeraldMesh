package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func newTestKeyring(t *testing.T) *keyring.Keyring {
	t.Helper()
	k, err := keyring.GenerateClusterKey()
	if err != nil {
		t.Fatal(err)
	}
	kr, err := keyring.New(1, "n1", k, nil)
	if err != nil {
		t.Fatal(err)
	}
	return kr
}

func testMessage(id, tokenID, createdAt string, status model.DeliveryStatus) model.Message {
	return model.Message{
		ID:             id,
		TokenID:        tokenID,
		IdempotencyKey: "key-" + id,
		BodyHash:       model.BodyHash("T", "M", "alertas"),
		Title:          "Título",
		Message:        "Contenido secreto",
		Category:       "alertas",
		CreatedAt:      createdAt,
		ExpiresAt:      model.FormatTime(time.Now().Add(24 * time.Hour)),
		Owner:          "n1",
		Turn:           0,
		Deliveries: []model.Delivery{
			{
				DestinationID: "ds_0123456789abcdef0123456789abcdef",
				Status:        status,
				Attempts:      0,
				NextAt:        createdAt,
				TriedBy:       []string{"n1"},
				UpdatedAt:     createdAt,
			},
		},
	}
}

func TestUnconfiguredAndInconsistent_S6_S7(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// S6: /data vacío se detecta como sin configurar.
	unconf, err := DetectUnconfigured(dir)
	if err != nil || !unconf {
		t.Fatalf("esperaba sin configurar, got=%v err=%v", unconf, err)
	}

	kr := newTestKeyring(t)
	dbPath := filepath.Join(dir, DBFileName)
	st, err := Open(Options{Path: dbPath, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	privEnc, err := kr.Encrypt("local", []byte("privkey-bytes"))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SaveLocal(model.LocalState{NodeID: "n1", PrivateKeyEnc: privEnc, HistoryDays: 30}); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	unconf, err = DetectUnconfigured(dir)
	if err != nil || unconf {
		t.Fatalf("esperaba configurado, got=%v err=%v", unconf, err)
	}

	// S7: falta cluster.key o clave incorrecta.
	if err := CheckConsistency(dir, nil); !errors.Is(err, ErrInconsistentData) {
		t.Fatalf("esperaba ErrInconsistentData sin clave, obtuve %v", err)
	}
	wrongKR := newTestKeyring(t)
	if err := CheckConsistency(dir, wrongKR); !errors.Is(err, ErrInconsistentData) {
		t.Fatalf("esperaba ErrInconsistentData con clave equivocada, obtuve %v", err)
	}
	if err := CheckConsistency(dir, kr); err != nil {
		t.Fatalf("CheckConsistency con clave correcta falló: %v", err)
	}
}

func TestFutureSchema_S4(t *testing.T) {
	t.Parallel()
	// S4: una base de una versión futura impide arrancar.
	dbPath := filepath.Join(t.TempDir(), DBFileName)
	kr := newTestKeyring(t)
	st, err := Open(Options{Path: dbPath, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.Exec(`INSERT INTO schema_migrations (version, name) VALUES (99, 'futura')`); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	if _, err := Open(Options{Path: dbPath, Keyring: kr}); !errors.Is(err, ErrFutureSchema) {
		t.Fatalf("esperaba ErrFutureSchema, obtuve %v", err)
	}
}

func TestRecordsEncryptAndLoad_C7(t *testing.T) {
	t.Parallel()
	kr := newTestKeyring(t)
	st, err := Open(Options{Path: filepath.Join(t.TempDir(), DBFileName), Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := model.FormatTime(time.Now())
	destID, _ := model.GenerateID(model.KindDestination)
	cfg, _ := json.Marshal(model.TelegramConfig{ChatID: "-100123"})
	data, _ := model.MarshalData(model.DestinationData{
		Name:    "Guardia",
		Type:    model.DestinationTelegram,
		Enabled: true,
		Config:  cfg,
		Secrets: model.DestinationSecrets{BotToken: "123456:super-secreto"},
	})
	rec := model.Record{
		Kind:      model.KindDestination,
		ID:        destID,
		Version:   1,
		NodeID:    "n1",
		UpdatedAt: now,
		Lineage:   []model.LineageEntry{{Version: 1, NodeID: "n1"}},
		Data:      data,
	}
	if err := st.SaveRecords([]model.Record{rec}); err != nil {
		t.Fatal(err)
	}

	// Confirmar que en SQLite NO está el secreto en texto plano.
	var rawEnc string
	if err := st.db.QueryRow(`SELECT secret_enc FROM destinations WHERE id = ?`, destID).Scan(&rawEnc); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(rawEnc, "super-secreto") || !strings.HasPrefix(rawEnc, kr.CurrentKeyID()+":") {
		t.Fatalf("secret_enc no parece cifrado con C7: %q", rawEnc)
	}

	loaded, err := st.LoadRecords()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded) != 1 {
		t.Fatalf("esperaba 1 registro, obtuve %d", len(loaded))
	}
	var got model.DestinationData
	if err := json.Unmarshal(loaded[0].Data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Secrets.BotToken != "123456:super-secreto" {
		t.Fatalf("secreto descifrado inesperado: %q", got.Secrets.BotToken)
	}
}

func TestWriterFailureRecovery_S1_S2(t *testing.T) {
	// S1, S2: escritura fallando no bloquea, registra una vez por minuto y se recupera.
	synctest.Test(t, func(t *testing.T) {
		var fail atomic.Bool
		fail.Store(true)
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
		kr := newTestKeyring(t)

		st, err := Open(Options{
			Path:          filepath.Join(t.TempDir(), DBFileName),
			Keyring:       kr,
			Logger:        logger,
			Now:           time.Now,
			RetryInterval: 5 * time.Second,
			LogInterval:   time.Minute,
			WriteHook: func() error {
				if fail.Load() {
					return errors.New("disco lleno simulado")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		msg := testMessage("m1", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(time.Now()), model.DeliveryPending)
		st.EnqueueMessage(msg)

		// Esperar primer fallo.
		synctest.Wait()
		ds := st.DiskStatus()
		if ds.OK || ds.DirtyCount != 1 {
			t.Fatalf("esperaba disk error y DirtyCount=1, obtuve %+v", ds)
		}
		linesBefore := strings.Count(logBuf.String(), "\n")
		if linesBefore != 1 {
			t.Fatalf("esperaba 1 línea de log inicial, obtuve %d: %s", linesBefore, logBuf.String())
		}

		// Avanzar 20 segundos: debe reintentar pero no volver a loguear todavía (S2: 1/min).
		time.Sleep(20 * time.Second)
		synctest.Wait()
		if got := strings.Count(logBuf.String(), "\n"); got != 1 {
			t.Fatalf("no debía repetir log antes de 1m, líneas=%d", got)
		}

		// Recuperar el disco: en el siguiente reintento debe escribir todo lo pendiente.
		fail.Store(false)
		time.Sleep(6 * time.Second)
		synctest.Wait()

		ds = st.DiskStatus()
		if !ds.OK || ds.DirtyCount != 0 {
			t.Fatalf("esperaba recuperación del disco y DirtyCount=0, obtuve %+v", ds)
		}
		got, found, err := st.GetMessage("m1")
		if err != nil || !found || got.Message != "Contenido secreto" {
			t.Fatalf("mensaje no persistido tras recuperación: found=%v err=%v msg=%+v", found, err, got)
		}
	})
}

func TestReadOnlyStartup_S3(t *testing.T) {
	t.Parallel()
	// S3: arranque con base en solo lectura permite leer pero bloquea cambios de config.
	dbPath := filepath.Join(t.TempDir(), DBFileName)
	kr := newTestKeyring(t)
	st, err := Open(Options{Path: dbPath, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	msg := testMessage("m-ro", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(time.Now()), model.DeliveryPending)
	st.EnqueueMessage(msg)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	ro, err := Open(Options{Path: dbPath, Keyring: kr, ReadOnly: true})
	if err != nil {
		t.Fatalf("Open read-only falló: %v", err)
	}
	defer ro.Close()
	if !ro.IsReadOnly() {
		t.Fatal("esperaba IsReadOnly() == true")
	}
	pend, err := ro.LoadPendingMessages()
	if err != nil || len(pend) != 1 {
		t.Fatalf("LoadPendingMessages en solo lectura falló: len=%d err=%v", len(pend), err)
	}
	if err := ro.SaveRecords([]model.Record{{Kind: model.KindClient, ID: "cl_0123456789abcdef0123456789abcdef"}}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("SaveRecords en solo lectura debía devolver ErrReadOnly, obtuve %v", err)
	}
}

func TestArchiveAndPurgeAndPagination_M5_S5(t *testing.T) {
	t.Parallel()
	kr := newTestKeyring(t)
	st, err := Open(Options{Path: filepath.Join(t.TempDir(), DBFileName), Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	base := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	mOld := testMessage("m-old", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(base), model.DeliverySent)
	mPend := testMessage("m-pend", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(base), model.DeliveryPending)
	mNew := testMessage("m-new", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(base.Add(48*time.Hour)), model.DeliverySent)
	st.EnqueueMessage(mOld)
	st.EnqueueMessage(mPend)
	st.EnqueueMessage(mNew)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	// M5: archivar m-old con sufijo unix.
	archID := model.ArchivedMessageID("m-old", base)
	if err := st.ArchiveMessage("m-old", archID); err != nil {
		t.Fatalf("ArchiveMessage falló: %v", err)
	}
	if _, found, err := st.GetMessage("m-old"); err != nil || found {
		t.Fatalf("m-old no debía seguir con ID original: found=%v err=%v", found, err)
	}
	if got, found, err := st.GetMessage(archID); err != nil || !found || got.Message != "Contenido secreto" {
		t.Fatalf("mensaje archivado inválido: found=%v err=%v", found, err)
	}

	// Paginación.
	page1, next, err := st.ListMessages(MessageFilter{Limit: 2})
	if err != nil || len(page1) != 2 || next == nil {
		t.Fatalf("page1 inválida: len=%d next=%v err=%v", len(page1), next, err)
	}
	page2, next2, err := st.ListMessages(MessageFilter{Limit: 2, Before: *next})
	if err != nil || len(page2) != 1 || next2 != nil {
		t.Fatalf("page2 inválida: len=%d next=%v err=%v", len(page2), next2, err)
	}

	// S5: purgar solo mensajes terminados antes del corte.
	deleted, err := st.PurgeMessages(base.Add(24 * time.Hour))
	if err != nil || deleted != 1 {
		t.Fatalf("PurgeMessages esperaba 1 borrado, obtuve %d err=%v", deleted, err)
	}
	if _, found, _ := st.GetMessage("m-pend"); !found {
		t.Fatal("S5: no debía purgar un mensaje pendiente")
	}
	if _, found, _ := st.GetMessage("m-new"); !found {
		t.Fatal("S5: no debía purgar un mensaje reciente")
	}
}

func TestReencryptAndCrashResume_N14(t *testing.T) {
	t.Parallel()
	// N14: recifrado en transacción; si se corta a mitad (rollback), se retoma al arrancar.
	dbPath := filepath.Join(t.TempDir(), DBFileName)
	k1, _ := keyring.GenerateClusterKey()
	kr, err := keyring.New(1, "n1", k1, nil)
	if err != nil {
		t.Fatal(err)
	}
	st, err := Open(Options{Path: dbPath, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	privEnc, _ := kr.Encrypt("local", []byte("priv"))
	_ = st.SaveLocal(model.LocalState{NodeID: "n1", PrivateKeyEnc: privEnc, HistoryDays: 30})
	destID, _ := model.GenerateID(model.KindDestination)
	cfg, _ := json.Marshal(model.TelegramConfig{ChatID: "-100"})
	data, _ := model.MarshalData(model.DestinationData{
		Name: "D", Type: model.DestinationTelegram, Enabled: true, Config: cfg,
		Secrets: model.DestinationSecrets{BotToken: "tok"},
	})
	_ = st.SaveRecords([]model.Record{{
		Kind: model.KindDestination, ID: destID, Version: 1, NodeID: "n1",
		UpdatedAt: model.FormatTime(time.Now()), Data: data,
	}})
	st.EnqueueMessage(testMessage("m-reenc", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(time.Now()), model.DeliveryPending))
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Rotar clave a k2.
	k2, _ := keyring.GenerateClusterKey()
	if _, err := kr.Rotate(2, "n1", k2); err != nil {
		t.Fatal(err)
	}

	// Simular un corte a mitad de transacción: actualizar una fila y hacer rollback.
	tx, err := st.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	newPrivEnc, _ := kr.Encrypt("local", []byte("priv"))
	if _, err := tx.Exec(`UPDATE local SET private_key_enc = ? WHERE id = 1`, newPrivEnc); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback()

	needs, err := st.NeedsReencrypt()
	if err != nil || !needs {
		t.Fatalf("tras corte/rollback debía necesitar recifrado: needs=%v err=%v", needs, err)
	}

	// Retomar recifrado completo.
	n, err := st.ReencryptAll()
	if err != nil || n != 3 {
		t.Fatalf("esperaba 3 filas recifradas, obtuve n=%d err=%v", n, err)
	}
	needs, err = st.NeedsReencrypt()
	if err != nil || needs {
		t.Fatalf("tras ReencryptAll no debía necesitar recifrado: needs=%v err=%v", needs, err)
	}

	// Comprobar que tras descartar la clave anterior todo sigue siendo legible.
	kr.ClearPrevious()
	recs, err := st.LoadRecords()
	if err != nil || len(recs) != 1 {
		t.Fatalf("LoadRecords sin clave anterior falló: len=%d err=%v", len(recs), err)
	}
	if _, found, err := st.GetMessage("m-reenc"); err != nil || !found {
		t.Fatalf("GetMessage sin clave anterior falló: found=%v err=%v", found, err)
	}
	var count int
	if err := st.db.QueryRow(`SELECT COUNT(*) FROM destinations WHERE secret_enc LIKE ?`, kr.CurrentKeyID()+":%").Scan(&count); err != nil || count != 1 {
		t.Fatalf("destino no quedó cifrado con key_id actual: count=%d err=%v", count, err)
	}
	// Idempotencia: segunda ejecución no modifica nada.
	n2, err := st.ReencryptAll()
	if err != nil || n2 != 0 {
		t.Fatalf("segunda ejecución debía cambiar 0 filas, obtuve %d err=%v", n2, err)
	}
	_ = st.Close()
}

func TestInviteMarkUsed_N4(t *testing.T) {
	t.Parallel()
	st, err := Open(Options{Path: filepath.Join(t.TempDir(), DBFileName), Keyring: newTestKeyring(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	now := time.Now().UTC()
	inv := model.Invite{
		SecretHash: "hash1",
		NodeID:     "n2",
		URL:        "https://n2.ejemplo.com",
		ExpiresAt:  model.FormatTime(now.Add(15 * time.Minute)),
	}
	if err := st.SaveInvite(inv); err != nil {
		t.Fatal(err)
	}
	ok, err := st.MarkInviteUsed("hash1", now)
	if err != nil || !ok {
		t.Fatalf("primer uso debe triunfar: ok=%v err=%v", ok, err)
	}
	ok, err = st.MarkInviteUsed("hash1", now)
	if err != nil || ok {
		t.Fatalf("segundo uso debe fallar: ok=%v err=%v", ok, err)
	}
	_ = sql.ErrNoRows
}
