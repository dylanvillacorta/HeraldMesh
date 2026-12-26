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

func TestConsumeInviteAtomic(t *testing.T) {
	t.Parallel()
	dbPath := filepath.Join(t.TempDir(), DBFileName)
	kr := newTestKeyring(t)
	st, err := Open(Options{Path: dbPath, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	inv := model.Invite{
		SecretHash: "abc123",
		NodeID:     "n2",
		URL:        "https://n2.example.com",
		ExpiresAt:  model.FormatTime(now.Add(15 * time.Minute)),
	}
	if err := st.SaveInvite(inv); err != nil {
		t.Fatal(err)
	}
	got, ok, err := st.ConsumeInvite("abc123", now)
	if err != nil || !ok || got.NodeID != "n2" || got.URL != "https://n2.example.com" {
		t.Fatalf("ConsumeInvite primer uso falló: ok=%v err=%v got=%+v", ok, err, got)
	}
	if _, ok2, err2 := st.ConsumeInvite("abc123", now); err2 != nil || ok2 {
		t.Fatalf("ConsumeInvite segundo uso debe fallar: ok=%v err=%v", ok2, err2)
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

func TestWriterDirtyLimitAndNoLostUpdate_S1_S2(t *testing.T) {
	// S1, S2: dirty no crece sin límite, conserva siempre el último estado y
	// Flush tras Close no bloquea.
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		entered := make(chan struct{}, 1)
		var blockFirst atomic.Bool
		blockFirst.Store(true)
		kr := newTestKeyring(t)

		st, err := Open(Options{
			Path:          filepath.Join(t.TempDir(), DBFileName),
			Keyring:       kr,
			Now:           time.Now,
			RetryInterval: 5 * time.Second,
			WriteHook: func() error {
				if blockFirst.CompareAndSwap(true, false) {
					entered <- struct{}{}
					<-release
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		// Caso 1: actualizar solo LastError/TriedBy mientras el primer lote escribe no debe perderse.
		m1 := testMessage("m-upd", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(time.Now()), model.DeliveryPending)
		st.EnqueueMessage(m1)
		<-entered
		m2 := m1.Clone()
		errTxt := "timeout en canal"
		m2.Deliveries[0].LastError = &errTxt
		m2.Deliveries[0].TriedBy = []string{"n1", "n2"}
		st.EnqueueMessage(m2)
		close(release)
		if err := st.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
		got, found, err := st.GetMessage("m-upd")
		if err != nil || !found {
			t.Fatalf("GetMessage falló: found=%v err=%v", found, err)
		}
		if got.Deliveries[0].LastError == nil || *got.Deliveries[0].LastError != "timeout en canal" || len(got.Deliveries[0].TriedBy) != 2 {
			t.Fatalf("se perdió el último estado al actualizar solo LastError/TriedBy: %+v", got.Deliveries[0])
		}

		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		// Flush tras Close no debe bloquearse ni con Background().
		done := make(chan error, 1)
		go func() { done <- st.Flush(context.Background()) }()
		synctest.Wait()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("Flush tras Close debía devolver error")
			}
		default:
			t.Fatal("Flush tras Close se bloqueó")
		}
	})
}

func TestListMessagesStatusFilterAndTiePagination_S5(t *testing.T) {
	t.Parallel()
	kr := newTestKeyring(t)
	st, err := Open(Options{Path: filepath.Join(t.TempDir(), DBFileName), Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Insertar 260 mensajes sent más nuevos y 2 failed más antiguos.
	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	sameTS := model.FormatTime(base)
	for i := 0; i < 2; i++ {
		id := "failed-" + string(rune('a'+i))
		st.EnqueueMessage(testMessage(id, "tk_0123456789abcdef0123456789abcdef", sameTS, model.DeliveryFailed))
	}
	sentTS := model.FormatTime(base.Add(time.Minute))
	for i := 0; i < 260; i++ {
		id := "sent-" + string(rune('a'+i%26)) + string(rune('0'+i/26))
		st.EnqueueMessage(testMessage(id, "tk_0123456789abcdef0123456789abcdef", sentTS, model.DeliverySent))
	}
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Filtro status=failed debe encontrar los 2 failed aunque haya 260 sent encima.
	items, _, err := st.ListMessages(MessageFilter{Status: "failed", Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 {
		t.Fatalf("esperaba 2 mensajes failed detrás de 260 sent, obtuve %d", len(items))
	}

	// Paginación estable con fechas repetidas (260 mensajes en sentTS).
	seen := map[string]bool{}
	var cursor string
	for {
		page, next, err := st.ListMessages(MessageFilter{Status: "sent", Before: cursor, Limit: 70})
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range page {
			if seen[it.ID] {
				t.Fatalf("ID duplicado en paginación con fechas repetidas: %s", it.ID)
			}
			seen[it.ID] = true
		}
		if next == nil {
			break
		}
		cursor = *next
	}
	if len(seen) != 260 {
		t.Fatalf("paginación con fechas repetidas perdió mensajes: vistos=%d de 260", len(seen))
	}
}

func TestArchivePendingInDirty_M5(t *testing.T) {
	t.Parallel()
	// M5: si el mensaje viejo aún estaba en dirty (no volcado a SQLite),
	// EnqueueArchiveAndReplace no debe perderlo ni perder sus últimas entregas.
	kr := newTestKeyring(t)
	st, err := Open(Options{
		Path:          filepath.Join(t.TempDir(), DBFileName),
		Keyring:       kr,
		WriteHook:     func() error { return errors.New("disco temporalmente caído") },
		RetryInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	oldMsg := testMessage("m-arch", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(base), model.DeliverySent)
	oldMsg.Message = "mensaje viejo"
	st.EnqueueMessage(oldMsg)

	archID := model.ArchivedMessageID("m-arch", base)
	newMsg := testMessage("m-arch", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(base.Add(25*time.Hour)), model.DeliveryPending)
	newMsg.Message = "mensaje nuevo"
	st.EnqueueArchiveAndReplace("m-arch", archID, newMsg)

	// Recuperar disco y volcar.
	st.mu.Lock()
	st.writeHook = nil
	st.mu.Unlock()
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	gotArch, found, err := st.GetMessage(archID)
	if err != nil || !found || gotArch.Message != "mensaje viejo" {
		t.Fatalf("M5: mensaje viejo en dirty se perdió al archivar: found=%v err=%v msg=%q", found, err, gotArch.Message)
	}
	gotNew, found, err := st.GetMessage("m-arch")
	if err != nil || !found || gotNew.Message != "mensaje nuevo" {
		t.Fatalf("M5: mensaje nuevo no se guardó correctamente: found=%v err=%v msg=%q", found, err, gotNew.Message)
	}
}

func TestCheckConsistencyChecksMessages_S7(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	kr1 := newTestKeyring(t)
	kr2 := newTestKeyring(t)
	dbPath := filepath.Join(dir, DBFileName)
	st, err := Open(Options{Path: dbPath, Keyring: kr1})
	if err != nil {
		t.Fatal(err)
	}
	privEnc, _ := kr2.Encrypt("local", []byte("priv"))
	_ = st.SaveLocal(model.LocalState{NodeID: "n1", PrivateKeyEnc: privEnc, HistoryDays: 30})
	// Mensaje cifrado con kr1 (distinta de kr2).
	st.EnqueueMessage(testMessage("m-bad", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(time.Now()), model.DeliveryPending))
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// S7: CheckConsistency con kr2 debe fallar porque messages.payload_enc no abre.
	if err := CheckConsistency(dir, kr2); !errors.Is(err, ErrInconsistentData) {
		t.Fatalf("S7: CheckConsistency debía detectar payload de mensaje ilegible, obtuve %v", err)
	}
}

func TestReencryptInterruptedEveryStep_N14(t *testing.T) {
	t.Parallel()
	// N14: interrumpir ReencryptAll en cada paso debe revertir la transacción
	// completa y permitir retomarla sin corrupción.
	steps := []string{"local", "destination", "message", "commit"}
	for _, failStep := range steps {
		t.Run(failStep, func(t *testing.T) {
			t.Parallel()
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
			defer st.Close()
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
			st.EnqueueMessage(testMessage("m-1", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(time.Now()), model.DeliveryPending))
			if err := st.Flush(context.Background()); err != nil {
				t.Fatal(err)
			}

			k2, _ := keyring.GenerateClusterKey()
			_, _ = kr.Rotate(2, "n1", k2)
			oldID := kr.PreviousKeyID()

			st.reencryptHook = func(step string) error {
				if step == failStep {
					return errors.New("corte simulado en " + step)
				}
				return nil
			}
			if _, err := st.ReencryptAll(); err == nil {
				t.Fatalf("esperaba error en paso %s", failStep)
			}
			// Tras rollback, ninguna fila debe quedar a medias con la clave nueva.
			var countNew int
			_ = st.db.QueryRow(`SELECT COUNT(*) FROM destinations WHERE secret_enc LIKE ?`, kr.CurrentKeyID()+":%").Scan(&countNew)
			if countNew != 0 {
				t.Fatalf("paso %s: rollback no revirtió destinations", failStep)
			}
			var lEnc string
			_ = st.db.QueryRow(`SELECT private_key_enc FROM local WHERE id = 1`).Scan(&lEnc)
			if !strings.HasPrefix(lEnc, oldID+":") {
				t.Fatalf("paso %s: rollback no revirtió local", failStep)
			}

			// Reanudar sin hook: debe completar las 3 filas.
			st.reencryptHook = nil
			n, err := st.ReencryptAll()
			if err != nil || n != 3 {
				t.Fatalf("paso %s: reanudación falló: n=%d err=%v", failStep, n, err)
			}
			kr.ClearPrevious()
			if _, found, err := st.GetMessage("m-1"); err != nil || !found {
				t.Fatalf("paso %s: mensaje ilegible tras recifrado: found=%v err=%v", failStep, found, err)
			}
		})
	}
}

func TestDirtyCapAndCloseFlushes_S1_S2(t *testing.T) {
	t.Parallel()
	// S1, S2: dirty está acotado (evicta terminados primero, nunca bloquea) y
	// Close vacía lo pendiente cuando el disco está disponible.
	dbPath := filepath.Join(t.TempDir(), DBFileName)
	kr := newTestKeyring(t)
	st, err := Open(Options{
		Path:          dbPath,
		Keyring:       kr,
		MaxDirty:      3,
		RetryInterval: time.Hour,
		WriteHook:     func() error { return errors.New("bloqueado") },
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := model.FormatTime(time.Now())
	st.EnqueueMessage(testMessage("done-1", "tk_0123456789abcdef0123456789abcdef", ts, model.DeliverySent))
	st.EnqueueMessage(testMessage("pend-1", "tk_0123456789abcdef0123456789abcdef", ts, model.DeliveryPending))
	st.EnqueueMessage(testMessage("pend-2", "tk_0123456789abcdef0123456789abcdef", ts, model.DeliveryPending))
	// Al entrar pend-3 debe evictar done-1 para no superar MaxDirty=3.
	st.EnqueueMessage(testMessage("pend-3", "tk_0123456789abcdef0123456789abcdef", ts, model.DeliveryPending))
	// Al entrar pend-4 con todos pendientes, debe descartarse sin bloquear y sin crecer.
	st.EnqueueMessage(testMessage("pend-4", "tk_0123456789abcdef0123456789abcdef", ts, model.DeliveryPending))

	ds := st.DiskStatus()
	if ds.DirtyCount != 3 || ds.DroppedCount != 2 {
		t.Fatalf("esperaba DirtyCount=3 y DroppedCount=2, obtuve %+v", ds)
	}

	// Recuperar el disco y cerrar SIN Flush explícito: Close debe vaciar pend-1..3.
	st.mu.Lock()
	st.writeHook = nil
	st.mu.Unlock()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(Options{Path: dbPath, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	for _, id := range []string{"pend-1", "pend-2", "pend-3"} {
		if _, found, err := st2.GetMessage(id); err != nil || !found {
			t.Fatalf("Close() no vació %s: found=%v err=%v", id, found, err)
		}
	}
}

func TestClockJumpBackwardsDiskErrorLog_S2(t *testing.T) {
	t.Parallel()
	// S2: si el reloj salta hacia atrás, recordDiskError no deja de loguear.
	var logBuf bytes.Buffer
	cur := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	st, err := Open(Options{
		Path:        filepath.Join(t.TempDir(), DBFileName),
		Keyring:     newTestKeyring(t),
		Logger:      slog.New(slog.NewJSONHandler(&logBuf, nil)),
		Now:         func() time.Time { return cur },
		LogInterval: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	st.recordDiskError(errors.New("err 1"))
	cur = cur.Add(-5 * time.Minute)
	st.recordDiskError(errors.New("err 2"))
	if got := strings.Count(logBuf.String(), "\n"); got != 2 {
		t.Fatalf("S2: tras salto hacia atrás del reloj debía volver a loguear, líneas=%d", got)
	}
}

func TestSessionsConflictsInvitesAndSettings_S5_R8(t *testing.T) {
	t.Parallel()
	st, err := Open(Options{Path: filepath.Join(t.TempDir(), DBFileName), Keyring: newTestKeyring(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	if err := st.SaveLocal(model.LocalState{NodeID: "n1", PrivateKeyEnc: "", HistoryDays: 999}); err == nil {
		t.Fatal("S5: SaveLocal debía rechazar history_days=999")
	}
	if err := st.SaveLocal(model.LocalState{NodeID: "n1", PrivateKeyEnc: "", HistoryDays: 30}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveHistoryDays(15); err != nil {
		t.Fatal(err)
	}
	ls, ok, err := st.LoadLocal()
	if err != nil || !ok || ls.HistoryDays != 15 {
		t.Fatalf("SaveHistoryDays no persistió 15: ok=%v ls=%+v err=%v", ok, ls, err)
	}

	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	_ = st.SaveSession(model.Session{IDHash: "s1", AdminID: "ad_1", ExpiresAt: model.FormatTime(now.Add(-time.Minute))})
	_ = st.SaveSession(model.Session{IDHash: "s2", AdminID: "ad_1", ExpiresAt: model.FormatTime(now.Add(time.Hour))})
	if err := st.PurgeExpiredSessions(now); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := st.GetSession("s1"); found {
		t.Fatal("s1 caducada debía purgarse")
	}
	if _, found, _ := st.GetSession("s2"); !found {
		t.Fatal("s2 vigente debía conservarse")
	}
	if err := st.DeleteSession("s2"); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := st.GetSession("s2"); found {
		t.Fatal("s2 borrada no debía existir")
	}

	c := model.Conflict{
		ID: "cf_1", Kind: model.KindClient, RecordID: "cl_1", Name: "C",
		WinnerNode: "n2", WinnerVersion: 2, LoserNode: "n1", LoserVersion: 2,
		Discarded: map[string]any{"name": "A"}, DetectedAt: model.FormatTime(now),
	}
	if err := st.SaveConflict(c); err != nil {
		t.Fatal(err)
	}
	cs, err := st.ListConflicts()
	if err != nil || len(cs) != 1 || cs[0].ID != "cf_1" {
		t.Fatalf("ListConflicts inesperado: len=%d err=%v", len(cs), err)
	}
	if err := st.DeleteConflict("cf_1"); err != nil {
		t.Fatal(err)
	}
	if cs, _ := st.ListConflicts(); len(cs) != 0 {
		t.Fatalf("esperaba 0 conflictos tras borrar, obtuve %d", len(cs))
	}

	_ = st.SaveInvite(model.Invite{SecretHash: "h1", NodeID: "n2", URL: "https://n2.ejemplo.com", ExpiresAt: model.FormatTime(now.Add(15 * time.Minute))})
	if invs, err := st.ListInvites(); err != nil || len(invs) != 1 {
		t.Fatalf("ListInvites inesperado: len=%d err=%v", len(invs), err)
	}
	if err := st.DeleteInvite("n2"); err != nil {
		t.Fatal(err)
	}
	if invs, _ := st.ListInvites(); len(invs) != 0 {
		t.Fatalf("esperaba 0 invitaciones tras borrar, obtuve %d", len(invs))
	}
}

func TestReadOnlyWithUncheckpointedWAL_S3(t *testing.T) {
	t.Parallel()
	// S3 y S7: abrir en solo lectura y CheckConsistency con un archivo -wal no vacío
	// deben ver la configuración y mensajes que solo están en el WAL.
	dir := t.TempDir()
	dbPath := filepath.Join(dir, DBFileName)
	kr := newTestKeyring(t)
	st, err := Open(Options{Path: dbPath, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	privEnc, _ := kr.Encrypt("local", []byte("priv"))
	_ = st.SaveLocal(model.LocalState{NodeID: "n1", PrivateKeyEnc: privEnc, HistoryDays: 30})
	st.EnqueueMessage(testMessage("m-wal", "tk_0123456789abcdef0123456789abcdef", model.FormatTime(time.Now()), model.DeliveryPending))
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	// CheckConsistency con clave equivocada debe detectar el WAL y devolver ErrInconsistentData (S7).
	wrongKR := newTestKeyring(t)
	if err := CheckConsistency(dir, wrongKR); !errors.Is(err, ErrInconsistentData) {
		_ = st.Close()
		t.Fatalf("S7: CheckConsistency con WAL activo no detectó clave incorrecta: %v", err)
	}
	if err := CheckConsistency(dir, kr); err != nil {
		_ = st.Close()
		t.Fatalf("S7: CheckConsistency con clave correcta falló: %v", err)
	}
	// Abrir otra conexión en solo lectura mientras la de escritura mantiene el WAL abierto.
	ro, err := Open(Options{Path: dbPath, Keyring: kr, ReadOnly: true})
	if err != nil {
		_ = st.Close()
		t.Fatalf("Open read-only con WAL activo falló: %v", err)
	}
	got, found, err := ro.GetMessage("m-wal")
	_ = ro.Close()
	_ = st.Close()
	if err != nil || !found || got.Message != "Contenido secreto" {
		t.Fatalf("S3: solo lectura perdió datos del WAL: found=%v err=%v", found, err)
	}
}

func TestSynchronousFullAndLoadPendingSkipsCorrupt(t *testing.T) {
	t.Parallel()
	// (9) PRAGMA synchronous debe ser FULL (2).
	var logBuf bytes.Buffer
	kr1 := newTestKeyring(t)
	kr2 := newTestKeyring(t)
	dbPath := filepath.Join(t.TempDir(), DBFileName)
	st, err := Open(Options{
		Path:    dbPath,
		Keyring: kr1,
		Logger:  slog.New(slog.NewJSONHandler(&logBuf, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	var syncMode int
	if err := st.db.QueryRow(`PRAGMA synchronous`).Scan(&syncMode); err != nil {
		t.Fatal(err)
	}
	if syncMode != 2 {
		t.Fatalf("esperaba PRAGMA synchronous=FULL (2), obtuve %d", syncMode)
	}

	// (8) LoadPendingMessages debe omitir y registrar un mensaje indescifrable sin impedir arrancar.
	ts := model.FormatTime(time.Now())
	st.EnqueueMessage(testMessage("m-ok", "tk_0123456789abcdef0123456789abcdef", ts, model.DeliveryPending))
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	badEnc, _ := kr2.Encrypt("m-corrupt", []byte(`{"title":"","message":"x","category":""}`))
	if _, err := st.db.Exec(`INSERT INTO messages (id, token_id, idempotency_key, body_hash, payload_enc, category, owner, turn, lease_until, created_at, expires_at) VALUES (?, ?, ?, ?, ?, '', 'n1', 0, '', ?, ?)`,
		"m-corrupt", "tk_0123456789abcdef0123456789abcdef", "k-bad", "h", badEnc, ts, ts); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.Exec(`INSERT INTO deliveries (message_id, destination_id, status, attempts, next_at, tried_by, updated_at) VALUES (?, ?, 'pending', 0, '', '[]', ?)`,
		"m-corrupt", "ds_0123456789abcdef0123456789abcdef", ts); err != nil {
		t.Fatal(err)
	}

	pend, err := st.LoadPendingMessages()
	if err != nil {
		t.Fatalf("LoadPendingMessages no debía fallar por un mensaje corrupto: %v", err)
	}
	if len(pend) != 1 || pend[0].ID != "m-ok" {
		t.Fatalf("esperaba solo m-ok, obtuve %+v", pend)
	}
	if !strings.Contains(logBuf.String(), "m-corrupt") {
		t.Fatalf("debía registrar en el log el ID del mensaje omitido: %s", logBuf.String())
	}
}

func TestRemoteRetryAndDiskStatus_R10(t *testing.T) {
	// (4) R10: registros y conflictos remotos fallidos se reintentan cada 5s y se ven en DiskStatus.
	synctest.Test(t, func(t *testing.T) {
		var fail atomic.Bool
		fail.Store(true)
		kr := newTestKeyring(t)
		st, err := Open(Options{
			Path:          filepath.Join(t.TempDir(), DBFileName),
			Keyring:       kr,
			Now:           time.Now,
			RetryInterval: 5 * time.Second,
			WriteHook: func() error {
				if fail.Load() {
					return errors.New("fallo transitorio de disco")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		cid, _ := model.GenerateID(model.KindClient)
		data, _ := model.MarshalData(model.ClientData{Name: "Rem", Enabled: true})
		rec := model.Record{
			Kind: model.KindClient, ID: cid, Version: 1, NodeID: "n2",
			UpdatedAt: model.FormatTime(time.Now()),
			Lineage:   []model.LineageEntry{{Version: 1, NodeID: "n2"}},
			Data:      data,
		}
		// SaveRecords síncrono fallando debe reflejarse en DiskStatus.
		if err := st.SaveRecords([]model.Record{rec}); err == nil {
			t.Fatal("esperaba error en SaveRecords")
		}
		if ds := st.DiskStatus(); ds.OK {
			t.Fatalf("DiskStatus debía mostrar error tras fallo de SaveRecords: %+v", ds)
		}

		// Encolar para reintento (como hace ApplyRemote en R10).
		st.EnqueueRecords([]model.Record{rec})
		st.EnqueueConflict(model.Conflict{
			ID: "cf_r10", Kind: model.KindClient, RecordID: cid, Name: "Rem",
			WinnerNode: "n2", WinnerVersion: 1, LoserNode: "n1", LoserVersion: 1,
			Discarded: map[string]any{"name": "Local"}, DetectedAt: model.FormatTime(time.Now()),
		})
		synctest.Wait()
		if ds := st.DiskStatus(); ds.OK || ds.DirtyCount != 2 {
			t.Fatalf("esperaba DiskStatus no OK y DirtyCount=2, obtuve %+v", ds)
		}

		// Recuperar disco: tras 5s debe persistir registro y conflicto y recuperar DiskStatus.
		fail.Store(false)
		time.Sleep(6 * time.Second)
		synctest.Wait()

		ds := st.DiskStatus()
		if !ds.OK || ds.DirtyCount != 0 {
			t.Fatalf("esperaba recuperación tras reintento R10, obtuve %+v", ds)
		}
		recs, err := st.LoadRecords()
		if err != nil || len(recs) != 1 || recs[0].ID != cid {
			t.Fatalf("registro remoto no persistido tras reintento: len=%d err=%v", len(recs), err)
		}
		cs, err := st.ListConflicts()
		if err != nil || len(cs) != 1 || cs[0].ID != "cf_r10" {
			t.Fatalf("conflicto no persistido tras reintento: len=%d err=%v", len(cs), err)
		}
	})
}

func TestListMessagesAllStatuses_S5(t *testing.T) {
	t.Parallel()
	// Verificar filtro SQL para pending, sent, failed y partial.
	st, err := Open(Options{Path: filepath.Join(t.TempDir(), DBFileName), Keyring: newTestKeyring(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ts := model.FormatTime(time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC))
	st.EnqueueMessage(testMessage("m-p", "tk_0123456789abcdef0123456789abcdef", ts, model.DeliveryPending))
	st.EnqueueMessage(testMessage("m-s", "tk_0123456789abcdef0123456789abcdef", ts, model.DeliverySent))
	st.EnqueueMessage(testMessage("m-f", "tk_0123456789abcdef0123456789abcdef", ts, model.DeliveryFailed))
	part := testMessage("m-part", "tk_0123456789abcdef0123456789abcdef", ts, model.DeliverySent)
	part.Deliveries = append(part.Deliveries, model.Delivery{
		DestinationID: "ds_11111111111111111111111111111111",
		Status:        model.DeliveryFailed,
		TriedBy:       []string{"n1"},
		UpdatedAt:     ts,
	})
	st.EnqueueMessage(part)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	for status, wantID := range map[string]string{"pending": "m-p", "sent": "m-s", "failed": "m-f", "partial": "m-part"} {
		items, _, err := st.ListMessages(MessageFilter{Status: status})
		if err != nil || len(items) != 1 || items[0].ID != wantID {
			t.Fatalf("filtro status=%s esperaba %s, obtuve %+v err=%v", status, wantID, items, err)
		}
	}
}
