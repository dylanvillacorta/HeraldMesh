package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func openTestStoreQA(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	kr := newTestKeyring(t)
	st, err := Open(Options{
		Path:    filepath.Join(dir, DBFileName),
		Keyring: kr,
	})
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// M14: EnqueueMessageState nunca sobrescribe el contenido completo en SQLite,
// e IsMessagePersisted refleja correctamente si hay escrituras pendientes.
func TestQA_EnqueueMessageStatePreservesContent_M14(t *testing.T) {
	st := openTestStoreQA(t)
	now := time.Now().UTC()
	nowStr := model.FormatTime(now)
	m := model.Message{
		ID:             "m14-sql",
		TokenID:        "tk_1",
		IdempotencyKey: "k1",
		BodyHash:       model.BodyHash("TituloOriginal", "CuerpoOriginal", "alertas"),
		Title:          "TituloOriginal",
		Message:        "CuerpoOriginal",
		Category:       "alertas",
		CreatedAt:      nowStr,
		ExpiresAt:      model.FormatTime(now.Add(24 * time.Hour)),
		Owner:          "n1",
		Turn:           0,
		Deliveries: []model.Delivery{{
			DestinationID: "ds_1",
			Status:        model.DeliveryPending,
			Attempts:      0,
			NextAt:        nowStr,
			UpdatedAt:     nowStr,
		}},
	}
	st.EnqueueMessage(m)
	if st.IsMessagePersisted(m.ID) {
		t.Fatal("expected message to be dirty before flush")
	}
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if !st.IsMessagePersisted(m.ID) {
		t.Fatal("expected message to be persisted after flush")
	}

	// Actualizar solo estado simulando un resumen (Title/Message/Category vacíos).
	summary := model.Message{
		ID:        m.ID,
		Owner:     "n2",
		Turn:      2,
		ExpiresAt: model.FormatTime(now.Add(48 * time.Hour)),
		Deliveries: []model.Delivery{{
			DestinationID: "ds_1",
			Status:        model.DeliverySent,
			Attempts:      1,
			NextAt:        nowStr,
			UpdatedAt:     model.FormatTime(now.Add(time.Minute)),
		}},
	}
	st.EnqueueMessageState(summary)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush state: %v", err)
	}

	got, ok, err := st.GetMessage(m.ID)
	if err != nil || !ok {
		t.Fatalf("GetMessage: ok=%v err=%v", ok, err)
	}
	if got.Title != "TituloOriginal" || got.Message != "CuerpoOriginal" || got.Category != "alertas" {
		t.Fatalf("EnqueueMessageState borró el contenido: title=%q msg=%q cat=%q", got.Title, got.Message, got.Category)
	}
	if got.Owner != "n2" || got.Turn != 2 || got.Status() != model.MessageSent {
		t.Fatalf("EnqueueMessageState no actualizó el estado: owner=%q turn=%d status=%s", got.Owner, got.Turn, got.Status())
	}
}

// M5: si el mensaje viejo ya no está en memoria y llega uno nuevo con el mismo ID
// tras 24h por EnqueueMessage, upsertMessageTx debe archivar el viejo antes de insertar.
func TestQA_UpsertArchivesAfter24h_M5(t *testing.T) {
	st := openTestStoreQA(t)
	t0 := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(25 * time.Hour)

	oldMsg := model.Message{
		ID:             "m5-disk",
		TokenID:        "tk_1",
		IdempotencyKey: "k-m5",
		BodyHash:       model.BodyHash("Viejo", "CuerpoViejo", ""),
		Title:          "Viejo",
		Message:        "CuerpoViejo",
		CreatedAt:      model.FormatTime(t0),
		ExpiresAt:      model.FormatTime(t0.Add(24 * time.Hour)),
		Owner:          "n1",
		Turn:           0,
		Deliveries: []model.Delivery{{
			DestinationID: "ds_1",
			Status:        model.DeliverySent,
			Attempts:      1,
			NextAt:        model.FormatTime(t0),
			UpdatedAt:     model.FormatTime(t0),
		}},
	}
	st.EnqueueMessage(oldMsg)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush old: %v", err)
	}

	newMsg := oldMsg.Clone()
	newMsg.Title = "Nuevo"
	newMsg.Message = "CuerpoNuevo"
	newMsg.BodyHash = model.BodyHash("Nuevo", "CuerpoNuevo", "")
	newMsg.CreatedAt = model.FormatTime(t1)
	newMsg.ExpiresAt = model.FormatTime(t1.Add(24 * time.Hour))
	newMsg.Deliveries[0].Status = model.DeliveryPending
	st.EnqueueMessage(newMsg)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatalf("Flush new: %v", err)
	}

	archivedID := model.ArchivedMessageID(oldMsg.ID, t0)
	arch, ok, err := st.GetMessage(archivedID)
	if err != nil || !ok {
		t.Fatalf("mensaje viejo no fue archivado bajo %s: ok=%v err=%v", archivedID, ok, err)
	}
	if arch.Title != "Viejo" || arch.Message != "CuerpoViejo" {
		t.Fatalf("contenido archivado incorrecto: %+v", arch)
	}
	cur, ok, err := st.GetMessage(newMsg.ID)
	if err != nil || !ok || cur.Title != "Nuevo" || cur.Status() != model.MessagePending {
		t.Fatalf("mensaje nuevo incorrecto: ok=%v err=%v cur=%+v", ok, err, cur)
	}
}
