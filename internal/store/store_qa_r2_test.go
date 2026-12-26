package store

import (
	"context"
	"path/filepath"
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
