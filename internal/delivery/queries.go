package delivery

import (
	"context"
	"errors"
	"sort"
	"strings"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// ErrNotFound indica que el mensaje no existe ni en memoria ni en SQLite.
var ErrNotFound = errors.New("mensaje no encontrado")

// ErrNothingToRetry indica que el mensaje no tiene destinos fallidos (L13).
var ErrNothingToRetry = errors.New("no hay destinos fallidos para reintentar")

// QueueStats devuelve el tamaño actual de la cola en memoria (contratos.md 2.6).
func (e *Engine) QueueStats() QueueStats {
	e.mu.Lock()
	defer e.mu.Unlock()
	return QueueStats{
		Owned:    e.ownedPending,
		Copies:   e.copyPending,
		Capacity: e.cfg.MaxOwned,
	}
}

// GetMessage devuelve el detalle completo de un mensaje priorizando memoria sobre SQLite.
func (e *Engine) GetMessage(id string) (model.Message, bool, error) {
	e.mu.Lock()
	if rec, ok := e.msgs[id]; ok {
		cp := rec.msg.Clone()
		e.mu.Unlock()
		return cp, true, nil
	}
	e.mu.Unlock()

	if e.store == nil {
		return model.Message{}, false, nil
	}
	return e.store.GetMessage(id)
}

// ListMessages devuelve una página del historial mezclando SQLite con el estado
// vivo en memoria (contratos.md 2.5). Para cualquier mensaje presente en memoria,
// prevalece la versión en memoria.
func (e *Engine) ListMessages(filter store.MessageFilter) ([]store.MessageListItem, *string, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	merged := make(map[string]store.MessageListItem)
	if e.store != nil {
		dbItems, _, err := e.store.ListMessages(store.MessageFilter{
			ClientID:      filter.ClientID,
			DestinationID: filter.DestinationID,
			Category:      filter.Category,
			Before:        filter.Before,
			Limit:         limit,
		})
		if err != nil {
			return nil, nil, err
		}
		for _, it := range dbItems {
			merged[it.ID] = it
		}
	}

	// Superponer todo lo que esté en memoria (si cumple filtros).
	snap := e.state.Snapshot()
	var tokenClient map[string]string
	if filter.ClientID != "" {
		tokenClient = make(map[string]string)
	}

	e.mu.Lock()
	for _, rec := range e.msgs {
		m := rec.msg.Clone()
		item := store.MessageListItem{
			ID:         m.ID,
			CreatedAt:  m.CreatedAt,
			ExpiresAt:  m.ExpiresAt,
			TokenID:    m.TokenID,
			Category:   m.Category,
			Title:      m.Title,
			Owner:      m.Owner,
			Turn:       m.Turn,
			Status:     string(m.Status()),
			Deliveries: m.Deliveries,
		}
		if filter.Category != "" && item.Category != filter.Category {
			continue
		}
		if filter.DestinationID != "" && !hasDestination(item.Deliveries, filter.DestinationID) {
			continue
		}
		if filter.ClientID != "" {
			cid, ok := tokenClient[item.TokenID]
			if !ok {
				if tv, found := snap.TokenByID(item.TokenID); found {
					cid = tv.Data.ClientID
				}
				tokenClient[item.TokenID] = cid
			}
			if cid != filter.ClientID {
				continue
			}
		}
		if filter.Before != "" && !isBeforeCursor(item.CreatedAt, item.ID, filter.Before) {
			continue
		}
		merged[item.ID] = item
	}
	e.mu.Unlock()

	items := make([]store.MessageListItem, 0, len(merged))
	for _, it := range merged {
		if filter.Status != "" && it.Status != filter.Status {
			continue
		}
		items = append(items, it)
	}

	sort.Slice(items, func(i, j int) bool {
		if items[i].CreatedAt != items[j].CreatedAt {
			return items[i].CreatedAt > items[j].CreatedAt
		}
		return items[i].ID > items[j].ID
	})

	var next *string
	if len(items) > limit {
		items = items[:limit]
		last := items[len(items)-1]
		cur := last.CreatedAt + "|" + last.ID
		next = &cur
	}
	return items, next, nil
}

func hasDestination(dels []model.Delivery, destID string) bool {
	for _, d := range dels {
		if d.DestinationID == destID {
			return true
		}
	}
	return false
}

func isBeforeCursor(createdAt, id, cursor string) bool {
	beforeTime, beforeID := cursor, ""
	if sep := strings.IndexByte(cursor, '|'); sep > 0 {
		beforeTime = cursor[:sep]
		beforeID = cursor[sep+1:]
	}
	if beforeID != "" {
		return createdAt < beforeTime || (createdAt == beforeTime && id < beforeID)
	}
	return createdAt < beforeTime
}

// TestDestination envía un mensaje fijo en el momento, sin cola ni historial (P8).
func (e *Engine) TestDestination(ctx context.Context, dest model.DestinationData, clientName string) TestResult {
	start := e.now()
	err := e.sender.Send(ctx, channel.Request{
		Destination: dest,
		ClientName:  clientName,
		Title:       "Prueba de HeraldMesh",
		Message:     "Este es un mensaje de prueba enviado desde el panel de HeraldMesh.",
	})
	durMS := e.now().Sub(start).Milliseconds()
	if durMS < 0 {
		durMS = 0
	}
	if err == nil {
		return TestResult{
			OK:         true,
			DurationMS: durMS,
		}
	}
	msg := err.Error()
	kind := string(channel.ErrorTemporary)
	var se *channel.SendError
	if errors.As(err, &se) {
		kind = string(se.Kind)
		msg = se.Message
	}
	return TestResult{
		OK:         false,
		DurationMS: durMS,
		Error:      &msg,
		Kind:       &kind,
	}
}
