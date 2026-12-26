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

// GetMessage devuelve el detalle completo de un mensaje priorizando memoria sobre
// SQLite. Si en memoria solo queda un resumen (M14), toma el contenido de SQLite
// y superpone el estado vivo de memoria.
func (e *Engine) GetMessage(id string) (model.Message, bool, error) {
	e.mu.Lock()
	rec, ok := e.msgs[id]
	if ok && !rec.summary {
		cp := rec.msg.Clone()
		e.mu.Unlock()
		return cp, true, nil
	}
	var live model.Message
	if ok {
		live = rec.msg.Clone()
	}
	e.mu.Unlock()

	if e.store == nil {
		if ok {
			return live, true, nil
		}
		return model.Message{}, false, nil
	}

	dbMsg, found, err := e.store.GetMessage(id)
	if err != nil {
		if ok {
			return live, true, err
		}
		return model.Message{}, false, err
	}
	if !found {
		if ok {
			return live, true, nil
		}
		return model.Message{}, false, nil
	}
	if ok {
		// Superponer el estado vivo (dueño, turno, vencimiento, entregas) sobre el contenido de SQLite.
		dbMsg.Owner = live.Owner
		dbMsg.Turn = live.Turn
		if live.ExpiresAt != "" {
			dbMsg.ExpiresAt = live.ExpiresAt
		}
		dbMsg.Deliveries = live.Deliveries
	}
	return dbMsg, true, nil
}

// ListMessages devuelve una página del historial mezclando SQLite con el estado
// vivo en memoria (contratos.md 2.5). Para cualquier mensaje presente en memoria
// prevalece el estado de memoria, pero el contenido de los resúmenes (M14) se
// toma de SQLite. La paginación y el filtro por estado no pierden ni repiten filas.
func (e *Engine) ListMessages(filter store.MessageFilter) ([]store.MessageListItem, *string, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	snap := e.state.Snapshot()
	tokenClient := make(map[string]string)
	clientOf := func(tokenID string) string {
		cid, ok := tokenClient[tokenID]
		if !ok {
			if tv, found := snap.TokenByID(tokenID); found {
				cid = tv.Data.ClientID
			}
			tokenClient[tokenID] = cid
		}
		return cid
	}

	// Capturar instantánea de memoria (estado vivo + marca summary).
	type memEntry struct {
		item    store.MessageListItem
		summary bool
	}
	memAll := make(map[string]memEntry)
	e.mu.Lock()
	for _, rec := range e.msgs {
		m := rec.msg.Clone()
		memAll[m.ID] = memEntry{
			item: store.MessageListItem{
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
			},
			summary: rec.summary,
		}
	}
	e.mu.Unlock()

	merged := make(map[string]store.MessageListItem)
	var dbNext *string
	if e.store != nil {
		before := filter.Before
		for {
			dbItems, next, err := e.store.ListMessages(store.MessageFilter{
				Status:        filter.Status,
				ClientID:      filter.ClientID,
				DestinationID: filter.DestinationID,
				Category:      filter.Category,
				Before:        before,
				Limit:         limit,
			})
			if err != nil {
				return nil, nil, err
			}
			for _, it := range dbItems {
				if me, inMem := memAll[it.ID]; inMem {
					// El estado en memoria manda; conservar Title y Category de SQLite si es resumen.
					mergedItem := me.item
					if me.summary {
						mergedItem.Title = it.Title
						if mergedItem.Category == "" {
							mergedItem.Category = it.Category
						}
					}
					if filter.Status == "" || mergedItem.Status == filter.Status {
						merged[it.ID] = mergedItem
					}
					continue
				}
				merged[it.ID] = it
			}
			dbNext = next
			if len(merged) >= limit+1 || dbNext == nil {
				break
			}
			before = *dbNext
		}
	}

	// Añadir los elementos de memoria que no estaban en dbItems (o cambiaron de estado).
	for id, me := range memAll {
		if _, already := merged[id]; already {
			continue
		}
		item := me.item
		if filter.Status != "" && item.Status != filter.Status {
			continue
		}
		if filter.Before != "" && !isBeforeCursor(item.CreatedAt, item.ID, filter.Before) {
			continue
		}
		if filter.DestinationID != "" && !hasDestination(item.Deliveries, filter.DestinationID) {
			continue
		}
		if filter.ClientID != "" && clientOf(item.TokenID) != filter.ClientID {
			continue
		}
		if me.summary && e.store != nil {
			if dbMsg, found, err := e.store.GetMessage(id); err == nil && found {
				item.Title = dbMsg.Title
				item.Category = dbMsg.Category
			}
		}
		if filter.Category != "" && item.Category != filter.Category {
			continue
		}
		merged[id] = item
	}

	items := make([]store.MessageListItem, 0, len(merged))
	for _, it := range merged {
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
	} else if dbNext != nil && len(items) == limit {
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
