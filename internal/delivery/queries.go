package delivery

import (
	"context"
	"errors"
	"fmt"
	"slices"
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

// maxHistoryQueries acota las consultas a SQLite de una página. Si el filtro por estado
// descarta más filas (el disco va muy por detrás de la memoria), la página sale más
// corta y su cursor continúa donde se dejó de mirar.
const maxHistoryQueries = 4

// ListMessages devuelve una página del historial mezclando SQLite con el estado
// vivo en memoria (contratos.md 2.5). Para cualquier mensaje presente en memoria
// prevalece el estado de memoria, pero el contenido de los resúmenes (M14) se
// toma de SQLite. El trabajo depende del tamaño de la página, no de cuántos mensajes
// haya en memoria, y la paginación no pierde ni repite filas.
func (e *Engine) ListMessages(filter store.MessageFilter) ([]store.MessageListItem, *string, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	limit = min(limit, 200)

	items, err := e.liveHistory(filter, limit+1)
	if err != nil {
		return nil, nil, err
	}
	seen := make(map[string]bool, len(items))
	for _, it := range items {
		seen[it.ID] = true
	}

	// scanned es la última fila de SQLite que se miró; vacío si no queda ninguna más.
	scanned := ""
	if e.store != nil {
		page := filter
		page.Limit = min(limit+1, 200)
		found := 0
		for range maxHistoryQueries {
			rows, next, err := e.store.ListMessages(page)
			if err != nil {
				return nil, nil, fmt.Errorf("leer el historial: %w", err)
			}
			for _, it := range e.overlayLive(rows, filter.Status) {
				found++
				if !seen[it.ID] {
					seen[it.ID] = true
					items = append(items, it)
				}
			}
			scanned = ""
			if next == nil {
				break
			}
			scanned = *next
			page.Before = scanned
			if found > limit {
				break
			}
		}
	}
	if scanned != "" {
		// Entre lo anterior a esa fila puede haber mensajes que aún no se miraron.
		items = slices.DeleteFunc(items, func(it store.MessageListItem) bool {
			return isBeforeCursor(it.CreatedAt, it.ID, scanned)
		})
	}
	slices.SortFunc(items, func(a, b store.MessageListItem) int {
		return newestFirst(a.CreatedAt, a.ID, b.CreatedAt, b.ID)
	})
	if len(items) > limit {
		items = items[:limit]
		last := items[limit-1]
		scanned = last.CreatedAt + "|" + last.ID
	}
	if scanned == "" {
		return items, nil, nil
	}
	return items, &scanned, nil
}

func newestFirst(createdA, idA, createdB, idB string) int {
	if c := strings.Compare(createdB, createdA); c != 0 {
		return c
	}
	return strings.Compare(idB, idA)
}

// liveHistory devuelve los mensajes más nuevos cuyo estado actual cumple el filtro y
// que quizá SQLite todavía no tiene así, hasta max. Con el candado tomado solo copia
// los elegidos.
func (e *Engine) liveHistory(filter store.MessageFilter, max int) ([]store.MessageListItem, error) {
	snap := e.state.Snapshot()
	clients := make(map[string]string)
	clientOf := func(tokenID string) string {
		cid, ok := clients[tokenID]
		if !ok {
			if tv, found := snap.TokenByID(tokenID); found {
				cid = tv.Data.ClientID
			}
			clients[tokenID] = cid
		}
		return cid
	}
	matches := func(rec *msgRecord) bool {
		m := &rec.msg
		return (filter.Status == "" || string(m.Status()) == filter.Status) &&
			(filter.Before == "" || isBeforeCursor(m.CreatedAt, m.ID, filter.Before)) &&
			(filter.DestinationID == "" || hasDestination(m.Deliveries, filter.DestinationID)) &&
			(filter.Category == "" || rec.summary || m.Category == filter.Category) &&
			(filter.ClientID == "" || clientOf(m.TokenID) == filter.ClientID)
	}
	var picked []*msgRecord
	keepNewest := func(limit int) {
		slices.SortFunc(picked, func(a, b *msgRecord) int {
			return newestFirst(a.msg.CreatedAt, a.msg.ID, b.msg.CreatedAt, b.msg.ID)
		})
		if len(picked) > limit {
			picked = picked[:limit]
		}
	}
	pick := func(rec *msgRecord) {
		if matches(rec) {
			if picked = append(picked, rec); len(picked) >= 4*max {
				keepNewest(max)
			}
		}
	}

	items, summaries := func() (items []store.MessageListItem, summaries []int) {
		e.mu.Lock()
		defer e.mu.Unlock()
		for _, rec := range e.active {
			pick(rec)
		}
		for id, rec := range e.staleSummaries {
			if e.isPersisted(id) {
				delete(e.staleSummaries, id)
				continue
			}
			pick(rec)
		}
		if e.store == nil {
			for _, rec := range e.msgs {
				if rec.summary {
					pick(rec)
				}
			}
		}
		keepNewest(max)
		for i, rec := range picked {
			items = append(items, listItem(&rec.msg))
			if rec.summary && e.store != nil {
				summaries = append(summaries, i)
			}
		}
		return items, summaries
	}()

	// El título y la categoría de un resumen solo están en SQLite (M14).
	for _, i := range summaries {
		m, found, err := e.store.GetMessage(items[i].ID)
		if err != nil {
			return nil, fmt.Errorf("leer el historial: %w", err)
		}
		if found {
			items[i].Title, items[i].Category = m.Title, m.Category
		}
	}
	if filter.Category != "" {
		items = slices.DeleteFunc(items, func(it store.MessageListItem) bool { return it.Category != filter.Category })
	}
	return items, nil
}

// overlayLive sustituye en una página de SQLite el estado de lo que está en memoria y
// quita lo que ya no cumple el filtro por estado.
func (e *Engine) overlayLive(rows []store.MessageListItem, status string) []store.MessageListItem {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := rows[:0]
	for _, row := range rows {
		if rec, ok := e.msgs[row.ID]; ok {
			if rec.msg.CreatedAt != row.CreatedAt {
				// M5: la fila es del mensaje anterior con esa clave, aún sin archivar.
				continue
			}
			live := listItem(&rec.msg)
			if rec.summary {
				live.Title, live.Category = row.Title, row.Category
			}
			row = live
		}
		if status == "" || row.Status == status {
			out = append(out, row)
		}
	}
	return out
}

func listItem(m *model.Message) store.MessageListItem {
	dels := make([]model.Delivery, len(m.Deliveries))
	for i := range m.Deliveries {
		dels[i] = m.Deliveries[i].Clone()
	}
	return store.MessageListItem{
		ID:         m.ID,
		CreatedAt:  m.CreatedAt,
		ExpiresAt:  m.ExpiresAt,
		TokenID:    m.TokenID,
		Category:   m.Category,
		Title:      m.Title,
		Owner:      m.Owner,
		Turn:       m.Turn,
		Status:     string(m.Status()),
		Deliveries: dels,
	}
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
