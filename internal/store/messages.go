package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// LoadPendingMessages carga todos los mensajes que tengan al menos una entrega
// pendiente, con su payload descifrado (L11).
func (s *Store) LoadPendingMessages() ([]model.Message, error) {
	rows, err := s.db.Query(`
SELECT DISTINCT m.id, m.token_id, m.idempotency_key, m.body_hash, m.payload_enc, m.category,
       m.owner, m.turn, m.lease_until, m.created_at, m.expires_at
FROM messages m
JOIN deliveries d ON d.message_id = m.id
WHERE d.status = 'pending'
ORDER BY m.created_at ASC`)
	if err != nil {
		return nil, fmt.Errorf("cargar mensajes pendientes: %w", err)
	}
	defer rows.Close()

	var msgs []model.Message
	for rows.Next() {
		var m model.Message
		var payloadEnc string
		if err := rows.Scan(&m.ID, &m.TokenID, &m.IdempotencyKey, &m.BodyHash, &payloadEnc,
			&m.Category, &m.Owner, &m.Turn, &m.LeaseUntil, &m.CreatedAt, &m.ExpiresAt); err != nil {
			return nil, fmt.Errorf("leer mensaje pendiente: %w", err)
		}
		p, err := s.decryptPayload(m.ID, payloadEnc)
		if err != nil {
			s.markUnreadable(m.ID)
			s.logger.Error("no se pudo descifrar mensaje pendiente; se omite", "message_id", m.ID, "error", err.Error())
			continue
		}
		m.Title = p.Title
		m.Message = p.Message
		m.Category = p.Category
		msgs = append(msgs, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterar mensajes pendientes: %w", err)
	}

	ids := make([]string, len(msgs))
	for i := range msgs {
		ids[i] = msgs[i].ID
	}
	dels, err := s.loadDeliveries(ids)
	if err != nil {
		return nil, err
	}
	for i := range msgs {
		msgs[i].Deliveries = nonNilDeliveries(dels[msgs[i].ID])
	}
	return msgs, nil
}

// LoadRecentMessageKeys carga las claves y estados de los mensajes creados desde
// since (por ejemplo, últimas 24 horas) para idempotencia tras un reinicio (L11).
func (s *Store) LoadRecentMessageKeys(since time.Time) ([]MessageKeySummary, error) {
	sinceStr := model.FormatTime(since)
	rows, err := s.db.Query(`
SELECT id, token_id, idempotency_key, body_hash, created_at, expires_at, owner, turn
FROM messages
WHERE created_at >= ?
ORDER BY created_at DESC`, sinceStr)
	if err != nil {
		return nil, fmt.Errorf("cargar claves recientes de mensajes: %w", err)
	}
	defer rows.Close()

	var out []MessageKeySummary
	for rows.Next() {
		var k MessageKeySummary
		if err := rows.Scan(&k.ID, &k.TokenID, &k.IdempotencyKey, &k.BodyHash,
			&k.CreatedAt, &k.ExpiresAt, &k.Owner, &k.Turn); err != nil {
			return nil, fmt.Errorf("leer clave reciente: %w", err)
		}
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterar claves recientes: %w", err)
	}

	ids := make([]string, len(out))
	for i := range out {
		ids[i] = out[i].ID
	}
	dels, err := s.loadDeliveries(ids)
	if err != nil {
		return nil, err
	}
	for i := range out {
		out[i].Deliveries = nonNilDeliveries(dels[out[i].ID])
	}
	return out, nil
}

// GetMessage lee un mensaje completo (descifrando su contenido) y sus entregas.
func (s *Store) GetMessage(id string) (model.Message, bool, error) {
	var m model.Message
	var payloadEnc string
	err := s.db.QueryRow(`
SELECT id, token_id, idempotency_key, body_hash, payload_enc, category,
       owner, turn, lease_until, created_at, expires_at
FROM messages WHERE id = ?`, id).Scan(
		&m.ID, &m.TokenID, &m.IdempotencyKey, &m.BodyHash, &payloadEnc,
		&m.Category, &m.Owner, &m.Turn, &m.LeaseUntil, &m.CreatedAt, &m.ExpiresAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Message{}, false, nil
	}
	if err != nil {
		return model.Message{}, false, fmt.Errorf("leer mensaje %s: %w", id, err)
	}
	p, err := s.decryptPayload(m.ID, payloadEnc)
	if err != nil {
		s.markUnreadable(id)
		return model.Message{}, false, fmt.Errorf("descifrar mensaje %s: %w", id, err)
	}
	m.Title = p.Title
	m.Message = p.Message
	m.Category = p.Category

	dels, err := s.loadDeliveries([]string{m.ID})
	if err != nil {
		return model.Message{}, false, err
	}
	m.Deliveries = nonNilDeliveries(dels[m.ID])
	return m, true, nil
}

// loadDeliveries carga de una vez las entregas de varios mensajes, por ID de mensaje y
// ordenadas por destino, para que el número de consultas no crezca con la página.
func (s *Store) loadDeliveries(messageIDs []string) (map[string][]model.Delivery, error) {
	const maxIDs = 500
	out := make(map[string][]model.Delivery, len(messageIDs))
	for ids := range slices.Chunk(messageIDs, maxIDs) {
		args := make([]any, len(ids))
		for i, id := range ids {
			args[i] = id
		}
		err := s.queryRows(`
SELECT message_id, destination_id, status, attempts, next_at, last_error, tried_by, updated_at, `+s.deliveryTurn+`
FROM deliveries WHERE message_id IN (?`+strings.Repeat(`, ?`, len(ids)-1)+`)
ORDER BY message_id, destination_id`, func(r *sql.Rows) error {
			var d model.Delivery
			var messageID, statusStr, triedJSON string
			var lastErr sql.NullString
			if err := r.Scan(&messageID, &d.DestinationID, &statusStr, &d.Attempts, &d.NextAt, &lastErr, &triedJSON, &d.UpdatedAt, &d.Turn); err != nil {
				return err
			}
			d.Status = model.DeliveryStatus(statusStr)
			if lastErr.Valid {
				le := lastErr.String
				d.LastError = &le
			}
			_ = json.Unmarshal([]byte(triedJSON), &d.TriedBy)
			if d.TriedBy == nil {
				d.TriedBy = []string{}
			}
			out[messageID] = append(out[messageID], d)
			return nil
		}, args...)
		if err != nil {
			return nil, fmt.Errorf("cargar entregas de %d mensajes: %w", len(ids), err)
		}
	}
	return out, nil
}

func nonNilDeliveries(in []model.Delivery) []model.Delivery {
	if in == nil {
		return []model.Delivery{}
	}
	return in
}

// ListMessages devuelve una página del historial ordenada del más nuevo al más
// viejo con filtros opcionales (contratos.md 2.5). El cursor next es el ID del
// último mensaje cuando hay más páginas.
func (s *Store) ListMessages(filter MessageFilter) ([]MessageListItem, *string, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	var conds []string
	var args []any

	if filter.ClientID != "" {
		conds = append(conds, `m.token_id IN (SELECT id FROM tokens WHERE client_id = ?)`)
		args = append(args, filter.ClientID)
	}
	if filter.DestinationID != "" {
		conds = append(conds, `EXISTS (SELECT 1 FROM deliveries d2 WHERE d2.message_id = m.id AND d2.destination_id = ?)`)
		args = append(args, filter.DestinationID)
	}
	if filter.Category != "" {
		conds = append(conds, `m.category = ?`)
		args = append(args, filter.Category)
	}
	switch filter.Status {
	case "":
	case string(model.MessagePending):
		conds = append(conds, `(EXISTS (SELECT 1 FROM deliveries ds WHERE ds.message_id = m.id AND ds.status = 'pending') OR NOT EXISTS (SELECT 1 FROM deliveries ds WHERE ds.message_id = m.id))`)
	case string(model.MessageSent):
		conds = append(conds, `(EXISTS (SELECT 1 FROM deliveries ds WHERE ds.message_id = m.id) AND NOT EXISTS (SELECT 1 FROM deliveries ds WHERE ds.message_id = m.id AND ds.status != 'sent'))`)
	case string(model.MessageFailed):
		conds = append(conds, `(EXISTS (SELECT 1 FROM deliveries ds WHERE ds.message_id = m.id) AND NOT EXISTS (SELECT 1 FROM deliveries ds WHERE ds.message_id = m.id AND ds.status != 'failed'))`)
	case string(model.MessagePartial):
		conds = append(conds, `(NOT EXISTS (SELECT 1 FROM deliveries ds WHERE ds.message_id = m.id AND ds.status = 'pending') AND EXISTS (SELECT 1 FROM deliveries ds WHERE ds.message_id = m.id AND ds.status = 'sent') AND EXISTS (SELECT 1 FROM deliveries ds WHERE ds.message_id = m.id AND ds.status = 'failed'))`)
	default:
		return []MessageListItem{}, nil, nil
	}
	if filter.Before != "" {
		// Cursor por created_at|id o solo ID.
		var beforeTime, beforeID string
		if sep := strings.IndexByte(filter.Before, '|'); sep > 0 {
			beforeTime = filter.Before[:sep]
			beforeID = filter.Before[sep+1:]
		} else {
			if err := s.db.QueryRow(`SELECT created_at FROM messages WHERE id = ?`, filter.Before).Scan(&beforeTime); err == nil {
				beforeID = filter.Before
			} else {
				beforeTime = filter.Before
				beforeID = ""
			}
		}
		if beforeID != "" {
			conds = append(conds, `(m.created_at < ? OR (m.created_at = ? AND m.id < ?))`)
			args = append(args, beforeTime, beforeTime, beforeID)
		} else {
			conds = append(conds, `m.created_at < ?`)
			args = append(args, beforeTime)
		}
	}

	query := `SELECT m.id, m.token_id, m.payload_enc, m.category, m.owner, m.turn, m.created_at, m.expires_at FROM messages m`
	if len(conds) > 0 {
		query += ` WHERE ` + strings.Join(conds, ` AND `)
	}
	query += ` ORDER BY m.created_at DESC, m.id DESC LIMIT ?`
	args = append(args, limit+1)

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, nil, fmt.Errorf("listar mensajes: %w", err)
	}
	defer rows.Close()

	items := []MessageListItem{}
	for rows.Next() {
		var it MessageListItem
		var payloadEnc string
		if err := rows.Scan(&it.ID, &it.TokenID, &payloadEnc, &it.Category, &it.Owner, &it.Turn, &it.CreatedAt, &it.ExpiresAt); err != nil {
			return nil, nil, fmt.Errorf("leer fila de historial: %w", err)
		}
		p, err := s.decryptPayload(it.ID, payloadEnc)
		if err != nil {
			return nil, nil, fmt.Errorf("descifrar título de %s: %w", it.ID, err)
		}
		it.Title = p.Title
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterar historial: %w", err)
	}

	var next *string
	if len(items) > limit {
		items = items[:limit]
		last := items[len(items)-1]
		cur := last.CreatedAt + "|" + last.ID
		next = &cur
	}
	ids := make([]string, len(items))
	for i := range items {
		ids[i] = items[i].ID
	}
	dels, err := s.loadDeliveries(ids)
	if err != nil {
		return nil, nil, err
	}
	for i := range items {
		items[i].Deliveries = nonNilDeliveries(dels[items[i].ID])
		m := model.Message{Deliveries: items[i].Deliveries}
		items[i].Status = string(m.Status())
	}
	return items, next, nil
}

// purgeBatch es cuántos mensajes borra la purga en cada transacción.
const purgeBatch = 200

// PurgeMessages elimina los mensajes terminados (sin entregas pendientes) cuya fecha created_at sea
// anterior a cutoff (S5). Borra por lotes: la base tiene una sola conexión, y entre lote y lote pasan
// las escrituras y lecturas que esperan (S1, S9).
func (s *Store) PurgeMessages(cutoff time.Time) (int64, error) {
	if s.IsReadOnly() {
		return 0, ErrReadOnly
	}
	cutoffStr := model.FormatTime(cutoff)
	var total int64
	for {
		res, err := s.db.Exec(`
DELETE FROM messages WHERE id IN (
  SELECT m.id FROM messages m
  WHERE m.created_at < ?
    AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.message_id = m.id AND d.status = 'pending')
  LIMIT ?)`, cutoffStr, purgeBatch)
		if err != nil {
			err = fmt.Errorf("purgar historial: %w", err)
			s.trackDiskResult(err)
			return total, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return total, err
		}
		total += n
		if n < purgeBatch {
			break
		}
		s.mu.Lock()
		closed := s.closed
		s.mu.Unlock()
		if closed {
			break // el apagado no espera a una purga larga: sigue en el próximo arranque (L12)
		}
	}
	s.trackDiskResult(nil)
	return total, nil
}
