package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// SaveRecords guarda uno o varios registros replicados en una sola transacción.
// Los secretos de destinos se cifran con la clave de almacenamiento (C7) y en
// marcas de borrado se eliminan secretos y configuración (R6).
func (s *Store) SaveRecords(records []model.Record) error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	if len(records) == 0 {
		return nil
	}
	s.mu.Lock()
	hook := s.writeHook
	s.mu.Unlock()
	if hook != nil {
		if err := hook(); err != nil {
			s.trackDiskResult(err)
			return err
		}
	}
	tx, err := s.db.Begin()
	if err != nil {
		err = fmt.Errorf("iniciar transacción de registros: %w", err)
		s.trackDiskResult(err)
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := saveRecordsTx(tx, s.keyring(), records); err != nil {
		s.trackDiskResult(err)
		return err
	}
	if err := tx.Commit(); err != nil {
		err = fmt.Errorf("confirmar transacción de registros: %w", err)
		s.trackDiskResult(err)
		return err
	}
	// Limpiar de dirtyRecords cualquier versión que ya no gane a lo recién confirmado.
	s.mu.Lock()
	for _, rec := range records {
		key := rec.Key()
		if queued, ok := s.dirtyRecords[key]; ok && !model.RecordWins(queued, rec) {
			delete(s.dirtyRecords, key)
			delete(s.dirtyRecordSeq, key)
		}
	}
	s.mu.Unlock()
	s.trackDiskResult(nil)
	return nil
}

func saveRecordsTx(tx *sql.Tx, kr *keyring.Keyring, records []model.Record) error {
	for _, rec := range records {
		lineageJSON, err := json.Marshal(rec.Lineage)
		if err != nil {
			return fmt.Errorf("serializar linaje de %s/%s: %w", rec.Kind, rec.ID, err)
		}
		if rec.Lineage == nil {
			lineageJSON = []byte("[]")
		}
		switch rec.Kind {
		case model.KindNode:
			var d model.NodeData
			if err := json.Unmarshal(rec.Data, &d); err != nil {
				return fmt.Errorf("decodificar nodo %s: %w", rec.ID, err)
			}
			_, err = tx.Exec(`
INSERT INTO nodes (id, url, public_key, enabled, version, node_id, updated_at, deleted, lineage)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	url=excluded.url, public_key=excluded.public_key, enabled=excluded.enabled,
	version=excluded.version, node_id=excluded.node_id, updated_at=excluded.updated_at,
	deleted=excluded.deleted, lineage=excluded.lineage`,
				rec.ID, d.URL, d.PublicKey, boolToInt(d.Enabled),
				rec.Version, rec.NodeID, rec.UpdatedAt, boolToInt(rec.Deleted), string(lineageJSON),
			)
			if err != nil {
				return fmt.Errorf("guardar nodo %s: %w", rec.ID, err)
			}
		case model.KindClient:
			var d model.ClientData
			if err := json.Unmarshal(rec.Data, &d); err != nil {
				return fmt.Errorf("decodificar cliente %s: %w", rec.ID, err)
			}
			_, err = tx.Exec(`
INSERT INTO clients (id, name, enabled, version, node_id, updated_at, deleted, lineage)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	name=excluded.name, enabled=excluded.enabled,
	version=excluded.version, node_id=excluded.node_id, updated_at=excluded.updated_at,
	deleted=excluded.deleted, lineage=excluded.lineage`,
				rec.ID, d.Name, boolToInt(d.Enabled),
				rec.Version, rec.NodeID, rec.UpdatedAt, boolToInt(rec.Deleted), string(lineageJSON),
			)
			if err != nil {
				return fmt.Errorf("guardar cliente %s: %w", rec.ID, err)
			}
		case model.KindToken:
			var d model.TokenData
			if err := json.Unmarshal(rec.Data, &d); err != nil {
				return fmt.Errorf("decodificar token %s: %w", rec.ID, err)
			}
			if rec.Deleted {
				d.Hash = ""
				d.Enabled = false
			}
			_, err = tx.Exec(`
INSERT INTO tokens (id, client_id, hash, prefix, rate_limit, enabled, version, node_id, updated_at, deleted, lineage)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	client_id=excluded.client_id, hash=excluded.hash, prefix=excluded.prefix,
	rate_limit=excluded.rate_limit, enabled=excluded.enabled,
	version=excluded.version, node_id=excluded.node_id, updated_at=excluded.updated_at,
	deleted=excluded.deleted, lineage=excluded.lineage`,
				rec.ID, d.ClientID, d.Hash, d.Prefix, d.RateLimit, boolToInt(d.Enabled),
				rec.Version, rec.NodeID, rec.UpdatedAt, boolToInt(rec.Deleted), string(lineageJSON),
			)
			if err != nil {
				return fmt.Errorf("guardar token %s: %w", rec.ID, err)
			}
		case model.KindDestination:
			var d model.DestinationData
			if err := json.Unmarshal(rec.Data, &d); err != nil {
				return fmt.Errorf("decodificar destino %s: %w", rec.ID, err)
			}
			cfgStr := ""
			secretEnc := ""
			enabled := d.Enabled
			if rec.Deleted {
				enabled = false
			} else {
				if len(d.Config) > 0 {
					cfgStr = string(d.Config)
				}
				if d.Secrets.BotToken != "" || d.Secrets.Password != "" {
					if kr == nil {
						return errors.New("no hay llavero disponible para cifrar secretos de destino")
					}
					secRaw, err := json.Marshal(d.Secrets)
					if err != nil {
						return fmt.Errorf("serializar secretos de destino %s: %w", rec.ID, err)
					}
					secretEnc, err = kr.Encrypt(rec.ID, secRaw)
					if err != nil {
						return fmt.Errorf("cifrar secretos de destino %s: %w", rec.ID, err)
					}
				}
			}
			_, err = tx.Exec(`
INSERT INTO destinations (id, name, type, config_json, secret_enc, enabled, version, node_id, updated_at, deleted, lineage)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	name=excluded.name, type=excluded.type, config_json=excluded.config_json,
	secret_enc=excluded.secret_enc, enabled=excluded.enabled,
	version=excluded.version, node_id=excluded.node_id, updated_at=excluded.updated_at,
	deleted=excluded.deleted, lineage=excluded.lineage`,
				rec.ID, d.Name, d.Type, cfgStr, secretEnc, boolToInt(enabled),
				rec.Version, rec.NodeID, rec.UpdatedAt, boolToInt(rec.Deleted), string(lineageJSON),
			)
			if err != nil {
				return fmt.Errorf("guardar destino %s: %w", rec.ID, err)
			}
		case model.KindRoute:
			var d model.RouteData
			if err := json.Unmarshal(rec.Data, &d); err != nil {
				return fmt.Errorf("decodificar ruta %s: %w", rec.ID, err)
			}
			_, err = tx.Exec(`
INSERT INTO routes (id, token_id, category, destination_id, version, node_id, updated_at, deleted, lineage)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	token_id=excluded.token_id, category=excluded.category, destination_id=excluded.destination_id,
	version=excluded.version, node_id=excluded.node_id, updated_at=excluded.updated_at,
	deleted=excluded.deleted, lineage=excluded.lineage`,
				rec.ID, d.TokenID, d.Category, d.DestinationID,
				rec.Version, rec.NodeID, rec.UpdatedAt, boolToInt(rec.Deleted), string(lineageJSON),
			)
			if err != nil {
				return fmt.Errorf("guardar ruta %s: %w", rec.ID, err)
			}
		case model.KindAdmin:
			var d model.AdminData
			if err := json.Unmarshal(rec.Data, &d); err != nil {
				return fmt.Errorf("decodificar administrador %s: %w", rec.ID, err)
			}
			if rec.Deleted {
				d.PasswordHash = ""
			}
			_, err = tx.Exec(`
INSERT INTO admins (id, username, password_hash, version, node_id, updated_at, deleted, lineage)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	username=excluded.username, password_hash=excluded.password_hash,
	version=excluded.version, node_id=excluded.node_id, updated_at=excluded.updated_at,
	deleted=excluded.deleted, lineage=excluded.lineage`,
				rec.ID, d.Username, d.PasswordHash,
				rec.Version, rec.NodeID, rec.UpdatedAt, boolToInt(rec.Deleted), string(lineageJSON),
			)
			if err != nil {
				return fmt.Errorf("guardar administrador %s: %w", rec.ID, err)
			}
		default:
			return fmt.Errorf("tipo de registro desconocido: %q", rec.Kind)
		}
	}
	return nil
}

// LoadRecords carga todos los registros replicados de las 6 tablas, descifrando
// los secretos de destinos con el llavero actual o anterior (C7, N14).
func (s *Store) LoadRecords() ([]model.Record, error) {
	var out []model.Record
	kr := s.keyring()

	// nodes
	if err := s.queryRows(`SELECT id, url, public_key, enabled, version, node_id, updated_at, deleted, lineage FROM nodes`, func(r *sql.Rows) error {
		var id, pubKey, nodeID, updatedAt, lineageJSON string
		var url sql.NullString
		var enabled, deleted int
		var version int64
		if err := r.Scan(&id, &url, &pubKey, &enabled, &version, &nodeID, &updatedAt, &deleted, &lineageJSON); err != nil {
			return err
		}
		var urlPtr *string
		if url.Valid {
			u := url.String
			urlPtr = &u
		}
		data, err := model.MarshalData(model.NodeData{URL: urlPtr, PublicKey: pubKey, Enabled: enabled != 0})
		if err != nil {
			return err
		}
		rec, err := buildRecord(model.KindNode, id, version, nodeID, updatedAt, deleted != 0, lineageJSON, data)
		if err != nil {
			return err
		}
		out = append(out, rec)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("cargar nodos: %w", err)
	}

	// clients
	if err := s.queryRows(`SELECT id, name, enabled, version, node_id, updated_at, deleted, lineage FROM clients`, func(r *sql.Rows) error {
		var id, name, nodeID, updatedAt, lineageJSON string
		var enabled, deleted int
		var version int64
		if err := r.Scan(&id, &name, &enabled, &version, &nodeID, &updatedAt, &deleted, &lineageJSON); err != nil {
			return err
		}
		data, err := model.MarshalData(model.ClientData{Name: name, Enabled: enabled != 0})
		if err != nil {
			return err
		}
		rec, err := buildRecord(model.KindClient, id, version, nodeID, updatedAt, deleted != 0, lineageJSON, data)
		if err != nil {
			return err
		}
		out = append(out, rec)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("cargar clientes: %w", err)
	}

	// tokens
	if err := s.queryRows(`SELECT id, client_id, hash, prefix, rate_limit, enabled, version, node_id, updated_at, deleted, lineage FROM tokens`, func(r *sql.Rows) error {
		var id, clientID, hash, prefix, nodeID, updatedAt, lineageJSON string
		var rateLimit, enabled, deleted int
		var version int64
		if err := r.Scan(&id, &clientID, &hash, &prefix, &rateLimit, &enabled, &version, &nodeID, &updatedAt, &deleted, &lineageJSON); err != nil {
			return err
		}
		data, err := model.MarshalData(model.TokenData{
			ClientID: clientID, Hash: hash, Prefix: prefix, RateLimit: rateLimit, Enabled: enabled != 0,
		})
		if err != nil {
			return err
		}
		rec, err := buildRecord(model.KindToken, id, version, nodeID, updatedAt, deleted != 0, lineageJSON, data)
		if err != nil {
			return err
		}
		out = append(out, rec)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("cargar tokens: %w", err)
	}

	// destinations
	if err := s.queryRows(`SELECT id, name, type, config_json, secret_enc, enabled, version, node_id, updated_at, deleted, lineage FROM destinations`, func(r *sql.Rows) error {
		var id, name, typ, cfgJSON, secretEnc, nodeID, updatedAt, lineageJSON string
		var enabled, deleted int
		var version int64
		if err := r.Scan(&id, &name, &typ, &cfgJSON, &secretEnc, &enabled, &version, &nodeID, &updatedAt, &deleted, &lineageJSON); err != nil {
			return err
		}
		var d model.DestinationData
		d.Name = name
		d.Type = typ
		d.Enabled = enabled != 0
		if deleted == 0 {
			if cfgJSON != "" {
				d.Config = json.RawMessage(cfgJSON)
			}
			if secretEnc != "" {
				if kr == nil {
					return fmt.Errorf("%w: falta llavero para destino %s", ErrInconsistentData, id)
				}
				secRaw, err := kr.Decrypt(id, secretEnc)
				if err != nil {
					return fmt.Errorf("%w: descifrar destino %s: %v", ErrInconsistentData, id, err)
				}
				if err := json.Unmarshal(secRaw, &d.Secrets); err != nil {
					return fmt.Errorf("decodificar secretos de destino %s: %w", id, err)
				}
			}
		}
		data, err := model.MarshalData(d)
		if err != nil {
			return err
		}
		rec, err := buildRecord(model.KindDestination, id, version, nodeID, updatedAt, deleted != 0, lineageJSON, data)
		if err != nil {
			return err
		}
		out = append(out, rec)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("cargar destinos: %w", err)
	}

	// routes
	if err := s.queryRows(`SELECT id, token_id, category, destination_id, version, node_id, updated_at, deleted, lineage FROM routes`, func(r *sql.Rows) error {
		var id, tokenID, category, destID, nodeID, updatedAt, lineageJSON string
		var deleted int
		var version int64
		if err := r.Scan(&id, &tokenID, &category, &destID, &version, &nodeID, &updatedAt, &deleted, &lineageJSON); err != nil {
			return err
		}
		data, err := model.MarshalData(model.RouteData{TokenID: tokenID, Category: category, DestinationID: destID})
		if err != nil {
			return err
		}
		rec, err := buildRecord(model.KindRoute, id, version, nodeID, updatedAt, deleted != 0, lineageJSON, data)
		if err != nil {
			return err
		}
		out = append(out, rec)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("cargar rutas: %w", err)
	}

	// admins
	if err := s.queryRows(`SELECT id, username, password_hash, version, node_id, updated_at, deleted, lineage FROM admins`, func(r *sql.Rows) error {
		var id, username, pwHash, nodeID, updatedAt, lineageJSON string
		var deleted int
		var version int64
		if err := r.Scan(&id, &username, &pwHash, &version, &nodeID, &updatedAt, &deleted, &lineageJSON); err != nil {
			return err
		}
		data, err := model.MarshalData(model.AdminData{Username: username, PasswordHash: pwHash})
		if err != nil {
			return err
		}
		rec, err := buildRecord(model.KindAdmin, id, version, nodeID, updatedAt, deleted != 0, lineageJSON, data)
		if err != nil {
			return err
		}
		out = append(out, rec)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("cargar administradores: %w", err)
	}

	return out, nil
}

func (s *Store) queryRows(query string, fn func(*sql.Rows) error, args ...any) error {
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := fn(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func buildRecord(kind model.Kind, id string, version int64, nodeID, updatedAt string, deleted bool, lineageJSON string, data json.RawMessage) (model.Record, error) {
	var lineage []model.LineageEntry
	if err := json.Unmarshal([]byte(lineageJSON), &lineage); err != nil {
		return model.Record{}, fmt.Errorf("linaje corrupto en %s/%s: %w", kind, id, err)
	}
	if lineage == nil {
		lineage = []model.LineageEntry{}
	}
	return model.Record{
		Kind:      kind,
		ID:        id,
		Version:   version,
		NodeID:    nodeID,
		UpdatedAt: updatedAt,
		Deleted:   deleted,
		Lineage:   lineage,
		Data:      data,
	}, nil
}

// SaveLocal guarda la identidad local del nodo (tabla local).
func (s *Store) SaveLocal(ls model.LocalState) error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	days := ls.HistoryDays
	if days == 0 {
		days = model.DefaultHistoryDays
	} else if err := model.ValidateHistoryDays(days); err != nil {
		return err
	}
	_, err := s.db.Exec(`
INSERT INTO local (id, node_id, private_key_enc, history_days) VALUES (1, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	node_id=excluded.node_id,
	private_key_enc=excluded.private_key_enc,
	history_days=excluded.history_days`,
		ls.NodeID, ls.PrivateKeyEnc, days,
	)
	if err != nil {
		err = fmt.Errorf("guardar tabla local: %w", err)
	}
	s.trackDiskResult(err)
	return err
}

// LoadLocal lee la identidad local del nodo.
func (s *Store) LoadLocal() (model.LocalState, bool, error) {
	var ls model.LocalState
	err := s.db.QueryRow(`SELECT node_id, private_key_enc, history_days FROM local WHERE id = 1`).
		Scan(&ls.NodeID, &ls.PrivateKeyEnc, &ls.HistoryDays)
	if errors.Is(err, sql.ErrNoRows) {
		return model.LocalState{}, false, nil
	}
	if err != nil {
		return model.LocalState{}, false, fmt.Errorf("leer tabla local: %w", err)
	}
	return ls, true, nil
}

// SaveHistoryDays actualiza el ajuste local de retención del historial (S5).
func (s *Store) SaveHistoryDays(days int) error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	if err := model.ValidateHistoryDays(days); err != nil {
		return err
	}
	res, err := s.db.Exec(`UPDATE local SET history_days = ? WHERE id = 1`, days)
	if err != nil {
		err = fmt.Errorf("actualizar history_days: %w", err)
		s.trackDiskResult(err)
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	s.trackDiskResult(nil)
	return nil
}

// SaveInvite guarda una invitación local, anulando invitaciones previas para el mismo nodo (N3).
func (s *Store) SaveInvite(inv model.Invite) error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("iniciar transacción de invitación: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`DELETE FROM invites WHERE node_id = ? AND used_at IS NULL`, inv.NodeID); err != nil {
		return fmt.Errorf("anular invitaciones previas: %w", err)
	}
	if _, err := tx.Exec(`INSERT INTO invites (secret_hash, node_id, url, expires_at, used_at) VALUES (?, ?, ?, ?, ?)`,
		inv.SecretHash, inv.NodeID, inv.URL, inv.ExpiresAt, inv.UsedAt,
	); err != nil {
		return fmt.Errorf("guardar invitación: %w", err)
	}
	if err := tx.Commit(); err != nil {
		s.trackDiskResult(err)
		return err
	}
	s.trackDiskResult(nil)
	return nil
}

// ListInvites lista las invitaciones locales pendientes (no usadas).
func (s *Store) ListInvites() ([]model.Invite, error) {
	out := []model.Invite{}
	err := s.queryRows(`SELECT secret_hash, node_id, url, expires_at, used_at FROM invites WHERE used_at IS NULL ORDER BY expires_at ASC`, func(r *sql.Rows) error {
		var inv model.Invite
		var used sql.NullString
		if err := r.Scan(&inv.SecretHash, &inv.NodeID, &inv.URL, &inv.ExpiresAt, &used); err != nil {
			return err
		}
		if used.Valid {
			u := used.String
			inv.UsedAt = &u
		}
		out = append(out, inv)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("listar invitaciones: %w", err)
	}
	return out, nil
}

// DeleteUnusedInvites borra las invitaciones sin usar (p. ej. al reiniciar, N3).
func (s *Store) DeleteUnusedInvites() error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	_, err := s.db.Exec(`DELETE FROM invites WHERE used_at IS NULL`)
	if err != nil {
		err = fmt.Errorf("borrar invitaciones sin usar: %w", err)
	}
	s.trackDiskResult(err)
	return err
}

// DeleteInvite borra las invitaciones pendientes de un nodo.
func (s *Store) DeleteInvite(nodeID string) error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	_, err := s.db.Exec(`DELETE FROM invites WHERE node_id = ?`, nodeID)
	if err != nil {
		err = fmt.Errorf("borrar invitación: %w", err)
	}
	s.trackDiskResult(err)
	return err
}

// MarkInviteUsed marca una invitación como usada de forma atómica si aún no se
// usó y no ha caducado (N4).
func (s *Store) MarkInviteUsed(secretHash string, now time.Time) (bool, error) {
	_, ok, err := s.ConsumeInvite(secretHash, now)
	return ok, err
}

// ConsumeInvite valida y marca una invitación como usada en una sola transacción
// SQLite si aún no se usó y no ha caducado (N4). Devuelve la invitación consumida.
func (s *Store) ConsumeInvite(secretHash string, now time.Time) (model.Invite, bool, error) {
	if s.IsReadOnly() {
		return model.Invite{}, false, ErrReadOnly
	}
	tx, err := s.db.Begin()
	if err != nil {
		err = fmt.Errorf("iniciar transacción de invitación: %w", err)
		s.trackDiskResult(err)
		return model.Invite{}, false, err
	}
	defer func() { _ = tx.Rollback() }()

	var inv model.Invite
	var used sql.NullString
	err = tx.QueryRow(`SELECT secret_hash, node_id, url, expires_at, used_at FROM invites WHERE secret_hash = ?`, secretHash).
		Scan(&inv.SecretHash, &inv.NodeID, &inv.URL, &inv.ExpiresAt, &used)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Invite{}, false, nil
	}
	if err != nil {
		err = fmt.Errorf("leer invitación: %w", err)
		s.trackDiskResult(err)
		return model.Invite{}, false, err
	}
	if used.Valid {
		return model.Invite{}, false, nil
	}
	nowStr := model.FormatTime(now)
	if inv.ExpiresAt <= nowStr {
		return model.Invite{}, false, nil
	}
	res, err := tx.Exec(`UPDATE invites SET used_at = ? WHERE secret_hash = ? AND used_at IS NULL AND expires_at > ?`,
		nowStr, secretHash, nowStr,
	)
	if err != nil {
		err = fmt.Errorf("marcar invitación usada: %w", err)
		s.trackDiskResult(err)
		return model.Invite{}, false, err
	}
	n, _ := res.RowsAffected()
	if n != 1 {
		return model.Invite{}, false, nil
	}
	if err := tx.Commit(); err != nil {
		err = fmt.Errorf("confirmar uso de invitación: %w", err)
		s.trackDiskResult(err)
		return model.Invite{}, false, err
	}
	inv.UsedAt = &nowStr
	s.trackDiskResult(nil)
	return inv, true, nil
}

// SaveSession guarda una sesión local del panel (P3).
func (s *Store) SaveSession(sess model.Session) error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	_, err := s.db.Exec(`
INSERT INTO sessions (id_hash, admin_id, expires_at) VALUES (?, ?, ?)
ON CONFLICT(id_hash) DO UPDATE SET admin_id=excluded.admin_id, expires_at=excluded.expires_at`,
		sess.IDHash, sess.AdminID, sess.ExpiresAt,
	)
	if err != nil {
		err = fmt.Errorf("guardar sesión: %w", err)
	}
	s.trackDiskResult(err)
	return err
}

// GetSession devuelve una sesión local por su hash.
func (s *Store) GetSession(idHash string) (model.Session, bool, error) {
	var sess model.Session
	err := s.db.QueryRow(`SELECT id_hash, admin_id, expires_at FROM sessions WHERE id_hash = ?`, idHash).
		Scan(&sess.IDHash, &sess.AdminID, &sess.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Session{}, false, nil
	}
	if err != nil {
		return model.Session{}, false, fmt.Errorf("leer sesión: %w", err)
	}
	return sess, true, nil
}

// DeleteSession elimina una sesión local.
func (s *Store) DeleteSession(idHash string) error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	_, err := s.db.Exec(`DELETE FROM sessions WHERE id_hash = ?`, idHash)
	if err != nil {
		err = fmt.Errorf("borrar sesión: %w", err)
	}
	s.trackDiskResult(err)
	return err
}

// PurgeExpiredSessions elimina las sesiones caducadas antes de now.
func (s *Store) PurgeExpiredSessions(now time.Time) error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	_, err := s.db.Exec(`DELETE FROM sessions WHERE expires_at <= ?`, model.FormatTime(now))
	if err != nil {
		err = fmt.Errorf("purgar sesiones caducadas: %w", err)
	}
	s.trackDiskResult(err)
	return err
}

// SaveConflict guarda un conflicto de configuración detectado en fusión (R8).
func (s *Store) SaveConflict(c model.Conflict) error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	s.mu.Lock()
	hook := s.writeHook
	s.mu.Unlock()
	if hook != nil {
		if err := hook(); err != nil {
			s.trackDiskResult(err)
			return err
		}
	}
	tx, err := s.db.Begin()
	if err != nil {
		err = fmt.Errorf("iniciar transacción de conflicto: %w", err)
		s.trackDiskResult(err)
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := saveConflictTx(tx, c); err != nil {
		s.trackDiskResult(err)
		return err
	}
	if err := tx.Commit(); err != nil {
		err = fmt.Errorf("confirmar conflicto: %w", err)
		s.trackDiskResult(err)
		return err
	}
	s.mu.Lock()
	delete(s.dirtyConflicts, c.ID)
	delete(s.dirtyConflictSeq, c.ID)
	s.mu.Unlock()
	s.trackDiskResult(nil)
	return nil
}

func saveConflictTx(tx *sql.Tx, c model.Conflict) error {
	discardedJSON, err := json.Marshal(c.Discarded)
	if err != nil {
		return fmt.Errorf("serializar campos descartados: %w", err)
	}
	_, err = tx.Exec(`
INSERT INTO conflicts (id, kind, record_id, name, winner_node, winner_version, loser_node, loser_version, discarded_json, detected_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	winner_node=excluded.winner_node, winner_version=excluded.winner_version,
	loser_node=excluded.loser_node, loser_version=excluded.loser_version,
	discarded_json=excluded.discarded_json, detected_at=excluded.detected_at`,
		c.ID, string(c.Kind), c.RecordID, c.Name, c.WinnerNode, c.WinnerVersion,
		c.LoserNode, c.LoserVersion, string(discardedJSON), c.DetectedAt,
	)
	if err != nil {
		return fmt.Errorf("guardar conflicto: %w", err)
	}
	return nil
}

// ListConflicts devuelve los conflictos pendientes ordenados del más reciente al más antiguo.
func (s *Store) ListConflicts() ([]model.Conflict, error) {
	out := []model.Conflict{}
	err := s.queryRows(`SELECT id, kind, record_id, name, winner_node, winner_version, loser_node, loser_version, discarded_json, detected_at FROM conflicts ORDER BY detected_at DESC, id DESC`, func(r *sql.Rows) error {
		var c model.Conflict
		var kindStr, discJSON string
		if err := r.Scan(&c.ID, &kindStr, &c.RecordID, &c.Name, &c.WinnerNode, &c.WinnerVersion, &c.LoserNode, &c.LoserVersion, &discJSON, &c.DetectedAt); err != nil {
			return err
		}
		c.Kind = model.Kind(kindStr)
		if err := json.Unmarshal([]byte(discJSON), &c.Discarded); err != nil {
			return fmt.Errorf("discarded_json corrupto en conflicto %s: %w", c.ID, err)
		}
		if c.Discarded == nil {
			c.Discarded = map[string]any{}
		}
		out = append(out, c)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("listar conflictos: %w", err)
	}
	return out, nil
}

// DeleteConflict elimina un conflicto descartado desde el panel.
func (s *Store) DeleteConflict(id string) error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	_, err := s.db.Exec(`DELETE FROM conflicts WHERE id = ?`, id)
	if err != nil {
		err = fmt.Errorf("borrar conflicto: %w", err)
	}
	s.trackDiskResult(err)
	return err
}

// NeedsReencrypt indica si algún secreto, payload o clave privada local no está
// cifrado con la clave actual del llavero (N14).
func (s *Store) NeedsReencrypt() (bool, error) {
	kr := s.keyring()
	if kr == nil {
		return false, nil
	}
	var privEnc string
	err := s.db.QueryRow(`SELECT private_key_enc FROM local WHERE id = 1`).Scan(&privEnc)
	if err == nil {
		if kr.NeedsReencrypt(privEnc) {
			return true, nil
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("comprobar clave privada pendiente de recifrado: %w", err)
	}
	var count int
	prefix := kr.CurrentKeyID() + ":%"
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM destinations WHERE secret_enc != '' AND secret_enc NOT LIKE ?`, prefix).Scan(&count); err != nil {
		return false, fmt.Errorf("comprobar destinos pendientes de recifrado: %w", err)
	}
	if count > 0 {
		return true, nil
	}
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM messages WHERE payload_enc != '' AND payload_enc NOT LIKE ?`, prefix).Scan(&count); err != nil {
		return false, fmt.Errorf("comprobar mensajes pendientes de recifrado: %w", err)
	}
	return count > 0, nil
}

// ReencryptAll vuelve a cifrar en una sola transacción la clave privada local,
// todos los secretos de destinos y todos los payloads de mensajes que no usen
// el key_id actual del llavero (N14). Es idempotente y resumible: si se corta
// antes del commit, la transacción se revierte y al reiniciar puede retomarse.
func (s *Store) ReencryptAll() (int, error) {
	if s.IsReadOnly() {
		return 0, ErrReadOnly
	}
	kr := s.keyring()
	if kr == nil {
		return 0, errors.New("no hay llavero disponible para recifrar")
	}

	tx, err := s.db.Begin()
	if err != nil {
		return 0, fmt.Errorf("iniciar transacción de recifrado: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	updated := 0

	// 1. local.private_key_enc
	var privEnc string
	err = tx.QueryRow(`SELECT private_key_enc FROM local WHERE id = 1`).Scan(&privEnc)
	if err == nil && kr.NeedsReencrypt(privEnc) {
		if s.reencryptHook != nil {
			if err := s.reencryptHook("local"); err != nil {
				return 0, err
			}
		}
		plain, err := kr.Decrypt("local", privEnc)
		if err != nil {
			return 0, fmt.Errorf("descifrar clave privada local para recifrar: %w", err)
		}
		newEnc, err := kr.Encrypt("local", plain)
		if err != nil {
			return 0, fmt.Errorf("recifrar clave privada local: %w", err)
		}
		if _, err := tx.Exec(`UPDATE local SET private_key_enc = ? WHERE id = 1`, newEnc); err != nil {
			return 0, fmt.Errorf("actualizar clave privada local: %w", err)
		}
		updated++
	} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("leer clave privada local: %w", err)
	}

	// 2. destinations.secret_enc
	var dests []encrypted
	rows, err := tx.Query(`SELECT id, secret_enc FROM destinations WHERE secret_enc != ''`)
	if err != nil {
		return 0, fmt.Errorf("leer destinos para recifrar: %w", err)
	}
	for rows.Next() {
		var p encrypted
		if err := rows.Scan(&p.id, &p.enc); err != nil {
			rows.Close()
			return 0, err
		}
		if kr.NeedsReencrypt(p.enc) {
			dests = append(dests, p)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()

	for _, p := range dests {
		if s.reencryptHook != nil {
			if err := s.reencryptHook("destination"); err != nil {
				return 0, err
			}
		}
		plain, err := kr.Decrypt(p.id, p.enc)
		if err != nil {
			return 0, fmt.Errorf("descifrar destino %s para recifrar: %w", p.id, err)
		}
		newEnc, err := kr.Encrypt(p.id, plain)
		if err != nil {
			return 0, fmt.Errorf("recifrar destino %s: %w", p.id, err)
		}
		if _, err := tx.Exec(`UPDATE destinations SET secret_enc = ? WHERE id = ?`, newEnc, p.id); err != nil {
			return 0, fmt.Errorf("actualizar destino %s: %w", p.id, err)
		}
		updated++
	}

	// 3. messages.payload_enc. Por partes: el historial entero no cabe en memoria (S9).
	for last := ""; ; {
		msgs, err := nextPayloads(tx, last)
		if err != nil {
			return 0, fmt.Errorf("leer mensajes para recifrar: %w", err)
		}
		if len(msgs) == 0 {
			break
		}
		last = msgs[len(msgs)-1].id
		for _, p := range msgs {
			if !kr.NeedsReencrypt(p.enc) {
				continue
			}
			if s.reencryptHook != nil {
				if err := s.reencryptHook("message"); err != nil {
					return 0, err
				}
			}
			plain, err := kr.Decrypt(p.id, p.enc)
			if err != nil {
				return 0, fmt.Errorf("descifrar mensaje %s para recifrar: %w", p.id, err)
			}
			newEnc, err := kr.Encrypt(p.id, plain)
			if err != nil {
				return 0, fmt.Errorf("recifrar mensaje %s: %w", p.id, err)
			}
			if _, err := tx.Exec(`UPDATE messages SET payload_enc = ? WHERE id = ?`, newEnc, p.id); err != nil {
				return 0, fmt.Errorf("actualizar mensaje %s: %w", p.id, err)
			}
			updated++
		}
	}

	if s.reencryptHook != nil {
		if err := s.reencryptHook("commit"); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		err = fmt.Errorf("confirmar transacción de recifrado: %w", err)
		s.trackDiskResult(err)
		return 0, err
	}
	s.trackDiskResult(nil)
	return updated, nil
}

// encrypted es un valor cifrado y el ID con el que se cifró.
type encrypted struct{ id, enc string }

// nextPayloads lee los contenidos de los mensajes que siguen a last por ID.
func nextPayloads(tx *sql.Tx, last string) ([]encrypted, error) {
	rows, err := tx.Query(`SELECT id, payload_enc FROM messages WHERE id > ? AND payload_enc != '' ORDER BY id LIMIT 64`, last)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []encrypted
	for rows.Next() {
		var p encrypted
		if err := rows.Scan(&p.id, &p.enc); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}
