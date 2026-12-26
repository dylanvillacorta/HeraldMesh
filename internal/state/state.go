package state

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// ErrNotFound indica que la entidad solicitada no existe o está borrada.
var ErrNotFound = errors.New("registro no encontrado")

// Persistence es la interfaz mínima de almacenamiento que necesita State.
// La implementa *store.Store.
type Persistence interface {
	SaveRecords(records []model.Record) error
	SaveConflict(c model.Conflict) error
}

// LocalChange describe una creación, edición o borrado local de un registro.
type LocalChange struct {
	Kind    model.Kind
	ID      string
	Data    any
	Deleted bool
}

type subscriber struct {
	id uint64
	fn func([]model.Record)
}

// State coordina las mutaciones locales, la fusión de cambios remotos y la
// publicación atómica del Snapshot inmutable (R11).
type State struct {
	selfNodeID string
	store      Persistence
	now        func() time.Time

	snap atomic.Pointer[Snapshot]

	mu      sync.Mutex
	records map[model.RecordKey]model.Record

	subMu  sync.Mutex
	nextID uint64
	subs   []subscriber
}

// New crea un State cargado con initialRecords. store puede ser nil (útil en pruebas).
func New(selfNodeID string, store Persistence, initialRecords []model.Record, now func() time.Time) *State {
	if now == nil {
		now = time.Now
	}
	recs := make(map[model.RecordKey]model.Record, len(initialRecords))
	for _, r := range initialRecords {
		recs[r.Key()] = r.Clone()
	}
	st := &State{
		selfNodeID: selfNodeID,
		store:      store,
		now:        now,
		records:    recs,
	}
	st.snap.Store(buildSnapshot(recs))
	return st
}

// SelfNodeID devuelve el ID del nodo propietario de este estado.
func (s *State) SelfNodeID() string {
	return s.selfNodeID
}

// Snapshot devuelve la copia inmutable vigente de la configuración sin bloqueos (R11).
func (s *State) Snapshot() *Snapshot {
	return s.snap.Load()
}

// Subscribe registra un observador que recibe los registros cambiados tras cada
// edición local confirmada o fusión remota. Devuelve una función para cancelar.
func (s *State) Subscribe(fn func(changed []model.Record)) func() {
	s.subMu.Lock()
	s.nextID++
	id := s.nextID
	s.subs = append(s.subs, subscriber{id: id, fn: fn})
	s.subMu.Unlock()

	return func() {
		s.subMu.Lock()
		defer s.subMu.Unlock()
		for i, sub := range s.subs {
			if sub.id == id {
				s.subs = append(s.subs[:i], s.subs[i+1:]...)
				return
			}
		}
	}
}

func (s *State) notify(changed []model.Record) {
	if len(changed) == 0 {
		return
	}
	s.subMu.Lock()
	subs := make([]subscriber, len(s.subs))
	copy(subs, s.subs)
	s.subMu.Unlock()

	for _, sub := range subs {
		cp := make([]model.Record, len(changed))
		for i, r := range changed {
			cp[i] = r.Clone()
		}
		sub.fn(cp)
	}
}

// Wins decide si incoming gana frente a existing según R4 y R5.
// En clientes, tokens, destinos, rutas y administradores un registro borrado
// gana a uno no borrado aunque tenga versión mayor (R5). En nodos manda solo R4.
func Wins(incoming, existing model.Record) bool {
	return winsMeta(incoming.Kind, incoming.Version, incoming.NodeID, incoming.Deleted,
		existing.Version, existing.NodeID, existing.Deleted)
}

func winsMeta(kind model.Kind, inVer int64, inNode string, inDel bool, exVer int64, exNode string, exDel bool) bool {
	if kind != model.KindNode {
		if inDel && !exDel {
			return true
		}
		if !inDel && exDel {
			return false
		}
	}
	if inVer != exVer {
		return inVer > exVer
	}
	if inNode != exNode {
		return inNode > exNode
	}
	// Empate exacto de (version, node_id): mantener orden total determinista.
	return inDel && !exDel
}

// PutLocal crea, edita o borra un registro localmente (R3, R6, R9).
// Primero escribe en SQLite; si el disco falla, no modifica la memoria.
func (s *State) PutLocal(kind model.Kind, id string, data any, deleted bool) (model.Record, error) {
	recs, err := s.PutBatchLocal([]LocalChange{{Kind: kind, ID: id, Data: data, Deleted: deleted}})
	if err != nil {
		return model.Record{}, err
	}
	return recs[0], nil
}

// PutBatchLocal aplica varios cambios locales en una única transacción de SQLite (R3, R6, R9).
// Si falla la validación o el disco, no cambia ni la memoria ni SQLite.
func (s *State) PutBatchLocal(changes []LocalChange) ([]model.Record, error) {
	if len(changes) == 0 {
		return nil, nil
	}

	s.mu.Lock()
	nowStr := model.FormatTime(s.now())
	toSave := make([]model.Record, 0, len(changes))
	pending := make(map[model.RecordKey]model.Record, len(changes))

	for _, ch := range changes {
		raw, err := model.MarshalData(ch.Data)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		key := model.RecordKey{Kind: ch.Kind, ID: ch.ID}
		var prev model.Record
		var hasPrev bool
		if p, ok := pending[key]; ok {
			prev, hasPrev = p, true
		} else if p, ok := s.records[key]; ok {
			prev, hasPrev = p, true
		}
		var ver int64 = 1
		var lineage []model.LineageEntry
		if hasPrev {
			ver = prev.Version + 1
			lineage = prev.Lineage
		}
		lineage = model.AppendLineage(lineage, model.LineageEntry{Version: ver, NodeID: s.selfNodeID})
		rec := model.Record{
			Kind:      ch.Kind,
			ID:        ch.ID,
			Version:   ver,
			NodeID:    s.selfNodeID,
			UpdatedAt: nowStr,
			Deleted:   ch.Deleted,
			Lineage:   lineage,
			Data:      raw,
		}
		if ch.Deleted {
			rec, err = model.SanitizeTombstone(rec)
			if err != nil {
				s.mu.Unlock()
				return nil, err
			}
		}
		if err := model.ValidateRecordData(rec); err != nil {
			s.mu.Unlock()
			return nil, err
		}
		toSave = append(toSave, rec)
		pending[key] = rec
	}

	// R9: primero SQLite; si falla, no se cambia nada en memoria.
	if s.store != nil {
		if err := s.store.SaveRecords(toSave); err != nil {
			s.mu.Unlock()
			return nil, fmt.Errorf("guardar cambio local: %w", err)
		}
	}

	for _, rec := range toSave {
		s.records[rec.Key()] = rec.Clone()
	}
	s.snap.Store(buildSnapshot(s.records))
	s.mu.Unlock()

	s.notify(toSave)
	return toSave, nil
}

// DeleteClientCascade borra un cliente, sus tokens y las rutas de estos en una
// sola transacción (R7, R9).
func (s *State) DeleteClientCascade(clientID string) ([]model.Record, error) {
	s.mu.Lock()
	snap := s.snap.Load()
	cv, ok := snap.clients[clientID]
	if !ok || cv.Record.Deleted {
		s.mu.Unlock()
		return nil, ErrNotFound
	}
	changes := []LocalChange{{Kind: model.KindClient, ID: clientID, Data: cv.Data, Deleted: true}}
	tokenSet := map[string]struct{}{}
	for _, tv := range snap.tokens {
		if !tv.Record.Deleted && tv.Data.ClientID == clientID {
			tokenSet[tv.Record.ID] = struct{}{}
			changes = append(changes, LocalChange{Kind: model.KindToken, ID: tv.Record.ID, Data: tv.Data, Deleted: true})
		}
	}
	for _, rv := range snap.routes {
		if !rv.Record.Deleted {
			if _, match := tokenSet[rv.Data.TokenID]; match {
				changes = append(changes, LocalChange{Kind: model.KindRoute, ID: rv.Record.ID, Data: rv.Data, Deleted: true})
			}
		}
	}
	s.mu.Unlock()
	return s.PutBatchLocal(changes)
}

// DeleteTokenCascade borra/revoca un token y sus rutas en una sola transacción (R7, R9).
func (s *State) DeleteTokenCascade(tokenID string) ([]model.Record, error) {
	s.mu.Lock()
	snap := s.snap.Load()
	tv, ok := snap.tokens[tokenID]
	if !ok || tv.Record.Deleted {
		s.mu.Unlock()
		return nil, ErrNotFound
	}
	changes := []LocalChange{{Kind: model.KindToken, ID: tokenID, Data: tv.Data, Deleted: true}}
	for _, rv := range snap.routes {
		if !rv.Record.Deleted && rv.Data.TokenID == tokenID {
			changes = append(changes, LocalChange{Kind: model.KindRoute, ID: rv.Record.ID, Data: rv.Data, Deleted: true})
		}
	}
	s.mu.Unlock()
	return s.PutBatchLocal(changes)
}

// DeleteDestinationCascade borra un destino y sus rutas en una sola transacción (R7, R9).
func (s *State) DeleteDestinationCascade(destID string) ([]model.Record, error) {
	s.mu.Lock()
	snap := s.snap.Load()
	dv, ok := snap.destinations[destID]
	if !ok || dv.Record.Deleted {
		s.mu.Unlock()
		return nil, ErrNotFound
	}
	changes := []LocalChange{{Kind: model.KindDestination, ID: destID, Data: dv.Data, Deleted: true}}
	for _, rv := range snap.routes {
		if !rv.Record.Deleted && rv.Data.DestinationID == destID {
			changes = append(changes, LocalChange{Kind: model.KindRoute, ID: rv.Record.ID, Data: rv.Data, Deleted: true})
		}
	}
	s.mu.Unlock()
	return s.PutBatchLocal(changes)
}

// ApplyRemote fusiona registros recibidos de otro nodo (R4, R5, R6, R8, R10).
// Los cambios ganadores se aplican en memoria aunque el disco falle; en ese caso
// se devuelve el error de persistencia para que el llamador/panel avise.
func (s *State) ApplyRemote(incoming []model.Record) (accepted []model.Record, localWinners []model.Record, conflicts []model.Conflict, persistErr error) {
	if len(incoming) == 0 {
		return nil, nil, nil, nil
	}

	s.mu.Lock()
	nowStr := model.FormatTime(s.now())

	for _, rawIn := range incoming {
		if !rawIn.Kind.IsValid() || rawIn.ID == "" || rawIn.Version < 1 {
			continue
		}
		in := rawIn.Clone()
		if in.Deleted {
			san, err := model.SanitizeTombstone(in)
			if err != nil {
				continue
			}
			in = san
		}

		key := in.Key()
		ex, exists := s.records[key]
		if !exists {
			s.records[key] = in
			accepted = append(accepted, in.Clone())
			continue
		}
		if ex.Version == in.Version && ex.NodeID == in.NodeID && ex.Deleted == in.Deleted {
			// Idempotente: el mismo registro exacto.
			continue
		}

		if Wins(in, ex) {
			if !in.HasLineage(ex.Version, ex.NodeID) {
				c := buildConflict(in, ex, nowStr)
				conflicts = append(conflicts, c)
			}
			s.records[key] = in
			accepted = append(accepted, in.Clone())
		} else {
			if !ex.HasLineage(in.Version, in.NodeID) {
				c := buildConflict(ex, in, nowStr)
				conflicts = append(conflicts, c)
			}
			localWinners = append(localWinners, ex.Clone())
		}
	}

	if len(accepted) > 0 {
		s.snap.Store(buildSnapshot(s.records))
	}

	// R10: persistir en SQLite después de actualizar memoria; un fallo no revierte memoria.
	if s.store != nil {
		if len(accepted) > 0 {
			if err := s.store.SaveRecords(accepted); err != nil {
				persistErr = fmt.Errorf("persistir registros remotos: %w", err)
			}
		}
		for _, c := range conflicts {
			if err := s.store.SaveConflict(c); err != nil && persistErr == nil {
				persistErr = fmt.Errorf("persistir conflicto: %w", err)
			}
		}
	}
	s.mu.Unlock()

	if len(accepted) > 0 {
		s.notify(accepted)
	}
	return accepted, localWinners, conflicts, persistErr
}

// RespondDigest compara un digest remoto contra la copia local y devuelve los
// registros propios que deben enviarse y los que deben solicitarse (contratos.md 3.3).
func (s *State) RespondDigest(remote []model.DigestEntry) (send []model.Record, want []model.DigestWant) {
	snap := s.snap.Load()
	seen := make(map[model.RecordKey]struct{}, len(remote))

	for _, re := range remote {
		key := model.RecordKey{Kind: re.Kind, ID: re.ID}
		seen[key] = struct{}{}
		loc, ok := snap.records[key]
		if !ok {
			want = append(want, model.DigestWant{Kind: re.Kind, ID: re.ID})
			continue
		}
		if loc.Version == re.Version && loc.NodeID == re.NodeID && loc.Deleted == re.Deleted {
			continue
		}
		if winsMeta(loc.Kind, loc.Version, loc.NodeID, loc.Deleted, re.Version, re.NodeID, re.Deleted) {
			send = append(send, loc.Clone())
		} else {
			want = append(want, model.DigestWant{Kind: re.Kind, ID: re.ID})
		}
	}

	for key, loc := range snap.records {
		if _, ok := seen[key]; !ok {
			send = append(send, loc.Clone())
		}
	}
	return send, want
}

func buildConflict(winner, loser model.Record, detectedAt string) model.Conflict {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return model.Conflict{
		ID:            "cf_" + hex.EncodeToString(b[:]),
		Kind:          winner.Kind,
		RecordID:      winner.ID,
		Name:          recordDisplayName(winner, loser),
		WinnerNode:    winner.NodeID,
		WinnerVersion: winner.Version,
		LoserNode:     loser.NodeID,
		LoserVersion:  loser.Version,
		Discarded:     discardedFields(winner, loser),
		DetectedAt:    detectedAt,
	}
}

func recordDisplayName(winner, loser model.Record) string {
	for _, r := range []model.Record{winner, loser} {
		switch r.Kind {
		case model.KindNode:
			return r.ID
		case model.KindClient:
			var d model.ClientData
			if json.Unmarshal(r.Data, &d) == nil && d.Name != "" {
				return d.Name
			}
		case model.KindToken:
			var d model.TokenData
			if json.Unmarshal(r.Data, &d) == nil && d.Prefix != "" {
				return d.Prefix
			}
		case model.KindDestination:
			var d model.DestinationData
			if json.Unmarshal(r.Data, &d) == nil && d.Name != "" {
				return d.Name
			}
		case model.KindAdmin:
			var d model.AdminData
			if json.Unmarshal(r.Data, &d) == nil && d.Username != "" {
				return d.Username
			}
		}
	}
	return winner.ID
}

// discardedFields resume los campos no secretos del registro perdedor que
// diferían del ganador (R8).
func discardedFields(winner, loser model.Record) map[string]any {
	out := map[string]any{}
	if winner.Deleted != loser.Deleted {
		out["deleted"] = loser.Deleted
	}
	switch winner.Kind {
	case model.KindNode:
		var w, l model.NodeData
		_ = json.Unmarshal(winner.Data, &w)
		_ = json.Unmarshal(loser.Data, &l)
		if (w.URL == nil) != (l.URL == nil) || (w.URL != nil && l.URL != nil && *w.URL != *l.URL) {
			out["url"] = l.URL
		}
		if w.Enabled != l.Enabled {
			out["enabled"] = l.Enabled
		}
	case model.KindClient:
		var w, l model.ClientData
		_ = json.Unmarshal(winner.Data, &w)
		_ = json.Unmarshal(loser.Data, &l)
		if w.Name != l.Name {
			out["name"] = l.Name
		}
		if w.Enabled != l.Enabled {
			out["enabled"] = l.Enabled
		}
	case model.KindToken:
		var w, l model.TokenData
		_ = json.Unmarshal(winner.Data, &w)
		_ = json.Unmarshal(loser.Data, &l)
		if w.RateLimit != l.RateLimit {
			out["rate_limit"] = l.RateLimit
		}
		if w.Enabled != l.Enabled {
			out["enabled"] = l.Enabled
		}
	case model.KindDestination:
		var w, l model.DestinationData
		_ = json.Unmarshal(winner.Data, &w)
		_ = json.Unmarshal(loser.Data, &l)
		if w.Name != l.Name {
			out["name"] = l.Name
		}
		if w.Enabled != l.Enabled {
			out["enabled"] = l.Enabled
		}
		if string(w.Config) != string(l.Config) {
			out["config_changed"] = true
		}
	case model.KindRoute:
		var w, l model.RouteData
		_ = json.Unmarshal(winner.Data, &w)
		_ = json.Unmarshal(loser.Data, &l)
		if w.Category != l.Category {
			out["category"] = l.Category
		}
	case model.KindAdmin:
		var w, l model.AdminData
		_ = json.Unmarshal(winner.Data, &w)
		_ = json.Unmarshal(loser.Data, &l)
		if w.Username != l.Username {
			out["username"] = l.Username
		}
	}
	return out
}
