package state

import (
	"crypto/sha256"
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

// RetryPersistence permite encolar registros remotos y conflictos para reintento
// en segundo plano cuando falla la escritura síncrona (R10). La implementa *store.Store.
type RetryPersistence interface {
	EnqueueRecords(records []model.Record)
	EnqueueConflict(c model.Conflict)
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
	return model.RecordWins(incoming, existing)
}

func winsMeta(kind model.Kind, inVer int64, inNode string, inDel bool, exVer int64, exNode string, exDel bool) bool {
	return model.RecordWinsMeta(kind, inVer, inNode, inDel, exVer, exNode, exDel)
}

// isKnownAncestor indica si loser es ancestro conocido de winner según R8.
// Con linaje recortado a MaxLineageLen (R2), si la versión de loser es anterior
// a la más vieja conservada, se trata como atraso y no como conflicto.
func isKnownAncestor(winner, loser model.Record) bool {
	if winner.HasLineage(loser.Version, loser.NodeID) {
		return true
	}
	if len(winner.Lineage) >= model.MaxLineageLen {
		oldest := winner.Lineage[0].Version
		for _, e := range winner.Lineage[1:] {
			if e.Version < oldest {
				oldest = e.Version
			}
		}
		if loser.Version < oldest {
			return true
		}
	}
	return false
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
	toSave, err := s.putBatchLocalLocked(changes)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	s.notify(toSave)
	return toSave, nil
}

// EditLocal aplica fn sobre la copia vigente del registro dentro del candado
// y persiste el resultado con R3 y R9. Evita que una lectura previa pise un
// cambio remoto concurrente sin conflicto.
func (s *State) EditLocal(kind model.Kind, id string, fn func(current model.Record) (data any, deleted bool, err error)) (model.Record, error) {
	s.mu.Lock()
	cur, exists := s.records[model.RecordKey{Kind: kind, ID: id}]
	if !exists || (cur.Deleted && kind != model.KindNode) {
		s.mu.Unlock()
		return model.Record{}, ErrNotFound
	}
	data, deleted, err := fn(cur.Clone())
	if err != nil {
		s.mu.Unlock()
		return model.Record{}, err
	}
	toSave, err := s.putBatchLocalLocked([]LocalChange{{Kind: kind, ID: id, Data: data, Deleted: deleted}})
	s.mu.Unlock()
	if err != nil {
		return model.Record{}, err
	}
	s.notify(toSave)
	return toSave[0], nil
}

func (s *State) putBatchLocalLocked(changes []LocalChange) ([]model.Record, error) {
	nowStr := model.FormatTime(s.now())
	toSave := make([]model.Record, 0, len(changes))
	pending := make(map[model.RecordKey]model.Record, len(changes))

	for _, ch := range changes {
		key := model.RecordKey{Kind: ch.Kind, ID: ch.ID}
		var prev model.Record
		var hasPrev bool
		if p, ok := pending[key]; ok {
			prev, hasPrev = p, true
		} else if p, ok := s.records[key]; ok {
			prev, hasPrev = p, true
		}
		// R5: salvo nodos, no se puede revivir un registro ya borrado.
		if hasPrev && prev.Deleted && ch.Kind != model.KindNode && !ch.Deleted {
			return nil, ErrNotFound
		}
		raw, err := model.MarshalData(ch.Data)
		if err != nil {
			return nil, err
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
				return nil, err
			}
		}
		if err := model.ValidateRecordData(rec); err != nil {
			return nil, err
		}
		toSave = append(toSave, rec)
		pending[key] = rec
	}

	// R9: primero SQLite; si falla, no se cambia nada en memoria.
	if s.store != nil {
		if err := s.store.SaveRecords(toSave); err != nil {
			return nil, fmt.Errorf("guardar cambio local: %w", err)
		}
	}

	for _, rec := range toSave {
		s.records[rec.Key()] = rec.Clone()
	}
	s.snap.Store(buildSnapshot(s.records))
	return toSave, nil
}

// DeleteClientCascade borra un cliente, sus tokens y las rutas de estos en una
// sola transacción (R7, R9).
func (s *State) DeleteClientCascade(clientID string) ([]model.Record, error) {
	s.mu.Lock()
	cur, ok := s.records[model.RecordKey{Kind: model.KindClient, ID: clientID}]
	if !ok || cur.Deleted {
		s.mu.Unlock()
		return nil, ErrNotFound
	}
	var cData model.ClientData
	_ = json.Unmarshal(cur.Data, &cData)
	changes := []LocalChange{{Kind: model.KindClient, ID: clientID, Data: cData, Deleted: true}}
	tokenSet := map[string]struct{}{}
	for k, r := range s.records {
		if k.Kind == model.KindToken && !r.Deleted {
			var td model.TokenData
			if json.Unmarshal(r.Data, &td) == nil && td.ClientID == clientID {
				tokenSet[r.ID] = struct{}{}
				changes = append(changes, LocalChange{Kind: model.KindToken, ID: r.ID, Data: td, Deleted: true})
			}
		}
	}
	for k, r := range s.records {
		if k.Kind == model.KindRoute && !r.Deleted {
			var rd model.RouteData
			if json.Unmarshal(r.Data, &rd) == nil {
				if _, match := tokenSet[rd.TokenID]; match {
					changes = append(changes, LocalChange{Kind: model.KindRoute, ID: r.ID, Data: rd, Deleted: true})
				}
			}
		}
	}
	toSave, err := s.putBatchLocalLocked(changes)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	s.notify(toSave)
	return toSave, nil
}

// DeleteTokenCascade borra/revoca un token y sus rutas en una sola transacción (R7, R9).
func (s *State) DeleteTokenCascade(tokenID string) ([]model.Record, error) {
	s.mu.Lock()
	cur, ok := s.records[model.RecordKey{Kind: model.KindToken, ID: tokenID}]
	if !ok || cur.Deleted {
		s.mu.Unlock()
		return nil, ErrNotFound
	}
	var td model.TokenData
	_ = json.Unmarshal(cur.Data, &td)
	changes := []LocalChange{{Kind: model.KindToken, ID: tokenID, Data: td, Deleted: true}}
	for k, r := range s.records {
		if k.Kind == model.KindRoute && !r.Deleted {
			var rd model.RouteData
			if json.Unmarshal(r.Data, &rd) == nil && rd.TokenID == tokenID {
				changes = append(changes, LocalChange{Kind: model.KindRoute, ID: r.ID, Data: rd, Deleted: true})
			}
		}
	}
	toSave, err := s.putBatchLocalLocked(changes)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	s.notify(toSave)
	return toSave, nil
}

// DeleteDestinationCascade borra un destino y sus rutas en una sola transacción (R7, R9).
func (s *State) DeleteDestinationCascade(destID string) ([]model.Record, error) {
	s.mu.Lock()
	cur, ok := s.records[model.RecordKey{Kind: model.KindDestination, ID: destID}]
	if !ok || cur.Deleted {
		s.mu.Unlock()
		return nil, ErrNotFound
	}
	var dd model.DestinationData
	_ = json.Unmarshal(cur.Data, &dd)
	changes := []LocalChange{{Kind: model.KindDestination, ID: destID, Data: dd, Deleted: true}}
	for k, r := range s.records {
		if k.Kind == model.KindRoute && !r.Deleted {
			var rd model.RouteData
			if json.Unmarshal(r.Data, &rd) == nil && rd.DestinationID == destID {
				changes = append(changes, LocalChange{Kind: model.KindRoute, ID: r.ID, Data: rd, Deleted: true})
			}
		}
	}
	toSave, err := s.putBatchLocalLocked(changes)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	s.notify(toSave)
	return toSave, nil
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
	acceptedKeys := make(map[model.RecordKey]struct{})
	localWinnerKeys := make(map[model.RecordKey]struct{})

	for _, rawIn := range incoming {
		in := rawIn.Clone()
		if in.Deleted && in.Kind.IsValid() && len(in.Data) > 0 && json.Valid(in.Data) {
			san, err := model.SanitizeTombstone(in)
			if err != nil {
				continue
			}
			in = san
		}
		if err := model.ValidateRecordData(in); err != nil {
			// Descartar solo el registro remoto inválido sin afectar los demás.
			continue
		}

		key := in.Key()
		ex, exists := s.records[key]
		if !exists {
			s.records[key] = in
			acceptedKeys[key] = struct{}{}
			continue
		}
		if ex.Version == in.Version && ex.NodeID == in.NodeID && ex.Deleted == in.Deleted {
			// Idempotente: el mismo registro exacto.
			continue
		}

		sameVerNode := ex.Version == in.Version && ex.NodeID == in.NodeID
		if Wins(in, ex) {
			if sameVerNode || !isKnownAncestor(in, ex) {
				conflicts = append(conflicts, buildConflict(in, ex, nowStr))
			}
			s.records[key] = in
			acceptedKeys[key] = struct{}{}
			delete(localWinnerKeys, key)
		} else {
			if sameVerNode || !isKnownAncestor(ex, in) {
				conflicts = append(conflicts, buildConflict(ex, in, nowStr))
			}
			if _, wasAccepted := acceptedKeys[key]; !wasAccepted {
				localWinnerKeys[key] = struct{}{}
			}
		}
	}

	for key := range acceptedKeys {
		accepted = append(accepted, s.records[key].Clone())
	}
	for key := range localWinnerKeys {
		localWinners = append(localWinners, s.records[key].Clone())
	}

	if len(accepted) > 0 {
		s.snap.Store(buildSnapshot(s.records))
	}

	// R10: persistir en SQLite después de actualizar memoria; un fallo no revierte
	// memoria y se encola para reintento cada 5 segundos.
	if s.store != nil {
		retry, hasRetry := s.store.(RetryPersistence)
		if len(accepted) > 0 {
			if err := s.store.SaveRecords(accepted); err != nil {
				persistErr = fmt.Errorf("persistir registros remotos: %w", err)
				if hasRetry {
					retry.EnqueueRecords(accepted)
				}
			}
		}
		for _, c := range conflicts {
			if err := s.store.SaveConflict(c); err != nil {
				if persistErr == nil {
					persistErr = fmt.Errorf("persistir conflicto: %w", err)
				}
				if hasRetry {
					retry.EnqueueConflict(c)
				}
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
		if _, dup := seen[key]; dup {
			continue
		}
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
	// ID determinista para que los reenvíos de un mismo par ganador/perdedor no dupliquen conflictos (R8).
	h := sha256.New()
	fmt.Fprintf(h, "%s|%s|%s|%d|%s|%d", winner.Kind, winner.ID, winner.NodeID, winner.Version, loser.NodeID, loser.Version)
	return model.Conflict{
		ID:            "cf_" + hex.EncodeToString(h.Sum(nil))[:16],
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
