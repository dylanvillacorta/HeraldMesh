package delivery

import (
	"slices"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// HandleMsgPut procesa un msg_put entrante de otro nodo (M5, L1, L2, L3, L7, L10, L12, M13, M14, N16).
// Confirma cuando está en memoria sin esperar a SQLite (S1).
func (e *Engine) HandleMsgPut(fromPeer string, req MsgPutRequest) (MsgPutResponse, string) {
	if !e.isEnabled() || e.isShuttingDown() {
		return MsgPutResponse{}, PeerErrDisabled
	}

	in := req.Message.Clone()
	if in.ID == "" || in.BodyHash == "" {
		return MsgPutResponse{}, PeerErrConflict
	}

	now := e.now().UTC()
	hasContent := in.Title != "" || in.Message != "" || in.Category != ""

	e.mu.Lock()
	existing, exists := e.msgs[in.ID]
	if exists {
		// M5: dos mensajes con el mismo ID cuyas fechas de creación difieren 24h o
		// más son mensajes distintos, aunque el contenido sea igual: nunca se fusionan.
		if inCreated, errIn := model.ParseTime(in.CreatedAt); errIn == nil {
			if exCreated, errEx := model.ParseTime(existing.msg.CreatedAt); errEx == nil {
				diff := inCreated.Sub(exCreated)
				if diff < 0 {
					diff = -diff
				}
				if diff >= e.cfg.MessageTTL {
					if inCreated.After(exCreated) {
						e.archiveAndReplaceLocked(existing, in, fromPeer, now)
						e.mu.Unlock()
						e.signalLoop()
						return MsgPutResponse{Stored: true}, ""
					}
					// El entrante pertenece a una ventana anterior: archivarlo sin tocar el actual.
					if e.store != nil {
						archived := in.Clone()
						archived.ID = model.ArchivedMessageID(in.ID, inCreated)
						e.store.EnqueueMessage(archived)
					}
					e.mu.Unlock()
					return MsgPutResponse{Stored: true}, ""
				}
			}
		}

		// L3: misma clave y misma ventana de 24h, distinto contenido.
		if existing.msg.BodyHash != in.BodyHash {
			e.mu.Unlock()
			return MsgPutResponse{}, PeerErrConflict
		}

		// L2: si nuestro (turno, dueño) gana al recibido (esté pendiente o terminado,
		// seamos dueño o un tercero), responder stale. Igualmente fusionar por si trae
		// algún estado sent final (L10).
		if incomingOwnershipWins(existing.msg.Turn, existing.msg.Owner, in.Turn, in.Owner) {
			prevOwned := existing.isOwnedPending(e.self)
			prevCopy := existing.isCopyPending(e.self)
			changed := e.mergeDeliveriesLocked(existing, existing.msg.Turn, in.Deliveries, in.Turn)
			if changed {
				if in.Owner == e.self && fromPeer != "" {
					existing.copyPeers[fromPeer] = true
				}
				e.updateCountersDeltaLocked(existing, prevOwned, prevCopy)
				e.persistRecordLocked(existing)
				e.notifyWaitersLocked(existing)
				if existing.msg.Status() != model.MessagePending {
					if peers := e.enabledPeerIDs(); len(peers) > 0 {
						e.markDonePendingLocked(existing, peers, now)
					}
				}
				e.markDirtyLocked(existing)
			}
			e.mu.Unlock()
			if changed {
				e.signalLoop()
			}
			return MsgPutResponse{}, PeerErrStale
		}

		// Fusionar entregas usando el turno ANTERIOR antes de actualizar Turn/Owner (L10).
		prevTurn := existing.msg.Turn
		prevOwner := existing.msg.Owner
		prevOwnedPending := existing.isOwnedPending(e.self)
		prevCopyPending := existing.isCopyPending(e.self)
		wasSummary := existing.summary

		e.mergeDeliveriesLocked(existing, prevTurn, in.Deliveries, in.Turn)

		ownershipWon := incomingOwnershipWins(in.Turn, in.Owner, prevTurn, prevOwner)
		if ownershipWon {
			existing.msg.Owner = in.Owner
			existing.msg.Turn = in.Turn
			if in.ExpiresAt != "" {
				existing.msg.ExpiresAt = in.ExpiresAt
			}
			existing.lastLeaseAt = now
			existing.consecTemp = make(map[string]int)
			existing.handoffQueued = false
			existing.handoffActive = false
			existing.failoverActive = false
			if in.Owner == e.self {
				existing.copyPeers = make(map[string]bool)
				if fromPeer != "" {
					existing.copyPeers[fromPeer] = true
				}
			}
		} else if prevTurn == in.Turn && prevOwner == in.Owner {
			existing.lastLeaseAt = now
		}

		// Si era un resumen y volvió a pendiente (por ejemplo L13), restaurar contenido.
		if existing.summary && hasContent && existing.msg.Status() == model.MessagePending {
			existing.msg.Title = in.Title
			existing.msg.Message = in.Message
			existing.msg.Category = in.Category
			existing.bytes = msgBytes(existing.msg)
			existing.summary = false
			existing.resumes = make(map[string]*channel.ResumeState)
			existing.consecTemp = make(map[string]int)
			existing.inFlight = make(map[string]bool)
			existing.executing = make(map[string]bool)
			existing.copyPeers = make(map[string]bool)
		}

		// Si el otro nodo nos cedió el mensaje (in.Owner == e.self), aplicar L7 y registrar copia.
		if in.Owner == e.self && existing.msg.Owner == e.self {
			if fromPeer != "" {
				if existing.copyPeers == nil {
					existing.copyPeers = make(map[string]bool)
				}
				existing.copyPeers[fromPeer] = true
			}
			existing.lastLeaseAt = now
			existing.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
			e.applyTakeoverNextAtLocked(existing, now)
		}

		e.updateCountersDeltaLocked(existing, prevOwnedPending, prevCopyPending)
		if wasSummary && existing.summary {
			e.persistStateLocked(existing)
		} else {
			e.persistRecordLocked(existing)
		}
		e.notifyWaitersLocked(existing)
		e.markDirtyLocked(existing)
		e.mu.Unlock()
		e.signalLoop()
		return MsgPutResponse{Stored: true}, ""
	}

	// Mensaje nuevo en este nodo.
	size := msgBytes(in)
	isOwned := in.Owner == e.self
	if isOwned {
		if in.Status() == model.MessagePending && (e.ownedPending >= e.cfg.MaxOwned || e.ownedBytes+size > e.cfg.MaxOwnedBytes) {
			e.mu.Unlock()
			return MsgPutResponse{}, PeerErrFull
		}
	} else {
		if in.Status() == model.MessagePending && (e.copyPending >= e.cfg.MaxCopies || e.copyBytes+size > e.cfg.MaxCopiesBytes) {
			e.mu.Unlock()
			return MsgPutResponse{}, PeerErrFull
		}
	}

	rec := e.newRecord(in, now)
	rec.lastLeaseAt = now
	if isOwned {
		// L6 / cesión recibida: quien cede sí tiene la copia.
		if fromPeer != "" {
			rec.copyPeers[fromPeer] = true
		}
		rec.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
		e.applyTakeoverNextAtLocked(rec, now)
	}
	e.addRecordLocked(rec, now)
	e.persistRecordLocked(rec)
	e.markDirtyLocked(rec)
	e.mu.Unlock()
	e.signalLoop()
	return MsgPutResponse{Stored: true}, ""
}

// HandleMsgLease procesa la renovación periódica de reserva de otro nodo (L3, L4).
func (e *Engine) HandleMsgLease(fromPeer string, req MsgLeaseRequest) MsgLeaseResponse {
	now := e.now().UTC()
	resp := MsgLeaseResponse{
		Unknown: []string{},
		Stale:   []MsgLeaseStale{},
	}

	e.mu.Lock()
	var wake bool
	for _, it := range req.Items {
		rec, ok := e.msgs[it.ID]
		if !ok {
			resp.Unknown = append(resp.Unknown, it.ID)
			continue
		}
		// L3: un mensaje en conflicto no se reserva ni se releva.
		if rec.conflict {
			continue
		}
		if rec.msg.Turn > it.Turn ||
			(rec.msg.Turn == it.Turn && rec.msg.Owner == e.self) ||
			(fromPeer != "" && incomingOwnershipWins(rec.msg.Turn, rec.msg.Owner, it.Turn, fromPeer)) {
			resp.Stale = append(resp.Stale, MsgLeaseStale{
				ID:    rec.msg.ID,
				Turn:  rec.msg.Turn,
				Owner: rec.msg.Owner,
			})
			continue
		}
		// L4: si la reserva trae un turno que gana al conocido, anotar como dueño a quien la envía.
		if fromPeer != "" && incomingOwnershipWins(it.Turn, fromPeer, rec.msg.Turn, rec.msg.Owner) {
			prevOwned := rec.isOwnedPending(e.self)
			prevCopy := rec.isCopyPending(e.self)
			rec.msg.Turn = it.Turn
			rec.msg.Owner = fromPeer
			rec.lastLeaseAt = now
			rec.failoverActive = false
			e.updateCountersDeltaLocked(rec, prevOwned, prevCopy)
			e.persistStateLocked(rec)
			e.markDirtyLocked(rec)
			wake = true
			continue
		}
		rec.lastLeaseAt = now
		e.markDirtyLocked(rec)
		wake = true
	}
	e.mu.Unlock()
	if wake {
		e.signalLoop()
	}
	return resp
}

// HandleMsgDone procesa la notificación de entrega terminada de otro nodo (L3, L9, L10, M14).
func (e *Engine) HandleMsgDone(fromPeer string, req MsgDoneRequest) MsgDoneResponse {
	_ = fromPeer
	e.mu.Lock()
	rec, ok := e.msgs[req.ID]
	if !ok || rec.conflict {
		e.mu.Unlock()
		return MsgDoneResponse{}
	}
	prevOwnedPending := rec.isOwnedPending(e.self)
	prevCopyPending := rec.isCopyPending(e.self)

	changed := e.mergeDeliveriesLocked(rec, rec.msg.Turn, req.Deliveries, req.Turn)
	if changed {
		e.updateCountersDeltaLocked(rec, prevOwnedPending, prevCopyPending)
		e.persistStateLocked(rec)
		e.notifyWaitersLocked(rec)
		e.markDirtyLocked(rec)
	}
	e.mu.Unlock()
	if changed {
		e.signalLoop()
	}
	return MsgDoneResponse{}
}

// HandleMsgState devuelve el estado conocido de los IDs solicitados (L3, L5, L11).
// Omite los desconocidos según contratos.md 3.3.
func (e *Engine) HandleMsgState(fromPeer string, req MsgStateRequest) MsgStateResponse {
	_ = fromPeer
	resp := MsgStateResponse{Messages: []MsgStateItem{}}
	var missing []string

	e.mu.Lock()
	for _, id := range req.IDs {
		rec, ok := e.msgs[id]
		if !ok {
			missing = append(missing, id)
			continue
		}
		if rec.conflict {
			continue
		}
		dels := make([]model.Delivery, len(rec.msg.Deliveries))
		for i, d := range rec.msg.Deliveries {
			dels[i] = d.Clone()
		}
		resp.Messages = append(resp.Messages, MsgStateItem{
			ID:         rec.msg.ID,
			Turn:       rec.msg.Turn,
			Owner:      rec.msg.Owner,
			Deliveries: dels,
		})
	}
	e.mu.Unlock()

	if len(missing) > 0 && e.store != nil {
		for _, id := range missing {
			m, ok, err := e.store.GetMessage(id)
			if err != nil || !ok {
				continue
			}
			resp.Messages = append(resp.Messages, MsgStateItem{
				ID:         m.ID,
				Turn:       m.Turn,
				Owner:      m.Owner,
				Deliveries: m.Deliveries,
			})
		}
	}
	return resp
}

// incomingOwnershipWins decide si (inTurn, inOwner) gana a (exTurn, exOwner) según L1.
func incomingOwnershipWins(inTurn int, inOwner string, exTurn int, exOwner string) bool {
	if inTurn != exTurn {
		return inTurn > exTurn
	}
	return inOwner > exOwner
}

// deliveryHasRetryAfter detecta si un destino tiene una espera Retry-After mayor
// que la espera normal de E3 para sus intentos actuales (L7).
func deliveryHasRetryAfter(d model.Delivery) bool {
	if d.Attempts <= 0 {
		return false
	}
	nextAt, err := model.ParseTime(d.NextAt)
	if err != nil {
		return false
	}
	updatedAt, err := model.ParseTime(d.UpdatedAt)
	if err != nil {
		return false
	}
	return nextAt.Sub(updatedAt) > BackoffForAttempt(d.Attempts, 0)
}

// applyTakeoverNextAtLocked aplica L7 al asumir propiedad (relevo, cesión o M8):
// intento inmediato solo si este nodo no lo intentó aún y el canal no pidió Retry-After.
func (e *Engine) applyTakeoverNextAtLocked(rec *msgRecord, now time.Time) {
	nowStr := model.FormatTime(now)
	for i := range rec.msg.Deliveries {
		d := &rec.msg.Deliveries[i]
		if d.Status != model.DeliveryPending {
			continue
		}
		if deliveryHasRetryAfter(*d) {
			continue
		}
		if !slices.Contains(d.TriedBy, e.self) {
			d.NextAt = nowStr
		}
	}
}
