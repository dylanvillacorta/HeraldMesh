package delivery

import (
	"slices"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// HandleMsgPut procesa un msg_put entrante de otro nodo (L1, L2, L3, L10, M13, N16).
// Confirma cuando está en memoria sin esperar a SQLite (S1).
func (e *Engine) HandleMsgPut(req MsgPutRequest) (MsgPutResponse, string) {
	if !e.isEnabled() {
		return MsgPutResponse{}, PeerErrDisabled
	}

	in := req.Message.Clone()
	if in.ID == "" || in.BodyHash == "" {
		return MsgPutResponse{}, PeerErrConflict
	}

	now := e.now().UTC()
	nowStr := model.FormatTime(now)

	e.mu.Lock()
	existing, exists := e.msgs[in.ID]
	if exists {
		// L3: misma clave, distinto contenido.
		if existing.msg.BodyHash != in.BodyHash {
			// Verificar si el mensaje existente ya pasó la ventana de 24h (M5).
			if !e.isWindowExpired(existing.msg, now) {
				e.mu.Unlock()
				return MsgPutResponse{}, PeerErrConflict
			}
			// M5: archivar el anterior antes de reemplazarlo.
			e.archiveAndReplaceLocked(existing, in, now)
			e.mu.Unlock()
			e.signalLoop()
			return MsgPutResponse{Stored: true}, ""
		}

		// L1: ante dos dueños, manda el turno mayor; en empate, el ID de nodo mayor.
		if existing.msg.Owner == e.self && existing.msg.Status() == model.MessagePending {
			if !incomingOwnershipWins(in.Turn, in.Owner, existing.msg.Turn, existing.msg.Owner) {
				e.mergeDeliveriesLocked(existing, in.Deliveries, in.Turn)
				existing.lastLeaseAt = now
				e.persistLocked(existing.msg)
				e.mu.Unlock()
				return MsgPutResponse{}, PeerErrStale
			}
		}

		// Actualizar estado según L1 y L10.
		prevOwnedPending := existing.isOwnedPending(e.self)
		prevCopyPending := existing.isCopyPending(e.self)

		if incomingOwnershipWins(in.Turn, in.Owner, existing.msg.Turn, existing.msg.Owner) {
			existing.msg.Owner = in.Owner
			existing.msg.Turn = in.Turn
			if in.ExpiresAt != "" {
				existing.msg.ExpiresAt = in.ExpiresAt
			}
			existing.lastLeaseAt = now
			existing.consecTemp = make(map[string]int)
			if existing.msg.Owner == e.self {
				existing.copyConfirmed = true
			}
		} else if existing.msg.Turn == in.Turn && existing.msg.Owner == in.Owner {
			existing.lastLeaseAt = now
		}

		e.mergeDeliveriesLocked(existing, in.Deliveries, in.Turn)
		// Si el otro nodo nos cedió el mensaje (in.Owner == e.self), ajustar contadores.
		if in.Owner == e.self && existing.msg.Owner == e.self {
			existing.copyConfirmed = true
			existing.lastLeaseAt = now
			existing.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
			// L7: primer intento inmediato si no lo hemos intentado aún.
			for i := range existing.msg.Deliveries {
				d := &existing.msg.Deliveries[i]
				if d.Status == model.DeliveryPending && !slices.Contains(d.TriedBy, e.self) {
					d.NextAt = nowStr
				}
			}
		}

		e.updateCountersDeltaLocked(existing, prevOwnedPending, prevCopyPending)
		e.persistLocked(existing.msg)
		e.notifyWaitersLocked(existing)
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
		rec.copyConfirmed = true // Viene de otro nodo que ya lo tenía (cesión).
		rec.nextLeaseAt = now.Add(e.cfg.LeaseInterval)
		for i := range rec.msg.Deliveries {
			d := &rec.msg.Deliveries[i]
			if d.Status == model.DeliveryPending && !slices.Contains(d.TriedBy, e.self) {
				d.NextAt = nowStr
			}
		}
	}
	e.msgs[in.ID] = rec
	if rec.isOwnedPending(e.self) {
		e.ownedPending++
		e.ownedBytes += rec.bytes
	} else if rec.isCopyPending(e.self) {
		e.copyPending++
		e.copyBytes += rec.bytes
	}
	e.persistLocked(rec.msg)
	e.mu.Unlock()
	e.signalLoop()
	return MsgPutResponse{Stored: true}, ""
}

// HandleMsgLease procesa la renovación periódica de reserva de otro nodo (L4).
func (e *Engine) HandleMsgLease(req MsgLeaseRequest) MsgLeaseResponse {
	now := e.now().UTC()
	resp := MsgLeaseResponse{
		Unknown: []string{},
		Stale:   []MsgLeaseStale{},
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	for _, it := range req.Items {
		rec, ok := e.msgs[it.ID]
		if !ok {
			resp.Unknown = append(resp.Unknown, it.ID)
			continue
		}
		if rec.msg.Turn > it.Turn || (rec.msg.Turn == it.Turn && rec.msg.Owner == e.self) {
			resp.Stale = append(resp.Stale, MsgLeaseStale{
				ID:    rec.msg.ID,
				Turn:  rec.msg.Turn,
				Owner: rec.msg.Owner,
			})
			continue
		}
		rec.lastLeaseAt = now
	}
	return resp
}

// HandleMsgDone procesa la notificación de entrega terminada de otro nodo (L9, L10).
func (e *Engine) HandleMsgDone(req MsgDoneRequest) MsgDoneResponse {
	e.mu.Lock()
	rec, ok := e.msgs[req.ID]
	if !ok {
		e.mu.Unlock()
		return MsgDoneResponse{}
	}
	prevOwnedPending := rec.isOwnedPending(e.self)
	prevCopyPending := rec.isCopyPending(e.self)

	e.mergeDeliveriesLocked(rec, req.Deliveries, req.Turn)
	e.updateCountersDeltaLocked(rec, prevOwnedPending, prevCopyPending)
	e.persistLocked(rec.msg)
	e.notifyWaitersLocked(rec)
	e.mu.Unlock()
	e.signalLoop()
	return MsgDoneResponse{}
}

// HandleMsgState devuelve el estado conocido de los IDs solicitados (L5, L11).
// Omite los desconocidos según contratos.md 3.3.
func (e *Engine) HandleMsgState(req MsgStateRequest) MsgStateResponse {
	resp := MsgStateResponse{Messages: []MsgStateItem{}}
	var missing []string

	e.mu.Lock()
	for _, id := range req.IDs {
		rec, ok := e.msgs[id]
		if !ok {
			missing = append(missing, id)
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
