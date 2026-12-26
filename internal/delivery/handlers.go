package delivery

import (
	"slices"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// Los manejadores hacen todo su trabajo con el candado tomado una sola vez y lo sueltan
// con defer: un panic no puede dejar el motor bloqueado.

// HandleMsgPut procesa un msg_put entrante de otro nodo (M5, L1, L2, L3, L7, L10, L12, M13, M14, N16).
// Confirma cuando está en memoria sin esperar a SQLite (S1).
func (e *Engine) HandleMsgPut(fromPeer string, req MsgPutRequest) (MsgPutResponse, string) {
	if !e.isEnabled() {
		return MsgPutResponse{}, PeerErrDisabled
	}
	in := req.Message.Clone()
	if in.ID == "" || in.BodyHash == "" {
		return MsgPutResponse{}, PeerErrConflict
	}
	// Quien envía un msg_put responde de todos sus estados con el turno que anuncia.
	stampDeliveryTurns(&in)

	code := e.applyMsgPut(fromPeer, in, e.enabledPeerIDs(), e.now().UTC())
	e.signalLoop()
	return MsgPutResponse{Stored: code == ""}, code
}

func (e *Engine) applyMsgPut(fromPeer string, in model.Message, peers []string, now time.Time) (errCode string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.shuttingDown {
		return PeerErrDisabled
	}
	rec, exists := e.msgs[in.ID]
	if !exists {
		return e.storeIncomingLocked(fromPeer, in, now)
	}

	switch e.compareWindows(&in, &rec.msg) {
	case 1:
		// M5: es un mensaje nuevo con la misma clave; el que hay aquí pasa al historial.
		if !hasContent(&in) && in.Status() == model.MessagePending {
			return PeerErrStale
		}
		if !e.fitsLocked(in.Owner, in.Status() == model.MessagePending, msgBytes(in)) {
			return PeerErrFull
		}
		e.receivedLocked(e.archiveAndReplaceLocked(rec, in, now), fromPeer, now)
		return ""
	case -1:
		e.keepOlderWindowLocked(rec, fromPeer, in, now)
		return PeerErrStale
	}

	// L3: misma clave y misma ventana de 24h, distinto contenido.
	if rec.conflict || rec.msg.BodyHash != in.BodyHash {
		return PeerErrConflict
	}

	before := countTerminal(rec.msg.Deliveries)
	if incomingOwnershipWins(rec.msg.Turn, rec.msg.Owner, in.Turn, in.Owner) {
		// L2: el turno de aquí gana. Lo que el otro terminó se anota igualmente (L10).
		if e.mergeDeliveriesLocked(rec, in.Deliveries, in.Turn) {
			e.afterRemoteStatesLocked(rec, before, fromPeer, peers, now)
		}
		return PeerErrStale
	}

	wasPending := rec.msg.Status() == model.MessagePending
	merged, _ := mergeDeliveries(rec.msg.Deliveries, in.Deliveries, in.Turn, true)
	nowPending := hasDeliveryIn(merged, model.DeliveryPending)
	reopened := nowPending && !wasPending
	if rec.summary && nowPending {
		// M14: sin contenido no se puede volver a pendiente.
		if !hasContent(&in) {
			return PeerErrStale
		}
		if !e.fitsLocked(in.Owner, true, msgBytes(in)) {
			return PeerErrFull
		}
		e.restoreContentLocked(rec, in)
	} else if reopened && !e.fitsLocked(in.Owner, true, 0) {
		return PeerErrFull
	}
	rec.msg.Deliveries = merged
	rec.msg.ExpiresAt = laterTime(rec.msg.ExpiresAt, in.ExpiresAt)
	if reopened {
		// Lo que faltaba por confirmar era del turno anterior (L9).
		clear(rec.donePending)
		rec.nextDoneAt = time.Time{}
	}

	won := incomingOwnershipWins(in.Turn, in.Owner, rec.msg.Turn, rec.msg.Owner)
	if won {
		e.setOwnerLocked(rec, in.Owner, in.Turn, now)
	}
	if won && in.Owner == e.self {
		e.applyTakeoverNextAtLocked(rec, now)
	}
	if fromPeer == in.Owner {
		rec.lastLeaseAt = now
	}
	if in.Status() == model.MessagePending {
		rec.confirmCopy(fromPeer)
	}
	e.afterRemoteStatesLocked(rec, before, fromPeer, peers, now)

	if !knowsMore(rec.msg.Deliveries, in.Deliveries) {
		return ""
	}
	// M14, L10: este nodo ya conoce resultados que quien envía da por pendientes.
	if in.Owner == e.self {
		e.markDonePendingLocked(rec, peers, now)
		return ""
	}
	if e.mayBeSuperseded(&rec.msg, now) {
		return ""
	}
	// No se confirma como copia para que los consulte antes de volver a enviarlos.
	return PeerErrStale
}

// compareWindows devuelve 1 si in es un mensaje posterior al local con la misma clave,
// -1 si es uno anterior y 0 si son el mismo (M5).
func (e *Engine) compareWindows(in, local *model.Message) int {
	inCreated, err := model.ParseTime(in.CreatedAt)
	if err != nil {
		return 0
	}
	localCreated, err := model.ParseTime(local.CreatedAt)
	if err != nil {
		return 0
	}
	switch diff := inCreated.Sub(localCreated); {
	case diff >= e.cfg.MessageTTL:
		return 1
	case -diff >= e.cfg.MessageTTL:
		return -1
	default:
		return 0
	}
}

// storeIncomingLocked guarda un mensaje que este nodo no conocía.
func (e *Engine) storeIncomingLocked(fromPeer string, in model.Message, now time.Time) (errCode string) {
	pending := in.Status() == model.MessagePending
	if pending && !hasContent(&in) {
		// M14: un resumen no es una copia.
		return PeerErrStale
	}
	if !e.fitsLocked(in.Owner, pending, msgBytes(in)) {
		return PeerErrFull
	}
	rec := e.newRecord(in, now)
	e.addRecordLocked(rec, now)
	e.receivedLocked(rec, fromPeer, now)
	e.persistRecordLocked(rec)
	return ""
}

// receivedLocked prepara un registro recién creado a partir de un msg_put.
func (e *Engine) receivedLocked(rec *msgRecord, fromPeer string, now time.Time) {
	if rec.msg.Status() == model.MessagePending {
		rec.confirmCopy(fromPeer)
	}
	if rec.msg.Owner == e.self {
		e.applyTakeoverNextAtLocked(rec, now)
	}
}

// keepOlderWindowLocked atiende un msg_put de un mensaje anterior con la misma clave: va
// al historial sin tocar el actual (M5).
func (e *Engine) keepOlderWindowLocked(rec *msgRecord, fromPeer string, in model.Message, now time.Time) {
	if created, err := model.ParseTime(in.CreatedAt); err == nil && e.store != nil && hasContent(&in) {
		in.ID = model.ArchivedMessageID(in.ID, created)
		expirePending(&in, nil, now)
		e.store.EnqueueMessage(in)
	}
	if rec.isCopyPending(e.self) && rec.msg.Owner == fromPeer {
		// El dueño del mensaje actual ya no lo recuerda: solo conoce el anterior, y su
		// reserva, que no lleva fecha, impediría el relevo.
		e.takeOwnershipLocked(rec, now)
	}
}

func hasContent(m *model.Message) bool {
	return m.Title != "" || m.Message != "" || m.Category != ""
}

// knowsMore informa si local da por terminado algo que remote tiene pendiente.
func knowsMore(local, remote []model.Delivery) bool {
	for i := range remote {
		if remote[i].Status != model.DeliveryPending {
			continue
		}
		for j := range local {
			if local[j].DestinationID == remote[i].DestinationID && local[j].Status != model.DeliveryPending {
				return true
			}
		}
	}
	return false
}

// laterTime devuelve la fecha más tardía de dos; una ilegible pierde.
func laterTime(a, b string) string {
	ta, errA := model.ParseTime(a)
	tb, errB := model.ParseTime(b)
	if errB != nil || (errA == nil && !tb.After(ta)) {
		return a
	}
	return b
}

// HandleMsgLease procesa la renovación periódica de reserva de otro nodo (L1, L3, L4).
func (e *Engine) HandleMsgLease(fromPeer string, req MsgLeaseRequest) MsgLeaseResponse {
	now := e.now().UTC()
	resp := MsgLeaseResponse{
		Unknown: []string{},
		Stale:   []MsgLeaseStale{},
	}
	defer e.signalLoop()
	e.mu.Lock()
	defer e.mu.Unlock()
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
		if incomingOwnershipWins(rec.msg.Turn, rec.msg.Owner, it.Turn, fromPeer) {
			if e.mayBeSuperseded(&rec.msg, now) {
				// M5: puede hablar de otro mensaje con el mismo ID; el msg_put lo aclara.
				resp.Unknown = append(resp.Unknown, it.ID)
				continue
			}
			resp.Stale = append(resp.Stale, MsgLeaseStale{
				ID:    rec.msg.ID,
				Turn:  rec.msg.Turn,
				Owner: rec.msg.Owner,
			})
			continue
		}
		if incomingOwnershipWins(it.Turn, fromPeer, rec.msg.Turn, rec.msg.Owner) {
			// L4: el dueño es quien la envía, pero los estados siguen siendo del turno en
			// que se recibieron.
			e.setOwnerLocked(rec, fromPeer, it.Turn, now)
			rec.confirmCopy(fromPeer)
			e.persistRecordLocked(rec)
		}
		rec.lastLeaseAt = now
		e.markDirtyLocked(rec)
		if rec.summary || !statesCurrent(&rec.msg) {
			// M14, L4: ni un resumen ni unos estados de otro turno cuentan como copia.
			resp.Unknown = append(resp.Unknown, it.ID)
		}
	}
	return resp
}

// HandleMsgDone procesa la notificación de entrega terminada de otro nodo (L3, L9, L10, M14).
func (e *Engine) HandleMsgDone(fromPeer string, req MsgDoneRequest) MsgDoneResponse {
	now := e.now().UTC()
	peers := e.enabledPeerIDs()
	defer e.signalLoop()
	e.mu.Lock()
	defer e.mu.Unlock()
	rec, ok := e.msgs[req.ID]
	if !ok || rec.conflict {
		return MsgDoneResponse{}
	}
	before := countTerminal(rec.msg.Deliveries)
	if e.mergeDeliveriesLocked(rec, req.Deliveries, req.Turn) {
		e.afterRemoteStatesLocked(rec, before, fromPeer, peers, now)
	}
	return MsgDoneResponse{}
}

// HandleMsgState devuelve el estado conocido de los IDs solicitados (L3, L5, L11).
// Omite los desconocidos según contratos.md 3.3.
func (e *Engine) HandleMsgState(fromPeer string, req MsgStateRequest) MsgStateResponse {
	_ = fromPeer
	now := e.now().UTC()
	resp := MsgStateResponse{Messages: []MsgStateItem{}}
	add := func(m *model.Message) {
		// M5: la respuesta no lleva fecha; si la clave pudo reutilizarse, se calla.
		if e.mayBeSuperseded(m, now) {
			return
		}
		resp.Messages = append(resp.Messages, MsgStateItem{
			ID:         m.ID,
			Turn:       m.Turn,
			Owner:      m.Owner,
			Deliveries: currentDeliveries(m),
		})
	}
	for _, id := range e.statesInMemory(req.IDs, add) {
		if e.store == nil {
			break
		}
		if m, ok, err := e.store.GetMessage(id); err == nil && ok {
			add(&m)
		}
	}
	return resp
}

// statesInMemory pasa a add los mensajes que están en memoria y devuelve los demás ID.
func (e *Engine) statesInMemory(ids []string, add func(m *model.Message)) (missing []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, id := range ids {
		rec, ok := e.msgs[id]
		if !ok {
			missing = append(missing, id)
		} else if !rec.conflict {
			add(&rec.msg)
		}
	}
	return missing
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
