package cluster

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// rejectSync es el único punto de rechazo para POST /sync (C5):
// responde siempre 404 con cuerpo vacío, sin distinguir el motivo.
func rejectSync(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusNotFound)
}

// ServeHTTP atiende POST /sync cumpliendo C4, C5, C6 y C10.
func (c *Cluster) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		rejectSync(w)
		return
	}

	rawBody, readOK := readSyncBody(w, r)
	if !readOK {
		rejectSync(w)
		return
	}

	// Unmarshal también rechaza cualquier contenido detrás del objeto y no copia el cuerpo.
	var env Envelope
	if err := json.Unmarshal(rawBody, &env); err != nil {
		rejectSync(w)
		return
	}
	if !validateEnvelopeShape(env) {
		rejectSync(w)
		return
	}

	// C5: receptor distinto del nodo propio -> 404.
	if env.To != c.nodeID {
		rejectSync(w)
		return
	}

	// Caso especial de invitación (N4).
	if env.From == OpJoin || strings.HasPrefix(env.KeyID, "join:") {
		c.serveJoin(w, r, env)
		return
	}

	// C5: key_id desconocido -> 404.
	syncKey, isPrevious, err := c.kr.SyncKeyForNode(env.KeyID, env.From)
	if err != nil {
		rejectSync(w)
		return
	}

	// C5: emisor desconocido o borrado -> 404.
	senderRec, exists := c.state.Snapshot().Record(model.KindNode, env.From)
	if !exists || senderRec.Deleted {
		rejectSync(w)
		return
	}
	var senderNode model.NodeData
	if err := json.Unmarshal(senderRec.Data, &senderNode); err != nil {
		rejectSync(w)
		return
	}

	// C4, C5: autenticar el sobre ANTES de comprobar hora e ID (para que un tercero
	// no pueda llenar la memoria de ID de repetición).
	plaintext, err := OpenEnvelope(syncKey, syncDirRequest, env)
	if err != nil {
		rejectSync(w)
		return
	}
	releaseSyncBody(r, &env)

	now := c.now().UTC()
	tsTime := time.UnixMilli(env.TS).UTC()

	// C6: rechazar peticiones anteriores al arranque del proceso.
	if tsTime.Before(c.startedAt) {
		rejectSync(w)
		return
	}
	// C5: desvío máximo de 60 segundos respecto a la hora propia.
	diff := now.Sub(tsTime)
	if diff < 0 {
		diff = -diff
	}
	if diff > MaxClockSkew {
		rejectSync(w)
		return
	}
	// C6: rechazar ID repetidos durante 150 segundos.
	if !c.replay.checkAndRemember(env.ID, now) {
		rejectSync(w)
		return
	}

	var req Request
	if err := json.Unmarshal(plaintext, &req); err != nil || req.Op == "" {
		rejectSync(w)
		return
	}

	// N12: key_rotate es la única operación que se acepta con la clave anterior.
	if isPrevious && req.Op != OpKeyRotate {
		rejectSync(w)
		return
	}
	// Si el emisor autenticó con la clave actual, confirmar que ya no requiere readmisión ni rotación pendiente.
	if !isPrevious {
		c.confirmPeerKey(env.From, env.KeyID)
	}

	var respPayload Response
	var ok bool
	// Recordar la clave exacta con la que llegó la petición para poder responder
	// incluso si handleKeyRotate realiza una rotación adicional en línea (N13).
	var reqRespKeyID string
	var reqRespKey []byte
	if isPrevious && req.Op == OpKeyRotate {
		if prevID, pk, hasPrev, pErr := c.kr.PreviousSyncKey(c.nodeID); pErr == nil && hasPrev && prevID == env.KeyID {
			reqRespKeyID = prevID
			reqRespKey = pk
		}
	}
	switch req.Op {
	case OpKeyRotate:
		respPayload, ok = c.handleKeyRotate(env, senderNode, req.Body)
	case OpConfigPush:
		respPayload, ok = c.handleConfigPush(req.Body)
	case OpConfigDigest:
		respPayload, ok = c.handleConfigDigest(req.Body)
	case OpMsgPut:
		respPayload, ok = c.handleMsgPut(r.Context(), env.From, req.Body)
	case OpMsgLease:
		respPayload, ok = c.handleMsgLease(r.Context(), env.From, req.Body)
	case OpMsgDone:
		respPayload, ok = c.handleMsgDone(r.Context(), env.From, req.Body)
	case OpMsgState:
		respPayload, ok = c.handleMsgState(r.Context(), env.From, req.Body)
	default:
		ok = false
	}

	if !ok {
		rejectSync(w)
		return
	}

	// C4: la respuesta invierte from/to, usa la clave del nodo que responde y el mismo ID.
	// Si la petición fue key_rotate con clave anterior, respondemos con la clave anterior
	// para que el emisor pueda descifrarla incluso si nuestra época local difiere.
	resKeyID := reqRespKeyID
	resKey := reqRespKey
	if resKey == nil {
		var kErr error
		resKeyID, resKey, kErr = c.kr.CurrentSyncKey(c.nodeID)
		if kErr != nil {
			rejectSync(w)
			return
		}
	}

	c.writeSealedResponse(w, resKey, resKeyID, env.From, env.ID, respPayload)
}

// readSyncBody devuelve el cuerpo. El puerto público lo entrega ya recibido y con la memoria acotada
// (C10); en ese caso se usa sin copiarlo.
func readSyncBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if whole, ok := r.Body.(interface{ Bytes() []byte }); ok {
		return whole.Bytes(), true
	}
	rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxEnvelopeBytes))
	return rawBody, err == nil
}

// releaseSyncBody suelta el cuerpo y su copia cifrada en cuanto el sobre está autenticado: lo que
// sigue puede tardar y no debe quitar memoria a otras peticiones (C10).
func releaseSyncBody(r *http.Request, env *Envelope) {
	env.Data = ""
	_ = r.Body.Close()
}

func (c *Cluster) serveJoin(w http.ResponseWriter, r *http.Request, env Envelope) {
	// N15: un nodo retirado no admite nuevos nodos.
	if c.IsRemoved() {
		rejectSync(w)
		return
	}
	if env.From != OpJoin || !strings.HasPrefix(env.KeyID, "join:") {
		rejectSync(w)
		return
	}

	c.mu.RLock()
	entry, ok := c.inviteSecrets[env.KeyID]
	c.mu.RUnlock()
	if !ok || len(entry.secret) != inviteSecretSize {
		rejectSync(w)
		return
	}

	joinKey, err := keyring.DeriveJoinKey(entry.secret)
	if err != nil {
		rejectSync(w)
		return
	}

	// C4, C5: autenticar ANTES de comprobar hora, repetición o consumir la invitación.
	plaintext, err := OpenEnvelope(joinKey, syncDirRequest, env)
	if err != nil {
		rejectSync(w)
		return
	}
	releaseSyncBody(r, &env)

	now := c.now().UTC()
	tsTime := time.UnixMilli(env.TS).UTC()
	if tsTime.Before(c.startedAt) {
		rejectSync(w)
		return
	}
	diff := now.Sub(tsTime)
	if diff < 0 {
		diff = -diff
	}
	if diff > MaxClockSkew {
		rejectSync(w)
		return
	}
	if !c.replay.checkAndRemember(env.ID, now) {
		rejectSync(w)
		return
	}
	if !now.Before(entry.expiresAt) {
		c.mu.Lock()
		delete(c.inviteSecrets, env.KeyID)
		c.mu.Unlock()
		rejectSync(w)
		return
	}

	var req Request
	if err := json.Unmarshal(plaintext, &req); err != nil || req.Op != OpJoin {
		rejectSync(w)
		return
	}
	var body JoinRequest
	if err := json.Unmarshal(req.Body, &body); err != nil {
		rejectSync(w)
		return
	}
	pubBytes, err := decodeStrictBase64(body.PublicKey)
	if err != nil || len(pubBytes) != 32 {
		rejectSync(w)
		return
	}

	// N4: marcar el código como usado ANTES de responder; si falla el disco, rechazar.
	secretHash := HashInviteSecret(entry.secret)
	if c.store == nil || c.store.IsReadOnly() {
		rejectSync(w)
		return
	}
	// N9: desde aquí hasta leer la clave que se entrega no puede retirarse ningún nodo.
	c.inviteMu.Lock()
	unlockInvites := sync.OnceFunc(c.inviteMu.Unlock)
	defer unlockInvites()
	c.mu.RLock()
	_, live := c.inviteSecrets[env.KeyID]
	c.mu.RUnlock()
	if !live {
		rejectSync(w)
		return
	}
	inv, consumed, err := c.store.ConsumeInvite(secretHash, now)
	if err != nil || !consumed {
		c.mu.Lock()
		delete(c.inviteSecrets, env.KeyID)
		c.mu.Unlock()
		rejectSync(w)
		return
	}
	c.mu.Lock()
	delete(c.inviteSecrets, env.KeyID)
	c.mu.Unlock()

	if inv.NodeID != entry.nodeID {
		rejectSync(w)
		return
	}

	// N6: crear o actualizar el registro del nodo nuevo con su clave pública y repartir con config_push.
	invURL := inv.URL
	nodeData := model.NodeData{
		URL:       &invURL,
		PublicKey: base64.StdEncoding.EncodeToString(pubBytes),
		Enabled:   true,
	}
	if _, err := c.state.PutLocal(model.KindNode, inv.NodeID, nodeData, false); err != nil {
		c.logger.Error("no se pudo registrar el nodo unido", "node_id", inv.NodeID, "error", err.Error())
		rejectSync(w)
		return
	}
	// Limpiar avisos de readmisión y rotación fallida tras completarse la unión/readmisión.
	c.confirmPeerKey(inv.NodeID, c.kr.CurrentKeyID())

	// Si el servicio aún no está arrancado, enviar el alta; si ya arrancó, la suscripción lo envía.
	if !c.disableAutoPush && !c.isStarted() {
		if rec, ok := c.state.Snapshot().Record(model.KindNode, inv.NodeID); ok {
			c.wg.Add(1)
			go func(pushRec model.Record) {
				defer c.wg.Done()
				c.PushRecords(c.baseCtx(), []model.Record{pushRec})
			}(rec)
		}
	}

	// N5: leer época, nodo que rota y clave en una sola instantánea atómica.
	epoch, rotatedBy, curKey := c.kr.Snapshot()
	jResp := JoinResponse{
		NodeID:    inv.NodeID,
		URL:       inv.URL,
		Epoch:     epoch,
		RotatedBy: rotatedBy,
		Key:       base64.StdEncoding.EncodeToString(curKey),
		Records:   c.state.Snapshot().AllRecords(),
	}
	unlockInvites()
	rawBody, err := json.Marshal(jResp)
	if err != nil {
		rejectSync(w)
		return
	}
	c.writeSealedResponse(w, joinKey, env.KeyID, env.From, env.ID, Response{OK: true, Body: rawBody})
}

func (c *Cluster) writeSealedResponse(w http.ResponseWriter, key []byte, keyID, to, reqID string, resp Response) {
	pt, err := json.Marshal(resp)
	if err != nil {
		rejectSync(w)
		return
	}
	nonce, err := GenerateNonce()
	if err != nil {
		rejectSync(w)
		return
	}
	ts := c.now().UTC().UnixMilli()
	env, err := SealEnvelope(key, syncDirResponse, keyID, c.nodeID, to, ts, reqID, nonce, pt)
	if err != nil {
		rejectSync(w)
		return
	}
	out, err := json.Marshal(env)
	if err != nil {
		rejectSync(w)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)
}

func (c *Cluster) handleConfigPush(body json.RawMessage) (Response, bool) {
	var req ConfigPushRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return Response{}, false
	}
	_, localWinners, _ := c.applyRemoteRecords(req.Records)
	if localWinners == nil {
		localWinners = []model.Record{}
	}
	raw, err := json.Marshal(ConfigPushResponse{Records: localWinners})
	if err != nil {
		return Response{}, false
	}
	return Response{OK: true, Body: raw}, true
}

func (c *Cluster) handleConfigDigest(body json.RawMessage) (Response, bool) {
	var req ConfigDigestRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return Response{}, false
	}
	send, want := c.state.RespondDigest(req.Entries)
	if send == nil {
		send = []model.Record{}
	}
	if want == nil {
		want = []model.DigestWant{}
	}
	raw, err := json.Marshal(ConfigDigestResponse{Records: send, Want: want})
	if err != nil {
		return Response{}, false
	}
	return Response{OK: true, Body: raw}, true
}

func (c *Cluster) handleMsgPut(ctx context.Context, fromNode string, body json.RawMessage) (Response, bool) {
	h := c.getMessageHandler()
	if h == nil {
		return Response{OK: false, Error: ErrMsgDisabled.Error()}, true
	}
	var req MsgPutRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return Response{}, false
	}
	if err := h.HandleMsgPut(ctx, fromNode, req.Message); err != nil {
		switch {
		case errors.Is(err, ErrMsgConflict):
			return Response{OK: false, Error: ErrMsgConflict.Error()}, true
		case errors.Is(err, ErrMsgFull):
			return Response{OK: false, Error: ErrMsgFull.Error()}, true
		case errors.Is(err, ErrMsgDisabled):
			return Response{OK: false, Error: ErrMsgDisabled.Error()}, true
		case errors.Is(err, ErrMsgStale):
			return Response{OK: false, Error: ErrMsgStale.Error()}, true
		default:
			return Response{OK: false, Error: err.Error()}, true
		}
	}
	raw, err := json.Marshal(MsgPutResponse{Stored: true})
	if err != nil {
		return Response{}, false
	}
	return Response{OK: true, Body: raw}, true
}

func (c *Cluster) handleMsgLease(ctx context.Context, fromNode string, body json.RawMessage) (Response, bool) {
	h := c.getMessageHandler()
	if h == nil {
		raw, _ := json.Marshal(MsgLeaseResponse{Unknown: []string{}, Stale: []MsgStaleItem{}})
		return Response{OK: true, Body: raw}, true
	}
	var req MsgLeaseRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return Response{}, false
	}
	unknown, stale := h.HandleMsgLease(ctx, fromNode, req.Items)
	if unknown == nil {
		unknown = []string{}
	}
	if stale == nil {
		stale = []MsgStaleItem{}
	}
	raw, err := json.Marshal(MsgLeaseResponse{Unknown: unknown, Stale: stale})
	if err != nil {
		return Response{}, false
	}
	return Response{OK: true, Body: raw}, true
}

func (c *Cluster) handleMsgDone(ctx context.Context, fromNode string, body json.RawMessage) (Response, bool) {
	h := c.getMessageHandler()
	var req MsgDoneRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return Response{}, false
	}
	if h != nil {
		h.HandleMsgDone(ctx, fromNode, req.ID, req.Turn, req.Deliveries)
	}
	return Response{OK: true, Body: json.RawMessage(`{}`)}, true
}

func (c *Cluster) handleMsgState(ctx context.Context, fromNode string, body json.RawMessage) (Response, bool) {
	h := c.getMessageHandler()
	var req MsgStateRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return Response{}, false
	}
	var msgs []MsgStateItem
	if h != nil {
		msgs = h.HandleMsgState(ctx, fromNode, req.IDs)
	}
	if msgs == nil {
		msgs = []MsgStateItem{}
	}
	raw, err := json.Marshal(MsgStateResponse{Messages: msgs})
	if err != nil {
		return Response{}, false
	}
	return Response{OK: true, Body: raw}, true
}
