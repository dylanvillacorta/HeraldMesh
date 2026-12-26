package cluster

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// CreateInvite genera una invitación de un solo uso válida por 15 minutos (N1, N2, N3, N7).
func (c *Cluster) CreateInvite(nodeID, nodeURL string, rejoin bool) (InviteResult, error) {
	if c.IsRemoved() {
		return InviteResult{}, ErrNodeRemoved
	}
	if c.store == nil {
		return InviteResult{}, fmt.Errorf("almacén no disponible para guardar invitaciones")
	}
	if c.store.IsReadOnly() {
		return InviteResult{}, ErrReadOnly
	}
	// N1: el nodo que invita debe tener dirección pública.
	self, ok := c.state.Snapshot().NodeByID(c.nodeID)
	if !ok || self.Data.URL == nil || *self.Data.URL == "" {
		return InviteResult{}, ErrPublicURLRequired
	}
	if err := model.ValidateNodeID(nodeID); err != nil {
		return InviteResult{}, err
	}
	if nodeID == c.nodeID {
		return InviteResult{}, ErrNodeExists
	}
	// N2: validar dirección del nodo invitado.
	if err := model.ValidateNodeURL(nodeURL); err != nil {
		return InviteResult{}, err
	}
	// N7: no se puede invitar con el nombre de un nodo activo salvo readmisión.
	if _, exists := c.state.Snapshot().NodeByID(nodeID); exists && !rejoin {
		return InviteResult{}, ErrNodeExists
	}

	secret, err := GenerateInviteSecret()
	if err != nil {
		return InviteResult{}, err
	}
	now := c.now().UTC()
	expiresAt := now.Add(InviteTTL)
	inv := model.Invite{
		SecretHash: HashInviteSecret(secret),
		NodeID:     nodeID,
		URL:        nodeURL,
		ExpiresAt:  model.FormatTime(expiresAt),
	}
	if err := c.store.SaveInvite(inv); err != nil {
		return InviteResult{}, fmt.Errorf("guardar invitación: %w", err)
	}

	code, err := EncodeInviteCode(*self.Data.URL, c.nodeID, nodeID, secret)
	if err != nil {
		return InviteResult{}, err
	}

	// N3: una invitación nueva para el mismo nombre anula la anterior también en memoria.
	joinKeyID := keyring.JoinKeyID(secret)
	c.mu.Lock()
	for k, v := range c.inviteSecrets {
		if v.nodeID == nodeID || !now.Before(v.expiresAt) {
			delete(c.inviteSecrets, k)
		}
	}
	c.inviteSecrets[joinKeyID] = inviteSecretEntry{
		nodeID:     nodeID,
		secretHash: inv.SecretHash,
		secret:     append([]byte(nil), secret...),
		expiresAt:  expiresAt,
	}
	c.mu.Unlock()

	return InviteResult{
		NodeID:    nodeID,
		URL:       nodeURL,
		Code:      code,
		ExpiresAt: inv.ExpiresAt,
	}, nil
}

// DeleteInvite anula una invitación pendiente para nodeID.
func (c *Cluster) DeleteInvite(nodeID string) error {
	if c.store == nil {
		return ErrInviteNotFound
	}
	if c.store.IsReadOnly() {
		return ErrReadOnly
	}
	if err := c.store.DeleteInvite(nodeID); err != nil {
		return err
	}
	c.mu.Lock()
	for k, v := range c.inviteSecrets {
		if v.nodeID == nodeID {
			delete(c.inviteSecrets, k)
		}
	}
	c.mu.Unlock()
	return nil
}

// PerformJoin ejecuta el intercambio cifrado join contra el nodo invitador (N4, N5).
// Se usa tanto desde internal/setup (nodo sin configurar) como desde Rejoin (N8).
func PerformJoin(ctx context.Context, httpClient *http.Client, now func() time.Time, inviteCode string, pubKey []byte) (JoinClientResult, error) {
	httpClient = withNoRedirects(httpClient)
	if now == nil {
		now = time.Now
	}
	if len(pubKey) != 32 {
		return JoinClientResult{}, fmt.Errorf("clave pública X25519 inválida")
	}
	payload, secret, err := DecodeInviteCode(inviteCode)
	if err != nil {
		return JoinClientResult{}, fmt.Errorf("%w: %v", ErrInvalidInvite, err)
	}
	joinKey, err := keyring.DeriveJoinKey(secret)
	if err != nil {
		return JoinClientResult{}, err
	}
	joinKeyID := keyring.JoinKeyID(secret)

	reqBody, err := json.Marshal(JoinRequest{PublicKey: base64.StdEncoding.EncodeToString(pubKey)})
	if err != nil {
		return JoinClientResult{}, err
	}
	pt, err := json.Marshal(Request{Op: OpJoin, Body: reqBody})
	if err != nil {
		return JoinClientResult{}, err
	}
	reqID, err := GenerateRequestID()
	if err != nil {
		return JoinClientResult{}, err
	}
	nonce, err := GenerateNonce()
	if err != nil {
		return JoinClientResult{}, err
	}
	ts := now().UTC().UnixMilli()
	env, err := SealEnvelope(joinKey, syncDirRequest, joinKeyID, OpJoin, payload.Inviter, ts, reqID, nonce, pt)
	if err != nil {
		return JoinClientResult{}, err
	}
	envBytes, err := json.Marshal(env)
	if err != nil {
		return JoinClientResult{}, err
	}

	reqCtx, cancel := context.WithTimeout(ctx, DefaultTimeout)
	defer cancel()
	endpoint := strings.TrimRight(payload.URL, "/") + "/sync"
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(envBytes))
	if err != nil {
		return JoinClientResult{}, fmt.Errorf("%w: %v", ErrJoinFailed, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	httpResp, err := httpClient.Do(httpReq)
	if err != nil {
		return JoinClientResult{}, fmt.Errorf("%w: %v", ErrJoinFailed, err)
	}
	defer httpResp.Body.Close()

	if httpResp.StatusCode == http.StatusNotFound {
		return JoinClientResult{}, fmt.Errorf("%w: invitación rechazada o caducada", ErrJoinFailed)
	}
	if httpResp.StatusCode != http.StatusOK {
		return JoinClientResult{}, fmt.Errorf("%w: estado HTTP %d", ErrJoinFailed, httpResp.StatusCode)
	}

	respBytes, err := io.ReadAll(io.LimitReader(httpResp.Body, MaxEnvelopeBytes+1))
	if err != nil || len(respBytes) > MaxEnvelopeBytes {
		return JoinClientResult{}, fmt.Errorf("%w: respuesta ilegible", ErrJoinFailed)
	}
	var respEnv Envelope
	if err := json.Unmarshal(respBytes, &respEnv); err != nil || !validateEnvelopeShape(respEnv) {
		return JoinClientResult{}, fmt.Errorf("%w: sobre de respuesta inválido", ErrJoinFailed)
	}
	if respEnv.KeyID != joinKeyID || respEnv.From != payload.Inviter || respEnv.To != OpJoin || respEnv.ID != reqID {
		return JoinClientResult{}, fmt.Errorf("%w: respuesta no coincide con la petición", ErrJoinFailed)
	}
	respPlain, err := OpenEnvelope(joinKey, syncDirResponse, respEnv)
	if err != nil {
		return JoinClientResult{}, fmt.Errorf("%w: fallo al autenticar respuesta", ErrJoinFailed)
	}
	var resp Response
	if err := json.Unmarshal(respPlain, &resp); err != nil || !resp.OK {
		return JoinClientResult{}, fmt.Errorf("%w: respuesta de unión inválida", ErrJoinFailed)
	}
	var jr JoinResponse
	if err := json.Unmarshal(resp.Body, &jr); err != nil {
		return JoinClientResult{}, fmt.Errorf("%w: cuerpo de unión inválido", ErrJoinFailed)
	}
	if jr.NodeID != payload.NodeID || jr.Epoch == 0 || jr.RotatedBy == "" {
		return JoinClientResult{}, fmt.Errorf("%w: metadatos de unión inválidos", ErrJoinFailed)
	}
	clusterKey, err := decodeStrictBase64(jr.Key)
	if err != nil || len(clusterKey) != keyring.KeySize {
		return JoinClientResult{}, fmt.Errorf("%w: clave de clúster recibida inválida", ErrJoinFailed)
	}
	return JoinClientResult{
		NodeID:    jr.NodeID,
		URL:       jr.URL,
		Epoch:     jr.Epoch,
		RotatedBy: jr.RotatedBy,
		Key:       clusterKey,
		Records:   jr.Records,
	}, nil
}

// Rejoin permite a un nodo ya configurado volver a unirse con un código nuevo,
// conservando sus mensajes y fusionando la configuración con R4 y R5 (N8).
func (c *Cluster) Rejoin(ctx context.Context, inviteCode string) (RejoinResult, error) {
	if c.store != nil && c.store.IsReadOnly() {
		return RejoinResult{}, ErrReadOnly
	}
	_, pub, err := derivePubFromPriv(c.privKey)
	if err != nil {
		return RejoinResult{}, err
	}
	jr, err := PerformJoin(ctx, c.httpClient, c.now, inviteCode, pub)
	if err != nil {
		return RejoinResult{}, err
	}
	if jr.NodeID != c.nodeID {
		return RejoinResult{}, fmt.Errorf("%w: el código es para el nodo %s, no para %s", ErrInvalidInvite, jr.NodeID, c.nodeID)
	}

	// Adoptar SIEMPRE la clave recibida (incluso si nuestra época local era mayor, N8).
	c.rotMu.Lock()
	now := c.now().UTC()
	prevKey := c.kr.CurrentKey()
	if c.keyPath != "" {
		candKR, kErr := keyring.New(jr.Epoch, jr.RotatedBy, jr.Key, prevKey)
		if kErr != nil {
			c.rotMu.Unlock()
			return RejoinResult{}, fmt.Errorf("preparar llavero de readmisión: %w", kErr)
		}
		candKR.SetPreviousAdoptedAt(now)
		if sErr := candKR.SaveFile(c.keyPath); sErr != nil {
			c.rotMu.Unlock()
			return RejoinResult{}, fmt.Errorf("guardar cluster.key en readmisión: %w", sErr)
		}
	}
	if err := c.kr.ForceRotateAt(jr.Epoch, jr.RotatedBy, jr.Key, now); err != nil {
		c.rotMu.Unlock()
		return RejoinResult{}, fmt.Errorf("adoptar clave en readmisión: %w", err)
	}
	c.mu.Lock()
	if c.rotation != nil && c.rotation.cancel != nil {
		c.rotation.cancel()
	}
	c.rotation = nil
	c.pendingKeySave = false
	c.keyPersistErr = ""
	c.removed = false
	for _, ps := range c.peers {
		ps.rejoinRequired = false
	}
	c.mu.Unlock()

	if c.store != nil && !c.store.IsReadOnly() {
		c.store.SetKeyring(c.kr)
		if _, err := c.store.ReencryptAll(); err != nil {
			c.mu.Lock()
			c.pendingReencrypt = true
			c.reencryptErr = err.Error()
			c.mu.Unlock()
			c.logger.Warn("recifrado tras readmisión falló; se reintentará", "error", err.Error())
		} else {
			c.mu.Lock()
			c.pendingReencrypt = false
			c.reencryptErr = ""
			c.mu.Unlock()
		}
		// Si no queda nada cifrado con la clave obsoleta, limpiarla para no aceptarla en key_rotate.
		if needs, nErr := c.store.NeedsReencrypt(); nErr == nil && !needs {
			c.forceClearPreviousKeyLocked()
		}
	} else {
		c.forceClearPreviousKeyLocked()
	}
	c.rotMu.Unlock()

	// Fusionar registros recibidos con R4/R5.
	c.applyRemoteRecords(jr.Records)

	// N6: pedir digest de inmediato.
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.SyncDigestAll(c.baseCtx())
	}()

	nodes := c.state.Snapshot().Nodes()
	ids := make([]string, 0, len(nodes))
	for _, nv := range nodes {
		ids = append(ids, nv.Record.ID)
	}
	return RejoinResult{NodeID: c.nodeID, Nodes: ids}, nil
}

// RemoveNode retira otro nodo, genera una clave nueva con época + 1 y la reparte
// con key_rotate durante hasta 2 minutos (N9, N10, N11, N13, N14).
func (c *Cluster) RemoveNode(ctx context.Context, targetID string) (RotationStatus, error) {
	if c.IsRemoved() {
		return RotationStatus{}, ErrNodeRemoved
	}
	if targetID == c.nodeID {
		return RotationStatus{}, ErrCannotRemoveSelf
	}
	if c.store != nil && c.store.IsReadOnly() {
		return RotationStatus{}, ErrReadOnly
	}

	c.rotMu.Lock()
	if c.IsRemoved() {
		c.rotMu.Unlock()
		return RotationStatus{}, ErrNodeRemoved
	}
	target, ok := c.state.Snapshot().NodeByID(targetID)
	if !ok {
		c.rotMu.Unlock()
		return RotationStatus{}, ErrNodeNotFound
	}

	status, oldKeyID, oldKey, nodeRec, err := c.initiateRotationLocked(targetID, true, nil)
	c.rotMu.Unlock()
	if err != nil {
		return RotationStatus{}, err
	}

	// N9: avisar al nodo retirado con la clave vieja (mejor esfuerzo, 3 segundos), fuera de rotMu.
	if target.Data.URL != nil && *target.Data.URL != "" && nodeRec != nil {
		notifyCtx, cancel := context.WithTimeout(ctx, c.notifyTimeout)
		_, _ = c.sendToNodeWithKey(notifyCtx, targetID, *target.Data.URL, c.notifyTimeout, false, oldKeyID, oldKey, OpConfigPush, ConfigPushRequest{Records: []model.Record{*nodeRec}})
		cancel()
	}

	return status, nil
}

func (c *Cluster) initiateRotationLocked(removedNode string, deleteNode bool, carryPeerKeys map[string]peerKeyInfo) (RotationStatus, string, []byte, *model.Record, error) {
	// N14: no iniciar otra rotación mientras queden datos cifrados con la clave anterior.
	if c.store != nil && !c.store.IsReadOnly() {
		needs, err := c.store.NeedsReencrypt()
		if err != nil {
			return RotationStatus{}, "", nil, nil, fmt.Errorf("comprobar recifrado pendiente: %w", err)
		}
		if needs {
			return RotationStatus{}, "", nil, nil, ErrReencryptPending
		}
	}

	newKey, err := keyring.GenerateClusterKey()
	if err != nil {
		return RotationStatus{}, "", nil, nil, err
	}
	oldEpoch, _, oldKey := c.kr.Snapshot()
	oldKeyID := keyring.KeyID(oldKey)
	newEpoch := oldEpoch + 1
	now := c.now().UTC()

	// N14: quien inicia la rotación escribe cluster.key primero; si falla, cancela sin cambiar nada.
	if c.keyPath != "" {
		candKR, err := keyring.New(newEpoch, c.nodeID, newKey, oldKey)
		if err != nil {
			return RotationStatus{}, "", nil, nil, fmt.Errorf("preparar llavero de rotación: %w", err)
		}
		candKR.SetPreviousAdoptedAt(now)
		if err := candKR.SaveFile(c.keyPath); err != nil {
			return RotationStatus{}, "", nil, nil, fmt.Errorf("guardar cluster.key antes de rotar: %w", err)
		}
	}

	var deletedRec *model.Record
	if deleteNode && removedNode != "" {
		rec, err := c.state.EditLocal(model.KindNode, removedNode, func(cur model.Record) (any, bool, error) {
			var d model.NodeData
			if err := json.Unmarshal(cur.Data, &d); err != nil {
				return nil, false, err
			}
			return d, true, nil
		})
		if err != nil {
			// Revertir cluster.key si no se pudo marcar el nodo como borrado.
			if c.keyPath != "" {
				_ = c.kr.SaveFile(c.keyPath)
			}
			return RotationStatus{}, "", nil, nil, err
		}
		deletedRec = &rec
	}

	// Confirmar la clave nueva en memoria (la anterior se conserva N14: 3 minutos y para repartir key_rotate).
	if _, err := c.kr.RotateAt(newEpoch, c.nodeID, newKey, now); err != nil {
		if c.keyPath != "" {
			_ = c.kr.SaveFile(c.keyPath)
		}
		return RotationStatus{}, "", nil, nil, fmt.Errorf("rotar llavero: %w", err)
	}
	c.mu.Lock()
	c.pendingKeySave = false
	c.keyPersistErr = ""
	prevRot := c.rotation
	c.mu.Unlock()

	// N14: si falla el recifrado, la rotación sigue y el recifrado se reintenta.
	c.tryReencrypt()

	peers := c.activePeers()
	pending := make(map[string]bool, len(peers))
	peerKeys := make(map[string]peerKeyInfo, len(peers))
	for _, p := range peers {
		pid := p.Record.ID
		pending[pid] = true
		// N13: si ya había una rotación en curso y este nodo no confirmó, usar la última clave que ese nodo tiene.
		if prevRot != nil && prevRot.pending[pid] {
			if pk, ok := prevRot.peerKeys[pid]; ok && len(pk.key) == keyring.KeySize {
				peerKeys[pid] = peerKeyInfo{keyID: pk.keyID, key: append([]byte(nil), pk.key...)}
				continue
			}
		}
		if carryPeerKeys != nil {
			if pk, ok := carryPeerKeys[pid]; ok && len(pk.key) == keyring.KeySize {
				peerKeys[pid] = peerKeyInfo{keyID: pk.keyID, key: append([]byte(nil), pk.key...)}
				continue
			}
		}
		peerKeys[pid] = peerKeyInfo{keyID: oldKeyID, key: append([]byte(nil), oldKey...)}
	}

	rotCtx, rotCancel := context.WithCancel(c.baseCtx())
	rot := &activeRotation{
		epoch:       newEpoch,
		rotatedBy:   c.nodeID,
		newKey:      append([]byte(nil), newKey...),
		removedNode: removedNode,
		pending:     pending,
		failed:      make(map[string]bool),
		peerKeys:    peerKeys,
		cancel:      rotCancel,
	}

	c.mu.Lock()
	if c.rotation != nil && c.rotation.cancel != nil {
		c.rotation.cancel()
	}
	if len(pending) > 0 {
		c.rotation = rot
	} else {
		c.rotation = nil
	}
	status := c.rotationSnapshotLocked(rot)
	c.mu.Unlock()

	if len(pending) > 0 {
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.runRotationLoop(rotCtx, rot)
		}()
	} else {
		rotCancel()
	}
	return status, oldKeyID, oldKey, deletedRec, nil
}

func (c *Cluster) runRotationLoop(ctx context.Context, rot *activeRotation) {
	deadline := c.now().Add(c.rotateMaxDuration)
	for {
		c.sendRotationRound(ctx, rot)

		c.mu.Lock()
		isCurrent := c.rotation == rot && !rot.rerotating
		stillPending := len(rot.pending)
		if isCurrent && stillPending == 0 {
			if len(rot.failed) == 0 {
				c.rotation = nil
			} else {
				rot.removedNode = ""
				rot.cancel = nil
			}
		}
		c.mu.Unlock()

		if !isCurrent || stillPending == 0 {
			return
		}
		if !c.now().Before(deadline) {
			// N11: marcar los nodos que no recibieron la clave como «debe volver a unirse».
			c.mu.Lock()
			if c.rotation == rot {
				for peerID := range rot.pending {
					rot.failed[peerID] = true
					c.peerLocked(peerID).rejoinRequired = true
					delete(rot.pending, peerID)
				}
				rot.removedNode = ""
				rot.cancel = nil
				if len(rot.failed) == 0 {
					c.rotation = nil
				}
			}
			c.mu.Unlock()
			return
		}

		timer := time.NewTimer(c.rotateRetryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (c *Cluster) sendRotationRound(ctx context.Context, rot *activeRotation) {
	c.mu.RLock()
	if c.rotation != rot {
		c.mu.RUnlock()
		return
	}
	targets := make([]string, 0, len(rot.pending))
	for peerID := range rot.pending {
		targets = append(targets, peerID)
	}
	c.mu.RUnlock()

	if len(targets) == 0 {
		return
	}

	nodeRecords := c.allNodeRecords()
	var wg sync.WaitGroup
	for _, peerID := range targets {
		wg.Add(1)
		go func(pid string) {
			defer wg.Done()
			c.sendKeyRotateToPeer(ctx, rot, pid, nodeRecords)
		}(peerID)
	}
	wg.Wait()
}

func (c *Cluster) sendKeyRotateToPeer(ctx context.Context, rot *activeRotation, peerID string, nodeRecords []model.Record) {
	nv, ok := c.state.Snapshot().NodeByID(peerID)
	if !ok || nv.Data.URL == nil || *nv.Data.URL == "" {
		return
	}
	recvPub, err := decodeStrictBase64(nv.Data.PublicKey)
	if err != nil || len(recvPub) != 32 {
		return
	}
	nonceB64, dataB64, err := keyring.WrapClusterKey(c.privKey, recvPub, c.nodeID, peerID, rot.epoch, rot.newKey)
	if err != nil {
		return
	}
	req := KeyRotateRequest{
		Epoch:     rot.epoch,
		RotatedBy: rot.rotatedBy,
		Wrapped:   WrappedKey{Nonce: nonceB64, Data: dataB64},
		Records:   nodeRecords,
	}
	c.mu.RLock()
	if c.rotation != rot {
		c.mu.RUnlock()
		return
	}
	pk := rot.peerKeys[peerID]
	c.mu.RUnlock()

	resp, err := c.sendToNodeWithKey(ctx, peerID, *nv.Data.URL, c.requestTimeout, true, pk.keyID, pk.key, OpKeyRotate, req)
	if err != nil || !resp.OK {
		return
	}
	var out KeyRotateResponse
	if err := json.Unmarshal(resp.Body, &out); err != nil {
		return
	}
	// N13: solo un par exactamente igual confirma que el nodo recibió esta rotación.
	// Si responde un par mayor, conoce una rotación ganadora que está por llegar.
	if keyring.CompareRotation(out.Epoch, out.RotatedBy, rot.epoch, rot.rotatedBy) == 0 {
		c.mu.Lock()
		if c.rotation == rot && !rot.rerotating {
			delete(rot.pending, peerID)
			delete(rot.failed, peerID)
			c.peerLocked(peerID).rejoinRequired = false
			if len(rot.pending) == 0 && len(rot.failed) == 0 {
				c.rotation = nil
			}
		}
		c.mu.Unlock()
		// Pedir el digest de inmediato al nodo recién actualizado.
		c.wg.Add(1)
		go func(pid, url string) {
			defer c.wg.Done()
			_ = c.syncDigestPeer(c.baseCtx(), pid, url)
		}(peerID, *nv.Data.URL)
	}
}

func (c *Cluster) handleKeyRotate(env Envelope, senderNode model.NodeData, body json.RawMessage) (Response, bool) {
	var req KeyRotateRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return Response{}, false
	}
	// N12: el nodo que rota debe ser el emisor del sobre.
	if req.Epoch == 0 || req.RotatedBy == "" || req.RotatedBy != env.From {
		return Response{}, false
	}
	// Solo aceptamos el par si la clave pública del emisor está en nuestro estado local
	// (no confiamos en body.Records para autenticar al emisor; evita que un nodo retirado
	// suplante a otro o fuerce una rotación).
	senderPub, err := decodeStrictBase64(senderNode.PublicKey)
	if err != nil || len(senderPub) != 32 {
		return Response{}, false
	}

	// N10: siempre validar el envoltorio X25519 antes de responder o adoptar.
	newKey, err := keyring.UnwrapClusterKey(c.privKey, senderPub, env.From, c.nodeID, req.Epoch, req.Wrapped.Nonce, req.Wrapped.Data)
	if err != nil {
		return Response{}, false
	}

	// N12: cada nodo ejecuta una sola rotación o adopción a la vez.
	c.rotMu.Lock()
	var needRerotate string
	var carryPeerKeys map[string]peerKeyInfo
	adopted := false

	curEpoch, curRotatedBy, _ := c.kr.Snapshot()
	if keyring.CompareRotation(req.Epoch, req.RotatedBy, curEpoch, curRotatedBy) > 0 {
		// Intentar recifrar antes de sustituir la clave anterior (si había alguna fila aún con la más vieja).
		if c.kr.HasPrevious() && c.store != nil && !c.store.IsReadOnly() {
			_, _ = c.store.ReencryptAll()
		}

		// Comprobar N13: solo considerar activa una rotación propia que todavía tenga pendientes.
		c.mu.Lock()
		prevRot := c.rotation
		if prevRot != nil && prevRot.cancel != nil {
			prevRot.cancel()
		}
		if prevRot != nil && len(prevRot.pending) > 0 {
			carryPeerKeys = make(map[string]peerKeyInfo, len(prevRot.pending))
			for pid := range prevRot.pending {
				// El emisor de esta rotación ganadora ya tiene newKey, no la clave vieja.
				if pid == env.From {
					continue
				}
				if pk, ok := prevRot.peerKeys[pid]; ok && len(pk.key) == keyring.KeySize {
					carryPeerKeys[pid] = peerKeyInfo{keyID: pk.keyID, key: append([]byte(nil), pk.key...)}
				}
			}
			if prevRot.removedNode != "" {
				for _, rec := range req.Records {
					if rec.Kind == model.KindNode && rec.ID == prevRot.removedNode && !rec.Deleted {
						needRerotate = prevRot.removedNode
						break
					}
				}
			}
		}
		if needRerotate != "" && prevRot != nil {
			// Mantener la rotación visible hasta que initiateRotationLocked la sustituya
			// atómicamente, evitando una ventana falsa con rotation == nil (N13).
			prevRot.rerotating = true
			prevRot.cancel = nil
		} else {
			c.rotation = nil
		}
		c.mu.Unlock()

		// Fusionar primero los registros de nodos recibidos en key_rotate para que
		// cualquier nodo retirado quede borrado antes de exponer la nueva época (C5, N10, N15).
		nodeRecs := make([]model.Record, 0, len(req.Records))
		for _, rec := range req.Records {
			if rec.Kind == model.KindNode {
				nodeRecs = append(nodeRecs, rec)
			}
		}
		c.applyRemoteRecords(nodeRecs)

		// N14: quien recibe la rotación la adopta en memoria aunque falle cluster.key,
		// avisa y reintenta la escritura cada 5 segundos.
		now := c.now().UTC()
		var rErr error
		adopted, rErr = c.kr.RotateAt(req.Epoch, req.RotatedBy, newKey, now)
		if rErr != nil {
			c.mu.Lock()
			if c.rotation == prevRot {
				c.rotation = nil
			}
			c.mu.Unlock()
			c.rotMu.Unlock()
			c.logger.Error("no se pudo adoptar la nueva clave del clúster", "epoch", req.Epoch, "error", rErr.Error())
			return Response{}, false
		}
		if c.keyPath != "" {
			if err := c.kr.SaveFile(c.keyPath); err != nil {
				c.recordKeyPersistErr(err)
			} else {
				c.mu.Lock()
				c.pendingKeySave = false
				c.keyPersistErr = ""
				c.mu.Unlock()
			}
		}

		// N14: si falla el recifrado, la rotación sigue y el recifrado se reintenta.
		c.tryReencrypt()

		// N13: si perdimos la carrera y el nodo que retiramos sigue vivo en la ganadora,
		// volver a rotar de forma atómica bajo rotMu antes de dejar c.rotation en nil.
		if needRerotate != "" {
			if c.IsRemoved() {
				c.mu.Lock()
				if c.rotation == prevRot {
					c.rotation = nil
				}
				c.mu.Unlock()
			} else if _, _, _, _, err := c.initiateRotationLocked(needRerotate, true, carryPeerKeys); err != nil {
				c.mu.Lock()
				if c.rotation == prevRot {
					c.rotation = nil
				}
				c.mu.Unlock()
				c.logger.Warn("no se pudo re-rotar tras perder rotación simultánea", "target", needRerotate, "error", err.Error())
			}
		}
	}
	respEpoch, respRotatedBy, _ := c.kr.Snapshot()
	c.rotMu.Unlock()

	if adopted && !c.IsRemoved() {
		// Avisar al emisor sincronizando digest con la clave nueva.
		c.wg.Add(1)
		go func(pid string) {
			defer c.wg.Done()
			if url, err := c.peerURL(pid); err == nil {
				_ = c.syncDigestPeer(c.baseCtx(), pid, url)
			}
		}(env.From)
	}

	raw, err := json.Marshal(KeyRotateResponse{
		Epoch:     respEpoch,
		RotatedBy: respRotatedBy,
	})
	if err != nil {
		return Response{}, false
	}
	return Response{OK: true, Body: raw}, true
}

func (c *Cluster) tryReencrypt() {
	if c.store == nil || c.store.IsReadOnly() {
		return
	}
	c.store.SetKeyring(c.kr)
	if _, err := c.store.ReencryptAll(); err != nil {
		c.mu.Lock()
		c.pendingReencrypt = true
		c.reencryptErr = err.Error()
		c.mu.Unlock()
		c.logger.Warn("recifrado tras rotación falló; se reintentará", "error", err.Error())
		return
	}
	c.mu.Lock()
	c.pendingReencrypt = false
	c.reencryptErr = ""
	c.mu.Unlock()
}

// clearPreviousKey solo borra la clave anterior si ya no queda nada cifrado con ella (N14).
func (c *Cluster) clearPreviousKey() {
	c.rotMu.Lock()
	defer c.rotMu.Unlock()
	c.clearPreviousKeyIfReencryptedLocked()
}

func (c *Cluster) maybeClearPreviousKeyLocked() {
	if !c.kr.HasPrevious() {
		return
	}
	c.mu.RLock()
	hasPendingRot := c.rotation != nil && len(c.rotation.pending) > 0
	pendingSave := c.pendingKeySave
	c.mu.RUnlock()
	if hasPendingRot || pendingSave {
		return
	}
	adoptedAt := c.kr.PreviousAdoptedAt()
	if adoptedAt.IsZero() {
		return
	}
	if c.now().UTC().Before(adoptedAt.Add(c.previousKeyTTL)) {
		return
	}
	c.clearPreviousKeyIfReencryptedLocked()
}

func (c *Cluster) clearPreviousKeyIfReencryptedLocked() {
	if !c.kr.HasPrevious() {
		return
	}
	if c.store != nil && !c.store.IsReadOnly() {
		needs, err := c.store.NeedsReencrypt()
		if err != nil || needs {
			return
		}
	}
	c.forceClearPreviousKeyLocked()
}

func (c *Cluster) forceClearPreviousKeyLocked() {
	if !c.kr.HasPrevious() {
		return
	}
	c.kr.ClearPrevious()
	if c.keyPath != "" {
		if err := c.kr.SaveFile(c.keyPath); err != nil {
			c.recordKeyPersistErr(err)
			return
		}
	}
	c.mu.Lock()
	c.pendingKeySave = false
	c.keyPersistErr = ""
	c.mu.Unlock()
}

func (c *Cluster) allNodeRecords() []model.Record {
	all := c.state.Snapshot().AllRecords()
	out := make([]model.Record, 0, 4)
	for _, r := range all {
		if r.Kind == model.KindNode {
			out = append(out, r)
		}
	}
	return out
}

func (c *Cluster) rotationSnapshotLocked(rot *activeRotation) RotationStatus {
	pending := make([]string, 0, len(rot.pending))
	for id := range rot.pending {
		pending = append(pending, id)
	}
	sort.Strings(pending)
	failed := make([]string, 0, len(rot.failed))
	for id := range rot.failed {
		failed = append(failed, id)
	}
	sort.Strings(failed)
	return RotationStatus{
		Epoch:   rot.epoch,
		Pending: pending,
		Failed:  failed,
	}
}
