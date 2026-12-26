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
		nodeID:    nodeID,
		secret:    append([]byte(nil), secret...),
		expiresAt: expiresAt,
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
	if httpClient == nil {
		httpClient = &http.Client{}
	}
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

	// Adoptar la clave recibida (conservar anterior hasta completar recifrado, N14).
	if err := c.adoptKeyAndReencrypt(jr.Epoch, jr.RotatedBy, jr.Key, true); err != nil {
		return RejoinResult{}, err
	}
	// Fusionar registros recibidos con R4/R5.
	c.applyRemoteRecords(jr.Records)

	c.mu.Lock()
	c.removed = false
	for _, ps := range c.peers {
		ps.rejoinRequired = false
	}
	c.mu.Unlock()

	// N6: pedir digest de inmediato.
	go c.SyncDigestAll(c.baseCtx())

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
	if targetID == c.nodeID {
		return RotationStatus{}, ErrCannotRemoveSelf
	}
	if c.store != nil && c.store.IsReadOnly() {
		return RotationStatus{}, ErrReadOnly
	}
	target, ok := c.state.Snapshot().NodeByID(targetID)
	if !ok {
		return RotationStatus{}, ErrNodeNotFound
	}

	// N9: marcar el nodo como borrado en la configuración.
	nodeRec, err := c.state.EditLocal(model.KindNode, targetID, func(cur model.Record) (any, bool, error) {
		var d model.NodeData
		if err := json.Unmarshal(cur.Data, &d); err != nil {
			return nil, false, err
		}
		return d, true, nil
	})
	if err != nil {
		return RotationStatus{}, err
	}

	// N9: avisar al nodo retirado con la clave vieja (mejor esfuerzo, 3 segundos).
	if target.Data.URL != nil && *target.Data.URL != "" {
		notifyCtx, cancel := context.WithTimeout(ctx, c.notifyTimeout)
		_ = c.pushRecordsToPeer(notifyCtx, targetID, *target.Data.URL, []model.Record{nodeRec})
		cancel()
	}

	return c.startRotation(targetID)
}

func (c *Cluster) startRotation(removedNode string) (RotationStatus, error) {
	newKey, err := keyring.GenerateClusterKey()
	if err != nil {
		return RotationStatus{}, err
	}
	newEpoch := c.kr.Epoch() + 1

	// Adoptar la clave nueva conservando la anterior para poder cifrar los sobres key_rotate (N10).
	if err := c.adoptKeyAndReencrypt(newEpoch, c.nodeID, newKey, false); err != nil {
		return RotationStatus{}, err
	}

	peers := c.activePeers()
	pending := make(map[string]bool, len(peers))
	for _, p := range peers {
		pending[p.Record.ID] = true
	}

	rotCtx, rotCancel := context.WithCancel(c.baseCtx())
	rot := &activeRotation{
		epoch:       newEpoch,
		rotatedBy:   c.nodeID,
		newKey:      append([]byte(nil), newKey...),
		removedNode: removedNode,
		pending:     pending,
		failed:      make(map[string]bool),
		cancel:      rotCancel,
	}

	c.mu.Lock()
	if c.rotation != nil && c.rotation.cancel != nil {
		c.rotation.cancel()
	}
	c.rotation = rot
	c.mu.Unlock()

	status := c.rotationSnapshotLocked(rot)

	if len(pending) > 0 {
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.runRotationLoop(rotCtx, rot)
		}()
	} else {
		// No quedan otros nodos: podemos limpiar la clave anterior enseguida.
		c.clearPreviousKey()
	}
	return status, nil
}

func (c *Cluster) runRotationLoop(ctx context.Context, rot *activeRotation) {
	deadline := c.now().Add(c.rotateMaxDuration)
	for {
		c.sendRotationRound(ctx, rot)

		c.mu.RLock()
		stillPending := len(rot.pending)
		isCurrent := c.rotation == rot
		c.mu.RUnlock()

		if !isCurrent || stillPending == 0 {
			if isCurrent {
				c.clearPreviousKey()
			}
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
			}
			c.mu.Unlock()
			c.clearPreviousKey()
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
	resp, err := c.sendToNode(ctx, peerID, *nv.Data.URL, c.requestTimeout, true, OpKeyRotate, req)
	if err != nil || !resp.OK {
		return
	}
	var out KeyRotateResponse
	if err := json.Unmarshal(resp.Body, &out); err != nil {
		return
	}
	if keyring.CompareRotation(out.Epoch, out.RotatedBy, rot.epoch, rot.rotatedBy) >= 0 {
		c.mu.Lock()
		if c.rotation == rot {
			delete(rot.pending, peerID)
			delete(rot.failed, peerID)
		}
		c.mu.Unlock()
	}
}

func (c *Cluster) handleKeyRotate(env Envelope, senderNode model.NodeData, body json.RawMessage) (Response, bool) {
	var req KeyRotateRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return Response{}, false
	}
	if req.Epoch == 0 || req.RotatedBy == "" {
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

	// N12: adoptar si (epoch, rotated_by) es mayor que el actual.
	if keyring.CompareRotation(req.Epoch, req.RotatedBy, c.kr.Epoch(), c.kr.RotatedBy()) > 0 {
		// Comprobar N13: ¿teníamos una rotación propia perdedora cuyo nodo retirado
		// sigue activo en la lista de nodos ganadora?
		var needRerotate string
		c.mu.Lock()
		prevRot := c.rotation
		if prevRot != nil && prevRot.cancel != nil {
			prevRot.cancel()
		}
		c.rotation = nil
		if prevRot != nil && prevRot.removedNode != "" {
			for _, rec := range req.Records {
				if rec.Kind == model.KindNode && rec.ID == prevRot.removedNode && !rec.Deleted {
					needRerotate = prevRot.removedNode
					break
				}
			}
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

		// N14: escribir cluster.key con actual + anterior y recifrar SQLite.
		if err := c.adoptKeyAndReencrypt(req.Epoch, req.RotatedBy, newKey, false); err != nil {
			c.logger.Error("no se pudo adoptar la nueva clave del clúster", "epoch", req.Epoch, "error", err.Error())
			return Response{}, false
		}

		// N13: si perdimos la carrera y el nodo que retiramos sigue vivo, volver a rotar con época + 1.
		if needRerotate != "" {
			if _, ok := c.state.Snapshot().NodeByID(needRerotate); ok {
				_, _ = c.state.EditLocal(model.KindNode, needRerotate, func(cur model.Record) (any, bool, error) {
					var d model.NodeData
					_ = json.Unmarshal(cur.Data, &d)
					return d, true, nil
				})
			}
			go func(target string) {
				_, _ = c.startRotation(target)
			}(needRerotate)
		}
	}

	raw, err := json.Marshal(KeyRotateResponse{
		Epoch:     c.kr.Epoch(),
		RotatedBy: c.kr.RotatedBy(),
	})
	if err != nil {
		return Response{}, false
	}
	return Response{OK: true, Body: raw}, true
}

func (c *Cluster) adoptKeyAndReencrypt(epoch uint64, rotatedBy string, newKey []byte, clearPrevAfter bool) error {
	// Si la época ya es mayor o igual pero es una readmisión (N8), forzar la actualización.
	adopted, err := c.kr.Rotate(epoch, rotatedBy, newKey)
	if err != nil {
		return fmt.Errorf("rotar llavero: %w", err)
	}
	if !adopted && !clearPrevAfter {
		return nil
	}
	// N14: primero guardar cluster.key con la clave actual y la anterior.
	if c.keyPath != "" {
		if err := c.kr.SaveFile(c.keyPath); err != nil {
			return fmt.Errorf("guardar cluster.key tras rotación: %w", err)
		}
	}
	// Luego recifrar secretos, mensajes y clave privada en una transacción.
	if c.store != nil && !c.store.IsReadOnly() {
		c.store.SetKeyring(c.kr)
		if _, err := c.store.ReencryptAll(); err != nil {
			return fmt.Errorf("recifrar almacén tras rotación: %w", err)
		}
	}
	if clearPrevAfter {
		c.clearPreviousKey()
	}
	return nil
}

func (c *Cluster) clearPreviousKey() {
	c.kr.ClearPrevious()
	if c.keyPath != "" {
		if err := c.kr.SaveFile(c.keyPath); err != nil {
			c.logger.Error("no se pudo actualizar cluster.key tras limpiar clave anterior", "error", err.Error())
		}
	}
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
