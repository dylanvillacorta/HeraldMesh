package cluster

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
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

	c.inviteMu.Lock()
	defer c.inviteMu.Unlock()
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
	c.inviteMu.Lock()
	defer c.inviteMu.Unlock()
	if err := c.store.DeleteInvite(nodeID); err != nil {
		return err
	}
	c.forgetInviteSecretsLocked(nodeID)
	return nil
}

// cancelInvitesLocked anula las invitaciones sin usar de un nodo retirado (N9). Exige inviteMu. Basta
// con olvidar el secreto para que el código no valga, así que un fallo de disco no detiene el retiro:
// lo que quede en SQLite se borra al reiniciar (N3).
func (c *Cluster) cancelInvitesLocked(nodeID string) {
	c.forgetInviteSecretsLocked(nodeID)
	if c.store == nil || c.store.IsReadOnly() {
		return
	}
	if err := c.store.DeleteInvite(nodeID); err != nil {
		c.logger.Warn("no se pudieron borrar del disco las invitaciones anuladas de un nodo retirado", "node_id", nodeID, "error", err.Error())
	}
}

func (c *Cluster) forgetInviteSecretsLocked(nodeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, v := range c.inviteSecrets {
		if v.nodeID == nodeID {
			delete(c.inviteSecrets, k)
		}
	}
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
	// Un código para otro nombre se rechaza antes de usarlo: el nodo que invita daría de alta ese
	// nombre con la clave pública de este nodo y la invitación quedaría gastada.
	payload, _, err := DecodeInviteCode(inviteCode)
	if err != nil {
		return RejoinResult{}, fmt.Errorf("%w: %v", ErrInvalidInvite, err)
	}
	if payload.NodeID != c.nodeID {
		return RejoinResult{}, fmt.Errorf("%w: el código es para el nodo %s, no para %s", ErrInvalidInvite, payload.NodeID, c.nodeID)
	}
	// N14: comprobarlo antes de unirse, para no gastar una invitación que no se podría aprovechar.
	c.rotMu.Lock()
	err = c.ensureReencryptedLocked()
	c.rotMu.Unlock()
	if err != nil {
		return RejoinResult{}, err
	}

	_, pub, err := derivePubFromPriv(c.privKey)
	if err != nil {
		return RejoinResult{}, err
	}
	jr, err := PerformJoin(ctx, c.httpClient, c.now, inviteCode, pub)
	if err != nil {
		return RejoinResult{}, err
	}
	if err := c.adoptJoinedKey(jr); err != nil {
		return RejoinResult{}, err
	}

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

// adoptJoinedKey adopta SIEMPRE la clave recibida al volver a unirse (incluso si la época
// local era mayor, N8), fusiona los registros con R4 y R5 y aplica N13 y N14 como en key_rotate.
func (c *Cluster) adoptJoinedKey(jr JoinClientResult) error {
	c.rotMu.Lock()
	defer c.rotMu.Unlock()

	// N14: entre la comprobación previa y esta pudo llegar otra clave u otro fallo de disco.
	if err := c.ensureReencryptedLocked(); err != nil {
		return err
	}
	mustRerotate := c.receivedByRetired(jr.Records)
	now := c.now().UTC()
	if c.keyPath != "" {
		candKR, err := keyring.New(jr.Epoch, jr.RotatedBy, jr.Key, c.kr.CurrentKey())
		if err != nil {
			return fmt.Errorf("preparar llavero de readmisión: %w", err)
		}
		candKR.SetPreviousAdoptedAt(now)
		if err := candKR.SaveFile(c.keyPath); err != nil {
			// El archivo pudo quedar con cualquiera de los dos contenidos: se vuelve a escribir el vigente.
			c.recordKeyPersistErr(err)
			return fmt.Errorf("guardar cluster.key en readmisión: %w", err)
		}
	}
	// N9: con la clave nueva ya vigente, ningún código anterior puede valer para un nodo que los
	// registros recibidos dan por retirado.
	c.inviteMu.Lock()
	defer c.inviteMu.Unlock()
	if err := c.kr.ForceRotateAt(jr.Epoch, jr.RotatedBy, jr.Key, now); err != nil {
		return fmt.Errorf("adoptar clave en readmisión: %w", err)
	}
	c.mu.Lock()
	if c.rotation != nil && c.rotation.cancel != nil {
		c.rotation.cancel()
	}
	c.rotation = nil
	if mustRerotate {
		c.rotation = supersededRotation(nil, jr.Epoch, c.nodeID, true)
	}
	c.pendingRerotate = mustRerotate
	c.pendingKeySave = false
	c.keyPersistErr = ""
	c.removed = false
	for _, ps := range c.peers {
		ps.rejoinRequired = false
	}
	c.mu.Unlock()

	c.tryReencrypt()
	c.applyRemoteRecordsLocked(jr.Records)

	if mustRerotate {
		// N13: un nodo retirado aquí mientras estábamos aislados tiene la clave recién adoptada.
		c.rerotateLocked()
		return nil
	}
	// La clave obsoleta no es la anterior del clúster: si no queda nada cifrado con ella, no se
	// conserva, para no aceptarla en key_rotate.
	c.clearPreviousKeyIfReencryptedLocked()
	return nil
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

	status, oldKeyID, oldKey, nodeRec, err := c.initiateRotationLocked(targetID)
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

// initiateRotationLocked genera la clave siguiente y empieza a repartirla. Con removedNode vacío no
// borra a nadie: es la segunda rotación de N13, cuya marca de borrado ya existe.
func (c *Cluster) initiateRotationLocked(removedNode string) (RotationStatus, string, []byte, *model.Record, error) {
	// N14: la clave anterior se va a descartar; antes hay que recifrar lo que aún dependa de ella.
	if err := c.ensureReencryptedLocked(); err != nil {
		return RotationStatus{}, "", nil, nil, err
	}

	newKey, err := keyring.GenerateClusterKey()
	if err != nil {
		return RotationStatus{}, "", nil, nil, err
	}
	oldEpoch, _, oldKey := c.kr.Snapshot()
	olderKey := c.kr.PreviousKey()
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
			// El archivo pudo quedar con cualquiera de los dos contenidos: se vuelve a escribir el vigente.
			c.recordKeyPersistErr(err)
			return RotationStatus{}, "", nil, nil, fmt.Errorf("guardar cluster.key antes de rotar: %w", err)
		}
	}
	revertKeyFile := func() {
		if c.keyPath == "" {
			return
		}
		if err := c.kr.SaveFile(c.keyPath); err != nil {
			c.recordKeyPersistErr(err)
		}
	}

	var deletedRec *model.Record
	if removedNode != "" {
		c.inviteMu.Lock()
		rec, err := c.state.EditLocal(model.KindNode, removedNode, func(cur model.Record) (any, bool, error) {
			var d model.NodeData
			if err := json.Unmarshal(cur.Data, &d); err != nil {
				return nil, false, err
			}
			return d, true, nil
		})
		if err == nil {
			c.cancelInvitesLocked(removedNode)
		}
		c.inviteMu.Unlock()
		if err != nil {
			revertKeyFile()
			return RotationStatus{}, "", nil, nil, err
		}
		deletedRec = &rec
	}

	// Confirmar la clave nueva en memoria (la anterior se conserva N14: 3 minutos y para repartir key_rotate).
	if ok, err := c.kr.RotateAt(newEpoch, c.nodeID, newKey, now); err != nil || !ok {
		revertKeyFile()
		return RotationStatus{}, "", nil, nil, fmt.Errorf("rotar llavero a la época %d: %w", newEpoch, errors.Join(err, errRotationNotAdopted))
	}
	c.mu.Lock()
	c.pendingKeySave = false
	c.keyPersistErr = ""
	c.pendingRerotate = false
	c.mu.Unlock()

	// N14: si falla el recifrado, la rotación sigue y el recifrado se reintenta.
	c.tryReencrypt()

	status := c.launchRotation(newEpoch, newKey, oldKey, olderKey)
	return status, oldKeyID, oldKey, deletedRec, nil
}

// launchRotation empieza a repartir newKey a los nodos vivos. knownKeys son las claves que puede
// tener un nodo del que no se sabe nada más concreto, la más probable primero.
func (c *Cluster) launchRotation(epoch uint64, newKey []byte, knownKeys ...[]byte) RotationStatus {
	ctx, cancel := context.WithCancel(c.baseCtx())
	// N13: la lista que se envía y los nodos que reciben la clave salen de la misma instantánea,
	// y no cambian en los reintentos.
	snap := c.state.Snapshot()
	rot := &activeRotation{
		epoch:       epoch,
		rotatedBy:   c.nodeID,
		newKey:      append([]byte(nil), newKey...),
		nodeRecords: nodeRecordsOf(snap),
		pending:     make(map[string]bool),
		failed:      make(map[string]bool),
		peerKeys:    make(map[string][]peerKeyInfo),
		cancel:      cancel,
	}

	c.mu.Lock()
	prev := c.rotation
	for _, p := range c.activePeersOf(snap) {
		id := p.Record.ID
		rot.pending[id] = true
		rot.peerKeys[id] = candidateKeys(prev, id, rot.newKey, knownKeys)
	}
	if prev != nil && prev.cancel != nil {
		prev.cancel()
	}
	hasPending := len(rot.pending) > 0
	c.rotation = nil
	if hasPending {
		c.rotation = rot
	}
	status := c.rotationSnapshotLocked(rot)
	c.mu.Unlock()

	if !hasPending {
		cancel()
		return status
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer cancel()
		c.runRotationLoop(ctx, rot)
	}()
	return status
}

// candidateKeys reúne las claves con las que se puede abrir el sobre de key_rotate para un nodo (N13).
// A un nodo pendiente o fallido se le conserva la última que se le conocía; se añaden las demás que
// pudo recibir después, porque una respuesta perdida o la rotación de otro nodo no dejan saberlo.
func candidateKeys(prev *activeRotation, nodeID string, newKey []byte, known [][]byte) []peerKeyInfo {
	var out []peerKeyInfo
	add := func(key []byte) {
		if len(key) != keyring.KeySize || bytes.Equal(key, newKey) {
			return
		}
		id := keyring.KeyID(key)
		for _, k := range out {
			if k.keyID == id {
				return
			}
		}
		out = append(out, peerKeyInfo{keyID: id, key: append([]byte(nil), key...)})
	}
	if prev != nil && (prev.pending[nodeID] || prev.failed[nodeID]) {
		for _, k := range prev.peerKeys[nodeID] {
			add(k.key)
		}
	}
	for _, key := range known {
		add(key)
	}
	if prev != nil {
		add(prev.newKey)
	}
	return out
}

// supersededRotation resume la rotación propia cuando otra clave la reemplaza. Conserva los nodos
// que no la recibieron y las claves que se les conocen, para poder alcanzarlos en la siguiente (N13).
// Con rerotating queda visible hasta que la segunda rotación la sustituya; sin él, el reparto pasa a
// ser de quien ganó y solo se recuerdan los que ya habían fallado.
func supersededRotation(prev *activeRotation, epoch uint64, nodeID string, rerotating bool) *activeRotation {
	out := &activeRotation{
		epoch:      epoch,
		rotatedBy:  nodeID,
		pending:    make(map[string]bool),
		failed:     make(map[string]bool),
		peerKeys:   make(map[string][]peerKeyInfo),
		rerotating: rerotating,
	}
	if prev != nil {
		out.newKey = prev.newKey
		for id := range prev.failed {
			out.failed[id] = true
			out.peerKeys[id] = prev.peerKeys[id]
		}
		if rerotating {
			for id := range prev.pending {
				out.pending[id] = true
				out.peerKeys[id] = prev.peerKeys[id]
			}
		}
	}
	if !rerotating && len(out.failed) == 0 {
		return nil
	}
	return out
}

func (c *Cluster) runRotationLoop(ctx context.Context, rot *activeRotation) {
	deadline := c.now().Add(c.rotateMaxDuration)
	for {
		c.sendRotationRound(ctx, rot)

		c.mu.Lock()
		if c.rotation != rot {
			c.mu.Unlock()
			return
		}
		expired := !c.now().Before(deadline)
		if expired {
			// N11: marcar los nodos que no recibieron la clave como «debe volver a unirse».
			for peerID := range rot.pending {
				rot.failed[peerID] = true
				c.peerLocked(peerID).rejoinRequired = true
				delete(rot.pending, peerID)
			}
		}
		done := len(rot.pending) == 0
		c.settleRotationLocked()
		c.mu.Unlock()
		if done {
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

// settleRotationLocked olvida la rotación propia cuando ya no queda nadie pendiente ni fallido.
func (c *Cluster) settleRotationLocked() {
	rot := c.rotation
	if rot != nil && !rot.rerotating && len(rot.pending) == 0 && len(rot.failed) == 0 {
		c.rotation = nil
	}
}

// dropRemovedPeersLocked quita del reparto a los nodos retirados entretanto: ya no deben recibir la
// clave. Los demás siguen recibiendo la lista del principio, así que quien los retiró sabrá si la tienen.
func (c *Cluster) dropRemovedPeersLocked() {
	rot := c.rotation
	if rot == nil {
		return
	}
	snap := c.state.Snapshot()
	for _, set := range []map[string]bool{rot.pending, rot.failed} {
		for id := range set {
			if _, alive := snap.NodeByID(id); !alive {
				delete(set, id)
				c.peerLocked(id).rejoinRequired = false
			}
		}
	}
	c.settleRotationLocked()
}

func (c *Cluster) sendRotationRound(ctx context.Context, rot *activeRotation) {
	c.mu.Lock()
	if c.rotation != rot {
		c.mu.Unlock()
		return
	}
	c.dropRemovedPeersLocked()
	targets := make([]string, 0, len(rot.pending))
	for peerID := range rot.pending {
		targets = append(targets, peerID)
	}
	c.mu.Unlock()

	var wg sync.WaitGroup
	for _, peerID := range targets {
		wg.Add(1)
		go func(pid string) {
			defer wg.Done()
			c.sendKeyRotateToPeer(ctx, rot, pid)
		}(peerID)
	}
	wg.Wait()
}

func (c *Cluster) sendKeyRotateToPeer(ctx context.Context, rot *activeRotation, peerID string) {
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
		Records:   rot.nodeRecords,
	}

	var resp Response
	err = ErrUnauthorized
	for _, pk := range rot.peerKeys[peerID] {
		c.mu.RLock()
		pending := c.rotation == rot && rot.pending[peerID]
		c.mu.RUnlock()
		if !pending {
			return
		}
		resp, err = c.sendToNodeWithKey(ctx, peerID, *nv.Data.URL, c.requestTimeout, true, pk.keyID, pk.key, OpKeyRotate, req)
		// Un 404 puede significar que el nodo tiene otra de las claves posibles; cualquier otro
		// fallo no depende de la clave y se deja para la siguiente ronda.
		if !errors.Is(err, ErrUnauthorized) {
			break
		}
	}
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
		if c.rotation == rot {
			delete(rot.pending, peerID)
			c.peerLocked(peerID).rejoinRequired = false
			c.settleRotationLocked()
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

// receivedByRetired aplica la comprobación de N13 al adoptar una clave: indica si en la lista que la
// acompaña figura vivo un nodo que este mismo nodo borró con una versión que gana. Ese nodo tiene la
// clave. Se decide solo con el estado guardado, así que vale tras terminar la rotación o reiniciar.
func (c *Cluster) receivedByRetired(records []model.Record) bool {
	snap := c.state.Snapshot()
	for _, rec := range records {
		if rec.Kind != model.KindNode || rec.Deleted || rec.ID == c.nodeID {
			continue
		}
		local, ok := snap.Record(model.KindNode, rec.ID)
		if ok && local.Deleted && local.NodeID == c.nodeID && model.RecordWins(local, rec) {
			return true
		}
	}
	return false
}

// rerotateLocked intenta la segunda rotación de N13. Si no se puede todavía (disco), queda anotada y
// el mantenimiento la repite cada 5 segundos: mientras tanto un nodo retirado tiene la clave vigente.
func (c *Cluster) rerotateLocked() {
	c.mu.RLock()
	pending := c.pendingRerotate
	c.mu.RUnlock()
	if !pending {
		return
	}
	if c.IsRemoved() {
		c.mu.Lock()
		c.pendingRerotate = false
		c.rotation = nil
		c.mu.Unlock()
		return
	}
	if _, _, _, _, err := c.initiateRotationLocked(""); err != nil {
		c.logger.Warn("no se pudo volver a rotar la clave que recibió un nodo retirado; se reintentará", "error", err.Error())
	}
}

// restartPlan decide qué falta por hacer con la clave si el proceso arranca mientras se conserva la
// anterior, es decir, con una rotación que quizá no terminó de repartirse (N11, N13).
//   - resume: la rotación es propia; se vuelve a repartir la misma clave.
//   - rerotate: un nodo retirado pudo recibirla y ya no se sabe; hace falta otra. Ocurre si la clave es
//     de otro y aquí se retiró a alguien (el corte pudo caer antes de volver a rotar), o si la clave es
//     propia y otro nodo retiró a alguien después: la lista del principio se perdió con el reinicio.
func (c *Cluster) restartPlan() (resume, rerotate bool) {
	if c.IsRemoved() || !c.kr.HasPrevious() {
		return false, false
	}
	own := c.kr.RotatedBy() == c.nodeID
	adoptedAt := c.kr.PreviousAdoptedAt()
	snap := c.state.Snapshot()
	for _, rec := range nodeRecordsOf(snap) {
		if !rec.Deleted {
			continue
		}
		removedHere := rec.NodeID == c.nodeID
		if !own && removedHere {
			return false, true
		}
		if own && !removedHere {
			// Los relojes de dos nodos que se aceptan difieren como mucho en MaxClockSkew (C5).
			at, err := model.ParseTime(rec.UpdatedAt)
			if err != nil || adoptedAt.IsZero() || !at.Before(adoptedAt.Add(-2*MaxClockSkew)) {
				return false, true
			}
		}
	}
	return own && len(c.activePeersOf(snap)) > 0, false
}

// resumeAfterRestart retoma la rotación que el reinicio dejó a medias. Sin esto, el nodo que rotó
// quedaría solo con la clave nueva y los demás seguirían usando la que conoce el nodo retirado.
func (c *Cluster) resumeAfterRestart() {
	c.rotMu.Lock()
	defer c.rotMu.Unlock()

	resume, rerotate := c.restartPlan()
	c.mu.Lock()
	planned := c.resumeOnStart && c.rotation == nil
	c.resumeOnStart = false
	if planned && rerotate {
		c.pendingRerotate = true
	}
	c.mu.Unlock()
	if !planned {
		return
	}
	switch {
	case rerotate:
		c.rerotateLocked()
	case resume:
		epoch, _, key := c.kr.Snapshot()
		c.launchRotation(epoch, key, c.kr.PreviousKey())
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
	// C5: mientras se esperaba el turno, este nodo pudo retirar al emisor.
	if nv, ok := c.state.Snapshot().NodeByID(env.From); !ok || nv.Data.PublicKey != senderNode.PublicKey {
		c.rotMu.Unlock()
		return Response{}, false
	}
	adopted, err := c.adoptRotationLocked(req, newKey)
	respEpoch, respRotatedBy, _ := c.kr.Snapshot()
	c.rotMu.Unlock()
	if err != nil {
		// N14: quien rota lo reintenta.
		c.logger.Warn("key_rotate rechazado; se espera el reintento", "epoch", req.Epoch, "from", env.From, "error", err.Error())
		return Response{OK: false, Error: errCodeKeyNotAdopted}, true
	}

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

// adoptRotationLocked adopta la clave de otro nodo si su par es mayor (N12) y aplica N13 y N14.
// Un error significa que no se adoptó y que quien rota debe reintentarlo.
func (c *Cluster) adoptRotationLocked(req KeyRotateRequest, newKey []byte) (bool, error) {
	curEpoch, curRotatedBy, curKey := c.kr.Snapshot()
	if keyring.CompareRotation(req.Epoch, req.RotatedBy, curEpoch, curRotatedBy) <= 0 {
		return false, nil
	}
	// N14: al adoptar se descarta la clave anterior. Si aún hay algo cifrado con ella y no se puede
	// recifrar, no se adopta otra todavía.
	if c.kr.HasPrevious() {
		if err := c.ensureReencryptedLocked(); err != nil {
			return false, err
		}
	}
	mustRerotate := c.receivedByRetired(req.Records)

	// Fusionar primero los registros de nodos para que cualquier nodo retirado quede borrado antes
	// de exponer la nueva época (C5, N10, N15).
	nodeRecs := make([]model.Record, 0, len(req.Records))
	for _, rec := range req.Records {
		if rec.Kind == model.KindNode {
			nodeRecs = append(nodeRecs, rec)
		}
	}
	c.applyRemoteRecords(nodeRecs)

	// N14: primero cluster.key con la actual y la anterior; después, la memoria y el recifrado.
	now := c.now().UTC()
	var saveErr error
	if c.keyPath != "" {
		candKR, err := keyring.New(req.Epoch, req.RotatedBy, newKey, curKey)
		if err != nil {
			return false, fmt.Errorf("preparar llavero recibido: %w", err)
		}
		candKR.SetPreviousAdoptedAt(now)
		saveErr = candKR.SaveFile(c.keyPath)
	}
	if saveErr != nil {
		c.recordKeyPersistErr(saveErr)
		if mustRerotate {
			// Este nodo tendría que rotar enseguida, y quien inicia una rotación la cancela si no puede
			// escribir cluster.key. Adoptar solo en memoria dejaría a un nodo retirado con la clave
			// vigente si el proceso se corta antes de poder rotar.
			return false, fmt.Errorf("guardar cluster.key antes de volver a rotar: %w", saveErr)
		}
		// Se adopta en memoria, pero el almacén sigue cifrando con la clave que sí está en el archivo:
		// si el proceso se corta ahora, los datos se siguen pudiendo leer.
		if c.store != nil {
			durable, err := keyring.New(curEpoch, curRotatedBy, curKey, nil)
			if err != nil {
				return false, fmt.Errorf("preparar llavero del almacén: %w", err)
			}
			c.store.SetKeyring(durable)
		}
	}

	c.mu.Lock()
	if c.rotation != nil && c.rotation.cancel != nil {
		c.rotation.cancel()
	}
	c.rotation = supersededRotation(c.rotation, req.Epoch, c.nodeID, mustRerotate)
	c.dropRemovedPeersLocked()
	c.keyUnsaved = saveErr != nil
	if saveErr == nil {
		c.pendingKeySave = false
		c.keyPersistErr = ""
	}
	c.pendingRerotate = mustRerotate
	c.mu.Unlock()

	if ok, err := c.kr.RotateAt(req.Epoch, req.RotatedBy, newKey, now); err != nil || !ok {
		return false, errors.Join(err, errRotationNotAdopted)
	}

	// N14: si falla el recifrado, la rotación sigue y el recifrado se reintenta.
	c.tryReencrypt()

	// N13: si un nodo retirado aquí recibió esta clave, se vuelve a rotar antes de soltar rotMu.
	c.rerotateLocked()
	return true, nil
}

func (c *Cluster) setReencryptPending(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pendingReencrypt = err != nil
	c.reencryptErr = ""
	if err != nil {
		c.reencryptErr = err.Error()
	}
}

func (c *Cluster) tryReencrypt() {
	if c.store == nil || c.store.IsReadOnly() {
		return
	}
	c.mu.Lock()
	unsaved := c.keyUnsaved
	if unsaved {
		c.pendingReencrypt = true
	}
	c.mu.Unlock()
	if unsaved {
		// N14: nada se cifra con una clave que todavía no está en cluster.key.
		return
	}
	c.store.SetKeyring(c.kr)
	_, err := c.store.ReencryptAll()
	c.setReencryptPending(err)
	if err != nil {
		c.logger.Warn("recifrado tras rotación falló; se reintentará", "error", err.Error())
	}
}

// ensureReencryptedLocked deja todos los datos cifrados con la clave actual y esta en cluster.key, o
// devuelve ErrReencryptPending. Es la condición de N14 para descartar la clave anterior, sea al
// iniciar otra rotación, al adoptar otra clave o al vencer los 3 minutos.
func (c *Cluster) ensureReencryptedLocked() error {
	c.mu.RLock()
	unsaved := c.keyUnsaved
	c.mu.RUnlock()
	if unsaved {
		if err := c.persistKeyLocked(); err != nil {
			return fmt.Errorf("%w: %v", ErrReencryptPending, err)
		}
	}
	if c.store == nil {
		return nil
	}
	c.store.SetKeyring(c.kr)
	needs, err := c.store.NeedsReencrypt()
	if err == nil && needs {
		// Puede faltar por un fallo anterior o porque un lote de mensajes se guardó tarde. En solo
		// lectura no hay forma de recifrar, así que la clave anterior se conserva.
		if _, err = c.store.ReencryptAll(); err == nil {
			needs, err = c.store.NeedsReencrypt()
		}
		if err == nil && needs {
			err = errors.New("quedan filas con otra clave tras recifrar")
		}
	}
	c.setReencryptPending(err)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrReencryptPending, err)
	}
	return nil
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
	busy := c.pendingKeySave || c.pendingRerotate || c.resumeOnStart ||
		(c.rotation != nil && (c.rotation.rerotating || len(c.rotation.pending) > 0))
	c.mu.RUnlock()
	if busy {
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
	if err := c.ensureReencryptedLocked(); err != nil {
		return
	}
	c.forceClearPreviousKeyLocked()
}

func (c *Cluster) forceClearPreviousKeyLocked() {
	c.kr.ClearPrevious()
	_ = c.persistKeyLocked()
}

// persistKeyLocked escribe en cluster.key el llavero vigente; si falla, el mantenimiento lo reintenta.
func (c *Cluster) persistKeyLocked() error {
	if c.keyPath != "" {
		if err := c.kr.SaveFile(c.keyPath); err != nil {
			c.recordKeyPersistErr(err)
			return err
		}
	}
	c.mu.Lock()
	c.pendingKeySave = false
	c.keyUnsaved = false
	c.keyPersistErr = ""
	c.mu.Unlock()
	return nil
}

func nodeRecordsOf(snap *state.Snapshot) []model.Record {
	all := snap.AllRecords()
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
