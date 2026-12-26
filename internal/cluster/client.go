package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func (c *Cluster) sendToNode(ctx context.Context, nodeID, nodeURL string, timeout time.Duration, usePrevious bool, op string, body any) (Response, error) {
	return c.sendToNodeWithKey(ctx, nodeID, nodeURL, timeout, usePrevious, "", nil, op, body)
}

func (c *Cluster) sendToNodeWithKey(ctx context.Context, nodeID, nodeURL string, timeout time.Duration, usePrevious bool, overrideKeyID string, overrideRawKey []byte, op string, body any) (Response, error) {
	if timeout <= 0 {
		timeout = c.requestTimeout
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var keyID string
	var syncKey []byte
	var err error
	hasOverride := len(overrideRawKey) == keyring.KeySize
	switch {
	case hasOverride:
		keyID = overrideKeyID
		if keyID == "" {
			keyID = keyring.KeyID(overrideRawKey)
		}
		syncKey, err = keyring.DeriveSyncKey(overrideRawKey, c.nodeID)
		if err != nil {
			return Response{}, fmt.Errorf("derivar clave /sync específica: %w", err)
		}
	case usePrevious:
		var ok bool
		keyID, syncKey, ok, err = c.kr.PreviousSyncKey(c.nodeID)
		if err != nil {
			return Response{}, fmt.Errorf("obtener clave /sync anterior: %w", err)
		}
		if !ok {
			return Response{}, errors.New("no hay clave anterior para enviar key_rotate")
		}
	default:
		keyID, syncKey, err = c.kr.CurrentSyncKey(c.nodeID)
		if err != nil {
			return Response{}, fmt.Errorf("obtener clave /sync actual: %w", err)
		}
	}

	rawBody, err := json.Marshal(body)
	if err != nil {
		return Response{}, fmt.Errorf("serializar cuerpo de %s: %w", op, err)
	}
	pt, err := json.Marshal(Request{Op: op, Body: rawBody})
	if err != nil {
		return Response{}, fmt.Errorf("serializar petición %s: %w", op, err)
	}
	reqID, err := GenerateRequestID()
	if err != nil {
		return Response{}, err
	}
	nonce, err := GenerateNonce()
	if err != nil {
		return Response{}, err
	}
	ts := c.now().UTC().UnixMilli()
	env, err := SealEnvelope(syncKey, syncDirRequest, keyID, c.nodeID, nodeID, ts, reqID, nonce, pt)
	if err != nil {
		return Response{}, err
	}
	envBytes, err := json.Marshal(env)
	if err != nil {
		return Response{}, fmt.Errorf("serializar sobre %s: %w", op, err)
	}

	endpoint := strings.TrimRight(nodeURL, "/") + "/sync"
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(envBytes))
	if err != nil {
		return Response{}, fmt.Errorf("crear petición /sync: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	proofsAtSend := c.peerProofCount()
	httpResp, err := c.httpClient.Do(httpReq)
	now := c.now().UTC()
	if err != nil {
		c.markPeerUnreachable(nodeID, err.Error())
		return Response{}, fmt.Errorf("enviar %s a %s: %w", op, nodeID, err)
	}
	defer httpResp.Body.Close()

	// C9: comparar Date con la hora propia en cada respuesta, incluidos los 404.
	c.recordClockSkew(nodeID, httpResp.Header.Get("Date"), now)

	if httpResp.StatusCode == http.StatusNotFound {
		// N17: mientras el nodo tenga una rotación pendiente, no marcarlo como sin autorizar.
		if !c.isPeerRotationPending(nodeID) {
			c.handlePeer404(reqCtx, nodeID, nodeURL, proofsAtSend)
		}
		return Response{}, fmt.Errorf("%w (%s)", ErrUnauthorized, nodeID)
	}
	if httpResp.StatusCode != http.StatusOK {
		errMsg := fmt.Sprintf("estado HTTP inesperado %d", httpResp.StatusCode)
		c.markPeerUnreachable(nodeID, errMsg)
		return Response{}, fmt.Errorf("enviar %s a %s: %s", op, nodeID, errMsg)
	}

	respBytes, err := io.ReadAll(io.LimitReader(httpResp.Body, MaxEnvelopeBytes+1))
	if err != nil {
		c.markPeerUnreachable(nodeID, err.Error())
		return Response{}, fmt.Errorf("leer respuesta %s de %s: %w", op, nodeID, err)
	}
	if len(respBytes) > MaxEnvelopeBytes {
		c.markPeerUnreachable(nodeID, "respuesta /sync excede 16 MB")
		return Response{}, fmt.Errorf("respuesta %s de %s excede el límite", op, nodeID)
	}

	var respEnv Envelope
	if err := json.Unmarshal(respBytes, &respEnv); err != nil || !validateEnvelopeShape(respEnv) {
		c.markPeerUnauthorized(nodeID, "respuesta /sync inválida", proofsAtSend)
		return Response{}, fmt.Errorf("%w (%s): sobre de respuesta inválido", ErrUnauthorized, nodeID)
	}
	// C4: la respuesta debe invertir from/to y conservar el mismo id.
	if respEnv.From != nodeID || respEnv.To != c.nodeID || respEnv.ID != reqID {
		c.markPeerUnauthorized(nodeID, "respuesta /sync no coincide con la petición", proofsAtSend)
		return Response{}, fmt.Errorf("%w (%s): emisor, receptor o ID no coinciden", ErrUnauthorized, nodeID)
	}

	var respKey []byte
	var isPrevResp bool
	if hasOverride && respEnv.KeyID == keyID {
		respKey, err = keyring.DeriveSyncKey(overrideRawKey, nodeID)
		isPrevResp = true
	} else {
		respKey, isPrevResp, err = c.kr.SyncKeyForNode(respEnv.KeyID, nodeID)
	}
	if err != nil || (isPrevResp && !usePrevious && !hasOverride) {
		c.markPeerUnauthorized(nodeID, "clave de respuesta desconocida", proofsAtSend)
		return Response{}, fmt.Errorf("%w (%s): key_id de respuesta desconocido", ErrUnauthorized, nodeID)
	}

	respPlain, err := OpenEnvelope(respKey, syncDirResponse, respEnv)
	if err != nil {
		c.markPeerUnauthorized(nodeID, "no se pudo autenticar la respuesta", proofsAtSend)
		return Response{}, fmt.Errorf("%w (%s): fallo de autenticación en respuesta", ErrUnauthorized, nodeID)
	}

	// C9: si la respuesta trae un sobre válido, usar la hora del sobre (Cloudflare pone su propia Date).
	remoteTS := time.UnixMilli(respEnv.TS).UTC()
	c.recordClockSkewTime(nodeID, remoteTS, now)

	tsDiff := now.Sub(remoteTS)
	if tsDiff < 0 {
		tsDiff = -tsDiff
	}
	if tsDiff > MaxClockSkew {
		c.markPeerUnauthorized(nodeID, "desvío de reloj mayor a 60 segundos", proofsAtSend)
		return Response{}, fmt.Errorf("%w (%s): reloj desviado en respuesta", ErrUnauthorized, nodeID)
	}

	var parsed Response
	if err := json.Unmarshal(respPlain, &parsed); err != nil {
		c.markPeerUnauthorized(nodeID, "JSON de respuesta inválido", proofsAtSend)
		return Response{}, fmt.Errorf("%w (%s): contenido de respuesta inválido", ErrUnauthorized, nodeID)
	}

	c.markPeerOK(nodeID, now)
	if !isPrevResp {
		c.confirmPeerKey(nodeID, respEnv.KeyID)
	}
	return parsed, nil
}

func (c *Cluster) handlePeer404(ctx context.Context, nodeID, nodeURL string, proofsAtSend uint64) {
	healthCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	healthURL := strings.TrimRight(nodeURL, "/") + "/health"
	req, err := http.NewRequestWithContext(healthCtx, http.MethodGet, healthURL, nil)
	if err == nil {
		resp, doErr := c.httpClient.Do(req)
		if doErr == nil {
			c.recordClockSkew(nodeID, resp.Header.Get("Date"), c.now().UTC())
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				// N17: /health responde pero /sync devuelve 404 -> avisar.
				c.markPeerUnauthorized(nodeID, "el nodo responde a /health pero rechaza /sync (404)", proofsAtSend)
				return
			}
		}
	}
	c.markPeerUnreachable(nodeID, "el nodo rechazó /sync (404)")
}

func (c *Cluster) markPeerOK(nodeID string, now time.Time) {
	c.mu.Lock()
	ps := c.peerLocked(nodeID)
	ps.status = "ok"
	ps.lastOKAt = now
	ps.hasLastOK = true
	ps.lastError = ""
	c.mu.Unlock()
}

func (c *Cluster) markPeerUnreachable(nodeID, errMsg string) {
	c.mu.Lock()
	ps := c.peerLocked(nodeID)
	ps.status = "unreachable"
	ps.lastError = errMsg
	c.mu.Unlock()
}

// markPeerUnauthorized anota un rechazo, salvo que el nodo se haya autenticado con la clave vigente
// después de enviarle la petición: ese rechazo es anterior aunque llegue más tarde.
func (c *Cluster) markPeerUnauthorized(nodeID, errMsg string, proofsAtSend uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ps := c.peerLocked(nodeID)
	if ps.provenAt > proofsAtSend {
		return
	}
	ps.status = "unauthorized"
	ps.lastError = errMsg
}

func (c *Cluster) peerProofCount() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.peerProofs
}

func (c *Cluster) peerURL(nodeID string) (string, error) {
	nv, ok := c.state.Snapshot().NodeByID(nodeID)
	if !ok {
		return "", fmt.Errorf("%w: %s", ErrNodeNotFound, nodeID)
	}
	if nv.Data.URL == nil || *nv.Data.URL == "" {
		return "", fmt.Errorf("el nodo %s no tiene dirección pública", nodeID)
	}
	return *nv.Data.URL, nil
}

// SendMsgPut envía msg_put al nodo destino (contratos.md 3.3).
func (c *Cluster) SendMsgPut(ctx context.Context, nodeID string, msg model.Message) error {
	url, err := c.peerURL(nodeID)
	if err != nil {
		return err
	}
	resp, err := c.sendToNode(ctx, nodeID, url, c.requestTimeout, false, OpMsgPut, MsgPutRequest{Message: msg})
	if err != nil {
		return err
	}
	if !resp.OK {
		switch resp.Error {
		case ErrMsgConflict.Error():
			return ErrMsgConflict
		case ErrMsgFull.Error():
			return ErrMsgFull
		case ErrMsgDisabled.Error():
			return ErrMsgDisabled
		case ErrMsgStale.Error():
			return ErrMsgStale
		default:
			return fmt.Errorf("msg_put rechazado por %s: %s", nodeID, resp.Error)
		}
	}
	return nil
}

// SendMsgLease envía msg_lease al nodo destino (contratos.md 3.3).
func (c *Cluster) SendMsgLease(ctx context.Context, nodeID string, items []MsgLeaseItem) (unknown []string, stale []MsgStaleItem, err error) {
	url, err := c.peerURL(nodeID)
	if err != nil {
		return nil, nil, err
	}
	if items == nil {
		items = []MsgLeaseItem{}
	}
	resp, err := c.sendToNode(ctx, nodeID, url, c.requestTimeout, false, OpMsgLease, MsgLeaseRequest{Items: items})
	if err != nil {
		return nil, nil, err
	}
	if !resp.OK {
		return nil, nil, fmt.Errorf("msg_lease rechazado por %s: %s", nodeID, resp.Error)
	}
	var out MsgLeaseResponse
	if err := json.Unmarshal(resp.Body, &out); err != nil {
		return nil, nil, fmt.Errorf("decodificar respuesta msg_lease: %w", err)
	}
	return out.Unknown, out.Stale, nil
}

// SendMsgDone envía msg_done al nodo destino (contratos.md 3.3).
func (c *Cluster) SendMsgDone(ctx context.Context, nodeID string, id string, turn int, deliveries []model.Delivery) error {
	url, err := c.peerURL(nodeID)
	if err != nil {
		return err
	}
	if deliveries == nil {
		deliveries = []model.Delivery{}
	}
	resp, err := c.sendToNode(ctx, nodeID, url, c.requestTimeout, false, OpMsgDone, MsgDoneRequest{
		ID:         id,
		Turn:       turn,
		Deliveries: deliveries,
	})
	if err != nil {
		return err
	}
	if !resp.OK {
		return fmt.Errorf("msg_done rechazado por %s: %s", nodeID, resp.Error)
	}
	return nil
}

// SendMsgState envía msg_state al nodo destino (contratos.md 3.3).
func (c *Cluster) SendMsgState(ctx context.Context, nodeID string, ids []string) ([]MsgStateItem, error) {
	url, err := c.peerURL(nodeID)
	if err != nil {
		return nil, err
	}
	if ids == nil {
		ids = []string{}
	}
	resp, err := c.sendToNode(ctx, nodeID, url, c.requestTimeout, false, OpMsgState, MsgStateRequest{IDs: ids})
	if err != nil {
		return nil, err
	}
	if !resp.OK {
		return nil, fmt.Errorf("msg_state rechazado por %s: %s", nodeID, resp.Error)
	}
	var out MsgStateResponse
	if err := json.Unmarshal(resp.Body, &out); err != nil {
		return nil, fmt.Errorf("decodificar respuesta msg_state: %w", err)
	}
	return out.Messages, nil
}
