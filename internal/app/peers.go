package app

import (
	"context"
	"errors"

	"github.com/dylanvillacorta/heraldmesh/internal/cluster"
	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
)

// putErrors relaciona los rechazos de msg_put de los dos paquetes (contratos.md 3.3). delivery no
// conoce a cluster ni al revés, así que cada uno tiene los suyos.
var putErrors = []struct {
	cluster  error
	delivery string
	message  string
}{
	{cluster.ErrMsgConflict, delivery.PeerErrConflict, "el otro nodo tiene ese mensaje con otro contenido"},
	{cluster.ErrMsgFull, delivery.PeerErrFull, "el otro nodo tiene la cola de copias llena"},
	{cluster.ErrMsgDisabled, delivery.PeerErrDisabled, "el otro nodo no acepta copias"},
	{cluster.ErrMsgStale, delivery.PeerErrStale, "el otro nodo tiene ese mensaje con un turno mayor"},
}

// peers presenta el clúster al motor de entrega como la lista de nodos a los que puede escribir.
type peers struct {
	self    string
	state   *state.State
	cluster *cluster.Cluster
}

var _ delivery.Peers = (*peers)(nil)

// EnabledPeers devuelve los nodos habilitados con dirección, en el orden circular de L5. El motor la
// llama con su candado tomado, así que solo lee la instantánea: ni candados, ni red, ni motor.
func (p *peers) EnabledPeers(fromNodeID string) []string {
	snap := p.state.Snapshot()
	if _, alive := snap.NodeByID(p.self); !alive {
		// N15: los demás rechazan todo lo que envíe un nodo retirado.
		return nil
	}
	var out []string
	for _, nv := range snap.EnabledNodesCircular(fromNodeID) {
		if nv.Record.ID != p.self && nv.Data.URL != nil && *nv.Data.URL != "" {
			out = append(out, nv.Record.ID)
		}
	}
	return out
}

func (p *peers) SendMsgPut(ctx context.Context, target string, req delivery.MsgPutRequest) (delivery.MsgPutResponse, error) {
	err := p.cluster.SendMsgPut(ctx, target, req.Message)
	if err == nil {
		return delivery.MsgPutResponse{Stored: true}, nil
	}
	for _, e := range putErrors {
		if errors.Is(err, e.cluster) {
			return delivery.MsgPutResponse{}, &delivery.PeerError{Code: e.delivery, Message: e.message}
		}
	}
	return delivery.MsgPutResponse{}, err
}

func (p *peers) SendMsgLease(ctx context.Context, target string, req delivery.MsgLeaseRequest) (delivery.MsgLeaseResponse, error) {
	items := make([]cluster.MsgLeaseItem, len(req.Items))
	for i, it := range req.Items {
		items[i] = cluster.MsgLeaseItem(it)
	}
	unknown, stale, err := p.cluster.SendMsgLease(ctx, target, items)
	if err != nil {
		return delivery.MsgLeaseResponse{}, err
	}
	out := delivery.MsgLeaseResponse{Unknown: unknown, Stale: make([]delivery.MsgLeaseStale, len(stale))}
	for i, it := range stale {
		out.Stale[i] = delivery.MsgLeaseStale(it)
	}
	return out, nil
}

func (p *peers) SendMsgDone(ctx context.Context, target string, req delivery.MsgDoneRequest) (delivery.MsgDoneResponse, error) {
	return delivery.MsgDoneResponse{}, p.cluster.SendMsgDone(ctx, target, req.ID, req.Turn, req.Deliveries)
}

func (p *peers) SendMsgState(ctx context.Context, target string, req delivery.MsgStateRequest) (delivery.MsgStateResponse, error) {
	items, err := p.cluster.SendMsgState(ctx, target, req.IDs)
	if err != nil {
		return delivery.MsgStateResponse{}, err
	}
	out := delivery.MsgStateResponse{Messages: make([]delivery.MsgStateItem, len(items))}
	for i, it := range items {
		out.Messages[i] = delivery.MsgStateItem(it)
	}
	return out, nil
}

// inbox entrega al motor las operaciones msg_* que llegan por /sync.
type inbox struct {
	engine      *delivery.Engine
	operational func() bool
}

var _ cluster.MessageHandler = (*inbox)(nil)

func (h *inbox) HandleMsgPut(_ context.Context, fromNode string, msg model.Message) error {
	if !h.operational() {
		// N15, N16, L12: retirado, deshabilitado o apagándose, no recibe copias.
		return cluster.ErrMsgDisabled
	}
	_, code := h.engine.HandleMsgPut(fromNode, delivery.MsgPutRequest{Message: msg})
	if code == "" {
		return nil
	}
	for _, e := range putErrors {
		if code == e.delivery {
			return e.cluster
		}
	}
	return errors.New(code)
}

func (h *inbox) HandleMsgLease(_ context.Context, fromNode string, items []cluster.MsgLeaseItem) ([]string, []cluster.MsgStaleItem) {
	req := delivery.MsgLeaseRequest{Items: make([]delivery.MsgLeaseItem, len(items))}
	for i, it := range items {
		req.Items[i] = delivery.MsgLeaseItem(it)
	}
	resp := h.engine.HandleMsgLease(fromNode, req)
	stale := make([]cluster.MsgStaleItem, len(resp.Stale))
	for i, it := range resp.Stale {
		stale[i] = cluster.MsgStaleItem(it)
	}
	return resp.Unknown, stale
}

func (h *inbox) HandleMsgDone(_ context.Context, fromNode, id string, turn int, deliveries []model.Delivery) {
	h.engine.HandleMsgDone(fromNode, delivery.MsgDoneRequest{ID: id, Turn: turn, Deliveries: deliveries})
}

func (h *inbox) HandleMsgState(_ context.Context, fromNode string, ids []string) []cluster.MsgStateItem {
	resp := h.engine.HandleMsgState(fromNode, delivery.MsgStateRequest{IDs: ids})
	out := make([]cluster.MsgStateItem, len(resp.Messages))
	for i, it := range resp.Messages {
		out[i] = cluster.MsgStateItem(it)
	}
	return out
}
