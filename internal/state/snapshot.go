package state

import (
	"encoding/json"
	"sort"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// NodeView es la vista inmutable de un nodo en el snapshot.
type NodeView struct {
	Record model.Record
	Data   model.NodeData
}

// ClientView es la vista inmutable de un cliente en el snapshot.
type ClientView struct {
	Record model.Record
	Data   model.ClientData
}

// TokenView es la vista inmutable de un token en el snapshot.
type TokenView struct {
	Record model.Record
	Data   model.TokenData
}

// DestinationView es la vista inmutable de un destino en el snapshot.
type DestinationView struct {
	Record model.Record
	Data   model.DestinationData
}

// RouteView es la vista inmutable de una ruta en el snapshot.
type RouteView struct {
	Record model.Record
	Data   model.RouteData
}

// AdminView es la vista inmutable de un administrador en el snapshot.
type AdminView struct {
	Record model.Record
	Data   model.AdminData
}

type routeKey struct {
	tokenID  string
	category string
}

// Snapshot es una fotografía inmutable de toda la configuración replicada (R11).
// Se reemplaza entera con cada cambio y puede leerse desde múltiples goroutines
// sin adquirir mutex.
type Snapshot struct {
	records       map[model.RecordKey]model.Record
	nodes         map[string]NodeView
	clients       map[string]ClientView
	tokens        map[string]TokenView
	tokensByHash  map[string]TokenView
	destinations  map[string]DestinationView
	routes        map[string]RouteView
	routesByKey   map[routeKey][]DestinationView
	admins        map[string]AdminView
	adminsByUser  map[string]AdminView
	sortedNodes   []NodeView
	digestEntries []model.DigestEntry
}

func cloneNodeView(nv NodeView) NodeView {
	out := NodeView{Record: nv.Record.Clone(), Data: nv.Data}
	if nv.Data.URL != nil {
		u := *nv.Data.URL
		out.Data.URL = &u
	}
	return out
}

func cloneClientView(cv ClientView) ClientView {
	return ClientView{Record: cv.Record.Clone(), Data: cv.Data}
}

func cloneTokenView(tv TokenView) TokenView {
	return TokenView{Record: tv.Record.Clone(), Data: tv.Data}
}

func cloneDestinationView(dv DestinationView) DestinationView {
	out := DestinationView{Record: dv.Record.Clone(), Data: dv.Data}
	if dv.Data.Config != nil {
		cfg := make(json.RawMessage, len(dv.Data.Config))
		copy(cfg, dv.Data.Config)
		out.Data.Config = cfg
	}
	return out
}

func cloneRouteView(rv RouteView) RouteView {
	return RouteView{Record: rv.Record.Clone(), Data: rv.Data}
}

func cloneAdminView(av AdminView) AdminView {
	return AdminView{Record: av.Record.Clone(), Data: av.Data}
}

func preferRecord(a, b model.Record) bool {
	if a.Version != b.Version {
		return a.Version > b.Version
	}
	if a.NodeID != b.NodeID {
		return a.NodeID > b.NodeID
	}
	return a.ID > b.ID
}

func buildSnapshot(records map[model.RecordKey]model.Record) *Snapshot {
	snap := &Snapshot{
		records:       make(map[model.RecordKey]model.Record, len(records)),
		nodes:         make(map[string]NodeView),
		clients:       make(map[string]ClientView),
		tokens:        make(map[string]TokenView),
		tokensByHash:  make(map[string]TokenView),
		destinations:  make(map[string]DestinationView),
		routes:        make(map[string]RouteView),
		routesByKey:   make(map[routeKey][]DestinationView),
		admins:        make(map[string]AdminView),
		adminsByUser:  make(map[string]AdminView),
		digestEntries: make([]model.DigestEntry, 0, len(records)),
	}

	for k, rec := range records {
		cp := rec.Clone()
		snap.records[k] = cp
		snap.digestEntries = append(snap.digestEntries, model.DigestEntry{
			Kind:    cp.Kind,
			ID:      cp.ID,
			Version: cp.Version,
			NodeID:  cp.NodeID,
			Deleted: cp.Deleted,
		})

		switch cp.Kind {
		case model.KindNode:
			var d model.NodeData
			_ = json.Unmarshal(cp.Data, &d)
			nv := NodeView{Record: cp, Data: d}
			snap.nodes[cp.ID] = nv
			if !cp.Deleted && d.Enabled {
				snap.sortedNodes = append(snap.sortedNodes, nv)
			}
		case model.KindClient:
			var d model.ClientData
			_ = json.Unmarshal(cp.Data, &d)
			snap.clients[cp.ID] = ClientView{Record: cp, Data: d}
		case model.KindToken:
			var d model.TokenData
			_ = json.Unmarshal(cp.Data, &d)
			tv := TokenView{Record: cp, Data: d}
			snap.tokens[cp.ID] = tv
			if !cp.Deleted && d.Hash != "" {
				if prev, exists := snap.tokensByHash[d.Hash]; !exists || preferRecord(tv.Record, prev.Record) {
					snap.tokensByHash[d.Hash] = tv
				}
			}
		case model.KindDestination:
			var d model.DestinationData
			_ = json.Unmarshal(cp.Data, &d)
			snap.destinations[cp.ID] = DestinationView{Record: cp, Data: d}
		case model.KindRoute:
			var d model.RouteData
			_ = json.Unmarshal(cp.Data, &d)
			snap.routes[cp.ID] = RouteView{Record: cp, Data: d}
		case model.KindAdmin:
			var d model.AdminData
			_ = json.Unmarshal(cp.Data, &d)
			av := AdminView{Record: cp, Data: d}
			snap.admins[cp.ID] = av
			if !cp.Deleted && d.Username != "" {
				if prev, exists := snap.adminsByUser[d.Username]; !exists || preferRecord(av.Record, prev.Record) {
					snap.adminsByUser[d.Username] = av
				}
			}
		}
	}

	sort.Slice(snap.sortedNodes, func(i, j int) bool {
		return snap.sortedNodes[i].Record.ID < snap.sortedNodes[j].Record.ID
	})
	sort.Slice(snap.digestEntries, func(i, j int) bool {
		if snap.digestEntries[i].Kind != snap.digestEntries[j].Kind {
			return snap.digestEntries[i].Kind < snap.digestEntries[j].Kind
		}
		return snap.digestEntries[i].ID < snap.digestEntries[j].ID
	})

	// Índice de destinos habilitados por (token, categoría); ignora rutas hacia
	// entidades borradas (R7) y destinos deshabilitados (M6).
	for _, rv := range snap.routes {
		if rv.Record.Deleted {
			continue
		}
		tv, ok := snap.tokens[rv.Data.TokenID]
		if !ok || tv.Record.Deleted {
			continue
		}
		cv, ok := snap.clients[tv.Data.ClientID]
		if !ok || cv.Record.Deleted {
			continue
		}
		dv, ok := snap.destinations[rv.Data.DestinationID]
		if !ok || dv.Record.Deleted || !dv.Data.Enabled {
			continue
		}
		rk := routeKey{tokenID: rv.Data.TokenID, category: rv.Data.Category}
		snap.routesByKey[rk] = append(snap.routesByKey[rk], dv)
	}
	for rk := range snap.routesByKey {
		list := snap.routesByKey[rk]
		sort.Slice(list, func(i, j int) bool {
			return list[i].Record.ID < list[j].Record.ID
		})
	}

	return snap
}

// Record devuelve una copia del registro por tipo e ID (incluidos borrados).
func (s *Snapshot) Record(kind model.Kind, id string) (model.Record, bool) {
	rec, ok := s.records[model.RecordKey{Kind: kind, ID: id}]
	if !ok {
		return model.Record{}, false
	}
	return rec.Clone(), true
}

// AllRecords devuelve copias de todos los registros (incluidas marcas de borrado).
func (s *Snapshot) AllRecords() []model.Record {
	out := make([]model.Record, 0, len(s.records))
	for _, r := range s.records {
		out = append(out, r.Clone())
	}
	return out
}

// DigestEntries devuelve las entradas para config_digest (contratos.md 3.3).
func (s *Snapshot) DigestEntries() []model.DigestEntry {
	out := make([]model.DigestEntry, len(s.digestEntries))
	copy(out, s.digestEntries)
	return out
}

// TokenByHash busca un token válido y operativo por su hash SHA-256 (R13).
// Devuelve false si el token está borrado, pausado o su cliente está borrado/deshabilitado.
func (s *Snapshot) TokenByHash(hash string) (TokenView, bool) {
	tv, ok := s.tokensByHash[hash]
	if !ok || tv.Record.Deleted || !tv.Data.Enabled {
		return TokenView{}, false
	}
	cv, ok := s.clients[tv.Data.ClientID]
	if !ok || cv.Record.Deleted || !cv.Data.Enabled {
		return TokenView{}, false
	}
	return cloneTokenView(tv), true
}

// DestinationsFor devuelve los destinos habilitados de un token y categoría (M6, R7).
// No cae a la categoría por defecto si la categoría solicitada no tiene rutas.
func (s *Snapshot) DestinationsFor(tokenID, category string) []DestinationView {
	list := s.routesByKey[routeKey{tokenID: tokenID, category: category}]
	if len(list) == 0 {
		return nil
	}
	out := make([]DestinationView, len(list))
	for i, dv := range list {
		out[i] = cloneDestinationView(dv)
	}
	return out
}

// EnabledNodesCircular devuelve los nodos habilitados ordenados por ID en orden
// circular empezando después de fromNodeID (L5). Si fromNodeID no está en la
// lista, devuelve todos los nodos habilitados ordenados por ID.
func (s *Snapshot) EnabledNodesCircular(fromNodeID string) []NodeView {
	n := len(s.sortedNodes)
	if n == 0 {
		return nil
	}
	start := -1
	for i, nv := range s.sortedNodes {
		if nv.Record.ID == fromNodeID {
			start = i
			break
		}
	}
	out := make([]NodeView, 0, n)
	if start == -1 {
		// Un dueño deshabilitado o retirado no está en la lista, pero el orden sigue
		// siendo circular desde su sitio (L5, N16).
		first := 0
		for first < n && s.sortedNodes[first].Record.ID < fromNodeID {
			first++
		}
		for i := range n {
			out = append(out, cloneNodeView(s.sortedNodes[(first+i)%n]))
		}
		return out
	}
	for i := 1; i < n; i++ {
		nv := s.sortedNodes[(start+i)%n]
		out = append(out, cloneNodeView(nv))
	}
	return out
}

// EnabledNodes devuelve todos los nodos habilitados ordenados por ID.
func (s *Snapshot) EnabledNodes() []NodeView {
	out := make([]NodeView, len(s.sortedNodes))
	for i, nv := range s.sortedNodes {
		out[i] = cloneNodeView(nv)
	}
	return out
}

// NodeByID devuelve un nodo por ID (si no está borrado).
func (s *Snapshot) NodeByID(id string) (NodeView, bool) {
	nv, ok := s.nodes[id]
	if !ok || nv.Record.Deleted {
		return NodeView{}, false
	}
	return cloneNodeView(nv), true
}

// ClientByID devuelve un cliente por ID (si no está borrado).
func (s *Snapshot) ClientByID(id string) (ClientView, bool) {
	cv, ok := s.clients[id]
	if !ok || cv.Record.Deleted {
		return ClientView{}, false
	}
	return cloneClientView(cv), true
}

// TokenByID devuelve un token por ID (si no está borrado).
func (s *Snapshot) TokenByID(id string) (TokenView, bool) {
	tv, ok := s.tokens[id]
	if !ok || tv.Record.Deleted {
		return TokenView{}, false
	}
	return cloneTokenView(tv), true
}

// DestinationByID devuelve un destino por ID (si no está borrado).
func (s *Snapshot) DestinationByID(id string) (DestinationView, bool) {
	dv, ok := s.destinations[id]
	if !ok || dv.Record.Deleted {
		return DestinationView{}, false
	}
	return cloneDestinationView(dv), true
}

// RouteByID devuelve una ruta por ID (si no está borrada).
func (s *Snapshot) RouteByID(id string) (RouteView, bool) {
	rv, ok := s.routes[id]
	if !ok || rv.Record.Deleted {
		return RouteView{}, false
	}
	return cloneRouteView(rv), true
}

// AdminByUsername devuelve un administrador por nombre de usuario (si no está borrado).
func (s *Snapshot) AdminByUsername(username string) (AdminView, bool) {
	av, ok := s.adminsByUser[username]
	if !ok || av.Record.Deleted {
		return AdminView{}, false
	}
	return cloneAdminView(av), true
}

// Clients devuelve todos los clientes activos ordenados por nombre.
func (s *Snapshot) Clients() []ClientView {
	out := make([]ClientView, 0, len(s.clients))
	for _, cv := range s.clients {
		if !cv.Record.Deleted {
			out = append(out, cloneClientView(cv))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Data.Name < out[j].Data.Name })
	return out
}

// TokensByClient devuelve todos los tokens activos de un cliente.
func (s *Snapshot) TokensByClient(clientID string) []TokenView {
	out := []TokenView{}
	for _, tv := range s.tokens {
		if !tv.Record.Deleted && tv.Data.ClientID == clientID {
			out = append(out, cloneTokenView(tv))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Record.ID < out[j].Record.ID })
	return out
}

// Destinations devuelve todos los destinos activos ordenados por nombre.
func (s *Snapshot) Destinations() []DestinationView {
	out := make([]DestinationView, 0, len(s.destinations))
	for _, dv := range s.destinations {
		if !dv.Record.Deleted {
			out = append(out, cloneDestinationView(dv))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Data.Name < out[j].Data.Name })
	return out
}

// Routes devuelve todas las rutas activas.
func (s *Snapshot) Routes() []RouteView {
	out := make([]RouteView, 0, len(s.routes))
	for _, rv := range s.routes {
		if !rv.Record.Deleted {
			out = append(out, cloneRouteView(rv))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Record.ID < out[j].Record.ID })
	return out
}

// Nodes devuelve todos los nodos activos ordenados por ID.
func (s *Snapshot) Nodes() []NodeView {
	out := make([]NodeView, 0, len(s.nodes))
	for _, nv := range s.nodes {
		if !nv.Record.Deleted {
			out = append(out, cloneNodeView(nv))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Record.ID < out[j].Record.ID })
	return out
}
