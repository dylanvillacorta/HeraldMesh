package adminapi

import (
	"fmt"
	"net/http"
	"slices"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
)

type routeView struct {
	ID            string `json:"id"`
	TokenID       string `json:"token_id"`
	Category      string `json:"category"`
	DestinationID string `json:"destination_id"`
}

type routesBody struct {
	Routes []routeView `json:"routes"`
}

func newRouteView(id string, d model.RouteData) routeView {
	return routeView{ID: id, TokenID: d.TokenID, Category: d.Category, DestinationID: d.DestinationID}
}

// liveRoute indica si la ruta apunta a un token y un destino que existen; las
// demás se ignoran (R7).
func liveRoute(snap *state.Snapshot, d model.RouteData) bool {
	if _, ok := snap.TokenByID(d.TokenID); !ok {
		return false
	}
	_, ok := snap.DestinationByID(d.DestinationID)
	return ok
}

func (s *server) listRoutes(w http.ResponseWriter, req *request) error {
	snap := req.rt.State.Snapshot()
	out := []routeView{}
	for _, rv := range snap.Routes() {
		if liveRoute(snap, rv.Data) {
			out = append(out, newRouteView(rv.Record.ID, rv.Data))
		}
	}
	return writeJSON(w, http.StatusOK, routesBody{out})
}

// putRoutes deja una pareja de token y categoría con exactamente esos destinos,
// en una sola transacción.
func (s *server) putRoutes(w http.ResponseWriter, req *request) error {
	var body struct {
		TokenID        string             `json:"token_id"`
		Category       optional[string]   `json:"category"`
		DestinationIDs optional[[]string] `json:"destination_ids"`
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	// Ausentes no significan «vacío»: la categoría vacía es la ruta por defecto y
	// la lista vacía borra, así que hay que pedirlas de forma expresa.
	if !body.Category.set {
		return invalidField("category", "Falta la categoría; la ruta por defecto es la categoría vacía.")
	}
	if !body.DestinationIDs.set {
		return invalidField("destination_ids", "Falta la lista de destinos; una lista vacía quita la categoría.")
	}
	category := body.Category.value
	if err := model.ValidateCategory(category); err != nil {
		return writeFailure(err)
	}

	s.configMu.Lock()
	defer s.configMu.Unlock()
	st := req.rt.State
	snap := st.Snapshot()
	if _, ok := snap.TokenByID(body.TokenID); !ok {
		return &apiError{status: http.StatusNotFound, code: "not_found", field: "token_id", message: "Token no encontrado."}
	}
	wanted := make(map[string]bool, len(body.DestinationIDs.value))
	for _, id := range body.DestinationIDs.value {
		if _, ok := snap.DestinationByID(id); !ok {
			return &apiError{status: http.StatusNotFound, code: "not_found", field: "destination_ids",
				message: "Alguno de los destinos no existe o ya se borró."}
		}
		wanted[id] = true
	}

	result := []routeView{}
	var changes []state.LocalChange
	for _, rv := range snap.Routes() {
		if rv.Data.TokenID != body.TokenID || rv.Data.Category != category {
			continue
		}
		if wanted[rv.Data.DestinationID] {
			// Dos nodos pudieron crear la misma ruta a la vez: queda una.
			delete(wanted, rv.Data.DestinationID)
			result = append(result, newRouteView(rv.Record.ID, rv.Data))
			continue
		}
		changes = append(changes, state.LocalChange{Kind: model.KindRoute, ID: rv.Record.ID, Data: rv.Data, Deleted: true})
	}
	for destID := range wanted {
		id, err := model.GenerateID(model.KindRoute)
		if err != nil {
			return fmt.Errorf("crear ruta: %w", err)
		}
		data := model.RouteData{TokenID: body.TokenID, Category: category, DestinationID: destID}
		changes = append(changes, state.LocalChange{Kind: model.KindRoute, ID: id, Data: data})
		result = append(result, newRouteView(id, data))
	}
	if _, err := st.PutBatchLocal(changes); err != nil {
		return writeFailure(err)
	}
	slices.SortFunc(result, func(a, b routeView) int { return byName("", a.ID, "", b.ID) })
	return writeJSON(w, http.StatusOK, routesBody{result})
}

func (s *server) deleteRoute(w http.ResponseWriter, req *request) error {
	_, err := req.rt.State.EditLocal(model.KindRoute, req.params[0], func(cur model.Record) (any, bool, error) {
		return cur.Data, true, nil
	})
	if err != nil {
		return writeFailure(err)
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
