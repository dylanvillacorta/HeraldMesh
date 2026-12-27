package adminapi

import (
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func TestRoutes(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	wantJSON(t, n.do("GET", "/api/routes", nil).want(http.StatusOK).object(), `{"routes":[]}`)
	client := n.newClient("Servidores")
	token, other := n.newToken(client), n.newToken(client)
	a, b, c := n.newTelegram("A"), n.newTelegram("B"), n.newTelegram("C")
	destinations := func(category string) []string {
		var out []string
		for _, r := range objects(t, n.do("GET", "/api/routes", nil).want(http.StatusOK).object()["routes"]) {
			if r["token_id"] == token && r["category"] == category {
				out = append(out, r["destination_id"].(string))
			}
		}
		slices.Sort(out)
		return out
	}
	sorted := func(ids ...string) []string { slices.Sort(ids); return ids }

	first := n.setRoutes(token, "alertas", a, b, a)
	if len(first) != 2 {
		t.Fatalf("rutas %v", first)
	}
	wantKeys(t, first[0], "id", "token_id", "category", "destination_id")
	n.setRoutes(token, "", c)
	n.setRoutes(token, "Alertas", c)
	n.setRoutes(other, "alertas", c)
	if got := destinations("alertas"); !slices.Equal(got, sorted(a, b)) {
		t.Errorf("destinos %v", got)
	}

	// Deja exactamente esos destinos y conserva las rutas que ya estaban.
	second := n.setRoutes(token, "alertas", c, b)
	kept := func(list []object) string {
		i := slices.IndexFunc(list, func(r object) bool { return r["destination_id"] == b })
		return list[i]["id"].(string)
	}
	if len(second) != 2 || kept(first) != kept(second) {
		t.Errorf("antes %v y después %v", first, second)
	}
	if got := destinations("alertas"); !slices.Equal(got, sorted(b, c)) {
		t.Errorf("destinos %v", got)
	}

	// La lista vacía quita solo esa categoría de ese token.
	if got := n.setRoutes(token, "alertas"); len(got) != 0 {
		t.Errorf("rutas %v", got)
	}
	if got := n.setRoutes(token, "nunca-existió"); len(got) != 0 {
		t.Errorf("rutas %v", got)
	}
	if len(destinations("alertas")) != 0 || len(destinations("")) != 1 || len(destinations("Alertas")) != 1 {
		t.Error("quitar una categoría tocó otras")
	}
	rest := objects(t, n.do("GET", "/api/routes", nil).object()["routes"])
	if len(rest) != 3 {
		t.Fatalf("rutas %v", rest)
	}

	id := rest[0]["id"].(string)
	n.do("DELETE", "/api/routes/"+id, nil).want(http.StatusNoContent)
	n.do("DELETE", "/api/routes/"+id, nil).wantError(http.StatusNotFound, "not_found", "")
	n.do("DELETE", "/api/routes/rt_"+unknownID, nil).wantError(http.StatusNotFound, "not_found", "")
	if got := pluck(t, n.do("GET", "/api/routes", nil).object()["routes"], "id"); len(got) != 2 || slices.Contains(got, id) {
		t.Errorf("rutas %v", got)
	}
}

func TestInvalidRoutes(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	f := n.fixture()
	for _, tc := range []struct {
		body   object
		status int
		code   string
		field  string
	}{
		{object{"token_id": "tk_" + unknownID, "category": "", "destination_ids": []string{f.destination}}, 404, "not_found", "token_id"},
		{object{"category": "", "destination_ids": []string{f.destination}}, 404, "not_found", "token_id"},
		{object{"token_id": f.token, "category": "", "destination_ids": []string{f.destination, "ds_" + unknownID}}, 404, "not_found", "destination_ids"},
		{object{"token_id": f.token, "category": " alertas", "destination_ids": []string{}}, 422, "validation", "category"},
		{object{"token_id": f.token, "category": strings.Repeat("ñ", 65), "destination_ids": []string{}}, 422, "validation", "category"},
		// Olvidar un campo no puede borrar rutas.
		{object{"token_id": f.token, "category": "alertas"}, 422, "validation", "destination_ids"},
		{object{"token_id": f.token, "category": "alertas", "destination_ids": nil}, 422, "validation", "destination_ids"},
		{object{"token_id": f.token, "destination_ids": []string{}}, 422, "validation", "category"},
	} {
		n.do("PUT", "/api/routes", tc.body).wantError(tc.status, tc.code, tc.field)
	}
	if got := pluck(t, n.do("GET", "/api/routes", nil).object()["routes"], "id"); !slices.Equal(got, []string{f.route}) {
		t.Errorf("rutas %v", got)
	}
}

// R7: una ruta hacia algo que ya no existe se ignora hasta que llega su borrado.
func TestOrphanRoutesHidden_R7(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	f := n.fixture()
	for _, d := range []model.RouteData{
		{TokenID: "tk_" + unknownID, DestinationID: f.destination},
		{TokenID: f.token, DestinationID: "ds_" + unknownID},
	} {
		put(t, n.rt().State, model.KindRoute, must(model.GenerateID(model.KindRoute)), d)
	}
	if got := pluck(t, n.do("GET", "/api/routes", nil).object()["routes"], "id"); !slices.Equal(got, []string{f.route}) {
		t.Errorf("rutas %v", got)
	}
}

func TestDuplicateRoutesMerged(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	f := n.fixture()
	put(t, n.rt().State, model.KindRoute, must(model.GenerateID(model.KindRoute)),
		model.RouteData{TokenID: f.token, Category: "alertas", DestinationID: f.destination})
	if got := n.setRoutes(f.token, "alertas", f.destination); len(got) != 1 {
		t.Errorf("rutas %v", got)
	}
	if got := objects(t, n.do("GET", "/api/routes", nil).object()["routes"]); len(got) != 1 {
		t.Errorf("rutas %v", got)
	}
}

func TestConcurrentPutRoutes(t *testing.T) {
	t.Parallel()
	n := startNode(t, "n1")
	f := n.fixture()
	other := n.newTelegram("Noche")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			n.do("PUT", "/api/routes", object{"token_id": f.token, "category": "", "destination_ids": []string{f.destination, other}})
		})
	}
	wg.Wait()
	if got := objects(t, n.do("GET", "/api/routes", nil).object()["routes"]); len(got) != 3 {
		t.Errorf("se esperaban tres rutas y hay %v", got)
	}
}
