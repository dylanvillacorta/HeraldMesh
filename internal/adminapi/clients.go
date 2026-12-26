package adminapi

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
)

type clientView struct {
	ID        string      `json:"id"`
	Name      string      `json:"name"`
	Enabled   bool        `json:"enabled"`
	UpdatedAt string      `json:"updated_at"`
	UpdatedBy string      `json:"updated_by"`
	Tokens    []tokenView `json:"tokens"`
}

type tokenView struct {
	ID        string `json:"id"`
	ClientID  string `json:"client_id"`
	Prefix    string `json:"prefix"`
	RateLimit int    `json:"rate_limit"`
	Enabled   bool   `json:"enabled"`
	UpdatedAt string `json:"updated_at"`
	UpdatedBy string `json:"updated_by"`
}

func newTokenView(rec model.Record, d model.TokenData) tokenView {
	return tokenView{
		ID:        rec.ID,
		ClientID:  d.ClientID,
		Prefix:    d.Prefix,
		RateLimit: d.RateLimit,
		Enabled:   d.Enabled,
		UpdatedAt: rec.UpdatedAt,
		UpdatedBy: rec.NodeID,
	}
}

func tokenViews(snap *state.Snapshot, clientID string) []tokenView {
	out := []tokenView{}
	for _, tv := range snap.TokensByClient(clientID) {
		out = append(out, newTokenView(tv.Record, tv.Data))
	}
	return out
}

func newClientView(snap *state.Snapshot, cv state.ClientView) clientView {
	return clientView{
		ID:        cv.Record.ID,
		Name:      cv.Data.Name,
		Enabled:   cv.Data.Enabled,
		UpdatedAt: cv.Record.UpdatedAt,
		UpdatedBy: cv.Record.NodeID,
		Tokens:    tokenViews(snap, cv.Record.ID),
	}
}

// byName ordena por nombre sin distinguir mayúsculas; el ID desempata para que
// dos nombres iguales no bailen entre peticiones.
func byName(aName, aID, bName, bID string) int {
	return cmp.Or(
		strings.Compare(strings.ToLower(aName), strings.ToLower(bName)),
		strings.Compare(aName, bName),
		strings.Compare(aID, bID),
	)
}

func errClientNotFound() error { return notFound("Cliente no encontrado.") }
func errTokenNotFound() error  { return notFound("Token no encontrado.") }

func duplicateName(what string) *apiError {
	e := conflict("duplicate", "Ya existe un "+what+" con ese nombre.")
	e.field = "name"
	return e
}

func clientNameTaken(snap *state.Snapshot, name, exceptID string) bool {
	return slices.ContainsFunc(snap.Clients(), func(cv state.ClientView) bool {
		return cv.Data.Name == name && cv.Record.ID != exceptID
	})
}

// errUnchanged cancela una edición que dejaría el registro igual: subir su
// versión solo provocaría envíos y conflictos falsos en los demás nodos.
var errUnchanged = errors.New("sin cambios")

// edit modifica los datos de un registro sobre su copia vigente, con el candado
// de State tomado: apply no puede llamar a State.
func edit[T any](st *state.State, kind model.Kind, id string, apply func(*T) error) (model.Record, T, error) {
	var current model.Record
	var data T
	rec, err := st.EditLocal(kind, id, func(cur model.Record) (any, bool, error) {
		if cur.Deleted {
			return nil, false, state.ErrNotFound
		}
		if err := json.Unmarshal(cur.Data, &data); err != nil {
			return nil, false, fmt.Errorf("leer datos de %s: %w", kind, err)
		}
		before, err := model.MarshalData(data)
		if err != nil {
			return nil, false, err
		}
		if err := apply(&data); err != nil {
			return nil, false, err
		}
		after, err := model.MarshalData(data)
		if err != nil {
			return nil, false, err
		}
		if bytes.Equal(before, after) {
			current = cur
			return nil, false, errUnchanged
		}
		return data, false, nil
	})
	if errors.Is(err, errUnchanged) {
		return current, data, nil
	}
	return rec, data, err
}

func (s *server) listClients(w http.ResponseWriter, req *request) error {
	snap := req.rt.State.Snapshot()
	out := []clientView{}
	for _, cv := range snap.Clients() {
		out = append(out, newClientView(snap, cv))
	}
	slices.SortFunc(out, func(a, b clientView) int { return byName(a.Name, a.ID, b.Name, b.ID) })
	return writeJSON(w, http.StatusOK, struct {
		Clients []clientView `json:"clients"`
	}{out})
}

func (s *server) respondClient(w http.ResponseWriter, req *request, status int, id string) error {
	snap := req.rt.State.Snapshot()
	cv, ok := snap.ClientByID(id)
	if !ok {
		return errClientNotFound()
	}
	return writeJSON(w, status, newClientView(snap, cv))
}

func (s *server) getClient(w http.ResponseWriter, req *request) error {
	return s.respondClient(w, req, http.StatusOK, req.params[0])
}

func (s *server) createClient(w http.ResponseWriter, req *request) error {
	var body struct {
		Name string `json:"name"`
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	name := strings.TrimSpace(body.Name)
	id, err := model.GenerateID(model.KindClient)
	if err != nil {
		return err
	}
	s.configMu.Lock()
	defer s.configMu.Unlock()
	if clientNameTaken(req.rt.State.Snapshot(), name, "") {
		return duplicateName("cliente")
	}
	if _, err := req.rt.State.PutLocal(model.KindClient, id, model.ClientData{Name: name, Enabled: true}, false); err != nil {
		return writeFailure(err)
	}
	return s.respondClient(w, req, http.StatusCreated, id)
}

func (s *server) patchClient(w http.ResponseWriter, req *request) error {
	var body struct {
		Name    optional[string] `json:"name"`
		Enabled optional[bool]   `json:"enabled"`
	}
	id := req.params[0]
	if _, ok := req.rt.State.Snapshot().ClientByID(id); !ok {
		return errClientNotFound()
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	s.configMu.Lock()
	defer s.configMu.Unlock()
	name := strings.TrimSpace(body.Name.value)
	if body.Name.set && clientNameTaken(req.rt.State.Snapshot(), name, id) {
		return duplicateName("cliente")
	}
	_, _, err := edit(req.rt.State, model.KindClient, id, func(d *model.ClientData) error {
		if body.Name.set {
			d.Name = name
		}
		if body.Enabled.set {
			d.Enabled = body.Enabled.value
		}
		return nil
	})
	if err != nil {
		return writeFailure(err)
	}
	return s.respondClient(w, req, http.StatusOK, id)
}

func (s *server) deleteClient(w http.ResponseWriter, req *request) error {
	id := req.params[0]
	if _, ok := req.rt.State.Snapshot().ClientByID(id); !ok {
		return errClientNotFound()
	}
	if _, err := req.rt.State.DeleteClientCascade(id); err != nil {
		return writeFailure(err)
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *server) listTokens(w http.ResponseWriter, req *request) error {
	snap := req.rt.State.Snapshot()
	if _, ok := snap.ClientByID(req.params[0]); !ok {
		return errClientNotFound()
	}
	return writeJSON(w, http.StatusOK, struct {
		Tokens []tokenView `json:"tokens"`
	}{tokenViews(snap, req.params[0])})
}

func (s *server) createToken(w http.ResponseWriter, req *request) error {
	clientID := req.params[0]
	var body struct {
		RateLimit optional[int] `json:"rate_limit"`
	}
	if _, ok := req.rt.State.Snapshot().ClientByID(clientID); !ok {
		return errClientNotFound()
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	rateLimit := model.DefaultRateLimit
	if body.RateLimit.set {
		rateLimit = body.RateLimit.value
	}
	id, err := model.GenerateID(model.KindToken)
	if err != nil {
		return err
	}
	secret, prefix, hash, err := model.GenerateTokenSecret()
	if err != nil {
		return err
	}
	data := model.TokenData{ClientID: clientID, Hash: hash, Prefix: prefix, RateLimit: rateLimit, Enabled: true}
	rec, err := req.rt.State.PutLocal(model.KindToken, id, data, false)
	if err != nil {
		return writeFailure(err)
	}
	return writeJSON(w, http.StatusCreated, struct {
		Token  tokenView `json:"token"`
		Secret string    `json:"secret"`
	}{newTokenView(rec, data), secret})
}

// requireToken comprueba que el token exista y sea de ese cliente.
func requireToken(snap *state.Snapshot, clientID, tokenID string) error {
	if _, ok := snap.ClientByID(clientID); !ok {
		return errClientNotFound()
	}
	if tv, ok := snap.TokenByID(tokenID); !ok || tv.Data.ClientID != clientID {
		return errTokenNotFound()
	}
	return nil
}

func (s *server) patchToken(w http.ResponseWriter, req *request) error {
	clientID, tokenID := req.params[0], req.params[1]
	if err := requireToken(req.rt.State.Snapshot(), clientID, tokenID); err != nil {
		return err
	}
	var body struct {
		RateLimit optional[int]  `json:"rate_limit"`
		Enabled   optional[bool] `json:"enabled"`
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	rec, data, err := edit(req.rt.State, model.KindToken, tokenID, func(d *model.TokenData) error {
		if body.RateLimit.set {
			d.RateLimit = body.RateLimit.value
		}
		if body.Enabled.set {
			d.Enabled = body.Enabled.value
		}
		return nil
	})
	if err != nil {
		return writeFailure(err)
	}
	return writeJSON(w, http.StatusOK, newTokenView(rec, data))
}

func (s *server) deleteToken(w http.ResponseWriter, req *request) error {
	if err := requireToken(req.rt.State.Snapshot(), req.params[0], req.params[1]); err != nil {
		return err
	}
	if _, err := req.rt.State.DeleteTokenCascade(req.params[1]); err != nil {
		return writeFailure(err)
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
