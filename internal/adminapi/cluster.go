package adminapi

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/dylanvillacorta/heraldmesh/internal/cluster"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

func (s *server) getCluster(w http.ResponseWriter, req *request) error {
	status := req.rt.Cluster.Status()
	// Los contadores son del motor de entrega; el clúster no lo conoce.
	stats := req.rt.Engine.QueueStats()
	status.Queue = cluster.QueueStatus{Owned: stats.Owned, Copies: stats.Copies, Capacity: stats.Capacity}
	return writeJSON(w, http.StatusOK, status)
}

func (s *server) inviteNode(w http.ResponseWriter, req *request) error {
	var body struct {
		ID     string  `json:"id"`
		URL    *string `json:"url"`
		Rejoin bool    `json:"rejoin"`
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	nodeURL := ""
	if u := normalizeURL(body.URL); u != nil {
		nodeURL = *u
	}
	res, err := req.rt.Cluster.CreateInvite(strings.TrimSpace(body.ID), nodeURL, body.Rejoin)
	if err != nil {
		return writeFailure(err)
	}
	return writeJSON(w, http.StatusCreated, res)
}

func (s *server) patchNode(w http.ResponseWriter, req *request) error {
	id := req.params[0]
	if _, ok := req.rt.State.Snapshot().NodeByID(id); !ok {
		return writeFailure(cluster.ErrNodeNotFound)
	}
	var body struct {
		URL     nullable[string] `json:"url"`
		Enabled optional[bool]   `json:"enabled"`
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	_, _, err := edit(req.rt.State, model.KindNode, id, func(d *model.NodeData) error {
		if body.URL.set {
			d.URL = normalizeURL(body.URL.value)
		}
		if body.Enabled.set {
			d.Enabled = body.Enabled.value
		}
		return nil
	})
	if err != nil {
		return writeFailure(err)
	}
	nodes := req.rt.Cluster.Status().Nodes
	i := slices.IndexFunc(nodes, func(n cluster.NodeStatus) bool { return n.ID == id })
	if i < 0 {
		return writeFailure(cluster.ErrNodeNotFound)
	}
	return writeJSON(w, http.StatusOK, nodes[i])
}

func (s *server) removeNode(w http.ResponseWriter, req *request) error {
	// El aviso al nodo retirado no se corta porque se cierre el navegador (N9).
	rotation, err := req.rt.Cluster.RemoveNode(context.WithoutCancel(req.Context()), req.params[0])
	if err != nil {
		return writeFailure(err)
	}
	return writeJSON(w, http.StatusOK, struct {
		Rotation cluster.RotationStatus `json:"rotation"`
	}{rotation})
}

func (s *server) deleteInvite(w http.ResponseWriter, req *request) error {
	id := req.params[0]
	pending := req.rt.Cluster.Status().Invites
	if !slices.ContainsFunc(pending, func(inv cluster.InviteSummary) bool { return inv.NodeID == id }) {
		// No se dice «cancelada» de una invitación que ya se usó o caducó.
		return writeFailure(cluster.ErrInviteNotFound)
	}
	if err := req.rt.Cluster.DeleteInvite(id); err != nil {
		return writeFailure(err)
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *server) deleteConflict(w http.ResponseWriter, req *request) error {
	id := req.params[0]
	conflicts, err := req.rt.Store.ListConflicts()
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(conflicts, func(c model.Conflict) bool { return c.ID == id }) {
		return notFound("Ese cambio descartado ya no está en la lista.")
	}
	if err := req.rt.Store.DeleteConflict(id); err != nil {
		return writeFailure(err)
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *server) rejoinCluster(w http.ResponseWriter, req *request) error {
	var body struct {
		Invite string `json:"invite"`
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	invite := strings.TrimSpace(body.Invite)
	if payload, _, err := cluster.DecodeInviteCode(invite); err == nil && payload.NodeID != req.rt.NodeID {
		// El código está bien copiado: pedir que se copie otra vez no resolvería nada.
		return &apiError{status: http.StatusUnprocessableEntity, code: "invalid_invite", field: "invite",
			message: "Ese código es para el nodo " + payload.NodeID + " y este es " + req.rt.NodeID + ". Genera una invitación con el nombre de este nodo y la readmisión marcada."}
	}
	// La invitación vale una vez: cerrar el navegador no debe dejarla a medias.
	res, err := req.rt.Cluster.Rejoin(context.WithoutCancel(req.Context()), invite)
	if err != nil {
		return joinFailure(err)
	}
	return writeJSON(w, http.StatusOK, res)
}

// putSettings cambia los días de historial de este nodo (S5): no se replica.
func (s *server) putSettings(w http.ResponseWriter, req *request) error {
	var body struct {
		HistoryDays int `json:"history_days"`
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	if err := model.ValidateHistoryDays(body.HistoryDays); err != nil {
		return writeFailure(err)
	}
	if err := req.rt.Store.SaveHistoryDays(body.HistoryDays); err != nil {
		return writeFailure(err)
	}
	req.rt.Cluster.SetHistoryDays(body.HistoryDays)
	return writeJSON(w, http.StatusOK, cluster.SettingsStatus{HistoryDays: body.HistoryDays})
}
