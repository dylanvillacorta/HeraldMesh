package adminapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

const (
	defaultMessagesLimit = 50
	maxMessagesLimit     = 200
)

type messageView struct {
	ID          string         `json:"id"`
	CreatedAt   string         `json:"created_at"`
	ExpiresAt   string         `json:"expires_at"`
	TokenID     string         `json:"token_id"`
	TokenPrefix *string        `json:"token_prefix"`
	ClientID    *string        `json:"client_id"`
	ClientName  *string        `json:"client_name"`
	Category    string         `json:"category"`
	Title       string         `json:"title"`
	Status      string         `json:"status"`
	Owner       string         `json:"owner"`
	Turn        int            `json:"turn"`
	Deliveries  []deliveryView `json:"deliveries"`
}

type deliveryView struct {
	DestinationID   string  `json:"destination_id"`
	DestinationName *string `json:"destination_name"`
	Type            *string `json:"type"`
	Status          string  `json:"status"`
	Attempts        int     `json:"attempts"`
	NextAt          *string `json:"next_at"`
	LastError       *string `json:"last_error"`
	UpdatedAt       string  `json:"updated_at"`
}

// recordData lee un registro también si está borrado: su marca conserva el
// nombre visible (R6) y el historial lo sigue mostrando.
func recordData[T any](snap *state.Snapshot, kind model.Kind, id string) (data T, ok bool) {
	rec, ok := snap.Record(kind, id)
	if !ok {
		return data, false
	}
	return data, json.Unmarshal(rec.Data, &data) == nil
}

func newMessageView(snap *state.Snapshot, m store.MessageListItem) messageView {
	view := messageView{
		ID:         m.ID,
		CreatedAt:  m.CreatedAt,
		ExpiresAt:  m.ExpiresAt,
		TokenID:    m.TokenID,
		Category:   m.Category,
		Title:      m.Title,
		Status:     m.Status,
		Owner:      m.Owner,
		Turn:       m.Turn,
		Deliveries: make([]deliveryView, 0, len(m.Deliveries)),
	}
	if token, ok := recordData[model.TokenData](snap, model.KindToken, m.TokenID); ok {
		view.TokenPrefix = pointerOrNil(token.Prefix)
		view.ClientID = pointerOrNil(token.ClientID)
		if client, ok := recordData[model.ClientData](snap, model.KindClient, token.ClientID); ok {
			view.ClientName = pointerOrNil(client.Name)
		}
	}
	for _, d := range m.Deliveries {
		dv := deliveryView{
			DestinationID: d.DestinationID,
			Status:        string(d.Status),
			Attempts:      d.Attempts,
			LastError:     d.LastError,
			UpdatedAt:     d.UpdatedAt,
		}
		if d.Status == model.DeliveryPending {
			dv.NextAt = pointerOrNil(d.NextAt)
		}
		if dest, ok := recordData[model.DestinationData](snap, model.KindDestination, d.DestinationID); ok {
			dv.DestinationName = pointerOrNil(dest.Name)
			dv.Type = pointerOrNil(dest.Type)
		}
		view.Deliveries = append(view.Deliveries, dv)
	}
	return view
}

func listItem(m model.Message) store.MessageListItem {
	return store.MessageListItem{
		ID:         m.ID,
		CreatedAt:  m.CreatedAt,
		ExpiresAt:  m.ExpiresAt,
		TokenID:    m.TokenID,
		Category:   m.Category,
		Title:      m.Title,
		Owner:      m.Owner,
		Turn:       m.Turn,
		Status:     string(m.Status()),
		Deliveries: m.Deliveries,
	}
}

// parseFilter lee los filtros del historial; un parámetro vacío no filtra.
func parseFilter(query url.Values) (store.MessageFilter, error) {
	filter := store.MessageFilter{
		Status:        query.Get("status"),
		ClientID:      query.Get("client_id"),
		DestinationID: query.Get("destination_id"),
		Category:      query.Get("category"),
		Before:        query.Get("before"),
		Limit:         defaultMessagesLimit,
	}
	switch model.MessageStatus(filter.Status) {
	case "", model.MessagePending, model.MessageSent, model.MessagePartial, model.MessageFailed:
	default:
		return filter, invalidField("status", "El estado debe ser pending, sent, partial o failed.")
	}
	if filter.Before != "" {
		// Un cursor con otra forma se compararía como texto y daría una página al azar.
		createdAt, id, _ := strings.Cut(filter.Before, "|")
		if _, err := model.ParseTime(createdAt); err != nil || id == "" {
			return filter, invalidField("before", "El cursor debe ser el valor next de la página anterior.")
		}
	}
	if raw := query.Get("limit"); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > maxMessagesLimit {
			return filter, invalidField("limit", "El límite debe ser un número entre 1 y 200.")
		}
		filter.Limit = limit
	}
	return filter, nil
}

func (s *server) listMessages(w http.ResponseWriter, req *request) error {
	filter, err := parseFilter(req.URL.Query())
	if err != nil {
		return err
	}
	items, next, err := req.rt.Engine.ListMessages(filter)
	if err != nil {
		return err
	}
	snap := req.rt.State.Snapshot()
	views := make([]messageView, 0, len(items))
	for _, it := range items {
		views = append(views, newMessageView(snap, it))
	}
	return writeJSON(w, http.StatusOK, struct {
		Messages []messageView `json:"messages"`
		Next     *string       `json:"next"`
	}{views, next})
}

func (s *server) getMessage(w http.ResponseWriter, req *request) error {
	m, found, err := req.rt.Engine.GetMessage(req.params[0])
	if err != nil {
		return err
	}
	if !found {
		return notFound("Mensaje no encontrado.")
	}
	return writeJSON(w, http.StatusOK, struct {
		messageView
		Message string `json:"message"`
	}{newMessageView(req.rt.State.Snapshot(), listItem(m)), m.Message})
}

// retryMessage vuelve a poner en pendiente los destinos fallidos (L13).
func (s *server) retryMessage(w http.ResponseWriter, req *request) error {
	m, err := req.rt.Engine.RetryMessage(req.params[0])
	switch {
	case errors.Is(err, delivery.ErrNotFound):
		return notFound("Mensaje no encontrado.")
	case errors.Is(err, delivery.ErrNothingToRetry):
		return conflict("nothing_to_retry", "Este mensaje no tiene destinos fallidos que reintentar.")
	case err != nil:
		return err
	}
	return writeJSON(w, http.StatusAccepted, newMessageView(req.rt.State.Snapshot(), listItem(m)))
}
