package adminapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
)

type destinationView struct {
	ID        string                `json:"id"`
	Name      string                `json:"name"`
	Type      string                `json:"type"`
	Enabled   bool                  `json:"enabled"`
	UpdatedAt string                `json:"updated_at"`
	UpdatedBy string                `json:"updated_by"`
	Config    any                   `json:"config"`
	Secrets   map[string]secretView `json:"secrets"`
}

type secretView struct {
	Set  bool    `json:"set"`
	Hint *string `json:"hint"`
}

const secretHintLen = 4

// newDestinationView muestra la configuración completa y, de los secretos, solo
// si están puestos y el final del token de Telegram (P7).
func newDestinationView(rec model.Record, d model.DestinationData) (destinationView, error) {
	view := destinationView{
		ID:        rec.ID,
		Name:      d.Name,
		Type:      d.Type,
		Enabled:   d.Enabled,
		UpdatedAt: rec.UpdatedAt,
		UpdatedBy: rec.NodeID,
	}
	switch d.Type {
	case model.DestinationTelegram:
		var cfg model.TelegramConfig
		if err := json.Unmarshal(d.Config, &cfg); err != nil {
			return destinationView{}, fmt.Errorf("leer configuración del destino %s: %w", rec.ID, err)
		}
		view.Config = cfg
		bot := secretView{Set: d.Secrets.BotToken != ""}
		// Un token tan corto como la pista se revelaría entero.
		if runes := []rune(d.Secrets.BotToken); len(runes) > secretHintLen {
			hint := string(runes[len(runes)-secretHintLen:])
			bot.Hint = &hint
		}
		view.Secrets = map[string]secretView{"bot_token": bot}
	case model.DestinationEmail:
		var cfg model.EmailConfig
		if err := json.Unmarshal(d.Config, &cfg); err != nil {
			return destinationView{}, fmt.Errorf("leer configuración del destino %s: %w", rec.ID, err)
		}
		if cfg.To == nil {
			cfg.To = []string{}
		}
		view.Config = cfg
		view.Secrets = map[string]secretView{"password": {Set: d.Secrets.Password != ""}}
	default:
		return destinationView{}, fmt.Errorf("destino %s de tipo desconocido", rec.ID)
	}
	return view, nil
}

// normalizeConfig lee config según el tipo y la devuelve completa y sin espacios
// sobrantes. Los valores los valida State al guardar.
func normalizeConfig(destType string, raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 {
		raw = json.RawMessage(`{}`)
	}
	switch destType {
	case model.DestinationTelegram:
		var cfg model.TelegramConfig
		if err := decodeObject(raw, &cfg); err != nil {
			return nil, err
		}
		cfg.ChatID = strings.TrimSpace(cfg.ChatID)
		return model.MarshalData(cfg)
	case model.DestinationEmail:
		var cfg model.EmailConfig
		if err := decodeObject(raw, &cfg); err != nil {
			return nil, err
		}
		cfg.Host = strings.TrimSpace(cfg.Host)
		cfg.Username = strings.TrimSpace(cfg.Username)
		cfg.From = strings.TrimSpace(cfg.From)
		cfg.FromName = strings.TrimSpace(cfg.FromName)
		to := make([]string, 0, len(cfg.To))
		for _, addr := range cfg.To {
			to = append(to, strings.TrimSpace(addr))
		}
		cfg.To = to
		return model.MarshalData(cfg)
	}
	return nil, invalidField("type", "El tipo de destino debe ser telegram o email.")
}

// secretsInput son los secretos de la petición; uno ausente o vacío conserva el
// anterior (P7) y el del otro tipo se ignora.
type secretsInput struct {
	BotToken string `json:"bot_token"`
	Password string `json:"password"`
}

func (in secretsInput) apply(d *model.DestinationData) {
	switch d.Type {
	case model.DestinationTelegram:
		if token := strings.TrimSpace(in.BotToken); token != "" {
			d.Secrets.BotToken = token
		}
	case model.DestinationEmail:
		if in.Password != "" {
			d.Secrets.Password = in.Password
		}
	}
}

func errDestinationNotFound() error { return notFound("Destino no encontrado.") }

func destinationNameTaken(snap *state.Snapshot, name, exceptID string) bool {
	return slices.ContainsFunc(snap.Destinations(), func(dv state.DestinationView) bool {
		return dv.Data.Name == name && dv.Record.ID != exceptID
	})
}

func (s *server) listDestinations(w http.ResponseWriter, req *request) error {
	out := []destinationView{}
	for _, dv := range req.rt.State.Snapshot().Destinations() {
		view, err := newDestinationView(dv.Record, dv.Data)
		if err != nil {
			return err
		}
		out = append(out, view)
	}
	slices.SortFunc(out, func(a, b destinationView) int { return byName(a.Name, a.ID, b.Name, b.ID) })
	return writeJSON(w, http.StatusOK, struct {
		Destinations []destinationView `json:"destinations"`
	}{out})
}

func respondDestination(w http.ResponseWriter, status int, rec model.Record, d model.DestinationData) error {
	view, err := newDestinationView(rec, d)
	if err != nil {
		return err
	}
	return writeJSON(w, status, view)
}

func (s *server) getDestination(w http.ResponseWriter, req *request) error {
	dv, ok := req.rt.State.Snapshot().DestinationByID(req.params[0])
	if !ok {
		return errDestinationNotFound()
	}
	return respondDestination(w, http.StatusOK, dv.Record, dv.Data)
}

func (s *server) createDestination(w http.ResponseWriter, req *request) error {
	var body struct {
		Name    string                    `json:"name"`
		Type    string                    `json:"type"`
		Config  optional[json.RawMessage] `json:"config"`
		Secrets secretsInput              `json:"secrets"`
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	cfg, err := normalizeConfig(body.Type, body.Config.value)
	if err != nil {
		return err
	}
	data := model.DestinationData{Name: strings.TrimSpace(body.Name), Type: body.Type, Enabled: true, Config: cfg}
	body.Secrets.apply(&data)
	id, err := model.GenerateID(model.KindDestination)
	if err != nil {
		return err
	}
	s.configMu.Lock()
	defer s.configMu.Unlock()
	if destinationNameTaken(req.rt.State.Snapshot(), data.Name, "") {
		return duplicateName("destino")
	}
	rec, err := req.rt.State.PutLocal(model.KindDestination, id, data, false)
	if err != nil {
		return writeFailure(err)
	}
	return respondDestination(w, http.StatusCreated, rec, data)
}

func (s *server) patchDestination(w http.ResponseWriter, req *request) error {
	id := req.params[0]
	dv, ok := req.rt.State.Snapshot().DestinationByID(id)
	if !ok {
		return errDestinationNotFound()
	}
	var body struct {
		Name    optional[string]          `json:"name"`
		Type    optional[string]          `json:"type"`
		Enabled optional[bool]            `json:"enabled"`
		Config  optional[json.RawMessage] `json:"config"`
		Secrets secretsInput              `json:"secrets"`
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	if body.Type.set && body.Type.value != dv.Data.Type {
		return invalidField("type", "El tipo de un destino no se puede cambiar. Crea otro destino.")
	}
	var cfg json.RawMessage
	if body.Config.set {
		var err error
		if cfg, err = normalizeConfig(dv.Data.Type, body.Config.value); err != nil {
			return err
		}
	}
	name := strings.TrimSpace(body.Name.value)

	s.configMu.Lock()
	defer s.configMu.Unlock()
	if body.Name.set && destinationNameTaken(req.rt.State.Snapshot(), name, id) {
		return duplicateName("destino")
	}
	rec, data, err := edit(req.rt.State, model.KindDestination, id, func(d *model.DestinationData) error {
		if body.Name.set {
			d.Name = name
		}
		if body.Enabled.set {
			d.Enabled = body.Enabled.value
		}
		if body.Config.set {
			d.Config = cfg
		}
		body.Secrets.apply(d)
		return nil
	})
	if err != nil {
		return writeFailure(err)
	}
	return respondDestination(w, http.StatusOK, rec, data)
}

func (s *server) deleteDestination(w http.ResponseWriter, req *request) error {
	id := req.params[0]
	if _, ok := req.rt.State.Snapshot().DestinationByID(id); !ok {
		return errDestinationNotFound()
	}
	if _, err := req.rt.State.DeleteDestinationCascade(id); err != nil {
		return writeFailure(err)
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// testDestination envía un mensaje fijo sin cola ni historial (P8).
func (s *server) testDestination(w http.ResponseWriter, req *request) error {
	dv, ok := req.rt.State.Snapshot().DestinationByID(req.params[0])
	if !ok {
		return errDestinationNotFound()
	}
	if !dv.Data.Enabled {
		msg := "El destino está deshabilitado. Habilítalo para enviar una prueba."
		kind := string(channel.ErrorPermanent)
		return writeJSON(w, http.StatusOK, delivery.TestResult{Error: &msg, Kind: &kind})
	}
	res := req.rt.Engine.TestDestination(req.Context(), dv.Data, "HeraldMesh")
	if res.Error != nil {
		// E9 vale también aquí: el texto del canal acaba en el navegador.
		clean := channel.SanitizeError(*res.Error, []string{dv.Data.Secrets.BotToken, dv.Data.Secrets.Password}, channel.MaxErrorRunes)
		res.Error = &clean
	}
	return writeJSON(w, http.StatusOK, res)
}
