package adminapi

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/dylanvillacorta/heraldmesh/internal/cluster"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/setup"
)

type sessionView struct {
	Username string `json:"username"`
	NodeID   string `json:"node_id"`
}

func (s *server) getSetup(w http.ResponseWriter, req *request) error {
	return writeJSON(w, http.StatusOK, struct {
		Configured bool `json:"configured"`
	}{s.configured(req.rt)})
}

func (s *server) postSetup(w http.ResponseWriter, req *request) error {
	if s.configured(req.rt) {
		return errAlreadyConfigured
	}
	var body struct {
		Code     string  `json:"code"`
		Mode     string  `json:"mode"`
		Username string  `json:"username"`
		Password string  `json:"password"`
		NodeID   string  `json:"node_id"`
		URL      *string `json:"url"`
		Invite   string  `json:"invite"`
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	// Cerrar el navegador a mitad no debe dejar la invitación gastada y el nodo sin unir.
	ctx := context.WithoutCancel(req.Context())
	switch body.Mode {
	case "create":
		return s.createCluster(ctx, w, setup.CreateRequest{
			Code:     body.Code,
			Username: body.Username,
			Password: body.Password,
			NodeID:   strings.TrimSpace(body.NodeID),
			URL:      normalizeURL(body.URL),
		})
	case "join":
		res, err := s.opts.Setup.Join(ctx, setup.JoinRequest{Code: body.Code, Invite: strings.TrimSpace(body.Invite)})
		if err != nil {
			return setupFailure(err)
		}
		return writeJSON(w, http.StatusOK, struct {
			NodeID string   `json:"node_id"`
			Nodes  []string `json:"nodes"`
		}{res.NodeID, res.Nodes})
	}
	// El código se comprueba antes que nada: sin él no se da ninguna otra pista.
	if !s.opts.Setup.ValidateCode(body.Code) {
		return errInvalidSetupCode
	}
	return invalidField("mode", "Elige crear un clúster (create) o unirse a uno (join).")
}

func (s *server) createCluster(ctx context.Context, w http.ResponseWriter, in setup.CreateRequest) error {
	res, err := s.opts.Setup.Create(ctx, in)
	if err != nil {
		return setupFailure(err)
	}
	id, err := s.sessions.open(res.Node.Store, res.AdminID)
	if err != nil {
		// El clúster ya existe y la clave solo se entrega aquí: se responde igual y se entra por el inicio de sesión.
		s.logger.Error("clúster creado sin sesión inicial", "error", err.Error())
	} else {
		setSessionCookie(w, id)
	}
	return writeJSON(w, http.StatusCreated, struct {
		NodeID   string        `json:"node_id"`
		Username string        `json:"username"`
		KeyFile  setup.KeyFile `json:"key_file"`
	}{res.NodeID, res.Username, res.KeyFile})
}

func setupFailure(err error) error {
	var ve *model.ValidationError
	switch {
	case errors.Is(err, setup.ErrAlreadyConfigured):
		return errAlreadyConfigured
	case errors.Is(err, setup.ErrInvalidSetupCode):
		return errInvalidSetupCode
	case errors.Is(err, setup.ErrInvalidUsername):
		return invalidField("username", "El nombre de usuario debe tener entre 1 y 64 caracteres.")
	case errors.Is(err, setup.ErrInvalidPassword):
		return invalidField("password", "La contraseña debe tener entre 12 y 128 caracteres.")
	case errors.As(err, &ve) && ve.Field == "id":
		return invalidField("node_id", ve.Message)
	}
	return joinFailure(err)
}

// joinFailure traduce los errores de unirse o volver a unirse con una invitación.
func joinFailure(err error) error {
	switch {
	case errors.Is(err, cluster.ErrInvalidInvite):
		return errInvalidInvite
	case errors.Is(err, cluster.ErrJoinFailed):
		detail := strings.TrimPrefix(err.Error(), cluster.ErrJoinFailed.Error()+": ")
		return &apiError{status: http.StatusUnprocessableEntity, code: "join_failed",
			message: "No se pudo completar la unión (" + detail + "). El código vale una sola vez y caduca a los 15 minutos; comprueba también que el nodo que invita responda en su dirección."}
	}
	return writeFailure(err)
}

func (s *server) postLogin(w http.ResponseWriter, req *request) error {
	var body struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := readJSON(w, req.Request, &body); err != nil {
		return err
	}
	retryAfter, allowed := s.logins.begin(s.now())
	if !allowed {
		return &apiError{status: http.StatusTooManyRequests, code: "rate_limited", retryAfter: retryAfter,
			message: "Demasiados intentos fallidos en este nodo. Espera un minuto y vuelve a probar."}
	}
	ok := false
	defer func() { s.logins.end(s.now(), !ok) }()

	admin, found := req.rt.State.Snapshot().AdminByUsername(strings.TrimSpace(body.Username))
	if !found {
		// P5: un usuario inexistente tarda lo mismo que una contraseña errónea.
		setup.DummyVerify(body.Password)
		s.logger.Warn("inicio de sesión rechazado")
		return errInvalidCredentials
	}
	ok, err := setup.VerifyPassword(body.Password, admin.Data.PasswordHash)
	if err != nil {
		return err
	}
	if !ok {
		s.logger.Warn("inicio de sesión rechazado")
		return errInvalidCredentials
	}
	id, err := s.sessions.open(req.rt.Store, admin.Record.ID)
	if err != nil {
		return err
	}
	setSessionCookie(w, id)
	return writeJSON(w, http.StatusOK, sessionView{admin.Data.Username, req.rt.NodeID})
}

func (s *server) getSession(w http.ResponseWriter, req *request) error {
	return writeJSON(w, http.StatusOK, sessionView{req.username, req.rt.NodeID})
}

func (s *server) postLogout(w http.ResponseWriter, req *request) error {
	s.sessions.close(req.rt.Store, req.sessionID)
	clearSessionCookie(w)
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// normalizeURL acepta la barra final que escribe el navegador: «https://n1.dominio/»
// es la misma dirección y N2 solo admite la forma sin ruta. Vacía es ausente.
func normalizeURL(raw *string) *string {
	if raw == nil {
		return nil
	}
	return pointerOrNil(strings.TrimSuffix(strings.TrimSpace(*raw), "/"))
}
