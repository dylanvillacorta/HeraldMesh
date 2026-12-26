package adminapi

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/dylanvillacorta/heraldmesh/internal/cluster"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// apiError es una respuesta de error con la forma de contratos.md 2. cause solo
// se registra; nunca se envía al panel.
type apiError struct {
	status     int
	code       string
	message    string
	field      string
	retryAfter int
	cause      error
}

func (e *apiError) Error() string {
	if e.cause != nil {
		return e.code + ": " + e.cause.Error()
	}
	return e.code + ": " + e.message
}

func (e *apiError) Unwrap() error { return e.cause }

var (
	errBadOrigin = &apiError{status: http.StatusForbidden, code: "bad_origin",
		message: "La petición no viene del propio panel. Abre el panel desde su dirección y vuelve a intentarlo."}
	errBadHost = &apiError{status: http.StatusForbidden, code: "bad_origin",
		message: "El panel solo se abre con localhost o con una dirección IP, no con otro nombre. Cambia la dirección en el navegador."}
	errUnauthorized = &apiError{status: http.StatusUnauthorized, code: "unauthorized",
		message: "Tu sesión no existe o ha caducado. Inicia sesión de nuevo."}
	errNotConfigured = &apiError{status: http.StatusConflict, code: "not_configured",
		message: "Este nodo aún no está configurado. Completa primero el asistente inicial."}
	errAlreadyConfigured = &apiError{status: http.StatusConflict, code: "already_configured",
		message: "Este nodo ya está configurado o se está configurando."}
	errStarting = &apiError{status: http.StatusInternalServerError, code: "internal",
		message: "El nodo todavía está arrancando. Vuelve a intentarlo en unos segundos."}
	errInternal = &apiError{status: http.StatusInternalServerError, code: "internal",
		message: "Error interno del servidor. Revisa los registros del nodo."}
	errInvalidCredentials = &apiError{status: http.StatusUnauthorized, code: "invalid_credentials",
		message: "Usuario o contraseña incorrectos."}
	errInvalidSetupCode = &apiError{status: http.StatusUnauthorized, code: "invalid_setup_code", field: "code",
		message: "El código de configuración no es válido. Usa el último que aparece en el registro del nodo."}
	errInvalidInvite = &apiError{status: http.StatusUnprocessableEntity, code: "invalid_invite", field: "invite",
		message: "El código de invitación no es válido. Cópialo entero, desde hm1_."}
)

func invalidJSON(message string) *apiError {
	return &apiError{status: http.StatusBadRequest, code: "invalid_json", message: message}
}

func invalidField(field, message string) *apiError {
	return &apiError{status: http.StatusUnprocessableEntity, code: "validation", field: field, message: message}
}

func notFound(message string) *apiError {
	return &apiError{status: http.StatusNotFound, code: "not_found", message: message}
}

func conflict(code, message string) *apiError {
	return &apiError{status: http.StatusConflict, code: code, message: message}
}

func readOnly(message string) *apiError {
	return conflict("read_only", message)
}

// writeFailure traduce un error al guardar configuración o ajustes. Lo que no es
// una regla de negocio es un fallo de disco: no se cambió nada (R9).
func writeFailure(err error) error {
	if err == nil {
		return nil
	}
	var ae *apiError
	if errors.As(err, &ae) {
		return ae
	}
	var ve *model.ValidationError
	if errors.As(err, &ve) {
		return invalidField(ve.Field, ve.Message)
	}
	switch {
	case errors.Is(err, state.ErrNotFound), errors.Is(err, store.ErrNotFound):
		return notFound("No existe o ya se borró, quizá desde otro nodo.")
	case errors.Is(err, store.ErrReadOnly), errors.Is(err, cluster.ErrReadOnly):
		return readOnly("El nodo está en modo solo lectura: no admite cambios hasta que pueda escribir en su carpeta de datos.")
	case errors.Is(err, cluster.ErrNodeRemoved):
		return readOnly("Este nodo fue retirado del clúster. Vuelve a unirlo antes de cambiar los nodos.")
	case errors.Is(err, cluster.ErrPublicURLRequired):
		return conflict("public_url_required", "Este nodo necesita una dirección pública antes de invitar a otros.")
	case errors.Is(err, cluster.ErrNodeExists):
		return conflict("node_exists", "Ya hay un nodo activo con ese nombre. Marca la readmisión si quieres volver a unirlo.")
	case errors.Is(err, cluster.ErrCannotRemoveSelf):
		return conflict("cannot_remove_self", "Un nodo no puede quitarse a sí mismo. Hazlo desde el panel de otro nodo.")
	case errors.Is(err, cluster.ErrNodeNotFound):
		return notFound("Nodo no encontrado.")
	case errors.Is(err, cluster.ErrInviteNotFound):
		return notFound("Invitación no encontrada.")
	case errors.Is(err, cluster.ErrReencryptPending):
		return &apiError{status: http.StatusInsufficientStorage, code: "storage_failed", cause: err,
			message: "Aún quedan datos cifrados con la clave anterior. Vuelve a intentarlo en unos segundos y, si continúa, revisa el disco."}
	}
	return &apiError{status: http.StatusInsufficientStorage, code: "storage_failed", cause: err,
		message: "No se pudo guardar en disco y no se cambió nada. Revisa el espacio y los permisos de la carpeta de datos."}
}

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string  `json:"code"`
	Message string  `json:"message"`
	Field   *string `json:"field"`
}

// writeError responde con la forma de contratos.md 2 y registra los fallos del
// servidor. route es el patrón de la ruta: sin datos de la petición (G2).
func (s *server) writeError(w http.ResponseWriter, r *http.Request, route string, err error) {
	var ae *apiError
	if !errors.As(err, &ae) {
		internal := *errInternal
		internal.cause = err
		ae = &internal
	}
	if ae.status >= 500 {
		attrs := []any{"method", r.Method, "route", route, "status", ae.status, "code", ae.code}
		if ae.cause != nil {
			attrs = append(attrs, "error", ae.cause.Error())
		}
		s.logger.Error("petición fallida en la API privada", attrs...)
	}
	if ae.retryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(ae.retryAfter))
	}
	body := errorBody{Error: errorDetail{Code: ae.code, Message: ae.message}}
	if ae.field != "" {
		body.Error.Field = &ae.field
	}
	if wErr := writeJSON(w, ae.status, body); wErr != nil {
		s.logger.Error("no se pudo escribir la respuesta de error", "route", route, "error", wErr.Error())
	}
}
