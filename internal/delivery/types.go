package delivery

import (
	"context"
	"errors"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

const (
	// DefaultNotifyWait es el tiempo máximo de espera de /notify (M10).
	DefaultNotifyWait = 5 * time.Second
	// DefaultMaxOwned es la capacidad de mensajes propios pendientes (M13).
	DefaultMaxOwned = 10_000
	// DefaultMaxOwnedBytes es la capacidad de memoria para mensajes propios (M13).
	DefaultMaxOwnedBytes = 128 * 1024 * 1024
	// DefaultMaxCopies es la capacidad de copias de otros nodos (M13).
	DefaultMaxCopies = 20_000
	// DefaultMaxCopiesBytes es la capacidad de memoria para copias (M13).
	DefaultMaxCopiesBytes = 128 * 1024 * 1024
	// DefaultMaxConcurrentPerDest es el máximo de envíos simultáneos por destino (E1).
	DefaultMaxConcurrentPerDest = 4
	// DefaultAttemptTimeout es el plazo por intento de envío hacia un destino (E1).
	DefaultAttemptTimeout = 15 * time.Second
	// DefaultMessageTTL es la ventana de idempotencia y caducidad (M5, E8).
	DefaultMessageTTL = 24 * time.Hour
	// DefaultLeaseInterval es la frecuencia de renovación de reserva (L4).
	DefaultLeaseInterval = 10 * time.Second
	// DefaultFailoverStep es el tiempo sin renovación por posición circular (L5).
	DefaultFailoverStep = 30 * time.Second
	// DefaultCopyRetryInterval es el reintento de copia msg_put (L2).
	DefaultCopyRetryInterval = 5 * time.Second
	// DefaultDoneRetryWindow es el plazo de reintento de msg_done (L9).
	DefaultDoneRetryWindow = 10 * time.Minute
	// DefaultDoneRetryInterval es el intervalo entre reintentos de msg_done (L9).
	DefaultDoneRetryInterval = 5 * time.Second
	// DefaultFailoverStateTimeout es el plazo de msg_state previo al relevo (L5).
	DefaultFailoverStateTimeout = 2 * time.Second
	// DefaultStartupStateTimeout es el plazo de msg_state al arrancar (L11).
	DefaultStartupStateTimeout = 3 * time.Second
	// DefaultShutdownWait es el plazo de espera de envíos en curso al apagar (L12).
	DefaultShutdownWait = 10 * time.Second
	// DefaultHandoffThreshold son los fallos temporales seguidos para ceder (L6).
	DefaultHandoffThreshold = 3
)

// BackoffSchedule define las esperas tras fallos temporales seguidos (E3).
var BackoffSchedule = []time.Duration{
	5 * time.Second,
	15 * time.Second,
	45 * time.Second,
	120 * time.Second,
	300 * time.Second,
}

// BackoffForAttempt devuelve la espera correspondiente al número de intento
// (1-indexado tras el fallo), respetando Retry-After hasta 1 hora (E3).
func BackoffForAttempt(attempts int, retryAfter time.Duration) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	idx := attempts - 1
	if idx >= len(BackoffSchedule) {
		idx = len(BackoffSchedule) - 1
	}
	d := BackoffSchedule[idx]
	if retryAfter > d {
		d = retryAfter
	}
	if d > time.Hour {
		d = time.Hour
	}
	return d
}

// MsgPutRequest es el cuerpo de la operación msg_put (contratos.md 3.3).
type MsgPutRequest struct {
	Message model.Message `json:"message"`
}

// MsgPutResponse es la respuesta de la operación msg_put (contratos.md 3.3).
type MsgPutResponse struct {
	Stored bool `json:"stored"`
}

// MsgLeaseItem identifica un mensaje y turno en msg_lease (contratos.md 3.3).
type MsgLeaseItem struct {
	ID   string `json:"id"`
	Turn int    `json:"turn"`
}

// MsgLeaseRequest es el cuerpo de la operación msg_lease (contratos.md 3.3).
type MsgLeaseRequest struct {
	Items []MsgLeaseItem `json:"items"`
}

// MsgLeaseStale informa de un mensaje con un turno mayor en otro nodo.
type MsgLeaseStale struct {
	ID    string `json:"id"`
	Turn  int    `json:"turn"`
	Owner string `json:"owner"`
}

// MsgLeaseResponse es la respuesta de la operación msg_lease (contratos.md 3.3).
type MsgLeaseResponse struct {
	Unknown []string        `json:"unknown"`
	Stale   []MsgLeaseStale `json:"stale"`
}

// MsgDoneRequest es el cuerpo de la operación msg_done (contratos.md 3.3).
type MsgDoneRequest struct {
	ID         string           `json:"id"`
	Turn       int              `json:"turn"`
	Deliveries []model.Delivery `json:"deliveries"`
}

// MsgDoneResponse es la respuesta de la operación msg_done (contratos.md 3.3).
type MsgDoneResponse struct{}

// MsgStateRequest es el cuerpo de la operación msg_state (contratos.md 3.3).
type MsgStateRequest struct {
	IDs []string `json:"ids"`
}

// MsgStateItem resume el estado conocido de un mensaje en msg_state.
type MsgStateItem struct {
	ID         string           `json:"id"`
	Turn       int              `json:"turn"`
	Owner      string           `json:"owner"`
	Deliveries []model.Delivery `json:"deliveries"`
}

// MsgStateResponse es la respuesta de la operación msg_state (contratos.md 3.3).
type MsgStateResponse struct {
	Messages []MsgStateItem `json:"messages"`
}

// Códigos de error de msg_put según contratos.md 3.3.
const (
	PeerErrConflict = "conflict"
	PeerErrFull     = "full"
	PeerErrDisabled = "disabled"
	PeerErrStale    = "stale"
)

// Peers es la interfaz de comunicación con otros nodos que necesita delivery
// (contratos.md 3.3 y 6). La implementa internal/cluster.
type Peers interface {
	EnabledPeers(fromNodeID string) []string
	SendMsgPut(ctx context.Context, targetNodeID string, req MsgPutRequest) (MsgPutResponse, error)
	SendMsgLease(ctx context.Context, targetNodeID string, req MsgLeaseRequest) (MsgLeaseResponse, error)
	SendMsgDone(ctx context.Context, targetNodeID string, req MsgDoneRequest) (MsgDoneResponse, error)
	SendMsgState(ctx context.Context, targetNodeID string, req MsgStateRequest) (MsgStateResponse, error)
}

// PeerError representa un error estructurado devuelto por un par en /sync
// (contratos.md 3.3). Se comprueba con errors.As / IsPeerError.
type PeerError struct {
	Code    string
	Message string
}

func (e *PeerError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.Code
}

// IsPeerError informa si err contiene un *PeerError con el código indicado.
func IsPeerError(err error, code string) bool {
	var pe *PeerError
	return errors.As(err, &pe) && pe.Code == code
}

// messagePersistence es la extensión opcional de MessageStore que permite a
// delivery respetar M14 (no sobrescribir el contenido de un mensaje completo al
// persistir un resumen y esperar a que SQLite confirme la escritura).
type messagePersistence interface {
	EnqueueMessageState(msg model.Message)
	IsMessagePersisted(id string) bool
}

// MessageStore abstrae el almacenamiento SQLite para permitir pruebas aisladas.
// La implementa *store.Store.
type MessageStore interface {
	EnqueueMessage(msg model.Message)
	EnqueueArchiveAndReplace(oldID, archivedID string, newMsg model.Message)
	LoadPendingMessages() ([]model.Message, error)
	LoadRecentMessageKeys(since time.Time) ([]store.MessageKeySummary, error)
	GetMessage(id string) (model.Message, bool, error)
	ListMessages(filter store.MessageFilter) ([]store.MessageListItem, *string, error)
	Flush(ctx context.Context) error
}

// AcceptInput son los datos ya validados (M1–M3) que entrega /notify.
type AcceptInput struct {
	TokenID        string
	IdempotencyKey string
	Title          string
	Message        string
	Category       string
}

// NotifyResult es la respuesta estructurada de AcceptAndWait (contratos.md 1).
type NotifyResult struct {
	HTTPStatus     int    `json:"-"`
	ErrorCode      string `json:"-"`
	ErrorMessage   string `json:"-"`
	ID             string `json:"id"`
	IdempotencyKey string `json:"idempotency_key"`
	Status         string `json:"status"`
	Sent           int    `json:"sent"`
	Failed         int    `json:"failed"`
	Pending        int    `json:"pending"`
}

// QueueStats informa la ocupación actual de la cola (contratos.md 2.6).
type QueueStats struct {
	Owned    int `json:"owned"`
	Copies   int `json:"copies"`
	Capacity int `json:"capacity"`
}

// TestResult es el resultado de una prueba directa de destino (P8, contratos.md 2.3).
type TestResult struct {
	OK         bool    `json:"ok"`
	DurationMS int64   `json:"duration_ms"`
	Error      *string `json:"error"`
	Kind       *string `json:"kind"`
}
