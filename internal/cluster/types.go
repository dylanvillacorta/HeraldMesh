package cluster

import (
	"context"
	"errors"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// Errores de negocio expuestos por cluster (mapeados a contratos.md 2 y 3.3).
var (
	ErrPublicURLRequired = errors.New("este nodo necesita una dirección pública antes de invitar")
	ErrNodeExists        = errors.New("ya existe un nodo activo con ese nombre")
	ErrCannotRemoveSelf  = errors.New("un nodo no puede quitarse a sí mismo")
	ErrNodeNotFound      = errors.New("nodo no encontrado")
	ErrInviteNotFound    = errors.New("invitación no encontrada")
	ErrInvalidInvite     = errors.New("código de invitación inválido")
	ErrJoinFailed        = errors.New("no se pudo completar la unión al clúster")
	ErrUnauthorized      = errors.New("petición /sync rechazada por autenticación")
	ErrReadOnly          = errors.New("el nodo está en modo solo lectura")
	ErrNodeRemoved       = errors.New("este nodo fue retirado del clúster y debe volver a unirse")
	ErrReencryptPending  = errors.New("quedan datos pendientes de recifrar con la clave anterior")

	errRotationNotAdopted = errors.New("el llavero no aceptó la clave nueva")

	// Errores de protocolo para msg_put (contratos.md 3.3).
	ErrMsgConflict = errors.New("conflict")
	ErrMsgFull     = errors.New("full")
	ErrMsgDisabled = errors.New("disabled")
	ErrMsgStale    = errors.New("stale")
)

// errCodeKeyNotAdopted es el código con el que se rechaza key_rotate cuando adoptar la clave ahora
// perdería datos o dejaría la clave a un nodo retirado; quien rota lo reintenta (N14).
const errCodeKeyNotAdopted = "key_not_adopted"

// MessageHandler es la interfaz mínima que se inyecta en Cluster para delegar
// las operaciones msg_* hacia internal/delivery (contratos.md 3.3 y 6).
type MessageHandler interface {
	HandleMsgPut(ctx context.Context, fromNode string, msg model.Message) error
	HandleMsgLease(ctx context.Context, fromNode string, items []MsgLeaseItem) (unknown []string, stale []MsgStaleItem)
	HandleMsgDone(ctx context.Context, fromNode string, id string, turn int, deliveries []model.Delivery)
	HandleMsgState(ctx context.Context, fromNode string, ids []string) []MsgStateItem
}

// InviteResult es la respuesta de CreateInvite (contratos.md 2.6).
type InviteResult struct {
	NodeID    string `json:"node_id"`
	URL       string `json:"url"`
	Code      string `json:"code"`
	ExpiresAt string `json:"expires_at"`
}

// InviteSummary representa una invitación pendiente sin exponer su secreto (contratos.md 2.6).
type InviteSummary struct {
	NodeID    string `json:"node_id"`
	URL       string `json:"url"`
	ExpiresAt string `json:"expires_at"`
}

// NodeStatus representa el estado de un nodo en GET /api/cluster (contratos.md 2.6).
type NodeStatus struct {
	ID           string  `json:"id"`
	URL          *string `json:"url"`
	Enabled      bool    `json:"enabled"`
	Self         bool    `json:"self"`
	Status       string  `json:"status"`
	LastOKAt     *string `json:"last_ok_at"`
	LastError    *string `json:"last_error"`
	ClockSkewMs  int64   `json:"clock_skew_ms"`
	ConfigInSync bool    `json:"config_in_sync"`
}

// RotationStatus describe una rotación de clave en curso o con fallos (contratos.md 2.6).
type RotationStatus struct {
	Epoch   uint64   `json:"epoch"`
	Pending []string `json:"pending"`
	Failed  []string `json:"failed"`
}

// Warning representa un aviso visible en la pantalla de clúster (contratos.md 2.6).
type Warning struct {
	Code     string  `json:"code"`
	Severity string  `json:"severity"`
	NodeID   *string `json:"node_id"`
	Message  string  `json:"message"`
}

// QueueStatus resume la cola de mensajes para GET /api/cluster (contratos.md 2.6).
type QueueStatus struct {
	Owned    int `json:"owned"`
	Copies   int `json:"copies"`
	Capacity int `json:"capacity"`
}

// DiskStatusView resume el estado del disco para GET /api/cluster (contratos.md 2.6).
type DiskStatusView struct {
	OK       bool    `json:"ok"`
	ReadOnly bool    `json:"read_only"`
	Error    *string `json:"error"`
}

// SettingsStatus resume los ajustes locales del nodo para GET /api/cluster (contratos.md 2.6).
type SettingsStatus struct {
	HistoryDays int `json:"history_days"`
}

// ClusterStatus es la forma exacta de GET /api/cluster (contratos.md 2.6).
type ClusterStatus struct {
	Self      string           `json:"self"`
	Epoch     uint64           `json:"epoch"`
	KeyID     string           `json:"key_id"`
	State     string           `json:"state"`
	Nodes     []NodeStatus     `json:"nodes"`
	Invites   []InviteSummary  `json:"invites"`
	Conflicts []model.Conflict `json:"conflicts"`
	Warnings  []Warning        `json:"warnings"`
	Rotation  *RotationStatus  `json:"rotation"`
	Queue     QueueStatus      `json:"queue"`
	Disk      DiskStatusView   `json:"disk"`
	Settings  SettingsStatus   `json:"settings"`
}

// RejoinResult es la respuesta de Rejoin (contratos.md 2.6).
type RejoinResult struct {
	NodeID string   `json:"node_id"`
	Nodes  []string `json:"nodes"`
}

// JoinClientResult contiene los datos obtenidos al ejecutar join contra un invitador (N5).
type JoinClientResult struct {
	NodeID    string
	URL       string
	Epoch     uint64
	RotatedBy string
	Key       []byte
	Records   []model.Record
}
