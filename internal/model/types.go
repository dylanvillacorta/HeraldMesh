package model

import (
	"encoding/json"
	"fmt"
	"time"
)

// TimeLayout es el formato RFC 3339 en UTC con milisegundos usado en contratos.md.
const TimeLayout = "2006-01-02T15:04:05.000Z"

// MaxLineageLen es la cantidad máxima de entradas (versión, nodo) en el linaje (R2).
const MaxLineageLen = 16

// DefaultRateLimit es el límite por defecto de mensajes por minuto de un token.
const DefaultRateLimit = 60

// MinRateLimit y MaxRateLimit acotan el límite configurable de un token (M11).
const (
	MinRateLimit = 1
	MaxRateLimit = 6000
)

// DefaultHistoryDays, MinHistoryDays y MaxHistoryDays acotan la retención del historial (S5).
const (
	DefaultHistoryDays = 30
	MinHistoryDays     = 1
	MaxHistoryDays     = 365
)

// FormatTime formatea t en UTC con milisegundos según contratos.md.
func FormatTime(t time.Time) string {
	return t.UTC().Format(TimeLayout)
}

// ParseTime interpreta una marca de tiempo RFC 3339 (con o sin milisegundos).
func ParseTime(s string) (time.Time, error) {
	if t, err := time.Parse(TimeLayout, s); err == nil {
		return t.UTC(), nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("formato de fecha inválido %q: %w", s, err)
	}
	return t.UTC(), nil
}

// Kind identifica el tipo de registro replicado (R1, contratos.md 3.3).
type Kind string

const (
	KindNode        Kind = "node"
	KindClient      Kind = "client"
	KindToken       Kind = "token"
	KindDestination Kind = "destination"
	KindRoute       Kind = "route"
	KindAdmin       Kind = "admin"
)

// ValidKinds lista todos los tipos de registro replicado en orden estable.
var ValidKinds = []Kind{
	KindNode,
	KindClient,
	KindToken,
	KindDestination,
	KindRoute,
	KindAdmin,
}

// IsValid indica si k es un tipo de registro conocido.
func (k Kind) IsValid() bool {
	switch k {
	case KindNode, KindClient, KindToken, KindDestination, KindRoute, KindAdmin:
		return true
	default:
		return false
	}
}

// IDPrefix devuelve el prefijo de ID según R12 (vacío para nodos).
func (k Kind) IDPrefix() string {
	switch k {
	case KindClient:
		return "cl_"
	case KindToken:
		return "tk_"
	case KindDestination:
		return "ds_"
	case KindRoute:
		return "rt_"
	case KindAdmin:
		return "ad_"
	default:
		return ""
	}
}

// LineageEntry es un par (versión, nodo) del historial de un registro (R2).
// En JSON se codifica como un arreglo de dos elementos: [version, node_id].
type LineageEntry struct {
	Version int64
	NodeID  string
}

// MarshalJSON codifica la entrada como [version, node_id].
func (e LineageEntry) MarshalJSON() ([]byte, error) {
	return json.Marshal([2]any{e.Version, e.NodeID})
}

// UnmarshalJSON decodifica una entrada desde [version, node_id].
func (e *LineageEntry) UnmarshalJSON(data []byte) error {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("linaje inválido: %w", err)
	}
	if len(raw) != 2 {
		return fmt.Errorf("linaje inválido: se esperaban 2 elementos y llegaron %d", len(raw))
	}
	var v int64
	if err := json.Unmarshal(raw[0], &v); err != nil {
		return fmt.Errorf("versión de linaje inválida: %w", err)
	}
	var n string
	if err := json.Unmarshal(raw[1], &n); err != nil {
		return fmt.Errorf("nodo de linaje inválido: %w", err)
	}
	e.Version = v
	e.NodeID = n
	return nil
}

// Record es la cabecera común de todo registro replicado de configuración (R1).
type Record struct {
	Kind      Kind            `json:"kind"`
	ID        string          `json:"id"`
	Version   int64           `json:"version"`
	NodeID    string          `json:"node_id"`
	UpdatedAt string          `json:"updated_at"`
	Deleted   bool            `json:"deleted"`
	Lineage   []LineageEntry  `json:"lineage"`
	Data      json.RawMessage `json:"data"`
}

// RecordKey identifica de forma única un registro por tipo e ID.
type RecordKey struct {
	Kind Kind
	ID   string
}

// Key devuelve la clave única (tipo, ID) del registro.
func (r Record) Key() RecordKey {
	return RecordKey{Kind: r.Kind, ID: r.ID}
}

// Clone devuelve una copia profunda del registro.
func (r Record) Clone() Record {
	out := r
	if r.Lineage != nil {
		out.Lineage = make([]LineageEntry, len(r.Lineage))
		copy(out.Lineage, r.Lineage)
	}
	if r.Data != nil {
		out.Data = make(json.RawMessage, len(r.Data))
		copy(out.Data, r.Data)
	}
	return out
}

// AppendLineage devuelve una copia del linaje con la nueva entrada al final,
// conservando como máximo las últimas MaxLineageLen entradas (R2).
func AppendLineage(lineage []LineageEntry, entry LineageEntry) []LineageEntry {
	out := make([]LineageEntry, len(lineage)+1)
	copy(out, lineage)
	out[len(lineage)] = entry
	if len(out) > MaxLineageLen {
		out = append([]LineageEntry(nil), out[len(out)-MaxLineageLen:]...)
	}
	return out
}

// HasLineage indica si el par (version, nodeID) aparece en el linaje (R8).
func (r Record) HasLineage(version int64, nodeID string) bool {
	for _, e := range r.Lineage {
		if e.Version == version && e.NodeID == nodeID {
			return true
		}
	}
	return false
}

// RecordWins decide si incoming gana frente a existing según R4 y R5.
// En clientes, tokens, destinos, rutas y administradores un registro borrado
// gana a uno no borrado aunque tenga versión mayor (R5). En nodos manda solo R4.
func RecordWins(incoming, existing Record) bool {
	return RecordWinsMeta(incoming.Kind, incoming.Version, incoming.NodeID, incoming.Deleted,
		existing.Version, existing.NodeID, existing.Deleted)
}

// RecordWinsMeta decide si una cabecera entrante gana frente a una existente (R4, R5).
func RecordWinsMeta(kind Kind, inVer int64, inNode string, inDel bool, exVer int64, exNode string, exDel bool) bool {
	if kind != KindNode {
		if inDel && !exDel {
			return true
		}
		if !inDel && exDel {
			return false
		}
	}
	if inVer != exVer {
		return inVer > exVer
	}
	if inNode != exNode {
		return inNode > exNode
	}
	return inDel && !exDel
}

// MarshalData serializa v y lo devuelve como json.RawMessage.
func MarshalData(v any) (json.RawMessage, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("serializar data del registro: %w", err)
	}
	return json.RawMessage(b), nil
}

// DigestEntry es la entrada resumida de un registro usada en config_digest (contratos.md 3.3).
type DigestEntry struct {
	Kind    Kind   `json:"kind"`
	ID      string `json:"id"`
	Version int64  `json:"version"`
	NodeID  string `json:"node_id"`
	Deleted bool   `json:"deleted"`
}

// DigestWant identifica un registro que un par solicita recibir tras config_digest.
type DigestWant struct {
	Kind Kind   `json:"kind"`
	ID   string `json:"id"`
}

// NodeData contiene los datos replicados de un nodo del clúster.
type NodeData struct {
	URL       *string `json:"url"`
	PublicKey string  `json:"public_key"`
	Enabled   bool    `json:"enabled"`
}

// ClientData contiene los datos replicados de un cliente.
type ClientData struct {
	Name    string `json:"name"`
	Enabled bool   `json:"enabled"`
}

// TokenData contiene los datos replicados de un token de cliente.
// En marcas de borrado (R6), Hash se vacía y se conservan ClientID y Prefix.
type TokenData struct {
	ClientID  string `json:"client_id"`
	Hash      string `json:"hash"`
	Prefix    string `json:"prefix"`
	RateLimit int    `json:"rate_limit"`
	Enabled   bool   `json:"enabled"`
}

// DestinationType identifica el tipo de canal de un destino.
const (
	DestinationTelegram = "telegram"
	DestinationEmail    = "email"
)

// EmailSecurity enumera los modos de cifrado soportados para correo.
const (
	EmailSecurityTLS      = "tls"
	EmailSecurityStartTLS = "starttls"
	EmailSecurityNone     = "none"
)

// TelegramConfig contiene la configuración no secreta de un destino Telegram.
type TelegramConfig struct {
	ChatID string `json:"chat_id"`
}

// EmailConfig contiene la configuración no secreta de un destino de correo.
type EmailConfig struct {
	Host     string   `json:"host"`
	Port     int      `json:"port"`
	Security string   `json:"security"`
	Username string   `json:"username"`
	From     string   `json:"from"`
	FromName string   `json:"from_name"`
	To       []string `json:"to"`
}

// DestinationSecrets contiene los secretos en texto claro que viajan dentro de
// los sobres cifrados de /sync y se cifran al guardarse en SQLite (C7).
type DestinationSecrets struct {
	BotToken string `json:"bot_token,omitempty"`
	Password string `json:"password,omitempty"`
}

// DestinationData contiene los datos replicados de un destino.
// En marcas de borrado (R6), Config y Secrets se eliminan.
type DestinationData struct {
	Name    string             `json:"name"`
	Type    string             `json:"type"`
	Enabled bool               `json:"enabled"`
	Config  json.RawMessage    `json:"config,omitempty"`
	Secrets DestinationSecrets `json:"secrets,omitempty"`
}

// RouteData contiene los datos replicados de una ruta (token, categoría -> destino).
type RouteData struct {
	TokenID       string `json:"token_id"`
	Category      string `json:"category"`
	DestinationID string `json:"destination_id"`
}

// AdminData contiene los datos replicados de un usuario administrador.
// En marcas de borrado (R6), PasswordHash se vacía.
type AdminData struct {
	Username     string `json:"username"`
	PasswordHash string `json:"password_hash"`
}

// DeliveryStatus representa el estado de entrega de un mensaje a un destino.
type DeliveryStatus string

const (
	DeliveryPending DeliveryStatus = "pending"
	DeliverySent    DeliveryStatus = "sent"
	DeliveryFailed  DeliveryStatus = "failed"
)

// MessageStatus representa el estado agregado de un mensaje.
type MessageStatus string

const (
	MessagePending MessageStatus = "pending"
	MessageSent    MessageStatus = "sent"
	MessagePartial MessageStatus = "partial"
	MessageFailed  MessageStatus = "failed"
)

// Delivery representa el estado de envío de un mensaje hacia un destino concreto.
type Delivery struct {
	DestinationID string         `json:"destination_id"`
	Status        DeliveryStatus `json:"status"`
	Attempts      int            `json:"attempts"`
	NextAt        string         `json:"next_at"`
	LastError     *string        `json:"last_error"`
	TriedBy       []string       `json:"tried_by"`
	UpdatedAt     string         `json:"updated_at"`
	// Turn es el turno del mensaje al que pertenece este estado (L4, L10).
	// No viaja en JSON; se persiste en SQLite para sobrevivir reinicios.
	Turn int `json:"-"`
}

// Clone devuelve una copia profunda de la entrega.
func (d Delivery) Clone() Delivery {
	out := d
	if d.LastError != nil {
		s := *d.LastError
		out.LastError = &s
	}
	if d.TriedBy != nil {
		out.TriedBy = make([]string, len(d.TriedBy))
		copy(out.TriedBy, d.TriedBy)
	} else {
		out.TriedBy = []string{}
	}
	return out
}

// Message representa un mensaje completo con sus entregas (contratos.md 3.3).
type Message struct {
	ID             string     `json:"id"`
	TokenID        string     `json:"token_id"`
	IdempotencyKey string     `json:"idempotency_key"`
	BodyHash       string     `json:"body_hash"`
	Title          string     `json:"title"`
	Message        string     `json:"message"`
	Category       string     `json:"category"`
	CreatedAt      string     `json:"created_at"`
	ExpiresAt      string     `json:"expires_at"`
	Owner          string     `json:"owner"`
	Turn           int        `json:"turn"`
	LeaseUntil     string     `json:"-"`
	Deliveries     []Delivery `json:"deliveries"`
}

// Clone devuelve una copia profunda del mensaje.
func (m Message) Clone() Message {
	out := m
	if m.Deliveries != nil {
		out.Deliveries = make([]Delivery, len(m.Deliveries))
		for i, d := range m.Deliveries {
			out.Deliveries[i] = d.Clone()
		}
	} else {
		out.Deliveries = []Delivery{}
	}
	return out
}

// Counts devuelve la cantidad de entregas (sent, failed, pending).
func (m Message) Counts() (sent, failed, pending int) {
	for _, d := range m.Deliveries {
		switch d.Status {
		case DeliverySent:
			sent++
		case DeliveryFailed:
			failed++
		default:
			pending++
		}
	}
	return sent, failed, pending
}

// Status calcula el estado agregado del mensaje (contratos.md 2.5).
func (m Message) Status() MessageStatus {
	if len(m.Deliveries) == 0 {
		return MessagePending
	}
	sent, failed, pending := m.Counts()
	if pending > 0 {
		return MessagePending
	}
	if sent > 0 && failed > 0 {
		return MessagePartial
	}
	if failed > 0 {
		return MessageFailed
	}
	return MessageSent
}

// MergeDelivery aplica la regla L10 entre un estado local y uno entrante.
// sent es final y gana siempre. Entre los demás manda el turno mayor; con el
// mismo turno, failed gana a pending.
func MergeDelivery(local Delivery, localTurn int, incoming Delivery, incomingTurn int) Delivery {
	if local.Status == DeliverySent {
		return local.Clone()
	}
	if incoming.Status == DeliverySent {
		return incoming.Clone()
	}
	if incomingTurn > localTurn {
		return incoming.Clone()
	}
	if incomingTurn < localTurn {
		return local.Clone()
	}
	// Mismo turno: failed gana a pending.
	if incoming.Status == DeliveryFailed && local.Status == DeliveryPending {
		return incoming.Clone()
	}
	if local.Status == DeliveryFailed && incoming.Status == DeliveryPending {
		return local.Clone()
	}
	// Mismo estado y turno: conservar el de mayor intentos o actualización más reciente.
	if incoming.Attempts > local.Attempts {
		return incoming.Clone()
	}
	if incoming.Attempts == local.Attempts && incoming.UpdatedAt > local.UpdatedAt {
		return incoming.Clone()
	}
	return local.Clone()
}

// Conflict representa un conflicto de configuración detectado en fusión (R8, contratos.md 2.6).
type Conflict struct {
	ID            string         `json:"id"`
	Kind          Kind           `json:"kind"`
	RecordID      string         `json:"record_id"`
	Name          string         `json:"name"`
	WinnerNode    string         `json:"winner_node"`
	WinnerVersion int64          `json:"winner_version"`
	LoserNode     string         `json:"loser_node"`
	LoserVersion  int64          `json:"loser_version"`
	Discarded     map[string]any `json:"discarded"`
	DetectedAt    string         `json:"detected_at"`
}

// Invite representa una invitación local pendiente para unir un nodo (N3).
type Invite struct {
	SecretHash string  `json:"secret_hash"`
	NodeID     string  `json:"node_id"`
	URL        string  `json:"url"`
	ExpiresAt  string  `json:"expires_at"`
	UsedAt     *string `json:"used_at"`
}

// Session representa una sesión local del panel de administración (P3).
type Session struct {
	IDHash    string
	AdminID   string
	ExpiresAt string
}

// LocalSettings guarda ajustes locales no replicados del nodo.
type LocalSettings struct {
	HistoryDays int `json:"history_days"`
}

// LocalState guarda la identidad local del nodo (tabla local).
type LocalState struct {
	NodeID        string
	PrivateKeyEnc string
	HistoryDays   int
}
