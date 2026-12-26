package cluster

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

const (
	// ProtocolVersion es la versión del sobre /sync (contratos.md 3.2).
	ProtocolVersion = 1
	// MaxEnvelopeBytes es el límite máximo del cuerpo de POST /sync (C10: 16 MB).
	MaxEnvelopeBytes = 16 << 20
	// MaxClockSkew es el desvío máximo tolerado en la marca de tiempo del sobre (C5).
	MaxClockSkew = 60 * time.Second
	// ReplayTTL es el tiempo durante el que se recuerdan los ID vistos (C6).
	ReplayTTL = 150 * time.Second
	// DefaultTimeout es el plazo por defecto de una petición saliente /sync (C10).
	DefaultTimeout = 10 * time.Second
	// WarnClockSkew es el desvío de Date que dispara un aviso en el panel (C9).
	WarnClockSkew = 30 * time.Second
	// CriticalClockSkew es el desvío de Date que dispara un aviso grave (C9).
	CriticalClockSkew = 60 * time.Second
	// DefaultDigestInterval es el periodo de envío de config_digest.
	DefaultDigestInterval = time.Minute
	// DefaultRotateRetryInterval es el intervalo entre reintentos de key_rotate (N11).
	DefaultRotateRetryInterval = 5 * time.Second
	// DefaultRotateMaxDuration es la ventana máxima de reparto de key_rotate (N11).
	DefaultRotateMaxDuration = 2 * time.Minute
	// DefaultPreviousKeyTTL es el tiempo mínimo de conservación de la clave anterior (N14).
	DefaultPreviousKeyTTL = 3 * time.Minute
	// MaxUnthrottledBodyBytes es el umbral de tamaño de cuerpo antes de esperar turno (C10: 1 MB).
	MaxUnthrottledBodyBytes = 1 << 20
	// MaxConcurrentLargeBodies es el máximo de cuerpos grandes o sin longitud simultáneos (C10).
	MaxConcurrentLargeBodies = 4
	// DefaultNotifyTimeout es el plazo del aviso de retiro al nodo quitado (N9).
	DefaultNotifyTimeout = 3 * time.Second
	// InviteTTL es el tiempo de validez de una invitación (especificacion.md 10).
	InviteTTL = 15 * time.Minute
	// InvitePrefix es el prefijo de los códigos de invitación (N3).
	InvitePrefix = "hm1_"

	syncDomain       = "heraldmesh-sync"
	syncDirRequest   = "req"
	syncDirResponse  = "res"
	inviteSecretSize = 32
	nonceSize        = 12
	reqIDBytes       = 16
)

var (
	errInvalidEnvelope = errors.New("sobre /sync inválido")
	errInvalidInvite   = errors.New("código de invitación inválido")
)

// Envelope es la estructura JSON del sobre /sync (contratos.md 3.2).
type Envelope struct {
	V     int    `json:"v"`
	KeyID string `json:"key_id"`
	From  string `json:"from"`
	To    string `json:"to"`
	TS    int64  `json:"ts"`
	ID    string `json:"id"`
	Nonce string `json:"nonce"`
	Data  string `json:"data"`
}

// Request es el contenido descifrado de una petición /sync (contratos.md 3.3).
type Request struct {
	Op   string          `json:"op"`
	Body json.RawMessage `json:"body"`
}

// Response es el contenido descifrado de una respuesta /sync (contratos.md 3.3).
type Response struct {
	OK    bool            `json:"ok"`
	Body  json.RawMessage `json:"body,omitempty"`
	Error string          `json:"error,omitempty"`
}

// InviteCodePayload es la carga útil JSON dentro de un código hm1_ (contratos.md 3.2).
type InviteCodePayload struct {
	URL     string `json:"u"`
	Inviter string `json:"i"`
	NodeID  string `json:"n"`
	Secret  string `json:"s"`
}

// Operaciones soportadas por POST /sync (contratos.md 3.3).
const (
	OpJoin         = "join"
	OpKeyRotate    = "key_rotate"
	OpConfigPush   = "config_push"
	OpConfigDigest = "config_digest"
	OpMsgPut       = "msg_put"
	OpMsgLease     = "msg_lease"
	OpMsgDone      = "msg_done"
	OpMsgState     = "msg_state"
)

// JoinRequest es el cuerpo de la petición join.
type JoinRequest struct {
	PublicKey string `json:"public_key"`
}

// JoinResponse es el cuerpo de la respuesta join (N5).
type JoinResponse struct {
	NodeID    string         `json:"node_id"`
	URL       string         `json:"url"`
	Epoch     uint64         `json:"epoch"`
	RotatedBy string         `json:"rotated_by"`
	Key       string         `json:"key"`
	Records   []model.Record `json:"records"`
}

// WrappedKey contiene la clave nueva cifrada con el secreto X25519 (N10).
type WrappedKey struct {
	Nonce string `json:"nonce"`
	Data  string `json:"data"`
}

// KeyRotateRequest es el cuerpo de la petición key_rotate.
type KeyRotateRequest struct {
	Epoch     uint64         `json:"epoch"`
	RotatedBy string         `json:"rotated_by"`
	Wrapped   WrappedKey     `json:"wrapped"`
	Records   []model.Record `json:"records"`
}

// KeyRotateResponse es el cuerpo de la respuesta key_rotate.
type KeyRotateResponse struct {
	Epoch     uint64 `json:"epoch"`
	RotatedBy string `json:"rotated_by"`
}

// ConfigPushRequest es el cuerpo de la petición config_push.
type ConfigPushRequest struct {
	Records []model.Record `json:"records"`
}

// ConfigPushResponse es el cuerpo de la respuesta config_push.
type ConfigPushResponse struct {
	Records []model.Record `json:"records"`
}

// ConfigDigestRequest es el cuerpo de la petición config_digest.
type ConfigDigestRequest struct {
	Entries []model.DigestEntry `json:"entries"`
}

// ConfigDigestResponse es el cuerpo de la respuesta config_digest.
type ConfigDigestResponse struct {
	Records []model.Record     `json:"records"`
	Want    []model.DigestWant `json:"want"`
}

// MsgPutRequest es el cuerpo de la petición msg_put.
type MsgPutRequest struct {
	Message model.Message `json:"message"`
}

// MsgPutResponse es el cuerpo de la respuesta msg_put.
type MsgPutResponse struct {
	Stored bool `json:"stored"`
}

// MsgLeaseItem identifica un mensaje y turno en msg_lease.
type MsgLeaseItem struct {
	ID   string `json:"id"`
	Turn int    `json:"turn"`
}

// MsgLeaseRequest es el cuerpo de la petición msg_lease.
type MsgLeaseRequest struct {
	Items []MsgLeaseItem `json:"items"`
}

// MsgStaleItem reporta un mensaje cuyo dueño y turno locales son mayores.
type MsgStaleItem struct {
	ID    string `json:"id"`
	Turn  int    `json:"turn"`
	Owner string `json:"owner"`
}

// MsgLeaseResponse es el cuerpo de la respuesta msg_lease.
type MsgLeaseResponse struct {
	Unknown []string       `json:"unknown"`
	Stale   []MsgStaleItem `json:"stale"`
}

// MsgDoneRequest es el cuerpo de la petición msg_done.
type MsgDoneRequest struct {
	ID         string           `json:"id"`
	Turn       int              `json:"turn"`
	Deliveries []model.Delivery `json:"deliveries"`
}

// MsgStateRequest es el cuerpo de la petición msg_state.
type MsgStateRequest struct {
	IDs []string `json:"ids"`
}

// MsgStateItem describe el estado conocido de un mensaje en msg_state.
type MsgStateItem struct {
	ID         string           `json:"id"`
	Turn       int              `json:"turn"`
	Owner      string           `json:"owner"`
	Deliveries []model.Delivery `json:"deliveries"`
}

// MsgStateResponse es el cuerpo de la respuesta msg_state.
type MsgStateResponse struct {
	Messages []MsgStateItem `json:"messages"`
}

// BuildSyncAAD construye los datos asociados autenticados del sobre (contratos.md 3.2).
func BuildSyncAAD(dir, keyID, from, to string, ts int64, id string) []byte {
	return []byte(strings.Join([]string{
		syncDomain,
		strconv.Itoa(ProtocolVersion),
		dir,
		keyID,
		from,
		to,
		strconv.FormatInt(ts, 10),
		id,
	}, "\n"))
}

// SealEnvelope cifra plaintext en un sobre Envelope con AES-256-GCM (C4).
func SealEnvelope(derivedKey []byte, dir, keyID, from, to string, ts int64, id string, nonce, plaintext []byte) (Envelope, error) {
	if len(nonce) != nonceSize {
		return Envelope{}, fmt.Errorf("nonce inválido: se esperaban %d bytes", nonceSize)
	}
	block, err := aes.NewCipher(derivedKey)
	if err != nil {
		return Envelope{}, fmt.Errorf("crear AES para sobre: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return Envelope{}, fmt.Errorf("crear GCM para sobre: %w", err)
	}
	aad := BuildSyncAAD(dir, keyID, from, to, ts, id)
	ct := gcm.Seal(nil, nonce, plaintext, aad)
	return Envelope{
		V:     ProtocolVersion,
		KeyID: keyID,
		From:  from,
		To:    to,
		TS:    ts,
		ID:    id,
		Nonce: base64.StdEncoding.EncodeToString(nonce),
		Data:  base64.StdEncoding.EncodeToString(ct),
	}, nil
}

// OpenEnvelope autentica y descifra un sobre Envelope con AES-256-GCM (C4).
func OpenEnvelope(derivedKey []byte, dir string, env Envelope) ([]byte, error) {
	if env.V != ProtocolVersion {
		return nil, errInvalidEnvelope
	}
	nonce, err := decodeStrictBase64(env.Nonce)
	if err != nil || len(nonce) != nonceSize {
		return nil, errInvalidEnvelope
	}
	ct, err := decodeStrictBase64(env.Data)
	if err != nil || len(ct) == 0 {
		return nil, errInvalidEnvelope
	}
	block, err := aes.NewCipher(derivedKey)
	if err != nil {
		return nil, errInvalidEnvelope
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, errInvalidEnvelope
	}
	aad := BuildSyncAAD(dir, env.KeyID, env.From, env.To, env.TS, env.ID)
	pt, err := gcm.Open(nil, nonce, ct, aad)
	if err != nil {
		return nil, errInvalidEnvelope
	}
	return pt, nil
}

func decodeStrictBase64(s string) ([]byte, error) {
	if s == "" || strings.ContainsAny(s, " \t\r\n") {
		return nil, errors.New("base64 inválido")
	}
	return base64.StdEncoding.Strict().DecodeString(s)
}

func isValidHexID(s string, hexLen int) bool {
	if len(s) != hexLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func validateEnvelopeShape(env Envelope) bool {
	if env.V != ProtocolVersion {
		return false
	}
	if env.KeyID == "" || env.From == "" || env.To == "" {
		return false
	}
	if !isValidHexID(env.ID, reqIDBytes*2) {
		return false
	}
	if env.TS <= 0 || env.Nonce == "" || env.Data == "" {
		return false
	}
	return true
}

// GenerateRequestID genera un ID aleatorio de 16 bytes en hexadecimal (32 caracteres).
func GenerateRequestID() (string, error) {
	b := make([]byte, reqIDBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generar ID de petición /sync: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// GenerateNonce genera un nonce aleatorio de 12 bytes para AES-256-GCM.
func GenerateNonce() ([]byte, error) {
	b := make([]byte, nonceSize)
	if _, err := rand.Read(b); err != nil {
		return nil, fmt.Errorf("generar nonce /sync: %w", err)
	}
	return b, nil
}

// GenerateInviteSecret genera un secreto aleatorio de 32 bytes para una invitación (N3).
func GenerateInviteSecret() ([]byte, error) {
	b := make([]byte, inviteSecretSize)
	if _, err := rand.Read(b); err != nil {
		return nil, fmt.Errorf("generar secreto de invitación: %w", err)
	}
	return b, nil
}

// HashInviteSecret devuelve el hash SHA-256 en hexadecimal del secreto de invitación (N3).
func HashInviteSecret(secret []byte) string {
	sum := sha256.Sum256(secret)
	return hex.EncodeToString(sum[:])
}

// EncodeInviteCode codifica una invitación con prefijo hm1_ y base64url sin relleno (contratos.md 3.2).
func EncodeInviteCode(inviterURL, inviterID, nodeID string, secret []byte) (string, error) {
	if len(secret) != inviteSecretSize {
		return "", fmt.Errorf("secreto de invitación inválido: se esperaban %d bytes", inviteSecretSize)
	}
	payload := InviteCodePayload{
		URL:     inviterURL,
		Inviter: inviterID,
		NodeID:  nodeID,
		Secret:  base64.RawURLEncoding.EncodeToString(secret),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("serializar código de invitación: %w", err)
	}
	return InvitePrefix + base64.RawURLEncoding.EncodeToString(raw), nil
}

// DecodeInviteCode decodifica y valida la estructura de un código hm1_ (N2, N3, R12).
func DecodeInviteCode(code string) (InviteCodePayload, []byte, error) {
	code = strings.TrimSpace(code)
	if !strings.HasPrefix(code, InvitePrefix) {
		return InviteCodePayload{}, nil, errInvalidInvite
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(strings.TrimPrefix(code, InvitePrefix))
	if err != nil {
		return InviteCodePayload{}, nil, errInvalidInvite
	}
	var p InviteCodePayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return InviteCodePayload{}, nil, errInvalidInvite
	}
	if err := model.ValidateNodeURL(p.URL); err != nil {
		return InviteCodePayload{}, nil, fmt.Errorf("%w: %v", errInvalidInvite, err)
	}
	if err := model.ValidateNodeID(p.Inviter); err != nil {
		return InviteCodePayload{}, nil, fmt.Errorf("%w: %v", errInvalidInvite, err)
	}
	if err := model.ValidateNodeID(p.NodeID); err != nil {
		return InviteCodePayload{}, nil, fmt.Errorf("%w: %v", errInvalidInvite, err)
	}
	secret, err := base64.RawURLEncoding.Strict().DecodeString(p.Secret)
	if err != nil || len(secret) != inviteSecretSize {
		return InviteCodePayload{}, nil, errInvalidInvite
	}
	return p, secret, nil
}

// replayCache recuerda los ID de petición vistos durante ReplayTTL (C6)
// con desalojo amortizado O(1) mediante una cola FIFO.
type replayEntry struct {
	id  string
	exp time.Time
}

type replayCache struct {
	mu      sync.Mutex
	ttl     time.Duration
	entries map[string]time.Time
	order   []replayEntry
	head    int
}

func newReplayCache(ttl time.Duration) *replayCache {
	if ttl <= 0 {
		ttl = ReplayTTL
	}
	return &replayCache{
		ttl:     ttl,
		entries: make(map[string]time.Time),
	}
}

// checkAndRemember devuelve true si id es nuevo y lo registra; devuelve false si ya se vio dentro de ttl (C6).
func (r *replayCache) checkAndRemember(id string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	for r.head < len(r.order) && !now.Before(r.order[r.head].exp) {
		e := r.order[r.head]
		r.head++
		if cur, ok := r.entries[e.id]; ok && !now.Before(cur) && cur.Equal(e.exp) {
			delete(r.entries, e.id)
		}
	}
	if r.head > 1024 && r.head*2 >= len(r.order) {
		remaining := copy(r.order, r.order[r.head:])
		clear(r.order[remaining:])
		r.order = r.order[:remaining]
		r.head = 0
	}

	if exp, exists := r.entries[id]; exists && now.Before(exp) {
		return false
	}
	exp := now.Add(r.ttl)
	r.entries[id] = exp
	r.order = append(r.order, replayEntry{id: id, exp: exp})
	return true
}
