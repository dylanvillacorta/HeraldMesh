package model

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/mail"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// ValidationError describe un fallo de validación asociado a un campo concreto,
// para que la API privada pueda devolver field en la respuesta JSON.
type ValidationError struct {
	Field   string
	Message string
}

// Error implementa la interfaz error.
func (e *ValidationError) Error() string {
	if e.Field == "" {
		return e.Message
	}
	return fmt.Sprintf("%s: %s", e.Field, e.Message)
}

var (
	nodeIDPattern      = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,30}[a-z0-9])?$`)
	hexIDPattern       = regexp.MustCompile(`^[0-9a-f]{32}$`)
	telegramNumPattern = regexp.MustCompile(`^-?[0-9]+(?::[0-9]+)?$`)
	telegramAtPattern  = regexp.MustCompile(`^@[A-Za-z][A-Za-z0-9_]{3,}(?::[0-9]+)?$`)
	singleLabelPattern = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`)
)

// GenerateID genera un identificador aleatorio de 16 bytes en hexadecimal con el
// prefijo correspondiente al tipo (R12). No aplica a nodos.
func GenerateID(kind Kind) (string, error) {
	prefix := kind.IDPrefix()
	if prefix == "" {
		return "", fmt.Errorf("el tipo %q no admite ID aleatorio", kind)
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generar ID aleatorio: %w", err)
	}
	return prefix + hex.EncodeToString(b[:]), nil
}

// GenerateTokenSecret genera un token de cliente de 32 bytes aleatorios con
// prefijo nt_, su prefijo visible (primeros 7 caracteres) y su hash SHA-256 en hex.
func GenerateTokenSecret() (secret, prefix, hash string, err error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", "", "", fmt.Errorf("generar token: %w", err)
	}
	secret = "nt_" + base64.RawURLEncoding.EncodeToString(b[:])
	prefix = secret[:7]
	hash = HashToken(secret)
	return secret, prefix, hash, nil
}

// HashToken calcula el hash SHA-256 en hexadecimal de un token de cliente.
func HashToken(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

// MessageID deriva el ID interno de un mensaje (32 hex) a partir de tokenID e
// idempotencyKey según contratos.md 3.3 y M4.
func MessageID(tokenID, idempotencyKey string) string {
	h := sha256.New()
	h.Write([]byte("heraldmesh/v1/message"))
	h.Write([]byte{0x00})
	h.Write([]byte(tokenID))
	h.Write([]byte{0x00})
	h.Write([]byte(idempotencyKey))
	return hex.EncodeToString(h.Sum(nil))[:32]
}

// ArchivedMessageID construye el ID con el que se archiva un mensaje vencido tras
// 24 horas cuando llega otro con la misma clave de idempotencia (M5).
func ArchivedMessageID(id string, createdAt time.Time) string {
	return fmt.Sprintf("%s-%d", id, createdAt.UTC().Unix())
}

// BodyHash calcula la huella del contenido del mensaje sobre título, mensaje y
// categoría ya leídos (M4, contratos.md 3.3).
func BodyHash(title, message, category string) string {
	ht := sha256.Sum256([]byte(title))
	hm := sha256.Sum256([]byte(message))
	hc := sha256.Sum256([]byte(category))
	h := sha256.New()
	h.Write(ht[:])
	h.Write(hm[:])
	h.Write(hc[:])
	return hex.EncodeToString(h.Sum(nil))
}

// ValidateNodeID valida el ID/nombre de un nodo según R12: 1–32 caracteres
// a-z, 0-9 y '-', sin guion al inicio ni al final.
func ValidateNodeID(id string) error {
	if !nodeIDPattern.MatchString(id) {
		return &ValidationError{
			Field:   "id",
			Message: "el nombre de nodo debe tener de 1 a 32 caracteres (a-z, 0-9 y -) sin guion al inicio ni al final",
		}
	}
	return nil
}

// ValidateID valida que id cumpla R12 para el tipo indicado.
func ValidateID(kind Kind, id string) error {
	if kind == KindNode {
		return ValidateNodeID(id)
	}
	prefix := kind.IDPrefix()
	if prefix == "" {
		return &ValidationError{Field: "kind", Message: fmt.Sprintf("tipo de registro desconocido: %q", kind)}
	}
	if !strings.HasPrefix(id, prefix) || !hexIDPattern.MatchString(id[len(prefix):]) {
		return &ValidationError{
			Field:   "id",
			Message: fmt.Sprintf("el ID de %s debe comenzar por %s seguido de 32 caracteres hexadecimales", kind, prefix),
		}
	}
	return nil
}

// ValidateNodeURL valida la URL pública o interna de un nodo según N2:
// https:// siempre; http:// solo hacia localhost, IP privada o de loopback, o
// nombre sin puntos (red de Docker). Sin usuario, ruta, consulta ni fragmento.
func ValidateNodeURL(raw string) error {
	if raw == "" {
		return &ValidationError{Field: "url", Message: "la dirección no puede estar vacía"}
	}
	if strings.ContainsAny(raw, " \t\r\n") {
		return &ValidationError{Field: "url", Message: "la dirección no puede contener espacios"}
	}
	if strings.Contains(raw, "#") {
		return &ValidationError{Field: "url", Message: "la dirección no puede contener fragmento"}
	}
	if strings.Contains(raw, "?") {
		return &ValidationError{Field: "url", Message: "la dirección no puede contener consulta"}
	}

	u, err := url.Parse(raw)
	if err != nil {
		return &ValidationError{Field: "url", Message: "dirección URL inválida"}
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		return &ValidationError{Field: "url", Message: "la dirección debe usar https:// o http://"}
	}
	if u.User != nil {
		return &ValidationError{Field: "url", Message: "la dirección no puede contener usuario ni contraseña"}
	}
	if u.Path != "" || u.RawPath != "" {
		return &ValidationError{Field: "url", Message: "la dirección no puede contener ruta"}
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return &ValidationError{Field: "url", Message: "la dirección no puede contener consulta ni fragmento"}
	}
	host := u.Hostname()
	if host == "" {
		return &ValidationError{Field: "url", Message: "falta el host en la dirección"}
	}
	if strings.HasSuffix(u.Host, ":") {
		return &ValidationError{Field: "url", Message: "puerto inválido en la dirección"}
	}
	if p := u.Port(); p != "" {
		port, err := strconv.Atoi(p)
		if err != nil || port < 1 || port > 65535 {
			return &ValidationError{Field: "url", Message: "puerto inválido en la dirección"}
		}
	}

	if u.Scheme == "http" && !isAllowedHTTPHost(host) {
		return &ValidationError{
			Field:   "url",
			Message: "http:// solo se permite hacia localhost, IP privada o de loopback, o nombre sin puntos",
		}
	}
	return nil
}

func isAllowedHTTPHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return addr.IsLoopback() || addr.IsPrivate() || addr.IsLinkLocalUnicast()
	}
	// Nombre sin puntos (p. ej. servicio en una red de Docker).
	if !strings.Contains(host, ".") && singleLabelPattern.MatchString(host) {
		return true
	}
	return false
}

// ValidateCategory valida una categoría de ruta o mensaje (hasta 64 caracteres,
// sin espacios al inicio ni al final).
func ValidateCategory(category string) error {
	if utf8.RuneCountInString(category) > 64 {
		return &ValidationError{Field: "category", Message: "la categoría no puede superar 64 caracteres"}
	}
	if strings.TrimSpace(category) != category {
		return &ValidationError{Field: "category", Message: "la categoría no puede tener espacios al inicio ni al final"}
	}
	return nil
}

// ValidateIdempotencyKey valida la cabecera Idempotency-Key según M3:
// de 1 a 255 caracteres ASCII visibles (0x21..0x7E).
func ValidateIdempotencyKey(key string) error {
	if len(key) < 1 || len(key) > 255 {
		return &ValidationError{Field: "idempotency_key", Message: "la clave de idempotencia debe tener entre 1 y 255 caracteres"}
	}
	for i := 0; i < len(key); i++ {
		if key[i] < 0x21 || key[i] > 0x7E {
			return &ValidationError{Field: "idempotency_key", Message: "la clave de idempotencia solo admite caracteres ASCII visibles"}
		}
	}
	return nil
}

// ValidateMessageInput valida título, mensaje y categoría según M2.
func ValidateMessageInput(title, message, category string) error {
	if strings.TrimSpace(message) == "" {
		return &ValidationError{Field: "message", Message: "el mensaje es obligatorio"}
	}
	if utf8.RuneCountInString(title) > 256 {
		return &ValidationError{Field: "title", Message: "el título no puede superar 256 caracteres"}
	}
	if err := ValidateCategory(category); err != nil {
		return err
	}
	return nil
}

// ValidateHistoryDays valida el ajuste local de retención de historial (S5).
func ValidateHistoryDays(days int) error {
	if days < MinHistoryDays || days > MaxHistoryDays {
		return &ValidationError{
			Field:   "history_days",
			Message: fmt.Sprintf("history_days debe estar entre %d y %d", MinHistoryDays, MaxHistoryDays),
		}
	}
	return nil
}

// ValidateNodeData valida los datos de un registro de nodo.
func ValidateNodeData(d NodeData, deleted bool) error {
	if d.URL != nil {
		if err := ValidateNodeURL(*d.URL); err != nil {
			return err
		}
	}
	if !deleted && d.PublicKey != "" {
		raw, err := base64.StdEncoding.DecodeString(d.PublicKey)
		if err != nil || len(raw) != 32 {
			return &ValidationError{Field: "public_key", Message: "la clave pública del nodo debe ser 32 bytes en base64"}
		}
	}
	return nil
}

// ValidateClientData valida los datos de un registro de cliente.
func ValidateClientData(d ClientData, deleted bool) error {
	name := strings.TrimSpace(d.Name)
	if !deleted && name == "" {
		return &ValidationError{Field: "name", Message: "el nombre del cliente es obligatorio"}
	}
	if utf8.RuneCountInString(d.Name) > 80 {
		return &ValidationError{Field: "name", Message: "el nombre del cliente no puede superar 80 caracteres"}
	}
	return nil
}

// ValidateTokenData valida los datos de un registro de token.
func ValidateTokenData(d TokenData, deleted bool) error {
	if err := ValidateID(KindClient, d.ClientID); err != nil {
		return &ValidationError{Field: "client_id", Message: err.Error()}
	}
	if d.RateLimit < MinRateLimit || d.RateLimit > MaxRateLimit {
		return &ValidationError{
			Field:   "rate_limit",
			Message: fmt.Sprintf("el límite debe estar entre %d y %d mensajes por minuto", MinRateLimit, MaxRateLimit),
		}
	}
	if !deleted {
		if len(d.Hash) != 64 {
			return &ValidationError{Field: "hash", Message: "el hash del token debe tener 64 caracteres hexadecimales"}
		}
		if _, err := hex.DecodeString(d.Hash); err != nil {
			return &ValidationError{Field: "hash", Message: "el hash del token debe ser hexadecimal"}
		}
	}
	if len(d.Prefix) == 0 || len(d.Prefix) > 16 {
		return &ValidationError{Field: "prefix", Message: "el prefijo del token es inválido"}
	}
	return nil
}

// ValidateDestinationData valida los datos de un destino (Telegram o correo).
func ValidateDestinationData(d DestinationData, deleted bool) error {
	if !deleted && strings.TrimSpace(d.Name) == "" {
		return &ValidationError{Field: "name", Message: "el nombre del destino es obligatorio"}
	}
	if utf8.RuneCountInString(d.Name) > 80 {
		return &ValidationError{Field: "name", Message: "el nombre del destino no puede superar 80 caracteres"}
	}
	if d.Type != DestinationTelegram && d.Type != DestinationEmail {
		return &ValidationError{Field: "type", Message: "el tipo de destino debe ser telegram o email"}
	}
	if deleted {
		return nil
	}

	switch d.Type {
	case DestinationTelegram:
		var cfg TelegramConfig
		if err := json.Unmarshal(d.Config, &cfg); err != nil {
			return &ValidationError{Field: "config", Message: "configuración de Telegram inválida"}
		}
		chatID := strings.TrimSpace(cfg.ChatID)
		if !telegramNumPattern.MatchString(chatID) && !telegramAtPattern.MatchString(chatID) {
			return &ValidationError{Field: "config.chat_id", Message: "chat_id inválido: usa número, @canal o <chat>:<tema>"}
		}
		if strings.TrimSpace(d.Secrets.BotToken) == "" {
			return &ValidationError{Field: "secrets.bot_token", Message: "el token del bot es obligatorio"}
		}
	case DestinationEmail:
		var cfg EmailConfig
		if err := json.Unmarshal(d.Config, &cfg); err != nil {
			return &ValidationError{Field: "config", Message: "configuración de correo inválida"}
		}
		host := strings.TrimSpace(cfg.Host)
		if host == "" {
			return &ValidationError{Field: "config.host", Message: "el servidor SMTP es obligatorio"}
		}
		if cfg.Port < 1 || cfg.Port > 65535 {
			return &ValidationError{Field: "config.port", Message: "el puerto SMTP debe estar entre 1 y 65535"}
		}
		if cfg.Security != EmailSecurityTLS && cfg.Security != EmailSecurityStartTLS && cfg.Security != EmailSecurityNone {
			return &ValidationError{Field: "config.security", Message: "security debe ser tls, starttls o none"}
		}
		if cfg.Security == EmailSecurityNone && (cfg.Username != "" || d.Secrets.Password != "") && !isLocalhost(host) {
			return &ValidationError{
				Field:   "config.security",
				Message: "security none no permite credenciales salvo en localhost",
			}
		}
		if !isValidEmail(cfg.From) {
			return &ValidationError{Field: "config.from", Message: "la dirección de remitente es inválida"}
		}
		if len(cfg.To) < 1 || len(cfg.To) > 20 {
			return &ValidationError{Field: "config.to", Message: "debe haber entre 1 y 20 destinatarios"}
		}
		for _, addr := range cfg.To {
			if !isValidEmail(addr) {
				return &ValidationError{Field: "config.to", Message: fmt.Sprintf("dirección de correo inválida: %s", addr)}
			}
		}
	}
	return nil
}

func isLocalhost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return addr.IsLoopback()
	}
	return false
}

func isValidEmail(addr string) bool {
	if addr == "" || strings.TrimSpace(addr) != addr {
		return false
	}
	parsed, err := mail.ParseAddress(addr)
	return err == nil && parsed.Address == addr
}

// ValidateRouteData valida los datos de un registro de ruta.
func ValidateRouteData(d RouteData, deleted bool) error {
	if err := ValidateID(KindToken, d.TokenID); err != nil {
		return &ValidationError{Field: "token_id", Message: err.Error()}
	}
	if err := ValidateCategory(d.Category); err != nil {
		return err
	}
	if err := ValidateID(KindDestination, d.DestinationID); err != nil {
		return &ValidationError{Field: "destination_id", Message: err.Error()}
	}
	return nil
}

// ValidateAdminData valida los datos de un registro de administrador.
func ValidateAdminData(d AdminData, deleted bool) error {
	if !deleted && strings.TrimSpace(d.Username) == "" {
		return &ValidationError{Field: "username", Message: "el nombre de usuario es obligatorio"}
	}
	if utf8.RuneCountInString(d.Username) > 64 {
		return &ValidationError{Field: "username", Message: "el nombre de usuario no puede superar 64 caracteres"}
	}
	if !deleted && strings.TrimSpace(d.PasswordHash) == "" {
		return &ValidationError{Field: "password_hash", Message: "el hash de contraseña es obligatorio"}
	}
	return nil
}

// ValidateRecordData valida la cabecera básica y el campo data de un registro
// según su tipo (devuelve *ValidationError con el campo que falla).
func ValidateRecordData(rec Record) error {
	if !rec.Kind.IsValid() {
		return &ValidationError{Field: "kind", Message: fmt.Sprintf("tipo de registro desconocido: %q", rec.Kind)}
	}
	if err := ValidateID(rec.Kind, rec.ID); err != nil {
		return err
	}
	if rec.Version < 1 {
		return &ValidationError{Field: "version", Message: "la versión debe ser mayor o igual que 1"}
	}
	if err := ValidateNodeID(rec.NodeID); err != nil {
		return &ValidationError{Field: "node_id", Message: err.Error()}
	}
	if _, err := ParseTime(rec.UpdatedAt); err != nil {
		return &ValidationError{Field: "updated_at", Message: "fecha updated_at inválida"}
	}
	if len(rec.Lineage) > MaxLineageLen {
		return &ValidationError{Field: "lineage", Message: fmt.Sprintf("el linaje no puede superar %d entradas", MaxLineageLen)}
	}
	for _, entry := range rec.Lineage {
		if entry.Version < 1 {
			return &ValidationError{Field: "lineage", Message: "la versión del linaje debe ser mayor o igual que 1"}
		}
		if err := ValidateNodeID(entry.NodeID); err != nil {
			return &ValidationError{Field: "lineage", Message: err.Error()}
		}
	}
	if len(rec.Data) == 0 {
		return &ValidationError{Field: "data", Message: "faltan los datos del registro"}
	}

	switch rec.Kind {
	case KindNode:
		var d NodeData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return &ValidationError{Field: "data", Message: "datos de nodo inválidos"}
		}
		return ValidateNodeData(d, rec.Deleted)
	case KindClient:
		var d ClientData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return &ValidationError{Field: "data", Message: "datos de cliente inválidos"}
		}
		return ValidateClientData(d, rec.Deleted)
	case KindToken:
		var d TokenData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return &ValidationError{Field: "data", Message: "datos de token inválidos"}
		}
		return ValidateTokenData(d, rec.Deleted)
	case KindDestination:
		var d DestinationData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return &ValidationError{Field: "data", Message: "datos de destino inválidos"}
		}
		return ValidateDestinationData(d, rec.Deleted)
	case KindRoute:
		var d RouteData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return &ValidationError{Field: "data", Message: "datos de ruta inválidos"}
		}
		return ValidateRouteData(d, rec.Deleted)
	case KindAdmin:
		var d AdminData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return &ValidationError{Field: "data", Message: "datos de administrador inválidos"}
		}
		return ValidateAdminData(d, rec.Deleted)
	default:
		return &ValidationError{Field: "kind", Message: "tipo de registro desconocido"}
	}
}

// SanitizeTombstone devuelve una copia del registro convertido en marca de
// borrado conforme a R6: elimina secretos, hash de contraseña y config de canal,
// conservando cabecera y nombre visible (o prefijo del token y su cliente).
func SanitizeTombstone(rec Record) (Record, error) {
	out := rec.Clone()
	out.Deleted = true

	var data any
	switch rec.Kind {
	case KindNode:
		var d NodeData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return Record{}, fmt.Errorf("decodificar nodo para marca de borrado: %w", err)
		}
		d.Enabled = false
		data = d
	case KindClient:
		var d ClientData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return Record{}, fmt.Errorf("decodificar cliente para marca de borrado: %w", err)
		}
		data = ClientData{Name: d.Name, Enabled: false}
	case KindToken:
		var d TokenData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return Record{}, fmt.Errorf("decodificar token para marca de borrado: %w", err)
		}
		data = TokenData{
			ClientID:  d.ClientID,
			Hash:      "",
			Prefix:    d.Prefix,
			RateLimit: d.RateLimit,
			Enabled:   false,
		}
	case KindDestination:
		var d DestinationData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return Record{}, fmt.Errorf("decodificar destino para marca de borrado: %w", err)
		}
		data = DestinationData{
			Name:    d.Name,
			Type:    d.Type,
			Enabled: false,
		}
	case KindRoute:
		var d RouteData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return Record{}, fmt.Errorf("decodificar ruta para marca de borrado: %w", err)
		}
		data = d
	case KindAdmin:
		var d AdminData
		if err := json.Unmarshal(rec.Data, &d); err != nil {
			return Record{}, fmt.Errorf("decodificar administrador para marca de borrado: %w", err)
		}
		data = AdminData{Username: d.Username, PasswordHash: ""}
	default:
		return Record{}, fmt.Errorf("tipo de registro desconocido: %q", rec.Kind)
	}

	raw, err := MarshalData(data)
	if err != nil {
		return Record{}, err
	}
	out.Data = raw
	return out, nil
}
