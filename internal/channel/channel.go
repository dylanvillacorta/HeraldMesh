package channel

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

const (
	// DefaultTimeout es el plazo máximo por intento de envío hacia un destino (E1).
	DefaultTimeout = 15 * time.Second
	// MaxRetryAfter limita la espera solicitada por un canal (E3).
	MaxRetryAfter = time.Hour
	// MaxErrorRunes es la longitud máxima de last_error tras limpiar (E9).
	MaxErrorRunes = 500
	// TelegramMaxUTF16 es el límite de unidades UTF-16 por mensaje en Telegram (E4).
	TelegramMaxUTF16 = 4096
)

// ErrorKind clasifica un error de canal según E2 y contratos.md 2.3.
type ErrorKind string

const (
	ErrorTemporary ErrorKind = "temporary"
	ErrorPermanent ErrorKind = "permanent"
)

// SendError representa un fallo clasificado y ya limpiado devuelto por Sender.
type SendError struct {
	Kind       ErrorKind
	RetryAfter time.Duration
	Message    string
}

func (e *SendError) Error() string {
	return e.Message
}

// IsPermanent indica si el error es definitivo (E2).
func (e *SendError) IsPermanent() bool {
	return e.Kind == ErrorPermanent
}

// RecipientState recuerda el resultado de un destinatario de correo dentro del
// mismo nodo para no repetir enviados ni definitivos al reintentar (E6).
type RecipientState struct {
	Sent      bool
	Permanent bool
	Error     string
}

// ResumeState permite continuar un envío de Telegram en varias partes (E4) o de
// correo con varios destinatarios (E6) dentro del mismo nodo.
type ResumeState struct {
	NextPart   int
	Recipients map[string]RecipientState
}

// Request describe un intento de envío hacia un destino concreto.
type Request struct {
	MessageID   string
	Destination model.DestinationData
	ClientName  string
	Title       string
	Message     string
	Resume      *ResumeState
}

// Sender envía una notificación a un destino externo.
type Sender interface {
	Send(ctx context.Context, req Request) error
}

// Options configura el adaptador de Shoutrrr.
type Options struct {
	// HTTPClient es el cliente HTTP base para Telegram; si es nil se usa http.DefaultTransport.
	HTTPClient *http.Client
	// DialContext permite sustituir el marcador TCP de SMTP en pruebas.
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)
	// TelegramAPIURL permite apuntar a un servidor Bot API falso en pruebas.
	TelegramAPIURL string
	// Timeout es el plazo por intento (por defecto 15 s según E1).
	Timeout time.Duration
	// Now devuelve la hora actual para interpretar Retry-After con fecha HTTP.
	Now func() time.Time
}

// ShoutrrrSender implementa Sender usando Shoutrrr v0.27.0 para telegram y email.
type ShoutrrrSender struct {
	baseTransport  http.RoundTripper
	checkRedirect  func(req *http.Request, via []*http.Request) error
	dialContext    func(ctx context.Context, network, addr string) (net.Conn, error)
	telegramAPIURL string
	timeout        time.Duration
	now            func() time.Time
}

// NewShoutrrrSender construye un adaptador de canales con las opciones indicadas.
func NewShoutrrrSender(opts Options) *ShoutrrrSender {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	rt := http.DefaultTransport
	var checkRedirect func(req *http.Request, via []*http.Request) error
	if opts.HTTPClient != nil {
		if opts.HTTPClient.Transport != nil {
			rt = opts.HTTPClient.Transport
		}
		checkRedirect = opts.HTTPClient.CheckRedirect
	}
	return &ShoutrrrSender{
		baseTransport:  rt,
		checkRedirect:  checkRedirect,
		dialContext:    opts.DialContext,
		telegramAPIURL: opts.TelegramAPIURL,
		timeout:        timeout,
		now:            nowFn,
	}
}

// Send despacha la notificación al tipo de canal configurado en req.Destination.
func (s *ShoutrrrSender) Send(ctx context.Context, req Request) error {
	switch req.Destination.Type {
	case model.DestinationTelegram:
		return s.sendTelegram(ctx, req)
	case model.DestinationEmail:
		return s.sendEmail(ctx, req)
	default:
		return &SendError{
			Kind:    ErrorPermanent,
			Message: sanitize("tipo de destino no soportado", nil),
		}
	}
}

// noopLogger descarta los logs internos de Shoutrrr para cumplir G2.
type noopLogger struct{}

func (noopLogger) Print(...any)          {}
func (noopLogger) Printf(string, ...any) {}
func (noopLogger) Println(...any)        {}

// StripHeaderCRLF elimina saltos de línea y caracteres nulos para impedir
// inyección de cabeceras en correo electrónico.
func StripHeaderCRLF(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\r' || r == '\n' || r == 0 {
			b.WriteByte(' ')
		} else {
			b.WriteRune(r)
		}
	}
	return strings.TrimSpace(b.String())
}

// ParseRetryAfter interpreta una cabecera Retry-After (segundos o fecha HTTP)
// acotada a MaxRetryAfter (E3).
func ParseRetryAfter(val string, now time.Time) time.Duration {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0
	}
	if secs, err := strconv.Atoi(val); err == nil {
		if secs <= 0 {
			return 0
		}
		d := time.Duration(secs) * time.Second
		if d > MaxRetryAfter {
			return MaxRetryAfter
		}
		return d
	}
	if t, err := http.ParseTime(val); err == nil {
		d := t.Sub(now)
		if d <= 0 {
			return 0
		}
		if d > MaxRetryAfter {
			return MaxRetryAfter
		}
		return d
	}
	return 0
}

// SplitTelegramUTF16 parte un texto en fragmentos de hasta limit unidades UTF-16,
// prefiriendo saltos de línea y espacios (E4).
func SplitTelegramUTF16(text string, limit int) []string {
	if limit <= 0 {
		limit = TelegramMaxUTF16
	}
	if UTF16Len(text) <= limit {
		return []string{text}
	}

	var parts []string
	remaining := text
	for len(remaining) > 0 {
		if UTF16Len(remaining) <= limit {
			parts = append(parts, remaining)
			break
		}

		// Avanzar hasta el último corte que quepa en limit unidades UTF-16.
		units := 0
		cutLimit := 0
		lastNewline := -1
		lastSpace := -1
		for i, r := range remaining {
			w := max(1, utf16.RuneLen(r))
			if units+w > limit {
				break
			}
			units += w
			cutLimit = i + utf8.RuneLen(r)
			if r == '\n' {
				lastNewline = i
			} else if r == ' ' || r == '\t' {
				lastSpace = i
			}
		}

		switch {
		case lastNewline > 0:
			parts = append(parts, remaining[:lastNewline])
			remaining = remaining[lastNewline+1:]
		case lastSpace > 0:
			parts = append(parts, remaining[:lastSpace])
			remaining = remaining[lastSpace+1:]
		default:
			if cutLimit == 0 {
				// Evitar bucle infinito si limit < 2 y aparece un carácter suplementario.
				_, size := utf8.DecodeRuneInString(remaining)
				cutLimit = size
			}
			parts = append(parts, remaining[:cutLimit])
			remaining = remaining[cutLimit:]
		}
	}
	filtered := parts[:0]
	for _, p := range parts {
		if strings.TrimSpace(p) != "" {
			filtered = append(filtered, p)
		}
	}
	return filtered
}

// UTF16Len devuelve la longitud de s en unidades de código UTF-16.
func UTF16Len(s string) int {
	n := 0
	for _, r := range s {
		n += max(1, utf16.RuneLen(r))
	}
	return n
}

var (
	reBotPath  = regexp.MustCompile(`(?i)/bot[^/\s"']+`)
	reURLCreds = regexp.MustCompile(`(?i)(https?|smtps?|smtp|telegram)://[^\s/@]+:[^\s/@]*@`)
	reTokenKey = regexp.MustCompile(`\b[0-9]{5,}:[A-Za-z0-9_-]{10,}\b`)
)

// SanitizeError elimina secretos, credenciales en URL, rutas con token de bot,
// título y mensaje del texto de error y lo recorta a maxRunes (E9).
func SanitizeError(raw string, secrets []string, maxRunes int) string {
	if maxRunes <= 0 {
		maxRunes = MaxErrorRunes
	}
	s := raw
	for _, sec := range secrets {
		if sec == "" {
			continue
		}
		s = strings.ReplaceAll(s, sec, "[omitido]")
	}
	s = reURLCreds.ReplaceAllString(s, "$1://[omitido]@")
	s = reBotPath.ReplaceAllString(s, "/bot[omitido]")
	s = reTokenKey.ReplaceAllString(s, "[omitido]")

	// Compactar saltos de línea y espacios redundantes.
	s = strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r == '\t' {
			return ' '
		}
		return r
	}, s)
	s = strings.TrimSpace(s)

	if utf8.RuneCountInString(s) > maxRunes {
		runes := []rune(s)
		s = string(runes[:maxRunes])
	}
	return s
}

func sanitize(raw string, secrets []string) string {
	out := SanitizeError(raw, secrets, MaxErrorRunes)
	if out == "" {
		return "error de canal sin detalle"
	}
	return out
}

func secretsForReq(req Request, extra ...string) []string {
	out := make([]string, 0, len(extra)+4)
	out = append(out, extra...)
	if req.Destination.Secrets.BotToken != "" {
		tok := req.Destination.Secrets.BotToken
		out = append(out, tok)
		if enc := strings.ReplaceAll(tok, ":", "%3A"); enc != tok {
			out = append(out, enc)
		}
		if q := url.QueryEscape(tok); q != tok {
			out = append(out, q)
		}
	}
	if req.Destination.Secrets.Password != "" {
		pw := req.Destination.Secrets.Password
		out = append(out, pw)
		if q := url.QueryEscape(pw); q != pw {
			out = append(out, q)
		}
	}
	if len(req.Title) >= 3 {
		out = append(out, req.Title)
	}
	if len(req.Message) >= 3 {
		out = append(out, req.Message)
	}
	return out
}
