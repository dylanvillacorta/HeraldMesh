package adminapi

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

const (
	sessionCookieName = "hm_session"
	sessionTTL        = 12 * time.Hour
	sessionIDBytes    = 32
)

type liveSession struct {
	adminID   string
	expiresAt time.Time
}

type closedSession struct {
	until time.Time
	// onDisk indica que su borrado en SQLite falló y hay que repetirlo.
	onDisk bool
}

// sessionStore guarda las sesiones del panel por el hash de su ID (P3). La
// memoria manda y SQLite permite que sobrevivan a un reinicio: si el disco falla,
// una sesión abierta sigue valiendo y una cerrada no vuelve a valer.
type sessionStore struct {
	now    func() time.Time
	logger *slog.Logger

	mu     sync.Mutex
	live   map[string]liveSession
	closed map[string]closedSession
}

func newSessionStore(now func() time.Time, logger *slog.Logger) *sessionStore {
	return &sessionStore{
		now:    now,
		logger: logger,
		live:   make(map[string]liveSession),
		closed: make(map[string]closedSession),
	}
}

func hashSessionID(id string) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:])
}

// open crea una sesión con un ID nuevo y lo devuelve: solo existe en la cookie.
func (m *sessionStore) open(st *store.Store, adminID string) (string, error) {
	var raw [sessionIDBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generar sesión: %w", err)
	}
	id := base64.RawURLEncoding.EncodeToString(raw[:])
	hash := hashSessionID(id)
	expiresAt := m.now().UTC().Add(sessionTTL)

	m.mu.Lock()
	m.pruneLocked()
	m.live[hash] = liveSession{adminID: adminID, expiresAt: expiresAt}
	m.mu.Unlock()

	m.retryDeletes(st)
	err := st.SaveSession(model.Session{IDHash: hash, AdminID: adminID, ExpiresAt: model.FormatTime(expiresAt)})
	if err != nil && !errors.Is(err, store.ErrReadOnly) {
		m.logger.Warn("la sesión del panel solo vive en memoria", "error", err.Error())
	}
	return id, nil
}

// lookup devuelve el administrador de una sesión vigente.
func (m *sessionStore) lookup(st *store.Store, id string) (adminID string, ok bool) {
	// Un ID con otra forma nunca se emitió: no merece una consulta a SQLite.
	if raw, err := base64.RawURLEncoding.DecodeString(id); err != nil || len(raw) != sessionIDBytes {
		return "", false
	}
	hash := hashSessionID(id)
	now := m.now()

	m.mu.Lock()
	sess, inMemory := m.live[hash]
	_, isClosed := m.closed[hash]
	m.mu.Unlock()
	if isClosed {
		return "", false
	}
	if inMemory {
		return sess.adminID, now.Before(sess.expiresAt)
	}

	saved, found, err := st.GetSession(hash)
	if err != nil || !found {
		return "", false
	}
	expiresAt, err := model.ParseTime(saved.ExpiresAt)
	if err != nil || !now.Before(expiresAt) {
		return "", false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	// Pudo cerrarse mientras se leía de SQLite.
	if _, isClosed := m.closed[hash]; isClosed {
		return "", false
	}
	m.live[hash] = liveSession{adminID: saved.AdminID, expiresAt: expiresAt}
	return saved.AdminID, true
}

// close invalida la sesión en el acto, aunque no se pueda borrar de SQLite.
func (m *sessionStore) close(st *store.Store, id string) {
	hash := hashSessionID(id)
	m.mu.Lock()
	m.pruneLocked()
	delete(m.live, hash)
	m.closed[hash] = closedSession{until: m.now().Add(sessionTTL), onDisk: true}
	m.mu.Unlock()
	m.retryDeletes(st)
}

// retryDeletes borra de SQLite las sesiones cerradas que sigan allí.
func (m *sessionStore) retryDeletes(st *store.Store) {
	m.mu.Lock()
	var pending []string
	for hash, c := range m.closed {
		if c.onDisk {
			pending = append(pending, hash)
		}
	}
	m.mu.Unlock()
	for _, hash := range pending {
		if err := st.DeleteSession(hash); err != nil {
			if !errors.Is(err, store.ErrReadOnly) {
				m.logger.Warn("no se pudo borrar del disco una sesión cerrada; ya no es válida y se reintentará", "error", err.Error())
			}
			return
		}
		m.mu.Lock()
		if c, ok := m.closed[hash]; ok {
			c.onDisk = false
			m.closed[hash] = c
		}
		m.mu.Unlock()
	}
}

func (m *sessionStore) pruneLocked() {
	now := m.now()
	for hash, sess := range m.live {
		if !now.Before(sess.expiresAt) {
			delete(m.live, hash)
		}
	}
	for hash, c := range m.closed {
		if !now.Before(c.until) {
			delete(m.closed, hash)
		}
	}
}

func setSessionCookie(w http.ResponseWriter, id string) {
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    id,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
	})
}

func clearSessionCookie(w http.ResponseWriter) {
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
	})
}

const (
	maxFailedLogins   = 10
	failedLoginWindow = time.Minute
)

// loginLimiter cuenta los inicios de sesión fallidos del último minuto en el
// nodo (P5). Los que están en curso ocupan sitio: si no, muchas peticiones a la
// vez pasarían antes del primer fallo.
type loginLimiter struct {
	mu       sync.Mutex
	failures []time.Time
	inFlight int
}

// begin reserva un intento o devuelve los segundos que faltan para el siguiente.
func (l *loginLimiter) begin(now time.Time) (retryAfter int, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	kept := l.failures[:0]
	for _, t := range l.failures {
		// Una antigüedad negativa es un reloj que retrocedió: no debe alargar el bloqueo.
		if age := now.Sub(t); age >= 0 && age < failedLoginWindow {
			kept = append(kept, t)
		}
	}
	l.failures = kept
	if len(l.failures)+l.inFlight < maxFailedLogins {
		l.inFlight++
		return 0, true
	}
	if len(l.failures) == 0 {
		return 1, false
	}
	wait := failedLoginWindow - now.Sub(l.failures[0])
	return int((wait + time.Second - 1) / time.Second), false
}

func (l *loginLimiter) end(now time.Time, failed bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.inFlight--
	if failed {
		l.failures = append(l.failures, now)
	}
}
