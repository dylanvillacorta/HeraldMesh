package publicapi

import (
	"sync"
	"time"
)

// refillWindow es lo que tarda en llenarse un cubo vacío: el límite se expresa por minuto.
const refillWindow = time.Minute

// rateLimiter reúne cubos de fichas con capacidad igual al límite por minuto (M11, M12).
//
// Cada cubo se guarda como el instante en que volverá a estar lleno. La distancia de ese instante a
// ahora es lo gastado, así que no hay que rellenar nada, no se acumulan errores de redondeo y un
// cambio del límite se aplica en la petición siguiente.
type rateLimiter struct {
	mu        sync.Mutex
	fullAt    map[string]time.Time
	lastSweep time.Time
}

func newRateLimiter() *rateLimiter {
	return &rateLimiter{fullAt: make(map[string]time.Time)}
}

// allow gasta una ficha del cubo key. Si no queda ninguna, devuelve cuánto falta para la siguiente.
func (l *rateLimiter) allow(key string, perMinute int, now time.Time) (bool, time.Duration) {
	if perMinute < 1 {
		perMinute = 1
	}
	cost := refillWindow / time.Duration(perMinute)
	capacity := cost * time.Duration(perMinute)

	l.mu.Lock()
	defer l.mu.Unlock()
	l.sweepLocked(now)

	fullAt := l.fullAt[key]
	if fullAt.Before(now) {
		fullAt = now
	}
	if limit := now.Add(refillWindow); fullAt.After(limit) {
		// Solo ocurre si el reloj retrocedió: sin este tope, el token quedaría bloqueado ese tiempo.
		fullAt = limit
	}
	next := fullAt.Add(cost)
	if over := next.Sub(now) - capacity; over > 0 {
		return false, over
	}
	l.fullAt[key] = next
	return true, 0
}

// sweepLocked olvida una vez por minuto los cubos llenos, que equivalen a no tener cubo.
func (l *rateLimiter) sweepLocked(now time.Time) {
	if since := now.Sub(l.lastSweep); since >= 0 && since < refillWindow {
		return
	}
	l.lastSweep = now
	for key, fullAt := range l.fullAt {
		if !fullAt.After(now) {
			delete(l.fullAt, key)
		}
	}
}

// retryAfterSeconds redondea hacia arriba a segundos enteros, con un mínimo de 1 (M11).
func retryAfterSeconds(d time.Duration) int {
	s := int((d + time.Second - 1) / time.Second)
	return max(s, 1)
}
