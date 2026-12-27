package publicapi

import (
	"container/list"
	"errors"
	"sync"
	"time"
)

// progressStep es lo que debe recibir un cuerpo para contar como que avanza. Con menos, un envío gota
// a gota parecería tan activo como uno legítimo.
const progressStep = 64 << 10

var (
	errEvicted      = errors.New("se cortó el cuerpo para dejar memoria a otro")
	errNoBodyMemory = errors.New("no quedó memoria para el cuerpo dentro del plazo")
)

// bodyBudget reparte la memoria de todos los cuerpos de /sync (C10).
//
// Cuando se agota, se corta el cuerpo a medias que lleva más tiempo sin avanzar. Nadie espera a que
// otro cuerpo a medias termine, así que varios envíos grandes no pueden bloquearse entre sí, y quien
// envía despacio o se detiene pierde su parte ante quien avanza. Un cuerpo completo nunca se corta:
// solo se espera a que se atienda. El nodo cortado repite el envío por sus propios reintentos.
type bodyBudget struct {
	mu       sync.Mutex
	max      int64
	used     int64
	evicting int64 // parte de used que devolverán los cuerpos ya cortados
	partial  list.List
	changed  chan struct{} // se cierra y se renueva cuando cambia algo que otros esperan
}

func newBodyBudget(maxBytes int64) *bodyBudget {
	return &bodyBudget{max: maxBytes, changed: make(chan struct{})}
}

// lease es la parte de un cuerpo. Está en partial, por orden de último avance, desde que ocupa algo
// hasta que se completa.
type lease struct {
	budget *bodyBudget
	// interrupt despierta la lectura en curso del cuerpo. Solo se llama mientras está a medias.
	interrupt func()

	elem    *list.Element
	held    int64
	recent  int64
	evicted bool
}

func (b *bodyBudget) notifyLocked() {
	close(b.changed)
	b.changed = make(chan struct{})
}

// grow reserva n bytes más, cortando otros cuerpos si hace falta.
func (l *lease) grow(n int64, until time.Time) error {
	b := l.budget
	var timeout <-chan time.Time
	b.mu.Lock()
	for {
		for !l.evicted && b.used-b.evicting+n > b.max && b.partial.Len() > 0 {
			b.evictLocked(b.partial.Front().Value.(*lease))
		}
		if l.evicted {
			b.mu.Unlock()
			return errEvicted
		}
		if b.used+n <= b.max {
			b.used += n
			l.held += n
			if l.elem == nil {
				l.elem = b.partial.PushBack(l)
			}
			b.mu.Unlock()
			return nil
		}
		changed := b.changed
		b.mu.Unlock()
		if timeout == nil {
			timer := time.NewTimer(time.Until(until))
			defer timer.Stop()
			timeout = timer.C
		}
		select {
		case <-changed:
		case <-timeout:
			return errNoBodyMemory
		}
		b.mu.Lock()
	}
}

func (b *bodyBudget) evictLocked(l *lease) {
	b.partial.Remove(l.elem)
	l.elem = nil
	l.evicted = true
	b.evicting += l.held
	l.interrupt()
	b.notifyLocked()
}

// received anota el avance del cuerpo.
func (l *lease) received(n int) {
	l.recent += int64(n)
	if l.recent < progressStep {
		return
	}
	l.recent = 0
	l.budget.mu.Lock()
	defer l.budget.mu.Unlock()
	if l.elem != nil {
		l.budget.partial.MoveToBack(l.elem)
	}
}

// check falla si el cuerpo ya se cortó.
func (l *lease) check() error {
	l.budget.mu.Lock()
	defer l.budget.mu.Unlock()
	if l.evicted {
		return errEvicted
	}
	return nil
}

// complete protege el cuerpo: desde aquí ya no se corta. Falla si se cortó antes.
func (l *lease) complete() error {
	l.budget.mu.Lock()
	defer l.budget.mu.Unlock()
	if l.evicted {
		return errEvicted
	}
	l.leaveLocked()
	return nil
}

func (l *lease) leaveLocked() {
	if l.elem != nil {
		l.budget.partial.Remove(l.elem)
		l.elem = nil
	}
}

// release devuelve todo lo reservado. Se puede llamar más de una vez.
func (l *lease) release() {
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	l.leaveLocked()
	if l.held == 0 {
		return
	}
	b.used -= l.held
	if l.evicted {
		b.evicting -= l.held
	}
	l.held = 0
	b.notifyLocked()
}
