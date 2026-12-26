package app

import (
	"context"
	"runtime/debug"
	"runtime/metrics"
	"time"
)

const (
	memoryCheckInterval = 5 * time.Second
	// memoryReleaseGap separa dos devoluciones: cada una cuesta una recolección completa.
	memoryReleaseGap = 30 * time.Second
	// quietAllocBytes es lo que puede reservar en un intervalo un nodo tranquilo.
	quietAllocBytes = 2 << 20
	// minIdleBytes es la memoria sobrante a partir de la que compensa devolverla.
	minIdleBytes = 8 << 20
)

// memorySample es una lectura de los contadores de Go; leerlos no recorre la memoria.
type memorySample struct {
	allocated uint64 // reservado desde el arranque
	idle      uint64 // ocupado en el sistema por encima de lo que estaba en uso en la última recolección
}

func readMemory() memorySample {
	s := []metrics.Sample{
		{Name: "/gc/heap/allocs:bytes"},
		{Name: "/gc/heap/live:bytes"},
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
	}
	metrics.Read(s)
	held := s[2].Value.Uint64() + s[3].Value.Uint64() + s[4].Value.Uint64()
	return memorySample{allocated: s[0].Value.Uint64(), idle: held - min(held, s[1].Value.Uint64())}
}

// memoryKeeper decide cuándo devolver al sistema la memoria de un pico que ya pasó (S9). Go solo la
// devuelve tras recolectar, y un nodo sin tráfico tarda minutos en hacerlo o deja una parte.
type memoryKeeper struct {
	last     memorySample
	residual uint64 // sobrante que quedó tras la última devolución: no se puede recuperar
	released time.Time
}

// due informa si toca devolver memoria: el nodo está tranquilo y desde la última vez se juntó bastante.
func (k *memoryKeeper) due(cur memorySample, now time.Time) bool {
	quiet := cur.allocated-k.last.allocated < quietAllocBytes
	k.last = cur
	return quiet && cur.idle >= k.residual+minIdleBytes && now.Sub(k.released) >= memoryReleaseGap
}

func (k *memoryKeeper) done(after memorySample, now time.Time) {
	k.last, k.residual, k.released = after, after.idle, now
}

func returnIdleMemory(ctx context.Context) {
	ticker := time.NewTicker(memoryCheckInterval)
	defer ticker.Stop()
	k := memoryKeeper{last: readMemory()}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if k.due(readMemory(), time.Now()) {
			debug.FreeOSMemory()
			k.done(readMemory(), time.Now())
		}
	}
}
