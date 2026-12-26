package app

import (
	"testing"
	"time"
)

// S9: la memoria se devuelve cuando el pico ya pasó, y no hay recolecciones continuas.
func TestMemoryKeeper_S9(t *testing.T) {
	t.Parallel()
	const mb = 1 << 20
	start := time.Unix(1_000_000, 0)
	k := memoryKeeper{last: memorySample{allocated: 100 * mb}}
	for _, step := range []struct {
		name            string
		after           time.Duration
		allocated, idle uint64
		want            bool
		residual        uint64 // lo que queda si se devuelve
	}{
		{"en plena carga", 5 * time.Second, 400 * mb, 60 * mb, false, 0},
		{"la carga terminó", 10 * time.Second, 401 * mb, 60 * mb, true, 3 * mb},
		{"en reposo no se repite", 60 * time.Second, 402 * mb, 4 * mb, false, 0},
		{"lo que no se pudo devolver no cuenta", 90 * time.Second, 403 * mb, 10 * mb, false, 0},
		{"otro pico", 95 * time.Second, 700 * mb, 80 * mb, false, 0},
		{"tranquilo otra vez", 100 * time.Second, 701 * mb, 80 * mb, true, 3 * mb},
		{"demasiado pronto", 110 * time.Second, 702 * mb, 40 * mb, false, 0},
		{"pasado el margen", 131 * time.Second, 703 * mb, 40 * mb, true, 3 * mb},
	} {
		now := start.Add(step.after)
		if got := k.due(memorySample{allocated: step.allocated, idle: step.idle}, now); got != step.want {
			t.Errorf("%s: %v", step.name, got)
		} else if got {
			k.done(memorySample{allocated: step.allocated, idle: step.residual}, now)
		}
	}
	if s := readMemory(); s.allocated == 0 {
		t.Errorf("contadores de Go: %+v", s)
	}
}
