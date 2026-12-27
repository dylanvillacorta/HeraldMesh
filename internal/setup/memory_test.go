package setup

import (
	"runtime/metrics"
	"sync"
	"testing"
	"time"
)

func heldMemory() uint64 {
	s := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/memory/classes/heap/free:bytes"},
	}
	metrics.Read(s)
	return s[0].Value.Uint64() + s[1].Value.Uint64() + s[2].Value.Uint64()
}

// S9: los 64 MB de un cálculo vuelven al sistema al terminar, sin esperar a la siguiente recolección.
func TestArgon2MemoryIsReleased_S9(t *testing.T) {
	if ok, err := VerifyPassword("no es la contraseña", dummyArgon2Hash); ok || err != nil {
		t.Fatal(ok, err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for heldMemory() > 48<<20 {
		if time.Now().After(deadline) {
			t.Fatalf("siguen ocupados %d MB", heldMemory()>>20)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// P2, S9: varios inicios de sesión a la vez no juntan la memoria de sus cálculos.
func TestConcurrentLoginsShareMemory_P2_S9(t *testing.T) {
	stop, sampled := make(chan struct{}), make(chan uint64)
	go func() {
		var peak uint64
		for {
			select {
			case <-stop:
				sampled <- peak
				return
			case <-time.After(time.Millisecond):
				peak = max(peak, heldMemory())
			}
		}
	}()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if ok, err := VerifyPassword("no es la contraseña", dummyArgon2Hash); ok || err != nil {
				t.Error(ok, err)
			}
		})
	}
	wg.Wait()
	close(stop)
	if peak := <-sampled; peak > 110<<20 {
		t.Fatalf("cuatro cálculos a la vez ocuparon %d MB", peak>>20)
	}
}
