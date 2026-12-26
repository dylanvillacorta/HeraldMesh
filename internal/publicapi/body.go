package publicapi

import (
	"errors"
	"io"
	"net/http"
	"os"
	"time"
)

// bodyReadChunk limita cada lectura para que el plazo por ritmo se vuelva a calcular a menudo.
const bodyReadChunk = 64 << 10

// timedBody pone plazo a la recepción de un cuerpo. Con rate mayor que cero exige además un ritmo
// mínimo: desde la primera lectura concede grace y, a partir de ahí, un segundo por cada rate bytes
// recibidos, sin pasar nunca de hard.
type timedBody struct {
	rc    io.ReadCloser
	ctl   *http.ResponseController
	hard  time.Time
	grace time.Duration
	rate  int64
	// check, si existe, puede impedir cada lectura. Se consulta con el plazo ya puesto: así, quien
	// quiera interrumpir marca primero y vence el plazo después, sin que una lectura nueva lo reponga.
	check func() error

	started  time.Time
	received int64
	set      time.Time
}

func (b *timedBody) Read(p []byte) (int, error) {
	now := time.Now()
	if b.started.IsZero() {
		b.started = now
	}
	deadline := b.hard
	if b.rate > 0 {
		paced := b.started.Add(b.grace + time.Duration(b.received)*time.Second/time.Duration(b.rate))
		if paced.Before(deadline) {
			deadline = paced
		}
	}
	if !now.Before(deadline) {
		return 0, os.ErrDeadlineExceeded
	}
	if !deadline.Equal(b.set) {
		if err := b.setDeadline(deadline); err != nil {
			return 0, err
		}
		b.set = deadline
	}

	if b.check != nil {
		if err := b.check(); err != nil {
			return 0, err
		}
	}

	if len(p) > bodyReadChunk {
		p = p[:bodyReadChunk]
	}
	n, err := b.rc.Read(p)
	b.received += int64(n)
	if errors.Is(err, io.EOF) {
		// El plazo era del cuerpo. Si siguiera puesto, vencería mientras se atiende la petición y
		// net/http la daría por abandonada, cancelando su contexto.
		if derr := b.setDeadline(time.Time{}); derr != nil {
			return n, derr
		}
	}
	return n, err
}

// excuse descuenta del ritmo una espera que no fue culpa de quien envía.
func (b *timedBody) excuse(d time.Duration) { b.started = b.started.Add(d) }

func (b *timedBody) Close() error { return b.rc.Close() }

func (b *timedBody) setDeadline(t time.Time) error {
	err := b.ctl.SetReadDeadline(t)
	if errors.Is(err, http.ErrNotSupported) {
		return nil
	}
	return err
}
