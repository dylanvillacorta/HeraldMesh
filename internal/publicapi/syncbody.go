package publicapi

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"
)

const (
	// maxSyncBody es el tamaño máximo de un cuerpo de /sync (C10).
	maxSyncBody = 16 << 20
	// DefaultSyncMemory es el máximo que comparten todos los cuerpos de /sync (C10).
	DefaultSyncMemory = 32 << 20

	minBodyChunk = 4 << 10
	maxBodyChunk = 64 << 10

	// Descifrar un sobre ocupa varias veces su tamaño. Los turnos acotan esa memoria, que el
	// presupuesto no cuenta. Solo los piden cuerpos completos y se devuelven al autenticar, sin
	// esperar a la red, así que nadie puede retenerlos.
	largeSyncBody = 256 << 10
	largeTurns    = 1
	smallTurns    = 16
)

var errSyncBodyTooLarge = errors.New("el cuerpo de /sync supera 16 MB")

// syncReceiver recibe los cuerpos de /sync enteros antes de entregarlos al clúster.
type syncReceiver struct {
	budget *bodyBudget
	large  chan struct{}
	small  chan struct{}
}

func newSyncReceiver(memory int64) *syncReceiver {
	return &syncReceiver{
		budget: newBodyBudget(memory),
		large:  make(chan struct{}, largeTurns),
		small:  make(chan struct{}, smallTurns),
	}
}

// syncBody es un cuerpo completo. Bytes evita copiarlo otra vez y Close devuelve su memoria y su
// turno; conviene llamarlo en cuanto no haga falta, sin esperar al final de la petición.
type syncBody struct {
	reader bytes.Reader
	raw    []byte
	once   sync.Once
	free   func()
}

func (b *syncBody) Read(p []byte) (int, error) { return b.reader.Read(p) }

// Bytes devuelve el cuerpo entero. Solo vale hasta Close.
func (b *syncBody) Bytes() []byte { return b.raw }

func (b *syncBody) Close() error {
	b.once.Do(func() {
		b.raw = nil
		b.reader.Reset(nil)
		b.free()
	})
	return nil
}

// receive lee body hasta el final. La memoria crece con lo recibido, nunca con la longitud declarada,
// y quien no ha enviado nada no ocupa nada.
func (s *syncReceiver) receive(ctx context.Context, body *timedBody, declared int64) (*syncBody, error) {
	if declared > maxSyncBody {
		return nil, errSyncBodyTooLarge
	}
	l := &lease{budget: s.budget, interrupt: func() { _ = body.setDeadline(time.Unix(1, 0)) }}
	body.check = l.check
	chunks, total, err := readChunks(body, l, declared)
	if err == nil {
		err = l.complete()
	}
	if err != nil {
		recycleChunks(chunks)
		l.release()
		return nil, err
	}

	turns := s.small
	if total > largeSyncBody {
		turns = s.large
	}
	select {
	case turns <- struct{}{}:
	case <-ctx.Done():
		recycleChunks(chunks)
		l.release()
		return nil, ctx.Err()
	}
	sb := &syncBody{raw: joinChunks(chunks, total), free: func() {
		<-turns
		l.release()
	}}
	sb.reader.Reset(sb.raw)
	return sb, nil
}

func joinChunks(chunks [][]byte, total int64) []byte {
	if len(chunks) == 1 {
		return chunks[0]
	}
	raw := make([]byte, 0, total)
	for _, c := range chunks {
		raw = append(raw, c...)
	}
	recycleChunks(chunks)
	return raw
}

// chunkPools reutiliza los trozos por tamaño, de minBodyChunk a maxBodyChunk. Quien envía sin parar
// cuerpos que se cortan generaría basura más deprisa de lo que Go la recoge, y esa memoria no la
// cuenta el presupuesto (C10, S9). Cada recolección vacía lo que no se usa.
var chunkPools [5]sync.Pool

func chunkPool(size int64) *sync.Pool {
	for i := range chunkPools {
		if size == minBodyChunk<<i {
			return &chunkPools[i]
		}
	}
	return nil
}

func newChunk(size int64) []byte {
	if p := chunkPool(size); p != nil {
		if c, ok := p.Get().(*[]byte); ok {
			return (*c)[:0]
		}
	}
	return make([]byte, 0, size)
}

// recycleChunks recupera los trozos. Quien llama ya no los usa.
func recycleChunks(chunks [][]byte) {
	for i, c := range chunks {
		if p := chunkPool(int64(cap(c))); p != nil {
			p.Put(&c)
		}
		chunks[i] = nil
	}
}

// readChunks devuelve también los trozos leídos cuando falla, para reutilizarlos.
func readChunks(body *timedBody, l *lease, declared int64) ([][]byte, int64, error) {
	var chunks [][]byte
	var cur []byte
	var total int64
	first := make([]byte, 1)
	for {
		// Sin sitio, se lee un byte suelto: el trozo siguiente se reserva cuando hay algo que guardar.
		dst := cur[len(cur):cap(cur)]
		if len(dst) == 0 {
			dst = first
		}
		n, err := body.Read(dst)
		if n > 0 {
			if total+int64(n) > maxSyncBody {
				return chunks, 0, errSyncBodyTooLarge
			}
			if len(cur) == cap(cur) {
				size := min(max(total, minBodyChunk), maxBodyChunk, maxSyncBody-total)
				if declared >= 0 {
					size = min(size, max(declared-total, 1))
				}
				waiting := time.Now()
				if gerr := l.grow(size, body.hard); gerr != nil {
					return chunks, 0, gerr
				}
				body.excuse(time.Since(waiting))
				cur = append(newChunk(size), first[0])
				chunks = append(chunks, cur)
			} else {
				cur = cur[:len(cur)+n]
				chunks[len(chunks)-1] = cur
			}
			total += int64(n)
			l.received(n)
		}
		if errors.Is(err, io.EOF) {
			return chunks, total, nil
		}
		if err != nil {
			return chunks, 0, err
		}
	}
}

// serveSync entrega al clúster peticiones ya recibidas enteras. Un cuerpo que no llega se corta sin
// respuesta: un 404 diría al otro nodo que no comparte la clave.
func (h *handler) serveSync(w http.ResponseWriter, r *http.Request) {
	rt := h.runtime()
	if r.Method != http.MethodPost || rt == nil || rt.Sync == nil {
		notFound(w)
		return
	}
	defer func() {
		if v := recover(); v != nil {
			if v == http.ErrAbortHandler {
				panic(v)
			}
			h.logPanic("/sync", v)
			// Un 404 diría al otro nodo que no comparte la clave; cortar la conexión, que hubo un fallo.
			panic(http.ErrAbortHandler)
		}
	}()

	body, err := h.sync.receive(r.Context(), &timedBody{
		rc:    r.Body,
		ctl:   http.NewResponseController(w),
		hard:  time.Now().Add(h.bodyTimeout),
		grace: h.largeBodyGrace,
		rate:  h.largeBodyRate,
	}, r.ContentLength)
	if errors.Is(err, errSyncBodyTooLarge) {
		notFound(w)
		return
	}
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	defer body.Close()
	r.Body = body
	rt.Sync.ServeHTTP(w, r)
}
