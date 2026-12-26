package store

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

const (
	// DBFileName es el nombre estándar del archivo SQLite en /data.
	DBFileName = "heraldmesh.db"

	defaultRetryInterval = 5 * time.Second
	defaultLogInterval   = time.Minute
	defaultMaxDirty      = 30000

	// Topes de una transacción del escritor (S9). maxBatchBytes cuenta el contenido sin cifrar.
	maxBatchMessages = 500
	maxBatchBytes    = 2 << 20
)

var (
	// ErrReadOnly indica que la base está abierta en modo degradado de solo lectura (S3).
	ErrReadOnly = errors.New("la base de datos está en modo solo lectura")
	// ErrInconsistentData indica que falta cluster.key o ninguna clave descifra los datos (S7).
	ErrInconsistentData = errors.New("datos incoherentes: restaure la copia de cluster.key")
	// ErrNotFound indica que el registro o mensaje solicitado no existe.
	ErrNotFound = errors.New("no encontrado")
	// ErrClosed indica que el almacén ya se cerró.
	ErrClosed = errors.New("el almacén está cerrado")
)

// DiskStatus resume el estado actual de la persistencia en disco (S2, S3).
type DiskStatus struct {
	OK           bool
	ReadOnly     bool
	Error        string
	LastErrorAt  time.Time
	DirtyCount   int
	DroppedCount int64
}

// MessageKeySummary resume un mensaje reciente para verificación de idempotencia y arranque (L11).
type MessageKeySummary struct {
	ID             string
	TokenID        string
	IdempotencyKey string
	BodyHash       string
	CreatedAt      string
	ExpiresAt      string
	Owner          string
	Turn           int
	Deliveries     []model.Delivery
}

// MessageFilter define los filtros de paginación del historial (contratos.md 2.5).
type MessageFilter struct {
	Status        string
	ClientID      string
	DestinationID string
	Category      string
	Before        string
	Limit         int
}

// MessageListItem representa una fila del historial paginado (contratos.md 2.5).
type MessageListItem struct {
	ID         string           `json:"id"`
	CreatedAt  string           `json:"created_at"`
	ExpiresAt  string           `json:"expires_at"`
	TokenID    string           `json:"token_id"`
	Category   string           `json:"category"`
	Title      string           `json:"title"`
	Owner      string           `json:"owner"`
	Turn       int              `json:"turn"`
	Status     string           `json:"status"`
	Deliveries []model.Delivery `json:"deliveries"`
}

type messagePayload struct {
	Title    string `json:"title"`
	Message  string `json:"message"`
	Category string `json:"category"`
}

// Options configura la apertura de un Store.
type Options struct {
	// Path es la ruta al archivo SQLite (por ejemplo /data/heraldmesh.db).
	Path string
	// Keyring se usa para cifrar y descifrar secretos y payloads (C7).
	Keyring *keyring.Keyring
	// ReadOnly fuerza la apertura en modo degradado de solo lectura (S3).
	ReadOnly bool
	// Logger recibe avisos de error de disco (S2). Si es nil, se descarta.
	Logger *slog.Logger
	// Now devuelve la hora actual (útil para testing/synctest).
	Now func() time.Time
	// RetryInterval es la espera entre reintentos de disco con error (por defecto 5s).
	RetryInterval time.Duration
	// LogInterval es el intervalo mínimo entre logs repetidos de error de disco (por defecto 1m).
	LogInterval time.Duration
	// MaxDirty acota la cantidad de mensajes pendientes retenidos por el escritor (por defecto 30000).
	MaxDirty int
	// WriteHook permite a pruebas inyectar un fallo transitorio antes de cada lote.
	WriteHook func() error
}

type pendingArchive struct {
	oldID      string
	archivedID string
	snapshot   *model.Message
	seq        uint64
}

// Store encapsula SQLite, el estado degradado y el escritor en segundo plano.
type Store struct {
	path          string
	db            *sql.DB
	kr            *keyring.Keyring
	readOnly      bool
	logger        *slog.Logger
	now           func() time.Time
	retryInterval time.Duration
	logInterval   time.Duration
	maxDirty      int
	writeHook     func() error
	reencryptHook func(step string) error
	tempDir       string
	deliveryTurn  string // expresión SQL del turno de cada entrega

	// Cola de escritura en segundo plano (S1, S2, R10).
	mu               sync.Mutex
	nextSeq          uint64
	dirty            map[string]model.Message
	dirtySeq         map[string]uint64
	dirtyState       map[string]model.Message
	dirtyStateSeq    map[string]uint64
	dirtyRecords     map[model.RecordKey]model.Record
	dirtyRecordSeq   map[model.RecordKey]uint64
	dirtyConflicts   map[string]model.Conflict
	dirtyConflictSeq map[string]uint64
	archives         map[string]pendingArchive // archivedID -> operación de archivado (M5)
	droppedCount     int64
	diskOK           bool
	diskErr          string
	lastErrAt        time.Time
	lastLogAt        time.Time
	unreadable       map[string]struct{} // filas cuyo contenido no se pudo descifrar: se vuelven a escribir enteras (M14)
	closed           bool
	notifyCh         chan struct{}
	flushWaitCh      chan chan error
	doneCh           chan struct{}
}

// DetectUnconfigured devuelve true si no existe heraldmesh.db (S6, S8).
// Un archivo cluster.key sin base cuenta como nodo sin configurar (S8).
func DetectUnconfigured(dataDir string) (bool, error) {
	dbPath := filepath.Join(dataDir, DBFileName)
	_, dbErr := os.Stat(dbPath)
	if errors.Is(dbErr, os.ErrNotExist) {
		return true, nil
	}
	if dbErr != nil {
		return false, fmt.Errorf("comprobar %s: %w", dbPath, dbErr)
	}
	return false, nil
}

// CheckConsistency verifica que, si la base existe y está configurada, exista
// cluster.key y el llavero pueda descifrar la clave privada local, los secretos
// de destinos y los payloads de mensajes (S7).
func CheckConsistency(dataDir string, kr *keyring.Keyring) error {
	dbPath := filepath.Join(dataDir, DBFileName)
	if _, err := os.Stat(dbPath); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("comprobar base de datos: %w", err)
	}

	openPath, tmpDir, err := prepareReadOnlyPath(dbPath)
	if err != nil {
		return fmt.Errorf("preparar lectura de coherencia: %w", err)
	}
	if tmpDir != "" {
		defer func() { _ = os.RemoveAll(tmpDir) }()
	}
	immutable := tmpDir == ""
	dsn := sqliteDSNReadOnly(openPath, immutable)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return fmt.Errorf("abrir base para comprobar coherencia: %w", err)
	}
	defer db.Close()

	var configured int
	err = db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='local'`).Scan(&configured)
	if err != nil || configured == 0 {
		return nil
	}

	var nodeID, privEnc string
	err = db.QueryRow(`SELECT node_id, private_key_enc FROM local WHERE id = 1`).Scan(&nodeID, &privEnc)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("leer tabla local: %w", err)
	}
	if kr == nil {
		return fmt.Errorf("%w: falta %s para el nodo %s", ErrInconsistentData, keyring.FileName, nodeID)
	}
	if privEnc != "" {
		if _, err := kr.Decrypt("local", privEnc); err != nil {
			return fmt.Errorf("%w: no se pudo descifrar la clave privada local (%v)", ErrInconsistentData, err)
		}
	}

	rows, err := db.Query(`SELECT id, secret_enc FROM destinations WHERE secret_enc != '' AND deleted = 0`)
	if err != nil {
		return fmt.Errorf("comprobar secretos de destinos: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, enc string
		if err := rows.Scan(&id, &enc); err != nil {
			return fmt.Errorf("leer secreto de destino: %w", err)
		}
		if _, err := kr.Decrypt(id, enc); err != nil {
			return fmt.Errorf("%w: no se pudo descifrar el secreto del destino %s (%v)", ErrInconsistentData, id, err)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterar secretos de destinos: %w", err)
	}

	msgRows, err := db.Query(`SELECT id, payload_enc FROM messages WHERE payload_enc != ''`)
	if err != nil {
		return fmt.Errorf("comprobar payloads de mensajes: %w", err)
	}
	defer msgRows.Close()
	for msgRows.Next() {
		var id, enc string
		if err := msgRows.Scan(&id, &enc); err != nil {
			return fmt.Errorf("leer payload de mensaje: %w", err)
		}
		if _, err := kr.Decrypt(id, enc); err != nil {
			return fmt.Errorf("%w: no se pudo descifrar el mensaje %s (%v)", ErrInconsistentData, id, err)
		}
	}
	if err := msgRows.Err(); err != nil {
		return fmt.Errorf("iterar payloads de mensajes: %w", err)
	}
	return nil
}

func escapeSQLitePath(path string) string {
	s := filepath.ToSlash(path)
	s = strings.ReplaceAll(s, "%", "%25")
	s = strings.ReplaceAll(s, "?", "%3F")
	s = strings.ReplaceAll(s, "#", "%23")
	return s
}

func sqliteDSN(path string, readOnly bool) string {
	return sqliteDSNReadOnly(path, readOnly)
}

func sqliteDSNReadOnly(path string, readOnlyImmutable bool) string {
	escaped := escapeSQLitePath(path)
	if readOnlyImmutable {
		return "file:" + escaped + "?mode=ro&immutable=1"
	}
	// S9: el -wal vuelve a 8 MB tras un pico y cada conexión guarda como mucho 2 MB de páginas.
	return "file:" + escaped + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(ON)&_pragma=synchronous(FULL)" +
		"&_pragma=journal_size_limit(8388608)&_pragma=cache_size(-2000)"
}

// prepareReadOnlyPath crea una copia temporal si existe un archivo -wal con
// datos sin checkpoint, para evitar que immutable=1 ignore escrituras recientes (S3, S7).
// Si no hay -wal o la copia temporal falla, devuelve immutable como último recurso.
func prepareReadOnlyPath(dbPath string) (openPath string, tmpDir string, err error) {
	walPath := dbPath + "-wal"
	fi, statErr := os.Stat(walPath)
	if statErr != nil || fi.Size() == 0 {
		return dbPath, "", nil
	}
	dir, err := os.MkdirTemp("", "heraldmesh-ro-*")
	if err != nil {
		return dbPath, "", nil
	}
	base := filepath.Base(dbPath)
	dstDB := filepath.Join(dir, base)
	for _, suf := range []string{"", "-wal", "-shm"} {
		src := dbPath + suf
		if _, err := os.Stat(src); err != nil {
			continue
		}
		if err := copyFile(src, dstDB+suf); err != nil {
			_ = os.RemoveAll(dir)
			return dbPath, "", nil
		}
	}
	return dstDB, dir, nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// makePrivate deja la base y sus auxiliares solo para el usuario del servicio (S0). Crea la base vacía si
// no existe, porque SQLite usaría el umask y copia sus permisos a -wal y -shm. A los archivos que ya
// existen solo les quita permisos: no da escritura a una base de solo lectura (S3).
//
// Nunca abre un archivo existente: al cerrarlo, POSIX soltaría los bloqueos que SQLite tuviera sobre él.
func makePrivate(dbPath string) error {
	f, err := os.OpenFile(dbPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err == nil {
		_ = f.Close()
	}
	// Si no se puede crear, el error lo da SQLite al abrirla.
	var errs []error
	for _, suf := range []string{"", "-wal", "-shm", "-journal"} {
		errs = append(errs, RestrictFile(dbPath+suf))
	}
	return errors.Join(errs...)
}

// RestrictFile quita a otros usuarios los permisos sobre path, si existe (S0).
func RestrictFile(path string) error {
	fi, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if perm := fi.Mode().Perm(); perm&^0o600 != 0 {
		return os.Chmod(path, perm&0o600)
	}
	return nil
}

func isCannotOpenError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "unable to open database file")
}

// checkWritable ejecuta una escritura que no afecta a ninguna fila (BEGIN IMMEDIATE no
// sirve: SQLite lo acepta en una base de solo lectura). Con -wal y -shm presentes,
// SQLite abre sin error una base que no se puede escribir y solo falla al hacerlo (S3).
func checkWritable(db *sql.DB) error {
	if _, err := db.Exec(`DELETE FROM schema_migrations WHERE version < 0`); err != nil {
		return fmt.Errorf("comprobar la escritura en SQLite: %w", err)
	}
	return nil
}

func isReadOnlyError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "readonly") ||
		strings.Contains(msg, "read-only") ||
		strings.Contains(msg, "permission denied") ||
		strings.Contains(msg, "access is denied")
}

// Open abre (o crea) la base de datos SQLite en modo WAL y arranca el escritor
// en segundo plano. Si la base ya existe pero no puede escribirse, abre en modo
// degradado de solo lectura (S3).
func Open(opts Options) (*Store, error) {
	if opts.Path == "" {
		return nil, errors.New("falta la ruta de la base de datos")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	retry := opts.RetryInterval
	if retry <= 0 {
		retry = defaultRetryInterval
	}
	logInt := opts.LogInterval
	if logInt <= 0 {
		logInt = defaultLogInterval
	}
	maxDirty := opts.MaxDirty
	if maxDirty <= 0 {
		maxDirty = defaultMaxDirty
	}

	s := &Store{
		path:             opts.Path,
		kr:               opts.Keyring,
		readOnly:         opts.ReadOnly,
		logger:           logger,
		now:              nowFn,
		retryInterval:    retry,
		logInterval:      logInt,
		maxDirty:         maxDirty,
		writeHook:        opts.WriteHook,
		deliveryTurn:     "turn",
		dirty:            make(map[string]model.Message),
		dirtySeq:         make(map[string]uint64),
		dirtyState:       make(map[string]model.Message),
		dirtyStateSeq:    make(map[string]uint64),
		dirtyRecords:     make(map[model.RecordKey]model.Record),
		dirtyRecordSeq:   make(map[model.RecordKey]uint64),
		dirtyConflicts:   make(map[string]model.Conflict),
		dirtyConflictSeq: make(map[string]uint64),
		archives:         make(map[string]pendingArchive),
		unreadable:       make(map[string]struct{}),
		diskOK:           !opts.ReadOnly,
		notifyCh:         make(chan struct{}, 1),
		flushWaitCh:      make(chan chan error, 16),
		doneCh:           make(chan struct{}),
	}

	if opts.ReadOnly {
		openPath, tmpDir, err := prepareReadOnlyPath(opts.Path)
		if err != nil {
			return nil, fmt.Errorf("preparar SQLite en solo lectura: %w", err)
		}
		db, err := sql.Open("sqlite", sqliteDSNReadOnly(openPath, tmpDir == ""))
		if err != nil {
			if tmpDir != "" {
				_ = os.RemoveAll(tmpDir)
			}
			return nil, fmt.Errorf("abrir SQLite en solo lectura: %w", err)
		}
		db.SetMaxOpenConns(4)
		if ver, err := schemaVersion(db); err != nil {
			_ = db.Close()
			if tmpDir != "" {
				_ = os.RemoveAll(tmpDir)
			}
			return nil, err
		} else if ver > LatestSchemaVersion {
			_ = db.Close()
			if tmpDir != "" {
				_ = os.RemoveAll(tmpDir)
			}
			return nil, fmt.Errorf("%w: encontrada v%d, soportada hasta v%d", ErrFutureSchema, ver, LatestSchemaVersion)
		} else if ver < deliveryTurnVersion {
			s.deliveryTurn = messageTurnSQL
		}
		s.db = db
		s.tempDir = tmpDir
		s.diskOK = false
		s.diskErr = ErrReadOnly.Error()
		s.lastErrAt = nowFn().UTC()
		go s.writerLoop()
		return s, nil
	}

	if err := os.MkdirAll(filepath.Dir(opts.Path), 0o700); err != nil {
		return nil, fmt.Errorf("crear directorio de datos: %w", err)
	}

	if err := makePrivate(opts.Path); err != nil {
		logger.Warn("no se pudieron cerrar los permisos de la base de datos a otros usuarios", "error", err.Error())
	}

	db, err := sql.Open("sqlite", sqliteDSN(opts.Path, false))
	if err == nil {
		db.SetMaxOpenConns(1)
		err = runMigrations(db)
		if err == nil {
			if roErr := checkWritable(db); isReadOnlyError(roErr) {
				// S3: se sigue con esta conexión, que ya lee lo que quedó en el -wal.
				s.readOnly = true
				s.diskOK = false
				s.diskErr = roErr.Error()
				s.lastErrAt = nowFn().UTC()
				s.logger.Warn("base de datos abierta en modo degradado de solo lectura", "error", roErr.Error())
			}
			s.db = db
			go s.writerLoop()
			return s, nil
		}
		_ = db.Close()
		if errors.Is(err, ErrFutureSchema) {
			return nil, err
		}
	}

	// Si la base ya existe y el fallo es de solo lectura/permisos, entrar en modo degradado
	// (S3). Tras un cierre limpio no hay -wal y el fallo es que no se puede crear.
	if _, statErr := os.Stat(opts.Path); statErr == nil && (isReadOnlyError(err) || isCannotOpenError(err)) {
		openPath, tmpDir, prepErr := prepareReadOnlyPath(opts.Path)
		if prepErr != nil {
			return nil, fmt.Errorf("preparar SQLite en modo degradado: %w", prepErr)
		}
		if wal, walErr := os.Stat(opts.Path + "-wal"); tmpDir == "" && walErr == nil && wal.Size() > 0 {
			// Sin copia temporal se ignoraría el -wal: mejor no arrancar que perder lo último.
			return nil, fmt.Errorf("copiar la base con cambios en -wal a una carpeta temporal: %w", err)
		}
		roDB, roErr := sql.Open("sqlite", sqliteDSNReadOnly(openPath, tmpDir == ""))
		if roErr != nil {
			if tmpDir != "" {
				_ = os.RemoveAll(tmpDir)
			}
			return nil, fmt.Errorf("abrir SQLite en modo degradado: %w", roErr)
		}
		roDB.SetMaxOpenConns(4)
		if ver, verErr := schemaVersion(roDB); verErr != nil {
			_ = roDB.Close()
			if tmpDir != "" {
				_ = os.RemoveAll(tmpDir)
			}
			return nil, verErr
		} else if ver > LatestSchemaVersion {
			_ = roDB.Close()
			if tmpDir != "" {
				_ = os.RemoveAll(tmpDir)
			}
			return nil, fmt.Errorf("%w: encontrada v%d, soportada hasta v%d", ErrFutureSchema, ver, LatestSchemaVersion)
		} else if ver < deliveryTurnVersion {
			s.deliveryTurn = messageTurnSQL
		}
		s.db = roDB
		s.tempDir = tmpDir
		s.readOnly = true
		s.diskOK = false
		s.diskErr = err.Error()
		s.lastErrAt = nowFn().UTC()
		s.logger.Warn("base de datos abierta en modo degradado de solo lectura", "error", err.Error())
		go s.writerLoop()
		return s, nil
	}

	return nil, fmt.Errorf("abrir SQLite: %w", err)
}

// SetKeyring actualiza el llavero usado por el almacén.
func (s *Store) SetKeyring(kr *keyring.Keyring) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kr = kr
}

func (s *Store) keyring() *keyring.Keyring {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.kr
}

// IsReadOnly indica si el almacén está en modo degradado de solo lectura (S3).
func (s *Store) IsReadOnly() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readOnly
}

// DiskStatus devuelve el estado actual del disco y la cola de escritura (S2, S3).
func (s *Store) DiskStatus() DiskStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return DiskStatus{
		OK:           s.diskOK,
		ReadOnly:     s.readOnly,
		Error:        s.diskErr,
		LastErrorAt:  s.lastErrAt,
		DirtyCount:   len(s.dirty) + len(s.dirtyRecords) + len(s.dirtyConflicts),
		DroppedCount: s.droppedCount,
	}
}

// Checkpoint vacía y trunca el WAL para que todo lo confirmado viva en el
// archivo principal (necesario antes de renombrar una base temporal, S8).
func (s *Store) Checkpoint() error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	if _, err := s.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		return fmt.Errorf("volcar WAL de SQLite: %w", err)
	}
	return nil
}

// Close vacía lo pendiente (mejor esfuerzo) y cierra la base de datos.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	close(s.notifyCh)
	<-s.doneCh

	err := s.db.Close()
	if s.tempDir != "" {
		_ = os.RemoveAll(s.tempDir)
	}
	return err
}

func (s *Store) ensureDirtyCapacityLocked(id string) bool {
	if _, exists := s.dirty[id]; exists {
		return true
	}
	if len(s.dirty) < s.maxDirty {
		return true
	}
	// Priorizar evictar un mensaje ya terminado para no perder pendientes (S1, S2).
	var evictID string
	var evictSeq uint64
	for k, m := range s.dirty {
		if m.Status() == model.MessagePending {
			continue
		}
		seq := s.dirtySeq[k]
		if evictID == "" || seq < evictSeq {
			evictID = k
			evictSeq = seq
		}
	}
	if evictID != "" {
		delete(s.dirty, evictID)
		delete(s.dirtySeq, evictID)
		s.droppedCount++
		return true
	}
	s.droppedCount++
	return false
}

// EnqueueMessage coloca un mensaje en la cola del escritor en segundo plano sin
// bloquear nunca a quien llama (S1). Si ya había una versión pendiente en memoria,
// se conserva la más reciente.
func (s *Store) EnqueueMessage(msg model.Message) {
	var overflow bool
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if !s.ensureDirtyCapacityLocked(msg.ID) {
		overflow = true
	} else {
		s.nextSeq++
		s.dirty[msg.ID] = msg.Clone()
		s.dirtySeq[msg.ID] = s.nextSeq
		delete(s.dirtyState, msg.ID)
		delete(s.dirtyStateSeq, msg.ID)
		select {
		case s.notifyCh <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
	if overflow {
		s.recordDiskError(fmt.Errorf("cola de escritura llena (máximo %d)", s.maxDirty))
	}
}

// EnqueueMessageState programa la actualización solo de estado (owner, turn,
// lease_until, expires_at y deliveries) sin tocar payload_enc ni contenido (M14).
// Si el mensaje completo sigue en cola dirty, actualiza sus campos de estado allí.
func (s *Store) EnqueueMessageState(msg model.Message) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.nextSeq++
	if full, ok := s.dirty[msg.ID]; ok {
		full.Owner = msg.Owner
		full.Turn = msg.Turn
		full.LeaseUntil = msg.LeaseUntil
		full.ExpiresAt = msg.ExpiresAt
		full.Deliveries = msg.Clone().Deliveries
		s.dirty[msg.ID] = full
		s.dirtySeq[msg.ID] = s.nextSeq
	} else {
		cp := msg.Clone()
		cp.Title = ""
		cp.Message = ""
		cp.Category = ""
		s.dirtyState[msg.ID] = cp
		s.dirtyStateSeq[msg.ID] = s.nextSeq
	}
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
	s.mu.Unlock()
}

// IsMessagePersisted indica si no hay escrituras pendientes en memoria para id
// y el disco está operativo y escribible (M14).
func (s *Store) IsMessagePersisted(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.readOnly || !s.diskOK {
		return false
	}
	if _, ok := s.dirty[id]; ok {
		return false
	}
	if _, ok := s.dirtyState[id]; ok {
		return false
	}
	for _, a := range s.archives {
		if a.oldID == id || a.archivedID == id {
			return false
		}
	}
	return true
}

// EnqueueArchiveAndReplace programa el archivado de oldID bajo archivedID y la
// escritura del mensaje nuevo en la misma transacción de lote (M5).
func (s *Store) EnqueueArchiveAndReplace(oldID, archivedID string, newMsg model.Message) {
	var overflow bool
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	var snap *model.Message
	if prev, ok := s.dirty[oldID]; ok {
		cp := prev.Clone()
		snap = &cp
	}
	if len(s.archives) < s.maxDirty || snap != nil {
		if _, exists := s.archives[archivedID]; !exists && len(s.archives) >= s.maxDirty {
			// Evictar el archivo más antiguo si se alcanzó el tope.
			var oldestKey string
			var oldestSeq uint64
			for k, a := range s.archives {
				if oldestKey == "" || a.seq < oldestSeq {
					oldestKey = k
					oldestSeq = a.seq
				}
			}
			if oldestKey != "" {
				delete(s.archives, oldestKey)
				s.droppedCount++
			}
		}
		s.nextSeq++
		s.archives[archivedID] = pendingArchive{
			oldID:      oldID,
			archivedID: archivedID,
			snapshot:   snap,
			seq:        s.nextSeq,
		}
	} else {
		s.droppedCount++
		overflow = true
	}
	// Un cambio de estado sin escribir del mensaje anterior no puede acabar en el nuevo,
	// que hereda su ID (M5).
	if st, ok := s.dirtyState[oldID]; ok {
		delete(s.dirtyState, oldID)
		delete(s.dirtyStateSeq, oldID)
		st.ID = archivedID
		markPendingExpired(&st, s.now().UTC())
		s.nextSeq++
		s.dirtyState[archivedID] = st
		s.dirtyStateSeq[archivedID] = s.nextSeq
	}
	if !s.ensureDirtyCapacityLocked(newMsg.ID) {
		overflow = true
	} else {
		s.nextSeq++
		s.dirty[newMsg.ID] = newMsg.Clone()
		s.dirtySeq[newMsg.ID] = s.nextSeq
		select {
		case s.notifyCh <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
	if overflow {
		s.recordDiskError(fmt.Errorf("cola de escritura llena (máximo %d)", s.maxDirty))
	}
}

// Flush fuerza un intento inmediato de escritura de los lotes pendientes y espera
// a que termine o venza ctx.
func (s *Store) Flush(ctx context.Context) error {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return ErrClosed
	}
	ch := make(chan error, 1)
	select {
	case s.flushWaitCh <- ch:
	case <-s.doneCh:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-ch:
		return err
	case <-s.doneCh:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) writerLoop() {
	defer close(s.doneCh)
	var retryTimer *time.Timer
	var retryCh <-chan time.Time

	stopTimer := func() {
		if retryTimer != nil {
			if !retryTimer.Stop() {
				select {
				case <-retryTimer.C:
				default:
				}
			}
			retryTimer = nil
			retryCh = nil
		}
	}
	defer stopTimer()

	scheduleRetry := func() {
		stopTimer()
		retryTimer = time.NewTimer(s.retryInterval)
		retryCh = retryTimer.C
	}

	takeFlushWaiters := func(first chan error) []chan error {
		var waiters []chan error
		if first != nil {
			waiters = append(waiters, first)
		}
		for {
			select {
			case ch := <-s.flushWaitCh:
				waiters = append(waiters, ch)
			default:
				return waiters
			}
		}
	}

	replyFlushers := func(waiters []chan error, err error) {
		for _, ch := range waiters {
			ch <- err
		}
	}

	for {
		select {
		case _, ok := <-s.notifyCh:
			if !ok && s.IsReadOnly() {
				replyFlushers(takeFlushWaiters(nil), ErrReadOnly)
				return
			}
			// Solo responder a los Flush recibidos antes de iniciar este lote; los
			// que lleguen durante el lote esperarán un lote nuevo.
			waiters := takeFlushWaiters(nil)
			err := s.flushBatch()
			if err != nil {
				if ok {
					scheduleRetry()
				}
			} else {
				stopTimer()
			}
			replyFlushers(waiters, err)
			if !ok {
				return
			}
		case ch := <-s.flushWaitCh:
			waiters := takeFlushWaiters(ch)
			err := s.flushBatch()
			if err != nil {
				scheduleRetry()
			} else {
				stopTimer()
			}
			replyFlushers(waiters, err)
		case <-retryCh:
			retryTimer = nil
			retryCh = nil
			waiters := takeFlushWaiters(nil)
			err := s.flushBatch()
			if err != nil {
				scheduleRetry()
			}
			replyFlushers(waiters, err)
		}
	}
}

// EnqueueRecords encola registros remotos pendientes de persistir para reintento
// en segundo plano cada RetryInterval (R10). Nunca bloquea a quien llama.
func (s *Store) EnqueueRecords(records []model.Record) {
	if len(records) == 0 {
		return
	}
	var overflow bool
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	for _, rec := range records {
		key := rec.Key()
		if cur, exists := s.dirtyRecords[key]; exists {
			if !model.RecordWins(rec, cur) {
				continue
			}
		} else if len(s.dirtyRecords) >= s.maxDirty {
			s.droppedCount++
			overflow = true
			continue
		}
		s.nextSeq++
		s.dirtyRecords[key] = rec.Clone()
		s.dirtyRecordSeq[key] = s.nextSeq
	}
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
	s.mu.Unlock()
	if overflow {
		s.recordDiskError(fmt.Errorf("cola de registros pendientes llena (máximo %d)", s.maxDirty))
	}
}

// EnqueueConflict encola un conflicto pendiente de persistir para reintento en
// segundo plano cada RetryInterval (R10). Nunca bloquea a quien llama.
func (s *Store) EnqueueConflict(c model.Conflict) {
	var overflow bool
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if _, exists := s.dirtyConflicts[c.ID]; !exists && len(s.dirtyConflicts) >= s.maxDirty {
		s.droppedCount++
		overflow = true
	} else {
		s.nextSeq++
		s.dirtyConflicts[c.ID] = c
		s.dirtyConflictSeq[c.ID] = s.nextSeq
		select {
		case s.notifyCh <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
	if overflow {
		s.recordDiskError(fmt.Errorf("cola de conflictos pendientes llena (máximo %d)", s.maxDirty))
	}
}

// flushBatch escribe lo que hay pendiente al empezar, en transacciones de tamaño acotado (S9): una sola
// con toda la cola cifraría a la vez decenas de MB y dejaría un -wal del mismo tamaño.
func (s *Store) flushBatch() error {
	s.mu.Lock()
	order := make([]dirtyRef, 0, len(s.dirty)+len(s.dirtyState))
	for id := range s.dirty {
		order = append(order, dirtyRef{id: id, seq: s.dirtySeq[id]})
	}
	for id := range s.dirtyState {
		order = append(order, dirtyRef{id: id, seq: s.dirtyStateSeq[id]})
	}
	idle := len(order) == 0 && len(s.archives) == 0 && len(s.dirtyRecords) == 0 && len(s.dirtyConflicts) == 0
	s.mu.Unlock()
	if idle {
		return nil
	}
	slices.SortFunc(order, func(a, b dirtyRef) int { return cmp.Compare(a.seq, b.seq) })
	for {
		rest, err := s.flushChunk(order)
		if err != nil || len(rest) == 0 {
			return err
		}
		order = rest
	}
}

// dirtyRef es un mensaje con cambios sin escribir.
type dirtyRef struct {
	id  string
	seq uint64
}

// flushChunk escribe en una transacción los archivados, los registros y los conflictos pendientes y los
// primeros mensajes de order, y devuelve los que quedan. Los archivados van siempre por delante: el
// mensaje nuevo que hereda su ID no se puede escribir antes (M5).
func (s *Store) flushChunk(order []dirtyRef) ([]dirtyRef, error) {
	s.mu.Lock()
	var msgs, stateMsgs []model.Message
	msgSeqs := make(map[string]uint64)
	stateSeqs := make(map[string]uint64)
	size := 0
	for len(order) > 0 && len(msgSeqs)+len(stateSeqs) < maxBatchMessages && size < maxBatchBytes {
		id := order[0].id
		order = order[1:]
		if m, ok := s.dirty[id]; ok {
			msgs = append(msgs, m.Clone())
			msgSeqs[id] = s.dirtySeq[id]
			size += len(m.Title) + len(m.Message)
		}
		if m, ok := s.dirtyState[id]; ok {
			stateMsgs = append(stateMsgs, m.Clone())
			stateSeqs[id] = s.dirtyStateSeq[id]
		}
	}
	recs := make([]model.Record, 0, len(s.dirtyRecords))
	recSeqs := make(map[model.RecordKey]uint64, len(s.dirtyRecords))
	for k, r := range s.dirtyRecords {
		recs = append(recs, r.Clone())
		recSeqs[k] = s.dirtyRecordSeq[k]
	}
	conflicts := make([]model.Conflict, 0, len(s.dirtyConflicts))
	conflictSeqs := make(map[string]uint64, len(s.dirtyConflicts))
	for id, c := range s.dirtyConflicts {
		conflicts = append(conflicts, c)
		conflictSeqs[id] = s.dirtyConflictSeq[id]
	}
	archives := make([]pendingArchive, 0, len(s.archives))
	for _, a := range s.archives {
		cp := a
		if a.snapshot != nil {
			ms := a.snapshot.Clone()
			cp.snapshot = &ms
		}
		archives = append(archives, cp)
	}
	ro := s.readOnly
	hook := s.writeHook
	s.mu.Unlock()

	if ro {
		s.recordDiskError(ErrReadOnly)
		return nil, ErrReadOnly
	}
	if hook != nil {
		if err := hook(); err != nil {
			s.recordDiskError(err)
			return nil, err
		}
	}

	err := s.writeBatchTx(archives, msgs, stateMsgs, recs, conflicts)
	if err != nil {
		s.recordDiskError(err)
		return nil, err
	}

	// Borrar solo las versiones exactas (por secuencia monótona) que se escribieron.
	s.mu.Lock()
	for id, seq := range msgSeqs {
		delete(s.unreadable, id)
		if curSeq, ok := s.dirtySeq[id]; ok && curSeq == seq {
			delete(s.dirty, id)
			delete(s.dirtySeq, id)
		}
	}
	for id, seq := range stateSeqs {
		if curSeq, ok := s.dirtyStateSeq[id]; ok && curSeq == seq {
			delete(s.dirtyState, id)
			delete(s.dirtyStateSeq, id)
		}
	}
	for k, seq := range recSeqs {
		if curSeq, ok := s.dirtyRecordSeq[k]; ok && curSeq == seq {
			delete(s.dirtyRecords, k)
			delete(s.dirtyRecordSeq, k)
		}
	}
	for id, seq := range conflictSeqs {
		if curSeq, ok := s.dirtyConflictSeq[id]; ok && curSeq == seq {
			delete(s.dirtyConflicts, id)
			delete(s.dirtyConflictSeq, id)
		}
	}
	for _, a := range archives {
		if cur, ok := s.archives[a.archivedID]; ok && cur.seq == a.seq {
			delete(s.archives, a.archivedID)
		}
	}
	if len(s.dirty) == 0 && len(s.dirtyState) == 0 && len(s.dirtyRecords) == 0 && len(s.dirtyConflicts) == 0 && len(s.archives) == 0 {
		s.diskOK = true
		s.diskErr = ""
	}
	s.mu.Unlock()
	return order, nil
}

// trackDiskResult refleja en DiskStatus el error o recuperación de cualquier
// escritura síncrona (no solo de mensajes).
func (s *Store) trackDiskResult(err error) {
	if err != nil {
		var ve *model.ValidationError
		if errors.Is(err, ErrNotFound) || errors.As(err, &ve) {
			return
		}
		s.recordDiskError(err)
		return
	}
	s.mu.Lock()
	if !s.readOnly && len(s.dirty) == 0 && len(s.dirtyState) == 0 && len(s.dirtyRecords) == 0 && len(s.dirtyConflicts) == 0 && len(s.archives) == 0 {
		s.diskOK = true
		s.diskErr = ""
	}
	s.mu.Unlock()
}

func (s *Store) recordDiskError(err error) {
	// Conservar la componente monotónica de s.now() para medir el intervalo de log.
	now := s.now()
	var shouldLog bool
	s.mu.Lock()
	s.diskOK = false
	s.diskErr = err.Error()
	s.lastErrAt = now.UTC()
	if s.lastLogAt.IsZero() || now.Before(s.lastLogAt) || now.Sub(s.lastLogAt) >= s.logInterval {
		s.lastLogAt = now
		shouldLog = true
	}
	s.mu.Unlock()
	if shouldLog {
		s.logger.Error("error al escribir mensajes en SQLite", "error", err.Error())
	}
}

func (s *Store) encryptPayload(msgID string, p messagePayload) (string, error) {
	kr := s.keyring()
	if kr == nil {
		return "", errors.New("no hay llavero disponible para cifrar el mensaje")
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("serializar payload del mensaje: %w", err)
	}
	return kr.Encrypt(msgID, raw)
}

func (s *Store) decryptPayload(msgID, enc string) (messagePayload, error) {
	kr := s.keyring()
	if kr == nil {
		return messagePayload{}, errors.New("no hay llavero disponible para descifrar el mensaje")
	}
	raw, err := kr.Decrypt(msgID, enc)
	if err != nil {
		return messagePayload{}, err
	}
	var p messagePayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return messagePayload{}, fmt.Errorf("decodificar payload del mensaje: %w", err)
	}
	return p, nil
}

func (s *Store) isUnreadable(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.unreadable[id]
	return ok
}

func (s *Store) markUnreadable(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.unreadable[id] = struct{}{}
}

func (s *Store) writeBatchTx(archives []pendingArchive, msgs, stateMsgs []model.Message, recs []model.Record, conflicts []model.Conflict) error {
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("iniciar transacción de lote: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	kr := s.keyring()
	// Primero archivar claves vencidas (M5).
	for _, a := range archives {
		if a.snapshot != nil {
			m := a.snapshot.Clone()
			m.ID = a.archivedID
			markPendingExpired(&m, s.now().UTC())
			if err := s.upsertMessageTx(tx, m); err != nil {
				return err
			}
			if _, err := tx.Exec(`DELETE FROM messages WHERE id = ?`, a.oldID); err != nil {
				return fmt.Errorf("borrar mensaje antiguo %s: %w", a.oldID, err)
			}
			continue
		}
		if err := archiveMessageTx(tx, kr, a.oldID, a.archivedID); err != nil {
			return err
		}
	}

	for _, m := range msgs {
		if err := s.upsertMessageTx(tx, m); err != nil {
			return err
		}
	}

	for _, m := range stateMsgs {
		if err := s.updateMessageStateTx(tx, m); err != nil {
			return err
		}
	}

	if len(recs) > 0 {
		if err := saveRecordsTx(tx, kr, recs); err != nil {
			return err
		}
	}
	for _, c := range conflicts {
		if err := saveConflictTx(tx, c); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("confirmar transacción de lote: %w", err)
	}
	return nil
}

func (s *Store) upsertMessageTx(tx *sql.Tx, m model.Message) error {
	var existingCreatedStr, existingHash string
	err := tx.QueryRow(`SELECT created_at, body_hash FROM messages WHERE id = ?`, m.ID).Scan(&existingCreatedStr, &existingHash)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("comprobar mensaje %s: %w", m.ID, err)
	}
	if err == nil && existingCreatedStr == m.CreatedAt && existingHash == m.BodyHash && !s.isUnreadable(m.ID) {
		// El contenido ya está guardado y no cambia: volver a cifrarlo y escribirlo en cada intento o
		// cambio de dueño multiplicaría el trabajo del disco (S9).
		return s.updateMessageStateTx(tx, m)
	}
	// M5: si ya existe en SQLite una fila con el mismo ID cuya fecha de creación
	// difiere en 24h o más (por ejemplo porque el viejo ya salió de memoria),
	// archivar primero la fila vieja en lugar de sobrescribirla.
	if err == nil {
		if exT, err1 := model.ParseTime(existingCreatedStr); err1 == nil {
			if newT, err2 := model.ParseTime(m.CreatedAt); err2 == nil {
				diff := newT.Sub(exT)
				if diff < 0 {
					diff = -diff
				}
				if diff >= 24*time.Hour {
					if err := archiveMessageTx(tx, s.keyring(), m.ID, model.ArchivedMessageID(m.ID, exT)); err != nil {
						return err
					}
				}
			}
		}
	}

	payloadEnc, err := s.encryptPayload(m.ID, messagePayload{
		Title:    m.Title,
		Message:  m.Message,
		Category: m.Category,
	})
	if err != nil {
		return err
	}
	_, err = tx.Exec(`
INSERT INTO messages (id, token_id, idempotency_key, body_hash, payload_enc, category, owner, turn, lease_until, created_at, expires_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	token_id=excluded.token_id,
	idempotency_key=excluded.idempotency_key,
	body_hash=excluded.body_hash,
	payload_enc=excluded.payload_enc,
	category=excluded.category,
	owner=excluded.owner,
	turn=excluded.turn,
	lease_until=excluded.lease_until,
	created_at=excluded.created_at,
	expires_at=excluded.expires_at`,
		m.ID, m.TokenID, m.IdempotencyKey, m.BodyHash, payloadEnc, m.Category,
		m.Owner, m.Turn, m.LeaseUntil, m.CreatedAt, m.ExpiresAt,
	)
	if err != nil {
		return fmt.Errorf("guardar mensaje %s: %w", m.ID, err)
	}

	return s.upsertDeliveriesTx(tx, m)
}

func (s *Store) updateMessageStateTx(tx *sql.Tx, m model.Message) error {
	res, err := tx.Exec(`
UPDATE messages
SET owner = ?, turn = ?, lease_until = ?, expires_at = ?
WHERE id = ?`,
		m.Owner, m.Turn, m.LeaseUntil, m.ExpiresAt, m.ID,
	)
	if err != nil {
		return fmt.Errorf("actualizar estado de mensaje %s: %w", m.ID, err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		// No existe el mensaje base en disco: nunca insertar un resumen vacío (M14).
		return nil
	}
	return s.upsertDeliveriesTx(tx, m)
}

// markPendingExpired deja fallido con motivo caducado lo pendiente de un archivado (M5).
func markPendingExpired(m *model.Message, now time.Time) {
	reason := "caducado"
	nowStr := model.FormatTime(now)
	for i := range m.Deliveries {
		d := &m.Deliveries[i]
		if d.Status == model.DeliveryPending {
			d.Status = model.DeliveryFailed
			r := reason
			d.LastError = &r
			d.UpdatedAt = nowStr
		}
	}
}

func (s *Store) upsertDeliveriesTx(tx *sql.Tx, m model.Message) error {
	for _, d := range m.Deliveries {
		triedJSON, err := json.Marshal(nonNilStrings(d.TriedBy))
		if err != nil {
			return fmt.Errorf("serializar tried_by: %w", err)
		}
		_, err = tx.Exec(`
INSERT INTO deliveries (message_id, destination_id, status, attempts, next_at, last_error, tried_by, updated_at, turn)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(message_id, destination_id) DO UPDATE SET
	status=excluded.status,
	attempts=excluded.attempts,
	next_at=excluded.next_at,
	last_error=excluded.last_error,
	tried_by=excluded.tried_by,
	updated_at=excluded.updated_at,
	turn=excluded.turn
WHERE deliveries.status != 'sent' OR excluded.status = 'sent'`, // L10: sent es final
			m.ID, d.DestinationID, string(d.Status), d.Attempts, d.NextAt, d.LastError, string(triedJSON), d.UpdatedAt, d.Turn,
		)
		if err != nil {
			return fmt.Errorf("guardar entrega (%s, %s): %w", m.ID, d.DestinationID, err)
		}
	}
	return nil
}

func archiveMessageTx(tx *sql.Tx, kr *keyring.Keyring, oldID, archivedID string) error {
	var payloadEnc string
	err := tx.QueryRow(`SELECT payload_enc FROM messages WHERE id = ?`, oldID).Scan(&payloadEnc)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("leer mensaje %s para archivar: %w", oldID, err)
	}
	// Volver a cifrar con el ID archivado para mantener C7.
	if payloadEnc != "" {
		if kr == nil {
			return errors.New("no hay llavero disponible para recifrar el mensaje archivado")
		}
		plain, err := kr.Decrypt(oldID, payloadEnc)
		if err != nil {
			return fmt.Errorf("descifrar mensaje %s para archivar: %w", oldID, err)
		}
		payloadEnc, err = kr.Encrypt(archivedID, plain)
		if err != nil {
			return fmt.Errorf("recifrar mensaje archivado %s: %w", archivedID, err)
		}
	}

	// Si ya estaba archivado (otro nodo pudo enviarlo antes), se conserva: un choque de
	// ID no puede dejar el lote fallando para siempre.
	if _, err := tx.Exec(`
INSERT OR IGNORE INTO messages (id, token_id, idempotency_key, body_hash, payload_enc, category, owner, turn, lease_until, created_at, expires_at)
SELECT ?, token_id, idempotency_key, body_hash, ?, category, owner, turn, lease_until, created_at, expires_at
FROM messages WHERE id = ?`, archivedID, payloadEnc, oldID); err != nil {
		return fmt.Errorf("crear copia archivada %s: %w", archivedID, err)
	}
	// M5: lo que siguiera pendiente en el archivado queda fallido con motivo caducado.
	if _, err := tx.Exec(`
INSERT OR IGNORE INTO deliveries (message_id, destination_id, status, attempts, next_at, last_error, tried_by, updated_at, turn)
SELECT ?, destination_id,
       CASE WHEN status = 'pending' THEN 'failed' ELSE status END,
       attempts, next_at,
       CASE WHEN status = 'pending' THEN 'caducado' ELSE last_error END,
       tried_by, updated_at, turn
FROM deliveries WHERE message_id = ?`, archivedID, oldID); err != nil {
		return fmt.Errorf("copiar entregas archivadas %s: %w", archivedID, err)
	}
	if _, err := tx.Exec(`DELETE FROM messages WHERE id = ?`, oldID); err != nil {
		return fmt.Errorf("borrar mensaje antiguo %s: %w", oldID, err)
	}
	return nil
}

// ArchiveMessage archiva de forma síncrona un mensaje vencido bajo archivedID (M5),
// recifrando su payload con el nuevo ID para conservar la garantía C7.
func (s *Store) ArchiveMessage(oldID, archivedID string) error {
	if s.IsReadOnly() {
		return ErrReadOnly
	}
	tx, err := s.db.Begin()
	if err != nil {
		err = fmt.Errorf("iniciar archivado: %w", err)
		s.trackDiskResult(err)
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := archiveMessageTx(tx, s.keyring(), oldID, archivedID); err != nil {
		s.trackDiskResult(err)
		return err
	}
	err = tx.Commit()
	s.trackDiskResult(err)
	return err
}

func nonNilStrings(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
