package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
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
)

var (
	// ErrReadOnly indica que la base está abierta en modo degradado de solo lectura (S3).
	ErrReadOnly = errors.New("la base de datos está en modo solo lectura")
	// ErrInconsistentData indica que falta cluster.key o ninguna clave descifra los datos (S7).
	ErrInconsistentData = errors.New("datos incoherentes: restaure la copia de cluster.key")
	// ErrNotFound indica que el registro o mensaje solicitado no existe.
	ErrNotFound = errors.New("no encontrado")
)

// DiskStatus resume el estado actual de la persistencia en disco (S2, S3).
type DiskStatus struct {
	OK          bool
	ReadOnly    bool
	Error       string
	LastErrorAt time.Time
	DirtyCount  int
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
	// WriteHook permite a pruebas inyectar un fallo transitorio antes de cada lote.
	WriteHook func() error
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
	writeHook     func() error
	tempDir       string

	// Cola de escritura en segundo plano (S1, S2).
	mu          sync.Mutex
	dirty       map[string]model.Message
	archives    map[string]string // oldID -> archivedID (M5)
	diskOK      bool
	diskErr     string
	lastErrAt   time.Time
	lastLogAt   time.Time
	closed      bool
	notifyCh    chan struct{}
	flushWaitCh chan chan error
	doneCh      chan struct{}
}

// DetectUnconfigured devuelve true si el directorio de datos está vacío o no
// contiene ni heraldmesh.db ni cluster.key (S6).
func DetectUnconfigured(dataDir string) (bool, error) {
	dbPath := filepath.Join(dataDir, DBFileName)
	keyPath := filepath.Join(dataDir, keyring.FileName)
	_, dbErr := os.Stat(dbPath)
	_, keyErr := os.Stat(keyPath)
	if errors.Is(dbErr, os.ErrNotExist) && errors.Is(keyErr, os.ErrNotExist) {
		return true, nil
	}
	if dbErr != nil && !errors.Is(dbErr, os.ErrNotExist) {
		return false, fmt.Errorf("comprobar %s: %w", dbPath, dbErr)
	}
	if keyErr != nil && !errors.Is(keyErr, os.ErrNotExist) {
		return false, fmt.Errorf("comprobar %s: %w", keyPath, keyErr)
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

	dsn := sqliteDSN(dbPath, true)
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
	return nil
}

func sqliteDSN(path string, readOnly bool) string {
	slash := filepath.ToSlash(path)
	if readOnly {
		return "file:" + slash + "?mode=ro&immutable=1"
	}
	return "file:" + slash + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(ON)&_pragma=synchronous(NORMAL)"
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

	s := &Store{
		path:          opts.Path,
		kr:            opts.Keyring,
		readOnly:      opts.ReadOnly,
		logger:        logger,
		now:           nowFn,
		retryInterval: retry,
		logInterval:   logInt,
		writeHook:     opts.WriteHook,
		dirty:         make(map[string]model.Message),
		archives:      make(map[string]string),
		diskOK:        !opts.ReadOnly,
		notifyCh:      make(chan struct{}, 1),
		flushWaitCh:   make(chan chan error, 16),
		doneCh:        make(chan struct{}),
	}

	if opts.ReadOnly {
		db, err := sql.Open("sqlite", sqliteDSN(opts.Path, true))
		if err != nil {
			return nil, fmt.Errorf("abrir SQLite en solo lectura: %w", err)
		}
		db.SetMaxOpenConns(4)
		if ver, err := schemaVersion(db); err != nil {
			_ = db.Close()
			return nil, err
		} else if ver > LatestSchemaVersion {
			_ = db.Close()
			return nil, fmt.Errorf("%w: encontrada v%d, soportada hasta v%d", ErrFutureSchema, ver, LatestSchemaVersion)
		}
		s.db = db
		s.diskOK = false
		s.diskErr = ErrReadOnly.Error()
		s.lastErrAt = nowFn().UTC()
		go s.writerLoop()
		return s, nil
	}

	if err := os.MkdirAll(filepath.Dir(opts.Path), 0o700); err != nil {
		return nil, fmt.Errorf("crear directorio de datos: %w", err)
	}

	db, err := sql.Open("sqlite", sqliteDSN(opts.Path, false))
	if err == nil {
		db.SetMaxOpenConns(1)
		err = runMigrations(db)
		if err == nil {
			s.db = db
			go s.writerLoop()
			return s, nil
		}
		_ = db.Close()
		if errors.Is(err, ErrFutureSchema) {
			return nil, err
		}
	}

	// Si la base ya existe y el fallo es de solo lectura/permisos, entrar en modo degradado (S3).
	if _, statErr := os.Stat(opts.Path); statErr == nil && isReadOnlyError(err) {
		roDB, roErr := sql.Open("sqlite", sqliteDSN(opts.Path, true))
		if roErr != nil {
			return nil, fmt.Errorf("abrir SQLite en modo degradado: %w", roErr)
		}
		roDB.SetMaxOpenConns(4)
		if ver, verErr := schemaVersion(roDB); verErr != nil {
			_ = roDB.Close()
			return nil, verErr
		} else if ver > LatestSchemaVersion {
			_ = roDB.Close()
			return nil, fmt.Errorf("%w: encontrada v%d, soportada hasta v%d", ErrFutureSchema, ver, LatestSchemaVersion)
		}
		s.db = roDB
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
		OK:          s.diskOK,
		ReadOnly:    s.readOnly,
		Error:       s.diskErr,
		LastErrorAt: s.lastErrAt,
		DirtyCount:  len(s.dirty),
	}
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

// EnqueueMessage coloca un mensaje en la cola del escritor en segundo plano sin
// bloquear nunca a quien llama (S1). Si ya había una versión pendiente en memoria,
// se conserva la más reciente.
func (s *Store) EnqueueMessage(msg model.Message) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.dirty[msg.ID] = msg.Clone()
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
	s.mu.Unlock()
}

// EnqueueArchiveAndReplace programa el archivado de oldID bajo archivedID y la
// escritura del mensaje nuevo en la misma transacción de lote (M5).
func (s *Store) EnqueueArchiveAndReplace(oldID, archivedID string, newMsg model.Message) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.archives[oldID] = archivedID
	s.dirty[newMsg.ID] = newMsg.Clone()
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
	s.mu.Unlock()
}

// Flush fuerza un intento inmediato de escritura de los lotes pendientes y espera
// a que termine o venza ctx.
func (s *Store) Flush(ctx context.Context) error {
	ch := make(chan error, 1)
	select {
	case s.flushWaitCh <- ch:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-ch:
		return err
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

	drainFlush := func(err error) {
		for {
			select {
			case ch := <-s.flushWaitCh:
				ch <- err
			default:
				return
			}
		}
	}

	for {
		select {
		case _, ok := <-s.notifyCh:
			err := s.flushBatch()
			if err != nil {
				if ok {
					scheduleRetry()
				}
			} else {
				stopTimer()
			}
			drainFlush(err)
			if !ok {
				return
			}
		case ch := <-s.flushWaitCh:
			err := s.flushBatch()
			if err != nil {
				scheduleRetry()
			} else {
				stopTimer()
			}
			ch <- err
			drainFlush(err)
		case <-retryCh:
			retryTimer = nil
			retryCh = nil
			if err := s.flushBatch(); err != nil {
				scheduleRetry()
			}
		}
	}
}

func (s *Store) flushBatch() error {
	s.mu.Lock()
	if len(s.dirty) == 0 && len(s.archives) == 0 {
		s.mu.Unlock()
		return nil
	}
	msgs := make([]model.Message, 0, len(s.dirty))
	for _, m := range s.dirty {
		msgs = append(msgs, m.Clone())
	}
	archives := make(map[string]string, len(s.archives))
	for k, v := range s.archives {
		archives[k] = v
	}
	ro := s.readOnly
	hook := s.writeHook
	s.mu.Unlock()

	if ro {
		s.recordDiskError(ErrReadOnly)
		return ErrReadOnly
	}
	if hook != nil {
		if err := hook(); err != nil {
			s.recordDiskError(err)
			return err
		}
	}

	err := s.writeBatchTx(archives, msgs)
	if err != nil {
		s.recordDiskError(err)
		return err
	}

	// Borrar solo los que no cambiaron mientras escribíamos el lote.
	s.mu.Lock()
	for _, m := range msgs {
		if cur, ok := s.dirty[m.ID]; ok && sameMessageSnapshot(cur, m) {
			delete(s.dirty, m.ID)
		}
	}
	for oldID, archID := range archives {
		if cur, ok := s.archives[oldID]; ok && cur == archID {
			delete(s.archives, oldID)
		}
	}
	s.diskOK = true
	s.diskErr = ""
	s.mu.Unlock()
	return nil
}

func sameMessageSnapshot(a, b model.Message) bool {
	if a.Turn != b.Turn || a.Owner != b.Owner || a.LeaseUntil != b.LeaseUntil || a.CreatedAt != b.CreatedAt || a.BodyHash != b.BodyHash {
		return false
	}
	if len(a.Deliveries) != len(b.Deliveries) {
		return false
	}
	for i := range a.Deliveries {
		da, db := a.Deliveries[i], b.Deliveries[i]
		if da.DestinationID != db.DestinationID || da.Status != db.Status || da.Attempts != db.Attempts || da.UpdatedAt != db.UpdatedAt || da.NextAt != db.NextAt {
			return false
		}
	}
	return true
}

func (s *Store) recordDiskError(err error) {
	now := s.now().UTC()
	var shouldLog bool
	s.mu.Lock()
	s.diskOK = false
	s.diskErr = err.Error()
	s.lastErrAt = now
	if s.lastLogAt.IsZero() || now.Sub(s.lastLogAt) >= s.logInterval {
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

func (s *Store) writeBatchTx(archives map[string]string, msgs []model.Message) error {
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("iniciar transacción de lote: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Primero archivar claves vencidas (M5).
	for oldID, archID := range archives {
		if err := archiveMessageTx(tx, s.keyring(), oldID, archID); err != nil {
			return err
		}
	}

	for _, m := range msgs {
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

		for _, d := range m.Deliveries {
			triedJSON, err := json.Marshal(nonNilStrings(d.TriedBy))
			if err != nil {
				return fmt.Errorf("serializar tried_by: %w", err)
			}
			_, err = tx.Exec(`
INSERT INTO deliveries (message_id, destination_id, status, attempts, next_at, last_error, tried_by, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(message_id, destination_id) DO UPDATE SET
	status=excluded.status,
	attempts=excluded.attempts,
	next_at=excluded.next_at,
	last_error=excluded.last_error,
	tried_by=excluded.tried_by,
	updated_at=excluded.updated_at`,
				m.ID, d.DestinationID, string(d.Status), d.Attempts, d.NextAt, d.LastError, string(triedJSON), d.UpdatedAt,
			)
			if err != nil {
				return fmt.Errorf("guardar entrega (%s, %s): %w", m.ID, d.DestinationID, err)
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("confirmar transacción de lote: %w", err)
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
	if kr != nil && payloadEnc != "" {
		plain, err := kr.Decrypt(oldID, payloadEnc)
		if err != nil {
			return fmt.Errorf("descifrar mensaje %s para archivar: %w", oldID, err)
		}
		payloadEnc, err = kr.Encrypt(archivedID, plain)
		if err != nil {
			return fmt.Errorf("recifrar mensaje archivado %s: %w", archivedID, err)
		}
	}

	if _, err := tx.Exec(`
INSERT INTO messages (id, token_id, idempotency_key, body_hash, payload_enc, category, owner, turn, lease_until, created_at, expires_at)
SELECT ?, token_id, idempotency_key, body_hash, ?, category, owner, turn, lease_until, created_at, expires_at
FROM messages WHERE id = ?`, archivedID, payloadEnc, oldID); err != nil {
		return fmt.Errorf("crear copia archivada %s: %w", archivedID, err)
	}
	if _, err := tx.Exec(`
INSERT INTO deliveries (message_id, destination_id, status, attempts, next_at, last_error, tried_by, updated_at)
SELECT ?, destination_id, status, attempts, next_at, last_error, tried_by, updated_at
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
		return fmt.Errorf("iniciar archivado: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := archiveMessageTx(tx, s.keyring(), oldID, archivedID); err != nil {
		return err
	}
	return tx.Commit()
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
