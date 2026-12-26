package setup

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"golang.org/x/crypto/argon2"

	"github.com/dylanvillacorta/heraldmesh/internal/cluster"
	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

const (
	// codeAlphabet excluye caracteres ambiguos: 0, O, 1, I, L (P1).
	codeAlphabet = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
	// MaxFailedCodeAttempts es el número de fallos tras el cual se rota el código (P1).
	MaxFailedCodeAttempts = 10

	// Parámetros Argon2id exigidos por P2.
	argon2Memory  = 64 * 1024 // 64 MB
	argon2Time    = 3
	argon2Threads = 1
	argon2KeyLen  = 32
	argon2SaltLen = 16

	// Longitud permitida de contraseñas de administrador (P2).
	MinPasswordLen = 12
	MaxPasswordLen = 128
)

var (
	// ErrAlreadyConfigured indica que el nodo ya fue configurado.
	ErrAlreadyConfigured = errors.New("el nodo ya está configurado")
	// ErrInvalidSetupCode indica que el código inicial no coincide (P1).
	ErrInvalidSetupCode = errors.New("código de configuración inválido")
	// ErrInvalidPassword indica que la contraseña no cumple la política (P2).
	ErrInvalidPassword = errors.New("la contraseña debe tener entre 12 y 128 caracteres")
	// ErrInvalidUsername indica que el nombre de usuario es inválido.
	ErrInvalidUsername = errors.New("el nombre de usuario debe tener entre 1 y 64 caracteres")

	// argon2Sem limita Argon2id a un cálculo a la vez (P2): dos no caben junto a las colas llenas en
	// la memoria del contenedor (S9).
	argon2Sem = make(chan struct{}, 1)

	// Hash Argon2id constante (m=65536, t=3, p=1) para igualar tiempos ante usuarios
	// inexistentes desde el primer intento sin cálculo previo en ejecución (P5).
	dummyArgon2Hash = "$argon2id$v=19$m=65536,t=3,p=1$AQIDBAUGBwgJCgsMDQ4PEA$ERITFBUWFxgZGhscHR4fICEiIyQlJicoKSorLC0uLzA"
)

// GenerateCode genera un código inicial XXXX-XXXX sin caracteres ambiguos (P1).
func GenerateCode() (string, error) {
	max := big.NewInt(int64(len(codeAlphabet)))
	var b [8]byte
	for i := range b {
		n, err := rand.Int(rand.Reader, max)
		if err != nil {
			return "", fmt.Errorf("generar código de configuración: %w", err)
		}
		b[i] = codeAlphabet[n.Int64()]
	}
	return string(b[:4]) + "-" + string(b[4:]), nil
}

func normalizeCode(code string) string {
	s := strings.ToUpper(strings.TrimSpace(code))
	return s
}

// ValidatePassword valida que password tenga entre 12 y 128 caracteres (P2).
func ValidatePassword(password string) error {
	n := utf8.RuneCountInString(password)
	if n < MinPasswordLen || n > MaxPasswordLen {
		return ErrInvalidPassword
	}
	return nil
}

// HashPassword calcula el hash Argon2id (64 MB, 3 iteraciones, 1 hilo)
// respetando el máximo de cálculos simultáneos (P2).
func HashPassword(password string) (string, error) {
	if err := ValidatePassword(password); err != nil {
		return "", err
	}
	salt := make([]byte, argon2SaltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("generar sal Argon2id: %w", err)
	}
	key := computeArgon2id([]byte(password), salt, argon2Time, argon2Memory, argon2Threads, argon2KeyLen)
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version,
		argon2Memory,
		argon2Time,
		argon2Threads,
		base64.RawStdEncoding.EncodeToString(salt),
		base64.RawStdEncoding.EncodeToString(key),
	), nil
}

// VerifyPassword comprueba password contra un hash Argon2id en formato PHC (P2).
func VerifyPassword(password, encodedHash string) (bool, error) {
	parts := strings.Split(encodedHash, "$")
	if len(parts) != 6 || parts[1] != "argon2id" {
		return false, errors.New("formato de hash Argon2id inválido")
	}
	var version int
	if _, err := fmt.Sscanf(parts[2], "v=%d", &version); err != nil || version != argon2.Version {
		return false, errors.New("versión de Argon2id no soportada")
	}
	var memory, timeCost uint32
	var threads uint8
	if _, err := fmt.Sscanf(parts[3], "m=%d,t=%d,p=%d", &memory, &timeCost, &threads); err != nil {
		return false, errors.New("parámetros Argon2id inválidos")
	}
	if memory == 0 || timeCost == 0 || threads == 0 {
		return false, errors.New("parámetros Argon2id fuera de rango")
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[4])
	if err != nil {
		return false, errors.New("sal Argon2id inválida")
	}
	expected, err := base64.RawStdEncoding.DecodeString(parts[5])
	if err != nil || len(expected) == 0 {
		return false, errors.New("hash Argon2id inválido")
	}
	actual := computeArgon2id([]byte(password), salt, timeCost, memory, threads, uint32(len(expected)))
	return subtle.ConstantTimeCompare(actual, expected) == 1, nil
}

// DummyVerify ejecuta un cálculo Argon2id ficticio para igualar tiempos ante un
// usuario inexistente (P5).
func DummyVerify(password string) {
	_, _ = VerifyPassword(password, dummyArgon2Hash)
}

func computeArgon2id(password, salt []byte, timeCost, memory uint32, threads uint8, keyLen uint32) []byte {
	argon2Sem <- struct{}{}
	// S9: el turno acaba cuando los 64 MB han vuelto al sistema. Go tardaría minutos en devolverlos y,
	// con varios inicios de sesión seguidos, se juntarían los de uno con los del siguiente. Va aparte
	// para no retrasar la respuesta.
	defer func() {
		go func() {
			debug.FreeOSMemory()
			<-argon2Sem
		}()
	}()
	return argon2.IDKey(password, salt, timeCost, memory, threads, keyLen)
}

// KeyFile contiene el archivo cluster.key entregado una única vez tras crear el clúster (contratos.md 2.1).
type KeyFile struct {
	Name    string `json:"name"`
	Content string `json:"content"`
}

// ConfiguredNode reúne los componentes creados por Create o Join para dejar
// el nodo operativo sin reiniciar el proceso.
type ConfiguredNode struct {
	NodeID     string
	Keyring    *keyring.Keyring
	Store      *store.Store
	State      *state.State
	Cluster    *cluster.Cluster
	PrivateKey []byte
}

// CreateRequest contiene los datos del asistente para crear un clúster (contratos.md 2.1).
type CreateRequest struct {
	Code     string
	Username string
	Password string
	NodeID   string
	URL      *string
}

// CreateResult es la respuesta de Create (contratos.md 2.1).
type CreateResult struct {
	NodeID   string
	Username string
	AdminID  string
	KeyFile  KeyFile
	Node     ConfiguredNode
}

// JoinRequest contiene los datos del asistente para unirse a un clúster (contratos.md 2.1).
type JoinRequest struct {
	Code   string
	Invite string
}

// JoinResult es la respuesta de Join (contratos.md 2.1).
type JoinResult struct {
	NodeID string
	Nodes  []string
	Node   ConfiguredNode
}

// Options configura el gestor de asistente inicial.
type Options struct {
	DataDir          string
	Logger           *slog.Logger
	Now              func() time.Time
	HTTPClient       *http.Client
	MsgHandler       cluster.MessageHandler
	LifecycleContext context.Context
	Configured       bool
	OnConfigured     func(ConfiguredNode)
}

// Service gestiona el código inicial (P1) y los flujos de creación y unión.
type Service struct {
	dataDir      string
	logger       *slog.Logger
	now          func() time.Time
	httpClient   *http.Client
	msgHandler   cluster.MessageHandler
	lifecycleCtx context.Context
	onConfigured func(ConfiguredNode)
	stepHook     func(step string) error

	mu         sync.Mutex
	configured bool
	inProgress bool
	code       string
	attempts   int
}

// New crea el servicio de asistente inicial. Si Configured es false, genera
// y registra el código inicial en log/slog JSON (P1, contratos.md 5).
func New(opts Options) (*Service, error) {
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = cluster.NewHTTPClient()
	}
	lifecycleCtx := opts.LifecycleContext
	if lifecycleCtx == nil {
		lifecycleCtx = context.Background()
	}
	s := &Service{
		dataDir:      opts.DataDir,
		logger:       logger,
		now:          nowFn,
		httpClient:   httpClient,
		msgHandler:   opts.MsgHandler,
		lifecycleCtx: lifecycleCtx,
		onConfigured: opts.OnConfigured,
		configured:   opts.Configured,
	}
	if !s.configured {
		if err := s.rotateCodeLocked(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Service) rotateCodeLocked() error {
	code, err := GenerateCode()
	if err != nil {
		return err
	}
	s.code = code
	s.attempts = 0
	// Única excepción permitida por G2 (contratos.md 5).
	s.logger.Info("codigo de configuracion", "setup_code", code)
	return nil
}

// IsConfigured indica si el nodo ya completó el asistente inicial.
func (s *Service) IsConfigured() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.configured
}

// CurrentCode devuelve el código inicial activo (útil en pruebas; no debe exponerse en la API).
func (s *Service) CurrentCode() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.code
}

// ValidateCode valida el código inicial en tiempo constante y lo rota tras
// MaxFailedCodeAttempts intentos fallidos (P1).
func (s *Service) ValidateCode(input string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.validateCodeLocked(input)
}

func (s *Service) validateCodeLocked(input string) bool {
	if s.configured || s.code == "" {
		return false
	}
	got := normalizeCode(input)
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.code)) == 1 {
		s.attempts = 0
		return true
	}
	s.attempts++
	if s.attempts >= MaxFailedCodeAttempts {
		_ = s.rotateCodeLocked()
	}
	return false
}

func (s *Service) beginAttempt(code string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.configured || s.inProgress {
		return ErrAlreadyConfigured
	}
	if !s.validateCodeLocked(code) {
		return ErrInvalidSetupCode
	}
	s.inProgress = true
	return nil
}

func (s *Service) finishAttempt(success bool) {
	s.mu.Lock()
	s.inProgress = false
	if success {
		s.configured = true
		s.code = ""
		s.attempts = 0
	}
	s.mu.Unlock()
}

func (s *Service) runStepHook(step string) error {
	if s.stepHook != nil {
		return s.stepHook(step)
	}
	return nil
}

func cleanupTempDBFiles(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".heraldmesh.db.setup-") {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}

func removeDBWithSidecars(path string) {
	_ = os.Remove(path)
	_ = os.Remove(path + "-wal")
	_ = os.Remove(path + "-shm")
}

// backupExistingFile guarda una copia con la fecha en el nombre si path existe (S8).
func backupExistingFile(path string, now time.Time) error {
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("comprobar archivo previo %s: %w", filepath.Base(path), err)
	}
	backupPath := fmt.Sprintf("%s.%s.bak", path, now.UTC().Format("20060102T150405.000000000Z"))
	// S0: contiene datos o claves de antes. Que no se puedan cerrar los permisos no impide apartarlo.
	_ = store.RestrictFile(path)
	if err := os.Rename(path, backupPath); err != nil {
		return fmt.Errorf("respaldar archivo previo %s: %w", filepath.Base(path), err)
	}
	return nil
}

// backupExistingClusterKey guarda una copia con la fecha en el nombre si existe
// un cluster.key previo sin base de datos (S8).
func backupExistingClusterKey(keyPath string, now time.Time) error {
	return backupExistingFile(keyPath, now)
}

// backupExistingDBSidecars aparta archivos -wal y -shm huérfanos de una base
// que ya no está, para que SQLite no los aplique sobre la base nueva (S8).
func backupExistingDBSidecars(dbPath string, now time.Time) error {
	for _, suf := range []string{"-wal", "-shm"} {
		if err := backupExistingFile(dbPath+suf, now); err != nil {
			return err
		}
	}
	return nil
}

func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	df, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := df.Sync()
	_ = df.Close()
	return syncErr
}

// prepareAndInstall aplica S8: prepara la base en un archivo temporal, la vuelca,
// respalda cualquier cluster.key previo sin base, guarda el nuevo cluster.key y
// renombra la base temporal al final. Si algo falla antes del renombre, no queda
// configurada y se puede repetir.
func (s *Service) prepareAndInstall(nodeID string, kr *keyring.Keyring, priv []byte, local model.LocalState, records []model.Record) (ConfiguredNode, error) {
	if err := os.MkdirAll(s.dataDir, 0o700); err != nil {
		return ConfiguredNode{}, fmt.Errorf("crear directorio de datos: %w", err)
	}
	cleanupTempDBFiles(s.dataDir)

	keyPath := filepath.Join(s.dataDir, keyring.FileName)
	dbPath := filepath.Join(s.dataDir, store.DBFileName)

	if err := s.runStepHook("open_tmp_db"); err != nil {
		return ConfiguredNode{}, err
	}
	tmpFile, err := os.CreateTemp(s.dataDir, ".heraldmesh.db.setup-*")
	if err != nil {
		return ConfiguredNode{}, fmt.Errorf("crear archivo temporal para base de datos: %w", err)
	}
	tmpDBPath := tmpFile.Name()
	_ = tmpFile.Close()
	_ = os.Remove(tmpDBPath)
	renamed := false
	defer func() {
		if !renamed {
			removeDBWithSidecars(tmpDBPath)
		}
	}()

	stTmp, err := store.Open(store.Options{
		Path:    tmpDBPath,
		Keyring: kr,
		Logger:  s.logger,
		Now:     s.now,
	})
	if err != nil {
		return ConfiguredNode{}, fmt.Errorf("abrir base temporal: %w", err)
	}

	if err := s.runStepHook("save_local"); err != nil {
		_ = stTmp.Close()
		return ConfiguredNode{}, err
	}
	if err := stTmp.SaveLocal(local); err != nil {
		_ = stTmp.Close()
		return ConfiguredNode{}, fmt.Errorf("guardar identidad local: %w", err)
	}

	if err := s.runStepHook("save_records"); err != nil {
		_ = stTmp.Close()
		return ConfiguredNode{}, err
	}
	if err := stTmp.SaveRecords(records); err != nil {
		_ = stTmp.Close()
		return ConfiguredNode{}, fmt.Errorf("guardar registros iniciales: %w", err)
	}

	if err := s.runStepHook("checkpoint_tmp_db"); err != nil {
		_ = stTmp.Close()
		return ConfiguredNode{}, err
	}
	if err := stTmp.Checkpoint(); err != nil {
		_ = stTmp.Close()
		return ConfiguredNode{}, err
	}
	if err := stTmp.Close(); err != nil {
		return ConfiguredNode{}, fmt.Errorf("cerrar base temporal: %w", err)
	}
	_ = os.Remove(tmpDBPath + "-wal")
	_ = os.Remove(tmpDBPath + "-shm")

	if err := s.runStepHook("backup_key"); err != nil {
		return ConfiguredNode{}, err
	}
	if err := backupExistingClusterKey(keyPath, s.now()); err != nil {
		return ConfiguredNode{}, err
	}

	if err := s.runStepHook("save_key"); err != nil {
		return ConfiguredNode{}, err
	}
	if err := kr.SaveFile(keyPath); err != nil {
		return ConfiguredNode{}, fmt.Errorf("guardar cluster.key: %w", err)
	}

	if err := s.runStepHook("rename_db"); err != nil {
		return ConfiguredNode{}, err
	}
	if err := backupExistingDBSidecars(dbPath, s.now()); err != nil {
		return ConfiguredNode{}, err
	}
	if err := os.Rename(tmpDBPath, dbPath); err != nil {
		return ConfiguredNode{}, fmt.Errorf("mover base de datos final: %w", err)
	}
	renamed = true
	if err := syncDir(s.dataDir); err != nil {
		return ConfiguredNode{}, fmt.Errorf("sincronizar directorio de datos: %w", err)
	}

	st, err := store.Open(store.Options{
		Path:    dbPath,
		Keyring: kr,
		Logger:  s.logger,
		Now:     s.now,
	})
	if err != nil {
		return ConfiguredNode{}, fmt.Errorf("abrir base de datos final: %w", err)
	}
	loaded, err := st.LoadRecords()
	if err != nil {
		_ = st.Close()
		return ConfiguredNode{}, fmt.Errorf("cargar registros iniciales: %w", err)
	}
	cfgState := state.New(nodeID, st, loaded, s.now)
	cl, err := cluster.New(cluster.Options{
		NodeID:     nodeID,
		Keyring:    kr,
		KeyPath:    keyPath,
		PrivateKey: priv,
		State:      cfgState,
		Store:      st,
		HTTPClient: s.httpClient,
		Logger:     s.logger,
		Now:        s.now,
		MsgHandler: s.msgHandler,
	})
	if err != nil {
		_ = st.Close()
		return ConfiguredNode{}, err
	}
	// Usar el contexto de ciclo de vida del proceso, no el de la petición HTTP.
	cl.Start(s.lifecycleCtx)

	return ConfiguredNode{
		NodeID:     nodeID,
		Keyring:    kr,
		Store:      st,
		State:      cfgState,
		Cluster:    cl,
		PrivateKey: priv,
	}, nil
}

// Create inicializa un clúster nuevo (sirve también para un solo nodo),
// persiste cluster.key y SQLite, y arranca el clúster sin reiniciar el proceso.
func (s *Service) Create(ctx context.Context, req CreateRequest) (CreateResult, error) {
	if err := s.beginAttempt(req.Code); err != nil {
		return CreateResult{}, err
	}
	success := false
	defer func() { s.finishAttempt(success) }()

	username := strings.TrimSpace(req.Username)
	if username == "" || utf8.RuneCountInString(username) > 64 {
		return CreateResult{}, ErrInvalidUsername
	}
	if err := ValidatePassword(req.Password); err != nil {
		return CreateResult{}, err
	}
	if err := model.ValidateNodeID(req.NodeID); err != nil {
		return CreateResult{}, err
	}
	var nodeURL *string
	if req.URL != nil && strings.TrimSpace(*req.URL) != "" {
		u := strings.TrimSpace(*req.URL)
		if err := model.ValidateNodeURL(u); err != nil {
			return CreateResult{}, err
		}
		nodeURL = &u
	}

	pwHash, err := HashPassword(req.Password)
	if err != nil {
		return CreateResult{}, err
	}
	clusterKey, err := keyring.GenerateClusterKey()
	if err != nil {
		return CreateResult{}, err
	}
	kr, err := keyring.New(1, req.NodeID, clusterKey, nil)
	if err != nil {
		return CreateResult{}, err
	}
	keyContent, err := kr.MarshalJSONBytes()
	if err != nil {
		return CreateResult{}, err
	}

	priv, pub, err := keyring.GenerateNodeKeyPair()
	if err != nil {
		return CreateResult{}, err
	}
	privEnc, err := kr.Encrypt("local", priv)
	if err != nil {
		return CreateResult{}, err
	}

	memState := state.New(req.NodeID, nil, nil, s.now)
	nodeData := model.NodeData{
		URL:       nodeURL,
		PublicKey: base64.StdEncoding.EncodeToString(pub),
		Enabled:   true,
	}
	nodeRec, err := memState.PutLocal(model.KindNode, req.NodeID, nodeData, false)
	if err != nil {
		return CreateResult{}, fmt.Errorf("preparar nodo inicial: %w", err)
	}
	adminID, err := model.GenerateID(model.KindAdmin)
	if err != nil {
		return CreateResult{}, err
	}
	adminRec, err := memState.PutLocal(model.KindAdmin, adminID, model.AdminData{
		Username:     username,
		PasswordHash: pwHash,
	}, false)
	if err != nil {
		return CreateResult{}, fmt.Errorf("preparar administrador inicial: %w", err)
	}

	node, err := s.prepareAndInstall(
		req.NodeID,
		kr,
		priv,
		model.LocalState{
			NodeID:        req.NodeID,
			PrivateKeyEnc: privEnc,
			HistoryDays:   model.DefaultHistoryDays,
		},
		[]model.Record{nodeRec, adminRec},
	)
	if err != nil {
		return CreateResult{}, err
	}

	success = true
	if s.onConfigured != nil {
		s.onConfigured(node)
	}

	return CreateResult{
		NodeID:   req.NodeID,
		Username: username,
		AdminID:  adminID,
		KeyFile: KeyFile{
			Name:    fmt.Sprintf("heraldmesh-%s-cluster.key", req.NodeID),
			Content: string(keyContent),
		},
		Node: node,
	}, nil
}

// Join une un nodo sin configurar a un clúster existente usando un código de invitación (N4, N5, N6).
func (s *Service) Join(ctx context.Context, req JoinRequest) (JoinResult, error) {
	if err := s.beginAttempt(req.Code); err != nil {
		return JoinResult{}, err
	}
	success := false
	defer func() { s.finishAttempt(success) }()

	priv, pub, err := keyring.GenerateNodeKeyPair()
	if err != nil {
		return JoinResult{}, err
	}
	jr, err := cluster.PerformJoin(ctx, s.httpClient, s.now, req.Invite, pub)
	if err != nil {
		return JoinResult{}, err
	}

	kr, err := keyring.New(jr.Epoch, jr.RotatedBy, jr.Key, nil)
	if err != nil {
		return JoinResult{}, err
	}
	privEnc, err := kr.Encrypt("local", priv)
	if err != nil {
		return JoinResult{}, err
	}

	node, err := s.prepareAndInstall(
		jr.NodeID,
		kr,
		priv,
		model.LocalState{
			NodeID:        jr.NodeID,
			PrivateKeyEnc: privEnc,
			HistoryDays:   model.DefaultHistoryDays,
		},
		jr.Records,
	)
	if err != nil {
		return JoinResult{}, err
	}

	success = true
	if s.onConfigured != nil {
		s.onConfigured(node)
	}

	rawNodes := node.State.Snapshot().Nodes()
	nodeIDs := make([]string, 0, len(rawNodes))
	for _, nv := range rawNodes {
		nodeIDs = append(nodeIDs, nv.Record.ID)
	}
	return JoinResult{
		NodeID: jr.NodeID,
		Nodes:  nodeIDs,
		Node:   node,
	}, nil
}
