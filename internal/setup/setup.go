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
	"path/filepath"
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

	// Semáforo global para limitar Argon2id a 2 cálculos simultáneos (P2).
	argon2Sem = make(chan struct{}, 2)

	// Hash ficticio precalculado para igualar tiempos ante usuarios inexistentes (P5).
	dummyHashOnce sync.Once
	dummyHash     string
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
// respetando el máximo de 2 cálculos concurrentes (P2).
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
	dummyHashOnce.Do(func() {
		h, err := HashPassword("heraldmesh-dummy-password-value")
		if err == nil {
			dummyHash = h
		}
	})
	if dummyHash != "" {
		_, _ = VerifyPassword(password, dummyHash)
	}
}

func computeArgon2id(password, salt []byte, timeCost, memory uint32, threads uint8, keyLen uint32) []byte {
	argon2Sem <- struct{}{}
	defer func() { <-argon2Sem }()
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
	DataDir      string
	Logger       *slog.Logger
	Now          func() time.Time
	HTTPClient   *http.Client
	MsgHandler   cluster.MessageHandler
	Configured   bool
	OnConfigured func(ConfiguredNode)
}

// Service gestiona el código inicial (P1) y los flujos de creación y unión.
type Service struct {
	dataDir      string
	logger       *slog.Logger
	now          func() time.Time
	httpClient   *http.Client
	msgHandler   cluster.MessageHandler
	onConfigured func(ConfiguredNode)

	mu         sync.Mutex
	configured bool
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
		httpClient = &http.Client{}
	}
	s := &Service{
		dataDir:      opts.DataDir,
		logger:       logger,
		now:          nowFn,
		httpClient:   httpClient,
		msgHandler:   opts.MsgHandler,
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

// Create inicializa un clúster nuevo (sirve también para un solo nodo),
// persiste cluster.key y SQLite, y arranca el clúster sin reiniciar el proceso.
func (s *Service) Create(ctx context.Context, req CreateRequest) (CreateResult, error) {
	s.mu.Lock()
	if s.configured {
		s.mu.Unlock()
		return CreateResult{}, ErrAlreadyConfigured
	}
	s.mu.Unlock()

	if !s.ValidateCode(req.Code) {
		return CreateResult{}, ErrInvalidSetupCode
	}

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
	keyPath := filepath.Join(s.dataDir, keyring.FileName)
	if err := kr.SaveFile(keyPath); err != nil {
		return CreateResult{}, fmt.Errorf("guardar cluster.key: %w", err)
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

	dbPath := filepath.Join(s.dataDir, store.DBFileName)
	st, err := store.Open(store.Options{
		Path:    dbPath,
		Keyring: kr,
		Logger:  s.logger,
		Now:     s.now,
	})
	if err != nil {
		return CreateResult{}, fmt.Errorf("abrir base de datos inicial: %w", err)
	}
	if err := st.SaveLocal(model.LocalState{
		NodeID:        req.NodeID,
		PrivateKeyEnc: privEnc,
		HistoryDays:   model.DefaultHistoryDays,
	}); err != nil {
		_ = st.Close()
		return CreateResult{}, fmt.Errorf("guardar identidad local: %w", err)
	}

	cfgState := state.New(req.NodeID, st, nil, s.now)
	nodeData := model.NodeData{
		URL:       nodeURL,
		PublicKey: base64.StdEncoding.EncodeToString(pub),
		Enabled:   true,
	}
	if _, err := cfgState.PutLocal(model.KindNode, req.NodeID, nodeData, false); err != nil {
		_ = st.Close()
		return CreateResult{}, fmt.Errorf("guardar nodo inicial: %w", err)
	}

	adminID, err := model.GenerateID(model.KindAdmin)
	if err != nil {
		_ = st.Close()
		return CreateResult{}, err
	}
	if _, err := cfgState.PutLocal(model.KindAdmin, adminID, model.AdminData{
		Username:     username,
		PasswordHash: pwHash,
	}, false); err != nil {
		_ = st.Close()
		return CreateResult{}, fmt.Errorf("guardar administrador inicial: %w", err)
	}

	cl, err := cluster.New(cluster.Options{
		NodeID:     req.NodeID,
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
		return CreateResult{}, err
	}
	cl.Start(ctx)

	node := ConfiguredNode{
		NodeID:     req.NodeID,
		Keyring:    kr,
		Store:      st,
		State:      cfgState,
		Cluster:    cl,
		PrivateKey: priv,
	}

	s.mu.Lock()
	s.configured = true
	s.code = ""
	s.attempts = 0
	s.mu.Unlock()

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
	s.mu.Lock()
	if s.configured {
		s.mu.Unlock()
		return JoinResult{}, ErrAlreadyConfigured
	}
	s.mu.Unlock()

	if !s.ValidateCode(req.Code) {
		return JoinResult{}, ErrInvalidSetupCode
	}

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
	keyPath := filepath.Join(s.dataDir, keyring.FileName)
	if err := kr.SaveFile(keyPath); err != nil {
		return JoinResult{}, fmt.Errorf("guardar cluster.key tras unión: %w", err)
	}
	privEnc, err := kr.Encrypt("local", priv)
	if err != nil {
		return JoinResult{}, err
	}

	dbPath := filepath.Join(s.dataDir, store.DBFileName)
	st, err := store.Open(store.Options{
		Path:    dbPath,
		Keyring: kr,
		Logger:  s.logger,
		Now:     s.now,
	})
	if err != nil {
		return JoinResult{}, fmt.Errorf("abrir base de datos tras unión: %w", err)
	}
	if err := st.SaveLocal(model.LocalState{
		NodeID:        jr.NodeID,
		PrivateKeyEnc: privEnc,
		HistoryDays:   model.DefaultHistoryDays,
	}); err != nil {
		_ = st.Close()
		return JoinResult{}, fmt.Errorf("guardar identidad local tras unión: %w", err)
	}
	if err := st.SaveRecords(jr.Records); err != nil {
		_ = st.Close()
		return JoinResult{}, fmt.Errorf("guardar configuración inicial tras unión: %w", err)
	}

	cfgState := state.New(jr.NodeID, st, jr.Records, s.now)
	cl, err := cluster.New(cluster.Options{
		NodeID:     jr.NodeID,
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
		return JoinResult{}, err
	}
	// N6: Start dispara config_digest de inmediato.
	cl.Start(ctx)

	node := ConfiguredNode{
		NodeID:     jr.NodeID,
		Keyring:    kr,
		Store:      st,
		State:      cfgState,
		Cluster:    cl,
		PrivateKey: priv,
	}

	s.mu.Lock()
	s.configured = true
	s.code = ""
	s.attempts = 0
	s.mu.Unlock()

	if s.onConfigured != nil {
		s.onConfigured(node)
	}

	rawNodes := cfgState.Snapshot().Nodes()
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
