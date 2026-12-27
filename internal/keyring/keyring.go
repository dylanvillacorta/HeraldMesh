package keyring

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// KeySize es el tamaño en bytes de la clave maestra del clúster (AES-256).
	KeySize = 32
	// FileFormat es la versión de formato del archivo cluster.key (contratos.md 4).
	FileFormat = 1
	// FileName es el nombre estándar del archivo de claves en /data.
	FileName = "cluster.key"
)

var (
	// ErrUnknownKeyID indica que el texto cifrado usa un key_id que no corresponde
	// ni a la clave actual ni a la anterior.
	ErrUnknownKeyID = errors.New("key_id desconocido en el llavero")
	// ErrInvalidCiphertext indica que el formato o la autenticación fallaron.
	ErrInvalidCiphertext = errors.New("texto cifrado inválido o alterado")
	// ErrInvalidKeyFile indica que el archivo cluster.key está corrupto o es inválido.
	ErrInvalidKeyFile = errors.New("archivo cluster.key inválido")
)

// KeyFile es la representación JSON de /data/cluster.key (contratos.md 4).
type KeyFile struct {
	Format            int     `json:"format"`
	Epoch             uint64  `json:"epoch"`
	RotatedBy         string  `json:"rotated_by"`
	Key               string  `json:"key"`
	Previous          *string `json:"previous"`
	PreviousAdoptedAt *string `json:"previous_adopted_at,omitempty"`
}

const keyTimeFormat = "2006-01-02T15:04:05.000Z"

// Keyring mantiene la clave actual y opcionalmente la anterior del clúster,
// junto con sus key_id derivados y sus claves de almacenamiento.
type Keyring struct {
	mu                sync.RWMutex
	epoch             uint64
	rotatedBy         string
	current           []byte
	currentID         string
	currentStorage    []byte
	previous          []byte
	previousID        string
	prevStorage       []byte
	previousAdoptedAt time.Time
}

// GenerateClusterKey genera una clave aleatoria de 32 bytes.
func GenerateClusterKey() ([]byte, error) {
	k := make([]byte, KeySize)
	if _, err := rand.Read(k); err != nil {
		return nil, fmt.Errorf("generar clave del clúster: %w", err)
	}
	return k, nil
}

// KeyID calcula el identificador público de una clave de clúster según
// contratos.md 3.1: primeros 16 hex de SHA-256("heraldmesh/v1/key-id" || K).
func KeyID(clusterKey []byte) string {
	h := sha256.New()
	h.Write([]byte("heraldmesh/v1/key-id"))
	h.Write(clusterKey)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// JoinKeyID calcula el identificador de clave usado en el sobre join:
// "join:" + primeros 32 hex de SHA-256(secreto).
func JoinKeyID(inviteSecret []byte) string {
	sum := sha256.Sum256(inviteSecret)
	return "join:" + hex.EncodeToString(sum[:])[:32]
}

func deriveHKDF(secret []byte, info string) ([]byte, error) {
	out, err := hkdf.Key(sha256.New, secret, nil, info, KeySize)
	if err != nil {
		return nil, fmt.Errorf("derivar clave HKDF (%s): %w", info, err)
	}
	return out, nil
}

// DeriveSyncKey deriva la clave de /sync para un nodo emisor (contratos.md 3.1).
func DeriveSyncKey(clusterKey []byte, senderNodeID string) ([]byte, error) {
	if len(clusterKey) != KeySize {
		return nil, fmt.Errorf("clave del clúster inválida: se esperaban %d bytes", KeySize)
	}
	return deriveHKDF(clusterKey, "heraldmesh/v1/sync/"+senderNodeID)
}

// DeriveStorageKey deriva la clave usada para cifrar SQLite (contratos.md 3.1).
func DeriveStorageKey(clusterKey []byte) ([]byte, error) {
	if len(clusterKey) != KeySize {
		return nil, fmt.Errorf("clave del clúster inválida: se esperaban %d bytes", KeySize)
	}
	return deriveHKDF(clusterKey, "heraldmesh/v1/storage")
}

// DeriveJoinKey deriva la clave de cifrado para el intercambio join (contratos.md 3.1).
func DeriveJoinKey(inviteSecret []byte) ([]byte, error) {
	if len(inviteSecret) != KeySize {
		return nil, fmt.Errorf("secreto de invitación inválido: se esperaban %d bytes", KeySize)
	}
	return deriveHKDF(inviteSecret, "heraldmesh/v1/join")
}

// DeriveRotateKey deriva la clave del envoltorio de key_rotate a partir del
// secreto compartido X25519 (contratos.md 3.1).
func DeriveRotateKey(sharedSecret []byte, fromNode, toNode string, epoch uint64) ([]byte, error) {
	if len(sharedSecret) != KeySize {
		return nil, fmt.Errorf("secreto compartido inválido: se esperaban %d bytes", KeySize)
	}
	info := fmt.Sprintf("heraldmesh/v1/rotate/%s/%s/%d", fromNode, toNode, epoch)
	return deriveHKDF(sharedSecret, info)
}

func decodeStrictBase64(s string) ([]byte, error) {
	if strings.ContainsAny(s, " \t\r\n") {
		return nil, errors.New("base64 contiene espacios o saltos de línea")
	}
	return base64.StdEncoding.Strict().DecodeString(s)
}

// New crea un Keyring en memoria con la clave actual y una clave anterior opcional.
func New(epoch uint64, rotatedBy string, current, previous []byte) (*Keyring, error) {
	if len(current) != KeySize {
		return nil, fmt.Errorf("clave actual inválida: se esperaban %d bytes", KeySize)
	}
	curCopy := append([]byte(nil), current...)
	curStorage, err := DeriveStorageKey(curCopy)
	if err != nil {
		return nil, err
	}
	kr := &Keyring{
		epoch:          epoch,
		rotatedBy:      rotatedBy,
		current:        curCopy,
		currentID:      KeyID(curCopy),
		currentStorage: curStorage,
	}
	if len(previous) > 0 {
		if len(previous) != KeySize {
			return nil, fmt.Errorf("clave anterior inválida: se esperaban %d bytes", KeySize)
		}
		prevCopy := append([]byte(nil), previous...)
		prevStorage, err := DeriveStorageKey(prevCopy)
		if err != nil {
			return nil, err
		}
		kr.previous = prevCopy
		kr.previousID = KeyID(prevCopy)
		kr.prevStorage = prevStorage
	}
	return kr, nil
}

// Epoch devuelve la época actual (C2).
func (kr *Keyring) Epoch() uint64 {
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	return kr.epoch
}

// RotatedBy devuelve el nodo que generó la época actual.
func (kr *Keyring) RotatedBy() string {
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	return kr.rotatedBy
}

// CurrentKeyID devuelve el key_id de la clave actual (C2).
func (kr *Keyring) CurrentKeyID() string {
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	return kr.currentID
}

// PreviousKeyID devuelve el key_id de la clave anterior o vacío si no hay.
func (kr *Keyring) PreviousKeyID() string {
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	return kr.previousID
}

// HasPrevious indica si el llavero conserva una clave anterior.
func (kr *Keyring) HasPrevious() bool {
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	return len(kr.previous) > 0
}

// CurrentKey devuelve una copia de la clave actual (32 bytes).
func (kr *Keyring) CurrentKey() []byte {
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	return append([]byte(nil), kr.current...)
}

// Snapshot devuelve de forma atómica (época, nodo que rota, clave actual)
// para evitar mezclar valores durante una rotación concurrente (N5).
func (kr *Keyring) Snapshot() (epoch uint64, rotatedBy string, key []byte) {
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	return kr.epoch, kr.rotatedBy, append([]byte(nil), kr.current...)
}

// PreviousAdoptedAt devuelve la hora UTC en que se adoptó la clave actual y la
// anterior pasó a serlo (cero si no se registró o no hay clave anterior) (N14).
func (kr *Keyring) PreviousAdoptedAt() time.Time {
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	return kr.previousAdoptedAt
}

// SetPreviousAdoptedAt fija la hora de adopción de la clave anterior si existe (N14).
func (kr *Keyring) SetPreviousAdoptedAt(t time.Time) {
	kr.mu.Lock()
	defer kr.mu.Unlock()
	if len(kr.previous) > 0 {
		kr.previousAdoptedAt = t.UTC()
	}
}

// PreviousKey devuelve una copia de la clave anterior o nil si no existe.
func (kr *Keyring) PreviousKey() []byte {
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	if len(kr.previous) == 0 {
		return nil
	}
	return append([]byte(nil), kr.previous...)
}

// CurrentSyncKey devuelve el key_id y la clave /sync derivada para senderNodeID.
func (kr *Keyring) CurrentSyncKey(senderNodeID string) (string, []byte, error) {
	kr.mu.RLock()
	id := kr.currentID
	k := append([]byte(nil), kr.current...)
	kr.mu.RUnlock()
	sk, err := DeriveSyncKey(k, senderNodeID)
	if err != nil {
		return "", nil, err
	}
	return id, sk, nil
}

// PreviousSyncKey devuelve el key_id y la clave /sync derivada de la clave
// anterior para senderNodeID, o ok=false si no hay clave anterior.
func (kr *Keyring) PreviousSyncKey(senderNodeID string) (keyID string, key []byte, ok bool, err error) {
	kr.mu.RLock()
	if len(kr.previous) == 0 {
		kr.mu.RUnlock()
		return "", nil, false, nil
	}
	id := kr.previousID
	k := append([]byte(nil), kr.previous...)
	kr.mu.RUnlock()
	sk, err := DeriveSyncKey(k, senderNodeID)
	if err != nil {
		return "", nil, false, err
	}
	return id, sk, true, nil
}

// SyncKeyForNode obtiene la clave /sync de senderNodeID asociada a keyID
// (clave actual o anterior). Devuelve ErrUnknownKeyID si no coincide.
func (kr *Keyring) SyncKeyForNode(keyID, senderNodeID string) (key []byte, isPrevious bool, err error) {
	kr.mu.RLock()
	var raw []byte
	switch {
	case keyID == kr.currentID:
		raw = append([]byte(nil), kr.current...)
	case kr.previousID != "" && keyID == kr.previousID:
		raw = append([]byte(nil), kr.previous...)
		isPrevious = true
	default:
		kr.mu.RUnlock()
		return nil, false, ErrUnknownKeyID
	}
	kr.mu.RUnlock()

	sk, err := DeriveSyncKey(raw, senderNodeID)
	if err != nil {
		return nil, false, err
	}
	return sk, isPrevious, nil
}

// CompareRotation compara dos pares (época, nodo que rota) según N12.
// Devuelve > 0 si (aEpoch, aNode) > (bEpoch, bNode), < 0 si es menor, 0 si igual.
func CompareRotation(aEpoch uint64, aNode string, bEpoch uint64, bNode string) int {
	if aEpoch > bEpoch {
		return 1
	}
	if aEpoch < bEpoch {
		return -1
	}
	return strings.Compare(aNode, bNode)
}

// CanAdoptRotation indica si una rotación con (epoch, rotatedBy) debe adoptarse
// respecto al estado actual del llavero (N12).
func (kr *Keyring) CanAdoptRotation(epoch uint64, rotatedBy string) bool {
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	return CompareRotation(epoch, rotatedBy, kr.epoch, kr.rotatedBy) > 0
}

// Rotate adopta una nueva clave si (epoch, rotatedBy) es mayor que la actual (N12).
// La clave actual pasa a ser la anterior.
func (kr *Keyring) Rotate(epoch uint64, rotatedBy string, newKey []byte) (bool, error) {
	return kr.RotateAt(epoch, rotatedBy, newKey, time.Now().UTC())
}

// RotateAt adopta una nueva clave registrando adoptedAt como inicio de la
// ventana de conservación de la clave anterior (N12, N14).
func (kr *Keyring) RotateAt(epoch uint64, rotatedBy string, newKey []byte, adoptedAt time.Time) (bool, error) {
	if len(newKey) != KeySize {
		return false, fmt.Errorf("clave nueva inválida: se esperaban %d bytes", KeySize)
	}
	curStorage, err := DeriveStorageKey(newKey)
	if err != nil {
		return false, err
	}

	kr.mu.Lock()
	defer kr.mu.Unlock()
	if CompareRotation(epoch, rotatedBy, kr.epoch, kr.rotatedBy) <= 0 {
		return false, nil
	}
	kr.previous = kr.current
	kr.previousID = kr.currentID
	kr.prevStorage = kr.currentStorage
	kr.previousAdoptedAt = adoptedAt.UTC()
	kr.current = append([]byte(nil), newKey...)
	kr.currentID = KeyID(kr.current)
	kr.currentStorage = curStorage
	kr.epoch = epoch
	kr.rotatedBy = rotatedBy
	return true, nil
}

// ForceRotateAt adopta incondicionalmente una clave (para readmisión N8, donde
// la época del clúster puede ser menor o igual a la época local obsoleta).
func (kr *Keyring) ForceRotateAt(epoch uint64, rotatedBy string, newKey []byte, adoptedAt time.Time) error {
	if len(newKey) != KeySize {
		return fmt.Errorf("clave nueva inválida: se esperaban %d bytes", KeySize)
	}
	curStorage, err := DeriveStorageKey(newKey)
	if err != nil {
		return err
	}
	newID := KeyID(newKey)

	kr.mu.Lock()
	defer kr.mu.Unlock()
	if newID != kr.currentID {
		kr.previous = kr.current
		kr.previousID = kr.currentID
		kr.prevStorage = kr.currentStorage
		kr.previousAdoptedAt = adoptedAt.UTC()
	}
	kr.current = append([]byte(nil), newKey...)
	kr.currentID = newID
	kr.currentStorage = curStorage
	kr.epoch = epoch
	kr.rotatedBy = rotatedBy
	return nil
}

// ClearPrevious elimina la clave anterior tras completar el recifrado y la ventana N14.
func (kr *Keyring) ClearPrevious() {
	kr.mu.Lock()
	defer kr.mu.Unlock()
	kr.previous = nil
	kr.previousID = ""
	kr.prevStorage = nil
	kr.previousAdoptedAt = time.Time{}
}

// MarshalJSONBytes devuelve el contenido JSON exacto de cluster.key (contratos.md 4).
func (kr *Keyring) MarshalJSONBytes() ([]byte, error) {
	kr.mu.RLock()
	defer kr.mu.RUnlock()
	kf := KeyFile{
		Format:    FileFormat,
		Epoch:     kr.epoch,
		RotatedBy: kr.rotatedBy,
		Key:       base64.StdEncoding.EncodeToString(kr.current),
	}
	if len(kr.previous) > 0 {
		prev := base64.StdEncoding.EncodeToString(kr.previous)
		kf.Previous = &prev
		if !kr.previousAdoptedAt.IsZero() {
			ts := kr.previousAdoptedAt.UTC().Format(keyTimeFormat)
			kf.PreviousAdoptedAt = &ts
		}
	}
	b, err := json.Marshal(kf)
	if err != nil {
		return nil, fmt.Errorf("serializar cluster.key: %w", err)
	}
	return b, nil
}

// SaveFile escribe cluster.key de forma atómica con permisos 0600 (C1):
// archivo temporal en el mismo directorio, fsync y renombrado.
func (kr *Keyring) SaveFile(path string) error {
	data, err := kr.MarshalJSONBytes()
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("crear directorio para cluster.key: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".cluster.key.tmp-*")
	if err != nil {
		return fmt.Errorf("crear archivo temporal para cluster.key: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("ajustar permisos 0600 en cluster.key: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("escribir cluster.key temporal: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("fsync en cluster.key temporal: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("cerrar cluster.key temporal: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("renombrar cluster.key: %w", err)
	}
	cleanup = false
	// En sistemas POSIX sincronizar el directorio padre garantiza que el rename sobreviva a un corte (C1).
	if runtime.GOOS != "windows" {
		if df, err := os.Open(dir); err == nil {
			syncErr := df.Sync()
			_ = df.Close()
			if syncErr != nil {
				return fmt.Errorf("fsync del directorio de cluster.key: %w", syncErr)
			}
		}
	}
	return nil
}

// LoadFile lee y valida cluster.key desde path.
func LoadFile(path string) (*Keyring, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("leer cluster.key: %w", err)
	}
	var kf KeyFile
	if err := json.Unmarshal(raw, &kf); err != nil {
		return nil, fmt.Errorf("%w: JSON inválido: %v", ErrInvalidKeyFile, err)
	}
	if kf.Format != FileFormat {
		return nil, fmt.Errorf("%w: formato no soportado %d", ErrInvalidKeyFile, kf.Format)
	}
	cur, err := decodeStrictBase64(kf.Key)
	if err != nil || len(cur) != KeySize {
		return nil, fmt.Errorf("%w: clave actual inválida", ErrInvalidKeyFile)
	}
	var prev []byte
	if kf.Previous != nil {
		if *kf.Previous == "" {
			return nil, fmt.Errorf("%w: clave anterior vacía (use null si no existe)", ErrInvalidKeyFile)
		}
		prev, err = decodeStrictBase64(*kf.Previous)
		if err != nil || len(prev) != KeySize {
			return nil, fmt.Errorf("%w: clave anterior inválida", ErrInvalidKeyFile)
		}
	}
	kr, err := New(kf.Epoch, kf.RotatedBy, cur, prev)
	if err != nil {
		return nil, err
	}
	if len(prev) > 0 && kf.PreviousAdoptedAt != nil && *kf.PreviousAdoptedAt != "" {
		if t, parseErr := time.Parse(time.RFC3339Nano, *kf.PreviousAdoptedAt); parseErr == nil {
			kr.previousAdoptedAt = t.UTC()
		}
	}
	return kr, nil
}

func storageAAD(keyID, recordID string) []byte {
	return []byte("heraldmesh-storage\n1\n" + keyID + "\n" + recordID)
}

// Encrypt cifra plaintext con la clave de almacenamiento actual y autentica
// recordID como dato asociado (C7). Formato: "<key_id>:<base64(nonce||ciphertext)>".
func (kr *Keyring) Encrypt(recordID string, plaintext []byte) (string, error) {
	kr.mu.RLock()
	keyID := kr.currentID
	key := append([]byte(nil), kr.currentStorage...)
	kr.mu.RUnlock()

	return sealAESGCM(key, storageAAD(keyID, recordID), plaintext, keyID+":")
}

// Decrypt descifra un valor producido por Encrypt usando la clave actual o la
// anterior según el key_id incluido (C7, N14).
func (kr *Keyring) Decrypt(recordID, encoded string) ([]byte, error) {
	sep := strings.IndexByte(encoded, ':')
	if sep <= 0 || sep == len(encoded)-1 {
		return nil, ErrInvalidCiphertext
	}
	keyID := encoded[:sep]
	payloadB64 := encoded[sep+1:]

	kr.mu.RLock()
	var key []byte
	switch {
	case keyID == kr.currentID:
		key = append([]byte(nil), kr.currentStorage...)
	case kr.previousID != "" && keyID == kr.previousID:
		key = append([]byte(nil), kr.prevStorage...)
	default:
		kr.mu.RUnlock()
		return nil, ErrUnknownKeyID
	}
	kr.mu.RUnlock()

	raw, err := decodeStrictBase64(payloadB64)
	if err != nil {
		return nil, ErrInvalidCiphertext
	}
	return openAESGCM(key, storageAAD(keyID, recordID), raw)
}

// NeedsReencrypt indica si encoded no está cifrado con la clave actual (N14).
func (kr *Keyring) NeedsReencrypt(encoded string) bool {
	if encoded == "" {
		return false
	}
	kr.mu.RLock()
	prefix := kr.currentID + ":"
	kr.mu.RUnlock()
	return !strings.HasPrefix(encoded, prefix)
}

func sealAESGCM(key, aad, plaintext []byte, prefix string) (string, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("crear AES: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("crear GCM: %w", err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("generar nonce: %w", err)
	}
	sealed := gcm.Seal(nonce, nonce, plaintext, aad)
	return prefix + base64.StdEncoding.EncodeToString(sealed), nil
}

func openAESGCM(key, aad, nonceAndCipher []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("crear AES: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("crear GCM: %w", err)
	}
	ns := gcm.NonceSize()
	if len(nonceAndCipher) < ns {
		return nil, ErrInvalidCiphertext
	}
	plaintext, err := gcm.Open(nil, nonceAndCipher[:ns], nonceAndCipher[ns:], aad)
	if err != nil {
		return nil, ErrInvalidCiphertext
	}
	return plaintext, nil
}

// GenerateNodeKeyPair genera un par de claves X25519 para identidad del nodo (C8).
func GenerateNodeKeyPair() (priv, pub []byte, err error) {
	curve := ecdh.X25519()
	sk, err := curve.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generar par X25519: %w", err)
	}
	return sk.Bytes(), sk.PublicKey().Bytes(), nil
}

func rotateAAD(fromNode, toNode string, epoch uint64) []byte {
	return []byte("heraldmesh-rotate\n1\n" + fromNode + "\n" + toNode + "\n" + strconv.FormatUint(epoch, 10))
}

func sharedRotateKey(privBytes, pubBytes []byte, fromNode, toNode string, epoch uint64) ([]byte, error) {
	curve := ecdh.X25519()
	sk, err := curve.NewPrivateKey(privBytes)
	if err != nil {
		return nil, fmt.Errorf("clave privada X25519 inválida: %w", err)
	}
	pk, err := curve.NewPublicKey(pubBytes)
	if err != nil {
		return nil, fmt.Errorf("clave pública X25519 inválida: %w", err)
	}
	shared, err := sk.ECDH(pk)
	if err != nil {
		return nil, fmt.Errorf("acuerdo X25519: %w", err)
	}
	return DeriveRotateKey(shared, fromNode, toNode, epoch)
}

// WrapClusterKey envuelve una nueva clave del clúster para receiverPub usando
// el secreto compartido X25519 y AES-256-GCM (N10, contratos.md 3.3).
func WrapClusterKey(senderPriv, receiverPub []byte, fromNode, toNode string, epoch uint64, newKey []byte) (nonceB64, dataB64 string, err error) {
	if len(newKey) != KeySize {
		return "", "", fmt.Errorf("clave a envolver inválida: se esperaban %d bytes", KeySize)
	}
	wrapKey, err := sharedRotateKey(senderPriv, receiverPub, fromNode, toNode, epoch)
	if err != nil {
		return "", "", err
	}
	block, err := aes.NewCipher(wrapKey)
	if err != nil {
		return "", "", fmt.Errorf("crear AES de envoltorio: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", "", fmt.Errorf("crear GCM de envoltorio: %w", err)
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", "", fmt.Errorf("generar nonce de envoltorio: %w", err)
	}
	ct := gcm.Seal(nil, nonce, newKey, rotateAAD(fromNode, toNode, epoch))
	return base64.StdEncoding.EncodeToString(nonce), base64.StdEncoding.EncodeToString(ct), nil
}

// UnwrapClusterKey desenvuelve una clave recibida en key_rotate (N10, contratos.md 3.3).
func UnwrapClusterKey(receiverPriv, senderPub []byte, fromNode, toNode string, epoch uint64, nonceB64, dataB64 string) ([]byte, error) {
	nonce, err := decodeStrictBase64(nonceB64)
	if err != nil {
		return nil, ErrInvalidCiphertext
	}
	ct, err := decodeStrictBase64(dataB64)
	if err != nil {
		return nil, ErrInvalidCiphertext
	}
	wrapKey, err := sharedRotateKey(receiverPriv, senderPub, fromNode, toNode, epoch)
	if err != nil {
		return nil, err
	}
	combined := bytes.Join([][]byte{nonce, ct}, nil)
	key, err := openAESGCM(wrapKey, rotateAAD(fromNode, toNode, epoch), combined)
	if err != nil {
		return nil, err
	}
	if len(key) != KeySize {
		return nil, ErrInvalidCiphertext
	}
	return key, nil
}
