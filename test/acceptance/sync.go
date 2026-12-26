package main

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	syncVersion       = 1
	syncDomain        = "heraldmesh-sync"
	syncRotateDomain  = "heraldmesh-rotate"
	syncKeyIDPrefix   = "heraldmesh/v1/key-id"
	syncInfoPrefix    = "heraldmesh/v1/sync/"
	syncStorageInfo   = "heraldmesh/v1/storage"
	syncJoinInfo      = "heraldmesh/v1/join"
	syncRotatePrefix  = "heraldmesh/v1/rotate/"
	syncMessagePrefix = "heraldmesh/v1/message"
	invitePrefix      = "hm1_"
)

// ClusterKeyFile representa /data/cluster.key según contratos.md 4.
type ClusterKeyFile struct {
	Format    int     `json:"format"`
	Epoch     int64   `json:"epoch"`
	RotatedBy string  `json:"rotated_by"`
	Key       string  `json:"key"`
	Previous  *string `json:"previous"`
}

// SyncEnvelope representa el sobre JSON de /sync según contratos.md 3.2.
type SyncEnvelope struct {
	V     int    `json:"v"`
	KeyID string `json:"key_id"`
	From  string `json:"from"`
	To    string `json:"to"`
	TS    int64  `json:"ts"`
	ID    string `json:"id"`
	Nonce string `json:"nonce"`
	Data  string `json:"data"`
}

// SyncRequest representa el contenido descifrado de una petición /sync.
type SyncRequest struct {
	Op   string `json:"op"`
	Body any    `json:"body"`
}

// SyncResponse representa el contenido descifrado de una respuesta /sync.
type SyncResponse struct {
	OK    bool            `json:"ok"`
	Body  json.RawMessage `json:"body,omitempty"`
	Error string          `json:"error,omitempty"`
}

// InvitePayload representa el JSON contenido dentro de un código hm1_.
type InvitePayload struct {
	URL     string `json:"u"`
	Inviter string `json:"i"`
	NodeID  string `json:"n"`
	Secret  string `json:"s"`
}

func deriveHKDF(secret []byte, info string) ([]byte, error) {
	key, err := hkdf.Key(sha256.New, secret, nil, info, 32)
	if err != nil {
		return nil, fmt.Errorf("HKDF %q: %w", info, err)
	}
	return key, nil
}

func deriveSyncKey(clusterKey []byte, fromNode string) ([]byte, error) {
	return deriveHKDF(clusterKey, syncInfoPrefix+fromNode)
}

func deriveStorageKey(clusterKey []byte) ([]byte, error) {
	return deriveHKDF(clusterKey, syncStorageInfo)
}

func deriveJoinKey(inviteSecret []byte) ([]byte, error) {
	return deriveHKDF(inviteSecret, syncJoinInfo)
}

func deriveRotateWrapKey(sharedSecret []byte, sender, receiver string, epoch int64) ([]byte, error) {
	info := fmt.Sprintf("%s%s/%s/%d", syncRotatePrefix, sender, receiver, epoch)
	return deriveHKDF(sharedSecret, info)
}

func computeKeyID(clusterKey []byte) string {
	h := sha256.New()
	_, _ = h.Write([]byte(syncKeyIDPrefix))
	_, _ = h.Write(clusterKey)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func computeJoinKeyID(inviteSecret []byte) string {
	sum := sha256.Sum256(inviteSecret)
	return "join:" + hex.EncodeToString(sum[:])[:32]
}

func computeMessageID(tokenID, idempotencyKey string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(syncMessagePrefix))
	_, _ = h.Write([]byte{0x00})
	_, _ = h.Write([]byte(tokenID))
	_, _ = h.Write([]byte{0x00})
	_, _ = h.Write([]byte(idempotencyKey))
	return hex.EncodeToString(h.Sum(nil))[:32]
}

func computeBodyHash(title, message, category string) string {
	ht := sha256.Sum256([]byte(title))
	hm := sha256.Sum256([]byte(message))
	hc := sha256.Sum256([]byte(category))
	h := sha256.New()
	_, _ = h.Write(ht[:])
	_, _ = h.Write(hm[:])
	_, _ = h.Write(hc[:])
	return hex.EncodeToString(h.Sum(nil))
}

func buildSyncAAD(dir, keyID, from, to string, ts int64, id string) []byte {
	return []byte(strings.Join([]string{
		syncDomain,
		strconv.Itoa(syncVersion),
		dir,
		keyID,
		from,
		to,
		strconv.FormatInt(ts, 10),
		id,
	}, "\n"))
}

func buildRotateAAD(sender, receiver string, epoch int64) []byte {
	return []byte(strings.Join([]string{
		syncRotateDomain,
		strconv.Itoa(syncVersion),
		sender,
		receiver,
		strconv.FormatInt(epoch, 10),
	}, "\n"))
}

func sealEnvelope(derivedKey []byte, dir, keyID, from, to string, ts int64, id string, nonce []byte, plaintext []byte) (SyncEnvelope, error) {
	if len(nonce) != 12 {
		return SyncEnvelope{}, fmt.Errorf("nonce debe tener 12 bytes, tiene %d", len(nonce))
	}
	block, err := aes.NewCipher(derivedKey)
	if err != nil {
		return SyncEnvelope{}, fmt.Errorf("AES: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return SyncEnvelope{}, fmt.Errorf("GCM: %w", err)
	}
	aad := buildSyncAAD(dir, keyID, from, to, ts, id)
	ct := gcm.Seal(nil, nonce, plaintext, aad)
	return SyncEnvelope{
		V:     syncVersion,
		KeyID: keyID,
		From:  from,
		To:    to,
		TS:    ts,
		ID:    id,
		Nonce: base64.StdEncoding.EncodeToString(nonce),
		Data:  base64.StdEncoding.EncodeToString(ct),
	}, nil
}

func openEnvelope(derivedKey []byte, dir string, env SyncEnvelope) ([]byte, error) {
	if env.V != syncVersion {
		return nil, fmt.Errorf("versión inesperada: %d", env.V)
	}
	nonce, err := base64.StdEncoding.DecodeString(env.Nonce)
	if err != nil {
		return nil, fmt.Errorf("nonce base64: %w", err)
	}
	ct, err := base64.StdEncoding.DecodeString(env.Data)
	if err != nil {
		return nil, fmt.Errorf("data base64: %w", err)
	}
	block, err := aes.NewCipher(derivedKey)
	if err != nil {
		return nil, fmt.Errorf("AES: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("GCM: %w", err)
	}
	aad := buildSyncAAD(dir, env.KeyID, env.From, env.To, env.TS, env.ID)
	pt, err := gcm.Open(nil, nonce, ct, aad)
	if err != nil {
		return nil, fmt.Errorf("descifrar sobre: %w", err)
	}
	return pt, nil
}

func randomHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func randomBytes(n int) ([]byte, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	return b, nil
}

func makeSyncEnvelope(clusterKey []byte, from, to string, ts time.Time, op string, body any) (SyncEnvelope, error) {
	derived, err := deriveSyncKey(clusterKey, from)
	if err != nil {
		return SyncEnvelope{}, err
	}
	id, err := randomHex(16)
	if err != nil {
		return SyncEnvelope{}, err
	}
	nonce, err := randomBytes(12)
	if err != nil {
		return SyncEnvelope{}, err
	}
	pt, err := json.Marshal(SyncRequest{Op: op, Body: body})
	if err != nil {
		return SyncEnvelope{}, err
	}
	return sealEnvelope(derived, "req", computeKeyID(clusterKey), from, to, ts.UnixMilli(), id, nonce, pt)
}

func encodeInviteCode(p InvitePayload) (string, error) {
	raw, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return invitePrefix + base64.RawURLEncoding.EncodeToString(raw), nil
}

func decodeInviteCode(code string) (InvitePayload, []byte, error) {
	if !strings.HasPrefix(code, invitePrefix) {
		return InvitePayload{}, nil, fmt.Errorf("prefijo de invitación inválido")
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(code, invitePrefix))
	if err != nil {
		return InvitePayload{}, nil, fmt.Errorf("base64url invitación: %w", err)
	}
	var p InvitePayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return InvitePayload{}, nil, fmt.Errorf("JSON invitación: %w", err)
	}
	secret, err := base64.RawURLEncoding.DecodeString(p.Secret)
	if err != nil {
		return InvitePayload{}, nil, fmt.Errorf("secreto invitación: %w", err)
	}
	return p, secret, nil
}

func postSyncEnvelope(httpClient *http.Client, nodeURL string, env SyncEnvelope) (int, http.Header, []byte, error) {
	raw, err := json.Marshal(env)
	if err != nil {
		return 0, nil, nil, err
	}
	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(nodeURL, "/")+"/sync", bytes.NewReader(raw))
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, nil, err
	}
	return resp.StatusCode, resp.Header, body, nil
}

func parseClusterKey(raw []byte) (ClusterKeyFile, []byte, error) {
	var f ClusterKeyFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return ClusterKeyFile{}, nil, fmt.Errorf("parsear cluster.key: %w", err)
	}
	k, err := base64.StdEncoding.DecodeString(f.Key)
	if err != nil {
		return ClusterKeyFile{}, nil, fmt.Errorf("decodificar clave de cluster.key: %w", err)
	}
	return f, k, nil
}
