package main

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

type syncVectors struct {
	ClusterKeyHex     string        `json:"cluster_key_hex"`
	KeyID             string        `json:"key_id"`
	SyncKeyN1Hex      string        `json:"sync_key_n1_hex"`
	SyncKeyN2Hex      string        `json:"sync_key_n2_hex"`
	StorageKeyHex     string        `json:"storage_key_hex"`
	InviteSecretHex   string        `json:"invite_secret_hex"`
	JoinKeyHex        string        `json:"join_key_hex"`
	JoinKeyID         string        `json:"join_key_id"`
	InviteCode        string        `json:"invite_code"`
	InvitePayload     InvitePayload `json:"invite_payload"`
	MessageID         string        `json:"message_id"`
	MessageTokenID    string        `json:"message_token_id"`
	MessageIdempKey   string        `json:"message_idempotency_key"`
	BodyHash          string        `json:"body_hash"`
	BodyTitle         string        `json:"body_title"`
	BodyMessage       string        `json:"body_message"`
	BodyCategory      string        `json:"body_category"`
	RotateSharedHex   string        `json:"rotate_shared_hex"`
	RotateSender      string        `json:"rotate_sender"`
	RotateReceiver    string        `json:"rotate_receiver"`
	RotateEpoch       int64         `json:"rotate_epoch"`
	RotateWrapKeyHex  string        `json:"rotate_wrap_key_hex"`
	RotateAAD         string        `json:"rotate_aad"`
	RequestPlaintext  string        `json:"request_plaintext"`
	RequestNonceHex   string        `json:"request_nonce_hex"`
	RequestAAD        string        `json:"request_aad"`
	RequestEnvelope   SyncEnvelope  `json:"request_envelope"`
	ResponsePlaintext string        `json:"response_plaintext"`
	ResponseNonceHex  string        `json:"response_nonce_hex"`
	ResponseAAD       string        `json:"response_aad"`
	ResponseEnvelope  SyncEnvelope  `json:"response_envelope"`
}

func TestSyncVectors(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "sync-vectors.json"))
	if err != nil {
		t.Fatalf("leer sync-vectors.json: %v", err)
	}
	var v syncVectors
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("parsear sync-vectors.json: %v", err)
	}

	clusterKey, err := hex.DecodeString(v.ClusterKeyHex)
	if err != nil {
		t.Fatalf("cluster_key_hex: %v", err)
	}
	if got := computeKeyID(clusterKey); got != v.KeyID {
		t.Fatalf("key_id: obtuvo %s, esperaba %s", got, v.KeyID)
	}

	kN1, err := deriveSyncKey(clusterKey, "n1")
	if err != nil {
		t.Fatalf("deriveSyncKey n1: %v", err)
	}
	if got := hex.EncodeToString(kN1); got != v.SyncKeyN1Hex {
		t.Fatalf("sync_key_n1_hex: obtuvo %s, esperaba %s", got, v.SyncKeyN1Hex)
	}

	kN2, err := deriveSyncKey(clusterKey, "n2")
	if err != nil {
		t.Fatalf("deriveSyncKey n2: %v", err)
	}
	if got := hex.EncodeToString(kN2); got != v.SyncKeyN2Hex {
		t.Fatalf("sync_key_n2_hex: obtuvo %s, esperaba %s", got, v.SyncKeyN2Hex)
	}

	kStorage, err := deriveStorageKey(clusterKey)
	if err != nil {
		t.Fatalf("deriveStorageKey: %v", err)
	}
	if got := hex.EncodeToString(kStorage); got != v.StorageKeyHex {
		t.Fatalf("storage_key_hex: obtuvo %s, esperaba %s", got, v.StorageKeyHex)
	}

	invSecret, err := hex.DecodeString(v.InviteSecretHex)
	if err != nil {
		t.Fatalf("invite_secret_hex: %v", err)
	}
	kJoin, err := deriveJoinKey(invSecret)
	if err != nil {
		t.Fatalf("deriveJoinKey: %v", err)
	}
	if got := hex.EncodeToString(kJoin); got != v.JoinKeyHex {
		t.Fatalf("join_key_hex: obtuvo %s, esperaba %s", got, v.JoinKeyHex)
	}
	if got := computeJoinKeyID(invSecret); got != v.JoinKeyID {
		t.Fatalf("join_key_id: obtuvo %s, esperaba %s", got, v.JoinKeyID)
	}

	decodedPayload, decodedSecret, err := decodeInviteCode(v.InviteCode)
	if err != nil {
		t.Fatalf("decodeInviteCode: %v", err)
	}
	if decodedPayload != v.InvitePayload || !bytes.Equal(decodedSecret, invSecret) {
		t.Fatalf("invite_code decodificado distinto: %+v", decodedPayload)
	}
	if got, err := encodeInviteCode(v.InvitePayload); err != nil || got != v.InviteCode {
		t.Fatalf("encodeInviteCode: obtuvo %q (err=%v), esperaba %q", got, err, v.InviteCode)
	}

	if got := computeMessageID(v.MessageTokenID, v.MessageIdempKey); got != v.MessageID {
		t.Fatalf("message_id: obtuvo %s, esperaba %s", got, v.MessageID)
	}
	if got := computeBodyHash(v.BodyTitle, v.BodyMessage, v.BodyCategory); got != v.BodyHash {
		t.Fatalf("body_hash: obtuvo %s, esperaba %s", got, v.BodyHash)
	}

	shared, _ := hex.DecodeString(v.RotateSharedHex)
	rotKey, err := deriveRotateWrapKey(shared, v.RotateSender, v.RotateReceiver, v.RotateEpoch)
	if err != nil {
		t.Fatalf("deriveRotateWrapKey: %v", err)
	}
	if got := hex.EncodeToString(rotKey); got != v.RotateWrapKeyHex {
		t.Fatalf("rotate_wrap_key_hex: obtuvo %s, esperaba %s", got, v.RotateWrapKeyHex)
	}
	if got := string(buildRotateAAD(v.RotateSender, v.RotateReceiver, v.RotateEpoch)); got != v.RotateAAD {
		t.Fatalf("rotate_aad: obtuvo %q, esperaba %q", got, v.RotateAAD)
	}

	// Cifrar y descifrar sobre de petición
	reqNonce, _ := hex.DecodeString(v.RequestNonceHex)
	gotReqAAD := string(buildSyncAAD("req", v.RequestEnvelope.KeyID, v.RequestEnvelope.From, v.RequestEnvelope.To, v.RequestEnvelope.TS, v.RequestEnvelope.ID))
	if gotReqAAD != v.RequestAAD {
		t.Fatalf("request_aad: obtuvo %q, esperaba %q", gotReqAAD, v.RequestAAD)
	}
	gotReqEnv, err := sealEnvelope(kN1, "req", v.RequestEnvelope.KeyID, v.RequestEnvelope.From, v.RequestEnvelope.To, v.RequestEnvelope.TS, v.RequestEnvelope.ID, reqNonce, []byte(v.RequestPlaintext))
	if err != nil {
		t.Fatalf("sealEnvelope req: %v", err)
	}
	if gotReqEnv != v.RequestEnvelope {
		t.Fatalf("request_envelope:\nobtuvo:   %+v\nesperaba: %+v", gotReqEnv, v.RequestEnvelope)
	}
	openedReq, err := openEnvelope(kN1, "req", v.RequestEnvelope)
	if err != nil || string(openedReq) != v.RequestPlaintext {
		t.Fatalf("openEnvelope req: %q err=%v", string(openedReq), err)
	}

	// Un byte alterado en el texto cifrado debe fallar al autenticar.
	tampered := v.RequestEnvelope
	ct, _ := base64.StdEncoding.DecodeString(tampered.Data)
	ct[0] ^= 0x01
	tampered.Data = base64.StdEncoding.EncodeToString(ct)
	if _, err := openEnvelope(kN1, "req", tampered); err == nil {
		t.Fatal("openEnvelope aceptó un sobre alterado")
	}

	// Cifrar y descifrar sobre de respuesta
	resNonce, _ := hex.DecodeString(v.ResponseNonceHex)
	gotResAAD := string(buildSyncAAD("res", v.ResponseEnvelope.KeyID, v.ResponseEnvelope.From, v.ResponseEnvelope.To, v.ResponseEnvelope.TS, v.ResponseEnvelope.ID))
	if gotResAAD != v.ResponseAAD {
		t.Fatalf("response_aad: obtuvo %q, esperaba %q", gotResAAD, v.ResponseAAD)
	}
	gotResEnv, err := sealEnvelope(kN2, "res", v.ResponseEnvelope.KeyID, v.ResponseEnvelope.From, v.ResponseEnvelope.To, v.ResponseEnvelope.TS, v.ResponseEnvelope.ID, resNonce, []byte(v.ResponsePlaintext))
	if err != nil {
		t.Fatalf("sealEnvelope res: %v", err)
	}
	if gotResEnv != v.ResponseEnvelope {
		t.Fatalf("response_envelope:\nobtuvo:   %+v\nesperaba: %+v", gotResEnv, v.ResponseEnvelope)
	}
	openedRes, err := openEnvelope(kN2, "res", v.ResponseEnvelope)
	if err != nil || string(openedRes) != v.ResponsePlaintext {
		t.Fatalf("openEnvelope res: %q err=%v", string(openedRes), err)
	}
}
