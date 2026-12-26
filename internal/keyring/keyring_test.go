package keyring

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestDerivationsAndKeyID_C2_C3(t *testing.T) {
	t.Parallel()
	// C2, C3: derivaciones HKDF distintas por uso y key_id público estable.
	k, err := GenerateClusterKey()
	if err != nil {
		t.Fatal(err)
	}
	id1 := KeyID(k)
	if len(id1) != 16 {
		t.Fatalf("longitud de key_id inesperada: %d", len(id1))
	}
	if id1 != KeyID(k) {
		t.Fatal("KeyID no es determinista")
	}

	syncN1, err := DeriveSyncKey(k, "n1")
	if err != nil {
		t.Fatal(err)
	}
	syncN2, err := DeriveSyncKey(k, "n2")
	if err != nil {
		t.Fatal(err)
	}
	storage, err := DeriveStorageKey(k)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(syncN1, syncN2) || bytes.Equal(syncN1, storage) || bytes.Equal(syncN2, storage) {
		t.Fatal("las derivaciones deben producir claves distintas por uso y emisor")
	}

	secret, _ := GenerateClusterKey()
	joinID := JoinKeyID(secret)
	if len(joinID) != len("join:")+32 {
		t.Fatalf("JoinKeyID inválido: %q", joinID)
	}
	if _, err := DeriveJoinKey(secret); err != nil {
		t.Fatal(err)
	}
}

func TestSaveAndLoadFile_C1(t *testing.T) {
	t.Parallel()
	// C1: escritura atómica con permisos 0600 y lectura de actual y anterior.
	k1, _ := GenerateClusterKey()
	k2, _ := GenerateClusterKey()
	kr, err := New(2, "n2", k2, k1)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), FileName)
	if err := kr.SaveFile(path); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		fi, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Fatalf("permisos esperados 0600, obtuve %o", fi.Mode().Perm())
		}
	}

	loaded, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Epoch() != 2 || loaded.RotatedBy() != "n2" {
		t.Fatalf("metadatos inesperados: epoch=%d rotatedBy=%s", loaded.Epoch(), loaded.RotatedBy())
	}
	if loaded.CurrentKeyID() != KeyID(k2) || loaded.PreviousKeyID() != KeyID(k1) {
		t.Fatal("key_ids cargados no coinciden")
	}

	// Verificar que SyncKeyForNode funciona con actual y anterior.
	if _, prev, err := loaded.SyncKeyForNode(KeyID(k2), "n1"); err != nil || prev {
		t.Fatalf("SyncKeyForNode actual falló: prev=%v err=%v", prev, err)
	}
	if _, prev, err := loaded.SyncKeyForNode(KeyID(k1), "n1"); err != nil || !prev {
		t.Fatalf("SyncKeyForNode anterior falló: prev=%v err=%v", prev, err)
	}
	if _, _, err := loaded.SyncKeyForNode("desconocido", "n1"); err != ErrUnknownKeyID {
		t.Fatalf("esperaba ErrUnknownKeyID, obtuve %v", err)
	}
}

func TestStorageEncryptDecryptAndRotate_C7_N12(t *testing.T) {
	t.Parallel()
	// C7: el cifrado incluye key_id y autentica el ID de su registro.
	k1, _ := GenerateClusterKey()
	kr, err := New(1, "n1", k1, nil)
	if err != nil {
		t.Fatal(err)
	}
	ct, err := kr.Encrypt("ds_1", []byte("secreto-telegram"))
	if err != nil {
		t.Fatal(err)
	}
	if kr.NeedsReencrypt(ct) {
		t.Fatal("recién cifrado no debe necesitar recifrado")
	}
	pt, err := kr.Decrypt("ds_1", ct)
	if err != nil || string(pt) != "secreto-telegram" {
		t.Fatalf("Decrypt falló: pt=%q err=%v", pt, err)
	}
	// Mover a otra fila debe fallar.
	if _, err := kr.Decrypt("ds_2", ct); err == nil {
		t.Fatal("descifrar con otro recordID debe fallar")
	}

	// N12: comparar (época, nodo que rota).
	if kr.CanAdoptRotation(1, "n1") {
		t.Fatal("misma época y nodo no debe adoptarse")
	}
	if !kr.CanAdoptRotation(1, "n2") {
		t.Fatal("misma época y nodo mayor debe adoptarse")
	}
	if kr.CanAdoptRotation(0, "z9") {
		t.Fatal("época menor no debe adoptarse")
	}

	k2, _ := GenerateClusterKey()
	adopted, err := kr.Rotate(2, "n1", k2)
	if err != nil || !adopted {
		t.Fatalf("Rotate falló: adopted=%v err=%v", adopted, err)
	}
	if !kr.NeedsReencrypt(ct) {
		t.Fatal("cifrado con clave anterior debe necesitar recifrado")
	}
	// Debe seguir descifrando con la clave anterior.
	pt, err = kr.Decrypt("ds_1", ct)
	if err != nil || string(pt) != "secreto-telegram" {
		t.Fatalf("Decrypt tras rotación falló: pt=%q err=%v", pt, err)
	}
}

func TestX25519WrapUnwrap_C8_N10(t *testing.T) {
	t.Parallel()
	// C8, N10: envoltorio X25519 de key_rotate con AAD.
	rotPriv, rotPub, err := GenerateNodeKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	recPriv, recPub, err := GenerateNodeKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	otherPriv, _, err := GenerateNodeKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	newKey, _ := GenerateClusterKey()

	nonce, data, err := WrapClusterKey(rotPriv, recPub, "n1", "n2", 2, newKey)
	if err != nil {
		t.Fatal(err)
	}
	got, err := UnwrapClusterKey(recPriv, rotPub, "n1", "n2", 2, nonce, data)
	if err != nil {
		t.Fatalf("UnwrapClusterKey falló: %v", err)
	}
	if !bytes.Equal(got, newKey) {
		t.Fatal("la clave desenvuelta no coincide")
	}

	// Un tercero (nodo retirado) no puede abrir el envoltorio.
	if _, err := UnwrapClusterKey(otherPriv, rotPub, "n1", "n2", 2, nonce, data); err == nil {
		t.Fatal("un tercero no debe poder abrir el envoltorio")
	}
	// Cambiar época o receptor en AAD debe fallar.
	if _, err := UnwrapClusterKey(recPriv, rotPub, "n1", "n2", 3, nonce, data); err == nil {
		t.Fatal("época alterada debe fallar")
	}
	if _, err := UnwrapClusterKey(recPriv, rotPub, "n1", "n3", 2, nonce, data); err == nil {
		t.Fatal("receptor alterado debe fallar")
	}
}

func TestCorruptedKeyFileAndStrictBase64_C1_C7(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// C1: archivos cluster.key a medio escribir o inválidos deben rechazarse.
	cases := []struct {
		name string
		raw  string
	}{
		{"vacio", ""},
		{"truncado", `{"format":1,"epoch":1,"rotated_by":"n1","key":"AAAA`},
		{"formato_invalido", `{"format":2,"epoch":1,"rotated_by":"n1","key":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","previous":null}`},
		{"previous_vacio", `{"format":1,"epoch":1,"rotated_by":"n1","key":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","previous":""}`},
		{"key_con_salto_linea", `{"format":1,"epoch":1,"rotated_by":"n1","key":"AAAAAAAAAAAAAAAA\nAAAAAAAAAAAAAAAAAAAAAAAAAAA=","previous":null}`},
	}
	for _, tc := range cases {
		p := filepath.Join(dir, tc.name+".key")
		if err := os.WriteFile(p, []byte(tc.raw), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadFile(p); err == nil {
			t.Errorf("C1 caso %s: LoadFile debía fallar", tc.name)
		}
	}

	// DeriveRotateKey debe rechazar secreto compartido de longitud distinta a 32.
	if _, err := DeriveRotateKey([]byte("corto"), "n1", "n2", 1); err == nil {
		t.Error("DeriveRotateKey debía rechazar secreto < 32 bytes")
	}

	// C7: Decrypt debe rechazar base64 con saltos de línea incrustados.
	k, _ := GenerateClusterKey()
	kr, err := New(1, "n1", k, nil)
	if err != nil {
		t.Fatal(err)
	}
	ct, err := kr.Encrypt("ds_1", []byte("hola"))
	if err != nil {
		t.Fatal(err)
	}
	badCT := ct[:20] + "\n" + ct[20:]
	if _, err := kr.Decrypt("ds_1", badCT); err == nil {
		t.Error("C7: Decrypt debía rechazar base64 con salto de línea")
	}

	// ClearPrevious y CurrentSyncKey / PreviousSyncKey.
	k2, _ := GenerateClusterKey()
	if adopted, err := kr.Rotate(2, "n2", k2); err != nil || !adopted {
		t.Fatalf("Rotate: adopted=%v err=%v", adopted, err)
	}
	if _, _, ok, err := kr.PreviousSyncKey("n1"); err != nil || !ok {
		t.Fatalf("PreviousSyncKey debía devolver ok=true: ok=%v err=%v", ok, err)
	}
	kr.ClearPrevious()
	if kr.HasPrevious() {
		t.Fatal("ClearPrevious debía limpiar la clave anterior")
	}
	if _, _, ok, err := kr.PreviousSyncKey("n1"); err != nil || ok {
		t.Fatalf("PreviousSyncKey tras ClearPrevious debía devolver ok=false: ok=%v err=%v", ok, err)
	}
}
