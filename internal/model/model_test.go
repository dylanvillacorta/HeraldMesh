package model

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestGenerateAndValidateID_R12(t *testing.T) {
	t.Parallel()
	// R12: IDs aleatorios con prefijo de tipo y nombres de nodo válidos.
	for _, kind := range []Kind{KindClient, KindToken, KindDestination, KindRoute, KindAdmin} {
		id, err := GenerateID(kind)
		if err != nil {
			t.Fatalf("GenerateID(%s): %v", kind, err)
		}
		if err := ValidateID(kind, id); err != nil {
			t.Errorf("ValidateID(%s, %q): %v", kind, id, err)
		}
		if err := ValidateID(kind, id+"a"); err == nil {
			t.Errorf("esperaba error para ID largo %s", id+"a")
		}
	}
	if _, err := GenerateID(KindNode); err == nil {
		t.Error("esperaba error al generar ID aleatorio para node")
	}

	validNodes := []string{"n1", "a", "nodo-principal-01", strings.Repeat("a", 32)}
	for _, id := range validNodes {
		if err := ValidateNodeID(id); err != nil {
			t.Errorf("ValidateNodeID(%q) inesperado error: %v", id, err)
		}
	}
	invalidNodes := []string{"", "-n1", "n1-", "N1", "n_1", "n.1", strings.Repeat("a", 33), "n 1"}
	for _, id := range invalidNodes {
		if err := ValidateNodeID(id); err == nil {
			t.Errorf("ValidateNodeID(%q) debería fallar", id)
		}
	}
}

func TestValidateNodeURL_N2(t *testing.T) {
	t.Parallel()
	// N2: https siempre; http solo localhost, IP privada/loopback o nombre sin puntos.
	valid := []string{
		"https://n1.ejemplo.com",
		"https://n1.ejemplo.com:8443",
		"http://localhost:8080",
		"http://127.0.0.1:18081",
		"http://[::1]:8080",
		"http://10.0.0.5:8080",
		"http://172.16.5.4:8080",
		"http://192.168.1.10:8080",
		"http://heraldmesh:8080",
		"http://node1",
	}
	for _, u := range valid {
		if err := ValidateNodeURL(u); err != nil {
			t.Errorf("ValidateNodeURL(%q) inesperado error: %v", u, err)
		}
	}
	invalid := []string{
		"",
		"ftp://n1.ejemplo.com",
		"http://n1.ejemplo.com",
		"http://8.8.8.8:8080",
		"https://user:pass@n1.ejemplo.com",
		"https://n1.ejemplo.com/ruta",
		"https://n1.ejemplo.com?a=1",
		"https://n1.ejemplo.com#frag",
		"https://",
		"https://n1.ejemplo.com:99999",
		"https://n1.ejemplo.com/",
	}
	for _, u := range invalid {
		if err := ValidateNodeURL(u); err == nil {
			t.Errorf("ValidateNodeURL(%q) debería fallar", u)
		}
	}
}

func TestLineageJSONAndCap_R2(t *testing.T) {
	t.Parallel()
	// R2: linaje se serializa como [version, node_id] y guarda máximo 16 entradas.
	var lineage []LineageEntry
	for i := int64(1); i <= 20; i++ {
		lineage = AppendLineage(lineage, LineageEntry{Version: i, NodeID: "n1"})
	}
	if len(lineage) != MaxLineageLen {
		t.Fatalf("esperaba %d entradas, obtuve %d", MaxLineageLen, len(lineage))
	}
	if lineage[0].Version != 5 || lineage[MaxLineageLen-1].Version != 20 {
		t.Fatalf("rango de linaje inesperado: %v..%v", lineage[0], lineage[len(lineage)-1])
	}

	raw, err := json.Marshal(lineage[0])
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(raw) != `[5,"n1"]` {
		t.Fatalf("JSON inesperado: %s", raw)
	}
	var decoded LineageEntry
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded != lineage[0] {
		t.Fatalf("decoded != original: %+v != %+v", decoded, lineage[0])
	}
}

func TestMessageIDAndBodyHash_M4_M5(t *testing.T) {
	t.Parallel()
	// M4: ID y body_hash deterministas e independientes del formato JSON.
	id1 := MessageID("tk_0123456789abcdef0123456789abcdef", "k1")
	id2 := MessageID("tk_0123456789abcdef0123456789abcdef", "k1")
	id3 := MessageID("tk_0123456789abcdef0123456789abcdef", "k2")
	if len(id1) != 32 || id1 != id2 || id1 == id3 {
		t.Fatalf("MessageID inválido: id1=%q id2=%q id3=%q", id1, id2, id3)
	}
	h1 := BodyHash("hola", "mundo", "alertas")
	h2 := BodyHash("hola", "mundo", "alertas")
	h3 := BodyHash("hola", "mundo", "")
	if len(h1) != 64 || h1 != h2 || h1 == h3 {
		t.Fatalf("BodyHash inválido: h1=%q h2=%q h3=%q", h1, h2, h3)
	}

	// M5: ID archivado usa sufijo unix.
	ts := time.Unix(1700000000, 0).UTC()
	arch := ArchivedMessageID(id1, ts)
	if arch != id1+"-1700000000" {
		t.Fatalf("ArchivedMessageID inesperado: %q", arch)
	}
}

func TestValidateRecordDataAndField(t *testing.T) {
	t.Parallel()
	now := FormatTime(time.Now())
	clientID, _ := GenerateID(KindClient)
	destID, _ := GenerateID(KindDestination)

	// Telegram válido.
	tgCfg, _ := json.Marshal(TelegramConfig{ChatID: "-1001234:5"})
	tgData, _ := MarshalData(DestinationData{
		Name:    "Guardia",
		Type:    DestinationTelegram,
		Enabled: true,
		Config:  tgCfg,
		Secrets: DestinationSecrets{BotToken: "123456:ABCdef"},
	})
	rec := Record{
		Kind:      KindDestination,
		ID:        destID,
		Version:   1,
		NodeID:    "n1",
		UpdatedAt: now,
		Data:      tgData,
	}
	if err := ValidateRecordData(rec); err != nil {
		t.Fatalf("destino telegram válido falló: %v", err)
	}

	// Telegram sin bot_token -> field = secrets.bot_token.
	badTG, _ := MarshalData(DestinationData{
		Name:    "Guardia",
		Type:    DestinationTelegram,
		Enabled: true,
		Config:  tgCfg,
	})
	rec.Data = badTG
	err := ValidateRecordData(rec)
	var ve *ValidationError
	if !errors.As(err, &ve) || ve.Field != "secrets.bot_token" {
		t.Fatalf("esperaba ValidationError(secrets.bot_token), obtuve %v", err)
	}

	// Email con security=none y credenciales fuera de localhost.
	emailCfg, _ := json.Marshal(EmailConfig{
		Host:     "smtp.ejemplo.com",
		Port:     587,
		Security: EmailSecurityNone,
		Username: "u",
		From:     "a@ejemplo.com",
		To:       []string{"b@ejemplo.com"},
	})
	emailData, _ := MarshalData(DestinationData{
		Name:    "Correo",
		Type:    DestinationEmail,
		Enabled: true,
		Config:  emailCfg,
		Secrets: DestinationSecrets{Password: "secret"},
	})
	rec.Data = emailData
	err = ValidateRecordData(rec)
	if !errors.As(err, &ve) || ve.Field != "config.security" {
		t.Fatalf("esperaba ValidationError(config.security), obtuve %v", err)
	}

	// Token con rate_limit fuera de rango.
	tkID, _ := GenerateID(KindToken)
	_, prefix, hash, _ := GenerateTokenSecret()
	tkData, _ := MarshalData(TokenData{
		ClientID:  clientID,
		Hash:      hash,
		Prefix:    prefix,
		RateLimit: 99999,
		Enabled:   true,
	})
	err = ValidateRecordData(Record{
		Kind: KindToken, ID: tkID, Version: 1, NodeID: "n1", UpdatedAt: now, Data: tkData,
	})
	if !errors.As(err, &ve) || ve.Field != "rate_limit" {
		t.Fatalf("esperaba ValidationError(rate_limit), obtuve %v", err)
	}

	// Nodo con public_key válida.
	pub := base64.StdEncoding.EncodeToString(make([]byte, 32))
	u := "https://n1.ejemplo.com"
	nodeData, _ := MarshalData(NodeData{URL: &u, PublicKey: pub, Enabled: true})
	if err := ValidateRecordData(Record{
		Kind: KindNode, ID: "n1", Version: 1, NodeID: "n1", UpdatedAt: now, Data: nodeData,
	}); err != nil {
		t.Fatalf("nodo válido falló: %v", err)
	}
}

func TestSanitizeTombstone_R6(t *testing.T) {
	t.Parallel()
	// R6: elimina secretos, hash de contraseña y config de canal.
	now := FormatTime(time.Now())
	destID, _ := GenerateID(KindDestination)
	tgCfg, _ := json.Marshal(TelegramConfig{ChatID: "@canal"})
	dData, _ := MarshalData(DestinationData{
		Name:    "Ops",
		Type:    DestinationTelegram,
		Enabled: true,
		Config:  tgCfg,
		Secrets: DestinationSecrets{BotToken: "secreto-super"},
	})
	tomb, err := SanitizeTombstone(Record{
		Kind: KindDestination, ID: destID, Version: 2, NodeID: "n1", UpdatedAt: now, Data: dData,
	})
	if err != nil {
		t.Fatalf("SanitizeTombstone: %v", err)
	}
	if !tomb.Deleted {
		t.Fatal("esperaba deleted=true")
	}
	if strings.Contains(string(tomb.Data), "secreto-super") || strings.Contains(string(tomb.Data), "@canal") {
		t.Fatalf("la marca de borrado conserva datos sensibles: %s", tomb.Data)
	}
	var got DestinationData
	if err := json.Unmarshal(tomb.Data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "Ops" {
		t.Fatalf("esperaba conservar Name=Ops, obtuve %q", got.Name)
	}

	adID, _ := GenerateID(KindAdmin)
	adData, _ := MarshalData(AdminData{Username: "dylan", PasswordHash: "$argon2id$hash"})
	adTomb, err := SanitizeTombstone(Record{
		Kind: KindAdmin, ID: adID, Version: 1, NodeID: "n1", UpdatedAt: now, Data: adData,
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(adTomb.Data), "argon2id") {
		t.Fatalf("la marca de borrado conserva password_hash: %s", adTomb.Data)
	}
}

func TestMergeDelivery_L10(t *testing.T) {
	t.Parallel()
	// L10: sent gana siempre; luego turno mayor; en empate, failed gana a pending.
	sent := Delivery{DestinationID: "d", Status: DeliverySent, UpdatedAt: "2026-01-01T00:00:00.000Z"}
	failed := Delivery{DestinationID: "d", Status: DeliveryFailed, UpdatedAt: "2026-01-01T00:00:01.000Z"}
	pending := Delivery{DestinationID: "d", Status: DeliveryPending, UpdatedAt: "2026-01-01T00:00:02.000Z"}

	if got := MergeDelivery(sent, 0, failed, 5); got.Status != DeliverySent {
		t.Fatalf("sent debe ganar a failed con turno mayor: %s", got.Status)
	}
	if got := MergeDelivery(pending, 0, sent, 0); got.Status != DeliverySent {
		t.Fatalf("sent entrante debe ganar a pending: %s", got.Status)
	}
	if got := MergeDelivery(failed, 1, pending, 2); got.Status != DeliveryPending {
		t.Fatalf("turno mayor debe ganar entre failed y pending: %s", got.Status)
	}
	if got := MergeDelivery(pending, 2, failed, 2); got.Status != DeliveryFailed {
		t.Fatalf("en empate de turno failed debe ganar a pending: %s", got.Status)
	}
}

func TestMessageInputsAndIdempotencyKey_M2_M3(t *testing.T) {
	t.Parallel()
	if err := ValidateMessageInput("Título", "Mensaje válido", "alertas"); err != nil {
		t.Fatalf("entrada válida falló: %v", err)
	}
	if err := ValidateMessageInput("", "   ", ""); err == nil {
		t.Error("mensaje vacío debe fallar")
	}
	if err := ValidateMessageInput(strings.Repeat("x", 257), "ok", ""); err == nil {
		t.Error("título > 256 debe fallar")
	}
	if err := ValidateIdempotencyKey("clave-123"); err != nil {
		t.Fatalf("Idempotency-Key válida falló: %v", err)
	}
	if err := ValidateIdempotencyKey("con espacio"); err == nil {
		t.Error("Idempotency-Key con espacio debe fallar")
	}
	if err := ValidateIdempotencyKey(""); err == nil {
		t.Error("Idempotency-Key vacía debe fallar")
	}
}

func TestQARegressions_Model(t *testing.T) {
	t.Parallel()
	// N2: puerto vacío tras dos puntos debe fallar.
	if err := ValidateNodeURL("https://n1.ejemplo.com:"); err == nil {
		t.Error("N2: URL con puerto vacío tras ':' debía fallar")
	}
	// R6: SanitizeTombstone no debe tragar JSON corrupto en silencio.
	_, err := SanitizeTombstone(Record{
		Kind: KindClient, ID: "cl_0123456789abcdef0123456789abcdef", Version: 1, NodeID: "n1",
		UpdatedAt: FormatTime(time.Now()), Data: json.RawMessage(`{no-es-json`),
	})
	if err == nil {
		t.Error("R6: SanitizeTombstone debía fallar con JSON inválido")
	}
	// NodeData con URL apuntando a cadena vacía debe fallar.
	empty := ""
	if err := ValidateNodeData(NodeData{URL: &empty, Enabled: true}, false); err == nil {
		t.Error("NodeData con URL='' debía fallar (ausente debe ser nil)")
	}
	// Message sin entregas no está enviado.
	if st := (Message{Deliveries: nil}).Status(); st == MessageSent {
		t.Errorf("mensaje sin entregas no debe reportarse como sent, obtuve %q", st)
	}
	// R2: ValidateRecordData debe rechazar linaje más largo que MaxLineageLen o con nodo inválido.
	now := FormatTime(time.Now())
	cData, _ := MarshalData(ClientData{Name: "Ok", Enabled: true})
	var longLin []LineageEntry
	for i := int64(1); i <= MaxLineageLen+1; i++ {
		longLin = append(longLin, LineageEntry{Version: i, NodeID: "n1"})
	}
	if err := ValidateRecordData(Record{
		Kind: KindClient, ID: "cl_0123456789abcdef0123456789abcdef", Version: 17, NodeID: "n1",
		UpdatedAt: now, Lineage: longLin, Data: cData,
	}); err == nil {
		t.Error("R2: ValidateRecordData debía rechazar linaje > 16")
	}
}
