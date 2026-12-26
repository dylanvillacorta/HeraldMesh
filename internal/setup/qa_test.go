package setup

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// TestQA20_ConcurrentCreateOnlyOnce reproduce el fallo #20.
func TestQA20_ConcurrentCreateOnlyOnce(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var mu sync.Mutex
	onConfCalls := 0
	var created []ConfiguredNode
	svc, err := New(Options{
		DataDir: dir,
		OnConfigured: func(n ConfiguredNode) {
			mu.Lock()
			onConfCalls++
			created = append(created, n)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	code := svc.CurrentCode()
	var wg sync.WaitGroup
	var okCount int
	var errList []error
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, cErr := svc.Create(context.Background(), CreateRequest{
				Code:     code,
				Username: "dylan",
				Password: "super-secret-password-123",
				NodeID:   "n1",
			})
			mu.Lock()
			if cErr == nil {
				okCount++
			} else {
				errList = append(errList, cErr)
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	for _, n := range created {
		n.Cluster.Stop()
		_ = n.Store.Close()
	}
	if okCount != 1 || onConfCalls != 1 {
		t.Fatalf("QA#20: esperaba exactamente 1 Create exitoso (ok=%d onConf=%d errs=%v)", okCount, onConfCalls, errList)
	}
}

// TestQA21_RequestContextCancellationDoesNotStopCluster verifica el fallo #21:
// cancelar el contexto de la petición HTTP en Create o Join no detiene el ciclo de vida del clúster.
func TestQA21_RequestContextCancellationDoesNotStopCluster(t *testing.T) {
	t.Parallel()
	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	defer lifeCancel()

	var mu sync.Mutex
	handlers := make(map[string]http.Handler)
	digestHits := 0
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.Context().Err() != nil {
				return nil, req.Context().Err()
			}
			mu.Lock()
			h := handlers[req.URL.Hostname()]
			if req.URL.Hostname() == "n1" && req.URL.Path == "/sync" {
				digestHits++
			}
			mu.Unlock()
			if h == nil {
				return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
			}
			rec := httptest.NewRecorder()
			rec.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
			h.ServeHTTP(rec, req)
			return rec.Result(), nil
		}),
	}

	svc1, err := New(Options{
		DataDir:          t.TempDir(),
		HTTPClient:       client,
		LifecycleContext: lifeCtx,
		OnConfigured: func(n ConfiguredNode) {
			mu.Lock()
			handlers["n1"] = n.Cluster
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	u1 := "https://n1"
	reqCtx1, cancel1 := context.WithCancel(context.Background())
	res1, err := svc1.Create(reqCtx1, CreateRequest{
		Code:     svc1.CurrentCode(),
		Username: "dylan",
		Password: "super-secret-password-123",
		NodeID:   "n1",
		URL:      &u1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		res1.Node.Cluster.Stop()
		_ = res1.Node.Store.Close()
	}()
	cancel1()

	inv, err := res1.Node.Cluster.CreateInvite("n2", "https://n2", false)
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}

	svc2, err := New(Options{
		DataDir:          t.TempDir(),
		HTTPClient:       client,
		LifecycleContext: lifeCtx,
		OnConfigured: func(n ConfiguredNode) {
			mu.Lock()
			handlers["n2"] = n.Cluster
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	reqCtx2, cancel2 := context.WithCancel(context.Background())
	res2, err := svc2.Join(reqCtx2, JoinRequest{Code: svc2.CurrentCode(), Invite: inv.Code})
	if err != nil {
		t.Fatalf("Join: %v", err)
	}
	defer func() {
		res2.Node.Cluster.Stop()
		_ = res2.Node.Store.Close()
	}()
	cancel2()

	// Después de cancelar reqCtx2, n2 aún debe poder ejecutar config_digest usando LifecycleContext.
	if err := res2.Node.Cluster.SyncDigestPeer(lifeCtx, "n1"); err != nil {
		t.Fatalf("QA#21: tras cancelar el contexto de la petición, el clúster no debe quedar cancelado: %v", err)
	}
	// Y una edición local en n1 tras cancelar reqCtx1 debe propagarse a n2 vía auto-push (baseCtx).
	clID := "cl_0123456789abcdef0123456789abcdef"
	if _, err := res1.Node.State.PutLocal("client", clID, map[string]any{"name": "AfterCancel", "enabled": true}, false); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if _, ok := res2.Node.State.Snapshot().ClientByID(clID); ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("QA#21: la edición local en n1 no se propagó tras cancelar el contexto de la petición Create")
}

// TestQA22_KeyWithoutDBCountsAsUnconfiguredAndCutsAtEveryStep verifica S8 completo:
// un cluster.key sin base cuenta como sin configurar, se respalda con la fecha antes
// de crear otro, y un corte en cada paso de Create permite reintentar sin quedar a medias.
func TestQA22_KeyWithoutDBCountsAsUnconfiguredAndCutsAtEveryStep(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	k, _ := keyring.GenerateClusterKey()
	kr, _ := keyring.New(1, "n1", k, nil)
	if err := kr.SaveFile(filepath.Join(dir, keyring.FileName)); err != nil {
		t.Fatal(err)
	}
	unconf, err := store.DetectUnconfigured(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !unconf {
		t.Fatal("QA#22 (S8): un cluster.key sin base debe contar como nodo sin configurar")
	}

	steps := []string{"open_tmp_db", "save_local", "save_records", "checkpoint_tmp_db", "backup_key", "save_key", "rename_db"}
	for _, failStep := range steps {
		subDir := t.TempDir()
		// Colocar un cluster.key huérfano para comprobar también el respaldo con fecha.
		oldKeyPath := filepath.Join(subDir, keyring.FileName)
		if err := kr.SaveFile(oldKeyPath); err != nil {
			t.Fatal(err)
		}
		svc, err := New(Options{DataDir: subDir})
		if err != nil {
			t.Fatal(err)
		}
		injected := errors.New("corte simulado en " + failStep)
		svc.stepHook = func(step string) error {
			if step == failStep {
				return injected
			}
			return nil
		}
		_, err = svc.Create(context.Background(), CreateRequest{
			Code:     svc.CurrentCode(),
			Username: "dylan",
			Password: "super-secret-password-123",
			NodeID:   "n1",
		})
		if !errors.Is(err, injected) {
			t.Fatalf("S8(%s): esperaba error inyectado, obtuve %v", failStep, err)
		}
		if svc.IsConfigured() {
			t.Fatalf("S8(%s): el nodo no debe quedar configurado tras fallar", failStep)
		}
		if unconf, uErr := store.DetectUnconfigured(subDir); uErr != nil || !unconf {
			t.Fatalf("S8(%s): tras fallar debe seguir sin configurar (unconf=%v err=%v)", failStep, unconf, uErr)
		}

		// Reintentar sin fallo debe completar limpiamente.
		svc.stepHook = nil
		res, err := svc.Create(context.Background(), CreateRequest{
			Code:     svc.CurrentCode(),
			Username: "dylan",
			Password: "super-secret-password-123",
			NodeID:   "n1",
		})
		if err != nil {
			t.Fatalf("S8(%s): el reintento tras el corte falló: %v", failStep, err)
		}
		res.Node.Cluster.Stop()
		_ = res.Node.Store.Close()

		// Verificar que el cluster.key huérfano quedó respaldado con fecha en el nombre.
		entries, err := os.ReadDir(subDir)
		if err != nil {
			t.Fatal(err)
		}
		hasBackup := false
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), keyring.FileName+".") && strings.HasSuffix(e.Name(), ".bak") {
				hasBackup = true
			}
		}
		if !hasBackup {
			t.Fatalf("S8(%s): no se encontró respaldo con fecha de cluster.key previo", failStep)
		}
	}
}

// TestQA23_DummyVerifyUsesConstantHash verifica el fallo #23 (P5).
func TestQA23_DummyVerifyUsesConstantHash(t *testing.T) {
	t.Parallel()
	if !strings.HasPrefix(dummyArgon2Hash, "$argon2id$v=19$m=65536,t=3,p=1$") {
		t.Fatalf("QA#23: dummyArgon2Hash no usa los parámetros Argon2id requeridos: %s", dummyArgon2Hash)
	}
	ok, err := VerifyPassword("any-password-value", dummyArgon2Hash)
	if err != nil {
		t.Fatalf("QA#23: dummyArgon2Hash inválido: %v", err)
	}
	if ok {
		t.Fatal("QA#23: dummyArgon2Hash no debe coincidir con una contraseña cualquiera")
	}
	DummyVerify("first-call-no-extra-hash")
}
