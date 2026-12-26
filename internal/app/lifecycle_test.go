package app

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/channel"
	"github.com/dylanvillacorta/heraldmesh/internal/keyring"
	"github.com/dylanvillacorta/heraldmesh/internal/model"
	"github.com/dylanvillacorta/heraldmesh/internal/setup"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

func (n *testNode) get(path string) reply {
	n.t.Helper()
	req, err := http.NewRequest(http.MethodGet, n.url()+path, nil)
	if err != nil {
		n.t.Fatal(err)
	}
	return do(n.t, http.DefaultClient, req)
}

func (n *testNode) postSync(body string) reply {
	n.t.Helper()
	req, err := http.NewRequest(http.MethodPost, n.url()+"/sync", strings.NewReader(body))
	if err != nil {
		n.t.Fatal(err)
	}
	return do(n.t, http.DefaultClient, req)
}

// S6, P1: con la carpeta vacía atiende como asistente y pasa a operativo sin reiniciar.
func TestWizardBecomesOperational(t *testing.T) {
	t.Parallel()
	n := newTestNode(t).start()
	if r := n.get("/health"); r.status != 200 || r.body != "ok" {
		t.Errorf("/health: %d %q", r.status, r.body)
	}
	wantStatus(t, n.notify("nt_x", "k", "m"), 503, "unavailable")
	if r := n.postSync("{}"); r.status != 404 || r.body != "" {
		t.Errorf("/sync: %d %q", r.status, r.body)
	}
	if code := n.app.Setup().CurrentCode(); !strings.Contains(n.logs.String(), `"msg":"codigo de configuracion","setup_code":"`+code+`"`) {
		t.Error("el código inicial no está en el registro")
	}
	if n.app.Runtime() != nil {
		t.Fatal("hay nodo antes de configurar")
	}

	n.create("alfa")
	// Al volver el asistente el nodo ya funciona, sin esperas.
	if n.app.Runtime() == nil {
		t.Fatal("el asistente volvió sin nodo")
	}
	c := n.configure()
	wantStatus(t, n.notify(c.secret, "k", "hola"), 200, "sent")
}

// El contexto de la petición del asistente termina al responder; el clúster y el motor siguen vivos.
func TestLifecycleOutlivesWizardRequest(t *testing.T) {
	t.Parallel()
	nodes := newCluster(t, 2) // create y join cancelan su contexto al volver
	a, b := nodes[0], nodes[1]
	for _, dir := range [][2]*testNode{{a, b}, {b, a}} {
		id := dir[0].put(model.KindClient, "", model.ClientData{Name: "de " + dir[0].id(), Enabled: true})
		eventually(t, "el cambio de "+dir[0].id()+" llega al otro", func() bool {
			_, ok := dir[1].app.Runtime().State.Snapshot().ClientByID(id)
			return ok
		})
	}
	// El motor también: un envío que falla la primera vez se reintenta.
	c := b.configure()
	b.sender.setRespond(failTemporary)
	msg := unique("reintento")
	r := b.notify(c.secret, unique("k"), msg)
	wantStatus(t, r, 202, "accepted")
}

// N15, N16: retirar o deshabilitar tiene efecto en el acto, y volver también, sin reiniciar.
func TestDisabledAndRemovedNode(t *testing.T) {
	t.Parallel()
	nodes := newCluster(t, 2)
	a, b := nodes[0], nodes[1]
	c := a.configure()
	b.waitConfig(c)

	b.setEnabled("beta", false)
	wantStatus(t, b.notify(c.secret, unique("k"), "x"), 503, "unavailable")
	b.setEnabled("beta", true)
	wantStatus(t, b.notify(c.secret, unique("k"), "x"), 200, "sent")

	if _, err := a.app.Runtime().Cluster.RemoveNode(context.Background(), "beta"); err != nil {
		t.Fatalf("retirar: %v", err)
	}
	eventually(t, "beta sabe que fue retirado", b.app.Runtime().Cluster.IsRemoved)
	wantStatus(t, b.notify(c.secret, unique("k"), "x"), 503, "unavailable")
	if b.app.Runtime() == nil {
		t.Error("un nodo retirado conserva sus piezas")
	}

	// Un reinicio no lo devuelve al servicio.
	b.stop()
	b.start()
	wantStatus(t, b.notify(c.secret, unique("k"), "x"), 503, "unavailable")

	inv, err := a.app.Runtime().Cluster.CreateInvite("beta", b.url(), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.app.Runtime().Cluster.Rejoin(context.Background(), inv.Code); err != nil {
		t.Fatalf("readmitir: %v", err)
	}
	b.waitConfig(c)
	wantStatus(t, b.notify(c.secret, unique("k"), "x"), 200, "sent")
}

// S5: la purga usa los días vigentes en cada pasada y no borra lo reciente.
func TestPurgeFollowsHistoryDays(t *testing.T) {
	t.Parallel()
	n := newTestNode(t, func(o *Options) { o.PurgeInterval = 20 * time.Millisecond }).start()
	n.create("alfa")
	st := n.app.Runtime().Store

	save := func(age time.Duration) string {
		m := sampleMessage("alfa")
		created := time.Now().UTC().Add(-age)
		m.CreatedAt, m.ExpiresAt = model.FormatTime(created), model.FormatTime(created.Add(24*time.Hour))
		m.Deliveries[0].Status = model.DeliverySent
		st.EnqueueMessage(m)
		return m.ID
	}
	exists := func(id string) bool {
		_, ok, err := st.GetMessage(id)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	recent, week, old := save(time.Hour), save(7*24*time.Hour), save(40*24*time.Hour)
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	eventually(t, "borrado lo de hace 40 días", func() bool { return !exists(old) })
	if !exists(week) || !exists(recent) {
		t.Fatal("se borraron mensajes de menos de 30 días")
	}
	if err := st.SaveHistoryDays(3); err != nil {
		t.Fatal(err)
	}
	eventually(t, "borrado lo de hace 7 días tras bajar a 3", func() bool { return !exists(week) })
	if !exists(recent) {
		t.Error("se borró un mensaje de hace una hora")
	}
}

// S4, S7: los datos que no se pueden usar impiden arrancar, con una explicación y sin abrir puertos.
func TestStartupErrors(t *testing.T) {
	t.Parallel()
	base := newTestNode(t).start()
	base.create("alfa")
	base.configure()
	base.stop()

	otherKey := func(t *testing.T, path string) {
		key, err := keyring.GenerateClusterKey()
		if err != nil {
			t.Fatal(err)
		}
		kr, err := keyring.New(1, "alfa", key, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := kr.SaveFile(path); err != nil {
			t.Fatal(err)
		}
	}
	exec := func(t *testing.T, dir, query string) {
		db, err := sql.Open("sqlite", filepath.Join(dir, store.DBFileName))
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err := db.Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		name  string
		spoil func(t *testing.T, dir string)
		want  []string
	}{
		{"falta cluster.key", func(t *testing.T, dir string) {
			if err := os.Remove(filepath.Join(dir, keyring.FileName)); err != nil {
				t.Fatal(err)
			}
		}, []string{"falta", "cluster.key", "heraldmesh-<nodo>-cluster.key"}},
		{"cluster.key dañado", func(t *testing.T, dir string) {
			if err := os.WriteFile(filepath.Join(dir, keyring.FileName), []byte("{"), 0o600); err != nil {
				t.Fatal(err)
			}
		}, []string{"está dañado", "heraldmesh-<nodo>-cluster.key"}},
		{"clave de otro clúster", func(t *testing.T, dir string) {
			otherKey(t, filepath.Join(dir, keyring.FileName))
		}, []string{"no abre los datos del nodo alfa", "heraldmesh-<nodo>-cluster.key"}},
		{"base de una versión futura", func(t *testing.T, dir string) {
			exec(t, dir, "INSERT INTO schema_migrations(version, name) VALUES (9999, 'futura')")
		}, []string{"versión de esquema futura"}},
		{"base sin identidad", func(t *testing.T, dir string) {
			exec(t, dir, "DELETE FROM local")
		}, []string{"no contiene la identidad del nodo"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := newTestNode(t)
			if err := os.CopyFS(n.dir, os.DirFS(base.dir)); err != nil {
				t.Fatal(err)
			}
			tc.spoil(t, n.dir)
			n.opts.PublicAddr = freeAddr(t)
			before, err := os.ReadDir(n.dir)
			if err != nil {
				t.Fatal(err)
			}
			err = n.tryStart()
			if err == nil {
				t.Fatal("arrancó con datos incoherentes")
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("falta %q en el error: %v", want, err)
				}
			}
			if conn, err := net.DialTimeout("tcp", n.opts.PublicAddr, 200*time.Millisecond); err == nil {
				conn.Close()
				t.Error("el puerto público quedó abierto")
			}
			if strings.Contains(n.logs.String(), "codigo de configuracion") {
				t.Error("un nodo configurado volvió al asistente")
			}
			after, _ := os.ReadDir(n.dir)
			for _, f := range before {
				if !containsFile(after, f.Name()) && !strings.HasSuffix(f.Name(), "-wal") && !strings.HasSuffix(f.Name(), "-shm") {
					t.Errorf("el arranque fallido borró %s", f.Name())
				}
			}
		})
	}
}

func containsFile(entries []os.DirEntry, name string) bool {
	for _, e := range entries {
		if e.Name() == name {
			return true
		}
	}
	return false
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// Un puerto ocupado se dice con claridad y antes de tocar los datos.
func TestBusyPort(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	n := newTestNode(t, func(o *Options) { o.AdminAddr = ln.Addr().String() })
	err = n.tryStart()
	if err == nil || !strings.Contains(err.Error(), ln.Addr().String()) || !strings.Contains(err.Error(), "privado") {
		t.Fatalf("error = %v", err)
	}
	if _, err := os.Stat(n.dir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("se tocó la carpeta de datos: %v", err)
	}
}

// S3: si la carpeta no se puede escribir, el nodo envía mensajes, no admite cambios y lo avisa. Tras un
// corte, conserva además lo último que se guardó, que sigue en el archivo -wal.
func TestDegradedStart(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("a root no le afectan los permisos")
	}
	t.Parallel()
	source := newTestNode(t).start()
	source.create("alfa")
	c := source.configure()
	crashed := t.TempDir()
	copyOpenFiles(t, source.dir, crashed) // con el nodo en marcha, como los dejaría un corte
	source.stop()
	clean := t.TempDir()
	copyOpenFiles(t, source.dir, clean)
	// Con -wal y -shm presentes, SQLite abre y escribe sin error aunque la carpeta sea de solo lectura:
	// este caso solo lo detecta datadir.go.
	onlyDir := t.TempDir()
	copyOpenFiles(t, crashed, onlyDir)
	if fi, err := os.Stat(filepath.Join(crashed, store.DBFileName+"-wal")); err != nil || fi.Size() == 0 {
		t.Fatalf("la copia del corte no tiene -wal: %v", err)
	}

	for name, tc := range map[string]struct {
		dir      string
		fileMode os.FileMode
	}{
		"tras un corte":                  {crashed, 0o400},
		"tras un cierre limpio":          {clean, 0o400},
		"solo la carpeta, tras un corte": {onlyDir, 0o600},
	} {
		t.Run(name, func(t *testing.T) {
			dir := tc.dir
			if tc.fileMode != 0o400 && runtime.GOOS == "windows" {
				t.Skip("en Windows los permisos de la carpeta no impiden crear archivos")
			}
			setReadOnly(t, dir, tc.fileMode)
			n := newTestNode(t, func(o *Options) { o.DataDir = dir }).start()
			if !n.app.Runtime().Store.IsReadOnly() {
				t.Fatal("la base no quedó en solo lectura")
			}
			if !n.app.Runtime().Cluster.Status().Disk.ReadOnly {
				t.Error("el estado del clúster no avisa")
			}
			if !strings.Contains(n.logs.String(), "modo degradado") {
				t.Error("falta el aviso en el registro")
			}
			wantStatus(t, n.notify(c.secret, unique("k"), "degradado"), 200, "sent")
			_, err := n.app.Runtime().State.PutLocal(model.KindClient, mustID(t, model.KindClient), model.ClientData{Name: "x", Enabled: true}, false)
			if err == nil {
				t.Error("se aceptó un cambio de configuración")
			}
			n.stop()
		})
	}
}

func copyOpenFiles(t *testing.T, from, to string) {
	t.Helper()
	entries, err := os.ReadDir(from)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		raw, err := os.ReadFile(filepath.Join(from, e.Name()))
		if err != nil {
			if strings.HasSuffix(e.Name(), "-shm") {
				continue // Windows lo tiene bloqueado; SQLite lo reconstruye a partir del -wal
			}
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(to, e.Name()), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func setReadOnly(t *testing.T, dir string, fileMode os.FileMode) {
	t.Helper()
	setMode := func(dirMode, fileMode os.FileMode) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if err := os.Chmod(filepath.Join(dir, e.Name()), fileMode); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Chmod(dir, dirMode); err != nil {
			t.Fatal(err)
		}
	}
	setMode(0o500, fileMode)
	t.Cleanup(func() { setMode(0o700, 0o600) })
}

func mustID(t *testing.T, kind model.Kind) string {
	t.Helper()
	id, err := model.GenerateID(kind)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// N11, N13: reiniciar con una rotación a medias la retoma sin retrasar el arranque, aunque el nodo que
// falta acepte la conexión y no conteste.
func TestRestartDuringRotation(t *testing.T) {
	t.Parallel()
	nodes := newCluster(t, 3)
	a, b, g := nodes[0], nodes[1], nodes[2]
	c := a.configure()
	b.waitConfig(c)

	// gamma se apaga y su dirección queda en manos de un servidor que no contesta nunca.
	g.stop()
	mute, err := net.Listen("tcp", g.opts.PublicAddr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mute.Close() })
	go func() {
		for {
			conn, err := mute.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { conn.Close() })
		}
	}()

	if _, err := a.app.Runtime().Cluster.RemoveNode(context.Background(), "beta"); err != nil {
		t.Fatal(err)
	}
	key := a.app.Runtime().Cluster.Status().KeyID
	// Con un pendiente, el arranque consulta además a gamma (L11).
	a.sender.setRespond(failTemporary)
	wantStatus(t, a.notify(c.secret, unique("k"), "pendiente"), 503, "pending")
	a.stop()

	a.sender.setRespond(nil)
	started := time.Now()
	a.start()
	if took := time.Since(started); took > 2*time.Second {
		t.Errorf("el arranque tardó %v", took)
	}
	wantStatus(t, a.notify(c.secret, unique("k"), "tras reiniciar"), 200, "sent")
	st := a.app.Runtime().Cluster.Status()
	if st.KeyID != key {
		t.Errorf("clave = %s, se esperaba %s", st.KeyID, key)
	}
	if st.Rotation == nil || len(st.Rotation.Pending) != 1 || st.Rotation.Pending[0] != "gamma" {
		t.Errorf("la rotación no se retomó: %+v", st.Rotation)
	}
}

// L12: un canal que ignora la cancelación no impide apagar.
func TestShutdownIsBounded(t *testing.T) {
	t.Parallel()
	n := newTestNode(t, func(o *Options) { o.Delivery.ShutdownWait = 100 * time.Millisecond })
	n.budgets = stopBudgets{engine: 400 * time.Millisecond, cluster: 200 * time.Millisecond, store: 200 * time.Millisecond, servers: 100 * time.Millisecond}
	n.start()
	n.create("alfa")
	c := n.configure()
	release := make(chan struct{})
	defer close(release)
	n.sender.setRespond(func(context.Context, channel.Request) error {
		<-release
		return nil
	})
	wantStatus(t, n.notify(c.secret, unique("k"), "atascado"), 503, "pending")
	started := time.Now()
	n.stop()
	if took := time.Since(started); took > 2*time.Second {
		t.Errorf("el apagado tardó %v", took)
	}
}

// Run termina sin error al cancelar su contexto, también en modo asistente, y suelta los puertos.
func TestRun(t *testing.T) {
	t.Parallel()
	n := newTestNode(t)
	n.opts.PublicAddr = freeAddr(t)
	a, err := New(n.opts)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- a.Run(ctx) }()
	eventually(t, "atiende", func() bool {
		resp, err := http.Get("http://" + n.opts.PublicAddr + "/health")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == 200
	})
	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Errorf("Run = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run no terminó")
	}
	ln, err := net.Listen("tcp", n.opts.PublicAddr)
	if err != nil {
		t.Fatalf("el puerto sigue ocupado: %v", err)
	}
	ln.Close()
	if !strings.Contains(n.logs.String(), "apagado completado") {
		t.Error("falta el fin del apagado en el registro")
	}
}

// S6, L12: un asistente que termina mientras el proceso se apaga no deja un nodo suelto.
func TestWizardFinishingDuringShutdown(t *testing.T) {
	t.Parallel()
	n := newTestNode(t).start()
	a := n.app
	url := n.url()
	done := make(chan error, 1)
	go func() {
		_, err := a.Setup().Create(context.Background(), setup.CreateRequest{
			Code: a.Setup().CurrentCode(), Username: "admin", Password: testPassword, NodeID: "alfa", URL: &url,
		})
		done <- err
	}()
	n.stop()
	if err := <-done; err != nil {
		t.Fatalf("crear: %v", err)
	}
	// Los archivos están cerrados y completos: el siguiente arranque los usa.
	n.start()
	if n.app.Runtime() == nil || n.id() != "alfa" {
		t.Error("el nodo creado no se cargó")
	}
}

// G2: ningún registro contiene lo que envió un cliente ni los secretos del clúster.
func TestLogsHaveNoSecrets(t *testing.T) {
	t.Parallel()
	nodes := make([]*testNode, 2)
	for i := range nodes {
		nodes[i] = newTestNode(t).start()
	}
	a, b := nodes[0], nodes[1]
	created := a.create("alfa")
	invite := a.join(b, "beta")
	c := a.configure()
	b.waitConfig(c)

	key, msg := "clave-idempotencia-secreta", "mensaje-secreto-del-cliente"
	wantStatus(t, a.notify(c.secret, key, msg), 200, "sent")
	wantStatus(t, a.notify(c.secret, key, "otro-"+msg), 409, "idempotency_conflict")
	b.sender.setRespond(failTemporary)
	wantStatus(t, b.notify(c.secret, key+"-2", msg), 202, "accepted")
	_ = a.postSync(`{"key_id":"x","from":"beta","to":"alfa","data":"` + msg + `"}`)
	if _, err := a.app.Runtime().Cluster.RemoveNode(context.Background(), "beta"); err != nil {
		t.Fatal(err)
	}
	clusterKey, err := os.ReadFile(filepath.Join(a.dir, keyring.FileName))
	if err != nil {
		t.Fatal(err)
	}
	a.stop()
	b.stop()
	a.start()

	logs := a.logs.String() + b.logs.String()
	secrets := map[string]string{
		"el token": c.secret, "la clave de idempotencia": key, "el mensaje": msg, "el título": "titulo-de-prueba",
		"la contraseña": testPassword, "la invitación": invite, "el token del bot": testBotToken,
		"cluster.key": strings.TrimSpace(created.KeyFile.Content),
	}
	for i, k := range keysIn(t, clusterKey) {
		secrets[fmt.Sprintf("la clave del clúster %d", i)] = k
	}
	mustNotContain(t, logs, secrets)
	if !strings.Contains(logs, model.MessageID(c.tokenID, key)) {
		t.Error("el registro no identifica el mensaje")
	}
}

// keysIn extrae las claves base64 de un cluster.key.
func keysIn(t *testing.T, raw []byte) []string {
	t.Helper()
	var out []string
	for _, field := range bytes.FieldsFunc(raw, func(r rune) bool { return r == '"' }) {
		if len(field) == 44 && field[43] == '=' {
			out = append(out, string(field))
		}
	}
	if len(out) == 0 {
		t.Fatal("no se encontraron claves en cluster.key")
	}
	return out
}
