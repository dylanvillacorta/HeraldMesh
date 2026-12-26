package main

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// El binario de pruebas hace de «docker» o del programa de aceptación cuando se le invoca así.
func TestMain(m *testing.M) {
	if strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe") == "docker" {
		os.Exit(fakeDocker(os.Args[1:]))
	}
	if os.Getenv("HM_RUN_MAIN") == "1" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// fakeDocker anota cada orden, falla la indicada y simula que queda un recurso de cada tipo.
func fakeDocker(args []string) int {
	line := strings.Join(args, " ")
	f, err := os.OpenFile(os.Getenv("FAKE_DOCKER_LOG"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return 3
	}
	defer f.Close()
	if _, err := f.WriteString(line + "\n"); err != nil {
		return 3
	}
	if fail := os.Getenv("FAKE_DOCKER_FAIL"); fail != "" && strings.HasPrefix(line, fail) {
		_, _ = os.Stderr.WriteString(os.Getenv("FAKE_DOCKER_STDERR") + "\n")
		return 1
	}
	if rest, ok := strings.CutPrefix(line, "port "); ok && rest != "" {
		_, _ = os.Stdout.WriteString("127.0.0.1:12345\n")
	}
	if name, ok := strings.CutPrefix(line, "logs "); ok {
		// Una parte por cada salida: deben guardarse las dos.
		_, _ = os.Stdout.WriteString("stdout de " + name + "\n")
		_, _ = os.Stderr.WriteString("stderr de " + name + " " + os.Getenv("FAKE_DOCKER_SECRET") + "\n")
	}
	for prefix, id := range map[string]string{"ps -aq": "c-resto", "network ls -q": "n-resto", "volume ls -q": "v-resto", "images -q": "i-resto"} {
		if strings.HasPrefix(line, prefix) {
			_, _ = os.Stdout.WriteString(id + "\n")
		}
	}
	return 0
}

// installFakeDocker deja el docker falso como único «docker» del PATH y devuelve su registro.
func installFakeDocker(t *testing.T) (binDir, logFile string) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	binDir = t.TempDir()
	name := "docker"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	src, err := os.Open(self)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	dst, err := os.OpenFile(filepath.Join(binDir, name), os.O_CREATE|os.O_WRONLY, 0o755)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(dst, src); err != nil {
		t.Fatal(err)
	}
	if err := dst.Close(); err != nil {
		t.Fatal(err)
	}
	return binDir, filepath.Join(t.TempDir(), "docker.log")
}

func TestCleanupAfterFailure(t *testing.T) {
	// Raíz sin deploy/worker: el Worker se extrae de la especificación a una carpeta temporal.
	repoRoot := t.TempDir()
	spec, err := os.ReadFile(filepath.Join("..", "..", "docs", "especificacion.md"))
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"docs/especificacion.md": spec, "test/fakes/Dockerfile": []byte("FROM scratch\n")} {
		path := filepath.Join(repoRoot, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	binDir, _ := installFakeDocker(t)

	cases := []struct {
		name, fail string
		keep       bool
	}{
		{name: "falla la imagen de canales falsos", fail: "build"},
		{name: "falla un escenario", fail: "network create"},
		{name: "con -keep no borra", fail: "network create", keep: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			logFile := filepath.Join(t.TempDir(), "docker.log")
			args := []string{"-run", "^X5$", "-logs", t.TempDir()}
			if tc.keep {
				args = append(args, "-keep")
			}
			cmd := exec.Command(os.Args[0], args...)
			cmd.Dir = repoRoot
			cmd.Env = append(os.Environ(),
				"HM_RUN_MAIN=1", "FAKE_DOCKER_LOG="+logFile, "FAKE_DOCKER_FAIL="+tc.fail,
				"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
				"TMP="+tmp, "TEMP="+tmp, "TMPDIR="+tmp)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 {
				t.Fatalf("se esperaba salida 1: %v\n%s", err, out)
			}
			raw, err := os.ReadFile(logFile)
			if err != nil {
				t.Fatalf("no se llamó al docker falso: %v\n%s", err, out)
			}
			calls := string(raw)
			for _, want := range []string{"rm -f c-resto", "network rm n-resto", "volume rm v-resto", "rmi -f i-resto"} {
				if got := strings.Count(calls, want+"\n"); (tc.keep && got != 0) || (!tc.keep && got != 1) {
					t.Errorf("%q se llamó %d veces\n%s", want, got, calls)
				}
			}
			// La carpeta temporal del Worker se borra siempre: -keep solo conserva recursos de Docker.
			left, err := filepath.Glob(filepath.Join(tmp, "hm-worker-*"))
			if err != nil {
				t.Fatal(err)
			}
			if len(left) != 0 {
				t.Errorf("quedaron carpetas del Worker: %v", left)
			}
		})
	}
}

func TestCleanupRunsOnce(t *testing.T) {
	binDir, logFile := installFakeDocker(t)
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("FAKE_DOCKER_LOG", logFile)

	env := newDockerEnv("prueba", "img", "fakes", t.TempDir(), false)
	env.cleanup()
	env.cleanup()

	raw, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(raw), "ps -aq"); got != 1 {
		t.Fatalf("la limpieza corrió %d veces:\n%s", got, raw)
	}
}
