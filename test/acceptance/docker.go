package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const alpineImage = "golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa"

type dockerEnv struct {
	runID      string
	label      string
	image      string
	fakesImage string
	logsDir    string
	keep       bool

	mu          sync.Mutex
	cleanupOnce sync.Once
	containers  []string
	networks    []string
	volumes     []string

	scenario     string
	nodeLogFiles map[string]string // contenedor de nodo → archivo de log
	store        *nodeLogStore
	subnets      *atomic.Uint64 // subredes explícitas ya probadas en la ejecución
}

func newDockerEnv(runID, image, fakesImage, logsDir string, keep bool) *dockerEnv {
	return &dockerEnv{
		runID:      runID,
		label:      "heraldmesh.test=" + runID,
		image:      image,
		fakesImage: fakesImage,
		logsDir:    logsDir,
		keep:       keep,

		nodeLogFiles: make(map[string]string),
		store:        &nodeLogStore{files: make(map[string]bool)},
		subnets:      &atomic.Uint64{},
	}
}

func (d *dockerEnv) run(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		return stdout.String(), fmt.Errorf("docker %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(stdout.String()), nil
}

func (d *dockerEnv) buildFakesImage(ctx context.Context, repoRoot string) error {
	dockerfile := filepath.Join(repoRoot, "test", "fakes", "Dockerfile")
	_, err := d.run(ctx, "build", "--label", "heraldmesh=true", "--label", d.label, "-f", dockerfile, "-t", d.fakesImage, repoRoot)
	return err
}

func (d *dockerEnv) createNetwork(ctx context.Context, name string) (string, error) {
	full := fmt.Sprintf("hm-%s-%s", d.runID, name)
	d.track(&d.networks, full)
	create := []string{"--label", "heraldmesh=true", "--label", d.label, full}
	_, err := d.run(ctx, append([]string{"network", "create"}, create...)...)
	if err != nil && poolsExhausted(err) {
		err = d.createNetworkWithSubnet(ctx, create)
	}
	if err != nil {
		return "", err
	}
	return full, nil
}

func poolsExhausted(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "predefined address pools") || strings.Contains(msg, "non-overlapping IPv4 address pool")
}

// createNetworkWithSubnet pide una subred explícita cuando Docker ya repartió todos sus rangos predefinidos (unas 30
// redes en total, contando las de otros proyectos): con 4 escenarios a la vez pueden no caber.
func (d *dockerEnv) createNetworkWithSubnet(ctx context.Context, create []string) error {
	// El punto de partida depende de la ejecución para que dos a la vez no prueben las mismas subredes.
	start, _ := strconv.ParseUint(d.runID, 16, 64)
	var err error
	for range 256 {
		subnet := fmt.Sprintf("10.213.%d.0/24", (start+d.subnets.Add(1))%256)
		_, err = d.run(ctx, append([]string{"network", "create", "--subnet", subnet}, create...)...)
		if err == nil || !strings.Contains(err.Error(), "overlap") {
			break
		}
	}
	return err
}

func (d *dockerEnv) connectNetwork(ctx context.Context, network, container string, aliases ...string) error {
	args := []string{"network", "connect"}
	for _, a := range aliases {
		args = append(args, "--alias", a)
	}
	args = append(args, network, container)
	_, err := d.run(ctx, args...)
	return err
}

func (d *dockerEnv) disconnectNetwork(ctx context.Context, network, container string) error {
	_, err := d.run(ctx, "network", "disconnect", "--force", network, container)
	return err
}

func (d *dockerEnv) createVolume(ctx context.Context, name string) (string, error) {
	full := fmt.Sprintf("hm-%s-%s", d.runID, name)
	d.track(&d.volumes, full)
	if _, err := d.run(ctx, "volume", "create", "--label", "heraldmesh=true", "--label", d.label, full); err != nil {
		return "", err
	}
	return full, nil
}

func (d *dockerEnv) createTmpfsVolume(ctx context.Context, name, size string) (string, error) {
	full := fmt.Sprintf("hm-%s-%s", d.runID, name)
	d.track(&d.volumes, full)
	if _, err := d.run(ctx,
		"volume", "create",
		"--driver", "local",
		"--opt", "type=tmpfs",
		"--opt", "device=tmpfs",
		"--opt", "o=size="+size+",mode=1777",
		"--label", "heraldmesh=true",
		"--label", d.label,
		full,
	); err != nil {
		return "", err
	}
	return full, nil
}

// fillVolumeToFull llena un volumen tmpfs compartido mediante un contenedor auxiliar y comprueba que no queda espacio.
func (d *dockerEnv) fillVolumeToFull(ctx context.Context, volume string) error {
	script := `set -e
dd if=/dev/zero of=/vol/fill.bin bs=65536 2>/tmp/dd.err || true
if ! grep -qi "no space left" /tmp/dd.err; then
  cat /tmp/dd.err >&2
  exit 1
fi
avail=$(df -k /vol | awk 'NR==2{print $4}')
if [ "${avail:-1}" -gt 4 ]; then
  echo "espacio libre inesperado en /vol: ${avail}K" >&2
  exit 1
fi`
	_, err := d.run(ctx,
		"run", "--rm",
		"--label", "heraldmesh=true",
		"--label", d.label,
		"--user", "0",
		"-v", volume+":/vol",
		alpineImage,
		"sh", "-c", script,
	)
	return err
}

func (d *dockerEnv) chownVolume(ctx context.Context, volume, owner string) error {
	_, err := d.run(ctx,
		"run", "--rm",
		"--label", "heraldmesh=true",
		"--label", d.label,
		"--user", "0",
		"-v", volume+":/vol",
		alpineImage,
		"chown", "-R", owner, "/vol",
	)
	return err
}

func (d *dockerEnv) writeVolumeFile(ctx context.Context, volume, filePath string, sizeMB int) error {
	script := fmt.Sprintf("dd if=/dev/zero of=/vol/%s bs=1048576 count=%d 2>/dev/null || true", filePath, sizeMB)
	_, err := d.run(ctx,
		"run", "--rm",
		"--label", "heraldmesh=true",
		"--label", d.label,
		"--user", "0",
		"-v", volume+":/vol",
		alpineImage,
		"sh", "-c", script,
	)
	return err
}

func (d *dockerEnv) startFakes(ctx context.Context, name, certVolume, network string) (containerName string, controlURL string, err error) {
	full := fmt.Sprintf("hm-%s-%s", d.runID, name)
	args := []string{
		"run", "-d",
		"--name", full,
		"--label", "heraldmesh=true",
		"--label", d.label,
		"--network", network,
		"--network-alias", "api.telegram.org",
		"--network-alias", "smtp.lab",
		"--network-alias", "canales",
		"-v", certVolume + ":/certs",
		"-p", "127.0.0.1:0:8090",
		d.fakesImage,
	}
	d.track(&d.containers, full)
	if _, err := d.run(ctx, args...); err != nil {
		return "", "", err
	}
	port, err := d.mappedPort(ctx, full, "8090/tcp")
	if err != nil {
		return "", "", err
	}
	return full, "http://127.0.0.1:" + port, nil
}

type nodeSpec struct {
	name       string
	certVolume string
	dataVolume string
	dataMount  string // alternativa a dataVolume (ej. tmpfs o ro)
	chanNet    string
	meshNet    string
	meshAlias  string
	readOnly   bool
	extraArgs  []string
}

type runningNode struct {
	name      string
	container string
	publicURL string
	adminURL  string
	meshAlias string
	chanNet   string
	meshNet   string
}

func (d *dockerEnv) startNode(ctx context.Context, spec nodeSpec) (*runningNode, error) {
	full := fmt.Sprintf("hm-%s-%s", d.runID, spec.name)
	args := []string{
		"run", "-d",
		"--name", full,
		"--label", "heraldmesh=true",
		"--label", d.label,
		"--network", spec.chanNet,
		"-e", "SSL_CERT_FILE=/certs/ca.crt",
		"-v", spec.certVolume + ":/certs:ro",
		"-p", "127.0.0.1:0:8080",
		"-p", "127.0.0.1:0:8081",
	}
	if spec.dataMount != "" {
		args = append(args, "--mount", spec.dataMount)
	} else if spec.dataVolume != "" {
		mode := ""
		if spec.readOnly {
			mode = ":ro"
		}
		args = append(args, "-v", spec.dataVolume+":/data"+mode)
	}
	args = append(args, d.image)
	args = append(args, spec.extraArgs...)

	d.track(&d.containers, full)
	if _, err := d.run(ctx, args...); err != nil {
		return nil, err
	}
	logFile := d.store.register(d.scenarioLogsDir(), full)
	d.mu.Lock()
	d.nodeLogFiles[full] = logFile
	d.mu.Unlock()

	if spec.meshNet != "" {
		alias := spec.meshAlias
		if alias == "" {
			alias = spec.name
		}
		if err := d.connectNetwork(ctx, spec.meshNet, full, alias); err != nil {
			return nil, err
		}
	}

	pubPort, err := d.mappedPort(ctx, full, "8080/tcp")
	if err != nil {
		return nil, err
	}
	admPort, err := d.mappedPort(ctx, full, "8081/tcp")
	if err != nil {
		return nil, err
	}

	return &runningNode{
		name:      spec.name,
		container: full,
		publicURL: "http://127.0.0.1:" + pubPort,
		adminURL:  "http://127.0.0.1:" + admPort,
		meshAlias: spec.meshAlias,
		chanNet:   spec.chanNet,
		meshNet:   spec.meshNet,
	}, nil
}

func (d *dockerEnv) mappedPort(ctx context.Context, container, containerPort string) (string, error) {
	out, err := d.run(ctx, "port", container, containerPort)
	if err != nil {
		return "", err
	}
	line := strings.Split(out, "\n")[0]
	idx := strings.LastIndexByte(line, ':')
	if idx < 0 {
		return "", fmt.Errorf("puerto inválido %q", out)
	}
	return strings.TrimSpace(line[idx+1:]), nil
}

func (d *dockerEnv) refreshNodePorts(ctx context.Context, n *runningNode) error {
	pubPort, err := d.mappedPort(ctx, n.container, "8080/tcp")
	if err != nil {
		return err
	}
	admPort, err := d.mappedPort(ctx, n.container, "8081/tcp")
	if err != nil {
		return err
	}
	n.publicURL = "http://127.0.0.1:" + pubPort
	n.adminURL = "http://127.0.0.1:" + admPort
	return nil
}

func (d *dockerEnv) logs(ctx context.Context, container string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", "logs", container)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("docker logs %s: %w", container, err)
	}
	return out.String(), nil
}

func (d *dockerEnv) copyFrom(ctx context.Context, container, srcPath string) ([]byte, error) {
	tmpDir, err := os.MkdirTemp("", "hm-cp-*")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	dst := filepath.Join(tmpDir, filepath.Base(srcPath))
	if _, err := d.run(ctx, "cp", container+":"+srcPath, dst); err != nil {
		return nil, err
	}
	return os.ReadFile(dst)
}

func (d *dockerEnv) copyTo(ctx context.Context, container, dstPath string, content []byte) error {
	tmpDir, err := os.MkdirTemp("", "hm-cp-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	src := filepath.Join(tmpDir, filepath.Base(dstPath))
	if err := os.WriteFile(src, content, 0o600); err != nil {
		return err
	}
	_, err = d.run(ctx, "cp", src, container+":"+dstPath)
	return err
}

// cleanup elimina exclusivamente los recursos etiquetados con el runID de esta ejecución.
func (d *dockerEnv) cleanup() {
	if d.keep {
		return
	}
	d.cleanupOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()

		filter := "label=" + d.label
		if out, err := d.run(ctx, "ps", "-aq", "--filter", filter); err == nil && out != "" {
			for _, id := range strings.Fields(out) {
				_, _ = d.run(ctx, "rm", "-f", id)
			}
		}
		if out, err := d.run(ctx, "network", "ls", "-q", "--filter", filter); err == nil && out != "" {
			for _, id := range strings.Fields(out) {
				_, _ = d.run(ctx, "network", "rm", id)
			}
		}
		if out, err := d.run(ctx, "volume", "ls", "-q", "--filter", filter); err == nil && out != "" {
			for _, id := range strings.Fields(out) {
				_, _ = d.run(ctx, "volume", "rm", id)
			}
		}
		if d.fakesImage != "" {
			if out, err := d.run(ctx, "images", "-q", "--filter", filter); err == nil && out != "" {
				for _, id := range strings.Fields(out) {
					_, _ = d.run(ctx, "rmi", "-f", id)
				}
			}
		}
	})
}

func (d *dockerEnv) inspectContainer(ctx context.Context, container string) (startedAt string, restartCount int, exitCode int, err error) {
	out, err := d.run(ctx, "inspect", "--format", "{{json .State}}|{{.RestartCount}}", container)
	if err != nil {
		return "", 0, 0, err
	}
	parts := strings.SplitN(out, "|", 2)
	if len(parts) != 2 {
		return "", 0, 0, fmt.Errorf("salida inspect inesperada: %q", out)
	}
	var st struct {
		StartedAt string `json:"StartedAt"`
		ExitCode  int    `json:"ExitCode"`
	}
	if err := json.Unmarshal([]byte(parts[0]), &st); err != nil {
		return "", 0, 0, fmt.Errorf("parsear estado inspect: %w", err)
	}
	if _, err := fmt.Sscanf(strings.TrimSpace(parts[1]), "%d", &restartCount); err != nil {
		return "", 0, 0, fmt.Errorf("parsear RestartCount: %w", err)
	}
	return st.StartedAt, restartCount, st.ExitCode, nil
}

func extractSetupCode(logs string) (string, bool) {
	for _, line := range strings.Split(logs, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var entry struct {
			Msg       string `json:"msg"`
			SetupCode string `json:"setup_code"`
		}
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry.SetupCode != "" && entry.Msg == "codigo de configuracion" {
			return entry.SetupCode, true
		}
	}
	return "", false
}
