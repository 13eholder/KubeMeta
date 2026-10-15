package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	kubemeta "github.com/13eholder/KubeMeta/client/api/kubemeta"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	schedulerPort = 2380
	clientPort    = 2379
	peerPort      = 2381
)

const (
	schedulerBinaryEnv = "KUBEMETA_DEVSTART_SCHEDULER_BIN"
	serverBinaryEnv    = "KUBEMETA_DEVSTART_SERVER_BIN"
)

const (
	readinessBudget = 30 * time.Second
	probeInterval   = 50 * time.Millisecond
	probeTimeout    = time.Second
	stopGrace       = 10 * time.Second
)

var errInterrupted = errors.New("interrupted")

func main() {
	err := run()
	if errors.Is(err, errInterrupted) {
		err = nil
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "devstart failed: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	clusterID, err := newClusterID()
	if err != nil {
		return err
	}
	workDir, err := os.MkdirTemp("", "kubemeta-devstart-")
	if err != nil {
		return fmt.Errorf("create work directory: %w", err)
	}
	defer removeWorkDir(workDir)

	schedulerBinary, err := resolveBinary(schedulerBinaryEnv, "scheduler")
	if err != nil {
		return err
	}
	serverBinary, err := resolveBinary(serverBinaryEnv, "server")
	if err != nil {
		return err
	}

	schedulerWork := filepath.Join(workDir, "scheduler-work")
	serverWork := filepath.Join(workDir, "server-work")
	schedulerConfig := filepath.Join(schedulerWork, "scheduler", "config", "config.toml")
	serverConfig := filepath.Join(serverWork, "server", "config", "config.toml")
	schedulerData := filepath.Join(schedulerWork, "data")
	serverData := filepath.Join(serverWork, "data")
	serverSnap := filepath.Join(serverWork, "snap")

	if err := os.MkdirAll(filepath.Dir(schedulerConfig), 0o755); err != nil {
		return fmt.Errorf("create scheduler config directory: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(serverConfig), 0o755); err != nil {
		return fmt.Errorf("create server config directory: %w", err)
	}
	if err := os.WriteFile(schedulerConfig, renderSchedulerConfig(clusterID, schedulerData), 0o644); err != nil {
		return fmt.Errorf("write scheduler config: %w", err)
	}
	if err := os.WriteFile(serverConfig, renderServerConfig(serverData, serverSnap), 0o644); err != nil {
		return fmt.Errorf("write server config: %w", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	scheduler := newChild("scheduler", schedulerBinary, schedulerWork)
	defer scheduler.stop()
	if err := scheduler.start(); err != nil {
		return fmt.Errorf("spawn scheduler: %w", err)
	}
	if err := waitSchedulerReady(scheduler, clusterID, sigCh); err != nil {
		return err
	}

	server := newChild("server", serverBinary, serverWork)
	defer server.stop()
	if err := server.start(); err != nil {
		return fmt.Errorf("spawn server: %w", err)
	}
	if err := waitServerReady(server, scheduler, clusterID, sigCh); err != nil {
		return err
	}

	fmt.Printf(
		"cluster_id=%d\nscheduler_url=%s\nclient_url=%s\nwork_dir=%s\n",
		clusterID,
		schedulerURL(),
		clientURL(),
		workDir,
	)

	select {
	case sig := <-sigCh:
		fmt.Printf("received %s; stopping children\n", sig)
		return errInterrupted
	case <-scheduler.done:
		return fmt.Errorf("scheduler exited: %v", scheduler.waitErr())
	case <-server.done:
		return fmt.Errorf("server exited: %v", server.waitErr())
	}
}

type child struct {
	name string
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func newChild(name, binary, dir string) *child {
	cmd := exec.Command(binary)
	cmd.Dir = dir
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return &child{name: name, cmd: cmd}
}

func (c *child) start() error {
	if err := c.cmd.Start(); err != nil {
		return err
	}
	c.done = make(chan struct{})
	go func() {
		c.err = c.cmd.Wait()
		close(c.done)
	}()
	return nil
}

func (c *child) alive() bool {
	if c.done == nil {
		return false
	}
	select {
	case <-c.done:
		return false
	default:
		return true
	}
}

func (c *child) waitErr() error {
	if c.done == nil {
		return errors.New("not started")
	}
	<-c.done
	return c.err
}

func (c *child) stop() {
	if c.cmd.Process == nil || c.done == nil {
		return
	}
	select {
	case <-c.done:
		return
	default:
	}
	_ = c.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-c.done:
		return
	case <-time.After(stopGrace):
	}
	_ = c.cmd.Process.Kill()
	select {
	case <-c.done:
	case <-time.After(stopGrace):
	}
}

func waitSchedulerReady(scheduler *child, clusterID uint64, sigCh chan os.Signal) error {
	conn, err := grpc.NewClient(schedulerAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dial scheduler endpoint: %w", err)
	}
	defer conn.Close()
	client := kubemeta.NewSchedulerClient(conn)
	return waitReady("scheduler readiness", sigCh, []*child{scheduler}, func() bool {
		return schedulerReady(clusterID, client)
	})
}

func waitServerReady(server, scheduler *child, clusterID uint64, sigCh chan os.Signal) error {
	conn, err := grpc.NewClient(clientAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dial client endpoint: %w", err)
	}
	defer conn.Close()
	client := kubemeta.NewKvClient(conn)
	return waitReady("server readiness", sigCh, []*child{server, scheduler}, func() bool {
		return serverReady(clusterID, client)
	})
}

func waitReady(stage string, sigCh chan os.Signal, children []*child, probe func() bool) error {
	deadline := time.Now().Add(readinessBudget)
	for {
		if err := interrupted(sigCh); err != nil {
			return err
		}
		if err := ensureAlive(stage, children); err != nil {
			return err
		}
		if probe() {
			return ensureAlive(stage, children)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for %s after %s", stage, readinessBudget)
		}
		time.Sleep(probeInterval)
	}
}

func ensureAlive(stage string, children []*child) error {
	for _, c := range children {
		if !c.alive() {
			return fmt.Errorf("%s exited during %s: %v", c.name, stage, c.waitErr())
		}
	}
	return nil
}

func interrupted(sigCh chan os.Signal) error {
	select {
	case sig := <-sigCh:
		fmt.Printf("received %s; stopping children\n", sig)
		return errInterrupted
	default:
		return nil
	}
}

func schedulerReady(clusterID uint64, client kubemeta.SchedulerClient) bool {
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	response, err := client.GetMembers(ctx, &kubemeta.GetMembersRequest{})
	if err != nil {
		return false
	}
	header := response.GetHeader()
	return header != nil && header.GetError() == nil && header.GetClusterId() == clusterID
}

func serverReady(clusterID uint64, client kubemeta.KvClient) bool {
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	response, err := client.Range(ctx, &kubemeta.RangeRequest{
		Header: &kubemeta.RequestHeader{ClusterId: clusterID},
		Context: &kubemeta.RegionContext{
			RegionId: 0,
			Epoch:    &kubemeta.RegionEpoch{Version: 1, ConfVer: 1},
		},
		Range: &kubemeta.KeyRange{
			Kind: &kubemeta.KeyRange_PointKey{PointKey: []byte("/registry/health")},
		},
	})
	if err != nil {
		return false
	}
	header := response.GetHeader()
	return header != nil && header.GetClusterId() == clusterID && header.GetError() != nil
}

func newClusterID() (uint64, error) {
	var raw [8]byte
	for {
		if _, err := rand.Read(raw[:]); err != nil {
			return 0, fmt.Errorf("generate cluster id: %w", err)
		}
		id := binary.LittleEndian.Uint64(raw[:])
		if id != 0 && id != math.MaxUint64 {
			return id, nil
		}
	}
}

func resolveBinary(envKey, name string) (string, error) {
	if override := os.Getenv(envKey); override != "" {
		return override, nil
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	origin := dir
	for {
		candidate := filepath.Join(dir, "target", "debug", name)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf(
				"%s binary not found under any target/debug above %s; build it with cargo or set %s",
				name,
				origin,
				envKey,
			)
		}
		dir = parent
	}
}

func renderSchedulerConfig(clusterID uint64, dataDir string) []byte {
	return []byte(fmt.Sprintf(
		"cluster_id = %d\nlisten_address = %q\nadvertise_url = %q\ndata_dir = %q\n",
		clusterID,
		schedulerAddress(),
		schedulerURL(),
		dataDir,
	))
}

func renderServerConfig(dataDir, snapDir string) []byte {
	return []byte(fmt.Sprintf(`[network]
client_listen_address = %q
client_url = %q
peer_url = %q

[scheduler]
endpoint = %q

[node]
command_timeout_ms = 3000
admission_permits = 128

[storage]
data_dir = %q
snap_dir = %q
`, clientAddress(), clientURL(), peerURL(), schedulerURL(), dataDir, snapDir))
}

func schedulerAddress() string {
	return fmt.Sprintf("127.0.0.1:%d", schedulerPort)
}

func schedulerURL() string {
	return "http://" + schedulerAddress()
}

func clientAddress() string {
	return fmt.Sprintf("127.0.0.1:%d", clientPort)
}

func clientURL() string {
	return "http://" + clientAddress()
}

func peerURL() string {
	return fmt.Sprintf("http://127.0.0.1:%d", peerPort)
}

func removeWorkDir(path string) {
	if err := os.RemoveAll(path); err != nil {
		fmt.Fprintf(os.Stderr, "remove work directory %s: %v\n", path, err)
		return
	}
	fmt.Printf("removed work directory %s\n", path)
}
