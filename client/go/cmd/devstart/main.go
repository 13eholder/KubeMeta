package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"math"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	kubemeta "github.com/13eholder/KubeMeta/client/api/kubemeta"
	clientv3 "github.com/13eholder/KubeMeta/client/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const defaultBasePort = 2379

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

type launchOptions struct {
	replicas int
	basePort int
}

func (o launchOptions) validate() error {
	if o.replicas < 1 {
		return fmt.Errorf("replicas must be positive")
	}
	if o.basePort < 1 || o.basePort > 65533 || o.replicas > (65535-o.basePort-2)/3+1 {
		return fmt.Errorf("base-port and replicas exceed the TCP port range")
	}
	return nil
}

func (o launchOptions) schedulerAddress() string {
	return fmt.Sprintf("127.0.0.1:%d", o.basePort+1)
}

func (o launchOptions) clientAddress(index int) string {
	return fmt.Sprintf("127.0.0.1:%d", o.basePort+3*index)
}

func (o launchOptions) peerAddress(index int) string {
	return fmt.Sprintf("127.0.0.1:%d", o.basePort+3*index+2)
}

func main() {
	var options launchOptions
	flag.IntVar(&options.replicas, "replicas", 3, "Store节点数量")
	flag.IntVar(&options.basePort, "base-port", defaultBasePort, "独立TCP端口区间的起始端口")
	flag.Parse()
	err := run(options)
	if errors.Is(err, errInterrupted) {
		err = nil
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "devstart failed: %v\n", err)
		os.Exit(1)
	}
}

func run(options launchOptions) error {
	if err := options.validate(); err != nil {
		return err
	}
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments")
	}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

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
	exits := make(chan *child, options.replicas+1)
	children := make([]*child, 0, options.replicas+1)
	defer func() {
		for index := len(children) - 1; index >= 0; index-- {
			children[index].stop()
		}
	}()
	schedulerWork := filepath.Join(workDir, "scheduler-work")
	if err := writeConfig(
		filepath.Join(schedulerWork, "scheduler", "config", "config.toml"),
		renderSchedulerConfig(clusterID, filepath.Join(schedulerWork, "data"), options),
	); err != nil {
		return err
	}
	scheduler := newChild("scheduler", schedulerBinary, schedulerWork, exits)
	children = append(children, scheduler)
	for index := 0; index < options.replicas; index++ {
		if err := interrupted(sigCh); err != nil {
			return err
		}
		serverWork := filepath.Join(workDir, fmt.Sprintf("server-%d-work", index))
		if err := writeConfig(
			filepath.Join(serverWork, "server", "config", "config.toml"),
			renderServerConfig(filepath.Join(serverWork, "data"), filepath.Join(serverWork, "snap"), options, index),
		); err != nil {
			return err
		}
		children = append(children, newChild(fmt.Sprintf("server-%d", index), serverBinary, serverWork, exits))
	}
	if err := scheduler.start(); err != nil {
		return fmt.Errorf("spawn scheduler: %w", err)
	}
	if err := waitSchedulerReady(scheduler, clusterID, options, sigCh); err != nil {
		return err
	}
	for _, server := range children[1:] {
		if err := interrupted(sigCh); err != nil {
			return err
		}
		if err := server.start(); err != nil {
			return fmt.Errorf("spawn %s: %w", server.name, err)
		}
	}
	proof, err := waitServersReady(children, clusterID, options, sigCh)
	if err != nil {
		return err
	}
	fmt.Printf("cluster_id=%d\nscheduler_address=%s\nscheduler_pid=%d\nreplicas=%d\nwork_dir=%s\n",
		clusterID, options.schedulerAddress(), scheduler.cmd.Process.Pid, options.replicas, workDir)
	for index, server := range children[1:] {
		fmt.Printf("server[%d]_pid=%d client_address=%s peer_address=%s bootstrap=%t data_dir=%s snap_dir=%s\n",
			index, server.cmd.Process.Pid, options.clientAddress(index), options.peerAddress(index), index == 0,
			filepath.Join(server.cmd.Dir, "data"), filepath.Join(server.cmd.Dir, "snap"))
	}
	fmt.Printf("region_id=%d leader_peer_id=%d leader_store_id=%d leader_client_address=%s\nrange_cas_revision=%d\n",
		proof.regionID, proof.leaderPeer, proof.leaderStore, proof.clientAddress, proof.revision)
	select {
	case sig := <-sigCh:
		fmt.Printf("received %s; stopping children\n", sig)
		return errInterrupted
	case exited := <-exits:
		return fmt.Errorf("%s exited: %v", exited.name, exited.waitErr())
	}
}

func writeConfig(path string, contents []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create config directory %s: %w", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, contents, 0o644); err != nil {
		return fmt.Errorf("write config %s: %w", path, err)
	}
	return nil
}

type child struct {
	name  string
	cmd   *exec.Cmd
	done  chan struct{}
	err   error
	exits chan<- *child
}

func newChild(name, binary, dir string, exits chan<- *child) *child {
	cmd := exec.Command(binary)
	cmd.Dir = dir
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return &child{name: name, cmd: cmd, exits: exits}
}

func (c *child) start() error {
	if err := c.cmd.Start(); err != nil {
		return err
	}
	c.done = make(chan struct{})
	go func() {
		c.err = c.cmd.Wait()
		close(c.done)
		c.exits <- c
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
	if err := c.cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		fmt.Fprintf(os.Stderr, "shutdown.signal_error child=%s: %v\n", c.name, err)
	}
	select {
	case <-c.done:
		return
	case <-time.After(stopGrace):
	}
	if err := c.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		fmt.Fprintf(os.Stderr, "shutdown.kill_error child=%s: %v\n", c.name, err)
	}
	select {
	case <-c.done:
	case <-time.After(stopGrace):
	}
}

func waitSchedulerReady(scheduler *child, clusterID uint64, options launchOptions, sigCh chan os.Signal) error {
	conn, err := grpc.NewClient(options.schedulerAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dial scheduler endpoint: %w", err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "connection.close_failed phase=scheduler_readiness: %v\n", err)
		}
	}()
	client := kubemeta.NewSchedulerClient(conn)
	return waitReady("scheduler readiness", sigCh, []*child{scheduler}, func(ctx context.Context) bool {
		response, err := client.GetMembers(ctx, &kubemeta.GetMembersRequest{})
		return err == nil && responseOK(response.GetHeader(), clusterID)
	})
}

type clusterReadiness struct {
	regionID      uint64
	leaderPeer    uint64
	leaderStore   uint64
	clientAddress string
	revision      int64
}

func waitServersReady(children []*child, clusterID uint64, options launchOptions, sigCh chan os.Signal) (clusterReadiness, error) {
	conn, err := grpc.NewClient(options.schedulerAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return clusterReadiness{}, fmt.Errorf("dial scheduler route endpoint: %w", err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "connection.close_failed phase=route_readiness: %v\n", err)
		}
	}()
	control := kubemeta.NewSchedulerClient(conn)
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{options.schedulerAddress()}, DialTimeout: probeTimeout})
	if err != nil {
		return clusterReadiness{}, fmt.Errorf("create data client: %w", err)
	}
	defer client.Close()
	const key = "/registry/devstart/readiness"
	value := fmt.Sprintf("devstart-%d", clusterID)
	var proof clusterReadiness
	err = waitReady("cluster Range/CAS readiness", sigCh, children, func(ctx context.Context) bool {
		routeResponse, err := control.GetRegion(ctx, &kubemeta.GetRegionRequest{
			Header: &kubemeta.RequestHeader{ClusterId: clusterID}, Key: []byte(key),
		})
		if err != nil || !responseOK(routeResponse.GetHeader(), clusterID) {
			return false
		}
		route := routeResponse.GetRoute()
		if route.GetRegion() == nil || len(route.GetRegion().GetPeers()) != options.replicas || route.GetLeader().GetStoreId() == 0 {
			return false
		}
		leaderStore := route.GetLeader().GetStoreId()
		storeResponse, err := control.GetStore(ctx, &kubemeta.GetStoreRequest{
			Header: &kubemeta.RequestHeader{ClusterId: clusterID}, StoreId: leaderStore,
		})
		if err != nil || !responseOK(storeResponse.GetHeader(), clusterID) {
			return false
		}
		clientAddress := storeResponse.GetStore().GetClientAddress()
		if clientAddress == "" {
			return false
		}
		dialer := net.Dialer{Timeout: probeTimeout}
		for index := 0; index < options.replicas; index++ {
			connection, err := dialer.DialContext(ctx, "tcp", options.clientAddress(index))
			if err != nil {
				return false
			}
			connection.Close()
		}
		before, err := client.Get(ctx, key)
		if err != nil || len(before.Kvs) > 1 {
			return false
		}
		var previous int64
		if len(before.Kvs) == 1 {
			previous = before.Kvs[0].ModRevision
		}
		written, err := client.KV.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(key), "=", previous)).
			Then(clientv3.OpPut(key, value)).Commit()
		if err != nil || !written.Succeeded || written.Header.MemberId != leaderStore {
			return false
		}
		after, err := client.Get(ctx, key)
		if err != nil || after.Header.MemberId != leaderStore || len(after.Kvs) != 1 {
			return false
		}
		if string(after.Kvs[0].Value) != value || after.Kvs[0].ModRevision != written.Header.Revision {
			return false
		}
		proof = clusterReadiness{
			regionID: route.GetRegion().GetRegionId(), leaderPeer: route.GetLeader().GetPeerId(),
			leaderStore: leaderStore, clientAddress: clientAddress, revision: written.Header.Revision,
		}
		return true
	})
	return proof, err
}

func responseOK(header *kubemeta.ResponseHeader, clusterID uint64) bool {
	return header != nil && header.GetError() == nil && header.GetClusterId() == clusterID
}

func waitReady(stage string, sigCh chan os.Signal, children []*child, probe func(context.Context) bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), readinessBudget)
	defer cancel()
	ticker := time.NewTicker(probeInterval)
	defer ticker.Stop()
	for {
		if err := interrupted(sigCh); err != nil {
			return err
		}
		if err := ensureAlive(stage, children); err != nil {
			return err
		}
		probeCtx, stop := context.WithTimeout(ctx, probeTimeout)
		ready := probe(probeCtx)
		stop()
		if ready && ctx.Err() == nil {
			return ensureAlive(stage, children)
		}
		select {
		case sig := <-sigCh:
			fmt.Printf("received %s; stopping children\n", sig)
			return errInterrupted
		case <-ctx.Done():
			return fmt.Errorf("timeout waiting for %s after %s", stage, readinessBudget)
		case <-ticker.C:
		}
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

func renderSchedulerConfig(clusterID uint64, dataDir string, options launchOptions) []byte {
	return []byte(fmt.Sprintf(
		"cluster_id = %d\nlisten_address = %q\nadvertise_address = %q\ndata_dir = %q\n",
		clusterID, options.schedulerAddress(), options.schedulerAddress(), dataDir,
	))
}

func renderServerConfig(dataDir, snapDir string, options launchOptions, index int) []byte {
	return []byte(fmt.Sprintf(`[network]
client_address = %q
peer_address = %q

[scheduler]
endpoint = %q

[node]
command_timeout_ms = 3000
admission_permits = 128

[cluster]
replicas = %d
bootstrap = %t

[storage]
data_dir = %q
snap_dir = %q
`, options.clientAddress(index), options.peerAddress(index), options.schedulerAddress(),
		options.replicas, index == 0, dataDir, snapDir))
}

func removeWorkDir(path string) {
	if err := os.RemoveAll(path); err != nil {
		fmt.Fprintf(os.Stderr, "remove work directory %s: %v\n", path, err)
		return
	}
	fmt.Printf("removed work directory %s\n", path)
}
