package clientv3

import (
	"context"
	"crypto/tls"
	"errors"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
)

const stubRegionID = 1

func stubRegionRoute() *native.RegionRoute {
	term := uint64(1)
	return &native.RegionRoute{
		Region: &native.Region{
			RegionId: stubRegionID,
			Range:    &native.Interval{StartKey: []byte("/registry/"), EndKey: []byte("/registry0")},
			Epoch:    &native.RegionEpoch{Version: 1, ConfVer: 1},
			Peers:    []*native.Peer{{PeerId: 1, StoreId: 1}},
		},
		Leader:     &native.Peer{PeerId: 1, StoreId: 1},
		LeaderTerm: &term,
	}
}

func stubClusterMismatch(expected, actual uint64) *native.Error {
	return &native.Error{
		Message: "cluster id mismatch",
		Kind: &native.Error_InvalidRequest{InvalidRequest: &native.InvalidRequest{
			Cause: &native.InvalidRequest_ClusterIdMismatch{ClusterIdMismatch: &native.ClusterIdMismatch{
				ExpectedClusterId: expected,
				ActualClusterId:   actual,
			}},
		}},
	}
}

func stubRegionNotFound() *native.Error {
	return &native.Error{
		Message: "region is not registered",
		Kind:    &native.Error_RegionNotFound{RegionNotFound: &native.RegionNotFound{}},
	}
}

func stubNotAdmitted() *native.Error {
	return &native.Error{
		Message: "write was not admitted",
		Kind:    &native.Error_NotAdmitted{NotAdmitted: &native.NotAdmitted{}},
	}
}

func stubOutcomeUnknown() *native.Error {
	return &native.Error{
		Message: "write outcome is unknown",
		Kind: &native.Error_OutcomeUnknown{OutcomeUnknown: &native.OutcomeUnknown{
			Cause: native.OutcomeUnknown_TIMEOUT,
		}},
	}
}

func stubNotLeader(leaderStore uint64) *native.Error {
	notLeader := &native.NotLeader{}
	if leaderStore != 0 {
		notLeader.LeaderStoreId = &leaderStore
	}
	return &native.Error{
		Message: "not the region leader",
		Kind:    &native.Error_NotLeader{NotLeader: notLeader},
	}
}

type schedulerStub struct {
	native.UnimplementedSchedulerServer

	mu             sync.Mutex
	cluster        uint64
	storeAddress   string
	storeAddresses map[uint64]string
	route          *native.RegionRoute
	regionErr      *native.Error
	leaderAbsent   int
	hang           chan struct{}
	members        int
	regions        int
	stores         int
}

func (s *schedulerStub) GetMembers(ctx context.Context, _ *native.GetMembersRequest) (*native.GetMembersResponse, error) {
	s.mu.Lock()
	s.members++
	cluster, hang := s.cluster, s.hang
	s.mu.Unlock()
	if hang != nil {
		select {
		case <-hang:
		case <-ctx.Done():
			return nil, status.Error(codes.DeadlineExceeded, "stub: get members blocked")
		}
	}
	leader := uint64(1)
	return &native.GetMembersResponse{
		Header:         &native.ResponseHeader{ClusterId: cluster},
		Members:        []*native.SchedulerMember{{Id: leader, Address: "127.0.0.1:2380"}},
		LeaderMemberId: &leader,
	}, nil
}

func (s *schedulerStub) GetRegion(_ context.Context, req *native.GetRegionRequest) (*native.GetRegionResponse, error) {
	s.mu.Lock()
	s.regions++
	cluster, route, regionErr := s.cluster, s.route, s.regionErr
	absent := s.leaderAbsent
	if absent > 0 {
		s.leaderAbsent--
	}
	s.mu.Unlock()
	if req.GetHeader().GetClusterId() != cluster {
		return &native.GetRegionResponse{Header: &native.ResponseHeader{
			ClusterId: cluster,
			Error:     stubClusterMismatch(cluster, req.GetHeader().GetClusterId()),
		}}, nil
	}
	if regionErr != nil {
		return &native.GetRegionResponse{Header: &native.ResponseHeader{ClusterId: cluster, Error: regionErr}}, nil
	}
	if route == nil {
		return &native.GetRegionResponse{Header: &native.ResponseHeader{ClusterId: cluster, Error: stubRegionNotFound()}}, nil
	}
	served := route
	if absent > 0 {
		served = proto.Clone(route).(*native.RegionRoute)
		served.Leader = nil
	}
	return &native.GetRegionResponse{Header: &native.ResponseHeader{ClusterId: cluster}, Route: served}, nil
}

func (s *schedulerStub) GetStore(_ context.Context, req *native.GetStoreRequest) (*native.GetStoreResponse, error) {
	s.mu.Lock()
	s.stores++
	cluster, address := s.cluster, s.storeAddress
	if s.storeAddresses != nil {
		if specific, ok := s.storeAddresses[req.GetStoreId()]; ok {
			address = specific
		}
	}
	s.mu.Unlock()
	if req.GetHeader().GetClusterId() != cluster {
		return &native.GetStoreResponse{Header: &native.ResponseHeader{
			ClusterId: cluster,
			Error:     stubClusterMismatch(cluster, req.GetHeader().GetClusterId()),
		}}, nil
	}
	return &native.GetStoreResponse{
		Header: &native.ResponseHeader{ClusterId: cluster},
		Store:  &native.Store{StoreId: req.GetStoreId(), ClientAddress: address, PeerAddress: "127.0.0.1:2381"},
	}, nil
}

func (s *schedulerStub) memberCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.members
}

func (s *schedulerStub) regionCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.regions
}

func (s *schedulerStub) storeCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stores
}

func (s *schedulerStub) setCluster(cluster uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cluster = cluster
}

func (s *schedulerStub) setLeaderAbsent(calls int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.leaderAbsent = calls
}

func (s *schedulerStub) setStoreAddress(storeID uint64, address string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.storeAddresses == nil {
		s.storeAddresses = make(map[uint64]string)
	}
	s.storeAddresses[storeID] = address
}

func (s *schedulerStub) setRoute(route *native.RegionRoute) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.route = route
}

type kvStub struct {
	native.UnimplementedKvServer

	mu        sync.Mutex
	cluster   uint64
	ranges    int
	casCalls  int
	rangeFn   func(ctx context.Context, call int, req *native.RangeRequest) (*native.RangeResponse, error)
	casFn     func(ctx context.Context, call int, req *native.CasRequest) (*native.CasResponse, error)
	lastRange *native.RangeRequest
	lastCas   *native.CasRequest
}

func (s *kvStub) Range(ctx context.Context, req *native.RangeRequest) (*native.RangeResponse, error) {
	s.mu.Lock()
	s.ranges++
	call := s.ranges
	fn := s.rangeFn
	s.lastRange = req
	cluster := s.cluster
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, call, req)
	}
	return &native.RangeResponse{
		Header:    &native.ResponseHeader{ClusterId: cluster},
		Execution: &native.ResultMeta{StoreId: 1, RegionId: req.GetContext().GetRegionId(), Revision: 4, RaftTerm: 1},
		Result:    &native.RangeResult{},
	}, nil
}

func (s *kvStub) CompareAndMutate(ctx context.Context, req *native.CasRequest) (*native.CasResponse, error) {
	s.mu.Lock()
	s.casCalls++
	call := s.casCalls
	fn := s.casFn
	s.lastCas = req
	cluster := s.cluster
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, call, req)
	}
	return &native.CasResponse{
		Header:    &native.ResponseHeader{ClusterId: cluster},
		Execution: &native.ResultMeta{StoreId: 1, RegionId: req.GetContext().GetRegionId(), Revision: 2, RaftTerm: 1},
		Result:    &native.CasResult{Kind: &native.CasResult_AppliedPut{AppliedPut: &native.AppliedPut{}}},
	}, nil
}

func (s *kvStub) rangeCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ranges
}

func (s *kvStub) casCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.casCalls
}

func (s *kvStub) lastRangeRequest() *native.RangeRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastRange
}

func (s *kvStub) lastCasRequest() *native.CasRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastCas
}

func (s *kvStub) setRangeFn(fn func(ctx context.Context, call int, req *native.RangeRequest) (*native.RangeResponse, error)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rangeFn = fn
}

func (s *kvStub) setCasFn(fn func(ctx context.Context, call int, req *native.CasRequest) (*native.CasResponse, error)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.casFn = fn
}

type clusterStub struct {
	scheduler *schedulerStub
	store     *kvStub
	endpoint  string
	storeAddr string
}

func startStubServer(t *testing.T, register func(*grpc.Server)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

func newClusterStub(t *testing.T, clusterID uint64) *clusterStub {
	t.Helper()
	cluster := &clusterStub{
		scheduler: &schedulerStub{cluster: clusterID, route: stubRegionRoute()},
		store:     &kvStub{cluster: clusterID},
	}
	cluster.storeAddr = startStubServer(t, func(server *grpc.Server) {
		native.RegisterKvServer(server, cluster.store)
	})
	cluster.endpoint = startStubServer(t, func(server *grpc.Server) {
		native.RegisterSchedulerServer(server, cluster.scheduler)
	})
	cluster.scheduler.storeAddress = cluster.storeAddr
	return cluster
}

func (c *clusterStub) connect(t *testing.T, edit func(*Config)) *Client {
	t.Helper()
	cfg := Config{
		Endpoints:          []string{c.endpoint},
		DialTimeout:        2 * time.Second,
		BackoffWaitBetween: time.Millisecond,
	}
	if edit != nil {
		edit(&cfg)
	}
	client, err := New(cfg)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

type recordingCore struct {
	mu       sync.Mutex
	messages []string
}

func (c *recordingCore) Enabled(zapcore.Level) bool { return true }

func (c *recordingCore) With([]zapcore.Field) zapcore.Core { return c }

func (c *recordingCore) Check(entry zapcore.Entry, checked *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if !c.Enabled(entry.Level) {
		return checked
	}
	return checked.AddCore(entry, c)
}

func (c *recordingCore) Write(entry zapcore.Entry, _ []zapcore.Field) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.messages = append(c.messages, entry.Message)
	return nil
}

func (c *recordingCore) Sync() error { return nil }

func (c *recordingCore) recorded() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.messages...)
}

func TestRetryBudgetDefaults(t *testing.T) {
	cluster := newClusterStub(t, 1)
	client, err := New(Config{Endpoints: []string{cluster.endpoint}})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() { _ = client.Close() }()
	if attempts := client.attempts(); attempts != 3 {
		t.Fatalf("zero MaxUnaryRetries attempts = %d, want 3", attempts)
	}
	if backoff := client.backoff(); backoff != 50*time.Millisecond {
		t.Fatalf("default backoff = %v, want 50ms", backoff)
	}
	client.cfg.MaxUnaryRetries = 4
	client.cfg.BackoffWaitBetween = time.Second
	if attempts := client.attempts(); attempts != 5 {
		t.Fatalf("attempts for MaxUnaryRetries 4 = %d, want 5", attempts)
	}
	if backoff := client.backoff(); backoff != time.Second {
		t.Fatalf("configured backoff = %v, want the configured wait", backoff)
	}
}

func TestNewConfigSupportMatrix(t *testing.T) {
	cluster := newClusterStub(t, 7)

	t.Run("supported config connects", func(t *testing.T) {
		client := cluster.connect(t, func(cfg *Config) {
			cfg.MaxUnaryRetries = 2
			cfg.Logger = zap.NewNop()
		})
		if client.Ctx().Err() != nil {
			t.Fatalf("fresh client context is already done: %v", client.Ctx().Err())
		}
	})

	t.Run("http endpoint form", func(t *testing.T) {
		client, err := New(Config{Endpoints: []string{"http://" + cluster.endpoint}})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		if err := client.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	})

	t.Run("reject unsupported fields", func(t *testing.T) {
		cases := []struct {
			field string
			edit  func(*Config)
		}{
			{"AutoSyncInterval", func(cfg *Config) { cfg.AutoSyncInterval = time.Second }},
			{"DialKeepAliveTime", func(cfg *Config) { cfg.DialKeepAliveTime = time.Second }},
			{"DialKeepAliveTimeout", func(cfg *Config) { cfg.DialKeepAliveTimeout = time.Second }},
			{"MaxCallSendMsgSize", func(cfg *Config) { cfg.MaxCallSendMsgSize = 1 }},
			{"MaxCallRecvMsgSize", func(cfg *Config) { cfg.MaxCallRecvMsgSize = 1 }},
			{"TLS", func(cfg *Config) { cfg.TLS = &tls.Config{MinVersion: tls.VersionTLS13} }},
			{"Username", func(cfg *Config) { cfg.Username = "root" }},
			{"Password", func(cfg *Config) { cfg.Password = "secret" }},
			{"RejectOldCluster", func(cfg *Config) { cfg.RejectOldCluster = true }},
			{"DialOptions", func(cfg *Config) { cfg.DialOptions = []grpc.DialOption{grpc.WithDisableRetry()} }},
			{"PermitWithoutStream", func(cfg *Config) { cfg.PermitWithoutStream = true }},
			{"BackoffJitterFraction", func(cfg *Config) { cfg.BackoffJitterFraction = 0.5 }},
		}
		for _, tc := range cases {
			t.Run(tc.field, func(t *testing.T) {
				cfg := Config{Endpoints: []string{cluster.endpoint}}
				tc.edit(&cfg)
				client, err := New(cfg)
				if err == nil {
					_ = client.Close()
					t.Fatalf("New() accepted unsupported config %s", tc.field)
				}
				var unsupported *unsupportedConfigError
				if !errors.As(err, &unsupported) || unsupported.Field != tc.field {
					t.Fatalf("New() error = %v, want unsupportedConfigError for %s", err, tc.field)
				}
			})
		}
	})

	t.Run("reject unusable endpoints", func(t *testing.T) {
		for _, endpoint := range []string{"", "https://127.0.0.1:2379", "127.0.0.1:2379/registry", "/tmp/etcd.sock"} {
			if client, err := New(Config{Endpoints: []string{endpoint}}); err == nil {
				_ = client.Close()
				t.Fatalf("New() accepted endpoint %q", endpoint)
			}
		}
		if client, err := New(Config{}); err == nil {
			_ = client.Close()
			t.Fatal("New() accepted an empty endpoint list")
		}
	})

	t.Run("reject retry counts without a positive attempt budget", func(t *testing.T) {
		negative := Config{Endpoints: []string{cluster.endpoint}, MaxUnaryRetries: ^uint(0)}
		if int(negative.MaxUnaryRetries) != -1 {
			t.Fatalf("test setup: int(MaxUnaryRetries) = %d, want the -1 representative", int(negative.MaxUnaryRetries))
		}
		client, err := New(negative)
		if err == nil {
			_ = client.Close()
			t.Fatalf("New() accepted MaxUnaryRetries = %d", negative.MaxUnaryRetries)
		}
		var unsupported *unsupportedConfigError
		if !errors.As(err, &unsupported) || unsupported.Field != "MaxUnaryRetries" {
			t.Fatalf("New() error = %v, want unsupportedConfigError for MaxUnaryRetries", err)
		}
		overflow := Config{Endpoints: []string{cluster.endpoint}, MaxUnaryRetries: uint(math.MaxInt)}
		if client, err := New(overflow); err == nil {
			_ = client.Close()
			t.Fatal("New() accepted a retry count overflowing the attempt budget")
		} else if !errors.As(err, &unsupported) || unsupported.Field != "MaxUnaryRetries" {
			t.Fatalf("New() error = %v, want unsupportedConfigError for MaxUnaryRetries", err)
		}
		boundary := cluster.connect(t, func(cfg *Config) { cfg.MaxUnaryRetries = uint(math.MaxInt - 1) })
		if attempts := boundary.attempts(); attempts <= 1 {
			t.Fatalf("attempts for the largest accepted retry count = %d, want a positive budget", attempts)
		}
	})

	t.Run("consumes logger", func(t *testing.T) {
		core := &recordingCore{}
		client := cluster.connect(t, func(cfg *Config) { cfg.Logger = zap.New(core) })
		_ = client
		found := false
		for _, message := range core.recorded() {
			if strings.Contains(message, "bound cluster") {
				found = true
			}
		}
		if !found {
			t.Fatalf("New() did not use the configured logger: %v", core.recorded())
		}
	})

	t.Run("consumes log config", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "client.log")
		client := cluster.connect(t, func(cfg *Config) {
			cfg.LogConfig = &zap.Config{
				Level:            zap.NewAtomicLevelAt(zap.DebugLevel),
				Encoding:         "json",
				OutputPaths:      []string{path},
				ErrorOutputPaths: []string{path},
				EncoderConfig:    zap.NewProductionEncoderConfig(),
			}
		})
		_ = client
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read log config output: %v", err)
		}
		if !strings.Contains(string(contents), "bound cluster") {
			t.Fatalf("log config output = %q", contents)
		}
	})

	t.Run("reject unusable log config", func(t *testing.T) {
		client, err := New(Config{Endpoints: []string{cluster.endpoint}, LogConfig: &zap.Config{}})
		if err == nil {
			_ = client.Close()
			t.Fatal("New() accepted an unusable log config")
		}
		var unsupported *unsupportedConfigError
		if !errors.As(err, &unsupported) || unsupported.Field != "LogConfig" {
			t.Fatalf("New() error = %v, want unsupportedConfigError for LogConfig", err)
		}
	})
}

func TestDiscoveryDeadlines(t *testing.T) {
	t.Run("default bound is five seconds", func(t *testing.T) {
		ctx, cancel := discoveryContext(Config{})
		defer cancel()
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("discovery context carries no deadline")
		}
		remaining := time.Until(deadline)
		if remaining > 5*time.Second || remaining < 4*time.Second {
			t.Fatalf("default discovery bound = %v, want five seconds", remaining)
		}
	})

	t.Run("dial timeout wins when earlier", func(t *testing.T) {
		ctx, cancel := discoveryContext(Config{DialTimeout: 200 * time.Millisecond})
		defer cancel()
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("discovery context carries no deadline")
		}
		remaining := time.Until(deadline)
		if remaining > 200*time.Millisecond || remaining < 100*time.Millisecond {
			t.Fatalf("discovery bound with dial timeout = %v", remaining)
		}
	})

	t.Run("config context deadline wins when earlier", func(t *testing.T) {
		parent, cancelParent := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancelParent()
		ctx, cancel := discoveryContext(Config{Context: parent})
		defer cancel()
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("discovery context carries no deadline")
		}
		parentDeadline, _ := parent.Deadline()
		if !deadline.Equal(parentDeadline) {
			t.Fatalf("discovery deadline = %v, want the earlier config context deadline %v", deadline, parentDeadline)
		}
	})
}

func TestNewDiscovery(t *testing.T) {
	t.Run("binds cluster and copies bootstrap endpoints", func(t *testing.T) {
		cluster := newClusterStub(t, 23)
		client := cluster.connect(t, nil)
		if cluster.scheduler.memberCalls() != 1 {
			t.Fatalf("GetMembers calls = %d, want 1", cluster.scheduler.memberCalls())
		}
		if client.cluster != 23 {
			t.Fatalf("bound cluster = %d, want 23", client.cluster)
		}
		endpoints := client.Endpoints()
		if len(endpoints) != 1 || endpoints[0] != cluster.endpoint {
			t.Fatalf("Endpoints() = %v, want the bootstrap endpoint %q", endpoints, cluster.endpoint)
		}
		endpoints[0] = "mutated"
		if client.Endpoints()[0] != cluster.endpoint {
			t.Fatal("Endpoints() returned a slice sharing the client's bootstrap addresses")
		}
	})

	t.Run("closed endpoint fails without a half built client", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		addr := listener.Addr().String()
		_ = listener.Close()
		client, err := New(Config{Endpoints: []string{addr}, DialTimeout: 500 * time.Millisecond})
		if err == nil {
			_ = client.Close()
			t.Fatal("New() = nil error for an unreachable scheduler")
		}
		if client != nil {
			t.Fatalf("New() = %v alongside error %v", client, err)
		}
	})

	t.Run("honours config context deadline", func(t *testing.T) {
		hang := make(chan struct{})
		defer close(hang)
		stub := &schedulerStub{cluster: 1, hang: hang}
		endpoint := startStubServer(t, func(server *grpc.Server) {
			native.RegisterSchedulerServer(server, stub)
		})
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		start := time.Now()
		client, err := New(Config{Endpoints: []string{endpoint}, Context: ctx})
		if err == nil {
			_ = client.Close()
			t.Fatal("New() = nil error for a blocked scheduler")
		}
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("New() error = %v, want DeadlineExceeded", err)
		}
		if elapsed := time.Since(start); elapsed > 3*time.Second {
			t.Fatalf("discovery took %v, want the earlier context deadline", elapsed)
		}
	})

	t.Run("honours dial timeout", func(t *testing.T) {
		hang := make(chan struct{})
		defer close(hang)
		stub := &schedulerStub{cluster: 1, hang: hang}
		endpoint := startStubServer(t, func(server *grpc.Server) {
			native.RegisterSchedulerServer(server, stub)
		})
		start := time.Now()
		client, err := New(Config{Endpoints: []string{endpoint}, DialTimeout: 150 * time.Millisecond})
		if err == nil {
			_ = client.Close()
			t.Fatal("New() = nil error for a blocked scheduler")
		}
		if elapsed := time.Since(start); elapsed > 3*time.Second {
			t.Fatalf("discovery took %v, want the dial timeout", elapsed)
		}
	})

	t.Run("rejects zero cluster id", func(t *testing.T) {
		stub := &schedulerStub{}
		endpoint := startStubServer(t, func(server *grpc.Server) {
			native.RegisterSchedulerServer(server, stub)
		})
		client, err := New(Config{Endpoints: []string{endpoint}})
		if err == nil {
			_ = client.Close()
			t.Fatal("New() bound cluster id 0")
		}
		if status.Code(err) != codes.Unknown {
			t.Fatalf("New() error = %v, want a protocol failure", err)
		}
	})

	t.Run("nil config context is background", func(t *testing.T) {
		cluster := newClusterStub(t, 5)
		client, err := New(Config{Endpoints: []string{cluster.endpoint}, Context: nil})
		if err != nil {
			t.Fatalf("New() error = %v", err)
		}
		if client.cluster != 5 {
			t.Fatalf("bound cluster = %d, want 5", client.cluster)
		}
		if err := client.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	})
}

func TestRouteCacheLeaderHint(t *testing.T) {
	key := []byte(testKey)

	t.Run("hint updates the current route without consuming the sequence", func(t *testing.T) {
		rc := newRouteCache()
		first := routeFromNative(stubRegionRoute())
		rc.put(first, rc.nextSeq())
		used, ok := rc.lookup(key)
		if !ok {
			t.Fatal("lookup() missed the cached route")
		}
		if !rc.applyLeaderHint(used, 7) {
			t.Fatal("applyLeaderHint(current route) = false, want true")
		}
		updated, ok := rc.lookup(key)
		if !ok || !updated.leader || updated.storeID != 7 {
			t.Fatalf("lookup() after the hint = %+v, want the hinted leader store 7", updated)
		}
		if updated.epoch.GetVersion() != first.epoch.GetVersion() {
			t.Fatalf("the hint changed the epoch: %+v -> %+v", first.epoch, updated.epoch)
		}
		newer := routeFromNative(stubRegionRoute())
		newer.storeID = 3
		newer.epoch = &native.RegionEpoch{Version: 2, ConfVer: 1}
		rc.put(newer, rc.nextSeq())
		final, ok := rc.lookup(key)
		if !ok || final.storeID != 3 || final.epoch.GetVersion() != 2 {
			t.Fatalf("lookup() after newer metadata = %+v, want the newer route to land", final)
		}
	})

	t.Run("late hint after newer metadata is discarded", func(t *testing.T) {
		rc := newRouteCache()
		old := routeFromNative(stubRegionRoute())
		rc.put(old, rc.nextSeq())
		used, _ := rc.lookup(key)
		newer := routeFromNative(stubRegionRoute())
		newer.storeID = 3
		newer.epoch = &native.RegionEpoch{Version: 2, ConfVer: 1}
		rc.put(newer, rc.nextSeq())
		if rc.applyLeaderHint(used, 7) {
			t.Fatal("applyLeaderHint(stale route) = true, want the late hint discarded")
		}
		got, ok := rc.lookup(key)
		if !ok || got.storeID != 3 || got.epoch.GetVersion() != 2 {
			t.Fatalf("lookup() = %+v, want the newer metadata preserved", got)
		}
	})

	t.Run("hint after invalidation finds no route", func(t *testing.T) {
		rc := newRouteCache()
		route := routeFromNative(stubRegionRoute())
		rc.put(route, rc.nextSeq())
		used, _ := rc.lookup(key)
		rc.invalidate(stubRegionID)
		if rc.applyLeaderHint(used, 7) {
			t.Fatal("applyLeaderHint(invalidated route) = true, want false")
		}
		if _, ok := rc.lookup(key); ok {
			t.Fatal("lookup() hit a route after invalidation")
		}
	})

	t.Run("late hint of the same generation does not overwrite the applied hint", func(t *testing.T) {
		rc := newRouteCache()
		route := routeFromNative(stubRegionRoute())
		rc.put(route, rc.nextSeq())
		used, _ := rc.lookup(key)
		if !rc.applyLeaderHint(used, 7) {
			t.Fatal("applyLeaderHint(first hint) = false, want true")
		}
		rotated, _ := rc.lookup(key)
		if rotated == used {
			t.Fatal("the applied hint did not rotate the cached route identity")
		}
		if rc.applyLeaderHint(used, 9) {
			t.Fatal("applyLeaderHint(late old hint) = true, want it discarded")
		}
		got, _ := rc.lookup(key)
		if got.storeID != 7 {
			t.Fatalf("lookup() = %+v, want the first hint store 7 preserved", got)
		}
		if !rc.applyLeaderHint(rotated, 9) {
			t.Fatal("applyLeaderHint(refreshed route) = false, want a chained hint to apply")
		}
		got, _ = rc.lookup(key)
		if got.storeID != 9 {
			t.Fatalf("lookup() = %+v, want the chained hint store 9", got)
		}
	})

	t.Run("concurrent hints of one generation install exactly one leader", func(t *testing.T) {
		rc := newRouteCache()
		route := routeFromNative(stubRegionRoute())
		rc.put(route, rc.nextSeq())
		used, ok := rc.lookup(key)
		if !ok {
			t.Fatal("lookup() missed the cached route")
		}
		const hintWorkers = 16
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < hintWorkers; i++ {
			wg.Add(1)
			go func(store uint64) {
				defer wg.Done()
				<-start
				rc.applyLeaderHint(used, store)
			}(uint64(i + 2))
		}
		close(start)
		wg.Wait()
		got, ok := rc.lookup(key)
		if !ok || !got.leader {
			t.Fatalf("lookup() after concurrent hints = %+v, want a leader route", got)
		}
		if got.storeID < 2 || got.storeID > hintWorkers+1 {
			t.Fatalf("hinted store = %d, want one of the racing hint stores", got.storeID)
		}
		if got.epoch.GetVersion() != route.epoch.GetVersion() {
			t.Fatalf("concurrent hints changed the epoch: %+v", got.epoch)
		}
		if len(rc.routes) != 1 {
			t.Fatalf("cached routes = %d, want exactly one entry", len(rc.routes))
		}
	})

	t.Run("a hint never suppresses newer in-flight metadata", func(t *testing.T) {
		rc := newRouteCache()
		old := routeFromNative(stubRegionRoute())
		rc.put(old, rc.nextSeq())
		used, _ := rc.lookup(key)
		newer := routeFromNative(stubRegionRoute())
		newer.storeID = 3
		newer.epoch = &native.RegionEpoch{Version: 2, ConfVer: 1}
		seq := rc.nextSeq()
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			rc.put(newer, seq)
		}()
		go func() {
			defer wg.Done()
			<-start
			rc.applyLeaderHint(used, 9)
		}()
		close(start)
		wg.Wait()
		got, ok := rc.lookup(key)
		if !ok || got.storeID != 3 || got.epoch.GetVersion() != 2 || !got.leader {
			t.Fatalf("lookup() after the race = %+v, want the in-flight newer route to win", got)
		}
	})
}

func TestRefreshRouteMetadataFencesStaleFailures(t *testing.T) {
	key := []byte(testKey)

	t.Run("a current no-hint failure invalidates the route", func(t *testing.T) {
		rc := newRouteCache()
		route := routeFromNative(stubRegionRoute())
		rc.put(route, rc.nextSeq())
		client := &Client{routes: rc}
		client.refreshRouteMetadata(route, stubNotLeader(0))
		if _, ok := rc.lookup(key); ok {
			t.Fatal("lookup() hit the route after a current no-hint failure")
		}
	})

	t.Run("a late no-hint failure keeps newer metadata", func(t *testing.T) {
		rc := newRouteCache()
		old := routeFromNative(stubRegionRoute())
		rc.put(old, rc.nextSeq())
		client := &Client{routes: rc}
		newer := routeFromNative(stubRegionRoute())
		newer.storeID = 3
		newer.epoch = &native.RegionEpoch{Version: 2, ConfVer: 1}
		rc.put(newer, rc.nextSeq())
		client.refreshRouteMetadata(old, stubNotLeader(0))
		got, ok := rc.lookup(key)
		if !ok || got.storeID != 3 || got.epoch.GetVersion() != 2 {
			t.Fatalf("lookup() = %+v, want the newer metadata preserved", got)
		}
	})

	t.Run("a late no-hint failure keeps an applied hint", func(t *testing.T) {
		rc := newRouteCache()
		route := routeFromNative(stubRegionRoute())
		rc.put(route, rc.nextSeq())
		client := &Client{routes: rc}
		used, ok := rc.lookup(key)
		if !ok {
			t.Fatal("lookup() missed the cached route")
		}
		if !rc.applyLeaderHint(used, 7) {
			t.Fatal("applyLeaderHint(first) = false, want true")
		}
		client.refreshRouteMetadata(used, stubNotLeader(0))
		got, ok := rc.lookup(key)
		if !ok || got.storeID != 7 {
			t.Fatalf("lookup() = %+v, want the applied hint preserved", got)
		}
	})
}

func TestStoreTargetInvalidationKeepsDiscoveryWatermark(t *testing.T) {
	client := &Client{stores: make(map[uint64]storeTarget)}
	oldSeq := client.nextStoreSeq()
	newSeq := client.nextStoreSeq()
	current, err := client.putStoreTarget(7, "127.0.0.1:31002", newSeq)
	if err != nil {
		t.Fatal(err)
	}
	late, err := client.putStoreTarget(7, "127.0.0.1:31001", oldSeq)
	if err != nil || late != current {
		t.Fatalf("late discovery = %+v, %v; want current %+v", late, err, current)
	}
	inflightSeq := client.nextStoreSeq()
	client.invalidateStoreTarget(7, current)
	if _, err := client.putStoreTarget(7, "127.0.0.1:31001", inflightSeq); !retryable(err) {
		t.Fatalf("pre-invalidation discovery = %v, want retry without stale publication", err)
	}
	if cached, ok := client.storeTarget(7); ok {
		t.Fatalf("invalidated target was restored by a late reply: %+v", cached)
	}
	replacement, err := client.putStoreTarget(7, "127.0.0.1:31003", client.nextStoreSeq())
	if err != nil {
		t.Fatal(err)
	}
	client.invalidateStoreTarget(7, current)
	if cached, ok := client.storeTarget(7); !ok || cached != replacement {
		t.Fatalf("late failure removed replacement %+v; got %+v, %t", replacement, cached, ok)
	}
}

func TestStoreTargetRetiresOnlyItsConnection(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	client := &Client{
		ctx: ctx, cancel: cancel, log: zap.NewNop(),
		stores: make(map[uint64]storeTarget), conns: make(map[string]*grpc.ClientConn),
	}
	defer client.Close()
	first, err := client.putStoreTarget(7, "127.0.0.1:31001", client.nextStoreSeq())
	if err != nil {
		t.Fatal(err)
	}
	previous, err := client.storeConn(7, first)
	if err != nil {
		t.Fatal(err)
	}
	first.conn = previous
	client.invalidateStoreTarget(7, first)
	if previous.GetState() != connectivity.Shutdown {
		t.Fatal("invalidated connection remained open")
	}
	next, err := client.putStoreTarget(7, first.address, client.nextStoreSeq())
	if err != nil {
		t.Fatal(err)
	}
	current, err := client.storeConn(7, next)
	if err != nil {
		t.Fatal(err)
	}
	next.conn = current
	if current == previous {
		t.Fatal("refreshed target reused the retired connection")
	}
	client.invalidateStoreTarget(7, first)
	if current.GetState() == connectivity.Shutdown {
		t.Fatal("late failure closed the replacement connection")
	}
	if _, err := client.storeConn(7, first); !retryable(err) {
		t.Fatalf("stale target connection = %v, want discovery retry before sending", err)
	}
}

func TestStoreTargetLateFailureKeepsReusedAddressConnection(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	client := &Client{
		ctx: ctx, cancel: cancel, log: zap.NewNop(),
		stores: make(map[uint64]storeTarget), conns: make(map[string]*grpc.ClientConn),
	}
	defer client.Close()
	first, err := client.putStoreTarget(7, "127.0.0.1:31001", client.nextStoreSeq())
	if err != nil {
		t.Fatal(err)
	}
	first.conn, err = client.storeConn(7, first)
	if err != nil {
		t.Fatal(err)
	}
	other, err := client.putStoreTarget(8, first.address, client.nextStoreSeq())
	if err != nil {
		t.Fatal(err)
	}
	other.conn, err = client.storeConn(8, other)
	if err != nil {
		t.Fatal(err)
	}
	client.invalidateStoreTarget(8, other)
	current, err := client.storeConn(7, first)
	if err != nil {
		t.Fatal(err)
	}
	if current == first.conn {
		t.Fatal("connection retirement did not create a replacement")
	}
	client.invalidateStoreTarget(7, first)
	cached, ok := client.storeTarget(7)
	if !ok || cached.conn != current || current.GetState() == connectivity.Shutdown {
		t.Fatal("old connection failure affected the replacement at the same address")
	}
}

func TestStoreTargetNewDiscoveryRetiresPreviousConnection(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	client := &Client{
		ctx: ctx, cancel: cancel, log: zap.NewNop(),
		stores: make(map[uint64]storeTarget), conns: make(map[string]*grpc.ClientConn),
	}
	defer client.Close()
	firstSeq, sameAddressSeq, secondSeq := client.nextStoreSeq(), client.nextStoreSeq(), client.nextStoreSeq()
	first, err := client.putStoreTarget(7, "127.0.0.1:31001", firstSeq)
	if err != nil {
		t.Fatal(err)
	}
	first.conn, err = client.storeConn(7, first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.putStoreTarget(7, first.address, sameAddressSeq); err != nil {
		t.Fatal(err)
	}
	if first.conn.GetState() == connectivity.Shutdown {
		t.Fatal("same-address discovery closed the current connection")
	}
	replacement, err := client.putStoreTarget(7, "127.0.0.1:31002", secondSeq)
	if err != nil {
		t.Fatal(err)
	}
	if first.conn.GetState() != connectivity.Shutdown {
		t.Fatal("newer discovery left the previous endpoint connection open")
	}
	current, ok := client.storeTarget(7)
	if !ok || current != replacement {
		t.Fatalf("replacement target = %+v, %t; want %+v", current, ok, replacement)
	}
}

func TestStoreTargetDiscoveryPreservesOtherCurrentConnection(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	client := &Client{
		ctx: ctx, cancel: cancel, log: zap.NewNop(),
		stores: make(map[uint64]storeTarget), conns: make(map[string]*grpc.ClientConn),
	}
	defer client.Close()
	first, err := client.putStoreTarget(7, "127.0.0.1:31001", client.nextStoreSeq())
	if err != nil {
		t.Fatal(err)
	}
	first.conn, err = client.storeConn(7, first)
	if err != nil {
		t.Fatal(err)
	}
	other, err := client.putStoreTarget(8, first.address, client.nextStoreSeq())
	if err != nil {
		t.Fatal(err)
	}
	other.conn, err = client.storeConn(8, other)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.putStoreTarget(7, "127.0.0.1:31002", client.nextStoreSeq()); err != nil {
		t.Fatal(err)
	}
	if other.conn.GetState() == connectivity.Shutdown {
		t.Fatal("new discovery closed another current target's connection")
	}
	current, err := client.storeConn(8, other)
	if err != nil || current != other.conn {
		t.Fatalf("other current connection = %p, %v; want %p", current, err, other.conn)
	}
}
