package main

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	kubemeta "github.com/13eholder/KubeMeta/client/api/kubemeta"
	clientv3 "github.com/13eholder/KubeMeta/client/client/v3"
	"google.golang.org/grpc"
)

func TestLaunchOptionsUniquePorts(t *testing.T) {
	opts := launchOptions{basePort: 2379}
	if err := opts.validate(); err != nil {
		t.Fatalf("validate() error = %v", err)
	}
	seen := map[string]bool{opts.schedulerAddress(): true}
	for i := range nodeCount {
		c := opts.clientAddress(i)
		p := opts.peerAddress(i)
		if seen[c] {
			t.Fatalf("duplicate client address %s", c)
		}
		seen[c] = true
		if seen[p] {
			t.Fatalf("duplicate peer address %s", p)
		}
		seen[p] = true
	}
	if len(seen) != 1+nodeCount*2 {
		t.Fatalf("expected %d unique endpoints, got %d", 1+nodeCount*2, len(seen))
	}
	if err := (launchOptions{basePort: 65530}).validate(); err == nil {
		t.Fatal("expected out-of-range basePort to fail validation")
	}
}

func TestRenderConfigs(t *testing.T) {
	opts := launchOptions{basePort: 2379}
	sched := string(renderSchedulerConfig(42, "/tmp/sched", opts))
	if !strings.Contains(sched, "bootstrap_peers = 3") {
		t.Fatalf("scheduler config missing bootstrap_peers = 3:\n%s", sched)
	}
	srv1 := string(renderServerConfig(1, "/tmp/s1/data", "/tmp/s1/snap", opts))
	if !strings.Contains(srv1, `client_address = "127.0.0.1:2382"`) || !strings.Contains(srv1, `peer_address = "127.0.0.1:2383"`) {
		t.Fatalf("server-2 config unexpected ports:\n%s", srv1)
	}
}

type probeFakeScheduler struct {
	kubemeta.UnimplementedSchedulerServer
	storeAddr string
}

func (s *probeFakeScheduler) GetMembers(context.Context, *kubemeta.GetMembersRequest) (*kubemeta.GetMembersResponse, error) {
	leader := uint64(1)
	return &kubemeta.GetMembersResponse{
		Header:         &kubemeta.ResponseHeader{ClusterId: 42},
		Members:        []*kubemeta.SchedulerMember{{Id: leader, Address: "127.0.0.1:2380"}},
		LeaderMemberId: &leader,
	}, nil
}

func (s *probeFakeScheduler) GetRegion(context.Context, *kubemeta.GetRegionRequest) (*kubemeta.GetRegionResponse, error) {
	term := uint64(1)
	return &kubemeta.GetRegionResponse{
		Header: &kubemeta.ResponseHeader{ClusterId: 42},
		Route: &kubemeta.RegionRoute{
			Region: &kubemeta.Region{
				RegionId: 1,
				Range:    &kubemeta.Interval{StartKey: []byte("/registry/"), EndKey: []byte("/registry0")},
				Epoch:    &kubemeta.RegionEpoch{Version: 1, ConfVer: 1},
				Peers:    []*kubemeta.Peer{{PeerId: 1, StoreId: 1}},
			},
			Leader:     &kubemeta.Peer{PeerId: 1, StoreId: 1},
			LeaderTerm: &term,
		},
	}, nil
}

func (s *probeFakeScheduler) GetStore(_ context.Context, req *kubemeta.GetStoreRequest) (*kubemeta.GetStoreResponse, error) {
	return &kubemeta.GetStoreResponse{
		Header: &kubemeta.ResponseHeader{ClusterId: 42},
		Store:  &kubemeta.Store{StoreId: req.GetStoreId(), ClientAddress: s.storeAddr, PeerAddress: "127.0.0.1:2381"},
	}, nil
}

type probeFakeKv struct {
	kubemeta.UnimplementedKvServer
	mu   sync.Mutex
	reqs []*kubemeta.CasRequest
}

func (s *probeFakeKv) CompareAndMutate(_ context.Context, req *kubemeta.CasRequest) (*kubemeta.CasResponse, error) {
	s.mu.Lock()
	s.reqs = append(s.reqs, req)
	rev := int64(len(s.reqs))
	s.mu.Unlock()
	return &kubemeta.CasResponse{
		Header:    &kubemeta.ResponseHeader{ClusterId: 42},
		Execution: &kubemeta.ResultMeta{StoreId: 1, RegionId: 1, Revision: rev, RaftTerm: 1},
		Result:    &kubemeta.CasResult{Kind: &kubemeta.CasResult_AppliedPut{AppliedPut: &kubemeta.AppliedPut{}}},
	}, nil
}

func TestReadinessProbeTxnTemplates(t *testing.T) {
	store := &probeFakeKv{}
	storeLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen store: %v", err)
	}
	storeSrv := grpc.NewServer()
	kubemeta.RegisterKvServer(storeSrv, store)
	go func() { _ = storeSrv.Serve(storeLis) }()
	t.Cleanup(storeSrv.Stop)

	sched := &probeFakeScheduler{storeAddr: storeLis.Addr().String()}
	schedLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen scheduler: %v", err)
	}
	schedSrv := grpc.NewServer()
	kubemeta.RegisterSchedulerServer(schedSrv, sched)
	go func() { _ = schedSrv.Serve(schedLis) }()
	t.Cleanup(schedSrv.Stop)

	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{schedLis.Addr().String()},
		DialTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("clientv3.New() error = %v", err)
	}
	defer client.Close()

	const key = "/registry/devstart/readiness"
	ctx := context.Background()

	first, err := readinessProbeTxn(ctx, client.KV, key, "devstart-42", 0).Commit()
	if err != nil || !first.Succeeded {
		t.Fatalf("readinessProbeTxn(previous=0) = %+v, %v", first, err)
	}
	second, err := readinessProbeTxn(ctx, client.KV, key, "devstart-42", 1).Commit()
	if err != nil || !second.Succeeded {
		t.Fatalf("readinessProbeTxn(previous=1) = %+v, %v", second, err)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.reqs) != 2 {
		t.Fatalf("recorded cas requests = %d, want 2", len(store.reqs))
	}
	if store.reqs[0].GetCondition().GetModRevision() != 0 || store.reqs[0].GetFailure() != kubemeta.CasFailure_NOTHING {
		t.Fatalf("first probe request = %+v, want ModRevision=0 and NOTHING", store.reqs[0])
	}
	if store.reqs[1].GetCondition().GetModRevision() != 1 || store.reqs[1].GetFailure() != kubemeta.CasFailure_READ_CURRENT {
		t.Fatalf("second probe request = %+v, want ModRevision=1 and READ_CURRENT", store.reqs[1])
	}
}
