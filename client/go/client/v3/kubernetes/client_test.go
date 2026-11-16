package kubernetes

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
	clientv3 "github.com/13eholder/KubeMeta/client/client/v3"
)

const (
	testClusterID = uint64(21)
	testRegionID  = uint64(1)
	testPodPrefix = "/registry/pods/"
	testPodKeyA   = "/registry/pods/default/a"
	testPodKeyB   = "/registry/pods/default/b"
	testPodKeyC   = "/registry/pods/default/c"
)

type fakeScheduler struct {
	native.UnimplementedSchedulerServer
	storeAddr string
}

func (s *fakeScheduler) GetMembers(context.Context, *native.GetMembersRequest) (*native.GetMembersResponse, error) {
	leader := uint64(1)
	return &native.GetMembersResponse{
		Header:         &native.ResponseHeader{ClusterId: testClusterID},
		Members:        []*native.SchedulerMember{{Id: leader, Address: "127.0.0.1:2380"}},
		LeaderMemberId: &leader,
	}, nil
}

func (s *fakeScheduler) GetRegion(context.Context, *native.GetRegionRequest) (*native.GetRegionResponse, error) {
	term := uint64(1)
	return &native.GetRegionResponse{
		Header: &native.ResponseHeader{ClusterId: testClusterID},
		Route: &native.RegionRoute{
			Region: &native.Region{
				RegionId: testRegionID,
				Range:    &native.Interval{StartKey: []byte("/registry/"), EndKey: []byte("/registry0")},
				Epoch:    &native.RegionEpoch{Version: 1, ConfVer: 1},
				Peers:    []*native.Peer{{PeerId: 1, StoreId: 1}},
			},
			Leader:     &native.Peer{PeerId: 1, StoreId: 1},
			LeaderTerm: &term,
		},
	}, nil
}

func (s *fakeScheduler) GetStore(_ context.Context, req *native.GetStoreRequest) (*native.GetStoreResponse, error) {
	return &native.GetStoreResponse{
		Header: &native.ResponseHeader{ClusterId: testClusterID},
		Store:  &native.Store{StoreId: req.GetStoreId(), ClientAddress: s.storeAddr, PeerAddress: "127.0.0.1:2381"},
	}, nil
}

type fakeKv struct {
	native.UnimplementedKvServer

	mu        sync.Mutex
	rangeFn   func(*native.RangeRequest) (*native.RangeResponse, error)
	casFn     func(*native.CasRequest) (*native.CasResponse, error)
	ranges    int
	casCalls  int
	lastRange *native.RangeRequest
	lastCas   *native.CasRequest
}

func (s *fakeKv) Range(_ context.Context, req *native.RangeRequest) (*native.RangeResponse, error) {
	s.mu.Lock()
	s.ranges++
	s.lastRange = req
	fn := s.rangeFn
	s.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return &native.RangeResponse{
		Header:    &native.ResponseHeader{ClusterId: testClusterID},
		Execution: &native.ResultMeta{StoreId: 1, RegionId: testRegionID, Revision: 10, RaftTerm: 1},
		Result:    &native.RangeResult{},
	}, nil
}

func (s *fakeKv) CompareAndMutate(_ context.Context, req *native.CasRequest) (*native.CasResponse, error) {
	s.mu.Lock()
	s.casCalls++
	s.lastCas = req
	fn := s.casFn
	s.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return &native.CasResponse{
		Header:    &native.ResponseHeader{ClusterId: testClusterID},
		Execution: &native.ResultMeta{StoreId: 1, RegionId: testRegionID, Revision: 11, RaftTerm: 1},
		Result:    &native.CasResult{Kind: &native.CasResult_AppliedPut{AppliedPut: &native.AppliedPut{}}},
	}, nil
}

func (s *fakeKv) setRangeFn(fn func(*native.RangeRequest) (*native.RangeResponse, error)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rangeFn = fn
}

func (s *fakeKv) setCasFn(fn func(*native.CasRequest) (*native.CasResponse, error)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.casFn = fn
}

func (s *fakeKv) casCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.casCalls
}

func (s *fakeKv) lastRangeReq() *native.RangeRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastRange
}

func (s *fakeKv) lastCasReq() *native.CasRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastCas
}

func newTestEnv(t *testing.T) (*Client, *fakeKv) {
	t.Helper()
	store := &fakeKv{}
	storeLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen store: %v", err)
	}
	storeSrv := grpc.NewServer()
	native.RegisterKvServer(storeSrv, store)
	go func() { _ = storeSrv.Serve(storeLis) }()
	t.Cleanup(storeSrv.Stop)

	sched := &fakeScheduler{storeAddr: storeLis.Addr().String()}
	schedLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen scheduler: %v", err)
	}
	schedSrv := grpc.NewServer()
	native.RegisterSchedulerServer(schedSrv, sched)
	go func() { _ = schedSrv.Serve(schedLis) }()
	t.Cleanup(schedSrv.Stop)

	kc, err := New(clientv3.Config{
		Endpoints:   []string{schedLis.Addr().String()},
		DialTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() { _ = kc.Close() })
	if kc.Kubernetes != kc {
		t.Fatal("New() did not wire Client.Kubernetes to itself")
	}
	return kc, store
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	kc, err := New(clientv3.Config{})
	if err == nil || kc != nil {
		t.Fatalf("New(empty) = %v, %v; want error", kc, err)
	}
}

func TestGetHitAndMiss(t *testing.T) {
	kc, store := newTestEnv(t)
	ctx := context.Background()

	store.setRangeFn(func(req *native.RangeRequest) (*native.RangeResponse, error) {
		return &native.RangeResponse{
			Header:    &native.ResponseHeader{ClusterId: testClusterID},
			Execution: &native.ResultMeta{StoreId: 1, RegionId: testRegionID, Revision: 14, RaftTerm: 1},
			Result: &native.RangeResult{
				Kvs: []*native.KeyValue{{
					Key:            []byte(testPodKeyA),
					Value:          []byte("pod-a"),
					CreateRevision: 3,
					ModRevision:    7,
					Version:        2,
				}},
				Count: 1,
			},
		}, nil
	})
	hit, err := kc.Kubernetes.Get(ctx, testPodKeyA, GetOptions{Revision: 9})
	if err != nil {
		t.Fatalf("Get(hit) error = %v", err)
	}
	if hit.Revision != 14 {
		t.Fatalf("Get(hit) Revision = %d, want header revision 14", hit.Revision)
	}
	if hit.KV == nil || string(hit.KV.Key) != testPodKeyA || string(hit.KV.Value) != "pod-a" || hit.KV.ModRevision != 7 {
		t.Fatalf("Get(hit) KV = %+v", hit.KV)
	}
	req := store.lastRangeReq()
	if string(req.GetRange().GetPointKey()) != testPodKeyA || req.GetLimit() != 1 || req.GetRevision() != 9 {
		t.Fatalf("Get(hit) request = %+v", req)
	}

	store.setRangeFn(func(*native.RangeRequest) (*native.RangeResponse, error) {
		return &native.RangeResponse{
			Header:    &native.ResponseHeader{ClusterId: testClusterID},
			Execution: &native.ResultMeta{StoreId: 1, RegionId: testRegionID, Revision: 15, RaftTerm: 1},
			Result:    &native.RangeResult{},
		}, nil
	})
	miss, err := kc.Kubernetes.Get(ctx, testPodKeyA, GetOptions{})
	if err != nil {
		t.Fatalf("Get(miss) error = %v", err)
	}
	if miss.KV != nil || miss.Revision != 15 {
		t.Fatalf("Get(miss) = %+v, want nil KV and revision 15", miss)
	}
}

func TestListPaginationAndCount(t *testing.T) {
	kc, store := newTestEnv(t)
	ctx := context.Background()

	store.setRangeFn(func(*native.RangeRequest) (*native.RangeResponse, error) {
		return &native.RangeResponse{
			Header:    &native.ResponseHeader{ClusterId: testClusterID},
			Execution: &native.ResultMeta{StoreId: 1, RegionId: testRegionID, Revision: 20, RaftTerm: 1},
			Result: &native.RangeResult{
				Kvs: []*native.KeyValue{
					{Key: []byte(testPodKeyA), Value: []byte("a"), CreateRevision: 1, ModRevision: 1, Version: 1},
					{Key: []byte(testPodKeyB), Value: []byte("b"), CreateRevision: 2, ModRevision: 2, Version: 1},
				},
				Count: 3,
			},
		}, nil
	})
	firstPage, err := kc.Kubernetes.List(ctx, testPodPrefix, ListOptions{Limit: 2})
	if err != nil {
		t.Fatalf("List(first) error = %v", err)
	}
	if len(firstPage.Kvs) != 2 || firstPage.Count != 3 || firstPage.Revision != 20 {
		t.Fatalf("List(first) = %d kvs, count %d, rev %d; want 2/3/20", len(firstPage.Kvs), firstPage.Count, firstPage.Revision)
	}
	firstInterval := store.lastRangeReq().GetRange().GetInterval()
	if firstInterval == nil || string(firstInterval.GetStartKey()) != testPodPrefix || string(firstInterval.GetEndKey()) != "/registry/pods0" {
		t.Fatalf("List(first) interval = %+v", firstInterval)
	}
	if store.lastRangeReq().GetLimit() != 2 || store.lastRangeReq().GetRevision() != 0 {
		t.Fatalf("List(first) req = %+v", store.lastRangeReq())
	}

	continueKey := testPodKeyB + "\x00"
	store.setRangeFn(func(*native.RangeRequest) (*native.RangeResponse, error) {
		return &native.RangeResponse{
			Header:    &native.ResponseHeader{ClusterId: testClusterID},
			Execution: &native.ResultMeta{StoreId: 1, RegionId: testRegionID, Revision: 22, RaftTerm: 1},
			Result: &native.RangeResult{
				Kvs: []*native.KeyValue{
					{Key: []byte(testPodKeyC), Value: []byte("c"), CreateRevision: 3, ModRevision: 3, Version: 1},
				},
				Count: 1,
			},
		}, nil
	})
	secondPage, err := kc.Kubernetes.List(ctx, testPodPrefix, ListOptions{
		Revision: 20,
		Limit:    2,
		Continue: continueKey,
	})
	if err != nil {
		t.Fatalf("List(continue) error = %v", err)
	}
	if len(secondPage.Kvs) != 1 || string(secondPage.Kvs[0].Key) != testPodKeyC || secondPage.Count != 1 || secondPage.Revision != 22 {
		t.Fatalf("List(continue) = %+v", secondPage)
	}
	secondInterval := store.lastRangeReq().GetRange().GetInterval()
	if secondInterval == nil || string(secondInterval.GetStartKey()) != continueKey || string(secondInterval.GetEndKey()) != "/registry/pods0" {
		t.Fatalf("List(continue) interval = %+v", secondInterval)
	}
	if store.lastRangeReq().GetRevision() != 20 || store.lastRangeReq().GetLimit() != 2 {
		t.Fatalf("List(continue) req = %+v", store.lastRangeReq())
	}

	store.setRangeFn(func(*native.RangeRequest) (*native.RangeResponse, error) {
		return &native.RangeResponse{
			Header:    &native.ResponseHeader{ClusterId: testClusterID},
			Execution: &native.ResultMeta{StoreId: 1, RegionId: testRegionID, Revision: 22, RaftTerm: 1},
			Result:    &native.RangeResult{Count: 42},
		}, nil
	})
	total, err := kc.Kubernetes.Count(ctx, testPodPrefix, CountOptions{})
	if err != nil {
		t.Fatalf("Count() error = %v", err)
	}
	if total != 42 {
		t.Fatalf("Count() = %d, want 42", total)
	}
	countReq := store.lastRangeReq()
	countInterval := countReq.GetRange().GetInterval()
	if !countReq.GetCountOnly() || countInterval == nil || string(countInterval.GetStartKey()) != testPodPrefix || string(countInterval.GetEndKey()) != "/registry/pods0" {
		t.Fatalf("Count() req = %+v", countReq)
	}
}

func TestOptimisticPutTemplatesAndRejections(t *testing.T) {
	kc, store := newTestEnv(t)
	ctx := context.Background()

	store.setCasFn(func(*native.CasRequest) (*native.CasResponse, error) {
		return &native.CasResponse{
			Header:    &native.ResponseHeader{ClusterId: testClusterID},
			Execution: &native.ResultMeta{StoreId: 1, RegionId: testRegionID, Revision: 30, RaftTerm: 1},
			Result:    &native.CasResult{Kind: &native.CasResult_AppliedPut{AppliedPut: &native.AppliedPut{}}},
		}, nil
	})
	created, err := kc.Kubernetes.OptimisticPut(ctx, testPodKeyA, []byte("v1"), 0, PutOptions{})
	if err != nil {
		t.Fatalf("OptimisticPut(create) error = %v", err)
	}
	if !created.Succeeded || created.Revision != 30 || created.KV != nil {
		t.Fatalf("OptimisticPut(create) = %+v", created)
	}
	createReq := store.lastCasReq()
	if mod, ok := createReq.GetCondition().GetKind().(*native.CasCondition_ModRevision); !ok || mod.ModRevision != 0 {
		t.Fatalf("create condition = %+v", createReq.GetCondition())
	}
	if string(createReq.GetMutation().GetPutValue()) != "v1" || createReq.GetFailure() != native.CasFailure_NOTHING {
		t.Fatalf("create mutation/failure = %+v / %v", createReq.GetMutation(), createReq.GetFailure())
	}

	store.setCasFn(func(*native.CasRequest) (*native.CasResponse, error) {
		return &native.CasResponse{
			Header:    &native.ResponseHeader{ClusterId: testClusterID},
			Execution: &native.ResultMeta{StoreId: 1, RegionId: testRegionID, Revision: 31, RaftTerm: 1},
			Result: &native.CasResult{Kind: &native.CasResult_FailedReadCurrent{FailedReadCurrent: &native.FailedReadCurrent{
				Current: &native.KeyValue{
					Key:            []byte(testPodKeyA),
					Value:          []byte("v2"),
					CreateRevision: 30,
					ModRevision:    31,
					Version:        2,
				},
			}}},
		}, nil
	})
	conflict, err := kc.Kubernetes.OptimisticPut(ctx, testPodKeyA, []byte("stale"), 30, PutOptions{GetOnFailure: true})
	if err != nil {
		t.Fatalf("OptimisticPut(conflict) error = %v", err)
	}
	if conflict.Succeeded || conflict.Revision != 31 || conflict.KV == nil || string(conflict.KV.Value) != "v2" || conflict.KV.ModRevision != 31 {
		t.Fatalf("OptimisticPut(conflict) = %+v", conflict)
	}
	updateReq := store.lastCasReq()
	if mod, ok := updateReq.GetCondition().GetKind().(*native.CasCondition_ModRevision); !ok || mod.ModRevision != 30 {
		t.Fatalf("update condition = %+v", updateReq.GetCondition())
	}
	if updateReq.GetFailure() != native.CasFailure_READ_CURRENT {
		t.Fatalf("update failure = %v, want READ_CURRENT", updateReq.GetFailure())
	}

	beforeCalls := store.casCount()
	_, err = kc.Kubernetes.OptimisticPut(ctx, testPodKeyA, []byte("v3"), 31, PutOptions{GetOnFailure: false})
	if err == nil || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("OptimisticPut(non-create without GetOnFailure) error = %v (code %v), want InvalidArgument", err, status.Code(err))
	}
	if store.casCount() != beforeCalls {
		t.Fatalf("rejected OptimisticPut sent %d RPCs, want 0", store.casCount()-beforeCalls)
	}
}

func TestOptimisticDeleteTemplatesAndRejections(t *testing.T) {
	kc, store := newTestEnv(t)
	ctx := context.Background()

	store.setCasFn(func(*native.CasRequest) (*native.CasResponse, error) {
		return &native.CasResponse{
			Header:    &native.ResponseHeader{ClusterId: testClusterID},
			Execution: &native.ResultMeta{StoreId: 1, RegionId: testRegionID, Revision: 40, RaftTerm: 1},
			Result:    &native.CasResult{Kind: &native.CasResult_AppliedDelete{AppliedDelete: &native.AppliedDelete{Deleted: true}}},
		}, nil
	})
	deleted, err := kc.Kubernetes.OptimisticDelete(ctx, testPodKeyA, 31, DeleteOptions{GetOnFailure: true})
	if err != nil {
		t.Fatalf("OptimisticDelete(success) error = %v", err)
	}
	if !deleted.Succeeded || deleted.Revision != 40 || deleted.KV != nil {
		t.Fatalf("OptimisticDelete(success) = %+v", deleted)
	}
	delReq := store.lastCasReq()
	if mod, ok := delReq.GetCondition().GetKind().(*native.CasCondition_ModRevision); !ok || mod.ModRevision != 31 {
		t.Fatalf("delete condition = %+v", delReq.GetCondition())
	}
	if delReq.GetMutation().GetDelete() == nil || delReq.GetFailure() != native.CasFailure_READ_CURRENT {
		t.Fatalf("delete mutation/failure = %+v / %v", delReq.GetMutation(), delReq.GetFailure())
	}

	store.setCasFn(func(*native.CasRequest) (*native.CasResponse, error) {
		return &native.CasResponse{
			Header:    &native.ResponseHeader{ClusterId: testClusterID},
			Execution: &native.ResultMeta{StoreId: 1, RegionId: testRegionID, Revision: 41, RaftTerm: 1},
			Result: &native.CasResult{Kind: &native.CasResult_FailedReadCurrent{FailedReadCurrent: &native.FailedReadCurrent{
				Current: &native.KeyValue{
					Key:            []byte(testPodKeyA),
					Value:          []byte("newer"),
					CreateRevision: 30,
					ModRevision:    41,
					Version:        3,
				},
			}}},
		}, nil
	})
	conflict, err := kc.Kubernetes.OptimisticDelete(ctx, testPodKeyA, 31, DeleteOptions{GetOnFailure: true})
	if err != nil {
		t.Fatalf("OptimisticDelete(conflict) error = %v", err)
	}
	if conflict.Succeeded || conflict.Revision != 41 || conflict.KV == nil || string(conflict.KV.Value) != "newer" || conflict.KV.ModRevision != 41 {
		t.Fatalf("OptimisticDelete(conflict) = %+v", conflict)
	}

	beforeCalls := store.casCount()
	_, err = kc.Kubernetes.OptimisticDelete(ctx, testPodKeyA, 31, DeleteOptions{GetOnFailure: false})
	if err == nil || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("OptimisticDelete(without GetOnFailure) error = %v (code %v), want InvalidArgument", err, status.Code(err))
	}
	_, err = kc.Kubernetes.OptimisticDelete(ctx, testPodKeyA, 0, DeleteOptions{GetOnFailure: true})
	if err == nil || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("OptimisticDelete(expectedRevision=0) error = %v (code %v), want InvalidArgument", err, status.Code(err))
	}
	if store.casCount() != beforeCalls {
		t.Fatalf("rejected OptimisticDelete sent %d RPCs, want 0", store.casCount()-beforeCalls)
	}
}
