package clientv3

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
	rpctypes "github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
)

const testKey = "/registry/pods/default/nginx"

func okRangeResponse(cluster uint64, regionID uint64, revision int64) *native.RangeResponse {
	return &native.RangeResponse{
		Header:    &native.ResponseHeader{ClusterId: cluster},
		Execution: &native.ResultMeta{StoreId: 1, RegionId: regionID, Revision: revision, RaftTerm: 1},
		Result:    &native.RangeResult{},
	}
}

func okCasResponse(cluster uint64, regionID uint64) *native.CasResponse {
	return &native.CasResponse{
		Header:    &native.ResponseHeader{ClusterId: cluster},
		Execution: &native.ResultMeta{StoreId: 1, RegionId: regionID, Revision: 2, RaftTerm: 1},
		Result:    &native.CasResult{Kind: &native.CasResult_AppliedPut{AppliedPut: &native.AppliedPut{}}},
	}
}

func createTxn(client *Client) (*TxnResponse, error) {
	return createTxnWithCtx(client, context.Background())
}

func createTxnWithCtx(client *Client, ctx context.Context) (*TxnResponse, error) {
	return client.KV.Txn(ctx).
		If(Compare(ModRevision(testKey), "=", 0)).
		Then(OpPut(testKey, "v")).
		Commit()
}

func TestGetRoutesThroughSchedulerAndCaches(t *testing.T) {
	cluster := newClusterStub(t, 11)
	client := cluster.connect(t, nil)

	resp, err := client.Get(context.Background(), testKey)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if resp.Header.ClusterId != 11 || resp.Header.Revision != 4 || resp.Header.MemberId != 1 {
		t.Fatalf("Get() header = %+v", resp.Header)
	}
	if cluster.scheduler.regionCalls() != 1 || cluster.scheduler.storeCalls() != 1 {
		t.Fatalf("scheduler calls = %d region/%d store, want one each",
			cluster.scheduler.regionCalls(), cluster.scheduler.storeCalls())
	}
	req := cluster.store.lastRangeRequest()
	if req.GetHeader().GetClusterId() != 11 {
		t.Fatalf("range header = %+v, want bound cluster", req.GetHeader())
	}
	if req.GetContext().GetRegionId() != stubRegionID || req.GetContext().GetEpoch().GetConfVer() != 1 {
		t.Fatalf("range context = %+v, want the routed region and epoch", req.GetContext())
	}
	if string(req.GetRange().GetPointKey()) != testKey {
		t.Fatalf("range = %v, want a point key %q", req.GetRange(), testKey)
	}

	if _, err := client.Get(context.Background(), testKey); err != nil {
		t.Fatalf("second Get() error = %v", err)
	}
	if cluster.store.rangeCalls() != 2 {
		t.Fatalf("range calls = %d, want 2", cluster.store.rangeCalls())
	}
	if cluster.scheduler.regionCalls() != 1 || cluster.scheduler.storeCalls() != 1 {
		t.Fatalf("cache hit refreshed the route: %d region/%d store calls",
			cluster.scheduler.regionCalls(), cluster.scheduler.storeCalls())
	}
}

func TestGetRejectsShapesBeforeDataRPC(t *testing.T) {
	cluster := newClusterStub(t, 4)
	client := cluster.connect(t, nil)

	if _, err := client.Get(context.Background(), ""); err != rpctypes.ErrEmptyKey {
		t.Fatalf("Get(empty key) error = %v, want %v", err, rpctypes.ErrEmptyKey)
	}
	if _, err := client.Get(context.Background(), "\xff\xff", WithPrefix()); err == nil {
		t.Fatal("Get() accepted an unbounded prefix range")
	}
	if _, err := client.Get(context.Background(), "/registry/pods/", WithRange("/registry1")); err == nil {
		t.Fatal("Get() accepted a range spanning beyond the routed region")
	} else if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Get() cross region error = %v, want InvalidArgument", err)
	}
	if cluster.store.rangeCalls() != 0 {
		t.Fatalf("rejected shapes reached the store: %d range calls", cluster.store.rangeCalls())
	}
	if cluster.scheduler.regionCalls() != 0 {
		t.Fatalf("route lookups = %d, want 0", cluster.scheduler.regionCalls())
	}
}

func TestGetRetriesReadFailures(t *testing.T) {
	t.Run("success after transient transport failures", func(t *testing.T) {
		cluster := newClusterStub(t, 6)
		cluster.store.setRangeFn(func(ctx context.Context, call int, _ *native.RangeRequest) (*native.RangeResponse, error) {
			if call < 3 {
				return nil, status.Error(codes.Unavailable, "store is not ready")
			}
			return okRangeResponse(6, stubRegionID, 4), nil
		})
		client := cluster.connect(t, nil)
		resp, err := client.Get(context.Background(), testKey)
		if err != nil {
			t.Fatalf("Get() error = %v", err)
		}
		if resp.Header.Revision != 4 {
			t.Fatalf("Get() header = %+v", resp.Header)
		}
		if cluster.store.rangeCalls() != 3 {
			t.Fatalf("range calls = %d, want one plus the two retries", cluster.store.rangeCalls())
		}
	})

	t.Run("attempts are 1 plus MaxUnaryRetries", func(t *testing.T) {
		cluster := newClusterStub(t, 6)
		cluster.store.setRangeFn(func(context.Context, int, *native.RangeRequest) (*native.RangeResponse, error) {
			return nil, status.Error(codes.Unavailable, "store is not ready")
		})
		client := cluster.connect(t, func(cfg *Config) { cfg.MaxUnaryRetries = 1 })
		if _, err := client.Get(context.Background(), testKey); err == nil {
			t.Fatal("Get() = nil error for an always failing read")
		}
		if cluster.store.rangeCalls() != 2 {
			t.Fatalf("range calls = %d, want MaxUnaryRetries+1", cluster.store.rangeCalls())
		}
	})

	t.Run("business rejection is retried within the budget", func(t *testing.T) {
		cluster := newClusterStub(t, 6)
		cluster.store.setRangeFn(func(ctx context.Context, call int, _ *native.RangeRequest) (*native.RangeResponse, error) {
			if call == 1 {
				return &native.RangeResponse{Header: &native.ResponseHeader{ClusterId: 6, Error: stubRegionNotFound()}}, nil
			}
			return okRangeResponse(6, stubRegionID, 9), nil
		})
		client := cluster.connect(t, nil)
		resp, err := client.Get(context.Background(), testKey)
		if err != nil {
			t.Fatalf("Get() error = %v", err)
		}
		if resp.Header.Revision != 9 {
			t.Fatalf("Get() header = %+v", resp.Header)
		}
		if cluster.store.rangeCalls() != 2 {
			t.Fatalf("range calls = %d, want a refresh retry", cluster.store.rangeCalls())
		}
		if cluster.scheduler.regionCalls() != 2 {
			t.Fatalf("route lookups = %d, want a refresh after the region rejection", cluster.scheduler.regionCalls())
		}
	})
}

func TestGetWaitsForLeaderAndCancels(t *testing.T) {
	t.Run("leader appears within the budget", func(t *testing.T) {
		cluster := newClusterStub(t, 8)
		cluster.scheduler.setLeaderAbsent(2)
		client := cluster.connect(t, nil)
		if _, err := client.Get(context.Background(), testKey); err != nil {
			t.Fatalf("Get() error = %v", err)
		}
		if cluster.scheduler.regionCalls() != 3 {
			t.Fatalf("route lookups = %d, want the two leaderless probes plus the hit", cluster.scheduler.regionCalls())
		}
		if cluster.store.rangeCalls() != 1 {
			t.Fatalf("range calls = %d, want one data call", cluster.store.rangeCalls())
		}
	})

	t.Run("waiting is cancellable and never reaches the store", func(t *testing.T) {
		cluster := newClusterStub(t, 8)
		cluster.scheduler.setLeaderAbsent(1 << 20)
		client := cluster.connect(t, func(cfg *Config) { cfg.BackoffWaitBetween = 5 * time.Second })
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		if _, err := client.Get(ctx, testKey); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Get() error = %v, want DeadlineExceeded", err)
		}
		if elapsed := time.Since(start); elapsed > 3*time.Second {
			t.Fatalf("Get() waited %v, want the call context to cancel the bounded wait", elapsed)
		}
		if cluster.store.rangeCalls() != 0 {
			t.Fatalf("range calls = %d, want none without a leader", cluster.store.rangeCalls())
		}
		if cluster.scheduler.regionCalls() != 1 {
			t.Fatalf("route lookups = %d, want one probe before the cancelled wait", cluster.scheduler.regionCalls())
		}
	})
}

func TestCommitDecodesResults(t *testing.T) {
	cluster := newClusterStub(t, 12)
	client := cluster.connect(t, nil)

	resp, err := createTxn(client)
	if err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	if !resp.Succeeded || len(resp.Responses) != 1 || resp.Responses[0].GetResponsePut() == nil {
		t.Fatalf("Commit() response = %+v", resp)
	}
	req := cluster.store.lastCasRequest()
	if req.GetHeader().GetClusterId() != 12 || req.GetContext().GetRegionId() != stubRegionID {
		t.Fatalf("cas request identity = %+v/%+v", req.GetHeader(), req.GetContext())
	}
	if condition, ok := req.GetCondition().GetKind().(*native.CasCondition_ModRevision); !ok || condition.ModRevision != 0 {
		t.Fatalf("cas condition = %v, want mod revision 0", req.GetCondition())
	}

	cluster.store.setCasFn(func(context.Context, int, *native.CasRequest) (*native.CasResponse, error) {
		return &native.CasResponse{
			Header:    &native.ResponseHeader{ClusterId: 12},
			Execution: &native.ResultMeta{StoreId: 1, RegionId: stubRegionID, Revision: 3, RaftTerm: 1},
			Result: &native.CasResult{Kind: &native.CasResult_FailedReadCurrent{FailedReadCurrent: &native.FailedReadCurrent{
				Current: &native.KeyValue{Key: []byte(testKey), Value: []byte("v"), CreateRevision: 1, ModRevision: 3, Version: 1},
			}}},
		}, nil
	})
	resp, err = client.KV.Txn(context.Background()).
		If(Compare(ModRevision(testKey), "=", 2)).
		Then(OpPut(testKey, "v")).
		Else(OpGet(testKey)).
		Commit()
	if err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	if resp.Succeeded || len(resp.Responses) != 1 {
		t.Fatalf("Commit() response = %+v", resp)
	}
	read := resp.Responses[0].GetResponseRange()
	if read == nil || len(read.Kvs) != 1 || string(read.Kvs[0].Value) != "v" || read.Kvs[0].ModRevision != 3 {
		t.Fatalf("failure read = %+v", resp.Responses[0])
	}
}

func TestCommitDoesNotReplayAfterSend(t *testing.T) {
	cluster := newClusterStub(t, 2)
	cluster.store.setCasFn(func(context.Context, int, *native.CasRequest) (*native.CasResponse, error) {
		return nil, status.Error(codes.Unavailable, "store connection lost")
	})
	client := cluster.connect(t, func(cfg *Config) { cfg.MaxUnaryRetries = 5 })

	if _, err := createTxn(client); err == nil {
		t.Fatal("Commit() = nil error after a transport failure")
	} else if status.Code(err) != codes.Unavailable {
		t.Fatalf("Commit() error = %v, want Unavailable", err)
	}
	if cluster.store.casCount() != 1 {
		t.Fatalf("cas calls = %d, want exactly one send", cluster.store.casCount())
	}

	if _, err := createTxn(client); err == nil {
		t.Fatal("Commit() = nil error after a transport failure")
	}
	if cluster.store.casCount() != 2 {
		t.Fatalf("cas calls = %d, want a fresh attempt per Commit call", cluster.store.casCount())
	}
}

func TestCommitRetriesOnlyDefiniteRejections(t *testing.T) {
	t.Run("not admitted is retried", func(t *testing.T) {
		cluster := newClusterStub(t, 3)
		cluster.store.setCasFn(func(ctx context.Context, call int, _ *native.CasRequest) (*native.CasResponse, error) {
			if call == 1 {
				return &native.CasResponse{Header: &native.ResponseHeader{ClusterId: 3, Error: stubNotAdmitted()}}, nil
			}
			return okCasResponse(3, stubRegionID), nil
		})
		client := cluster.connect(t, nil)
		resp, err := createTxn(client)
		if err != nil {
			t.Fatalf("Commit() error = %v", err)
		}
		if !resp.Succeeded {
			t.Fatalf("Commit() response = %+v", resp)
		}
		if cluster.store.casCount() != 2 {
			t.Fatalf("cas calls = %d, want a retry of the definite rejection", cluster.store.casCount())
		}
	})

	t.Run("unknown outcome is never replayed", func(t *testing.T) {
		cluster := newClusterStub(t, 3)
		cluster.store.setCasFn(func(context.Context, int, *native.CasRequest) (*native.CasResponse, error) {
			return &native.CasResponse{Header: &native.ResponseHeader{ClusterId: 3, Error: stubOutcomeUnknown()}}, nil
		})
		client := cluster.connect(t, func(cfg *Config) { cfg.MaxUnaryRetries = 5 })
		if _, err := createTxn(client); err != rpctypes.ErrTimeout {
			t.Fatalf("Commit() error = %v, want the unknown outcome exposed", err)
		}
		if cluster.store.casCount() != 1 {
			t.Fatalf("cas calls = %d, want a single send for an unknown outcome", cluster.store.casCount())
		}
	})

	t.Run("local cancellation does not roll back the remote write", func(t *testing.T) {
		cluster := newClusterStub(t, 3)
		cluster.store.setCasFn(func(ctx context.Context, _ int, _ *native.CasRequest) (*native.CasResponse, error) {
			select {
			case <-ctx.Done():
			}
			return nil, status.FromContextError(ctx.Err()).Err()
		})
		client := cluster.connect(t, func(cfg *Config) { cfg.MaxUnaryRetries = 5 })
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		if _, err := createTxnWithCtx(client, ctx); err == nil {
			t.Fatal("Commit() = nil error after local cancellation")
		}
		if cluster.store.casCount() != 1 {
			t.Fatalf("cas calls = %d, want no rollback or replay after cancellation", cluster.store.casCount())
		}
	})

	t.Run("cluster mismatch is sticky for writes too", func(t *testing.T) {
		cluster := newClusterStub(t, 3)
		client := cluster.connect(t, nil)
		cluster.scheduler.setCluster(77)
		if _, err := createTxn(client); err != rpctypes.ErrClusterIDMismatch {
			t.Fatalf("Commit() error = %v, want %v", err, rpctypes.ErrClusterIDMismatch)
		}
		if cluster.store.casCount() != 0 {
			t.Fatalf("cas calls = %d, want none against a mismatched cluster", cluster.store.casCount())
		}
	})
}

func TestCommitOutcomeUnknownUpdatesRouteWithoutReplay(t *testing.T) {
	t.Run("forward to leader with hint routes subsequent calls to hinted store without replay", func(t *testing.T) {
		cluster := newClusterStub(t, 15)
		store2 := &kvStub{cluster: 15}
		store2.setRangeFn(func(_ context.Context, _ int, req *native.RangeRequest) (*native.RangeResponse, error) {
			return &native.RangeResponse{
				Header:    &native.ResponseHeader{ClusterId: 15},
				Execution: &native.ResultMeta{StoreId: 2, RegionId: req.GetContext().GetRegionId(), Revision: 6, RaftTerm: 2},
				Result:    &native.RangeResult{},
			}, nil
		})
		store2.setCasFn(func(_ context.Context, _ int, req *native.CasRequest) (*native.CasResponse, error) {
			return &native.CasResponse{
				Header:    &native.ResponseHeader{ClusterId: 15},
				Execution: &native.ResultMeta{StoreId: 2, RegionId: req.GetContext().GetRegionId(), Revision: 7, RaftTerm: 2},
				Result:    &native.CasResult{Kind: &native.CasResult_AppliedPut{AppliedPut: &native.AppliedPut{}}},
			}, nil
		})
		store2Addr := startStubServer(t, func(server *grpc.Server) {
			native.RegisterKvServer(server, store2)
		})
		cluster.scheduler.setStoreAddress(2, store2Addr)

		storeTwoID := uint64(2)
		cluster.store.setCasFn(func(context.Context, int, *native.CasRequest) (*native.CasResponse, error) {
			return &native.CasResponse{Header: &native.ResponseHeader{
				ClusterId: 15,
				Error: &native.Error{
					Message: "leader changed after proposal",
					Kind: &native.Error_OutcomeUnknown{OutcomeUnknown: &native.OutcomeUnknown{
						Cause:         native.OutcomeUnknown_FORWARD_TO_LEADER,
						LeaderStoreId: &storeTwoID,
					}},
				},
			}}, nil
		})

		client := cluster.connect(t, func(cfg *Config) { cfg.MaxUnaryRetries = 5 })
		_, err := createTxn(client)
		if err == nil || status.Code(err) != codes.Unavailable {
			t.Fatalf("Commit() error = %v (code %v), want Unavailable", err, status.Code(err))
		}
		if cluster.store.casCount() != 1 || store2.casCount() != 0 {
			t.Fatalf("cas calls = store1:%d store2:%d, want 1 and 0 without replay", cluster.store.casCount(), store2.casCount())
		}
		if cluster.scheduler.regionCalls() != 1 {
			t.Fatalf("region lookups = %d, want 1", cluster.scheduler.regionCalls())
		}

		readResp, err := client.Get(context.Background(), testKey)
		if err != nil {
			t.Fatalf("subsequent Get() error = %v", err)
		}
		if readResp.Header.MemberId != 2 {
			t.Fatalf("subsequent Get() member = %d, want 2", readResp.Header.MemberId)
		}
		if cluster.store.rangeCalls() != 0 || store2.rangeCalls() != 1 {
			t.Fatalf("range calls = store1:%d store2:%d, want 0 and 1", cluster.store.rangeCalls(), store2.rangeCalls())
		}
		if cluster.scheduler.regionCalls() != 1 {
			t.Fatalf("region lookups after hinted Get() = %d, want 1", cluster.scheduler.regionCalls())
		}

		writeResp, err := createTxn(client)
		if err != nil {
			t.Fatalf("subsequent Commit() error = %v", err)
		}
		if !writeResp.Succeeded || writeResp.Header.MemberId != 2 {
			t.Fatalf("subsequent Commit() = %+v, want Succeeded on member 2", writeResp)
		}
		if cluster.store.casCount() != 1 || store2.casCount() != 1 {
			t.Fatalf("cas calls = store1:%d store2:%d, want 1 and 1", cluster.store.casCount(), store2.casCount())
		}
	})

	t.Run("forward to leader without hint invalidates cached route without replay", func(t *testing.T) {
		cluster := newClusterStub(t, 16)
		store2 := &kvStub{cluster: 16}
		store2.setRangeFn(func(_ context.Context, _ int, req *native.RangeRequest) (*native.RangeResponse, error) {
			return &native.RangeResponse{
				Header:    &native.ResponseHeader{ClusterId: 16},
				Execution: &native.ResultMeta{StoreId: 2, RegionId: req.GetContext().GetRegionId(), Revision: 8, RaftTerm: 2},
				Result:    &native.RangeResult{},
			}, nil
		})
		store2Addr := startStubServer(t, func(server *grpc.Server) {
			native.RegisterKvServer(server, store2)
		})
		cluster.scheduler.setStoreAddress(2, store2Addr)

		cluster.store.setCasFn(func(context.Context, int, *native.CasRequest) (*native.CasResponse, error) {
			updated := stubRegionRoute()
			updated.Leader = &native.Peer{PeerId: 2, StoreId: 2}
			updated.Region.Peers = []*native.Peer{{PeerId: 1, StoreId: 1}, {PeerId: 2, StoreId: 2}}
			cluster.scheduler.setRoute(updated)
			return &native.CasResponse{Header: &native.ResponseHeader{
				ClusterId: 16,
				Error: &native.Error{
					Message: "leader lost without known successor",
					Kind: &native.Error_OutcomeUnknown{OutcomeUnknown: &native.OutcomeUnknown{
						Cause: native.OutcomeUnknown_FORWARD_TO_LEADER,
					}},
				},
			}}, nil
		})

		client := cluster.connect(t, func(cfg *Config) { cfg.MaxUnaryRetries = 5 })
		_, err := createTxn(client)
		if err == nil || status.Code(err) != codes.Unavailable {
			t.Fatalf("Commit() error = %v (code %v), want Unavailable", err, status.Code(err))
		}
		if cluster.store.casCount() != 1 {
			t.Fatalf("cas calls = %d, want 1", cluster.store.casCount())
		}

		readResp, err := client.Get(context.Background(), testKey)
		if err != nil {
			t.Fatalf("subsequent Get() error = %v", err)
		}
		if readResp.Header.MemberId != 2 || store2.rangeCalls() != 1 {
			t.Fatalf("subsequent Get() member = %d store2 ranges = %d, want 2 and 1", readResp.Header.MemberId, store2.rangeCalls())
		}
		if cluster.scheduler.regionCalls() != 2 {
			t.Fatalf("region lookups = %d, want 2 after route invalidation", cluster.scheduler.regionCalls())
		}
	})
}

func TestClusterMismatchIsSticky(t *testing.T) {
	t.Run("store response identity mismatch", func(t *testing.T) {
		cluster := newClusterStub(t, 11)
		cluster.store.setRangeFn(func(context.Context, int, *native.RangeRequest) (*native.RangeResponse, error) {
			return &native.RangeResponse{
				Header: &native.ResponseHeader{ClusterId: 99, Error: stubClusterMismatch(11, 99)},
			}, nil
		})
		client := cluster.connect(t, nil)
		if _, err := client.Get(context.Background(), testKey); err != rpctypes.ErrClusterIDMismatch {
			t.Fatalf("Get() error = %v, want %v", err, rpctypes.ErrClusterIDMismatch)
		}
		if cluster.store.rangeCalls() != 1 {
			t.Fatalf("range calls = %d, want a single rejected call", cluster.store.rangeCalls())
		}
		if _, err := client.Get(context.Background(), testKey); err != rpctypes.ErrClusterIDMismatch {
			t.Fatalf("second Get() error = %v, want the same sentinel", err)
		}
		if cluster.store.rangeCalls() != 1 {
			t.Fatalf("sticky client still called the store: %d range calls", cluster.store.rangeCalls())
		}
	})

	t.Run("scheduler identity mismatch", func(t *testing.T) {
		cluster := newClusterStub(t, 11)
		client := cluster.connect(t, nil)
		cluster.scheduler.setCluster(99)
		if _, err := client.Get(context.Background(), testKey); err != rpctypes.ErrClusterIDMismatch {
			t.Fatalf("Get() error = %v, want %v", err, rpctypes.ErrClusterIDMismatch)
		}
		lookups := cluster.scheduler.regionCalls()
		if _, err := client.Get(context.Background(), testKey); err != rpctypes.ErrClusterIDMismatch {
			t.Fatalf("second Get() error = %v, want the same sentinel", err)
		}
		if cluster.scheduler.regionCalls() != lookups {
			t.Fatalf("sticky client re-queried the scheduler: %d route lookups", cluster.scheduler.regionCalls())
		}
		if cluster.store.rangeCalls() != 0 {
			t.Fatalf("range calls = %d, want none against a mismatched cluster", cluster.store.rangeCalls())
		}
	})
}

func TestRouteCacheKeepsNewestRoute(t *testing.T) {
	cache := newRouteCache()
	leaderless := &regionRoute{regionID: 1, start: []byte("a"), end: []byte("z")}
	serving := &regionRoute{regionID: 1, start: []byte("a"), end: []byte("z"), leader: true, storeID: 1}

	first := cache.nextSeq()
	second := cache.nextSeq()
	cache.put(serving, second)
	cache.put(leaderless, first)
	if route, ok := cache.lookup([]byte("b")); !ok || route != serving {
		t.Fatalf("lookup = %v/%v, want the newer serving route", route, ok)
	}

	cache.invalidate(1)
	if _, ok := cache.lookup([]byte("b")); ok {
		t.Fatal("invalidated route still served a cache hit")
	}

	cache.put(leaderless, cache.nextSeq())
	if _, ok := cache.lookup([]byte("b")); ok {
		t.Fatal("leaderless route served a cache hit")
	}
	cache.put(serving, cache.nextSeq())
	if _, ok := cache.lookup([]byte("zz")); ok {
		t.Fatal("key outside the route served a cache hit")
	}
	if _, ok := cache.lookup([]byte("z")); ok {
		t.Fatal("key at the exclusive route end served a cache hit")
	}
	if _, ok := cache.lookup([]byte("a")); !ok {
		t.Fatal("key at the route start did not serve a cache hit")
	}
}
