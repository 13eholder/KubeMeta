package clientv3

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
	"github.com/13eholder/KubeMeta/client/internal/compat"
)

const liveSchedulerEnv = "KUBEMETA_LIVE_SCHEDULER"

func seedStaleFollowerRoute(t *testing.T, client *Client, route *native.RegionRoute, followerStore uint64) {
	t.Helper()
	stale := routeFromNative(route)
	if stale == nil {
		t.Fatalf("live route cannot be converted to a cache entry: %+v", route)
	}
	stale.storeID = followerStore
	stale.leader = true
	client.routes.put(stale, client.routes.nextSeq())
}

func liveFollowerClient(ctx context.Context, t *testing.T, client *Client, followerStore uint64) native.KvClient {
	t.Helper()
	scheduler, err := client.schedulerClient()
	if err != nil {
		t.Fatalf("schedulerClient() error = %v", err)
	}
	resp, err := scheduler.GetStore(ctx, &native.GetStoreRequest{Header: client.requestHeader(), StoreId: followerStore})
	if err != nil {
		t.Fatalf("live GetStore(%d) error = %v", followerStore, err)
	}
	header := resp.GetHeader()
	if header == nil || header.GetError() != nil || header.GetClusterId() != client.cluster {
		t.Fatalf("live GetStore(%d) header = %+v, want an error-free header for the bound cluster %d", followerStore, header, client.cluster)
	}
	if resp.GetStore().GetClientAddress() == "" {
		t.Fatalf("live GetStore(%d) response carries no client address", followerStore)
	}
	target, err := dialTarget(resp.GetStore().GetClientAddress())
	if err != nil {
		t.Fatalf("dialTarget(%q) error = %v", resp.GetStore().GetClientAddress(), err)
	}
	conn, err := client.storeConn(target)
	if err != nil {
		t.Fatalf("storeConn(%q) error = %v", target, err)
	}
	return native.NewKvClient(conn)
}

func liveRejectedFollowerWrite(ctx context.Context, t *testing.T, client *Client, route *native.RegionRoute, followerStore uint64, key string) {
	t.Helper()
	builder := &txn{
		client: client,
		cmp:    []Cmp{Compare(ModRevision(key), "=", 0)},
		suc:    []Op{OpPut(key, "not-leader-live")},
	}
	params, err := compat.NormalizeTxnRequest(builder.toTxnRequest())
	if err != nil {
		t.Fatalf("NormalizeTxnRequest() error = %v", err)
	}
	region := route.GetRegion()
	req, err := compat.BindTxnRequest(params, client.requestHeader(), &native.RegionContext{
		RegionId: region.GetRegionId(),
		Epoch:    region.GetEpoch(),
	})
	if err != nil {
		t.Fatalf("BindTxnRequest() error = %v", err)
	}
	follower := liveFollowerClient(ctx, t, client, followerStore)
	resp, err := follower.CompareAndMutate(ctx, req)
	if err != nil {
		t.Fatalf("native follower write transport error = %v", err)
	}
	if resp.GetExecution() != nil || resp.GetResult() != nil {
		t.Fatalf("native follower write was executed: %+v", resp)
	}
	nativeErr := resp.GetHeader().GetError()
	if nativeErr == nil {
		t.Fatal("the real follower accepted a create addressed to a follower")
	}
	if _, ok := nativeErr.GetKind().(*native.Error_NotLeader); !ok {
		t.Fatalf("real follower rejection = %v, want NotLeader", nativeErr)
	}
}

func TestLiveNotLeaderRetry(t *testing.T) {
	endpoint := os.Getenv(liveSchedulerEnv)
	if endpoint == "" {
		t.Skipf("%s is not set: skipping the live not-leader retry test", liveSchedulerEnv)
	}
	client, err := New(Config{Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	key := "/registry/live/not-leader/" + strconv.FormatInt(time.Now().UnixNano(), 10)

	scheduler, err := client.schedulerClient()
	if err != nil {
		t.Fatalf("schedulerClient() error = %v", err)
	}
	regionResp, err := scheduler.GetRegion(ctx, &native.GetRegionRequest{Header: client.requestHeader(), Key: []byte(key)})
	if err != nil {
		t.Fatalf("live GetRegion() error = %v", err)
	}
	header := regionResp.GetHeader()
	if header == nil || header.GetError() != nil || header.GetClusterId() != client.cluster {
		t.Fatalf("live GetRegion() header = %+v, want an error-free header for the bound cluster %d", header, client.cluster)
	}
	route := regionResp.GetRoute()
	if route == nil || route.GetRegion() == nil || route.GetLeader() == nil || route.GetLeader().GetStoreId() == 0 {
		t.Fatalf("live GetRegion() route = %+v, want a routed region with a leader", route)
	}
	leaderStore := route.GetLeader().GetStoreId()
	var followerStore uint64
	for _, peer := range route.GetRegion().GetPeers() {
		if peer.GetStoreId() != leaderStore && peer.GetStoreId() != 0 {
			followerStore = peer.GetStoreId()
			break
		}
	}
	if followerStore == 0 {
		t.Fatalf("live region exposes no follower peer: %+v", route.GetRegion().GetPeers())
	}

	liveRejectedFollowerWrite(ctx, t, client, route, followerStore, key)

	seedStaleFollowerRoute(t, client, route, followerStore)
	readResp, err := client.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get() after a stale follower route error = %v", err)
	}
	if readResp.Header.MemberId != leaderStore {
		t.Fatalf("Get() served by member %d, want the leader store %d after the read barrier rejection",
			readResp.Header.MemberId, leaderStore)
	}

	seedStaleFollowerRoute(t, client, route, followerStore)
	writeResp, err := client.KV.Txn(ctx).
		If(Compare(ModRevision(key), "=", 0)).
		Then(OpPut(key, "not-leader-live")).
		Commit()
	if err != nil {
		t.Fatalf("Commit() after a stale follower route error = %v", err)
	}
	if !writeResp.Succeeded {
		t.Fatalf("Commit() response = %+v, want the create to succeed on the leader", writeResp)
	}
	if writeResp.Header.MemberId != leaderStore {
		t.Fatalf("Commit() served by member %d, want the leader store %d after the follower rejection",
			writeResp.Header.MemberId, leaderStore)
	}
	if served, ok := client.routes.lookup([]byte(key)); !ok || served.storeID != leaderStore {
		t.Fatalf("cached route after the follower rejection = %+v, want the leader store %d", served, leaderStore)
	}

	getResp, err := client.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if len(getResp.Kvs) != 1 || getResp.Kvs[0].Version != 1 {
		t.Fatalf("Get() kvs = %+v, want exactly one key-value at version 1 (no duplicated write)", getResp.Kvs)
	}
}
