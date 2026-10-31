package clientv3

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
	"github.com/13eholder/KubeMeta/client/internal/compat"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
)

func liveRuntimeClient(t *testing.T) *Client {
	t.Helper()
	endpoint := os.Getenv(liveSchedulerEnv)
	if endpoint == "" {
		t.Skipf("%s is not set", liveSchedulerEnv)
	}
	client, err := New(Config{Endpoints: []string{endpoint}, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return client
}

func TestLiveStoreNotFoundIsRetryableDiscovery(t *testing.T) {
	client := liveRuntimeClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	scheduler, err := client.schedulerClient()
	if err != nil {
		t.Fatal(err)
	}
	issued, err := scheduler.AllocId(ctx, &native.AllocIdRequest{Header: client.requestHeader(), Count: 1})
	if err != nil {
		t.Fatal(err)
	}
	if issued.GetHeader().GetError() != nil || issued.GetFirstId() == 0 {
		t.Fatalf("allocation = %+v", issued)
	}
	_, _, err = client.storeClient(ctx, issued.GetFirstId())
	if !retryable(err) {
		t.Fatalf("unregistered store discovery = %v, want a retryable discovery failure", err)
	}
	if status.Code(cause(err)) != codes.Unavailable {
		t.Fatalf("discovery code = %v, want Unavailable", status.Code(cause(err)))
	}
	missing, err := scheduler.GetStore(ctx, &native.GetStoreRequest{Header: client.requestHeader(), StoreId: issued.GetFirstId()})
	if err != nil {
		t.Fatal(err)
	}
	decision, classifyErr := compat.ClassifyError(compat.OperationWrite, missing.GetHeader().GetError())
	if classifyErr == nil || decision.Effect != compat.EffectUnknown {
		t.Fatalf("control-plane StoreNotFound authorized KV replay: %+v, %v", decision, classifyErr)
	}
}

func TestLiveCanceledCallsKeepSharedConnection(t *testing.T) {
	client := liveRuntimeClient(t)
	ctx, done := context.WithTimeout(context.Background(), 10*time.Second)
	defer done()
	key := fmt.Sprintf("/registry/pods/default/cancel-%d", time.Now().UnixNano())
	if _, err := client.Get(ctx, key); err != nil {
		t.Fatal(err)
	}
	route, ok := client.routes.lookup([]byte(key))
	if !ok {
		t.Fatal("successful read did not resolve its live route")
	}
	used, ok := client.storeTarget(route.storeID)
	if !ok || used.conn == nil {
		t.Fatal("successful read did not retain its actual connection")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := client.Get(canceled, key); status.Code(err) != codes.Canceled && err != context.Canceled {
		t.Fatalf("canceled Get = %v", err)
	}
	if used.conn.GetState() == connectivity.Shutdown {
		t.Fatal("one canceled Get closed the shared connection")
	}
	if _, err := client.Txn(canceled).If(Compare(ModRevision(key), "=", 0)).Then(OpPut(key, "canceled")).Commit(); status.Code(err) != codes.Canceled && err != context.Canceled {
		t.Fatalf("canceled Commit = %v", err)
	}
	if used.conn.GetState() == connectivity.Shutdown {
		t.Fatal("one canceled Commit closed the shared connection")
	}
	response, err := client.Txn(ctx).If(Compare(ModRevision(key), "=", 0)).Then(OpPut(key, "kept")).Commit()
	if err != nil || !response.Succeeded {
		t.Fatalf("independent write after cancellation = %+v, %v", response, err)
	}
	current, ok := client.storeTarget(route.storeID)
	if !ok || current.conn != used.conn {
		t.Fatal("unrelated calls could not reuse their original connection")
	}
	read, err := client.Get(ctx, key)
	if err != nil || len(read.Kvs) != 1 || string(read.Kvs[0].Value) != "kept" || read.Kvs[0].Version != 1 {
		t.Fatalf("independent write result = %+v, %v", read, err)
	}
}
