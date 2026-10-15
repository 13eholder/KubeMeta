package clientv3

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/status"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
)

func TestCloseIsIdempotentAndEndsCtx(t *testing.T) {
	cluster := newClusterStub(t, 1)
	client, err := New(Config{Endpoints: []string{cluster.endpoint}})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	select {
	case <-client.Ctx().Done():
	default:
		t.Fatal("Ctx() did not end after Close")
	}
	if _, err := client.Get(context.Background(), testKey); !errors.Is(err, context.Canceled) {
		t.Fatalf("Get() after Close error = %v, want cancellation", err)
	}
	if _, err := createTxn(client); !errors.Is(err, context.Canceled) {
		t.Fatalf("Commit() after Close error = %v, want cancellation", err)
	}
	if endpoints := client.Endpoints(); len(endpoints) != 1 || endpoints[0] != cluster.endpoint {
		t.Fatalf("Endpoints() after Close = %v", endpoints)
	}
	if cluster.store.casCount() != 0 || cluster.store.rangeCalls() != 0 {
		t.Fatalf("closed client reached the store: %d range/%d cas calls",
			cluster.store.rangeCalls(), cluster.store.casCount())
	}
}

func TestCloseCancelsInflightCall(t *testing.T) {
	cluster := newClusterStub(t, 1)
	release := make(chan struct{})
	defer close(release)
	cluster.store.setRangeFn(func(ctx context.Context, _ int, _ *native.RangeRequest) (*native.RangeResponse, error) {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil, status.FromContextError(ctx.Err()).Err()
	})
	client := cluster.connect(t, nil)

	result := make(chan error, 1)
	go func() {
		_, err := client.Get(context.Background(), testKey)
		result <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for cluster.store.rangeCalls() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if cluster.store.rangeCalls() == 0 {
		t.Fatal("range call never reached the store")
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("in-flight Get() error = %v, want cancellation", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight Get() did not return after Close")
	}
}

func TestUnimplementedEntriesPanic(t *testing.T) {
	cluster := newClusterStub(t, 1)
	client := cluster.connect(t, nil)
	cases := []struct {
		name string
		call func()
	}{
		{"KV.Compact", func() { _, _ = client.KV.Compact(context.Background(), 1) }},
		{"Watcher.Watch", func() { _ = client.Watcher.Watch(context.Background(), testKey) }},
		{"Watcher.RequestProgress", func() { _ = client.Watcher.RequestProgress(context.Background()) }},
		{"Watcher.Close", func() { _ = client.Watcher.Close() }},
		{"Lease.Grant", func() { _, _ = client.Lease.Grant(context.Background(), 1) }},
		{"Maintenance.Status", func() { _, _ = client.Maintenance.Status(context.Background(), "127.0.0.1:2379") }},
		{"Cluster.MemberList", func() { _, _ = client.Cluster.MemberList(context.Background()) }},
		{"Cluster.MemberAdd", func() { _, _ = client.Cluster.MemberAdd(context.Background(), []string{"127.0.0.1:2381"}) }},
		{"Cluster.MemberAddAsLearner", func() { _, _ = client.Cluster.MemberAddAsLearner(context.Background(), []string{"127.0.0.1:2381"}) }},
		{"Cluster.MemberRemove", func() { _, _ = client.Cluster.MemberRemove(context.Background(), 1) }},
		{"Cluster.MemberPromote", func() { _, _ = client.Cluster.MemberPromote(context.Background(), 1) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("%s did not panic", tc.name)
				}
			}()
			tc.call()
		})
	}
}
