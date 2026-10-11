package clientv3

import (
	"context"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
)

// TestWithRequireLeaderMetadata 覆盖 hasleader 的写入与已有 outgoing metadata 的
// 保留：整体复制后覆盖单个键，不改写调用者的 metadata，也不注入其他键。
func TestWithRequireLeaderMetadata(t *testing.T) {
	base := context.Background()

	// 没有 outgoing metadata 时新建一份只含 hasleader 的 metadata。
	fresh, ok := metadata.FromOutgoingContext(WithRequireLeader(base))
	if !ok {
		t.Fatal("WithRequireLeader must attach outgoing metadata")
	}
	if got := fresh.Get(rpctypes.MetadataRequireLeaderKey); len(got) != 1 || got[0] != rpctypes.MetadataHasLeader {
		t.Errorf("hasleader = %v, want [%q]", got, rpctypes.MetadataHasLeader)
	}
	if n := fresh.Len(); n != 1 {
		t.Errorf("metadata keys = %d, want only hasleader", n)
	}

	// 已有 metadata 的其他 key 保留，hasleader 被覆盖，调用者的 metadata 不变。
	original := metadata.Pairs("existing", "kept", rpctypes.MetadataRequireLeaderKey, "false")
	withLeader, ok := metadata.FromOutgoingContext(WithRequireLeader(metadata.NewOutgoingContext(base, original)))
	if !ok {
		t.Fatal("WithRequireLeader must keep outgoing metadata")
	}
	if got := withLeader.Get("existing"); len(got) != 1 || got[0] != "kept" {
		t.Errorf("existing metadata key = %v, want [kept]", got)
	}
	if got := withLeader.Get(rpctypes.MetadataRequireLeaderKey); len(got) != 1 || got[0] != rpctypes.MetadataHasLeader {
		t.Errorf("hasleader = %v, want overwritten to [%q]", got, rpctypes.MetadataHasLeader)
	}
	if got := original.Get(rpctypes.MetadataRequireLeaderKey); len(got) != 1 || got[0] != "false" {
		t.Errorf("caller metadata mutated: hasleader = %v, want unchanged", got)
	}
}
