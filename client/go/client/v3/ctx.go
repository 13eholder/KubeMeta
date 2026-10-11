package clientv3

import (
	"context"

	"google.golang.org/grpc/metadata"

	"github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
)

// WithRequireLeader 让请求只发给具有 leader 角色的节点：在 ctx 的 outgoing
// metadata 上设置 hasleader=true。
//
// 已有 outgoing metadata 会先整体复制再覆盖 hasleader，其他 key 保留，不修改
// 调用者传入的 metadata；没有 outgoing metadata 时新建一份。这里只写这一项
// metadata，不自动注入 version 等其他键，也不做节点能力探测。
func WithRequireLeader(ctx context.Context) context.Context {
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok { // 没有 outgoing metadata：新建只含 hasleader 的一份
		return metadata.NewOutgoingContext(ctx, metadata.Pairs(rpctypes.MetadataRequireLeaderKey, rpctypes.MetadataHasLeader))
	}
	copied := md.Copy() // 复制后覆盖，避免改动调用者的 metadata
	copied.Set(rpctypes.MetadataRequireLeaderKey, rpctypes.MetadataHasLeader)
	return metadata.NewOutgoingContext(ctx, copied)
}
