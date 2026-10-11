package clientv3

import (
	pb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
)

// Cmp 是需要比较的字段、比较方式与比较值，由 Txn.If 消费。
//
// 它是以兼容 Compare 为底层表示的 named type（字段与 oneof 由 etcdserverpb
// 生成物提供），不是上游类型的别名。
type Cmp pb.Compare

// Version 返回按 key 的版本号比较的 Cmp：只设置 key 与 VERSION target，
// target union 由 Compare 写入。
func Version(key string) Cmp {
	return Cmp{Key: []byte(key), Target: pb.Compare_VERSION}
}

// ModRevision 返回按 key 的 mod revision 比较的 Cmp：只设置 key 与 MOD target，
// target union 由 Compare 写入。
func ModRevision(key string) Cmp {
	return Cmp{Key: []byte(key), Target: pb.Compare_MOD}
}

// Compare 把比较方式与比较值写入 cmp 并返回：=、!=、>、< 分别是 EQUAL、
// NOT_EQUAL、GREATER、LESS。
//
// MOD/VERSION/CREATE 只接受 int 或 int64，VALUE 只接受 string，LEASE 只接受
// LeaseID；比较值为 0 时 union 仍然存在（是"与 0 比较"，不是缺省/未设置）。
// 未知比较方式、未知 target 或不可转换的值类型保持构造 panic，不换成另一个值
// 也不留下空 union。
func Compare(cmp Cmp, result string, v any) Cmp {
	var r pb.Compare_CompareResult
	switch result {
	case "=":
		r = pb.Compare_EQUAL
	case "!=":
		r = pb.Compare_NOT_EQUAL
	case ">":
		r = pb.Compare_GREATER
	case "<":
		r = pb.Compare_LESS
	default:
		panic("clientv3: unknown compare result")
	}
	cmp.Result = r

	switch cmp.Target {
	case pb.Compare_VALUE:
		val, ok := v.(string)
		if !ok {
			panic("clientv3: value compare is only with string values")
		}
		cmp.TargetUnion = &pb.Compare_Value{Value: []byte(val)}
	case pb.Compare_LEASE:
		leaseID, ok := v.(LeaseID)
		if !ok {
			panic("clientv3: lease compare is only with LeaseID")
		}
		cmp.TargetUnion = &pb.Compare_Lease{Lease: int64(leaseID)}
	default:
		val := compareInt64(v)
		switch cmp.Target {
		case pb.Compare_CREATE:
			cmp.TargetUnion = &pb.Compare_CreateRevision{CreateRevision: val}
		case pb.Compare_MOD:
			cmp.TargetUnion = &pb.Compare_ModRevision{ModRevision: val}
		case pb.Compare_VERSION:
			cmp.TargetUnion = &pb.Compare_Version{Version: val}
		default:
			panic("clientv3: unknown compare target")
		}
	}
	return cmp
}

// compareInt64 是版本类比较值的内部 int64 转换：只接受 int 与 int64。
func compareInt64(v any) int64 {
	switch v := v.(type) {
	case int:
		return int64(v)
	case int64:
		return v
	default:
		panic("clientv3: compare value must be int or int64")
	}
}
