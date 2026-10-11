package clientv3

import (
	pb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
)

// opType 是 Op 的操作类型；零值无效。
type opType int

const (
	tRange opType = iota + 1
	tPut
	tDeleteRange
)

// Op 表示一次 KV 操作及其参数：key/end 是 range 的两端（end 为空表示点操作），
// rev/limit/countOnly/keysOnly 作用于读，leaseID/val 作用于 put，
// progressNotify/createdNotify 是 watch 专用的记录。字段是私有表示，不是对外契约。
//
// 构造时拒绝不合 op 类型的 options：每个 With* 只接受其适用 op（见各 option
// 说明），其余组合（如 put 配 WithRange）在 applyOpts 阶段 panic，panic 信息
// 同时含 op 与 option 名，不让不适用参数在 DTO 转换里被静默丢弃。op 自身适用但
// 值不受支持的参数（非零 leaseID、prevKV 真值、负 rev/limit、无界 prefix
// sentinel 等）原样保留，交给消费 DTO 的正规化入口拒绝（见 txn.go 的私有 DTO
// 转换），不先被丢弃或改写成默认值。
type Op struct {
	t     opType
	key   string
	end   string
	val   string
	rev   int64
	limit int64

	leaseID LeaseID

	countOnly bool
	keysOnly  bool
	prevKV    bool

	progressNotify bool
	createdNotify  bool
}

// OpOption 按传入顺序修改 Op；后传入的覆盖先传入的。
type OpOption func(*Op)

// applyOpts 按传入顺序应用 options；不合当前 op 类型的 option 在这里 panic。
func (op *Op) applyOpts(opts []OpOption) {
	for _, opt := range opts {
		opt(op)
	}
}

// opName 返回 opType 对应的公开构造名，用于不合用 options 的 panic 诊断。
func (t opType) opName() string {
	switch t {
	case tRange:
		return "OpGet"
	case tPut:
		return "OpPut"
	case tDeleteRange:
		return "OpDelete"
	}
	return "unknown op type"
}

// requireOpt 校验 option 是否适用于当前 op 类型：不合 op 类型的组合在构造时
// panic，panic 信息同时含 op 名与 option 名。
func (op *Op) requireOpt(opt string, valid ...opType) {
	for _, t := range valid {
		if op.t == t {
			return
		}
	}
	panic("clientv3: " + op.t.opName() + " does not accept option " + opt)
}

// OpGet 构造一次 range 操作：默认点读 key，opts 按传入顺序应用。合法 options 为
// WithRange/WithPrefix（区间）、WithRev/WithLimit（历史版本与条数上限）与
// WithCountOnly/WithKeysOnly（投影）；WithProgressNotify/WithCreatedNotify 是
// watch 专用记录，允许传入但不进入 DTO。其余 options 与 range 不合用，传入即
// 构造 panic。
func OpGet(key string, opts ...OpOption) Op {
	op := Op{t: tRange, key: key}
	op.applyOpts(opts)
	return op
}

// OpPut 构造一次 put 操作：值是 val 的字节，opts 按传入顺序应用。合法 options
// 只有 WithLease 与 WithPrevKV；其余 options（range 两端、rev/limit、投影、
// ProgressNotify/CreatedNotify）与 put 不合用，传入即构造 panic，不会在 DTO
// 转换里被静默丢弃。lease 与 prevKV 等由正规化拒绝的值原样保留，不在这里清成
// 0/false。
func OpPut(key, val string, opts ...OpOption) Op {
	op := Op{t: tPut, key: key, val: val}
	op.applyOpts(opts)
	return op
}

// OpDelete 构造一次 delete 操作，opts 按传入顺序应用。合法 options 为
// WithRange/WithPrefix（end 原样保留，供正规化拒绝范围删除）与 WithPrevKV；
// 其余 options（rev/limit、投影、lease、ProgressNotify/CreatedNotify）与
// delete 不合用，传入即构造 panic。range delete 不在这里被当成普通成功或普通
// 点删处理。
func OpDelete(key string, opts ...OpOption) Op {
	op := Op{t: tDeleteRange, key: key}
	op.applyOpts(opts)
	return op
}

// WithRange 把 range/delete 操作的结束键设置为 endKey，即区间 [key, endKey)；
// 其余 op（put）传入即构造 panic。
func WithRange(endKey string) OpOption {
	return func(op *Op) {
		op.requireOpt("WithRange", tRange, tDeleteRange)
		op.end = endKey
	}
}

// WithPrefix 把 range/delete 操作的 key 扩成 prefix 区间 [key, getPrefix(key))；
// 其余 op（put）传入即构造 panic。
//
// 空 key 的 key 与 end 都是单零字节。全 0xff（或尾部连续 0xff）的 key 得到
// 的 end 可能是单零字节 sentinel：它表示无界，不是字面结束键，消费方必须按
// 无界拒绝，不能当有限上界使用。
func WithPrefix() OpOption {
	return func(op *Op) {
		op.requireOpt("WithPrefix", tRange, tDeleteRange)
		if len(op.key) == 0 {
			op.key, op.end = noPrefixEnd, noPrefixEnd
			return
		}
		op.end = getPrefix(op.key)
	}
}

// GetPrefixRangeEnd 返回 prefix 区间的结束键，区间是
// [prefix, GetPrefixRangeEnd(prefix))。
func GetPrefixRangeEnd(prefix string) string {
	return getPrefix(prefix)
}

// noPrefixEnd 是"没有下一个前缀"时的结束键 sentinel：单零字节在兼容语义里
// 表示无界，本身不是有限上界。
const noPrefixEnd = "\x00"

// getPrefix 复制 key 后从右向左找第一个非 0xff 字节，加一并从该字节截断，
// 作为下一个前缀；全 0xff（含空串）没有下一个前缀，返回 noPrefixEnd。
func getPrefix(key string) string {
	end := []byte(key)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return string(end[:i+1])
		}
	}
	return noPrefixEnd
}

// WithRev 设置 range 操作读取的历史 revision；0 表示最新。负值原样保留，由
// 正规化入口拒绝，不会在这里被改成"最新"。put/delete 传入即构造 panic。
func WithRev(rev int64) OpOption {
	return func(op *Op) {
		op.requireOpt("WithRev", tRange)
		op.rev = rev
	}
}

// WithLimit 设置 range 操作返回的条数上限；0 表示不限。负值原样保留，由
// 正规化入口拒绝，不会在这里被改成"不限"。put/delete 传入即构造 panic。
func WithLimit(limit int64) OpOption {
	return func(op *Op) {
		op.requireOpt("WithLimit", tRange)
		op.limit = limit
	}
}

// WithCountOnly 让 range 操作只统计匹配数量，不返回 KV；put/delete 传入即构造
// panic。
func WithCountOnly() OpOption {
	return func(op *Op) {
		op.requireOpt("WithCountOnly", tRange)
		op.countOnly = true
	}
}

// WithKeysOnly 让 range 操作只返回 key：KV 元数据保留，value 为空；put/delete
// 传入即构造 panic。
func WithKeysOnly() OpOption {
	return func(op *Op) {
		op.requireOpt("WithKeysOnly", tRange)
		op.keysOnly = true
	}
}

// WithLease 设置 put 的 lease ID；非零值原样保留给正规化入口拒绝，不在这里清成
// NoLease。其余 op（range/delete）传入即构造 panic。
func WithLease(leaseID LeaseID) OpOption {
	return func(op *Op) {
		op.requireOpt("WithLease", tPut)
		op.leaseID = leaseID
	}
}

// WithPrevKV 要求返回操作前的 KV：put/delete 的 prev KV。其余 op（range）传入
// 即构造 panic。
func WithPrevKV() OpOption {
	return func(op *Op) {
		op.requireOpt("WithPrevKV", tPut, tDeleteRange)
		op.prevKV = true
	}
}

// WithProgressNotify 让 watch 周期性收到进度通知；在当前 op 记录中只对 range
// 形态记录，put/delete 传入即构造 panic。
func WithProgressNotify() OpOption {
	return func(op *Op) {
		op.requireOpt("WithProgressNotify", tRange)
		op.progressNotify = true
	}
}

// WithCreatedNotify 让 watch 在创建时收到通知；在当前 op 记录中只对 range 形态
// 记录，put/delete 传入即构造 panic。
func WithCreatedNotify() OpOption {
	return func(op *Op) {
		op.requireOpt("WithCreatedNotify", tRange)
		op.createdNotify = true
	}
}

// toRequestOp 把记录的操作转换成兼容 DTO 请求，只映射 DTO 能表达的字段：
// range 的 key/end/rev/limit/keysOnly/countOnly、put 的 value/lease/prevKV、
// delete 的 end/prevKV。watch 专用的 progressNotify/createdNotify 不是
// TxnRequest 的组成部分，不进入 DTO。
func (op Op) toRequestOp() *pb.RequestOp {
	switch op.t {
	case tRange:
		return &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: op.toRangeRequest()}}
	case tPut:
		return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: op.toPutRequest()}}
	case tDeleteRange:
		return &pb.RequestOp{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: op.toDeleteRangeRequest()}}
	default:
		panic("clientv3: Op has no operation type")
	}
}

// toRangeRequest 构造 range DTO 请求；sort/serializable/四 filters 保持零值，
// 调用者没有给出这些参数就不制造默认排序或过滤。
func (op Op) toRangeRequest() *pb.RangeRequest {
	return &pb.RangeRequest{
		Key:       []byte(op.key),
		RangeEnd:  []byte(op.end),
		Limit:     op.limit,
		Revision:  op.rev,
		KeysOnly:  op.keysOnly,
		CountOnly: op.countOnly,
	}
}

// toPutRequest 构造 put DTO 请求；lease 与 prevKV 原样进入 DTO，让正规化入口
// 能看到并拒绝不支持的值。
func (op Op) toPutRequest() *pb.PutRequest {
	return &pb.PutRequest{
		Key:    []byte(op.key),
		Value:  []byte(op.val),
		Lease:  int64(op.leaseID),
		PrevKv: op.prevKV,
	}
}

// toDeleteRangeRequest 构造 delete DTO 请求；range_end 与 prevKV 原样进入 DTO，
// 区间 delete 不被改写成点删。
func (op Op) toDeleteRangeRequest() *pb.DeleteRangeRequest {
	return &pb.DeleteRangeRequest{
		Key:      []byte(op.key),
		RangeEnd: []byte(op.end),
		PrevKv:   op.prevKV,
	}
}
