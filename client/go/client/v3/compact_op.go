package clientv3

// CompactOp 表示一次 compact 操作；字段是私有表示，不是对外契约。
type CompactOp struct {
	physical bool
}

// CompactOption 按传入顺序修改 CompactOp。
type CompactOption func(*CompactOp)

// WithCompactPhysical 要求 compact 物理删除历史数据，而不是只做可回收标记；
// 网络 Compact 入口本身仍不可用。
func WithCompactPhysical() CompactOption {
	return func(co *CompactOp) { co.physical = true }
}
