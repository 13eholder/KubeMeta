package clientv3

// CompactOp 表示一次 compact 操作；字段是私有表示，不是对外契约。
type CompactOp struct{}

// CompactOption 按传入顺序修改 CompactOp。
type CompactOption func(*CompactOp)
