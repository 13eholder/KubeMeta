package clientv3

import (
	pb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
)

// txn 是 Txn 接口的私有表达实现：If/Then/Else 只记录调用者传入的 Cmp/Op 原参数
// （包括不被支持的非零 lease、prevKV 真值、负 rev/limit），不在表达层做模板
// 合法性判定，也不复制一套执行器或元数据规则。四模板合法性由消费 DTO 的单一
// 正规化入口判定，本类型不是第二个执行器。
type txn struct {
	cmp  []Cmp
	suc  []Op
	fail []Op
}

var _ Txn = (*txn)(nil)

// If 记录比较条件；重复调用时后一次取代前一次，参数在调用时复制。
func (tx *txn) If(cs ...Cmp) Txn {
	tx.cmp = append([]Cmp(nil), cs...)
	return tx
}

// Then 记录条件成立时执行的操作；参数在调用时复制。
func (tx *txn) Then(ops ...Op) Txn {
	tx.suc = append([]Op(nil), ops...)
	return tx
}

// Else 记录条件不成立时执行的操作；参数在调用时复制。
func (tx *txn) Else(ops ...Op) Txn {
	tx.fail = append([]Op(nil), ops...)
	return tx
}

// Commit 是明确不可用入口：本包没有连接、路由与远端执行 runtime，无法提交
// 事务；纯表达（If/Then/Else 记录参数与私有 DTO 转换）不因此变成可执行的网络
// 提交。
func (tx *txn) Commit() (*TxnResponse, error) {
	panic(unavailablePanic("Txn.Commit"))
}

// toTxnRequest 把记录的表达转换为兼容 DTO 请求，作为唯一正规化入口的纯输入。
// 转换不改写原参数：比较条件保持原 target/result/union（含 union 值为 0 的
// 比较），操作保持原 key 与 lease/prevKV/rev/limit/keys/count flags，供正规化
// 入口拒绝其中不被支持的值。
func (tx *txn) toTxnRequest() *pb.TxnRequest {
	req := &pb.TxnRequest{
		Compare: make([]*pb.Compare, 0, len(tx.cmp)),
		Success: make([]*pb.RequestOp, 0, len(tx.suc)),
		Failure: make([]*pb.RequestOp, 0, len(tx.fail)),
	}
	for i := range tx.cmp {
		req.Compare = append(req.Compare, (*pb.Compare)(&tx.cmp[i]))
	}
	for i := range tx.suc {
		req.Success = append(req.Success, tx.suc[i].toRequestOp())
	}
	for i := range tx.fail {
		req.Failure = append(req.Failure, tx.fail[i].toRequestOp())
	}
	return req
}
