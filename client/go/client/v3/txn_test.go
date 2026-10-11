package clientv3

import (
	"testing"

	pb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
)

// TestTxnExpressionToTxnRequest 覆盖 If/Then/Else 表达转换为正规化入口的 DTO：
// 条件保留 target/result/union，success/failure 保留同 key 与必要 flags，表达层
// 不做模板合法性判定，也不丢不被支持的值。网络 Commit 不在本测试范围。
func TestTxnExpressionToTxnRequest(t *testing.T) {
	const key = "/registry/compact_rev_key"

	// journal 形态：Version 等值比较 + 同 key Put（无 options）+ 同 key Get。
	journal := &txn{}
	_ = journal.
		If(Compare(Version(key), "=", 3)).
		Then(OpPut(key, "3")).
		Else(OpGet(key))
	req := journal.toTxnRequest()

	if len(req.Compare) != 1 || len(req.Success) != 1 || len(req.Failure) != 1 {
		t.Fatalf("journal DTO shape = %d compare/%d success/%d failure", len(req.Compare), len(req.Success), len(req.Failure))
	}
	cmp := req.Compare[0]
	if string(cmp.Key) != key || cmp.Target != pb.Compare_VERSION || cmp.Result != pb.Compare_EQUAL || len(cmp.RangeEnd) != 0 {
		t.Errorf("compare DTO = key %q/target %v/result %v/end %q", cmp.Key, cmp.Target, cmp.Result, cmp.RangeEnd)
	}
	version, ok := cmp.TargetUnion.(*pb.Compare_Version)
	if !ok || version.Version != 3 {
		t.Fatalf("VERSION union = %T/%v, want value 3", cmp.TargetUnion, version)
	}
	put := req.Success[0].GetRequestPut()
	if put == nil || string(put.Key) != key || string(put.Value) != "3" || put.Lease != int64(NoLease) || put.PrevKv {
		t.Errorf("success DTO = %v, want same-key put without lease/prevKv", put)
	}
	get := req.Failure[0].GetRequestRange()
	if get == nil || string(get.Key) != key || len(get.RangeEnd) != 0 || get.Revision != 0 || get.Limit != 0 || get.KeysOnly || get.CountOnly {
		t.Errorf("failure DTO = %v, want same-key latest point get", get)
	}

	// 不被支持的参数必须进入 DTO 供正规化入口拒绝，不能在表达层被清掉。
	unsupported := &txn{}
	_ = unsupported.
		If(Compare(ModRevision(key), "=", 2)).
		Then(OpPut(key, "3", WithLease(7), WithPrevKV())).
		Else(OpGet(key, WithRev(1), WithLimit(1)))
	ureq := unsupported.toTxnRequest()
	uput := ureq.Success[0].GetRequestPut()
	if uput == nil || uput.Lease != 7 || !uput.PrevKv {
		t.Errorf("unsupported put lease/prevKv dropped: %v", uput)
	}
	union, ok := ureq.Compare[0].TargetUnion.(*pb.Compare_ModRevision)
	if !ok || union.ModRevision != 2 {
		t.Fatalf("MOD union = %T/%v, want value 2", ureq.Compare[0].TargetUnion, union)
	}
	uget := ureq.Failure[0].GetRequestRange()
	if uget == nil || uget.Revision != 1 || uget.Limit != 1 {
		t.Errorf("unsupported failure history/limit dropped: %v", uget)
	}

	// 记录的是调用时的原参数：调用者之后改动自己的 slice 不影响已记录的表达。
	cmps := []Cmp{Compare(ModRevision(key), "=", 2)}
	ops := []Op{OpPut(key, "3")}
	recorded := &txn{}
	_ = recorded.If(cmps...).Then(ops...)
	cmps[0] = Compare(Version(key), "=", 9)
	ops[0] = OpDelete(key)
	rreq := recorded.toTxnRequest()
	if rreq.Compare[0].Target != pb.Compare_MOD || rreq.Success[0].GetRequestPut() == nil {
		t.Errorf("recorded args changed by caller-side mutation: %v/%v", rreq.Compare[0], rreq.Success[0])
	}
}
