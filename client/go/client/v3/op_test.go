package clientv3

import (
	"fmt"
	"strings"
	"testing"

	pb "github.com/13eholder/KubeMeta/client/api/v3/etcdserverpb"
)

// TestPrefixRangeEndBoundaries 覆盖 prefix 到结束键的实际字节结果：普通 key、
// 非 UTF-8 尾字节、全 0xff 的 sentinel 与空 key，以及 options 的先后顺序。
func TestPrefixRangeEndBoundaries(t *testing.T) {
	cases := []struct {
		name   string
		prefix string
		end    string
	}{
		{"ascii", "foo", "fop"},
		{"truncate at trailing ff", string([]byte{0x61, 0xff}), string([]byte{0x62})},
		{"increment at last non-ff", string([]byte{0x61, 0xff, 0x62}), string([]byte{0x61, 0xff, 0x63})},
		{"all ff", string([]byte{0xff, 0xff}), "\x00"},
		{"empty", "", "\x00"},
	}
	for _, tc := range cases {
		if got := GetPrefixRangeEnd(tc.prefix); got != tc.end {
			t.Errorf("%s: GetPrefixRangeEnd(%q) = %q, want %q", tc.name, tc.prefix, got, tc.end)
		}
	}

	// 全 0xff 的 end 是无界 sentinel（单零字节），不是字面有限的结束键：表达层
	// 必须原样保留它，由正规化入口按"无界"拒绝。
	allFF := string([]byte{0xff, 0xff})
	op := OpGet(allFF, WithPrefix())
	if op.key != allFF || op.end != noPrefixEnd {
		t.Errorf("OpGet(%q, WithPrefix()) key/end = %q/%q, want key unchanged and sentinel end", allFF, op.key, op.end)
	}
	if r := op.toRequestOp().GetRequestRange(); string(r.RangeEnd) != "\x00" {
		t.Errorf("all-ff prefix DTO range_end = %q, want single zero byte sentinel", r.RangeEnd)
	}

	// 空 key 的 key 与 end 都是单零字节。
	empty := OpGet("", WithPrefix())
	if empty.key != "\x00" || empty.end != "\x00" {
		t.Errorf("OpGet(\"\", WithPrefix()) key/end = %q/%q, want \"\\x00\"/\"\\x00\"", empty.key, empty.end)
	}

	// options 按传入顺序生效：后传入的 WithRange/WithPrefix 覆盖先传入的 end。
	if ordered := OpGet("foo", WithPrefix(), WithRange("z")); ordered.end != "z" {
		t.Errorf("later WithRange must win: end = %q, want %q", ordered.end, "z")
	}
	if ordered := OpGet("foo", WithRange("z"), WithPrefix()); ordered.end != "fop" {
		t.Errorf("later WithPrefix must win: end = %q, want %q", ordered.end, "fop")
	}
}

// TestOpOptionsPreserveParameters 覆盖带消费者可见差异的参数保留：历史 revision/
// limit 不被改写成 latest/不限、负值不被 clamp、put 的非零 lease 与 prevKV 不被
// 清成 0/false、delete 的区间与 prevKV 不被改写成普通点删，以及与 0 比较的
// union 仍然存在。
func TestOpOptionsPreserveParameters(t *testing.T) {
	const key = "/registry/pods/default/a"

	get := OpGet(key, WithRev(1), WithLimit(2)).toRequestOp().GetRequestRange()
	if get == nil {
		t.Fatal("OpGet must convert to a range DTO request")
	}
	if string(get.Key) != key || get.Revision != 1 || get.Limit != 2 {
		t.Errorf("range DTO = key %q/rev %d/limit %d, want key with rev 1 and limit 2", get.Key, get.Revision, get.Limit)
	}
	if len(get.RangeEnd) != 0 || get.KeysOnly || get.CountOnly || get.SortOrder != pb.RangeRequest_NONE || get.Serializable ||
		get.MinModRevision != 0 || get.MaxModRevision != 0 || get.MinCreateRevision != 0 || get.MaxCreateRevision != 0 {
		t.Errorf("point get must not carry range/projection/sort/filter flags: %v", get)
	}

	// 负数不能被默默变成 latest/不限：DTO 原样携带负值，供正规化入口拒绝。
	neg := OpGet("k", WithRev(-1), WithLimit(-5)).toRequestOp().GetRequestRange()
	if neg.Revision != -1 || neg.Limit != -5 {
		t.Errorf("negative rev/limit must be preserved: rev %d/limit %d", neg.Revision, neg.Limit)
	}

	countOnly := OpGet("k", WithCountOnly(), WithKeysOnly()).toRequestOp().GetRequestRange()
	if !countOnly.CountOnly || !countOnly.KeysOnly {
		t.Errorf("count/keys only flags must reach the DTO: countOnly %v/keysOnly %v", countOnly.CountOnly, countOnly.KeysOnly)
	}

	// 续页形态：start=Continue、end=prefix_end 的区间读参数完整进入 DTO。
	prefixEnd := GetPrefixRangeEnd("/registry/pods/default/")
	page := OpGet(key+"\x00", WithRange(prefixEnd), WithRev(4), WithLimit(1)).toRequestOp().GetRequestRange()
	if string(page.Key) != key+"\x00" || string(page.RangeEnd) != prefixEnd || page.Revision != 4 || page.Limit != 1 {
		t.Errorf("continue page DTO = key %q/end %q/rev %d/limit %d", page.Key, page.RangeEnd, page.Revision, page.Limit)
	}

	put := OpPut("k", "v", WithLease(7), WithPrevKV()).toRequestOp().GetRequestPut()
	if put == nil {
		t.Fatal("OpPut must convert to a put DTO request")
	}
	if string(put.Key) != "k" || string(put.Value) != "v" || put.Lease != 7 || !put.PrevKv {
		t.Errorf("put DTO = key %q/value %q/lease %d/prevKv %v, want lease 7 and prevKv true", put.Key, put.Value, put.Lease, put.PrevKv)
	}

	del := OpDelete("k", WithPrevKV()).toRequestOp().GetRequestDeleteRange()
	if del == nil {
		t.Fatal("OpDelete must convert to a delete DTO request")
	}
	if string(del.Key) != "k" || len(del.RangeEnd) != 0 || !del.PrevKv {
		t.Errorf("delete DTO = key %q/end %q/prevKv %v, want point delete with prevKv true", del.Key, del.RangeEnd, del.PrevKv)
	}
	rangeDel := OpDelete("k", WithRange("z")).toRequestOp().GetRequestDeleteRange()
	if string(rangeDel.RangeEnd) != "z" {
		t.Errorf("range delete must keep range_end %q, want %q", rangeDel.RangeEnd, "z")
	}

	// 与 0 比较的 MOD union 必须存在，不能退化成"未设置比较值"。
	cmp := Compare(ModRevision("k"), "=", 0)
	if cmp.Target != pb.Compare_MOD || cmp.Result != pb.Compare_EQUAL {
		t.Errorf("Compare(ModRevision(k), =, 0) target/result = %v/%v, want MOD/EQUAL", cmp.Target, cmp.Result)
	}
	union, ok := cmp.TargetUnion.(*pb.Compare_ModRevision)
	if !ok {
		t.Fatalf("MOD compare union = %T, want *pb.Compare_ModRevision", cmp.TargetUnion)
	}
	if union.ModRevision != 0 {
		t.Errorf("MOD union value = %d, want 0", union.ModRevision)
	}
}

// TestOpOptionTypeMismatchPanics 覆盖不合 op 类型的 options：在构造（applyOpts）
// 时 panic，panic 信息同时含 op 名与 option 名，不适用参数不再被静默丢弃成普通
// 合法操作（如 Put+WithRange 不能沦为普通 Put、Delete+WithRev 不能丢掉 rev）。
func TestOpOptionTypeMismatchPanics(t *testing.T) {
	const key = "/registry/pods/default/a"
	cases := []struct {
		op   string
		opt  string
		ctor func()
	}{
		// put 只接受 WithLease/WithPrevKV。
		{"OpPut", "WithRange", func() { OpPut(key, "v", WithRange("z")) }},
		{"OpPut", "WithPrefix", func() { OpPut(key, "v", WithPrefix()) }},
		{"OpPut", "WithRev", func() { OpPut(key, "v", WithRev(1)) }},
		{"OpPut", "WithLimit", func() { OpPut(key, "v", WithLimit(1)) }},
		{"OpPut", "WithCountOnly", func() { OpPut(key, "v", WithCountOnly()) }},
		{"OpPut", "WithKeysOnly", func() { OpPut(key, "v", WithKeysOnly()) }},
		{"OpPut", "WithProgressNotify", func() { OpPut(key, "v", WithProgressNotify()) }},
		// delete 只接受 WithRange/WithPrefix/WithPrevKV。
		{"OpDelete", "WithRev", func() { OpDelete(key, WithRev(1)) }},
		{"OpDelete", "WithLimit", func() { OpDelete(key, WithLimit(1)) }},
		{"OpDelete", "WithCountOnly", func() { OpDelete(key, WithCountOnly()) }},
		{"OpDelete", "WithKeysOnly", func() { OpDelete(key, WithKeysOnly()) }},
		{"OpDelete", "WithLease", func() { OpDelete(key, WithLease(7)) }},
		{"OpDelete", "WithProgressNotify", func() { OpDelete(key, WithProgressNotify()) }},
		// range 只接受 WithRange/WithPrefix/WithRev/WithLimit/WithCountOnly/
		// WithKeysOnly（以及 watch 记录的 Progress/Created）。
		{"OpGet", "WithLease", func() { OpGet(key, WithLease(7)) }},
	}
	for _, tc := range cases {
		func() {
			defer func() {
				r := recover()
				if r == nil {
					t.Errorf("%s with %s must panic at construction", tc.op, tc.opt)
					return
				}
				if msg := fmt.Sprint(r); !strings.Contains(msg, tc.op) || !strings.Contains(msg, tc.opt) {
					t.Errorf("%s with %s panic = %q, want both op and option named", tc.op, tc.opt, msg)
				}
			}()
			tc.ctor()
		}()
	}
}

// TestOpOptionLegalCombinations 覆盖每类 op 的全部合法 options：构造不 panic，
// 参数进入私有表示与 DTO（range 的 watch 记录 flag 不进 TxnRequest）。
func TestOpOptionLegalCombinations(t *testing.T) {
	get := OpGet("k",
		WithRange("z"),
		WithRev(3),
		WithLimit(4),
		WithCountOnly(),
		WithKeysOnly(),
		WithPrevKV(),
		WithProgressNotify(),
	)
	if get.end != "z" || get.rev != 3 || get.limit != 4 || !get.countOnly || !get.keysOnly || !get.prevKV || !get.progressNotify {
		t.Errorf("legal get options not preserved: %+v", get)
	}
	grepo := get.toRequestOp().GetRequestRange()
	if grepo == nil || string(grepo.RangeEnd) != "z" || grepo.Revision != 3 || grepo.Limit != 4 || !grepo.CountOnly || !grepo.KeysOnly {
		t.Errorf("legal get options not in range DTO: %v", grepo)
	}
	if prefixed := OpGet("foo", WithRev(1), WithPrevKV(), WithPrefix(), WithProgressNotify()); prefixed.end != "fop" || prefixed.rev != 1 || !prefixed.prevKV || !prefixed.progressNotify {
		t.Errorf("OpGet+watch options = %+v", prefixed)
	}

	put := OpPut("k", "v", WithLease(7), WithPrevKV())
	if put.leaseID != 7 || !put.prevKV {
		t.Errorf("legal put options not preserved: %+v", put)
	}
	prepo := put.toRequestOp().GetRequestPut()
	if prepo == nil || prepo.Lease != 7 || !prepo.PrevKv {
		t.Errorf("legal put options not in put DTO: %v", prepo)
	}

	del := OpDelete("k", WithPrefix(), WithPrevKV())
	if del.end != "l" || !del.prevKV {
		t.Errorf("legal delete options not preserved: %+v", del)
	}
	drepo := del.toRequestOp().GetRequestDeleteRange()
	if drepo == nil || string(drepo.RangeEnd) != "l" || !drepo.PrevKv {
		t.Errorf("legal delete options not in delete DTO: %v", drepo)
	}
}

func TestCompareSubsetAndPanics(t *testing.T) {
	modCmp := Compare(ModRevision("k"), "=", int64(5))
	if modCmp.Target != pb.Compare_MOD || modCmp.Result != pb.Compare_EQUAL || (*pb.Compare)(&modCmp).GetModRevision() != 5 {
		t.Fatalf("ModRevision compare = %+v", modCmp)
	}
	verCmp := Compare(Version("k"), "=", 3)
	if verCmp.Target != pb.Compare_VERSION || verCmp.Result != pb.Compare_EQUAL || (*pb.Compare)(&verCmp).GetVersion() != 3 {
		t.Fatalf("Version compare = %+v", verCmp)
	}

	panics := []struct {
		name string
		call func()
	}{
		{"not equal", func() { Compare(ModRevision("k"), "!=", 1) }},
		{"greater", func() { Compare(ModRevision("k"), ">", 1) }},
		{"less", func() { Compare(ModRevision("k"), "<", 1) }},
		{"unknown operator", func() { Compare(ModRevision("k"), "~=", 1) }},
		{"create target", func() { Compare(Cmp{Key: []byte("k"), Target: pb.Compare_CREATE}, "=", 1) }},
		{"value target", func() { Compare(Cmp{Key: []byte("k"), Target: pb.Compare_VALUE}, "=", "v") }},
		{"lease target", func() { Compare(Cmp{Key: []byte("k"), Target: pb.Compare_LEASE}, "=", LeaseID(1)) }},
		{"non-integer value", func() { Compare(ModRevision("k"), "=", "1") }},
	}
	for _, tc := range panics {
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
