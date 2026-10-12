# 预先核定的验证输入与执行步骤

**修订**：v1，2026-10-11。供TASK-006–012使用；验证不是重新调查接口。worker不需要发明见证或到K8s/etcd查语法。[手册](execution-handbook.md)给业务事实，本页给具体编译/运行输入。

## A. 必要 ABI 编译见证（不能执行网络函数）

在自己拥有的临时module内保存下面完整`main.go`，module require/replace 指向实际 `client/go`，使用Go1.25执行`go build .`，不运行该binary。下面函数体是用户已核实调用面的编译输入，不是新增SDK或永久source-text测试。

```go
package main

import (
    "context"
    "crypto/tls"
    "time"
    cv3 "github.com/13eholder/KubeMeta/client/client/v3"
    kc "github.com/13eholder/KubeMeta/client/client/v3/kubernetes"
    "google.golang.org/grpc"
)

func witness(c *cv3.Client, k *kc.Client, injected kc.Interface) {
    ctx := cv3.WithRequireLeader(context.Background())
    cfg := cv3.Config{Endpoints: []string{"http://127.0.0.1:1"}, DialTimeout: time.Second,
        TLS: &tls.Config{}, DialOptions: []grpc.DialOption{}, Context: ctx}
    _, _ = cv3.New(cfg)
    _, _ = kc.New(cfg)
    k.Kubernetes = injected
    g, _ := k.Kubernetes.Get(ctx, "/registry/pods/default/a", kc.GetOptions{Revision: 1})
    l, _ := k.Kubernetes.List(ctx, "/registry/pods/default/", kc.ListOptions{Revision: 1, Limit: 2, Continue: "/registry/pods/default/a\x00"})
    _, _ = k.Kubernetes.Count(ctx, "/registry/pods/default/", kc.CountOptions{})
    _, _ = k.Kubernetes.OptimisticPut(ctx, "/registry/pods/default/a", []byte("v"), 1, kc.PutOptions{GetOnFailure: true, LeaseID: cv3.NoLease})
    _, _ = k.Kubernetes.OptimisticDelete(ctx, "/registry/pods/default/a", 1, kc.DeleteOptions{GetOnFailure: true})
    _ = g.Revision
    _ = l.Count
    _, _ = c.KV.Get(ctx, "/registry/health")
    _, _ = c.Get(ctx, "/registry/pods/", cv3.WithPrefix(), cv3.WithRev(1), cv3.WithLimit(1))
    _, _ = c.Txn(ctx).If(cv3.Compare(cv3.Version("compact_rev_key"), "=", 0)).Then(cv3.OpPut("compact_rev_key", "0")).Else(cv3.OpGet("compact_rev_key")).Commit()
    _, _ = c.KV.Compact(ctx, 1, cv3.WithCompactPhysical())
    ch := c.Watch(ctx, "/registry/pods/", cv3.WithPrefix(), cv3.WithRev(1), cv3.WithProgressNotify(), cv3.WithCreatedNotify(), cv3.WithPrevKV())
    var wr cv3.WatchResponse
    _ = wr.Err()
    _ = wr.IsProgressNotify()
    _ = wr.Header.Revision
    var ev *cv3.Event
    _ = ev.IsCreate()
    _ = ev.IsModify()
    _, _ = ch, ev
    _ = c.RequestProgress(ctx)
    lease, _ := c.Lease.Grant(ctx, 30)
    _ = lease.ID
    _ = lease.TTL
    status, _ := c.Status(ctx, "http://127.0.0.1:1")
    _ = status.DbSize
    _ = status.RaftIndex
    ml, _ := c.MemberList(ctx)
    var member *cv3.Member
    _ = member.ID
    _ = ml.Members
    _, _ = c.MemberAdd(ctx, []string{"http://127.0.0.1:1"})
    _, _ = c.MemberAddAsLearner(ctx, []string{"http://127.0.0.1:1"})
    _, _ = c.MemberRemove(ctx, 1)
    _, _ = c.MemberPromote(ctx, 1)
    _ = c.Ctx()
    _ = c.Endpoints()
    _ = c.Close()
    _ = k.RequestProgress(ctx)
    _ = k.Close()
}

func main() {}
```

此见证只证明必要签名/字段/提升语法，不执行`witness`，其假地址/ev nil从未运行，不能冒称行为测试。编译失败不能删对应调用或改成自有语法；交主模型报告具体错误。额外真实调用者编译如使用原K8s模块，只能在拥有的temp副本机械替换两个业务import前缀，不能写入用户的../kubernetes或自行调查其语义。

## B. Native实际调用验收输入

真实RPC验收优先使用TASK-011已迁移的`server/tests/server.rs`，其中TestConfig选择独立临时目录、loopback端口0、真实start与serve，再用native生成client发送如下输入。fixture必须显式给header/context，不能让库补默认Region。

- header.cluster_id=1；context.region_id=1，epoch.version/conf_ver=1/1。
- CAS/历史/分页完整输入与预期按手册§6.1/6.2；失败/非法输入要在前后读取KV/revision证明无副作用。
- 必须覆盖region0/未登记9、CID2、epoch(2,1)、空/missing字段/非法模板、同资源跨有限范围；错误header无success payload。
- 字段/数据来自真实服务outcome；不能把mock返回echo或自造Header当证据。

如使用Go native stub跨语言薄调用，使用下面确定建立方式，不使用cv3.New：

```go
conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
if err != nil { return err }
defer conn.Close()
client := kubemetapb.NewKvClient(conn)
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
header := &kubemetapb.RequestHeader{ClusterId: clusterID}
route := &kubemetapb.RegionContext{RegionId: regionID, Epoch: &kubemetapb.RegionEpoch{Version: epochVersion, ConfVer: confVer}}
```

endpoint与四身份值从真实Rust fixture显式传入，不硬编码公共端口/默认库路由。调用/断言输入沿手册6，不新增producer/provider。temporary Go薄程序须实际编译/调用，结束清自己的临时文件；如当前fixture没有对外传endpoint，交主模型限定一个纯测试helper变更，不能擅加生产接口或parse日志措辞测试。

## C. 本轮执行命令与预期

1. cwd repo：`cargo build --workspace`、`cargo test -p server --lib`、`cargo test -p server --test server`、`cargo test --workspace`；预期生成/编译/真实行为回归通过，不因旧export遗漏断编译。
2. cwd client/go：`./generate.sh`、`go build ./...`、`go test ./...`；预期native与compat生成/ABI/纯适配行为通过；不执行SDK不可用入口的网络功能。
3. repo：`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings`；接口/生命周期范围审查不由这些结果替代。
4. 文档检查读取实际文件/links/Task AC/Contract对应与索引，不能引用历史通过替代本次；无需git状态或额外写者防护。

测试filter命令只选择已有/实际新增的行为符号，不能filter为空却称覆盖通过。永久用例只为真实边界：KV值/版本/count/原子分支/未知结果/错误优先级；无stub/success fake，无injection/冒烟/生产钩子；新测试命名遵守仓库约定，Go沿Go用例TestX。

## D. 完整临时 Go native 薄调用器

保存为owned temp module的main.go，require/replace own client module，`go run . -endpoint=<真实fixture地址> -cluster=1 -region=1 -epoch-version=1 -conf-ver=1`。前提是新的独立fixture，使用自己的key；如果旧fixture包含该key则更换独立fixture，不靠覆盖既有数据绕过断言。此程序只真实调用native stub，不执行兼容Client.New，不fake响应；结束清理自己temp。

```go
package main

import (
    \"context\"
    \"flag\"
    \"fmt\"
    \"log\"
    \"time\"
    pb \"github.com/13eholder/KubeMeta/client/api/kubemetapb\"
    \"google.golang.org/grpc\"
    \"google.golang.org/grpc/credentials/insecure\"
)

func run() error {
    endpoint := flag.String(\"endpoint\", \"\", \"实际Rust fixture地址\")
    cluster := flag.Uint64(\"cluster\", 0, \"显式cluster\")
    region := flag.Uint64(\"region\", 0, \"显式region\")
    version := flag.Uint64(\"epoch-version\", 0, \"显式epoch version\")
    conf := flag.Uint64(\"conf-ver\", 0, \"显式conf ver\")
    flag.Parse()
    if *endpoint == \"\" || *cluster == 0 || *region == 0 || *version == 0 || *conf == 0 {
        return fmt.Errorf(\"验收fixture参数必须显式提供\")
    }
    conn, err := grpc.NewClient(*endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
    if err != nil { return err }
    defer conn.Close()
    c := pb.NewKvClient(conn)
    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    h := &pb.RequestHeader{ClusterId: *cluster}
    rc := &pb.RegionContext{RegionId: *region, Epoch: &pb.RegionEpoch{Version: *version, ConfVer: *conf}}
    key := []byte(\"/registry/pods/default/native-go-proof\")
    write := func(expected int64, value string, failure pb.CasFailure) (*pb.CasResponse,error) {
        return c.CompareAndMutate(ctx, &pb.CasRequest{Header:h, Context:rc, Key:key,
            Condition:&pb.CasCondition{Kind:&pb.CasCondition_ModRevision{ModRevision:expected}},
            Mutation:&pb.CasMutation{Kind:&pb.CasMutation_PutValue{PutValue:[]byte(value)}}, Failure:failure})
    }
    first, err := write(0,\"old\",pb.CasFailure_CAS_FAILURE_NOTHING)
    if err != nil { return err }
    if first.Header == nil || first.Header.Error != nil || first.Execution == nil || first.Result == nil || first.Result.GetAppliedPut() == nil {
        return fmt.Errorf(\"首次创建不是实际AppliedPut: %v\", first)
    }
    oldRev := first.Execution.Revision
    second, err := write(oldRev,\"new\",pb.CasFailure_CAS_FAILURE_READ_CURRENT)
    if err != nil { return err }
    if second.Header == nil || second.Header.Error != nil || second.Execution == nil || second.Result == nil || second.Result.GetAppliedPut() == nil || second.Execution.Revision <= oldRev {
        return fmt.Errorf(\"条件更新未成功推进revision: %v\", second)
    }
    currentRev := second.Execution.Revision
    read := func(r int64) (*pb.RangeResponse,error) {
        return c.Range(ctx,&pb.RangeRequest{Header:h,Context:rc,
            Range:&pb.KeyRange{Kind:&pb.KeyRange_PointKey{PointKey:key}},Revision:r})
    }
    history,err := read(oldRev)
    if err != nil { return err }
    if history.Header == nil || history.Header.Error != nil || history.Execution == nil || history.Result == nil || len(history.Result.Kvs)!=1 || string(history.Result.Kvs[0].Value)!=\"old\" || history.Execution.Revision!=currentRev {
        return fmt.Errorf(\"历史KV/current H错误: %v\",history)
    }
    rejected,err := write(oldRev,\"must-not-apply\",pb.CasFailure_CAS_FAILURE_READ_CURRENT)
    if err != nil { return err }
    if rejected.Header == nil || rejected.Header.Error != nil || rejected.Execution == nil || rejected.Result == nil || rejected.Result.GetFailedReadCurrent() == nil || rejected.Result.GetFailedReadCurrent().Current == nil || string(rejected.Result.GetFailedReadCurrent().Current.Value)!=\"new\" || rejected.Execution.Revision!=currentRev {
        return fmt.Errorf(\"失败CAS/原子回读错误: %v\",rejected)
    }
    latest,err := read(0)
    if err != nil { return err }
    if latest.Header == nil || latest.Header.Error != nil || latest.Execution == nil || latest.Result == nil || len(latest.Result.Kvs)!=1 || string(latest.Result.Kvs[0].Value)!=\"new\" || latest.Execution.Revision!=currentRev {
        return fmt.Errorf(\"拒绝仍有副作用: %v\",latest)
    }
    fmt.Printf(\"native Go->Rust proof: historical R=%d current H=%d value=new rejected-no-effect\\n\",oldRev,currentRev)
    return nil
}

func main() {
    if err:=run(); err!=nil { log.Fatal(err) }
}
```

该程序是交付后的真实跨语言integration证据，不是未实现SDK的冒烟或mock；它没有验证控制面/客户端cache/真实Close语义。完整four-template分页与错误边界仍由现有Rust行为suite和纯适配suite覆盖，不能拿这一个例子替代全部AC。

## E. 完整临时 Rust fixture（不需要执行者发明 endpoint 提供方式）

TASK-012可在owned临时目录建立如下Cargo.toml/main.rs，路径替换成实际repo绝对路径只为依赖，不写repo生产文件。自己先创建独立temp根，将data/snap子路径作为唯一参数；`cargo run -- <owned-data-root>`启动后，stdout第一行就是本fixture定义的真实endpoint（不是parse生产日志措辞）。另一个进程运行D的Go薄调用器，将该endpoint和显式四身份传入。结束向fixture进程发送正常SIGINT，待退出后删除自己的temp；不做节点故障注入。

Cargo.toml：

```toml
[package]
name = \"kubemeta-native-wire-fixture\"
version = \"0.0.0\"
edition = \"2024\"

[dependencies]
server = { path = \"<实际KubeMeta仓库>/server\" }
tokio = { version = \"1\", features = [\"macros\", \"rt-multi-thread\", \"signal\"] }
```

src/main.rs：

```rust
use std::io::{self, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = PathBuf::from(std::env::args().nth(1).ok_or(\"必须提供owned临时目录\")?);
    let config = server::Config::new(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        root.join(\"data\"),
        root.join(\"snap\"),
        1,
        1,
    );
    let service = server::start(config).await?;
    println!(\"{}\", service.local_addr());
    io::stdout().flush()?;
    service.serve(async {
        tokio::signal::ctrl_c().await.expect(\"owned fixture ctrl-c signal failed\");
    }).await?;
    Ok(())
}
```

正常SIGINT只结束交付验收fixture，不在业务写中制造网络/节点故障。D的Go调用完再结束，未知回执类验证使用纯适配/已有真实内部规则，不通过这项验收引入注入测试。此recipe的Config::new/start/local_addr/serve签名已由主模型核实；执行者只消费它，不重新查外部库或新增生产元数据RPC。
