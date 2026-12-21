# Stage 索引

| ID | 标题 | 类型 | 状态 | 涉及模块 | 日期 |
|----|------|------|------|---------|------|
| 001 | project-deps | feat | done | proto, scheduler, server | 2026-08-23 — 2026-08-23 |
| 002 | project-skeleton-data-model | feat | done | server | 2026-08-30 — 2026-09-04 |
| 003 | fake-raft-facade | feat | done | server | 2026-09-04 — 2026-09-08 |
| 004 | openraft-integration | feat | abandoned | server, raft, mvcc, storage | 2026-09-08 — 2026-09-16 |
| 005 | single-node-raft-flow | feat | done | server, raft | 2026-09-16 — 2026-09-22 |
| 006 | multiple-raft-skeleton | feat | done | server（bootstrap、config、node、raft 接线） | 2026-09-22 — 2026-09-22 |
| 007 | error-and-invariants | refactor | done | node, router, peer, raft, config, server, service, crate 根装配 | 2026-09-23 — 2026-10-21 |
| 008 | unit-test-relocation | refactor | done | server（src 全部内联测试模块 → tests/unit） | 2026-10-07 — 2026-10-07 |
| 009 | native-interface-co-design | refactor | done | server, proto, client/go（已创建）, scheduler（仅 schema） | 2026-10-11 — 2026-10-12 |
| 010 | stage9-cleanup | refactor | done | server, proto, client/go, .agents/docs | 2026-10-12 — 2026-10-12 |
| 011 | scheduler-metadata | feat | done | scheduler, server, crates, protos, client/go；项目布局与 Server bootstrap | 2026-10-13 — 2026-10-15 |
| 012 | scheduler-integration | feat | done | server, client/go, scripts；冷启动、动态身份与命令校验迁移 | 2026-10-16 — 2026-10-17 |
| 013 | tso-integration | feat | done | scheduler、server、client/go；全局 TSO、Region 水位与读写切换 | 2026-10-17 — 2026-10-17 |
| 014 | multi-node-raft-snapshot | feat | done | server、raft、scheduler、protos、client/go；多节点 Raft、快照与启动成形 | 2026-10-18 — 2026-10-19 |
| 015 | manual-repo-cleanup | refactor | done | server、scheduler、crates（死码与抽象清理） | 2026-10-19 — 2026-10-21 |
| 016 | raft-node-lifecycle | refactor | done | server（context、Router、NodeStorage、Peer、bootstrap、Server） | 2026-10-21 — 2026-10-22 |
| 017 | server-scheduler-boundaries | refactor | done | server（command、service、scheduler、node、peer、bootstrap、生命周期）、proto、client/go、文档 | 2026-10-22 — 2026-10-23 |
| 018 | client-exclusive-validation | refactor | done | client/go、.agents/docs；server/proto 零改动 | 2026-10-23 — 2026-10-23 |
| 019 | manual-opt-refactor | refactor | superseded | 待定（未实施，由 021 接管） | 2026-10-23 — 2026-10-24 |
| 020 | server-consistency-review | refactor | done | server、.agents/docs | 2026-10-24 — 2026-10-24 |
| 021 | startup-module-cleanup | refactor | done | server（command/meta、bootstrap、启动类型） | 2026-10-24 — 2026-10-24 |
| 022 | error-thiserror-cleanup | refactor | done | server（错误类型与 source 链） | 2026-10-24 — 2026-10-24 |
| 023 | startup-identity-refactor | refactor | done | server、scheduler、client/go；持久身份、运行地址发现与分阶段启动 | 2026-10-31 — 2026-11-01 |
| 024 | collab-design-kickoff | refactor | done | server（scheduler、command、service、bootstrap、node、peer）、文档 | 2026-11-02 — 2026-11-16 |
| 025 | three-node-convergence | refactor | done | scheduler、server、protos、client/go、docs；静态 3 节点协同首建、心跳自愈与归档封版 | 2026-11-16 — 2026-12-10 |
