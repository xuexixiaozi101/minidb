# mini-db（从零打造迷你分布式 KV 数据库）

按步骤演进的学习项目（对照 `etcd` 核心架构）：

- [x] **Step 1**：单机并发安全内存 KV + HTTP JSON 接口 + gRPC `KV` 服务（对照 `etcdserverpb.KV` / `v3rpc`）
- [x] **Step 2**：预写日志（WAL）持久化，进程重启数据不丢（对照 `etcd/server/storage/wal`）
- [x] **Step 3**：MVCC 多版本（32 阶内存 B 树索引 + 全局递增 `Revision`）+ 历史版本读 + Compaction + 实时 gRPC `Watch` 推送（对照 `etcd/server/storage/mvcc` / `v3rpc/watch.go`）
- [x] **Step 4**：自实现 Raft 共识内核并跑通 3 节点集群（高可用容错写入，对照 `etcd/raft` / `rafthttp`）
- [x] **Step 5**：`ReadIndex` 线性一致性读 + 租约（Lease）TTL 自动过期（对照 `etcd/server/etcdserver/read` / `server/lease`）

## 目录结构（对照 etcd）

- `api/minidbpb/`：Protobuf 定义与生成的 gRPC 接口（`KV`、`Watch`、`Lease`，对照 `etcd/api/etcdserverpb`）
- `backend/`：自实现 4 KiB 页式 **Copy-on-Write 磁盘 B+ 树**引擎（`mvcc.db`，Page 0/1 双 Meta 页交替提交防断电损坏、Freelist 空闲页回收、LRU 页缓存、定时批量刷盘、大 Value 溢出页与 CRC32 校验，对照 `etcd/server/storage/backend` / `bbolt`）
- `wal/`：分段预写日志与 Castagnoli CRC32 校验、尾写截断恢复（对照 `etcd/server/storage/wal`）
- `lease/`：TTL 租约管理器（`Lessor`、`Grant`/`Revoke`/`Renew`/`TimeToLive` 与后台到期回调，对照 `etcd/server/lease`）
- `mvcc/`：三层存储核心——内存 32 阶 B 树轻量索引（仅存 `key -> []Revision`，不存 Value）+ 磁盘 B+ 树（存 `Revision -> KeyValue/Tombstone`）+ `Compact` / `Watch`（对照 `etcd/server/storage/mvcc`）
- `raft/`：纯 Go 自实现确定性 Raft 共识内核（`Tick`/`Step`/`Ready`/`Advance`，支持随机超时选主、PreVote、CheckQuorum、日志冲突快速回退、Figure 8 提交安全、Follower 提案转发与 `ReadIndex` 线性读）
- `raftnode/`：基于自研 `raft/` 的集群节点封装、HTTP Peer 传输层与 Raft WAL 持久化（对照 `etcd/server/etcdserver/raft.go` / `rafthttp`）
- `store/`：并发安全 KV 存储引擎接口、内存实现与 `WALStore` 持久化包装
- `server/`：HTTP JSON 与 gRPC 服务端（`KV` + `Watch` + `Lease`，对照 `etcd/server/etcdserver/api/v3rpc`）
- `client/`：Go gRPC 客户端与 `OpOption`（对照 `etcd/client/v3`）
- `cmd/minidbctl/`：命令行 gRPC 客户端工具（对照 `etcd/etcdctl`）

## 快速运行

```bash
# 运行全部单元测试（含 B 树验证、MVCC/Watch、3 节点 Raft 选主/容错/ReadIndex/Lease 测试）
go test -v ./...

# 启动单机服务（同时监听 HTTP :8080 和 gRPC :2379，默认开启 MVCC + WAL 持久化到 ./data）
go run . -addr :8080 -grpc-addr :2379 -data-dir ./data
```

### 验证 Lease 租约与 TTL 自动过期

```bash
# 1. 申请一个 10 秒租约
go run ./cmd/minidbctl lease grant 10

# 2. 写入绑定该租约的临时 Key（假设租约 ID 为 1）
go run ./cmd/minidbctl put --lease 1 service/worker-1 10.0.0.8

# 3. 查看剩余 TTL 及绑定的 Key
go run ./cmd/minidbctl lease ttl --keys 1

# 4. 持续续租（按 Ctrl+C 停止续租后等待到期，Key 会自动删除并触发 Watch DELETE 事件）
go run ./cmd/minidbctl lease keep-alive 1

# 5. 或主动吊销租约，立即删除绑定的 Key
go run ./cmd/minidbctl lease revoke 1
```

### 运行 3 节点 Raft 集群（含 ReadIndex 线性一致性读）

在 3 个终端分别启动节点 1、2、3：

```bash
# 节点 1
go run . -id 1 -addr :8081 -grpc-addr :2379 -data-dir ./data-1 \
  -peers 1=127.0.0.1:2380,2=127.0.0.1:2381,3=127.0.0.1:2382

# 节点 2
go run . -id 2 -addr :8082 -grpc-addr :2479 -data-dir ./data-2 \
  -peers 1=127.0.0.1:2380,2=127.0.0.1:2381,3=127.0.0.1:2382

# 节点 3
go run . -id 3 -addr :8083 -grpc-addr :2579 -data-dir ./data-3 \
  -peers 1=127.0.0.1:2380,2=127.0.0.1:2381,3=127.0.0.1:2382
```

使用 `minidbctl` 验证高可用复制、线性一致性读与容错：

```bash
# 向任意节点写入（Follower 会自动转发给 Leader 共识提交）
go run ./cmd/minidbctl --endpoints 127.0.0.1:2379 put cluster/key hello
go run ./cmd/minidbctl --endpoints 127.0.0.1:2479 put cluster/node2 ok

# 默认通过 Raft ReadIndex 保证线性一致性读（也可加 --serializable 走本地读）
go run ./cmd/minidbctl --endpoints 127.0.0.1:2579 get --prefix cluster/
go run ./cmd/minidbctl --endpoints 127.0.0.1:2579 get --serializable cluster/key

# 停掉任意 1 个节点（包括 Leader），剩余 2 节点仍可自动重新选主并正常写入
```

### 验证 MVCC 历史版本、Compact 与 Watch 实时推送

```bash
# 终端 1：启动实时 Watch（监听 app/ 前缀，显示旧值）
go run ./cmd/minidbctl watch --prefix --prev-kv app/

# 终端 2：连续写入同一 Key，观察终端 1 实时收到 PUT / DELETE 事件
go run ./cmd/minidbctl put app/env dev
go run ./cmd/minidbctl put app/env prod
go run ./cmd/minidbctl del app/env

# 按历史 Revision 读取（例如查看 revision=2 时的快照）
go run ./cmd/minidbctl get --rev 2 app/env

# 从指定 Revision 开始回放历史并继续监听后续事件
go run ./cmd/minidbctl watch --prefix --rev 2 app/

# 压缩历史版本（compact 之前的 revision 读取将报错）
go run ./cmd/minidbctl compact 3
```

### 验证 WAL 重启持久化

```bash
# 1. 启动服务并写入数据
go run . -data-dir ./data
go run ./cmd/minidbctl put hello world
go run ./cmd/minidbctl put app/port 2379

# 2. Ctrl+C 停止服务后重新启动，数据与 Revision 依然保留
go run . -data-dir ./data
go run ./cmd/minidbctl get --prefix ""
```

### 使用 HTTP JSON 验证

```bash
# 写入
curl -X PUT http://127.0.0.1:8080/kv/hello -d '{"value":"world"}'
curl -X PUT http://127.0.0.1:8080/kv/app/port -d '{"value":"8080"}'

# 查询单个 Key
curl http://127.0.0.1:8080/kv/hello

# 前缀查询
curl "http://127.0.0.1:8080/kv/?prefix=app/"

# 删除
curl -X DELETE http://127.0.0.1:8080/kv/hello
```
