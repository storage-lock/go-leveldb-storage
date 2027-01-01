# Changelog

## v0.2.0
_发布日期：2027-01-01_

- feat: 实现 `storage.HealthCheckable`：`db.Get(<KeyPrefix>)` 做一次真实读探测，`leveldb.ErrNotFound` 视为健康（前缀未写过是正常状态），库已关闭或 IO 出错才报不健康。
- test: `health_test.go` 连真实 leveldb 覆盖健康 / ctx 已取消 / 零值 / 关闭后四条路径。
- ci: workflow 改用 `go-version-file` 读取 go.mod 的 Go 版本，不再写死 1.23/1.25

## v0.1.2
_发布日期：2026-12-30_

- build: 依赖对齐到 go-storage v0.2.0 / go-storage-lock v0.3.8

## v0.0.2
_发布日期：2026-10-24_

- build: require published go-events v0.0.5

## v0.0.1
_发布日期：2026-10-12_

- build: 依赖改为已发布版本，移除本地 replace

## v0.1.1
_发布日期：2026-12-30_

### 变更

- 依赖 go-storage v0.1.1 / go-storage-lock v0.3.2（抽象层契约收口）

### 文档

- 补 README（能力声明、构造函数与建锁前提）

