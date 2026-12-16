# 本地构建、验证和发布

推送或打标签均不会自动发布。两个既有工作流仅限手动 Linux 检查，没有上传或发布权限。所有正式产物由维护方在可信的本地构建机生成并校验，不依赖 Actions。Go 1.26.x、Python 3.10+；竞态测试需要原生 C 编译器。

```sh
set -eu
test -z "$(git status --porcelain)"
test -z "$(gofmt -l .)"
go mod verify
go vet ./...
go test -race -count=1 ./...
# 另设 MIHOMO_POOL_BINARY 为绝对路径并设 MIHOMO_POOL_INTEGRATION=1 强制外置集成
python3 scripts/embedded.py vet ./...
python3 scripts/embedded.py test -race -count=2 ./...
python3 -B -W error::ResourceWarning -m unittest discover -s python/tests
mkdir -p dist
rev=$(git rev-parse HEAD)
go build -trimpath -ldflags "-s -w -X main.buildVersion=$rev" -o dist/mihomo-pool ./cmd/mihomo-pool
python3 scripts/embedded.py build -ldflags "-s -w -X main.buildVersion=$rev" -o dist/mihomo-pool-embedded ./cmd/mihomo-pool
python3 -B scripts/loopback.py dist/mihomo-pool-embedded --count 100000
(cd dist && sha256sum mihomo-pool mihomo-pool-embedded > checksums.txt && sha256sum -c checksums.txt)
```

`scripts/embedded.py` 读取 go.mod 固定的内核模块，校验缓存，在临时副本中为全局日志级别、入站列表和 TCP 控制服务启动/关闭加同步；不改变访问规则、协议和认证逻辑。源文本不匹配时中止，升级内核需复审各替换点并重跑竞态及解析对照。原生 `go build -tags embedded` 和旧 GoReleaser 快照不带这些修正，只用于对照，不能代替生产验证。`go test -race -tags embedded` 在原始依赖上会暴露上游竞态。嵌入式工具与源码依 GPL-3.0 发布，分发二进制时一并提供完整对应源码、依赖身份和修正脚本。

正式发布需另行确定语义版本，更新 CHANGELOG 和版本元数据，使用相同提交和版本字符串重新构建。在原生目标上核验版本、架构、快速回归与校验和。按平台打包两个不同的压缩包，包含 LICENSE、README、RUNTIME、更新日志、脚本、deploy 模板、Python 源文件和技能说明，不收集私有数据、缓存和日志。明确授权发布后使用 `gh release create` 和校验文件上传已验证的本地产物；不要覆盖已发布标签。出现回归先回滚运行入口，另发修正版。
