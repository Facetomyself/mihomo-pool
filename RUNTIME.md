# 单机运行维护（Linux / systemd --user）

一个常驻内核，多个调用者；无需 root，不代理系统默认流量。服务只监听回环，鉴权保护控制面，不保护代理端口。不要在不可信的多用户机器暴露这些端口。每个 API 调用进程都有自己的执行器；这里没有跨进程并发预算。不要将订阅、生成的配置或实际就绪表加入 Git。

## 1. 目录、安装和验证

在同一用户下准备一个源码目录 `~/mihomo-pool`，数据根 `~/mihomo-pool-data`。维护独立工作树；运行只依赖已验收的版本目录。Go 1.26.x、Python 3.10+、systemd 用户管理器、可用的 CA 和 DNS 是先决条件。先完成 [构建门禁](RELEASING.md)。

```sh
set -eu
umask 077
cd "$HOME/mihomo-pool"
rev=$(git rev-parse HEAD)
root="$HOME/mihomo-pool-data"
release="$root/releases/$rev"
install -d -m 700 "$root" "$root/state" "$root/releases" "$HOME/.local/share/mihomo-pool/run" "$HOME/.config/mihomo-pool"
mkdir "$release"
python3 scripts/embedded.py build -ldflags "-s -w -X main.buildVersion=$rev" -o "$release/mihomo-pool" ./cmd/mihomo-pool
cp -R python "$release/"
python3 -B scripts/loopback.py "$release/mihomo-pool"
(cd "$release" && sha256sum mihomo-pool > checksums.txt && sha256sum -c checksums.txt)
```

首次安装时用受保护的文件传入单行订阅 URL，放在 `~/.config/mihomo-pool/subscription.url`，权限 0600。控制口令单独生成一次，不写到进程参数。对已有服务，先看第 3 节，不要直接覆盖。以下是首次安装示例：

```sh
umask 077
( set -C; openssl rand -hex 32 > "$HOME/.config/mihomo-pool/controller.key" )
mkdir -p "$HOME/.local/bin" "$HOME/.config/systemd/user"
ln -s "$release" "$root/current"
ln -s "$root/current/mihomo-pool" "$HOME/.local/bin/mihomo-pool"
install -m 755 deploy/mp "$HOME/.local/bin/mp"
install -m 600 deploy/mihomo-pool.service "$HOME/.config/systemd/user/"
systemctl --user daemon-reload
systemctl --user enable --now mihomo-pool.service
```

要在退出登录后运行，向主机管理员确认该用户已启用 lingering。`Type=exec` 只证明程序已经执行。等 `mp status` 成功、`state=running` 且 `ports` 与预期一致，再接业务。服务默认不将含节点名称的 stdout 或内核 stderr 写入日志。拉取在启动时进行，非定时刷新。模板把 `-sub-timeout` 从默认 25s 调为 120s。启用 `-sub-cache` 后，仅在拉取超时且来源一致时可用 6 小时内已通过内核及路由校验的节点快照；过期、HTTP 错误、账号提示、空订阅和解析失败不回退。快照含节点凭据，必须 0600；切换订阅来源前先归档旧快照，使用新路径。`cache_used` 在启动 JSON 中指明是否回退。排障时先检查路径、权限、用户单元启动结果、端口占用与控制口响应。不要在终端打印 URL 或整份配置。

## 2. 调用、并发和健康

```sh
export PATH="$HOME/.local/bin:$PATH"
mp status
mp nodes
mp health -concurrency 4
printf '%s\n' https://example.org/ | mp batch -no-kernel -stream -workers 32 -per-node 2 -window 64
export PYTHONPATH="$HOME/mihomo-pool-data/current/python"
```

`mp` 是只带文件路径参数的包装器，勿将其用作内核本身。共享端口 17890 按规则分流，**不能保证指定出口**；17891 是控制口；独立混合端口自 17900 分配，支持 HTTP CONNECT 和 SOCKS5。长驻客户端在 `ErrRouteChanged` 后调用 Go `RefreshNodes(ctx)` 或 Python `await pool.refresh()`，也可以重连。只有刷新验证成功才恢复。未传就绪表的 Attach 仅可查看，不尝试猜端口。

```python
import asyncio, os
from pathlib import Path
from mihomo_pool import Pool

async def main():
    home = Path.home()
    async with Pool(binary=str(home/'.local/bin/mihomo-pool'), no_kernel=True,
                    ready_file=str(home/'.local/share/mihomo-pool/run/ready.json'),
                    secret_file=str(home/'.config/mihomo-pool/controller.key'),
                    workers=32, per_node=2) as pool:
        async for reply in pool.imap(['https://example.org/'], concurrency=16):
            print(reply.status, reply.node)

asyncio.run(main())
```

```go
// import mp "github.com/Facetomyself/mihomo-pool"
o := mp.DefaultOptions()
o.ReadyFile = filepath.Join(home, ".local/share/mihomo-pool/run/ready.json")
o.SecretFile = filepath.Join(home, ".config/mihomo-pool/controller.key")
p, err := mp.New(o)
if err != nil { return err }
defer p.Stop(context.Background()) // 仅释放本客户端
if err = p.Attach(ctx); err != nil { return err }
p.ConfigureExecutor(32, 2)
return p.Executor().ForEach(ctx, reqs, handle)
```

`status.healthy` 是当前可调度健康判定，不代表测速成功数；`measured`、`failed`、`untested`、`stale` 表示目标相关的测量状态。`health.healthy` 仅算本轮成功。5 分钟后历史视为过期；连续两次有效失败降级，控制错误、调用方取消不计节点失败。请求耗时含重试，不是内核延迟。`stats` 查看当前执行器的队列容量、在途峰值、重试、累计排队时间与错误分类。选路上限按客户端控制；直接使用端口不经过此队列。

## 3. 升级与回滚

1. 检查 `git status -sb`、`git log -1`、上一版校验和和磁盘空间；按第 1 节构建到新目录。备份用户单元、包装器、入口链接、旧版本目录、就绪表和私有输入，记录原权限。检查是否有活跃调用，留出停服窗口。
2. `systemctl --user stop mihomo-pool`，确认旧 PID 已退出。不要删除 schema 2 清单；它保留原端口分配及下一个可用端口。旧 v1 文件不是可信路由，须先归档，使用同一份已核对的节点名→端口表构造仅供迁移的不可用清单，或明确接受重新分配。切换后再次核对保留节点。
3. 用新链接和同文件系统的原子重命名更新 `~/mihomo-pool-data/current`，需要时更新单元，执行 `systemctl --user daemon-reload` 与 `systemctl --user start mihomo-pool`。验证实际进程的文件哈希、`mp status`、`mp health -concurrency 4`、控制鉴权、所有监听地址及两种代理协议。对比节点名与连接链，不能只按出口 IP 判断。多个节点可能共用出口。
4. 验证不通过则停止新服务，恢复备份中的入口、单元、就绪表、私有配置及上一版本链接，再加载并启动。离线应急可从先前校验的私有节点 JSON 使用 `start -nodes`，不要把生成的内核 YAML 误用作节点 JSON。回滚后重新核对状态、端口和运行文件 SHA-256。保留失败版本用于排查。

就绪表由服务原子写成 0600，控制面中的只读校验标记是对应端口表的摘要；验证覆盖代次、端口、名称与监听可达性，而不是对网络出口的密码学证明。禁止绕开管理器直接改内核配置。只有托管的 `Pool.Reload` 执行完整的验证和回滚，跨进程客户端遇到代次变化须刷新。替换内核后重新建立长连接，避免继续使用旧连接。无法确认当前服务时不要强行直连。
