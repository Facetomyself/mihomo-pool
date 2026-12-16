# mihomo-pool

[![ci](https://github.com/Facetomyself/mihomo-pool/actions/workflows/ci.yml/badge.svg)](https://github.com/Facetomyself/mihomo-pool/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/Facetomyself/mihomo-pool.svg)](https://pkg.go.dev/github.com/Facetomyself/mihomo-pool)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](LICENSE)

把 [mihomo](https://github.com/MetaCubeX/mihomo) 内核的多节点出站变成一组互不干扰的本地代理端口，供 Go / Python 程序做异步高并发请求分发。独立库，零上层依赖，Windows / macOS / Linux 通用。

> **两种构建**：[lite](#两种构建lite-与-full) 调用外部 mihomo 二进制；
> [full](#两种构建lite-与-full) 用 `-tags embedded` 把 [mihomo](https://github.com/MetaCubeX/mihomo)
> 连同 geodata 一起编译进单文件，不需要在机器上装内核。
>
> **许可证**：GPL-3.0（内嵌版链接了 GPL-3.0 的 mihomo 与 meta-rules-dat）。

> **AI 助手用：** 本仓库自带一份技能说明 [skills/mihomo-pool/SKILL.md](skills/mihomo-pool/SKILL.md)，
> 用一句话讲清"这个工具解决什么问题、怎么用、真实机场有哪些坑"。把它加进你的 skills 目录即可被自动加载。

## 当前开发版与运行入口

- [运行维护](RUNTIME.md)：常驻内核、用户服务、CLI / Go / Python 共用端口、迁移、回滚。
- [验证与本地构建](RELEASING.md) · [性能基线](BENCHMARKS.md) · [Python API](python/README.md)。旧版下载包不包含本分支新增接口。
- 推荐 `python3 scripts/embedded.py build -o ./mihomo-pool ./cmd/mihomo-pool`。脚本锁定 **Mihomo v1.19.34**，在临时目录应用可审计同步修正，不改模块缓存。直接 `-tags embedded` 仍可用于原版对照，但不含内核竞态修正。
- `start -sub-file … -secret-file … -ready-file …` 启动。`serve`、`call`、`batch` 附加时用 `-no-kernel -ready-file … -secret-file …`；`nodes/status/health` 使用同一对文件。不要把实际 URL、控制口令放进启动参数或提交到仓库。
- 用 `batch -stream -window 64` 增量输入 JSON 数组、JSONL 或 URL 行。输出按完成顺序；显式 ID 原样保留，应由调用方保证唯一。收集模式保持输入序。Python `imap` 按完成顺序迭代，`map` 返回有序列表，`gather` 保持一次性投递语义。不要用 `gather` 或收集模式估算流式内存。

## 为什么不是"单端口 + 切 selector"

mihomo 的 `mixed-port` 只有一套规则和一个 `GLOBAL` selector。用 `PUT /proxies/GLOBAL` 切节点时，切换是**全局状态**：请求 A 正在用香港节点，请求 B 一进来切到日本，A 的连接就被连带影响。高并发下这种争用不可接受。

本库的做法是：**一个内核进程，N 条 listener**。每个节点在配置里独立占一条 `listeners` 条目，用 `listeners[n].proxy` 绑定到该出站：

```yaml
listeners:
  - name: out-hk-1
    type: mixed
    port: 17900
    listen: 127.0.0.1
    proxy: hk-1
  - name: out-us-1
    type: mixed
    port: 17901
    listen: 127.0.0.1
    proxy: us-1
```

于是 N 个节点就是 N 个本地端口，此配置下 `socks5://127.0.0.1:17900` 走 `hk-1`，互不牵扯。分发器只需把请求发到对应端口，不需要和内核的控制面抢状态。

## 两种构建：lite 与 full

本仓库提供**同一份代码的两种编译形态**，按需选：

| | **lite**（默认） | **full / embedded** |
|---|---|---|
| 构建 | `go build ./cmd/mihomo-pool` | `python3 scripts/embedded.py build ./cmd/mihomo-pool` |
| 内核 | 外部 mihomo 二进制 | **链接进本进程** |
| 需要装 mihomo | 是（55 MB） | **否** |
| 单文件体积 | 8.9 MB | 58–61 MB |
| 启动耗时 | 100 ms–2 s | **17 ms** |
| 崩溃影响 | 只死内核，可自动重启 | 主进程一起挂 |
| geodata | 内核 `-d` 目录自带 | **go:embed 打进二进制**，首次启动释放 |
| 依赖模块 | 不链接内核 | 包含内核依赖 |

发布页同时提供两种产物：`mihomo-pool_*`（lite）和 `mihomo-pool-embedded_*`（full）。

### 什么时候用哪个

**用 lite：**
- 机器上已经有 mihomo（或者用 Clash Verge / 其他客户端）
- 想快速升级内核（换个二进制即可，不用重新编译）
- 在意包体积
- 需要崩溃隔离（内核挂了不影响主进程）

**用 full：**
- **不想装第二个程序**，要单文件分发
- 容器/嵌入式环境，装内核麻烦
- 对启动延迟敏感（17 ms vs 上秒级）
- 需要程序化操纵配置对象

### 内嵌版怎么用

编译一次即可，用法与 lite 完全一致：

```bash
python3 scripts/embedded.py build -o ./mihomo-pool ./cmd/mihomo-pool

# 不需要装 mihomo，也不需要 -bin
./mihomo-pool health -sub-file /path/to/subscription.url
./mihomo-pool serve -sub-file /path/to/subscription.url -workers 64
```

`version` 的 `build=full` 表示内嵌版；`kernel_module` 是链接模块版本，`status.version` 来自实际控制面。

### 内嵌版的技术要点

如果要在自己代码里内嵌 mihomo，这三步是必须的（都是踩过的坑）：

```go
import (
    mihomoconfig "github.com/metacubex/mihomo/config"
    "github.com/metacubex/mihomo/constant"
    "github.com/metacubex/mihomo/hub"
    "github.com/sirupsen/logrus"
)

// 1. geodata：内嵌后没有 -d 目录，GEOIP 规则找不到 MMDB 会直接失败。
//    必须把 geoip.metadb / GeoSite.dat 放到 HomeDir 指向的目录。
constant.SetHomeDir("/path/to/geodata")

// 2. 日志：mihomo 的 log init() 里是 logrus.SetOutput(os.Stdout)，
//    内嵌后会污染你程序的 stdout（CLI 的 JSONL 协议会直接崩）。
logrus.SetOutput(os.Stderr)

// 3. 配置：不能拼 YAML（订阅里已有 mixed-port 等键，重复定义直接报错），
//    要解析成 RawConfig 改字段。
raw, _ := mihomoconfig.UnmarshalRawConfig(subYAML)
raw.MixedPort = 17890
raw.ExternalController = "127.0.0.1:17891"
cfg, _ := mihomoconfig.ParseRawConfig(raw)

// 4. 必须走 hub.ApplyConfig 而不是 executor.ApplyConfig：
//    前者才会启动 external-controller（applyRoute），
//    只调 executor 的话控制面端口永不监听。
hub.ApplyConfig(cfg)
```

关闭时要注意 `executor.Shutdown()` **只关 TUN**，入站监听器要自己关，
否则端口会泄漏、重启会撞 `address already in use`：

```go
listener.PatchInboundListeners(map[string]constant.InboundListener{}, nil, true)
listener.ReCreateMixed(0, nil)   // 以及 HTTP/SOCKS/Redir/TProxy
route.ReCreateServer(&route.Config{})
executor.Shutdown()
```

本实现已封装好这些，见 [embed.go](embed.go)。

### 许可证

本项目采用 **GPL-3.0**。内嵌版链接了 [mihomo](https://github.com/MetaCubeX/mihomo)（GPL-3.0）与
[MetaCubeX/meta-rules-dat](https://github.com/MetaCubeX/meta-rules-dat) 的 geodata（GPL-3.0），
因此整体按 GPL-3.0 发布。lite 版本身不链接 mihomo，但为保持一致性同样按 GPL-3.0 分发。

## 安装

### 历史预编译二进制（仅适用对应标签）

从 [Releases](https://github.com/Facetomyself/mihomo-pool/releases) 下载对应平台：

| 平台 | 文件名 |
|---|---|
| Linux x86_64 | `mihomo-pool_Linux_x86_64.tar.gz` |
| Linux arm64 | `mihomo-pool_Linux_arm64.tar.gz` |
| macOS Intel | `mihomo-pool_Darwin_x86_64.tar.gz` |
| macOS Apple Silicon | `mihomo-pool_Darwin_arm64.tar.gz` |
| Windows x64 | `mihomo-pool_Windows_x86_64.zip` |
| Windows arm64 | `mihomo-pool_Windows_arm64.zip` |

```bash
# Linux / macOS：自动选对架构
OS=$(uname -s); ARCH=$(uname -m)
[ "$ARCH" = "aarch64" ] && ARCH=arm64
[ "$ARCH" = "x86_64" ]  && ARCH=x86_64
case "$OS" in Darwin) ARCH=$([ "$ARCH" = "arm64" ] && echo arm64 || echo x86_64);; esac

TAG=v1.0.0
curl -sL -o mp.tar.gz "https://github.com/Facetomyself/mihomo-pool/releases/download/${TAG}/mihomo-pool_${OS}_${ARCH}.tar.gz"
curl -sL -o sums.txt "https://github.com/Facetomyself/mihomo-pool/releases/download/${TAG}/checksums.txt"
grep "mihomo-pool_${OS}_${ARCH}.tar.gz" sums.txt > one.sha && sha256sum -c one.sha
tar xzf mp.tar.gz && sudo mv mihomo-pool /usr/local/bin/
```

包内已含 `python/`（纯标准库客户端）、`skills/mihomo-pool/SKILL.md`、`CHANGELOG.md`。

### 从源码

```bash
git clone https://github.com/Facetomyself/mihomo-pool
cd mihomo-pool
go build -o /usr/local/bin/mihomo-pool ./cmd/mihomo-pool
```

### 还需要 mihomo 内核

内核来自 [MetaCubeX/mihomo](https://github.com/MetaCubeX/mihomo/releases)（Clash Meta，
支持 ss / vmess / vless / trojan / hysteria2 / tuic / wireguard 等协议）。

```bash
# Linux x86_64
VER=$(curl -s https://api.github.com/repos/MetaCubeX/mihomo/releases/latest | grep -oP '"tag_name": "\K[^"]+')
curl -sL -o /tmp/mihomo.gz "https://github.com/MetaCubeX/mihomo/releases/download/${VER}/mihomo-linux-amd64-compatible-${VER}.gz"
gunzip -f /tmp/mihomo.gz && chmod +x /tmp/mihomo && sudo mv /tmp/mihomo /usr/local/bin/
mihomo -v
```

macOS / Windows 从 [mihomo releases](https://github.com/MetaCubeX/mihomo/releases) 下对应包。

## 版本

```bash
mihomo-pool version
# {"cli_version":"1.0.0","lib_version":"1.0.0","protocol":1,"default_ports":{...}}
```

- `cli_version` — 发行版本（git tag），随每次发布变
- `lib_version` — Go 库 API 兼容版本，只在不兼容改动时跳
- `protocol` — CLI 与 Python 客户端的 JSONL 协议版本，不匹配会直接报错

变更记录见 [CHANGELOG.md](CHANGELOG.md)，发版流程见 [RELEASING.md](RELEASING.md)。

## 快速开始

```go
package main

import (
    "context"
    "fmt"
    "log"

    mihomopool "github.com/Facetomyself/mihomo-pool"
)

func main() {
    o := mihomopool.DefaultOptions()
    o.Binary = "/usr/local/bin/mihomo"     // 为空则按搜索链查找
    o.WorkDir = "./data/mihomo-pool"
    o.SocksPort = 17890                    // 共享端口（规则分流）
    o.APIPort = 17891                      // external-controller
    o.BasePort = 17900                     // 每节点独立端口起点

    pool, err := mihomopool.New(o)
    if err != nil {
        log.Fatal(err)
    }

    nodes := []mihomopool.NodeSpec{
        {Name: "hk-1", Type: "ss", Server: "1.2.3.4", Port: 8388,
         Raw: map[string]any{"cipher": "aes-256-gcm", "password": "xxx"}, Group: "hk"},
        {Name: "us-1", Type: "trojan", Server: "5.6.7.8", Port: 443,
         Raw: map[string]any{"password": "yyy", "sni": "a.example.com"}, Group: "us"},
    }

    ctx := context.Background()
    if err := pool.Start(ctx, nodes, nil); err != nil {
        log.Fatal(err)
    }
    defer pool.Stop(ctx)

    // 20 并发，自动挑节点，失败换节点重试
    pool.ConfigureExecutor(20, 8) // 20 workers，单节点最多 8 在飞

    reqs := make([]*mihomopool.Request, 0, 100)
    for i := 0; i < 100; i++ {
        reqs = append(reqs, &mihomopool.Request{
            URL:     fmt.Sprintf("https://target.example.com/item/%d", i),
            Timeout: 10 * 1e9,
            Retries: 2,
        })
    }
    ch, _ := pool.Executor().RunAsync(ctx, reqs)
    for resp := range ch {
        fmt.Printf("%s  status=%d  body=%d bytes\n", resp.Node, resp.Status, len(resp.Body))
    }
}
```

## 订阅

两条路线，按需求选：

### 交给内核对拉（不用于独立端口派发）

```go
providers := []mihomopool.ProviderSpec{
    {Name: "airport", URL: "https://sub.example.com/api/v1/client/subscribe?token=xxx", IntervalSec: 3600},
}
pool.Start(ctx, nil, providers)
// 起完从控制面同步节点
pool.RefreshNodes(ctx)
```

节点由 mihomo 自己定时更新，订阅 URL 只出现在内核配置里。缺点是这些节点**没有独立端口**（节点名要到运行时才知道），只能经共享端口 + selector 使用。

### 模块自己拉（要独立端口就用这个）

```go
nodes, err := mihomopool.FetchSubscription(ctx, subURL, mihomopool.FetchOptions{})
if err != nil {
    log.Fatal(err)
}
pool.Start(ctx, nodes, nil) // 每个节点分到一个独立端口
```

支持 Clash/mihomo YAML、整包 base64 包裹的 YAML、以及 `ss:// vmess:// trojan:// hysteria2:// hy2:// tuic://` 分享链接。

> **不要**把订阅 YAML 原文拼到自己的配置末尾。订阅里常自带 `mixed-port` / `socks-port`，会覆盖掉你设的端口。本库只生成骨架，订阅走 `proxy-providers`。

## 分发策略

```go
pool.SetStrategy(mihomopool.StrategyLeastInflight) // 默认：最少在飞 → 综合分
```

| 策略 | 含义 |
|---|---|
| `StrategyLeastInflight` | 最少在飞优先，同分比综合分（延迟、失败惩罚）。默认 |
| `StrategyLowestLatency` | 最低延迟优先 |
| `StrategyRoundRobin` | 轮询 |
| `StrategyRandom` | 随机 |
| `StrategyHash` | 按 `Request.HashKey` 一致性哈希，同一 key 固定落同一节点 |
| `StrategyWeighted` | 按健康分加权随机 |

节点的综合分 `Score()` 由三部分组成，都可解释：

- 延迟（未测速按 500ms 计）
- 失败惩罚：每次失败 +800，最近 30s 内失败再 +600
- 在飞负载：每个在飞 +20

分数用于排序，不因负载或高延迟直接判死。请求连续失败计数和测速失败是不同信号。单次目标错误不等于代理失效。

## 执行器语义

- `Do`、`Submit`、`ForEach`、`RunAsync` 共享执行预算。队列与单节点名额有上限；全部占满时等待可用名额，调用者应给总操作设置 context 截止时间。`Timeout` 是单次网络请求的超时，不是总排队时限。
- `ForEach` 在调用方串行回调，`RunAsync` 通过有界通道交付，提前放弃消费时取消 context。关闭拒绝新任务并取消在途请求。独立客户端的限制不跨进程共享。
- 5xx 可按配置换节点重试；502/504 计网关错误，4xx 不重试。重试可能重放正文，非幂等操作请禁用。默认禁止直连；即使显式允许，也不因路由清单错误、节点筛选不符、容量已满或 HTTP 响应而直连。
- 每个代理地址复用传输层；路由变更时清空旧连接池。无专属端口的 provider 节点仅展示，不能冒充指定出口。

## 请求与响应

```go
type Request struct {
    Method       string            // 默认 GET
    URL          string            // 必填
    Header       map[string]string
    Body         []byte
    Timeout      time.Duration     // 默认 20s
    Retries      int               // 默认 0
    Filter       NodeFilter        // 限定参与节点
    HashKey      string            // StrategyHash 用
    AllowDirect  bool              // 全部失败时允许直连兜底
    Tag          string            // 原样带回
    SkipBody     bool              // 只取状态码
    MaxBodyBytes int64             // 默认 1 MiB
}
```

`NodeFilter` 支持 `Groups` / `Types` / `RequirePort` / `HealthyOnly` / `NamePrefix`。空串与纯空白项按"未设置"处理。

响应里的 `Node` 是实际使用的节点名，`ProxyURL` 是实际用的本地端口，`Attempts` 是尝试次数，`Err` 非 nil 即失败。

## 健康检查

```go
h, err := pool.CheckHealth(ctx, 16) // 16 并发测速
fmt.Println(h.State, h.Version, h.Nodes, h.Healthy)
for _, d := range h.Detail {
    fmt.Println(d.Node, d.DelayMS, d.OK, d.Error)
}
```

测速由内核侧发起（`GET /proxies/{name}/delay`），出口就是该节点，不占本地连接数。

## 跨平台

| 项 | Linux / macOS | Windows |
|---|---|---|
| 进程组 | `Setpgid`，停止时对整组发 SIGTERM | `CREATE_NEW_PROCESS_GROUP` + `CTRL_BREAK`，失败回落 Kill |
| 重载 | `SIGHUP` 发给进程组 | 无等价信号，走控制面 `PUT /configs` |
| 二进制名 | `mihomo` | `mihomo.exe` |
| 工作目录 | `os.UserCacheDir()/mihomo-pool` | 同左（回落到 `%LOCALAPPDATA%`） |
| 配置落盘 | 写临时文件再 rename | 原子替换失败时保留原文件 |

二进制搜索链（`Options.Binary` 为空时）：

1. 环境变量 `MIHOMO_POOL_BINARY`
2. `<WorkDir>/bin/mihomo[.exe]`
3. `<WorkDir>/mihomo[.exe]`
4. `PATH`
5. Windows 额外尝试 `ProgramFiles/mihomo`、`Clash Verge/verge-mihomo.exe`

## 给外部程序调用：CLI + Python

除了作为 Go 库使用，本仓库还提供独立 CLI，供 Python 等语言调用。
核心是 **常驻 JSONL 协议**：一次启动、多次调用、连接与节点延迟表跨请求复用。

```bash
go build -o /usr/local/bin/mihomo-pool ./cmd/mihomo-pool
```

### Python（推荐）

```python
import asyncio
from mihomo_pool import Pool

async def main():
    async with Pool(binary_mihomo="/usr/local/bin/mihomo",
                    nodes_file="nodes.json",
                    workers=64, per_node=8) as pool:
        results = await pool.map([f"https://e.com/{i}" for i in range(500)])
        print(sum(1 for r in results if r.ok), "/", len(results))

asyncio.run(main())
```

只依赖 Python 标准库。完整文档见 [python/README.md](python/README.md)，
示例见 `python/examples/`。

### 子命令

| 命令 | 用途 |
|---|---|
| `serve` | 常驻 JSONL 服务（Python 主用） |
| `call` | 单次请求 |
| `batch` | 批量并发（stdin 支持 JSON 数组 / JSONL / 纯 URL 行） |
| `start` | 启动内核并常驻，输出端口分配 |
| `status` / `nodes` / `health` | 查状态、列节点、并发测速 |
| `stop` | 按 PID 文件停掉托管进程 |

```bash
mihomo-pool call -nodes nodes.json https://example.com
cat urls.txt | mihomo-pool batch -nodes nodes.json -workers 64 -per-node 8
mihomo-pool status
```

全局参数放在子命令前后都支持：

```bash
mihomo-pool -bin /usr/local/bin/mihomo status
mihomo-pool status -bin /usr/local/bin/mihomo
```

### 三层并发控制

| 参数 | 位置 | 作用 |
|---|---|---|
| `workers` | Go | 同时执行的请求总数上限 |
| `per_node` | Go | 单节点同时处理数上限 |
| `max_inflight` | Go | 协议层背压，满了暂停读 stdin |
| `concurrency` | Python | `map()` 里同时在飞的协程数 |

协议细节（JSONL 格式、`body_b64`、`kind` 取值、版本协商）见
[python/README.md](python/README.md) 的「协议细节」一节。

## 订阅池：多订阅调度

单订阅只解决"能拉到节点"。多个订阅时真正的问题是**怎么调度**：
一个便宜的订阅被打满、一个订阅挂了拖垮整体、不同订阅额度混在一起算不清。

订阅池提供四层细粒度控制。

### 1. 多订阅聚合 + 互不影响

```go
sp := mihomopool.NewSubscriptionPool(mihomopool.SubscriptionPoolOptions{
    DefaultInterval:    time.Hour,
    MaxConsecutiveFail: 3,              // 连续失败 3 次熔断
    CircuitHalfOpen:    5 * time.Minute, // 5 分钟后尝试恢复
})
sp.AddMany([]mihomopool.SubscriptionSpec{
    {Name: "cheap", URL: urlA, Quota: 0.5, Weight: 1},
    {Name: "fast",  URL: urlB, Quota: 0.3, Weight: 2, Priority: 2},
    {Name: "backup", URL: urlC, Quota: 0.2, Weight: 3},
})
sp.RefreshAll(ctx, true)
sp.ApplyTo(ctx, pool)      // 起内核，自动下发配额与标签
```

刷新是并发的，一个订阅失败只影响它自己：其他订阅的节点继续服务，
失败的订阅按连续失败次数降权，达到阈值后熔断、停止贡献节点。

### 2. 订阅级健康与熔断

熔断判定基于**刷新失败**，而**保留已有节点**：订阅服务抖动一次，
不等于已拉到的节点立刻失效，所以节点不会凭空消失。

```
healthy → (失败1次) → degraded → (连续3次) → circuit-open
                                          ↓ 5 分钟后
                                      尝试恢复 → healthy
```

权重公式（`EffWeight`）：

```
静态权重 × (1 + Priority/10)
  × 成功率映射(0.2~1.0)
  ÷ (1 + 连续失败数)
  × 延迟衰减(1000/(avg+1000))
```

熔断/禁用时权重为 0。

### 3. 配额：防止一个订阅吃掉全部并发

```go
{Name: "cheap", URL: urlA, Quota: 0.5}   // 最多占 50% 在飞
```

判定口径是「该订阅在飞数 / 全局在飞数」。全局在飞为 0 时首个请求总能通过。

关键设计：**全部订阅都超配额时退回原始候选**，宁可略超也不让请求无节点可用。

实测（两个订阅，配额 0.6/0.4，40 个请求）：分布 23 : 17。

### 4. 细粒度标签

从节点名自动提取结构化标签，不用再写正则：

```
🇭🇰香港高速01|BGP|CMCU        → region:HK  bgp  speed  proto:vless
🇯🇵日本专线03|BGP|流媒体       → region:JP  dedicated  stream  bgp
🇺🇸美国洛杉矶01|流媒体|0.01x    → region:US  rate:0.01  stream
```

| 标签 | 含义 |
|---|---|
| `region:HK` | 地区（ISO 3166-1 alpha-2） |
| `rate:0.1` | 计费倍率 |
| `stream` | 流媒体解锁 |
| `dedicated` | 专线 |
| `bgp` / `speed` | 线路特性 |
| `proto:vless` | 协议 |
| `expiry` | 机场公告节点 |

```bash
mihomo-pool subpool nodes -sub "a=$URL" -region JP -rate 0.1 -tag stream
```

### 跨订阅去重：默认不做

**同一物理节点出现在多个订阅时，默认保留为两条独立记录。**

理由：两个订阅的额度、限速、到期时间是各自独立的。
合并后就无法知道实际消耗了谁的额度，也丢掉了"C 订阅明天到期"这类信息。

每条节点用 `Node.Subscription` 标明归属，配额、统计、筛选全部按归属归集。

确实需要合并时显式开启：

```go
SubscriptionPoolOptions{DedupeAcrossSubs: true}   // 或 CLI 的 -dedupe
```

### CLI

```bash
# 列出订阅状态（含权重、熔断、刷新时间）
mihomo-pool subpool list -sub "a=$URL|30m,quota=0.5,weight=2" -refresh -pretty

# 拉取所有订阅
mihomo-pool subpool refresh -sub "a=$URL" -sub "b=$URL2"

# 按标签筛节点
mihomo-pool subpool nodes -sub "a=$URL" -region JP -rate 0.1 -limit 20

# 起内核跑真实请求，验证订阅池可用性
mihomo-pool subpool check -sub "a=$URL,quota=0.6" -sub "b=$URL2,quota=0.4" -n 40
```

订阅多时用文件维护：

```json
[
  {"name": "cheap", "url": "...", "interval": "30m", "quota": 0.5, "priority": 1},
  {"name": "fast",  "url": "...", "weight": 2, "tags": ["premium"]}
]
```

```bash
mihomo-pool subpool list -file subs.json -refresh
```

## 真实机场订阅的坑（已处理）

用真实订阅（46 节点，31 vless + 15 hysteria2）跑出来的两个必然踩的坑：

### 1. 机场会塞"信息节点"

```
剩余流量：878.1 GB
距离下次重置剩余：22 天
套餐到期：2026-12-12
```

它们和某个真节点**连接参数完全相同**（同 server、同 port、同 uuid），只是换了名字。
当成节点用会：白占端口、测速后可能排到前面抢走真节点流量、让节点数失真。

`ParseSubscription` 保留重复和信息条目。`FetchSubscription`、`ParseSubscriptionWithOptions` 和 `ParseSubscriptionWithReport` 默认清洗；后者区分原始数、信息项、重复项、不支持项和保留数。身份参数保留大小写，嵌套传输字段参与去重。不自动跟随外部 provider。
需要保留时：

```go
mihomopool.ParseSubscriptionWithOptions(body, mihomopool.ParseOptions{
    KeepInfoNodes:  true,
    KeepDuplicates: true,
})
```

CLI 对应 `-keep-info-nodes` / `-keep-duplicates`。

### 2. 中文节点名导致 listener 名冲突

真实节点名几乎全是 `🇭🇰香港高速01|BGP|CMCU` 这种。早期实现把非 ASCII 字符全替换成 `_`，
结果所有国家的节点名都退化成 `out-______01_CTCU_0_1x`，内核直接：

```
level=fatal msg="Parse config error: listener out-______01_CTCU_0_1x is the duplicate name"
```

现在 listener 名追加稳定哈希后缀（`out-______01_CTCU_0_1x-3f2a91b4`），保证唯一且重载后不变。

## 验证基线

Linux ARM64，Ubuntu 24.04.4，Go 1.26.4，Python 3.12.3，curl 8.5.0 / OpenSSL 3.0.13。性能数据仅限合成回环和本地 HTTP 桩，不是特定供应商的公网速度。见 [基准及命令](BENCHMARKS.md)。

## 测试

```bash
go vet ./...
go test -race -count=1 ./...

# 集成测试需要真实内核；找不到会自动 skip
# 强制要求跑通（CI 里用）：
MIHOMO_POOL_INTEGRATION=1 go test -race -run TestIntegration -v ./...
```

集成测试做两件事：真起内核验证状态/端口/停止；用两个假 SOCKS5 上游验证**端口隔离**——20 个并发请求全指定 node0，node1 必须命中 0 次。

## 已知边界

- `listeners[n].proxy` 需要 mihomo v1.18+，集成测试在 v1.19.34 上验证通过
- provider 订阅节点没有独立端口，高并发下只能走共享端口 + selector，存在全局争用
- `Options.BasePort` 到 `BasePort+N-1` 必须全部空闲；分配前检查占用，重载和重启后保留已分配端口，撤销的端口不立即重复使用
- DNS 段给了一份 fake-ip 的保守默认，机场自带的 DNS 配置不会生效（本库只写 `proxy-providers`，不整包拷贝订阅）
