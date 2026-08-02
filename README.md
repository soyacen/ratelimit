# ratelimit

五种独立限流器实现同一个 `ratelimit.Limiter` 接口。每个中间件入口接收一种限流器。

| 构造函数     | 限流行为                                      | 规则范围               |
| ------------ | --------------------------------------------- | ---------------------- |
| `NewLocal` | 令牌桶控制 QPS 和突发容量                     | 服务实例内的全局和接口 |
| `NewBBR`   | BBR 根据 CPU 和滚动吞吐、延迟估算在途并发上限 | 服务实例级全局         |
| `NewAIMD`  | AIMD 根据负载调整自己的令牌桶 QPS             | 服务实例级全局         |
| `NewRedis` | Redis 租约控制跨实例的在途并发                | 集群范围的全局和接口   |
| `NewRedisWindow` | Redis 滚动窗口限制跨实例的请求次数    | 集群范围的接口和业务值 |

## HTTP 和 gRPC 接入

```go
l, err := ratelimit.NewLocal(ratelimit.LocalConfig{
    Rules: ratelimit.LocalRules{
        Version: 1,
        Global:  &ratelimit.Rate{QPS: 1000, Burst: 200},
        Endpoints: map[string]ratelimit.Rate{
            "GET /orders/{id}":     {QPS: 100, Burst: 20},
            "/orders.Order/Get":  {QPS: 100, Burst: 20},
        },
    },
})
if err != nil {
    return err
}

httpHandler := ratelimit.NewHttp(l)(mux)
httpMiddlewareFunc := ratelimit.NewHttpFunc(l)
grpcServer := grpc.NewServer(grpc.UnaryInterceptor(ratelimit.NewGrpc(l)))
```

`NewHttp` 可以在包装标准库 `http.ServeMux` 时解析已注册的路由模板。自定义路由器在入口使用 `ratelimit.WithHTTPRoute(r, "GET /orders/{id}")` 传入稳定的规则键。缺少路由键时，仅应用已配置的全局规则。gRPC Unary 使用完整方法名。

本地和 Redis 限流器须通过所有命中的规则。配额用尽返回 HTTP `429` 或 gRPC `ResourceExhausted`。Redis 不可用且无法降级时返回 HTTP `503` 或 gRPC `Unavailable`。

可以在挂载时指定需要跳过的路由和 RPC 方法，并统一设置重试提示。传入同一个 BBR 实例可让两个入口共享并发额度。

```go
bbr, err := ratelimit.NewBBR(ratelimit.BBRConfig{})
if err != nil {
    return err
}

httpHandler := ratelimit.NewHttpWithOptions(bbr, ratelimit.HTTPOptions{
    SkipRoutes: []string{"GET /healthz", "GET /jobs/{id}/events"},
    RetryAfter: time.Second,
})(mux)

grpcServer := grpc.NewServer(grpc.UnaryInterceptor(ratelimit.NewGrpcWithOptions(bbr, ratelimit.GRPCOptions{
    SkipMethods: []string{"/grpc.health.v1.Health/Check"},
    RetryAfter:  time.Second,
})))
```

`SkipRoutes` 使用精确的已注册路由模板，`SkipMethods` 使用完整 RPC 方法名。自定义路由器也可以用 `NewHttpFuncWithOptions` 接入。`Skip` 可补充业务规则。配置正数 `RetryAfter` 后，HTTP `429` 带有 `Retry-After`，gRPC `ResourceExhausted` 带有 `google.rpc.RetryInfo`。

`OnRejected` 可记录原始准入错误或自定义响应。HTTP 回调在写完响应后返回 `true`，返回 `false` 时由库写入默认响应。gRPC 回调可基于传入的默认状态追加详情，返回 `nil` 时沿用默认状态。

## 自适应限流

* [ ] `NewBBR(ratelimit.BBRConfig{})` 和 `NewAIMD(ratelimit.AIMDConfig{})` 分别使用默认参数。按服务实例复用所选限流器，由受保护的入口共享并发状态或令牌桶。通过 `DefaultBBRSettings` 或 `DefaultAIMDSettings` 获取参数后可自定义预热、硬并发上限、速率边界、调整间隔等设置。应用可以通过 `CPUUsage` 注入自定义采样。

Linux 上，BBR 和 AIMD 默认采样当前 cgroup 的整体 CPU 用量。采样考虑可见的祖先配额和当前 cgroup 的有效 `cpuset`，缺少有效 `cpuset` 时使用系统在线 CPU 数限制容量。cgroup v1 的 CPU 配额和用量需来自同一层级。

在 macOS、Windows 等其他平台上，两者默认通过 gopsutil 采样整机 CPU 利用率，同机其他程序的负载也会影响限流。CPU 样本不可用时，BBR 使用预热并发上限，AIMD 根据已配置且样本充足的延迟或错误率反馈调整，缺少这些反馈时维持当前 QPS。

## Redis 集群并发

```go
client := redis.NewClient(&redis.Options{
    Addr:                  "127.0.0.1:6379",
    ContextTimeoutEnabled: true,
})
l, err := ratelimit.NewRedis(ratelimit.RedisConfig{
    Client:    client,
    Namespace: "orders",
})
if err != nil {
    return err
}
if err := l.Update(ctx, ratelimit.RedisRules{
    Version: 1,
    Global:  &ratelimit.RedisLimit{Concurrent: 100},
    Endpoints: map[string]ratelimit.RedisLimit{
        "GET /orders/{id}": {Concurrent: 20},
    },
}); err != nil {
    return err
}
```

同一服务的所有实例使用相同的 `Namespace`。一处发布规则即可，Redis 申请脚本读取生效上限。用于申请和续租的键按服务位于同一个 Redis Cluster 槽。 [Redis Cluster 规范](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)

通过 `RedisLimit.Fallback` 为规则显式配置实例内的备用并发上限。全部命中规则允许降级且本地配置快照仍有效时，Redis 不可用才启用备用上限。降级期间仍在执行的请求可能与 Redis 恢复后发放名额的请求重叠。

请求结束时释放名额。续租失效时，中间件取消处理函数的上下文，取消原因为 `ratelimit.ErrLeaseLost`。处理函数应在收到取消后尽快结束。Redis 进程故障后仍依赖 Redis 保留配额状态，主从切换可能丢失已确认的写入。 [Redis Cluster 写入保证](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#write-safety)

## 按业务值限制请求次数

`NewRedisWindow` 按接口和业务值计数。下面的配置给每个 HTTP 客户端 IP 和每个 gRPC 用户分别设置三个滚动窗口。每次准入同时检查过去 24 小时、1 小时和 1 分钟的请求次数。配额耗尽返回 HTTP `429` 或 gRPC `ResourceExhausted`。

```go
client := redis.NewClient(&redis.Options{
    Addr:                  "127.0.0.1:6379",
    ContextTimeoutEnabled: true,
})
windows := []ratelimit.WindowLimit{
    {Window: 24 * time.Hour, Requests: 10},
    {Window: time.Hour, Requests: 5},
    {Window: time.Minute, Requests: 1},
}
l, err := ratelimit.NewRedisWindow(ratelimit.RedisWindowConfig{
    Client:    client,
    Namespace: "orders-v1",
    Endpoints: map[string][]ratelimit.WindowLimit{
        "GET /orders/{id}":  windows,
        "/orders.Order/Get": windows,
    },
})
if err != nil {
    return err
}

httpHandler := ratelimit.NewHttpWithOptions(l, ratelimit.HTTPOptions{
    BusinessKey: func(r *http.Request, _ string) string {
        addr, err := netip.ParseAddrPort(r.RemoteAddr)
        if err != nil {
            return ""
        }
        return addr.Addr().Unmap().String()
    },
})(mux)

grpcServer := grpc.NewServer(grpc.ChainUnaryInterceptor(
    authInterceptor,
    ratelimit.NewGrpcWithOptions(l, ratelimit.GRPCOptions{
        BusinessKey: func(ctx context.Context, _ any, _ string) string {
            return authenticatedUserID(ctx) // 由应用从认证上下文读取。
        },
    }),
))
```

`BusinessKey` 可以返回用户名或其他稳定的业务值。HTTP 示例使用直连地址。服务部署在反向代理后面时，可改为从可信代理中间件读取客户端 IP。直接调用 `Allow` 时使用 `Request.BusinessKey`。业务值为空或接口没有规则时跳过 Redis。需要限流的请求在 Redis 不可用时返回 HTTP `503` 或 gRPC `Unavailable`。

窗口时长使用正整数毫秒。计数以准入为准。同一限流器的所有副本使用相同的命名空间和接口规则。规则在构造时固定，修改时统一切换到新命名空间，计数从零开始，旧记录按窗口时长自动过期。

## 热更新和指标

支持热更新的限流器通过 `Update` 方法接收完整快照。修改配置时递增 `Version`，回滚时用新版本发布旧配置内容。Redis 并发限流降低上限后，在途请求可以继续处理，名额按新上限发放。

用 `metrics.New(meter)` 从应用提供的 OpenTelemetry `metric.Meter` 创建记录器，再传入所选限流器的 `Metrics` 配置。记录器采集准入结果、在途请求数、处理时长、自适应限制及 Redis 租约事件。

BBR 通过 `ratelimit.bbr.rejections` 按 `ratelimit.reason` 统计拒绝次数。原因有 `hard_max`、`cpu_unavailable`、`warmup` 和 `adaptive`。需要在业务日志记录原因时，可以在 `OnRejected` 中用 `errors.As` 读取 `*ratelimit.BBRRejectionError` 的 `Reason` 字段。
