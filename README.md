# zhdata

单文件 Go 实现的多路复用隧道（zhenhanvn / s-ui 的「一级核心」）。一条 uuid = 一组并行会话，
流在多会话间 fan-out，带按 seq 重组、快重传、按交付滑动窗口、GOAWAY 接管、zhv5 分桶抗整形。
纯 Go，无 CGO（sqlite 走 `modernc.org/sqlite`）。

> 本仓库是 **发布仓库**：只承载 GitHub Releases（预编译二进制）与版本 tag。
> 源码在私有仓库维护，不在此公开。

## 下载

到 [Releases](../../releases) 下载对应平台的 zip：

| 资产 | 平台 |
|---|---|
| `zhdata-windows-64.zip` / `zhdata-windows-arm64.zip` | Windows amd64 / arm64 |
| `zhdata-linux-64.zip` / `zhdata-linux-arm64.zip` | Linux amd64 / arm64 |
| `zhdata-macos-64.zip` / `zhdata-macos-arm64.zip` | macOS amd64 / arm64 |

每个 zip 内是单个 `zhdata/` 目录，解压进 v2rayN 的 `bin/` 即得到 `bin/zhdata/zhdata(.exe)`，
zhenhanvn / v2rayN 会将其识别为一等核心（core 参数 `-c {0}` 契约见源码仓库接口文档）。

## 快速开始

```bash
# 服务端（直连后端）
zhdata -mode server -listen 49888,49889 -users /opt/zhdata/users.txt \
       -backend direct -admin 127.0.0.1:6070 -admin-token <token>

# 客户端（本地 mixed socks5 + http）
zhdata -mode client -listen 127.0.0.1:10808 \
       -server example.com:49888,example.com:49889 -uuid your-uuid -conns 16 -spread 8

curl -x socks5h://127.0.0.1:10808 http://example.com
```

也支持 `-c config.json`（全部字段都有同名 CLI flag，优先级：显式 CLI flag > 配置文件 > 默认值）。
管理 API（`-admin`）提供版本、用户集热替换、会话/流量统计、kick、relay 热更新等端点，
完整契约见源码仓库的 `zhdata-核心接口文档.md`。

## 作为 Go 库引用

```bash
go get github.com/chentyson/zhdata@v0.15.9
```

Go module 路径为 `github.com/chentyson/zhdata`，版本 tag 发布在本仓库；
源码、测试与文档在私有仓库 `chentyson/zhdata-src`。

## 版本

tag 即版本（`vX.Y.Z`），与 Release 一一对应；当前最新 **v0.15.9**。