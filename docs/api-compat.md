# API 兼容策略与生命周期分级

> 口径单源见 oekit/matrix-tools/docs/api-lifecycle-guide.md
> （三档分级、breaking 定义、since 复算公式、嵌套模块边界与 symbols remove 纪律）；
> 本文件是其在本仓的实例化，字段语义以单源口径书为准。

> 写给两拨人：**消费方开发者**——升级 etcdx 前想知道「哪个包敢随便升、哪个
> 要读 CHANGELOG」；**改本仓的 AI 代理与维护者**——改代码前先知道「这个级别
> 允许我改什么」。
>
> 本文件是 `api-lifecycle.yaml` 的**口径书**：分级的语义在这里定义，清单登记
> 事实，机器门禁保证两边不漂。

## 三档分级

| 级别 | 承诺什么 | 消费方该怎么用 |
|---|---|---|
| **Stable** | 同一 minor 线内只允许 additive（新增导出符号、新增方法且给零值默认实现、新增错误值）；跨 minor 需要破坏性变更时，先走降级流程（降为 Experimental + 公告）再改 | 可以直接升级；升 minor 时读 CHANGELOG 的 BREAKING 段 |
| **Experimental** | 可随时改、删、拆，不承诺任何兼容；升级风险自负 | 锁版本；用到就包一层自己的适配层 |
| **Deprecated** | 本身仍按 Stable 兼容，但必须给替代符号与迁移路径；删除只发生在 minor 版本边界，且 CHANGELOG 必须带 BREAKING 段 | 立刻迁到 replacement，别等删 |

**降级是承诺的兑现方式，不是违约**：一个 Stable 包要改坏行为时，正确做法是先
降为 Experimental 并在 CHANGELOG 公告，而不是直接改——直接改才是违约。

## 什么算 breaking

```
breaking = 改已有导出符号的签名 / 改可观测语义 / 改默认值 / 删导出符号
```

不算 breaking 的（additive 允许）：

- 新增导出符号、新增方法（且新方法给零值默认实现，零值调用方不受影响）；
- 新增错误值（调用方按 `errors.Is` 判定，未识别的错误值走默认分支）；
- 内部实现替换（等价、不改变可观测行为的重写）与性能优化；
- 向文档已声明语义收敛的 bug 修复（fail-fast 收口到既有构造期契约、修复
  TOCTOU/假放行等正确性缺陷）。

算 breaking 的：

- 已有导出符号改签名（哪怕参数可选化）；
- 改可观测语义（错误分类、返回哨兵、键形态、降级路径、告警路由等）；
- 删导出符号；
- 改默认值（调用方不传就走的那个值——默认值是对外承诺的一部分）。

## 本仓承诺

本仓无嵌套模块（仅根 `go.mod`），生产包共 6 个，清单全覆盖。
下表 `since` 列即**承诺起点**（当前级别承诺自哪一版起生效），与
`api-lifecycle.yaml` 逐行严格一致（`--check-compat-doc` 门禁核对）：

| 包 | 级别 | since | 说明 |
|---|---|---|---|
| `.`（包名 `etcdx`） | Experimental | v0.1.0 | etcd 客户端封装根包：生产消费方为零，不承诺兼容 |
| `distlock` | Experimental | v0.7.0 | etcd 分布式锁（pkg/distlock.Locker 契约实现）：生产消费方为零，不承诺兼容；v0.6.0 删除 ErrNotOwner 别名、Unlock 直接返回 pkgdistlock.ErrLockNotHeld；v0.7.0 显式空前缀改构造期 fail-fast |
| `registry` | Experimental | v0.4.1 | registry SPI 的 etcd 实现：生产消费方为零，不承诺兼容 |
| `internal/keyseg` | Experimental | v0.3.2 | internal 键路径段边界校验单源，外部不可 import |
| `internal/probe` | Experimental | v0.3.5 | internal 探活有界窗口数值单源，外部不可 import |
| `internal/testutil` | Experimental | v0.1.0 | internal 进程内嵌 etcd 测试夹具，外部不可 import |

本波无 Deprecated 包，也无已标 `// Deprecated:` 的导出符号，`symbols` 段留空。
后续符号退役按四件套登记（`since` / `remove` / `reason` / `replacement`），
`remove` 到期未删即门禁红。

## 分级依据（2026-12-10 实测）

定级不靠拍脑袋，逐包核两把尺：**实测下游消费方** + **历史 breaking**。

消费方口径：`/Users/zhangyi/XiaomiMiMoProjects/oekit` 下除 `etcdx` 自身外的
全部 git 仓，逐仓扫 HEAD 源码里 `github.com/oekit/etcdx` 及其子包的 Go import
（伞仓 `oekit/matrix.go` 的 BOM 元数据字符串不算 import）；「仓数 + import
文件数」均写入 `api-lifecycle.yaml` 的 `reason`。跨 org 消费方按治理台账口径
为零（matrix-tools/scripts/cross_org_consumers.json 登记的候选仓零命中）。
`since` 逐包按口径书第二节单一公式复算（最后已公告 breaking 的下一发布版；
从无 breaking 则取首次落地发布版）。

- **根包 `.`**：oekit 工作区直接消费 0 仓 / 0 文件（org 内 go.mod require 仅
  伞仓 BOM 一行 v0.4.3，无 import 伴随）⇒ **Experimental**。全仓已公告
  breaking（v0.2.0 / v0.3.0 / v0.4.0）均落在 registry/distlock 子包，根包自
  v0.1.0 落地以来无已公告 breaking ⇒ `since` 取首次落地发布版 **v0.1.0**。
- **distlock**：0 仓 / 0 文件 ⇒ **Experimental**；历史 breaking 含 v0.3.0
  （契约单源：Locker 改 pkg 类型别名、哨兵文案统一、删 sentinel.Is/IsOneOf、
  WithLock 薄委托单源）、v0.6.0（删除导出兼容别名 `ErrNotOwner`，Unlock
  非持有者直接返回 canonical `pkgdistlock.ErrLockNotHeld`，同值、`errors.Is`
  可判）与 v0.7.0（显式 `WithPrefix("")` 或只含 `/` 的前缀由静默回退默认前缀改为
  `NewEtcdLocker` 构造期 fail-fast 返回 error）；`since` 记 **v0.7.0**。
- **registry**：0 仓 / 0 文件 ⇒ **Experimental**；最后已公告 breaking 为
  v0.4.0（裸 `Option` 改名 `RegistryOption`/`RegistryOptionFunc`，#240），
  下一发布版 v0.4.1，`since` 记 **v0.4.1**（更早的 v0.2.0 四构造器改
  `(T, error)` fail-fast 亦已公告收口）。
- **internal/***（keyseg / probe / testutil）：`internal/` 包编译期即禁止
  模块外 import，外部消费方恒为 0 ⇒ **Experimental**；`since` 取各自首次
  落地发布版（keyseg v0.3.2、probe v0.3.5、testutil v0.1.0）。

> 口径边界：本表只统计 oekit 工作区内可复算的 Go import。矩阵外的下游若出现，
> 应先把该仓纳入同一口径统计，再按「有真实下游 + 接口面定型」评估晋升，而不是
> 凭感知把 Experimental 提前写成 Stable。

## 门禁怎么跑

```bash
# 判据脚本住治理仓 matrix-tools；本仓 data/matrix_tools_ref 钉不可变 SHA
python3 <matrix-tools>/scripts/api_lifecycle_gate.py --repo . --check-compat-doc
```

本仓 CI 的 `api-lifecycle` job 按 `data/matrix_tools_ref` 声明的 40 位 commit
SHA 取判据脚本（不按分支名取源），再跑门禁（含 `--check-compat-doc`，核对本
文件承诺表与 `api-lifecycle.yaml` 的 level / since 逐行一致）+ 门禁自测。判据
覆盖三面：清单 ↔ 包注释 `// 生命周期: <级别>` 标记 ↔ 全部生产包目录，双向判
差；新增包不登记、标记缺失/重复/与清单不一致、since 形态非法、reason 为空都
会判红。

## 新增/变更包的纪律

- 新增生产包 ⇒ 同步登记 `api-lifecycle.yaml` + 在 package doc 紧邻 `package`
  声明前的注释块加且仅加一行 `// 生命周期: <级别>`；
- 改 Stable 包的导出签名或可观测语义 ⇒ 先按降级流程处理（降 Experimental +
  CHANGELOG 公告），或把变更攒到下一个 minor 并在 CHANGELOG 写 BREAKING；
- 删包 ⇒ 同步删清单登记（门禁会报幽灵登记）。
