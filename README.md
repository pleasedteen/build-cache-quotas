# build-cache

供构建程序使用的本地多进程产物缓存。主线增量构建和全量回归两组独立进程共用同一台构建机上的同一个缓存目录，按各自的构建指纹（key）提交和读取不可变的二进制产物，并按组配额共享总空间预算。

纯 TypeScript / Node.js（>= 18）实现，零运行时依赖。

## 快速开始

```bash
npm install     # 安装开发依赖（typescript、@types/node）
npm test        # 一条命令：编译 + 运行全部测试（< 80 秒，使用项目自带夹具）
npm run demo    # 多进程演示：两组进程共享缓存的完整场景
```

## 库用法

```ts
import { openCache, isOutOfSpace } from 'build-cache';

// 第一个打开的进程初始化缓存目录；保底额度之和必须等于总预算。
const cache = await openCache({
  dir: '/var/cache/build',
  group: 'mainline',                 // 本进程所属组
  config: {
    totalBudget: 1152 * 1024,
    guarantees: { mainline: 576 * 1024, regression: 576 * 1024 },
  },
});
// 之后其他进程打开同一目录时 config 可省略（已持久化），若给出则必须一致。

// 提交不可变产物：写入完成前对其他进程不可见；发布算一次成功访问。
await cache.put('mainline/app/abc123', buffer);
await cache.put('mainline/app/def456', readableStream, { size: byteLength }); // 流需声明大小

// 读取：摘要校验通过才算命中；未命中返回 null。
const buf = await cache.getBuffer('mainline/app/abc123');

// 零拷贝读取：拿到租约句柄后可直接使用文件路径，release 前回收不会移除它。
const artifact = await cache.get('mainline/app/abc123');
if (artifact) {
  try {
    await runCompiler(artifact.path);   // 路径在 release 前保证有效
    await artifact.confirm();           // 确认使用成功，记为一次成功访问
  } finally {
    await artifact.release();           // 结束读取，允许回收
  }
}

// 空间不足是可识别的错误：
try {
  await cache.put(key, data);
} catch (err) {
  if (isOutOfSpace(err)) { /* err.code === 'E_CACHE_NOSPC'，回收所有可回收条目仍不够 */ }
}

await cache.stats();   // 各组已发布/暂存/借用字节数、空闲空间等
await cache.close();   // 释放本进程租约并注销会话
```

### 命中与「成功访问」的语义

- `get()` 取得租约不算命中；只有内容通过摘要校验（`read()` / `verify()`）或调用方确认（`confirm()`）才算命中，并刷新该条目的「最近成功访问时间」。
- 新发布算一次成功访问。
- 回收按「最久未成功访问」的顺序选择牺牲者。
- 读取到内容但摘要校验失败：不算命中，损坏条目被移除，后续查询按未命中处理。

## 空间策略

总预算覆盖所有产物数据：**已发布对象 + 写入暂存 + 待清理副本**；索引等元数据另计。

- 各组保底额度之和等于总预算（打开时校验）。组内用不满的额度形成空闲空间，其他组可以借用。
- 某组超额时，从最久未成功访问的条目起按整件划为「借用条目」，划到剩余产物落入保底额度即止。
- 写入需要腾空间时：
  - 若本组已发布产物 + 已获准的并发写入 + 本次写入合计仍在保底额度内（保底写入）：先回收**对方可回收的借用条目**（最冷优先），再考虑本组条目。
  - 其他写入只能回收**本组**条目。
  - 本组按最久未成功访问的顺序回收；被读租约钉住的条目不可回收。
  - 腾不出足够空间时抛出 `OutOfSpaceError`（`code: 'E_CACHE_NOSPC'`），且失败前不会回收任何条目。

## 并发与崩溃

- **原子发布**：payload 先写入 `staging/`，fsync 后原子 rename 进 `objects/`，再登记索引。提交前其他进程完全不可见。
- **回收日志**：每次回收先在 `reclaims/` 写日志，再把 payload 原子 rename 进 `trash/`，最后删除索引。回收过程中任何一步崩溃，重开时都按日志收敛为确定结果——条目要么完好可查可读（rename 未发生），要么彻底下线（索引移除、残留副本待删），不会留下 `has()` 命中却 `get()` 失败的悬空索引。
- **实删不阻塞**：`trash/` 的物理 unlink 由独立的后台 reaper 负责，在元数据锁外执行并带超时重试。unlink 失败或卡住时，已下线条目不再可见，残留副本仍计入额度直到真正删除；其他进程的读取、以及用未预留空闲额度的写入都不受影响，写入也不会因删除失败而回滚。
- **失败写入不虚占额度**：写入流失败或提交失败都会删除写入意向记录（即额度预留）；即使暂存 payload 的 unlink 失败，预留也立即释放，遗留 payload 由会话清理/恢复回收。
- **读租约**：`get()` 在元数据锁内登记租约，回收器跳过有租约的条目，因此读取结束前产物不会被移除。
- **暂停不阻塞**：锁只保护短暂的元数据更新，payload 传输在锁外进行。一个进程暂停传输时，其他进程仍能读取缓存并完成空间足够的写入。
- **崩溃恢复**：每个进程注册会话（含 pid）。打开缓存时执行恢复——只检查未结束的操作：清理已死进程遗留的暂存（含提交到一半的对象）和读取租约、按回收日志收敛未完成的回收、清空待清理副本；完好的已发布产物不做扫描、原样保留。重复恢复只反复处理同一批未完成记录，不影响其他条目。

## 目录结构

```
<dir>/config.json            配置（元数据，不计入预算）
<dir>/index/<keyHash>.json   已发布条目元数据（组、大小、摘要、最近成功访问时间）
<dir>/objects/<keyHash>      不可变产物内容（计入预算）
<dir>/staging/<会话>/…       写入暂存 + 写入意向记录（内容计入预算）
<dir>/leases/<会话>/…        读租约（元数据）
<dir>/sessions/<会话>.json   进程会话注册（元数据）
<dir>/trash/<reclaimId>      已回收待物理删除的内容（计入预算，reaper 重试删除）
<dir>/reclaims/<reclaimId>.json  回收日志：让 object→trash 的 rename 崩溃可恢复（元数据）
<dir>/lock/                  元数据互斥锁（mkdir 原子原语 + 属主探活）
```

## 多进程演示

`npm run demo` 启动编排进程，先后拉起多组独立 worker 进程，演示：

1. 主线组发布产物，额度内留有空闲；
2. 回归组借用对方空闲额度（借用条目被标出）；
3. 读租约保护被借用的条目免受跨组回收；
4. 超出保底的写入只回收本组条目；
5. 空间不足向调用方报告 `E_CACHE_NOSPC` 且不回收任何条目；
6. 慢速写入暂停传输时不阻塞他组读写；`kill -9` 后恢复清理暂存、保留已发布产物。

演示使用仓库根目录下的 `.demo-cache/`（每次运行前清空）。

## 测试

`npm test` 编译后运行 `test/` 下全部测试（Node 内置 test runner，输出 TAP 可读报告）。测试使用 `fixtures/artifacts/` 下的二进制夹具（由 `npm run fixtures` 确定性生成），覆盖：夹具往返与摘要校验、配额/借用/回收策略、租约保护、原子可见性、损坏检测、SIGKILL/SIGSTOP 后的恢复，以及通过 `FaultHooks` 注入的删除失败/卡住、回收中途 SIGKILL、写入失败回滚等故障场景。全程约数秒，远低于 80 秒预算。

## 限制

- 面向单机本地文件系统；不适用于 NFS 等网络文件系统（rename 原子性与 pid 探活不可靠）。
- 崩溃检测基于 pid 探活，pid 被复用时可能延迟到锁过期（默认 30 秒，可用 `lockStaleMs` 调整）才回收。
- 元数据锁默认最长等待 15 秒（`lockTimeoutMs`），超时抛 `E_CACHE_LOCKED`。
- 同一 key 重复发布相同内容是幂等命中；发布不同内容抛 `E_CACHE_CONFLICT`（产物按指纹不可变）。
