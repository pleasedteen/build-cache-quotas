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

// 在线调额：一次调用同时修改总预算与两组保底（新保底之和必须等于新总预算）。
// 其他进程手里的原句柄无需重开，下一次 stats()/写入准入会自动读取新配置。
const adjust = await cache.reconfigure({
  totalBudget: 768 * 1024,
  guarantees: { mainline: 384 * 1024, regression: 384 * 1024 },
});
// 缩容时只回收「按新保底划出的借用范围」内、无活跃读租约的整条最冷条目；
// 空间不足抛 QuotaResizeError（code 仍为 E_CACHE_NOSPC，isOutOfSpace 可识别），
// 旧额度与全部已发布条目原样保留。
await cache.close();   // 释放本进程租约并注销会话
```

`reconfigure` 也有别名 `adjustQuota()` / `resizeQuota()`，签名与行为完全相同。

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

## 在线调额（reconfigure）

`cache.reconfigure({ totalBudget, guarantees })` 在一次加锁的元数据事务里同时切换总预算与全部组保底；校验规则与打开时一致：总预算为正、各保底非负、**所有保底之和必须恰好等于总预算**，且组集合必须与当前配置相同。

- **原句柄继续可用**：`Cache` 不在构造时固化配置；`stats()` 与写入准入（`reserve`）在锁内重新读取 `config.json`。调额由任一进程发起后，其他构建进程里未重开的句柄会在下次统计/判断准入时按新额度工作；已通过准入的写入（含暂停传输中的预留）不会被取消，可以继续完成提交。
- **缩容回收范围**：只允许回收「按**新**保底重新划出的借用范围」——即对每个组用新保底计算 `borrowedEntries` 得到的最冷整条前缀；所有候选合并后按最久未成功访问全局最冷优先，有活跃读租约的条目跳过。不会触碰新保底内的条目、其他写入的暂存预留或健康的无关产物。
- **容量核算**：决策时的占用与写入准入一致——已发布对象 + 各组已获准写入预留（staging 记录）+ `trash/` 待清理数据；需要释放 `max(0, 占用 - 新总预算)` 字节（按整条回收，可能多回收）。
- **缩容失败**：若新借用范围内未被租约钉住的候选总字节仍不足，抛出 `QuotaResizeError`（继承 `OutOfSpaceError`，`code: 'E_CACHE_NOSPC'`，带 `requiredBytes`/`reclaimableBytes`/`oldConfig`/`newConfig`，`isOutOfSpace(err)` 为 true）。规划是纯计算、先于任何文件变更，因此**旧额度、命中集合（索引与最近访问时间）和已发布条目全部保留**，`resize/` 下不留事务。
- **崩溃原子性**：调额先写 `resize/<id>.json` 事务（含每个受害者的完整元数据与 trash 路径），再把受害者对象改名进 `trash/`、删索引；随后原子替换 `config.json`（提交点），最后清空 trash 并删除事务。调额进程被 `kill -9` 后，下一个打开缓存的进程在锁内先执行事务恢复：
  - `config.json` 仍是旧配置 → **回滚到完整旧状态**：trash 中的载荷改名回 `objects/`，按事务元数据恢复索引（含 LRU 时间）；
  - `config.json` 已是新配置 → **完成完整新状态**：确认索引删除，由常规恢复清空 trash。
  两种结局下额度、命中集合与预算占用一致，健康的无关产物原样保留。

## 并发与崩溃

- **原子发布**：payload 先写入 `staging/`，fsync 后原子 rename 进 `objects/`，再登记索引。提交前其他进程完全不可见。
- **读租约**：`get()` 在元数据锁内登记租约，回收器跳过有租约的条目，因此读取结束前产物不会被移除。
- **暂停不阻塞**：锁只保护短暂的元数据更新，payload 传输在锁外进行。一个进程暂停传输时，其他进程仍能读取缓存并完成空间足够的写入。
- **崩溃恢复**：每个进程注册会话（含 pid）。打开缓存时执行恢复——先解决未完成的在线调额事务（回滚到旧额度+旧条目，或完成新额度+新回收），再清理已死进程遗留的暂存（含提交到一半的对象）和读取租约、清空待清理副本；完好的已发布产物不做扫描、原样保留。

## 目录结构

```
<dir>/config.json            配置（元数据，不计入预算）
<dir>/index/<keyHash>.json   已发布条目元数据（组、大小、摘要、最近成功访问时间）
<dir>/objects/<keyHash>      不可变产物内容（计入预算）
<dir>/staging/<会话>/…       写入暂存 + 写入意向记录（内容计入预算）
<dir>/leases/<会话>/…        读租约（元数据）
<dir>/sessions/<会话>.json   进程会话注册（元数据）
<dir>/trash/                 已回收待删除的内容（计入预算，恢复时清空）
<dir>/resize/<id>.json       在线调额事务（元数据，崩溃后用于回滚/完成）
<dir>/lock/                  元数据互斥锁（mkdir 原子原语 + 属主探活）
```

## 多进程演示

`npm run demo` 启动编排进程，先后拉起多组独立 worker 进程，演示：

1. 主线组发布产物，额度内留有空闲；
2. 回归组借用对方空闲额度（借用条目被标出）；
3. 读租约保护被借用的条目免受跨组回收；
4. 超出保底的写入只回收本组条目；
5. 空间不足向调用方报告 `E_CACHE_NOSPC` 且不回收任何条目；
6. 慢速写入暂停传输时不阻塞他组读写；`kill -9` 后恢复清理暂存、保留已发布产物；
7. 在线调额一次收窄总预算与两组保底：只按新借用范围回收最冷整条，长寿命 worker 原句柄无缝切换到新额度并按新规则准入。

演示使用仓库根目录下的 `.demo-cache/`（每次运行前清空）。

## 测试

`npm test` 编译后运行 `test/` 下全部测试（Node 内置 test runner，输出 TAP 可读报告）。测试使用 `fixtures/artifacts/` 下的二进制夹具（由 `npm run fixtures` 确定性生成），覆盖：夹具往返与摘要校验、配额/借用/回收策略、租约保护、原子可见性、损坏检测、SIGKILL/SIGSTOP 后的恢复，以及 `test/reconfigure.test.ts` 的在线调额三类关键验证——

1. **跨进程切换**：先用子进程 `testhelpers/quota-ctl.ts watch` 持有调额前打开的原句柄，再由另一个子进程发起 `reconfigure`，断言旧句柄的 `stats()` 与新写入准入都按新额度工作；
2. **缩容失败**：新保底借用范围内最冷条目被读租约钉住（或预留/待清理数据使可回收空间不足）时抛 `E_CACHE_NOSPC`，旧额度与全部条目保留，释放租约/清理 trash 后可成功；
3. **中断恢复**：调额子进程在 `prepared`/`reclaimed`（提交前）/`committed`（提交后）三个持久化窗口被 `SIGKILL`，下一个打开者恢复后分别得到完整旧状态（含 LRU 时间与夹具字节）或完整新状态，无事务/trash 残留。

全程约 5 秒（含子进程用例），远低于 80 秒预算。`npm run demo` 的第 7 节还会在多进程演示中实际执行一次缩容调额并检查长寿命 worker 句柄的切换。

## 限制

- 面向单机本地文件系统；不适用于 NFS 等网络文件系统（rename 原子性与 pid 探活不可靠）。
- 崩溃检测基于 pid 探活，pid 被复用时可能延迟到锁过期（默认 30 秒，可用 `lockStaleMs` 调整）才回收。
- 元数据锁默认最长等待 15 秒（`lockTimeoutMs`），超时抛 `E_CACHE_LOCKED`。
- 同一 key 重复发布相同内容是幂等命中；发布不同内容抛 `E_CACHE_CONFLICT`（产物按指纹不可变）。
