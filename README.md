# railstore

轨检站本地块存储 Python 库（纯标准库，仅使用本地文件）。对应题目场景：
源盘（旧盘）固定 **64 个点块**，每块 **64 KiB**（点号 `0..63`），块内样值为
**小端有符号 16 位整数**。单写者 `put` 成功返回从 1 起的连续更正号；
`copy_to(spare)` 预拷并原子交接，返回交接更正号（无更正为 `0`）；移走旧盘后
`open_spare(spare)` 可独立重开并读到交接时点的完整全盘镜像。

## 运行清单 `.pointwise-runtime.json`

| 入口 | argv |
| --- | --- |
| setup | `python3 -B -m railstore.cli setup` |
| verify | `python3 -B -m railstore.cli verify` |
| demo | `python3 -B -m railstore.cli demo` |

执行目录为仓库根目录，无需安装第三方依赖（环境无 pip/pytest）。

```bash
python3 -B -m railstore.cli setup     # 环境/导入自检
python3 -B -m unittest discover -s tests -v   # 契约与崩溃不变量单测
python3 -B -m railstore.cli verify   # 单测 + 真实线程暂停 + 子进程 SIGKILL
python3 -B -m railstore.cli demo     # 交接盘 -32768 / 32767 / 峰峰值 65535
```

`verify` 任何检查失败都会以非零退出码结束。

## 公开 API

```python
import railstore

# blocks: 64 个 bytes-like，每个恰好 64 KiB；
# 也接受整数 64 或 None（使用固定种子 FILL_SEED 的随机填盘）。
src = railstore.create("/data/source", railstore.fixed_fill_blocks(railstore.FILL_SEED))
src = railstore.open_source("/data/source")   # 重开旧盘

seq = src.put(7, block_64kiB)                 # 1,2,3,... 连续更正号
data = src.read(7)                            # 原字节，恰好 64 KiB

handover_seq = src.copy_to("/data/spare")     # 预拷 + promote，返回交接更正号
spare = railstore.open_spare("/data/spare")   # 交接前抛 railstore.NotReady
block = spare.read(7)                         # 完整交接版本
```

异常约定：

* 非法点号（不在 `0..63`）、块长（非 64 KiB）、块数（非 64）、非法 `create`
  参数、预拷目标目录非空 —— 均抛 `ValueError`（`railstore.ValidationError`
  是其子类），且不改动原有数据。
* 备用盘在 `COMMIT` 提交标记出现前（路径不存在、仅暂存、强停中断）统一抛
  `railstore.NotReady`；已确认交接（`copy_to` 正常返回）后 `open_spare`
  始终可读完整版本。

## 磁盘格式与崩溃一致性

源盘：

```
<source>/railstore.json        # format=railstore-source, version=1, seq=已回执更正数
<source>/blocks/0.blk ... 63.blk
```

每次 `put`：先写同目录唯一临时文件 → `flush`+`fsync` → `os.replace` 原子替换
块文件 → fsync 目录 → 再原子更新 `railstore.json` 的 `seq`。`put` 返回前元数据
已落盘，因此：

* 重开旧盘保留所有**已回执**更正，更正号跨重开单调连续；
* 强停时未回执更正要么是旧整块、要么是新整块（块文件从不就地改写，无撕裂前缀）；
  临时前缀文件在重开时按 `.tmp` 清理。

备用盘：

```
<spare>/COMMIT                 # 最后原子发布的交接标记 {seq, snapshot:"stage", ...}
<spare>/stage/railstore.json
<spare>/stage/blocks/0.blk ... 63.blk
```

`copy_to` 协议：

1. 目标必须不存在或为空目录，否则 `ValueError`；在 `<spare>/stage` 内逐块
   原子预拷，并用 `WriteMeter` 统计备用盘实写字节；
2. 实写达到 **3 MiB**（恰为 48 块）时触发 `gate(written, point)` 暂停预拷线程
   （暂停不持有源盘锁，写线程可并发 `put`）；
3. 核验场景中另一写线程在放行前完成 **16 次整块更正并读回新值**，随后放行；
4. `promote` 在源盘锁内把暂存镜像与当前源盘逐块比对，只重写发生变化的块
   （16 次更正最多再写 16×64 KiB），然后 fsync 暂存目录并**最后**原子发布
   `COMMIT`。

因此交接版本是 `promote` 线性化时点的全盘一致镜像，包含放行前已完成的全部
更正；备用盘完全自包含，移走/删除旧盘后可在新进程独立重开。

写入预算（题目班次约束）：首轮 64 块 = 4 MiB；指定的 16 次更正最多触发
1 MiB 覆盖；加上少量元数据，备用盘累计实写约 5 MiB，**≤ 6 MiB**（含暂存与
覆盖）。`verify` 用同一 `WriteMeter` 实测断言。

## verify 实际做了什么

`railstore/cli verify` → `railstore/verify.py`：

1. `tests/` 下全部 unittest（API、校验矩阵、编号、重开持久化、`NotReady`、
   无更正交接、自包含、门控并发）；
2. **真实线程暂停**：`copy_to` 在工作线程运行，gate 在 3 MiB 处阻塞；主线程
   确认 `open_spare` 抛 `NotReady` 后，启动独立写线程完成 16 次 `put` 与读回，
   再放行；断言交接号=16、备用盘 16 个更正点为新值、其余 48 点等于固定种子
   填盘、meter ≤ 6 MiB；
3. 移走旧盘目录后，用**全新子进程** `railstore.cli read-spare` 读回点 7 并
   比对 SHA-256；
4. **真实子进程强停**（`subprocess.Popen.kill()` = SIGKILL，断言返回码 `-9`）：
   - `crash-put` + `RAILSTORE_FAULT=put_prefix`：仅持久化 4096 字节块前缀后
     强停，重开旧盘保留 3 个已回执更正、点 7 仍是旧整块、残留 4096 字节临时
     前缀；
   - `RAILSTORE_FAULT=put_published`：新整块已 rename 但元数据未提交时强停，
     重开见“未回执更正整块存在”，已回执更正不丢，后续 `put` 续号为 4；
   - `crash-copy` + `RAILSTORE_FAULT=copy_pause`：预拷到 3 MiB 暂停时强停，
     `open_spare` 必抛 `NotReady`，残留恰为 48 个完整块且无 `COMMIT`；另开
     新备用路径交接成功。

失败时保留 `.verify-tmp/` 产物并以退出码 1 结束；成功后清理。

## demo 输出要点

`python3 -B -m railstore.cli demo` 跑同一门控场景，点 7 的更正块前两个小端
int16 样值人为取 `-32768`（`00 80`）与 `32767`（`ff 7f`），其余样值在
`[0,32766]`；移走旧盘并在新子进程重开交接盘后打印：

```
sample[0] = -32768
sample[1] = 32767
peak_to_peak = 32767 - (-32768) = 65535
```
