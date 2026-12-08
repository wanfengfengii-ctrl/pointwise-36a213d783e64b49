# WaveVault 录波库

采集线程向台架目录成批写入测点原样。质检线程可以取单个测点或打开范围读点，值班线程可以在线压实。一个目录由一个进程打开，同一实例可供多个线程使用。数据目录应在本地文件系统上。

```python
from wavevault import Vault, encode_samples, review

with Vault('station') as vault:
    vault.write({'left': encode_samples([-3, 4]), 'right': encode_samples([10, 14])})
    with vault.snapshot() as reading:
        print(review(reading.rows()))
    vault.compact()
```

`Vault(path, hook=None)` 打开或创建目录。`write(mapping, tag='')` 接收非空的字符串键到原样 bytes 的映射，成功返回整数回执。`tag` 是班次观察标签。键为非空 UTF-8 字符串，编码长度至多 1024 字节，批正文最大 128 MiB。原样是小端有符号 16 位整数计数序列，允许空序列。非法批整体拒绝。

`get(key)` 返回当前原样或 `None`。`snapshot(start=None, stop=None)` 打开左闭右开的范围读点，省略任一端表示无该端限制。`rows()` 返回按键排序的 `(key, bytes)` 列表。`review(rows)` 返回每键样点数及整数峰峰值，空原样的峰峰值为 `None`。`compact()` 执行一次在线压实。`disk_peak` 返回本实例观测到的库文件逻辑长度峰值，包含临时文件及已删未关闭文件，同一文件只计一次。已有 V1 目录可以直接打开。

班次观察回调签名为 `hook(event, tag)`，可以在所在操作的线程内等待。`batch-partial` 表示该批已实际写入一部分，标签沿用写入的 tag。`compact-partial` 表示整理输出实际写入了一部分。`publish-partial` 表示本次发布只持久写入了前缀。`publish-durable` 表示本次发布已生效且操作尚未返回。后三种事件的标签为空字符串。

## 运行

- `python3 -B -m unittest discover -s tests -v` 运行原业务回归，含 V1 目录和尾记录样例。
- `python3 -B incident.py --cut all --payload-mib 8` 运行换班。`short`、`durable` 和 `released` 分别选择短写强停、已生效失答强停和发布返回后强停。`--payload-mib 0` 使用小样本。输出包含 B 回执、读点和重开数据的摘要、进程状态及逻辑长度。
- `python3 -B verify.py` 运行原回归和完整换班核验，任一核验失败时退出非零。

`.pointwise-runtime.json` 是运行清单。version 为 1，kind 为 cli。setup 包含准备命令的 argv 列表，verify 和 demo 各含一个 argv 数组。使用 Python 3 标准库。
