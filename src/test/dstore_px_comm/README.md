# PX libcomm 双端回环探针

从 openGauss 仓库根目录运行。需要已完成 `integration/dstore/build_multiwrite.sh` 的独立构建、匹配的安装目录及编译器运行环境。安装目录只读，程序在新结果目录复制运行库、创建两套数据库。若服务二进制另有路径，设置 `PX_BENCH_SERVER`，默认使用构建目录下的 `gaussdb`。

```bash
T=src/test/dstore_px_comm
python3 -B "$T/test_report.py" -v
bash "$T/run.sh" "$BUILD" "$GAUSSHOME" "$FRESH_DIR" 53831
python3 -B "$T/report.py" "$FRESH_DIR/raw.jsonl"
```

使用非 root 账号，选择全新短路径和空闲端口。第二实例基准端口为第一实例加 10，各自的 libcomm 控制、数据端口再加 3、4。SQL 只用私有 Unix 套接字。两个实例在退出时自动停止，保留数据、日志、二进制摘要、`raw.jsonl` 和 `report.json`。若发生启动或停止异常，查看结果目录的 `start-*.log`、`db-*.log`、`stop-*.log`。

## 单机隔离的 1、2、4 槽对照

Linux 上可用 `bwrap --unshare-all` 独立运行。每轮新建网络、PID、IPC 等命名空间，只启用回环接口，SQL 套接字与数据库都在本轮目录内。固定端口 27550、27560 仅用于新命名空间。要求非 root、可用的用户命名空间及包含 GCC 10.3 和构建依赖的 `BINARYLIBS`。无法建立隔离时脚本报错退出。

```bash
set -euo pipefail
T=src/test/dstore_px_comm
mkdir -m 700 -- "$FRESH_DIR"
for L in 1 2 4; do
    PX_BENCH_LINKS="$L" bash "$T/run_isolated.sh" "$BUILD" "$GAUSSHOME" "$BINARYLIBS" "$FRESH_DIR/L$L" \
        --warm-exchanges 10000 --concurrency 1 8 32 --rounds 5 --frames 64 --data-kib 32 64
done
python3 -B "$T/report.py" --compare "$FRESH_DIR"/L{1,2,4}/run/raw.jsonl > "$FRESH_DIR/compare.json"
```

`PX_BENCH_LINKS` 控制两个实例的 `comm_link_num`，默认 1。驱动读取真实 GUC，核对两端建连计数和 Linux `/proc/net/tcp` 中的已建立连接。以监听端为准，每条回环连接只计一次。健康条件包含两个方向全槽预热、预热至结束端口对未变、每批结束登记数归零。历史单槽记录缺乏端口对时该字段留空。

`--compare` 接受三份 `raw.jsonl` 或 `raw.jsonl.gz`，每份旁边须有原始 `sha256.txt`。比较前核对服务端和测试模块摘要、档位及逐批请求顺序。结果分别保留两个方向的延迟分位数和逐轮峰值重叠数，吞吐按成功批次的中位数汇总。对照只测回环通信，不能据此选定生产槽数。

## 采样范围

- PXC-01 从两个实例物理计数均为零开始，先冷建连、反向预热，再交替运行短任务。默认 16 次，使用 `--warm-exchanges 10000` 可复查一万次。每批对照两端 `PxCommPhysicalCounts`，核对协调端、参与端及待登记数归零。
- PXC-02 / 03 默认 `--concurrency 1 8 32 --rounds 3 --frames 8 --data-kib 32 64`。每次接纳前先等远端专用 SQL 后端全部登记。256 B 控制回显和 36 B 标量回显含 24 B 头。数据流复用应用额度 `Flow`，按每轮最早 START 至最后一端收完数据并发出尾批额度的区间计算有效负载 bit/s。记录实际重叠峰值，申请 32 路未必同时在传输。
- PXC-07 参与端耗尽 4 × 64 KiB 应用窗口，QC 持有全部批次、暂停 1 ms、不发额度。采样从 QC 发送 CANCEL 至收到 CLOSED 并完成控制流关闭握手。此处没有真实存储读引用。
- `sql_us` 含 QC 客户端开销，`connect_us` 包含逻辑流登记，`prepare_us` 只覆盖模拟 PREPARE 至 READY。分位数按成功样本最近秩计算，样本数、失败、SQLSTATE 单列。数据等待时间与往返时间独立统计。受控测试模块使用现有帧和测试负载，未增加产品操作码。

`checks_ok` 仅核对运行完整性、物理复用与登记回收。所有报告均标记 `production_qualified=false`。回环运行不覆盖自动接单、真实计划、存储、Braw/Bnet、跨机网速、CPU 对照或生产时长要求。

## 单槽停读、满窗口取消和恢复

`--paused` 单独运行混合流场景。每个并发档包含一条慢流和其余正常 DATA 流，每轮由两个方向分别执行取消与恢复。只允许 `PX_BENCH_LINKS=1`，确保各流共用发送槽。默认并发 2、8，每路健康流各 256 帧。下例从仓库根目录运行，使用全新输出目录。

```bash
T=src/test/dstore_px_comm
PX_BENCH_LINKS=1 bash "$T/run_isolated.sh" "$BUILD" "$GAUSSHOME" "$BINARYLIBS" "$FRESH_DIR" \
    --paused --warm-exchanges 4 --concurrency 2 8 --rounds 3 --frames 256
python3 -B "$T/report.py" "$FRESH_DIR/run/raw.jsonl"
```

QC 只读首帧，不发 CREDIT，停读至少 25 ms。参与端记录已提交 4 × 64 KiB 且无可用额度的时刻。两端共享本机单调时钟，只统计从满窗且已经停读至恢复或取消前的交集。每条健康流必须在该区间内另收超过 4 帧，排除仅收到原窗口内在途帧的情况。报告的 `paused_rounds` 逐轮保留交集时长和各路计数。无交集、任一路无足够进展、缺方向、连接变化或登记未清空都会令校验失败。

- `pause_cancel` 保持三帧未读，实走控制通道和 250 ms 清理期限，核对 0x82 CANCEL、CLOSED 的长度、nonce、状态和零行数。计时从 QC 发送 CANCEL 前至收到 CLOSED 并关闭控制通道。只统计交集和回执均有效的样本，失败单列。
- `pause_resume` 恢复发放累计 CREDIT，收完两个窗口，校验每帧内容、EOS 和成功 CLOSED。两端收发量及累计额度必须都是 512 KiB。

此项使用模拟数据，未验证 DStore 读引用释放，不能据此认定 PXC-07 通过。

## 离线复核

```bash
T=src/test/dstore_px_comm
out=$(mktemp -d)
c++ -std=c++11 -Wall -Wextra -Werror -pthread -Isrc/include -O2 "$T/slow_receiver_test.cpp" -o "$out/slow"
"$out/slow"
python3 -B -m unittest discover -s "$T" -v
python3 -B "$T/build_probe.py" "$BUILD" "$FRESH_SO"
python3 -B "$T/report.py" --legacy runs-3000-0.log runs-3000-1.log
python3 -B "$T/report.py" --legacy pressure-verified.log
```

旧探针日志仅复核双端执行编号、方向、长度和物理计数恒定性。缺失延迟及冷建连数据保留为空。
