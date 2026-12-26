# DiskANN 导航队列独立差分测试

将 `verify_diskann_beam.py` 和 `diskann_beam_test.cpp` 放在同一目录，用 Python 3 和支持 C++14 的编译器运行。无需启动数据库。

```bash
python3 verify_diskann_beam.py
python3 verify_diskann_beam.py --sanitize
```

脚本自动查找上级目录中的产品源码，也可传入 `--source /path/to/diskannscan.cpp`。使用 `CXX` 选择编译器，使用 `--seed` 指定无符号 32 位随机种子。第二条命令要求编译器支持 ASan 和 UBSan。

每次运行直接提取源码中从 `DiskAnnBeamNode` 到 `DiskAnnQueryScanState` 之前的全部 C++ 定义。测试用标准有序容器独立维护完整候补集合，对照真实双堆的逐步展开顺序、堆内位置、淘汰与删除、扩容条件、候补重放和最终排序。固定用例覆盖近半区 3.125% 与 10% 两档补搜的临界值及相邻值，随机测试另检查全队列 12.5% 的补搜条件，候补不足、尾部反复压缩和活动堆未满。输入块号唯一，重复距离按块号打破并列。随机用例包含正无穷、正负零和负数。

测试替代了数据库的内存分配、日志和中断接口。上游去重、位图、NaN 拒绝、实际 I/O、MVCC 和 SQL 输出须单独在数据库中验证。控制台输出 JSON，包含编译器、源码指纹和计数。任意编译失败、断言失败或检测到内存错误时退出码非零。
