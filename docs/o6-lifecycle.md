# O6.6 · 调度与设备故障验证

在 Mini 根目录使用已安装开发依赖的 Python 运行下列命令。测试独立创建内存 SQLite 库，使用合成库存，调用实际 GlobalScheduler、TaskRepository、Reaper、配额结算和诊断查询。

```sh
python -m pytest -q tests/unit/test_o6_lifecycle.py tests/unit/test_admission_inventory.py tests/unit/test_observatory_evidence.py::test_inventory_generation_missing_and_bounds
```

## 故障与判据

[新增用例](../tests/unit/test_o6_lifecycle.py) 的每个函数以 `test_` 开头。下表按函数名前缀索引。

| 场景 | 判据 |
| --- | --- |
| `overlapping_stale_gang_claim` | 单卡任务抢先提交。双卡任务读到旧快照，提交时应收到 `placement_conflict`，不留执行、预留和部分绑定，第三个单卡任务可使用余卡。 |
| `equal_aggregate_memory` | 单卡要求 4096 MiB 的双卡任务不能使用 6144 + 2048 MiB。变成 4096 + 4096 后，须两卡均健康才能放置。 |
| `hot_unplug_then_lease_loss` | 拔卡不抢先释放现有绑定。租约失效后回收，缺卡期间不重派。原卡回归后重新执行，旧执行和重复完成均遭拒，两个执行各结算一次。 |
| `index_swap_and_same_slot_replacement` | 在用卡交换索引后绑定仍指向原行。同槽换卡时，重复刷新仍隔离新卡，旧预留释放后重新采集才可接纳。 |
| `removal_then_replacement` | 先移除再插新卡，随后原卡回归，原行 ID 保持不变。重复 UUID 的异常快照回滚。 |
| `cached_worker_cannot_overwrite` | 模拟会话更替后 ORM 缓存过期，旧会话无法清空后继者库存。 |

检查项包括 Worker 计数、项目配额、每个任务的活动预留、设备链接唯一性及数据库诊断。`orphan_container` 和 `orphan_pod` 在这里均为 `not_observable`，需要节点或集群侧另行确认。

## 修复与边界

原实现保留 `missing` 行，同时保留原索引，换卡可触发 `gpu_devices.worker_id, gpu_devices.vendor, gpu_devices.device_index` 唯一约束冲突。[库存写入](../repositories/workers.py) 按 Worker 会话加锁并强制重读，再锁设备行。在同一事务内先将被占用的旧索引移到负数空间、刷新约束，再填入新快照。只有缺失的历史设备可在提交后保留负索引。硬件输入仍要求非负索引，历史外键与最后实际观察时间保留，未修改表结构。

同一 Worker 的 UUID 不得跨厂商或在 Fake 与真实之间复用。某厂商的缺失卡仍有活动精确绑定时，同厂商新增、回归或已隔离的卡保守标成 `quarantined`。旧绑定释放或原卡恢复后，下次成功刷新按实际健康状态重新判定。检查隔离状态时先核查原执行和释放记录，再确认库存刷新已发生。禁止通过直接修改设备行解除隔离。

这里的竞争用例控制快照与提交顺序，验证等级最高 L2。SQLite 无法验证 PostgreSQL 的并发锁等待。实际换卡、设备驱动故障、容器占用及模型计算仍需硬件验证。

## 相邻验证入口

- [全局调度并发](../tests/integration/test_global_scheduler_candidate_concurrency.py) 的 `test_canonical_inventory_fence_refreshes_stale_identity_map_entities` 核查准入事务中的旧对象。
- [动态库存](../tests/integration/test_accelerator_persistence.py) 的 `test_dynamic_inventory_refresh_replaces_changed_capacity_and_invalidates_failures` 检查 Worker 采集异常时清空可用容量。
- [任务恢复](../tests/unit/test_observatory_recovery.py) 的 `test_real_reaper_and_stale_writer_fencing` 覆盖 Worker 离线和过期执行的 API 证据。
- [Kubernetes 分配证据](o6-kube.md) 单独核验 Device Plugin 延迟绑定。此处的精确预留只能证明逻辑归属。
