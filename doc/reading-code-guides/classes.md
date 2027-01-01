# 3FS · 从字段找回对象寿命

[导读首页](README.md) · [架构与层次](architecture.md)

<a id="topics"></a>

## 先选一个持有关系

1. [FUSE / 区间处理　哪个对象保存拆开的读写项？](#type-1)

2. [Storage / 链内更新　谁持有写路径的处理器？](#type-2)

本页只展开下列两个问题直接涉及的类型及字段。实心菱形贴在按值持有者一侧，箭头从指针持有者指向被引用对象。指针本身不说明谁释放，嵌套声明也不代表按值持有。表中直接基类按当前头文件的声明列出。

### 命名空间与作用域

- `hf3fs::lib::agent` 下的 `PioV` 引用 `hf3fs::storage::client` 中的读写描述。
- `hf3fs::storage` 下的 `Components` 持有服务端处理器。

<a id="type-1"></a>

## FUSE / 区间处理　哪个对象保存拆开的读写项？

[![哪个对象保存拆开的读写项？](images/types-1.svg)](images/types-1.svg)

读写向量按值存放操作描述。缓冲区指向的用户数据另有持有者。比较 PioV 的两个向量时，先看各自元素的类型，再跟回读写共用的结果归并。

| 定义 | 直接基类 | 状态与边界 |
|---|---|---|
| [`PioV`](../../src/fuse/PioV.h#L13) | — | 以文件区间生成两类向量，持有操作描述。 |
| [`ReadIO`](../../src/client/storage/StorageClient.h#L608) | IOBase | 描述一次读的目标和缓冲视图。 |
| [`WriteIO`](../../src/client/storage/StorageClient.h#L704) | IOBase | 描述一次写，结果按原请求归并。 |

核对成员　[rios_](../../src/fuse/PioV.h#L75) · [wios_](../../src/fuse/PioV.h#L77)

[回到FUSE / 区间处理](architecture.md#layer-f2) · [沿请求继续读](06-layout.md) · [返回问题](#topics)

<a id="type-2"></a>

## Storage / 链内更新　谁持有写路径的处理器？

[![谁持有写路径的处理器？](images/types-2.svg)](images/types-2.svg)

服务入口借用集合内的操作器。集合同时保存去重和转发模块。箭头没有调用次序，复现一次重传还要查链头策略和目标代次。

| 定义 | 直接基类 | 状态与边界 |
|---|---|---|
| [`Components`](../../src/storage/service/Components.h#L36) | — | 随服务装配并持有相关处理器。 |
| [`StorageOperator`](../../src/storage/service/StorageOperator.h#L46) | — | 执行写入，区分链尾与普通转发错误。 |
| [`ReliableUpdate`](../../src/storage/service/ReliableUpdate.h#L35) | — | 辨认请求身份，跟踪通道记录。 |
| [`ReliableForwarding`](../../src/storage/service/ReliableForwarding.h#L21) | — | 判断后继并处理转发。 |

核对成员　[storageOperator](../../src/storage/service/Components.h#L231) · [reliableUpdate](../../src/storage/service/Components.h#L233) · [reliableForwarding](../../src/storage/service/Components.h#L221)

[回到Storage / 链内更新](architecture.md#layer-s2) · [沿请求继续读](07-replication.md) · [返回问题](#topics)
