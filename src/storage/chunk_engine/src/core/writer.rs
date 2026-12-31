use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex};

use crate::{MetaStore, WriteBatch, WriteBatchIterator};

// 将后续写批依次追加到首批，同键的访问次数已由批读累计，合批时无需再相加。
struct WriteBatchMerger<'a> {
    // 独占借用首批，合并期间无需另建目标写批或共享锁。
    target: &'a mut WriteBatch,
}

// 通过 RocksDB 的迭代回调重放每一条写入和删除操作。
impl WriteBatchIterator for WriteBatchMerger<'_> {
    // 接收源批交出的键值，保留同一键被多次更新的先后顺序。
    fn put(&mut self, key: Box<[u8]>, value: Box<[u8]>) {
        // 目标批复制键值字节，回调返回后即可释放这两个临时缓冲区。
        self.target.put(&*key, &*value);
    }

    // 将源批的删除操作排在此前已经合并的操作之后。
    fn delete(&mut self, key: Box<[u8]>) {
        // 这里只向目标批追加删除记录，实际删除要等整批提交。
        self.target.delete(&*key);
    }
}

// 批读只等发送操作返回，队列满时仍可能持有整批条目锁等待写线程腾出位置。
/// Asynchronous RocksDB write batch writer backed by a single background thread.
///
/// `submit()` sends batches through a bounded channel; the background thread
/// drains and merges pending batches into a single RocksDB write for throughput.
///
/// Call `stop_and_join()` to signal the thread to flush remaining batches and exit.
/// Sending `None` through the channel is the stop signal.
pub struct BackgroundWriter {
    // 发送端把写批所有权交给线程，空消息与普通写批共用同一队列。
    tx: SyncSender<Option<WriteBatch>>,
    // 互斥锁保护可取走一次的线程句柄，显式停机和析构共用它。
    handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

// 由引擎创建写线程，批量读提交更新，引擎关闭时等待线程退出。
impl BackgroundWriter {
    // 创建有界队列并启动唯一的消费者，线程持有元数据存储的共享引用。
    pub fn new(meta_store: Arc<MetaStore>, capacity: usize) -> Self {
        // 引擎的队列最多缓存 4096 条消息，一个写批可含多个块的访问记录。
        let (tx, rx) = sync_channel::<Option<WriteBatch>>(capacity);
        // 单独命名写线程，便于定位执行合批和数据库写入的线程。
        let handle = std::thread::Builder::new()
            .name("bg-writer".into())
            // 为写线程指定 8 MiB 栈空间。
            .stack_size(8 << 20)
            // 把接收端和存储引用移入闭包，线程退出时一并释放。
            .spawn(move || {
                // 在线程内串行消费写批，避免多个消费者打乱队列顺序。
                Self::run(meta_store, rx);
            })
            // 线程创建失败时直接触发 panic，构造过程就此终止。
            .unwrap();
        // 生产端保留发送入口和回收句柄，接收端只在线程中使用。
        Self {
            tx,
            // 初始句柄尚未被取走，停机时由首个取到它的调用者等待线程结束。
            handle: Mutex::new(Some(handle)),
        }
    }

    // 每轮等待首条消息，再合并当前能立即取到的写批。
    fn run(meta_store: Arc<MetaStore>, rx: Receiver<Option<WriteBatch>>) {
        // 空队列上阻塞等待，发送端全部断开且消息耗尽后结束循环。
        while let Ok(msg) = rx.recv() {
            // 首条就是停止信号时，本轮还没有需要提交的写批。
            let Some(mut batch) = msg else {
                // 直接退出并释放接收端，不再读取停止信号后面的消息。
                return;
            };
            // 仅记录本轮合并期间是否收到了停止信号。
            let mut stopped = false;
            // 复用首批已有的操作，后续批次通过回调追加到末尾。
            let mut merger = WriteBatchMerger { target: &mut batch };
            // 一直取到队列暂空或断开，期间新入队的写批也能并入，单轮批数不受队列容量限制。
            while let Ok(msg) = rx.try_recv() {
                // 普通消息携带独立写批，必须在它离开作用域前重放其中的操作。
                if let Some(wb) = msg {
                    // 按源批顺序追加操作，后收到的同键写入排在先收到的之后。
                    wb.iterate(&mut merger);
                // 合并途中遇到停止信号时，首批及已合并的更新仍待写入。
                } else {
                    // 只标记本轮写后退出，内层循环仍会取走随后立即可得的消息。
                    stopped = true;
                }
            }
            // 写库不要求同步 WAL，失败只记日志，不重试也不撤回批读发布的缓存更新。
            if let Err(e) = meta_store.write(batch, false) {
                tracing::error!("BackgroundWriter flush error: {:?}", e);
            }
            // 收到停止信号后，即使本次写入失败也不再等待下一批。
            if stopped {
                // 退出后新的提交会观察到接收端已断开。
                return;
            }
        }
    }

    // batch_get 将返回值取反传给 C++，用于按批统计首次发送受阻，不能据此判断写库结果。
    /// Submit a write batch to the background writer.
    ///
    /// Returns `true` if the batch was enqueued without blocking,
    /// `false` if the channel was full and the caller had to wait.
    pub fn submit(&self, write_batch: WriteBatch) -> bool {
        // 先尝试非阻塞移交，此时 batch_get 仍持有本批块的缓存条目锁。
        match self.tx.try_send(Some(write_batch)) {
            // 立即入队即可返回，调用方随后更新缓存，无需等待 RocksDB。
            Ok(()) => true,
            // 两种失败都交还原消息，只有队列满时再次发送才有机会成功。
            Err(e) => {
                // 从错误中取回写批，避免为再次发送复制整批数据。
                let batch = match e {
                    // 队列已满时保留原批，等待消费者腾出位置。
                    std::sync::mpsc::TrySendError::Full(b) => b,
                    // 接收端已退出时也能取回原批，但同一通道无法恢复连接。
                    std::sync::mpsc::TrySendError::Disconnected(b) => b,
                };
                // 满队列上等待可用位置，断开时记录错误并丢弃未送达的写批。
                if let Err(e) = self.tx.send(batch) {
                    tracing::error!("BackgroundWriter submit error: {e}");
                }
                // 再次发送无论成败都返回假，batch_get 仍会将新的访问统计写入缓存。
                false
            }
        }
    }

    // 停机只发送队内标记，并未禁止并发提交，标记之后入队的写批可能来不及处理。
    /// Signal the background thread to flush remaining batches and exit,
    /// then wait for it to finish.
    pub fn stop_and_join(&self) {
        // 停止信号排在此前入队的写批之后，队列满时等待，接收端已退出则忽略错误。
        let _ = self.tx.send(None);
        // 在锁内取走唯一句柄并持锁等待线程退出，后续调用取得锁时句柄已为空。
        if let Some(handle) = self.handle.lock().unwrap().take() {
            // 工作线程的 panic 会经 join 结果在这里传播，普通写入错误只在工作线程记录。
            handle.join().unwrap();
        }
    }
}

// 最后一个写入器所有者释放对象时也会触发停机。
impl Drop for BackgroundWriter {
    // 析构沿用显式停机路径，避免遗留仍在等待消息的线程。
    fn drop(&mut self) {
        // 显式停机已取走句柄时，再次发送停止信号不会重复回收线程。
        self.stop_and_join();
    }
}
