// 控制端和后台线程共享原子标志与条件变量，线程句柄只留在控制端。
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Condvar, Mutex,
    },
    thread::JoinHandle,
};

// 每次任务回调结束后返回一项调度决定，控制下一轮何时开始。
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WorkerState {
    // 不休眠，先重新检查停止请求再执行任务。
    Continue,
    // 无限期等待条件变量，收到通知或虚假唤醒后回到循环。
    Pause,
    // 给本次条件等待设置超时，提前唤醒也会复查停止标志，实际恢复执行还取决于线程调度。
    Wait(std::time::Duration),
    // 回填成功、主动中断和返回错误都结束本轮，失败原因另存于 BackfillState，线程不会自行重试。
    Stop,
}

// 默认构造时名称和条件变量都未指定，稍后可按需设置。
#[derive(Default)]
pub struct WorkerBuilder {
    // 可选名称传给系统线程构造器，便于区分不同分配线程。
    name: Option<String>,
    // 保留调用方提供的共享通知对象，允许外部唤醒休眠中的线程。
    condvar: Option<Arc<Condvar>>,
}

// 配置方法接管并返回构造器，最后由启动操作消费。
impl WorkerBuilder {
    // 设置线程名称，重复设置以最后一次为准。
    pub fn name(mut self, str: String) -> Self {
        // 接管字符串，启动时可直接移交给线程构造器。
        self.name = Some(str);
        self
    }

    // 指定外部条件变量，通知方可保留另一个共享引用。
    pub fn cond(mut self, condvar: Arc<Condvar>) -> Self {
        // 保存同一通知对象，避免启动时另建条件变量而收不到外部通知。
        self.condvar = Some(condvar);
        self
    }

    // 移交可反复调用的任务，返回值由引擎持有以便停止和回收。
    pub fn spawn<F>(self, f: F) -> Worker
    where
        // 闭包可跨线程移动并保留内部状态，每轮只借用停止标志。
        F: FnMut(&AtomicBool) -> WorkerState + Send + 'static,
    {
        // 将两项可选配置连同回调移入实际启动路径。
        Worker::new(f, self.name, self.condvar)
    }
}

// 默认实例没有线程句柄且运行标志为假，可作为尚未启动的回填任务占位。
#[derive(Default)]
pub struct Worker {
    // 控制端置位后由循环和愿意提前退出的长任务共同检查。
    stopping: Arc<AtomicBool>,
    // 停止时唤醒正在等待的线程，通知本身不保存停止状态。
    condvar: Arc<Condvar>,
    // 唯一的等待句柄，首次回收时取走，后续析构无需再次等待。
    handle: Option<JoinHandle<()>>,
    // 表示任务循环是否仍在运行，与是否已请求停止分别记录。
    running: Arc<AtomicBool>,
}

// 控制端持有回收权，后台线程独占执行回调。
impl Worker {
    // 创建线程后立即返回控制对象，调用者不用等待首轮任务完成。
    pub fn new<F>(mut f: F, name: Option<String>, condvar: Option<Arc<Condvar>>) -> Worker
    where
        // 回调可修改捕获的状态，回填任务还可在扫描途中检查停止标志。
        F: FnMut(&AtomicBool) -> WorkerState + Send + 'static,
    {
        // 初始未请求停止，允许线程进入首轮回调。
        let stopping = Arc::new(AtomicBool::default());
        // 给线程一个共享引用，使控制端写入的停止请求对它可见。
        let stopping_clone = stopping.clone();
        // 未指定外部通知对象时为此线程创建独立条件变量。
        let condvar = condvar.unwrap_or_default();
        // 保留控制端的唤醒能力，同时把等待端移入线程。
        let condvar_clone = condvar.clone();
        // 启动前先标记运行，防止调用方在首轮回调之前误判为已停。
        let running = Arc::new(AtomicBool::new(true));
        // 线程正常退出循环时通过同一原子量发布完成状态。
        let running_clone = running.clone();

        // 根据有无名称选择构造方式，后续栈大小设置相同。
        let builder = if let Some(name) = name {
            // 使用引擎传入的分配线程编号或回填线程名。
            std::thread::Builder::new().name(name)
        // 调用方省略名称时沿用标准库默认配置。
        } else {
            std::thread::Builder::new()
        }
        // 为每个工作线程请求 8 MiB 栈空间。
        .stack_size(8 << 20);
        // 成功启动后保存句柄，供停止路径等待线程退出。
        let handle = Some(
            builder
                // 闭包接管任务和共享控制对象，创建失败时下方的 unwrap 会触发 panic。
                .spawn(move || {
                    // 这把私有锁只用于条件等待，既不包围业务回调也不与停止端共用。
                    let mutex = Mutex::new(());
                    // 循环入口读到停止请求就退出，若控制端在检查通过后才置位，本轮回调仍会执行。
                    while !stopping_clone.load(Ordering::Acquire) {
                        // 同步执行一轮回调，控制端无法强制中断已经开始的工作。
                        match f(&stopping_clone) {
                            // 各档合计至少成功扩组或缩组一次就立即再扫，即使另一个档位本轮失败。
                            WorkerState::Continue => continue,
                            // 暂停没有超时，若通知早于进入等待且没有后续唤醒，线程可能一直休眠。
                            WorkerState::Pause => {
                                // 等待时释放锁，醒来重新取得后立即释放，锁中毒时 unwrap 会触发 panic。
                                drop(condvar_clone.wait(mutex.lock().unwrap()).unwrap());
                            }
                            // 预分配本轮成功数为零就等待 100 毫秒，既可能无需调整，也可能尝试过但失败。
                            WorkerState::Wait(duration) => {
                                // 丢弃锁守卫和超时结果，提前唤醒与到期都走相同的下一轮检查。
                                drop(
                                    condvar_clone
                                        // 等待期间释放私有锁，超时可让错过通知的线程再次检查停止请求。
                                        .wait_timeout(mutex.lock().unwrap(), duration)
                                        .unwrap(),
                                );
                            }
                            // 回调可自行结束工作，无需控制端先设置停止标志。
                            WorkerState::Stop => break,
                        }
                    }
                    // 正常离开循环后发布已停止状态，回调发生 panic 会跳过这一步。
                    running_clone.store(false, Ordering::Release);
                })
                .unwrap(),
        );

        // 控制对象保留共享标志、通知入口和唯一的线程句柄。
        Worker {
            stopping,
            condvar,
            handle,
            running,
        }
    }

    // 请求协作式停止，并在有句柄时同步等待线程结束。
    pub fn stop_and_join(&mut self) {
        // 先发布停止请求，让被唤醒的线程在下一次检查时退出。
        self.stopping.store(true, Ordering::Release);
        // 通知不排队，若回调随后才进入等待，Wait 仍有超时兜底，Pause 则可能让 join 一直阻塞。
        self.condvar.notify_all();
        // 先取走句柄，默认实例和重复停止都跳过等待。
        if let Some(handle) = self.handle.take() {
            // 等待后台闭包退出，若子线程因 panic 退出，调用线程也会在 unwrap 处触发 panic。
            handle.join().unwrap();
        }
    }

    // 引擎在回填句柄锁内据此决定能否再次启动，返回真不代表扫描成功或线程已经 join。
    pub fn stopped(&self) -> bool {
        // 以获取顺序读取运行标志并取反，仅发出停止请求还不足以判定结束。
        !self.running.load(Ordering::Acquire)
    }
}

// 控制对象销毁时也要回收线程，避免只丢弃句柄而让任务继续运行。
impl Drop for Worker {
    // 显式停止后再次析构时句柄已空，无需重复等待。
    fn drop(&mut self) {
        // 析构会阻塞到尚未回收的线程退出。
        self.stop_and_join();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_worker() {
        let count = Arc::new(std::sync::atomic::AtomicUsize::default());
        let condvar = Default::default();
        let count_clone = count.clone();
        let mut worker = WorkerBuilder::default()
            .name("Worker".into())
            .cond(condvar)
            .spawn(move |_| {
                if count_clone.fetch_add(1, Ordering::SeqCst) + 1 < 10 {
                    WorkerState::Continue
                } else {
                    WorkerState::Pause
                }
            });

        while count.load(Ordering::Acquire) < 10 {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }

        worker.stop_and_join();
        assert_eq!(count.load(Ordering::Acquire), 10);
    }

    #[test]
    fn test_worker_2() {
        let worker = WorkerBuilder::default().spawn(move |_| WorkerState::Stop);
        drop(worker);
    }
}
