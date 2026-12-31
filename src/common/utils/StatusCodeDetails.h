// 本清单可被反复包含，未指定公共条目展开方式时让它们不产生代码。
#ifndef RAW_STATUS
#define RAW_STATUS(...)
#endif

// 模块条目也允许空展开，直接包含清单不会额外声明一套常量。
#ifndef STATUS
#define STATUS(...)
#endif

// 公共码只传名称和编号，其余包装再传入用于分类的模块名。
#define COMMON_STATUS(...) RAW_STATUS(__VA_ARGS__)
// 事务重试助手用这一类区分底层事务错误和业务错误。
#define TRANSACTION_STATUS(...) STATUS(Transaction, __VA_ARGS__)
// 通信类会被元数据客户端计入服务端错误判断。
#define RPC_STATUS(...) STATUS(RPC, __VA_ARGS__)
// 元数据策略先匹配该类别，再按具体编号和边界判定。
#define META_STATUS(...) STATUS(Meta, __VA_ARGS__)
// 块引擎及存储服务用此组编号向上层报告原始结果。
#define STORAGE_STATUS(...) STATUS(Storage, __VA_ARGS__)
// 客户端换码后以此分类识别已经转换过的错误。
#define STORAGE_CLIENT_STATUS(...) STATUS(StorageClient, __VA_ARGS__)
// 管理端校验集群状态时返回此类编号。
#define MGMTD_STATUS(...) STATUS(Mgmtd, __VA_ARGS__)
// 客户端排队和主节点发现错误与管理端的拒绝分开。
#define MGMTD_CLIENT_STATUS(...) STATUS(MgmtdClient, __VA_ARGS__)
// 文件系统代理可在内部结果中写入负状态码，发布到共享完成队列前还要换成负 errno。
#define CLIENT_AGENT_STATUS(...) STATUS(ClientAgent, __VA_ARGS__)
// 命令用法单独归类，不复用远端方法编号错误。
#define CLI_STATUS(...) STATUS(Cli, __VA_ARGS__)
// 表、存储实例和工作节点相关的错误共用对象服务类别。
#define KV_SERVICE_STATUS(...) STATUS(KvService, __VA_ARGS__)
// 这个预留宏传入的是 KvMgmtd，本表没有使用它登记条目。
#define EC_WORKER_STATUS(...) STATUS(KvMgmtd, __VA_ARGS__)

// 零码与无记录的空指针编码一致，也是成功结果提取出的编号。
COMMON_STATUS(OK, 0)
// FUSE 对未实现操作返回 EOPNOTSUPP，避免整条连接停用该操作。
COMMON_STATUS(NotImplemented, 1)
// 返回内容违反预期时拒绝使用，例如条件查询回显的版本与副本不符。
COMMON_STATUS(DataCorruption, 2)
// 参数不合法属于元数据客户端认可的预期错误，直接交回调用方。
COMMON_STATUS(InvalidArg, 3)
// 整体配置不可用时与具体字段的类型或取值错误区分。
COMMON_STATUS(InvalidConfig, 4)
// 多生产者队列头尾相等时没有可移交给消费者的元素。
COMMON_STATUS(QueueEmpty, 5)
// MPSCQueue 入队时若预占数已达容量，生产者仍持有原对象；纠删码执行器也用此码报告任务登记表已满。
COMMON_STATUS(QueueFull, 6)
// 出队看到已预占但尚未填入的槽位、入队耗尽尝试次数或纠删码任务重复登记，都可返回冲突。
COMMON_STATUS(QueueConflict, 7)
// 队列拒绝空对象，避免把它与生产者尚未填入的槽位混淆。
COMMON_STATUS(QueueInvalidItem, 8)
COMMON_STATUS(MonitorInitFailed, 12)
COMMON_STATUS(MonitorQueryFailed, 13)
COMMON_STATUS(MonitorWriteFailed, 14)
// 配置项类型不符时可与类型正确但值非法分开诊断。
COMMON_STATUS(ConfigInvalidType, 15)
// 字段值不符合要求时保留取值层面的原因。
COMMON_STATUS(ConfigInvalidValue, 16)
// 配置更新过程失败，调用方不能仅凭解析成功认定新配置已生效。
COMMON_STATUS(ConfigUpdateFailed, 17)
// 字段或数组检查未通过时可随消息带回失败路径。
COMMON_STATUS(ConfigValidateFailed, 18)
// 配置对象含未消费的键，定位时要检查键名及所处层级。
COMMON_STATUS(ConfigRedundantKey, 19)
// 读取配置所需的键不存在，区别于存在但值无效。
COMMON_STATUS(ConfigKeyNotFound, 20)
// 认证失败在文件系统出口映射为 EPERM，区别于访问控制拒绝。
COMMON_STATUS(AuthenticationFail, 25)
// 分配内存失败按 ENOMEM 返回，不与存储写满混用。
COMMON_STATUS(NotEnoughMemory, 26)
// 公共中断码与元数据、存储客户端各自的请求取消码分别登记。
COMMON_STATUS(Interrupted, 27)
// 元数据客户端将 JsonReq 和 ReportReadSessionsReq 的未知方法错误换成此码，避免给旧节点累计故障。
COMMON_STATUS(NotSupported, 28)
// 输入表示不符合格式要求，尚不能按预期结构使用。
COMMON_STATUS(InvalidFormat, 33)
// 服务处于只读模式，存储客户端会换成永久错误 ReadOnlyServer。
COMMON_STATUS(ReadOnlyMode, 34)
// Peer IP rejected by the access control whitelist. Common (not RPC) so that
// upgraded meta clients classify it as non-retryable (ErrorHandling::retryable
// returns false for all Common codes) instead of a retryable server error.
// 请求入口的访问拒绝按公共码传播，元数据客户端不会按通信故障重发。
COMMON_STATUS(AccessDenied, 35)
// 剩余字节不足以读取当前值，解码方不能继续按完整输入解释。
COMMON_STATUS(SerdeInsufficientLength, 40)
// 区分尾部字段缺失和当前字段只收到部分字节。
COMMON_STATUS(SerdeMissingFieldsAtEnd, 41)
// 变体下标超出候选类型范围，无法选择反序列化目标。
COMMON_STATUS(SerdeVariantIndexExceeded, 42)
// 收到本地枚举未识别的值，保留枚举层面的诊断。
COMMON_STATUS(SerdeUnknownEnumValue, 43)
// 需要遍历元素时输入不具备容器结构。
COMMON_STATUS(SerdeNotContainer, 44)
// 字符串字段遇到其他值类型时可报告这一类型差异。
COMMON_STATUS(SerdeNotString, 45)
// 读取数值时输入不属于数字类型。
COMMON_STATUS(SerdeNotNumber, 46)
// 要求整数时进一步区分非整型数值。
COMMON_STATUS(SerdeNotInteger, 47)
// 按键解析对象前需要表结构，不能把标量当作字段集合。
COMMON_STATUS(SerdeNotTable, 48)
// 表中未找到所需字段，区别于底层键值库未命中。
COMMON_STATUS(SerdeKeyNotFound, 49)
// 输入无法作为 JSON 解析时保留格式来源。
COMMON_STATUS(SerdeInvalidJson, 50)
// 配置文本无法作为 TOML 解析时与后续字段检查分开。
COMMON_STATUS(SerdeInvalidToml, 51)
// 缺少应用实例时无法通过应用入口取得运行上下文。
COMMON_STATUS(NoApplication, 52)
// 无法推送配置时保留分发阶段的错误。
COMMON_STATUS(CannotPushConfig, 53)
// 键值查询没有匹配项，需与执行查询本身失败区分。
COMMON_STATUS(KVStoreNotFound, 60)
// 读取键值库失败，不能据此推断目标键不存在。
COMMON_STATUS(KVStoreGetError, 61)
// 写入键值库未取得成功结果，不能当作更新完成。
COMMON_STATUS(KVStoreSetError, 62)
// 打开底层键值库失败，后续读写缺少可用实例。
COMMON_STATUS(KVStoreOpenFailed, 63)
// 用户令牌未匹配已有记录，区别于匹配后判定过期。
COMMON_STATUS(TokenMismatch, 64)
// 为重复令牌保留独立编号，避免与令牌容量限制混淆。
COMMON_STATUS(TokenDuplicated, 65)
// 已匹配的令牌超过有效期，仍不能通过校验。
COMMON_STATUS(TokenStale, 66)
// 令牌或身份记录容量耗尽时拒绝继续增加。
COMMON_STATUS(TooManyTokens, 67)
// 遍历键值库失败时不能将已读部分视为完整结果。
COMMON_STATUS(KVStoreIterateError, 68)
// 通用输入输出失败未细分为块打开、读取或写入阶段。
COMMON_STATUS(IOError, 69)
// 显式标识故障注入产生的失败，便于与实际设备错误区分。
COMMON_STATUS(FaultInjection, 70)
// 配置解析阶段失败与解析后的合法性检查分别编号。
COMMON_STATUS(ConfigParseError, 71)
// 系统调用层面的错误可在消息中携带具体系统诊断。
COMMON_STATUS(OSError, 72)
// 预留给提前结束的非零状态，按 isOK 判断仍属失败。
COMMON_STATUS(EarlyReturn, 997)
// 内部不变量被破坏时单独标记，例如批量响应缺少后续结果。
COMMON_STATUS(FoundBug, 998)
// 元数据策略不重试这个公共码；未登记编号则归为 Invalid，默认允许重试。
COMMON_STATUS(Unknown, 999)

/* 1xxx: transaction errors. */
// 未进一步分类的事务失败不会命中事务助手的可重试列表。
TRANSACTION_STATUS(Failed, 1000)
// 读写冲突允许重新执行事务，先前读取的状态可能已经改变。
TRANSACTION_STATUS(Conflict, 1001)
// 事务受限流时允许再试，编号本身不决定等待多久。
TRANSACTION_STATUS(Throttled, 1002)
// 事务使用的版本太旧，事务助手允许重新尝试。
TRANSACTION_STATUS(TooOld, 1003)
// 网络错误在事务助手中不可重试，元数据层另将它计作服务端错误。
TRANSACTION_STATUS(NetworkError, 1004)
// 已取消的事务不由事务助手重新执行。
TRANSACTION_STATUS(Canceled, 1005)
// 提交可能已经生效，只有允许不确定提交重试时助手才放行。
TRANSACTION_STATUS(MaybeCommitted, 1006)
// 后端明确标记可重试时无需再细分冲突原因。
TRANSACTION_STATUS(Retryable, 1007)
// 资源受限属于事务助手允许再次尝试的条件。
TRANSACTION_STATUS(ResourceConstrained, 1008)
// 处理进度落后时允许稍后再发起事务。
TRANSACTION_STATUS(ProcessBehind, 1009)
// 请求的版本尚未到达，事务助手将其列为可重试。
TRANSACTION_STATUS(FutureVersion, 1010)
// 事务过大不会因原样重发而缩小，助手直接拒绝重试。
TRANSACTION_STATUS(TooLarge, 1011)

/* 2xxx: RPC errors. */
// 消息类型无法识别时无法按正常请求或响应解释。
RPC_STATUS(InvalidMessageType, 2000)
// 缺少请求内容时与存在内容但校验失败分开报告。
RPC_STATUS(RequestIsEmpty, 2001)
// 请求解码校验失败由服务端回传，存储客户端按协议不匹配处理。
RPC_STATUS(VerifyRequestFailed, 2002)
// 响应校验或解压失败时客户端不能交付其中的业务值。
RPC_STATUS(VerifyResponseFailed, 2003)
// 客户端等待超时不说明远端是否已完成操作。
RPC_STATUS(Timeout, 2005)
// 创建传输对象失败也可返回地址错误，连接池不会按临时端口故障重试。
RPC_STATUS(InvalidAddr, 2006)
// 发送失败时元数据重试路径会缩短等待时间。
RPC_STATUS(SendFailed, 2007)
// 请求中的服务编号无法定位对应服务。
RPC_STATUS(InvalidServiceID, 2008)
// 方法编号未知时元数据客户端通常不重试，可用于判断扩展是否受支持。
RPC_STATUS(InvalidMethodID, 2009)
// 套接字通用故障与下方的连接关闭事件分开记录。
RPC_STATUS(SocketError, 2010)
// 监听失败意味着该入口不能据此确认已可接收连接。
RPC_STATUS(ListenFailed, 2011)
// 服务端拒收后，元数据客户端取初始和快速等待的较小值，存储客户端则换成 CommError，未列入快速重试集合。
RPC_STATUS(RequestRefused, 2012)
// 套接字已关闭时原连接无法继续承载收发。
RPC_STATUS(SocketClosed, 2013)
// RDMA 建连遇到此码时，若载荷表明底层 TCP 协商已耗尽重试机会，连接池就停止重试该地址。
RPC_STATUS(ConnectFailed, 2014)
// 初始化高速网络资源失败，区别于找不到指定设备。
RPC_STATUS(IBInitFailed, 2015)
// 设备未找到也可能是端口暂时不活跃，连接池允许再次尝试建立远程直接内存访问连接。
RPC_STATUS(IBDeviceNotFound, 2016)
// 工作请求提交失败与提交后的完成错误分开记录。
RPC_STATUS(RDMAPostFailed, 2017)
// 远程直接内存访问错误保留通信类别，原码进入 FUSE 时映射为 EREMOTEIO。
RPC_STATUS(RDMAError, 2018)
// 缓冲资源不足时无法为传输提供所需内存。
RPC_STATUS(RDMANoBuf, 2019)
// 按名称寻找服务失败与按数字编号分派失败分开。
RPC_STATUS(InvalidServiceName, 2020)
// 设备尚未初始化时连接池停止重试，区别于端口暂时不可用。
RPC_STATUS(IBDeviceNotInitialized, 2021)
// 事件轮询实例创建失败，无法继续登记描述符。
RPC_STATUS(EpollInitError, 2022)
// 添加监听项失败，不能依赖该轮询实例通知新事件。
RPC_STATUS(EpollAddError, 2023)
// 删除监听项出错时保留注销阶段的诊断。
RPC_STATUS(EpollDelError, 2024)
// 唤醒轮询线程失败与等待事件本身失败分开。
RPC_STATUS(EpollWakeUpError, 2025)
// 等待事件出错时不能解释为正常的无事件返回。
RPC_STATUS(EpollWaitError, 2026)
// 打开设备端口失败可与设备选择失败分别定位。
RPC_STATUS(IBOpenPortFailed, 2027)
// 在建立连接阶段耗尽时间，存储客户端保留独立超时码。
RPC_STATUS(ConnectTimeout, 2028)
// The request's client-side timeout already elapsed while it was queuing on the server, so the
// server refused to process it. Distinct from kTimeout, which is generated on the client side.
// 服务端在排队、等待用户限流或准备 RDMA 传输时都可能发现请求过期，区别于客户端等待超时。
RPC_STATUS(RequestExpired, 2029)
// A connection attempt failed transiently; retry with a new socket within the caller's budget.
// 短暂建连故障可在预算内换新套接字，传到存储操作层后归入通信错误。
RPC_STATUS(ConnectRetryable, 2030)

/* 3xxx: meta errors. */
// NOTE: update ErrorHandling in fbs/meta/Utils.h after add new error codes.
// 查找未命中属于预期结果，客户端结束重试并把错误交给目录项处理逻辑。
META_STATUS(NotFound, 3000)
// 目录非空导致删除失败时无需把节点计作故障。
META_STATUS(NotEmpty, 3001)
// 路径中需要目录的位置实际为其他类型，重发同一路径无助于解析。
META_STATUS(NotDirectory, 3003)
// 符号链接解析超过限制，文件系统出口返回 ELOOP。
META_STATUS(TooManySymlinks, 3005)
// 请求遇到目录而要求其他类型时直接向调用方报告。
META_STATUS(IsDirectory, 3006)
// 目标已存在是可预期的业务结果，仍通过错误分支返回。
META_STATUS(Exists, 3007)
// 权限检查未通过时停止元数据重试并向文件系统报告 EPERM。
META_STATUS(NoPermission, 3008)
// 元数据不一致既不属于预期结果，也不会被自动重试。
META_STATUS(Inconsistent, 3009)
// 文件专用操作遇到特殊文件等不适用对象时可返回此码。
META_STATUS(NotFile, 3010)
// 文件系统状态异常时元数据重试策略直接拒绝重试。
META_STATUS(BadFileSystem, 3011)
// 分配索引节点编号失败属于显式允许再次尝试的情况。
META_STATUS(InodeIdAllocFailed, 3012)
// 文件布局不合法按预期业务错误返回，调用方仍需检查失败分支。
META_STATUS(InvalidFileLayout, 3013)
// 打开操作发现不允许的文件空洞时不会自动重试。
META_STATUS(FileHasHole, 3014)
// 打开时要求截断却未成功，元数据策略允许重试。
META_STATUS(OTruncFailed, 3015)
// 尚有块待删除既是预期结果也允许再试，先判断预期结果的路径会直接返回。
META_STATUS(MoreChunksToRemove, 3016)
// 名称过长须由调用方修改，文件系统保留专用错误号。
META_STATUS(NameTooLong, 3017)
// 客户端取消请求后不再重试，文件系统报告中断。
META_STATUS(RequestCanceled, 3018)
// 服务忙时元数据客户端会缩短本轮退避等待。
META_STATUS(Busy, 3019)
// 迭代结束码低于预期区间起点，ErrorHandling::success 返回假，单独查询 retryable 则返回真。
META_STATUS(IterEnd, 3020)
// NOTE: add expected error code under Expected
// 从此码起到 Retryable 之前，已登记的元数据码默认按预期结果接收。
META_STATUS(Expected, 3100)
// 目录锁被其他持有者占用或解锁者不匹配，属于预期错误。
META_STATUS(NoLock, 3101)
// 文件超过大小限制时直接交回应用，区别于设备空间不足。
META_STATUS(FileTooLarge, 3102)
// NOTE: add retryable error code under Retryable
// 预期区间在此截止，未被特判的元数据错误在 NotRetryable 之前仍允许重试。
META_STATUS(Retryable, 3200)
// 转发未成功时元数据策略按编号范围允许再次尝试。
META_STATUS(ForwardFailed, 3201)
// 转发阶段超时与整个操作超时分别计码。
META_STATUS(ForwardTimeout, 3202)
// 整体操作超时若最终传至文件系统则映射为 ETIMEDOUT。
META_STATUS(OperationTimeout, 3203)
// Read reports or GC queries cannot yet rely on the Distributor membership/collection window.
// 无法确认读会话保护范围时让回收等待，不能按没有读者继续清理。
META_STATUS(ReadSessionNotReady, 3204)
// NOTE: add not retryable error under NotRetryable
// 此边界及其后的元数据码默认不再重试。
META_STATUS(NotRetryable, 3300)
// 迁移失败位于不可重试区间，通用客户端不会自行重放。
META_STATUS(MigrationFailed, 3301)
// 元数据内部错误显式禁止重试，区别于公共类的同名错误。
META_STATUS(FoundBug, 3999)

/* 4xxx: storage errors. */
// 已读出的块元数据无法解包，不能当成块从未存在。
STORAGE_STATUS(ChunkMetadataUnpackError, 4000)
// 通常映射为缺块，转发的带标记条件删除可将已删状态认作幂等成功。
STORAGE_STATUS(ChunkMetadataNotFound, 4001)
// 查询块元数据失败不能推断目标块不存在。
STORAGE_STATUS(ChunkMetadataGetError, 4002)
// 写入块元数据失败时无法仅凭数据写入结果确认元数据已更新。
STORAGE_STATUS(ChunkMetadataSetError, 4003)
// 块尚未提交可触发客户端快速重试，不按永久缺块处理。
STORAGE_STATUS(ChunkNotCommit, 4004)
// 为块未处于干净状态保留编号，客户端转换表未单列此项。
STORAGE_STATUS(ChunkNotClean, 4005)
// 旧更新与下方缺失更新分别编码，通用换码会归入服务端错误。
STORAGE_STATUS(ChunkStaleUpdate, 4006)
// 更新序列存在缺口时存储操作将整批标为失败。
STORAGE_STATUS(ChunkMissingUpdate, 4007)
// 重复到达的已提交更新可补回长度和版本，按写入成功收尾。
STORAGE_STATUS(ChunkCommittedUpdate, 4008)
// 块打开失败在客户端与读写失败共用远端输入输出错误。
STORAGE_STATUS(ChunkOpenFailed, 4009)
// 块读取失败时客户端可将目标判为暂时不可用。
STORAGE_STATUS(ChunkReadFailed, 4010)
// 块写入失败换码后仍可从诊断消息追溯写入阶段。
STORAGE_STATUS(ChunkWriteFailed, 4011)
// 超前更新单独编号，不能套用已提交更新的成功分支。
STORAGE_STATUS(ChunkAdvanceUpdate, 4012)
// 应用块变更失败未单独换码，进入通用服务端错误分支。
STORAGE_STATUS(ChunkApplyFailed, 4013)
// 打洞失败与写数据失败分开计码，客户端映射也不同。
STORAGE_STATUS(PunchHoleFailed, 4014)
// 实际块大小不符合预期时与块大小参数本身非法分开。
STORAGE_STATUS(ChunkSizeMismatch, 4015)
// 获取存储统计信息失败时不能把结果当作零容量。
STORAGE_STATUS(StorageStatFailed, 4016)
// 存储标识与预期不符时可据编号区分身份问题和普通初始化失败。
STORAGE_STATUS(StorageUUIDMismatch, 4017)
// 存储初始化失败与下层块存储初始化失败分别登记。
STORAGE_STATUS(StorageInitFailed, 4018)
// 打开元数据存储失败会使后续查询缺少可用实例。
STORAGE_STATUS(MetaStoreOpenFailed, 4020)
// 迭代器无效时无法继续从当前位置读取块元数据。
STORAGE_STATUS(MetaStoreInvalidIterator, 4021)
// 尚不满足删除条件与目标块已经缺失具有不同含义。
STORAGE_STATUS(ChunkNotReadyToRemove, 4022)
// 过期提交有独立编号，不能据此沿用重复更新的成功判定。
STORAGE_STATUS(ChunkStaleCommit, 4023)
// 块大小本身不合法时与已有块尺寸不符分开报告。
STORAGE_STATUS(ChunkInvalidChunkSize, 4024)
// 目标离线或引擎不可用时客户端保留目标级暂时故障。
STORAGE_STATUS(TargetOffline, 4030)
// 未找到目标与找到但离线分别编号，前者不命中离线换码分支。
STORAGE_STATUS(TargetNotFound, 4031)
// 目标存在但尚未就绪等情况会阻止当前操作继续。
STORAGE_STATUS(TargetStateInvalid, 4032)
// 存储更新路径将无后继目标识别为到达链尾，可继续本地提交。
STORAGE_STATUS(NoSuccessorTarget, 4033)
// 有后继却不能取得通信地址，无法建立本轮转发路径。
STORAGE_STATUS(NoSuccessorAddr, 4034)
// 块存储初始化未完成时保留具体失败层级。
STORAGE_STATUS(ChunkStoreInitFailed, 4040)
// 异步输入输出提交失败，不能依靠随后收取事件来确认这次提交。
STORAGE_STATUS(AioSubmitFailed, 4050)
// 获取完成事件失败不等于已提交的每项操作均已失败。
STORAGE_STATUS(AioGetEventsFailed, 4051)
// 缓冲区容量限制与文件或块尺寸校验使用不同编号。
STORAGE_STATUS(BufferSizeExceeded, 4060)
// 同步启动阶段出错时与发送控制消息失败分开定位。
STORAGE_STATUS(SyncStartFailed, 4070)
// 起始通知发送失败，不能由本地启动推断对端已知晓。
STORAGE_STATUS(SyncSendStartFailed, 4071)
// 完成通知发送失败，不能仅凭此码判断实际数据同步进度。
STORAGE_STATUS(SyncSendDoneFailed, 4072)
// 校验和不符换码后属于永久错误，不能接受本次数据。
STORAGE_STATUS(ChecksumMismatch, 4080)
// 复制链版本不符会换成路由版本错误，进入快速重试分类。
STORAGE_STATUS(ChainVersionMismatch, 4081)
// 块版本与链版本是不同判断，前者不会自动映射为路由变化。
STORAGE_STATUS(ChunkVersionMismatch, 4082)
// 条件操作的标记与现有块不符，写批次不能按全部成功处理。
STORAGE_STATUS(ChunkETagMismatch, 4083)
// 仅当不存在才创建的竞争失败属于预期结果，不能当作服务故障。
STORAGE_STATUS(ChunkAlreadyExists, 4084)
// 块内容比对不符在客户端保留独立永久错误码。
STORAGE_STATUS(ChunkDataMismatch, 4085)
// 更新通道加锁失败可使整组负载返回资源忙。
STORAGE_STATUS(ChannelIsLocked, 4090)
// 块锁冲突与通道锁冲突分开，转换表仅对通道锁显式换码。
STORAGE_STATUS(ChunkIsLocked, 4091)
// 同批其他项失败导致连带中止，查找批次根因时应跳过此项。
STORAGE_STATUS(AbortedByBatch, 4092)
// 非同步更新指定非零上限时，主、次访问时间任一严格超过各自的秒级上限即拒绝，相等仍通过。
STORAGE_STATUS(ChunkAccessTimestampMismatch, 4093)

/* 5xxx: mgmtd errors. */
// 当前管理节点不是主节点，客户端可记录已探测地址并切换探测对象。
MGMTD_STATUS(NotPrimary, 5000)
// 按节点编号未找到记录时与已找到但类型不符分开。
MGMTD_STATUS(NodeNotFound, 5001)
// 心跳失败有通用编号，版本落后另用专码返回当前版本。
MGMTD_STATUS(HeartbeatFail, 5002)
// 请求所属集群与目标集群不符，不能按同一集群解释标识。
MGMTD_STATUS(ClusterIdMismatch, 5003)
// 节点注册未成功，不能将发出注册请求视为已加入集群。
MGMTD_STATUS(RegisterFail, 5004)
// 请求携带的路由版本比管理端更新时，管理端拒绝按该版本提供路由。
MGMTD_STATUS(InvalidRoutingInfoVersion, 5005)
// 客户端报告的配置版本超过服务端最新版本时拒绝该版本检查。
MGMTD_STATUS(InvalidConfigVersion, 5006)
// 链表本身无效时与指定的链表版本无效分开。
MGMTD_STATUS(InvalidChainTable, 5007)
// 更新复制与纠删码映射时可据此报告链表版本约束不满足。
MGMTD_STATUS(InvalidChainTableVersion, 5008)
// 陈旧心跳被拒时可从消息取得管理端当前心跳版本。
MGMTD_STATUS(HeartbeatVersionStale, 5009)
// 续约版本不大于已保存版本时拒绝覆盖，并在消息中返回现有版本。
MGMTD_STATUS(ClientSessionVersionStale, 5010)
// 设置节点或全局标签时空键会被拒绝。
MGMTD_STATUS(InvalidTag, 5011)
// 按链编号未找到复制链时与链中目标缺失分别报告。
MGMTD_STATUS(ChainNotFound, 5012)
// 已登记节点的类型与操作要求不符时不能按新类型解释。
MGMTD_STATUS(NodeTypeMismatch, 5013)
// 续约若改变身份、服务组或启动时间等固定信息，在更新会话前返回错误。
MGMTD_STATUS(ExtendClientSessionMismatch, 5014)
// 客户端会话记录缺失与已有会话版本落后是不同情况。
MGMTD_STATUS(ClientSessionNotFound, 5015)
// 需要可写管理员权限的请求使用只读令牌也会被拒绝。
MGMTD_STATUS(NotAdmin, 5016)
// 管理面查不到指定目标，不等于存储节点报告目标离线。
MGMTD_STATUS(TargetNotFound, 5017)
// 更新链成员时检测到重复目标，拒绝重复加入。
MGMTD_STATUS(TargetExisted, 5018)

/* 6xxx: mgmtd client errors. */
// 无法找到主管理节点时客户端无法把请求交给有效主节点。
MGMTD_CLIENT_STATUS(PrimaryMgmtdNotFound, 6000)
// 运行状态检查和尝试入队共用停机锁，队满时刷新协程直接返回而不等待通知。
MGMTD_CLIENT_STATUS(WorkQueueFull, 6001)
// 无可用元数据服务的发现结果与向具体节点发起通信失败分开。
MGMTD_CLIENT_STATUS(MetaServiceNotAvailable, 6002)
// 停机路径在锁内关闭入队入口后，新工作收到退出信号，周期任务据此结束循环。
MGMTD_CLIENT_STATUS(Exit, 6003)  // internal used
// 尚未取得可用路由快照时，调用者不能据此确定目标。
MGMTD_CLIENT_STATUS(RoutingInfoNotReady, 6004)

/* 7xxx: storage client errors. */
// 下文的永久错误按 sendOpsWithRetry 默认策略退出，开启 retry_permanent_error 后仍可重试，但已取消项始终退出。
// 客户端初始化过程失败，区别于调用时尚未初始化。
STORAGE_CLIENT_STATUS(InitFailed, 7000)
// 客户端内存错误属于永久失败，与目标暂时不可用分开统计。
STORAGE_CLIENT_STATUS(MemoryError, 7001)
// 范围等输入参数校验失败换码后仍按永久错误处理。
STORAGE_CLIENT_STATUS(InvalidArg, 7002)
// 所需的客户端初始化尚未完成，当前调用缺少运行前提。
STORAGE_CLIENT_STATUS(NotInitialized, 7003)
// 无法从路由确定有效目标时使用通用选路错误，版本不符另行处理。
STORAGE_CLIENT_STATUS(RoutingError, 7004)
// 旧编号仍可被识别和打印，目标与复制链不可用已有各自的编号。
STORAGE_CLIENT_STATUS(NotAvailable, 7005)  // deprecated
// 多类发送、连接和拒收错误汇合于此，目标选择可据此识别暂时故障。
STORAGE_CLIENT_STATUS(CommError, 7006)
// 缺块对单次存储操作是永久结果，文件读取聚合时仍可按空洞语义处理。
STORAGE_CLIENT_STATUS(ChunkNotFound, 7007)
// 等待请求超时被列为暂时不可用，区别于专门的建连超时。
STORAGE_CLIENT_STATUS(Timeout, 7008)
// 客户端配置不满足校验要求时默认停止重试。
STORAGE_CLIENT_STATUS(BadConfig, 7009)
// 远端块打开或读写失败归入暂时不可用。
STORAGE_CLIENT_STATUS(RemoteIOError, 7010)
// 没有专门映射的底层错误统一落在这里，诊断消息可保留原错误码。
STORAGE_CLIENT_STATUS(ServerError, 7011)
// 更新通道锁竞争换成资源忙，未列入永久错误集合。
STORAGE_CLIENT_STATUS(ResourceBusy, 7012)
// 重复更新与普通写入失败分开标识，不能由编号本身推断提交进度。
STORAGE_CLIENT_STATUS(DuplicateUpdate, 7013)
// 复制链版本不符时将本轮等待压到初始间隔的一半以内，更新响应还可另带路由。
STORAGE_CLIENT_STATUS(RoutingVersionMismatch, 7014)
// 数据校验失败在存储层默认不重发，元数据层收到此码也不重试。
STORAGE_CLIENT_STATUS(ChecksumMismatch, 7015)
// 目标节点没有可选网络地址时提前返回，尚未发出本次请求。
STORAGE_CLIENT_STATUS(NoRDMAInterface, 7016)
// 请求或响应校验失败均属永久错误，原始编号仍可从换码后的消息中追溯。
STORAGE_CLIENT_STATUS(ProtocolMismatch, 7017)
// 发送协程被取消时，已成功项保留结果，其余待发项改为取消并退出重试，文件系统可报告 EINTR。
STORAGE_CLIENT_STATUS(RequestCanceled, 7018)
// 只读拒绝在存储层属于永久错误，元数据层收到此码也不重试。
STORAGE_CLIENT_STATUS(ReadOnlyServer, 7019)
// 未提交的块可能随后可见，客户端将它列入快速重试集合。
STORAGE_CLIENT_STATUS(ChunkNotCommit, 7020)
// 无可用存储空间时让文件系统报告 ENOSPC。
STORAGE_CLIENT_STATUS(NoSpace, 7021)
// 操作依赖的块版本已改变，重复使用旧版本属于永久失败。
STORAGE_CLIENT_STATUS(ChunkVersionChanged, 7022)
// 纠删码操作失败单独分类，不能仅据此断言对象永久无法恢复。
STORAGE_CLIENT_STATUS(ErasureCodeError, 7023)
// 标记条件不满足时停止原操作重试，避免将条件冲突当成通信问题。
STORAGE_CLIENT_STATUS(ChunkETagMismatch, 7024)
// 仅创建不存在块的请求遇到已有块时按永久结果交回。
STORAGE_CLIENT_STATUS(ChunkAlreadyExists, 7025)
// 客户端识别的数据损坏与底层校验和不符使用不同编号。
STORAGE_CLIENT_STATUS(DataCorruption, 7026)
// 兄弟操作失败引起的中止沿用独立编号，便于回查批次根因。
STORAGE_CLIENT_STATUS(AbortedByBatch, 7027)
// 单个目标不可用和整条复制链都没有候选目标分别返回。
STORAGE_CLIENT_STATUS(TargetUnavailable, 7028)
// 排除冷却中的目标后可能无候选可选，操作可单独检查此码。
STORAGE_CLIENT_STATUS(ChainUnavailable, 7029)
// 覆盖策略要求跳过已有对象时返回此码，与内部条件创建遇到已有块分开。
STORAGE_CLIENT_STATUS(BlobAlreadyExists, 7030)  // kvcache: overwrite decision skipped
// 条件删除或版本仲裁输给更新值时结束本次操作，文件系统可报告 ESTALE。
STORAGE_CLIENT_STATUS(StaleVersion,
                      7031)  // conditional op lost to a newer version (terminal, no retry): kvcache conditional delete;
                             // BlobKV LWW arbitration loss (put vs tombstone / delete vs value)
// 连接建立阶段超时也参与目标暂时不可用判断。
STORAGE_CLIENT_STATUS(ConnectTimeout, 7032)
// 确定失败的分片数超过冗余能力时，原对象无法靠重试恢复。
STORAGE_CLIENT_STATUS(ECBlobUnrecoverable, 7033)  // kvcache: EC blob permanently unrecoverable (>m definitive failures)
// 已有对象或近期写入导致本次写被跳过，调用方收到终止结果。
STORAGE_CLIENT_STATUS(WriteConflict, 7034)        // kvcache: write skipped due to recent in-progress or existing blob
// 带宽限制拒绝请求后是否重试由具体调用路径决定。
STORAGE_CLIENT_STATUS(BandwidthThrottled, 7035)   // refused by bandwidth limiter; retry policy is caller-specific
// 服务端报告目标离线时，客户端可以按暂时不可用处理。
STORAGE_CLIENT_STATUS(TargetOffline, 7036)
// 访问拒绝在存储层默认不重试，透传给元数据客户端时也不会触发外层重发。
STORAGE_CLIENT_STATUS(AccessDenied, 7037)
// 观察预算耗尽仍未确定提交结果，下一次写入需使用新会话。
STORAGE_CLIENT_STATUS(BlobCommitNotResolved,
                      7038)  // blobdir: observation budget exhausted; retry with a new put session
// READ_LOCK 指定非空比对内容时，内联块的长度或任一字节不符均返回此码，ETag 冲突另报。
STORAGE_CLIENT_STATUS(ChunkDataMismatch, 7039)
// 对象事务要求快速重试时与路由版本变化共用快速判断。
STORAGE_CLIENT_STATUS(TxnFastRetry, 7101)
// 分片标记等尚不一致时要求等待后重试，不命中快速重试集合。
STORAGE_CLIENT_STATUS(TxnWaitAndRetry, 7102)
// 对象事务主动要求退出默认重试，与要求退避后再试的 TxnWaitAndRetry 分开。
STORAGE_CLIENT_STATUS(TxnPermanentError, 7103)
// 对象更新路径将缺块改为此码，避免被普通缺块的永久错误规则截断。
STORAGE_CLIENT_STATUS(UpdateChunkNotFound, 7104)  // used by blob client, not perment (ChunkNotFound is permanent)
// 缓存强删可在本地预检时直接拒绝，也可由存储端在更新时拦截预检之后发生的新访问。
STORAGE_CLIENT_STATUS(ChunkAccessTimestampMismatch, 7105)
// 存储客户端内部错误默认退出重试，元数据层也将此码列为不可重试。
STORAGE_CLIENT_STATUS(FoundBug, 7999)

/* 8xxx: client agent & fuse errors */
// 向量缓冲区或环形队列名额用尽时，对应用表现为打开文件过多。
CLIENT_AGENT_STATUS(TooManyOpenFiles, 8000)
// 聚合结果出现空洞且不允许读补零时，将此码取负写入对应向量结果。
CLIENT_AGENT_STATUS(HoleInIoOutcome, 8001)
// 启动阶段失败与启动后单次操作被禁用分开报告。
CLIENT_AGENT_STATUS(FailedToStart, 8002)
// 代理禁用该操作时返回 EOPNOTSUPP，避免误报为缓冲区权限问题。
CLIENT_AGENT_STATUS(OperationDisabled, 8003)
// 向量缓冲区未登记时访问被拒，与映射失败共用 EACCES。
CLIENT_AGENT_STATUS(IovNotRegistered, 8004)
// 打开或映射共享内存失败时保留独立编号，供系统错误转换前定位。
CLIENT_AGENT_STATUS(IovShmFail, 8006)

/*10xxx: cli errors */
// 命令参数用法错误单独登记，避免与存储客户端参数错误混为一类。
CLI_STATUS(WrongUsage, 10000)

/*11xxx: object storage errors */
// 对象服务将更新冲突与事务层的冲突分开登记，事务助手不会按事务冲突处理。
KV_SERVICE_STATUS(UpdateConflict, 11000)
// 其他操作方占用与下方租约已持有分开编号，不能据此推断租约归属。
KV_SERVICE_STATUS(OperatingByOthers, 11001)
// 找不到存储实例与对象键未命中使用不同编号。
KV_SERVICE_STATUS(StoreNotFound, 11002)
// 实例不可用并不表示实例记录缺失。
KV_SERVICE_STATUS(StoreNotAvailable, 11003)
// 实例已加载这一状态可与首次加载失败区分。
KV_SERVICE_STATUS(StoreLoaded, 11004)
// 集群标识不一致时名称带有对象服务前缀，与管理端同名错误分开。
KV_SERVICE_STATUS(ClusterIdMismatch, 11005)
// 纠删码后台操作遇到非主角色时按正常跳过记录，不作为后台故障。
KV_SERVICE_STATUS(NotPrimary, 11006)
// 表信息陈旧时与表编号不匹配分开，错误码本身不会刷新表信息。
KV_SERVICE_STATUS(TableInfoStale, 11007)
// 对象服务的旧心跳不属于管理端心跳版本处理分支。
KV_SERVICE_STATUS(HeartbeatVersionStale, 11008)
// 工作节点身份未知与没有可供选择的工作节点分别登记。
KV_SERVICE_STATUS(UnknownWorker, 11009)
// 实例租约为空时没有持有者信息可供判断。
KV_SERVICE_STATUS(StoreLeaseEmpty, 11010)
// 已有持有者时与空租约使用相反的占用状态编号。
KV_SERVICE_STATUS(StoreLeaseHeld, 11011)
// 表查找未命中时不能直接解释成表内对象不存在。
KV_SERVICE_STATUS(TableNotFound, 11012)
// 表编号与预期不符时保留独立于表名查找的诊断。
KV_SERVICE_STATUS(TableIdMismatch, 11013)
// 没有可用工作节点时与无法定位主节点分开报告。
KV_SERVICE_STATUS(NoAvailableWorker, 11014)
// 对象服务权限错误不命中元数据同名错误的系统映射。
KV_SERVICE_STATUS(NoPermission, 11015)
// 主节点不可用与当前节点自报非主是两种不同结果。
KV_SERVICE_STATUS(NoAvailableMaster, 11016)
// 实例类型不满足操作要求时与实例缺失分开。
KV_SERVICE_STATUS(StoreTypeMismatch, 11017)
// 过期写入与存储客户端版本仲裁失败属于不同类别。
KV_SERVICE_STATUS(WriteStale, 11018)
// 对象已存在不会命中元数据同名码对应的 EEXIST 分支。
KV_SERVICE_STATUS(Exists, 11019)
// 对象未命中不能直接触发 FUSE 针对元数据未命中的负缓存路径。
KV_SERVICE_STATUS(NotFound, 11020)
// 范围越界在该服务有独立编号，不属于公共参数错误。
KV_SERVICE_STATUS(OutOfRange, 11021)
// 已删除状态可与普通查找未命中分别传递。
KV_SERVICE_STATUS(Deleted, 11022)
// 服务正在停止时可与特定存储实例不可用分开诊断。
KV_SERVICE_STATUS(ServiceStopping, 11023)

// 清理本轮展开入口，下一轮包含清单时可重新定义常量或分派规则。
#undef STATUS
#undef RAW_STATUS
