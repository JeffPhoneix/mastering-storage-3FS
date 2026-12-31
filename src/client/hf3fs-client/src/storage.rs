// call 返回时会释放响应正文，解码出的业务对象不能借用这段文本。
use serde::de::DeserializeOwned;
// 请求结构和手写的 JSON 值都通过序列化接口交给 HTTP 客户端。
use serde::Serialize;

// 复用管理客户端的错误类型，区分传输、响应解码和远端业务失败。
use crate::client::ClientError;
// 节点请求、响应及外层 RpcResult 共享这里导入的协议类型。
use crate::types::*;

/// Async client for calling RPCs on a specific node endpoint (e.g. storage node, GC worker).
// 调用方指定节点地址，单次 RPC 失败后本层不刷新路由、不切换副本，也不重新发起 RPC。
pub struct NodeClient {
    // 持有连接池句柄，同一池可供多个节点客户端并发借用。
    http: reqwest::Client,
    // 保存服务和方法路径之前的基础地址，每次请求再拼接具体 RPC。
    endpoint: String,
    // 仅控制 HTTP 鉴权头，元数据请求体内的用户令牌另行传入。
    auth_token: Option<String>,
}

// 构造时确定端点和认证配置，之后各异步方法只借用客户端。
impl NodeClient {
    /// Create a client with a **new** `reqwest::Client` (own connection pool).
    ///
    /// Prefer `with_shared_http` when making many concurrent requests to
    /// different endpoints — sharing a single `reqwest::Client` across all
    /// `NodeClient` instances avoids creating hundreds of connection pools and
    /// prevents the memory growth caused by keep-alive connections accumulating.
    // 为单个端点建立独立连接池，批量探测节点时可改用共享池入口。
    pub fn new(endpoint: String) -> Self {
        // 单独建池时在这里确定代理和超时策略。
        let http = reqwest::Client::builder()
            // 直接访问传入的节点地址，不经系统代理转发。
            .no_proxy()
            // 把一次请求的总超时设为五秒，包含等待读完响应体。
            .timeout(std::time::Duration::from_secs(5))
            // 在发起首个 RPC 前完成客户端初始化。
            .build()
            // 建池失败会在构造时触发 panic，调用者拿不到可重试的 ClientError。
            .expect("failed to build reqwest client");
        // 将新建连接池和目标地址一起交给返回的客户端持有。
        Self {
            http,
            endpoint,
            // 默认随请求发送服务端约定的令牌，可再由 with_auth 覆盖。
            auth_token: Some(crate::client::DEFAULT_HTTP_AUTH_TOKEN.to_string()),
        }
    }

    /// Create a client that reuses an existing `reqwest::Client`.
    ///
    /// `reqwest::Client` is internally `Arc`-wrapped, so cloning it is cheap.
    /// Use this when creating many short-lived `NodeClient` instances to fan
    /// out requests across many endpoints (e.g. polling all storage nodes).
    // 接收已有 HTTP 句柄和本次目标地址，沿用调用方设置的超时与代理策略。
    pub fn with_shared_http(http: reqwest::Client, endpoint: String) -> Self {
        // 只封装节点级配置，不为每个副本重建连接池。
        Self {
            http,
            endpoint,
            // 共用连接池的实例各自保存默认令牌，后续覆盖不会修改其他实例。
            auth_token: Some(crate::client::DEFAULT_HTTP_AUTH_TOKEN.to_string()),
        }
    }

    /// Set an authentication token. Every HTTP request will include
    /// an `Authorization: Bearer <token>` header.
    // 消费当前实例并返回配置后的实例，允许调用方在构造后串接鉴权设置。
    pub fn with_auth(mut self, token: String) -> Self {
        // 空串只关闭本层添加的 Bearer 头，不修改共享 HTTP 客户端的默认请求头。
        if token.is_empty() {
            self.auth_token = None;
        } else {
            // 非空令牌替换当前凭据，后续所有方法共用该值。
            self.auth_token = Some(token);
        }
        // 把配置完成的客户端交还调用方，可继续发起多个节点查询。
        self
    }

    // 向固定端点发送一次 JSON 请求，解开最外层 RPC 结果，方法内部的逐项错误留给上层。
    async fn call<Req: Serialize, Rsp: DeserializeOwned>(
        &self,
        // 服务名决定节点上的分发入口，例如 StorageSerde。
        service: &str,
        // 方法名是服务下的最后一段路径，须与服务端注册名一致。
        method: &str,
        // 只在构建请求时序列化借入的参数，调用方保留请求对象。
        req: &Req,
    ) -> Result<Rsp, ClientError> {
        // 把节点基础地址、服务名和方法名组成 HTTP 分发路径。
        let url = format!(
            "{}/{}/{}",
            // 去除地址末尾已有的斜线，避免服务名前出现重复分隔符。
            self.endpoint.trim_end_matches('/'),
            service,
            method
        );
        // 将参数编码进 POST 请求体，构造请求不会等待节点响应。
        let mut builder = self.http.post(url).json(req);
        // 只有实例仍持有令牌时才附加鉴权头。
        if let Some(token) = &self.auth_token {
            // 把令牌放入本次请求的 Bearer 头，避免改变共享池的默认配置。
            builder = builder.header("Authorization", format!("Bearer {token}"));
        }
        // 构造请求、发送或读取正文失败都返回 ClientError::Http，超时不能说明节点是否已执行请求。
        let response = builder.send().await?;
        // 读完响应正文后才能解码，这里没有先按 HTTP 状态码拒绝响应。
        let body = response.text().await?;
        // 按 RpcResult 解码正文，非 JSON 错误页或缺少 code 的错误对象都会返回 ClientError::Json。
        let result: RpcResult<Rsp> = serde_json::from_str(&body)?;
        // 以 RPC 外层分支决定本次调用的结果，收到 HTTP 响应本身不代表成功。
        match result {
            // 移出已解码的业务响应，返回后无需继续持有原始正文。
            RpcResult::Value(data) => Ok(data),
            // 保留远端错误信息并直接返回，由调用方决定是否换节点或重试。
            RpcResult::Error(err) => Err(ClientError::Rpc {
                // 保留数值状态码，便于上层按协议错误分类。
                code: err.code,
                // 传递服务端的可读错误类别，缺失时沿用 RpcError 解码的空串。
                error_type: err.error_type,
                // 把节点给出的诊断文本带入调用方可显示的错误。
                msg: err.msg,
            }),
        }
    }

    // Storage service methods

    /// Query disk space information from a storage node.
    // 查询当前节点各盘空间，space_infos 的下标对应节点存储路径的顺序。
    pub async fn space_info(&self) -> Result<SpaceInfoRsp, ClientError> {
        // 默认不强制刷新，服务端按固定键串行检查缓存，排队的请求可复用前一次刚刷新的快照。
        self.call("StorageSerde", "spaceInfo", &SpaceInfoReq::default())
            // 等待本节点查询结束，读盘统计失败时直接传回错误。
            .await
    }

    /// Query all targets on a storage node.
    // 获取此存储节点目标表的快照，范围限于该节点。
    pub async fn query_targets(&self) -> Result<QueryTargetsRsp, ClientError> {
        // 空请求不筛选目标，服务端复制表项并清除进程内的存储对象引用。
        self.call("StorageSerde", "queryTargets", &QueryTargetsReq::default())
            // 将目标列表或查询错误原样交给调用方。
            .await
    }

    // GC Worker methods

    /// Get per-disk GC observability snapshot (with enriched per-chain status) from a GC worker.
    /// Pass an empty `node_ids` vec to query all nodes.
    // 从 GC 工作节点获取磁盘快照及各链的处理状态，调用方无需逐盘发送请求。
    pub async fn get_disk_status(
        &self,
        // 传入存储节点编号列表，空列表让服务端保留快照中的所有节点。
        node_ids: Vec<u32>,
    ) -> Result<GetDiskStatusRsp, ClientError> {
        // 服务端持读锁复制磁盘快照，解锁后即可并发替换快照，筛选和合入链状态使用副本。
        self.call(
            "GcWorkerSerde",
            "getDiskStatus",
            // 将筛选条件移入请求，按协议字段 nodeIds 发送。
            &GetDiskStatusReq { node_ids },
        )
        // 返回的是查询时取得的状态，不等待各条链的回收任务完成。
        .await
    }

    /// Query chunk metadata from a single storage target.
    /// The chunk_id should be in the readable form "XXXXXXXX-XXXXXXXX-XXXXXXXX-XXXXXXXX".
    // 读取所选副本的目标信息和块元数据，上层可据此决定是否追加内容校验。
    pub async fn query_chunk(
        &self,
        // 这里传解析后的链 ID，服务端按链查本地目标并忽略链版本。
        chain_id: u32,
        // 块标识沿用可读的十六进制形式，调用方负责准备其文本格式。
        chunk_id: &str,
    ) -> Result<QueryChunkRsp, ClientError> {
        // 找不到目标时整个 RPC 失败，目标未挂载存储实例或块键为空时则保留 meta 内的参数错误。
        self.call(
            "StorageSerde",
            "queryChunk",
            // 请求只携带定位元数据需要的两个键，不指定块内读取范围。
            &QueryChunkReq {
                // 用链 ID 区分同一节点上的不同复制链。
                chain_id,
                // 复制借入的块号字符串，让请求结构拥有序列化所需的文本。
                chunk_id: chunk_id.to_string(),
            },
        )
        // meta 为 Some 也可能装着缺块等错误，只有 meta.value 才是可用的块元数据。
        .await
    }

    /// Query inode metadata by inode ID via the MetaSerde service.
    /// `meta_token` is the meta-service auth token (separate from the storage token).
    /// InodeId is serialised as a string in the readable JSON format.
    // 按 inode 编号批量读取元数据，服务端按输入顺序保留可空结果项。
    pub async fn batch_stat(
        &self,
        // 编号顺序决定响应 inodes 中各位置对应的文件。
        inode_ids: Vec<u64>,
        // 该令牌写入元数据用户信息，独立于节点 HTTP 请求头。
        meta_token: &str,
    ) -> Result<BatchStatRsp, ClientError> {
        // 按可读协议逐个转成十进制文本，保持原顺序和重复编号。
        let inode_id_strs: Vec<String> = inode_ids.iter().map(|id| id.to_string()).collect();
        // 这里只声明渐进条带能力，服务端会把客户端不支持的特殊节点置为空项并保留原下标。
        let req = serde_json::json!({
            "user": { "uid": 0, "gid": 0, "groups": [], "token": meta_token },
            "client": { "uuid": "00000000-0000-0000-0000-000000000000" },
            "forward": 0,
            "uuid": "00000000-0000-0000-0000-000000000000",
            "clientFeatures": crate::layout::PROGRESSIVE_STRIPE_LAYOUT,
            "inodeIds": inode_id_strs
        });
        // 加载出错可使整批失败，成功时按输入下标取 inode，空项不能单独证明编号不存在。
        self.call("MetaSerde", "batchStat", &req).await
    }

    /// Query inode metadata by file path via the MetaSerde `stat` RPC.
    /// Returns the raw StatRsp JSON (wrapped in RpcResult envelope).
    // 按路径取回解包后的 StatRsp JSON，供上层从 stat 字段选择文件布局。
    pub async fn stat_by_path(
        &self,
        // 路径原样交给元数据服务解析，本地不执行文件系统查找。
        path: &str,
        // 用户身份验证使用请求体中的元数据令牌，HTTP 层仍按实例配置鉴权。
        meta_token: &str,
    ) -> Result<serde_json::Value, ClientError> {
        // 将路径装入 PathAt，使用零标志和零 UUID，并与按编号查询一样声明渐进条带能力。
        let req = serde_json::json!({
            "user": { "uid": 0, "gid": 0, "groups": [], "token": meta_token },
            "client": { "uuid": "00000000-0000-0000-0000-000000000000" },
            "forward": 0,
            "uuid": "00000000-0000-0000-0000-000000000000",
            "clientFeatures": crate::layout::PROGRESSIVE_STRIPE_LAYOUT,
            "path": { "path": path },
            "flags": "0"
        });
        // 单项 stat 不能像批查那样隐藏特殊节点，缺少相应能力时服务端返回不支持。
        self.call("MetaSerde", "stat", &req).await
    }

    /// Query per-disk, per-chunk-size chunk engine usage statistics (method #21).
    // 查询单个节点的块引擎用量，响应按磁盘和块大小分组。
    pub async fn chunk_engine_usage(&self) -> Result<ChunkEngineUsageRsp, ClientError> {
        // 空对象表示无需筛选，服务端逐盘读取各尺寸的分配、预留及组计数。
        self.call("StorageSerde", "chunkEngineUsage", &serde_json::json!({}))
            // 等待该端点的汇总响应，跨节点合并由轮询方负责。
            .await
    }

    /// Check chunk integrity on a single storage target without transferring data.
    ///
    /// Uses `batchRead` with `BYPASS_RDMAXMIT (2) | FORCE_VERIFY_CHECKSUM (32)` so
    /// the storage node reads the chunk locally and verifies its CRC32C, returning
    /// only the length and checksum — no data bytes are sent over the network.
    ///
    /// Returns `Ok((length_read, checksum_type, checksum_value))` on success, or an
    /// error string if the storage node reported a read or checksum failure.
    // 只消费读长度和校验信息，跳过 RDMA 发送时内联块仍可能由服务端填入 allocatedBuf。
    pub async fn check_chunk(
        &self,
        // 使用副本所属的链 ID，节点地址已由调用方选定。
        chain_id: u32,
        // 传入目标上报的链版本，服务端是否忽略版本由批读配置决定。
        chain_ver: u32,
        // 块号与版本化链 ID 共同组成这一项读请求的键。
        chunk_id: &str,
        // 请求从块首读取的字节数，实际读取长度以返回项为准。
        length: u32,
    ) -> Result<(u32, String, u32), ClientError> {
        // 跳过 RDMA 回传但仍走正常读路径，命中热块缓存时可直接校验缓存内容。
        const BYPASS_RDMAXMIT: u32 = 2;
        // 要求服务端复核数据，未走分片校验或缓存填充路径时，只有实际读完整块才与整块存储值比对。
        const FORCE_VERIFY_CHECKSUM: u32 = 32;
        // 只提交一个从偏移零开始的读项，同时指定两个特性位和 CRC32C 返回类型。
        let req = serde_json::json!({
            "payloads": [{
                "offset": 0,
                "length": length,
                "key": {
                    "vChainId": {"chainId": chain_id, "chainVer": chain_ver},
                    "chunkId": chunk_id
                }
            }],
            "featureFlags": BYPASS_RDMAXMIT | FORCE_VERIFY_CHECKSUM,
            "checksumType": "CRC32C"
        });
        // 等待批读 RPC 返回，目标不可用等整批错误在解析单项前直接返回给调用方。
        let rsp: serde_json::Value = self.call("StorageSerde", "batchRead", &req).await?;
        // 服务端写回 lengthInfo 后才由 BatchReadJob::finish 通知批次完成，读失败也会发出该通知。
        let result = rsp
            // 先定位批读结果字段，缺失时沿空值路径报告协议异常。
            .get("results")
            // 仅接受数组形态，避免把其他 JSON 结构误当作读结果。
            .and_then(|r| r.as_array())
            // 请求只有一个读项，按请求顺序取首项，无需在响应中检索块号。
            .and_then(|a| a.first())
            // 字段缺失、类型不符或空数组都构造本地 RPC 错误，不能据此判定块长为零。
            .ok_or_else(|| ClientError::Rpc {
                // 本地没有远端状态码，用零表示未取得具体错误码。
                code: 0,
                // 将响应结构异常归入内部错误。
                error_type: "Internal".into(),
                // 保留方法名和缺少结果的原因，便于与块校验失败区分。
                msg: "batchRead: empty results".into(),
            })?;

        // lengthInfo is Result<u32>: {"value": N} on success or {"error": {...}} on failure.
        // 优先检查项内错误，读失败或校验不匹配都可能出现在成功的批次中。
        if let Some(err) = result.get("lengthInfo").and_then(|l| l.get("error")) {
            // 立即结束本副本的校验，避免继续把缺失长度解释成成功短读。
            return Err(ClientError::Rpc {
                // 提取无符号错误码并收窄到客户端的 16 位字段，无法取值时用零。
                code: err.get("code").and_then(|v| v.as_u64()).unwrap_or(0) as u16,
                // 从单项错误对象中还原服务端的可读类别。
                error_type: err
                    .get("type")
                    // 只接受字符串类型，错误对象不完整时仍可保留其他诊断字段。
                    .and_then(|v| v.as_str())
                    // 没有可读类别时明确标为未知。
                    .unwrap_or("Unknown")
                    .into(),
                // 将读任务报告的具体原因带回对应副本。
                msg: err
                    .get("msg")
                    // 避免把非文本的消息内容强制转换成诊断字符串。
                    .and_then(|v| v.as_str())
                    // 消息缺失或类型错误也维持失败分支。
                    .unwrap_or("unknown error")
                    .into(),
            });
        }
        // 只要首项没有 lengthInfo.error 就继续取值，既不要求读满，也不要求成功字段齐全。
        let len = result
            .get("lengthInfo")
            // 取 lengthInfo 的成功载荷，与上面的 error 分支对应。
            .and_then(|l| l.get("value"))
            // 先按 JSON 无符号整数读取，负数也会走缺省路径。
            .and_then(|v| v.as_u64())
            // 缺少有效长度时回退为零，调用方不能仅凭零值区分空读和字段缺失。
            .unwrap_or(0) as u32;
        // 以返回项中的算法名为准，避免直接把请求算法当作响应值。
        let checksum_type = result
            .get("checksum")
            // 从校验对象单独取出类型，与数值字段分别解码。
            .and_then(|c| c.get("type"))
            .and_then(|v| v.as_str())
            // 没有字符串类型名时返回 NONE，仍按成功路径交付。
            .unwrap_or("NONE")
            // 复制算法名，使返回元组的生命周期独立于本地响应对象。
            .to_string();
        // 原样取出返回范围的校验值，本层不与其他副本或预期值比较。
        let checksum_value = result
            .get("checksum")
            // 取校验对象中的数值载荷，不与 lengthInfo 的 value 混用。
            .and_then(|c| c.get("value"))
            .and_then(|v| v.as_u64())
            // 数值缺失或无法按无符号整数读取时用零，转换为调用方约定的 32 位值。
            .unwrap_or(0) as u32;
        // 返回的长度和校验值只保留低 32 位，调用方需另行判断是否覆盖了预期范围。
        Ok((len, checksum_type, checksum_value))
    }

    // Core service methods (available on all daemons)

    /// Ping a service endpoint with an echo request.
    // 对指定服务发起一次探活，只要求调用成功，不核对回显内容。
    pub async fn echo(&self, service: &str) -> Result<(), ClientError> {
        // 接受任意成功的 JSON 载荷，解包后直接丢弃。
        let _: serde_json::Value = self
            // 在当前节点上向调用方指定的服务发送固定的 ping 文本。
            .call(service, "echo", &serde_json::json!({"str": "ping"}))
            // 等待服务返回，传输、解析和 RPC 错误都传递给探活方。
            .await?;
        // 以空成功值表示本次服务调用已完成。
        Ok(())
    }
}

#[cfg(test)]
mod feature_tests {
    use super::NodeClient;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn meta_requests_advertise_progressive_layout_support() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = NodeClient::new(format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            for method in ["batchStat", "stat"] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut data = Vec::new();
                let (header_end, length) = loop {
                    let mut byte = [0];
                    socket.read_exact(&mut byte).await.unwrap();
                    data.push(byte[0]);
                    if data.ends_with(b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&data);
                        assert!(headers.starts_with(&format!("POST /MetaSerde/{method} ")));
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                let (key, value) = line.split_once(':')?;
                                key.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().unwrap())
                            })
                            .unwrap();
                        break (data.len(), length);
                    }
                };
                data.resize(header_end + length, 0);
                socket.read_exact(&mut data[header_end..]).await.unwrap();
                let body: serde_json::Value = serde_json::from_slice(&data[header_end..]).unwrap();
                assert_eq!(
                    body["clientFeatures"],
                    crate::layout::PROGRESSIVE_STRIPE_LAYOUT
                );
                let response = r#"{"value":{"inodes":[]}}"#;
                socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",response.len()).as_bytes()).await.unwrap();
            }
        });
        client.batch_stat(vec![123], "test").await.unwrap();
        client.stat_by_path("/test", "test").await.unwrap();
        server.await.unwrap();
    }
}
