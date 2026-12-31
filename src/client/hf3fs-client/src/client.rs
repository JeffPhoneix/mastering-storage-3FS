use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::types::*;

// 两类客户端共用此初值，服务端改用其他非空令牌时需用 with_auth 覆盖。
/// Default HTTP auth token matching the server-side default in Processor::Config.
pub const DEFAULT_HTTP_AUTH_TOKEN: &str = "hf3fs-default-http-token";

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

// 两类客户端共用单次调用的错误类型，管理客户端还会包装整轮失败。
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    // 通过 From 接收 reqwest 在构造请求、发送或读取响应体时返回的错误。
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    // 记录已解出结构的业务错误，也供本地构造无端点等失败原因。
    #[error("RPC error (code={code}): {error_type} - {msg}")]
    Rpc {
        // 保留 RPC 状态码，本地无地址时使用零作为占位。
        code: u16,
        // 保存服务端的可读错误名，轮换端点时不按名称筛选。
        error_type: String,
        // 携带本次失败的说明，服务端省略消息时可能为空。
        msg: String,
    },

    // 响应文本无法按目标信封和载荷类型解码时保留解析错误。
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    // 用堆指针容纳递归错误，整轮仅保留最后一次尝试的原因。
    #[error("all endpoints failed, last error: {0}")]
    AllEndpointsFailed(Box<ClientError>),
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

// 同一实例可并发查询路由与会话，各调用独立遍历地址并共享成功下标。
/// Async HTTP client for the 3FS management daemon (mgmtd).
///
/// The client holds a list of mgmtd endpoints and a cluster ID.  Each RPC
/// call starts from the last known good endpoint to minimise latency when
/// the primary mgmtd node doesn't change between calls.
pub struct MgmtdClient {
    // 复用 HTTP 客户端及其连接池，切换端点时无需重新构造。
    http: reqwest::Client,
    // 按传入顺序保存服务基址，构造后各次请求只借用这份列表。
    endpoints: Vec<String>,
    // 所有管理请求都携带这个集群标识，供服务端核对归属。
    cluster_id: String,
    // 保存不含 Bearer 前缀的令牌，空选项表示省略整个请求头。
    auth_token: Option<String>,
    // 这一原子值只提示从哪里开始尝试，并发成功可以相互覆盖。
    /// Index of the last endpoint that returned a successful (non-error) RPC
    /// response.  The next call starts from this index, avoiding unnecessary
    /// round-trips to non-primary nodes.
    last_good: AtomicUsize,
}

// 公开方法构造具体请求，地址轮换和单次收发分别由两个内部方法承担。
impl MgmtdClient {
    // 接管地址列表和集群名，空列表延迟到实际调用时报告。
    /// Create a new client.
    ///
    /// `endpoints` should look like `["http://127.0.0.1:8020"]`.
    /// `cluster_id` is the 3FS cluster identifier (e.g. `"test-cluster"`).
    pub fn new(endpoints: Vec<String>, cluster_id: String) -> Self {
        // 在实例创建时准备共享连接池，此时还没有向管理节点发请求。
        let http = reqwest::Client::builder()
            // 禁用自动代理，使请求直接使用配置的管理地址。
            .no_proxy()
            .build()
            // 初始化失败在构造阶段触发 panic，尚未进入可切换地址的调用流程。
            .expect("failed to build reqwest client");

        Self {
            http,
            endpoints,
            cluster_id,
            // 未显式覆盖时默认发送与 Processor 初始配置相同的令牌。
            auth_token: Some(DEFAULT_HTTP_AUTH_TOKEN.to_string()),
            // 首次从列表首项开始，只有解出成功载荷后才改变起点。
            last_good: AtomicUsize::new(0),
        }
    }

    // 消费并返回当前实例，允许构造后链式覆盖默认认证设置。
    /// Create a new client with an authentication token.
    ///
    /// When set, every HTTP request will include an
    /// `Authorization: Bearer <token>` header.
    pub fn with_auth(mut self, token: String) -> Self {
        // 仅空字符串关闭请求头，空白字符也会作为令牌内容保留。
        if token.is_empty() {
            // 清除默认值，避免向无需认证的端点发送默认令牌。
            self.auth_token = None;
        } else {
            // 非空令牌原样保存，发送时再补认证方案前缀。
            self.auth_token = Some(token);
        }
        // 保留已建的连接池和端点选择记录。
        self
    }

    // -- generic RPC call ---------------------------------------------------

    // 借用同一请求逐个尝试地址，成功时交出可脱离响应文本持有的结果。
    /// Perform a JSON-over-HTTP RPC call.
    ///
    /// The endpoint format is `POST http://<host>:<port>/<service>/<method>`.
    /// The request body is the JSON-serialized `req`.  The response is parsed
    /// as an [`RpcResult<Rsp>`]; if the result is an error, a
    /// [`ClientError::Rpc`] is returned.
    ///
    /// Tries endpoints starting from the last successful one, wrapping around
    /// to cover all endpoints exactly once before giving up.
    async fn call<Req: Serialize, Rsp: DeserializeOwned>(
        &self,
        service: &str,
        method: &str,
        req: &Req,
    ) -> Result<Rsp, ClientError> {
        // 固定本轮的尝试次数和环形下标的模数。
        let n = self.endpoints.len();
        // 无地址时既不能取模也没有最后一次网络错误可用。
        if n == 0 {
            // 沿用整轮失败的外层类型，让调用方统一处理无可用端点的情况。
            return Err(ClientError::AllEndpointsFailed(Box::new(
                // 用本地错误名区分配置为空与实际发出请求后的失败。
                ClientError::Rpc {
                    code: 0,
                    error_type: "NO_ENDPOINTS".to_string(),
                    msg: "no endpoints configured".to_string(),
                },
            )));
        }

        // 只读取一次起点，不依赖它发布其他数据，因此并发更新无需同步其余字段。
        let start = self.last_good.load(Ordering::Relaxed) % n;
        // 本次调用独享错误槽，并发调用不会改写彼此的失败原因。
        let mut last_err: Option<ClientError> = None;

        // 顺序等待每个地址的结果，最多访问列表中的每个位置一次。
        for offset in 0..n {
            // 到达列表末端后回绕到首项，覆盖起点前面的地址。
            let idx = (start + offset) % n;
            // 借用当前位置的基址，列表中重复的地址仍会分别尝试。
            let endpoint = &self.endpoints[idx];
            // 去掉基址末尾的斜杠，再拼接服务名与方法名供 HTTP 分派。
            let url = format!("{}/{}/{}", endpoint.trim_end_matches('/'), service, method);

            // 等待本次响应体解码完成或出错后，才决定是否发送下一次请求。
            match self.do_call::<Req, Rsp>(&url, req).await {
                // 只要外层为成功，载荷中没有新快照也算该地址可用。
                Ok(rsp) => {
                    // 原子记下成功位置，其他在途调用仍按各自已读取的起点推进。
                    self.last_good.store(idx, Ordering::Relaxed);
                    // 立即交付载荷，剩余地址不会再收到这次请求。
                    return Ok(rsp);
                }
                // 传输、解码和业务错误都会触发换址，写请求丢失应答时可能重复执行。
                Err(e) => {
                    // 用较晚的错误替换前一次原因，失败不会清除原有成功下标。
                    last_err = Some(e);
                }
            }
        }

        // 地址非空且每次成功都会提前返回，到此必已记录至少一个错误。
        Err(ClientError::AllEndpointsFailed(Box::new(last_err.unwrap())))
    }

    // 向完整 URL 发一次请求，将传输错误、解析错误和 RPC 错误交给外层处理。
    async fn do_call<Req: Serialize, Rsp: DeserializeOwned>(
        &self,
        url: &str,
        req: &Req,
    ) -> Result<Rsp, ClientError> {
        // 将借用的请求序列化到 POST 正文，构造错误会在发送时返回。
        let mut builder = self.http.post(url).json(req);
        // 只有配置了令牌才设置认证头，服务端是否要求认证由其自身配置决定。
        if let Some(token) = &self.auth_token {
            // 按 Processor 校验的格式组合认证方案与令牌。
            builder = builder.header("Authorization", format!("Bearer {token}"));
        }
        // 等待收到 HTTP 响应，这里未按状态码提前返回错误。
        let response = builder.send().await?;
        // 读完响应体才能区分业务结果与 HTTP 层返回的错误文本。
        let body = response.text().await?;
        // Processor 的 401 和未知路由的 404 都把 error 写成字符串，无法解成 RpcError，因而返回 Json 错误。
        let result: RpcResult<Rsp> = serde_json::from_str(&body)?;

        // 根据最外层标签区分成功载荷和服务端状态。
        match result {
            // 将拥有所有权的载荷移出信封，响应文本随后即可释放。
            RpcResult::Value(data) => Ok(data),
            // 将结构化错误转成客户端错误，交由调用循环决定后续尝试。
            RpcResult::Error(err) => Err(ClientError::Rpc {
                // 沿用服务端业务码，避免与 HTTP 状态码混淆。
                code: err.code,
                // 将协议的 type 字段保留为便于诊断的名称。
                error_type: err.error_type,
                // 透传服务端说明，供最终失败时显示。
                msg: err.msg,
            }),
        }
    }

    // -- public API ---------------------------------------------------------

    // 同版请求成功返回空快照，即使管理端已收到新的心跳时间或用量也不会单独下发。
    /// Fetch the full routing info snapshot.  Pass `version = 0` to get the
    /// latest version unconditionally.
    pub async fn get_routing_info(&self, version: u64) -> Result<GetRoutingInfoRsp, ClientError> {
        // 使用管理服务的路由查询方法，本请求未开启从节点应答。
        self.call(
            "Mgmtd",
            "getRoutingInfo",
            &GetRoutingInfoReq {
                // 复制实例的集群名，管理端会在读取路由前校验它。
                cluster_id: self.cluster_id.clone(),
                // 版本超前会被拒绝，传零请求全量时主节点仍可复用未超过配置时限的同版缓存。
                routing_info_version: version,
            },
        )
        // 返回可选快照，是否替换本地缓存由调用方决定。
        .await
    }

    // 按节点类型读取配置，正版本精确查找，零版本请求最新配置。
    /// Fetch the configuration for the given node type.
    /// When `version > 0`, fetches that exact version; when `version == 0`,
    /// fetches the latest version.
    pub async fn get_config(
        &self,
        node_type: NodeType,
        version: u64,
    ) -> Result<GetConfigRsp, ClientError> {
        // 交给管理端校验配置表和版本范围，客户端不缓存配置正文。
        self.call(
            "Mgmtd",
            "getConfig",
            &GetConfigReq {
                // 将配置查询限制在构造客户端时指定的集群。
                cluster_id: self.cluster_id.clone(),
                // 节点角色决定使用哪一张配置版本表。
                node_type,
                // 保留调用方版本，服务端先检查它是否超过最新版本。
                config_version: version,
                // 正值精确查找，上界内缺版时返回空配置，传零则只在最新版本大于零时取回正文。
                exact_version: version > 0,
            },
        )
        // 将可选配置交给调用方，区分未找到和整轮请求失败。
        .await
    }

    // 查询会话列表，未设置 onlyHeartbeats 时管理端逐分片读取完整会话。
    /// List all active client sessions.
    pub async fn list_client_sessions(&self) -> Result<ListClientSessionsRsp, ClientError> {
        // 请求管理节点列举会话，无需逐个联系客户端。
        self.call(
            "Mgmtd",
            "listClientSessions",
            &ListClientSessionsReq {
                // 只指定集群，未对客户端身份或类型做筛选。
                cluster_id: self.cluster_id.clone(),
            },
        )
        // 结果包含启动期标志，各分片依次读取，不能据此假定全局同一时刻。
        .await
    }

    // 提交一版配置，开启管理鉴权时还需通过服务端对请求用户的检查。
    /// Push a new configuration for the given node type.
    pub async fn set_config(
        &self,
        node_type: NodeType,
        content: String,
        desc: String,
    ) -> Result<SetConfigRsp, ClientError> {
        // 此写操作也走换址流程，应答丢失后重发可能产生另一个版本。
        self.call(
            "Mgmtd",
            "setConfig",
            &SetConfigReq {
                // 管理端先核对集群，本请求体未显式携带管理员用户信息。
                cluster_id: self.cluster_id.clone(),
                // 主节点在写锁内从该类型的最新版本推算下一版。
                node_type,
                // 配置正文随新版本写入事务，本客户端不解析或应用它。
                content,
                // 描述与正文一同保存，读取历史版本时可取回。
                desc,
            },
        )
        // 返回主节点写入并更新内存后的版本号，各节点应用进度需另查。
        .await
    }

    // 当前只注册了 /StorageSerde/enableTarget，认证通过后请求下方管理路径会得到未知路由的 404。
    /// Enable a previously disabled storage target.
    pub async fn enable_target(&self, target_id: u64) -> Result<EnableTargetRsp, ClientError> {
        // 固定向管理端发送，换址不会自动改用存储服务。
        self.call(
            "Mgmtd",
            "enableTarget",
            &EnableTargetReq {
                // 这里沿用管理请求的集群名，存储服务的 EnableTargetReq 并无此字段。
                cluster_id: self.cluster_id.clone(),
                // 传入目标编号，此处没有据此解析目标所在的存储节点。
                target_id,
            },
        )
        // 各地址若都返回上述 404，最终错误为 AllEndpointsFailed 包裹最后一次 Json 错误。
        .await
    }

    // 请求主节点禁用目标，成功应答与禁用状态持久化分属两个阶段。
    /// Disable a storage target.
    pub async fn disable_target(&self, target_id: u64) -> Result<DisableTargetRsp, ClientError> {
        // 调用管理端的禁用操作，服务端按配置检查管理员权限。
        self.call(
            "Mgmtd",
            "disableTarget",
            &DisableTargetReq {
                // 本请求只提供集群和目标，未填用户信息或操作时间戳。
                cluster_id: self.cluster_id.clone(),
                // 每次重发都由服务端重新取时，已禁用的目标也可能更新禁用时间。
                target_id,
            },
        )
        // 服务端未找到正式目标时返回错误，空成功应答不区分本次改写与沿用旧记录，也不等待持久化。
        .await
    }

    // 一次读取各节点类型的最新配置版本，供调用方决定是否再取正文。
    /// Get config versions for all node types.
    pub async fn get_config_versions(&self) -> Result<GetConfigVersionsRsp, ClientError> {
        // 由主节点从各类型的有序配置表末端提取版本。
        self.call(
            "Mgmtd",
            "getConfigVersions",
            &GetConfigVersionsReq {
                // 只传集群名，返回范围由该集群已维护的配置类型决定。
                cluster_id: self.cluster_id.clone(),
            },
        )
        // 交付按角色名索引的版本表，单个节点实际使用的版本需另查。
        .await
    }

    // 查询管理端单独维护的孤立目标集合。
    /// List orphan targets (targets not associated with any chain).
    pub async fn list_orphan_targets(&self) -> Result<ListOrphanTargetsRsp, ClientError> {
        // 使用专门的列举方法，避免从常规路由快照推断孤立目标。
        self.call(
            "Mgmtd",
            "listOrphanTargets",
            &ListOrphanTargetsReq {
                // 请求该集群的完整集合，不限定存储节点。
                cluster_id: self.cluster_id.clone(),
            },
        )
        // 将目标列表原样交回，空列表也是有效结果。
        .await
    }
}
