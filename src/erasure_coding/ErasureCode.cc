#include "ErasureCode.h"

#include <folly/Random.h>
#include <liberasurecode/erasurecode.h>
#include <liberasurecode/erasurecode_custom.h>

#include "common/monitor/ScopedMetricsWriter.h"

namespace hf3fs::erasure_coding {

// 将项目保存的编码类型显式映射到 liberasurecode 后端，枚举数值不直接透传。
std::optional<ec_backend_id_t> getBackend(EncodingType type) {
  // 按实现库和矩阵类型同时匹配，避免恢复时选用不同的校验系数。
  switch (type) {
    case EncodingType::JERASURE_RS_CAUCHY:
      return EC_BACKEND_JERASURE_RS_CAUCHY;
    case EncodingType::JERASURE_RS_VAND:
      return EC_BACKEND_JERASURE_RS_VAND;
    // Blob 即使直接用 ISA-L 编码，降级读仍用对应的库后端重建。
    case EncodingType::ISA_L_RS_CAUCHY:
      return EC_BACKEND_ISA_L_RS_CAUCHY;
    case EncodingType::ISA_L_RS_VAND:
      return EC_BACKEND_ISA_L_RS_VAND;
    case EncodingType::LIBERASURECODE_RS_VAND:
      return EC_BACKEND_LIBERASURECODE_RS_VAND;
    default:
      // 未知类型不猜测替代算法，构造函数将保持描述符无效。
      return std::nullopt;
  }
}

// 在共享实例成员析构前归还这一批带头分片。
EncodeFragments::~EncodeFragments() {
  // 库按描述符取回 k 和 m，逐片释放后再释放两个指针数组。
  auto err = liberasurecode_encode_cleanup(ec_->desc(), encodedData_, encodedParity_);
  // 清理失败只能记录库错误，析构路径不会重试或向原编码调用返回错误。
  if (err != 0) {
    XLOGF(ERR, "liberasurecode_encode_cleanup error {}", err);
  }
}

// 将组内编号转换为不含库头的借用视图，调用者须保证 idx 在范围内。
FragmentRef EncodeFragments::getRef(uint32_t idx) {
  FragmentRef ref;
  // 先按全局编号复制元数据，后续改用校验区下标不会改变返回的片号。
  ref.meta = meta_[idx];
  // 前 k 个编号可以直接索引数据片数组。
  if (idx < ref.meta.encodingArgs.dataFragments) {
    // 起点跳过固定头，终点仍从片头按总长度计算，以便与原数据逐字节比较。
    ref.data = std::span<uint8_t>((uint8_t *)encodedData_[idx] + sizeof(fragment_header_t),
                                  (uint8_t *)encodedData_[idx] + fragmentLen_);
  } else {
    // 校验数组从零计数，需扣除排在前面的 k 个数据片。
    idx -= ref.meta.encodingArgs.dataFragments;
    // 只暴露需复制到校验缓冲区的载荷，保留原指针给库释放。
    ref.data = std::span<uint8_t>((uint8_t *)encodedParity_[idx] + sizeof(fragment_header_t),
                                  (uint8_t *)encodedParity_[idx] + fragmentLen_);
  }
  // 返回值不持有数组，Blob 编码方在编码结果存活期间完成比较或复制。
  return ref;
}

// 重建接口已输出裸字节，读取时无需再扣除分片头。
FragmentRef ReconstructFragment::getRef() {
  FragmentRef ref;
  // finishRead 只复制请求覆盖的字节，修复时的对象校验则取整片计算校验和。
  ref.data = std::span<uint8_t>(data_.get(), dataLen_);
  // 附上恢复结果的编号、长度和编码参数。
  ref.meta = meta_;
  // 视图随结果对象释放而失去有效的数据来源。
  return ref;
}

// 按编码参数建立库实例，工厂在构造结束后检查描述符是否可用。
ErasureCode::ErasureCode(const EncodingArgs &args)
    // 保留参数副本供分片元数据和补读规划使用。
    : args_(args),
      // 两项耗时指标共用当前实例地址作为标签。
      latencyTagSet_({{monitor::TagKey::kInstance, fmt::to_string(fmt::ptr(this))}}),
      // 将编码耗时与本实例关联，供 encode 的作用域计时器写入。
      encodeLatency_("erasure_code.encode_latency", latencyTagSet_),
      // 为重建单独计时，避免与生成全部校验片的耗时混合。
      reconstructLatency_("erausre_code.reconstruct_latency", latencyTagSet_) {
  // 先确定库能识别的后端标识，再准备该实例的布局。
  auto backend = getBackend(args.encodingType);
  // 仅在映射存在时调用库创建函数，类型可识别仍不保证后端可用。
  if (backend) {
    // 将项目参数转成库创建接口要求的布局描述。
    ec_args internalArgs;
    // 数据片数决定库对原始字节的切分方式。
    internalArgs.k = args.dataFragments;
    // 校验片数决定编码时分配的冗余片数量。
    internalArgs.m = args.parityFragments;
    // 传入以位为单位的编码字宽。
    internalArgs.w = args.wordSize;
    // 库参数 hd 在此沿用校验片数，没有单独的配置来源。
    internalArgs.hd = args.parityFragments;
    // 不启用库内分片校验，Blob 编码方另对裸载荷计算校验和。
    internalArgs.ct = CHKSUM_NONE;
    // 字宽不能换算为整字节时触发致命日志，此分支不会返回普通创建错误。
    XLOGF_IF(FATAL, internalArgs.w % 8 != 0, "ec word size should be multiple of 8, {}", internalArgs.w);
    // 保存库的返回值，后续操作和清理都依靠同一描述符定位实例。
    desc_ = liberasurecode_instance_create(*backend, &internalArgs);
    // 负值在此记录具体错误，工厂还会拒绝零值。
    if (desc_ < 0) {
      XLOGF(ERR, "liberasurecode_instance_create error {}, args {}", desc_, args);
    }
  // 未知算法只记录错误，保留初始负值供工厂识别。
  } else {
    XLOGF(ERR, "Not implemented backend {}", int(args.encodingType));
  }
}

// 共享引用耗尽后销毁库注册的实例。
ErasureCode::~ErasureCode() {
  // 未取得正描述符时没有可交给库回收的实例。
  if (desc_ <= 0) {
    // 跳过销毁，也覆盖工厂拒绝创建结果后的析构。
    return;
  }
  // 从库中移除描述符并释放对应后端资源。
  auto err = liberasurecode_instance_destroy(desc_);
  // 销毁失败只记日志，当前对象不会再次尝试释放。
  if (err != 0) {
    XLOGF(ERR, "liberasurecode_instance_destroy error {}", err);
  }
}

// 同步编码调用方提供的原始字节，成功后将两组库缓冲区交给结果对象。
Result<std::unique_ptr<IEncodeFragments>> ErasureCode::encode(std::span<uint8_t> data) {
  // 作用域退出时记录本次耗时，包括库返回错误的路径。
  monitor::ScopedLatencyWriter encodeLatency(encodeLatency_);
  // 接收库分配的 k 个带头数据片地址。
  char **encodedData = nullptr;
  // 校验片单独返回，清理时要与同次编码的数据片配对。
  char **encodedParity = nullptr;
  // 由库回填单片总字节数，供取视图时确定载荷边界。
  uint64_t fragmentLen = 0;
  // Blob 只传原文的有效字节，库自行补齐，调用方另用已补零的数据区比对结果。
  auto ret = liberasurecode_encode(desc_, (char *)data.data(), data.size(), &encodedData, &encodedParity, &fragmentLen);
  // 仅返回零时才读取分片头并接管分配结果。
  if (ret == 0) {
    // 按全局片号排列元数据，使 getRef 能在选择数组前直接索引。
    std::vector<FragmentMeta> meta;
    // 先收集全部数据片，令向量前 k 项与数据数组下标对应。
    for (uint32_t i = 0; i < args_.dataFragments; i++) {
      FragmentMeta m;
      // 用库的元数据结构接收当前数据片头的解析结果。
      fragment_metadata_t metaInternal;
      // TODO: error handling
      // 这里未检查提取状态，后续赋值依赖库生成的片头可解析。
      liberasurecode_get_fragment_metadata(encodedData[i], &metaInternal);
      // 保留头中记录的组内编号，供重建时选取对应矩阵行。
      m.idx = metaInternal.idx;
      // 记录头中载荷大小，区别于包含头部的 fragmentLen。
      m.size = metaInternal.size;
      // 补上本实例的布局，取片时需要其中的数据片数。
      m.encodingArgs = args_;
      // 按数据数组顺序追加，保持编号与查询位置一致。
      meta.push_back(m);
    }
    // 接着遍历 m 个校验片，元数据在向量中从位置 k 开始。
    for (uint32_t i = 0; i < args_.parityFragments; i++) {
      FragmentMeta m;
      // 校验片也从各自的库头提取编号与长度。
      fragment_metadata_t metaInternal;
      // TODO: error handling
      // 校验片头的解析返回值同样被忽略，失败时仍会读取下方字段。
      liberasurecode_get_fragment_metadata(encodedParity[i], &metaInternal);
      // 使用片头的全局编号，避免把校验数组的局部下标当成数据片号。
      m.idx = metaInternal.idx;
      // 保留校验载荷的字节长度。
      m.size = metaInternal.size;
      // 校验片和数据片共享同一编码布局。
      m.encodingArgs = args_;
      // 第 i 个校验片与全局位置 k+i 对应。
      meta.push_back(m);
    }
    // 交出缓冲区时同时保留实例引用，保证结果析构能查回清理所需的布局。
    return std::make_unique<EncodeFragments>(shared_from_this(), encodedData, encodedParity, fragmentLen, meta);
  } else {
    // 库编码失败时不构造结果，保留原始返回码供上层定位错误。
    return makeError(StorageClientCode::kErasureCodeError, fmt::format("liberasurecode_encode error {}", ret));
  }
}

// 按相同片内范围的多个输入恢复 index 指定的缺失片段。
Result<std::unique_ptr<IReconstructFragment>> ErasureCode::reconstruct(uint32_t index,
                                                                       std::span<FragmentRef> availableFragments) {
  // 后续用首片确定统一长度，空集合必须在访问首元素前拒绝。
  if (availableFragments.empty()) {
    // 直接返回纠删码错误，不分配输出也不调用后端。
    return makeError(StorageClientCode::kErasureCodeError, "no available fragments");
  }
  // 从准备外部元数据开始计时，直到成功移交输出或返回错误。
  monitor::ScopedLatencyWriter reconstructLatency(reconstructLatency_);
  // 外部接口分开接收裸字节和元数据，每个输入各占一个槽位。
  std::vector<fragment_external_metadata_t> metas(availableFragments.size());
  // 指针表仅借用读取缓冲区，调用方需维持其有效性直到同步调用结束。
  std::vector<char *> dataPtrs(availableFragments.size());
  // 按同一个下标填充两张表，保证编号不会与其他片的地址错配。
  for (uint32_t i = 0; i < availableFragments.size(); i++) {
    // 只取视图的实际字节数和来源片号，不用 meta.size，也不逐片核对编码参数。
    metas[i].size = availableFragments[i].data.size();
    // 用组内编号标识来源，输入排列顺序不代表矩阵行号。
    metas[i].idx = availableFragments[i].meta.idx;
    // 传递区间起点，外部接口无需在前面附加库头。
    dataPtrs[i] = (char *)availableFragments[i].data.data();
  }

  // 按首片大小分配独立输出，调用方负责提供等长且偏移一致的输入。
  std::unique_ptr<uint8_t[]> outData(new uint8_t[availableFragments[0].data.size()]);
  // 只有实际重建才会填写 outMeta，若把目标也作为源片传入，库可直接复制成功而留下未初始化的字段。
  fragment_external_metadata_t outMeta;
  // 库按片号归位，越界编号会报错，重复编号只保留最后一个地址，空槽超过 m 个就无法重建。
  auto ret = liberasurecode_reconstruct_fragment_external(desc_,
                                                          dataPtrs.data(),
                                                          metas.data(),
                                                          // 传递本次实际收集到的片段数，库据此遍历两张并行表。
                                                          availableFragments.size(),
                                                          // 以单片区间长度限定复制到输出数组的字节数。
                                                          availableFragments[0].data.size(),
                                                          // 目标采用全局编号，调用方应只传入需要恢复的缺片。
                                                          index,
                                                          (char *)outData.get(),
                                                          &outMeta);
  // 库返回零才向读取方发布恢复数组。
  if (ret == 0) {
    FragmentMeta m;
    // 从后端回填结果取得恢复片号。
    m.idx = outMeta.idx;
    // 保存库计算的块长，返回视图仍按传入的区间长度构造。
    m.size = outMeta.size;
    // 恢复结果继承执行本次运算的实例布局。
    m.encodingArgs = args_;
    // 转移数组所有权，调用者可在输入视图释放后继续使用结果。
    return std::make_unique<ReconstructFragment>(std::move(outData), availableFragments[0].data.size(), m);
  } else {
    // 本层释放输出并返回错误，不换片重试，Blob 的 finishRead 遇到此错误会记录致命日志。
    return makeError(StorageClientCode::kErasureCodeError,
                     fmt::format("liberasurecode_reconstruct_fragment_external error {}", ret));
  }
}

// 为 Blob 降级读选出 k 个源片编号，复用正常读取已经需要的可用片。
Result<std::vector<uint32_t>> ErasureCode::fragmentsNeeded(const std::set<uint32_t> &fragmentsToReconstruct,
                                                           const std::set<uint32_t> &fragmentsToInclude,
                                                           const std::set<uint32_t> &fragmentsToExclude) {
  // 编号空间覆盖所有数据片和校验片。
  int n = args_.dataFragments + args_.parityFragments;

  // 单独收集可用于补足差额的候选，避免再次抽中优先片。
  std::vector<uint32_t> remainFragments;
  // 按整组片数预留候选容量，实际数量取决于路由可用性。
  remainFragments.reserve(n);
  // 逐一检查组内合法编号，候选中的每个编号最多出现一次。
  for (int i = 0; i < n; i++) {
    // 同时排除待恢复目标、已经优先选中的输入及不可用链对应的片。
    if (!fragmentsToReconstruct.contains(i) && !fragmentsToInclude.contains(i) && !fragmentsToExclude.contains(i)) {
      // 只把三组之外的编号交给后续随机采样。
      remainFragments.push_back(i);
    }
  }

  // 优先片直接计入可用数，Blob 选源时须先排除故障片，否则这里可能高估可用数。
  if (remainFragments.size() + fragmentsToInclude.size() < args_.dataFragments) {
    // 返回选片失败，Blob 的范围规划函数将其转换为 kNotAvailable。
    return makeError(StorageClientCode::kErasureCodeError, "No enough fragments");
  }

  // 返回列表只描述要读哪些片，读取区间由上层另行合并。
  std::vector<uint32_t> fragmentsNeeded;
  // 正常恢复只取 k 个源片，额外候选不增加本次补读数量。
  fragmentsNeeded.reserve(args_.dataFragments);
  // 按集合顺序优先取正常读取已需要的编号，不再用排除集合过滤它们。
  for (auto fragment : fragmentsToInclude) {
    // 先占用一个恢复输入位置，随后只为余下位置抽样。
    fragmentsNeeded.push_back(fragment);
    // 优先集合本身已够恢复时无需再选择其他链。
    if (args_.dataFragments == fragmentsNeeded.size()) {
      // 即使优先集合更大，也只返回前 k 个编号。
      return fragmentsNeeded;
    }
  }

  // 从剩余候选中无放回抽样，避免同一编号重复计入恢复输入。
  std::sample(remainFragments.begin(),
              remainFragments.end(),
              std::back_inserter(fragmentsNeeded),
              // 扣除已选数量，只补齐到 k 个片。
              args_.dataFragments - fragmentsNeeded.size(),
              // 使用线程局部随机源，同一缺片在不同调用中可选到不同补读链。
              folly::ThreadLocalPRNG());
  // 上层为每个返回编号安排相同的对齐重建区间。
  return fragmentsNeeded;
}

// 查询后端单片最小对齐粒度，供 Blob 工厂与实例一起缓存。
Result<int> ErasureCode::getAlignSize() {
  // 用一字节输入探测最小非空对齐总长，库按 k 乘元素字节数向上取整。
  auto ret = liberasurecode_get_aligned_data_size(desc_, 1);
  // 负返回值是库错误，不能用于后续区间运算。
  if (ret < 0) {
    // 保留库错误码，调用方不会将失败的对齐查询写入线程缓存。
    return makeError(StorageClientCode::kErasureCodeError,
                     fmt::format("liberasurecode_get_aligned_data_size error {}", ret));
  }
  // 除以 k 得到单片对齐字节数，BlobMeta::getErasureCode 对非一字节的结果记致命日志。
  return ret / args_.dataFragments;
}

}  // namespace hf3fs::erasure_coding