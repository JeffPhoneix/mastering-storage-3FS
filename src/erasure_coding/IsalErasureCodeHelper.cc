#include "IsalErasureCodeHelper.h"

#include <cstring>
#include <folly/Synchronized.h>
#include <folly/container/F14Map.h>
#include <isa-l/erasure_code.h>

namespace hf3fs::erasure_coding {

namespace {

// 缓存按生成矩阵所需的三项参数区分实例，不包含请求缓冲区或分片内容。
struct CacheKey {
  // 同样的分片数量可以使用不同算法，不能共用校验系数。
  EncodingType type;
  // 数据片数决定矩阵列数。
  uint32_t k;
  // 校验片数决定预计算表覆盖的输出行数。
  uint32_t m;
  // 仅算法和两个片数完全相同才复用已有矩阵与表。
  bool operator==(const CacheKey &o) const { return type == o.type && k == o.k && m == o.m; }
};

// 为进程内的 ISA-L 实例表计算组合键的哈希值。
struct CacheKeyHash {
  // 逐项散列判等所用的三个字段。
  size_t operator()(const CacheKey &key) const {
    // 错开两种片数的散列位再异或，碰撞时由 CacheKey 判等区分。
    return std::hash<int>()(static_cast<int>(key.type)) ^ (std::hash<uint32_t>()(key.k) << 8) ^
           (std::hash<uint32_t>()(key.m) << 16);
  }
};

// 各调用通过同一入口取得带读写锁的共享缓存。
auto &instanceCache() {
  // 静态表持有实例的强引用，调用者释放自己的指针后仍可命中。
  static folly::Synchronized<folly::F14FastMap<CacheKey, std::shared_ptr<IsalErasureCodeHelper>, CacheKeyHash>> cache;
  // 返回同步容器本身，由查找和插入路径分别选择锁模式。
  return cache;
}

}  // namespace

// 先保存已检查的布局尺寸，矩阵和表由后续 init 建立。
IsalErasureCodeHelper::IsalErasureCodeHelper(EncodingType type, uint32_t k, uint32_t m)
    // 记录生成矩阵时要选择的算法分支。
    : type_(type),
      // 保留输入片数供计算行宽和片内偏移。
      k_(k),
      // 保留输出片数供生成校验行和划分校验区。
      m_(m) {}

// 将创建结果移入新对象，避免复制两块预计算数组。
IsalErasureCodeHelper::IsalErasureCodeHelper(IsalErasureCodeHelper &&other) noexcept
    // 算法与布局必须随生成矩阵一起迁移。
    : type_(other.type_),
      // 新对象按原列数解释每一行系数。
      k_(other.k_),
      // 校验表的输出行数沿用原布局。
      m_(other.m_),
      // 移动后源对象仍保留片数，但不再持有重建所需的生成矩阵。
      encodeMatrix_(std::move(other.encodeMatrix_)),
      // 编码表随矩阵移交，两者必须使用同一组校验系数。
      encodeTables_(std::move(other.encodeTables_)) {}

// 将现有对象替换为另一组完整的编码参数和预计算结果。
IsalErasureCodeHelper &IsalErasureCodeHelper::operator=(IsalErasureCodeHelper &&other) noexcept {
  // 自身赋值时保持现有数组和参数不变。
  if (this != &other) {
    // 使算法标识与即将接管的矩阵一致。
    type_ = other.type_;
    // 更新访问新矩阵时使用的行跨度。
    k_ = other.k_;
    // 后续编码按新表的校验行数写输出。
    m_ = other.m_;
    // 释放旧矩阵并接管源对象的矩阵存储。
    encodeMatrix_ = std::move(other.encodeMatrix_);
    // 替换与旧矩阵配套的表，避免继续使用旧系数。
    encodeTables_ = std::move(other.encodeTables_);
  }
  // 返回接管后可用的目标对象引用。
  return *this;
}

// 在实例对外可见前生成完整矩阵并展开校验行的乘法表。
Result<Void> IsalErasureCodeHelper::init() {
  // 每个数据片和校验片各占生成矩阵的一行。
  int total = k_ + m_;

  // 按每行 k 个单字节系数分配，后续恢复可按片号直接索引。
  encodeMatrix_ = std::make_unique<unsigned char[]>(total * k_);

  // 按编码类型确定校验行的系数，重建时复用这里生成的同一矩阵。
  switch (type_) {
    // 范德蒙德型布局采用 ISA-L 的 RS 生成函数。
    case EncodingType::ISA_L_RS_VAND:
      // 以总片数为行数、数据片数为列数写入系统形式的矩阵。
      gf_gen_rs_matrix(encodeMatrix_.get(), total, k_);
      break;
    // 柯西布局使用不同的校验系数。
    case EncodingType::ISA_L_RS_CAUCHY:
      // 生成前 k 行为单位阵、其余行为柯西系数的矩阵。
      gf_gen_cauchy1_matrix(encodeMatrix_.get(), total, k_);
      break;
    default:
      // 不支持的算法返回参数错误，局部实例销毁时回收已分配的矩阵。
      return makeError(StatusCode::kInvalidArg,
                       fmt::format("IsalErasureCodeHelper: unsupported encoding type {}", static_cast<int>(type_)));
  }

  // 每个校验行有 k 个系数，ISA-L 为每个系数展开 32 字节查找表。
  encodeTables_ = std::make_unique<unsigned char[]>(k_ * m_ * 32);
  // 越过前 k 个数据行组成的单位阵，只预计算 m 个校验输出需要的系数。
  ec_init_tables(k_, m_, &encodeMatrix_[k_ * k_], encodeTables_.get());

  // 两块存储都已就绪，实例可交给编码或重建调用方。
  return Void{};
}

// 先限制分片数量，再构造带完整预计算表的独立实例。
Result<IsalErasureCodeHelper> IsalErasureCodeHelper::create(EncodingType type, uint32_t k, uint32_t m) {
  // 无数据片既无法均分输入，也没有可供编码的源行。
  if (k == 0) {
    // 在任何涉及除以 k 的计算前拒绝零值。
    return makeError(StatusCode::kInvalidArg, "k must be > 0");
  }
  // 该接口要求至少生成一个冗余片。
  if (m == 0) {
    // 没有校验输出时不创建空表实例。
    return makeError(StatusCode::kInvalidArg, "m must be > 0");
  }
  // 先拓宽再求和，避免溢出绕过本实现固定的 256 个片位上限。
  if (static_cast<uint64_t>(k) + m > 256) {
    // 重建时用全局片号索引 available[256]，因此上限约束的是两类片数之和。
    return makeError(StatusCode::kInvalidArg, fmt::format("k + m must be <= 256, got {}", k + m));
  }

  // 尺寸通过检查后才建立保存布局的局部对象。
  IsalErasureCodeHelper helper(type, k, m);
  // 初始化失败直接传回错误，不能将只有尺寸的对象交给缓存。
  RETURN_ON_ERROR(helper.init());
  // 返回持有矩阵和编码表的实例，数组所有权随结果移动。
  return helper;
}

// 按布局复用预计算结果，允许并发未命中者各自在锁外构造候选实例。
Result<std::shared_ptr<IsalErasureCodeHelper>> IsalErasureCodeHelper::getOrCreate(EncodingType type,
                                                                                  uint32_t k,
                                                                                  uint32_t m) {
  // 预热和实际读写使用同一组键，缓存只共享预计算结果。
  CacheKey key{type, k, m};

  // Fast path: check if already cached.
  {
    // 共享读锁保护查找与引用复制，避免与写入扩容并发访问容器。
    auto locked = instanceCache().rlock();
    // 在读锁有效期内定位对应布局的缓存项。
    auto it = locked->find(key);
    // 命中时无需重新分配矩阵，也无需获取独占锁。
    if (it != locked->end()) {
      // 在解锁前复制共享指针，后续计算不持有缓存锁。
      return it->second;
    }
  }

  // Slow path: create and cache.
  // 读锁已释放，预计算期间其他线程仍可命中缓存或发布同键实例。
  auto result = create(type, k, m);
  // 创建失败直接返回，缓存中不留下失败占位，下一次仍可尝试。
  RETURN_ON_ERROR(result);

  // 在加写锁前把矩阵和表移入候选共享对象，缩短独占时间。
  auto ptr = std::make_shared<IsalErasureCodeHelper>(std::move(*result));
  // 独占锁将同键竞争者的插入串行化，也阻止读者看到容器调整过程。
  auto locked = instanceCache().wlock();
  // 插入时再次按键判重，另一线程先发布时保留其已有实例。
  auto [it, inserted] = locked->emplace(key, ptr);
  // 始终返回表内的指针，未被采用的候选在解锁后随局部引用释放。
  return it->second;
}

// 接受 Blob 和 KV Cache 共用的参数结构，转交给三元键缓存。
Result<std::shared_ptr<IsalErasureCodeHelper>> IsalErasureCodeHelper::getOrCreate(const EncodingArgs &args) {
  // 直接调用 ISA-L 使用字节系数，此处不读取或校验 wordSize。
  return getOrCreate(args.encodingType, args.dataFragments, args.parityFragments);
}

// 把连续区拆成等长的分片指针，必要时原地补零后生成连续校验区。
Result<Void> IsalErasureCodeHelper::encode(uint8_t *data, uint64_t dataLength, uint8_t *parityOut) {
  // 连续区接口要求输入非空，与允许空片的指针数组接口不同。
  if (dataLength == 0) {
    // 长度为零时直接报错，不访问任一缓冲区。
    return makeError(StatusCode::kInvalidArg, "dataLength must be > 0");
  }
  // 数据区既是编码输入，也可能是补零的写入目标。
  if (!data) {
    // 没有数据地址时不能构造各片起点。
    return makeError(StatusCode::kInvalidArg, "data is nullptr");
  }
  // 校验输出由调用者预分配，接口不会代为申请。
  if (!parityOut) {
    // 先拒绝空输出，再修改输入尾部，避免此类失败留下补零副作用。
    return makeError(StatusCode::kInvalidArg, "parityOut is nullptr");
  }

  // 按有效字节数向上均分，得到所有数据片和校验片共用的长度。
  uint32_t blkSize = calcBlockSize(dataLength, k_);

  // Zero-pad the last data fragment if needed.
  // 以宽整数计算补齐后的数据区总字节数，调用方须为它留足空间。
  uint64_t totalDataRegion = static_cast<uint64_t>(blkSize) * k_;
  // 补零可能跨片，例如 5 字节分成 4 片时，每片 2 字节，末尾 3 字节横跨后两片。
  if (totalDataRegion > dataLength) {
    // 仅清零有效数据之后的空位，避免旧缓冲区内容参与校验。
    std::memset(data + dataLength, 0, totalDataRegion - dataLength);
  }

  // Build data pointers — point directly into the input buffer.
  // 只在栈上保存各数据片地址，原始字节仍位于调用者的连续区。
  const uint8_t *dataPtrs[256];
  // 按数据片编号依次切出 k 个等长区间。
  for (uint32_t i = 0; i < k_; i++) {
    // 以单片字节数为步长定位第 i 片的首字节。
    dataPtrs[i] = data + i * blkSize;
  }

  // Build parity pointers — point directly into the output buffer.
  // 另备校验地址表，将 m 个结果落在调用方指定的区域。
  uint8_t *parityPtrs[256];
  // 按校验行顺序设置输出位置，不与数据片编号混用。
  for (uint32_t i = 0; i < m_; i++) {
    // 校验区从第零个校验块开始，对应全局片号 k+i。
    parityPtrs[i] = parityOut + i * blkSize;
  }

  // 同步转交指针数组重载，返回时栈上地址表即可失效。
  return encode(blkSize, dataPtrs, parityPtrs);
}

// 对已经补齐的分散输入直接计算校验，Blob 与 KV Cache 共用这条路径。
Result<Void> IsalErasureCodeHelper::encode(uint32_t blockSize,
                                           const uint8_t *const *dataPtrs,
                                           uint8_t *const *parityPtrs) {
  // 指针数组接口允许空片，零长度时无需检查或解引用任何指针。
  if (blockSize == 0) {
    // empty fragments have empty parity: nothing to encode
    // 空片没有待写字节，直接向上层报告成功。
    return Void{};
  }
  // 非空片必须同时提供两张地址表，各元素及容量仍由调用方保证。
  if (!dataPtrs || !parityPtrs) {
    // 缺少任一表时在调用 ISA-L 前返回参数错误。
    return makeError(StatusCode::kInvalidArg, "fragment pointers are nullptr");
  }

  // ISA-L only reads the data fragments; its API is not const-qualified.
  // encodeFragments 已把原文尾部补零，校验片和随后计算的逐片校验和都覆盖这些填充字节。
  ec_encode_data(blockSize,
                 k_,
                 m_,
                 // 复用初始化时展开的校验行，无需按请求重新生成系数。
                 encodeTables_.get(),
                 // 适配库的可写指针签名，数据区在此仅作输入。
                 const_cast<unsigned char **>(dataPtrs),
                 // 输出地址逐项对应校验行，片与片之间无需连续。
                 const_cast<unsigned char **>(parityPtrs));

  // 返回成功仅表示内存中的校验字节已生成，后续写片由客户端负责。
  return Void{};
}

// KV Cache 的 selectAndDecodeFragments 固定一组源片，逐次调用这里补回一个缺失的数据片。
Result<Void> IsalErasureCodeHelper::reconstruct(uint32_t targetIdx,
                                                const uint8_t *const *fragmentPtrs,
                                                const uint32_t *fragmentIndices,
                                                uint32_t numFragments,
                                                uint32_t blockSize,
                                                uint8_t *outputBuffer) {
  // 目标和来源共用从零到 k+m−1 的全局编号空间。
  uint32_t total = k_ + m_;

  // 目标必须能索引生成矩阵和可用片地址表。
  if (targetIdx >= total) {
    // 越界目标直接报错，不尝试写输出区。
    return makeError(StatusCode::kInvalidArg, fmt::format("targetIdx {} >= total {}", targetIdx, total));
  }
  // 先检查输入条目总数，即使其中含目标片也必须通过此门槛。
  if (numFragments < k_) {
    // 少于 k 项时在遍历地址表前返回参数错误。
    return makeError(StatusCode::kInvalidArg, fmt::format("need at least {} fragments, got {}", k_, numFragments));
  }
  // 复制已有片和计算缺片都需要调用方提供输出地址。
  if (!outputBuffer) {
    // 缺少输出缓冲区时不读取任何来源片。
    return makeError(StatusCode::kInvalidArg, "outputBuffer is nullptr");
  }

  // Select the first k fragments, sorted by index for consistency.
  // Build a mapping: which indices are available and their data pointers.
  // 以全局片号为槽位，空指针表示该编号当前没有可读数据。
  const uint8_t *available[256] = {};
  // 逐项配对编号与地址，调用者须提供至少 numFragments 项的两张表。
  for (uint32_t i = 0; i < numFragments; i++) {
    // 忽略超出当前布局的来源编号，不让它们占用恢复名额。
    if (fragmentIndices[i] < total) {
      // 相同编号以后一次指针为准，重复项不会贡献多个独立输入。
      available[fragmentIndices[i]] = fragmentPtrs[i];
    }
  }

  // If the target is already available, just copy it.
  // KV Cache 跳过已选数据片，只有调用者把目标也列作有效输入时才会走复制分支。
  if (available[targetIdx]) {
    // 按单片长度复制到调用方提供的独立输出区，省去矩阵求逆。
    std::memcpy(outputBuffer, available[targetIdx], blockSize);
    // 目标已写入，此路径无需再检查其他片是否足以解码。
    return Void{};
  }

  // Select first k available fragments (in index order).
  // 保留所选源片的全局编号，用来从生成矩阵中抽取行。
  uint32_t selectedIndices[256];
  // 相同位置保存对应的源地址，乘法时必须与矩阵行顺序一致。
  const unsigned char *selectedPtrs[256];
  // 仅统计实际选中的不同非空片，不沿用原始输入条目数。
  uint32_t numSelected = 0;
  // 从低编号开始选满 k 个即停，因此优先选数据片，再用校验片补足。
  for (uint32_t i = 0; i < total && numSelected < k_; i++) {
    // 空槽既可能是缺片，也可能是调用方给出的空地址。
    if (available[i]) {
      // 记录该输入所对应的矩阵行号。
      selectedIndices[numSelected] = i;
      // 按同一选择位置登记字节来源，后续不再重排。
      selectedPtrs[numSelected] = available[i];
      // 编号和地址均已保存后才推进下一个槽位。
      numSelected++;
    }
  }

  // 越界编号、重复编号或空指针都可能导致有效片不足 k 个。
  if (numSelected < k_) {
    // 无法组成方阵时报告实际可用数，尚未改写目标缓冲区。
    return makeError(StatusCode::kInvalidArg,
                     fmt::format("not enough unique fragments: {} available, need {}", numSelected, k_));
  }

  // Build decode matrix from selected fragments.
  // 在本次调用内分配方阵副本，求逆时不会改写并发调用共享的生成矩阵。
  auto decodeMatrix = std::make_unique<unsigned char[]>(k_ * k_);
  // 依照输入指针的顺序逐行建立从原始数据到所选片的变换。
  for (uint32_t i = 0; i < k_; i++) {
    // 用全局片号定位生成矩阵中的原行，不能直接使用选择顺序。
    uint32_t srcIdx = selectedIndices[i];
    // 每行复制 k 个字节系数，同时支持数据行和校验行。
    std::memcpy(&decodeMatrix[i * k_], &encodeMatrix_[srcIdx * k_], k_);
  }

  // Invert the decode matrix.
  // 单独存放逆矩阵，其每一行给出一个数据片相对所选输入的系数。
  auto invertMatrix = std::make_unique<unsigned char[]>(k_ * k_);
  // 在有限域上求逆，若所选行线性相关便无法由它们唯一恢复数据。
  if (gf_invert_matrix(decodeMatrix.get(), invertMatrix.get(), k_) < 0) {
    // 求逆失败时尚未写入本片，也不换片重试，selectAndDecodeFragments 将错误转为 kServerError。
    return makeError(StatusCode::kInvalidArg, "failed to invert decode matrix");
  }

  // Compute the recovery row for the target fragment.
  // 只计算目标片所需的 k 个系数，无需生成其他缺片的输出。
  unsigned char recoverRow[256];
  // 前 k 个目标直接对应原始数据向量中的一个分量。
  if (targetIdx < k_) {
    // Reconstructing a data fragment — use the corresponding row of the inverse.
    // 取逆矩阵的目标行即可将所选输入组合成该数据片。
    std::memcpy(recoverRow, &invertMatrix[targetIdx * k_], k_);
  // 校验片还需应用自身的编码行，将两次线性变换合并为一次。
  } else {
    // Reconstructing a parity fragment — multiply encode matrix row by inverse.
    // 逐列求出每个已选输入对目标校验片的贡献系数。
    for (uint32_t j = 0; j < k_; j++) {
      // 每列独立累加，从有限域加法的零元开始。
      recoverRow[j] = 0;
      // 遍历全部原始数据分量，合并其恢复系数和目标校验系数。
      for (uint32_t l = 0; l < k_; l++) {
        // 在有限域内做乘法并用异或求和，得到生成矩阵目标行与逆矩阵该列的内积。
        recoverRow[j] ^= gf_mul(encodeMatrix_[targetIdx * k_ + l], invertMatrix[l * k_ + j]);
      }
    }
  }

  // Init tables and reconstruct directly into outputBuffer.
  // 为本次选片组合保留单行临时表，不能套用面向原始数据的共享编码表。
  unsigned char gTbls[256 * 32];
  // 将恢复行展开为 k 个输入到一个目标输出的查找表。
  ec_init_tables(k_, 1, recoverRow, gTbls);

  // 用局部指针的地址向库提供只有一项的输出数组。
  unsigned char *outPtr = outputBuffer;
  // 按建矩阵时的输入顺序运算，将 blockSize 字节直接写入目标片位置。
  ec_encode_data(blockSize, k_, 1, gTbls, const_cast<unsigned char **>(selectedPtrs), &outPtr);

  // 本次只填好一个目标槽位，KV Cache 补齐全部数据片后才按配置校验原文。
  return Void{};
}

}  // namespace hf3fs::erasure_coding
