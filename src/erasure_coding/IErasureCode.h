#pragma once

#include <cstdint>
#include <memory>
#include <span>
#include <variant>
#include <vector>

#include "common/serde/Serde.h"
#include "common/serde/SerdeComparisons.h"
#include "common/utils/Result.h"

namespace hf3fs::erasure_coding {

// 编码类型随参数序列化，后端选择需按枚举含义映射到库中的标识。
enum class EncodingType {
  // 默认枚举值选择 Jerasure 的柯西矩阵实现。
  JERASURE_RS_CAUCHY = 0,
  // 同为 Jerasure 后端，这一项使用范德蒙德矩阵。
  JERASURE_RS_VAND = 1,
  // 直接调用 ISA-L 时按此类型生成柯西矩阵。
  ISA_L_RS_CAUCHY = 2,
  // 直接调用 ISA-L 时按此类型生成范德蒙德型生成矩阵。
  ISA_L_RS_VAND = 3,
  // 此实现由 liberasurecode 自带，不能走直接调用 ISA-L 的编码路径。
  LIBERASURECODE_RS_VAND = 4,
};

// 同一组分片按相同参数编码和重建，Blob 客户端也用整组参数查找实例。
struct EncodingArgs {
  // 算法决定校验片系数，恢复时必须与写入端一致。
  SERDE_STRUCT_FIELD(encodingType, EncodingType{});
  // 数据片数 k 决定切分宽度和常规重建所需的不同分片数，默认零尚未配置。
  SERDE_STRUCT_FIELD(dataFragments, 0u);
  // 校验片数 m 决定需要生成多少冗余输出，直接调用 ISA-L 要求非零。
  SERDE_STRUCT_FIELD(parityFragments, 0u);
  // 传给通用后端的字宽以位计，Blob 和 KV Cache 构造参数时都指定八位。
  SERDE_STRUCT_FIELD(wordSize, 8u);

 public:
  // 按全部序列化字段比较，避免缓存把字宽不同的通用实例视为同一项。
  bool operator==(const EncodingArgs &other) const { return serde::equals(*this, other); }
};

// 将库内分片头中的必要信息与载荷分开，允许从裸数据范围构造重建输入。
struct FragmentMeta {
  // 组内编号从零开始，前 k 个位置是数据片，随后 m 个位置是校验片。
  SERDE_STRUCT_FIELD(idx, 0u);
  // 以字节记录载荷或区间长度，通用重建实际按 FragmentRef::data 的长度向库报送。
  SERDE_STRUCT_FIELD(size, 0u);
  // 保留生成这组分片的参数，供取片时区分数据区和校验区。
  SERDE_STRUCT_FIELD(encodingArgs, EncodingArgs{});
};

// 分片视图按值携带元数据，复制视图不会延长底层字节的寿命。
struct FragmentRef {
  // 即使只读分片的一段，也需保留该片在整组中的编号。
  FragmentMeta meta;
  // 重建输入借用子读缓冲区，getRef 的返回值借用结果对象的存储，均须在所有者释放前用完。
  std::span<uint8_t> data;
};

// 一次编码产生的两组缓冲区由同一个结果对象管理。
class IEncodeFragments {
 public:
  // 允许通过接口指针析构并调用具体后端的分片清理函数。
  virtual ~IEncodeFragments() = default;
  // 调用者传入小于 k+m 的全局编号，取得不带库头的分片视图。
  virtual FragmentRef getRef(uint32_t idx) = 0;
};

// 单片重建成功后由结果对象独占恢复出的字节。
class IReconstructFragment {
 public:
  // 释放接口指针时一并回收具体实现持有的输出数组。
  virtual ~IReconstructFragment() = default;
  // 返回唯一目标片的视图，调用者需要在释放结果前取走所需范围。
  virtual FragmentRef getRef() = 0;
};

// 为 Blob 客户端提供同步编码、选片、重建及范围对齐查询。
class IErasureCode {
 public:
  // 此处仅声明创建接口，Blob 实际通过 ErasureCodeFactory 创建实例。
  static std::shared_ptr<IErasureCode> createErasureCode(const EncodingArgs &args);

  // 派生实现可先默认构造接口基类，再自行建立后端实例。
  IErasureCode() = default;
  // 共享实例的最后一个所有者释放时通过虚析构清理后端。
  virtual ~IErasureCode() = default;
  // 以原始数据区为输入，成功时交回可按编号取片的结果对象。
  virtual Result<std::unique_ptr<IEncodeFragments>> encode(std::span<uint8_t> data) = 0;
  // 调用方须提供同组同版本、同偏移等长的至少 k 个不同源片，目标 index 必须合法且未列入输入。
  virtual Result<std::unique_ptr<IReconstructFragment>> reconstruct(uint32_t index,
                                                                    std::span<FragmentRef> availableFragments) = 0;
  // 优先集合须只含可用源片，按编号升序选满 k 个即停，不足时从三个集合之外随机补齐。
  virtual Result<std::vector<uint32_t>> fragmentsNeeded(const std::set<uint32_t> &fragmentsToReconstruct,
                                                        const std::set<uint32_t> &fragmentsToInclude,
                                                        const std::set<uint32_t> &fragmentsToExclude) = 0;
  // 返回单片读取区间需遵守的字节粒度，供重建前扩展范围。
  virtual Result<int> getAlignSize() = 0;

 private:
  // 带参数的基类构造为私有声明，实际参数由派生类保存。
  IErasureCode(const EncodingArgs &args);
};

}  // namespace hf3fs::erasure_coding

namespace std {
// 为 Blob 工厂的全局和线程局部哈希表提供编码参数键。
template <>
struct hash<hf3fs::erasure_coding::EncodingArgs> {
  // 哈希计算覆盖与参数判等相同的四个字段。
  size_t operator()(const hf3fs::erasure_coding::EncodingArgs &args) const {
    // 同时混入算法、分片布局和字宽，碰撞时仍由参数相等比较区分。
    return folly::hash::hash_combine(args.encodingType, args.dataFragments, args.parityFragments, args.wordSize);
  }
};
}  // namespace std