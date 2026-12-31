#pragma once

#include <cstdint>
#include <memory>

#include "IErasureCode.h"
#include "common/utils/Result.h"

namespace hf3fs::erasure_coding {

// 直接在调用者提供的缓冲区上编解码，共享实例仅保存对应布局的矩阵和查找表。
/**
 * Lightweight ISA-L erasure coding helper for zero-copy encode/reconstruct.
 * Does NOT inherit IErasureCode — designed for direct, in-place buffer operations.
 *
 * Thread-safe for concurrent encode/reconstruct calls (read-only on internal state).
 * Use getOrCreate() for cached instances.
 */
class IsalErasureCodeHelper {
 public:
  // 实例销毁时两个独占数组自动释放，调用者的分片缓冲区不受影响。
  ~IsalErasureCodeHelper() = default;

  // 禁止复制预计算数组，多个调用方通过共享指针复用同一实例。
  IsalErasureCodeHelper(const IsalErasureCodeHelper &) = delete;
  // 禁止通过拷贝赋值替换实例所拥有的矩阵与表。
  IsalErasureCodeHelper &operator=(const IsalErasureCodeHelper &) = delete;
  // 创建结果移入缓存对象时连同矩阵和表一起转移。
  IsalErasureCodeHelper(IsalErasureCodeHelper &&) noexcept;
  // 移动赋值会替换已有表，不能与使用该实例的计算并发执行。
  IsalErasureCodeHelper &operator=(IsalErasureCodeHelper &&) noexcept;

  // 独立建表要求 k、m 均非零且总和不超过 256，片数或算法不支持时返回 kInvalidArg。
  /**
   * Create a new helper instance.
   * type must be ISA_L_RS_VAND or ISA_L_RS_CAUCHY.
   */
  static Result<IsalErasureCodeHelper> create(EncodingType type, uint32_t k, uint32_t m);

  // 按算法和分片数查找共享实例，未命中时在缓存锁外预计算。
  /**
   * Get or create a cached helper instance (thread-safe).
   * Returns a shared_ptr for safe concurrent use.
   */
  static Result<std::shared_ptr<IsalErasureCodeHelper>> getOrCreate(EncodingType type, uint32_t k, uint32_t m);
  // 从上层参数提取三项缓存键，wordSize 不参与这条路径。
  static Result<std::shared_ptr<IsalErasureCodeHelper>> getOrCreate(const EncodingArgs &args);

  // 连续区接口拒绝空输入，调用者须预留可写的补零区，并确保各片起点的字节偏移能用 uint32_t 表示。
  /**
   * In-place encode.
   *
   * @param data      Pointer to data region, must contain dataLength bytes at [0, dataLength).
   *                  The region [dataLength, k*blockSize) will be zero-padded.
   * @param dataLength Actual data length in bytes (must be > 0).
   * @param parityOut  Pointer to parity output region, must have space for m*blockSize bytes.
   *                   Will be overwritten by ISA-L.
   *
   * blockSize = ceil(dataLength / k).
   * Zero memcpy — ISA-L reads from data and writes to parityOut directly.
   */
  Result<Void> encode(uint8_t *data, uint64_t dataLength, uint8_t *parityOut);

  // Blob 和 KV Cache 经 encodeFragments 调用此重载，片长为零时直接成功，否则由调用者补齐数据并提供各片地址。
  /**
   * Encode with caller-provided fragment pointers; fragments need not be contiguous.
   *
   * @param blockSize  Size of each fragment in bytes; 0 (empty fragments) is a no-op.
   * @param dataPtrs   k pointers to data fragments, each blockSize bytes (already zero-padded).
   * @param parityPtrs m pointers to parity outputs, each blockSize bytes. Will be overwritten by ISA-L.
   *
   * Zero memcpy — ISA-L reads from dataPtrs and writes to parityPtrs directly.
   */
  Result<Void> encode(uint32_t blockSize, const uint8_t *const *dataPtrs, uint8_t *const *parityPtrs);

  // 至少传入 k 项，目标已有非空地址时直接复制，否则按片号升序取前 k 个不同的非空源片求逆。
  /**
   * Reconstruct a single missing fragment directly into outputBuffer.
   *
   * @param targetIdx      Index of fragment to reconstruct (0..k+m-1).
   * @param fragmentPtrs   Array of numFragments pointers to available fragment data.
   * @param fragmentIndices Array of numFragments indices corresponding to fragmentPtrs.
   * @param numFragments   Number of available fragments (must be >= k).
   * @param blockSize      Size of each fragment in bytes.
   * @param outputBuffer   Pre-allocated buffer of at least blockSize bytes.
   *
   * Zero memcpy — ISA-L writes directly into outputBuffer.
   */
  Result<Void> reconstruct(uint32_t targetIdx,
                           const uint8_t *const *fragmentPtrs,
                           const uint32_t *fragmentIndices,
                           uint32_t numFragments,
                           uint32_t blockSize,
                           uint8_t *outputBuffer);

  // 数据片数也是解码矩阵的列数和常规恢复所需的输入数。
  uint32_t k() const { return k_; }
  // 校验片数决定编码时要提供多少个输出地址。
  uint32_t m() const { return m_; }

  // Whether the helper can handle `type` (ISA_L_RS_VAND / ISA_L_RS_CAUCHY).
  // Blob 按类型分流，支持的类型若建表或编码失败，encodeBlobFragments 会直接返回错误。
  static bool supports(EncodingType type) {
    // 只有这两种类型在 init 中有对应的生成矩阵实现。
    return type == EncodingType::ISA_L_RS_VAND || type == EncodingType::ISA_L_RS_CAUCHY;
  }

  // 按非零 k 均分数据，调用者需保证向上取整后的单片字节数可表示。
  static uint32_t calcBlockSize(uint64_t dataLength, uint32_t k) {
    // 长度不能被 k 整除时每片按商加一字节计，数据区末尾需补零。
    return static_cast<uint32_t>((dataLength + k - 1) / k);
  }

 private:
  // 私有构造只保存布局，由 create 校验数量并完成初始化。
  IsalErasureCodeHelper(EncodingType type, uint32_t k, uint32_t m);
  // 为整组构造生成矩阵，再为校验行展开编码表。
  Result<Void> init();

  // 决定行系数的生成方式，重建必须复用写入时的算法。
  EncodingType type_;
  // 前 k 行对应数据片，也是每行的系数个数。
  uint32_t k_;
  // 后 m 行对应校验片，和 k 相加不超过固定数组容量。
  uint32_t m_;
  // 按全局片号查行，重建时只复制所选行以免求逆改写共享矩阵。
  std::unique_ptr<unsigned char[]> encodeMatrix_;  // (k+m) * k
  // 每个校验系数展开为 32 字节，供各次编码只读复用。
  std::unique_ptr<unsigned char[]> encodeTables_;  // k * m * 32
};

}  // namespace hf3fs::erasure_coding
