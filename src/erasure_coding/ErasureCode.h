#pragma once

#include "IErasureCode.h"
#include "common/monitor/Recorder.h"

namespace hf3fs::erasure_coding {

// 工厂需要访问私有构造函数并检查创建出的描述符。
class ErasureCodeFactory;
// 编码结果持有具体实例，以便清理时调用其描述符接口。
class ErasureCode;

// 接管一次库编码返回的全部分片，按统一编号对外提供借用视图。
class EncodeFragments : public IEncodeFragments {
 public:
  // 保存两组库分配的指针和含头片长，同时留住执行清理所需的实例。
  EncodeFragments(std::shared_ptr<ErasureCode> ec,
                  char **encodedData,
                  char **encodedParity,
                  uint64_t fragmentLen,
                  std::vector<FragmentMeta> &meta)
      // 复制调用栈上的元数据向量，使取片不依赖 encode 的局部变量。
      : meta_(meta),
        // 保留数据片数组原址，清理时必须传回带头的指针。
        encodedData_(encodedData),
        // 校验片由库单独分配，和数据片一起交给清理函数。
        encodedParity_(encodedParity),
        // 所有片共用同一字节长度，取片时据此确定尾后地址。
        fragmentLen_(fragmentLen),
        // 共享引用覆盖析构函数体，避免先销毁后端再释放分片。
        ec_(ec) {}
  // 结果离开作用域时统一释放库分配的数组及各片。
  ~EncodeFragments() override;

  // 按组内编号定位分片并跳过库头，调用方负责保证编号有效。
  FragmentRef getRef(uint32_t idx) override;

 private:
  // 按数据片在前、校验片在后的顺序保存各片元数据。
  std::vector<FragmentMeta> meta_;
  // 数组的第 i 项指向编号 i 的数据片头。
  char **encodedData_;
  // 数组的第 j 项指向编号 k+j 的校验片头。
  char **encodedParity_;
  // 单个库分片的总字节数，包括取视图时剔除的头部。
  uint64_t fragmentLen_;
  // 即使调用者先释放编码器，析构函数仍能用原实例的描述符清理这批分片。
  std::shared_ptr<ErasureCode> ec_;
};

// 持有外部元数据接口恢复的单片裸载荷，无需调用库的编码清理函数。
class ReconstructFragment : public IReconstructFragment {
 public:
  // 接管恢复数组并复制元数据，使返回值独立于借入的输入区间。
  ReconstructFragment(std::unique_ptr<uint8_t[]> data, uint64_t dataLen, FragmentMeta &meta)
      // 转移唯一所有权，重建函数退出时数组仍由结果持有。
      : data_(std::move(data)),
        // 视图长度沿用输入片段的字节数。
        dataLen_(dataLen),
        // 复制局部元数据，保留目标编号和编码参数。
        meta_(meta) {}

  // 将恢复出的整段数据借给调用者，由读取路径裁出原始请求范围。
  FragmentRef getRef() override;

 private:
  // 结果独占这段输出，getRef 返回的视图不参与所有权管理。
  std::unique_ptr<uint8_t[]> data_;
  // 构造视图采用的长度，局部重建时可小于整片大小。
  uint64_t dataLen_;
  // 保存本次恢复的目标片信息，与输出数组一起返回。
  FragmentMeta meta_;
};

// 封装一个通用后端描述符，并允许编码结果共享实例寿命。
class ErasureCode : public IErasureCode, public std::enable_shared_from_this<ErasureCode> {
 public:
  // 仅对创建成功的描述符调用库销毁接口。
  ~ErasureCode() override;
  // 同步生成数据片与校验片，返回负责清理它们的对象。
  Result<std::unique_ptr<IEncodeFragments>> encode(std::span<uint8_t> data) override;
  // 将输入视图拆成裸指针与外部元数据，恢复指定编号的缺片。
  Result<std::unique_ptr<IReconstructFragment>> reconstruct(uint32_t index,
                                                            std::span<FragmentRef> availableFragments) override;
  // 根据当前布局及三组编号规划补读，实际读请求由 Blob 层发起。
  Result<std::vector<uint32_t>> fragmentsNeeded(const std::set<uint32_t> &fragmentsToReconstruct,
                                                const std::set<uint32_t> &fragmentsToInclude,
                                                const std::set<uint32_t> &fragmentsToExclude) override;
  // 把整组对齐字节数换算为单片重建粒度，直接读无需按此扩展范围。
  Result<int> getAlignSize() override;

  // 工厂据此过滤无效实例，编码结果析构也用它定位库内分配信息。
  int desc() { return desc_; }

 private:
  // 仅允许工厂按给定参数创建，便于在交给调用者前检查后端状态。
  ErasureCode(const EncodingArgs &args);

  // 负初值表示尚无后端，创建后保存库返回的描述符或错误值。
  int desc_{-1};
  // 按值保存布局，供生成元数据、选片及换算对齐长度使用。
  EncodingArgs args_;

  // 将构造权限交给能拦截无效描述符的工厂。
  friend class ErasureCodeFactory;

  // 用对象地址区分进程内不同编解码实例的耗时记录。
  monitor::TagSet latencyTagSet_;
  // 记录同步编码调用的耗时，包含提取分片元数据的时间。
  monitor::LatencyRecorder encodeLatency_;
  // 记录非空输入的重建耗时，空输入在启动计时前已返回。
  monitor::LatencyRecorder reconstructLatency_;
};

}  // namespace hf3fs::erasure_coding