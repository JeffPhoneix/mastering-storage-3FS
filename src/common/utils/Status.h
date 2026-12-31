#pragma once

#include <any>
#include <common/utils/StatusCode.h>
#include <common/utils/String.h>
#include <cstdint>
#include <fmt/format.h>
#include <memory>
#include <string_view>

namespace hf3fs {

// `Status` imitates `abseil::Status` which contains:
// - code
// - (optional) message
// - (optional) payload of any type
// 状态独占可选记录，二进制 Serde 只编码编号和可选的非空消息，本地载荷不会随状态传输。
class [[nodiscard]] Status {
  // 私有标记让调用者能显式表达成功而无需传裸整数。
  struct status_ok_t {};

 public:
  // 禁止在尚未决定成败时隐式产生默认状态。
  Status() = delete;
  // 只有编号时把地址部分留空，错误也无需分配消息对象。
  explicit Status(status_code_t code)
      : data_(construct(code, nullptr)) {}
  // 复用复制赋值的规则，让副本拥有自己的附加记录。
  Status(const Status &other) { *this = other; }
  // 转移整个带编号的指针，源智能指针清空后不再负责释放记录。
  Status(Status &&other) = default;

  // 提供可在返回位置直接使用的成功标记。
  constexpr static status_ok_t OK{};
  // 隐式接收成功标记并走零码、无记录的构造路径。
  /* implicit */ Status(status_ok_t)
      : Status(StatusCode::kOK) {}

  // 从外部视图构造时要让状态在输入缓冲区释放后仍能读到消息。
  Status(status_code_t code, std::string_view msg) {
    // 即使传入空视图，这个重载也会分配记录。
    auto rep = std::make_unique<StatusRep>();
    // 将视图内容复制到状态自有的字符串中。
    rep->message = msg;
    // 合并编号与记录地址，所有权交给带专用删除器的成员。
    data_ = construct(code, std::move(rep));
  }

  // 临时字符串可直接交出内容，适合接收格式化生成的错误消息。
  Status(status_code_t code, std::string &&msg) {
    // 为移入的字符串准备独立于调用栈的存储。
    auto rep = std::make_unique<StatusRep>();
    // 移动消息，调用方不应再依赖原串内容。
    rep->message = std::move(msg);
    // 将记录和错误码一起交给当前状态管理。
    data_ = construct(code, std::move(rep));
  }

  // 字符指针须指向以零结尾的有效字符串，委托视图重载复制内容。
  Status(status_code_t code, const char *msg)
      : Status(code, std::string_view(msg)) {}

  // 先保存可传输的编号和消息，再附上本进程使用的具体类型对象。
  template <typename T>
  Status(status_code_t code, std::string_view msg, T &&payload)
      : Status(code, msg) {
    // 转发载荷并保留其实际存储类型，读取方需按对应类型取回。
    setPayload(std::forward<T>(payload));
  }

  // 复制状态时复制记录本身，载荷内部资源如何共享取决于其类型的复制语义。
  Status &operator=(const Status &other) {
    // 自赋值无需重新分配记录，也不会使已借出的消息视图失效。
    if (std::addressof(other) != this) {
      // 先按源状态是否带记录构造替代值，再由智能指针释放旧记录。
      data_ = construct(other.code(), other.rep() ? std::make_unique<StatusRep>(*other.rep()) : nullptr);
    }
    // 返回当前对象，允许继续使用赋值后的状态。
    return *this;
  }
  // 移动赋值替换原记录，指向被替换记录的借用随之失效。
  Status &operator=(Status &&other) = default;

  // 右移去掉地址位即可读取高位编号，无需访问堆内存。
  status_code_t code() const { return reinterpret_cast<uintptr_t>(data_.get()) >> kPtrBits; }
  // 消息视图借用记录的字符串，记录不存在时返回空视图，销毁记录前须用完或复制。
  std::string_view message() const { return rep() ? std::string_view(rep()->message) : std::string_view(); }

  // 转换错误域时产生新状态，原状态仍可由调用方检查。
  Status convert(status_code_t new_code) const {
    // 复制已有消息及载荷，追加诊断时不会改写源对象。
    auto new_rep = rep() ? std::make_unique<StatusRep>(*rep()) : nullptr;
    // 只有源状态失败才需要追溯原码，判定与目标编号无关。
    if (!isOK()) {
      // 纯编号错误也要分配记录才能写入来源。
      if (!new_rep) new_rep = std::make_unique<StatusRep>();
      // 附上原名和数值，让多个底层错误合并到同一客户端码后仍可区分。
      new_rep->message += fmt::format(" (original status code: {}({}))", StatusCode::toString(code()), code());
    }
    // 用目标编号接管副本，原载荷按复制语义保留。
    return Status(new_code, std::move(new_rep));
  }

  // 为异常和流输出生成自有文本，是否带消息分隔符取决于记录是否存在。
  String describe() const {
    // 有记录时拼接消息，即使记录仅用于保存载荷也会保留分隔空格。
    return rep() ? fmt::format("{}({}) {}", StatusCode::toString(code()), code(), rep()->message)
                 // 没有记录时仅打印名称和数值，未知名称仍可由编号定位。
                 : fmt::format("{}({})", StatusCode::toString(code()), code());
  }
  // 将描述写入调用者提供的流并返回该流以便继续写入。
  std::ostream &operator<<(std::ostream &os) const { return os << describe(); }

  // 成功只看零码，附有消息或载荷不会改变判断。
  bool isOK() const { return code() == StatusCode::kOK; }
  // 布尔条件为真表示成功，区别于结果的 hasError 判断。
  explicit operator bool() const { return isOK(); }

  // 返回真只说明记录中存有对象，读取时还需检查 payload<T>() 是否匹配类型。
  bool hasPayload() const { return rep() && rep()->payload.has_value(); }

  // 直接解引用记录前须确认它存在，StorageService::update 先查 hasPayload，再将匹配的非空路由另填入响应。
  template <typename T>
  T *payload() {
    // 类型不匹配时返回空指针，匹配时借出的指针仅在该载荷仍有效时可用。
    return std::any_cast<T>(&rep()->payload);
  }

  // 只读访问也要求记录存在，连接池用此重载检查 TCP 协商是否已耗尽重试机会。
  template <typename T>
  const T *payload() const {
    // 返回记录内部的只读对象地址，类型不符时由调用方处理空指针。
    return std::any_cast<const T>(&rep()->payload);
  }

  // 附加或替换本地对象，不改变现有编号和消息。
  template <typename T>
  void setPayload(T &&payload) {
    // 例如链版本检查拒绝旧请求时，保存当次快照的共享路由，避免回包时重新读取已换版的成员表。
    ensuredRep()->payload = std::forward<T>(payload);
  }

  // 允许调用者指定载荷类型并直接传入其构造参数。
  template <typename T, typename... Args>
  void emplacePayload(Args &&...args) {
    // 在记录内替换旧对象，先前借出的载荷指针不再可用。
    ensuredRep()->payload.emplace<T>(std::forward<Args>(args)...);
  }

  // 只清除附加对象，保留消息和编号，纯编号状态无需分配或释放记录。
  void resetPayload() { rep() ? rep()->payload.reset() : void(); }

 private:
  // 空指针的高位全零，必须与无附加信息的成功状态一致。
  static_assert(StatusCode::kOK == 0, "StatusCode::kOK must be 0!");
  // static_assert(__x86_64__, "The platform must be 64bit!");
  // 编号宽度必须与地址之外预留的高十六位匹配。
  static_assert(sizeof(status_code_t) == 2, "The width of status_code_t must be 16b");

  // 打包依赖实际记录地址可由低四十八位完整表示。
  static constexpr auto kPtrBits = 48u;
  // 只有掩掉编号位后才能把保存的数值当作对象地址。
  static constexpr auto kPtrMask = ((1ul << kPtrBits) - 1);

  // 可选记录将变长消息和任意类型载荷放在状态对象之外。
  struct StatusRep {
    // 拥有消息字节，供视图访问、格式化及序列化使用。
    String message;
    // 附加对象只在本地随状态传递，远端需要的数据应另放入响应字段。
    std::any payload;
  };
  // 智能指针保存的是混合编码，不能交给默认删除器。
  struct StatusRepDeleter {
    // 先还原地址再释放，只有错误码时解出的空地址也可安全删除。
    void operator()(StatusRep *rep) { delete extractPtr(rep); }
  };
  // 独占所有权使析构和覆盖赋值统一经过解码后的释放路径。
  using StatusPtr = std::unique_ptr<StatusRep, StatusRepDeleter>;

  // 把堆记录从普通智能指针移交给能识别编号位的智能指针。
  static StatusPtr construct(status_code_t code, std::unique_ptr<StatusRep> rep) {
    return StatusPtr(
        // 释放原所有权后将编号并入高位，低位地址为零也能表示失败。
        reinterpret_cast<StatusRep *>(reinterpret_cast<uintptr_t>(rep.release()) | (uintptr_t(code) << kPtrBits)));
  }
  // 从包含状态码的指针值中恢复原始地址。
  static StatusRep *extractPtr(StatusRep *rep) {
    // 清掉高位后，无记录的非零错误码也会还原为空指针。
    return reinterpret_cast<StatusRep *>(reinterpret_cast<uintptr_t>(rep) & kPtrMask);
  }

  // 可写访问必须解码后再解引用，不能直接使用 data_ 的真假判断。
  StatusRep *rep() { return extractPtr(data_.get()); }
  // 只读路径同样剥离编号，并限制通过返回指针修改记录。
  const StatusRep *rep() const { return extractPtr(data_.get()); }

  // 在首次写载荷时为纯编号状态补上记录。
  StatusRep *ensuredRep() {
    // 已有记录必须复用，否则会丢失原消息和载荷。
    if (rep() == nullptr) {
      // 重新打包时沿用原码，分配记录本身不会改变操作成败。
      data_ = construct(code(), std::make_unique<StatusRep>());
    }
    // 把解码后的地址交给载荷写入方。
    return rep();
  }

  // 让转换路径直接接收准备好的记录，避免再次复制其消息和载荷。
  Status(status_code_t code, std::unique_ptr<StatusRep> rep)
      : data_(construct(code, std::move(rep))) {}

 private:
  // 唯一持有打包值的成员，非空可能仅代表高位有错误码。
  StatusPtr data_;  // |<-- low 48 bits: rep ptr -->|<-- high 16 bits: status code -->|
};

// 现有异常接口用此类型同时携带可读诊断与可供程序判断的状态。
class StatusException : public std::runtime_error {
 public:
  // 保留基类构造声明，但成员 Status 无默认构造，不能靠消息自动补出状态。
  using std::runtime_error::runtime_error;
  // 按值接收状态，先生成异常文本再移入成员，避免从已移动对象读取消息。
  explicit StatusException(Status status)
      // 基类保存构造时的描述，之后修改成员不会同步更新 what()。
      : std::runtime_error(status.describe()),
        // 保存完整状态，捕获方仍可检查编号及本地载荷。
        status_(std::move(status)) {}

  // 只读捕获方可借用异常内的状态，引用寿命受异常对象限制。
  const Status &get() const { return status_; }
  // 可写捕获方可通过引用修改或移出原状态。
  Status &get() { return status_; }

 private:
  // 结构化错误与基类中的文本快照分别保存。
  Status status_;
};
}  // namespace hf3fs

FMT_BEGIN_NAMESPACE

// 为日志提供状态格式，复用编号格式化器的解析接口。
template <>
struct formatter<hf3fs::Status> : formatter<hf3fs::status_code_t> {
  // 按实际消息长度决定是否输出附加文本，载荷不会写入日志。
  template <typename FormatContext>
  auto format(const hf3fs::Status &status, FormatContext &ctx) const {
    // 只借用消息，格式化期间由传入的状态维持其生命周期。
    auto msg = status.message();
    // 无记录和消息为空的记录都省略分隔空格。
    if (msg.empty()) {
      // 空消息仍输出数值，便于识别本版本未登记的状态码。
      return fmt::format_to(ctx.out(), "{}({})", hf3fs::StatusCode::toString(status.code()), status.code());
    }
    // 非空消息跟在名称和编号之后，一并写入调用方的输出缓冲区。
    return fmt::format_to(ctx.out(), "{}({}) {}", hf3fs::StatusCode::toString(status.code()), status.code(), msg);
  }
};

FMT_END_NAMESPACE
