#include <folly/logging/xlog.h>
#include <memory>
#include <stack>
#include <vector>

#include "common/kv/ITransaction.h"
#include "common/utils/Coroutine.h"
#include "common/utils/Result.h"
#include "meta/store/DirEntry.h"
#include "meta/store/MetaStore.h"
#include "meta/store/Operation.h"
#include "meta/store/Utils.h"

namespace hf3fs::meta::server {

// 按路径分量消去点号和可抵消的上级引用，符号链接已由路径解析器处理。
static Path simplifyPath(const Path &path) {
  // 把尚未抵消的分量当作栈，根标记单独保存。
  std::vector<Path> components;
  // 遇到根标记前按相对路径处理，允许保留开头的上级引用。
  bool absolute = false;
  // 从左到右处理，后面的双点只能抵消前面已保留的普通分量。
  for (auto &name : path) {
    // 单点指向当前目录，不改变已走过的路径。
    if (name == ".") {
      continue;
    // 双点要求回退一级，能否回退取决于栈顶和根边界。
    } else if (name == "..") {
      // 已保留的双点还要向上走，不能与新的双点相互抵消。
      if (!components.empty() && components.back() != "..") {
        // 去掉刚进入的一级，后续分量将接在它的父目录下。
        components.pop_back();
      // 相对路径缺少可抵消的名字时要保留双点，绝对路径则停在根。
      } else if (!absolute) {
        components.push_back(name);
      }
    // 根分量把后续回退的上界固定在根目录。
    } else if (name == "/") {
      absolute = true;
      // 根之前的分量不再参与拼接。
      components.clear();
    } else {
      // 保留普通名字，供后续双点回退或最终输出。
      components.push_back(name);
    }
  }

  // 从根或空前缀开始重建，保留原有的绝对或相对语义。
  Path p = absolute ? "/" : "";
  // 按保留顺序拼接，让路径运算符处理分隔符。
  for (auto &name : components) {
    p = p / name;
  }

  XLOGF(DBG, "before {}, after {}", path, p);
  // 相对分量全部抵消时用单点表示当前位置，根路径仍返回斜杠。
  return p.empty() ? "." : p;
}

/** MetaStore::getRealPath */
// 在只读事务中解析目标，按请求返回解析轨迹或从树根重建的路径。
class GetRealPathOp : public ReadOnlyOperation<GetRealPathRsp> {
 public:
  // 绑定元数据服务和本次请求，构造时尚未读取目录树。
  GetRealPathOp(MetaStore &meta, const GetRealPathReq &req)
      : ReadOnlyOperation<GetRealPathRsp>(meta),
        req_(req) {}

  // 向操作统计提供本次 RPC 名称和请求用户编号。
  OPERATION_TAGS(req_);

  // 有路径时先跟随链接，仅给编号时从目录自身的父子关系起步。
  CoTryTask<GetRealPathRsp> run(IReadOnlyTransaction &txn) override {
    XLOGF(DBG, "GetRealPathOp: {}", req_);

    // 沿用统一的请求校验入口，当前请求类型未额外限制路径参数。
    CHECK_REQUEST(req_);

    // 回溯需要末项的名字和父编号，同一文件的不同硬链接可能给出不同路径。
    DirEntry entry;
    // 显式传入空路径也走解析器，返回 kNotFound，只有省略路径才按编号反查。
    if (req_.path.path.has_value()) {
      // 轨迹由本协程持有，解析器跟随链接时会用链接目标替换链接名。
      Path trace;
      // 按请求用户检查路径搜索权限，末级符号链接也跟随到目标。
      auto result = co_await resolve(txn, req_.user, &trace).dirEntry(req_.path, AtFlags(AT_SYMLINK_FOLLOW));
      // 解析失败时轨迹可能只写了一部分，直接把错误交回驱动。
      CO_RETURN_ON_ERROR(result);
      // absolute 为假时直接用轨迹，遇到绝对链接目标或从根查找名字时轨迹仍以斜杠开头。
      if (!req_.absolute) {
        // 消去解析轨迹中残留的点号后直接构造路径响应。
        co_return GetRealPathRsp(simplifyPath(trace));
      }
      // 保留解析命中的具体名字，回溯时从该目录项的父编号继续。
      entry = std::move(*result);
    } else {
      // 省略路径时 parent 就是目标编号，直接读目录元数据，不逐级检查祖先的搜索权限。
      auto inode = (co_await Inode::snapshotLoad(txn, req_.path.parent)).then(checkMetaFound<Inode>);
      // 读取或解码失败时无法确定目标类型。
      CO_RETURN_ON_ERROR(inode);
      // 仅凭编号反查名字依赖目录记录的父编号和名称。
      if (!inode->isDirectory()) {
        // 普通文件可能有多个硬链接，这个入口拒绝所有非目录对象。
        co_return makeError(MetaCode::kNotDirectory, "Only support get absolute path of directory");
      // 文件系统根和回收树根都没有需要继续反查的上级。
      } else if (UNLIKELY(inode->id.isTreeRoot())) {
        // 树根统一表示为斜杠，跳过自身目录项查询。
        co_return GetRealPathRsp("/");
      }

      // 仅当目录未记录自身名称时才分页扫描父目录，已有名称但查不到对应项时返回 kNotFound。
      auto result = co_await inode->snapshotLoadDirEntry(txn);
      // 目录项已消失或同名项已指向别处时，不能用旧名字拼路径。
      CO_RETURN_ON_ERROR(result);
      // 仅给编号的请求无论 absolute 取值如何都进入祖先回溯。
      entry = std::move(*result);
    }

    // 先保存末级名字，随后每找到一级祖先就向左补一段。
    Path path = entry.name;
    // 父编号到达任一树根即停止，根本身由最后的斜杠表示。
    while (!entry.parent.isTreeRoot()) {
      // 在同一事务快照中读取上一级目录，避免跨版本拼接父子关系。
      auto parent = (co_await Inode::snapshotLoad(txn, entry.parent)).then(checkMetaFound<Inode>);
      // 任何一级祖先缺失都不能把已拼出的后缀当成完整路径。
      CO_RETURN_ON_ERROR(parent);
      // 反查父目录在更上一级中的名字，同时取得下一轮所需的父编号。
      auto result = co_await parent->snapshotLoadDirEntry(txn);
      // 上级目录项无法核实时终止回溯并保留原错误。
      CO_RETURN_ON_ERROR(result);
      // 用刚核实的祖先替换当前项，使循环沿父链上移一级。
      entry = std::move(*result);
      XLOGF(DBG, "get {}", entry.name);
      // 把祖先名放在已构造的后缀之前，保持从根到目标的顺序。
      path = entry.name / path;
    }

    // FUSE 递归删除会另发 remove 请求，快照中拼出的路径在两次请求之间仍可能被改名。
    co_return simplifyPath("/" / path);
  }

 private:
  // 请求由上层协程持有，操作在驱动执行及重试期间借用它。
  const GetRealPathReq &req_;
};

// 为 MetaOperator 创建只读操作，由调用方持有到驱动返回。
MetaStore::OpPtr<GetRealPathRsp> MetaStore::getRealPath(const GetRealPathReq &req) {
  return std::make_unique<GetRealPathOp>(*this, req);
}

}  // namespace hf3fs::meta::server
