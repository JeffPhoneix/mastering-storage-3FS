#pragma once

#include <map>
#include <string>
#include <sys/resource.h>
#include <sys/types.h>

#include "common/serde/Serde.h"
#include "common/utils/DiskMediaType.h"
#include "common/utils/Result.h"

namespace hf3fs {

// 为进程初始化、配置渲染和存储目标管理提供本机资源查询。
struct SysResource {
  // 默认优先取 NODE_NAME，传假则从 HOSTNAME 开始查，两次查询可能得到相同名称。
  static Result<std::string> hostname(bool physicalMachineName = true);

  // 返回当前进程号，应用注册信息用它区分同机进程。
  static uint32_t pid();

  // 把进程文件描述符软上限至少提高到 limit，必要时一并申请提高硬上限。
  static Result<Void> increaseProcessFDLimit(uint64_t limit);

  // 同步收集命令的标准输出，cmd 须指向以空字符结尾的命令，结果不包含退出码。
  static Result<std::string> exec(std::string_view cmd);

  // 保存一条能与 UUID 对上的挂载记录，存储初始化再按设备号关联目标目录。
  struct DiskInfo {
    // 按主设备号乘 256 加次设备号计算，次设备号超过 255 时可能与 stat 返回的 st_dev 不符。
    SERDE_STRUCT_FIELD(deviceId, uint32_t{});
    // 从 blkid 提取的文件系统标识，加载目标时与配置保存值比对。
    SERDE_STRUCT_FIELD(uuid, std::string{});
    // 字段名虽指厂商，实际保存的是磁盘型号，StorageOperator 将它传给按型号匹配的限流规则。
    SERDE_STRUCT_FIELD(manufacturer, std::string{});
    // 挂载记录中匹配到 UUID 的设备路径，可包含分区后缀。
    SERDE_STRUCT_FIELD(devicePath, Path{});
    // 当前进程看到的挂载点，用于关联 lsblk 的型号。
    SERDE_STRUCT_FIELD(mountPath, Path{});
    // 按 NVMe 设备路径匹配的固件版本，探测失败时保持空串。
    SERDE_STRUCT_FIELD(firmware, std::string{});
  };
  // 每次重新收集挂载与设备信息，无法取得固件版本不阻止返回。
  static Result<std::vector<DiskInfo>> scanDiskInfo();

  // 沿用存储协议共享的介质枚举，探测结果可直接写入磁盘信息。
  using DiskMediaType = hf3fs::DiskMediaType;
  // 按系统设备号读取整盘型号首行，路径解析失败或未读到内容时返回空串。
  static std::string blockDeviceModel(dev_t deviceId);
  // 依据整盘旋转属性分类，不能确认设备来源或属性值时返回未知。
  static DiskMediaType blockDeviceMediaType(dev_t deviceId);

  // 默认复用首次非强制查询的结果，包括错误和空表，force 只为本次调用重新扫描。
  static Result<std::map<unsigned long, std::string>> fileSystemUUID(bool force = false);

  // 复制键名匹配前缀的环境变量，空前缀选取全部且保留原键名。
  static std::map<String, String> getAllEnvs(std::string_view prefix = {});

  // 读取指定资源的软硬限制，系统调用失败时附带 errno。
  static Result<rlimit> getRlimit(__rlimit_resource_t resource);

  // 统计 /proc/self/fd 的目录项，包含点目录项，遍历期间其他线程仍可打开或关闭描述符。
  static int64_t getOpenedFDCount();
};

}  // namespace hf3fs
