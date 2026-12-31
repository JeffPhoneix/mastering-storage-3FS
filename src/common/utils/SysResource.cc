#include "common/utils/SysResource.h"

#include <algorithm>
#include <dirent.h>
#include <filesystem>
#include <folly/String.h>
#include <folly/logging/xlog.h>
#include <fstream>
#include <sys/sysmacros.h>
#include <unistd.h>

#include "common/serde/Serde.h"
#include "common/utils/Result.h"
#include "scn/scan/scan.h"

namespace hf3fs {
namespace {

// 只接收 lsblk 输出中用于按挂载点补齐型号的字段。
struct Device {
  // 未挂载的条目可以没有挂载点，无法作为关联键。
  SERDE_STRUCT_FIELD(mountpoint, std::optional<std::string>{});
  // 型号可能为空值，只有实际提供时才写入型号表。
  SERDE_STRUCT_FIELD(model, std::optional<std::string>{});
};
// 按 lsblk 的顶层对象结构接收块设备列表。
struct Devices {
  // 保留顶层设备，后续遍历不下钻子设备。
  SERDE_STRUCT_FIELD(blockdevices, std::vector<Device>{});
};

// 从 NVMe 列表中提取固件查询所需的一对字段。
struct NvmeDevice {
  // 设备节点路径作为整盘固件表的查找键。
  SERDE_STRUCT_FIELD(DevicePath, std::string{});
  // 保存工具报告的固件版本文本。
  SERDE_STRUCT_FIELD(Firmware, std::string{});
};
// 对应 NVMe 工具返回的顶层 JSON 对象。
struct NvmeDevices {
  // 按原字段大小写接收设备数组，空数组不会补入任何固件信息。
  SERDE_STRUCT_FIELD(Devices, std::vector<NvmeDevice>{});
};

// 将目标所在设备号解析成 sysfs 中整盘对应的目录。
std::filesystem::path wholeBlockDevicePath(dev_t deviceId) {
  // 用错误码区分路径查询失败和正常缺少分区标记。
  std::error_code error;
  // 用系统主次设备号定位符号链接并解析真实层级，便于从分区回到父设备。
  auto path = std::filesystem::canonical(fmt::format("/sys/dev/block/{}:{}", major(deviceId), minor(deviceId)), error);
  // 设备没有可解析的 sysfs 路径时停止探测。
  if (error) {
    // 空路径让型号和介质查询各自返回缺省值。
    return {};
  }
  // 存在 partition 文件说明当前位置是分区，整盘属性位于上一级。
  if (std::filesystem::exists(path / "partition", error)) {
    // 向上只退一级，取得该分区所属的块设备目录。
    return path.parent_path();
  }
  // 正常缺少分区标记时保留原目录，检查出错则放弃此路径。
  return error ? std::filesystem::path{} : path;
}

// 读取单行设备属性并清理内核输出中的填充空白。
std::string readSysfsLine(const std::filesystem::path &path) {
  // 按传入的属性路径打开文件，读取失败不向外传播状态码。
  std::ifstream file(path);
  // 未提取到字符时保留空串，让调用方按缺失属性处理。
  std::string value;
  // 型号和旋转标志只使用首行内容。
  std::getline(file, value);
  // 裁掉两端空白并复制结果，避免返回指向局部字符串的视图。
  return folly::trimWhitespace(value).str();
}

}  // namespace

// 按物理节点或进程环境的优先级为应用身份选择主机名。
Result<std::string> SysResource::hostname(bool physicalMachineName) {
  // 环境变量都不适用时才需要这块系统调用缓冲区。
  char buffer[1024];
  // 只有请求物理节点名时才查 NODE_NAME。
  if (physicalMachineName) {
    // 先查询部署环境注入的节点名称。
    const char *nodename = std::getenv("NODE_NAME");
    // 只判断变量是否存在，已设置的空串也会被采用。
    if (nodename) {
      // 复制环境值，返回后无需持有环境表中的指针。
      return std::string{nodename};
    }
  }
  // 未选中节点名时，两种模式都优先采用 HOSTNAME。
  if (const char *name = std::getenv("HOSTNAME"); name) {
    // 直接交回环境中的名称，不再查询内核。
    return std::string(name);
  }
  // 最后向系统请求当前主机名，并限制写入缓冲区的字节数。
  int ret = gethostname(buffer, sizeof(buffer));
  // 系统调用失败时不能使用缓冲区内容。
  if (UNLIKELY(ret == -1)) {
    // 保留 errno，供启动流程报告主机名获取失败。
    return makeError(StatusCode::kUnknown, fmt::format("get host name failed: {}", errno));
  }
  // 将系统填入的名称复制到返回结果中。
  return std::string{buffer};
}

// 即时获取调用进程的 PID，转换成应用信息使用的无符号宽度。
uint32_t SysResource::pid() { return static_cast<uint32_t>(getpid()); }

// 按请求的描述符数量调整当前进程限制，已有额度不会被调低。
Result<Void> SysResource::increaseProcessFDLimit(uint64_t limit) {
  // 保存原软硬上限，后续分别判断是否需要提升。
  struct rlimit oldLimit;
  // 先读取 RLIMIT_NOFILE，确定当前可用额度及其上界。
  int getLimitRes = ::getrlimit(RLIMIT_NOFILE, &oldLimit);
  // 读取失败时没有可靠基准，停止调整。
  if (UNLIKELY(getLimitRes == -1)) {
    XLOGF(ERR, "Unable to get rlimit for number of files. errno: {}", errno);
    // 具体系统错误留在日志中，对外只返回通用失败状态。
    return makeError(StatusCode::kUnknown);
  }

  // 当前软限制已经覆盖请求时无需触碰硬限制。
  if (limit <= oldLimit.rlim_cur) {
    XLOGF(INFO, "rlimit for number of files has already been met. {} <= {}", limit, oldLimit.rlim_cur);
    // 直接报告满足要求，省去一次可能受权限限制的设置调用。
    return Void{};
  }

  // 以原限制为起点构造一次提交的软硬限制对。
  struct rlimit newLimit = oldLimit;
  // 先填入期望的软限制，待 setrlimit 成功后才生效。
  newLimit.rlim_cur = std::max(limit, oldLimit.rlim_cur);
  // 仅当请求超过原硬限制时才申请提升硬限制。
  newLimit.rlim_max = std::max(limit, oldLimit.rlim_max);
  // 一次提交两项限制，避免软限制超过同时提交的硬限制。
  int setLimitRes = ::setrlimit(RLIMIT_NOFILE, &newLimit);
  // 系统拒绝调整时不再降级尝试较小额度。
  if (UNLIKELY(setLimitRes == -1)) {
    XLOGF(ERR, "Unable to set rlimit for number of files. errno: {}", errno);
    // 让调用方决定能否沿用现有额度继续启动。
    return makeError(StatusCode::kUnknown);
  }

  XLOGF(INFO, "Set rlimit for number of files successfully. soft {}, hard {}", newLimit.rlim_cur, newLimit.rlim_max);
  // 系统接受设置后才报告调整完成。
  return Void{};
}

// 通过管道同步读取命令文本输出，磁盘扫描再按各工具格式解析。
Result<std::string> SysResource::exec(std::string_view cmd) {
  // 直接传递 cmd.data()，调用方需保证末尾有空字符，离开作用域时由 pclose 等待子进程。
  std::unique_ptr<::FILE, decltype(&::pclose)> pipe(::popen(cmd.data(), "r"), ::pclose);
  // 无法建立读取管道时没有可供解析的输出。
  if (!pipe) {
    // 按参数错误返回命令文本，子进程退出码不走这一分支。
    return makeError(StatusCode::kInvalidArg, fmt::format("cmd: {}", cmd));
  }
  // 跨多次读取累积标准输出。
  std::string result;
  // 每次最多接收 127 字节，另留一个字节存放结束符。
  std::array<char, 128> buffer;
  // 反复读取直到文件结束或读取出错，长行会分多次取回。
  while (::fgets(buffer.data(), buffer.size(), pipe.get()) != nullptr) {
    // 按空字符结尾的字符串追加，保留换行，段内若有零字节则只追加它之前的内容。
    result += buffer.data();
  }
  // 返回已收集的文本，未区分读错与正常结束，也未检查 pclose 状态。
  return result;
}

// 从一次完整扫描中提取供存储目标校验使用的设备号到 UUID 映射。
static Result<std::map<unsigned long, std::string>> getFileSystemUUIDOnce() {
  // 复用挂载扫描，因此取得 UUID 也依赖后面的 lsblk 解析成功。
  auto diskInfoResult = SysResource::scanDiskInfo();
  // 扫描错误直接向上传递，避免把失败当成没有匹配设备。
  RETURN_AND_LOG_ON_ERROR(diskInfoResult);
  // 虽然变量名含路径，实际按设备号存放文件系统 UUID。
  std::map<unsigned long, std::string> deviceIdToDevicePath;
  // 逐条处理能与 blkid 对上的挂载记录。
  for (auto &info : *diskInfoResult) {
    // 同一设备有多个挂载点时，后出现的记录覆盖前一个值。
    deviceIdToDevicePath[info.deviceId] = info.uuid;
  }
  // getDeviceUUID 查不到 st_dev 时返回 kStorageUUIDMismatch，允许无 UUID 的目标可将查询失败转为空串。
  return deviceIdToDevicePath;
}

// StorageTargets::init 直接扫描磁盘，不会填充这里供目标创建和加载复用的 UUID 表。
Result<std::map<unsigned long, std::string>> SysResource::fileSystemUUID(bool force) {
  // 强制模式绕过下方静态对象，既不读取也不刷新缓存。
  if (force) {
    // 本次重新扫描的成功或失败只返回给当前调用者。
    return getFileSystemUUIDOnce();
  }
  // 并发的普通查询等待首次初始化完成，即使得到错误，后续普通查询也不会重扫。
  static auto result = getFileSystemUUIDOnce();
  // 按值返回缓存快照，调用方修改副本不会改变后续查询。
  return result;
}

// 当挂载点没有匹配到型号时，存储目标初始化按设备号补查。
std::string SysResource::blockDeviceModel(dev_t deviceId) {
  // 先把分区映射到整盘，以便读取设备级属性。
  const auto path = wholeBlockDevicePath(deviceId);
  // 路径解析失败直接返回空串，否则取设备目录中的型号。
  return path.empty() ? std::string{} : readSysfsLine(path / "device" / "model");
}

// 按目标目录所在设备的旋转标志生成介质类型。
SysResource::DiskMediaType SysResource::blockDeviceMediaType(dev_t deviceId) {
  // 定位整盘目录，避免直接在分区下查找队列属性。
  const auto path = wholeBlockDevicePath(deviceId);
  // 目录查询使用错误码，出错时和缺少设备目录一样降级。
  std::error_code error;
  // Software block devices can report a queue attribute without identifying a physical disk.
  // 要求路径可解析且存在设备目录，避免只凭软件队列标志推断介质。
  if (path.empty() || !std::filesystem::is_directory(path / "device", error)) {
    // 即便队列报告非旋转，只要缺少 device 目录就返回未知，避免误用 SSD 限流规则。
    return DiskMediaType::UNKNOWN;
  }
  // 读取整盘请求队列的旋转属性并去掉换行。
  const auto rotational = readSysfsLine(path / "queue" / "rotational");
  // 只接受精确的零字符串作为非旋转标志。
  if (rotational == "0") {
    // 按项目分类将非旋转设备归入固态盘。
    return DiskMediaType::SSD;
  }
  // 只有明确的旋转标志才归入机械盘，空串或异常文本保持未知。
  return rotational == "1" ? DiskMediaType::HDD : DiskMediaType::UNKNOWN;
}

// 先按设备路径关联 UUID 和挂载点，再用挂载点补型号、用整盘路径补固件。
Result<std::vector<SysResource::DiskInfo>> SysResource::scanDiskInfo() {
  // 1. get device->uuid map.
  // 建立以设备节点文本为键的临时表，供下一阶段筛选挂载记录。
  std::unordered_map<std::string, std::string> deviceToUUID;
  // 只请求 UUID 字段，减少每行需要解析的属性。
  auto blkidResult = SysResource::exec("blkid -s UUID");
  // 管道创建失败立即返回，命令无输出则会留下空表。
  RETURN_AND_LOG_ON_ERROR(blkidResult);
  // 把收集到的标准输出按行读取，避免跨行拼接设备和属性。
  std::istringstream stream(*blkidResult);
  // 每轮尝试提取一个设备及其 UUID，无法拆分的行直接略过。
  for (std::string line; std::getline(stream, line);) {
    // 第一段通常为带尾部冒号的设备路径。
    std::string device;
    // 第二段预期包含属性名、等号和一对引号。
    std::string uuid;
    // 只检查扫描成功和裁剪所需的长度，未逐字符验证属性格式。
    if (scn::scan(line, "{} {}", device, uuid) && !device.empty() && uuid.size() >= 7) {
      // 去除路径末尾冒号及 UUID 外层标记，重复设备以后读到的值为准。
      deviceToUUID[device.substr(0, device.size() - 1)] = uuid.substr(6, uuid.size() - 7);
    }
  }

  // 2. scan mount info.
  // 使用当前进程所在挂载命名空间的记录，与目标路径的 stat 视角一致。
  constexpr auto mountInfoPath = "/proc/self/mountinfo";
  // 打开挂载表，准备把设备节点关联到进程可见的目录。
  std::ifstream mountInfo(mountInfoPath);
  // 挂载表无法打开时整次扫描失败。
  if (!mountInfo) {
    XLOGF(ERR, "Open {} failed", mountInfoPath);
    // 把读取前的失败返回给目标初始化或 UUID 查询方。
    return makeError(StatusCode::kUnknown);
  }

  // 只收集既有挂载记录又能找到 UUID 的设备。
  std::vector<SysResource::DiskInfo> infos;
  // 每行独立解析一个挂载关系，字段不足时直接进入下一行。
  for (std::string line; std::getline(mountInfo, line);) {
    // 以空白分隔本行字段，未在这里还原路径中的转义字符。
    std::istringstream is(line);
    // 用同一个占位字符串接收不参与关联的字段。
    std::string dummy;
    // 第三列保留主次设备号文本，稍后按冒号拆分。
    std::string deviceIdStr;
    // 第五列挂载点随后用于匹配 lsblk 输出。
    std::string mountPath;
    // 保存按固定列取到的挂载源，供设备路径表精确查找。
    std::string devicePath;
    // 固定取第十列，只有一个可选字段时这里才是挂载源，没有可选字段时会读到超级块选项。
    if (is >> dummy >> dummy >> deviceIdStr >> dummy >> mountPath >> dummy >> dummy >> dummy >> dummy >> devicePath) {
      // 分别存放主设备号和次设备号，供后续合成索引。
      unsigned long maj, min;
      // 按主号与次号之间的冒号解析两个无符号数。
      auto parseResult = scn::scan(deviceIdStr, "{}:{}", maj, min);
      // 已取齐字段却无法解析设备号时终止整个扫描。
      if (!parseResult) {
        XLOGF(ERR, "Parse deviceIdStr {} failed", deviceIdStr);
        // 返回通用错误，不把此前收集的部分列表交给调用方。
        return makeError(StatusCode::kUnknown);
      }

      // 只有设备路径与 blkid 输出完全一致才入表，未匹配项直接跳过。
      if (deviceToUUID.count(devicePath)) {
        // 为当前挂载追加独立记录，同一设备可对应多行。
        infos.emplace_back();
        // 这里没有按系统规则编码高位次设备号，例如 8:256 和 9:0 都会得到键 2304。
        infos.back().deviceId = maj * 256 + min;
        // 保存文件系统标识，用于创建目标时记录和加载时校验。
        infos.back().uuid = deviceToUUID[devicePath];
        // 保留原始设备路径，后续匹配固件时只裁剪它的副本。
        infos.back().devicePath = devicePath;
        // 记录挂载目录，作为下一阶段查型号的键。
        infos.back().mountPath = mountPath;
      }
    }
  }

  // 3. get manufacturer
  // 要求 lsblk 以 JSON 返回挂载点和型号两列。
  auto lsblkResult = SysResource::exec("lsblk -o MOUNTPOINT,MODEL --json");
  // 无法建立命令管道时停止扫描，不返回仅含 UUID 的记录。
  RETURN_AND_LOG_ON_ERROR(lsblkResult);
  // 用与顶层 blockdevices 字段对应的结构承接反序列化结果。
  Devices devices;
  // 型号列表解析失败会使整个扫描失败，即使挂载信息已经就绪。
  RETURN_AND_LOG_ON_ERROR(serde::fromJsonString(devices, *lsblkResult));
  // 以挂载点为键保存型号，避免每条挂载都遍历设备列表。
  std::unordered_map<std::string, std::string> mountPathToManufacturer;
  // 只遍历已反序列化的顶层条目。
  for (auto &device : devices.blockdevices) {
    // 挂载点和型号两个可选字段都有值时才能建立对应关系。
    if (device.mountpoint.has_value() && device.model.has_value()) {
      // 同一挂载点若多次出现，最后一个有值的型号生效。
      mountPathToManufacturer[*device.mountpoint] = *device.model;
    }
  }
  // 逐条回填前面保留的挂载记录，不新增缺少 UUID 的设备。
  for (auto &info : infos) {
    // 未命中时写入空串，StorageTargets::init 再用目标目录的 st_dev 从 sysfs 补查型号。
    info.manufacturer = mountPathToManufacturer[info.mountPath.string()];
  }

  // 4. get firmware version of NVMe devices. `nvme` may be unavailable, so failures are tolerated.
  // 单独请求 NVMe 清单并丢弃标准错误，保留标准输出供解析。
  auto nvmeResult = SysResource::exec("nvme list -o json 2>/dev/null");
  // 只有管道可用且收到文本才尝试解析固件列表。
  if (nvmeResult && !nvmeResult->empty()) {
    // 按 NVMe 输出的 Devices 数组组织设备信息。
    NvmeDevices nvmeDevices;
    // 单独保存解析状态，允许固件查询失败后继续返回挂载信息。
    auto parseResult = serde::fromJsonString(nvmeDevices, *nvmeResult);
    // 解析成功才使用设备数组，避免拿部分结果补写版本。
    if (parseResult) {
      // 建立从整盘设备路径到固件版本的临时索引。
      std::unordered_map<std::string, std::string> devicePathToFirmware;
      // 遍历工具报告的设备，先建表再与挂载记录关联。
      for (auto &nvmeDevice : nvmeDevices.Devices) {
        // 相同设备路径再次出现时以最后一条固件记录为准。
        devicePathToFirmware[nvmeDevice.DevicePath] = nvmeDevice.Firmware;
      }
      // 对每个挂载设备尝试查找所属整盘的固件。
      for (auto &info : infos) {
        // 复制路径再剥离分区号，保留原记录中的分区名称。
        auto devicePath = info.devicePath.string();
        // devicePath may be a partition of the NVMe device, e.g. /dev/nvme0n1p1 belongs to /dev/nvme0n1.
        // 从末尾找最后一个小写 p，作为可能的分区分隔符。
        if (auto pos = devicePath.find_last_of('p');
            // 要求确实找到分隔符且其后至少还有一个字符。
            pos != std::string::npos && pos + 1 < devicePath.size() &&
            // 只在后缀全为数字时截断，其他结尾仍按原路径查表。
            std::all_of(devicePath.begin() + pos + 1, devicePath.end(), ::isdigit)) {
          // 去掉分隔符和分区号，使同盘各分区共享固件键。
          devicePath.resize(pos);
        }
        // 按处理后的路径精确查找，未命中时保留空版本。
        if (auto it = devicePathToFirmware.find(devicePath); it != devicePathToFirmware.end()) {
          // 将版本复制进结果，临时索引销毁后仍可使用。
          info.firmware = it->second;
        }
      }
    // JSON 不符合预期时仅告警，已取得的 UUID 和型号仍可交付。
    } else {
      XLOGF(WARNING, "Parse output of `nvme list -o json` failed: {}", parseResult.error());
    }
  // 管道失败或输出为空时跳过整个固件补充阶段。
  } else {
    XLOGF(WARNING, "Execute `nvme list -o json` failed, firmware version is unavailable");
  }
  // 空表也算扫描成功，StorageTargets::init 会为未命中的路径保留默认资料并单独探测介质。
  return infos;
}

// 为配置模板收集环境变量副本，调用方还可用显式参数覆盖同名项。
std::map<String, String> SysResource::getAllEnvs(std::string_view prefix) {
  // 按键保存独立字符串，结果无需引用进程环境表。
  std::map<String, String> m;
  // 沿环境指针数组逐项读取，遇到空指针结束。
  for (char **env = environ; *env; ++env) {
    // 在当前条目上建立只读视图，筛选命中后再复制。
    std::string_view sv(*env);
    // 只找第一个等号，允许变量值本身包含等号。
    auto pos = sv.find('=');
    // 缺少分隔符时记录错误并跳过这一项，继续读取其余变量。
    if (pos == std::string_view::npos) {
      XLOGF(ERR, "Parse environment variable failed: {}", sv);
    } else {
      // 取等号前的完整键名，前缀匹配不会裁掉键名开头。
      auto key = sv.substr(0, pos);
      // 保留等号后的所有字符，允许值为空。
      auto value = sv.substr(pos + 1);
      // 空前缀接收全部合法条目，否则要求键从指定前缀开始。
      if (prefix.empty() || key.starts_with(prefix)) {
        // 将视图复制为自有字符串，同名变量保留首次插入的值。
        m.try_emplace(String(key), String(value));
      }
    }
  }
  // 交回筛选后的键值表，未匹配到变量时为空。
  return m;
}

// 按调用方提供的资源类别查询当前进程限制，不修改额度。
Result<rlimit> SysResource::getRlimit(__rlimit_resource_t resource) {
  // 用同一结构接收当前软限制和可设置的硬上限。
  struct rlimit limit;
  // 系统查询失败时禁止读取尚未填好的结构。
  if (auto r = ::getrlimit(resource, &limit); r < 0) {
    // 将资源编号、错误号和系统说明一并放入操作系统错误。
    return MAKE_ERROR_F(StatusCode::kOSError,
                        "Fail to call getrlimit({}): {} {}",
                        resource,
                        errno,
                        std::strerror(errno));
  } else {
    // 查询成功后按值返回软硬上限快照。
    return limit;
  }
}

// 通过进程自身的描述符目录估算打开数量，遍历期间没有冻结描述符表。
int64_t SysResource::getOpenedFDCount() {
  // 从零累计成功读取的目录项。
  int64_t fd_count = 0;
  // 打开目录本身也会占用一个描述符，可能被本次遍历计入。
  DIR *dirp = ::opendir("/proc/self/fd");
  // 退出作用域时无条件调用 closedir，打开失败得到的空指针也会传入。
  SCOPE_EXIT { ::closedir(dirp); };

  // 仅在打开成功后遍历，此判断没有覆盖上面注册的清理动作。
  if (dirp != nullptr) {
    // 逐项读取直到返回空指针，未区分正常结束和中途读取失败。
    while (::readdir(dirp) != nullptr) {
      // 每个条目都计数，包括点目录和父目录条目。
      ++fd_count;
    }
  }

  // 直接返回累计值，未扣除遍历自身或特殊目录项。
  return fd_count;
}

}  // namespace hf3fs
