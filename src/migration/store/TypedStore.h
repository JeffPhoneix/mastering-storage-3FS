#pragma once

#include <limits>
#include <span>

#include "common/utils/ConfigBase.h"
#include "common/utils/EnumFormat.h"
#include "common/utils/StrongType.h"
#include "sql/Database.h"

namespace hf3fs::migration {

// 执行器分别读取作业表和文件表配置，两张表共用同一个数据库实例。
class TypedStoreConfig : public ConfigBase<TypedStoreConfig> {
  // 表名直接拼入建表和读写语句，默认空串需由各表配置补齐。
  CONFIG_ITEM(table_name, "");
#ifndef HF3FS_TEST
  // 两个后端都会执行建表语句，开启此项才会加上 IF NOT EXISTS 以复用已有表。
  CONFIG_ITEM(create_if_missing, false);
  // 临时表随连接结束而消失，后续执行器要复用普通表还需开启 create_if_missing。
  CONFIG_ITEM(temporary_table, false);
#else
  CONFIG_ITEM(create_if_missing, true);
  CONFIG_ITEM(temporary_table, true);
#endif
};

// 强类型主键区分作业编号和文件同步编号，记录类型须能转成 JSON 供表层保存。
template <StrongTyped IdType, serde::SerializableToJson DataType>
// 封装两类迁移记录共用的同步读写，具体状态字段由派生类选择。
class TypedStore {
 public:
  // 两类记录都以数据库分配的主键作为默认排序键。
  const std::string kDefaultOrder = "id";

 public:
  // 接收执行器打开的数据库和已绑定记录类型的表，供后续任务反复读写。
  TypedStore(std::shared_ptr<sql::Database> &db, sql::Table<DataType> table)
      // 复制共享指针，使初始化函数的局部变量销毁后数据库仍由存储对象持有。
      : db_(db),
        // 移入表句柄，接管其中唯一持有的后端表对象。
        table_(std::move(table)) {}
  // 经基类指针释放时先析构派生对象，再按成员声明的逆序释放表和数据库引用。
  virtual ~TypedStore() = default;

  // 提交单个作业时返回带数据库主键的记录，供执行器组装提交回执。
  virtual Result<DataType> insert(const DataType &obj) {
    // 表层会回填主键，先复制以保留调用方传入的原始记录。
    DataType dup(obj);
    // 先序列化并插入，再用后端返回的行号更新副本，失败则记日志并返回错误。
    RETURN_AND_LOG_ON_ERROR(table_.insert(dup));
    // submit 用副本的编号和当前状态组成回执，复制和清理另由 execLoop 调度。
    return dup;
  }

  // CopyTask 先逐行插入文件，再另写作业扫描进度，这些写入不在同一事务内。
  virtual Result<Void> batchInsert(std::vector<DataType> &objs) {
    // 首批中查回的旧记录也会插入新行，回填的新主键使后续状态更新指向新行，旧行仍保留原状态。
    for (auto &obj : objs) {
      // 遇错即返回，已插入的行和已回填的主键不会回滚，CopyTask 会跳过紧随其后的进度写入。
      RETURN_AND_LOG_ON_ERROR(table_.insert(obj));
    }
    // 空向量也返回成功。
    return Void{};
  }

  // 将强类型编号还原为数据库主键，删除成功的返回值不区分是否命中记录。
  virtual Result<Void> remove(IdType id) { return table_.remove(id.toUnderType()); }

  // 表层逐行解析 JSON，以主键列为准回填编号，任一行解析失败就返回错误，不交付部分结果。
  virtual Result<std::vector<DataType>> query(const std::string &filter, const std::string &orderBy = "") {
    // 空排序参数在此绑定基类的 id 排序，派生类的同名成员不会改变这个选择。
    return table_.query(filter, orderBy.empty() ? this->kDefaultOrder : orderBy);
  }

 protected:
  // 与另一张迁移表共享数据库的生命周期，共享指针本身不串行化任务读写。
  std::shared_ptr<sql::Database> db_;
  // 持有当前表的类型化接口，派生类通过它按成员指针更新 JSON 中的状态。
  sql::Table<DataType> table_;
};

}  // namespace hf3fs::migration
