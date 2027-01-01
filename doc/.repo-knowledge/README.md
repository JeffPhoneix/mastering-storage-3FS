# 3FS 阅读资料

静态走读基线为 [d547caaa78](https://github.com/JeffPhoneix/mastering-storage-3FS/tree/d547caaa7873483688aff59253b2ed2630b49432)。源码链接指向本阅读分支，点击图片可放大。

[系统交互](../reading-code-guides/images/architecture.svg) · [独立组件图目录](../reading-code-guides/architecture.md#roles) · [分层总览](../reading-code-guides/images/layers.svg) · [源码判断索引](../reading-code-guides/architecture.md#questions) · [对象寿命](../reading-code-guides/classes.md)

给文件写入 12 KiB 时，先分开三个问题。**名字由 Meta 解释，链成员由 Mgmtd 发布，字节由 Storage 保存。** FUSE 先通过元数据路径取得文件身份和布局，普通数据写按客户端快照选择链头。管理服务不会替用户转发这 12 KiB。

覆盖 16 章中的 12 类角色。复用现有模块入口与源码摘录。角色按职责划分，可选路径以源码注册与配置为准。未运行服务、构建项目或推断生产环境状态。修改源码后先校验导读目录的 `source_refs.json`，再检查关联图与文中的判断。
