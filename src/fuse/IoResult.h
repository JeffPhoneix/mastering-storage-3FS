#pragma once

#include <cstring>
#include <optional>
#include <vector>

#include "fbs/meta/Schema.h"

namespace hf3fs::lib::agent::detail {
// The caller must keep the read view stable while collecting and filling holes.
// 同一 userCtx 的片段须按文件偏移连续排列，合并期间读缓冲区须保持有效且可写。
template <typename Io>
void concatIoRes(bool read,
                 std::vector<ssize_t> &res,
                 const Io &ios,
                 bool allowHoles,
                 std::vector<bool> *hasChunkNotFound) {
  // 用负值表示尚无前一项，让首个合法下标也进入分组初始化。
  ssize_t lastIovIdx = -1;
  // 短结果先记作待定缺口，只有同一请求后面又出现数据才判为内部空洞。
  bool inHole = false;
  // 保存缺口起始片在 ios 中的位置，空值表示还未记录首片。
  std::optional<size_t> holeIo;
  // 记录起始片内已有数据的字节数，补零必须跳过这段有效前缀。
  size_t holeOff = 0;
  // 累计连续缺失的字节数，确认是内部空洞之前不计入返回长度。
  size_t holeSize = 0;
  // 当前片所属的原请求下标同时索引结果数组和可选缺块位图。
  ssize_t iovIdx = 0;
  // 依拆分顺序逐片消费结果，每轮结束记住当前下标，便于识别请求边界。
  for (size_t i = 0; i < ios.size(); ++i, lastIovIdx = iovIdx) {
    // 只读借用描述符，补零时修改的是它指向的数据区。
    const auto &io = ios[i];
    // 还原组批时编码的下标，上下文只作编号使用，不解引用。
    iovIdx = reinterpret_cast<ssize_t>(io.userCtx);
    // 切换请求时丢弃上一项未被后续数据证实的尾部缺口，保留短读或短写长度。
    if (lastIovIdx != iovIdx) {
      // 新请求不得沿用上一项的空洞判断。
      inHole = false;
      // 清除首片位置，避免跨请求修改前一缓冲区。
      holeIo.reset();
      // 首片内部的补零起点随请求重新计算。
      holeOff = 0;
      // 缺失字节只在同一原请求内累计。
      holeSize = 0;
    }
    // 默认本片未返回数据，读缺块分支沿用零长度参与缺口判断。
    uint32_t iolen = 0;
    // 先区分成功长度和状态码，成功返回零字节仍可能形成缺口。
    if (io.result.lengthInfo) {
      // 以存储实际报告的字节数判断有效前缀，不直接累加请求长度。
      iolen = *io.result.lengthInfo;
      XLOGF(DBG,
            "res[{}] {} before io[{}] {} io requests len {} reports len {} last iov idx {} in hole {}",
            iovIdx,
            (void *)&res[iovIdx],
            i,
            res[iovIdx],
            io.length,
            iolen,
            lastIovIdx,
            inHole);
      // 只有本项尚未失败且缺口之后同组又返回正长度，才能确认缺口位于数据内部。
      if (res[iovIdx] >= 0 && iolen > 0 && inHole && lastIovIdx == iovIdx) {
        // the front part of the data read from a chunk can never be part of a hole when anything is read from the chunk
        // storage server promises that, or how can it tell us that it only reads into the buffer from the middle?
        // so the hole size always ends at the last chunk end, and we can add it to res to calc the correct read size
        // and if the hole is not a hole, but the eof, the prev res will be the no. of bytes read from the file

        // 当前片的数据从片首开始，缺口止于前一片末尾，即使两片属于同一块也如此。
        const auto &lastIo = ios[i - 1];
        // 解包前片块号，供日志定位缺口所在文件和块。
        auto lastChunk = meta::ChunkId::unpack(lastIo.chunkId.data());
        // 解包当前块号，与前片的链和块一起记录恢复读写的位置。
        auto chunk = meta::ChunkId::unpack(io.chunkId.data());
        XLOGF(ERR,
              "found hole when {}ing inode id {}, hole starts before chunk idx {} chain id {} got {}_B in chunk "
              "idx {} / {} chain id {} after hole iov idx {} last iov idx {} hole io idx {} off in first io {} size {}",
              read ? "read" : "writ",
              lastChunk->inode().u64(),
              lastChunk->chunk(),
              lastIo.routingTarget.chainId,
              iolen,
              chunk->inode().u64(),
              chunk->chunk(),
              io.routingTarget.chainId,
              iovIdx,
              lastIovIdx,
              *holeIo,
              holeOff,
              holeSize);

        // handleRead 总是允许补内部空洞，IoRing 可用 HF3FS_IOR_FORBID_READ_HOLES 禁止。
        if (read && allowHoles) {  // zerofill the hole we found
          // 回到首个短片，不能从最后一个缺块的位置开始补。
          auto &hio = ios[*holeIo];
          // 仅清零首片未返回的后缀，保留存储已经写入的前缀。
          memset(hio.data + holeOff, 0, hio.length - holeOff);
          // holeSize -= hio.length - holeOff;
          // 遍历首片之后到当前片之前的全空片，当前片已有数据，必须排除。
          for (size_t j = *holeIo + 1; j < i; ++j) {
            // 按各片实际请求范围清零，避免暴露缓冲区原有内容。
            memset(ios[j].data, 0, ios[j].length);
          }

          // 补齐后才把整个缺口计入连续返回长度，当前片的数据另在循环末尾累加。
          res[iovIdx] += holeSize;

          // 结束这段缺口，当前片若也短读仍可开启下一段。
          inHole = false;  // out of hole now, but we may begin a new hole
          // 释放首片标记，让下一段从新的短片重新计算。
          holeIo = std::nullopt;
        // 写入出现内部间断或读请求禁止空洞时都不能返回拼接后的长度。
        } else {
          // 用专用负状态码替代之前累计的字节数，整项按失败交付。
          res[iovIdx] = -static_cast<ssize_t>(ClientAgentCode::kHoleInIoOutcome);
        }
      }
    // 仅将读缺块当作零字节片段，写缺块仍走普通错误分支。
    } else if (read && io.result.lengthInfo.error().code() == StorageClientCode::kChunkNotFound) {
      // 调用方可省略缺块位图，此时仍按短读规则合并。
      if (hasChunkNotFound) {
        // 即使已有负结果也记录缺块，快照超过配置的期限才触发查询，查到布局变化才按新布局重读。
        (*hasChunkNotFound)[iovIdx] = true;
      }
      XLOGF(DBG, "chunk #{} not found", i);
    // 其余失败按存储返回的状态码传给原请求。
    } else {
      XLOGF(DBG, "chunk #{} io failed {}", i, io.result.lengthInfo.error().describe());
      // 已有负结果时保留先前错误，避免后续片段覆盖原因。
      if (res[iovIdx] >= 0) {
        // 首次失败将累计长度替换为负状态码。
        res[iovIdx] = -static_cast<ssize_t>(io.result.lengthInfo.error().code());
      }
    }

    // 准备或合并阶段已失败的请求不能继续增加字节数。
    if (res[iovIdx] < 0) {
      // 跳过本片缺口和长度累计，循环更新表达式仍会保存当前请求下标。
      continue;
    }

    // 本片未覆盖请求的全部字节，先等待后续片判断是内部缺口还是尾部短结果。
    if (iolen < io.length) {  // shorter than expected
      // 记下未填满的片尾，暂不改动对应数据。
      inHole = true;
      // 只有一段缺口的第一片需要保存起点，连续空片不能覆盖它。
      if (!holeIo) {
        // 保存首次短结果的片下标，后续补零从此片开始。
        holeIo = i;
        // 从有效前缀之后开始补，整片缺失时该偏移为零。
        holeOff = iolen;
        // 新缺口独立计数，不重复累计已补过的字节。
        holeSize = 0;
      }
      // 每片只贡献未返回的部分，末尾仍未确认的缺口不会在这里补零。
      holeSize += io.length - iolen;
      // if (read && allowHoles) {  // partial read should mean chunk's not filled, or it should be an error
      //   iolen = io.length;
      // }
    }
    // 尾部缺口不计入本轮长度，读方另行决定补零范围，flushBuf 只在 flushAll 时续写短缺的后缀。
    res[iovIdx] += iolen;
  }
}

}  // namespace hf3fs::lib::agent::detail
