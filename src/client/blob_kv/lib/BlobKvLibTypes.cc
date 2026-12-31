#include "client/blob_kv/lib/BlobKvLibTypes.h"

#include "client/blob_kv/ChunkStoreTypes.h"

namespace hf3fs::blob_kv::lib {

// Only StorageClient codes reach SDK callers: the storage client converts RPC and server errors into
// them and retries transient failures within the deadline, and BlobKV resolves CAS conflicts
// internally (persistent conflicts surface as Timeout).
// 沿用存储层的暂时性错误清单，超时或限流等返回真，未列出的代码返回假，此处不发起重试。
bool isRetryable(int32_t code) noexcept { return isRetryableStorageError(code); }

}  // namespace hf3fs::blob_kv::lib
