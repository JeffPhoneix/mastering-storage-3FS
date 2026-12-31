#include "client/blob_kv/lib/BlobKvLibTypes.h"

#include "client/blob_kv/ChunkStoreTypes.h"

namespace hf3fs::blob_kv::lib {

// Only StorageClient codes reach SDK callers: the storage client converts RPC and server errors into
// them and retries transient failures within the deadline, and BlobKV resolves CAS conflicts
// internally (persistent conflicts surface as Timeout).
// 仅按存储错误码分类，kTimeout 返回真，kStaleVersion 和未知码返回假，此处不发起重试。
bool isRetryable(int32_t code) noexcept { return isRetryableStorageError(code); }

}  // namespace hf3fs::blob_kv::lib
