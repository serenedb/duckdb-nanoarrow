//===----------------------------------------------------------------------===//
//                         DuckDB - nanoarrow
//
// ipc/codecs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types/value.hpp"
#include "nanoarrow/nanoarrow_ipc.hpp"

namespace duckdb {

class ClientContext;
namespace ext_nanoarrow {

//! How the bodies of RecordBatch messages are compressed when writing Arrow IPC
struct ArrowIpcCompressionOptions {
  ArrowIpcCompressionType type = NANOARROW_IPC_COMPRESSION_TYPE_NONE;
  optional<int64_t> level;

  //! Applies a COMPRESSION or COMPRESSION_LEVEL option, returns false for any other name
  bool TrySetOption(const string& name, const Value& value);
  //! Throws if the level does not fit the codec, call once all are set
  void Validate() const;
};

//! Creates an IPC decoder that decompresses zstd and lz4 bodies
nanoarrow::ipc::UniqueDecoder NewDuckDBArrowDecoder();

void SetArrowIpcDecoderSizesOnly(ArrowIpcDecoder& decoder);

//! Makes an IPC encoder compress bodies
void SetArrowIpcEncoderCompression(ArrowIpcEncoder& encoder,
                                   const ArrowIpcCompressionOptions& options,
                                   optional_ptr<ClientContext> context);

}  // namespace ext_nanoarrow
}  // namespace duckdb
