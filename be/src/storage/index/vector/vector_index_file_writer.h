// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#ifdef WITH_TENANN

#include <memory>
#include <string>

#include "base/hash/crc32c.h"
#include "base/string/slice.h"
#include "common/logging.h"
#include "common/status.h"
#include "fs/fs.h"
#include "storage/index/vector/vector_index_file_footer.h"
#include "tenann/store/index_file_writer.h"

namespace starrocks {

// Bridge StarRocks WritableFile to TenANN IndexFileWriter interface,
// enabling TenANN to write vector index files to remote storage (S3/HDFS/OSS).
//
// TenANN's IndexFileWriter interface returns void for Flush/Close, so we retain the
// first error internally and surface it via status(). For object storage (S3), a
// silent Close() failure would leave the uploaded object missing or incomplete, so
// callers must check status() after Close() and fail the write if it is not OK.
//
// Close() commits the .vi: it appends a VectorIndexFileFooter and closes the file. Only the caller closes it, once the
// whole index is written; tenann never does.
class VectorIndexFileWriter : public tenann::IndexFileWriter {
public:
    explicit VectorIndexFileWriter(std::unique_ptr<WritableFile> file)
            : _file(std::move(file)), _filename(_file->filename()) {}

    ~VectorIndexFileWriter() override = default;

    int64_t Write(const void* data, int64_t count) override {
        if (!_status.ok() || _file == nullptr) {
            return -1;
        }
        auto st = _file->append(Slice(static_cast<const char*>(data), count));
        if (!st.ok()) {
            _record_error(st);
            return -1;
        }
        _content_crc = crc32c::Extend(_content_crc, static_cast<const char*>(data), count);
        _content_length += count;
        return count;
    }

    // Does nothing: Close() commits the file, and syncs it on a file system. tenann's IVF-PQ writer flushes once the
    // index is written, but on an object store flushing is committing (OutputStreamAdapter closes the stream), after
    // which the footer could not be appended.
    void Flush() override {}

    // Appends the footer and closes the file. After a failed write it does neither, so the partial index is never
    // committed. Idempotent: WritableFile::close() on an already-closed file (EBADF on posix, repeated
    // CompleteMultipartUpload on S3) would otherwise fabricate a spurious error in _status.
    void Close() override {
        if (_closed) {
            return;
        }
        _closed = true;
        if (!_status.ok() || _file == nullptr) {
            return;
        }
        VectorIndexFileFooter footer{.content_length = _content_length, .content_crc32c = _content_crc};
        _record_error(_file->append(Slice(footer.encode())));
        if (_status.ok()) {
            _record_error(_file->close());
        }
    }

    // Aborts the file without committing it, for a build that failed: an object store drops an upload that is not
    // closed, while a file system that shows a file from the moment it is opened (HDFS, local disk) keeps the bytes
    // written so far, for the caller to remove. Returns how many bytes were handed to the file.
    uint64_t abort() {
        _closed = true;
        if (_file == nullptr) {
            return 0;
        }
        const uint64_t written = _file->size();
        _file.reset();
        return written;
    }

    const std::string& filename() const override { return _filename; }

    const Status& status() const { return _status; }

private:
    void _record_error(const Status& st) {
        if (!st.ok() && _status.ok()) {
            LOG(WARNING) << "VectorIndexFileWriter failure on " << _filename << ": " << st;
            _status = st;
        }
    }

    std::unique_ptr<WritableFile> _file;
    std::string _filename;
    Status _status;
    bool _closed = false;
    uint64_t _content_length = 0;
    uint32_t _content_crc = 0;
};

} // namespace starrocks

#else // !WITH_TENANN

namespace starrocks {
// Stub for non-TenANN builds so that unique_ptr<VectorIndexFileWriter> compiles.
class VectorIndexFileWriter {};
} // namespace starrocks

#endif
