/* Copyright (c) 2023 Renmin University of China
RMDB is licensed under Mulan PSL v2.
You can use this software according to the terms and conditions of the Mulan PSL v2.
You may obtain a copy of Mulan PSL v2 at:
        http://license.coscl.org.cn/MulanPSL2
THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
See the Mulan PSL v2 for more details. */

#pragma once

#include "ix_defs.h"
#include "ix_index_handle.h"

// class IxIndexHandle;

// 用于遍历叶子结点
// 用于直接遍历叶子结点，而不用findleafpage来得到叶子结点
// Hold the tree latch while physical cursor positions are in use.
class IxScan : public RecScan {
    const IxIndexHandle *ih_;
    Iid iid_;  // 初始为lower（用于遍历的指针）
    Iid end_;  // 初始为upper
    std::unique_lock<std::recursive_mutex> lock_;

   public:
    IxScan(const IxIndexHandle *ih, const Iid &lower, const Iid &upper, BufferPoolManager *)
        : ih_(ih), iid_(lower), end_(upper), lock_(ih->root_latch_) {
        if (is_end()) lock_.unlock();
    }

    // Resolve both endpoints under the same latch that protects traversal.
    IxScan(const IxIndexHandle *ih, const char *lower_key, bool lower_exclusive,
           const char *upper_key, bool upper_exclusive, BufferPoolManager * /*bpm*/)
        : ih_(ih), lock_(ih->root_latch_) {
        const auto &header = *ih_->file_hdr_;
        int cmp = ix_compare(lower_key, upper_key, header.col_types_, header.col_lens_);
        if (cmp > 0 || (cmp == 0 && (lower_exclusive || upper_exclusive))) {
            iid_ = end_ = ih_->leaf_end();
            lock_.unlock();
            return;
        }
        iid_ = ih->bound(lower_key, lower_exclusive);
        end_ = ih->bound(upper_key, !upper_exclusive);
        if (is_end()) lock_.unlock();
    }

    void next() override;

    bool is_end() const override { return iid_ == end_; }

    Rid rid() const override;

    const Iid &iid() const { return iid_; }
};