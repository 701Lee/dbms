/* Copyright (c) 2023 Renmin University of China
RMDB is licensed under Mulan PSL v2.
You can use this software according to the terms and conditions of the Mulan PSL v2.
You may obtain a copy of Mulan PSL v2 at:
        http://license.coscl.org.cn/MulanPSL2
THIS SOFTWARE IS PROVIDED ON AN \"AS IS\" BASIS, WITHOUT WARRANTIES OF ANY KIND,
EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
See the Mulan PSL v2 for more details. */

#pragma once

#include <algorithm>
#include <cstring>
#include <memory>
#include <vector>

#include "index/ix.h"
#include "system/sm.h"

class SortExecutor : public AbstractExecutor {
   private:
    std::unique_ptr<AbstractExecutor> prev_;
    ColMeta cols_;                              // 排序键列元数据
    size_t tuple_num = 0;
    bool is_desc_ = false;
    std::vector<size_t> used_tuple;
    std::unique_ptr<RmRecord> current_tuple;
    std::vector<std::unique_ptr<RmRecord>> records_;
    size_t pos_ = 0;
    bool started_ = false;

    int compare_records(const RmRecord &a, const RmRecord &b) const {
        const char *pa = a.data + cols_.offset;
        const char *pb = b.data + cols_.offset;
        if (cols_.type == TYPE_INT) {
            int va, vb;
            memcpy(&va, pa, sizeof(int));
            memcpy(&vb, pb, sizeof(int));
            return (va < vb) ? -1 : ((va > vb) ? 1 : 0);
        } else if (cols_.type == TYPE_FLOAT) {
            float va, vb;
            memcpy(&va, pa, sizeof(float));
            memcpy(&vb, pb, sizeof(float));
            return (va < vb) ? -1 : ((va > vb) ? 1 : 0);
        } else {
            return memcmp(pa, pb, cols_.len);
        }
    }

   public:
    SortExecutor(std::unique_ptr<AbstractExecutor> prev, TabCol sel_cols, bool is_desc) {
        prev_ = std::move(prev);
        cols_ = prev_->get_col_offset(sel_cols);
        is_desc_ = is_desc;
        tuple_num = 0;
        used_tuple.clear();
    }

    const std::vector<ColMeta> &cols() const override { return prev_->cols(); }

    size_t tupleLen() const override { return prev_->tupleLen(); }

    std::string getType() override { return "SortExecutor"; }

    void beginTuple() override {
        records_.clear();
        pos_ = 0;
        started_ = true;
        for (prev_->beginTuple(); !prev_->is_end(); prev_->nextTuple()) {
            auto rec = prev_->Next();
            if (rec) records_.push_back(std::move(rec));
        }
        std::stable_sort(records_.begin(), records_.end(),
                         [&](const std::unique_ptr<RmRecord> &a, const std::unique_ptr<RmRecord> &b) {
                             int c = compare_records(*a, *b);
                             return is_desc_ ? (c > 0) : (c < 0);
                         });
        tuple_num = records_.size();
    }

    void nextTuple() override {
        if (pos_ < records_.size()) pos_++;
    }

    bool is_end() const override { return !started_ || pos_ >= records_.size(); }

    std::unique_ptr<RmRecord> Next() override {
        if (pos_ >= records_.size()) return nullptr;
        return std::make_unique<RmRecord>(*records_[pos_]);
    }

    Rid &rid() override { return _abstract_rid; }
};
