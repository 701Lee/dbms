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

#include "executor_abstract.h"
#include "index/ix.h"
#include "system/sm.h"

class InsertExecutor : public AbstractExecutor {
   private:
    TabMeta tab_;                   // 表的元数据
    std::vector<Value> values_;     // 需要插入的数据
    RmFileHandle *fh_;              // 表的数据文件句柄
    std::string tab_name_;          // 表名称
    Rid rid_;                       // 插入的位置，由于系统默认插入时不指定位置，因此当前rid_在插入后才赋值
    SmManager *sm_manager_;

    IxIndexHandle *index_handle(const IndexMeta &index) {
        auto name = sm_manager_->get_ix_manager()->get_index_name(tab_name_, index.cols);
        return sm_manager_->ihs_.at(name).get();
    }

   public:
    InsertExecutor(SmManager *sm_manager, const std::string &tab_name, std::vector<Value> values, Context *context) {
        sm_manager_ = sm_manager;
        tab_ = sm_manager_->db_.get_table(tab_name);
        values_ = values;
        tab_name_ = tab_name;

        /* 目前只支持值列表的数量等于表中属性列的数量,后续可以进行修改 */
        if (values.size() != tab_.cols.size()) {
            throw InvalidValueCountError();
        }
        fh_ = sm_manager_->fhs_.at(tab_name).get();     // 当前表文件句柄的裸指针
        context_ = context;
    };

    std::unique_ptr<RmRecord> Next() override {
        // Make record buffer
        RmRecord rec(fh_->get_file_hdr().record_size);
        for (size_t i = 0; i < values_.size(); i++) {
            auto &col = tab_.cols[i];
            auto &val = values_[i];
            if (col.type != val.type) {
                throw IncompatibleTypeError(coltype2str(col.type), coltype2str(val.type));
            }
            val.init_raw(col.len);
            memcpy(rec.data + col.offset, val.raw->data, col.len);
        }

        auto txn = context_ ? context_->txn_ : nullptr;
        std::vector<std::pair<IxIndexHandle *, std::string>> entries;
        for (const auto &index : tab_.indexes) {
            auto *ih = index_handle(index);
            auto key = index.make_key(rec.data);
            std::vector<Rid> result;
            if (ih->get_value(key.data(), &result, txn))
                throw RMDBError("Duplicate key for unique index");
            entries.emplace_back(ih, std::move(key));
        }

        rid_ = fh_->insert_record(rec.data, context_);
        size_t inserted = 0;
        try {
            for (const auto &[ih, key] : entries) {
                if (ih->insert_entry(key.data(), rid_, txn) < 0)
                    throw RMDBError("Duplicate key for unique index");
                ++inserted;
            }
        } catch (...) {
            // A concurrent insert may have claimed a key since the pre-check.
            while (inserted) {
                auto &[ih, key] = entries[--inserted];
                ih->delete_entry(key.data(), txn);
            }
            fh_->delete_record(rid_, context_);
            throw;
        }
        if (context_ && context_->txn_) {
            context_->txn_->append_write_record(new WriteRecord(WType::INSERT_TUPLE, tab_name_, rid_));
            if (context_->log_mgr_) {
                auto* lr = new InsertLogRecord(context_->txn_->get_transaction_id(), rec, rid_, tab_name_);
                lr->prev_lsn_ = context_->txn_->get_prev_lsn();
                lsn_t lsn = context_->log_mgr_->add_log_to_buffer(lr);
                context_->txn_->set_prev_lsn(lsn);
                context_->log_mgr_->flush_log_to_disk();
                delete lr;
            }
        }
        return nullptr;
    }
    Rid &rid() override { return rid_; }

    std::string getType() override { return "InsertExecutor"; };
};
