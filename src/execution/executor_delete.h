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

class DeleteExecutor : public AbstractExecutor {
   private:
    TabMeta tab_;                   // 表的元数据
    std::vector<Condition> conds_;  // delete的条件
    RmFileHandle *fh_;              // 表的数据文件句柄
    std::vector<Rid> rids_;         // 需要删除的记录的位置
    std::string tab_name_;          // 表名称
    SmManager *sm_manager_;

   public:
    DeleteExecutor(SmManager *sm_manager, const std::string &tab_name, std::vector<Condition> conds,
                   std::vector<Rid> rids, Context *context) {
        sm_manager_ = sm_manager;
        tab_name_ = tab_name;
        tab_ = sm_manager_->db_.get_table(tab_name);
        fh_ = sm_manager_->fhs_.at(tab_name).get();
        conds_ = conds;
        rids_ = rids;
        context_ = context;
    }

    std::unique_ptr<RmRecord> Next() override {
        if (context_ && context_->lock_mgr_ && context_->txn_)
            context_->lock_mgr_->lock_IX_on_table(context_->txn_, fh_->GetFd());
        for (auto rid : rids_) {
            auto record = fh_->get_record(rid, context_);
            if (context_ && context_->lock_mgr_ && context_->txn_)
                context_->lock_mgr_->lock_exclusive_on_record(context_->txn_, rid, fh_->GetFd());
            if (context_ && context_->txn_) {
                context_->txn_->append_write_record(new WriteRecord(WType::DELETE_TUPLE, tab_name_, rid, *record));
                if (context_->log_mgr_) {
                    auto* lr = new DeleteLogRecord(context_->txn_->get_transaction_id(), *record, rid, tab_name_);
                    lr->prev_lsn_ = context_->txn_->get_prev_lsn();
                    lsn_t lsn = context_->log_mgr_->add_log_to_buffer(lr);
                    context_->txn_->set_prev_lsn(lsn);
                    context_->log_mgr_->flush_log_to_disk();
                    delete lr;
                }
            }
            // Remove index entries before deleting the record.
            for (auto &index : tab_.indexes) {
                auto name = sm_manager_->get_ix_manager()->get_index_name(tab_name_, index.cols);
                auto *ih = sm_manager_->ihs_.at(name).get();
                std::string key = index.make_key(record->data);
                ih->delete_entry(key.data(), context_ ? context_->txn_ : nullptr);
            }
            fh_->delete_record(rid, context_);
        }
        return nullptr;
    }

    Rid &rid() override { return _abstract_rid; }

    std::string getType() override { return "DeleteExecutor"; };
};
