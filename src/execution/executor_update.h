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

#include <cstring>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "executor_abstract.h"
#include "index/ix.h"
#include "system/sm.h"

class UpdateExecutor : public AbstractExecutor {
   private:
    TabMeta tab_;
    std::vector<Condition> conds_;
    RmFileHandle *fh_;
    std::vector<Rid> rids_;
    std::string tab_name_;
    std::vector<SetClause> set_clauses_;
    SmManager *sm_manager_;

    void apply_set_clauses(RmRecord &record) {
        for (auto &clause : set_clauses_) {
            auto lhs_col = tab_.get_col(clause.lhs.col_name);
            const Value &rhs_val = clause.rhs;
            char *dest = record.data + lhs_col->offset;
            memset(dest, 0, lhs_col->len);
            if (lhs_col->type == TYPE_STRING) {
                size_t n = std::min(static_cast<size_t>(lhs_col->len), rhs_val.str_val.size());
                if (n > 0) memcpy(dest, rhs_val.str_val.data(), n);
            } else if (lhs_col->type == TYPE_INT) {
                int32_t v = (rhs_val.type == TYPE_INT) ? rhs_val.int_val
                                                       : static_cast<int32_t>(rhs_val.float_val);
                memcpy(dest, &v, sizeof(v));
            } else {
                float v = (rhs_val.type == TYPE_FLOAT) ? rhs_val.float_val
                                                       : static_cast<float>(rhs_val.int_val);
                memcpy(dest, &v, sizeof(v));
            }
        }
    }

   public:
    UpdateExecutor(SmManager *sm_manager, const std::string &tab_name, std::vector<SetClause> set_clauses,
                   std::vector<Condition> conds, std::vector<Rid> rids, Context *context) {
        sm_manager_ = sm_manager;
        tab_name_ = tab_name;
        set_clauses_ = set_clauses;
        tab_ = sm_manager_->db_.get_table(tab_name);
        fh_ = sm_manager_->fhs_.at(tab_name).get();
        conds_ = conds;
        rids_ = rids;
        context_ = context;
    }

    std::unique_ptr<RmRecord> Next() override {
        // Phase 1: build all new records and validate unique indexes first, so a
        // constraint violation leaves the table unchanged.
        std::vector<std::unique_ptr<RmRecord>> new_records;
        new_records.reserve(rids_.size());
        std::vector<std::vector<std::string>> old_keys(tab_.indexes.size());
        std::vector<std::vector<std::string>> new_keys(tab_.indexes.size());
        std::vector<std::set<std::string>> pending(tab_.indexes.size());

        for (size_t i = 0; i < rids_.size(); i++) {
            auto record = fh_->get_record(rids_[i], context_);
            old_keys.assign(tab_.indexes.size(), {});
            for (size_t k = 0; k < tab_.indexes.size(); k++) {
                old_keys[k].push_back(tab_.indexes[k].make_key(record->data));
            }
            apply_set_clauses(*record);
            for (size_t k = 0; k < tab_.indexes.size(); k++) {
                std::string nk = tab_.indexes[k].make_key(record->data);
                const std::string &ok = old_keys[k][0];
                if (nk != ok) {
                    auto name = sm_manager_->get_ix_manager()->get_index_name(tab_name_, tab_.indexes[k].cols);
                    auto *ih = sm_manager_->ihs_.at(name).get();
                    std::vector<Rid> found;
                    if (ih->get_value(nk.data(), &found, context_ ? context_->txn_ : nullptr)) {
                        for (auto &r : found) {
                            if (r != rids_[i]) throw RMDBError("Duplicate key for unique index");
                        }
                    }
                    if (pending[k].count(nk)) {
                        throw RMDBError("Duplicate key for unique index");
                    }
                    pending[k].insert(nk);
                }
            }
            new_records.push_back(std::move(record));
        }

        // Phase 2: apply updates and maintain indexes.
        if (context_ && context_->lock_mgr_ && context_->txn_)
            context_->lock_mgr_->lock_IX_on_table(context_->txn_, fh_->GetFd());
        for (size_t i = 0; i < rids_.size(); i++) {
            auto old_record = fh_->get_record(rids_[i], context_);
            if (context_ && context_->txn_) {
                context_->txn_->append_write_record(
                    new WriteRecord(WType::UPDATE_TUPLE, tab_name_, rids_[i], *old_record));
                if (context_->log_mgr_) {
                    auto* lr = new UpdateLogRecord(context_->txn_->get_transaction_id(), *old_record,
                                                   *new_records[i], rids_[i], tab_name_);
                    lr->prev_lsn_ = context_->txn_->get_prev_lsn();
                    lsn_t lsn = context_->log_mgr_->add_log_to_buffer(lr);
                    context_->txn_->set_prev_lsn(lsn);
                    context_->log_mgr_->flush_log_to_disk();
                    delete lr;
                }
            }
            for (size_t k = 0; k < tab_.indexes.size(); k++) {
                std::string ok = tab_.indexes[k].make_key(old_record->data);
                std::string nk = tab_.indexes[k].make_key(new_records[i]->data);
                if (ok == nk) continue;
                auto name = sm_manager_->get_ix_manager()->get_index_name(tab_name_, tab_.indexes[k].cols);
                auto *ih = sm_manager_->ihs_.at(name).get();
                ih->delete_entry(ok.data(), context_ ? context_->txn_ : nullptr);
                ih->insert_entry(nk.data(), rids_[i], context_ ? context_->txn_ : nullptr);
            }
            fh_->update_record(rids_[i], new_records[i]->data, context_);
        }
        return nullptr;
    }

    Rid &rid() override { return _abstract_rid; }

    virtual std::string getType() override { return "UpdataExecutor"; };
};
