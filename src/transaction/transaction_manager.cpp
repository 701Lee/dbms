/* Copyright (c) 2023 Renmin University of China
RMDB is licensed under Mulan PSL v2.
You can use this software according to the terms and conditions of the Mulan PSL v2.
You may obtain a copy of Mulan PSL v2 at:
        http://license.coscl.org.cn/MulanPSL2
THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
See the Mulan PSL v2 for more details. */

#include "transaction_manager.h"

#include <memory>
#include <vector>

#include "index/ix.h"
#include "record/rm_file_handle.h"
#include "system/sm_manager.h"

std::unordered_map<txn_id_t, Transaction *> TransactionManager::txn_map = {};

/**
 * @description: 事务的开始方法
 */
Transaction *TransactionManager::begin(Transaction *txn, LogManager *log_manager) {
    (void)log_manager;
    if (txn == nullptr) {
        txn_id_t id = next_txn_id_++;
        txn = new Transaction(id);
        txn->set_state(TransactionState::GROWING);
        std::unique_lock<std::mutex> lock(latch_);
        txn_map[id] = txn;
        if (log_manager != nullptr) {
            auto* lr = new BeginLogRecord(id);
            lsn_t lsn = log_manager->add_log_to_buffer(lr);
            txn->set_prev_lsn(lsn);
            delete lr;
        }
    } else {
        std::unique_lock<std::mutex> lock(latch_);
        if (txn_map.find(txn->get_transaction_id()) == txn_map.end()) {
            txn_map[txn->get_transaction_id()] = txn;
        }
        if (txn->get_state() == TransactionState::DEFAULT) {
            txn->set_state(TransactionState::GROWING);
        }
    }
    return txn;
}

static void release_txn_resources(Transaction *txn, LockManager *lock_manager) {
    if (txn == nullptr) return;
    if (lock_manager != nullptr) {
        auto locks = txn->get_lock_set();
        std::vector<LockDataId> ids(locks->begin(), locks->end());
        for (auto &id : ids) lock_manager->unlock(txn, id);
        locks->clear();
    }
    auto writes = txn->get_write_set();
    for (auto *wr : *writes) delete wr;
    writes->clear();
}

/**
 * @description: 事务的提交方法
 */
void TransactionManager::commit(Transaction *txn, LogManager *log_manager) {
    if (txn == nullptr) return;
    if (log_manager != nullptr) {
        auto* lr = new CommitLogRecord(txn->get_transaction_id(), txn->get_prev_lsn());
        lsn_t lsn = log_manager->add_log_to_buffer(lr);
        txn->set_prev_lsn(lsn);
        log_manager->flush_log_to_disk();
        delete lr;
    }
    release_txn_resources(txn, lock_manager_);
    txn->set_state(TransactionState::COMMITTED);
}

/**
 * @description: 事务的终止（回滚）方法
 */
void TransactionManager::abort(Transaction *txn, LogManager *log_manager) {
    if (txn == nullptr) return;
    auto writes = txn->get_write_set();
    // Undo in reverse order.
    while (!writes->empty()) {
        WriteRecord *wr = writes->back();
        writes->pop_back();
        const std::string &tab_name = wr->GetTableName();
        Rid rid = wr->GetRid();
        TabMeta &tab = sm_manager_->db_.get_table(tab_name);
        RmFileHandle *fh = sm_manager_->fhs_.at(tab_name).get();

        auto index_handle = [&](const IndexMeta &index) {
            auto name = sm_manager_->get_ix_manager()->get_index_name(tab_name, index.cols);
            return sm_manager_->ihs_.at(name).get();
        };

        switch (wr->GetWriteType()) {
            case WType::INSERT_TUPLE: {
                auto cur = fh->get_record(rid, nullptr);
                for (auto &index : tab.indexes) {
                    auto *ih = index_handle(index);
                    std::string key = index.make_key(cur->data);
                    ih->delete_entry(key.data(), nullptr);
                }
                fh->delete_record(rid, nullptr);
                break;
            }
            case WType::DELETE_TUPLE: {
                RmRecord &old = wr->GetRecord();
                fh->insert_record(rid, old.data);
                for (auto &index : tab.indexes) {
                    auto *ih = index_handle(index);
                    std::string key = index.make_key(old.data);
                    ih->insert_entry(key.data(), rid, nullptr);
                }
                break;
            }
            case WType::UPDATE_TUPLE: {
                RmRecord &old = wr->GetRecord();
                auto cur = fh->get_record(rid, nullptr);
                for (auto &index : tab.indexes) {
                    std::string old_key = index.make_key(old.data);
                    std::string cur_key = index.make_key(cur->data);
                    if (old_key == cur_key) continue;
                    auto *ih = index_handle(index);
                    ih->delete_entry(cur_key.data(), nullptr);
                    ih->insert_entry(old_key.data(), rid, nullptr);
                }
                fh->update_record(rid, old.data, nullptr);
                break;
            }
        }
        delete wr;
    }
    if (log_manager != nullptr) {
        auto* lr = new AbortLogRecord(txn->get_transaction_id(), txn->get_prev_lsn());
        lsn_t lsn = log_manager->add_log_to_buffer(lr);
        txn->set_prev_lsn(lsn);
        log_manager->flush_log_to_disk();
        delete lr;
    }
    release_txn_resources(txn, lock_manager_);
    txn->set_state(TransactionState::ABORTED);
}
