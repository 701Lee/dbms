/* Copyright (c) 2023 Renmin University of China
RMDB is licensed under Mulan PSL v2.
You can use this software according to the terms and conditions of the Mulan PSL v2.
You may obtain a copy of Mulan PSL v2 at:
        http://license.coscl.org.cn/MulanPSL2
THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
See the Mulan PSL v2 for more details. */

#include "lock_manager.h"

#include "transaction/txn_defs.h"

namespace {
// Bitmask representation: IS=1, IX=2, S=4, X=8 (SIX = 2|4 = 6).
int to_mask(int mode) {
    // 0=SHARED, 1=EXLUCSIVE, 2=INTENTION_SHARED, 3=INTENTION_EXCLUSIVE, 4=S_IX
    switch (mode) {
        case 0: return 4;  // SHARED
        case 1: return 8;  // EXCLUSIVE
        case 2: return 1;  // IS
        case 3: return 2;  // IX
        case 4: return 6;  // SIX
    }
    return 8;
}
bool conflict_mask(int a, int b) {
    if (a == 0 || b == 0) return false;
    if ((a & 8) || (b & 8)) return true;
    if ((a & 2) && (b & 4)) return true;
    if ((a & 4) && (b & 2)) return true;
    if ((a & 6) == 6 && b != 1) return true;
    if ((b & 6) == 6 && a != 1) return true;
    return false;
}
int combine_mask(int a, int b) { return a | b; }
}  // namespace

bool LockManager::acquire(Transaction* txn, const LockDataId& data_id, LockMode mode) {
    if (txn == nullptr) return false;
    if (txn->get_state() == TransactionState::SHRINKING) {
        throw TransactionAbortException(txn->get_transaction_id(), AbortReason::LOCK_ON_SHIRINKING);
    }
    std::scoped_lock lock(latch_);
    auto &queue = lock_table_.try_emplace(data_id).first->second;

    int requested = to_mask(static_cast<int>(mode));
    LockRequest *own = nullptr;
    for (auto &req : queue.request_queue_) {
        if (req.txn_id_ == txn->get_transaction_id()) {
            own = &req;
            break;
        }
    }
    int target = own ? combine_mask(to_mask(static_cast<int>(own->lock_mode_)), requested) : requested;

    for (const auto &req : queue.request_queue_) {
        if (req.txn_id_ == txn->get_transaction_id()) continue;
        if (conflict_mask(target, to_mask(static_cast<int>(req.lock_mode_)))) {
            // No-wait: abort the requesting transaction.
            AbortReason reason = own ? AbortReason::UPGRADE_CONFLICT : AbortReason::DEADLOCK_PREVENTION;
            throw TransactionAbortException(txn->get_transaction_id(), reason);
        }
    }

    if (own != nullptr) {
        LockMode target_mode = own->lock_mode_;
        switch (target) {
            case 1: target_mode = LockMode::INTENTION_SHARED; break;
            case 2: target_mode = LockMode::INTENTION_EXCLUSIVE; break;
            case 4: target_mode = LockMode::SHARED; break;
            case 6: target_mode = LockMode::S_IX; break;
            case 8: target_mode = LockMode::EXLUCSIVE; break;
            default: break;
        }
        own->lock_mode_ = target_mode;
    } else {
        queue.request_queue_.emplace_back(txn->get_transaction_id(), mode);
        queue.request_queue_.back().granted_ = true;
        txn->get_lock_set()->insert(data_id);
    }
    return true;
}

bool LockManager::lock_shared_on_record(Transaction* txn, const Rid& rid, int tab_fd) {
    return acquire(txn, LockDataId(tab_fd, rid, LockDataType::RECORD), LockMode::SHARED);
}

bool LockManager::lock_exclusive_on_record(Transaction* txn, const Rid& rid, int tab_fd) {
    return acquire(txn, LockDataId(tab_fd, rid, LockDataType::RECORD), LockMode::EXLUCSIVE);
}

bool LockManager::lock_shared_on_table(Transaction* txn, int tab_fd) {
    return acquire(txn, LockDataId(tab_fd, LockDataType::TABLE), LockMode::SHARED);
}

bool LockManager::lock_exclusive_on_table(Transaction* txn, int tab_fd) {
    return acquire(txn, LockDataId(tab_fd, LockDataType::TABLE), LockMode::EXLUCSIVE);
}

bool LockManager::lock_IS_on_table(Transaction* txn, int tab_fd) {
    return acquire(txn, LockDataId(tab_fd, LockDataType::TABLE), LockMode::INTENTION_SHARED);
}

bool LockManager::lock_IX_on_table(Transaction* txn, int tab_fd) {
    return acquire(txn, LockDataId(tab_fd, LockDataType::TABLE), LockMode::INTENTION_EXCLUSIVE);
}

bool LockManager::unlock(Transaction* txn, LockDataId lock_data_id) {
    std::scoped_lock lock(latch_);
    auto it = lock_table_.find(lock_data_id);
    if (it == lock_table_.end()) return false;
    auto &queue = it->second.request_queue_;
    for (auto rit = queue.begin(); rit != queue.end(); ++rit) {
        if (txn == nullptr || rit->txn_id_ == txn->get_transaction_id()) {
            queue.erase(rit);
            break;
        }
    }
    if (queue.empty()) lock_table_.erase(it);
    return true;
}
