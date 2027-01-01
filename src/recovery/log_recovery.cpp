/* Copyright (c) 2023 Renmin University of China
RMDB is licensed under Mulan PSL v2.
You can use this software according to the terms and conditions of the Mulan PSL v2.
You may obtain a copy of Mulan PSL v2 at:
        http://license.coscl.org.cn/MulanPSL2
THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
See the Mulan PSL v2 for more details. */

#include "log_recovery.h"

#include <unistd.h>

#include <string>

#include "index/ix.h"
#include "record/rm_scan.h"

/**
 * @description: analyze阶段：读取日志并判断每个事务是已提交、已回滚还是在崩溃时仍活跃
 */
void RecoveryManager::analyze() {
    log_records_.clear();
    committed_txns_.clear();
    aborted_txns_.clear();
    loser_txns_.clear();
    has_logs_ = false;

    int file_size = disk_manager_->get_file_size(LOG_FILE_NAME);
    if (file_size < LOG_HEADER_SIZE) return;
    std::vector<char> buf(static_cast<size_t>(file_size));
    int n = disk_manager_->read_log(buf.data(), file_size, 0);
    if (n < LOG_HEADER_SIZE) return;

    std::unordered_set<txn_id_t> seen;
    size_t pos = 0;
    while (pos + static_cast<size_t>(LOG_HEADER_SIZE) <= static_cast<size_t>(n)) {
        LogType type = *reinterpret_cast<const LogType*>(buf.data() + pos + OFFSET_LOG_TYPE);
        uint32_t len = *reinterpret_cast<const uint32_t*>(buf.data() + pos + OFFSET_LOG_TOT_LEN);
        if (len < static_cast<uint32_t>(LOG_HEADER_SIZE) || pos + len > static_cast<size_t>(n)) break;

        std::unique_ptr<LogRecord> rec;
        switch (type) {
            case LogType::begin: rec = std::make_unique<BeginLogRecord>(); break;
            case LogType::commit: rec = std::make_unique<CommitLogRecord>(); break;
            case LogType::ABORT: rec = std::make_unique<AbortLogRecord>(); break;
            case LogType::INSERT: rec = std::make_unique<InsertLogRecord>(); break;
            case LogType::DELETE: rec = std::make_unique<DeleteLogRecord>(); break;
            case LogType::UPDATE: rec = std::make_unique<UpdateLogRecord>(); break;
            default: pos += len; continue;
        }
        rec->deserialize(buf.data() + pos);

        txn_id_t tid = rec->log_tid_;
        if (type == LogType::commit) {
            committed_txns_.insert(tid);
        } else if (type == LogType::ABORT) {
            aborted_txns_.insert(tid);
        } else {
            seen.insert(tid);
        }
        log_records_.push_back(std::move(rec));
        pos += len;
    }

    for (txn_id_t tid : seen) {
        if (!committed_txns_.count(tid) && !aborted_txns_.count(tid)) {
            loser_txns_.insert(tid);
        }
    }
    has_logs_ = !log_records_.empty();
}

static RmFileHandle* lookup_table(SmManager* sm_manager, const char* name, size_t len) {
    if (name == nullptr) return nullptr;
    std::string tab_name(name, len);
    if (!sm_manager->db_.is_table(tab_name)) return nullptr;
    auto it = sm_manager->fhs_.find(tab_name);
    if (it == sm_manager->fhs_.end()) return nullptr;
    return it->second.get();
}

void RecoveryManager::apply_after_image(LogRecord* rec) {
    if (auto ins = dynamic_cast<InsertLogRecord*>(rec)) {
        RmFileHandle* fh = lookup_table(sm_manager_, ins->table_name_, ins->table_name_size_);
        if (!fh) return;
        fh->recovery_restore_record(ins->rid_, ins->insert_value_.data);
    } else if (auto del = dynamic_cast<DeleteLogRecord*>(rec)) {
        RmFileHandle* fh = lookup_table(sm_manager_, del->table_name_, del->table_name_size_);
        if (!fh) return;
        fh->recovery_delete_record(del->rid_);
    } else if (auto upd = dynamic_cast<UpdateLogRecord*>(rec)) {
        RmFileHandle* fh = lookup_table(sm_manager_, upd->table_name_, upd->table_name_size_);
        if (!fh) return;
        fh->recovery_restore_record(upd->rid_, upd->new_value_.data);
    }
}

void RecoveryManager::apply_before_image(LogRecord* rec) {
    if (auto ins = dynamic_cast<InsertLogRecord*>(rec)) {
        RmFileHandle* fh = lookup_table(sm_manager_, ins->table_name_, ins->table_name_size_);
        if (!fh) return;
        fh->recovery_delete_record(ins->rid_);
    } else if (auto del = dynamic_cast<DeleteLogRecord*>(rec)) {
        RmFileHandle* fh = lookup_table(sm_manager_, del->table_name_, del->table_name_size_);
        if (!fh) return;
        fh->recovery_restore_record(del->rid_, del->delete_value_.data);
    } else if (auto upd = dynamic_cast<UpdateLogRecord*>(rec)) {
        RmFileHandle* fh = lookup_table(sm_manager_, upd->table_name_, upd->table_name_size_);
        if (!fh) return;
        fh->recovery_restore_record(upd->rid_, upd->old_value_.data);
    }
}

/**
 * @description: 重做所有已提交事务的操作（按日志顺序）
 */
void RecoveryManager::redo() {
    if (!has_logs_) return;

    // Materialize any table pages that were allocated in memory but never
    // flushed before the crash, so redo can address them.
    std::vector<char> page_buf(PAGE_SIZE);
    for (auto& entry : sm_manager_->fhs_) {
        RmFileHandle* fh = entry.second.get();
        RmFileHdr hdr = fh->get_file_hdr();
        int fd = fh->GetFd();
        int expected = hdr.num_pages * PAGE_SIZE;
        std::string path = disk_manager_->get_file_name(fd);
        int fsize = disk_manager_->get_file_size(path);
        if (fsize < expected) {
            if (ftruncate(fd, expected) != 0) continue;
        }
        for (int pno = 1; pno < hdr.num_pages; ++pno) {
            disk_manager_->read_page(fd, pno, page_buf.data(), PAGE_SIZE);
            auto* ph = reinterpret_cast<RmPageHdr*>(page_buf.data() + Page::OFFSET_PAGE_HDR);
            if (ph->next_free_page_no == 0 && ph->num_records == 0) {
                ph->next_free_page_no = RM_NO_PAGE;
                disk_manager_->write_page(fd, pno, page_buf.data(), PAGE_SIZE);
            }
        }
    }

    for (auto& rec : log_records_) {
        txn_id_t tid = rec->log_tid_;
        if (aborted_txns_.count(tid)) continue;
        if (!committed_txns_.count(tid)) continue;
        apply_after_image(rec.get());
    }
}

void RecoveryManager::rebuild_indexes() {
    auto* ix_manager = sm_manager_->get_ix_manager();
    for (auto& entry : sm_manager_->fhs_) {
        const std::string& tab_name = entry.first;
        if (!sm_manager_->db_.is_table(tab_name)) continue;
        TabMeta& tab = sm_manager_->db_.get_table(tab_name);
        RmFileHandle* fh = entry.second.get();
        for (auto& index : tab.indexes) {
            auto name = ix_manager->get_index_name(tab_name, index.cols);
            auto it = sm_manager_->ihs_.find(name);
            if (it != sm_manager_->ihs_.end()) {
                ix_manager->close_index(it->second.get());
                sm_manager_->ihs_.erase(it);
            }
            if (ix_manager->exists(tab_name, index.cols)) {
                ix_manager->destroy_index(tab_name, index.cols);
            }
            ix_manager->create_index(tab_name, index.cols);
            auto ih = ix_manager->open_index(tab_name, index.cols);
            for (RmScan scan(fh); !scan.is_end(); scan.next()) {
                auto record = fh->get_record(scan.rid(), nullptr);
                std::string key = index.make_key(record->data);
                ih->insert_entry(key.data(), scan.rid(), nullptr);
            }
            // Flush and reopen so pages are clean on disk before the log is truncated.
            ix_manager->close_index(ih.get());
            sm_manager_->ihs_[name] = ix_manager->open_index(tab_name, index.cols);
        }
    }
}

/**
 * @description: 回滚崩溃时未完成的事务，重建索引并清空日志
 */
void RecoveryManager::undo() {
    if (!has_logs_) return;
    for (auto it = log_records_.rbegin(); it != log_records_.rend(); ++it) {
        LogRecord* rec = it->get();
        if (!loser_txns_.count(rec->log_tid_)) continue;
        apply_before_image(rec);
    }

    for (auto& entry : sm_manager_->fhs_) {
        entry.second->rebuild_free_list();
    }
    rebuild_indexes();
    for (auto& entry : sm_manager_->fhs_) {
        buffer_pool_manager_->flush_all_pages(entry.second->GetFd());
    }
    // The recovered state is now durable; start with a fresh log.
    ::truncate(LOG_FILE_NAME.c_str(), 0);
    log_records_.clear();
    has_logs_ = false;
}
