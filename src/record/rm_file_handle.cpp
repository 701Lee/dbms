/* Copyright (c) 2023 Renmin University of China
RMDB is licensed under Mulan PSL v2.
You can use this software according to the terms and conditions of the Mulan PSL v2.
You may obtain a copy of Mulan PSL v2 at:
        http://license.coscl.org.cn/MulanPSL2
THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
See the Mulan PSL v2 for more details. */

#include "rm_file_handle.h"

namespace {
// A fetched page must be released even when a bad RID or allocation throws.
struct Pin {
    BufferPoolManager *pool;
    PageId id;
    bool dirty = false;
    ~Pin() { pool->unpin_page(id, dirty); }
};

void check_slot(const RmPageHandle &page, const Rid &rid, bool require_present = true) {
    if (rid.slot_no < 0 || rid.slot_no >= page.file_hdr->num_records_per_page ||
        (require_present && !Bitmap::is_set(page.bitmap, rid.slot_no))) {
        throw RecordNotFoundError(rid.page_no, rid.slot_no);
    }
}
}

std::unique_ptr<RmRecord> RmFileHandle::get_record(const Rid &rid, Context *context) const {
    if (context && context->lock_mgr_ && context->txn_)
        context->lock_mgr_->lock_shared_on_record(context->txn_, rid, fd_);
    auto page = fetch_page_handle(rid.page_no);
    Pin pin{buffer_pool_manager_, page.page->get_page_id()};
    check_slot(page, rid);
    return std::make_unique<RmRecord>(file_hdr_.record_size, page.get_slot(rid.slot_no));
}

Rid RmFileHandle::insert_record(char *buf, Context *context) {
    if (context && context->lock_mgr_ && context->txn_)
        context->lock_mgr_->lock_IX_on_table(context->txn_, fd_);
    auto page = create_page_handle();
    Pin pin{buffer_pool_manager_, page.page->get_page_id()};
    int slot = Bitmap::first_bit(false, page.bitmap, file_hdr_.num_records_per_page);
    if (slot == file_hdr_.num_records_per_page) throw InternalError("Full page on free list");
    Rid new_rid{pin.id.page_no, slot};
    if (context && context->lock_mgr_ && context->txn_)
        context->lock_mgr_->lock_exclusive_on_record(context->txn_, new_rid, fd_);
    memcpy(page.get_slot(slot), buf, file_hdr_.record_size);
    Bitmap::set(page.bitmap, slot);
    if (++page.page_hdr->num_records == file_hdr_.num_records_per_page) {
        file_hdr_.first_free_page_no = page.page_hdr->next_free_page_no;
        page.page_hdr->next_free_page_no = RM_NO_PAGE;
    }
    pin.dirty = true;
    persist_file_hdr();
    return {pin.id.page_no, slot};
}

// Reinsert at an exact RID. The target may be in the middle of the free list.
void RmFileHandle::insert_record(const Rid &rid, char *buf) {
    auto page = fetch_page_handle(rid.page_no);
    Pin pin{buffer_pool_manager_, page.page->get_page_id()};
    check_slot(page, rid, false);
    if (!Bitmap::is_set(page.bitmap, rid.slot_no)) {
        if (page.page_hdr->num_records + 1 == file_hdr_.num_records_per_page) {
            int prev = file_hdr_.first_free_page_no;
            if (prev == rid.page_no) {
                file_hdr_.first_free_page_no = page.page_hdr->next_free_page_no;
            } else {
                for (int i = 0; i < file_hdr_.num_pages; ++i) {
                    if (prev == RM_NO_PAGE) throw InternalError("Missing free page");
                    auto other = fetch_page_handle(prev);
                    Pin guard{buffer_pool_manager_, other.page->get_page_id()};
                    if (other.page_hdr->next_free_page_no == rid.page_no) {
                        other.page_hdr->next_free_page_no = page.page_hdr->next_free_page_no;
                        guard.dirty = true;
                        break;
                    }
                    prev = other.page_hdr->next_free_page_no;
                    if (i + 1 == file_hdr_.num_pages) throw InternalError("Cyclic free list");
                }
            }
            page.page_hdr->next_free_page_no = RM_NO_PAGE;
        }
        Bitmap::set(page.bitmap, rid.slot_no);
        ++page.page_hdr->num_records;
    }
    memcpy(page.get_slot(rid.slot_no), buf, file_hdr_.record_size);
    pin.dirty = true;
    persist_file_hdr();
}

void RmFileHandle::delete_record(const Rid &rid, Context *context) {
    if (context && context->lock_mgr_ && context->txn_)
        context->lock_mgr_->lock_exclusive_on_record(context->txn_, rid, fd_);
    auto page = fetch_page_handle(rid.page_no);
    Pin pin{buffer_pool_manager_, page.page->get_page_id()};
    check_slot(page, rid);
    Bitmap::reset(page.bitmap, rid.slot_no);
    if (page.page_hdr->num_records-- == file_hdr_.num_records_per_page)
        release_page_handle(page);
    pin.dirty = true;
    persist_file_hdr();
}

void RmFileHandle::update_record(const Rid &rid, char *buf, Context *context) {
    if (context && context->lock_mgr_ && context->txn_)
        context->lock_mgr_->lock_exclusive_on_record(context->txn_, rid, fd_);
    auto page = fetch_page_handle(rid.page_no);
    Pin pin{buffer_pool_manager_, page.page->get_page_id()};
    check_slot(page, rid);
    memcpy(page.get_slot(rid.slot_no), buf, file_hdr_.record_size);
    pin.dirty = true;
}

void RmFileHandle::recovery_restore_record(const Rid &rid, const char *buf) {
    auto page = fetch_page_handle(rid.page_no);
    Pin pin{buffer_pool_manager_, page.page->get_page_id()};
    check_slot(page, rid, false);
    if (!Bitmap::is_set(page.bitmap, rid.slot_no)) {
        Bitmap::set(page.bitmap, rid.slot_no);
        page.page_hdr->num_records++;
    }
    memcpy(page.get_slot(rid.slot_no), buf, file_hdr_.record_size);
    pin.dirty = true;
}

void RmFileHandle::recovery_delete_record(const Rid &rid) {
    if (rid.slot_no < 0 || rid.slot_no >= file_hdr_.num_records_per_page) return;
    if (rid.page_no < RM_FIRST_RECORD_PAGE || rid.page_no >= file_hdr_.num_pages) return;
    auto page = fetch_page_handle(rid.page_no);
    Pin pin{buffer_pool_manager_, page.page->get_page_id()};
    if (!Bitmap::is_set(page.bitmap, rid.slot_no)) return;
    Bitmap::reset(page.bitmap, rid.slot_no);
    if (page.page_hdr->num_records > 0) page.page_hdr->num_records--;
    page.page_hdr->next_free_page_no = RM_NO_PAGE;
    pin.dirty = true;
}

void RmFileHandle::rebuild_free_list() {
    int prev = RM_NO_PAGE;
    for (int p = RM_FIRST_RECORD_PAGE; p < file_hdr_.num_pages; ++p) {
        auto page = fetch_page_handle(p);
        Pin pin{buffer_pool_manager_, page.page->get_page_id()};
        if (page.page_hdr->num_records < file_hdr_.num_records_per_page) {
            page.page_hdr->next_free_page_no = prev;
            prev = p;
        } else {
            page.page_hdr->next_free_page_no = RM_NO_PAGE;
        }
        pin.dirty = true;
    }
    file_hdr_.first_free_page_no = prev;
    persist_file_hdr();
}

RmPageHandle RmFileHandle::fetch_page_handle(int page_no) const {
    // Todo:
    // 使用缓冲池获取指定页面，并生成page_handle返回给上层
    // if page_no is invalid, throw PageNotExistError exception
    std::string file_name = disk_manager_->get_file_name(fd_);
    if (page_no < RM_FIRST_RECORD_PAGE || page_no >= file_hdr_.num_pages) {
        throw PageNotExistError(file_name ,page_no);
    }
    PageId page_id = {fd_, page_no};
    Page *page = buffer_pool_manager_->fetch_page(page_id);
    if (!page) throw InternalError("No free frame");
    return RmPageHandle(&file_hdr_, page);
}

/**
 * @description: 创建一个新的page handle
 * @return {RmPageHandle} 新的PageHandle
 */
RmPageHandle RmFileHandle::create_new_page_handle() {
    // Todo:
    // 1.使用缓冲池来创建一个新page
    // 2.更新page handle中的相关信息
    // 3.更新file_hdr_
    PageId page_id = {fd_, file_hdr_.num_pages + 1};
    Page *page = buffer_pool_manager_->new_page(&page_id);

    if (!page) throw InternalError("No free frame");
    RmPageHandle new_page_handle = RmPageHandle(&file_hdr_, page);
    new_page_handle.page_hdr->next_free_page_no = file_hdr_.first_free_page_no;
    new_page_handle.page_hdr->num_records = 0;
    Bitmap::init(new_page_handle.bitmap, file_hdr_.bitmap_size);

    file_hdr_.num_pages++;
    file_hdr_.first_free_page_no = page->get_page_id().page_no;
    persist_file_hdr();

    return new_page_handle;
}

/**
 * @brief 创建或获取一个空闲的page handle
 *
 * @return RmPageHandle 返回生成的空闲page handle
 * @note pin the page, remember to unpin it outside!
 */
RmPageHandle RmFileHandle::create_page_handle() {
    // Todo:
    // 1. 判断file_hdr_中是否还有空闲页
    //     1.1 没有空闲页：使用缓冲池来创建一个新page；可直接调用create_new_page_handle()
    //     1.2 有空闲页：直接获取第一个空闲页
    // 2. 生成page handle并返回给上层
    if (file_hdr_.first_free_page_no == INVALID_PAGE_ID) {
        return create_new_page_handle();
    }
    return fetch_page_handle(file_hdr_.first_free_page_no);
}

void RmFileHandle::release_page_handle(RmPageHandle &page_handle) {
    page_handle.page_hdr->next_free_page_no = file_hdr_.first_free_page_no;
    file_hdr_.first_free_page_no = page_handle.page->get_page_id().page_no;
}
