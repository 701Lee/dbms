/* Copyright (c) 2023 Renmin University of China
RMDB is licensed under Mulan PSL v2.
You can use this software according to the terms and conditions of the Mulan PSL v2.
You may obtain a copy of Mulan PSL v2 at:
        http://license.coscl.org.cn/MulanPSL2
THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
See the Mulan PSL v2 for more details. */

#include "ix_index_handle.h"

#include <algorithm>
#include <cstring>
#include <string>

#include "ix_scan.h"

namespace {

int key_cmp(const IxFileHdr *hdr, const char *a, const char *b) {
    return ix_compare(a, b, hdr->col_types_, hdr->col_lens_);
}

}  // namespace

/**
 * @brief 在当前node中查找第一个>=target的key_idx（upper=false）或第一个>target的key_idx（upper=true）
 */
int IxNodeHandle::bound(const char *target, bool upper) const {
    int lo = 0;
    int hi = page_hdr->num_key;
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        int cmp = key_cmp(file_hdr, get_key(mid), target);
        if (cmp < 0 || (upper && cmp == 0)) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    return lo;
}

int IxNodeHandle::lower_bound(const char *target) const {
    return bound(target, false);
}

int IxNodeHandle::upper_bound(const char *target) const {
    return bound(target, true);
}

bool IxNodeHandle::leaf_lookup(const char *key, Rid **value) {
    int pos = lower_bound(key);
    if (pos < get_size() && key_cmp(file_hdr, get_key(pos), key) == 0) {
        *value = get_rid(pos);
        return true;
    }
    return false;
}

page_id_t IxNodeHandle::internal_lookup(const char *key) {
    // Each entry stores the minimum key of its child subtree.
    int pos = upper_bound(key) - 1;
    if (pos < 0) pos = 0;
    if (pos >= get_size()) pos = get_size() - 1;
    assert(pos >= 0 && pos < get_size());
    return value_at(pos);
}

void IxNodeHandle::insert_pairs(int pos, const char *key, const Rid *rid, int n) {
    if (pos < 0 || pos > get_size() || n < 0) {
        throw InternalError("IxNodeHandle::insert_pairs invalid position");
    }
    assert(get_size() + n <= get_max_size());
    int len = file_hdr->col_tot_len_;
    int tail = get_size() - pos;
    if (tail > 0) {
        memmove(get_key(pos + n), get_key(pos), static_cast<size_t>(tail) * len);
        memmove(get_rid(pos + n), get_rid(pos), static_cast<size_t>(tail) * sizeof(Rid));
    }
    if (n > 0) {
        memmove(get_key(pos), key, static_cast<size_t>(n) * len);
        memmove(get_rid(pos), rid, static_cast<size_t>(n) * sizeof(Rid));
    }
    set_size(get_size() + n);
}

int IxNodeHandle::insert(const char *key, const Rid &value) {
    int pos = lower_bound(key);
    if (pos < get_size() && key_cmp(file_hdr, get_key(pos), key) == 0) {
        return get_size();
    }
    insert_pair(pos, key, value);
    return get_size();
}

void IxNodeHandle::erase_pair(int pos) {
    assert(pos >= 0 && pos < get_size());
    int len = file_hdr->col_tot_len_;
    int tail = get_size() - pos - 1;
    if (tail > 0) {
        memmove(get_key(pos), get_key(pos + 1), static_cast<size_t>(tail) * len);
        memmove(get_rid(pos), get_rid(pos + 1), static_cast<size_t>(tail) * sizeof(Rid));
    }
    set_size(get_size() - 1);
}

int IxNodeHandle::remove(const char *key) {
    int pos = lower_bound(key);
    if (pos < get_size() && key_cmp(file_hdr, get_key(pos), key) == 0) {
        erase_pair(pos);
    }
    return get_size();
}

IxIndexHandle::IxIndexHandle(DiskManager *disk_manager, BufferPoolManager *buffer_pool_manager, int fd)
    : disk_manager_(disk_manager), buffer_pool_manager_(buffer_pool_manager), fd_(fd) {
    char buf[PAGE_SIZE]{};
    disk_manager_->read_page(fd, IX_FILE_HDR_PAGE, buf, PAGE_SIZE);
    file_hdr_ = new IxFileHdr();
    file_hdr_->deserialize(buf);
    // Page allocation must continue after the last page that was ever allocated.
    // num_pages_ is kept as a high-water mark so it stays valid after reopen.
    int next_page_no = std::max(file_hdr_->num_pages_, IX_INIT_NUM_PAGES);
    disk_manager_->set_fd2pageno(fd, next_page_no);
}

/**
 * @brief 用于查找指定键所在的叶子结点
 * @note caller must unpin and delete the returned node.
 */
std::pair<IxNodeHandle *, bool> IxIndexHandle::find_leaf_page(const char *key, Operation operation,
                                                            Transaction *transaction, bool find_first) {
    (void)operation;
    (void)transaction;
    page_id_t page_no = file_hdr_->root_page_;
    IxNodeHandle *node = fetch_node(page_no);
    while (!node->is_leaf_page()) {
        page_id_t child = find_first ? node->value_at(0) : node->internal_lookup(key);
        buffer_pool_manager_->unpin_page(node->get_page_id(), false);
        delete node;
        node = fetch_node(child);
    }
    return std::make_pair(node, false);
}

bool IxIndexHandle::get_value(const char *key, std::vector<Rid> *result, Transaction *transaction) {
    std::scoped_lock lock(root_latch_);
    if (is_empty()) return false;
    auto [leaf, root_is_latched] = find_leaf_page(key, Operation::FIND, transaction);
    (void)root_is_latched;
    Rid *value = nullptr;
    bool found = leaf->leaf_lookup(key, &value);
    Rid rid{};
    if (found) rid = *value;
    buffer_pool_manager_->unpin_page(leaf->get_page_id(), false);
    delete leaf;
    if (found) result->push_back(rid);
    return found;
}

IxNodeHandle *IxIndexHandle::split(IxNodeHandle *node) {
    IxNodeHandle *new_node = create_node();
    new_node->page_hdr->next_free_page_no = IX_NO_PAGE;
    new_node->page_hdr->parent = node->get_parent_page_no();
    new_node->page_hdr->num_key = 0;
    new_node->page_hdr->is_leaf = node->is_leaf_page();
    new_node->page_hdr->prev_leaf = IX_NO_PAGE;
    new_node->page_hdr->next_leaf = IX_NO_PAGE;

    int n = node->get_size();
    int mid = n / 2;
    int right_n = n - mid;
    new_node->insert_pairs(0, node->get_key(mid), node->get_rid(mid), right_n);
    node->set_size(mid);

    if (node->is_leaf_page()) {
        page_id_t old_next = node->get_next_leaf();
        new_node->set_prev_leaf(node->get_page_no());
        new_node->set_next_leaf(old_next);
        node->set_next_leaf(new_node->get_page_no());

        IxNodeHandle *next_leaf = fetch_node(old_next);
        next_leaf->set_prev_leaf(new_node->get_page_no());
        buffer_pool_manager_->unpin_page(next_leaf->get_page_id(), true);
        delete next_leaf;

        if (file_hdr_->last_leaf_ == node->get_page_no()) {
            file_hdr_->last_leaf_ = new_node->get_page_no();
        }
    } else {
        for (int i = 0; i < new_node->get_size(); ++i) {
            maintain_child(new_node, i);
        }
    }
    return new_node;
}

void IxIndexHandle::insert_into_parent(IxNodeHandle *old_node, const char *key, IxNodeHandle *new_node,
                                     Transaction *transaction) {
    page_id_t parent_no = old_node->get_parent_page_no();
    if (parent_no == IX_NO_PAGE) {
        // old_node was the root: create a new root above old_node and new_node.
        IxNodeHandle *root = create_node();
        root->page_hdr->next_free_page_no = IX_NO_PAGE;
        root->page_hdr->parent = IX_NO_PAGE;
        root->page_hdr->num_key = 0;
        root->page_hdr->is_leaf = false;
        root->page_hdr->prev_leaf = IX_NO_PAGE;
        root->page_hdr->next_leaf = IX_NO_PAGE;
        root->insert_pair(0, old_node->get_key(0), Rid{old_node->get_page_no(), -1});
        root->insert_pair(1, key, Rid{new_node->get_page_no(), -1});
        old_node->set_parent_page_no(root->get_page_no());
        new_node->set_parent_page_no(root->get_page_no());
        file_hdr_->root_page_ = root->get_page_no();
        buffer_pool_manager_->unpin_page(root->get_page_id(), true);
        delete root;
        return;
    }

    IxNodeHandle *parent = fetch_node(parent_no);
    int child_index = -1;
    for (int i = 0; i < parent->get_size(); ++i) {
        if (parent->value_at(i) == old_node->get_page_no()) {
            child_index = i;
            break;
        }
    }
    assert(child_index >= 0);
    parent->insert_pair(child_index + 1, key, Rid{new_node->get_page_no(), -1});
    new_node->set_parent_page_no(parent_no);

    if (parent->get_size() == parent->get_max_size()) {
        IxNodeHandle *new_parent = split(parent);
        insert_into_parent(parent, new_parent->get_key(0), new_parent, transaction);
        buffer_pool_manager_->unpin_page(new_parent->get_page_id(), true);
        delete new_parent;
    }
    buffer_pool_manager_->unpin_page(parent->get_page_id(), true);
    delete parent;
}

page_id_t IxIndexHandle::insert_entry(const char *key, const Rid &value, Transaction *transaction) {
    std::scoped_lock lock(root_latch_);
    auto [leaf, root_is_latched] = find_leaf_page(key, Operation::INSERT, transaction);
    (void)root_is_latched;

    Rid *existing = nullptr;
    if (leaf->leaf_lookup(key, &existing)) {
        buffer_pool_manager_->unpin_page(leaf->get_page_id(), false);
        delete leaf;
        return IX_NO_PAGE;
    }

    int pos = leaf->lower_bound(key);
    leaf->insert_pair(pos, key, value);
    if (leaf->get_parent_page_no() != IX_NO_PAGE) {
        maintain_parent(leaf);
    }
    page_id_t leaf_page_no = leaf->get_page_no();

    if (leaf->get_size() == leaf->get_max_size()) {
        IxNodeHandle *new_node = split(leaf);
        if (pos >= leaf->get_size()) leaf_page_no = new_node->get_page_no();
        insert_into_parent(leaf, new_node->get_key(0), new_node, transaction);
        buffer_pool_manager_->unpin_page(new_node->get_page_id(), true);
        delete new_node;
    }
    buffer_pool_manager_->unpin_page(leaf->get_page_id(), true);
    delete leaf;
    return leaf_page_no;
}

bool IxIndexHandle::delete_entry(const char *key, Transaction *transaction) {
    std::scoped_lock lock(root_latch_);
    if (is_empty()) return false;
    auto [leaf, root_is_latched] = find_leaf_page(key, Operation::DELETE, transaction);
    (void)root_is_latched;
    Rid *value = nullptr;
    if (!leaf->leaf_lookup(key, &value)) {
        buffer_pool_manager_->unpin_page(leaf->get_page_id(), false);
        delete leaf;
        return false;
    }
    leaf->remove(key);
    coalesce_or_redistribute(leaf, transaction, nullptr);
    return true;
}

bool IxIndexHandle::coalesce_or_redistribute(IxNodeHandle *node, Transaction *transaction, bool *root_is_latched) {
    if (node->is_root_page()) {
        PageId old_id = node->get_page_id();
        bool delete_root = adjust_root(node);
        if (delete_root) release_node_handle(*node);
        buffer_pool_manager_->unpin_page(old_id, true);
        delete node;
        if (delete_root) {
            if (!buffer_pool_manager_->delete_page(old_id)) {
                throw InternalError("Failed to delete old root index page");
            }
            return true;
        }
        return false;
    }

    if (node->get_size() >= node->get_min_size()) {
        maintain_parent(node);
        buffer_pool_manager_->unpin_page(node->get_page_id(), true);
        delete node;
        return false;
    }

    // Underflow: pick a sibling (prefer left).
    page_id_t parent_no = node->get_parent_page_no();
    IxNodeHandle *parent = fetch_node(parent_no);
    int index = -1;
    for (int i = 0; i < parent->get_size(); ++i) {
        if (parent->value_at(i) == node->get_page_no()) {
            index = i;
            break;
        }
    }
    assert(index >= 0);
    int neighbor_index = (index > 0) ? index - 1 : index + 1;
    assert(neighbor_index >= 0 && neighbor_index < parent->get_size());
    IxNodeHandle *neighbor = fetch_node(parent->value_at(neighbor_index));

    if (node->get_size() + neighbor->get_size() >= 2 * node->get_min_size()) {
        redistribute(neighbor, node, parent, index);
        if (index == 0) maintain_parent(parent);
        buffer_pool_manager_->unpin_page(neighbor->get_page_id(), true);
        delete neighbor;
        buffer_pool_manager_->unpin_page(parent->get_page_id(), true);
        delete parent;
        buffer_pool_manager_->unpin_page(node->get_page_id(), true);
        delete node;
        return false;
    }

    return coalesce(&neighbor, &node, &parent, index, transaction, root_is_latched);
}

bool IxIndexHandle::adjust_root(IxNodeHandle *old_root_node) {
    if (old_root_node->is_leaf_page()) {
        // An empty root leaf is a valid empty tree; keep the page.
        return false;
    }
    if (old_root_node->get_size() == 1) {
        page_id_t child_no = old_root_node->value_at(0);
        IxNodeHandle *child = fetch_node(child_no);
        child->set_parent_page_no(IX_NO_PAGE);
        buffer_pool_manager_->unpin_page(child->get_page_id(), true);
        delete child;
        file_hdr_->root_page_ = child_no;
        return true;
    }
    return false;
}

void IxIndexHandle::redistribute(IxNodeHandle *neighbor_node, IxNodeHandle *node, IxNodeHandle *parent, int index) {
    if (index == 0) {
        // node(left) ... neighbor(right): move neighbor's first entry to node's end.
        node->insert_pair(node->get_size(), neighbor_node->get_key(0), *neighbor_node->get_rid(0));
        neighbor_node->erase_pair(0);
        if (!node->is_leaf_page()) {
            maintain_child(node, node->get_size() - 1);
        }
        parent->set_key(index, node->get_key(0));
        parent->set_key(index + 1, neighbor_node->get_key(0));
    } else {
        // neighbor(left) ... node(right): move neighbor's last entry to node's head.
        int last = neighbor_node->get_size() - 1;
        node->insert_pair(0, neighbor_node->get_key(last), *neighbor_node->get_rid(last));
        neighbor_node->erase_pair(last);
        if (!node->is_leaf_page()) {
            maintain_child(node, 0);
        }
        parent->set_key(index, node->get_key(0));
        parent->set_key(index - 1, neighbor_node->get_key(0));
    }
}

bool IxIndexHandle::coalesce(IxNodeHandle **neighbor_node, IxNodeHandle **node, IxNodeHandle **parent, int index,
                             Transaction *transaction, bool *root_is_latched) {
    IxNodeHandle *neighbor = *neighbor_node;
    IxNodeHandle *n = *node;
    IxNodeHandle *par = *parent;

    IxNodeHandle *left;
    IxNodeHandle *right;
    int left_index;
    int right_index;
    if (index == 0) {
        // node is the left child, neighbor is its right sibling.
        left = n;
        right = neighbor;
        left_index = 0;
        right_index = 1;
    } else {
        // neighbor is the left sibling, node is the right child.
        left = neighbor;
        right = n;
        left_index = index - 1;
        right_index = index;
    }

    int right_size = right->get_size();
    left->insert_pairs(left->get_size(), right->get_key(0), right->get_rid(0), right_size);

    if (right->is_leaf_page()) {
        page_id_t right_next = right->get_next_leaf();
        left->set_next_leaf(right_next);
        IxNodeHandle *next = fetch_node(right_next);
        next->set_prev_leaf(left->get_page_no());
        buffer_pool_manager_->unpin_page(next->get_page_id(), true);
        delete next;
        if (file_hdr_->last_leaf_ == right->get_page_no()) {
            file_hdr_->last_leaf_ = left->get_page_no();
        }
    } else {
        for (int i = left->get_size() - right_size; i < left->get_size(); ++i) {
            maintain_child(left, i);
        }
    }

    par->erase_pair(right_index);
    par->set_key(left_index, left->get_key(0));

    PageId right_id = right->get_page_id();
    release_node_handle(*right);
    buffer_pool_manager_->unpin_page(left->get_page_id(), true);
    buffer_pool_manager_->unpin_page(right_id, true);
    delete neighbor;
    delete n;
    *neighbor_node = nullptr;
    *node = nullptr;
    if (!buffer_pool_manager_->delete_page(right_id)) {
        throw InternalError("Failed to delete merged index page");
    }

    bool parent_deleted = coalesce_or_redistribute(par, transaction, root_is_latched);
    *parent = nullptr;
    return parent_deleted;
}

Iid IxIndexHandle::bound(const char *key, bool upper) const {
    if (is_empty()) {
        return leaf_end();
    }
    page_id_t page_no = file_hdr_->root_page_;
    IxNodeHandle *node = fetch_node(page_no);
    while (!node->is_leaf_page()) {
        page_id_t child = node->internal_lookup(key);
        buffer_pool_manager_->unpin_page(node->get_page_id(), false);
        delete node;
        node = fetch_node(child);
    }
    int slot = upper ? node->upper_bound(key) : node->lower_bound(key);
    int size = node->get_size();
    page_id_t leaf_no = node->get_page_no();
    page_id_t next_leaf = node->get_next_leaf();
    buffer_pool_manager_->unpin_page(node->get_page_id(), false);
    delete node;

    if (slot >= size) {
        if (leaf_no == file_hdr_->last_leaf_ || next_leaf == IX_LEAF_HEADER_PAGE) {
            return leaf_end();
        }
        return Iid{next_leaf, 0};
    }
    return Iid{leaf_no, slot};
}

Iid IxIndexHandle::lower_bound(const char *key) {
    std::scoped_lock lock(root_latch_);
    return bound(key, false);
}

Iid IxIndexHandle::upper_bound(const char *key) {
    std::scoped_lock lock(root_latch_);
    return bound(key, true);
}

Rid IxIndexHandle::get_rid(const Iid &iid) const {
    std::scoped_lock lock(root_latch_);
    IxNodeHandle *node = fetch_node(iid.page_no);
    if (iid.slot_no < 0 || iid.slot_no >= node->get_size()) {
        buffer_pool_manager_->unpin_page(node->get_page_id(), false);
        delete node;
        throw IndexEntryNotFoundError();
    }
    Rid rid = *node->get_rid(iid.slot_no);
    buffer_pool_manager_->unpin_page(node->get_page_id(), false);
    delete node;
    return rid;
}

Iid IxIndexHandle::leaf_end() const {
    std::scoped_lock lock(root_latch_);
    IxNodeHandle *node = fetch_node(file_hdr_->last_leaf_);
    Iid iid = {.page_no = file_hdr_->last_leaf_, .slot_no = node->get_size()};
    buffer_pool_manager_->unpin_page(node->get_page_id(), false);
    delete node;
    return iid;
}

Iid IxIndexHandle::leaf_begin() const {
    std::scoped_lock lock(root_latch_);
    Iid iid = {.page_no = file_hdr_->first_leaf_, .slot_no = 0};
    return iid;
}

// A rejected page layout must not leave the frame pinned.
static IxNodeHandle *wrap_page(BufferPoolManager *pool, const IxFileHdr *header, Page *page) {
    try {
        return new IxNodeHandle(header, page);
    } catch (...) {
        pool->unpin_page(page->get_page_id(), false);
        throw;
    }
}

IxNodeHandle *IxIndexHandle::fetch_node(int page_no) const {
    Page *page = buffer_pool_manager_->fetch_page(PageId{fd_, page_no});
    if (page == nullptr) {
        throw InternalError("Buffer pool out of frames while fetching index page");
    }
    return wrap_page(buffer_pool_manager_, file_hdr_, page);
}

IxNodeHandle *IxIndexHandle::create_node() {
    if (file_hdr_->first_free_page_no_ != IX_NO_PAGE) {
        auto node = fetch_node(file_hdr_->first_free_page_no_);
        file_hdr_->first_free_page_no_ = node->page_hdr->next_free_page_no;
        *node->page_hdr = {IX_NO_PAGE, IX_NO_PAGE, 0, false, IX_NO_PAGE, IX_NO_PAGE};
        return node;
    }
    file_hdr_->num_pages_++;

    PageId new_page_id = {.fd = fd_, .page_no = INVALID_PAGE_ID};
    Page *page = buffer_pool_manager_->new_page(&new_page_id);
    if (page == nullptr) {
        file_hdr_->num_pages_--;
        throw InternalError("Buffer pool out of frames while creating index page");
    }
    return wrap_page(buffer_pool_manager_, file_hdr_, page);
}

void IxIndexHandle::maintain_parent(IxNodeHandle *node) {
    int len = file_hdr_->col_tot_len_;
    page_id_t cur_page = node->get_page_no();
    page_id_t parent_no = node->get_parent_page_no();
    if (parent_no == IX_NO_PAGE) return;

    std::string first_key(node->get_key(0), static_cast<size_t>(len));
    while (parent_no != IX_NO_PAGE) {
        IxNodeHandle *parent = fetch_node(parent_no);
        int rank = -1;
        for (int i = 0; i < parent->get_size(); ++i) {
            if (parent->value_at(i) == cur_page) {
                rank = i;
                break;
            }
        }
        assert(rank >= 0);
        if (memcmp(parent->get_key(rank), first_key.data(), static_cast<size_t>(len)) == 0) {
            buffer_pool_manager_->unpin_page(parent->get_page_id(), false);
            delete parent;
            break;
        }
        parent->set_key(rank, first_key.data());
        page_id_t grandparent = parent->get_parent_page_no();
        page_id_t this_page = parent->get_page_no();
        bool propagate = (rank == 0);
        buffer_pool_manager_->unpin_page(parent->get_page_id(), true);
        delete parent;
        if (!propagate) break;
        cur_page = this_page;
        parent_no = grandparent;
    }
}

void IxIndexHandle::release_node_handle(IxNodeHandle &node) {
    // Keep num_pages_ as the physical file size across merges and reopen.
    node.page_hdr->next_free_page_no = file_hdr_->first_free_page_no_;
    file_hdr_->first_free_page_no_ = node.get_page_no();
}

void IxIndexHandle::maintain_child(IxNodeHandle *node, int child_idx) {
    if (!node->is_leaf_page()) {
        int child_page_no = node->value_at(child_idx);
        IxNodeHandle *child = fetch_node(child_page_no);
        child->set_parent_page_no(node->get_page_no());
        buffer_pool_manager_->unpin_page(child->get_page_id(), true);
        delete child;
    }
}
