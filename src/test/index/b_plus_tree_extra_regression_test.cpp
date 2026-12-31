/* Independent regression tests for the B+ tree index component.
 *
 * Scope:
 *   - boundary cases (empty tree, single key, extreme int values, node
 *     capacity boundaries driven by a small forced order, delete-all)
 *   - composite keys (int/char/float, zero-padded strings, 512-byte max)
 *   - persistence (close/reopen with a new buffer pool and with a brand new
 *     DiskManager, header metadata round-trip, reuse after reopen)
 *
 * The tests talk to IxManager / IxIndexHandle / IxFileHdr directly and only
 * use the existing storage layer (DiskManager + BufferPoolManager); they do
 * not rely on SmManager or on the SQL front-end.
 */
#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "gtest/gtest.h"

#define private public
#include "index/ix.h"
#undef private

#include "storage/buffer_pool_manager.h"
#include "transaction/transaction.h"

namespace {

constexpr int kPoolSize = 8192;

ColMeta mk_col(const std::string &name, ColType type, int len, int offset) {
    return ColMeta{"table1", name, type, len, offset, false};
}

std::string pack_int(int32_t k) {
    std::string s(sizeof(int32_t), '\0');
    std::memcpy(s.data(), &k, sizeof(int32_t));
    return s;
}

Rid rid_for_int(int32_t k) {
    return Rid{static_cast<int>((static_cast<uint32_t>(k) * 2654435761u) % 100000u), k};
}

std::string pack_int_str_float(int32_t i, const std::string &str, float f) {
    std::string out(16, '\0');
    std::memcpy(out.data(), &i, 4);
    char sbuf[8] = {0};
    if (!str.empty()) {
        std::memcpy(sbuf, str.data(), std::min<size_t>(str.size(), 8));
    }
    std::memcpy(out.data() + 4, sbuf, 8);
    std::memcpy(out.data() + 12, &f, 4);
    return out;
}

std::string pack_str508_int(const std::string &str, int32_t i) {
    std::string out(512, '\0');
    if (!str.empty()) {
        std::memcpy(out.data(), str.data(), std::min<size_t>(str.size(), 508));
    }
    std::memcpy(out.data() + 508, &i, 4);
    return out;
}

class IxExtraRegressionTest : public ::testing::Test {
   protected:
    struct KeyRid {
        std::string key;
        Rid rid;
    };

    std::unique_ptr<DiskManager> disk_manager_;
    std::unique_ptr<BufferPoolManager> bpm_;
    std::unique_ptr<IxManager> ix_manager_;
    std::unique_ptr<IxIndexHandle> ih_;
    std::unique_ptr<Transaction> txn_;
    std::vector<ColMeta> cols_;
    std::filesystem::path orig_cwd_;
    std::filesystem::path db_dir_;
    bool opened_ = false;

    void SetUp() override {
        orig_cwd_ = std::filesystem::current_path();
        const auto *info = ::testing::UnitTest::GetInstance()->current_test_info();
        db_dir_ = orig_cwd_ / ("ix_extra_" + std::string(info->name()) + "_db");
        std::error_code ec;
        std::filesystem::remove_all(db_dir_, ec);
        ASSERT_TRUE(std::filesystem::create_directories(db_dir_, ec)) << ec.message();
        std::filesystem::current_path(db_dir_, ec);
        ASSERT_FALSE(static_cast<bool>(ec)) << ec.message();

        disk_manager_ = std::make_unique<DiskManager>();
        bpm_ = std::make_unique<BufferPoolManager>(kPoolSize, disk_manager_.get());
        ix_manager_ = std::make_unique<IxManager>(disk_manager_.get(), bpm_.get());
        txn_ = std::make_unique<Transaction>(0);
    }

    void TearDown() override {
        try {
            close_index();
        } catch (const std::exception &e) {
            ADD_FAILURE() << "close_index threw: " << e.what();
        }
        ix_manager_.reset();
        bpm_.reset();
        disk_manager_.reset();
        txn_.reset();
        std::error_code ec;
        std::filesystem::current_path(orig_cwd_, ec);
        std::filesystem::remove_all(db_dir_, ec);
    }

    void close_index() {
        if (ih_ && opened_) {
            ix_manager_->close_index(ih_.get());
            ih_.reset();
            opened_ = false;
        }
    }

    void reset_buffer_pool() {
        ix_manager_.reset();
        bpm_.reset();
        bpm_ = std::make_unique<BufferPoolManager>(kPoolSize, disk_manager_.get());
        ix_manager_ = std::make_unique<IxManager>(disk_manager_.get(), bpm_.get());
    }

    void create_index(const std::vector<ColMeta> &cols, int forced_order = 0) {
        cols_ = cols;
        ix_manager_->create_index("table1", cols_);
        ih_ = ix_manager_->open_index("table1", cols_);
        ASSERT_NE(ih_, nullptr);
        opened_ = true;
        if (forced_order > 0) {
            ASSERT_LE(forced_order, ih_->file_hdr_->btree_order_);
            ih_->file_hdr_->btree_order_ = forced_order;
        }
    }

    // Simulates a process restart that keeps the same DiskManager bookkeeping.
    void reopen_same_diskmanager() {
        close_index();
        reset_buffer_pool();
        ih_ = ix_manager_->open_index("table1", cols_);
        ASSERT_NE(ih_, nullptr);
        opened_ = true;
    }

    // Reopens while keeping the same BufferPoolManager instance (what SmManager
    // does for close_db/open_db in one process); close_index must evict pages.
    void reopen_same_buffer_pool() {
        close_index();
        ih_ = ix_manager_->open_index("table1", cols_);
        ASSERT_NE(ih_, nullptr);
        opened_ = true;
    }

    // Simulates a real process restart: every in-memory object is dropped,
    // including DiskManager (fd2pageno_ starts from zero again).
    void reopen_fresh_diskmanager() {
        close_index();
        ix_manager_.reset();
        bpm_.reset();
        disk_manager_.reset();
        disk_manager_ = std::make_unique<DiskManager>();
        bpm_ = std::make_unique<BufferPoolManager>(kPoolSize, disk_manager_.get());
        ix_manager_ = std::make_unique<IxManager>(disk_manager_.get(), bpm_.get());
        ih_ = ix_manager_->open_index("table1", cols_);
        ASSERT_NE(ih_, nullptr);
        opened_ = true;
    }

    page_id_t insert_key(const std::string &key, const Rid &rid) {
        return ih_->insert_entry(key.data(), rid, txn_.get());
    }

    bool delete_key(const std::string &key) { return ih_->delete_entry(key.data(), txn_.get()); }

    bool get_value(const std::string &key, std::vector<Rid> *out) {
        out->clear();
        return ih_->get_value(key.data(), out, txn_.get());
    }

    Iid lower(int32_t k) {
        std::string key = pack_int(k);
        return ih_->lower_bound(key.data());
    }

    Iid upper(int32_t k) {
        std::string key = pack_int(k);
        return ih_->upper_bound(key.data());
    }

    std::vector<Rid> collect_scan(const Iid &lo, const Iid &hi) {
        std::vector<Rid> out;
        IxScan scan(ih_.get(), lo, hi, bpm_.get());
        while (!scan.is_end()) {
            out.push_back(scan.rid());
            scan.next();
            if (out.size() > 1000000u) {
                ADD_FAILURE() << "scan did not terminate";
                break;
            }
        }
        return out;
    }

    std::vector<Rid> collect_key_scan(const std::string &lo, bool lo_exclusive,
                                      const std::string &hi, bool hi_exclusive) {
        std::vector<Rid> out;
        IxScan scan(ih_.get(), lo.data(), lo_exclusive, hi.data(), hi_exclusive, bpm_.get());
        while (!scan.is_end()) {
            out.push_back(scan.rid());
            scan.next();
            if (out.size() > 1000000u) {
                ADD_FAILURE() << "key scan did not terminate";
                break;
            }
        }
        return out;
    }

    void check_leaf_chain() {
        int cur = ih_->file_hdr_->first_leaf_;
        const int last = ih_->file_hdr_->last_leaf_;
        int prev = -1;
        int steps = 0;
        ASSERT_NE(cur, IX_NO_PAGE);
        while (true) {
            ASSERT_LT(++steps, 100000) << "leaf chain does not terminate";
            IxNodeHandle *node = ih_->fetch_node(cur);
            EXPECT_TRUE(node->is_leaf_page()) << "page " << cur;
            EXPECT_LE(node->get_size(), node->get_max_size()) << "page " << cur;
            if (prev == -1) {
                EXPECT_EQ(node->get_prev_leaf(), IX_LEAF_HEADER_PAGE);
            } else {
                EXPECT_EQ(node->get_prev_leaf(), prev);
            }
            const int next = node->get_next_leaf();
            bpm_->unpin_page(node->get_page_id(), false);
            delete node;
            if (cur == last) {
                EXPECT_EQ(next, IX_LEAF_HEADER_PAGE);
                break;
            }
            prev = cur;
            cur = next;
        }
    }

    // sorted_entries must already be in ascending key order.
    void expect_key_tree(const std::vector<KeyRid> &sorted_entries,
                         const std::vector<std::string> &absent_keys) {
        for (const auto &e : sorted_entries) {
            std::vector<Rid> res;
            bool found = get_value(e.key, &res);
            EXPECT_TRUE(found) << "expected key not found";
            ASSERT_EQ(res.size(), 1u);
            EXPECT_EQ(res[0], e.rid);
        }
        for (const auto &key : absent_keys) {
            std::vector<Rid> res;
            bool found = get_value(key, &res);
            EXPECT_FALSE(found) << "unexpected key found";
            EXPECT_TRUE(res.empty());
        }
        std::vector<Rid> scan = collect_scan(ih_->leaf_begin(), ih_->leaf_end());
        ASSERT_EQ(scan.size(), sorted_entries.size());
        for (size_t i = 0; i < scan.size(); ++i) {
            EXPECT_EQ(scan[i], sorted_entries[i].rid) << "scan position " << i;
        }
        check_leaf_chain();
    }

    void expect_int_tree(const std::map<int32_t, Rid> &mock,
                         const std::vector<int32_t> &absent_probes = {}) {
        std::vector<KeyRid> sorted_entries;
        sorted_entries.reserve(mock.size());
        for (const auto &[k, rid] : mock) {
            sorted_entries.push_back(KeyRid{pack_int(k), rid});
        }
        std::vector<std::string> absent;
        absent.reserve(absent_probes.size());
        for (int32_t k : absent_probes) {
            absent.push_back(pack_int(k));
        }
        expect_key_tree(sorted_entries, absent);
    }
};

// ---------------------------------------------------------------------------
// Boundary tests
// ---------------------------------------------------------------------------

TEST_F(IxExtraRegressionTest, EmptyTreeAndSingleKeyBoundaries) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 4);
    ASSERT_EQ(ih_->file_hdr_->col_num_, 1);
    EXPECT_EQ(ih_->file_hdr_->col_tot_len_, 4);
    EXPECT_EQ(ih_->file_hdr_->root_page_, IX_INIT_ROOT_PAGE);
    EXPECT_EQ(ih_->file_hdr_->first_leaf_, IX_INIT_ROOT_PAGE);
    EXPECT_EQ(ih_->file_hdr_->last_leaf_, IX_INIT_ROOT_PAGE);

    std::vector<Rid> res;
    EXPECT_FALSE(get_value(pack_int(0), &res));
    EXPECT_TRUE(res.empty());
    EXPECT_FALSE(delete_key(pack_int(0)));
    EXPECT_TRUE(collect_scan(ih_->leaf_begin(), ih_->leaf_end()).empty());
    EXPECT_TRUE(ih_->leaf_begin() == ih_->leaf_end());
    EXPECT_TRUE(lower(0) == ih_->leaf_end());
    EXPECT_TRUE(upper(0) == ih_->leaf_end());
    check_leaf_chain();

    const int32_t k = 42;
    const Rid rid = rid_for_int(k);
    EXPECT_GE(insert_key(pack_int(k), rid), IX_INIT_ROOT_PAGE);
    expect_int_tree({{k, rid}}, {41, 43, 0, -1, INT32_MAX, INT32_MIN});

    EXPECT_TRUE(lower(k) == ih_->leaf_begin());
    EXPECT_TRUE(upper(k) == ih_->leaf_end());

    // Duplicate must not create a second entry nor overwrite the RID.
    page_id_t dup_ret = insert_key(pack_int(k), Rid{7, 99});
    EXPECT_LT(dup_ret, 0);
    expect_int_tree({{k, rid}}, {41, 43, 99});

    // Deleting the only key leaves a valid empty tree.
    EXPECT_TRUE(delete_key(pack_int(k)));
    EXPECT_FALSE(delete_key(pack_int(k)));
    EXPECT_FALSE(get_value(pack_int(k), &res));
    EXPECT_TRUE(collect_scan(ih_->leaf_begin(), ih_->leaf_end()).empty());
    check_leaf_chain();

    // The empty tree can be reused.
    const int32_t k2 = 7;
    const Rid rid2 = rid_for_int(k2);
    EXPECT_GE(insert_key(pack_int(k2), rid2), IX_INIT_ROOT_PAGE);
    expect_int_tree({{k2, rid2}}, {k});
}

TEST_F(IxExtraRegressionTest, ExtremeIntKeyValues) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 4);
    std::vector<int32_t> keys = {INT32_MIN, INT32_MIN + 1, -1000, -1, 0,
                                 1,          1000,        INT32_MAX - 1, INT32_MAX};
    std::mt19937 rng(2024);
    std::shuffle(keys.begin(), keys.end(), rng);
    std::map<int32_t, Rid> mock;
    for (int32_t k : keys) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE) << k;
        mock[k] = rid_for_int(k);
    }
    expect_int_tree(mock, {-2, 2, -999, 999});
    EXPECT_TRUE(lower(INT32_MIN) == ih_->leaf_begin());
    EXPECT_TRUE(upper(INT32_MAX) == ih_->leaf_end());
    // The smallest key is reachable via lower_bound and the largest via scan.
    std::vector<Rid> only_min = collect_scan(lower(INT32_MIN), upper(INT32_MIN));
    ASSERT_EQ(only_min.size(), 1u);
    EXPECT_EQ(only_min[0], rid_for_int(INT32_MIN));
    std::vector<Rid> only_max = collect_scan(lower(INT32_MAX), ih_->leaf_end());
    ASSERT_EQ(only_max.size(), 1u);
    EXPECT_EQ(only_max[0], rid_for_int(INT32_MAX));
}

TEST_F(IxExtraRegressionTest, DuplicateInsertPreservesTree) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 4);
    std::vector<int32_t> keys;
    for (int i = 0; i < 40; ++i) keys.push_back(i * 3 - 60);
    std::mt19937 rng(12345);
    std::shuffle(keys.begin(), keys.end(), rng);
    std::map<int32_t, Rid> mock;
    for (int32_t k : keys) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    expect_int_tree(mock, {-61, 58, 100, -100});

    for (int32_t k : keys) {
        page_id_t ret = insert_key(pack_int(k), Rid{999, 777});
        EXPECT_LT(ret, 0) << "duplicate key " << k;
    }
    expect_int_tree(mock, {-61, 58, 100, -100});

    // Delete half, re-insert them with a new RID, verify the new RID wins.
    for (size_t i = 0; i < keys.size(); i += 2) {
        int32_t k = keys[i];
        EXPECT_TRUE(delete_key(pack_int(k))) << "delete " << k;
        mock.erase(k);
    }
    expect_int_tree(mock, {keys[0], keys[2], -61, 58});
    for (size_t i = 0; i < keys.size(); i += 2) {
        int32_t k = keys[i];
        Rid new_rid{static_cast<int>(1000 + i), 5000 + static_cast<int>(i)};
        EXPECT_GE(insert_key(pack_int(k), new_rid), IX_INIT_ROOT_PAGE) << k;
        mock[k] = new_rid;
    }
    expect_int_tree(mock, {-61, 58, 100});
}

TEST_F(IxExtraRegressionTest, AscendingInsertsTriggerSplits) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 4);
    std::map<int32_t, Rid> mock;
    for (int32_t k = -30; k <= 30; ++k) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE) << k;
        mock[k] = rid_for_int(k);
    }
    expect_int_tree(mock, {-31, 31, -100, 100});
    // The tree must have grown beyond the original root leaf.
    EXPECT_GT(ih_->file_hdr_->num_pages_, IX_INIT_NUM_PAGES);
}

TEST_F(IxExtraRegressionTest, DescendingInsertsTriggerSplits) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 4);
    std::map<int32_t, Rid> mock;
    for (int32_t k = 30; k >= -30; --k) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE) << k;
        mock[k] = rid_for_int(k);
    }
    expect_int_tree(mock, {-31, 31, -100, 100});
    EXPECT_GT(ih_->file_hdr_->num_pages_, IX_INIT_NUM_PAGES);
}

TEST_F(IxExtraRegressionTest, DeleteRedistributeCoalesceAndEmptyTree) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 4);
    const int32_t N = 40;
    std::vector<int32_t> keys;
    for (int32_t k = 1; k <= N; ++k) keys.push_back(k * 5);
    std::vector<int32_t> shuffled = keys;
    std::mt19937 rng(777);
    std::shuffle(shuffled.begin(), shuffled.end(), rng);
    std::map<int32_t, Rid> mock;
    for (int32_t k : shuffled) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    const std::vector<int32_t> probes = {0, 1, N * 5 + 1};
    expect_int_tree(mock, probes);

    auto erase = [&](int32_t k) {
        EXPECT_TRUE(delete_key(pack_int(k))) << "delete " << k;
        EXPECT_EQ(mock.erase(k), 1u);
    };

    // Right-edge deletions, verify periodically.
    for (int i = 0; i < 10; ++i) {
        erase(N * 5 - i * 5);
        if (i % 5 == 4) expect_int_tree(mock, probes);
    }
    // Left-edge deletions.
    for (int i = 1; i <= 8; ++i) {
        erase(i * 5);
        if (i % 4 == 0) expect_int_tree(mock, probes);
    }
    // Middle deletions alternating around the center.
    for (int i = 0; i < 8; ++i) {
        int32_t k = 20 * 5 + ((i % 2 == 0) ? (i / 2 + 1) : -(i / 2 + 1)) * 5;
        if (mock.count(k)) erase(k);
        if (i % 4 == 3) expect_int_tree(mock, probes);
    }
    expect_int_tree(mock, probes);

    // Delete everything left, verifying the tree shrinks down to empty.
    std::vector<int32_t> rest;
    for (const auto &[k, rid] : mock) rest.push_back(k);
    int i = 0;
    for (int32_t k : rest) {
        erase(k);
        if (++i % 4 == 0) {
            std::vector<Rid> probe_res;
            EXPECT_FALSE(get_value(pack_int(k), &probe_res));
            check_leaf_chain();
        }
    }
    EXPECT_TRUE(mock.empty());
    std::vector<Rid> res;
    EXPECT_FALSE(get_value(pack_int(5), &res));
    EXPECT_TRUE(collect_scan(ih_->leaf_begin(), ih_->leaf_end()).empty());
    EXPECT_TRUE(ih_->leaf_begin() == ih_->leaf_end());
    check_leaf_chain();

    // Reuse the emptied tree.
    for (int32_t k = 1; k <= 6; ++k) {
        int32_t key = k * 100;
        ASSERT_GE(insert_key(pack_int(key), rid_for_int(key)), IX_INIT_ROOT_PAGE);
        mock[key] = rid_for_int(key);
    }
    expect_int_tree(mock, probes);
    reopen_same_diskmanager();
    expect_int_tree(mock, probes);
}

TEST_F(IxExtraRegressionTest, LowerUpperBoundAcrossLeaves) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 4);
    std::map<int32_t, Rid> mock;
    for (int32_t k = 10; k <= 200; k += 10) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    expect_int_tree(mock, {0, 5, 15, 205});

    auto key_of = [](const Rid &r) { return r.slot_no; };
    for (int32_t probe = -20; probe <= 220; probe += 5) {
        Iid lb = lower(probe);
        Iid ub = upper(probe);

        std::vector<int32_t> below_keys;
        for (const Rid &r : collect_scan(ih_->leaf_begin(), lb)) below_keys.push_back(key_of(r));
        std::vector<int32_t> exp_below;
        for (const auto &[k, rid] : mock)
            if (k < probe) exp_below.push_back(k);
        EXPECT_EQ(below_keys, exp_below) << "probe " << probe;

        std::vector<int32_t> eq_keys;
        for (const Rid &r : collect_scan(lb, ub)) eq_keys.push_back(key_of(r));
        std::vector<int32_t> exp_eq;
        if (mock.count(probe)) exp_eq.push_back(probe);
        EXPECT_EQ(eq_keys, exp_eq) << "probe " << probe;

        std::vector<int32_t> above_keys;
        for (const Rid &r : collect_scan(ub, ih_->leaf_end())) above_keys.push_back(key_of(r));
        std::vector<int32_t> exp_above;
        for (const auto &[k, rid] : mock)
            if (k > probe) exp_above.push_back(k);
        EXPECT_EQ(above_keys, exp_above) << "probe " << probe;
    }
    EXPECT_TRUE(lower(0) == ih_->leaf_begin());
    EXPECT_TRUE(lower(1000) == ih_->leaf_end());
    EXPECT_TRUE(upper(1000) == ih_->leaf_end());
    EXPECT_TRUE(upper(200) == ih_->leaf_end());
    std::vector<Rid> only_max = collect_scan(lower(200), ih_->leaf_end());
    ASSERT_EQ(only_max.size(), 1u);
    EXPECT_EQ(only_max[0], rid_for_int(200));
    check_leaf_chain();
}

// ---------------------------------------------------------------------------
// Composite key tests
// ---------------------------------------------------------------------------

TEST_F(IxExtraRegressionTest, CompositeKeyOrderingBoundsAndPersistence) {
    create_index({mk_col("col10", TYPE_INT, 4, 0), mk_col("col20", TYPE_STRING, 8, 4),
                  mk_col("col30", TYPE_FLOAT, 4, 12)},
                 4);
    ASSERT_EQ(ih_->file_hdr_->col_num_, 3);
    EXPECT_EQ(ih_->file_hdr_->col_tot_len_, 16);
    EXPECT_EQ(ih_->file_hdr_->col_types_, (std::vector<ColType>{TYPE_INT, TYPE_STRING, TYPE_FLOAT}));
    EXPECT_EQ(ih_->file_hdr_->col_lens_, (std::vector<int>{4, 8, 4}));

    struct Entry {
        int32_t i;
        std::string s;
        float f;
        Rid rid;
    };

    const std::vector<int32_t> ints = {-2, -1, 0, 1};
    const std::vector<std::string> strs = {"", "a", "aa", "ab", "b"};
    const std::vector<float> flts = {-1.5f, 0.0f, 2.25f};
    std::vector<Entry> entries;
    int idx = 0;
    for (int32_t i : ints) {
        for (const std::string &s : strs) {
            for (float f : flts) {
                entries.push_back(Entry{i, s, f, Rid{idx % 17, 1000 + idx}});
                ++idx;
            }
        }
    }

    std::vector<size_t> order(entries.size());
    std::iota(order.begin(), order.end(), 0);
    std::mt19937 rng(4242);
    std::shuffle(order.begin(), order.end(), rng);
    for (size_t pos : order) {
        const Entry &e = entries[pos];
        ASSERT_GE(insert_key(pack_int_str_float(e.i, e.s, e.f), e.rid), IX_INIT_ROOT_PAGE)
            << "i=" << e.i << " s=" << e.s << " f=" << e.f;
    }

    auto pad8 = [](const std::string &s) {
        std::string p(8, '\0');
        if (!s.empty()) std::memcpy(p.data(), s.data(), std::min<size_t>(8, s.size()));
        return p;
    };
    auto entry_less = [&](const Entry &a, const Entry &b) {
        if (a.i != b.i) return a.i < b.i;
        std::string pa = pad8(a.s), pb = pad8(b.s);
        int c = std::memcmp(pa.data(), pb.data(), 8);
        if (c != 0) return c < 0;
        return a.f < b.f;
    };
    auto build_sorted = [&](const std::vector<Entry> &src) {
        std::vector<Entry> out = src;
        std::sort(out.begin(), out.end(), entry_less);
        std::vector<KeyRid> res;
        res.reserve(out.size());
        for (const Entry &e : out) res.push_back(KeyRid{pack_int_str_float(e.i, e.s, e.f), e.rid});
        return std::pair<std::vector<Entry>, std::vector<KeyRid>>{out, res};
    };

    std::vector<std::string> absent = {
        pack_int_str_float(0, "a", 1.25f), pack_int_str_float(3, "b", 0.0f),
        pack_int_str_float(-2, "c", 2.25f), pack_int_str_float(-2, "a", 3.5f),
        pack_int_str_float(1, "ab", -1.0f), pack_int_str_float(-3, "", 0.0f)};

    auto [sorted_entries, key_rids] = build_sorted(entries);
    expect_key_tree(key_rids, absent);

    // Bounds on present/absent composite probes: everything before lower_bound
    // must be strictly smaller, [lower_bound, upper_bound) must equal the probe.
    auto probe_key = [&](int32_t i, const std::string &s, float f) {
        Entry probe{i, s, f, Rid{0, 0}};
        std::string packed = pack_int_str_float(i, s, f);
        size_t lo = std::lower_bound(sorted_entries.begin(), sorted_entries.end(), probe, entry_less) -
                    sorted_entries.begin();
        size_t hi = std::upper_bound(sorted_entries.begin(), sorted_entries.end(), probe, entry_less) -
                    sorted_entries.begin();
        Iid lb = ih_->lower_bound(packed.data());
        Iid ub = ih_->upper_bound(packed.data());
        std::vector<Rid> below = collect_scan(ih_->leaf_begin(), lb);
        ASSERT_EQ(below.size(), lo) << packed;
        for (size_t t = 0; t < lo; ++t) EXPECT_EQ(below[t], key_rids[t].rid);
        std::vector<Rid> eq = collect_scan(lb, ub);
        ASSERT_EQ(eq.size(), hi - lo) << packed;
        for (size_t t = 0; t < hi - lo; ++t) EXPECT_EQ(eq[t], key_rids[lo + t].rid);
    };
    probe_key(-2, "", -1.5f);
    probe_key(-1, "a", 0.0f);
    probe_key(0, "aa", 0.0f);
    probe_key(0, "a", 1.25f);
    probe_key(1, "b", 2.25f);
    probe_key(1, "ab", -1.0f);
    probe_key(2, "", 0.0f);

    // Delete part of the composite entries (exercises multi-column merges).
    std::vector<Entry> remaining;
    for (size_t t = 0; t < entries.size(); ++t) {
        if (t % 4 == 0) {
            Entry &e = entries[t];
            EXPECT_TRUE(delete_key(pack_int_str_float(e.i, e.s, e.f)));
        } else {
            remaining.push_back(entries[t]);
        }
    }
    auto built_remaining = build_sorted(remaining);
    auto &remaining_rids = built_remaining.second;
    expect_key_tree(remaining_rids, absent);

    // Persistence: reopen with a fresh buffer pool, check header metadata.
    reopen_same_diskmanager();
    ASSERT_EQ(ih_->file_hdr_->col_num_, 3);
    EXPECT_EQ(ih_->file_hdr_->col_tot_len_, 16);
    EXPECT_EQ(ih_->file_hdr_->btree_order_, 4);
    EXPECT_EQ(ih_->file_hdr_->col_types_, (std::vector<ColType>{TYPE_INT, TYPE_STRING, TYPE_FLOAT}));
    EXPECT_EQ(ih_->file_hdr_->col_lens_, (std::vector<int>{4, 8, 4}));
    expect_key_tree(remaining_rids, absent);

    // Continue inserting/deleting after reopen; the recovered index must work.
    std::vector<Entry> extra;
    for (int32_t i = -50; i <= 50; i += 10) {
        for (const char *sc : {"zz", "ab"}) {
            const std::string s(sc);
            for (float f : {-8.5f, 9.75f}) {
                Entry e{i, s, f, Rid{static_cast<int>(remaining.size() % 31),
                                     5000 + static_cast<int>(remaining.size())}};
                ASSERT_GE(insert_key(pack_int_str_float(e.i, e.s, e.f), e.rid), IX_INIT_ROOT_PAGE);
                remaining.push_back(e);
                extra.push_back(e);
            }
        }
    }
    auto built_after = build_sorted(remaining);
    auto &after_rids = built_after.second;
    expect_key_tree(after_rids, absent);
    for (size_t t = 0; t < extra.size(); t += 3) {
        const Entry &e = extra[t];
        EXPECT_TRUE(delete_key(pack_int_str_float(e.i, e.s, e.f)));
    }
    std::vector<Entry> final_entries;
    for (const Entry &e : remaining) {
        bool removed = false;
        for (size_t t = 0; t < extra.size(); t += 3) {
            if (e.i == extra[t].i && e.s == extra[t].s && e.f == extra[t].f && e.rid == extra[t].rid)
                removed = true;
        }
        if (!removed) final_entries.push_back(e);
    }
    auto built_final = build_sorted(final_entries);
    auto &final_rids = built_final.second;
    expect_key_tree(final_rids, absent);
}

TEST_F(IxExtraRegressionTest, MaxColumnLengthCompositeKey) {
    // 508-byte string + 4-byte int == IX_MAX_COL_LEN (512).
    create_index({mk_col("col1", TYPE_STRING, 508, 0), mk_col("col2", TYPE_INT, 4, 508)});
    EXPECT_EQ(ih_->file_hdr_->col_tot_len_, IX_MAX_COL_LEN);
    const int expected_order =
        static_cast<int>((PAGE_SIZE - sizeof(IxPageHdr)) / (IX_MAX_COL_LEN + sizeof(Rid)) - 1);
    EXPECT_EQ(ih_->file_hdr_->btree_order_, expected_order);
    ASSERT_GT(expected_order, 2);

    auto make_str = [](int32_t k) {
        std::string s(508, 'x');
        // Big-endian encoding so that memcmp order matches numeric order.
        s[500] = static_cast<char>((static_cast<uint32_t>(k) >> 24) & 0xff);
        s[501] = static_cast<char>((static_cast<uint32_t>(k) >> 16) & 0xff);
        s[502] = static_cast<char>((static_cast<uint32_t>(k) >> 8) & 0xff);
        s[503] = static_cast<char>(static_cast<uint32_t>(k) & 0xff);
        return s;
    };

    struct Entry {
        int32_t k;
        int32_t trailing;
        Rid rid;
    };
    std::vector<Entry> entries;
    int idx = 0;
    for (int32_t k = 0; k < 60; ++k) {
        for (int32_t trailing : {-1, 1}) {
            entries.push_back(Entry{k, trailing, Rid{idx % 13, 3000 + idx}});
            ++idx;
        }
    }
    std::vector<Entry> shuffled = entries;
    std::mt19937 rng(31337);
    std::shuffle(shuffled.begin(), shuffled.end(), rng);
    for (const Entry &e : shuffled) {
        std::string key = pack_str508_int(make_str(e.k), e.trailing);
        ASSERT_GE(insert_key(key, e.rid), IX_INIT_ROOT_PAGE);
    }
    std::vector<Entry> sorted = entries;
    std::sort(sorted.begin(), sorted.end(), [](const Entry &a, const Entry &b) {
        if (a.k != b.k) return a.k < b.k;
        return a.trailing < b.trailing;
    });
    std::vector<KeyRid> key_rids;
    for (const Entry &e : sorted) key_rids.push_back(KeyRid{pack_str508_int(make_str(e.k), e.trailing), e.rid});
    std::vector<std::string> absent = {
        pack_str508_int(make_str(0), 0), pack_str508_int(make_str(59), 2),
        pack_str508_int(std::string(508, 'x'), 0)};
    expect_key_tree(key_rids, absent);

    // 512-byte total is the inclusive limit; 513 must be rejected.
    std::vector<ColMeta> too_wide = {mk_col("col1", TYPE_STRING, 509, 0),
                                     mk_col("col2", TYPE_INT, 4, 509)};
    EXPECT_THROW(ix_manager_->create_index("table1", too_wide), InvalidColLengthError);
}

// ---------------------------------------------------------------------------
// Persistence tests
// ---------------------------------------------------------------------------

TEST_F(IxExtraRegressionTest, FileHeaderSerializeRoundTrip) {
    IxFileHdr hdr(IX_NO_PAGE, 7, 5, 3, 16, 4, 5 * 16, 3, 6);
    hdr.col_types_ = {TYPE_INT, TYPE_STRING, TYPE_FLOAT};
    hdr.col_lens_ = {4, 8, 4};
    hdr.update_tot_len();
    std::vector<char> buf(hdr.tot_len_, 0);
    hdr.serialize(buf.data());

    IxFileHdr out;
    out.deserialize(buf.data());
    EXPECT_EQ(out.tot_len_, hdr.tot_len_);
    EXPECT_EQ(out.first_free_page_no_, IX_NO_PAGE);
    EXPECT_EQ(out.num_pages_, 7);
    EXPECT_EQ(out.root_page_, 5);
    EXPECT_EQ(out.col_num_, 3);
    EXPECT_EQ(out.col_types_, hdr.col_types_);
    EXPECT_EQ(out.col_lens_, hdr.col_lens_);
    EXPECT_EQ(out.col_tot_len_, 16);
    EXPECT_EQ(out.btree_order_, 4);
    EXPECT_EQ(out.keys_size_, 80);
    EXPECT_EQ(out.first_leaf_, 3);
    EXPECT_EQ(out.last_leaf_, 6);
}

TEST_F(IxExtraRegressionTest, PersistenceEmptyAndSmallTreeReopen) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 4);
    close_index();
    reopen_same_diskmanager();
    EXPECT_EQ(ih_->file_hdr_->root_page_, IX_INIT_ROOT_PAGE);
    EXPECT_EQ(ih_->file_hdr_->first_leaf_, IX_INIT_ROOT_PAGE);
    EXPECT_EQ(ih_->file_hdr_->last_leaf_, IX_INIT_ROOT_PAGE);
    EXPECT_EQ(ih_->file_hdr_->btree_order_, 4);
    EXPECT_EQ(ih_->file_hdr_->col_num_, 1);
    EXPECT_EQ(ih_->file_hdr_->col_tot_len_, 4);
    std::vector<Rid> res;
    EXPECT_FALSE(get_value(pack_int(0), &res));
    EXPECT_TRUE(collect_scan(ih_->leaf_begin(), ih_->leaf_end()).empty());

    std::map<int32_t, Rid> mock;
    for (int32_t k : {5, 1, 9, 3, 7}) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    expect_int_tree(mock, {0, 2, 4, 6, 8, 10});

    close_index();
    reopen_same_buffer_pool();
    EXPECT_EQ(ih_->file_hdr_->btree_order_, 4);
    expect_int_tree(mock, {0, 2, 4, 6, 8, 10});
    for (int32_t k : {11, 12, 13, 14, 15, 16}) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    expect_int_tree(mock, {0, 2, 4, 6, 8, 10});
    close_index();
    reopen_same_diskmanager();
    expect_int_tree(mock, {0, 2, 4, 6, 8, 10});
}

TEST_F(IxExtraRegressionTest, PersistenceAcrossReopenWithDefaultOrder) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)});
    const int default_order = ih_->file_hdr_->btree_order_;
    ASSERT_GT(default_order, 100);

    std::vector<int32_t> keys;
    for (int32_t k = -450; k < 450; ++k) keys.push_back(k);
    std::mt19937 rng(99);
    std::shuffle(keys.begin(), keys.end(), rng);
    std::map<int32_t, Rid> mock;
    for (int32_t k : keys) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    for (int32_t k = -450; k < 450; ++k) {
        if ((k + 1000) % 3 == 0) {
            EXPECT_TRUE(delete_key(pack_int(k))) << k;
            mock.erase(k);
        }
    }
    const std::vector<int32_t> probes = {-451, 450, 5000, -5000, 0, 1, -1};
    std::vector<int32_t> checked_probes;
    for (int32_t k : probes)
        if (!mock.count(k)) checked_probes.push_back(k);
    expect_int_tree(mock, checked_probes);

    const IxFileHdr hdr_before = *ih_->file_hdr_;
    ASSERT_GT(hdr_before.num_pages_, IX_INIT_NUM_PAGES);
    close_index();
    reopen_same_diskmanager();

    EXPECT_EQ(ih_->file_hdr_->num_pages_, hdr_before.num_pages_);
    EXPECT_EQ(ih_->file_hdr_->root_page_, hdr_before.root_page_);
    EXPECT_EQ(ih_->file_hdr_->first_leaf_, hdr_before.first_leaf_);
    EXPECT_EQ(ih_->file_hdr_->last_leaf_, hdr_before.last_leaf_);
    EXPECT_EQ(ih_->file_hdr_->btree_order_, default_order);
    EXPECT_EQ(ih_->file_hdr_->col_num_, 1);
    EXPECT_EQ(ih_->file_hdr_->col_types_, hdr_before.col_types_);
    EXPECT_EQ(ih_->file_hdr_->col_lens_, hdr_before.col_lens_);
    EXPECT_EQ(ih_->file_hdr_->col_tot_len_, hdr_before.col_tot_len_);
    EXPECT_EQ(ih_->file_hdr_->keys_size_, hdr_before.keys_size_);
    expect_int_tree(mock, checked_probes);

    // Continue to modify the recovered index (new keys on both ends).
    for (int32_t k : {450, 451, 452, -451, -452, -453, 1000, -1000}) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    std::vector<int32_t> to_delete;
    for (const auto &[k, rid] : mock)
        if ((k + 2000) % 5 == 0 && to_delete.size() < 80) to_delete.push_back(k);
    for (int32_t k : to_delete) {
        EXPECT_TRUE(delete_key(pack_int(k))) << k;
        mock.erase(k);
    }
    std::vector<int32_t> probes2 = {-5000, 5000, -1001, 1001};
    expect_int_tree(mock, probes2);

    close_index();
    reopen_same_diskmanager();
    expect_int_tree(mock, probes2);
}

// NOTE: must run after the simpler tests are green; a fresh DiskManager restart
// exposes page-number bookkeeping bugs in the index file header handling.
TEST_F(IxExtraRegressionTest, PersistenceAcrossFreshDiskManagerRestart) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 8);
    const int order = ih_->file_hdr_->btree_order_;
    ASSERT_EQ(order, 8);

    std::map<int32_t, Rid> mock;
    std::vector<int32_t> keys;
    for (int32_t k = 0; k < 120; ++k) keys.push_back(k);
    std::mt19937 rng(5150);
    std::shuffle(keys.begin(), keys.end(), rng);
    for (int32_t k : keys) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    expect_int_tree(mock, {-1, 120, 500});
    const IxFileHdr hdr_before = *ih_->file_hdr_;

    // Simulate process restart with a completely new DiskManager (fd2pageno_
    // has no memory of the pages already allocated by create_index/inserts).
    reopen_fresh_diskmanager();
    EXPECT_EQ(ih_->file_hdr_->btree_order_, order);
    EXPECT_EQ(ih_->file_hdr_->num_pages_, hdr_before.num_pages_);
    EXPECT_EQ(ih_->file_hdr_->root_page_, hdr_before.root_page_);
    EXPECT_EQ(ih_->file_hdr_->first_leaf_, hdr_before.first_leaf_);
    EXPECT_EQ(ih_->file_hdr_->last_leaf_, hdr_before.last_leaf_);
    expect_int_tree(mock, {-1, 120, 500});

    // Inserting now allocates new pages; if page allocation restarts from
    // page 0/1/2 it will overwrite the leaf header or the root page.
    for (int32_t k = 120; k < 260; ++k) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE) << k;
        mock[k] = rid_for_int(k);
    }
    for (int32_t k = 0; k < 120; k += 2) {
        EXPECT_TRUE(delete_key(pack_int(k))) << k;
        mock.erase(k);
    }
    expect_int_tree(mock, {-1, 260, 261, 500});
    EXPECT_GT(ih_->file_hdr_->num_pages_, hdr_before.num_pages_);

    // A second fresh restart must still see everything.
    close_index();
    reopen_fresh_diskmanager();
    expect_int_tree(mock, {-1, 260, 261, 500});
}


// ---------------------------------------------------------------------------
// Additional alignment / free-list / randomized stress regressions
// ---------------------------------------------------------------------------

namespace {
std::string pack_str5_int(const std::string &str, int32_t i) {
    std::string out(9, '\0');
    if (!str.empty()) std::memcpy(out.data(), str.data(), std::min<size_t>(str.size(), 5));
    std::memcpy(out.data() + 5, &i, 4);
    return out;
}
}  // namespace

TEST_F(IxExtraRegressionTest, UnalignedCompositeKeySplitsAndReopen) {
    // col_tot_len == 9 is not a multiple of alignof(Rid); keys_size is padded.
    create_index({mk_col("col9", TYPE_STRING, 5, 0), mk_col("col10", TYPE_INT, 4, 5)}, 4);
    ASSERT_EQ(ih_->file_hdr_->col_tot_len_, 9);
    EXPECT_EQ(static_cast<size_t>(ih_->file_hdr_->keys_size_) % alignof(Rid), 0u);

    struct Entry {
        std::string s;
        int32_t i;
        Rid rid;
    };
    const std::vector<std::string> strs = {"", "a", "aa", "ab", "b", "zz"};
    const std::vector<int32_t> ints = {-100, -1, 0, 1, 100};
    std::vector<Entry> entries;
    int idx = 0;
    for (const std::string &s : strs) {
        for (int32_t i : ints) {
            entries.push_back(Entry{s, i, Rid{idx % 11, 7000 + idx}});
            ++idx;
        }
    }
    std::vector<Entry> shuffled = entries;
    std::mt19937 rng(8080);
    std::shuffle(shuffled.begin(), shuffled.end(), rng);
    for (const Entry &e : shuffled) {
        ASSERT_GE(insert_key(pack_str5_int(e.s, e.i), e.rid), IX_INIT_ROOT_PAGE)
            << "s=" << e.s << " i=" << e.i;
    }

    auto pad5 = [](const std::string &str) {
        std::string out(5, '\0');
        if (!str.empty()) std::memcpy(out.data(), str.data(), std::min<size_t>(str.size(), 5));
        return out;
    };
    auto entry_less = [&](const Entry &a, const Entry &b) {
        std::string pa = pad5(a.s), pb = pad5(b.s);
        int c = std::memcmp(pa.data(), pb.data(), 5);
        if (c != 0) return c < 0;
        return a.i < b.i;
    };
    auto build = [&](const std::vector<Entry> &src) {
        std::vector<Entry> out = src;
        std::sort(out.begin(), out.end(), entry_less);
        std::vector<KeyRid> res;
        for (const Entry &e : out) res.push_back(KeyRid{pack_str5_int(e.s, e.i), e.rid});
        return res;
    };
    std::vector<std::string> absent = {pack_str5_int("a", 7), pack_str5_int("c", 0),
                                       pack_str5_int("zz", 101)};
    expect_key_tree(build(entries), absent);

    std::vector<Entry> remaining;
    for (size_t t = 0; t < entries.size(); ++t) {
        if (t % 3 == 0) {
            EXPECT_TRUE(delete_key(pack_str5_int(entries[t].s, entries[t].i)));
        } else {
            remaining.push_back(entries[t]);
        }
    }
    expect_key_tree(build(remaining), absent);
    reopen_same_diskmanager();
    EXPECT_EQ(ih_->file_hdr_->col_tot_len_, 9);
    EXPECT_EQ(ih_->file_hdr_->btree_order_, 4);
    expect_key_tree(build(remaining), absent);

}

TEST_F(IxExtraRegressionTest, DeepRandomizedInsertDeleteAndFreeListReuse) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 4);
    std::vector<int32_t> keys;
    for (int32_t k = 0; k < 160; ++k) keys.push_back(k * 7 - 500);
    std::vector<int32_t> insert_order = keys;
    std::mt19937 rng(271828);
    std::shuffle(insert_order.begin(), insert_order.end(), rng);
    std::map<int32_t, Rid> mock;
    for (int32_t k : insert_order) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    const std::vector<int32_t> probes = {-501, 700, 1000, -1000};
    expect_int_tree(mock, probes);

    // Delete in random order, verifying the tree regularly along the way.
    std::vector<int32_t> delete_order = keys;
    std::shuffle(delete_order.begin(), delete_order.end(), rng);
    size_t count = 0;
    for (int32_t k : delete_order) {
        EXPECT_TRUE(delete_key(pack_int(k))) << "delete " << k;
        mock.erase(k);
        if (++count % 13 == 0) expect_int_tree(mock, probes);
    }
    EXPECT_TRUE(mock.empty());
    std::vector<Rid> res;
    EXPECT_FALSE(get_value(pack_int(keys[0]), &res));
    EXPECT_TRUE(collect_scan(ih_->leaf_begin(), ih_->leaf_end()).empty());
    check_leaf_chain();

    // Re-fill: newly created nodes should reuse the freed pages.
    const page_id_t pages_before = ih_->file_hdr_->num_pages_;
    for (int32_t k = 0; k < 60; ++k) {
        int32_t key = k * 11 + 3;
        ASSERT_GE(insert_key(pack_int(key), rid_for_int(key)), IX_INIT_ROOT_PAGE);
        mock[key] = rid_for_int(key);
    }
    expect_int_tree(mock, probes);
    EXPECT_LE(ih_->file_hdr_->num_pages_, pages_before);

    // Persist the (partially reused) free list, then reopen and reuse again.
    reopen_fresh_diskmanager();
    expect_int_tree(mock, probes);
    for (int32_t k = 0; k < 60; ++k) {
        if (k % 2 == 0) {
            EXPECT_TRUE(delete_key(pack_int(k * 11 + 3))) << k;
            EXPECT_EQ(mock.erase(k * 11 + 3), 1u);
        }
    }
    for (int32_t k = 1000; k < 1080; ++k) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    expect_int_tree(mock, {-501, 700, 1080, -1000});
    close_index();
    reopen_fresh_diskmanager();
    expect_int_tree(mock, {-501, 700, 1080, -1000});
}

TEST_F(IxExtraRegressionTest, FreeListPersistsWhenTreeBecomesEmptyAndRefills) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 4);
    std::map<int32_t, Rid> mock;
    for (int32_t k = 0; k < 100; ++k) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    const page_id_t high_water = ih_->file_hdr_->num_pages_;
    ASSERT_GT(high_water, 10);
    for (int32_t k = 0; k < 100; ++k) {
        if (k >= 10) {
            EXPECT_TRUE(delete_key(pack_int(k))) << k;
            mock.erase(k);
        }
    }
    expect_int_tree(mock, {100, -1});
    // The remaining tree fits in the root leaf; freed pages should be reusable.
    close_index();
    reopen_fresh_diskmanager();
    EXPECT_EQ(ih_->file_hdr_->num_pages_, high_water);
    expect_int_tree(mock, {100, -1});
    // Freed pages from the first round must be consumed before growing the file.
    for (int32_t k = 100; k < 130; ++k) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    EXPECT_EQ(ih_->file_hdr_->num_pages_, high_water);
    expect_int_tree(mock, {-5, 400});
    for (int32_t k = 130; k < 300; ++k) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    expect_int_tree(mock, {-5, 400});
    close_index();
    reopen_fresh_diskmanager();
    expect_int_tree(mock, {-5, 400});
}


namespace {
std::string pack_int_str6_int(int32_t i, const std::string &str, int32_t j) {
    std::string out(14, '\0');
    std::memcpy(out.data(), &i, 4);
    char sbuf[6] = {0};
    if (!str.empty()) std::memcpy(sbuf, str.data(), std::min<size_t>(str.size(), 6));
    std::memcpy(out.data() + 4, sbuf, 6);
    std::memcpy(out.data() + 10, &j, 4);
    return out;
}

struct ModelKey {
    int32_t i;
    std::string s;
    int32_t j;
    bool operator<(const ModelKey &o) const {
        if (i != o.i) return i < o.i;
        char a[6] = {0}, b[6] = {0};
        if (!s.empty()) std::memcpy(a, s.data(), std::min<size_t>(s.size(), 6));
        if (!o.s.empty()) std::memcpy(b, o.s.data(), std::min<size_t>(o.s.size(), 6));
        int c = std::memcmp(a, b, 6);
        if (c != 0) return c < 0;
        return j < o.j;
    }
};
}  // namespace

TEST_F(IxExtraRegressionTest, RandomizedCompositeModelTest) {
    create_index({mk_col("c1", TYPE_INT, 4, 0), mk_col("c2", TYPE_STRING, 6, 4),
                  mk_col("c3", TYPE_INT, 4, 10)},
                 5);
    ASSERT_EQ(ih_->file_hdr_->col_num_, 3);
    ASSERT_EQ(ih_->file_hdr_->col_tot_len_, 14);

    const std::vector<int32_t> is = {-5, -2, -1, 0, 1, 2, 5};
    const std::vector<std::string> ss = {"", "a", "aa", "ab", "b", "ba"};
    const std::vector<int32_t> js = {-2, -1, 0, 1, 2};
    std::vector<ModelKey> domain;
    for (int32_t i : is)
        for (const std::string &st : ss)
            for (int32_t j : js) domain.push_back(ModelKey{i, st, j});

    std::mt19937 rng(20260101);
    std::map<ModelKey, Rid> model;
    int rid_counter = 0;
    auto key_bytes = [](const ModelKey &k) { return pack_int_str6_int(k.i, k.s, k.j); };
    auto verify_all = [&]() {
        std::vector<KeyRid> entries;
        entries.reserve(model.size());
        for (const auto &[k, rid] : model) entries.push_back(KeyRid{key_bytes(k), rid});
        std::vector<std::string> absent;
        for (size_t t = 0; t < 5 && !domain.empty(); ++t) {
            const ModelKey &k = domain[rng() % domain.size()];
            if (!model.count(k)) absent.push_back(key_bytes(k));
        }
        expect_key_tree(entries, absent);
    };

    for (int step = 0; step < 2500; ++step) {
        const ModelKey &k = domain[rng() % domain.size()];
        std::string kb = key_bytes(k);
        int op = static_cast<int>(rng() % 100);
        if (op < 55) {  // insert
            Rid rid{rid_counter % 37, 10000 + rid_counter};
            page_id_t ret = insert_key(kb, rid);
            if (model.count(k)) {
                EXPECT_LT(ret, 0);
            } else {
                ++rid_counter;
                ASSERT_GE(ret, IX_INIT_ROOT_PAGE);
                model[k] = rid;
            }
        } else if (op < 90) {  // delete
            bool ok = delete_key(kb);
            EXPECT_EQ(ok, model.count(k) == 1);
            model.erase(k);
        } else {  // lookup
            std::vector<Rid> res;
            bool ok = get_value(kb, &res);
            EXPECT_EQ(ok, model.count(k) == 1);
            if (model.count(k)) {
                ASSERT_EQ(res.size(), 1u);
                EXPECT_EQ(res[0], model[k]);
            } else {
                EXPECT_TRUE(res.empty());
            }
        }
        if (step % 125 == 0) verify_all();
    }
    verify_all();

    // Range probes over the domain boundaries.
    for (const ModelKey &probe : domain) {
        std::string pk = key_bytes(probe);
        Iid lb = ih_->lower_bound(pk.data());
        Iid ub = ih_->upper_bound(pk.data());
        std::vector<Rid> below = collect_scan(ih_->leaf_begin(), lb);
        std::vector<Rid> eq = collect_scan(lb, ub);
        std::vector<Rid> above = collect_scan(ub, ih_->leaf_end());
        std::vector<Rid> exp_below, exp_eq, exp_above;
        for (const auto &[k, rid] : model) {
            if (k < probe) {
                exp_below.push_back(rid);
            } else if (probe < k) {
                exp_above.push_back(rid);
            } else {
                exp_eq.push_back(rid);
            }
        }
        EXPECT_EQ(below, exp_below);
        EXPECT_EQ(eq, exp_eq);
        EXPECT_EQ(above, exp_above);
    }

    // Drain the tree in random order and refill after a fresh restart.
    std::vector<ModelKey> live;
    for (const auto &[k, rid] : model) live.push_back(k);
    std::shuffle(live.begin(), live.end(), rng);
    for (size_t t = 0; t < live.size(); ++t) {
        ASSERT_TRUE(delete_key(key_bytes(live[t]))) << t;
        model.erase(live[t]);
        if (t % 40 == 39) verify_all();
    }
    verify_all();
    EXPECT_TRUE(model.empty());
    EXPECT_TRUE(collect_scan(ih_->leaf_begin(), ih_->leaf_end()).empty());

    for (size_t t = 0; t < 120; ++t) {
        const ModelKey &k = domain[(t * 7) % domain.size()];
        if (model.count(k)) continue;
        Rid rid{static_cast<int>(t % 19), 20000 + static_cast<int>(t)};
        ASSERT_GE(insert_key(key_bytes(k), rid), IX_INIT_ROOT_PAGE);
        model[k] = rid;
    }
    verify_all();
    close_index();
    reopen_fresh_diskmanager();
    EXPECT_EQ(ih_->file_hdr_->btree_order_, 5);
    EXPECT_EQ(ih_->file_hdr_->col_tot_len_, 14);
    verify_all();
    // Reuse after reopen: delete and reinsert half of the present keys.
    std::vector<ModelKey> again;
    for (const auto &[k, rid] : model) again.push_back(k);
    for (size_t t = 0; t < again.size(); t += 2) {
        ASSERT_TRUE(delete_key(key_bytes(again[t])));
        model.erase(again[t]);
    }
    verify_all();
    for (size_t t = 0; t < again.size(); t += 2) {
        Rid rid{static_cast<int>(t % 23), 30000 + static_cast<int>(t)};
        ASSERT_GE(insert_key(key_bytes(again[t]), rid), IX_INIT_ROOT_PAGE);
        model[again[t]] = rid;
    }
    verify_all();
}


TEST_F(IxExtraRegressionTest, ManyColumnCompositeKeyAndEmptyColumns) {
    // 20 string cols * 25 bytes + one int = 504 bytes (<= IX_MAX_COL_LEN 512).
    std::vector<ColMeta> cols;
    for (int i = 0; i < 20; ++i) {
        cols.push_back(mk_col("c" + std::to_string(i), TYPE_STRING, 25, i * 25));
    }
    cols.push_back(mk_col("tail", TYPE_INT, 4, 500));
    create_index(cols);
    ASSERT_EQ(ih_->file_hdr_->col_num_, 21);
    EXPECT_EQ(ih_->file_hdr_->col_tot_len_, 504);
    EXPECT_EQ(ih_->file_hdr_->btree_order_,
              static_cast<int>((PAGE_SIZE - sizeof(IxPageHdr)) / (504 + sizeof(Rid)) - 1));

    auto make_key = [](int n, int32_t tail) {
        std::string k(504, '\0');
        // bytes 496..499 (inside the last 25-byte column) hold n big-endian
        k[496] = static_cast<char>((n >> 24) & 0xff);
        k[497] = static_cast<char>((n >> 16) & 0xff);
        k[498] = static_cast<char>((n >> 8) & 0xff);
        k[499] = static_cast<char>(n & 0xff);
        std::memcpy(k.data() + 500, &tail, 4);
        return k;
    };
    struct Entry {
        int n;
        int32_t tail;
        Rid rid;
    };
    std::vector<Entry> entries;
    int idx = 0;
    for (int n : {5, 17, 0, 99, 42, 7, 63, 12, 88, 3, 51, 28}) {
        for (int32_t tail : {-5, 5}) {
            entries.push_back(Entry{n, tail, Rid{idx % 7, 8000 + idx}});
            ++idx;
        }
    }
    std::vector<Entry> shuffled = entries;
    std::mt19937 rng(1717);
    std::shuffle(shuffled.begin(), shuffled.end(), rng);
    for (const Entry &e : shuffled) {
        ASSERT_GE(insert_key(make_key(e.n, e.tail), e.rid), IX_INIT_ROOT_PAGE);
    }
    auto build = [&](std::vector<Entry> src) {
        std::sort(src.begin(), src.end(), [](const Entry &a, const Entry &b) {
            if (a.n != b.n) return a.n < b.n;
            return a.tail < b.tail;
        });
        std::vector<KeyRid> out;
        for (const Entry &e : src) out.push_back(KeyRid{make_key(e.n, e.tail), e.rid});
        return out;
    };
    std::vector<std::string> absent = {make_key(1, -5), make_key(42, 0), make_key(100, 5)};
    expect_key_tree(build(entries), absent);

    std::vector<Entry> remaining;
    for (size_t t = 0; t < entries.size(); ++t) {
        if (t % 3 == 0) {
            EXPECT_TRUE(delete_key(make_key(entries[t].n, entries[t].tail)));
        } else {
            remaining.push_back(entries[t]);
        }
    }
    expect_key_tree(build(remaining), absent);
    close_index();
    reopen_fresh_diskmanager();
    EXPECT_EQ(ih_->file_hdr_->col_num_, 21);
    EXPECT_EQ(ih_->file_hdr_->col_tot_len_, 504);
    EXPECT_EQ(ih_->file_hdr_->col_types_.size(), 21u);
    expect_key_tree(build(remaining), absent);

    // Zero columns are rejected before any file is created.
    EXPECT_THROW(ix_manager_->create_index("table3", {}), InvalidColLengthError);
    EXPECT_FALSE(ix_manager_->exists("table3", std::vector<ColMeta>{}));
}


// ---------------------------------------------------------------------------
// Key-based IxScan constructor (resolves bounds under the tree latch)
// ---------------------------------------------------------------------------

TEST_F(IxExtraRegressionTest, KeyScanResolvesBoundsUnderLockAndSurvivesStaleIid) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 4);
    std::map<int32_t, Rid> mock;
    for (int32_t k = 10; k <= 200; k += 10) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
        mock[k] = rid_for_int(k);
    }
    auto expect_range = [&](int32_t lo, bool lo_excl, int32_t hi, bool hi_excl,
                            const std::vector<int32_t> &expected) {
        std::vector<Rid> got = collect_key_scan(pack_int(lo), lo_excl, pack_int(hi), hi_excl);
        std::vector<Rid> exp;
        for (int32_t k : expected) exp.push_back(rid_for_int(k));
        EXPECT_EQ(got, exp) << "lo=" << lo << (lo_excl ? ")" : "]") << " hi=" << hi
                            << (hi_excl ? ")" : "]");
    };

    // All four lower/upper inclusivity combinations, boundaries present.
    expect_range(40, false, 100, false, {40, 50, 60, 70, 80, 90, 100});
    expect_range(40, true, 100, false, {50, 60, 70, 80, 90, 100});
    expect_range(40, false, 100, true, {40, 50, 60, 70, 80, 90});
    expect_range(40, true, 100, true, {50, 60, 70, 80, 90});

    // Boundaries absent from the tree (values between keys and outside range).
    expect_range(35, false, 95, false, {40, 50, 60, 70, 80, 90});
    expect_range(35, true, 95, true, {40, 50, 60, 70, 80, 90});
    expect_range(5, false, 15, true, {10});
    expect_range(205, false, 300, true, {});
    expect_range(0, false, 5, true, {});
    expect_range(10, false, 10, false, {10});
    expect_range(10, true, 10, false, {});
    expect_range(10, false, 10, true, {});
    expect_range(10, true, 10, true, {});

    // Stale-Iid scenario: bounds computed with the old API become invalid after
    // deletes merge/free leaves; the key-based constructor must re-resolve.
    std::string lo_key = pack_int(40), hi_key = pack_int(100);
    Iid old_lo = ih_->lower_bound(lo_key.data());
    Iid old_hi = ih_->upper_bound(hi_key.data());
    (void)old_lo;
    (void)old_hi;
    for (int32_t k = 70; k <= 200; k += 10) {
        ASSERT_TRUE(delete_key(pack_int(k))) << k;
        mock.erase(k);
    }
    // The old upper Iid page has been merged/freed by now.
    expect_range(40, false, 100, false, {40, 50, 60});
    expect_range(40, true, 100, true, {50, 60});
    // Invalidate the lower side as well.
    for (int32_t k : {10, 20, 30}) {
        ASSERT_TRUE(delete_key(pack_int(k))) << k;
        mock.erase(k);
    }
    expect_range(40, false, 100, false, {40, 50, 60});
    expect_range(10, true, 50, false, {40, 50});
    expect_int_tree(mock, {5, 100, 205});
}

TEST_F(IxExtraRegressionTest, KeyScanCompositeInclusivity) {
    create_index({mk_col("c1", TYPE_INT, 4, 0), mk_col("c2", TYPE_STRING, 8, 4),
                  mk_col("c3", TYPE_FLOAT, 4, 12)},
                 4);
    struct Entry {
        int32_t i;
        std::string s;
        float f;
        Rid rid;
    };
    auto pad8 = [](const std::string &str) {
        std::string p(8, '\0');
        if (!str.empty()) std::memcpy(p.data(), str.data(), std::min<size_t>(8, str.size()));
        return p;
    };
    auto less_e = [&](const Entry &a, const Entry &b) {
        if (a.i != b.i) return a.i < b.i;
        std::string pa = pad8(a.s), pb = pad8(b.s);
        int c = std::memcmp(pa.data(), pb.data(), 8);
        if (c != 0) return c < 0;
        return a.f < b.f;
    };
    std::vector<Entry> entries;
    int idx = 0;
    for (int32_t i : {-1, 0, 1, 2}) {
        for (const std::string &st : {"", "a", "ab"}) {
            for (float f : {-1.0f, 0.0f, 2.0f}) {
                entries.push_back(Entry{i, st, f, Rid{idx % 11, 9100 + idx}});
                ++idx;
            }
        }
    }
    std::vector<Entry> shuffled = entries;
    std::mt19937 rng(3030);
    std::shuffle(shuffled.begin(), shuffled.end(), rng);
    for (const Entry &e : shuffled) {
        ASSERT_GE(insert_key(pack_int_str_float(e.i, e.s, e.f), e.rid), IX_INIT_ROOT_PAGE);
    }
    std::vector<Entry> sorted = entries;
    std::sort(sorted.begin(), sorted.end(), less_e);

    const std::vector<Entry> probes = {
        {-1, "", -1.0f}, {0, "a", 0.0f}, {1, "aa", 0.0f}, {0, "ab", 2.0f},
        {2, "ab", 2.0f}, {2, "b", 0.0f}, {3, "", 0.0f},  {-2, "a", 0.0f}};
    for (const Entry &lo : probes) {
        for (const Entry &hi : probes) {
            if (less_e(hi, lo)) continue;
            for (bool lo_excl : {false, true}) {
                for (bool hi_excl : {false, true}) {
                    std::vector<Rid> got = collect_key_scan(
                        pack_int_str_float(lo.i, lo.s, lo.f), lo_excl,
                        pack_int_str_float(hi.i, hi.s, hi.f), hi_excl);
                    std::vector<Rid> exp;
                    for (const Entry &e : sorted) {
                        bool above_lo = lo_excl ? less_e(lo, e) : !less_e(e, lo);
                        bool below_hi = hi_excl ? less_e(e, hi) : !less_e(hi, e);
                        if (above_lo && below_hi) exp.push_back(e.rid);
                    }
                    EXPECT_EQ(got, exp)
                        << "lo=(" << lo.i << "," << lo.s << "," << lo.f << (lo_excl ? ")" : "]")
                        << " hi=(" << hi.i << "," << hi.s << "," << hi.f << (hi_excl ? ")" : "]");
                }
            }
        }
    }

    // Equal composite lower/upper bounds: inclusive-inclusive yields the entry
    // when present, exclusive forms are empty.
    {
        Rid expected{};
        bool found = false;
        for (const Entry &e : entries) {
            if (e.i == 1 && e.s == "a" && e.f == 0.0f) {
                expected = e.rid;
                found = true;
            }
        }
        ASSERT_TRUE(found);
        std::string key = pack_int_str_float(1, "a", 0.0f);
        std::vector<Rid> got = collect_key_scan(key, false, key, false);
        ASSERT_EQ(got.size(), 1u);
        EXPECT_EQ(got[0], expected);
        EXPECT_TRUE(collect_key_scan(key, true, key, false).empty());
        EXPECT_TRUE(collect_key_scan(key, false, key, true).empty());
        EXPECT_TRUE(collect_key_scan(key, true, key, true).empty());
        std::string missing = pack_int_str_float(1, "aa", 0.0f);
        EXPECT_TRUE(collect_key_scan(missing, false, missing, false).empty());
    }
}

TEST_F(IxExtraRegressionTest, KeyScanConcurrentWithRandomWrites) {
    create_index({mk_col("col1", TYPE_INT, 4, 0)}, 6);
    for (int32_t k = 0; k < 120; ++k) {
        ASSERT_GE(insert_key(pack_int(k), rid_for_int(k)), IX_INIT_ROOT_PAGE);
    }
    const int32_t kLow = 20;
    const int32_t kHigh = 100;  // exclusive

    std::atomic<bool> stop{false};
    std::atomic<int> reader_errors{0};
    std::mutex err_mtx;
    std::string first_error;

    auto record_error = [&](const std::string &msg) {
        if (reader_errors.fetch_add(1) == 0) {
            std::scoped_lock lk(err_mtx);
            first_error = msg;
        }
    };

    std::thread writer([&] {
        Transaction tx(1);
        std::mt19937 rng(987654);
        while (!stop.load()) {
            int32_t k = static_cast<int32_t>(rng() % 120);
            ih_->delete_entry(pack_int(k).c_str(), &tx);
            ih_->insert_entry(pack_int(k).c_str(), rid_for_int(k), &tx);
        }
    });

    const std::string lo_key = pack_int(kLow);
    const std::string hi_key = pack_int(kHigh);
    long total = 0;
    for (int iter = 0; iter < 400 && reader_errors.load() == 0; ++iter) {
        try {
            IxScan scan(ih_.get(), lo_key.data(), false, hi_key.data(), true, bpm_.get());
            int32_t prev = kLow - 1;
            int guard = 0;
            while (!scan.is_end()) {
                Rid rid = scan.rid();
                int32_t key = rid.slot_no;
                if (key < kLow || key >= kHigh) {
                    record_error("key out of range: " + std::to_string(key));
                    break;
                }
                if (key <= prev) {
                    record_error("keys not strictly increasing: " + std::to_string(prev) +
                                 " then " + std::to_string(key));
                    break;
                }
                if (rid != rid_for_int(key)) {
                    record_error("rid mismatch for key " + std::to_string(key));
                    break;
                }
                prev = key;
                ++total;
                scan.next();
                if (++guard > 1000) {
                    record_error("scan did not terminate");
                    break;
                }
            }
        } catch (const std::exception &e) {
            record_error(std::string("exception: ") + e.what());
        } catch (...) {
            record_error("unknown exception");
        }
        std::this_thread::yield();
    }
    stop.store(true);
    writer.join();

    EXPECT_EQ(reader_errors.load(), 0) << first_error;
    EXPECT_GT(total, 0);
    // Tree must still be intact after the writers joined.
    std::map<int32_t, Rid> mock;
    for (int32_t k = 0; k < 120; ++k) mock[k] = rid_for_int(k);
    expect_int_tree(mock, {-1, 120});
}

}  // namespace
