/* Copyright (c) 2023 Renmin University of China
RMDB is licensed under Mulan PSL v2.
You can use this software according to the terms and conditions of the Mulan PSL v2.
You may obtain a copy of Mulan PSL v2 at:
        http://license.coscl.org.cn/MulanPSL2
THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
See the Mulan PSL v2 for more details. */

#pragma once

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "execution_defs.h"
#include "execution_manager.h"
#include "executor_abstract.h"
#include "index/ix.h"
#include "system/sm.h"

class IndexScanExecutor : public AbstractExecutor {
   private:
    std::string tab_name_;                      // 表名称
    TabMeta tab_;                               // 表的元数据
    std::vector<Condition> conds_;              // 扫描条件
    RmFileHandle *fh_;                          // 表的数据文件句柄
    std::vector<ColMeta> cols_;                 // 需要读取的字段
    size_t len_;                                // 选取出来的一条记录的长度
    std::vector<Condition> fed_conds_;          // 扫描条件，和conds_字段相同

    std::vector<std::string> index_col_names_;  // index scan涉及到的索引包含的字段
    IndexMeta index_meta_;                      // index scan涉及到的索引元数据
    IxIndexHandle *ih_ = nullptr;

    Rid rid_;
    std::string lower_key_, upper_key_;
    bool lower_exclusive_ = false;
    bool upper_exclusive_ = false;
    bool empty_range_ = false;
    std::unique_ptr<RecScan> scan_;

    SmManager *sm_manager_;

    static void fill_min(const ColMeta &col, char *dest) {
        if (col.type == TYPE_INT) {
            int32_t v = std::numeric_limits<int32_t>::min();
            memcpy(dest, &v, sizeof(v));
        } else if (col.type == TYPE_FLOAT) {
            float v = std::numeric_limits<float>::lowest();
            memcpy(dest, &v, sizeof(v));
        } else {
            memset(dest, 0, col.len);
        }
    }

    static void fill_max(const ColMeta &col, char *dest) {
        if (col.type == TYPE_INT) {
            int32_t v = std::numeric_limits<int32_t>::max();
            memcpy(dest, &v, sizeof(v));
        } else if (col.type == TYPE_FLOAT) {
            float v = std::numeric_limits<float>::max();
            memcpy(dest, &v, sizeof(v));
        } else {
            memset(dest, 0xFF, col.len);
        }
    }

    static void encode_value(const Value &val, const ColMeta &col, char *dest) {
        memset(dest, 0, col.len);
        if (col.type == TYPE_INT) {
            int32_t v;
            if (val.type == TYPE_INT) {
                v = val.int_val;
            } else {
                v = static_cast<int32_t>(val.float_val);
            }
            memcpy(dest, &v, sizeof(v));
        } else if (col.type == TYPE_FLOAT) {
            float v;
            if (val.type == TYPE_FLOAT) {
                v = val.float_val;
            } else {
                v = static_cast<float>(val.int_val);
            }
            memcpy(dest, &v, sizeof(v));
        } else {
            size_t n = std::min(static_cast<size_t>(col.len), val.str_val.size());
            if (n > 0) memcpy(dest, val.str_val.data(), n);
        }
    }

    // Returns true if cond constrains index column col (literal on the RHS).
    bool cond_on_col(const Condition &cond, const ColMeta &col) const {
        return cond.is_rhs_val && cond.lhs_col.tab_name == tab_name_ &&
               cond.lhs_col.col_name == col.name;
    }

    void build_bounds() {
        const int ncol = static_cast<int>(index_meta_.cols.size());
        std::vector<ColType> types;
        std::vector<int> lens;
        for (const auto &c : index_meta_.cols) {
            types.push_back(c.type);
            lens.push_back(c.len);
        }
        const int total_len = index_meta_.col_tot_len;
        auto cmp_keys = [&](const std::string &a, const std::string &b) {
            return ix_compare(a.data(), b.data(), types, lens);
        };

        // Build the equality prefix.
        std::string eq_key(total_len, '\0');
        int prefix_len = 0;
        int eq_cols = 0;
        for (int i = 0; i < ncol; ++i) {
            const ColMeta &col = index_meta_.cols[i];
            const Condition *eq_cond = nullptr;
            for (const auto &cond : fed_conds_) {
                if (cond.op == OP_EQ && cond_on_col(cond, col)) {
                    eq_cond = &cond;
                    break;
                }
            }
            if (!eq_cond) break;
            encode_value(eq_cond->rhs_val, col, eq_key.data() + prefix_len);
            prefix_len += col.len;
            eq_cols++;
        }

        lower_key_ = eq_key;
        upper_key_ = eq_key;
        lower_exclusive_ = upper_exclusive_ = false;

        // Helper: fill trailing columns after column index start_col with min/max.
        auto fill_trailing = [&](std::string &key, int start_col, bool max) {
            int off = 0;
            for (int i = 0; i < ncol; ++i) {
                if (i >= start_col) {
                    if (max) fill_max(index_meta_.cols[i], key.data() + off);
                    else fill_min(index_meta_.cols[i], key.data() + off);
                }
                off += index_meta_.cols[i].len;
            }
        };

        if (eq_cols < ncol) {
            const ColMeta &rng_col = index_meta_.cols[eq_cols];
            const int rng_off = prefix_len;

            // Lower range bounds on rng_col (GT / GE).
            bool has_lower = false;
            std::string best_lower(total_len, '\0');
            bool best_lower_excl = false;
            for (const auto &cond : fed_conds_) {
                if (!cond_on_col(cond, rng_col)) continue;
                if (cond.op != OP_GT && cond.op != OP_GE) continue;
                std::string cand(total_len, '\0');
                if (prefix_len > 0) memcpy(cand.data(), eq_key.data(), prefix_len);
                encode_value(cond.rhs_val, rng_col, cand.data() + rng_off);
                fill_trailing(cand, eq_cols + 1, cond.op == OP_GT);
                bool cand_excl = (cond.op == OP_GT);
                if (!has_lower) {
                    best_lower = cand;
                    best_lower_excl = cand_excl;
                    has_lower = true;
                } else {
                    int c = cmp_keys(cand, best_lower);
                    if (c > 0 || (c == 0 && cand_excl && !best_lower_excl)) {
                        best_lower = cand;
                        best_lower_excl = cand_excl;
                    }
                }
            }
            if (has_lower) {
                lower_key_ = best_lower;
                lower_exclusive_ = best_lower_excl;
            } else {
                fill_trailing(lower_key_, eq_cols, false);
            }

            // Upper range bounds on rng_col (LT / LE).
            bool has_upper = false;
            std::string best_upper(total_len, '\0');
            bool best_upper_excl = false;
            for (const auto &cond : fed_conds_) {
                if (!cond_on_col(cond, rng_col)) continue;
                if (cond.op != OP_LT && cond.op != OP_LE) continue;
                std::string cand(total_len, '\0');
                if (prefix_len > 0) memcpy(cand.data(), eq_key.data(), prefix_len);
                encode_value(cond.rhs_val, rng_col, cand.data() + rng_off);
                fill_trailing(cand, eq_cols + 1, cond.op == OP_LE);
                bool cand_excl = (cond.op == OP_LT);
                if (!has_upper) {
                    best_upper = cand;
                    best_upper_excl = cand_excl;
                    has_upper = true;
                } else {
                    int c = cmp_keys(cand, best_upper);
                    if (c < 0 || (c == 0 && cand_excl && !best_upper_excl)) {
                        best_upper = cand;
                        best_upper_excl = cand_excl;
                    }
                }
            }
            if (has_upper) {
                upper_key_ = best_upper;
                upper_exclusive_ = best_upper_excl;
            } else {
                fill_trailing(upper_key_, eq_cols, true);
            }
        }

        int kc = cmp_keys(lower_key_, upper_key_);
        empty_range_ = kc > 0 || (kc == 0 && (lower_exclusive_ || upper_exclusive_));
    }

    bool record_matches(const RmRecord &record) {
        if (fed_conds_.empty()) return true;
        auto rec = std::make_unique<RmRecord>(record);
        for (const auto &cond : fed_conds_) {
            ColMeta lhs_meta = *get_col(cols_, cond.lhs_col);
            Value lhs_val = fetchColumnValue(rec, lhs_meta);
            if (cond.is_rhs_val) {
                if (!cmpVal(lhs_val, cond.rhs_val, cond.op)) return false;
            } else {
                ColMeta rhs_meta = *get_col(cols_, cond.rhs_col);
                Value rhs_val = fetchColumnValue(rec, rhs_meta);
                if (!cmpVal(lhs_val, rhs_val, cond.op)) return false;
            }
        }
        return true;
    }

    void advance_to_match() {
        while (scan_ && !scan_->is_end()) {
            rid_ = scan_->rid();
            auto record = fh_->get_record(rid_, context_);
            if (record_matches(*record)) return;
            scan_->next();
        }
    }

   public:
    IndexScanExecutor(SmManager *sm_manager, std::string tab_name, std::vector<Condition> conds,
                      std::vector<std::string> index_col_names, Context *context) {
        sm_manager_ = sm_manager;
        context_ = context;
        tab_name_ = std::move(tab_name);
        tab_ = sm_manager_->db_.get_table(tab_name_);
        conds_ = std::move(conds);
        index_col_names_ = index_col_names;
        index_meta_ = *(tab_.get_index_meta(index_col_names_));
        fh_ = sm_manager_->fhs_.at(tab_name_).get();
        cols_ = tab_.cols;
        len_ = cols_.back().offset + cols_.back().len;
        std::map<CompOp, CompOp> swap_op = {
            {OP_EQ, OP_EQ}, {OP_NE, OP_NE}, {OP_LT, OP_GT}, {OP_GT, OP_LT}, {OP_LE, OP_GE}, {OP_GE, OP_LE},
        };

        for (auto &cond : conds_) {
            if (cond.lhs_col.tab_name != tab_name_) {
                // lhs is on other table, now rhs must be on this table
                assert(!cond.is_rhs_val && cond.rhs_col.tab_name == tab_name_);
                std::swap(cond.lhs_col, cond.rhs_col);
                cond.op = swap_op.at(cond.op);
            }
        }
        fed_conds_ = conds_;
        auto name = sm_manager_->get_ix_manager()->get_index_name(tab_name_, index_meta_.cols);
        ih_ = sm_manager_->ihs_.at(name).get();
    }

    size_t tupleLen() const override { return len_; }
    std::string get_tableName() override { return tab_name_; }

    const std::vector<ColMeta> &cols() const override { return cols_; }

    std::string getType() override { return "IndexScanExecutor"; }

    void beginTuple() override {
        if (context_ && context_->lock_mgr_ && context_->txn_)
            context_->lock_mgr_->lock_shared_on_table(context_->txn_, fh_->GetFd());
        scan_.reset();
        build_bounds();
        if (empty_range_) return;
        // Resolve both physical positions under the same latch as the scan.
        scan_ = std::make_unique<IxScan>(ih_, lower_key_.data(), lower_exclusive_,
                                         upper_key_.data(), upper_exclusive_, sm_manager_->get_bpm());
        advance_to_match();
    }

    void nextTuple() override {
        if (!scan_ || scan_->is_end()) return;
        scan_->next();
        advance_to_match();
    }

    bool is_end() const override { return !scan_ || scan_->is_end(); }

    std::unique_ptr<RmRecord> Next() override {
        return fh_->get_record(rid_, context_);
    }

    Rid &rid() override { return rid_; }
};
