# storage test
add_executable(disk_manager_test storage/disk_manager_test.cpp)
target_link_libraries(disk_manager_test storage gtest_main)

add_executable(lru_replacer_test storage/lru_replacer_test.cpp)
target_link_libraries(lru_replacer_test lru_replacer gtest_main)

add_executable(clock_replacer_test storage/clock_replacer_test.cpp)
target_link_libraries(clock_replacer_test clock_replacer gtest_main)

add_executable(lfu_replacer_test storage/lfu_replacer_test.cpp)
target_link_libraries(lfu_replacer_test lfu_replacer gtest_main)

add_executable(buffer_pool_manager_test storage/buffer_pool_manager_test.cpp)
target_link_libraries(buffer_pool_manager_test storage gtest_main)

add_executable(record_manager_test storage/record_manager_test.cpp)
target_link_libraries(record_manager_test record gtest_main)

# index test
add_executable(b_plus_tree_insert_test index/b_plus_tree_insert_test.cpp)
target_link_libraries(b_plus_tree_insert_test system index gtest_main)

add_executable(b_plus_tree_delete_test index/b_plus_tree_delete_test.cpp)
target_link_libraries(b_plus_tree_delete_test system index gtest_main)

add_executable(b_plus_tree_concurrent_test index/b_plus_tree_concurrent_test.cpp)
target_link_libraries(b_plus_tree_concurrent_test system index gtest_main)

add_executable(b_plus_tree_extra_regression_test index/b_plus_tree_extra_regression_test.cpp)
target_link_libraries(b_plus_tree_extra_regression_test system index gtest_main)

# query test
add_executable(query_test query/query_test.cpp)

# transaction test
add_executable(transaction_test transaction/transaction_test.cpp)
target_link_libraries(transaction_test readline)

# regress test
add_executable(regress_test regress/regress_test_main.cpp regress/regress_test.cpp)

# concurrency test
add_executable(concurrency_test concurrency/concurrency_test_main.cpp concurrency/concurrency_test.cpp regress/regress_test.cpp)


# The original tests use fixed relative database names. Keep each target isolated.
function(rmdb_test name)
    set(sandbox "${CMAKE_CURRENT_BINARY_DIR}/sandbox/${name}")
    file(MAKE_DIRECTORY "${sandbox}")
    add_test(NAME ${name} COMMAND ${name} WORKING_DIRECTORY "${sandbox}")
    set_tests_properties(${name} PROPERTIES TIMEOUT 300)
endfunction()
foreach(name disk_manager_test lru_replacer_test clock_replacer_test lfu_replacer_test
             buffer_pool_manager_test record_manager_test b_plus_tree_insert_test
             b_plus_tree_delete_test b_plus_tree_concurrent_test
             b_plus_tree_extra_regression_test)
    rmdb_test(${name})
endforeach()
