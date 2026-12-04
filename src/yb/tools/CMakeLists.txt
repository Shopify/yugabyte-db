# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# The following only applies to changes made to this file as part of YugabyteDB development.
#
# Portions Copyright (c) YugabyteDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
# in compliance with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software distributed under the License
# is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
# or implied.  See the License for the specific language governing permissions and limitations
# under the License.
#

set(YB_PCH_PREFIX tools)
set(YB_PCH_DEP_LIBS yb_test_util boost_program_options)

set(LINK_LIBS
  yb_client
  yb_common
  yb_util
  gutil
  ${YB_BASE_LIBS}
)

add_library(yb_tools_util
  data_gen_util.cc
  tools_utils.cc)
target_link_libraries(yb_tools_util
  ${LINK_LIBS})

add_executable(insert-generated-rows insert-generated-rows.cc)
target_link_libraries(insert-generated-rows
  yb_tools_util
  ${LINK_LIBS})

add_executable(yb-admin
  yb-admin_cli.cc)
target_link_libraries(yb-admin
  yb-admin_lib
  master_util
  yb_tools_util
  ${LINK_LIBS})

add_library(yb-admin_lib
  xcluster_verify.cc
  yb-admin_client.cc
  yb-admin_util.cc)
target_link_libraries(yb-admin_lib
  encryption
  server_base_proto
  yb_tools_util
  ${LINK_LIBS})

add_executable(yb-ts-cli ts-cli.cc)
target_link_libraries(yb-ts-cli
  server_base_proto
  yb_tools_util
  ${LINK_LIBS})

add_executable(data-patcher data-patcher.cc)
target_link_libraries(data-patcher boost_program_options yb_util yb_docdb log_proto log)

add_library(fs_tool fs_tool.cc)
target_link_libraries(fs_tool
  gutil
  yb_common
  server_common
  consensus
  tablet)

add_executable(ldb ldb.cc)
target_link_libraries(ldb
  rocksdb_tools
  yb_docdb)

add_executable(rocksdb_dump rocksdb_dump.cc)
target_link_libraries(rocksdb_dump
  rocksdb
  rocksdb_tools
  yb_docdb)

add_executable(yb-local-storage-probe EXCLUDE_FROM_ALL local_runtime/storage_probe.cc)
target_link_libraries(yb-local-storage-probe yb_docdb)

add_library(yb_local_pg_store EXCLUDE_FROM_ALL local_runtime/pg_local_store.cc)
target_link_libraries(yb_local_pg_store yb_docdb)

PROTOBUF_GENERATE_CPP(
  LOCAL_METADATA_SRCS LOCAL_METADATA_HDRS LOCAL_METADATA_TGTS
  SOURCE_ROOT ${CMAKE_CURRENT_SOURCE_DIR}/../..
  BINARY_ROOT ${CMAKE_CURRENT_BINARY_DIR}/../..
  PROTO_FILES local_runtime/pg_local_metadata.proto)
add_library(yb_local_metadata_proto EXCLUDE_FROM_ALL ${LOCAL_METADATA_SRCS})
target_link_libraries(yb_local_metadata_proto protobuf tablet_proto)
add_dependencies(yb_local_metadata_proto ${LOCAL_METADATA_TGTS})

add_library(yb_local_storage EXCLUDE_FROM_ALL local_runtime/pg_local_storage.cc)
target_link_libraries(yb_local_storage yb_docdb)

add_library(yb_local_catalog_transaction EXCLUDE_FROM_ALL
  local_runtime/pg_catalog_transaction.cc local_runtime/pg_local_table.cc)
target_link_libraries(yb_local_catalog_transaction
  yb_client yb_docdb pg_client_proto yb_pgwrapper
  yb_local_metadata_proto yb_local_storage yb_local_txn_store)

add_library(yb_local_txn_store EXCLUDE_FROM_ALL local_runtime/pg_local_txn_store.cc)
target_link_libraries(yb_local_txn_store yb_docdb yb_local_metadata_proto tablet yb_local_storage)

add_library(yb_local_readonly EXCLUDE_FROM_ALL local_runtime/pg_local_readonly.cc)
target_link_libraries(yb_local_readonly
  yb_docdb pg_client_proto tserver_shared tserver server_process yb_pgwrapper
  yb_local_catalog_transaction)

# In an LTO build this executable is yb-local-readonly-dynamic, and the yb-local-readonly that
# ships is its statically linked, whole-program-optimized form, as yb-server is for the master and
# tablet server. The runtime spends its time in DocDB, RocksDB and protobuf code that is otherwise
# spread over dozens of shared libraries, with every call between them through the PLT.
set(YB_LOCAL_READONLY_DYNAMIC_EXE_NAME "yb-local-readonly${YB_DYNAMICALLY_LINKED_EXE_SUFFIX}")
add_executable("${YB_LOCAL_READONLY_DYNAMIC_EXE_NAME}" EXCLUDE_FROM_ALL
  local_runtime/pg_local_readonly_main.cc)
# PgWrapper references flags defined in tserver; the local runtime constructs no TabletServer.
set(YB_LOCAL_READONLY_EXE_DEPS yb_local_readonly pq_utils tserver)
if(YB_LTO_ENABLED)
  # As for yb-master: docdb calls the ybgate C API in yb_pgbackend and links it PRIVATE, so the
  # flattened LTO link needs it on the executable's link line for lto.py to pull in its objects.
  list(APPEND YB_LOCAL_READONLY_EXE_DEPS yb_pgbackend)
endif()
target_link_libraries("${YB_LOCAL_READONLY_DYNAMIC_EXE_NAME}" ${YB_LOCAL_READONLY_EXE_DEPS})
yb_add_lto_target("${YB_LOCAL_READONLY_DYNAMIC_EXE_NAME}" yb-local-readonly "" EXCLUDE_FROM_ALL)
if(YB_LTO_ENABLED AND TARGET yb-local-readonly)
  # A whole-program link needs over 13 GiB of memory, so this one follows yb-server's.
  add_dependencies(yb-local-readonly yb-server)
endif()

add_executable(sst_dump sst_dump.cc)
target_link_libraries(sst_dump
  rocksdb_tools
  yb_docdb
  tablet_metadata)

add_executable(yb-fs_list fs_list-tool.cc)
target_link_libraries(yb-fs_list
  ${LINK_LIBS}
  fs_tool)

add_executable(yb-fs_dump fs_dump-tool.cc)
target_link_libraries(yb-fs_dump
  ${LINK_LIBS}
  fs_tool)

# Standalone check for swapped data mounts, run on the node against the data directories in
# place, with the server stopped. Links tablet_proto rather than tablet or tablet_metadata on
# purpose: the survey reads superblocks as raw protobufs, so that it cannot trigger the
# tier_paths migration that RaftGroupMetadata::LoadFromDisk performs on first read.
add_executable(yb-fs_pin fs_pin-tool.cc)
target_link_libraries(yb-fs_pin
  ${LINK_LIBS}
  tablet_proto
  yb_fs)

add_library(ysck
    ysck.cc
    ysck_remote.cc
)
target_link_libraries(ysck
  yb_client
  master_proto
  server_base_proto
  tserver_proto
  tserver_service_proto
  ${YB_BASE_LIBS}
)
add_dependencies(
  ysck
  gen_src_yb_consensus_log_proto)

add_executable(yb-ysck yb-ysck.cc)
target_link_libraries(yb-ysck
  ysck
)

add_library(yb-generate_partitions bulk_load_utils.cc yb-generate_partitions.cc)
target_link_libraries(yb-generate_partitions
  yb_client
  yb_util
  master_proto
)

add_executable(yb-generate_partitions_main yb-generate_partitions_main.cc)
target_link_libraries(yb-generate_partitions_main
  yb-generate_partitions
)

add_library(bulk_load_docdb_util bulk_load_docdb_util.cc)
target_link_libraries(bulk_load_docdb_util
  yb_docdb
)

add_executable(yb-bulk_load yb-bulk_load.cc)
target_link_libraries(yb-bulk_load
  gutil
  rocksdb
  yb_client
  bulk_load_docdb_util
  yb-generate_partitions
)

add_library(pbc_tools_lib pbc_tools_lib.cc)
target_link_libraries(pbc_tools_lib
  ${LINK_LIBS}
  encryption
)

add_executable(yb-pbc-dump pbc-dump.cc)
target_link_libraries(yb-pbc-dump
  pbc_tools_lib
)

add_executable(yb-pbc-write pbc-write.cc)
target_link_libraries(yb-pbc-write
  pbc_tools_lib
)

add_library(admin-test-base admin-test-base.cc)
target_link_libraries(admin-test-base cql_test_util integration-tests yb_test_util yb_util)

add_library(tools_test_utils tools_test_utils.cc)
target_link_libraries(tools_test_utils yb_util yb_test_util yb_common_proto)

add_library(test_admin_client test_admin_client.cc)
target_link_libraries(test_admin_client master_proto integration-tests)

add_library(yb-admin-test-base yb-admin-test-base.cc)
target_link_libraries(yb-admin-test-base integration-tests ql-dml-test-base)

set(YB_TEST_LINK_LIBS
  admin-test-base
  ysck
  yb_common_test_util
  yb-admin_lib
  yb_client
  yb_tools_util
  yb-generate_partitions
  integration-tests
  yb_docdb_test_common
  ql_util
  ql-dml-test-base
  test_admin_client
  tools_test_utils
  yb-backup-test_base
  pg_wrapper_test_base
  yb-admin-test-base
  ${YB_MIN_TEST_LIBS})
ADD_YB_TEST(ysck-test)
ADD_YB_TEST(local_runtime/pg_local_store-test)
YB_TEST_TARGET_LINK_LIBRARIES(local_runtime/pg_local_store-test yb_local_pg_store)
ADD_YB_TEST(local_runtime/pg_local_txn_store-test)
YB_TEST_TARGET_LINK_LIBRARIES(local_runtime/pg_local_txn_store-test yb_local_txn_store)
ADD_YB_TEST(local_runtime/pg_local_shared_commit-test)
YB_TEST_TARGET_LINK_LIBRARIES(local_runtime/pg_local_shared_commit-test
  yb_local_readonly yb_local_txn_store)
ADD_YB_TEST(local_runtime/pg_local_ysql-test)
YB_TEST_TARGET_LINK_LIBRARIES(local_runtime/pg_local_ysql-test yb_local_pg_store yb_local_readonly)
ADD_YB_TEST(local_runtime/pg_local_readonly-test)
YB_TEST_TARGET_LINK_LIBRARIES(local_runtime/pg_local_readonly-test yb_local_readonly)
if(TARGET yb-local-readonly)
  ADD_YB_TEST_DEPENDENCIES(local_runtime/pg_local_readonly-test yb-local-readonly)
else()
  # An LTO build that skips the final link has only the dynamically linked executable.
  ADD_YB_TEST_DEPENDENCIES(
    local_runtime/pg_local_readonly-test "${YB_LOCAL_READONLY_DYNAMIC_EXE_NAME}")
endif()
ADD_YB_TEST(yb-bulk_load-test)
ADD_YB_TEST_DEPENDENCIES(yb-bulk_load-test
  yb-generate_partitions_main
  yb-bulk_load)
ADD_YB_TEST(ysck_remote-test)
ADD_YB_TEST(yb-admin-snapshot-schedule-test)
ADD_YB_TEST_DEPENDENCIES(yb-admin-snapshot-schedule-test
  yb-admin)
ADD_YB_TEST(yb-admin-test)
ADD_YB_TEST_DEPENDENCIES(yb-admin-test
  yb-admin)
YB_TEST_TARGET_LINK_LIBRARIES(yb-admin-test cql_test_util)
ADD_YB_TEST(yb-admin-multi-master-test)
ADD_YB_TEST_DEPENDENCIES(yb-admin-multi-master-test
  yb-admin)
ADD_YB_TEST(yb-ts-cli-test)
ADD_YB_TEST_DEPENDENCIES(yb-ts-cli-test
  yb-ts-cli)
ADD_YB_TEST(ldb_test)
ADD_YB_TEST(rocksdb_dump_test)
ADD_YB_TEST(data-patcher-test)
ADD_YB_TEST_DEPENDENCIES(data-patcher-test data-patcher)
ADD_YB_TEST(yb-backup/yb-backup-test)
ADD_YB_TEST(yb-backup/yb-backup-cross-feature-test)
ADD_YB_TEST(yb-backup/yb-backup-during-ddl-test)
ADD_YB_TEST(yb-admin-snapshot-test)
ADD_YB_TEST(yb-admin-xcluster-test)
ADD_YB_TEST(xcluster_verify-test)
ADD_YB_TEST(yb-admin_client-test)
ADD_YB_TEST(yb-admin-are-nodes-safe-test)
ADD_YB_TEST(pbc_tools_test)

add_executable(run-with-timeout run-with-timeout.cc)
target_link_libraries(run-with-timeout yb_util)

add_executable(sys-catalog-tool sys-catalog-tool.cc)
target_link_libraries(sys-catalog-tool boost_program_options master)

set(YB_BACKUP_TEST_BASE_SRCS
    yb-backup/yb-backup-test_base.cc)
set(YB_BACKUP_TEST_BASE_DEPS
    pg_wrapper_test_base
    yb_ysql_binary_runner
    admin-test-base)
ADD_YB_TEST_LIBRARY(yb-backup-test_base
                    SRCS ${YB_BACKUP_TEST_BASE_SRCS}
                    DEPS ${YB_BACKUP_TEST_BASE_DEPS})

# hnsw_tool bundles its own pgvector backend so that the libpq dependency (pulled in via
# pq_utils) stays scoped to this tool and does not leak into other consumers of ann_methods.
add_executable(hnsw_tool hnsw_tool.cc pgvector_wrapper.cc)
target_link_libraries(hnsw_tool
                      boost_program_options
                      ann_methods
                      pq_utils
                      yb_util
                      yb_docdb
                      vector_index)
add_dependencies(hnsw_tool postgres)

add_executable(clockbound_dump clockbound_dump.cc)
target_link_libraries(clockbound_dump
  clockbound yb_common yb_util)

macro(yb_add_script SCRIPT_NAME)
  add_custom_command(
    OUTPUT ${CMAKE_BINARY_DIR}/bin/${SCRIPT_NAME}
    COMMAND ${CMAKE_COMMAND} -E copy
      ${CMAKE_CURRENT_SOURCE_DIR}/${SCRIPT_NAME}
      ${CMAKE_BINARY_DIR}/bin/${SCRIPT_NAME}
    DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/${SCRIPT_NAME}
    COMMENT "Copying ${SCRIPT_NAME} to bin"
  )
  add_custom_target(${SCRIPT_NAME} ALL DEPENDS ${CMAKE_BINARY_DIR}/bin/${SCRIPT_NAME})
endmacro()

yb_add_script(flamegraph.pl)
yb_add_script(stackcollapse-perf.pl)
