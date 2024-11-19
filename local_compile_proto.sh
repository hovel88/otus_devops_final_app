#!/bin/bash
# set -x

export SRC_DIR=src/proto
export DST_DIR=src/pb

# protoc --proto_path=$SRC_DIR --python_out=$DST_DIR       $SRC_DIR/storage_types.proto
# protoc --proto_path=$SRC_DIR --grpc_python_out=$DST_DIR  $SRC_DIR/storage.proto
# protoc --proto_path=$SRC_DIR --python_out=$DST_DIR       $SRC_DIR/auth_types.proto
# protoc --proto_path=$SRC_DIR --grpc_python_out=$DST_DIR  $SRC_DIR/auth.proto
python3 -m grpc_tools.protoc --proto_path=$SRC_DIR --python_out=$DST_DIR       $SRC_DIR/storage_types.proto
python3 -m grpc_tools.protoc --proto_path=$SRC_DIR --grpc_python_out=$DST_DIR  $SRC_DIR/storage.proto
python3 -m grpc_tools.protoc --proto_path=$SRC_DIR --python_out=$DST_DIR       $SRC_DIR/auth_types.proto
python3 -m grpc_tools.protoc --proto_path=$SRC_DIR --grpc_python_out=$DST_DIR  $SRC_DIR/auth.proto
