#!/usr/bin/env bash
# Génère les stubs Python à partir de proto/node.proto.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
python -m grpc_tools.protoc \
  -I proto \
  --python_out=src/pb \
  --grpc_python_out=src/pb \
  proto/node.proto

# Corrige l'import généré (grpcio génère "import node_pb2 as ..." sans package).
sed -i 's/^import node_pb2/from . import node_pb2/' src/pb/node_pb2_grpc.py
touch src/pb/__init__.py
echo "OK : stubs générés dans src/pb/"
