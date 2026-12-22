#!/bin/sh
# The players' shoes made again (shoe.py, in Blender) and put on the body as
# it is - in his uniform, his creases shaded - in place of the shoes he has,
# all else of him kept as it is; then his creases' shade worked out again
# (shade.py) and the files laid out as the repository has them:
#
#   sh tools/court3d-body/reshoe.sh [work_dir]
#
# (A body baked again from the start - build.sh - gets its shoes there.)
set -e
WORK=${1:-/tmp/court3d-shoes}
mkdir -p "$WORK"
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
cd "$ROOT"
BODY=src/ui/views/LiveGame/court3d/bodyMesh.data.ts
blender -b --factory-startup --python "$HERE/shoe.py" -- "$WORK" "$BODY"
python3 "$HERE/shoes.py" "$WORK/shoe-mid.npz" "$BODY" "$WORK/shoe-low.npz" "$WORK/shoe-high.npz" "$WORK/shoe-canvas.npz"
python3 "$HERE/shade.py" "$BODY"
npx prettier --write "$BODY" src/ui/views/LiveGame/court3d/bodyMesh.meta.ts
node tools/court3d-body/lods.ts
