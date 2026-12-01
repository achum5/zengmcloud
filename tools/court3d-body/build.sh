#!/bin/sh
# The players' body, built in Blender from the court's Classic player and
# baked for the court, his shoes modeled in Blender and put on it (and the
# same shoe cut low, cut high and made the old canvas way, as offsets from
# it), his uniform - jersey and shorts, hung as cloth, and how far his
# shorts stand off his thighs - and the shade of his creases; then the
# officials' and the coaches' clothes on him, a file of their own, and his
# hands, made to go over the end of his forearm (see
# classic.py, weights.py, bake.py, shoe.py, shoes.py, clothes.py,
# garments.py, drape.py, shade.py, staff.py, staffwear.py, hand.py):
#
#   sh tools/court3d-body/build.sh [work_dir]
set -e
WORK=${1:-/tmp/court3d-body}
mkdir -p "$WORK/out"
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
cd "$ROOT"
COURT3D_BODY_OUT="$WORK/masses.json" npx vitest run --project basketball src/ui/views/LiveGame/court3d/meshMasses.test.ts
blender -b --factory-startup --python "$HERE/classic.py" -- "$WORK/masses.json" "$WORK/out" "${FACES:-6000}"
blender -b --factory-startup --python "$HERE/weights.py" -- "$WORK/masses.json" "$WORK/out/classic.blend" "$WORK/out/weights.npz"
python3 "$HERE/bake.py" "$WORK/masses.json" "$WORK/out" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
blender -b --factory-startup --python "$HERE/shoe.py" -- "$WORK/out" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
python3 "$HERE/shoes.py" "$WORK/out/shoe-mid.npz" src/ui/views/LiveGame/court3d/bodyMesh.data.ts "$WORK/out/shoe-low.npz" "$WORK/out/shoe-high.npz" "$WORK/out/shoe-canvas.npz"
blender -b --factory-startup --python "$HERE/clothes.py" -- src/ui/views/LiveGame/court3d/bodyMesh.data.ts "$WORK/out"
python3 "$HERE/garments.py" "$WORK/out/clothes.npz" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
python3 "$HERE/drape.py" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
python3 "$HERE/shade.py" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
blender -b --factory-startup --python "$HERE/staff.py" -- src/ui/views/LiveGame/court3d/bodyMesh.data.ts "$WORK/out"
blender -b --factory-startup --python "$HERE/staffwear.py" -- "$WORK/out/staff.npz" src/ui/views/LiveGame/court3d/bodyMesh.data.ts src/ui/views/LiveGame/court3d/staffMesh.data.ts
python3 "$HERE/hand.py" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
npx oxfmt src/ui/views/LiveGame/court3d/handMesh.data.ts src/ui/views/LiveGame/court3d/handMesh.meta.ts
