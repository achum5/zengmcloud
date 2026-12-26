#!/bin/sh
# The players' body, built in Blender on a sculpted athlete stood on the
# court's skeleton and baked for the court, his shoes modeled in Blender
# and put on it (and the same shoe cut low, cut high and made the old
# canvas way, as offsets from it), his uniform - jersey and shorts, hung as
# cloth, and how far his shorts stand off his thighs - and the shade of his
# creases, his jersey's collar; then the officials' and the coaches'
# clothes on him, a file of their own, his hands, made to go over the end
# of his forearm, a player's street clothes, a file of their own; then his
# neck made a man's own - and what is worn round it let out to it - and his
# coarser bodies for far off (see human.py, weights.py, bake.py, shoe.py,
# shoes.py, clothes.py, garments.py, drape.py, shade.py, collar.py,
# staff.py, staffwear.py, hand.py, street.py, streetwear.py, seen.py,
# neck.py, nape.py, ankle.py, yoke.py, lods.ts):
#
#   sh tools/court3d-body/build.sh [work_dir]
#
# (Then his jersey and shorts as cloth that moves, learned again on the new
# ones: sh tools/court3d-body/cloth/build.sh. Till then they go with his
# bones as baked, and clothMoves.test.ts fails.)
set -e
WORK=${1:-/tmp/court3d-body}
mkdir -p "$WORK/out"
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
cd "$ROOT"
COURT3D_BODY_OUT="$WORK/masses.json" npx vitest run --project basketball src/ui/views/LiveGame/court3d/meshMasses.test.ts
blender -b --factory-startup --python "$HERE/human.py" -- "$WORK/masses.json" "$WORK/out" "${FACES:-5400}"
blender -b --factory-startup --python "$HERE/weights.py" -- "$WORK/masses.json" "$WORK/out/classic.blend" "$WORK/out/weights.npz"
python3 "$HERE/bake.py" "$WORK/masses.json" "$WORK/out" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
blender -b --factory-startup --python "$HERE/shoe.py" -- "$WORK/out" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
python3 "$HERE/shoes.py" "$WORK/out/shoe-mid.npz" src/ui/views/LiveGame/court3d/bodyMesh.data.ts "$WORK/out/shoe-low.npz" "$WORK/out/shoe-high.npz" "$WORK/out/shoe-canvas.npz"
blender -b --factory-startup --python "$HERE/clothes.py" -- src/ui/views/LiveGame/court3d/bodyMesh.data.ts "$WORK/out"
python3 "$HERE/garments.py" "$WORK/out/clothes.npz" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
python3 "$HERE/drape.py" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
python3 "$HERE/shade.py" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
python3 "$HERE/collar.py" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
blender -b --factory-startup --python "$HERE/staff.py" -- src/ui/views/LiveGame/court3d/bodyMesh.data.ts "$WORK/out"
blender -b --factory-startup --python "$HERE/staffwear.py" -- "$WORK/out/staff.npz" src/ui/views/LiveGame/court3d/bodyMesh.data.ts src/ui/views/LiveGame/court3d/staffMesh.data.ts
python3 "$HERE/hand.py" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
npx oxfmt src/ui/views/LiveGame/court3d/handMesh.data.ts src/ui/views/LiveGame/court3d/handMesh.meta.ts
blender -b --factory-startup --python "$HERE/street.py" -- src/ui/views/LiveGame/court3d/bodyMesh.data.ts "$WORK/out"
blender -b --factory-startup --python "$HERE/streetwear.py" -- "$WORK/out/street.npz" src/ui/views/LiveGame/court3d/bodyMesh.data.ts src/ui/views/LiveGame/court3d/streetMesh.data.ts
python3 "$HERE/neck.py" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
python3 "$HERE/nape.py" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
python3 "$HERE/ankle.py" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
python3 "$HERE/yoke.py" src/ui/views/LiveGame/court3d/bodyMesh.data.ts
node tools/court3d-body/lods.ts
npx oxfmt src/ui/views/LiveGame/court3d/bodyMesh.data.ts src/ui/views/LiveGame/court3d/bodyMesh.meta.ts src/ui/views/LiveGame/court3d/staffMesh.data.ts src/ui/views/LiveGame/court3d/streetMesh.data.ts src/ui/views/LiveGame/court3d/bodyLods.data.ts
