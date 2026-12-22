#!/bin/sh
# HIS JERSEY AND SHORTS AS CLOTH THAT MOVES, learned again (clothMoves.ts):
# after his uniform is baked again (garments.py) - till then he wears it as
# baked, going with his bones and no more. Real games played and taped (his
# bones 60 times a second), the uniform hung on him as cloth through them all,
# what it did learned, and put where the game has it. Python with numpy,
# scipy, numba and torch; about an hour on four cores.
#
#   sh tools/court3d-body/cloth/build.sh [work_dir]
set -e
export CLOTH_LAB=${1:-/tmp/court3d-cloth}
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)
PY=${PYTHON:-python3}
mkdir -p "$CLOTH_LAB/games" "$CLOTH_LAB/hung"
cd "$ROOT"
GEN_DIR="$CLOTH_LAB/games" GEN_SEEDS=11,44 npx vitest run --project basketball tools/court3d-tape/realGames.test.ts
CLOTH_GAMES="$CLOTH_LAB/games/real_11.json:60,$CLOTH_LAB/games/real_44.json:110" CLOTH_OUT="$CLOTH_LAB" npx vitest run --project basketball "$HERE/bones.test.ts"
for p in 0 1 2 3; do
	(for t in 0 1; do $PY "$HERE/hangall.py" "$CLOTH_LAB/tape$t" "$CLOTH_LAB/hung/$t" $p 4; done) &
done
wait
rm -f "$CLOTH_LAB/lift.npz"
$PY "$HERE/fit.py" 15 11 48 all
for p in 0 1 2 3; do $PY "$HERE/planes.py" $p 4 & done
wait
$PY "$HERE/tune.py" "$CLOTH_LAB/model.pkl" "$CLOTH_LAB/tuned.pkl" 5000 25 all
$PY "$HERE/export.py" "$CLOTH_LAB/tuned.pkl" src/ui/views/LiveGame/court3d/clothMoves.data.ts
npx oxfmt src/ui/views/LiveGame/court3d/clothMoves.data.ts
# (And what the test holds the game to: its STILL and RUNNING.)
$PY "$HERE/ref.py" "$CLOTH_LAB/tuned.pkl" "$(ls "$CLOTH_LAB"/hung/*.npz | sed -n 61p)"
