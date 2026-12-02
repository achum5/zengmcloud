#!/bin/sh
# The trading cards' art, light and foil, rendered in Blender and written to
# public/img/cards (see relief.py for how; designs.py, modern.py, eras.py and
# foils.py for what):
#
#   sh tools/cards/build.sh [work_dir] [name ...]
#
# A name is the start of what to render ("hardwood", "foil/gold", "tile");
# nothing renders everything, about an hour and a half on four cores.
# CARDS_DRAFT=1 renders small and rough, in about ten minutes.
# CARDS_REUSE=1 uses the renders already in work_dir again, to change only
# how they are laid over the printing or saved (seconds).
#
# Needs Python with Blender's module, numpy and Pillow:
#   pip install bpy numpy pillow
set -e
HERE=$(cd "$(dirname "$0")" && pwd)
cd "$HERE/../.."
"${PYTHON:-python3}" "$HERE/build.py" "$@"
