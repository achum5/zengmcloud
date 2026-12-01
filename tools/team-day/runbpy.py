# Runs a Blender script with the pip bpy module: python runbpy.py script.py -- args
import sys, runpy
import bpy  # noqa: F401
script = sys.argv[1]
sys.argv = ["blender"] + sys.argv[2:]
runpy.run_path(script, run_name="__main__")
