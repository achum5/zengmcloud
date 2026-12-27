# A football player's uniform and helmet

Made in Blender (bpy, see `tools/court3d-body`) on the players' own body, and
baked into `src/ui/views/LiveGame/field3d/`. Not part of the game.

```
blender -b --python gear.py -- <court3d>/bodyMesh.data.ts out
blender -b --python ../court3d-body/staffwear.py -- out/gear.npz \
	<court3d>/bodyMesh.data.ts <field3d>/gridironMesh.data.ts gearwear.py
blender -b --python helmet.py -- heads.json <field3d>/helmet.data.ts
```

- `gear.py`: pads, jersey, pants. Again whenever the body is baked again: the
  uniform is made on its points.
- `collar.py`: the jersey's neck. The same numbers in `gridironKit.ts` NECK.
- `gearwear.py`: how the uniform is held as he moves (staffwear.py's spec).
- `helmet.py`: the shell, three facemasks, the chin strap, the visor (what
  `heads.json` is: at the top of it).
