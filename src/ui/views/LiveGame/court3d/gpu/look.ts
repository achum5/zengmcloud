import { HEADS } from "./setting.ts";

// THE LOOK OF THE GAME ON THE GRAPHICS CARD: as a render of it would have
// it, not pixel art - no dark edge drawn round each man or his head (see
// men.ts drawEdges, scene.ts HEAD_FRAG), lit by the building's lights (see
// meshGl.ts realLit), each man's own shade on him as he is posed (see
// meshOcclude.ts). `head`: his head's picture lit by them too, as a ball
// (see scene.ts HEAD_FRAG) - a trial, not on till the owner has seen it.
// `head3d`: his head a shape with depth, sculpted to his face's drawing (see
// headSculpt.ts, heads3d.ts), in place of its picture - as this device has
// it (see setting.ts HEADS).
export const LOOK = {
	edge: false,
	light: true,
	shade: true,
	head: false,
	get head3d() {
		return HEADS.on;
	},
	set head3d(on: boolean) {
		HEADS.on = on;
	},
};
