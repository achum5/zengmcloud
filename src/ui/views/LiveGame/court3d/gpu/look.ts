// THE LOOK OF THE GAME ON THE GRAPHICS CARD: as a render of it would have
// it, not pixel art - no dark edge drawn round each man or his head (see
// men.ts drawEdges, scene.ts HEAD_FRAG), lit by the building's lights (see
// meshGl.ts realLit), each man's own shade on him as he is posed (see
// meshOcclude.ts). `head`: his head's picture lit by them too, as a ball
// (see scene.ts HEAD_FRAG) - a trial, not on till the owner has seen it.
// `head3d`: his head a shape with depth, made from his face's drawing (see
// headGeo.ts, heads3d.ts), in place of its picture - a trial too, the same.
export const LOOK = {
	edge: false,
	light: true,
	shade: true,
	head: false,
	head3d: false,
};
