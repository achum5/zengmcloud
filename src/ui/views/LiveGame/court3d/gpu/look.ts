// THE LOOK OF THE GAME ON THE GRAPHICS CARD: as a render of it would have
// it, not pixel art - no dark edge drawn round each man or his head (see
// men.ts drawEdges, scene.ts HEAD_FRAG), lit by the building's lights (see
// meshGl.ts realLit), each man's own shade on him as he is posed (see
// meshOcclude.ts).
export const LOOK = {
	edge: false,
	light: true,
	shade: true,
};
