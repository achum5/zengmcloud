// A LIT SCREEN AS A CAMERA SEES IT: the boards round the floor, the ribbons,
// the scoreboard. Everything else in the building is lit by its lamps, and
// toned as film is (see toneTable.ts): the brighter, the paler. An LED board
// is not: it gives off its picture itself, set as bright as the camera takes
// it - so its white is the picture's white and its blue as blue as it was
// painted. (Toned with the rest till 2026-12-22: blue came out (98, 131, 241),
// orange peach, white grey - a printed sign.)
//
// `screenLit`: the color on the picture for so much light (linear) off it.
export const SCREEN_GLSL = `
vec3 screenLit(vec3 c) {
	c = clamp(c, 0.0, 1.0);
	return mix(c * 12.92, 1.055 * pow(c, vec3(1.0 / 2.4)) - 0.055, step(0.0031308, c));
}`;

// A color as a board's lamps give it off: run up toward as bright as they
// go, its hue kept - a dark one never as dark as in print (a board can't
// show a dark red or a navy but by dimming its lamps, and none is run dim).
const DRIVE = 0.45;
export const ledColor = (color: string): string => {
	const m = /^#?([\da-f]{6})$/i.exec(color.trim());
	if (!m) {
		return color;
	}
	const n = Number.parseInt(m[1]!, 16);
	const rgb = [(n >> 16) & 255, (n >> 8) & 255, n & 255];
	const most = Math.max(...rgb);
	// (Black: lamps off.)
	if (most < 24) {
		return color;
	}
	// (A gray one less so, the grayer the less: a near-black turned up was a
	// pale mauve board, the little color in it all there was to see.)
	const drive = DRIVE * Math.min(1, (most - Math.min(...rgb)) / most / 0.4);
	const k = (255 * drive + most * (1 - drive)) / most;
	return `#${rgb
		.map((v) =>
			Math.min(255, Math.round(v * k))
				.toString(16)
				.padStart(2, "0"),
		)
		.join("")}`;
};
