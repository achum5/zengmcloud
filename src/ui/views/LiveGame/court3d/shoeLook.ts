import type { RGB } from "./gameBall.ts";

// HOW A SHOE IS MADE, painted on the mesh's shoe (meshBody.ts SHOE_PARTS):
// its upper knit, open over his toes - or, till KNIT_FROM, leather - a wing
// up each side of it from its sole to its laces in the shoe's second color,
// no brand's mark, its sole cut along its side, its pull tab a strap of
// that color. The colors the same on the page (shoeWing, for
// sculpt.ts) as on the card (SHOE_GLSL); the knit, the edges, the stitches
// and the cuts only on the card, and only seen close. (A real shoe's picture
// is laid over all of it: see shoeArt.ts.)
//
// Places on it: t from its heel (0) to its toe (1), h heights (of his) off
// the floor.

// The season they came to be knit, not leather (the year it ends).
export const KNIT_FROM = 2012;

// How long a shoe is, of his height (meshBody.ts SHOE_ALONG over his foot).
const LONG = 0.168;
export const SHOE_LONG = LONG;
// The wing: from the sole (heights) up to the laces (of how high the shoe
// is); its back edge and its front, at the one and at the other (t); how much
// its back edge is hollowed; a line behind it, so far off, half as wide
// (heights).
const WING = {
	low: 0.018,
	top: 0.78,
	back: [0.33, 0.45],
	front: [0.625, 0.525],
	hollow: 0.045,
	line: 0.0042,
	half: 0.0007,
} as const;
// How far inside the wing's edge a place on the shoe's side is (heights; less
// than 0, outside it): `tall`, how high the shoe is.
export const shoeWing = (t: number, h: number, tall: number): number => {
	const k = Math.min(
		1,
		Math.max(0, (h - WING.low) / (WING.top * tall - WING.low)),
	);
	const back =
		WING.back[0] +
		(WING.back[1] - WING.back[0]) * k +
		WING.hollow * 4 * k * (1 - k);
	const front = WING.front[0] + (WING.front[1] - WING.front[0]) * k;
	return Math.min(t - back, front - t) * LONG * 0.92;
};

// The laces: a shade off the shoe - near white on a white one, lighter on a
// dark one.
export const lacesOn = (shoe: RGB): RGB => {
	const light = 0.2126 * shoe[0] + 0.7152 * shoe[1] + 0.0722 * shoe[2] > 128;
	const to = (c: number) => (light ? c * 0.9 : c + (255 - c) * 0.32);
	return [to(shoe[0]), to(shoe[1]), to(shoe[2])];
};

const f = (x: number) => (Number.isInteger(x) ? `${x}.0` : `${x}`);

// (After WORN_GLSL: its lines and cells are the same.)
export const SHOE_GLSL = `// How far inside the wing up a shoe's side a place on it is, feet.
float shoeWing(float t, float h, float tall, float H) {
	float k = clamp((h - ${f(WING.low)}) / (${f(WING.top)} * tall - ${f(WING.low)}), 0.0, 1.0);
	float back = mix(${f(WING.back[0])}, ${f(WING.back[1])}, k) + ${f(WING.hollow * 4)} * k * (1.0 - k);
	return min(t - back, mix(${f(WING.front[0])}, ${f(WING.front[1])}, k) - t) * ${f(+(LONG * 0.92).toFixed(5))} * H;
}
// Its upper there: \`side\` out from the middle of it, feet.
vec3 shoeUpper(vec3 c, vec3 accent, float t, float h, float tall, float side, float H, bool leather) {
	float d = shoeWing(t, h, tall, H);
	float on = inkIn(d);
	float close = wornNear();
	if (close > 0.0) {
		float lines = dot(c, vec3(0.2126, 0.7152, 0.0722)) < 90.0 ? 2.2 : 1.0;
		if (leather) {
			// Two rows of stitches inside its edge.
			float near = wornSeen(0.012);
			float dash = mix(0.6, smoothstep(0.2, 0.4, abs(fract((t * ${f(LONG)} + h) * H * 60.0) - 0.5) + 0.1), near);
			tone -= 0.2 * close * dash * (wornLine(d - 0.009, 0.004) + wornLine(d - 0.017, 0.004));
		} else {
			// Knit: a mesh of six-sided cells, their holes open over his toes.
			vec2 q = vec2(t * ${f(LONG)} * H, h * H - abs(side));
			float near = wornSeen(0.0125) * (1.0 - on);
			if (near > 0.0) {
				float in1 = wornCell(q * 80.0).z;
				float open = mix(0.3, 1.0, smoothstep(0.55, 0.78, t));
				tone -= 0.2 * lines * open * near * (smoothstep(0.16, 0.3, in1) - 0.3);
			}
		}
		// The wing's shade on the shoe, close by its edge; the line behind it.
		float by = clamp(1.0 + min(d, 0.0) / 0.014, 0.0, 1.0);
		tone -= 0.16 * close * by * by * (1.0 - on);
		tone -= 0.12 * close * lines * wornLine(d + ${f(WING.line)} * H, ${f(WING.half * 2)} * H) * step(t, 0.52);
		tone += 0.05 * close * wornLine(d - 0.004, 0.005);
	}
	return mix(c, accent, on);
}
// And the side of its sole: \`up\` from its bottom to its top.
void shoeSole(float t, float up) {
	float close = wornNear();
	if (close <= 0.0) {
		return;
	}
	// (A long cut low at his toes and up round his heel, the foam under it set
	// in; two short ones over it at his heel.)
	float at = mix(0.86, 0.56, smoothstep(0.0, 0.62, t));
	float px = max(artPx / 0.09, 1e-4);
	float cut = clamp((0.035 - abs(up - at)) / px + 0.5, 0.0, 1.0) * min(1.0, 0.07 / px);
	tone -= close * (0.05 * smoothstep(at + 0.02, at - 0.02, up) + 0.2 * cut);
	for (int i = 0; i < 2; i++) {
		float a = 0.7 - 0.13 * float(i) - 0.25 * t;
		float c = clamp((0.024 - abs(up - a)) / px + 0.5, 0.0, 1.0) * min(1.0, 0.05 / px);
		tone -= 0.14 * close * c * smoothstep(0.4 - 0.1 * float(i), 0.3 - 0.1 * float(i), t);
	}
}
// And its pull tab: a strap, woven.
void shoeTab(float h, float H) {
	tone -= 0.12 * wornSeen(0.012) * (0.5 + 0.5 * sin(h * H * 520.0));
}
`;
