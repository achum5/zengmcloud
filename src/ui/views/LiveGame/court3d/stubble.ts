// HIS STUBBLE, GROWN WHERE A MAN'S BEARD IS: over his lip, on his chin, along
// his jaw and up in front of his ears, thinner on his cheeks and either side
// of the tuft under his lip, thinning out under his jaw - told by where on his
// head a point of his skin is, so that it goes all round his jaw in one.
//
// faces.js draws it (its `head.shave`) as one flat black, half see-through,
// round his mouth and up his cheeks as seen from in front. On a head in the
// round that was soot wiped across him: a gray smear with an edge, not hairs,
// and the sides of his jaw bare (Alex, 2026-12-23: "coal spread across their
// faces"). Only how dark it is, is faces.js's now.
//
// Worked out twice, line for line: a pixel at a time on a head seen close
// (STUBBLE_GLSL, see gpu/heads3d.ts), and once into the picture of one seen
// small (stubbleAt, see headCast.ts) - which costs nothing drawn.

export type Stubble = {
	// What of his skin's red, green and blue (0 - 1) a hair over it leaves.
	left: readonly [number, number, number];
	// How much of his skin his hairs cover, where they are thickest; how much
	// of that is seen as single hairs.
	cover: number;
	grain: number;
	// The foot of his nose, his mouth, the foot of his chin: down his head
	// from the middle of it (faces.js units).
	foot: number;
	mouth: number;
	chin: number;
	// On his scalp too, his head shaved, or his hair faded at the sides or cut
	// to a shade all over: so much of his skin there, how far down the sides
	// of him it thins out, and what of his skin's light a hair leaves there.
	scalp?: { cover: number; soft: number; left: number };
};

// (`cover`: so much of him for how dark faces.js has it, no more than `most`.
// `grain`: in single hairs so much of it - from a close shave, none, to all;
// each hair so far across and down, faces.js units, fewer and more of them
// over so far. `fair`: fair hair so much of its own color, seen against his
// skin. `warm`: so much more of his skin's red left than of the rest of it.)
const HAIR = {
	cover: 0.7,
	most: 0.34,
	grain: 0.85,
	from: 0.08,
	all: 0.25,
	fair: 0.8,
	warm: 0.12,
	over: [1.5, 2.4],
	patch: [15, 0.22],
} as const;
// (Its top, round him - radians from straight ahead: under his nose; from so
// far round, over so much, down so much of the way to his mouth; from there up
// his cheek to the side of his ear, so far down his head. Soft over so
// far under his nose, and up his cheek.)
const TOP = {
	lip: 5,
	corner: [0.34, 0.3, 0.6],
	cheek: [0.55, 0.85, 26],
	soft: [24, 46],
} as const;
// (Its back: so far forward in front of his ear, and under it - from so far
// down him, over so far; soft over so far.)
const BACK = { ear: 16, jaw: -8, from: 72, over: 36, soft: 22 } as const;
// (Under his jaw, where he faces so far down over so much: so much less.)
const UNDER = { from: 0.6, over: 0.4, less: 0.8 } as const;
// (Thinner on his cheeks; and the bare spots beside the tuft under his lip:
// so far out from it, so far under his mouth, so big.)
const CHEEK = { from: 0.4, over: 0.35, less: 0.3 } as const;
const SPOT = { x: 25, y: 19, w: 9, h: 9, less: 0.5 } as const;

// HIS SCALP'S, his head shaved: up from his hairline - so far down his head
// over his brow; from so far round him (radians), over so much, in front of his
// ear; and from there round behind it to his nape. Soft over so far.
const LINE = {
	brow: -112,
	ear: [0.72, 0.55, 30],
	nape: [1.7, 0.8, 78],
	soft: 26,
} as const;
// (Faded, or cut to a shade: faces.js draws no hair there, a shadow on his
// scalp, less and less of it down the sides of him. Hair cut that close covers
// so much of him where it is thickest - cut to a shade all over; down a fade,
// right under his hair - and is gone at his hairline, soft over so far round
// the sides. In no color of its own but his skin's, darker: his scalp in the
// shade of them, `least` of its light left at the least.)
const SHADE = { all: 0.72, fade: 0.85, soft: 105, least: 0.16 } as const;

const smooth = (t: number) => {
	const c = t < 0 ? 0 : t > 1 ? 1 : t;
	return c * c * (3 - 2 * c);
};

// His, for how dark faces.js has it (`dark`, 0 - 1) and his hair and skin
// (0 - 255): none, clean shaven.
export const stubbleOf = (
	{
		stubble: dark,
		hair,
		stubbleHair,
		shaved,
		faded,
		skin,
	}: {
		stubble?: number;
		hair: readonly [number, number, number];
		stubbleHair?: readonly [number, number, number];
		shaved?: boolean;
		faded?: "all" | "fade";
		skin: readonly [number, number, number];
	},
	at: Pick<Stubble, "foot" | "mouth" | "chin">,
): Stubble | undefined => {
	const beard = Math.max(0, dark ?? 0);
	if (beard <= 0 && !faded) {
		return;
	}
	const own = stubbleHair ?? hair;
	const fair = smooth(
		((own[0] * 0.3 + own[1] * 0.59 + own[2] * 0.11) / 255 - 0.2) / 0.35,
	);
	const much = 1 - fair * (1 - HAIR.fair);
	const left = [0, 1, 2].map((i) =>
		Math.min(1, (own[i]! * much) / Math.max(1, skin[i]!)),
	) as [number, number, number];
	// (His skin through it, its red the most - dark hairs over skin are darker
	// skin, never gray.)
	left[0] = Math.min(1, Math.max(...left) + HAIR.warm);
	const cover = Math.min(HAIR.most, beard * HAIR.cover);
	return {
		left,
		cover,
		grain: faded
			? HAIR.grain
			: HAIR.grain * smooth((beard - HAIR.from) / (HAIR.all - HAIR.from)),
		...at,
		...(faded
			? {
					scalp: {
						cover: SHADE[faded],
						soft: SHADE.soft,
						left: Math.max(SHADE.least, left[1], left[2]),
					},
				}
			: shaved && {
					scalp: { cover, soft: LINE.soft, left: Math.max(left[1], left[2]) },
				}),
	};
};

// How much of his skin it covers at a point of his head (x across, y down, z
// ahead of the middle of it), which faces so far down.
export const stubbleAt = (
	S: Stubble,
	x: number,
	y: number,
	z: number,
	down: number,
) => {
	const out = Math.abs(x);
	const a = Math.atan2(out, z);
	const lip = S.foot + TOP.lip;
	const corner =
		lip +
		(S.mouth - lip) *
			TOP.corner[2] *
			smooth((a - TOP.corner[0]) / TOP.corner[1]);
	const up = smooth((a - TOP.cheek[0]) / TOP.cheek[1]);
	const top = corner + (TOP.cheek[2] - corner) * up;
	const soft = TOP.soft[0] + (TOP.soft[1] - TOP.soft[0]) * up;
	const back =
		BACK.ear + (BACK.jaw - BACK.ear) * smooth((y - BACK.from) / BACK.over);
	const cheek =
		smooth((a - CHEEK.from) / CHEEK.over) *
		(1 - smooth((y - S.mouth) / (S.chin - S.mouth)));
	const sx = (out - SPOT.x) / SPOT.w;
	const sy = (y - S.mouth - SPOT.y) / SPOT.h;
	return (
		S.cover *
		smooth((y - top) / soft + 0.35) *
		smooth((z - back) / BACK.soft + 0.5) *
		(1 - UNDER.less * smooth((down - UNDER.from) / UNDER.over)) *
		(1 - CHEEK.less * cheek) *
		(1 - SPOT.less * Math.exp(-sx * sx - sy * sy))
	);
};
// (And how much of his scalp.)
export const scalpShadeAt = (S: Stubble, x: number, y: number, z: number) => {
	if (!S.scalp) {
		return 0;
	}
	const a = Math.atan2(Math.abs(x), z);
	const round = smooth((a - LINE.ear[0]) / LINE.ear[1]);
	const ear = LINE.brow + (LINE.ear[2] - LINE.brow) * round;
	const line =
		ear + (LINE.nape[2] - ear) * smooth((a - LINE.nape[0]) / LINE.nape[1]);
	const softly = LINE.soft + (S.scalp.soft - LINE.soft) * round;
	return S.scalp.cover * smooth((line + LINE.soft / 2 - y) / softly);
};

const f = (v: number) => {
	const s = String(v);
	return /[.e]/.test(s) ? s : `${s}.0`;
};
// (The same; and its hairs over it, thick and thin, `px` of his units a pixel:
// none told apart where a pixel is as big as one. `uStubble`: left, cover;
// `uStubbleAt`: foot, mouth, chin, grain; `uScalp`: his scalp's
// cover, soft, left.)
export const STUBBLE_GLSL = `
float stubbleSoft(float t) { return smoothstep(0.0, 1.0, t); }
float stubbleHash(vec2 p) {
	vec3 q = fract(vec3(p.xyx) * 0.1031);
	q += dot(q, q.yzx + 33.33);
	return fract((q.x + q.y) * q.z);
}
float stubbleNoise(vec2 p) {
	vec2 i = floor(p);
	vec2 t = p - i;
	t = t * t * (3.0 - 2.0 * t);
	return mix(
		mix(stubbleHash(i), stubbleHash(i + vec2(1.0, 0.0)), t.x),
		mix(stubbleHash(i + vec2(0.0, 1.0)), stubbleHash(i + vec2(1.0, 1.0)), t.x),
		t.y) * 2.0 - 1.0;
}
// (Single hairs over it: two layers of them, each its own way - no rows of
// them. Laid flat round him.)
float stubbleHairs(vec2 q, float px) {
	float one = uStubbleAt.w * (1.0 - smoothstep(0.6, 1.6, px));
	if (one <= 0.0) {
		return 1.0;
	}
	vec2 h = vec2(0.94 * q.x + 0.34 * q.y, 0.94 * q.y - 0.34 * q.x);
	vec2 l = vec2(0.87 * q.x - 0.5 * q.y, 0.87 * q.y + 0.5 * q.x);
	vec2 size = vec2(${f(HAIR.over[0])}, ${f(HAIR.over[1])});
	return 1.0 + one * (stubbleNoise(h / size) + stubbleNoise(l / (size * 0.8) + 37.0)) * 0.7;
}
float stubbleAt(vec3 p, float down, float px) {
	float far = abs(p.x);
	float a = atan(far, p.z);
	float lip = uStubbleAt.x + ${f(TOP.lip)};
	float corner = lip + (uStubbleAt.y - lip) * ${f(TOP.corner[2])} *
		stubbleSoft((a - ${f(TOP.corner[0])}) / ${f(TOP.corner[1])});
	float up = stubbleSoft((a - ${f(TOP.cheek[0])}) / ${f(TOP.cheek[1])});
	float top = mix(corner, ${f(TOP.cheek[2])}, up);
	float s = stubbleSoft((p.y - top) / mix(${f(TOP.soft[0])}, ${f(TOP.soft[1])}, up) + 0.35);
	float back = mix(${f(BACK.ear)}, ${f(BACK.jaw)}, stubbleSoft((p.y - ${f(BACK.from)}) / ${f(BACK.over)}));
	s *= stubbleSoft((p.z - back) / ${f(BACK.soft)} + 0.5);
	s *= 1.0 - ${f(UNDER.less)} * stubbleSoft((down - ${f(UNDER.from)}) / ${f(UNDER.over)});
	s *= 1.0 - ${f(CHEEK.less)} * stubbleSoft((a - ${f(CHEEK.from)}) / ${f(CHEEK.over)}) *
		(1.0 - stubbleSoft((p.y - uStubbleAt.y) / (uStubbleAt.z - uStubbleAt.y)));
	vec2 spot = vec2(far - ${f(SPOT.x)}, p.y - uStubbleAt.y - ${f(SPOT.y)}) / vec2(${f(SPOT.w)}, ${f(SPOT.h)});
	s *= 1.0 - ${f(SPOT.less)} * exp(-dot(spot, spot));
	s *= uStubble.w;
	if (s <= 0.0) {
		return 0.0;
	}
	vec2 flat2 = vec2(sign(p.x) * a * 100.0, p.y);
	// (Even down the back of him, where that comes round to its other end.)
	s *= 1.0 + ${f(HAIR.patch[1])} * min(1.0, (3.1416 - a) * 4.0) * stubbleNoise(flat2 / ${f(HAIR.patch[0])});
	return s * stubbleHairs(flat2, px);
}
float scalpShadeAt(vec3 p, float px) {
	float a = atan(abs(p.x), p.z);
	float round = stubbleSoft((a - ${f(LINE.ear[0])}) / ${f(LINE.ear[1])});
	float line = mix(${f(LINE.brow)}, ${f(LINE.ear[2])}, round);
	line = mix(line, ${f(LINE.nape[2])}, stubbleSoft((a - ${f(LINE.nape[0])}) / ${f(LINE.nape[1])}));
	float s = uScalp.x * stubbleSoft((line + ${f(LINE.soft / 2)} - p.y) / mix(${f(LINE.soft)}, uScalp.y, round));
	return s <= 0.0 ? 0.0 : min(0.95, s * stubbleHairs(vec2(sign(p.x) * a * 100.0, p.y), px));
}
`;
