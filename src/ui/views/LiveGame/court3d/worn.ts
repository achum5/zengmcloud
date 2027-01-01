import type {
	KneeStyle,
	TightsLength,
	WristWidth,
} from "../../../../common/playerGear.ts";
import type { Gear } from "./figure.ts";
import type { RGB } from "./gameBall.ts";
import { MARK_GLSL, MARK_OF } from "./gearMarks.ts";
import { MESH_BONES, MESH_REST } from "./meshBody.ts";

// WHAT HE WEARS ON HIS ARMS AND LEGS: an undershirt's sleeves, his sleeve, his
// wristband, a pad on his elbow; his tights, a sleeve on his calf or his knee, his socks, a brace on
// his ankle. Each is one piece of cloth on a limb, from so far along it to so
// far along it, made of something - and all of them drawn the one way, by
// what they are made of: as thick as it is (the piece stands off him by so
// much: wornOut), its edges rolled and clean however near he is seen, a hem
// inside them, its shade on what is under it, its knit, ribs or cells. Two
// pieces over each other are one over the other, in the order they are put
// on.
//
// Far along: an arm 0 at his shoulder, 1 at his elbow, 2 at his wrist; a leg
// 0 at his hip, 1 at his knee, 2 at his ankle. How far round: from the point
// of his elbow, or the front of his kneecap - told where he is at rest, so a
// pad stays on his knee however his leg is lifted.
//
// The colors, the hems and where each ends are the same on the page
// (wornAt, for sculpt.ts) as on the card (WORN_GLSL); the thickness, the
// lean of the cloth and what it is knit of only on the card.

// ---- what each is made of -------------------------------------------------------

// (Feet: how thick it is, how wide the hem inside its edge is, how much of
// its edge is rolled; and how much thicker its pad.)
type Fabric = { thick: number; hem: number; roll: number; pad: number };
export const FABRIC_NAMES = [
	// Compression knit: sleeves, tights.
	"knit",
	// Terrycloth: wristbands.
	"terry",
	// A sock's ribbed cotton.
	"rib",
	// Compression knit with a pad of cells of foam over the joint.
	"cells",
	// A brace: a sleeve of neoprene, a hinged bar up each side, a strap over
	// and under his knee.
	"hinged",
	// An old pad: thick foam, stitched across.
	"foam",
	// Webbing strapped round his ankle.
	"straps",
] as const;
export type FabricName = (typeof FABRIC_NAMES)[number];
const IN = 1 / 12;
export const FABRICS: Record<FabricName, Fabric> = {
	knit: { thick: 0.05 * IN, hem: 0.7 * IN, roll: 0.12 * IN, pad: 0 },
	terry: { thick: 0.26 * IN, hem: 0, roll: 0.42 * IN, pad: 0 },
	rib: { thick: 0.1 * IN, hem: 0.55 * IN, roll: 0.16 * IN, pad: 0 },
	cells: { thick: 0.06 * IN, hem: 0.7 * IN, roll: 0.12 * IN, pad: 0.34 * IN },
	hinged: { thick: 0.14 * IN, hem: 0.45 * IN, roll: 0.18 * IN, pad: 0.3 * IN },
	foam: { thick: 0.24 * IN, hem: 0.5 * IN, roll: 0.35 * IN, pad: 0.24 * IN },
	straps: { thick: 0.16 * IN, hem: 0.5 * IN, roll: 0.18 * IN, pad: 0 },
};
const fabric = (name: FabricName) => FABRIC_NAMES.indexOf(name);
// How much darker (or, on a dark one, lighter) a hem is, and its stitching.
const HEM_TONE = 0.045;

// ---- where each is on him -------------------------------------------------------

export type Worn = { from: number; to: number; color: RGB; fabric: number };
// (Up his thigh under his shorts, down his ankle in his shoe, onto his hand:
// past the end of the limb.)
const ON = 9;

// The sleeves of an undershirt: tight to his arm, to the middle of his
// biceps. And how high it comes round his neck: a level (of his height, as he
// is at rest) in the middle of it, so much lower for each so much forward -
// the neck it goes round (so much of his height either side of its middle),
// and the rib of its collar, so wide (feet).
export const UNDERSHIRT = {
	to: 0.52,
	neck: [0.7305, 0.32],
	round: 0.042,
	rib: 0.062,
} as const;
// His sleeve: to his wrist from the middle of his biceps, as every one of
// them is worn (his shoulder bare over it); to his wrist from just under his
// elbow; or on his upper arm alone.
export const SLEEVE = {
	full: [0.5, 1.985],
	forearm: [1.06, 1.985],
	upper: [0.24, 0.9],
} as const;
// A wristband, just up his forearm from the bone of his wrist.
export const WRIST: Record<WristWidth, readonly [number, number]> = {
	thin: [1.8, 1.94],
	wide: [1.64, 1.93],
	long: [1.42, 1.95],
};
export const ELBOW_PAD = [0.66, 1.4] as const;
// His tights down to his ankle, the middle of his calf, just under his knee
// (compression shorts: only so far past his shorts' hem, of his thigh).
export const TIGHTS_TO: Record<Exclude<TightsLength, "shorts">, number> = {
	full: ON,
	three: 1.42,
	knee: 1.2,
};
export const SHORTS_BELOW = 0.13;
export const KNEE: Record<KneeStyle, readonly [number, number]> = {
	sleeve: [0.74, 1.28],
	padded: [0.7, 1.32],
	brace: [0.68, 1.36],
	pad: [0.84, 1.17],
};
const KNEE_OF: Record<KneeStyle, FabricName> = {
	sleeve: "knit",
	padded: "cells",
	brace: "hinged",
	pad: "foam",
};
// A sleeve on his calf, from just under his kneecap into his sock.
export const CALF_FROM = 1.14;
// How high a brace on his ankle comes on a real man (of his height, as
// gearEra.ts SOCK_TOP).
export const BRACE_TOP = 0.1;

// The pieces on each limb, in the order he puts them on (a place for each,
// `undefined` one he has not on): his arms (right, left), his legs.
export const ARM_PIECES = 4;
export const LEG_PIECES = 5;
export const WORN_PIECES = ARM_PIECES + LEG_PIECES;
// (Which of his legs' his sock is: a brace on his ankle over it, the next.)
export const SOCK_PIECE = 3;
export type WornLimbs = {
	arms: [(Worn | undefined)[], (Worn | undefined)[]];
	legs: [(Worn | undefined)[], (Worn | undefined)[]];
};
export const wornBy = (
	// (None in anything but his uniform: his socks are all he has on under it.)
	gear: Gear | undefined,
	sock: RGB | undefined,
	rgb: (color: string) => RGB,
	// How far up his shin his socks and a brace on his ankle come, and how
	// far down his thigh his shorts (of each).
	at: { sock: number; brace: number; hem: number },
): WornLimbs => {
	const piece = (
		on: { color: string } | undefined | false,
		[from, to]: readonly [number, number],
		of: FabricName,
	): Worn | undefined =>
		on ? { from, to, color: rgb(on.color), fabric: fabric(of) } : undefined;
	const arm = (w: "R" | "L") => {
		const { tee, sleeve, elbow, wrist } = gear ?? {};
		return [
			piece(tee ? { color: tee } : undefined, [-ON, UNDERSHIRT.to], "knit"),
			piece(
				sleeve?.arms.includes(w) && sleeve,
				SLEEVE[sleeve?.elbow ? "forearm" : sleeve?.upper ? "upper" : "full"],
				"knit",
			),
			piece(elbow?.arms.includes(w) && elbow, ELBOW_PAD, "cells"),
			piece(
				wrist?.arms.includes(w) && wrist,
				WRIST[wrist?.width ?? "wide"],
				"terry",
			),
		];
	};
	const leg = (w: "R" | "L") => {
		const { tights, calf, knee, ankle } = gear ?? {};
		const length = tights?.length ?? "full";
		const style = knee?.style ?? "sleeve";
		return [
			piece(
				tights?.legs.includes(w) && tights,
				[-ON, length === "shorts" ? at.hem + SHORTS_BELOW : TIGHTS_TO[length]],
				"knit",
			),
			piece(calf?.legs.includes(w) && calf, [CALF_FROM, ON], "knit"),
			piece(knee?.legs.includes(w) && knee, KNEE[style], KNEE_OF[style]),
			sock && {
				from: 2 - at.sock,
				to: ON,
				color: sock,
				fabric: fabric("rib"),
			},
			piece(ankle?.legs.includes(w) && ankle, [2 - at.brace, ON], "straps"),
		];
	};
	return { arms: [arm("R"), arm("L")], legs: [leg("R"), leg("L")] };
};

// From where to where along a limb anything at all is worn (a little past it,
// its shade): the rest of it - most men's arms, their thighs - is skin, and
// nothing more to work out on the card. (None: from past the end to before the
// start of it.)
const PAST = 0.06;
export const wornReach = (
	pieces: readonly (Worn | undefined)[],
): [number, number] => {
	let from = ON;
	let to = -ON;
	for (const piece of pieces) {
		if (piece !== undefined) {
			from = Math.min(from, piece.from - PAST);
			to = Math.max(to, piece.to + PAST);
		}
	}
	return [from, to];
};

// What is on a limb so far along it (`len`: how long that part of it is,
// feet), as far as the page draws it: its color and how much darker it is
// there - and how far in from its edge.
export const wornAt = (
	pieces: readonly (Worn | undefined)[],
	s: number,
	len: number,
): { piece: Worn; tone: number; into: number } | undefined => {
	for (let i = pieces.length - 1; i >= 0; i--) {
		const piece = pieces[i];
		if (piece && s >= piece.from && s <= piece.to) {
			const into = Math.min(s - piece.from, piece.to - s) * len;
			const { hem } = FABRICS[FABRIC_NAMES[piece.fabric]!];
			return { piece, into, tone: into < hem ? -HEM_TONE : 0 };
		}
	}
};

// ---- the marks on them ----------------------------------------------------------

// Where on a piece its marks are (which are whose: see gearMarks.ts): how far
// from its top or its bottom (feet; or a place along his limb: `at`), how far
// round (from the point of his elbow or his kneecap to the outside of him,
// 1.57), and how big the square it is in the middle of (feet).
type MarkAt = { of: number; round: number; size: number } & (
	| { top: number }
	| { bottom: number }
	| { middle: true }
);
const MARKS: {
	leg: boolean;
	piece: number;
	// (The one nearer the top of it, then any other.)
	marks: readonly MarkAt[];
}[] = [
	{
		leg: false,
		piece: 1,
		marks: [
			{ of: MARK_OF.sleeveTop, round: 1.5, size: 0.15, top: 0.17 },
			{ of: MARK_OF.sleeveWrist, round: 2.05, size: 0.15, bottom: 0.16 },
		],
	},
	{
		leg: false,
		piece: 3,
		marks: [{ of: MARK_OF.wristband, round: 2.05, size: 0.14, middle: true }],
	},
	{
		leg: false,
		piece: 2,
		marks: [{ of: MARK_OF.elbow, round: 1.3, size: 0.13, middle: true }],
	},
	{
		leg: true,
		piece: 4,
		marks: [{ of: MARK_OF.ankle, round: 1.5, size: 0.12, top: 0.09 }],
	},
	{
		leg: true,
		piece: 0,
		marks: [{ of: MARK_OF.tights, round: 1.35, size: 0.17, bottom: 0.17 }],
	},
	{
		leg: true,
		piece: 1,
		marks: [{ of: MARK_OF.calf, round: 1.3, size: 0.16, top: 0.17 }],
	},
	{
		leg: true,
		piece: 2,
		marks: [{ of: MARK_OF.knee, round: 0.6, size: 0.15, bottom: 0.13 }],
	},
	{
		leg: true,
		piece: SOCK_PIECE,
		marks: [
			{ of: MARK_OF.sockTop, round: 1.65, size: 0.14, top: 0.115 },
			{ of: MARK_OF.sockLow, round: 0.85, size: 0.15, top: 0.255 },
		],
	},
];

// ---- on the card ----------------------------------------------------------------

const f = (x: number) => {
	const s = `${+x.toFixed(6)}`;
	return /[.e]/.test(s) ? s : `${s}.0`;
};
const v = (c: readonly number[]) => `vec${c.length}(${c.map(f).join(", ")})`;
// Where a limb lies as he is at rest (heights): from where, and which way.
const restOf = (bone: string) => {
	const at = MESH_BONES.indexOf(bone) * 12;
	return {
		from: Array.from(MESH_REST.subarray(at, at + 3)),
		way: Array.from(MESH_REST.subarray(at + 3, at + 6)),
	};
};
const UPPER_AT = restOf("upperL");
const FORE_AT = restOf("foreL");
const THIGH_AT = restOf("thighL");

// Which way out of his arm or his leg a point of him is, as he is at rest
// (`y`, heights): x toward the point of his elbow or his kneecap, y toward
// his side - for both programs, his points' and his pixels'.
// (And how far past the edge of an undershirt's collar he is, feet: down
// his neck, or out over his shoulders from it.)
export const WORN_WAY_GLSL = `float collarIn(vec3 y, float H) {
	float d = (${f(UNDERSHIRT.neck[0])} - ${f(UNDERSHIRT.neck[1])} * y.x - y.z)
		* ${f(1 / Math.hypot(1, UNDERSHIRT.neck[1]))};
	return (d > 0.0 ? max(d, abs(y.y) - ${f(UNDERSHIRT.round)}) : d) * H;
}
vec2 wornWay(vec3 y, bool leg) {
	y.y = abs(y.y);
	if (leg) {
		vec3 d = y - ${v(THIGH_AT.from)};
		return vec2(d.x, d.y - d.z * ${f(THIGH_AT.way[1]! / THIGH_AT.way[2]!)});
	}
	vec3 d = y - ${v(UPPER_AT.from)};
	vec3 e = y - ${v(FORE_AT.from)};
	return vec2(
		-(d.x - max(0.0, dot(e, ${v(FORE_AT.way)})) * ${f(FORE_AT.way[0]!)}),
		dot(d, ${v([0, -UPPER_AT.way[2]!, UPPER_AT.way[1]!])})
	);
}
`;
const FABRIC_GLSL = `const vec4 FABRIC[${FABRIC_NAMES.length}] = vec4[${FABRIC_NAMES.length}](${FABRIC_NAMES.map(
	(name) => {
		const { thick, hem, roll, pad } = FABRICS[name];
		return v([thick, hem, roll, pad]);
	},
).join(", ")});
`;
// (Of the marks on a piece, the one nearest there: which, how far round it is,
// how far down from it, how big.)
const markRows = (leg: boolean) =>
	MARKS.filter((row) => row.leg === leg)
		.map(({ piece, marks }) => {
			const row = (m: MarkAt) => {
				const down =
					"top" in m
						? `from - ${f(m.top)}`
						: "bottom" in m
							? `${f(m.bottom)} - to`
							: "(from - to) * 0.5";
				return `which = ${m.of}; at = vec3(${f(m.round)}, ${down}, ${f(m.size)});`;
			};
			const [first, second] = marks;
			const split =
				second &&
				("top" in second && "top" in first!
					? `from < ${f((first.top + second.top) / 2)}`
					: "from < to");
			return `			if (wornPiece == ${piece}) {
				${split ? `if (${split}) { ${row(first!)} } else { ${row(second!)} }` : row(first!)}
			}
`;
		})
		.join("");
// (A pad over his elbow or his kneecap: how far round it and up and down it
// comes, feet.)
const PAD = { leg: [0.21, 0.3], arm: [0.15, 0.22] } as const;
// The bar up each side of a hinged brace, half as wide, its hinge as big
// round, how far up and down it goes; the straps, so far from the middle of
// his knee, half as wide; the ring round his kneecap.
const HINGE = { half: 0.034, round: 0.062, to: 0.33 } as const;
const STRAP = { at: 0.34, half: 0.062 } as const;
// How wide a pixel is on him (feet) as what his gear is made like starts to go,
// seen from further off, and is gone.
const NEAR = [0.03, 0.05] as const;
const RING = { round: 0.125, half: 0.024 } as const;

// How far off him what he wears stands (feet), so far along his arm or leg:
// `first` of his numbers the first piece on it, `n` how many.
export const WORN_OUT_GLSL = `${FABRIC_GLSL}${WORN_WAY_GLSL}float wornOut(int first, int n, float s, float len, vec3 y, bool leg) {
	float to = 0.0;
	// (The pad over his joint, one at the most.)
	float pad = 0.0;
	bool hinged = false;
	for (int i = 0; i < n; i++) {
		vec4 w = uP[first + i];
		float d = w.z < 0.5 ? 0.0 : min(s - w.x, w.y - s) * len;
		vec4 m = FABRIC[int(w.w + 0.5)];
		to += m.x * smoothstep(0.0, m.z + m.x, d);
		if (d > 0.0 && m.w > 0.0) {
			pad = m.w;
			hinged = abs(w.w - ${f(fabric("hinged"))}) < 0.5;
		}
	}
	if (pad > 0.0) {
		vec2 way = wornWay(y, leg);
		vec2 at = vec2(
			atan(way.y, way.x) * ${f(0.17)},
			(s - 1.0) * len
		) / (leg ? ${v(PAD.leg)} : ${v(PAD.arm)});
		to += pad * (1.0 - smoothstep(0.55, 1.1, length(at)));
		if (hinged) {
			to += pad * smoothstep(0.75, 0.95, abs(way.y) / max(1e-6, length(way)))
				* (1.0 - smoothstep(0.7, 1.1, abs(at.y)));
		}
	}
	return to;
}
// (And his undershirt off his trunk, d feet under the edge of its collar.)
float undershirtOut(float d) {
	vec4 m = FABRIC[${fabric("knit")}];
	return m.x * smoothstep(0.0, m.z + m.x, d);
}
`;

// What a point of his arm or leg is painted, of all he wears there, over
// what is under them (c, tone, cloth): and which way his gear's cloth leans
// there, off the way he faces (wornLean, as he is posed). \`o\` out of the
// middle of his limb there and \`axis\` down it, as he is posed.
export const WORN_GLSL = `${FABRIC_GLSL}${WORN_WAY_GLSL}// Where he is there as he is at rest (feet; none, where it is not known:
// nothing told that is round him), and how far his elbow or his knee
// is bent (0 straight, 1 folded).
vec3 wornRest = vec3(0.0);
bool wornKnown = false;
float wornBend = 0.0;
vec3 wornLean = vec3(0.0);
// (So much of a line w wide, d off its middle; and how much is left of
// anything so big, seen from so far.)
float wornLine(float d, float w) {
	float q = max(w, artPx);
	return clamp((q * 0.5 - abs(d)) / max(artPx, 1e-4) + 0.5, 0.0, 1.0) * w / q;
}
float wornSeen(float big) {
	return artPx > 0.0 ? 1.0 - smoothstep(0.28, 0.6, artPx / big) : 0.0;
}
// (And of how a thing is made at all - its hem's stitches, its rolled edge, its
// shade, its knit: none of it worked out from further off than it is seen.)
float wornNear() {
	return artPx > 0.0 ? 1.0 - smoothstep(${f(NEAR[0])}, ${f(NEAR[1])}, artPx) : 0.0;
}
// (Where in its cell a point is - cells of six sides, 1 across - and how
// far in from its side.)
vec3 wornCell(vec2 p) {
	const vec2 r = vec2(1.0, 1.7320508);
	vec2 a = mod(p, r) - r * 0.5;
	vec2 b = mod(p - r * 0.5, r) - r * 0.5;
	vec2 g = dot(a, a) < dot(b, b) ? a : b;
	vec2 q = abs(g);
	return vec3(g, 0.5 - max(dot(q, vec2(0.5, 0.8660254)), q.x));
}
// (Uneven all over, 0 - 1, and how it rises each way: from the four corners
// round it.)
vec3 wornGrain(vec2 p) {
	vec2 i = floor(p);
	vec2 u = p - i;
	vec2 up = 6.0 * u * (1.0 - u);
	u = u * u * (3.0 - 2.0 * u);
	vec4 x = i.x + vec4(0.0, 1.0, 0.0, 1.0);
	vec4 y = fract((i.y + vec4(0.0, 0.0, 1.0, 1.0)) * 0.11369);
	vec4 z = fract(x * 0.13787);
	x = fract(x * 0.1031);
	vec4 d = x * (y + 19.19) + y * (z + 19.19) + z * (x + 19.19);
	vec4 h = fract((x + y + 2.0 * d) * (z + d));
	return vec3(
		mix(mix(h.x, h.y, u.x), mix(h.z, h.w, u.x), u.y),
		up * vec2(mix(h.y - h.x, h.w - h.z, u.y), mix(h.z - h.x, h.w - h.y, u.x))
	);
}
// (Dark cloth; and how much darker a hem is on it, or lighter.)
bool wornDark(vec3 of) {
	return dot(of, vec3(0.2126, 0.7152, 0.0722)) < 90.0;
}
float wornHem(vec3 of) {
	return wornDark(of) ? ${f(HEM_TONE * 4)} : -${f(HEM_TONE)};
}
// THE TOP PIECE THERE, as far as it is told by \`wear\`: what it is (its row of
// his numbers), how far in from its nearer end and which that is (1 its lower,
// -1 its upper), how much of the pixel it covers; and where on his limb that
// is. What it is made like is worked out once, for it alone (\`wornMade\`) - not
// for each piece he could wear, nine times the code for every pixel of him.
vec4 wornTop = vec4(0.0);
float wornInto = 0.0;
float wornEnd = 1.0;
float wornOn = 0.0;
float wornS = 0.0;
float wornLen = 1.0;
vec3 wornAxis = vec3(0.0);
vec3 wornOff = vec3(0.0);
bool wornLeg = false;
int wornPiece = 0;
${MARK_GLSL}void wear(int first, int n, float s, vec3 l, vec3 o, bool leg, inout vec3 c, inout bool skin) {
	float len = length(l);
	float near = wornNear();
	for (int i = 0; i < n; i++) {
		vec4 w = uP[first + i];
		bool low = w.y - s < s - w.x;
		float d = (low ? w.y - s : s - w.x) * len;
		vec2 m = FABRIC[int(w.w + 0.5)].xy;
		float on = w.z < 0.5 ? 0.0 : inkIn(d);
		if (near > 0.0 && w.z > 0.5 && on < 1.0) {
			// (Its shade on what is under it, close by its edge.)
			float shade = clamp(1.0 + min(d, 0.0) / (m.x * 1.4 + 0.012), 0.0, 1.0);
			tone -= near * (0.1 + 6.0 * m.x) * shade * shade;
		}
		if (on > 0.0) {
			vec3 of = rgbOf(w.z - 1.0);
			c = mix(c, of, on);
			tone = mix(tone, d < m.y ? wornHem(of) : 0.0, on);
			skin = skin && on < 0.5;
			wornTop = w;
			wornPiece = i;
			wornInto = d;
			wornEnd = low ? 1.0 : -1.0;
			wornOn = on;
		}
	}
	wornS = s;
	wornLen = len;
	wornAxis = l / max(len, 1e-6);
	wornOff = o;
	wornLeg = leg;
}
void wornMade(inout vec3 c) {
	int of = int(wornTop.w + 0.5);
	float near = wornNear();
	if (near <= 0.0 && of != ${fabric("hinged")}) {
		return;
	}
	vec4 m = FABRIC[of];
	float d = wornInto;
	float on = wornOn;
	vec3 axis = wornAxis;
	// (Lines and seams on black are seen as much as on white: more of so
	// little.)
	bool dark = wornDark(rgbOf(wornTop.z - 1.0));
	float lines = dark ? 2.6 : 1.0;
	float t1 = 0.0;
	vec3 lean = vec3(0.0);
	// (Round him there; how far down from the middle of his joint, and round
	// from its point.)
	float ol = length(wornOff);
	vec3 round = cross(axis, ol > 1e-5 ? wornOff / ol : vec3(1.0, 0.0, 0.0));
	round *= wornLeg == (wornRest.y < 0.0) ? 1.0 : -1.0;
	vec2 way = wornKnown ? wornWay(wornRest / uP[MISC].w, wornLeg) : vec2(1.0, 0.0);
	float a = atan(way.y, way.x);
	float down = (wornS - 1.0) * wornLen;
	float across = a * ol;
	if (near > 0.0 && uP[SOCK].w > 0.5 && wornKnown) {
		// The marks on it (see MARKS), the way up he is.
		int which = -1;
		vec3 at = vec3(0.0);
		float from = max(0.0, wornS - wornTop.x) * wornLen;
		// (Tights go on down into his sock: theirs over the top of it.)
		float to = (min(wornTop.y, wornLeg ? 1.62 : 9.0) - wornS) * wornLen;
		if (wornLeg) {
${markRows(true)}		} else {
${markRows(false)}		}
		if (which >= 0) {
			float flip = wornLeg == (wornRest.y < 0.0) ? -1.0 : 1.0;
			vec2 off = vec2(flip * (a - at.x) * ol, at.y);
			c = markOn(c / 255.0, uMarks, which, off / at.z, artPx / at.z, near * on) * 255.0;
		}
	}
	if (near > 0.0) {
		// Its edge, rolled over, and the stitching of its hem.
		float e = max(0.0, 1.0 - d / m.z);
		lean += axis * (wornEnd * 0.9 * near * e * e);
		if (m.y > 0.0) {
			t1 -= 0.16 * near * lines * wornLine(d - m.y, 0.006);
		}
		if (of == ${fabric("terry")}) {
			// Loops of cotton; and the fold it is doubled at.
			float loops = wornSeen(0.012);
			if (loops > 0.0) {
				vec3 g = wornGrain(vec2(across, down) * 105.0);
				t1 += (g.x - 0.55) * 0.12 * loops;
				lean += (round * g.y + axis * g.z) * 0.25 * loops;
			}
			float fold = wornS - mix(wornTop.x, wornTop.y, 0.46) + 0.012 * sin(a * 2.0 + 1.0);
			t1 -= 0.09 * near * lines * wornLine(fold * wornLen, 0.014);
			fold *= wornLen / 0.03;
			float by = 1.0 + fold * fold;
			lean += axis * (0.45 * near * fold / (by * by));
		} else if (of == ${fabric("rib")}) {
			// Ribs up and down it, under a flat welt round its top; and
			// where it has slid down, folds round it.
			float ribs = wornSeen(ol * 0.1) * smoothstep(m.y * 0.9, m.y * 1.2, d);
			if (ribs > 0.0) {
				float r = a * 58.0;
				t1 += 0.055 * lines * ribs * (cos(r) - 0.5);
				lean -= round * (0.42 * ribs * sin(r));
			}
			float slid = smoothstep(0.05, 0.16, d) * wornSeen(0.05);
			if (slid > 0.0) {
				float q = d * 46.0 + 1.3 * sin(a + 0.6) + 0.7 * sin(a * 2.0 + 2.0);
				float some = slid * (0.55 + 0.45 * sin(a * 1.5 + d * 9.0));
				float deep = 0.5 + 0.5 * sin(q);
				t1 -= 0.06 * some * deep * deep * deep;
				lean += axis * (0.22 * some * cos(q));
			}
		} else if (of == ${fabric("cells")}) {
			// Its pad: cells of foam, whole ones, over the joint.
			vec2 size = wornLeg ? ${v(PAD.leg)} : ${v(PAD.arm)};
			const float cell = 0.078;
			vec3 h = wornCell(vec2(across, down) / cell);
			vec2 mid = vec2(across, down) - h.xy * cell;
			float seen = wornKnown && length(mid / size) < 1.0 ? wornSeen(cell) : 0.0;
			if (seen > 0.0) {
				float side = 1.0 - smoothstep(0.0, 0.17, h.z);
				t1 -= 0.12 * lines * seen * (1.0 - smoothstep(0.0, 0.1 + artPx / cell, h.z));
				lean += (round * h.x + axis * h.y) * (1.7 * side * seen);
			}
		} else if (of == ${fabric("foam")}) {
			// Stitched across its front in ribs.
			float front = 1.0 - smoothstep(1.15, 1.45, abs(a));
			float seen = wornSeen(0.05) * front;
			float r = down * ${f((2 * Math.PI) / 0.062)};
			float seam = 0.5 - 0.5 * cos(r);
			seam *= seam * seam;
			t1 -= 0.13 * lines * seen * seam * seam;
			lean += axis * (0.4 * seen * sin(r));
		}
	}
	if (of == ${fabric("hinged")} && wornKnown) {
		// The ring round his kneecap, the bar up each side of his knee and
		// its hinge, the straps over and under it.
		float ring = length(vec2(across, down)) - ${f(RING.round)};
		float r1 = clamp(1.0 - abs(ring) / ${f(RING.half)}, 0.0, 1.0);
		lean += (round * across + axis * down) / ${f(RING.round)}
			* clamp(ring / ${f(RING.half)}, -1.0, 1.0) * (0.9 * r1);
		t1 -= 0.1 * lines * (1.0 - smoothstep(0.0, 0.03, abs(ring) - ${f(RING.half)}));
		float off = (abs(a) - ${f(Math.PI / 2)}) * ol;
		float bar = min(${f(HINGE.half)} - abs(off), ${f(HINGE.to)} - abs(down));
		float hinge = ${f(HINGE.round)} - length(vec2(off, down));
		float steel = max(bar, hinge);
		float k = inkIn(steel);
		if (k > 0.0) {
			vec3 metal = dark ? vec3(150.0, 153.0, 160.0) : vec3(70.0, 72.0, 78.0);
			c = mix(c, metal, k * on);
			t1 *= 1.0 - k;
			tone = mix(tone, hinge > 0.0 ? -0.25 * wornLine(hinge - 0.02, 0.008) - 0.35 * inkIn(0.014 - length(vec2(off, down))) : 0.0, k * on);
			float e = clamp(1.0 - steel / 0.012, 0.0, 1.0);
			lean = mix(lean, (hinge > bar ? (round * sign(a) * off + axis * down) / ${f(HINGE.round)} : round * sign(a) * sign(off)) * e, k);
		}
		float tie = ${f(STRAP.half)} - abs(abs(down) - ${f(STRAP.at)});
		float k2 = inkIn(tie);
		if (k2 > 0.0) {
			vec3 web = dark ? vec3(52.0, 53.0, 58.0) : vec3(200.0, 201.0, 205.0);
			c = mix(c, web, k2 * on);
			float e = clamp(1.0 - tie / 0.014, 0.0, 1.0);
			t1 *= 1.0 - k2;
			tone = mix(tone, -0.2 * wornLine(tie - 0.014, 0.005), k2 * on);
			lean = mix(lean, axis * (sign(abs(down) - ${f(STRAP.at)}) * sign(down) * e), k2);
		}
	} else if (of == ${fabric("straps")} && wornKnown && near > 0.0) {
		// Two straps crossed over the front of his ankle, one round it.
		float x1 = d - 0.13 - a * 0.045;
		float x2 = d - 0.13 + a * 0.045;
		float tie = max(0.034 - abs(x2), 0.034 - abs(x1));
		float k = inkIn(tie);
		c = mix(c, dark ? c + 26.0 : c * 0.86, k * near * on);
		float e = clamp(1.0 - abs(tie) / 0.008, 0.0, 1.0);
		t1 -= 0.14 * near * e * (1.0 - k);
	}
	if (near > 0.0 && wornBend > 0.05 && (of == ${fabric("knit")} || of == ${fabric("cells")} || of == ${fabric("hinged")})) {
		// Folds in the crook of his elbow, the back of his knee, bent.
		float in1 = smoothstep(0.1, -0.75, way.x / max(1e-6, length(way)))
			* max(0.0, 1.0 - down * down * ${f(1 / 0.27 ** 2)}) * wornBend * wornSeen(0.05);
		if (in1 > 0.01) {
			float q = down * 88.0 + 1.1 * sin(a * 3.0) + 0.6 * sin(a * 5.0 + 1.0);
			float deep = 0.5 + 0.5 * sin(q);
			t1 -= 0.17 * in1 * lines * deep * deep;
			lean += axis * (0.5 * in1 * cos(q));
		}
	}
	tone += t1 * on;
	wornLean = lean * on;
}
// His undershirt on his trunk and round his neck, \`d\` feet under the edge
// of its collar (less than none: over it).
void undershirt(float d, vec3 of, inout vec3 c, inout bool skin) {
	float on = inkIn(d);
	float near = wornNear();
	if (near > 0.0 && on < 1.0) {
		float shade = clamp(1.0 + min(d, 0.0) / 0.02, 0.0, 1.0);
		tone -= 0.14 * near * shade * shade;
	}
	if (on <= 0.0) {
		return;
	}
	float t1 = d < ${f(UNDERSHIRT.rib)} ? wornHem(of) : 0.0;
	if (near > 0.0) {
		t1 -= 0.16 * near * (wornDark(of) ? 2.6 : 1.0) * wornLine(d - ${f(UNDERSHIRT.rib)}, 0.006);
	}
	c = mix(c, of, on);
	tone = mix(tone, t1, on);
	skin = skin && on < 0.5;
}
`;
