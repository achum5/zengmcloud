// HIS BEARD, REAL HAIR ON HIS HEAD (a drawn head's - see headGeo.ts
// CARTOON): not drawn on his face, but grown out of his own skin there, in
// layers (fur shells, as his hair is - see gpu/beard3d.ts), so that it
// stands off his face as thick as a beard of its kind is, goes round under
// his jaw back toward his throat as a real one does, and a long one hangs
// off his chin.
//
// Where it grows, from in front, is faces.js's own drawing of it: his
// beard's outline as drawn, on his face as drawn. What faces.js cannot
// draw - how thick it is, how far round under his jaw and back along his
// cheek it goes, how long it hangs, how dense - is the real style each
// drawing is of (BEARDS), worked out by looking at each of them.

import { HEAD_MID, HEAD_POINT, type HeadMesh } from "./headGeo.ts";

// A REAL STYLE OF BEARD (faces.js units: his head is 400 of them crown to
// chin, as a man's is 232 mm - so 1.7 of them a millimeter):
// - `len`: how far it stands off his face (stubble 2 - 3, a trimmed
//   goatee 6 - 8, a full beard 10 - 14, a big one 18);
// - `under`: how far round under his jaw it goes, back from his jawline
//   toward his throat (a full beard to two fingers over his Adam's apple,
//   55; a goatee round under his chin, 20; a chin strap, 10);
// - `side`: how far back round the side of his face from his outline as
//   drawn (sideburns and the beard along his jaw to in front of his ear);
// - `hang`: how far a long one hangs below his chin, and its shape there
//   (round, to a point, or square across), how wide across - or down to the
//   bottom of the drawing of it all the way across ("drawn": `len`, the
//   most of it anywhere);
// - `chin`: how wide it is on his chin, of what is drawn there as laid on
//   his face - laid as wide as his real mouth is, wider than drawn, a narrow
//   one went out along his jaw to either side;
// - `thin`: wispy, not dense - a young man's first beard (drawn as lines);
// - `curly`: tightly curled whatever his hair (drawn with a curly edge);
// - `braids`: so many braids hanging off his chin, each with a bead.
export type BeardStyle = {
	name: string;
	len: number;
	under: number;
	side?: number;
	hang?: {
		len: number;
		shape: "round" | "point" | "square" | "drawn";
		wide?: number;
	};
	chin?: number;
	thin?: boolean;
	// (Its lines spread over so much instead - see THIN_SPREAD.)
	spread?: number;
	curly?: boolean;
	// Curls big enough to be seen, each on its own.
	curls?: boolean;
	braids?: number;
};
const S = (
	name: string,
	len: number,
	under: number,
	more: Partial<BeardStyle> = {},
): BeardStyle => ({ name, len, under, ...more });
const round = (len: number, wide = 75) =>
	({ len, shape: "round", wide }) as const;
const point = (len: number, wide = 55) =>
	({ len, shape: "point", wide }) as const;
const square = (len: number, wide = 45) =>
	({ len, shape: "square", wide }) as const;
const drawn = (len: number) => ({ len, shape: "drawn" }) as const;

// Each of faces.js's facial hair drawings, the beard it is of.
const FULL = 55;
const CHIN = 22;
export const BEARDS: Record<string, BeardStyle> = {
	// Full beards (cheeks, jaw, chin and mustache, all one).
	"beard-point": S("long full beard trimmed to a point", 13, FULL, {
		hang: point(62, 70),
	}),
	beard1: S("full beard, grown out", 13, FULL, { hang: round(20) }),
	beard2: S("short full beard", 10, FULL, { hang: round(10) }),
	beard3: S("big bushy full beard", 18, FULL + 5, {
		hang: round(40, 80),
		curly: true,
	}),
	beard4: S("short boxed beard", 8, FULL - 5, { hang: round(6, 60) }),
	beard5: S("full beard, a beaded braid off the chin", 12, FULL, {
		hang: round(10, 55),
		braids: 1,
	}),
	beard6: S("full beard, three beaded braids off the chin", 12, FULL, {
		hang: round(10, 60),
		braids: 3,
	}),
	"honest-abe": S("chin curtain, no mustache (Shenandoah)", 13, FULL, {
		hang: round(10, 70),
	}),
	"honest-abe-stache": S("full chin curtain with a mustache", 13, FULL, {
		hang: round(10, 70),
	}),
	"beard-boxed": S("full boxed beard, a thick mustache", 12, FULL, {
		hang: round(12, 70),
	}),
	"beard-faded": S("full beard, its sideburns faded", 10, FULL, {
		hang: round(8, 65),
	}),
	"beard-long": S("long full beard", 15, FULL, { hang: drawn(96) }),
	"beard-square": S("long full beard cut square", 15, FULL, {
		hang: drawn(110),
	}),
	"beard-curly": S("big curly full beard", 20, FULL + 5, {
		hang: drawn(84),
		curls: true,
	}),
	"beard-patchy": S("patchy young beard", 4, FULL - 15, {
		thin: true,
		spread: 24,
	}),
	// Chin straps: a line along his jaw, ear to ear.
	"chin-strap": S("chin strap", 5, 10),
	"chin-strapStache": S("chin strap and mustache", 5, 10),
	// Circle beards and full goatees (mustache and chin, round his mouth).
	fullgoatee: S("circle beard", 8, CHIN + 4, { hang: round(4, 40) }),
	fullgoatee2: S("full circle beard", 9, CHIN + 6, { hang: round(6, 45) }),
	fullgoatee3: S("wide extended goatee", 9, CHIN + 8, { hang: round(6, 55) }),
	fullgoatee4: S("full goatee to a point", 9, CHIN + 4, {
		hang: point(20, 40),
	}),
	fullgoatee5: S("full goatee, a beaded braid off the chin", 9, CHIN + 4, {
		braids: 1,
	}),
	fullgoatee6: S("full goatee, three beaded braids off the chin", 9, CHIN + 4, {
		braids: 3,
	}),
	"goatee-long": S("long full goatee", 9, CHIN + 6, {
		hang: drawn(80),
		chin: 0.62,
	}),
	anchor: S("anchor beard: mustache and a line along the chin", 6, CHIN, {
		chin: 0.62,
	}),
	"mustache-goatee-short": S("mustache and short chin goatee", 6, CHIN, {
		chin: 0.62,
	}),
	wilt: S("boxed full goatee", 10, CHIN + 8, { hang: square(8) }),
	"wilt-sideburns-long": S("boxed full goatee, long sideburns", 10, CHIN + 8, {
		hang: square(8),
	}),
	"wilt-sideburns-short": S(
		"boxed full goatee, short sideburns",
		10,
		CHIN + 8,
		{ hang: square(8) },
	),
	// Goatees on his chin alone, and with a mustache apart from them.
	goatee1: S("chin puff", 7, CHIN),
	"goatee1-stache": S("chin puff and mustache", 7, CHIN),
	goatee2: S("round chin goatee", 8, CHIN, { hang: round(5, 25) }),
	goatee3: S("pointed chin tuft", 6, CHIN - 6, { hang: point(18, 18) }),
	goatee4: S("chin bar", 7, CHIN),
	"goatee4-stache": S("chin bar and mustache", 7, CHIN),
	goatee5: S("full curly chin goatee", 10, CHIN + 4, {
		hang: round(8, 35),
		curly: true,
	}),
	goatee6: S("mustache, soul patch and chin puff", 7, CHIN),
	goatee7: S("chin line under the chin", 5, CHIN - 4),
	goatee8: S("soul patch and chin line", 5, CHIN - 4),
	goatee9: S("chin line with a little pointed tuft", 5, CHIN - 4, {
		hang: point(8, 14),
	}),
	goatee10: S("soul patch and pointed chin goatee", 6, CHIN - 4, {
		hang: point(8, 25),
	}),
	goatee11: S("Van Dyke", 7, CHIN - 4, { hang: point(10, 25) }),
	goatee12: S("chin goatee", 8, CHIN, { hang: round(5, 25) }),
	goatee15: S("mustache and long pointed goatee", 7, CHIN - 6, {
		hang: point(20, 20),
	}),
	goatee16: S("musketeer: mustache, soul patch, pointed goatee", 7, CHIN - 6, {
		hang: point(18, 20),
	}),
	goatee17: S("billy goat tuft", 6, CHIN - 8, { hang: point(20, 16) }),
	goatee18: S("soul patch and chin bar", 7, CHIN),
	goatee19: S("mustache, soul patch and chin bar", 7, CHIN),
	"goatee-thin": S("wispy chin hair", 3, CHIN - 6, { thin: true }),
	"goatee-thin-stache": S("wispy chin hair and mustache", 3, CHIN - 6, {
		thin: true,
	}),
	// Horseshoe mustaches (down either side of his mouth to his jaw).
	harley1: S("horseshoe mustache", 7, 8),
	"harley1-sb-1": S("horseshoe mustache and mutton sideburns", 7, 8),
	"harley1-sb-2": S("horseshoe mustache and long sideburns", 7, 8),
	harley2: S("horseshoe mustache and soul patch", 7, 8),
	"harley2-sb-1": S("horseshoe, soul patch and mutton sideburns", 7, 8),
	"harley2-sb-2": S("horseshoe, soul patch and long sideburns", 7, 8),
	harly3: S("horseshoe mustache and chin goatee", 7, CHIN - 4),
	"harly3-sb-1": S("horseshoe, chin goatee and mutton sideburns", 7, CHIN - 4),
	"harly3-sb-2": S("horseshoe, chin goatee and long sideburns", 7, CHIN - 4),
	// Big chops down his cheeks round to his chin (Wolverine), and with a
	// goatee, a mustache: all but a full beard.
	logan: S("chops round to the chin, chin shaved", 13, FULL - 10),
	loganGoatee2: S("chops and goatee, no mustache", 13, FULL),
	loganGoatee2Stache: S("full beard, chops and goatee", 13, FULL),
	loganGoatee3: S("chops and a pointed goatee", 13, FULL, {
		hang: point(16, 22),
	}),
	loganGoatee3soul: S("chops, soul patch, pointed goatee", 13, FULL, {
		hang: point(16, 22),
	}),
	loganGoatee3soulStache: S("full beard with a pointed goatee", 13, FULL, {
		hang: point(16, 22),
	}),
	loganSoul: S("chops round to the chin and soul patch", 13, FULL - 10),
	// Mutton chops (wide sideburns down his cheeks, chin shaved), and with
	// a mustache joining them ("friendly"), a goatee, a soul patch.
	mutton: S("mutton chops", 12, 40),
	muttonGoatee1: S("mutton chops and chin goatee", 12, 40),
	muttonGoatee1Stache: S("mutton chops, mustache and chin goatee", 12, 40),
	muttonGoatee2: S("mutton chops and pointed goatee", 12, 40, {
		hang: point(10, 22),
	}),
	muttonGoatee2Stache: S("mutton chops, mustache, pointed goatee", 12, 40, {
		hang: point(10, 22),
	}),
	muttonGoatee5: S("mutton chops and full curly chin", 12, FULL, {
		hang: round(6, 40),
		curly: true,
	}),
	muttonGoatee5Stache: S("full curly beard", 12, FULL, {
		hang: round(6, 40),
		curly: true,
	}),
	muttonSoul: S("mutton chops and soul patch", 12, 40),
	muttonStache: S("friendly mutton chops", 12, 40),
	muttonStacheSoul: S("friendly mutton chops and soul patch", 12, 40),
	// Beards worn low, along under his jaw (cheeks shaved).
	neckbeard: S("chin curtain worn low", 10, FULL + 10),
	neckbeard2: S("chin curtain worn low, mustache", 10, FULL + 10),
	neckbeard2SB1: S("low chin curtain, mustache, sideburns", 10, FULL + 10),
	neckbeard2SB2: S("low chin curtain, mustache, long sideburns", 10, FULL + 10),
	neckbeardSB1: S("low chin curtain and sideburns", 10, FULL + 10),
	neckbeardSB2: S("low chin curtain and long sideburns", 10, FULL + 10),
	// Mustaches.
	mustache1: S("chevron mustache", 6, 0),
	mustache1SB1: S("chevron mustache and mutton chops", 7, 20),
	mustache1SB2: S("chevron mustache and sideburns", 6, 0),
	"mustache-thick": S("thick walrus mustache", 10, 0),
	"mustache-handlebar": S("handlebar mustache, its ends curled up", 7, 0),
	"mustache-pencil": S("pencil mustache", 3, 0),
	"mustache-thin": S("wispy young mustache", 3, 0, { thin: true }),
	// Sideburns, soul patches.
	sideburns1: S("long flared sideburns", 7, 0),
	sideburns2: S("mutton sideburns", 8, 10),
	sideburns3: S("long narrow sideburns", 6, 0),
	soul: S("soul patch", 5, 0),
	"soul-stache": S("mustache and soul patch", 5, 0),
};
export const beardOf = (id: string | undefined) =>
	id && id !== "none" ? BEARDS[id] : undefined;
// (Worn longer or shorter than drawn - faces.js facialHair.length: how far
// it hangs, so much more or less.)
const LONGER_WIDE = 42;
export const beardStyle = ({ id, longer }: { id: string; longer?: number }) => {
	const style = beardOf(id);
	if (!style || !longer) {
		return style;
	}
	const { len = 0, shape = "round", wide = LONGER_WIDE } = style.hang ?? {};
	const to = Math.max(0, len + longer);
	return {
		...style,
		hang: to > 0 && style.under > 0 ? { len: to, shape, wide } : undefined,
	};
};

// HIS BEARD AS MADE (in the worker - see headWorker.ts, handed to the page
// with his head):
// - `chart`: where it grows and how much of a long one's hang there is, a
//   byte each (density, hang) a pixel, `step` apart from `x0`, `y0`: his
//   head laid flat, each point of it where the way out to it from inside
//   his jaw is (see chartAt) - his face, round the sides of it and under his
//   jaw all in one piece. (His brows': his face from in front, as drawn.)
// - each of his head's meshes' triangles it is on, its points: where (3),
//   which way they face (3), where on `chart` (2).
// - its color (0 - 255), and the style it is.
export type HeadBeard = {
	chart: {
		w: number;
		h: number;
		x0: number;
		y0: number;
		step: number;
		data: Uint8Array;
	};
	lods: { points: Float32Array; idx: Uint16Array }[];
	color: readonly [number, number, number];
	id: string;
	longer?: number;
	// Curled tight (his hair is, or his beard is drawn so).
	coil: boolean;
	curls?: boolean;
	// Braids off his chin (see BeardStyle `braids`, gpu/beard3d.ts): the
	// top of each (x y z, faces.js units), how long, and their beads'
	// color (0 - 255: as drawn - his team's).
	braids?: {
		at: readonly (readonly [number, number, number])[];
		len: number;
		bead: readonly [number, number, number];
	};
};
export const BEARD_POINT = 8;
// (Braids: so far apart across his chin; so long, from in his beard to
// their tips - see tools/heads/beard/braid.py.)
const BRAID_APART = 30;
const BRAID_LEN = 78;
// (His chin no lower than so far down from the middle of his face.)
const CHIN_LEAST = 345;

// What of his head it is built from (see headGeo.ts field): his drawing's
// beard by itself, where it is drawn (0 - 255; a picture at `scale` pixels
// a faces.js unit from `x0`, `y0` - the drawing's own corner) and its color
// there (RGBA); his shape as worked out (where he is - 1 inside, his edge
// and the way in from it, the middle of him front to back).
export type BeardSource = {
	id: string;
	longer?: number;
	coil: boolean;
	color: readonly [number, number, number];
	mask: {
		w: number;
		h: number;
		x0: number;
		y0: number;
		scale: number;
		a: Uint8Array;
		rgba?: Uint8ClampedArray;
	};
	// (The line between his lips, as laid: see faceReal.ts ShutMouth `at`,
	// half as wide - in the mask's own units.)
	lip?: { x: number; y: number; half: number; tilt: number; bow: number };
};
export type BeardShape = {
	w: number;
	h: number;
	x0: number;
	y0: number;
	scale: number;
	sdf: Float32Array;
	gx: Float32Array;
	gy: Float32Array;
	zm: Float32Array;
	// (How far forward the back edge of his jaw is, each row, where he is
	// widest forward of it - a real head: a beard goes back to it.)
	jawZ?: Float32Array;
};

// HIS HEAD LAID FLAT (his beard's chart: see HeadBeard): each point of him
// where the way out to it is from a place inside his jaw - so far round from
// straight ahead and down of him, which way round - the back of his crown
// alone, where no beard is, pulled apart. So his skin is on it in one piece:
// two points of him beside each other are beside each other on it, on his
// face, over his jaw and under it. (It was his face as drawn from in front,
// and past his outline as far out as round his head from it, along his
// outline's own way out there: a ripple in the outline a degree or two
// across swung what was 80 units round from it 10 or 20 to the side, and
// the beard there tore - faces left out of it, slits of skin, ragged
// blocks - 2026-12-22.)
// (The place, faces.js units from the middle of his face: down him, and
// forward of the middle of his head; ahead of him so far down, radians; so
// many of its units a radian - about his skin's own, so far out as it is;
// a pixel so many of them; so far round at the most.)
const FLAT = { y: 70, z: 45, down: 0.45, unit: 105, step: 2.5, most: 2.5 };
const FLAT_DOWN = [Math.cos(FLAT.down), Math.sin(FLAT.down)] as const;
export const chartAt = (x: number, y: number, z: number): [number, number] => {
	const dy = y - FLAT.y;
	const dz = z - FLAT.z;
	const ahead = dz * FLAT_DOWN[0] + dy * FLAT_DOWN[1];
	const v = dy * FLAT_DOWN[0] - dz * FLAT_DOWN[1];
	const out = Math.hypot(x, v);
	if (out < 1e-6) {
		return [0, 0];
	}
	const k = (Math.atan2(out, ahead) * FLAT.unit) / out;
	return [x * k, v * k];
};
// (Round the side of his head from his outline, as standard: sideburns, a
// beard along his jaw - to in front of his ears.)
const SIDE = 14;
// (A full one - as far in under his jaw as this, or more - goes back to the
// back edge of it, where a line of one stays a line; in front of his ear
// not up to it, down to under its lobe.)
const JAW_FULL = 40;
const EAR_ROOM = { by: 18, y0: 75, y1: 105 };
// (Below it a little way round that edge.)
const JAW_ROUND = 8;
// (A beard's outline softened over so much: hair thins out at its edge.)
const EDGE_SOFT = 3.2;
// (See chartOf: near his outline.)
const EDGE_WIDE = 3;
const EDGE_NEAR = 45;
// (A drawn line of a wispy one - see `thin` - spread over so much: the hair
// between its lines.)
const THIN_SPREAD = 4.5;
// (So much of it for how much of the drawing there is line: his skin through
// it, as between the lines.)
const THIN_MUCH = 1.2;
// (What is drawn at his outline - or this near it, either side - goes on
// round past it: drawn a little out from a narrow head, a little in from a
// wide one.)
const AT_EDGE = 10;
// (No beard further up him than so far over the middle of his face.)
const EDGE_FROM = -40;
// (Past his outline, his outline round about told over so far of it, and so
// much more of it the further round from it - see chartOf.)
const PAST_WIDE = 5;
const PAST_MORE = 0.12;
// (None of it where there is less than so much, 0 - 255; so many pixels of
// its chart round it.)
const HAIR_LEAST = 6;
// (Hanging as drawn: so far across either side of his middle; none of it so
// far forward of the middle of his head, all of it from so far on.)
const ACROSS = 200;
// (Faces.js units down from the middle of his face: see chinNarrow.)
const CHIN_IN = { y0: 105, y1: 165, y2: 180, y3: 225 };
const HANGS_FROM = { z0: 20, z1: 75 };
const DEEP = 24;
const CHART_PAD = 4;

const sampler = (
	w: number,
	h: number,
	x0: number,
	y0: number,
	scale: number,
) => {
	return (f: ArrayLike<number>, X: number, Y: number) => {
		const fx = Math.min(w - 1, Math.max(0, (X - x0) * scale - 0.5));
		const fy = Math.min(h - 1, Math.max(0, (Y - y0) * scale - 0.5));
		const xa = Math.floor(fx);
		const ya = Math.floor(fy);
		const xb = Math.min(w - 1, xa + 1);
		const yb = Math.min(h - 1, ya + 1);
		const tx = fx - xa;
		const ty = fy - ya;
		return (
			(f[ya * w + xa]! * (1 - tx) + f[ya * w + xb]! * tx) * (1 - ty) +
			(f[yb * w + xa]! * (1 - tx) + f[yb * w + xb]! * tx) * ty
		);
	};
};
const smooth = (t: number) => {
	const c = t < 0 ? 0 : t > 1 ? 1 : t;
	return c * c * (3 - 2 * c);
};
const blur = (src: Float32Array, w: number, h: number, sigma: number) => {
	const r = Math.max(1, Math.ceil(sigma * 2.5));
	const k = new Float32Array(r * 2 + 1);
	let sum = 0;
	for (let i = -r; i <= r; i++) {
		k[i + r] = Math.exp((-i * i) / (2 * sigma * sigma));
		sum += k[i + r]!;
	}
	for (let i = 0; i < k.length; i++) {
		k[i]! /= sum;
	}
	const mid = new Float32Array(w * h);
	const out = new Float32Array(w * h);
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			let a = 0;
			for (let i = -r; i <= r; i++) {
				const xx = Math.min(w - 1, Math.max(0, x + i));
				a += src[y * w + xx]! * k[i + r]!;
			}
			mid[y * w + x] = a;
		}
	}
	for (let y = 0; y < h; y++) {
		for (let x = 0; x < w; x++) {
			let a = 0;
			for (let i = -r; i <= r; i++) {
				const yy = Math.min(h - 1, Math.max(0, y + i));
				a += mid[yy * w + x]! * k[i + r]!;
			}
			out[y * w + x] = a;
		}
	}
	return out;
};

// How much of a long one's hang there is so far across his chin (faces.js
// units from his middle).
export const hangAcross = (style: BeardStyle, x: number) => {
	const g = style.hang;
	if (!g || g.shape === "drawn") {
		return 0;
	}
	const t = Math.abs(x) / (g.wide ?? 60);
	if (t >= 1) {
		return 0;
	}
	return g.shape === "point"
		? (1 - t) ** 1.3
		: g.shape === "square"
			? 1 - smooth((t - 0.75) / 0.25)
			: Math.sqrt(1 - t * t);
};

// (A face of him over the back of his crown, where the chart is pulled
// apart: its points round either side of it. `step`: what the points told
// are in, faces.js units; `TORN`: further apart than so many radians of it -
// his coarsest faces, close to there, are most of that across.)
const TORN = 2.2;
const tornAt = (
	cx: Float32Array,
	cy: Float32Array,
	a: number,
	b: number,
	c: number,
	step: number,
) =>
	Math.max(
		Math.hypot(cx[a]! - cx[b]!, cy[a]! - cy[b]!),
		Math.hypot(cx[b]! - cx[c]!, cy[b]! - cy[c]!),
		Math.hypot(cx[c]! - cx[a]!, cy[c]! - cy[a]!),
	) *
		step >
	FLAT.unit * TORN;

// HIS MUSTACHE AS WIDE AS HIS MOUTH: hair grows all along a man's upper lip,
// out to the corners of his mouth, but faces.js draws a young man's only
// under his nose - on a real mouth, wider than drawn, a small square of it.
// Drawn narrower than so much of his mouth, it is drawn out sideways to it
// (no more than so many times), along his lip as it lies, thinner down to so
// much of its height at its ends. What there is of it: so much, 0 - 1, so
// far over the line between his lips at the most (of half his mouth).
const STACHE = { wide: 1.12, most: 3, ends: 0.45, least: 0.25, up: 0.95 };
export const stacheWide = (
	D: Float32Array,
	M: BeardSource["mask"],
	lip: NonNullable<BeardSource["lip"]>,
): Float32Array => {
	const line = (X: number) => {
		const u = Math.min(1, Math.abs(X - lip.x) / lip.half);
		return lip.y + lip.tilt * (X - lip.x) + lip.bow * (1 - u * u);
	};
	const tall = STACHE.up * lip.half;
	const X = (i: number) => M.x0 + (i + 0.5) / M.scale;
	const row = (Y: number) => (Y - M.y0) * M.scale - 0.5;
	// (How far out of the middle of his mouth it is drawn.)
	let out = 0;
	for (let i = 0; i < M.w; i++) {
		const to = line(X(i));
		const j1 = Math.min(M.h - 1, Math.floor(row(to)));
		for (let j = Math.max(0, Math.ceil(row(to - tall))); j <= j1; j++) {
			if (D[j * M.w + i]! > STACHE.least) {
				out = Math.max(out, Math.abs(X(i) - lip.x));
			}
		}
	}
	const want = STACHE.wide * lip.half;
	if (out <= 0 || out >= want) {
		return D;
	}
	const k = Math.min(STACHE.most, want / out);
	const o = D.slice();
	for (let i = 0; i < M.w; i++) {
		const x = X(i);
		const from = lip.x + (x - lip.x) / k;
		const fi = (from - M.x0) * M.scale - 0.5;
		const i0 = Math.floor(fi);
		const t = fi - i0;
		const u = Math.min(1, Math.abs(x - lip.x) / want);
		// (As tall as drawn at his middle; the more it is drawn out, the more
		// it thins to its ends.)
		const low = 1 - (1 - STACHE.ends) * u * u * Math.min(1, k - 1);
		const to = line(x);
		const was = line(from);
		const j1 = Math.min(M.h - 1, Math.floor(row(to)));
		for (let j = Math.max(0, Math.ceil(row(to - tall))); j <= j1; j++) {
			const over = to - (M.y0 + (j + 0.5) / M.scale);
			const fj = row(was - over / low);
			const j0 = Math.floor(fj);
			const at = (a: number, b: number) =>
				a < 0 || b < 0 || a >= M.w || b >= M.h ? 0 : D[b * M.w + a]!;
			const v = fj - j0;
			o[j * M.w + i] =
				(at(i0, j0) * (1 - t) + at(i0 + 1, j0) * t) * (1 - v) +
				(at(i0, j0 + 1) * (1 - t) + at(i0 + 1, j0 + 1) * t) * v;
		}
	}
	return o;
};

// HIS BEARD AS DRAWN, ALONE (not the beads on it: see braids), 0 - 1: its
// edge softened over (wispy: the hair between its drawn lines).
const drawnAlone = (src: BeardSource, style: BeardStyle) => {
	const M = src.mask;
	const c = src.color;
	let D: Float32Array = new Float32Array(M.w * M.h);
	for (let i = 0; i < D.length; i++) {
		if (M.a[i] === 0) {
			continue;
		}
		let much = M.a[i]! / 255;
		if (M.rgba) {
			const far = Math.hypot(
				M.rgba[i * 4]! - c[0],
				M.rgba[i * 4 + 1]! - c[1],
				M.rgba[i * 4 + 2]! - c[2],
			);
			much *= 1 - smooth((far - 50) / 40);
		}
		D[i] = much;
	}
	if (src.lip) {
		D = stacheWide(D, M, src.lip);
	}
	if (style.thin) {
		D = blur(D, M.w, M.h, (style.spread ?? THIN_SPREAD) * M.scale);
		for (let i = 0; i < D.length; i++) {
			D[i] = Math.min(1, D[i]! * THIN_MUCH);
		}
	}
	return blur(D, M.w, M.h, EDGE_SOFT * M.scale);
};

// A NARROW ONE, on his chin so much of its width (see BeardStyle `chin`):
// from under his mouth on in, from his chin's foot on as drawn again.
const chinNarrow = (D: Float32Array, M: BeardSource["mask"], much: number) => {
	const o = D.slice();
	for (let j = 0; j < M.h; j++) {
		const y = M.y0 + (j + 0.5) / M.scale - HEAD_MID.y;
		const k =
			1 -
			(1 - much) *
				smooth((y - CHIN_IN.y0) / (CHIN_IN.y1 - CHIN_IN.y0)) *
				(1 - smooth((y - CHIN_IN.y2) / (CHIN_IN.y3 - CHIN_IN.y2)));
		if (k === 1) {
			continue;
		}
		for (let i = 0; i < M.w; i++) {
			const x = M.x0 + (i + 0.5) / M.scale - HEAD_MID.x;
			const f = (x / k + HEAD_MID.x - M.x0) * M.scale - 0.5;
			const i0 = Math.floor(f);
			const at = (a: number) => (a < 0 || a >= M.w ? 0 : D[j * M.w + a]!);
			o[j * M.w + i] = at(i0) * (1 - (f - i0)) + at(i0 + 1) * (f - i0);
		}
	}
	return o;
};

// HIS BEARD'S CHART (see HeadBeard), off his head's finest mesh: each pixel
// of it the point of him there - in front as his beard is drawn; past his
// outline, round the sides of his head and under his jaw, so much of what is
// drawn at his outline as reaches so far round from it (see BeardStyle
// `side`, `under`).
const chartOf = (
	src: BeardSource,
	shape: BeardShape,
	style: BeardStyle,
	mesh: HeadMesh,
	// (A pixel of it so many faces.js units: see FLAT.)
	step: number,
): HeadBeard["chart"] | undefined => {
	const M = src.mask;
	const atS = sampler(
		shape.w,
		shape.h,
		shape.x0 - HEAD_MID.x,
		shape.y0 - HEAD_MID.y,
		shape.scale,
	);
	let D = drawnAlone(src, style);
	if (style.chin) {
		D = chinNarrow(D, M, style.chin);
	}
	const atM = sampler(M.w, M.h, M.x0 - HEAD_MID.x, M.y0 - HEAD_MID.y, M.scale);
	// (The way in from his outline at a point of him.)
	const inward = (x: number, y: number) => {
		const gx = atS(shape.gx, x, y);
		const gy = atS(shape.gy, x, y);
		const l = Math.hypot(gx, gy) || 1;
		return [gx / l, gy / l] as const;
	};
	// (How much is drawn so far in from his outline at o, the way in g: near
	// it, the most of what is there or a little further in - what is drawn up
	// to his outline, or all but, goes on round past it with no gap of his
	// skin along it.)
	const drawnAt = (
		ox: number,
		oy: number,
		[gx, gy]: readonly [number, number],
		d: number,
	) => {
		let most = atM(D, ox + gx * d, oy + gy * d);
		for (let t = d + step; t < AT_EDGE; t += step) {
			most = Math.max(most, atM(D, ox + gx * t, oy + gy * t));
		}
		return Math.min(1, most);
	};

	// HIS OUTLINE, each of its points round him: where, how far forward, how
	// much is drawn at it, and how much of it is under him, not at his side.
	const P = mesh.points;
	const n = P.length / HEAD_POINT;
	const edge: number[] = [];
	// (The bottom of his chin, at his middle: where a long one hangs from.)
	let chinY = -Infinity;
	for (let i = 0; i < n; i++) {
		const o = i * HEAD_POINT;
		const x = P[o]!;
		const y = P[o + 1]!;
		if (Math.abs(x) < mesh.cell) {
			chinY = Math.max(chinY, y);
		}
		if (
			P[o + 10]! >= 0.5 ||
			y < EDGE_FROM ||
			Math.abs(atS(shape.sdf, x, y)) > 1
		) {
			continue;
		}
		const g = inward(x, y);
		edge.push(
			x,
			y,
			P[o + 2]!,
			drawnAt(x, y, g, 0),
			smooth((-g[1] - 0.25) / 0.5),
		);
	}
	// PAST HIS OUTLINE, each point of the back of him: how much is drawn at his
	// outline round about where it is nearest, and how much of that is under
	// him - the nearer the more, so that it goes over from one of its points to
	// the next smoothly - and how far round from it he is there.
	const EDGE = 5;
	const PAST = 3;
	const past = new Float32Array(n * PAST);
	const gap = (e: number, o: number) =>
		(edge[e]! - P[o]!) ** 2 +
		(edge[e + 1]! - P[o + 1]!) ** 2 +
		(edge[e + 2]! - P[o + 2]!) ** 2;
	for (let i = 0; i < n; i++) {
		const o = i * HEAD_POINT;
		if (P[o + 10]! < 0.5) {
			continue;
		}
		let near = Infinity;
		for (let e = 0; e < edge.length; e += EDGE) {
			near = Math.min(near, gap(e, o));
		}
		if (near === Infinity) {
			continue;
		}
		const far = Math.sqrt(near);
		const wide = 2 * (PAST_WIDE + far * PAST_MORE) ** 2;
		let sum = 0;
		let much = 0;
		let under = 0;
		for (let e = 0; e < edge.length; e += EDGE) {
			const w = Math.exp((near - gap(e, o)) / wide);
			sum += w;
			much += w * edge[e + 3]!;
			under += w * edge[e + 4]!;
		}
		past[i * PAST] = much / sum;
		past[i * PAST + 1] = under / sum;
		past[i * PAST + 2] = far;
	}
	// HANGING AS DRAWN (see BeardStyle `hang`): how far down him it is drawn,
	// each unit across him, and how far down he goes himself there - what
	// hangs from a point of him hangs from it to there, so that its outline is
	// the drawing's, not his jaw's with a tuft off his chin.
	const drop = style.hang?.shape === "drawn" ? style.hang.len : 0;
	const downTo = new Float32Array(ACROSS * 2 + 1).fill(-Infinity);
	const jawAt = new Float32Array(ACROSS * 2 + 1).fill(-Infinity);
	if (drop > 0) {
		for (let x = -ACROSS; x <= ACROSS; x++) {
			for (let y = ACROSS * 2; y > 0; y--) {
				if (jawAt[x + ACROSS] === -Infinity && atS(shape.sdf, x, y) > 0) {
					jawAt[x + ACROSS] = y;
				}
				if (downTo[x + ACROSS] === -Infinity && atM(D, x, y) > 0.5) {
					downTo[x + ACROSS] = y;
				}
			}
		}
	}
	const asDrawn = (x: number, y: number, z: number, back: boolean) => {
		const i = Math.max(0, Math.min(ACROSS * 2, Math.round(x) + ACROSS));
		const to = downTo[i]!;
		const jaw = Math.max(jawAt[i]!, y);
		if (to <= y) {
			return 0;
		}
		// (Off the foot of his jaw, not down over his cheeks; and off the front
		// of it, less and less back to its corner, not a curtain round his neck.)
		const low = back ? 1 : smooth((y - (jaw - 75)) / 65);
		const ahead = smooth((z - HANGS_FROM.z0) / (HANGS_FROM.z1 - HANGS_FROM.z0));
		return (Math.min(drop, to - y) / drop) * low * ahead;
	};
	// (How much of it reaches there: under him, so far round from his outline
	// as his style goes; at his side a little way round - or a full one, back
	// to the back edge of his jaw, and in front of his ear.)
	const { jawZ } = shape;
	const side = style.side ?? SIDE;
	const reaches = (y: number, z: number, under: number, far: number) => {
		const upTo = (most: number) => 1 - smooth((far - (most - 7)) / 7);
		let at = upTo(side);
		if (jawZ && style.under >= JAW_FULL) {
			const row = Math.floor((y + HEAD_MID.y - shape.y0) * shape.scale);
			const jaw = jawZ[Math.max(0, Math.min(jawZ.length - 1, row))]!;
			const ear = 1 - smooth((y - EAR_ROOM.y0) / (EAR_ROOM.y1 - EAR_ROOM.y0));
			at = smooth((z - jaw - EAR_ROOM.by * ear + JAW_ROUND * (1 - ear)) / 7);
		}
		return at + (upTo(Math.max(style.under, side)) - at) * under;
	};

	// HOW MUCH GROWS on the front of him there.
	const front = (x: number, y: number, z: number) => {
		const inBy = Math.max(0, atS(shape.sdf, x, y));
		if (inBy >= EDGE_NEAR) {
			return Math.min(1, atM(D, x, y));
		}
		const g = inward(x, y);
		const ox = x - g[0] * inBy;
		const oy = y - g[1] * inBy;
		// (Near his outline the front of him turns away fast, so what is drawn
		// a little in from it is a lot of him round the side: a band drawn
		// there - a sideburn, a beard up his cheek - goes round him only
		// EDGE_WIDE times as far as it is drawn wide, as a real one does, not
		// over the whole side of his face.)
		const round = Math.hypot(inBy, atS(shape.zm, ox, oy) - z);
		const by = Math.max(inBy, round / EDGE_WIDE);
		return drawnAt(ox, oy, g, by + (inBy - by) * smooth(inBy / EDGE_NEAR));
	};

	// THE CHART: each of his faces laid on it, the point of him at each of its
	// pixels (the furthest out, where there are two).
	const half = Math.ceil((FLAT.most * FLAT.unit) / step);
	const wide = half * 2;
	const all = new Float32Array(wide * wide * 2);
	const out = new Float32Array(wide * wide);
	const cx = new Float32Array(n);
	const cy = new Float32Array(n);
	for (let i = 0; i < n; i++) {
		const o = i * HEAD_POINT;
		const [a, b] = chartAt(P[o]!, P[o + 1]!, P[o + 2]!);
		cx[i] = a / step + half;
		cy[i] = b / step + half;
	}
	let i0 = wide;
	let i1 = -1;
	let j0 = wide;
	let j1 = -1;
	const I = mesh.idx;
	const inWide = (v: number) => Math.max(0, Math.min(wide - 1, v));
	for (let t = 0; t < I.length; t += 3) {
		const a = I[t]!;
		const b = I[t + 1]!;
		const c = I[t + 2]!;
		if (
			Math.max(
				P[a * HEAD_POINT + 1]!,
				P[b * HEAD_POINT + 1]!,
				P[c * HEAD_POINT + 1]!,
			) < EDGE_FROM ||
			tornAt(cx, cy, a, b, c, step)
		) {
			continue;
		}
		const ax = cx[a]!;
		const ay = cy[a]!;
		const bx = cx[b]! - ax;
		const by = cy[b]! - ay;
		const ex = cx[c]! - ax;
		const ey = cy[c]! - ay;
		const det = bx * ey - by * ex;
		if (Math.abs(det) < 1e-9) {
			continue;
		}
		const back = [a, b, c].every((v) => P[v * HEAD_POINT + 10]! >= 0.5);
		const u0 = inWide(Math.floor(ax + Math.min(0, bx, ex) - 0.5));
		const u1 = inWide(Math.ceil(ax + Math.max(0, bx, ex) - 0.5));
		const v0 = inWide(Math.floor(ay + Math.min(0, by, ey) - 0.5));
		const v1 = inWide(Math.ceil(ay + Math.max(0, by, ey) - 0.5));
		for (let j = v0; j <= v1; j++) {
			for (let i = u0; i <= u1; i++) {
				const px = i + 0.5 - ax;
				const py = j + 0.5 - ay;
				const wb = (px * ey - py * ex) / det;
				const wc = (bx * py - by * px) / det;
				const wa = 1 - wb - wc;
				if (wa < -1e-4 || wb < -1e-4 || wc < -1e-4) {
					continue;
				}
				const at = (f: Float32Array, per: number, k: number) =>
					f[a * per + k]! * wa + f[b * per + k]! * wb + f[c * per + k]! * wc;
				const x = at(P, HEAD_POINT, 0);
				const y = at(P, HEAD_POINT, 1);
				const z = at(P, HEAD_POINT, 2);
				const r = Math.hypot(x, y - FLAT.y, z - FLAT.z);
				const o = j * wide + i;
				if (r <= out[o]!) {
					continue;
				}
				out[o] = r;
				let d = 0;
				let hang = smooth((y - (chinY - 75)) / 65);
				if (back) {
					const under = at(past, PAST, 1);
					const far = at(past, PAST, 2);
					d = at(past, PAST, 0) * reaches(y, z, under, far);
					// (As drawn, round to its end from the side as well.)
					const deep = Math.min(1, far / Math.max(DEEP, style.under * 0.75));
					hang =
						under *
						(drop > 0
							? (1 - deep) ** (style.chin ? 1 : 0.55)
							: 1 - smooth((far - 18) / 30));
				} else if (y > EDGE_FROM) {
					d = front(x, y, z);
				}
				all[o * 2] = d;
				// (Hanging from the bottom of his face - most at his chin's
				// foot.)
				all[o * 2 + 1] =
					drop > 0
						? asDrawn(x, y, z, back) * (back ? hang : 1)
						: hang * hangAcross(style, x);
				if (d * 255 >= HAIR_LEAST) {
					i0 = Math.min(i0, i);
					i1 = Math.max(i1, i);
					j0 = Math.min(j0, j);
					j1 = Math.max(j1, j);
				}
			}
		}
	}
	if (i1 < 0) {
		return;
	}
	// (Only as much of it as his beard is on, and a little round it.)
	i0 = inWide(i0 - CHART_PAD);
	j0 = inWide(j0 - CHART_PAD);
	const w = inWide(i1 + CHART_PAD) + 1 - i0;
	const h = inWide(j1 + CHART_PAD) + 1 - j0;
	const data = new Uint8Array(w * h * 2);
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w * 2; i++) {
			const v = all[((j + j0) * wide + i0) * 2 + i]!;
			data[j * w * 2 + i] = Math.round(Math.max(0, Math.min(1, v)) * 255);
		}
	}
	return {
		w,
		h,
		x0: (i0 - half) * step,
		y0: (j0 - half) * step,
		step,
		data,
	};
};

// HIS BEARD: its chart, and on each of his head's meshes the triangles it
// grows on (and a little round them: its soft edge, a long one's hang).
export const beardBuild = (
	src: BeardSource,
	shape: BeardShape,
	meshes: readonly HeadMesh[],
	// (On a head only ever seen small - see headGeo.ts HeadTone `castOnly`: a
	// chart half as fine.)
	small = false,
): HeadBeard | undefined => {
	const style = beardStyle(src);
	if (!style) {
		return;
	}
	const finest = meshes[0];
	const chart = finest && chartOf(src, shape, style, finest, small ? FLAT.step * 2 : FLAT.step);
	if (!chart) {
		return;
	}
	const { w, h, x0, y0, step, data } = chart;
	// (Grown a cell or so out: a triangle with any of it on it.)
	const grow = 3;
	const any = new Uint8Array(w * h);
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			if (data[(j * w + i) * 2]! < HAIR_LEAST) {
				continue;
			}
			for (let dj = -grow; dj <= grow; dj++) {
				for (let di = -grow; di <= grow; di++) {
					const jj = j + dj;
					const ii = i + di;
					if (jj >= 0 && ii >= 0 && jj < h && ii < w) {
						any[jj * w + ii] = 1;
					}
				}
			}
		}
	}
	const on = (cx: number, cy: number) => {
		const i = Math.floor((cx - x0) / step);
		const j = Math.floor((cy - y0) / step);
		return i >= 0 && j >= 0 && i < w && j < h && any[j * w + i] === 1;
	};
	const lods = meshes.map((m) => {
		const P = m.points;
		const count = P.length / HEAD_POINT;
		const cx = new Float32Array(count);
		const cy = new Float32Array(count);
		for (let i = 0; i < count; i++) {
			const o = i * HEAD_POINT;
			const [a, b] = chartAt(P[o]!, P[o + 1]!, P[o + 2]!);
			cx[i] = a;
			cy[i] = b;
		}
		const map = new Int32Array(count).fill(-1);
		const pts: number[] = [];
		const idx: number[] = [];
		const I = m.idx;
		for (let t = 0; t < I.length; t += 3) {
			const a = I[t]!;
			const b = I[t + 1]!;
			const c = I[t + 2]!;
			if (tornAt(cx, cy, a, b, c, 1)) {
				continue;
			}
			if (
				!on(cx[a]!, cy[a]!) &&
				!on(cx[b]!, cy[b]!) &&
				!on(cx[c]!, cy[c]!) &&
				!on((cx[a]! + cx[b]! + cx[c]!) / 3, (cy[a]! + cy[b]! + cy[c]!) / 3)
			) {
				continue;
			}
			for (const v of [a, b, c]) {
				if (map[v]! < 0) {
					map[v] = pts.length / BEARD_POINT;
					const o = v * HEAD_POINT;
					pts.push(
						P[o]!,
						P[o + 1]!,
						P[o + 2]!,
						P[o + 3]!,
						P[o + 4]!,
						P[o + 5]!,
						cx[v]!,
						cy[v]!,
					);
				}
				idx.push(map[v]!);
			}
		}
		return { points: new Float32Array(pts), idx: new Uint16Array(idx) };
	});
	const braids = style.braids ? braidsOf(src, shape, style) : undefined;
	return {
		chart,
		lods,
		color: src.color,
		id: src.id,
		...(src.longer && { longer: src.longer }),
		coil: src.coil || !!style.curly,
		...(style.curls && { curls: true }),
		...(braids && { braids }),
	};
};

// HIS BRAIDS: each hanging from the foot of his chin (in under his beard
// there), so far across; their beads his drawing's (its color where it is
// not his hair's).
const braidsOf = (
	src: BeardSource,
	shape: BeardShape,
	style: BeardStyle,
): HeadBeard["braids"] => {
	const at = sampler(
		shape.w,
		shape.h,
		shape.x0 - HEAD_MID.x,
		shape.y0 - HEAD_MID.y,
		shape.scale,
	);
	const n = style.braids ?? 0;
	const xs = n === 1 ? [0] : [-BRAID_APART, 0, BRAID_APART];
	const tops = xs.map((x) => {
		// (The foot of his chin there: the lowest of him.)
		let y = 0;
		for (let Y = CHIN_LEAST; Y > 0; Y -= 1) {
			if (at(shape.sdf, x, Y) > 0) {
				y = Y;
				break;
			}
		}
		const z = at(shape.zm, x, y - 4);
		return [x, y - 18, z - 8] as const;
	});
	let r = 0;
	let g = 0;
	let b = 0;
	let k = 0;
	const M = src.mask;
	if (M.rgba) {
		const c = src.color;
		for (let i = 0; i < M.a.length; i++) {
			if (M.a[i]! < 250) {
				continue;
			}
			const pr = M.rgba[i * 4]!;
			const pg = M.rgba[i * 4 + 1]!;
			const pb = M.rgba[i * 4 + 2]!;
			if (Math.hypot(pr - c[0], pg - c[1], pb - c[2]) > 90) {
				r += pr;
				g += pg;
				b += pb;
				k++;
			}
		}
	}
	return {
		at: tops,
		len: BRAID_LEN,
		bead: k > 0 ? [r / k, g / k, b / k] : [190, 190, 190],
	};
};

// HIS BROWS, REAL HAIR (a drawn head's, as his beard is): each where
// faces.js draws it and the shape it is drawn - its edge soft over so much
// (faces.js units), thinner at its inner end, where its hairs stand up -
// its hairs lying along it as a man's do: up and out at its inner end, out
// along its body, out and a little down at its tail (degrees up from
// straight out, so far along it). So long, out of his skin, lying so far
// over (see gpu/beard3d.ts), on a mesh of their own laid over his face's
// own shape (cells so big, the finest first - finer than his head's, his
// brows narrow) - his face's shape there his own, not set back behind his
// eyes' lids (see headGeo.ts `zface`).
export const BROW = {
	soft: 1.4,
	head: { k: 0.8, over: 0.18 },
	rise: [
		[0, 62],
		[0.3, 20],
		[1, -10],
	] as const,
	step: 1.25,
	pad: 5,
	len: 3,
	lean: 1.8,
	cells: [2.5, 4.5, 8, 14],
	// (Its hairs so fine across, so long along the way they lie - faces.js
	// units; so much of it hair where it is thickest, their edges so soft,
	// each so solid at his skin and out from it.)
	hair: { across: 0.55, along: 2.6 },
	hairs: { dense: 0.6, soft: 0.1, root: 0.85, out: 0.9 },
	// (Lying flat, each hair all of it down among the rest, in their shade
	// as a beard's roots are - its root so much, its end so much: dark as
	// his hair is, not grey with the lights over him; so much of a beard's
	// sheen along them.)
	shade: [0.38, 0.55],
	sheen: 0.3,
};
export const BROWS_ID = "brows";
export type BrowSource = {
	color: readonly [number, number, number];
	mask: {
		w: number;
		h: number;
		x0: number;
		y0: number;
		scale: number;
		a: Uint8Array;
	};
};
export const browsBuild = (
	src: BrowSource,
	face: (X: number, Y: number) => number,
	// (None of its meshes finer than the so-manyth.)
	first = 0,
	// (Only that one of them.)
	one = false,
): HeadBeard | undefined => {
	const M = src.mask;
	const px = 1 / M.scale;
	// (Each brow's ends: its inner, by his nose, and its tail - faces.js
	// units across from the middle of his face.)
	const ends = new Map<number, { inner: number; tail: number }>();
	let x0 = Infinity;
	let y0 = Infinity;
	let x1 = -Infinity;
	let y1 = -Infinity;
	for (let y = 0; y < M.h; y++) {
		for (let x = 0; x < M.w; x++) {
			if (M.a[y * M.w + x]! < 64) {
				continue;
			}
			const X = M.x0 + (x + 0.5) * px - HEAD_MID.x;
			const Y = M.y0 + (y + 0.5) * px - HEAD_MID.y;
			x0 = Math.min(x0, X);
			x1 = Math.max(x1, X);
			y0 = Math.min(y0, Y);
			y1 = Math.max(y1, Y);
			const s = X < 0 ? -1 : 1;
			const e = ends.get(s) ?? { inner: Infinity, tail: 0 };
			e.inner = Math.min(e.inner, Math.abs(X));
			e.tail = Math.max(e.tail, Math.abs(X));
			ends.set(s, e);
		}
	}
	if (!Number.isFinite(x0)) {
		return;
	}
	const step = BROW.step;
	const cx0 = Math.floor(x0 - BROW.pad);
	const cy0 = Math.floor(y0 - BROW.pad);
	const w = Math.ceil((x1 + BROW.pad - cx0) / step);
	const h = Math.ceil((y1 + BROW.pad - cy0) / step);
	const atM = sampler(M.w, M.h, M.x0 - HEAD_MID.x, M.y0 - HEAD_MID.y, M.scale);
	const drawn = new Float32Array(w * h);
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			drawn[j * w + i] =
				atM(M.a, cx0 + (i + 0.5) * step, cy0 + (j + 0.5) * step) / 255;
		}
	}
	const D = blur(drawn, w, h, BROW.soft / step);
	const data = new Uint8Array(w * h * 2);
	const R = BROW.rise;
	for (let j = 0; j < h; j++) {
		for (let i = 0; i < w; i++) {
			const o = j * w + i;
			const X = cx0 + (i + 0.5) * step;
			const s = X < 0 ? -1 : 1;
			const e = ends.get(s);
			const along = e
				? Math.max(
						0,
						Math.min(1, (Math.abs(X) - e.inner) / (e.tail - e.inner || 1)),
					)
				: 0.5;
			let k = 1;
			while (k < R.length - 1 && along > R[k]![0]) {
				k++;
			}
			const [a0, r0] = R[k - 1]!;
			const [a1, r1] = R[k]!;
			const rise =
				((r0 + ((r1 - r0) * (along - a0)) / (a1 - a0)) * Math.PI) / 180;
			// (Which way: out from his middle, up - his drawing's down is +.)
			const ang = Math.atan2(-Math.sin(rise), s * Math.cos(rise));
			const d =
				D[o]! *
				(BROW.head.k + (1 - BROW.head.k) * smooth(along / BROW.head.over));
			data[o * 2] = Math.round(Math.max(0, Math.min(1, d * 1.15)) * 255);
			data[o * 2 + 1] = Math.round(((ang / Math.PI + 1) / 2) * 255);
		}
	}
	const chart = { w, h, x0: cx0, y0: cy0, step, data };
	// (Grown a cell or so out: a cell with any of it on it.)
	const on = (X: number, Y: number) => {
		const i = Math.floor((X - cx0) / step);
		const j = Math.floor((Y - cy0) / step);
		return i >= 0 && j >= 0 && i < w && j < h && data[(j * w + i) * 2]! >= 4;
	};
	const lods = BROW.cells
		.slice(first, one ? first + 1 : undefined)
		.map((cell) => {
			const cols = Math.ceil((w * step) / cell) + 1;
			const rows = Math.ceil((h * step) / cell) + 1;
			const map = new Int32Array((cols + 1) * (rows + 1)).fill(-1);
			const pts: number[] = [];
			const idx: number[] = [];
			const node = (c: number, r: number) => {
				const k = r * (cols + 1) + c;
				if (map[k]! < 0) {
					map[k] = pts.length / BEARD_POINT;
					const X = cx0 + c * cell;
					const Y = cy0 + r * cell;
					const z = face(X + HEAD_MID.x, Y + HEAD_MID.y);
					const fx =
						(face(X + HEAD_MID.x + 1, Y + HEAD_MID.y) -
							face(X + HEAD_MID.x - 1, Y + HEAD_MID.y)) /
						2;
					const fy =
						(face(X + HEAD_MID.x, Y + HEAD_MID.y + 1) -
							face(X + HEAD_MID.x, Y + HEAD_MID.y - 1)) /
						2;
					const l = Math.hypot(fx, fy, 1);
					pts.push(X, Y, z, -fx / l, -fy / l, 1 / l, X, Y);
				}
				return map[k]!;
			};
			for (let r = 0; r < rows; r++) {
				for (let c = 0; c < cols; c++) {
					const X = cx0 + c * cell;
					const Y = cy0 + r * cell;
					let any = false;
					for (let v = 0; v <= 2 && !any; v++) {
						for (let u = 0; u <= 2 && !any; u++) {
							any = on(X + (u * cell) / 2, Y + (v * cell) / 2);
						}
					}
					if (!any) {
						continue;
					}
					const a = node(c, r);
					const b = node(c + 1, r);
					const cc = node(c + 1, r + 1);
					const d = node(c, r + 1);
					idx.push(a, cc, b, a, d, cc);
				}
			}
			return { points: new Float32Array(pts), idx: new Uint16Array(idx) };
		});
	return { chart, lods, color: src.color, id: BROWS_ID, coil: false };
};
