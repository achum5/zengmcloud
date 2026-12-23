// WHAT A FACE CAN DO, muscle by muscle (see tools/heads/units.py, that makes
// the file of them: MakeHuman's face units, CC0 - the same ones faces on film
// are read in): each how far it moves the skin at every point of the front of
// a man, laid on each player's own face by faceRig.ts; and the creases his
// skin folds into. And A FACE, as those who say what it does have it (see
// faceLooks.ts): so much of each, his left and his right.

export const FACE_UNITS = [
	// His brows' inner ends up; their outer ends; the whole of them down
	// and together.
	"browIn",
	"browOut",
	"browDown",
	// His lower lids tight; his cheeks up under his eyes; his nose wrinkled,
	// his upper lip's wings with it.
	"squint",
	"cheek",
	"sneer",
	// The corners of his mouth up and back; down; tight in; straight out.
	"smile",
	"frown",
	"dimple",
	"stretch",
	// His upper lip up off his teeth; his lower lip down off them; the two
	// pressed together.
	"upper",
	"lower",
	"press",
	// His cheeks blown out; his lips round and open; pushed out, shut; rolled
	// in over his teeth; pushed up, his chin bunched under them.
	"puff",
	"funnel",
	"pucker",
	"rollUp",
	"rollLow",
	"shrugUp",
	"shrugLow",
	// His jaw forward; his mouth over to his left (and, under 0, his right).
	"thrust",
	"aside",
] as const;
export type FaceUnit = (typeof FACE_UNITS)[number];

// A FACE: so much of each unit on his left and on his right, one after the
// other; then his jaw open (0 to 1: a shout), his upper lids down (a blink,
// 1: wide open, under 0) and his lower lids up over his eyes.
export const UNIT_AT = Object.fromEntries(
	FACE_UNITS.map((u, i) => [u, i * 2]),
) as Record<FaceUnit, number>;
export const JAW = FACE_UNITS.length * 2;
export const LID = JAW + 1;
export const LOWER = JAW + 2;
export const FACE_LEN = JAW + 3;
export type Face = Float32Array;
export const newFace = (): Face => new Float32Array(FACE_LEN);

// ---- the file --------------------------------------------------------------

// THE MAP each unit is drawn on, of half a face (mm on the man: see
// units.py): so many across from his middle, so far apart; down him, rows
// from here to there, so many - his upper lip and all over it, then his
// lower lip and all under it, each past the line between his lips a little.
export const UNIT_MAP = {
	cols: 48,
	across: 1.5,
	// (None of it past here.)
	edge: 72,
	upper: [
		[818, 768, 14],
		[768, 716, 29],
		[716, 682, 14],
		[682, 655, 20],
	],
	lower: [
		[666, 640, 20],
		[640, 603, 15],
	],
} as const;
const rowsOf = (spans: readonly (readonly [number, number, number])[]) =>
	spans.reduce((n, s) => n + s[2], 0);
export const UNIT_ROWS = [
	rowsOf(UNIT_MAP.upper),
	rowsOf(UNIT_MAP.lower),
] as const;
// WHERE THE MAN HAS EACH THING (mm: up him, and across from his middle).
export const UNIT_MAN = {
	brow: 754,
	eye: 729,
	eyeX: 32,
	mouth: 660.8,
	mouthX: 25.5,
} as const;
// THE CREASES' own map: finer, all of half a face in one piece.
export const FOLD_MAP = { w: 144, h: 432, px: 2.2, top: 816 } as const;

export type FaceFile = {
	// Every unit's map, one after the other: across, up, out of him (each of
	// the unit's most, `most`: mm) and how much his skin folds there - for the
	// card (signed bytes).
	maps: Int8Array;
	most: Float32Array;
	// (Which of the two kinds of creases each unit folds his skin into: see
	// units.py LINES.)
	kind: Uint8Array;
	// How far each brings his lips together, all of it: his lower lip's edge up
	// over his upper's (mm; apart, under 0), LIPS_AT so far across him.
	shuts: Float32Array;
	// The creases: how deep, each kind (bytes about 128).
	folds: Uint8Array;
};
export const LIPS_AT = [0, 8, 16, 23] as const;
// (So far up him, on which row of these.)
const rowAt = (
	spans: readonly (readonly [number, number, number])[],
	y: number,
) =>
	spans.reduce(
		(r, [a, b, n]) => r + n * Math.min(1, Math.max(0, (a - y) / (a - b))),
		0,
	);
export const FACE_FILE = { v: 1 };
export const faceUrl = () => `/img/heads/face.bin?v=${FACE_FILE.v}`;

export const parseFace = (buf: ArrayBuffer): FaceFile => {
	if (String.fromCharCode(...new Uint8Array(buf, 0, 4)) !== "FCU1") {
		throw new Error("not a face's units");
	}
	const long = new DataView(buf).getUint32(4, true);
	const meta = JSON.parse(
		new TextDecoder().decode(new Uint8Array(buf, 8, long)),
	) as {
		cols: number;
		rows: number[];
		units: {
			name: string;
			fold: "a" | "b";
			q: number;
			rows: [number, number];
			at: number;
		}[];
		fine: { w: number; h: number; at: number };
	};
	const all = UNIT_ROWS[0] + UNIT_ROWS[1];
	const { w, h } = FOLD_MAP;
	if (
		meta.cols !== UNIT_MAP.cols ||
		meta.rows.length !== all ||
		meta.units.some((u, i) => u.name !== FACE_UNITS[i]) ||
		meta.fine.w !== w ||
		meta.fine.h !== h
	) {
		throw new Error("a face's units, not these");
	}
	const from = 8 + long;
	const size = UNIT_MAP.cols * all;
	const maps = new Int8Array(size * 4 * FACE_UNITS.length);
	for (const [i, u] of meta.units.entries()) {
		const [r0, r1] = u.rows;
		const n = (r1 - r0) * UNIT_MAP.cols;
		const b = new Int8Array(buf, from + u.at, n * 4);
		for (let c = 0; c < 4; c++) {
			for (let k = 0; k < n; k++) {
				maps[(i * size + r0 * UNIT_MAP.cols + k) * 4 + c] = b[c * n + k]!;
			}
		}
	}
	const most = Float32Array.from(meta.units, (u) => 127 / u.q);
	const shuts = new Float32Array(FACE_UNITS.length * LIPS_AT.length);
	const up = rowAt(UNIT_MAP.upper, UNIT_MAN.mouth);
	const low = UNIT_ROWS[0] + rowAt(UNIT_MAP.lower, UNIT_MAN.mouth);
	for (let i = 0; i < FACE_UNITS.length; i++) {
		const is = (row: number, x: number) => {
			const r = Math.floor(row);
			const c = Math.round(x / UNIT_MAP.across);
			const on = (k: number) =>
				maps[(i * size + k * UNIT_MAP.cols + c) * 4 + 1]!;
			return on(r) + (on(r + 1) - on(r)) * (row - r);
		};
		for (let k = 0; k < LIPS_AT.length; k++) {
			const x = LIPS_AT[k]!;
			shuts[i * LIPS_AT.length + k] =
				((is(low, x) - is(up, x)) * most[i]!) / 127;
		}
	}
	const lines = new Int8Array(buf, from + meta.fine.at, w * h * 2);
	const folds = new Uint8Array(w * h * 2);
	for (let k = 0; k < w * h; k++) {
		folds[k * 2] = lines[k]! + 128;
		folds[k * 2 + 1] = lines[w * h + k]! + 128;
	}
	return {
		maps,
		most,
		shuts,
		kind: Uint8Array.from(meta.units, (u) => (u.fold === "a" ? 0 : 1)),
		folds,
	};
};

// (How far each goes, how far it shuts his lips and which creases it folds
// his skin into, known once any of it is in: see faceRig.ts rigNow.)
type Known = Pick<FaceFile, "most" | "kind" | "shuts">;
let known: Known | undefined;
export const unitsKnown = () => known;
export const knowUnits = (f: Known | undefined) => {
	known = f && { most: f.most, kind: f.kind, shuts: f.shuts };
};
// (Fetched as each card first wants it - see gpu/faceGl.ts - and not kept
// on the page.)
export const fetchFace = async (): Promise<FaceFile | undefined> => {
	try {
		const r = await fetch(faceUrl());
		if (!r.ok || !r.body) {
			return undefined;
		}
		const f = parseFace(
			await new Response(
				r.body.pipeThrough(new DecompressionStream("gzip")),
			).arrayBuffer(),
		);
		knowUnits(f);
		return f;
	} catch {
		// (His face still: his jaw and his lids go without it.)
		return undefined;
	}
};
