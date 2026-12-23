import {
	type Face,
	FACE_LEN,
	FACE_UNITS,
	type FaceUnit,
	JAW,
	LID,
	LOWER,
	newFace,
	UNIT_AT,
} from "./faceUnits.ts";
import { hash01 } from "./stepper.ts";

// WHAT A FACE DOES FOR WHAT A MAN FEELS (see faceUnits.ts for what it can
// do): each look so much of each muscle, MEASURED ON REAL MEN - 2,064 of NBA
// players' faces on film (two title games won and lost, a Cup final, a draft
// night), 478 points of each in mm from the same man's face at rest, ours
// read the same way, and so much of each muscle found that ours go where
// theirs do (tools in the project's files: threads/face-emotion). What that
// says: a smile goes out as much as up - half of what lifts the corners of
// his mouth, all of what draws them wide - his eyes hardly close in it (under
// a mm), his brows stay; a shout is his jaw and his lower lip, his brows
// still. What film doesn't have (tears, pain) is made of the same, no
// further than theirs ever went (see MOST).
//
// Nobody holds a look. What he feels is a few of them, one after another,
// each running into the next in his own time (see feelInto) - a breath blown
// out, his lips pressed, his brows up - and no two men the same ones (see
// styleOf).

type Of = FaceUnit | "jaw" | "lid";
// (So much of it both sides - or of his stronger side, and of the other.)
type Look = Partial<Record<Of, number | readonly [number, number]>>;
const looks = <T extends Record<string, Look>>(t: T) => t;
export const LOOKS = looks({
	// ---- good
	// Pleased, his mouth shut; and with his teeth.
	pleased: { smile: 0.38, stretch: 0.42, cheek: 0.24, squint: 0.34 },
	grin: {
		smile: 0.56,
		stretch: 0.8,
		upper: 0.95,
		lower: 0.8,
		cheek: 0.44,
		squint: 0.7,
		jaw: 0.07,
		lid: 0.08,
	},
	// All of it (on film, a title won, his name called).
	beam: {
		smile: 0.74,
		stretch: 0.96,
		upper: 1.24,
		lower: 1.6,
		cheek: 0.62,
		squint: 0.9,
		jaw: 0.05,
		lid: 0.13,
	},
	laugh: {
		smile: 0.62,
		stretch: 0.92,
		upper: 0.95,
		lower: 0.6,
		cheek: 0.5,
		squint: 0.8,
		browIn: 0.08,
		jaw: 0.42,
		lid: 0.13,
	},
	smirk: {
		smile: [0.44, 0.08],
		stretch: [0.4, 0.1],
		cheek: [0.24, 0.05],
		squint: 0.24,
		browOut: [0.22, 0],
	},
	proud: {
		shrugLow: 0.32,
		smile: 0.2,
		stretch: 0.26,
		squint: 0.26,
		cheek: 0.12,
		browIn: 0.08,
	},
	// For joy, out loud (the horn gone).
	joyShout: {
		smile: 0.46,
		stretch: 0.74,
		upper: 0.22,
		lower: 0.2,
		cheek: 0.4,
		squint: 0.6,
		browIn: 0.26,
		browOut: 0.28,
		jaw: 0.5,
	},
	// Tears of it.
	happyTears: {
		smile: 0.44,
		stretch: 0.62,
		upper: 0.3,
		cheek: 0.4,
		squint: 0.62,
		browIn: 0.46,
		browDown: 0.2,
		shrugLow: 0.24,
		lid: 0.22,
	},
	awe: { browIn: 0.55, browOut: 0.55, jaw: 0.16, stretch: 0.1, lid: -0.1 },
	// ---- worked up
	// At all of it: a dunk, a stop, the bench up.
	roar: {
		browDown: 0.3,
		squint: 0.6,
		cheek: 0.36,
		sneer: 0.2,
		upper: 0.36,
		lower: 0.6,
		stretch: 0.3,
		jaw: 0.4,
	},
	// (Fighting for a place, a ball - each man his own way of it: see Style
	// effort.)
	strainTeeth: {
		browDown: 0.3,
		squint: 0.5,
		cheek: 0.4,
		sneer: 0.12,
		upper: 0.5,
		lower: 0.36,
		stretch: 0.85,
		smile: 0.14,
		jaw: 0.05,
	},
	strainShut: {
		browDown: 0.32,
		squint: 0.5,
		cheek: 0.36,
		press: 0.2,
		rollLow: 0.6,
		dimple: 0.24,
		stretch: 0.2,
	},
	strainOpen: {
		browDown: 0.26,
		squint: 0.42,
		cheek: 0.28,
		upper: 0.26,
		lower: 0.3,
		stretch: 0.36,
		jaw: 0.12,
	},
	strainLip: {
		browDown: 0.28,
		squint: 0.42,
		cheek: 0.24,
		rollLow: 0.8,
		upper: 0.2,
		stretch: 0.3,
	},
	focus: { squint: 0.3, browDown: 0.18, press: 0.06 },
	focusOpen: { squint: 0.26, browDown: 0.14, jaw: 0.05, funnel: 0.05 },
	stare: { browDown: 0.36, squint: 0.44, press: 0.16, rollLow: 0.16 },
	// ---- not so good
	nerves: {
		browIn: 0.34,
		browDown: 0.08,
		rollLow: 0.44,
		press: 0.16,
		stretch: 0.16,
		dimple: 0.12,
	},
	lipsIn: { rollLow: 0.85, rollUp: 0.4, press: 0.16, cheek: 0.2, browIn: 0.12 },
	// His lips shut on it, his chin up.
	held: {
		shrugLow: 0.46,
		rollLow: 0.3,
		shrugUp: 0.14,
		press: 0.16,
		frown: 0.2,
		browDown: 0.16,
		squint: 0.16,
	},
	seethe: {
		browDown: 0.5,
		squint: 0.42,
		press: 0.26,
		rollLow: 0.34,
		sneer: 0.12,
		dimple: 0.12,
	},
	// Teeth on it: at himself, a chance gone.
	grimace: {
		browDown: 0.36,
		squint: 0.56,
		cheek: 0.4,
		sneer: 0.16,
		stretch: 0.92,
		lower: 0.5,
		upper: 0.3,
		browIn: 0.1,
	},
	disgust: {
		sneer: [0.5, 0.26],
		upper: [0.44, 0.18],
		browDown: 0.32,
		squint: 0.3,
		shrugLow: 0.22,
		frown: 0.14,
	},
	tsk: {
		dimple: [0.46, 0.14],
		stretch: [0.36, 0.06],
		squint: [0.4, 0.2],
		browDown: 0.2,
		lid: 0.08,
	},
	// What? Me?
	disbelief: {
		browIn: 0.72,
		browOut: 0.7,
		lid: -0.1,
		jaw: 0.12,
		stretch: 0.2,
		funnel: 0.08,
	},
	plead: {
		browIn: 0.8,
		browOut: 0.3,
		browDown: 0.1,
		upper: 0.16,
		stretch: 0.26,
		jaw: 0.08,
	},
	argue: {
		browDown: 0.4,
		sneer: 0.14,
		upper: 0.26,
		lower: 0.36,
		squint: 0.3,
		stretch: 0.3,
	},
	// Never mind: his mouth down at its ends, his chin up, his brows up.
	shrug: {
		shrugLow: 0.66,
		shrugUp: 0.2,
		frown: 0.32,
		browIn: 0.4,
		browOut: 0.36,
	},
	// Blowing it out.
	blow: { puff: 0.3, funnel: 0.3, pucker: 0.42, browIn: 0.22, lid: 0.1 },
	// ---- beaten
	spent: { browIn: 0.24, lid: 0.18, jaw: 0.07, frown: 0.1, stretch: 0.08 },
	low: {
		browIn: 0.6,
		browDown: 0.1,
		frown: 0.3,
		shrugLow: 0.28,
		lid: 0.16,
		press: 0.08,
	},
	// Tears he won't have; and the ones he can't help.
	choked: {
		browIn: 0.8,
		browDown: 0.2,
		shrugLow: 0.6,
		rollLow: 0.3,
		shrugUp: 0.2,
		press: 0.16,
		frown: 0.28,
		squint: 0.34,
		lid: 0.1,
	},
	grief: {
		browIn: 0.8,
		browDown: 0.3,
		squint: 0.66,
		cheek: 0.36,
		frown: 0.3,
		stretch: 0.6,
		shrugLow: 0.4,
		lower: 0.24,
		upper: 0.16,
		jaw: 0.05,
		lid: 0.34,
	},
	// ---- hurt
	pain: {
		browDown: 0.52,
		browIn: 0.24,
		squint: 0.95,
		cheek: 0.6,
		sneer: 0.26,
		upper: 0.44,
		stretch: 0.9,
		lower: 0.2,
		jaw: 0.03,
		lid: 0.82,
	},
	wince: {
		browDown: 0.42,
		squint: 0.8,
		cheek: 0.44,
		sneer: 0.16,
		stretch: 0.66,
		upper: 0.2,
		lower: 0.26,
		lid: 0.42,
	},
	startled: {
		browIn: 0.6,
		browOut: 0.65,
		lid: -0.14,
		jaw: 0.16,
		stretch: 0.36,
	},
	// His eyes shut on it, held close.
	heldClose: {
		smile: 0.28,
		stretch: 0.3,
		cheek: 0.26,
		squint: 0.36,
		browIn: 0.42,
		press: 0.08,
		lid: 0.94,
	},
});
export type LookName = keyof typeof LOOKS;

// (Each as what is in it: where, so much of his stronger side - or his left
// -, and of the other.)
type Made = { at: Uint8Array; a: Float32Array; b: Float32Array };
const DONE = new Map<Look, Made>();
const made = (l: Look): Made => {
	let m = DONE.get(l);
	if (!m) {
		const es = Object.entries(l) as [Of, number | readonly [number, number]][];
		const at = es.map(([k]) =>
			k === "jaw" ? JAW : k === "lid" ? LID : UNIT_AT[k],
		);
		m = {
			at: Uint8Array.from(at),
			a: Float32Array.from(es, ([, v]) => (typeof v === "number" ? v : v[0])),
			b: Float32Array.from(es, ([, v]) => (typeof v === "number" ? v : v[1])),
		};
		DONE.set(l, m);
	}
	return m;
};

// EACH MAN'S OWN FACE, the same all his life: which side of it does more and
// how much more; how he shows his teeth in a smile, and how much of it is in
// his eyes; how he sets himself to work; a brow he puts up on its own; what
// is there with nothing on it - his lids lower or not, his brow a little
// down, his lips a little shut; how deep his skin creases.
export type Style = {
	side: 1 | -1;
	lop: number;
	teeth: number;
	eyes: number;
	effort: LookName;
	cock: number;
	rest: Face;
	creased: number;
	// (How long he is with one look, and the next: ms.)
	turns: number;
};
const styles = new Map<number, Style>();
const EFFORTS = [
	"strainTeeth",
	"strainTeeth",
	"strainShut",
	"strainOpen",
	"strainLip",
	"strainShut",
] as const;
export const styleOf = (pid: number): Style => {
	let s = styles.get(pid);
	if (!s) {
		const h = (k: number) => hash01(pid, 900 + k);
		const rest = newFace();
		const both = (u: FaceUnit, v: number) => {
			rest[UNIT_AT[u]] = v;
			rest[UNIT_AT[u] + 1] = v;
		};
		both("browDown", 0.16 * h(1) * h(1));
		both("browIn", 0.12 * h(2) * h(2));
		both("press", 0.16 * h(3) * h(3));
		both("frown", 0.14 * h(4) * h(4));
		both("shrugLow", 0.1 * h(5) * h(5));
		both("squint", 0.1 * h(6));
		// (Awake, a man's upper lids lie a little over his irises: wide open
		// all round, he stares.)
		rest[LID] = 0.12 + 0.15 * h(7);
		rest[JAW] = h(8) < 0.2 ? 0.02 : 0;
		s = {
			side: h(9) < 0.5 ? 1 : -1,
			lop: 0.05 + 0.25 * h(10) * h(10),
			teeth: 0.6 + 0.5 * h(11),
			eyes: 0.7 + 0.5 * h(12),
			effort: EFFORTS[Math.floor(h(13) * EFFORTS.length)]!,
			cock: h(14) < 0.3 ? 0.25 + 0.4 * h(15) : 0,
			rest,
			creased: 0.35 + 0.45 * h(16),
			turns: 1900 + 1900 * h(17),
		};
		styles.set(pid, s);
	}
	return s;
};

// SO MUCH OF A LOOK, his own way, on what is there.
const TEETH_AT = new Uint8Array([UNIT_AT.upper, UNIT_AT.lower]);
const EYES_AT = new Uint8Array([UNIT_AT.cheek, UNIT_AT.squint]);
// (The one brow up, his that does it: at these.)
const COCKED: ReadonlySet<LookName> = new Set<LookName>([
	"disbelief",
	"smirk",
	"stare",
	"shrug",
	"tsk",
]);
export const addLook = (
	out: Face,
	name: LookName,
	k: number,
	s: Style,
): Face => {
	if (k <= 0) {
		return out;
	}
	const look: Look = LOOKS[name];
	const m = made(look);
	const smiling = look.smile !== undefined;
	for (let i = 0; i < m.at.length; i++) {
		const at = m.at[i]!;
		let a = m.a[i]! * k;
		let b = m.b[i]! * k;
		if (at >= JAW) {
			out[at] = out[at]! + a;
			continue;
		}
		if (smiling) {
			const own = TEETH_AT.includes(at)
				? s.teeth
				: EYES_AT.includes(at)
					? s.eyes
					: 1;
			a *= own;
			b *= own;
		}
		a *= 1 + s.lop * 0.5;
		b *= 1 - s.lop * 0.5;
		out[at] = out[at]! + (s.side > 0 ? a : b);
		out[at + 1] = out[at + 1]! + (s.side > 0 ? b : a);
	}
	if (s.cock > 0 && COCKED.has(name)) {
		const at = UNIT_AT.browOut + (s.side > 0 ? 0 : 1);
		out[at] = out[at]! + s.cock * k;
	}
	return out;
};
// (All of a face, so much less of it; so much of one on another.)
export const fadeFace = (f: Face, k: number) => {
	for (let i = 0; i < FACE_LEN; i++) {
		f[i] = f[i]! * k;
	}
};
export const addFace = (out: Face, f: Face, k: number) => {
	for (let i = 0; i < FACE_LEN; i++) {
		out[i] = out[i]! + f[i]! * k;
	}
};
export const addBoth = (out: Face, u: FaceUnit, v: number) => {
	const at = UNIT_AT[u];
	out[at] = out[at]! + v;
	out[at + 1] = out[at + 1]! + v;
};

// ---- a feeling -------------------------------------------------------------

// WHAT HE FEELS (see acting.ts feltOf): beaten and flat, beaten and worked
// up, good, good and worked up, wound up, tears near - each 0 to 1.
export type Stirred = {
	low: number;
	hot: number;
	glad: number;
	up: number;
	wound: number;
	soft: number;
};
// WHAT GOES OVER HIS FACE FOR EACH: which looks, how likely each is next to
// the others; `brief`, come and gone in it (ms), not held.
type Turn = { look: LookName; w: number; k?: number; brief?: number };
const RUNS = {
	low: [
		{ look: "low", w: 3 },
		{ look: "spent", w: 2.4 },
		{ look: "held", w: 2 },
		{ look: "lipsIn", w: 0.7, k: 0.8 },
		{ look: "blow", w: 0.8, brief: 1500 },
		{ look: "tsk", w: 0.5, brief: 900 },
	],
	hot: [
		{ look: "seethe", w: 3 },
		{ look: "held", w: 1.6 },
		{ look: "disgust", w: 1.2 },
		{ look: "grimace", w: 0.8, brief: 1300 },
		{ look: "disbelief", w: 0.8 },
		{ look: "blow", w: 0.9, brief: 1300 },
		{ look: "tsk", w: 0.8, brief: 900 },
	],
	glad: [
		{ look: "pleased", w: 1.6 },
		{ look: "grin", w: 2.4 },
		{ look: "beam", w: 1.6 },
		{ look: "proud", w: 0.8 },
		{ look: "smirk", w: 0.5 },
	],
	up: [
		{ look: "beam", w: 2.4 },
		{ look: "laugh", w: 1.8 },
		{ look: "joyShout", w: 1.6, brief: 1700 },
		{ look: "roar", w: 0.6, k: 0.8, brief: 1500 },
		{ look: "awe", w: 0.5 },
	],
	wound: [
		{ look: "nerves", w: 2 },
		{ look: "focus", w: 2 },
		{ look: "held", w: 1.2 },
		{ look: "lipsIn", w: 1 },
		{ look: "blow", w: 1.1, brief: 1500 },
		{ look: "spent", w: 0.8 },
	],
	softGlad: [
		{ look: "happyTears", w: 3 },
		{ look: "choked", w: 1.6 },
		{ look: "beam", w: 1 },
		{ look: "blow", w: 0.6, brief: 1500 },
	],
	softLow: [
		{ look: "choked", w: 3 },
		{ look: "grief", w: 2 },
		{ look: "low", w: 1.4 },
		{ look: "blow", w: 0.6, brief: 1500 },
	],
} as const satisfies Record<string, readonly Turn[]>;
type Run = keyof typeof RUNS;
const SEEDS: Record<Run, number> = {
	low: 11,
	hot: 23,
	glad: 37,
	up: 41,
	wound: 53,
	softGlad: 67,
	softLow: 79,
};
const smooth = (u: number) => (u <= 0 ? 0 : u >= 1 ? 1 : u * u * (3 - 2 * u));

// (One of these, so much of it all: which look is on now, running into the
// next over so long - so many ms in - `level`, how strong it is, picks the
// bigger of what is good.)
const INTO_MS = 620;
const pickOf = (run: Run, pid: number, n: number, level: number): Turn => {
	const list: readonly Turn[] = RUNS[run];
	const lift = (i: number) =>
		run === "glad"
			? // (Not much of it, his mouth shut; all of it, his teeth.)
				Math.max(0.05, 1 - Math.abs(i / 2 - level) * 1.7)
			: 1;
	let sum = 0;
	for (let i = 0; i < list.length; i++) {
		sum += list[i]!.w * (i < 3 ? lift(i) : 1) * habit(run, pid, i);
	}
	let u = hash01(pid * 5 + SEEDS[run], n) * sum;
	for (let i = 0; i < list.length; i++) {
		u -= list[i]!.w * (i < 3 ? lift(i) : 1) * habit(run, pid, i);
		if (u < 0) {
			return list[i]!;
		}
	}
	return list[0]!;
};
// (What a man's face goes to again and again: some of these twice and more
// as often as others, some hardly.)
const habit = (run: Run, pid: number, i: number) =>
	0.35 + 1.9 * hash01(pid * 3 + SEEDS[run], 700 + i) ** 2;
const runInto = (
	run: Run,
	amount: number,
	level: number,
	pid: number,
	t: number,
	s: Style,
	out: Face,
) => {
	if (amount < 0.02) {
		return;
	}
	// (A few ms' turn each, longer and shorter: his own.)
	const f = t / s.turns + hash01(pid, SEEDS[run]);
	const n = Math.floor(f);
	const into = (f - n) * s.turns;
	const on = smooth(into / INTO_MS);
	const swell =
		0.86 + 0.14 * Math.sin(t / (640 + 300 * hash01(pid, 811)) + pid);
	for (let m = n - 1; m <= n; m++) {
		const w = m < n ? 1 - on : on;
		if (w <= 0) {
			continue;
		}
		const p = pickOf(run, pid, m, level);
		let k =
			w * (p.k ?? 1) * (0.78 + 0.3 * hash01(pid * 5 + SEEDS[run], m + 4001));
		if (p.brief) {
			// (Come and gone: under it, what he goes back to.)
			const v = (into + (m < n ? s.turns : 0)) / p.brief;
			const h = v <= 0 || v >= 1 ? 0 : Math.sin(Math.PI * v ** 0.75) ** 0.8;
			addLook(out, RUNS[run][0].look, w * (1 - h) * 0.7 * amount * swell, s);
			k = w * h;
		}
		addLook(out, p.look, k * amount * swell, s);
	}
};
// (A little of it shows already.)
const shown = (v: number) => Math.min(1, 0.2 + 1.1 * v) * smooth(v / 0.16);
// ALL OF IT, so much (`k`), on his face now.
export const feelInto = (
	f: Stirred,
	k: number,
	pid: number,
	t: number,
	out: Face,
): Face => {
	const s = styleOf(pid);
	const dry = 1 - 0.8 * Math.min(1, f.soft);
	runInto("low", k * dry * shown(f.low), f.low, pid, t, s, out);
	runInto("hot", k * dry * shown(f.hot), f.hot, pid, t, s, out);
	const glad = Math.max(0, f.glad - 0.75 * f.up);
	runInto(
		"glad",
		k * dry * Math.min(1, 0.3 + 0.9 * glad) * smooth(glad / 0.14),
		f.glad,
		pid,
		t,
		s,
		out,
	);
	runInto("up", k * dry * Math.min(1, 1.1 * f.up), f.up, pid, t, s, out);
	runInto(
		"wound",
		k * dry * Math.min(1, 0.8 * f.wound),
		f.wound,
		pid,
		t,
		s,
		out,
	);
	if (f.soft > 0.05) {
		runInto(
			f.glad >= f.low + f.hot ? "softGlad" : "softLow",
			k * Math.min(1, f.soft),
			f.soft,
			pid,
			t,
			s,
			out,
		);
	}
	return out;
};

// ---- his mouth going with words --------------------------------------------

// A SYLLABLE every so long (ms), each a shape of his mouth, eased from one to
// the next: how far open his jaw is for it, what his lips do.
export const SYLLABLE = 170;
const SHAPES: readonly { w: number; jaw: number; look: Look }[] = [
	// (Shut for it: m, b, p; his lip under his teeth: f, v.)
	{ w: 0.16, jaw: 0.02, look: { press: 0.34, rollLow: 0.14, rollUp: 0.12 } },
	{ w: 0.08, jaw: 0.12, look: { rollLow: 0.42, upper: 0.24 } },
	{ w: 0.22, jaw: 1, look: { lower: 0.24, upper: 0.08 } },
	{ w: 0.2, jaw: 0.62, look: { stretch: 0.26, lower: 0.36, upper: 0.12 } },
	{ w: 0.14, jaw: 0.34, look: { stretch: 0.38, lower: 0.34, upper: 0.16 } },
	{ w: 0.12, jaw: 0.72, look: { funnel: 0.5, pucker: 0.14 } },
	{ w: 0.08, jaw: 0.32, look: { pucker: 0.62, funnel: 0.26 } },
];
const shapeAt = (pid: number, n: number) => {
	let u = hash01(pid * 7 + 3, n);
	for (const s of SHAPES) {
		u -= s.w;
		if (u < 0) {
			return s;
		}
	}
	return SHAPES[2]!;
};
// (How far his jaw is open for them, `most` at the most.)
export const talking = (pid: number, t: number, most: number): number => {
	const f = t / SYLLABLE;
	const k = Math.floor(f);
	const open = (n: number) =>
		shapeAt(pid, n).jaw * (0.6 + 0.4 * hash01(pid * 7 + 4, n));
	const s = (1 - Math.cos(Math.PI * (f - k))) / 2;
	return most * (open(k) + (open(k + 1) - open(k)) * s);
};
const SHUTS = [
	"press",
	"rollUp",
	"rollLow",
	"puff",
	"pucker",
	"shrugUp",
	"shrugLow",
] as const;
const lipsFor = (out: Face, look: Look, k: number) => {
	const m = made(look);
	for (let i = 0; i < m.at.length; i++) {
		out[m.at[i]!] = out[m.at[i]!]! + m.a[i]! * k;
		out[m.at[i]! + 1] = out[m.at[i]! + 1]! + m.b[i]! * k;
	}
};
export const talkInto = (
	pid: number,
	t: number,
	most: number,
	out: Face,
): Face => {
	if (most <= 0) {
		return out;
	}
	const f = t / SYLLABLE;
	const k = Math.floor(f);
	const s = (1 - Math.cos(Math.PI * (f - k))) / 2;
	const much = Math.min(1, 0.35 + 1.3 * most) * Math.min(1, most / 0.1);
	// (What his lips are at with nothing to say, out of the way of it.)
	for (const u of SHUTS) {
		times(out, u, 1 - 0.8 * Math.min(1, most / 0.1));
	}
	lipsFor(out, shapeAt(pid, k).look, (1 - s) * much);
	lipsFor(out, shapeAt(pid, k + 1).look, s * much);
	out[JAW] = Math.max(out[JAW]!, talking(pid, t, most));
	return out;
};

// ---- with nothing on it ----------------------------------------------------

// AND NOW AND THEN, whatever is on it: he swallows, wets his lips, his brow
// goes up at something, a corner of his mouth - one in each stretch of so
// long (ms) or none, his own times.
const LITTLE_MS = 3600;
const LITTLE: readonly { w: number; ms: number; look: Look }[] = [
	{ w: 0.2, ms: 700, look: { press: 0.4, shrugLow: 0.26, frown: 0.1 } },
	{ w: 0.14, ms: 1100, look: { rollLow: 0.75, rollUp: 0.5, press: 0.2 } },
	{ w: 0.14, ms: 520, look: { browIn: 0.34, browOut: 0.4 } },
	{ w: 0.12, ms: 800, look: { dimple: [0.42, 0.05], squint: [0.2, 0.05] } },
	{ w: 0.08, ms: 480, look: { sneer: 0.36, upper: 0.14 } },
	{ w: 0.08, ms: 1300, look: { puff: 0.36, pucker: 0.26, funnel: 0.14 } },
	{ w: 0.1, ms: 1500, look: { browDown: 0.3, squint: 0.22 } },
];
export const littleInto = (
	pid: number,
	t: number,
	k: number,
	out: Face,
): Face => {
	if (k <= 0) {
		return out;
	}
	const f = t / LITTLE_MS + hash01(pid, 821);
	const n = Math.floor(f);
	let u = hash01(pid, n * 3 + 822);
	for (const l of LITTLE) {
		u -= l.w;
		if (u < 0) {
			const v =
				((f - n) * LITTLE_MS - hash01(pid, n * 3 + 823) * (LITTLE_MS - l.ms)) /
				l.ms;
			if (v > 0 && v < 1) {
				lipsFor(out, l.look, k * Math.sin(Math.PI * v) ** 1.3);
			}
			break;
		}
	}
	return out;
};

// ---- all of it, one face ---------------------------------------------------

const at2 = (f: Face, u: FaceUnit) =>
	Math.max(f[UNIT_AT[u]]!, f[UNIT_AT[u] + 1]!);
const times = (f: Face, u: FaceUnit, k: number) => {
	f[UNIT_AT[u]] = f[UNIT_AT[u]]! * k;
	f[UNIT_AT[u] + 1] = f[UNIT_AT[u] + 1]! * k;
};
// HOW FAR A FACE GOES, at the most, whatever is on it at once: what 97 of a
// hundred of the players' faces on film stay inside, each man from his own
// rest, his brows as far as theirs went (see looks above).
export const MOST: Record<FaceUnit, number> = {
	browIn: 0.85,
	browOut: 0.93,
	browDown: 0.55,
	squint: 0.8,
	cheek: 0.8,
	sneer: 0.6,
	smile: 0.78,
	frown: 0.9,
	dimple: 0.62,
	stretch: 1.05,
	upper: 1.5,
	lower: 1.7,
	press: 0.79,
	puff: 0.7,
	funnel: 0.56,
	pucker: 1,
	rollUp: 0.9,
	rollLow: 1,
	shrugUp: 0.62,
	shrugLow: 1,
	thrust: 1,
	aside: 1,
};
const MOST_JAW = 0.58;
// (Up to it more and more slowly, from four fifths of it.)
const upTo = (v: number, most: number) => {
	const from = 0.8 * most;
	return v <= from
		? v
		: most - (most - from) * Math.exp((from - v) / (most - from));
};
const MOSTS = FACE_UNITS.map((u) => MOST[u]);
// A MOUTH DOES ONE THING AT A TIME, whatever is asked of it: open, it is not
// pressed shut, nor blown up; smiling, its corners are not down. And what
// goes with what: his cheeks up in a big smile, his lids with his cheeks and
// his brow.
export const settle = (f: Face): Face => {
	const jaw = upTo(Math.max(0, f[JAW]!), MOST_JAW);
	f[JAW] = jaw;
	const shut = 1 - smooth(jaw / 0.22);
	times(f, "press", shut);
	times(f, "rollUp", shut);
	times(f, "rollLow", 0.25 + 0.75 * shut);
	times(f, "puff", shut);
	times(f, "shrugUp", 0.3 + 0.7 * shut);
	times(f, "shrugLow", 0.25 + 0.75 * shut);
	times(f, "stretch", 1 - 0.25 * jaw);
	times(f, "lower", 1 - 0.55 * jaw);
	const smile = Math.min(1, at2(f, "smile"));
	times(f, "smile", 1 - 0.25 * jaw);
	times(f, "frown", 1 - 0.85 * smile);
	times(f, "pucker", 1 - 0.7 * smile);
	times(f, "funnel", 1 - 0.55 * smile);
	const teeth = Math.min(1, at2(f, "upper") + at2(f, "lower"));
	times(f, "press", 1 - 0.8 * teeth);
	times(f, "browOut", 1 - 0.6 * Math.min(1, at2(f, "browDown")));
	for (let s = 0; s < 2; s++) {
		const c = UNIT_AT.cheek + s;
		f[c] = Math.max(f[c]!, 0.5 * f[UNIT_AT.smile + s]! ** 2);
	}
	for (let i = 0; i < JAW; i++) {
		const most = MOSTS[i >> 1]!;
		f[i] = upTo(Math.max(i >= UNIT_AT.aside ? -most : 0, f[i]!), most);
	}
	const cheek = at2(f, "cheek");
	const squint = at2(f, "squint");
	const down = at2(f, "browDown");
	f[LOWER] = Math.max(f[LOWER]!, Math.min(1, 0.3 * squint + 0.15 * cheek));
	f[LID] = f[LID]! + 0.04 * cheek + 0.05 * squint + 0.05 * down;
	return f;
};

// HOW FAST EACH OF IT GOES (ms): on, and off again. His eyes and his brows
// first, his mouth after; a face comes on quicker than it goes.
const PACE = {
	brow: [85, 330],
	eyes: [110, 420],
	mouth: [120, 380],
	jaw: [55, 95],
	// (With words.)
	words: [45, 60],
} as const;
const BROWS = UNIT_AT.squint;
const EYES = UNIT_AT.smile;
// WHAT IS ON IT NOW, going to what is asked of it (`to`): so long since
// (ms) - all of it at once, just come into sight.
export const faceTowards = (
	now: Face,
	to: Face,
	dt: number,
	words: boolean,
) => {
	if (dt < 0 || dt > 500) {
		now.set(to);
		return;
	}
	const part = (
		from: number,
		till: number,
		[on, off]: readonly [number, number],
	) => {
		const a = 1 - Math.exp(-dt / on);
		const b = 1 - Math.exp(-dt / off);
		for (let i = from; i < till; i++) {
			const is = now[i]!;
			const want = to[i]!;
			now[i] = is + (want - is) * (Math.abs(want) > Math.abs(is) ? a : b);
		}
	};
	part(0, BROWS, PACE.brow);
	part(BROWS, EYES, PACE.eyes);
	part(EYES, JAW, words ? PACE.words : PACE.mouth);
	part(JAW, JAW + 1, PACE.jaw);
	part(JAW + 1, FACE_LEN, PACE.eyes);
};
