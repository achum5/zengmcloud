// THE JUMPERS. Every man has a jump shot of his own, the same every game, out of what
// real men's have in common and how they differ (see shotForm.ts): how he goes down
// into his legs, brings the ball up, sets it, lets it go, hangs, holds his
// follow-through and comes down. They were put together by hand out of numbers, a base
// under a release: his legs straight first and then his arms thrown up, dead square to
// the hoop, every one of them.
//
// Which a man has comes out of what he is (see jumperFor): a tall man's goes up higher
// over him, a poor shooter's is one of the rougher ones. A man's own pick, when he has
// one (`own`), goes ahead of all that - the place a per-player chooser plugs in.
//
// Plain arithmetic only, so the keys are the same to the bit on every device (the
// ball leaves his fingers where releaseAt says, while the game is staged).

import type { ArmWay, FilmedArms, Pose } from "./poses.ts";
import {
	dipOf,
	type FormAt,
	formHas,
	formOf,
	MEN,
	MEN_CLEAN,
} from "./shotForm.ts";
import type { ManId } from "./shotForm.data.ts";
import {
	broughtOver,
	OVER_FEET,
	type Stood,
	weightAhead,
} from "./moves/overFeet.ts";

export type JumperTiming = { off: number; land: number; release: number };

// (The clean ones, and the rougher ones: flatter, let down sooner, off to a side.)
export type FormId = ManId;
export const FORM_IDS: readonly FormId[] = Array.from(
	{ length: MEN },
	(_, i) => i as FormId,
);
export const CLEAN = FORM_IDS.slice(0, MEN_CLEAN);
export const ROUGH = FORM_IDS.slice(MEN_CLEAN);
export const isRough = ({ form }: JumperStyle): boolean => form >= MEN_CLEAN;
// (Going back from his man as he goes up: a fadeaway - off both feet, or up off the
// one, his other knee up in front of him.)
export const BACKS = ["back", "one"] as const;
export type JumperStyle = { form: FormId; back?: (typeof BACKS)[number] };
// (And at the line, a free throw: the same man's.)
export type LineAnim = `jumper_line${FormId}`;
export type HeldAnim = `follow${FormId}`;
export type JumperAnim =
	| `jumper_${FormId}`
	| `jumper_${FormId}_${(typeof BACKS)[number]}`
	| LineAnim;
export const jumperAnim = (s: JumperStyle): JumperAnim =>
	s.back ? `jumper_${s.form}_${s.back}` : `jumper_${s.form}`;
export const lineAnim = (form: FormId): LineAnim => `jumper_line${form}`;
export const heldAnim = (form: FormId): HeldAnim => `follow${form}`;
export const isJumperAnim = (anim: string): anim is JumperAnim =>
	anim.startsWith("jumper_");
// (Out of its name, whichever way he leans on it.)
const NAMED = /^jumper_(line)?(\d+)/;
const moveIn = (anim: string): { line: boolean; form: FormId } => {
	const [, line, id] = NAMED.exec(anim)!;
	return { line: line !== undefined, form: Number(id) as FormId };
};
// (Held there after it: the same man's.)
export const heldOf = (anim: JumperAnim): HeldAnim =>
	heldAnim(moveIn(anim).form);

// WHEN: a shot takes about a second (LASTS), from as he starts down into his legs till
// he is settled after it (his stroke - see the director - makes it a little quicker or
// slower), and it is gone so far through it: his legs as they are leaving the floor .14
// of a second before that, and as they are down on it .3 after (when he really is off
// it is the jump's: see jumpShot.ts).
const LASTS = 1;
const JUMP: JumperTiming = { off: 0.33, land: 0.77, release: 0.47 };
export const jumperTiming = (_: JumperStyle): JumperTiming => JUMP;
// (At the line his feet stay on the floor: gone when the director lets it go - see
// JUMPER in poses.ts.)
const LINE: JumperTiming = { off: 0.3, land: 0.87, release: 0.55 };
export const jumperTimingOf = (anim: JumperAnim): JumperTiming =>
	moveIn(anim).line ? LINE : JUMP;

// HIS HANDS AND HIS FEET, that no film here tells well enough. His wrists cocked back
// under the ball as he brings it up, snapped through as he lets it go - all the way, as
// far as a wrist folds, in under a tenth of a second - and left hanging there, his
// fingers at the floor, till his arm comes down (see moves/follow.ts). His other hand
// is off it just before (seconds from letting it go; bend back over 0, degrees).
type Hands = Pick<Pose, "wrN" | "wrF" | "free">;
const HANDS: readonly (readonly [number, Hands])[] = [
	[-0.42, { wrN: 18, wrF: 0, free: 0 }],
	[-0.23, { wrN: 50, wrF: 15, free: 0 }],
	[-0.08, { wrN: 62, wrF: 20, free: 0 }],
	[-0.045, { wrN: 60, wrF: 20, free: 0.35 }],
	[0, { wrN: 38, wrF: 15, free: 1 }],
	[0.03, { wrN: -16, wrF: 8, free: 1 }],
	[0.06, { wrN: -62, wrF: 4, free: 1 }],
	[0.1, { wrN: -82, wrF: 0, free: 1 }],
	[0.6, { wrN: -78, wrF: 0, free: 1 }],
];
// His heels up off the floor as he goes up off his toes, his feet hanging, and flat
// again once he is down on them (so far through the act: from leaving the floor, and
// from landing on it).
const FEET_UP: readonly (readonly [number, number])[] = [
	[-0.17, 0.05],
	[-0.08, 0.35],
	[0, 1],
	[0.08, 0.8],
	[0.18, 0.62],
];
const FEET_DOWN: readonly (readonly [number, number])[] = [
	[-0.05, 0.62],
	[0.02, 0.35],
	[0.1, 0.05],
];
const along = <T>(
	at: readonly (readonly [number, T])[],
	x: number,
): readonly [T, T, number] => {
	let i = 1;
	while (i < at.length - 1 && x > at[i]![0]) {
		i++;
	}
	const [t0, a] = at[i - 1]!;
	const [t1, b] = at[i]!;
	return [a, b, Math.max(0, Math.min(1, (x - t0) / (t1 - t0)))];
};
const handsAt = (by: number): Hands => {
	const [a, b, w] = along(HANDS, by);
	const mix = (k: keyof Hands) => a[k] + (b[k] - a[k]) * w;
	return { wrN: mix("wrN"), wrF: mix("wrF"), free: mix("free") };
};
const on = (at: readonly (readonly [number, number])[], x: number): number => {
	const [a, b, w] = along(at, x);
	return a + (b - a) * w;
};
const feetAt = (u: number, T: JumperTiming): number =>
	u < (T.off + T.land) / 2 ? on(FEET_UP, u - T.off) : on(FEET_DOWN, u - T.land);
// (At the line he comes up on his toes, no more.)
const LINE_TOES = 0.3;

// GOING BACK FROM HIS MAN he shoots the shot he always does: going back is what is
// different, and how his weight goes with it (see moves/goingWay.ts) - as going to a
// side, or on toward the hoop, is. (Only up off the one leg is the knee on his shooting
// side driven up, degrees.)
const ONE_KNEE = [38, 48] as const;

// WHAT HE LOOKS LIKE at each moment of it. (`arms`: which way his arms point, as the
// angles they have - see armsTold in poses.ts.)
export type ArmsTold = (n: ArmWay, f: ArmWay, was?: FilmedArms) => FilmedArms;
const PLAIN = [
	"lean",
	"twist",
	"tilt",
	"hipN",
	"kneeN",
	"hipF",
	"kneeF",
	"wideN",
	"wideF",
	"spinN",
	"spinF",
	"hipTilt",
	"sideBend",
	"neckOn",
	"neckBy",
] as const satisfies readonly (keyof Pose)[];
export type ShotKey = Pick<
	Pose,
	(typeof PLAIN)[number] | "toeN" | "toeF" | keyof Hands
> &
	FilmedArms;
const PLAIN_AT = PLAIN.map(formHas);
const ARMS_AT = ["upN", "foN", "upF", "foF"].map((k) => formHas(`${k}f`));
const TURN_AT = formHas("turn");
const keyOf = (
	v: Float64Array,
	by: number,
	toe: number,
	arms: ArmsTold,
	was: ShotKey | undefined,
): ShotKey => {
	const way = (i: number) => {
		const k = ARMS_AT[i]!;
		return { f: v[k]!, s: v[k + 1]!, u: v[k + 2]! };
	};
	const plain = {} as Pick<Pose, (typeof PLAIN)[number]>;
	for (const [i, k] of PLAIN.entries()) {
		plain[k] = v[PLAIN_AT[i]!]!;
	}
	return {
		...plain,
		...arms({ up: way(0), fore: way(1) }, { up: way(2), fore: way(3) }, was),
		...handsAt(by),
		toeN: toe,
		toeF: toe,
	};
};

// (From a little before the bottom of his dip, `T.release` of the act before the ball
// is gone - a man slow about it quicker than he would be down there, never as he goes
// up with it: the last of it, so many seconds, is on his own time.)
const BEFORE_DIP = 0.09;
const LINE_BEFORE = 0.17;
const OWN_TIME = 0.27;
type Keyed = { u: number; at: FormAt };
const keyedForm = (
	{ form, line }: { form: FormId; line: boolean },
	T: JumperTiming,
): Keyed[] => {
	const most = (line ? LINE_BEFORE : BEFORE_DIP) - dipOf(form, line);
	const quick = Math.min(1, (T.release * LASTS - OWN_TIME) / (most - OWN_TIME));
	const all = formOf(form, line).map((at) => ({
		u: T.release + (at.t + Math.min(0, at.t + OWN_TIME) * (quick - 1)) / LASTS,
		at,
	}));
	// (One at the very start of it, and one at the very end.)
	const cut = (u: number): Keyed => {
		let i = 1;
		while (i < all.length - 1 && u > all[i]!.u) {
			i++;
		}
		const [a, b] = [all[i - 1]!, all[i]!];
		const w = Math.max(0, Math.min(1, (u - a.u) / (b.u - a.u)));
		return {
			u,
			at: {
				t: a.at.t + (b.at.t - a.at.t) * w,
				v: a.at.v.map((x, d) => x + (b.at.v[d]! - x) * w),
			},
		};
	};
	return [cut(0), ...all.filter(({ u }) => u > 0.01 && u < 0.99), cut(1)];
};
// HIS WEIGHT OVER HIS FEET, as long as they are on the floor: going up off them, and
// down on them again (see moves/overFeet.ts). A camera a hundred feet off can't tell a
// foot of his from half a foot further on, and so everybody came down with his feet out
// in front of him, going over backward. What it takes, his chest's share of it: little
// as he pushes off, more as he comes down and gives in his hips. (Only what it takes to
// have it over them: further on he may well be, on his way somewhere.) In the air it
// goes from the one to the other, his chest on over and his legs back at once: nothing
// there turns the one without the other.
const PUSHING = 0.25;
const LANDING = 0.45;
// (And no more of it than so far, degrees.)
const CHEST_MOST = 7;
type Over = { lean: number; hips: number };
const overFeet = (at: FormAt, chest: number): Over => {
	const v = (k: string) => at.v[formHas(k)]!;
	const him: Stood = {
		lean: v("lean"),
		legs: [
			[v("hipN"), v("kneeN")],
			[v("hipF"), v("kneeF")],
		],
		arms: [
			[v("upNf"), v("foNf")],
			[v("upFf"), v("foFf")],
		],
	};
	const on = Math.max(0, OVER_FEET - weightAhead(him));
	const all = broughtOver(him, on, 1).lean;
	return broughtOver(him, on, Math.min(chest, CHEST_MOST / Math.max(all, 1)));
};
const weighted = (all: readonly Keyed[], T: JumperTiming): Over[] => {
	const own = all.map(({ u, at }) =>
		overFeet(at, u < (T.off + T.land) / 2 ? PUSHING : LANDING),
	);
	const up = own[Math.max(0, all.findIndex(({ u }) => u > T.off) - 1)]!;
	const down = own[all.findIndex(({ u }) => u >= T.land)]!;
	return own.map((o, i) => {
		const { u } = all[i]!;
		if (u <= T.off || u >= T.land) {
			return o;
		}
		const x = (u - T.off) / (T.land - T.off);
		const w = x * x * (3 - 2 * x);
		return {
			lean: up.lean + (down.lean - up.lean) * w,
			hips: up.hips + (down.hips - up.hips) * w,
		};
	});
};
export const jumperKeys = (
	{ form, back }: JumperStyle,
	arms: ArmsTold,
	T = JUMP,
): [number, ShotKey][] => {
	let was: ShotKey | undefined;
	const all = keyedForm({ form, line: false }, T);
	const over = weighted(all, T);
	return all.map(({ u, at }, i) => {
		const k = keyOf(at.v, at.t, feetAt(u, T), arms, was);
		was = { ...k };
		k.lean += over[i]!.lean;
		k.hipN += over[i]!.hips;
		k.hipF += over[i]!.hips;
		if (back !== "one") {
			return [u, k];
		}
		const x = Math.max(
			0,
			Math.min(1, (u - T.off + 0.08) / 0.16, (T.land + 0.06 - u) / 0.2),
		);
		const w = x * x * (3 - 2 * x);
		return [
			u,
			{
				...k,
				hipN: k.hipN + ONE_KNEE[0] * w,
				kneeN: k.kneeN + ONE_KNEE[1] * w,
			},
		];
	});
};
export const lineKeys = (form: FormId, arms: ArmsTold): [number, ShotKey][] => {
	let was: ShotKey | undefined;
	return keyedForm({ form, line: true }, LINE).map(({ u, at }) => {
		const up = on(
			[
				[-0.2, 0],
				[0, LINE_TOES],
				[0.3, LINE_TOES],
				[0.5, 0],
			],
			u - LINE.release,
		);
		was = keyOf(at.v, at.t, up, arms, was);
		return [u, was];
	});
};
// (His follow-through there, held till the ball gets to the rim.)
export const lineHeld = (form: FormId, arms: ArmsTold): ShotKey =>
	keyOf(formOf(form, true).at(-1)!.v, 0.36, 0, arms, undefined);

// HOW FAR ROUND HE STANDS TO THE HOOP: nobody shoots square to it. His shooting side
// is nearer it, a third of the way round on film (20 to 50 degrees) - less at the line -
// so far round to his left, degrees, that far through his shot (a left-hander's the
// other way).
const TURNS = new Map<string, readonly (readonly [number, number])[]>();
export const shotTurn = (anim: JumperAnim, u: number): number => {
	let turns = TURNS.get(anim);
	if (!turns) {
		const move = moveIn(anim);
		turns = keyedForm(move, move.line ? LINE : JUMP).map(({ u, at }) => [
			u,
			at.v[TURN_AT]!,
		]);
		TURNS.set(anim, turns);
	}
	return on(turns, u);
};

// WHICH IS HIS. What the game knows of him, each 0 (next to none) to 1 (as
// good as they come) - see ratings.ts levelOf; nothing known, any clean one.
// `draw` is a number from 0 to 1 that is his own (his pid's), the same
// every game, to tell apart men otherwise alike.
export type ShooterTraits = {
	// How good a shooter: his jumper (fg, tp, ft).
	touch?: number;
	// How tall.
	tall?: number;
};
// Under this his is one of the rougher ones.
export const ROUGH_UNDER = 0.3;
// (How much taller men go to the ones that let it go higher: a man 1 tall three times
// as often to the highest as to the lowest.)
const HIGHER = 1;
const heights = () => {
	const k = formHas("upNu");
	const up = CLEAN.map((f) => formOf(f).find(({ t }) => t >= 0)!.v[k]!);
	const lo = Math.min(...up);
	const hi = Math.max(...up);
	return up.map((x) => (x - lo) / (hi - lo));
};
let HEIGHTS: number[] | undefined;
export const jumperFor = (
	t: ShooterTraits,
	draw: number,
	own?: JumperStyle,
): JumperStyle => {
	if (own) {
		return own;
	}
	if ((t.touch ?? 1) < ROUGH_UNDER) {
		return { form: ROUGH[Math.floor(draw * ROUGH.length)]! };
	}
	HEIGHTS ??= heights();
	const tall = 2 * (t.tall ?? 0.5) - 1;
	return {
		form: pick(
			CLEAN.map((f, i) => [f, 1 + HIGHER * tall * (HEIGHTS![i]! - 0.5)]),
			draw,
		),
	};
};
const pick = <T>(odds: [T, number][], r: number): T => {
	const total = odds.reduce((a, [, w]) => a + w, 0);
	let x = r * total;
	for (const [k, w] of odds) {
		x -= w;
		if (x <= 0) {
			return k;
		}
	}
	return odds.at(-1)![0];
};
