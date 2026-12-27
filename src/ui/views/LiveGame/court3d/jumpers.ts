// THE JUMPER LIBRARY. Every man's jump shot is one real man's, off film, all of it:
// how he goes down into his legs, brings the ball up, sets it, lets it go, hangs,
// holds his follow-through and comes down (see filmed.ts). They were put together by
// hand out of numbers, a base under a release, and no two halves of them ever made
// one man shooting.
//
// Which a man has is his own, the same every game, out of what he is (see jumperFor):
// a tall man's goes up higher over him, a poor shooter's is one of the rougher ones.
// A man's own pick, when he has one (`own`), goes ahead of all that - the place a
// per-player chooser plugs in.
//
// Plain arithmetic only, so the keys are the same to the bit on every device (the
// ball leaves his fingers where releaseAt says, while the game is staged).

import {
	type ArmsBetween,
	FILMED_HZ,
	filmedAt,
	filmedKeys,
	type FilmedPose,
	filmedTurn,
	type FilmedWhen,
	frameAt,
} from "./filmed.ts";
import { FILMED_SHOTS } from "./shots.data.ts";

export type JumperTiming = { off: number; land: number; release: number };

type ShotName = keyof typeof FILMED_SHOTS;
type FormOf<T> = T extends `shot${infer N extends number}` ? N : never;
type LineOf<T> = T extends `free${infer N extends number}` ? N : never;
export type FormId = FormOf<ShotName>;
// (The clean ones, and the rougher ones: an arm let down soon, the ball a little
// round the side of his head, up off one foot more than the other.)
export const CLEAN = [
	0, 5, 10, 15, 18, 19, 21, 22, 26, 30, 31, 32, 33,
] as const satisfies readonly FormId[];
export const ROUGH = [14, 16, 17, 29] as const satisfies readonly FormId[];
export const isRough = ({ form }: JumperStyle): boolean =>
	(ROUGH as readonly FormId[]).includes(form);
export const FORM_IDS: readonly FormId[] = [...CLEAN, ...ROUGH];
// (Going back from his man as he goes up: a fadeaway - off both feet, or up off the
// one, his other knee up in front of him.)
export const BACKS = ["back", "one"] as const;
export type JumperStyle = { form: FormId; back?: (typeof BACKS)[number] };
// (And at the line, a free throw: each man one real man's.)
type LineId = LineOf<ShotName>;
export const LINE_IDS = [
	0, 2, 4, 5, 6, 7, 10, 11, 12,
] as const satisfies readonly LineId[];
export type LineAnim = `jumper_line${LineId}`;
export type JumperAnim =
	| `jumper_${FormId}`
	| `jumper_${FormId}_${(typeof BACKS)[number]}`
	| LineAnim;
export const jumperAnim = (s: JumperStyle): JumperAnim =>
	s.back ? `jumper_${s.form}_${s.back}` : `jumper_${s.form}`;
export const isJumperAnim = (anim: string): anim is JumperAnim =>
	anim.startsWith("jumper_");
// (Out of its name, whichever way he leans on it.)
const NAMED = /^jumper_(line)?(\d+)/;
const moveIn = (anim: string): { line: boolean; id: number } => {
	const [, line, id] = NAMED.exec(anim)!;
	return { line: line !== undefined, id: Number(id) };
};

// WHEN: a shot takes about a second, from as he starts down into his legs till he is
// settled after it (his stroke - see the director - makes it a little quicker or
// slower), and it is gone so far through it.
const RELEASE = 0.47;
const LASTS = 1;
const FRAMES = FILMED_HZ * LASTS;
// (Off the floor so many frames before that, and down so many after: his own, as far
// as film can tell to a frame and as NBA men are up as they let it go - near the top
// of it, see jumpShot.ts.)
const RISES = [2.4, 3.4] as const;
const COMES_DOWN = [4, 5] as const;
// (From as he starts down into his legs, at the most and at the least so many frames
// before it is gone - no quicker than half as fast again as he did it.)
const INTO_DIP = 2.5;
const STARTS = [8.6, 7.05] as const;
const clamp = (x: number, [a, b]: readonly [number, number]) =>
	Math.max(a, Math.min(b, x));
const shotOf = (form: FormId) => FILMED_SHOTS[`shot${form}`];

export const jumperTiming = ({ form }: JumperStyle): JumperTiming => {
	const { off, go, land } = shotOf(form).at;
	return {
		off: RELEASE - clamp(go - off, RISES) / FRAMES,
		land: RELEASE + clamp(land - go, COMES_DOWN) / FRAMES,
		release: RELEASE,
	};
};
// (At the line his feet stay on the floor: gone when the director lets it go - see
// JUMPER in poses.ts.)
const LINE: JumperTiming = { off: 0.3, land: 0.87, release: 0.55 };
export const jumperTimingOf = (anim: JumperAnim): JumperTiming => {
	const { line, id } = moveIn(anim);
	return line ? LINE : jumperTiming({ form: id as FormId });
};
// (At his own pace, the ball gone when it is.)
const whenOf = (
	at: { off: number; go: number; dip: number },
	T: JumperTiming,
): FilmedWhen => [
	[
		0,
		Math.max(
			0,
			at.go - STARTS[0],
			Math.min(at.go - STARTS[1], at.dip - INTO_DIP),
		),
	],
	// (Half way from there to where film has his feet leave it, the two not the
	// same: up off a leg not yet straight, or his arms slow for him, neither much.)
	[T.off, (at.go - (T.release - T.off) * FRAMES + at.off) / 2],
	[T.release, at.go],
	[1, at.go + (1 - T.release) * FRAMES],
];

// HIS WRISTS, that no film here tells well enough: cocked back under the ball as he
// brings it up, snapped through as he lets it go, and left hanging - and his other
// hand off it just before (so far from letting it go; bend back over 0, degrees).
type Hands = { wrN: number; wrF: number; free: number };
const HANDS: readonly (readonly [number, Hands])[] = [
	[-0.45, { wrN: 18, wrF: 0, free: 0 }],
	[-0.22, { wrN: 50, wrF: 15, free: 0 }],
	[-0.08, { wrN: 62, wrF: 20, free: 0 }],
	[-0.045, { wrN: 58, wrF: 20, free: 0.35 }],
	[0, { wrN: 28, wrF: 15, free: 1 }],
	[0.05, { wrN: -34, wrF: 5, free: 1 }],
	[0.11, { wrN: -64, wrF: 0, free: 1 }],
	[0.36, { wrN: -56, wrF: 0, free: 1 }],
	[0.53, { wrN: -30, wrF: 0, free: 1 }],
];
const handsAt = (by: number): Hands => {
	let i = 1;
	while (i < HANDS.length - 1 && by > HANDS[i]![0]) {
		i++;
	}
	const [t0, a] = HANDS[i - 1]!;
	const [t1, b] = HANDS[i]!;
	const w = Math.max(0, Math.min(1, (by - t0) / (t1 - t0)));
	return {
		wrN: a.wrN + (b.wrN - a.wrN) * w,
		wrF: a.wrF + (b.wrF - a.wrF) * w,
		free: a.free + (b.free - a.free) * w,
	};
};
// GOING BACK FROM HIS MAN: his chest back over his hips as he goes up, his legs left
// out in front of him, and under him again as he comes down (degrees - and on the
// one-legged one the knee on his shooting side driven up).
const BACK_CHEST = 10;
const BACK_LEGS = 13;
const ONE_KNEE = [38, 48] as const;

export type ShotKey = FilmedPose & Hands;
// (The keys, his hands with them: at the film's frames and wherever his hands' are.)
const shotKeys = (
	move: (typeof FILMED_SHOTS)[ShotName],
	when: FilmedWhen,
	release: number,
	between: ArmsBetween,
): [number, ShotKey][] =>
	filmedKeys(
		move,
		when,
		between,
		HANDS.map(([by]) => release + by),
	).map(([u, k]) => [u, { ...k, ...handsAt(u - release) }]);
export const jumperKeys = (
	{ form, back }: JumperStyle,
	between: ArmsBetween,
	T = jumperTiming({ form }),
): [number, ShotKey][] => {
	const move = shotOf(form);
	const keys = shotKeys(move, whenOf(move.at, T), T.release, between);
	if (!back) {
		return keys;
	}
	return keys.map(([u, k]) => {
		const x = Math.max(
			0,
			Math.min(1, (u - T.off + 0.08) / 0.16, (T.land + 0.06 - u) / 0.2),
		);
		const w = x * x * (3 - 2 * x);
		const knee = back === "one" ? w : 0;
		return [
			u,
			{
				...k,
				lean: k.lean - BACK_CHEST * w,
				hipN: k.hipN + BACK_LEGS * w + ONE_KNEE[0] * knee,
				hipF: k.hipF + BACK_LEGS * w,
				kneeN: k.kneeN + ONE_KNEE[1] * knee,
			},
		];
	});
};

// (At the line, from a little further back: down into his legs slower.)
const LINE_FROM = 9.5;
const lineWhen = (go: number): FilmedWhen => [
	[0, go - LINE_FROM],
	[LINE.release, go],
	[1, go + (1 - LINE.release) * FRAMES],
];
export const lineKeys = (
	id: LineId,
	between: ArmsBetween,
): [number, ShotKey][] => {
	const move = FILMED_SHOTS[`free${id}`];
	return shotKeys(move, lineWhen(move.at.go), LINE.release, between);
};
// (His follow-through there, held till the ball gets to the rim: as he had it so
// long after letting it go, ms.)
const HELD_AFTER = 700;
export const lineHeld = (id: LineId): ShotKey => {
	const move = FILMED_SHOTS[`free${id}`];
	return {
		...filmedAt(move, move.at.go + (HELD_AFTER / 1000) * FILMED_HZ),
		...handsAt(0.36),
	};
};

// HOW FAR ROUND HE STANDS TO THE HOOP: nobody shoots square to it. His shooting side
// is nearer it, 27 degrees round on film (17 to 45) - 20 at the line - so far round
// to his left, degrees, that far through his shot (a left-hander's the other way).
const TURNS = new Map<string, (u: number) => number>();
export const shotTurn = (anim: JumperAnim, u: number): number => {
	let turn = TURNS.get(anim);
	if (!turn) {
		const { line, id } = moveIn(anim);
		if (line) {
			const move = FILMED_SHOTS[`free${id as LineId}`];
			const when = lineWhen(move.at.go);
			turn = (x) => filmedTurn(move, frameAt(when, x));
		} else {
			const move = shotOf(id as FormId);
			const when = whenOf(move.at, jumperTiming({ form: id as FormId }));
			turn = (x) => filmedTurn(move, frameAt(when, x));
		}
		TURNS.set(anim, turn);
	}
	return turn(u);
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
// (How much taller men go to the ones that let it go higher, degrees of the arm: a
// man 1 tall twice as often to the highest as to the lowest.)
const HIGHER = 1;
const heights = () => {
	const up = CLEAN.map((f) => {
		const move = shotOf(f);
		return filmedAt(move, move.at.go).shN;
	});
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
