import type { AnimName } from "./poses.ts";
import { hash01 } from "./stepper.ts";

// WHAT EACH MAN DOES AS A GAME ENDS. Nobody is told to celebrate, or to hang
// his head: every one of them has things he might do, as likely as they are
// for how this one ended, and picks his own - who he is and which game it is
// settle it, the same on every device.
//
// How likely, off film: 75 endings of the 2021-22 season (November to the
// conference finals), each from three or four cameras left running past the
// horn. What is in it:
// - An ordinary win is not celebrated. Three in four winners just walk, and
//   the first men they see to are their own: hands slapped, an arm round a
//   shoulder, the bench on its way out to them. Arms go up in a close one.
// - The man with the ball at the horn (26 of them seen): held on to, or
//   walked with, 7; given to an official, 8; let go to bounce, 7; shot at
//   the nearest basket, 3; thrown up as high as he can, 1.
// - Losing, most walk off with a teammate. Lost on the last shot, hands go
//   to heads and knees, and the man who missed it takes it hardest.
// - Mid-series the two teams hardly speak: nine in ten straight off, each
//   with their own. The series over, everybody sees everybody.

// HOW IT ENDED.
export type Ended = {
	// By how much.
	by: number;
	// Won on the last shot, or lost on it.
	last: boolean;
	// Of the playoffs: with more of the series to come; or that was it.
	series?: "goesOn" | "over";
};
// (One basket in it either way; and a close one.)
const ONE_SHOT = 3;
const CLOSE = 5;

// Something he does: what (nothing: off on his way, as he is), and for how
// long (ms, from and to).
type Does = [AnimName | "goes", number, number];
// How likely each is: a column for each way it can end.
type Table<K extends string> = readonly (readonly [
	Does,
	Readonly<Record<K, number>>,
])[];
const row = <K extends string>(
	does: Does,
	likely: Record<K, number>,
): readonly [Does, Record<K, number>] => [does, likely];

// ---- the winners -----------------------------------------------------------

type Won = "easy" | "close" | "playoffs";
const WON: Table<Won> = [
	row(["goes", 0, 0], { easy: 74, close: 38, playoffs: 52 }),
	// (Getting his breath, hands on his knees; hands on his hips.)
	row(["crouch", 1200, 2600], { easy: 5, close: 8, playoffs: 5 }),
	row(["hips", 1200, 3000], { easy: 7, close: 5, playoffs: 6 }),
	row(["clap", 1000, 1900], { easy: 7, close: 9, playoffs: 10 }),
	// (To the crowd: arms out wide, up over his head, a finger to the sky.)
	row(["armsWide", 1000, 1700], { easy: 2, close: 8, playoffs: 6 }),
	row(["raiseRoof", 1300, 1900], { easy: 1, close: 5, playoffs: 5 }),
	row(["skyPoint", 1000, 1500], { easy: 2, close: 7, playoffs: 4 }),
	row(["fistPump", 900, 1300], { easy: 1, close: 11, playoffs: 6 }),
	row(["roar", 900, 1500], { easy: 0, close: 7, playoffs: 5 }),
	row(["faceWipe", 1000, 1400], { easy: 1, close: 2, playoffs: 1 }),
];

// ---- the losers ------------------------------------------------------------

type Lost = "easy" | "close" | "last" | "out" | "his";
const LOST: Table<Lost> = [
	row(["goes", 0, 0], { easy: 62, close: 34, last: 22, out: 30, his: 0 }),
	row(["hips", 1200, 3200], { easy: 20, close: 24, last: 17, out: 21, his: 8 }),
	row(["crouch", 1400, 3400], {
		easy: 5,
		close: 14,
		last: 21,
		out: 14,
		his: 26,
	}),
	row(["headHands", 1300, 2800], {
		easy: 1,
		close: 9,
		last: 17,
		out: 11,
		his: 40,
	}),
	row(["headHip", 1500, 2500], { easy: 5, close: 8, last: 8, out: 8, his: 4 }),
	row(["faceWipe", 1000, 1500], {
		easy: 7,
		close: 10,
		last: 9,
		out: 9,
		his: 4,
	}),
	// (Down on his haunches, his face in his hands.)
	row(["overcome", 2200, 4200], {
		easy: 0,
		close: 1,
		last: 6,
		out: 7,
		his: 18,
	}),
];

// ---- the man with the ball -------------------------------------------------

export type BallWay =
	// Kept, and walked with, till there is an official to give it to.
	| "keeps"
	// Tossed to the one nearest him, there and then.
	| "gives"
	// Let go to bounce, and off he goes.
	| "drops"
	// At the nearest basket, for the fun of it.
	| "shoots"
	// Up as high as he can throw it.
	| "throws";
// (`mobbed`, and thrown high the more that rides on it: set by eye, too few
// of those on film to count.)
const BALL: readonly (readonly [
	BallWay,
	{ won: number; big: number; mobbed: number; lost: number },
])[] = [
	["keeps", { won: 32, big: 32, mobbed: 0, lost: 24 }],
	["gives", { won: 31, big: 20, mobbed: 0, lost: 42 }],
	["drops", { won: 24, big: 36, mobbed: 62, lost: 27 }],
	["shoots", { won: 10, big: 2, mobbed: 0, lost: 7 }],
	["throws", { won: 3, big: 10, mobbed: 38, lost: 0 }],
];

// ---- whom he sees to -------------------------------------------------------

// Straight off the floor, not a word to the other side: so many of each side,
// by how it ended.
const OFF: Record<
	"easy" | "close" | "goesOn" | "over",
	{ won: number; lost: number }
> = {
	easy: { won: 0.05, lost: 0.17 },
	close: { won: 0.05, lost: 0.26 },
	goesOn: { won: 0.8, lost: 0.88 },
	over: { won: 0, lost: 0.08 },
};

// ---- his pick --------------------------------------------------------------

// (What he picks from it, `u` of the way through all there is of it.)
const pick = <T, K extends string>(
	table: readonly (readonly [T, Readonly<Record<K, number>>])[],
	col: K,
	u: number,
): T => {
	let sum = 0;
	for (const [, w] of table) {
		sum += w[col];
	}
	let at = u * sum;
	for (const [what, w] of table) {
		at -= w[col];
		if (at < 0) {
			return what;
		}
	}
	return table.findLast(([, w]) => w[col] > 0)![0];
};

export type Way = { anim: AnimName; ms: number };
// (Those he can go on at as long as there is reason to: the rest are done and
// over, and he stands there with it.)
export const GOES_ON: ReadonlySet<AnimName> = new Set<AnimName>([
	"hips",
	"crouch",
	"headHands",
	"overcome",
]);
// WHAT IT LOOKS LIKE from outside: a win that shows, a loss that does - the
// hardest taken first (see afterHorn.ts).
export const JOYS: readonly AnimName[] = [
	...new Set(WON.map(([[anim]]) => anim)),
].filter(
	(anim): anim is AnimName =>
		anim !== "goes" &&
		anim !== "crouch" &&
		anim !== "hips" &&
		anim !== "faceWipe",
);
export const BLOWS: readonly AnimName[] = [
	"overcome",
	"headHands",
	"crouch",
	"headHip",
	"faceWipe",
	"hips",
];
// What man `pid` does as it sinks in, before he goes to anybody (nothing: he
// goes). (`his`: it was his to win, and he missed it.)
export const wayFor = (
	pid: number,
	seed: number,
	won: boolean,
	e: Ended,
	his = false,
): Way | undefined => {
	const u = hash01(pid * 29 + 3, seed + 401);
	const close = e.by <= CLOSE;
	const [anim, least, most] = won
		? pick(WON, close ? "close" : e.series ? "playoffs" : "easy", u)
		: pick(
				LOST,
				his
					? "his"
					: e.last || e.by <= ONE_SHOT
						? "last"
						: e.series === "over"
							? "out"
							: close
								? "close"
								: "easy",
				u,
			);
	return anim === "goes"
		? undefined
		: { anim, ms: least + (most - least) * hash01(pid * 31 + 7, seed + 402) };
};

export const ballWayFor = (
	pid: number,
	seed: number,
	won: boolean,
	e: Ended,
	// (All over him in a moment: his hands free for it.)
	mobbed: boolean,
): BallWay =>
	pick(
		BALL,
		!won
			? "lost"
			: mobbed
				? "mobbed"
				: e.series || e.by <= CLOSE
					? "big"
					: "won",
		hash01(pid * 37 + 11, seed + 403),
	);

// How many he sees to: of his own - they come first - and of the other side.
export const seesTo = (
	pid: number,
	seed: number,
	won: boolean,
	e: Ended,
	// (On the floor at the end of it.)
	played: boolean,
): { own: number; theirs: number } => {
	const u = (k: number) => hash01(pid * 41 + k, seed + 404);
	const off =
		OFF[e.series ?? (e.by <= CLOSE ? "close" : "easy")][won ? "won" : "lost"];
	const more = e.series === "over" ? 1 : 0;
	return {
		own: won
			? 1 + (u(1) < (played ? 0.6 : 0.25) ? 1 : 0)
			: u(1) < (played ? 0.65 : 0.35)
				? 1
				: 0,
		theirs: u(2) < off ? 0 : (played ? 2 : 1) + (u(3) < 0.55 ? 1 : 0) + more,
	};
};
