import type { Side } from "./geometry.ts";

// THE TROPHY PRESENTED, as the game is staged: who is up there, and when each
// part of it comes (see titleStage.ts, which has the rest of it).
export type TitleStage = {
	t0: number;
	// Told through by then: held on the last of it from there on.
	t1: number;
	side: Side;
	// The man who won it for them; the rest of them.
	star: number;
	men: number[];
	// A college title (its own way: its colors on the wall behind them).
	college?: true;
};

// The seasons it has been done on the floor.
export const ON_FLOOR_SINCE = 1997;

// WHEN (ms from the cut to it).
export const TITLE_AT = {
	pick: 4400,
	turn: 6200,
	give: 6900,
	coachLift: 9000,
	coachDown: 12_300,
	pass: 13_600,
	crowd: 14_700,
	starLift: 16_100,
	end: 27_000,
} as const;
