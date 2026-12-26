import type { CourtPlayer, RawEvent, StageInput } from "./director.ts";

// A BUILDER'S REHEARSAL. A builder just started works at half the pace of
// one well into its job: none of its code compiled yet, and more than half
// of its first piece's time gone on the browser compiling it (measured
// 2026-12-22, one core: a game's first piece 16 s in a fresh builder, 8 s
// in one that had staged it before; Alex's iPhone, 12-21: 40-50 ms a line
// in a fresh builder's first piece, 11-19 after). And a game to be watched
// is known of before it is there to stage: its page comes up as it is
// asked for, and is empty till it is simmed (see stageCourt.ts gameComing).
// So the builders are started then, and go through the first minutes of a
// game of their own meanwhile - this one, a sim's opening quarter, nobody's
// teams - a few lines at a time, each just as a game's piece is staged, and
// thrown away. The game asked for, they drop it where they are and begin:
// what of the code they have been through is compiled.
//
// Nothing of it goes into any game: a piece staged after it is the very
// same piece (see rehearsal.test.ts).

// The lines, as the sim gives them.
const LINES: RawEvent[] = [
	{ type: "init" },
	{ type: "jumpBall", t: 1, pid: 4, pid2: 2, clock: 720, shotClock: 24 },
	{ t: 1, pid: 7, clock: 711, type: "fgaMidRange", shotClock: 15 },
	{
		t: 1,
		pid: 7,
		clock: 709.8,
		type: "fgMidRange",
		pidAst: 8,
		shotClock: 13.8,
		period: 1,
	},
	{ t: 0, pid: 0, clock: 692.4, type: "fgaLowPost", shotClock: 10.7 },
	{ t: 0, pid: 0, clock: 691.5, type: "fgLowPost", shotClock: 9.8, period: 1 },
	{ t: 1, pid: 3, clock: 680, type: "fgaAtRim", shotClock: 15 },
	{ type: "missAtRim", t: 1, pid: 3, clock: 679.6, shotClock: 14.6 },
	{ type: "drb", t: 0, pid: 6, clock: 679.2, shotClock: 14.2 },
	{ t: 0, pid: 0, clock: 666, type: "fgaLowPost", shotClock: 10.8 },
	{ t: 1, pid: 8, clock: 666, type: "pfFG", pidShooting: 0, shotClock: 10.8 },
	{ type: "ft", t: 0, pid: 0, clock: 666, shotClock: 10.8, period: 1 },
	{ type: "ft", t: 0, pid: 0, clock: 666, shotClock: 10.8, period: 1 },
	{
		t: 1,
		pid: 7,
		clock: 656.4,
		type: "fgaTp",
		desperation: false,
		shotClock: 14.4,
	},
	{ t: 1, pid: 7, clock: 654.7, type: "tp", shotClock: 12.7, period: 1 },
	{ t: 0, pid: 9, clock: 636.2, type: "fgaAtRim", shotClock: 8.2 },
	{
		t: 0,
		pid: 9,
		clock: 636.2,
		pidFoul: 5,
		type: "fgAtRimAndOne",
		pidDefense: 5,
		pidAst: 0,
		shotClock: 8.2,
		period: 1,
	},
	{ type: "ft", t: 0, pid: 9, clock: 636.2, shotClock: 8.2, period: 1 },
	{ t: 1, pid: 8, clock: 622.6, type: "fgaAtRim", shotClock: 10.4 },
	{ type: "missAtRim", t: 1, pid: 8, clock: 622.2, shotClock: 10 },
	{ type: "drb", t: 0, pid: 1, clock: 622, shotClock: 9.8 },
	{
		t: 0,
		pid: 6,
		clock: 610.2,
		type: "fgaTp",
		desperation: false,
		shotClock: 12.2,
	},
	{ t: 0, pid: 6, clock: 608.8, type: "tp", shotClock: 10.9, period: 1 },
	{ t: 0, pid: 2, clock: 595.9, type: "pfNonShooting", shotClock: 13.4 },
	{ t: 1, pid: 8, clock: 588.2, type: "fgaMidRange", shotClock: 16.3 },
	{ type: "missMidRange", t: 1, pid: 8, clock: 587.1, shotClock: 15.2 },
	{ type: "drb", t: 0, pid: 9, clock: 586.6, shotClock: 14.7 },
	{ t: 0, pid: 0, clock: 573.9, type: "fgaAtRim", shotClock: 11.3 },
	{
		t: 0,
		pid: 0,
		clock: 573.5,
		type: "fgAtRim",
		pidDefense: 7,
		shotClock: 10.9,
		period: 1,
	},
	{ t: 1, pid: 7, clock: 559.3, type: "fgaLowPost", shotClock: 14.7 },
	{ t: 0, pid: 1, clock: 559.2, type: "pfFG", pidShooting: 7, shotClock: 14.6 },
	{ type: "ft", t: 1, pid: 7, clock: 559.2, shotClock: 14.6, period: 1 },
	{ type: "ft", t: 1, pid: 7, clock: 559.2, shotClock: 14.6, period: 1 },
	{ t: 0, pid: 6, clock: 543, type: "fgaLowPost", shotClock: 7.8 },
	{ t: 0, pid: 6, clock: 541.9, type: "fgLowPost", shotClock: 6.7, period: 1 },
	{ t: 1, pid: 7, clock: 528.7, type: "fgaMidRange", shotClock: 11.8 },
	{ type: "missMidRange", t: 1, pid: 7, clock: 527.8, shotClock: 10.9 },
	{ type: "drb", t: 0, pid: 2, clock: 527.3, shotClock: 10.4 },
];
// Where each piece of it ends (the line after its last): a trip or two up
// the floor each, no more - a game asked for part way through one waits for
// the end of it.
const ENDS = [4, 6, 9, 13, 15, 18, 21, 24, 27, 29, 33, 35, 38];

// The men: which team, his spot, his skills, his ratings (as KEYS has them).
const KEYS = [
	"ovr",
	"hgt",
	"stre",
	"spd",
	"jmp",
	"endu",
	"ins",
	"dnk",
	"ft",
	"fg",
	"tp",
	"oiq",
	"diq",
	"drb",
	"pss",
	"reb",
] as const;
const MEN: [team: 0 | 1, pos: string, skills: string, ratings: number[]][] = [
	[
		1,
		"F",
		"",
		[58, 54, 52, 54, 59, 43, 42, 44, 52, 41, 55, 55, 52, 61, 45, 51],
	],
	[
		1,
		"GF",
		"3",
		[56, 44, 47, 52, 54, 36, 52, 51, 53, 53, 60, 63, 46, 55, 55, 52],
	],
	[
		1,
		"PF",
		"",
		[52, 63, 48, 70, 68, 33, 30, 52, 48, 49, 48, 33, 37, 49, 39, 45],
	],
	[
		0,
		"GF",
		"",
		[38, 50, 34, 62, 60, 29, 18, 19, 25, 29, 28, 33, 31, 60, 62, 40],
	],
	[
		0,
		"C",
		"",
		[43, 78, 51, 46, 47, 39, 46, 58, 21, 23, 19, 31, 36, 38, 38, 57],
	],
	[
		0,
		"F",
		"",
		[34, 57, 38, 59, 59, 23, 21, 40, 44, 48, 40, 28, 19, 42, 36, 32],
	],
	[
		1,
		"SF",
		"3 A B Di Dp Po V",
		[73, 54, 79, 78, 81, 58, 54, 79, 69, 75, 68, 55, 61, 63, 54, 54],
	],
	[
		0,
		"SF",
		"3 A B Di Dp Po V",
		[73, 50, 72, 76, 66, 67, 60, 69, 74, 70, 70, 57, 70, 66, 60, 52],
	],
	[
		0,
		"GF",
		"3",
		[68, 41, 73, 63, 58, 52, 45, 78, 69, 64, 76, 73, 69, 49, 43, 44],
	],
	[
		1,
		"G",
		"B",
		[58, 30, 55, 72, 80, 52, 51, 38, 56, 54, 58, 56, 40, 65, 57, 43],
	],
	[
		0,
		"F",
		"",
		[58, 54, 44, 49, 58, 47, 40, 35, 42, 52, 51, 59, 56, 60, 51, 50],
	],
	[
		1,
		"SF",
		"",
		[61, 53, 56, 67, 65, 38, 44, 65, 47, 56, 56, 56, 47, 61, 54, 50],
	],
	[
		0,
		"SF",
		"A Dp",
		[56, 50, 54, 81, 76, 55, 41, 52, 48, 43, 51, 47, 34, 46, 36, 44],
	],
	[
		1,
		"FC",
		"Di Po R V",
		[63, 65, 57, 42, 31, 52, 81, 63, 48, 52, 38, 63, 70, 55, 53, 75],
	],
	[
		1,
		"SF",
		"3",
		[57, 53, 53, 49, 55, 60, 51, 70, 65, 69, 69, 42, 46, 50, 45, 47],
	],
	[
		0,
		"F",
		"",
		[54, 57, 42, 41, 39, 48, 39, 51, 54, 57, 52, 53, 51, 52, 54, 47],
	],
	[
		0,
		"C",
		"Di",
		[56, 69, 64, 40, 42, 55, 46, 55, 49, 51, 45, 48, 52, 35, 47, 55],
	],
	[
		1,
		"F",
		"",
		[39, 48, 55, 38, 43, 21, 54, 45, 29, 35, 38, 34, 48, 48, 47, 69],
	],
	[
		0,
		"PG",
		"",
		[47, 29, 47, 71, 91, 42, 29, 48, 52, 42, 43, 46, 34, 48, 50, 38],
	],
	[
		1,
		"F",
		"",
		[55, 57, 44, 51, 33, 35, 24, 59, 50, 45, 46, 58, 49, 69, 51, 52],
	],
	[
		1,
		"F",
		"",
		[49, 55, 62, 55, 73, 26, 41, 52, 41, 39, 39, 39, 41, 45, 43, 39],
	],
	[
		0,
		"FC",
		"",
		[48, 65, 46, 44, 40, 46, 44, 42, 37, 32, 31, 48, 43, 41, 48, 65],
	],
	[
		1,
		"SF",
		"",
		[50, 49, 53, 70, 65, 32, 29, 55, 43, 45, 41, 42, 37, 51, 45, 44],
	],
	[
		0,
		"C",
		"Di R",
		[51, 68, 50, 43, 44, 38, 43, 40, 20, 20, 16, 52, 52, 51, 53, 71],
	],
	[
		1,
		"SG",
		"",
		[49, 38, 35, 43, 52, 41, 32, 42, 41, 36, 45, 54, 57, 60, 58, 53],
	],
	[
		0,
		"GF",
		"",
		[41, 41, 45, 65, 72, 45, 45, 46, 47, 53, 44, 41, 31, 35, 28, 30],
	],
];
const players = (): CourtPlayer[] =>
	MEN.map(([team, pos, skills, ratings], pid) => ({
		pid,
		team,
		pos,
		skills: skills === "" ? [] : skills.split(" "),
		ratings: Object.fromEntries(KEYS.map((key, i) => [key, ratings[i]!])),
	}));

// How a game is to be staged (see switches.ts): the rehearsal's the same way.
export type Rehearse = Pick<
	StageInput,
	"step" | "possession" | "floor" | "learned" | "moves" | "film"
>;
// Its pieces, one after another. (`shared`: a phone's, whose strides are the
// page's to work out - see starts.ts's startsBy.)
export const rehearsal = (as: Rehearse, shared = false): StageInput[] => {
	const events = LINES.map((e) => ({ ...e }));
	const men = players();
	return ENDS.map((end, k) => ({
		...as,
		events,
		players: men,
		gid: undefined,
		part: { from: ENDS[k - 1] ?? 0, to: end - 1 },
		last: false,
		unstrided: shared,
	}));
};
