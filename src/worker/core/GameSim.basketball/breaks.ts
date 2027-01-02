// WHEN PLAY STOPS FOR A TIMEOUT (the realistic engine, realistic.ts). Two things
// call one in the NBA. Television is owed two a quarter: the first whistle under
// 7:00 and the first under 3:00, unless a coach has beaten it to one, which he
// then does, rather than have it taken off him. And a coach stops a run: after a
// basket against, the more points his team has lost since play last stopped.
//
// Fit to 1,229 real games (2023-24), every chance there was to call one: after a
// basket, how often by what (tools: threads/sim-engine/tools/tofit2.py).

export type BreakRules = {
	// How many a team has, in all, and the most it can still have as the last
	// period begins, and with three minutes left in it
	timeouts: number;
	lastPeriod: number;
	lastMinutes: number;
	// Television's breaks: every four minutes, the last of them with this much
	// left [minutes]. In college they come on top of the teams' own.
	tvLast: number;
	tvCharged: boolean;
};

export const NBA_BREAKS: BreakRules = {
	timeouts: 7,
	lastPeriod: 4,
	lastMinutes: 2,
	tvLast: 3,
	tvCharged: true,
};
export const COLLEGE_BREAKS: BreakRules = {
	timeouts: 4,
	lastPeriod: 4,
	lastMinutes: 4,
	tvLast: 4,
	tvCharged: false,
};
export const LAST_MINUTES = 3 * 60; // [seconds] lastMinutes is from here

// None this soon after a period begins
const TV_EVERY = 4; // [minutes]

// The clock [seconds left] television's breaks in a period are owed from, first
// to last
export const tvBreaks = ({ tvLast }: BreakRules, periodMinutes: number) => {
	const marks = [];
	for (let m = tvLast; m + TV_EVERY <= periodMinutes; m += TV_EVERY) {
		marks.unshift(m * 60);
	}
	return marks;
};

// Seconds from a basket to the whistle, when a coach calls one over it: 1.6 on
// average
export const CALLED_WITHIN = 3.2;

// Log odds that a coach calls one after a basket against
const CALLS = {
	usual: -2.59,
	perPointLost: 0.27,
	mostPoints: 12,
	// Play has only just stopped (fading over a minute)
	justStopped: -4.7,
	// Television is owed one, or will be within a minute
	owed: 0.93,
	soon: 0.22,
	// The period is nearly over (fading over 45 seconds)
	horn: -7.6,
	lastPeriod: 0.7,
	// For each he is short of what he would like to have left by now, and with
	// one he is about to lose (lastMinutes)
	short: 0.54,
	spare: 0.9,
};
// The part of them gone by the end, of those a coach would like to have gone
const GONE = 0.62;
// ... at a whistle, either coach
const AT_A_WHISTLE = -1.9;

export type BreakChance = {
	// Points the coach's team has lost since play last stopped
	lost: number;
	// Seconds played since then, and left in the period
	since: number;
	left: number;
	owed: boolean;
	soon: boolean;
	lastPeriod: boolean;
	whistle: boolean;
	// How many he has, of how many, with this part of the game played
	has: number;
	of: number;
	played: number;
	spare: boolean;
};

export const callsTime = ({
	lost,
	since,
	left,
	owed,
	soon,
	lastPeriod,
	whistle,
	has,
	of,
	played,
	spare,
}: BreakChance) => {
	const x =
		CALLS.usual +
		CALLS.perPointLost * Math.max(0, Math.min(CALLS.mostPoints, lost)) +
		CALLS.justStopped * Math.exp(-since / 60) +
		(owed ? CALLS.owed : soon ? CALLS.soon : 0) +
		CALLS.horn * Math.exp(-left / 45) +
		(lastPeriod ? CALLS.lastPeriod : 0) +
		CALLS.short * Math.min(0, has - of * (1 - GONE * Math.min(1, played))) +
		(spare ? CALLS.spare : 0) +
		(whistle ? AT_A_WHISTLE : 0);
	return 1 / (1 + Math.exp(-x));
};
