import { g } from "../../util/index.ts";

// GMS WHO AREN'T THERE, in a league with a server of its own (server/steps.ts):
// whom the league doesn't wait for, and what the game does for them in the
// meantime, as it does for a team without a GM. Nobody's anywhere else.

let away: ReadonlySet<number> | "anybody" = new Set();

// The ones who are Away - or anybody at all, once the time is up.
export const setNobodyWaitsFor = (tids: readonly number[] | "anybody") => {
	away = tids === "anybody" ? tids : new Set(tids);
};

const isAway = (tid: number) => away === "anybody" || away.has(tid);

// The teams the league waits for, wherever it waits for people.
export const waitedForTids = (): number[] =>
	g.get("userTids").filter((tid) => !isAway(tid));
export const isWaitedFor = (tid: number) => waitedForTids().includes(tid);
export const nobodyIsWaitedFor = () =>
	away === "anybody" ||
	(g.get("userTids").length > 0 && waitedForTids().length === 0);

export type Decisions = {
	// Whose expiring contracts: they did nothing about them themselves.
	reSigns?: readonly number[];
	// Who gets free agents without having ranked any.
	signs?: readonly number[];
	// Everybody's: a roster over or under goes by the CPU teams' rules. (It does
	// always for whoever is Away.)
	rosters?: boolean;
};
let decisions: Decisions = {};

export const gameDecides = (what: "reSigns" | "signs", tid: number) =>
	decisions[what]?.includes(tid) === true;
export const gameFixesRoster = (tid: number) =>
	decisions.rosters === true || isAway(tid);

// For as long as it runs.
export const withGameDeciding = async <T>(
	what: Decisions,
	run: () => Promise<T>,
): Promise<T> => {
	decisions = what;
	try {
		return await run();
	} finally {
		decisions = {};
	}
};
