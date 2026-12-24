// HOW LONG THE LEAGUE WAITS FOR ANYBODY, with auto play on. Whatever has it
// wait for its GMs (a ready-up, a pick, a playoff game of their own) has an end
// time, kept in the room. If everybody is ready sooner, it goes on sooner. When
// the time is up it goes on without whoever isn't there, and the game decides
// for them (worker/core/sync/absentGms.ts).
//
// Two of those in a row without a look at the game, and a GM is AWAY: nobody
// waits for them till they do something in the league again. They can say so
// themselves too.

import { PHASE } from "../src/common/constants.ts";
import { isGm } from "../src/common/leaguePeople.ts";
import { FIRST_LIMITS } from "../src/common/leagueServer.ts";
import { SEEN_EVERY_MS } from "../src/common/onlineLeague.ts";
import type { Phase, StepLimits } from "../src/common/types.ts";
import type { StepInFront } from "../src/worker/core/sync/draftReady.ts";
import {
	isWaitedFor,
	waitedForTids,
	type Decisions,
} from "../src/worker/core/sync/absentGms.ts";
import { draftStartsBy } from "../src/worker/core/sync/draftNight.ts";
import { FREE_AGENCY_DAYS } from "../src/worker/core/phase/newPhaseResignPlayers.ts";
import { hasFreeAgents, isForNow } from "../src/worker/core/sync/faSettle.ts";
import type { FaBoardEntry } from "../src/worker/core/sync/types.ts";
import { g } from "../src/worker/util/index.ts";
import type { People, Person } from "./people.ts";

const HOUR_MS = 60 * 60_000;

const LONGEST_MS = 30 * 24 * HOUR_MS;

export const readLimits = (limits: unknown): StepLimits => {
	const read = (key: keyof StepLimits) => {
		const limit = (limits as Partial<StepLimits> | undefined)?.[key];
		if (limit === undefined) {
			return FIRST_LIMITS[key];
		}
		if (
			limit !== null &&
			!(typeof limit === "number" && limit > 0 && limit * HOUR_MS <= LONGEST_MS)
		) {
			throw new Error("Not a time limit");
		}
		return limit;
	};
	return {
		step: read("step"),
		faDay: read("faDay"),
	};
};

// What it waits for, since when, and how many times that has been given its
// time again.
export type StepClock = {
	key: string;
	since: number;
	more?: number;
	// Of draft night (draftClock.ts): what it goes by, from when it counts (not
	// at all while the draft is paused), and how much it had counted by then.
	goesBy?: string;
	from?: number;
	used?: number;
};

export const clockOf = (
	before: StepClock | undefined,
	key: string,
	since: number,
): StepClock => (before?.key === key ? before : { key, since });

const tillOf = ({ since, more = 0 }: StepClock, ms: number) =>
	since + ms * (1 + more);
export const limitOf = (clock: StepClock, { step }: StepLimits) =>
	step === null ? undefined : tillOf(clock, step * HOUR_MS);

// When the league goes on from what is in front of it, everybody ready or not.
// Undefined: only once they are. (A pick, and what starts at a time of day, are
// draftClock.ts's.)
export const goesOnAt = (
	{ phase }: StepInFront,
	clock: StepClock,
	limits: StepLimits,
): number | undefined => {
	if (phase === PHASE.AFTER_DRAFT) {
		return clock.since;
	}
	if (phase === PHASE.FREE_AGENCY) {
		// (Its first day is when everybody makes up their minds.)
		const isFirst = g.get("daysLeft") >= FREE_AGENCY_DAYS;
		return limits.faDay === null
			? undefined
			: tillOf(
					clock,
					HOUR_MS * Math.max(limits.faDay, (isFirst && limits.step) || 0),
				);
	}
	return limitOf(clock, limits);
};

// ------------------------------------------------------------------- THE GMS

// Something that went on without somebody: since when it waited, and for which
// teams, but for those that had readied up for it. Nobody is missed twice in
// the same.
export type Missed = {
	what: string;
	since: number;
	tids: readonly number[];
	readyFor?: Pick<StepInFront, "stageKey" | "step">;
};

// What a step going on without its GMs has them miss, if it's one that counts:
// the draft is one, however many picks they have, and so is free agency.
export const missedIn = (
	{ key, stageKey, step, phase, onClockTid, starts }: StepInFront,
	since: number,
): Missed | undefined => {
	if (onClockTid !== undefined) {
		return isWaitedFor(onClockTid)
			? { what: stageKey, since, tids: [onClockTid] }
			: undefined;
	}
	return phase === PHASE.AFTER_DRAFT ||
		// (Nobody has to be there for it.)
		(starts !== undefined && draftStartsBy() !== "ready") ||
		(phase === PHASE.FREE_AGENCY && g.get("daysLeft") < FREE_AGENCY_DAYS)
		? undefined
		: { what: key, since, tids: waitedForTids(), readyFor: { stageKey, step } };
};

const MISSED_TILL_AWAY = 2;

export const awayTids = ({ list }: People) =>
	list.flatMap((person) =>
		person.away && isGm(person) ? person.team!.tid : [],
	);

const here = ({ away: _, missed: __, ...person }: Person): Person => person;

// Somebody has just done something.
export const isHere = (people: People, id: string, at: number): People => ({
	...people,
	list: people.list.map((person) =>
		person.id === id ? { ...here(person), acted: at } : person,
	),
});
export const goesAway = (people: People, id: string): People => ({
	...people,
	list: people.list.map((person) =>
		person.id === id ? { ...here(person), away: "said" } : person,
	),
});

// (`seenAt`: when each device last said it had the game open, which it says
// again only so often.)
export const noteMissed = (
	people: People,
	{ what, since, tids }: Missed,
	seenAt: Record<string, number>,
): People => ({
	...people,
	list: people.list.map((person) => {
		if (!isGm(person) || person.away === "said") {
			// (Till they say they're back, or do something.)
			return person;
		}
		const { team, devices, missed, acted = 0 } = person;
		const lastHere = Math.max(
			acted,
			...devices.map(({ uid }) =>
				uid && seenAt[uid] ? seenAt[uid] + SEEN_EVERY_MS : 0,
			),
		);
		if (lastHere >= since) {
			return here(person);
		}
		if (person.away || !tids.includes(team!.tid) || missed?.includes(what)) {
			return person;
		}
		const all = [...(missed ?? []), what];
		return all.length >= MISSED_TILL_AWAY
			? { ...here(person), away: "missed" }
			: { ...person, missed: all };
	}),
});

// What the game decides just now for GMs who don't: for whoever is Away always,
// and for the others where the server has the league go on (`inTime`: with a
// time limit, and since when it has waited for them).
export const decisionsFor = async (
	{ people, inTime }: { people: People; inTime?: { since?: number } },
	faBoards: () => Promise<Record<string, FaBoardEntry | null>>,
): Promise<Decisions> => {
	const phase = g.get("phase");
	const away = awayTids(people);
	const { since } = inTime ?? {};
	const missing =
		since !== undefined && phase === PHASE.RESIGN_PLAYERS
			? people.list.flatMap((person) =>
					isGm(person) && (person.acted ?? 0) < since ? person.team!.tid : [],
				)
			: [];
	const decisions: Decisions = {
		reSigns: [...away, ...missing],
		rosters: inTime !== undefined,
	};
	if (away.length > 0 && phase === PHASE.FREE_AGENCY) {
		const season = g.get("season");
		const ranked = new Set<number>();
		for (const board of Object.values(await faBoards())) {
			if (
				board?.season === season &&
				isForNow(board) &&
				(board.most !== undefined || (await hasFreeAgents(board)))
			) {
				ranked.add(board.tid);
			}
		}
		decisions.signs = away.filter((tid) => !ranked.has(tid));
	}
	return decisions;
};

// The parts of a year with no days of games to them.
export const OFFSEASON_STEPS: ReadonlySet<Phase> = new Set<Phase>([
	PHASE.PRESEASON,
	PHASE.DRAFT_LOTTERY,
	PHASE.DRAFT,
	PHASE.FANTASY_DRAFT,
	PHASE.AFTER_DRAFT,
	PHASE.RESIGN_PLAYERS,
	PHASE.FREE_AGENCY,
]);
