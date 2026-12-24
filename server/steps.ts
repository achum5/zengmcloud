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
import type { Phase, StepLimits } from "../src/common/types.ts";
import type { StepInFront } from "../src/worker/core/sync/draftReady.ts";
import {
	isWaitedFor,
	type Decisions,
} from "../src/worker/core/sync/absentGms.ts";
import { FREE_AGENCY_DAYS } from "../src/worker/core/phase/newPhaseResignPlayers.ts";
import type { FaBoardEntry } from "../src/worker/core/sync/types.ts";
import { g } from "../src/worker/util/index.ts";
import type { People, Person } from "./people.ts";

const MINUTE_MS = 60_000;
const HOUR_MS = 60 * MINUTE_MS;

export const FIRST_LIMITS: StepLimits = { step: 24, faDay: 4 };
// (What a field can say, in hours.)
const LONGEST = 24 * 30;

export const readLimits = (limits: unknown): StepLimits => {
	const read = (key: keyof StepLimits) => {
		const hours = (limits as Partial<StepLimits> | undefined)?.[key];
		if (hours === undefined) {
			return FIRST_LIMITS[key];
		}
		if (
			hours !== null &&
			!(typeof hours === "number" && hours > 0 && hours <= LONGEST)
		) {
			throw new Error("Not a time limit");
		}
		return hours;
	};
	return { step: read("step"), faDay: read("faDay") };
};

// What it waits for, since when, and how many times that has been given its
// time again.
export type StepClock = { key: string; since: number; more?: number };

export const clockOf = (
	before: StepClock | undefined,
	key: string,
	since: number,
): StepClock => (before?.key === key ? before : { key, since });

const tillOf = ({ since, more = 0 }: StepClock, ms: number) =>
	since + ms * (1 + more);
export const limitOf = (clock: StepClock, { step }: StepLimits) =>
	step === null ? undefined : tillOf(clock, step * HOUR_MS);

// The computer's picks come one at a time, for people to follow.
const BETWEEN_PICKS_MS = 5000;

// When the league goes on from what is in front of it, everybody ready or not.
// Undefined: only once they are.
export const goesOnAt = (
	{ phase, onClockTid }: StepInFront,
	clock: StepClock,
	limits: StepLimits,
): number | undefined => {
	if (phase === PHASE.AFTER_DRAFT) {
		return clock.since;
	}
	if (onClockTid !== undefined) {
		const minutes = g.get("draftPickMinutes");
		return minutes === 0
			? undefined
			: isWaitedFor(onClockTid)
				? tillOf(clock, minutes * MINUTE_MS)
				: clock.since + BETWEEN_PICKS_MS;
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

// Days on end of the same: a GM isn't missed anew at each.
export const isMissedIn = ({ phase, onClockTid }: StepInFront) =>
	onClockTid === undefined
		? phase !== PHASE.AFTER_DRAFT &&
			(phase !== PHASE.FREE_AGENCY || g.get("daysLeft") >= FREE_AGENCY_DAYS)
		: isWaitedFor(onClockTid);

// ------------------------------------------------------------------- THE GMS

// A step that went on without somebody: since when it waited, for which teams,
// and the part of the season it was in, in which nobody is missed twice.
export type Missed = { since: number; tids: readonly number[]; stage: string };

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

// (`seenAt`: when each device last had the game open.)
export const noteMissed = (
	people: People,
	{ since, tids, stage }: Missed,
	seenAt: Record<string, number>,
): People => ({
	...people,
	list: people.list.map((person) => {
		if (!isGm(person) || person.away === "said") {
			return person;
		}
		const { team, devices, missed, acted = 0 } = person;
		const lastHere = Math.max(
			acted,
			...devices.map(({ uid }) => (uid && seenAt[uid]) || 0),
		);
		if (lastHere >= since) {
			return here(person);
		}
		if (
			person.away ||
			!tids.includes(team!.tid) ||
			missed?.stages.includes(stage)
		) {
			return person;
		}
		const stages = [...(missed?.stages ?? []), stage];
		return stages.length >= MISSED_TILL_AWAY
			? { ...here(person), away: "missed" }
			: { ...person, missed: { stages } };
	}),
});

// What the game decides just now for GMs who don't. (`clock`: of what is in
// front of the league.)
export const decisionsFor = async (
	{ people, clock }: { people: People; clock: StepClock | undefined },
	faBoards: () => Promise<Record<string, FaBoardEntry | null>>,
): Promise<Decisions> => {
	const away = awayTids(people);
	const phase = g.get("phase");
	if (phase === PHASE.RESIGN_PLAYERS) {
		return {
			reSigns: people.list.flatMap((person) =>
				isGm(person) &&
				(person.away || (clock && (person.acted ?? 0) < clock.since))
					? person.team!.tid
					: [],
			),
		};
	}
	if (phase === PHASE.FREE_AGENCY && away.length > 0) {
		const season = g.get("season");
		const ranked = new Set(
			Object.values(await faBoards()).flatMap((board) =>
				board?.season === season && board.pids.length > 0 ? board.tid : [],
			),
		);
		return { signs: away.filter((tid) => !ranked.has(tid)) };
	}
	return {};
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
