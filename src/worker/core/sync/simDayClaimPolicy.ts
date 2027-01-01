import { HOLDER_QUIET_MS } from "./advanceClaimPolicy.ts";

// The decision rule for claimSimDay, extracted pure so it's unit-testable
// (the Firestore transaction in FirebaseTransport just applies it).
//
// Why this exists: sim authority is advisory (a shared doc, applied
// optimistically), so during an authority handoff or a catch-up race two
// devices can BOTH believe they may sim. When that happens, both sim the same
// schedule day: their game records collide by gid (last write wins, one sim's
// games survive), but every read-modify-write aggregate - team records,
// headToHeads, player season stats - is applied twice and diverges from the
// game log permanently. This doc is the server-side fence that makes that
// impossible: within a season, exactly one device can claim a given
// (day, games) slice of the schedule, ever.
//
// Shape of the fence: `done` is the newest day with a result in the room - a day
// below it is history and can never be claimed again, no matter how stale the
// asker. Within the newest day, the gids simmed so far are tracked so a day can be
// consumed in disjoint slices (live-sim one game, then sim the rest of the
// day) while a slice that overlaps an already-claimed gid is refused. The
// newest claim is re-claimable only for crash recovery: its lease expired and
// its holder never marked it completed.
//
// COMPLETION IS PER GID, because claims are. It used to be one boolean over
// the whole day, and the mismatch wedged rooms: a slice that died between
// claiming and durably queuing its results left its gids in the doc, and the
// next slice on the same day to finish stamped `completed` over the union -
// permanently fencing games that were never simmed, with the crash-recovery
// lease shadowed. A playoff room saw exactly that: every game 4 published
// except one, and that one refused forever with "games-already-simmed".
// `completedGids` records only the gids whose slices actually reported their
// results durably queued; everything else stays lease-recoverable.
//
// SO ARE LEASES. The day used to have one, stamped by its newest claim: every
// other game simmed that night gave a claim left behind on a game nobody was
// playing its whole lease again, and a league mate's own game held the lease
// of a whole day of front offices (ten minutes). `slices` keeps each open
// claim as it was made - whose, when, for how long - so it runs out by its own
// time, and can be handed back (releaseSimDaySlice) the moment its sim is
// known to have come to nothing.
//
// AND A CLAIM LASTS ONLY WHILE ITS DEVICE IS THERE. A lease has to be as long as
// the longest sim may take (ten minutes with the smart CPU, for whoever plays
// the night's last game and its day's end), so a phone closed a moment after its
// claim kept that game from everybody for as long. Its run is heard of with the
// claim and every few seconds after, for as long as it holds anything
// (common/runBeat.ts): not heard of for HOLDER_QUIET_MS, its claims are over,
// whatever is left of their leases. A device that was only away finds the game
// played when it is back, and its own is taken back whole, as after a lease that
// ran out. (An older build is never heard of: its claims keep their leases.)
//
// AND A LATER DAY CLAIMED ISN'T PROOF THAT A DAY WAS PLAYED. A week, a month or
// a round simmed in one go claims day after day, and nothing of it is in the
// room before its end. Its page closed or reloaded in the middle, all of it was
// gone, its device back where it had begun - and the day it stood on refused to
// everybody for good, as below the mark: the league was over (1-1-2027). So a
// day is history only below `done`, the newest one known to be in the room.
// Between that and the newest claim, a day is refused for as long as
// the claims on the days after it are somebody's, by the same rules as the
// claims on a game; and whoever gets it starts over from there.
//
// AND A DONE MARK HAS TO BE PROOF. `verifiedGids` are the games marked by a
// device that simmed them and saw the room take the result: fenced for good. A
// mark without that is an older build's, which could mark a game done after
// being TURNED AWAY from it (it closed every claim it still had open, simmed
// or not): one such mark, and the game, and the day it is on, were refused to
// everybody for good. It holds for the same grace window a day-level mark does.

// One open claim. Its id is its own, so a late word about an old claim (an
// answer that timed out here and landed anyway) can only touch that one.
export type SimDaySlice = {
	id: string;
	gids: number[];
	holderId: string;
	holderRun?: string;
	at: number;
	leaseMs: number;
};

export type SimDayClaimDoc = {
	holderId: string;
	// Stage key carries the season, so days only compare within one season
	// (schedule days restart at 1 each season).
	stageKey: string;
	// The newest day claimed within stageKey.
	day: number;
	// gids claimed within `day` so far (a day can be simmed in disjoint slices).
	gids: number[];
	// Timestamp of the latest claim, for the crash-recovery lease.
	at: number;
	// Highest day ever claimed within stageKey. Defensive default: docs written
	// before this field existed fall back to `day`.
	maxDay?: number;
	// Legacy day-level completion mark, kept so devices running older code
	// still read a completion signal. New code writes and trusts
	// completedGids; when that field is present this boolean is ignored.
	completed?: boolean;
	// The gids whose slices reported their results durably queued. Only these
	// are fenced permanently; a claimed gid missing from here is a slice that
	// died mid-sim and stays recoverable through the lease.
	completedGids?: number[];
	// The run of the app that made the newest claim (instanceOwner.ts), and the
	// gids that claim asked for. That same run asking again for those games -
	// a retried transaction that reads its own write, or a claim that timed
	// out here and landed anyway - gets them back rather than being refused
	// by its own lease. Docs from older clients lack both.
	holderRun?: string;
	holderGids?: number[];
	// The day's open claims, each with its own lease (slicesOf). The holder
	// fields and `at` above say the newest claim's again, for older builds.
	slices?: SimDaySlice[];
	// The done games whose result was seen to be in the room.
	verifiedGids?: number[];
	// How far the room is known to be (doneOf). Docs from older builds lack it.
	done?: DoneDay;
};

// Every day before this one is in the room, and these games of it.
type DoneDay = { day: number; gids: number[] };

const doneOf = (doc: SimDayClaimDoc): DoneDay | undefined =>
	doc.verifiedGids !== undefined && doc.verifiedGids.length > 0
		? { day: doc.day, gids: doc.verifiedGids }
		: doc.done;

// Who holds what of the day, whichever build wrote it down. An older one says
// only whose claim was the newest, and when: any other game still open is
// somebody's, for as long.
const slicesOf = (doc: SimDayClaimDoc, leaseMs: number): SimDaySlice[] => {
	if (doc.slices) {
		return doc.slices;
	}
	const newest = doc.holderGids ?? doc.gids;
	const others = doc.gids.filter((gid) => !newest.includes(gid));
	const slice = { id: "", at: doc.at, leaseMs };
	return [
		{
			...slice,
			gids: newest,
			holderId: doc.holderId,
			...(doc.holderRun !== undefined ? { holderRun: doc.holderRun } : {}),
		},
		...(others.length > 0 ? [{ ...slice, gids: others, holderId: "" }] : []),
	];
};

// When each run of the app was last heard of, by the server's clock.
export type RunsHeard = Readonly<Record<string, number>>;

// When a claim runs out, if it hasn't: with its lease, or once its run has gone
// quiet. (One made further ahead than its whole lease was stamped by a clock
// that is wrong, and would never run out.)
const heldUntil = (
	{ at, leaseMs, holderRun }: Pick<SimDaySlice, "at" | "leaseMs" | "holderRun">,
	now: number,
	heard: RunsHeard = {},
) => {
	if (at > now + leaseMs) {
		return undefined;
	}
	const lastHeard = holderRun === undefined ? undefined : heard[holderRun];
	const until =
		lastHeard === undefined
			? at + leaseMs
			: Math.min(at + leaseMs, Math.max(at, lastHeard) + HOLDER_QUIET_MS);
	return now < until ? until : undefined;
};

// How long an UNPROVEN completion keeps fencing a game (a day-level one, or a
// mark without verifiedGids), measured from the day's newest claim. Such a mark
// cannot tell a simmed game from one whose claim died before queuing anything,
// so it gets a grace window instead of forever: an asker only reaches this
// check after the rejection-triggered catch-up (and the pre-sim guard) has
// pulled in everything the room ever published, so a game still sitting in its
// schedule this long after the day's last sim activity has no results coming.
// Generous next to the crash lease because the one risk left - a device that
// queued results durably, vanished before flushing, and comes back later -
// deserves real time to flush.
export const SIM_DAY_UNPROVEN_GRACE_MS = 10 * 60_000;

// A LEAGUE'S SERVER asks for nothing: what it sims goes into the room whole or
// not at all, over the league exactly as it was, with this document marked in
// the same save. It only keeps off the games a device has claimed and hasn't
// got into the room yet.
export const claimForServer = (
	existing: SimDayClaimDoc | undefined,
	ask: {
		stageKey: string;
		day: number;
		gids: number[];
		now: number;
		leaseMs: number;
		holderId: string;
	},
): SimDayClaimDoc | undefined => {
	const same =
		existing?.stageKey === ask.stageKey && existing.day === ask.day
			? existing
			: undefined;
	const completed = new Set(
		same?.completedGids ?? (same?.completed ? same.gids : []),
	);
	if (
		same &&
		slicesOf(same, ask.leaseMs).some(
			(slice) =>
				heldUntil(slice, ask.now) !== undefined &&
				slice.gids.some((gid) => ask.gids.includes(gid) && !completed.has(gid)),
		)
	) {
		return undefined;
	}
	return {
		holderId: ask.holderId,
		at: ask.now,
		// (A device's claim on another of the day's games stays its own, from when
		// it was made.)
		...same,
		stageKey: ask.stageKey,
		day: ask.day,
		maxDay: ask.day,
		gids: [...new Set([...(same?.gids ?? []), ...ask.gids])],
		completed: true,
		completedGids: [...completed, ...ask.gids.filter((g) => !completed.has(g))],
		verifiedGids: [...new Set([...(same?.verifiedGids ?? []), ...ask.gids])],
	};
};

export type SimDayAsk = {
	stageKey: string;
	day: number;
	gids: number[];
	now: number;
	// How long this claim holds if nothing more is heard of it.
	leaseMs: number;
	// How long one made by an older build does, which didn't say
	// (default: leaseMs).
	oldLeaseMs?: number;
	holderId?: string;
	holderRun?: string;
	// Earlier runs of the app on the asker's own device, seen to be gone
	// (runAlive.ts) and to have left no result of these games waiting: what
	// they held is free.
	goneRuns?: string[];
	// When the room last heard of each run (one it never did isn't in here).
	heard?: RunsHeard;
	// The asker has these games' result already, waiting to go up: a claim its
	// device made is its own, whichever run made it, and a game anybody marked
	// done is one the room has.
	hasResult?: boolean;
	// A claim the asker's sim has already, made anew.
	renewal?: boolean;
};

type SimDayHolder = Pick<SimDaySlice, "holderId" | "holderRun">;

export type SimDayClaimDecision =
	| {
			grant: true;
			day: number;
			maxDay: number;
			gids: number[];
			// Carried through so a grant never erases completion state; undefined
			// keeps the doc's legacy shape (or a fresh day's absence of it).
			completedGids?: number[];
			// Whose claims it takes over, their leases not up yet: gone quiet.
			quiet?: SimDayHolder[];
	  }
	| {
			grant: false;
			reason: "day-already-run" | "games-already-simmed" | "lease-held";
			// Lease held: by whom, and when the last of them runs out.
			until?: number;
			heldBy?: SimDayHolder[];
	  };

export const decideSimDayClaim = (
	existing: SimDayClaimDoc | undefined,
	ask: SimDayAsk,
): SimDayClaimDecision => {
	// No claim yet, or a claim from a different season: the fence resets.
	if (!existing || existing.stageKey !== ask.stageKey) {
		return { grant: true, day: ask.day, maxDay: ask.day, gids: ask.gids };
	}

	const maxDay =
		typeof existing.maxDay === "number" ? existing.maxDay : existing.day;

	const own = ({ holderId, holderRun }: SimDaySlice) =>
		ask.holderId !== undefined &&
		holderId === ask.holderId &&
		(ask.hasResult === true ||
			(holderRun !== undefined && holderRun === ask.holderRun));
	const gone = ({ holderId, holderRun }: SimDaySlice) =>
		holderId === ask.holderId &&
		holderRun !== undefined &&
		ask.goneRuns?.includes(holderRun) === true;
	const until = (slice: SimDaySlice) => heldUntil(slice, ask.now, ask.heard);
	const inGrace =
		heldUntil(
			{ at: existing.at, leaseMs: SIM_DAY_UNPROVEN_GRACE_MS },
			ask.now,
		) !== undefined;
	const holders = (slices: SimDaySlice[]): SimDayHolder[] =>
		slices.map(({ holderId, holderRun }) => ({ holderId, holderRun }));
	// Somebody else's claims among these whose lease isn't up: those still held,
	// and (if none is) those whose device has gone quiet.
	const othersHold = (slices: SimDaySlice[]) => {
		const leased = slices.filter(
			(slice) =>
				!own(slice) && !gone(slice) && heldUntil(slice, ask.now) !== undefined,
		);
		const held = leased.filter((slice) => until(slice) !== undefined);
		return {
			quiet: holders(leased),
			refused:
				held.length > 0
					? ({
							grant: false,
							reason: "lease-held",
							until: Math.max(...held.map((slice) => until(slice)!)),
							heldBy: holders(held),
						} as const)
					: undefined,
		};
	};
	const slices = slicesOf(existing, ask.oldLeaseMs ?? ask.leaseMs);

	// A day before the newest claim's.
	if (ask.day < maxDay) {
		// Below a day the room has a result of, it is history. Only a stale device
		// would ask for it; granting would re-sim finished games and publish
		// their aggregates on top of the room's real history a second time. (An
		// older build's doc, or its marks, can't prove either: a grace window.)
		// And only a sim about to begin is anything to go back for.
		const done = doneOf(existing);
		const unproven =
			!done || existing.completed || !!existing.completedGids?.length;
		if (
			ask.hasResult ||
			ask.renewal ||
			(done && ask.day < done.day) ||
			(unproven && inGrace)
		) {
			return { grant: false, reason: "day-already-run" };
		}
		const gids = done?.day === ask.day ? done.gids : [];
		if (ask.gids.some((gid) => gids.includes(gid))) {
			return { grant: false, reason: "games-already-simmed" };
		}

		// The days from here on were claimed by a sim of several, and the room has
		// none of it. While that sim may go on, they are its. It came to nothing:
		// this day is the newest again.
		const { refused, quiet } = othersHold(slices);
		if (refused) {
			return refused;
		}
		return {
			grant: true,
			day: ask.day,
			maxDay: ask.day,
			gids: [...gids, ...ask.gids],
			...(gids.length > 0 ? { completedGids: gids } : {}),
			...(quiet.length > 0 ? { quiet } : {}),
		};
	}

	// A genuinely newer day. The previous day's sim published the state that
	// made this day reachable, so progress must not be blocked on its
	// completion mark (which is best-effort).
	if (ask.day > maxDay) {
		return { grant: true, day: ask.day, maxDay: ask.day, gids: ask.gids };
	}

	// Same day as the newest claim. Disjoint slices are normal (a live-simmed
	// game followed by the rest of the day); overlapping ones are the exact
	// double-sim this fence exists to stop.
	const claimed = new Set(existing.gids);
	const merged = [
		...existing.gids,
		...ask.gids.filter((gid) => !claimed.has(gid)),
	];

	// Which of the doc's gids have durably-queued results. New docs say
	// exactly (completedGids); legacy docs only have the day-level boolean,
	// which covered every claimed gid - simmed or not.
	const sliceAccurate = existing.completedGids !== undefined;
	const completedSet = new Set(
		existing.completedGids ?? (existing.completed ? existing.gids : []),
	);
	let completedGids = existing.completedGids;

	const marked = ask.gids.filter((gid) => completedSet.has(gid));
	if (marked.length > 0) {
		// Proven: these exact games' results are in the room (or, to a device
		// holding a result of its own, somebody's are). Re-simming them can only
		// fork the room's aggregates.
		const proven =
			sliceAccurate &&
			(ask.hasResult ||
				marked.some((gid) => existing.verifiedGids?.includes(gid)));
		// Otherwise it may be fencing a game that was never simmed at all - the
		// wedges described up top - so it holds for a grace window rather than
		// forever. Recovery takes the marks off (and a day-level one away
		// altogether), and puts the recovered sim under a fresh lease.
		if (proven || inGrace) {
			return { grant: false, reason: "games-already-simmed" };
		}
		completedGids = (existing.completedGids ?? []).filter(
			(gid) => !marked.includes(gid),
		);
	}

	// The claims still open on the games asked for: each somebody else's till
	// its own lease runs out. One that has run out was a crash mid-sim, and its
	// games are free, so that the room isn't wedged forever; earlier slices stay
	// fenced, and completion state carries through untouched.
	// The same run asking again for games it holds and hasn't finished (a
	// retried transaction that reads its own write, a claim whose answer was
	// lost): its own claim, not a rival's.
	const { refused, quiet } = othersHold(
		slices.filter((slice) =>
			slice.gids.some(
				(gid) => ask.gids.includes(gid) && !completedSet.has(gid),
			),
		),
	);
	if (refused) {
		return refused;
	}

	return {
		grant: true,
		day: ask.day,
		maxDay,
		gids: merged,
		completedGids,
		...(quiet.length > 0 ? { quiet } : {}),
	};
};

// The same, asked of the room (SyncTransport.claimSimDay), which knows who asks
// and what time it is.
export type SimDayRequest = Omit<
	SimDayAsk,
	"now" | "holderId" | "holderRun" | "heard"
> & {
	id: string;
	run?: string;
};
export type SimDayAnswer =
	| { granted: true; quiet?: SimDayHolder[] }
	| ({ granted: false } & Omit<
			Extract<SimDayClaimDecision, { grant: false }>,
			"grant"
	  >);

// (Older builds look for a run's own open games in holderGids.)
const newestHolder = (
	slices: SimDaySlice[],
	{ holderId, holderRun }: { holderId: string; holderRun?: string },
) => ({
	holderId,
	...(holderRun !== undefined
		? {
				holderRun,
				holderGids: slices
					.filter(
						(slice) =>
							slice.holderId === holderId && slice.holderRun === holderRun,
					)
					.flatMap(({ gids }) => gids),
			}
		: {}),
});

const without = (slices: SimDaySlice[], gids: number[]) =>
	slices.flatMap((slice) => {
		const left = slice.gids.filter((gid) => !gids.includes(gid));
		return left.length > 0 ? [{ ...slice, gids: left }] : [];
	});

// The document a claim leaves, or why it was refused. The Firestore
// transactions (FirebaseTransport) write exactly what this, releaseSimDaySlice
// and completeSimDayGames say.
export const claimSimDaySlice = (
	existing: SimDayClaimDoc | undefined,
	ask: SimDayAsk & { id: string; holderId: string },
):
	| { doc: SimDayClaimDoc; quiet?: SimDayHolder[] }
	| { refused: Extract<SimDayClaimDecision, { grant: false }> } => {
	const decision = decideSimDayClaim(existing, ask);
	if (!decision.grant) {
		return { refused: decision };
	}
	const same =
		existing?.stageKey === ask.stageKey && existing.day === decision.day
			? existing
			: undefined;
	const slices: SimDaySlice[] = [
		...(same
			? without(slicesOf(same, ask.oldLeaseMs ?? ask.leaseMs), [
					...ask.gids,
					...(decision.completedGids ?? []),
				])
			: []),
		{
			id: ask.id,
			gids: ask.gids,
			holderId: ask.holderId,
			...(ask.holderRun !== undefined ? { holderRun: ask.holderRun } : {}),
			at: ask.now,
			leaseMs: ask.leaseMs,
		},
	];
	const season = existing?.stageKey === ask.stageKey ? existing : undefined;
	// (Whoever asks for a season's first day has all there was before it.)
	const done = (season && doneOf(season)) ?? { day: ask.day, gids: [] };
	const verifiedGids = (
		same ? same.verifiedGids : done.day === decision.day ? done.gids : undefined
	)?.filter((gid) => decision.completedGids?.includes(gid));
	return {
		doc: {
			...newestHolder(slices, ask),
			stageKey: ask.stageKey,
			day: decision.day,
			gids: decision.gids,
			at: ask.now,
			maxDay: decision.maxDay,
			completed: false,
			slices,
			// Present only when the policy carried it: a fresh day starts
			// without the field, and a grant must never erase completions.
			...(decision.completedGids !== undefined
				? { completedGids: decision.completedGids }
				: {}),
			...(verifiedGids !== undefined ? { verifiedGids } : {}),
			done,
		},
		...(decision.quiet ? { quiet: decision.quiet } : {}),
	};
};

// The document that says when each run was last heard of (`runBeats`), as `T`
// tells the time: what is still worth knowing of it, for a claim to add itself
// to. (Every lease is long over by then.)
const FORGET_RUN_MS = 60 * 60_000;
export const runsHeardOf = <T>(
	beats: Record<string, { at: T }> | undefined,
	now: number,
	msOf: (at: T) => number | undefined,
) => {
	const heard: Record<string, number> = {};
	const kept: Record<string, { at: T }> = {};
	for (const [run, beat] of Object.entries(beats ?? {})) {
		const ms = msOf(beat.at);
		if (ms !== undefined && now - ms < FORGET_RUN_MS) {
			heard[run] = ms;
			kept[run] = beat;
		}
	}
	return { heard, kept };
};

// Whose word it is that a claim is over.
type SimDayWho = Pick<SimDayAsk, "stageKey" | "day" | "holderRun"> & {
	holderId: string;
};

// A claim handed back: its sim is over and nothing of it was written, so its
// games are anybody's again at once. Undefined: nothing to write (it ran out
// and was taken over, or the day has moved on).
export const releaseSimDaySlice = (
	existing: SimDayClaimDoc | undefined,
	who: SimDayWho & { id: string },
): SimDayClaimDoc | undefined => {
	const slice = existing?.slices?.find(({ id }) => id === who.id);
	if (
		!existing ||
		!slice ||
		slice.holderId !== who.holderId ||
		existing.stageKey !== who.stageKey ||
		existing.day !== who.day
	) {
		return undefined;
	}
	const slices = existing.slices!.filter((other) => other !== slice);
	const free = slice.gids.filter(
		(gid) => !existing.completedGids?.includes(gid),
	);
	return {
		...existing,
		...newestHolder(slices, who),
		gids: existing.gids.filter((gid) => !free.includes(gid)),
		slices,
	};
};

// Games done: simmed by the marking device, and their result seen to be in the
// room. PER GID, not per day - and by whoever simmed them, which needn't be
// whose claim is the newest: another device claiming a later slice of the same
// day takes the holder fields, and that must not stop this slice's completion
// from landing. The day-level `completed` is for older builds.
export const completeSimDayGames = (
	existing: SimDayClaimDoc | undefined,
	who: SimDayWho & { gids: number[]; oldLeaseMs: number },
): SimDayClaimDoc | undefined => {
	if (!existing || existing.stageKey !== who.stageKey) {
		return undefined;
	}
	if (existing.day !== who.day) {
		// The day has moved on: this one is history from now on.
		const done = doneOf(existing);
		const same = done?.day === who.day ? done.gids : [];
		return done && who.day >= done.day && who.day < existing.day
			? {
					...existing,
					...newestHolder(slicesOf(existing, who.oldLeaseMs), who),
					done: { day: who.day, gids: [...new Set([...same, ...who.gids])] },
				}
			: undefined;
	}
	const slices = without(slicesOf(existing, who.oldLeaseMs), who.gids);
	return {
		...existing,
		...newestHolder(slices, who),
		slices,
		completed: true,
		completedGids: [
			...new Set([...(existing.completedGids ?? []), ...who.gids]),
		],
		verifiedGids: [...new Set([...(existing.verifiedGids ?? []), ...who.gids])],
	};
};
