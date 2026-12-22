import { MAIN_RIG, type Rig, type Shot } from "./camera.ts";
import type { CourtPlayer } from "./director.ts";
import { COURT_H, COURT_W, type Pt3, type Side } from "./geometry.ts";
import {
	leadInAim,
	leadInEndsAt,
	leadInAhead,
	leadInWarmAt,
	type LeadInAim,
	type LeadInCast,
	OPEN_HOLD,
	seenFrom,
} from "./leadIn.ts";
import { stageWarmup, WARMUP_MS, type Warmup } from "./pregame.ts";
import type { Moment } from "./scene.ts";

// THE PREGAME SHOW, while the game itself is still being staged (a phone
// takes the better part of a minute over a whole game - see stageCourt.ts):
// the matchup board up (see ShowCards.tsx), the way the broadcasts put the
// two teams up before a tip, over looks round the building - the two teams
// out warming up under it, the lights up. Once the game is staged and the
// board has been up long enough to read, the game, from its tip. (It can be
// skipped from when the game is staged.)
// Its broadcast's lead-in instead, where it has one (see leadIn.ts): the
// network's open, the matchup bar, the key men, the starters - its own
// cameras.

export type ShowPlan = {
	// Both teams warming up, under the board.
	warm: Warmup;
	// Which of the looks round the building goes first.
	lookFrom: number;
	// The broadcast's lead-in: each side's man it is in close on.
	// Its own clock: `from`, the show's time its own began (held back while
	// the picture is still coming up out of black - see leadInTime).
	leadIn?: LeadInCast & { from: number; seen?: boolean };
};

// A little seeded random, the same on every device for the same game.
const rngOf = (seed: number) => {
	let a = (seed * 2654435761) >>> 0 || 1;
	return () => {
		a = (a + 0x6d2b79f5) >>> 0;
		let t = a;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};

// THE CAMERAS: looks round the building, each held a while, drifting - from
// up where the game is shown from, the whole floor small under the stands;
// along the far side, up at the stands and the ribbon; down the floor at
// the stands behind a basket.
const LOOKS = 3;
const LOOK_MS = 7000;

export const planShow = (
	players: CourtPlayer[],
	seed: number,
	// The lead-in: each side's starters, road first - and its key man, if it
	// has one (see LeadIn.tsx: in close on him, his line under him).
	leadIn?: {
		starters: [number[], number[]];
		keys?: [number | undefined, number | undefined];
		// Its graphics already up while the game was built (see
		// BuildShow.tsx): from the look over the building (see seenFrom).
		seen?: boolean;
		// Its starters called out one by one (see leadIn.ts LeadInPace).
		calls?: boolean;
		// Where their graphic leaves the picture clear (see startersClear).
		clear?: [number, number];
	},
): ShowPlan => {
	const warm = stageWarmup(players, seed);
	const plan: ShowPlan = {
		warm,
		lookFrom: Math.floor(rngOf(seed)() * LOOKS),
	};
	if (leadIn) {
		// In close on a starter out warming up - one of the game's seed's.
		const out = (pid: number) => warm.parts.some((p) => p.tracks.has(pid));
		const pick = (side: Side) => {
			const key = leadIn.keys?.[side];
			if (key !== undefined && out(key)) {
				return key;
			}
			const mine = leadIn.starters[side].filter(out);
			const rest = players
				.filter((p) => p.team === side && out(p.pid))
				.map((p) => p.pid);
			const pool = mine.length > 0 ? mine : rest;
			return pool.length > 0
				? pool[Math.floor(rngOf(seed + 11 * (side + 1))() * pool.length)]
				: undefined;
		};
		plan.leadIn = {
			closeOn: [pick(0), pick(1)],
			from: leadIn.seen ? -seenFrom(leadIn.calls) : 0,
			...(leadIn.seen ? { seen: true } : {}),
			...(leadIn.calls ? { calls: true } : {}),
			starters: leadIn.starters,
			...(leadIn.clear ? { clear: leadIn.clear } : {}),
		};
	}
	return plan;
};

// The warm-ups at the show's t: round again from the top if the game takes
// longer than they were worked out for.
export const warmAt = (t: number): number => t % WARMUP_MS;
// The same for the show as planned: a lead-in's shot, the moment of them
// picked for it (see leadIn.ts leadInWarmAt).
export const showWarmAt = (plan: ShowPlan, t: number): number =>
	plan.leadIn
		? leadInWarmAt(
				plan.warm,
				plan.leadIn,
				Math.max(0, t - plan.leadIn.from),
				warmAt(t),
			)
		: warmAt(t);

// The show at t (`readyAt`: see showEndsAt), a little of what its next shot
// needs worked out while this one is up.
export const showAhead = (
	plan: ShowPlan,
	t: number,
	readyAt: number | undefined,
) => {
	if (plan.leadIn) {
		const { from } = plan.leadIn;
		leadInAhead(
			plan.warm,
			plan.leadIn,
			Math.max(0, t - from),
			showEndsAt(readyAt, plan) - from,
		);
	}
};

// The board up at least this long (ms), the game staged or not.
export const BOARD_MS = 10_000;

// When the show is over (its own time): never, till the game is staged -
// `readyAt`, the show's time when it was.
export const showEndsAt = (
	readyAt: number | undefined,
	plan?: ShowPlan,
): number =>
	plan?.leadIn
		? plan.leadIn.from +
			leadInEndsAt(
				readyAt === undefined ? undefined : readyAt - plan.leadIn.from,
				plan.leadIn.seen,
				plan.leadIn.calls,
			)
		: readyAt === undefined
			? Infinity
			: Math.max(BOARD_MS, readyAt);

const ease = (u: number) => {
	const c = Math.min(1, Math.max(0, u));
	return c * c * (3 - 2 * c);
};
const lerp = (a: number, b: number, u: number) => a + (b - a) * u;
const MID = COURT_W / 2;

type Aim = { shot: Shot; rig: Rig };
const from = (at: Pt3, look: Pt3, width: number): Aim => ({
	shot: { x: look.x, y: look.y, z: look.z, width },
	rig: { back: 0, high: 0, slide: 0, upright: false, at },
});

// The lead-in's own time at the show's t - its open held, the schools'
// logos up, till the picture is up out of black (`up`): never begun with
// the building still black under it. (Each frame, in order.) Seen already:
// held at its first look, the building's. And not begun at all while the
// city is on over it (`covered` - see city/CityFilm.tsx).
export const leadInTime = (
	plan: ShowPlan,
	t: number,
	up: boolean,
	covered = false,
): number => {
	const li = plan.leadIn;
	if (!li) {
		return t;
	}
	const start = li.seen ? seenFrom(li.calls) : 0;
	const hold = covered ? start : li.seen ? start : OPEN_HOLD;
	if ((covered || !up) && t - li.from > hold) {
		li.from = t - hold;
	}
	return Math.max(0, t - li.from);
};

export const showAim = (
	plan: ShowPlan,
	t: number,
	narrow: boolean,
	m?: Moment,
): LeadInAim => {
	if (plan.leadIn && m) {
		return leadInAim(
			plan.warm,
			plan.leadIn,
			Math.max(0, t - plan.leadIn.from),
			narrow,
			m,
		);
	}
	const i = Math.floor(Math.max(0, t) / LOOK_MS);
	const u = ease((Math.max(0, t) % LOOK_MS) / LOOK_MS);
	switch ((i + plan.lookFrom) % LOOKS) {
		case 0:
			return {
				shot: {
					x: lerp(MID - 8, MID + 8, u),
					width: narrow ? 130 : 150,
					y: narrow ? -30 : -20,
				},
				rig: MAIN_RIG,
			};
		case 1:
			return from(
				{ x: lerp(20, 74, u), y: COURT_H + 10, z: 22 },
				{ x: lerp(26, 68, u), y: -14, z: 16 },
				narrow ? 70 : 90,
			);
		default:
			// (From up behind the other basket, over the warm-ups, so nobody
			// gets between it and the stands.)
			return from(
				{ x: COURT_W + 8, y: COURT_H / 2 + lerp(7, -7, u), z: 25 },
				{ x: -20, y: COURT_H / 2, z: 12.5 },
				narrow ? 70 : 84,
			);
	}
};
