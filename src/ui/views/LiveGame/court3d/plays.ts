import type { ShotSaid } from "../../../../common/shotKinds.ts";
import { playTypeOdds } from "./nbaRates.ts";
import { PLAYBOOK, SPOTS, type PlaySource } from "./playbook.ts";

// THE PLAYBOOK, READ: each set parsed into steps a director can run, and the
// choice of which set a possession ran.
//
// The sim says who shot, from which zone, and who (if anyone) passed it to
// him. Those are the facts a set has to end in. So the court looks for sets
// with a scoring option that matches - a corner three off a kickout, a roll to
// the rim off a lob - and casts the five on the floor into its roles so that
// the real shooter and the real passer land in the right ones and everybody
// else plays a part his position can play. Then it picks among the ones that
// fit, weighted by how often each is run.

// A role in a set, 0 for "1" (usually the point guard) to 4 for "5".
export type Role = 0 | 1 | 2 | 3 | 4;
export type PlayZone = "rim" | "post" | "mid" | "three";
export type PlayCategory = PlaySource["cat"];
export type TurnoverKind =
	| "screen"
	| "lost"
	| "pass"
	| "charge"
	| "fiveSeconds"
	| "travel"
	| "shotClock"
	// (None of the sets' own: see howLost.ts)
	| "stepOut"
	| "backcourt"
	| "threeSeconds"
	| "doubleDribble";

export type PlayAction =
	| {
			type: "screen";
			who: Role[];
			for: Role;
			at: string[];
			kind: string;
			double: boolean;
	  }
	| { type: "dribble"; who: Role; to: string; kind: string }
	| { type: "move"; who: Role; to: string; style: string }
	| { type: "pass"; who: Role; to: Role; kind: string }
	| { type: "handoff"; who: Role; to: Role; get: boolean }
	| { type: "post"; who: Role; at: string; move: string };

export type PlayOption = {
	shooter: Role;
	zone: PlayZone;
	kind: string;
	at: string;
	// The step after which it is open.
	after: number;
	assist?: Role;
	// How the last pass is thrown, if it still has to be.
	pass?: string;
	playType: string;
	weight: number;
	// The read's own moves, after that step and before the shot.
	branch: PlayAction[];
	// Only for a team the game has ratings for (the reads a good team makes
	// - the extra pass).
	rated?: true;
};

export type PlayRisk = { step: number; who: Role; kind: TurnoverKind };

export type Play = {
	id: string;
	cat: PlayCategory;
	use: number;
	start: string[];
	ball: Role;
	needs: string[][];
	steps: PlayAction[][];
	options: PlayOption[];
	risks: PlayRisk[];
};

const role = (s: string | undefined): Role => {
	const n = Number(s) - 1;
	if (!Number.isInteger(n) || n < 0 || n > 4) {
		throw new Error(`Not a role: ${s}`);
	}
	return n as Role;
};

const spotName = (s: string | undefined): string => {
	if (s === undefined || !(s in SPOTS)) {
		throw new Error(`Not a spot: ${s}`);
	}
	return s;
};

export const parseAction = (text: string): PlayAction => {
	const [who, verb, a, b, c, d] = text.trim().split(/\s+/);
	switch (verb) {
		case "screen":
			return {
				type: "screen",
				who: who!.split("+").map(role),
				for: role(a),
				at: b!.split("+").map(spotName),
				kind: c ?? "ball",
				double: d === "double",
			};
		case "dribble":
			return {
				type: "dribble",
				who: role(who),
				to: spotName(a),
				kind: b ?? "",
			};
		case "move":
			return { type: "move", who: role(who), to: spotName(a), style: b ?? "" };
		case "pass":
			return { type: "pass", who: role(who), to: role(a), kind: b ?? "" };
		case "handoff":
			return {
				type: "handoff",
				who: role(who),
				to: role(a),
				get: b !== "fake",
			};
		case "post":
			return { type: "post", who: role(who), at: spotName(a), move: b ?? "" };
		default:
			throw new Error(`Not an action: ${text}`);
	}
};

const parseActions = (text: string): PlayAction[] =>
	text
		.split(";")
		.map((s) => s.trim())
		.filter((s) => s.length > 0)
		.map(parseAction);

const ZONES = new Set<string>(["rim", "post", "mid", "three"]);

const parseOption = (text: string): PlayOption => {
	const [head, branch] = text.split("|");
	const [shooter, zone, kind, at, after, assist, pass, playType, weight, only] =
		head!.trim().split(/\s+/);
	if (!ZONES.has(zone!)) {
		throw new Error(`Not a zone: ${text}`);
	}
	return {
		shooter: role(shooter),
		zone: zone as PlayZone,
		kind: kind!,
		at: spotName(at),
		after: Number(after),
		...(assist === "-" ? {} : { assist: role(assist) }),
		...(pass === "-" || pass === undefined ? {} : { pass }),
		playType: playType!,
		weight: Number(weight),
		branch: branch ? parseActions(branch) : [],
		...(only === "rated" ? { rated: true as const } : {}),
	};
};

const parseRisk = (text: string): PlayRisk => {
	const [step, who, kind] = text.trim().split(/\s+/);
	return { step: Number(step), who: role(who), kind: kind as TurnoverKind };
};

export const parsePlay = (src: PlaySource): Play => {
	const start = src.start.trim().split(/\s+/);
	if (start.length !== 5) {
		throw new Error(`${src.id}: five spots to start`);
	}
	const ball = start.findIndex((s) => s.endsWith("*"));
	return {
		id: src.id,
		cat: src.cat,
		use: src.use,
		start: start.map((s) => spotName(s.replace("*", ""))),
		ball: role(String(ball + 1)),
		needs: src.needs.split("|").map((s) =>
			s
				.trim()
				.split(/\s+/)
				.filter((n) => n !== "-"),
		),
		steps: src.steps.map(parseActions),
		options: src.options.map(parseOption),
		risks: src.risks.map(parseRisk),
	};
};

export const PLAYS: Play[] = PLAYBOOK.map(parsePlay);

// ---- casting ---------------------------------------------------------------

// One of the five on the floor: who, and his position as a rank from 0 (a
// point guard) to 8 (a center) - and, where the game rates him, how much of
// a creator he is (his handle, his feel for the game, his passing) and how
// well he shoots it from out there (0 to 1).
export type Cast = { pid: number; rank: number; make?: number; shoot?: number };

// The position each role is drawn for: 1 the point, 5 the center.
const ROLE_RANK = [0, 2, 4, 6, 8];
const BIG_NEEDS = new Set([
	"rollMan",
	"popBig",
	"rimRunner",
	"lobThreat",
	"postScorer",
	"handoffBig",
	"big",
	"stretchBig",
	"rebounder",
]);

// The roles that run the set with the ball in their hands, and those that
// space the floor for it.
const MAKE_NEEDS = new Set(["ballHandler", "isoScorer", "passer"]);
const SHOOT_NEEDS = new Set(["shooter", "spacer", "offBallShooter"]);
// What being a creator is worth in a role that runs the set - the man the
// offense goes through has the ball in his hands - and a shooter's touch in
// a role that spaces the floor (cost, from a middling one).
const MAKE_K = 1.6;
const MAKE_MID = 0.55;
const SHOOT_K = 0.7;
const SHOOT_MID = 0.5;

// How badly a player of this rank fits a role: a center bringing it up, a
// point guard rolling to the rim - and, rated, the man who makes the team go
// with the ball anywhere but in his hands. (What each role of a set needs,
// read off its list once a set: see needsOf.)
type RoleNeeds = {
	handler: boolean;
	big: boolean;
	make: boolean;
	shoot: boolean;
};
const roleNeeds = new WeakMap<Play, RoleNeeds[]>();
const needsOf = (play: Play): RoleNeeds[] => {
	let got = roleNeeds.get(play);
	if (!got) {
		got = ROLE_RANK.map((_, r) => {
			const needs = play.needs[r] ?? [];
			return {
				handler: needs.includes("ballHandler"),
				big: needs.some((n) => BIG_NEEDS.has(n)),
				make: r === play.ball || needs.some((n) => MAKE_NEEDS.has(n)),
				shoot: needs.some((n) => SHOOT_NEEDS.has(n)),
			};
		});
		roleNeeds.set(play, got);
	}
	return got;
};
const roleCost = (need: RoleNeeds, r: Role, c: Cast): number => {
	const { rank } = c;
	let cost = Math.abs(rank - ROLE_RANK[r]!) * 0.3;
	if (need.handler) {
		cost += Math.max(0, rank - 3) * 0.55;
	}
	if (need.big) {
		cost += Math.max(0, 5 - rank) * 0.5;
	}
	if (c.make !== undefined && need.make) {
		cost += (MAKE_MID - c.make) * MAKE_K;
	}
	if (c.shoot !== undefined && need.shoot) {
		cost += (SHOOT_MID - c.shoot) * SHOOT_K;
	}
	return cost;
};

const ROLES: Role[] = [0, 1, 2, 3, 4];
const PERMS: Role[][] = (() => {
	const out: Role[][] = [];
	const walk = (left: Role[], acc: Role[]) => {
		if (left.length === 0) {
			out.push(acc);
		}
		for (const r of left) {
			walk(
				left.filter((x) => x !== r),
				[...acc, r],
			);
		}
	};
	walk([0, 1, 2, 3, 4], []);
	return out;
})();

// The cheapest way to put the five in the play's roles with some of them
// pinned to a role already - and, if given, what else it costs to put a man
// in a role (how far he has to go to get to it, say). Returns the pid in
// each role.
export const castPlay = (
	play: Play,
	five: Cast[],
	pinned: Map<number, Role>,
	extra?: (pid: number, r: Role) => number,
): { roles: number[]; cost: number } | undefined => {
	if (five.length !== 5) {
		return undefined;
	}
	for (let k = 0; k < 5; k++) {
		pinAt[k] = pinned.get(five[k]!.pid) ?? NO_PIN;
	}
	const perm = extra ? bestCast(play, five, extra) : castPinned(play, five);
	return perm < 0 ? undefined : { roles: rolesOf(perm, five), cost: castCost };
};
// (Where each of the five is pinned - NO_PIN, not - for the cast being
// worked out, and what it came to cost: read there and then, never kept.)
const NO_PIN = 5;
const pinAt = [NO_PIN, NO_PIN, NO_PIN, NO_PIN, NO_PIN];
let castCost = 0;
// The five cast the cheapest way with them pinned as `pinAt` says: which of
// PERMS (-1, none will do), its cost in castCost.
const castPinned = (play: Play, five: Cast[]): number => {
	// The same five, pinned the same way, cast the same: kept (a line is
	// staged some ten ways before one is kept - see Director.onTime - and a
	// lineup is on for many trips: a cast worked out a hundred thousand
	// times a part, nine in ten of them one worked out already). Found by
	// who they are and where they are pinned - a number made of them, not a
	// string made each time - then each kept checked: who, how rated, where
	// pinned.
	let key = 2166136261;
	for (let k = 0; k < 5; k++) {
		const p = five[k]!;
		key = Math.imul(key ^ (p.pid | 0), 16777619);
		key = Math.imul(key ^ pinAt[k]!, 16777619);
	}
	let kept = casts.get(play);
	if (!kept) {
		kept = new Map();
		casts.set(play, kept);
	}
	const rows = kept.get(key);
	if (rows) {
		for (let at = 0; at < rows.length; at += ROW) {
			if (sameRated(rows, at, five) && samePinned(rows, at)) {
				castCost = rows[at + 26]!;
				return rows[at + 25]!;
			}
		}
	}
	const best = bestCast(play, five);
	if (castsKept >= CASTS_KEPT) {
		casts = new WeakMap();
		castsKept = 0;
		kept = new Map();
		casts.set(play, kept);
	}
	let row = kept.get(key);
	if (!row) {
		row = [];
		kept.set(key, row);
	}
	for (const p of five) {
		row.push(p.pid, p.rank, p.make, p.shoot);
	}
	for (let k = 0; k < 5; k++) {
		row.push(pinAt[k]);
	}
	row.push(best, castCost);
	castsKept += 1;
	return best;
};
// (Who each of the five is and how he is rated, as kept at `at`: the same
// to the bit.)
const sameRated = (
	rows: (number | undefined)[],
	at: number,
	five: Cast[],
): boolean => {
	for (let k = 0; k < 5; k++) {
		const p = five[k]!;
		const i = at + 4 * k;
		if (
			!Object.is(rows[i], p.pid) ||
			!Object.is(rows[i + 1], p.rank) ||
			!Object.is(rows[i + 2], p.make) ||
			!Object.is(rows[i + 3], p.shoot)
		) {
			return false;
		}
	}
	return true;
};
// (And each pinned where it was kept pinned.)
const samePinned = (rows: (number | undefined)[], at: number): boolean => {
	for (let k = 0; k < 5; k++) {
		if (rows[at + 20 + k] !== pinAt[k]) {
			return false;
		}
	}
	return true;
};
// Kept, so many at most - then all let go of, and kept afresh. Each cast a
// row of numbers: the five as rated (pid, rank, make, shoot), where each was
// pinned, which way of casting them was best (one of PERMS; -1, none) and
// what it cost.
const CASTS_KEPT = 4096;
const ROW = 27;
let casts = new WeakMap<Play, Map<number, (number | undefined)[]>>();
let castsKept = 0;
// The pid in each role, cast the way PERMS[perm] puts the five.
const rolesOf = (perm: number, five: Cast[]): number[] => {
	const ways = PERMS[perm]!;
	const roles = [0, 0, 0, 0, 0];
	for (let k = 0; k < 5; k++) {
		roles[ways[k]!] = five[k]!.pid;
	}
	return roles;
};
const costs: number[] = [];
const bestCast = (
	play: Play,
	five: Cast[],
	extra?: (pid: number, r: Role) => number,
): number => {
	// What each man costs in each role, and the role he is pinned to: worked
	// out once, not once for every way of casting them.
	const need = needsOf(play);
	for (let k = 0; k < 5; k++) {
		const p = five[k]!;
		for (const r of ROLES) {
			costs[k * 5 + r] = roleCost(need[r]!, r, p) + (extra?.(p.pid, r) ?? 0);
		}
	}
	let best = -1;
	castCost = 0;
	for (let i = 0; i < PERMS.length; i++) {
		const perm = PERMS[i]!;
		let cost = 0;
		let ok = true;
		for (let k = 0; k < 5; k++) {
			const r = perm[k]!;
			const pin = pinAt[k]!;
			if (pin !== NO_PIN && pin !== r) {
				ok = false;
				break;
			}
			cost += costs[k * 5 + r]!;
		}
		if (ok && (best < 0 || cost < castCost)) {
			best = i;
			castCost = cost;
		}
	}
	return best;
};

// ---- choosing ----------------------------------------------------------------

export type Called<X> = {
	play: Play;
	pick: X;
	// The pid in each role.
	roles: number[];
	// 1 as drawn, -1 mirrored side to side.
	mirror: 1 | -1;
	// Run to that side for where its shot is to be taken from (see
	// ShotCall.spot), not either way.
	sided?: true;
};

const choose = <X>(
	rng: () => number,
	cands: {
		play: Play;
		pick: X;
		roles: number[];
		w: number;
		mirror?: 1 | -1;
	}[],
): Called<X> | undefined => {
	const c = drawn(rng, cands);
	if (!c) {
		return undefined;
	}
	const either: 1 | -1 = rng() < 0.5 ? 1 : -1;
	const { mirror, ...rest } = c;
	return mirror === undefined
		? { ...rest, mirror: either }
		: { ...rest, mirror, sided: true };
};
// One of them, each as likely as it weighs - of those `only` has, if given.
const drawn = <C extends { w: number }>(
	rng: () => number,
	cands: C[],
	only?: (c: C) => boolean,
): C | undefined => {
	let total = 0;
	let last: C | undefined;
	for (const c of cands) {
		if (!only || only(c)) {
			total += c.w;
			last = c;
		}
	}
	if (!(total > 0)) {
		return undefined;
	}
	let r = rng() * total;
	for (const c of cands) {
		if (!only || only(c)) {
			r -= c.w;
			if (r <= 0) {
				return c;
			}
		}
	}
	return last;
};

// A shot whose spot is known already (see ShotCall.spot): the sets whose
// own shot is taken nearest it, by far the likeliest - within about this
// far (feet) of it - and either way round when it is as near one way as the
// other (within so much).
const SPOT_REACH = 5;
const SPOT_FLOOR = 0.01;
const SPOT_EVEN = 1;

// Fit is worth a lot: a set that needs a stretch big is a poor choice for a
// lineup without one.
const fitWeight = (cost: number) => Math.exp(-1.1 * cost);

export type ShotCall = {
	// Categories to look in, each with how much it is preferred.
	cats: Partial<Record<PlayCategory, number>>;
	zone: PlayZone;
	shooter: number;
	// The passer the sim credited, if it did.
	assist?: number;
	// A make the sim credited to nobody: he got it himself.
	unassisted?: boolean;
	// Off a pass, whoever threw it (a miss staged the way his makes come).
	assisted?: boolean;
	// Whoever has the ball, when the set must start from him (a break).
	holder?: number;
	five: Cast[];
	// How many times as often as most he gets it going one-on-one, his
	// teammates cleared out of his way: a star, more (see isoFor in
	// director.ts).
	iso?: number;
	// How much of a creator the shooter is (0 to 1, where the game rates him):
	// the man the offense runs through gets his shots off his own handle -
	// the pick-and-roll, one-on-one - far more than off a catch.
	make?: number;
	// Where the shot is to be taken from, when that is known already (the
	// game's own spot for it - see common/shotSpots.ts): how far (feet) a
	// set's spot of that name is from it, run each way round.
	spot?: (name: string, mirror: 1 | -1) => number;
	// What shot it is, where the game says (see common/shotKinds.ts).
	what?: ShotSaid;
};

// How well a set's shot goes with the one it is said to be, 1 at the best: a
// hook or a fadeaway comes off a post-up before anything else, a floater or a
// layup off the way in, a jumper off neither.
const goesWith = (o: PlayOption, what: ShotSaid | undefined): number => {
	if (what === undefined || (o.zone !== "post" && o.zone !== "mid")) {
		return 1;
	}
	const up = o.playType === "Postup";
	const away = o.kind === "fadeaway";
	switch (what) {
		case "hook":
			return up ? (away ? 0.6 : 1) : o.kind === "hook" ? 0.6 : 0.1;
		case "fade":
			return away ? 1 : up ? 0.8 : o.kind === "floater" ? 0.05 : 0.25;
		case "floater":
			return up || away ? 0.03 : o.kind === "floater" ? 1 : 0.4;
		case "layup":
			return up ? 0.2 : away ? 0.03 : 1;
		default:
			return up || away ? 0.15 : 1;
	}
};

// A shooter's play types, for how much of a creator he is: off the ball
// screen with it in his hands, rather than spotting up or coming off screens
// for a catch (times this, from none of it to all of it).
const creatorTilt = (type: string, make: number | undefined): number => {
	if (make === undefined) {
		return 1;
	}
	switch (type) {
		case "PRBallHandler":
			return 0.45 + 2.1 * make;
		case "Spotup":
			return 1.6 - 1.25 * make;
		case "OffScreen":
		case "Handoff":
			return 1.3 - 0.8 * make;
		default:
			return 1;
	}
};

// (The ways of pinning the shooter, the passer and the man with the ball to a
// play's roles, for callShot, a number each - see castKey: which play each
// was last cast for - counted as they are looked at - and how.)
const castKey = (
	shooterAs: Role,
	assistAs: Role | undefined,
	holder: boolean,
) =>
	shooterAs +
	5 * (assistAs === undefined ? 0 : assistAs + 1) +
	(holder ? 30 : 0);
const castFor = new Float64Array(60);
const castAs = new Int16Array(60);
const castAt = new Float64Array(60);
let playsLooked = 0;
type ShotCand = {
	play: Play;
	pick: PlayOption;
	// (Which of PERMS the five are cast in.)
	perm: number;
	w: number;
	mirror: 1 | -1 | undefined;
	near: number;
	with: number;
};
export const callShot = (
	rng: () => number,
	call: ShotCall,
	plays: Play[] = PLAYS,
): Called<PlayOption> | undefined => {
	const { five } = call;
	const cands: ShotCand[] = [];
	for (const play of plays) {
		const catW = call.cats[play.cat] ?? 0;
		if (catW <= 0) {
			continue;
		}
		playsLooked += 1;
		for (const o of play.options) {
			if (o.zone !== call.zone || (o.rated && call.make === undefined)) {
				continue;
			}
			if (call.assist !== undefined && o.assist === undefined) {
				continue;
			}
			if (call.unassisted && o.assist !== undefined) {
				continue;
			}
			if (call.assisted && o.assist === undefined) {
				continue;
			}
			// Who is pinned to what: the shooter to his role, the passer to
			// his, the man with the ball to the play's ball role - the holder
			// on one of them only if that is the role he already has. Kept as
			// the roles themselves, and the five cast once for each way of
			// pinning them.
			const assist =
				call.assist !== undefined && o.assist !== undefined
					? call.assist
					: undefined;
			if (
				assist !== undefined &&
				(o.assist === o.shooter || assist === call.shooter)
			) {
				continue;
			}
			let shooterAs: Role = o.shooter;
			let assistAs = o.assist;
			let holderToo = false;
			if (call.holder !== undefined) {
				const prior =
					call.holder === call.shooter
						? shooterAs
						: call.holder === assist
							? assistAs
							: undefined;
				if (prior !== undefined && prior !== play.ball) {
					continue;
				}
				if (call.holder === call.shooter) {
					shooterAs = play.ball;
				} else if (call.holder === assist) {
					assistAs = play.ball;
				} else {
					holderToo = true;
				}
			}
			const key = castKey(
				shooterAs,
				assist === undefined ? undefined : assistAs,
				holderToo,
			);
			if (castFor[key] !== playsLooked) {
				castFor[key] = playsLooked;
				castAs[key] = -1;
				if (five.length === 5) {
					for (let k = 0; k < 5; k++) {
						const { pid } = five[k]!;
						pinAt[k] =
							holderToo && pid === call.holder
								? play.ball
								: assist !== undefined && pid === assist
									? assistAs!
									: pid === call.shooter
										? shooterAs
										: NO_PIN;
					}
					castAs[key] = castPinned(play, five);
					castAt[key] = castCost;
				}
			}
			const perm = castAs[key]!;
			if (perm < 0) {
				continue;
			}
			let near = 1;
			let mirror: 1 | -1 | undefined;
			if (call.spot) {
				const d1 = call.spot(o.at, 1);
				const d2 = call.spot(o.at, -1);
				near = SPOT_FLOOR + Math.exp(-((Math.min(d1, d2) / SPOT_REACH) ** 2));
				if (Math.abs(d1 - d2) > SPOT_EVEN) {
					mirror = d1 < d2 ? 1 : -1;
				}
			}
			const goes = goesWith(o, call.what);
			const w =
				catW * play.use * o.weight * fitWeight(castAt[key]!) * near * goes;
			cands.push({ play, pick: o, perm, w, mirror, near, with: goes });
		}
	}
	if (call.cats.break !== undefined || cands.length === 0) {
		return shotCalled(rng, cands, five);
	}
	// How it was scored first - a pick-and-roll, a cut, a post-up, a catch
	// on the perimeter - at the rate the league scores that way from there
	// (see nbaRates.ts); then a set that scores it that way. Not a break, or
	// an early look before the defense is set, unless that is what this is;
	// not a putback, which is its own line.
	const assisted =
		call.assist !== undefined || call.assisted
			? true
			: call.unassisted
				? false
				: undefined;
	const rank = five.find((c) => c.pid === call.shooter)?.rank ?? 4;
	// (Each way of scoring there is among them, and how near the spot the
	// nearest set that scores it that way.)
	const types: { pick: string; near: number; with: number; w: number }[] = [];
	for (const c of cands) {
		const k = c.pick.playType;
		const had = types.find((x) => x.pick === k);
		if (had) {
			had.near = Math.max(had.near, c.near);
			had.with = Math.max(had.with, c.with);
		} else {
			types.push({ pick: k, near: c.near, with: c.with, w: 0 });
		}
	}
	for (const x of types) {
		const k = x.pick;
		x.w =
			(k === "Transition" && call.cats.early === undefined) || k === "Putback"
				? 0
				: playTypeOdds(k, call.zone, assisted, rank) *
					(k === "Isolation" ? (call.iso ?? 1) : 1) *
					creatorTilt(k, call.make) *
					x.with *
					// (A way of scoring it with no set's shot near the spot, a
					// poor one.)
					(call.spot ? x.near : 1);
	}
	const type = drawn(rng, types)?.pick;
	if (type === undefined) {
		return shotCalled(rng, cands, five);
	}
	// (Either way up, drawn for a way of scoring as for a set - for nothing,
	// but the draws after it come out as they always have.)
	rng();
	return shotCalled(rng, cands, five, (c) => c.pick.playType === type);
};
// The set one of them calls, the five cast in it (see choose).
const shotCalled = (
	rng: () => number,
	cands: ShotCand[],
	five: Cast[],
	only?: (c: ShotCand) => boolean,
): Called<PlayOption> | undefined => {
	const c = drawn(rng, cands, only);
	if (!c) {
		return undefined;
	}
	const either: 1 | -1 = rng() < 0.5 ? 1 : -1;
	const { play, pick, mirror } = c;
	const roles = rolesOf(c.perm, five);
	return mirror === undefined
		? { play, pick, roles, mirror: either }
		: { play, pick, roles, mirror, sided: true };
};

export type TurnoverCall = {
	cats: Partial<Record<PlayCategory, number>>;
	victim: number;
	// How likely each way of losing it is.
	kinds: Partial<Record<TurnoverKind, number>>;
	holder?: number;
	five: Cast[];
};

export const callTurnover = (
	rng: () => number,
	call: TurnoverCall,
	plays: Play[] = PLAYS,
): Called<PlayRisk> | undefined => {
	const cands: { play: Play; pick: PlayRisk; roles: number[]; w: number }[] =
		[];
	for (const play of plays) {
		const catW = call.cats[play.cat] ?? 0;
		if (catW <= 0) {
			continue;
		}
		for (const risk of play.risks) {
			const kindW = call.kinds[risk.kind] ?? 0;
			if (kindW <= 0) {
				continue;
			}
			const pinned = new Map<number, Role>([[call.victim, risk.who]]);
			if (call.holder !== undefined && call.holder !== call.victim) {
				pinned.set(call.holder, play.ball);
			} else if (call.holder === call.victim && risk.who !== play.ball) {
				continue;
			}
			const cast = castPlay(play, call.five, pinned);
			if (!cast) {
				continue;
			}
			cands.push({
				play,
				pick: risk,
				roles: cast.roles,
				w: catW * play.use * fitWeight(cast.cost),
			});
		}
	}
	// How it goes wrong first, at the rate it goes wrong in the league - not
	// at the rate the playbook happens to list it - then a set it can go wrong
	// in that way.
	const kinds = [...new Set(cands.map((c) => c.pick.kind))];
	const kind = choose(
		rng,
		kinds.map((k) => ({
			play: cands[0]!.play,
			pick: k,
			roles: [],
			w: call.kinds[k] ?? 0,
		})),
	)?.pick;
	return choose(
		rng,
		cands.filter((c) => c.pick.kind === kind),
	);
};

// Any set at all, by how often it is run - for a possession that ends in a
// foul away from the shot.
export const callAny = (
	rng: () => number,
	call: {
		cats: Partial<Record<PlayCategory, number>>;
		five: Cast[];
		holder?: number;
		// How much more (or less) likely each set is than its usage says.
		favor?: (play: Play) => number;
	},
	plays: Play[] = PLAYS,
): Called<undefined> | undefined => {
	const cands: { play: Play; pick: undefined; roles: number[]; w: number }[] =
		[];
	for (const play of plays) {
		const catW = call.cats[play.cat] ?? 0;
		if (catW <= 0) {
			continue;
		}
		const pinned = new Map<number, Role>();
		if (call.holder !== undefined) {
			pinned.set(call.holder, play.ball);
		}
		const cast = castPlay(play, call.five, pinned);
		if (cast) {
			cands.push({
				play,
				pick: undefined,
				roles: cast.roles,
				w:
					catW *
					play.use *
					fitWeight(cast.cost) *
					(call.favor ? call.favor(play) : 1),
			});
		}
	}
	return choose(rng, cands);
};

// ---- following a set on paper ---------------------------------------------------

// Who has the ball after an action, given who had it before.
export const holderAfter = (a: PlayAction, holder: Role): Role => {
	if (a.type === "pass" && a.who === holder) {
		return a.to;
	}
	if (a.type === "handoff" && a.get && a.who === holder) {
		return a.to;
	}
	return holder;
};

// Where everybody stands, and who has the ball, after the first `n` steps and
// then some extra actions - what the court will act out, worked on paper.
export const walkPlay = (
	play: Play,
	n: number,
	extra: PlayAction[] = [],
): { at: string[]; holder: Role } => {
	const at = [...play.start];
	let holder = play.ball;
	const apply = (a: PlayAction) => {
		if (a.type === "dribble" || a.type === "move") {
			at[a.who] = a.to;
		} else if (a.type === "post") {
			at[a.who] = a.at;
		} else if (a.type === "screen") {
			a.who.forEach((w, k) => {
				at[w] = a.at[k] ?? a.at[0]!;
			});
		} else if (a.type === "handoff") {
			if (a.get) {
				at[a.to] = at[a.who]!;
			}
		}
		holder = holderAfter(a, holder);
	};
	for (const step of play.steps.slice(0, n)) {
		for (const a of step) {
			apply(a);
		}
	}
	for (const a of extra) {
		apply(a);
	}
	return { at, holder };
};

export const spotXY = (name: string): readonly [number, number] =>
	SPOTS[name] ?? [0, 20];

// ATTACKING THE CLOSEOUT. A spot-up man doesn't only shoot it: caught on the
// arc with his man flying out at him, he puts it on the floor - all the way
// to the rim, into a floater, or a dribble in for a pull-up - a spot-up all
// the same. Every catch-and-shoot spot-up three in the book can go each of
// these ways too, off the pass or (driving past his man on his own) not.
const closeouts = (play: Play): PlayOption[] => {
	const out: PlayOption[] = [];
	for (const o of play.options) {
		if (
			o.playType !== "Spotup" ||
			o.zone !== "three" ||
			o.kind !== "catch_and_shoot" ||
			o.assist === undefined ||
			o.branch.length > 0 ||
			walkPlay(play, o.after + 1).holder !== o.assist
		) {
			continue;
		}
		const [x] = spotXY(o.at);
		const side = x < 0 ? "L" : "R";
		const pass: PlayAction = {
			type: "pass",
			who: o.assist,
			to: o.shooter,
			kind: o.pass ?? "kickout",
		};
		const reads: [PlayZone, string, string][] = [
			["rim", "layup", "rim"],
			["post", "floater", Math.abs(x) >= 18 ? `${side}_float` : `${side}_lane`],
			[
				"mid",
				"pull_up",
				Math.abs(x) >= 18 ? `${side}_mid_wing` : `${side}_elbow`,
			],
		];
		for (const [zone, kind, at] of reads) {
			const own: PlayOption = {
				shooter: o.shooter,
				zone,
				kind,
				at,
				after: o.after,
				playType: o.playType,
				weight: o.weight / 2,
				branch: [
					pass,
					{ type: "dribble", who: o.shooter, to: at, kind: "attack" },
				],
			};
			out.push({ ...own, assist: o.assist }, own);
		}
	}
	return out;
};
for (const p of PLAYS) {
	p.options.push(...closeouts(p));
}
