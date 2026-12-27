import type { CourtTimeline } from "../director.ts";
import { tensionAt } from "../evaluate.ts";
import { type ArenaSound, arenaSoundOf } from "./arena.ts";
import type { SoundEra } from "./bank.ts";
import { COURT_H, endX } from "../geometry.ts";
import { HOME, crowdOf, flightAt, possAt, runAt } from "./crowd.ts";
import { TITLE_AT } from "../titleTimes.ts";
import { hash01 } from "./mix.ts";
import { stopAt, stopsOf } from "./stops.ts";
import { clipTill } from "../withinShot.ts";

// WHAT THE BUILDING PLAYS: the arena's own music, the way an NBA game
// operations crew runs it. Loud in a timeout and between periods (and
// through the warm-ups, and after a home win); a snatch of something in a
// dead ball; and in live play, once a team is set up in the half court, a
// beat under most of the possessions - the home team's to a groove, the
// road team's to "DE-FENSE", late in a close one every time - cut
// the moment the shot goes up. (Of 13 broadcasts, 11 cities, none has less
// than four in five of its five-second stretches of play with a beat, an organ
// or a chant somewhere in it; most have it nearly all the time.) Read off the
// timeline like everything else (see crowd.ts); the same for the device and a
// film.

export type MusicKind =
	| "musicBreak"
	| "musicDead"
	| "musicOffense"
	| "musicDefense"
	// The hit after a big home basket.
	| "musicSting"
	// And what the crowd takes up by itself: the star at the line, a shot
	// that hit nothing, the defense late in a close one.
	| "chantMvp"
	| "chantAir"
	| "chantDefense";
export const MUSIC_KINDS: MusicKind[] = [
	"musicBreak",
	"musicDead",
	"musicOffense",
	"musicDefense",
	"musicSting",
	"chantMvp",
	"chantAir",
	"chantDefense",
];
// (Out of the stands, not the building's speakers.)
export const CHANTS: ReadonlySet<MusicKind> = new Set<MusicKind>([
	"chantMvp",
	"chantAir",
	"chantDefense",
]);
export type MusicLevels = Record<MusicKind, number>;
export const noMusic = (): MusicLevels => ({
	musicBreak: 0,
	musicDead: 0,
	musicOffense: 0,
	musicDefense: 0,
	musicSting: 0,
	chantMvp: 0,
	chantAir: 0,
	chantDefense: 0,
});

const smooth = (u: number) => {
	const v = Math.min(1, Math.max(0, u));
	return v * v * (3 - 2 * v);
};
// Up from `a` over `up` ms, down to nothing by `b` over `down` ms.
const window01 = (t: number, a: number, b: number, up: number, down: number) =>
	Math.min(smooth((t - a) / up), smooth((b - t) / down));

// A timeout, the break between periods: in once the whistle has gone, out
// as they walk back on.
const BREAK_IN = 1200;
const BREAK_UP = 300;
const BREAK_OUT = 2500;
const BREAK_LEVEL = 0.9;
// A dead ball long enough for a snatch of music (ms) - not at the line, where
// the building goes quiet for the shooter - and only some of those: most
// whistles on a broadcast have nothing after them but the crowd (none of the
// first 17 of a night in Boston).
const DEAD_LEAST = 4000;
const DEAD_SHARE = 0.25;
// (One this long - the officials at the monitor, a man down - always.)
const DEAD_LONG = 10_000;
const DEAD_IN = 600;
const DEAD_UP = 200;
const DEAD_OUT = 1000;
const DEAD_LEVEL = 0.9;
// A side set up in the half court this long after it got the ball: the beat
// drops, and is cut this quickly when the shot goes up.
const SET_UP: Record<"musicOffense" | "musicDefense", number> = {
	musicOffense: 1800,
	musicDefense: 2000,
};
const PLAY_UP = 120;
const PLAY_CUT = 300;
// Under so many of its possessions - the defense's more the tighter it is
// late.
const OFFENSE_SHARE = 0.95;
const DEFENSE_SHARE = 0.95;
const DEFENSE_SHARE_LATE = 0.1;
// (So many of those the crowd's own, nothing out of the speakers: more, late.)
const CROWDS_OWN = 0.1;
const CROWDS_OWN_LATE = 0.3;
// The warm-ups. And once it is over: after a home win its loudest, down while
// a trophy is given on the floor and up again as it is lifted; after a loss,
// something quiet to go home to, later (ms after it is won).
const WARMUP_LEVEL = 0.75;
const WIN_AFTER = 2500;
const LOSS_AFTER = 7000;
const LOSS_LEVEL = 0.4;
const GIVEN_LEVEL = 0.45;
const GIVEN_EASE = 1200;

const AT_LINE = new Set(["ft", "missFt"]);

// THE ORGANIST: in an old barn every long dead ball's; in today's arenas
// (TD Garden, Staples Center) one in so many - a riff ("Charge!") where a
// snatch of the sound system's music would be.
// (Which ones: the same on every device. How many, and in which arenas at all:
// see arena.ts.)
const organs = (a: number, arena: ArenaSound) => {
	let h = Math.imul(Math.round(a) ^ 0x2c1b3c6d, 0x297a2d39);
	h ^= h >>> 15;
	return arena.organ > 0 && (h >>> 0) % arena.organ === 0;
};

// (Whether today's arena puts anything in a dead ball at all.)
const plays = (a: number, b: number, arena: ArenaSound) =>
	b - a >= DEAD_LONG || hash01(a, 83) < DEAD_SHARE * arena.dead;

// THE HIT AFTER A BIG ONE at home - a slam, one through contact, a three
// with the building already up, a shot sent back: an air horn, the band, the
// organ running up - so soon after it (ms), over in a couple of seconds,
// cut if the other side is up the floor and shooting by then; not after
// every one, nor so soon after the last.
const STING_AFTER = [280, 650] as const;
const STING_MS = 2700;
const STING_APART = 14_000;
const STING_OUT = 250;
const STING_SHARE = { dunk: 0.75, andOne: 0.65, three: 0.3, block: 0.45 };
// (More likely with each of theirs in a row before it, and late.)
const STING_RUN = 0.2;
const STING_LATE = 0.3;
// "M-V-P": the home side's top scorer at the line, on a big night - this
// many points, and nobody of theirs with more.
const MVP_POINTS = 24;
const MVP_IN = 500;
const MVP_UP = 900;
const MVP_OUT = 400;
// "AIR - BALL": the road team's shot that touched nothing (not from so far
// out, feet, that nobody thought it would): the crowd on him a moment later,
// a couple of times round.
const AIR_AFTER = 900;
const AIR_MS = 5200;
const AIR_UP = 350;
const AIR_OUT = 900;
const AIR_FROM = 34;

// Something said over what is going on in the game, from when to when.
type Said = {
	a: number;
	b: number;
	kind: "musicSting" | "chantMvp" | "chantAir";
	up: number;
	down: number;
	level: number;
};

const saidOf = (
	tl: CourtTimeline,
	breaks: [number, number][],
	arena: ArenaSound,
): Said[] => {
	const crowd = crowdOf(tl);
	const over = tl.beats.findLast((b) => b.type === "gameOver")?.actionStart;
	const out: Said[] = [];
	// The stings.
	let last = -Infinity;
	for (const f of tl.fx) {
		const what =
			f.kind === "block" ? "block" : f.kind === "roar" ? f.what : undefined;
		if (!what || f.team !== HOME || (over !== undefined && f.t >= over)) {
			continue;
		}
		const share =
			STING_SHARE[what] * arena.sting +
			STING_RUN * Math.max(0, runAt(tl, f.t + 1) - 1) +
			STING_LATE * tensionAt(tl, f.t);
		if (f.t - last < STING_APART || hash01(f.t, 81) >= share) {
			continue;
		}
		const a =
			f.t +
			STING_AFTER[0] +
			(STING_AFTER[1] - STING_AFTER[0]) * hash01(f.t, 82);
		const shot = crowd.flights.find((x) => x.t0 > a)?.t0 ?? Infinity;
		const b = Math.min(a + STING_MS, shot);
		if (b - a > 1000) {
			last = f.t;
			out.push({
				a,
				b,
				kind: "musicSting",
				up: 1,
				down: STING_OUT,
				level: 0.8 + 0.2 * tensionAt(tl, f.t),
			});
		}
	}
	// The star at the line.
	const points = new Map<number, number>();
	const baskets = tl.fx.filter(
		(f) => f.kind === "cheer" && f.team === HOME && f.pid !== undefined,
	);
	let k = 0;
	for (const beat of tl.beats) {
		if (!AT_LINE.has(beat.type)) {
			continue;
		}
		for (; k < baskets.length && baskets[k]!.t < beat.preStart; k++) {
			const f = baskets[k]!;
			const from = flightAt(tl, f.t);
			points.set(
				f.pid!,
				(points.get(f.pid!) ?? 0) + (from?.made && from.three ? 3 : 2),
			);
		}
		if (possAt(tl, beat.actionStart) !== HOME) {
			continue;
		}
		const pid = crowd.flights.find(
			(f) => f.free && f.t0 >= beat.preStart && f.t0 <= beat.end,
		)?.pid;
		const his = pid === undefined ? 0 : (points.get(pid) ?? 0);
		const most = Math.max(0, ...points.values());
		if (pid !== undefined && beat.type === "ft") {
			points.set(pid, his + 1);
		}
		if (his < MVP_POINTS || his < most) {
			continue;
		}
		out.push({
			a: beat.preStart + MVP_IN,
			b: beat.end,
			kind: "chantMvp",
			up: MVP_UP,
			down: MVP_OUT,
			level: 0.8,
		});
	}
	// One that hit nothing.
	for (const f of crowd.flights) {
		if (
			f.team === HOME ||
			f.made ||
			f.free ||
			f.touches > 0 ||
			!f.from ||
			Math.min(
				Math.hypot(f.from.x - endX(0), f.from.y - COURT_H / 2),
				Math.hypot(f.from.x - endX(1), f.from.y - COURT_H / 2),
			) > AIR_FROM ||
			tl.fx.some(
				(x) => x.kind === "block" && x.t > f.t0 - 300 && x.t <= f.t1 + 300,
			)
		) {
			continue;
		}
		out.push({
			a: f.t1 + AIR_AFTER,
			b: f.t1 + AIR_AFTER + AIR_MS,
			kind: "chantAir",
			up: AIR_UP,
			down: AIR_OUT,
			level: 0.9,
		});
	}
	// ONE THING AT A TIME: none once a break's music is in, nor over the last
	// one.
	out.sort((x, y) => x.a - y.a);
	const kept: Said[] = [];
	for (const s of out) {
		// (Over with the clip it is said in.)
		s.b = Math.min(s.b, clipTill(tl.clips, s.a));
		const cut = breaks.find(([a, b]) => b > s.a && a + BREAK_IN < s.b);
		if (cut) {
			s.b = cut[0] + BREAK_IN;
		}
		if (s.b - s.a > 1000 && s.a >= (kept.at(-1)?.b ?? -Infinity)) {
			kept.push(s);
		}
	}
	return kept;
};

type MusicPlan = {
	arena: ArenaSound;
	breaks: [number, number][];
	dead: [number, number][];
	// The dead balls today's organist has (see organs), and those with
	// anything in them.
	organ: boolean[];
	plays: boolean[];
	// Every shot in play, whosever; and when each that missed came off.
	shots: number[];
	misses: number[];
	// Over all of it but a break's: in order, one at a time.
	said: Said[];
};
const plans = new WeakMap<CourtTimeline, MusicPlan>();
const planOf = (tl: CourtTimeline, arena: ArenaSound): MusicPlan => {
	let plan = plans.get(tl);
	if (plan?.arena === arena) {
		return plan;
	}
	const crowd = crowdOf(tl);
	const breaks = crowd.breaks;
	const lines = tl.beats
		.filter((b) => AT_LINE.has(b.type))
		.map((b) => [b.preStart, b.end] as const);
	const overlaps = (
		a: number,
		b: number,
		list: readonly (readonly [number, number])[],
	) => list.some(([c, d]) => c < b && d > a);
	const said = saidOf(tl, breaks, arena);
	const dead = stopsOf(tl)
		.filter(
			([a, b]) =>
				b - a >= DEAD_LEAST &&
				!overlaps(a, b, breaks) &&
				!overlaps(a, b, lines),
		)
		.map(([a, b]): [number, number] => {
			// (In once anything said over the start of it is over.)
			const s = said.find((x) => x.a < a + DEAD_IN && x.b > a);
			return [s ? Math.max(a, s.b - DEAD_IN) : a, b];
		});
	const shots = crowd.flights.map((f) => f.t0).sort((a, b) => a - b);
	const misses = crowd.flights
		.filter((f) => !f.made)
		.map((f) => f.t1)
		.sort((a, b) => a - b);
	plan = {
		arena,
		breaks,
		dead,
		organ: dead.map(([a]) => organs(a, arena)),
		plays: dead.map(([a, b]) => plays(a, b, arena)),
		shots,
		misses,
		said,
	};
	plans.set(tl, plan);
	return plan;
};

const lastSaid = (list: Said[], t: number): number => {
	let k = list.length - 1;
	while (k >= 0 && list[k]!.a > t) {
		k--;
	}
	return k;
};

// The last of a sorted list at or before t.
const lastAt = (list: number[], t: number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let k = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]! <= t) {
			k = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return k;
};

// When the side with the ball at t got it.
const possSince = (tl: CourtTimeline, t: number): number | undefined => {
	const p = tl.poss;
	let k = -1;
	let lo = 0;
	let hi = p.length - 1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (p[mid]![0] <= t) {
			k = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	if (k < 0) {
		return undefined;
	}
	// (Back past any entry that only says the same side has it still.)
	while (k > 0 && p[k - 1]![1] === p[k]![1]) {
		k--;
	}
	return p[k]![0];
};

// The organist's riff into a long dead ball, where the sound system's
// snatch of music would come in (timeline ms, in order): an old barn's
// every one, today's some (see organs).
const riffs = new WeakMap<MusicPlan, Record<SoundEra, number[]>>();
export const riffsOf = (
	tl: CourtTimeline,
	era: SoundEra = "organ",
	arena: ArenaSound = arenaSoundOf(undefined),
): number[] => {
	const plan = planOf(tl, arena);
	let out = riffs.get(plan);
	if (!out) {
		out = {
			organ: plan.dead.map(([a]) => a + DEAD_IN),
			system: plan.dead
				.filter((_, k) => plan.organ[k] && plan.plays[k])
				.map(([a]) => a + DEAD_IN),
		};
		riffs.set(plan, out);
	}
	return out[era];
};

export const musicAt = (
	tl: CourtTimeline,
	t: number,
	era: SoundEra = "system",
	arena: ArenaSound = arenaSoundOf(undefined),
): MusicLevels => {
	const out = noMusic();
	if (tl.warmup) {
		out.musicBreak = WARMUP_LEVEL;
		return out;
	}
	const plan = planOf(tl, arena);
	// OVER: nothing in play from the horn on, whoever had the ball.
	const { won } = crowdOf(tl);
	if (won && t >= won.t) {
		const at = won.t + (won.home ? WIN_AFTER : LOSS_AFTER);
		let level = won.home ? BREAK_LEVEL : LOSS_LEVEL;
		if (tl.title) {
			const from = tl.title.t0;
			level +=
				(Math.min(level, GIVEN_LEVEL) - level) *
				window01(
					t,
					from,
					from + TITLE_AT.coachLift + GIVEN_EASE,
					GIVEN_EASE,
					GIVEN_EASE,
				);
		}
		out.musicBreak = level * smooth((t - at) / BREAK_UP);
		return out;
	}
	for (const [a, b] of plan.breaks) {
		if (t > a && t < b) {
			out.musicBreak = Math.max(
				out.musicBreak,
				BREAK_LEVEL * window01(t, a + BREAK_IN, b, BREAK_UP, BREAK_OUT),
			);
		}
	}
	if (out.musicBreak > 0) {
		return out;
	}
	const k = lastSaid(plan.said, t);
	const s0 = k >= 0 ? plan.said[k]! : undefined;
	if (s0 && t < s0.b) {
		out[s0.kind] = s0.level * window01(t, s0.a, s0.b, s0.up, s0.down);
		return out;
	}
	for (const [k, [a, b]] of plan.dead.entries()) {
		if (t > a && t < b) {
			// (The organist's, not the sound system's.)
			if (era === "system" && !plan.organ[k] && plan.plays[k]) {
				out.musicDead =
					DEAD_LEVEL * window01(t, a + DEAD_IN, b, DEAD_UP, DEAD_OUT);
			}
			return out;
		}
	}
	// In play: under this possession, or not.
	const side = possAt(tl, t);
	const got = possSince(tl, t);
	if (side === undefined || got === undefined) {
		return out;
	}
	// (Stopped, nothing; and from the ball back in, begun again - as it is
	// from a miss that came back to them.)
	const stop = stopAt(tl, t);
	if (stop && t < stop[1]) {
		return out;
	}
	const missed = plan.misses[lastAt(plan.misses, t)] ?? got;
	const since = Math.max(got, stop?.[1] ?? got, missed);
	const kind = side === HOME ? "musicOffense" : "musicDefense";
	const late = tensionAt(tl, since);
	const share =
		side === HOME
			? OFFENSE_SHARE * arena.offense
			: DEFENSE_SHARE * arena.defense + DEFENSE_SHARE_LATE * late;
	if (hash01(since, 21) >= share) {
		return out;
	}
	let level = smooth((t - since - SET_UP[kind]) / PLAY_UP);
	const s = lastAt(plan.shots, t);
	if (s >= 0 && plan.shots[s]! >= since) {
		level *= 1 - smooth((t - plan.shots[s]!) / PLAY_CUT);
	}
	// (Not over what was said, but on from it.)
	if (s0) {
		level *= smooth((t - s0.b) / PLAY_UP);
	}
	const own =
		kind === "musicDefense" &&
		hash01(since, 22) < CROWDS_OWN + CROWDS_OWN_LATE * late;
	out[own ? "chantDefense" : kind] = level * (0.7 + 0.1 * late);
	return out;
};
