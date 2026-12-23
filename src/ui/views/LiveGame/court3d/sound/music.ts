import type { CourtTimeline } from "../director.ts";
import { deadSpansOf, tensionAt } from "../evaluate.ts";
import type { SoundEra } from "./bank.ts";
import { HOME, crowdOf, possAt } from "./crowd.ts";
import { hash01 } from "./mix.ts";

// WHAT THE BUILDING PLAYS: the arena's own music, the way an NBA game
// operations crew runs it. Loud in a timeout and between periods (and
// through the warm-ups, and after a home win); a snatch of something in a
// dead ball; and in live play, once a team is set up in the half court, a
// beat under about half the possessions - the home team's to a groove, the
// road team's to "DE-FENSE", late in a close one nearly every time - cut
// the moment the shot goes up. (Of a broadcast's live play about a third
// has the building's music under it.) Read off the timeline like everything
// else (see crowd.ts); the same for the device and a film.

export type MusicKind =
	| "musicBreak"
	| "musicDead"
	| "musicOffense"
	| "musicDefense";
export const MUSIC_KINDS: MusicKind[] = [
	"musicBreak",
	"musicDead",
	"musicOffense",
	"musicDefense",
];
export type MusicLevels = Record<MusicKind, number>;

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
// the building goes quiet for the shooter.
const DEAD_LEAST = 3000;
const DEAD_IN = 600;
const DEAD_UP = 200;
const DEAD_OUT = 1000;
const DEAD_LEVEL = 0.9;
// A side set up in the half court this long after it got the ball: the beat
// drops, and is cut this quickly when the shot goes up.
const SET_UP: Record<"musicOffense" | "musicDefense", number> = {
	musicOffense: 2500,
	musicDefense: 3200,
};
const PLAY_UP = 120;
const PLAY_CUT = 300;
// Under so many of its possessions - the defense's more the tighter it is
// late.
const OFFENSE_SHARE = 0.45;
const DEFENSE_SHARE = 0.5;
const DEFENSE_SHARE_LATE = 0.45;
// The warm-ups, and after a home win.
const WARMUP_LEVEL = 0.75;
const WIN_AFTER = 2500;

const AT_LINE = new Set(["ft", "missFt"]);

// THE ORGANIST: in an old barn every long dead ball's; in today's arenas
// (TD Garden, Staples Center) one in so many - a riff ("Charge!") where a
// snatch of the sound system's music would be.
const ORGAN_EVERY = 3;
// (Which ones: the same on every device.)
const organs = (a: number) => {
	let h = Math.imul(Math.round(a) ^ 0x2c1b3c6d, 0x297a2d39);
	h ^= h >>> 15;
	return (h >>> 0) % ORGAN_EVERY === 0;
};

type MusicPlan = {
	breaks: [number, number][];
	dead: [number, number][];
	// The dead balls today's organist has (see organs).
	organ: boolean[];
	// Every shot in play, whosever.
	shots: number[];
	homeWin?: number;
};
const plans = new WeakMap<CourtTimeline, MusicPlan>();
const planOf = (tl: CourtTimeline): MusicPlan => {
	let plan = plans.get(tl);
	if (plan) {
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
	const dead = deadSpansOf(tl)
		.filter(
			([a, b]) =>
				b - a >= DEAD_LEAST &&
				!overlaps(a, b, breaks) &&
				!overlaps(a, b, lines),
		)
		.map(([a, b]): [number, number] => [a, b]);
	const shots = crowd.flights.map((f) => f.t0).sort((a, b) => a - b);
	const over = tl.beats.findLast((b) => b.type === "gameOver")?.actionStart;
	const homeWin =
		over !== undefined &&
		tl.fx.some((f) => f.kind === "cheer" && f.t >= over && f.team === HOME)
			? over + WIN_AFTER
			: undefined;
	plan = { breaks, dead, organ: dead.map(([a]) => organs(a)), shots, homeWin };
	plans.set(tl, plan);
	return plan;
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
const riffs = new WeakMap<CourtTimeline, Record<SoundEra, number[]>>();
export const riffsOf = (
	tl: CourtTimeline,
	era: SoundEra = "organ",
): number[] => {
	let out = riffs.get(tl);
	if (!out) {
		const plan = planOf(tl);
		out = {
			organ: plan.dead.map(([a]) => a + DEAD_IN),
			system: plan.dead
				.filter((_, k) => plan.organ[k])
				.map(([a]) => a + DEAD_IN),
		};
		riffs.set(tl, out);
	}
	return out[era];
};

export const musicAt = (
	tl: CourtTimeline,
	t: number,
	era: SoundEra = "system",
): MusicLevels => {
	const out: MusicLevels = {
		musicBreak: 0,
		musicDead: 0,
		musicOffense: 0,
		musicDefense: 0,
	};
	if (tl.warmup) {
		out.musicBreak = WARMUP_LEVEL;
		return out;
	}
	const plan = planOf(tl);
	if (plan.homeWin !== undefined && t >= plan.homeWin) {
		out.musicBreak = BREAK_LEVEL * smooth((t - plan.homeWin) / BREAK_UP);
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
	for (const [k, [a, b]] of plan.dead.entries()) {
		if (t > a && t < b) {
			// (The organist's, not the sound system's.)
			if (era === "system" && !plan.organ[k]) {
				out.musicDead =
					DEAD_LEVEL * window01(t, a + DEAD_IN, b, DEAD_UP, DEAD_OUT);
			}
			return out;
		}
	}
	// In play: under this possession, or not.
	const side = possAt(tl, t);
	const since = possSince(tl, t);
	if (side === undefined || since === undefined) {
		return out;
	}
	const kind = side === HOME ? "musicOffense" : "musicDefense";
	const late = tensionAt(tl, since);
	const share =
		side === HOME ? OFFENSE_SHARE : DEFENSE_SHARE + DEFENSE_SHARE_LATE * late;
	if (hash01(since, 21) >= share) {
		return out;
	}
	if (deadSpansOf(tl).some(([a, b]) => t >= a && t <= b)) {
		return out;
	}
	let level = smooth((t - since - SET_UP[kind]) / PLAY_UP);
	const s = lastAt(plan.shots, t);
	if (s >= 0 && plan.shots[s]! >= since) {
		level *= 1 - smooth((t - plan.shots[s]!) / PLAY_CUT);
	}
	out[kind] = level * (0.7 + 0.3 * late);
	return out;
};
