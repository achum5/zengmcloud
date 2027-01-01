import { safeLocalStorage } from "../../../util/safeLocalStorage.ts";
import { takeHighlightsAsk } from "../../../util/highlightsAsk.ts";
import { finishOf } from "../../../../common/liveGameWording.basketball.ts";
import { isLine } from "../../../util/filterPlayerHighlights.ts";
import type { CourtTimeline } from "./director.ts";
import type { Beats } from "./timeline.ts";
import { fastAtIn } from "./pictureSpeed.ts";
import { lengthsOf, momentsOf, type GameMoment } from "../winProb.ts";

// KEY PLAYS. A game watched as its big moments: a reel of them - the dunks,
// the threes, the blocks, the lead changing hands - in order, the score and
// the clock moving on between them, to a length the viewer picks. And if it
// is close at the end, every play of the finish, the way it happened - on
// top of that length (so a close finish takes nothing from the rest of the
// game, and how quickly the early going passes never gives one away).
//
// Saved in this browser only: on or off and the length (the picker by the
// 3D court), and what counts as close (Global Settings). The reel is made of
// every kind of big play, your team's first. (Another device's, followed in
// a multiplayer broadcast, is read just as it sent it.)
//
// PICKED FROM THE PLAY-BY-PLAY ALONE (pickKeyPlays), all of it there from the
// start, each play the time it is reckoned to take to see - so the reel is the
// same however much of the game is staged, and starts as soon as the first
// part of it is (see parts.ts), each play put on the timeline (planKeyPlays)
// as its part comes in. (Picked off the staged game, as it was till
// 2026-12-22, a period's share waited for all of the period: a phone built
// the whole first quarter before the first play.) The length is shared out
// over the periods, and each period's share is filled from its own plays.

export type KeyPlaySettings = {
	on: boolean;
	// About how long (minutes) a whole game takes to watch, at the speed it
	// plays at.
	minutes: number;
	// Every play once it is within this many points with this many minutes
	// left in the fourth, or in overtime (either 0: never).
	closePoints: number;
	closeMinutes: number;
	// A close finish shown on top of the length asked, not out of it.
	closeOnTop: boolean;
	// What makes the reel.
	dunks: boolean;
	threes: boolean;
	blocks: boolean;
	steals: boolean;
	andOnes: boolean;
	leadChanges: boolean;
	buzzer: boolean;
	baskets: boolean;
	// The plays that swing who is likely to win the most (see winProb.ts).
	swings: boolean;
	// Your own team's plays before anybody else's.
	mine: boolean;
};

export const KEY_PLAY_DEFAULTS: KeyPlaySettings = {
	on: false,
	minutes: 3,
	closePoints: 8,
	closeMinutes: 3,
	closeOnTop: false,
	dunks: true,
	threes: true,
	blocks: true,
	steals: true,
	andOnes: true,
	leadChanges: true,
	buzzer: true,
	baskets: true,
	swings: true,
	mine: true,
};

// The lengths (minutes) offered to pick from.
export const KEY_PLAY_PRESETS = [2, 3, 5, 10, 15] as const;

export const KEY_PLAY_LIMITS = {
	minutes: [1, 30],
	closePoints: [0, 30],
	closeMinutes: [0, 12],
} as const;

const KEY = "bbgmKeyPlays";

const clampTo = (
	v: unknown,
	[lo, hi]: readonly [number, number],
	or: number,
) => {
	const n = typeof v === "number" ? v : Number(v);
	return Number.isFinite(n) ? Math.min(hi, Math.max(lo, n)) : or;
};

export const parseKeyPlays = (value: unknown): KeyPlaySettings => {
	const d = KEY_PLAY_DEFAULTS;
	const o =
		value && typeof value === "object"
			? (value as Record<string, unknown>)
			: {};
	const flag = (k: keyof KeyPlaySettings) =>
		typeof o[k] === "boolean" ? (o[k] as boolean) : (d[k] as boolean);
	return {
		on: flag("on"),
		minutes: clampTo(o.minutes, KEY_PLAY_LIMITS.minutes, d.minutes),
		closePoints: Math.round(
			clampTo(o.closePoints, KEY_PLAY_LIMITS.closePoints, d.closePoints),
		),
		closeMinutes: clampTo(
			o.closeMinutes,
			KEY_PLAY_LIMITS.closeMinutes,
			d.closeMinutes,
		),
		closeOnTop: flag("closeOnTop"),
		dunks: flag("dunks"),
		threes: flag("threes"),
		blocks: flag("blocks"),
		steals: flag("steals"),
		andOnes: flag("andOnes"),
		leadChanges: flag("leadChanges"),
		buzzer: flag("buzzer"),
		baskets: flag("baskets"),
		swings: flag("swings"),
		mine: flag("mine"),
	};
};

export const getKeyPlays = (): KeyPlaySettings => {
	let saved: KeyPlaySettings;
	try {
		const raw = safeLocalStorage.getItem(KEY);
		saved = parseKeyPlays(raw ? JSON.parse(raw) : undefined);
	} catch {
		saved = KEY_PLAY_DEFAULTS;
	}
	// (A game opened as its highlights plays them this once - nothing saved.)
	const asked = takeHighlightsAsk();
	return {
		...KEY_PLAY_DEFAULTS,
		on: saved.on || asked,
		minutes: saved.minutes,
		closePoints: saved.closePoints,
		closeMinutes: saved.closeMinutes,
		closeOnTop: true,
	};
};

export const setKeyPlays = (settings: KeyPlaySettings) => {
	safeLocalStorage.setItem(KEY, JSON.stringify(parseKeyPlays(settings)));
};

// A stretch of the game shown: from t0 to t1 on the timeline, the play-by-play
// caught up to `cursor` (events) as it starts. `close`: part of a close
// finish, shown play by play.
export type KeySegment = {
	t0: number;
	t1: number;
	cursor: number;
	close: boolean;
};

// Into each play from this long (ms) before it happens, and on for this long
// after it is over - but, at least, this long after a basket goes down
// through the net.
const LEAD_MS = 4500;
const TAIL_MS = 900;
const NET_MS = 700;
// The end of the game shown from this long (ms) before the horn.
const FINAL_MS = 3600;
// What the end of a game takes to watch at 1x (ms) - its last seconds, the
// horn and the scene after it: set aside out of the length before it is
// shared out over the periods (see planKeyPlays), the end staged last.
export const FINISH_MS = 26_000;
// A play that moves the chance of winning by this much (0-1) makes the reel
// on that alone, weighed at this much a whole game's worth.
export const SWING_MIN = 0.04;
export const SWING_W = 40;
// Each play of a kind already in the reel counts for this much less than the
// last, and each from a period already in it the same; one from a period
// with none in it yet, this much more.
const SAME_KIND = 0.82;
const SAME_PERIOD = 0.85;
const NEW_PERIOD = 1.35;
// Two stretches this near each other (ms) run on as one.
const JOIN_MS = 1500;

const MADE = /^(fg|tp)/;
const isMade = (type: string) =>
	MADE.test(type) && !type.startsWith("fga") && !type.startsWith("fgaTp");
// Every shot comes as two lines: the attempt (the play that gets it up, and
// the ball on its way) and what came of it - in, blocked, the rebound.
const isAttempt = (type: string) => type.startsWith("fga");
// What leads into a play, in the run of it: the shot it came of, the miss
// or the block, the offensive board - all as much part of it as it is.
const LEADS_IN = /^(fga|miss|blk|orb)/;
// (Straight on from it: within this long, ms.)
const CHAIN_MS = 300;
// What a reel is made of: baskets, blocks, steals - not a free throw, a sub
// or a timeout.
const isPlay = (type: string) =>
	isMade(type) || type.startsWith("blk") || type === "stl";
// How long after the ball is in the air at the end of a clip it may yet take
// to come down to somebody (ms): no longer than this.
const SETTLE_MS = 4000;
// A shot taken with this little left on the clock of a period (seconds) is
// always in the reel, in or not.
export const LAST_SHOT_S = 3;

// The ball through a stretch of the game: where it is at t, and when it is
// next in somebody's hands, or still.
export const ballOf = (tl: CourtTimeline) => {
	const ball = tl.ball;
	const at = (t: number): number => {
		let lo = 0;
		let hi = ball.length - 1;
		let k = -1;
		while (lo <= hi) {
			const mid = (lo + hi) >> 1;
			if (ball[mid]!.t0 <= t) {
				k = mid;
				lo = mid + 1;
			} else {
				hi = mid - 1;
			}
		}
		return k;
	};
	// Up in the air or loose: shot, off the rim, bouncing.
	const inAir = (k: number) => {
		const s = ball[k];
		return (
			!!s &&
			(s.kind === "path" ||
				s.kind === "bounce" ||
				(s.kind === "fly" && !("pid" in s.to)))
		);
	};
	return {
		// When the ball, up at t, comes down: in somebody's hands, or still -
		// and when it last went down through the net on the way, if it did.
		settle: (t: number): { t: number; net?: number } => {
			let k = at(t);
			let net: number | undefined;
			while (inAir(k) && ball[k + 1] && ball[k + 1]!.t0 - t < SETTLE_MS) {
				const s = ball[k]!;
				if (s.kind === "path") {
					net = s.t1;
				}
				k++;
			}
			return { t: inAir(k) ? t : Math.max(t, ball[k]?.t0 ?? t), net };
		},
		// The ball up on its way from a shot at or after t, if any.
		shotFrom: (t: number): number | undefined => {
			for (let k = Math.max(0, at(t)); k < ball.length; k++) {
				const s = ball[k]!;
				if (s.t0 >= t - 1 && inAir(k)) {
					return s.t0;
				}
				if (s.t0 > t + 6000) {
					break;
				}
			}
			return undefined;
		},
		inAir: (t: number) => inAir(at(t)),
	};
};

// How long a stretch takes to watch at 1x (ms): the dead time in it runs
// fast (see fastAt). (As shown by default - whole possessions or not, see
// pacing.ts, the plays picked are the same on every device.)
const costOf = (tl: CourtTimeline, t0: number, t1: number): number => {
	let ms = 0;
	for (let t = t0; t < t1; t += 50) {
		ms += Math.min(50, t1 - t) / fastAtIn(tl.fast, t);
	}
	return ms;
};

// WHAT IS IN THE REEL: each play's line, and what it is shown for - a big
// play or a late shot, any other line of a close finish, the tip, the end.
type KeyPick = {
	i: number;
	what: "play" | "shot" | "close" | "tip" | "final" | "horn";
};
export type KeyOpts = {
	rate: number;
	numPeriods: number;
	// The raw box score team (0, 1) of the viewer's own team, if playing.
	mine?: 0 | 1;
	// The pregame spread, the home team's (see Game.spread) - or, failing
	// it, home court's edge alone (points over a game; 0 on a neutral
	// floor).
	spread?: number;
	edge?: number;
	// The game's, and the league's: which makes are dunks (see finishOf).
	gid?: number;
	gender?: "male" | "female";
};

// As a court has it of the game it is on.
export const keyOptsOf = ({
	rate,
	numPeriods = 4,
	gender,
	gid,
	mine,
	spread,
	neutralSite,
}: {
	rate: number;
	numPeriods: number | undefined;
	gender: "male" | "female";
	gid: number | undefined;
	mine: 0 | 1 | undefined;
	spread: unknown;
	neutralSite: boolean;
}): KeyOpts => ({
	rate,
	numPeriods,
	gender,
	...(gid === undefined ? {} : { gid }),
	...(mine === undefined ? {} : { mine }),
	// (Who was expected to win, by how much - see winProb.ts. No home team on a
	// neutral floor.)
	...(typeof spread === "number" ? { spread } : {}),
	...(neutralSite ? { edge: 0 } : {}),
});

// Its lines, and when in the game each is (ms, on the game's own clock).
const linesAt = (
	events: any[],
	before: GameMoment[],
	numPeriods: number,
): { i: number; type: string; at: number }[] => {
	const lines: { i: number; type: string; at: number }[] = [];
	const { regS, otS } = lengthsOf(events, numPeriods);
	events.forEach((e, i) => {
		if (isLine(e)) {
			const { period: q, clock } = before[i]!;
			const over =
				Math.min(q, numPeriods) * regS + Math.max(0, q - numPeriods) * otS;
			lines.push({ i, type: e.type, at: (over - clock) * 1000 });
		}
	});
	return lines;
};

// How long a play takes to see, from the clock's word for when it and the
// lines round it were (ms, at 1x): off the ball up to when it is down, about
// so long after its line. (Measured off staged real games, clipOf's own.)
const MADE_TAIL_MS = 1900;
const OTHER_TAIL_MS = 2100;
const TIP_TAKES_MS = 5000;

// `introMs`: what the players called out before the tip take (see intro.ts),
// out of the length.
export const pickKeyPlays = (
	events: any[],
	settings: KeyPlaySettings,
	{ rate, numPeriods, mine, spread, edge, gid, gender = "male" }: KeyOpts,
	introMs = 0,
): KeyPick[] => {
	const before = momentsOf(events, {
		numPeriods,
		...(spread === undefined ? {} : { spread }),
		...(edge === undefined ? {} : { edge }),
	});
	const lines = linesAt(events, before, numPeriods);
	const { regS, otS } = lengthsOf(events, numPeriods);
	if (lines.length === 0) {
		return [];
	}
	// How it stands once the play and what it brings are done: just before
	// the next line.
	const after = (k: number) => before[lines[k + 1]?.i ?? events.length]!;
	const lead = (s: [number, number]) => Math.sign(s[0] - s[1]);
	const closeAt = (st: GameMoment): boolean =>
		settings.closePoints > 0 &&
		settings.closeMinutes > 0 &&
		st.period >= numPeriods &&
		st.clock <= settings.closeMinutes * 60 &&
		Math.abs(st.score[0] - st.score[1]) <= settings.closePoints;
	const lastPeriod = before.at(-1)!.period;
	// (On the game's own clock: when each is reckoned to be shown from and to -
	// see planKeyPlays's clipOf, which has the staged game to go by.)
	const reckoned = (k: number): { t0: number; t1: number } => {
		const j = leadsFrom(k, (n) => lines[n]!.type);
		const { at, type } = lines[k]!;
		return {
			t0: Math.max(lines[j - 1]?.at ?? -Infinity, lines[j]!.at - LEAD_MS),
			t1: at + (isMade(type) ? MADE_TAIL_MS : OTHER_TAIL_MS),
		};
	};

	type Item = KeyPick & {
		t0: number;
		t1: number;
		close: boolean;
		period: number;
	};
	// The tip, and the end of the game.
	const first = lines[0]!;
	const last = lines.at(-1)!;
	const picked: Item[] = [
		{
			i: first.i,
			what: "tip",
			t0: first.at,
			t1: first.at + TIP_TAKES_MS,
			close: false,
			period: before[first.i]!.period,
		},
	];
	const ending: KeyPick[] = [{ i: last.i, what: "final" }];
	// And the last seconds of it before the horn, however it ends - dribbled
	// out, or a look for a shot that never comes - not a cut from the last
	// big play straight to the final. (The game's own horn only: a period
	// that ends on a shot has no end-of-period line, so the last one in the
	// play-by-play can be the third quarter's - and from there to the final
	// is the whole fourth, every play of it, out of the length.)
	const horn = lines.findLast((line) => line.type === "endOfPeriod");
	if (horn && before[horn.i]!.period === lastPeriod) {
		ending.push({ i: horn.i, what: "horn" });
	}
	// The rest of the time, the best of the big plays - and, should there be
	// time for more than those, the rest: the ones that matter most first.
	const candidates: (ReelCandidate & { i: number })[] = [];
	const rest: { i: number; k: number; w: number; t0: number; t1: number }[] =
		[];
	const restIn = new Map<number, number>();
	lines.forEach(({ i, type, at }, k) => {
		const e = events[i];
		const st = before[i]!;
		const { period } = st;
		// Every shot at the end of a period - any period, overtime too - got up
		// in its last seconds: in at the horn or off the rim, from the play that
		// gets it up till the ball is down.
		if (isAttempt(type) && st.clock <= LAST_SHOT_S) {
			const next = lines[k + 1];
			const of = next && !isAttempt(next.type) ? k + 1 : k;
			picked.push({
				i: lines[of]!.i,
				what: "shot",
				...reckoned(of),
				close: false,
				period,
			});
		}
		// Every play of a close finish: from the end of the play before it.
		if (closeAt(st)) {
			picked.push({
				i,
				what: "close",
				t0: lines[k - 1]?.at ?? at,
				t1: at + TAIL_MS,
				close: true,
				period,
			});
			return;
		}
		if (!isPlay(type)) {
			return;
		}
		let w = 0;
		const made = isMade(type);
		const finish = made ? finishOf(e, gid, gender) : undefined;
		const dunk = finish === "dunk" || finish === "poster";
		if (settings.dunks && dunk) {
			w += finish === "poster" || type.endsWith("AndOne") ? 5 : 4;
		}
		if (settings.threes && (type === "tp" || type === "tpAndOne")) {
			w += 3;
		}
		if (settings.andOnes && type.endsWith("AndOne")) {
			w += 3;
		}
		if (settings.blocks && type.startsWith("blk")) {
			w += 3;
		}
		if (settings.steals && type === "stl") {
			w += 2;
		}
		if (made) {
			const was = lead(st.score);
			const now = lead(after(k).score);
			if (settings.leadChanges && was !== 0 && now === -was) {
				w += 3;
			} else if (settings.leadChanges && now === 0) {
				w += 1;
			}
			if (settings.buzzer && st.clock <= 2) {
				w += 5;
			}
			if (settings.baskets && w === 0) {
				w += 1;
			}
		}
		// However big a play it is otherwise, how much it changes who is
		// likely to win - a few points early in the game, little; the shot
		// that wins it, everything.
		const swing = Math.abs(after(k).p0 - st.p0);
		if (settings.swings && swing >= SWING_MIN) {
			w += swing * SWING_W;
		}
		if (w === 0) {
			restIn.set(i, period);
			rest.push({ i, k, w: swing, ...reckoned(k) });
			return;
		}
		// Closer, more. (Not later as such: the end of a game still in it
		// counts for more through its swings, and a fourth quarter long
		// decided is no better than any other.)
		if (Math.abs(st.score[0] - st.score[1]) <= 6) {
			w += 0.5;
		}
		if (settings.mine && mine !== undefined && e?.t === mine) {
			w += 1.5;
		}
		const kind = dunk
			? "dunk"
			: type === "tp" || type === "tpAndOne"
				? "three"
				: type.startsWith("blk")
					? "block"
					: type === "stl"
						? "steal"
						: "basket";
		candidates.push({ i, k, w, ...reckoned(k), kind, period });
	});

	// Each period its share of the length, as long as it is on the clock
	// (an overtime less than a quarter) - less any close finish in it, on
	// top of the length - filled from its own plays. What the players
	// called out before the tip take, and the end of the game, set aside
	// first.
	const onTop = new Map<number, number>();
	if (settings.closeOnTop) {
		before.forEach((st, k) => {
			const next = before[k + 1];
			if (closeAt(st) && next && next.period === st.period) {
				onTop.set(
					st.period,
					(onTop.get(st.period) ?? 0) + Math.max(0, st.clock - next.clock),
				);
			}
		});
	}
	const secsOf = (q: number) =>
		Math.max(0, (q <= numPeriods ? regS : otS) - (onTop.get(q) ?? 0));
	let gameS = 0;
	for (let q = 1; q <= lastPeriod; q++) {
		gameS += secsOf(q);
	}
	gameS = Math.max(1, gameS);
	const length = Math.max(
		0,
		settings.minutes * 60_000 * Math.max(0.25, rate) - introMs - FINISH_MS,
	);
	const out: KeyPick[] = [...ending];
	const costOf = (t0: number, t1: number) => t1 - t0;
	// (What one period leaves of its share, the next has.)
	let left = 0;
	for (let q = 1; q <= lastPeriod; q++) {
		const budget = (length * secsOf(q)) / gameS + left;
		const own = picked.filter((x) => x.period === q);
		const { best, more, spent } = pickReel({
			picked: own,
			candidates: candidates.filter((x) => x.period === q),
			rest: rest.filter((x) => restIn.get(x.i) === q),
			costOf,
			budget,
			closeOnTop: settings.closeOnTop,
		});
		left = Math.max(0, budget - spent);
		out.push(
			...own.map(({ i, what }) => ({ i, what })),
			...[...best, ...more].map(({ i }) => ({ i, what: "play" as const })),
		);
	}
	return out;
};
// (Picked once: a part of the game coming in changes none of it.)
const pickedOf = new WeakMap<any[], { key: string; picks: KeyPick[] }>();
const picksOf = (
	events: any[],
	settings: KeyPlaySettings,
	opts: KeyOpts,
	introMs: number,
): KeyPick[] => {
	const key = JSON.stringify([settings, opts, Math.round(introMs)]);
	const had = pickedOf.get(events);
	if (had?.key === key) {
		return had.picks;
	}
	const picks = pickKeyPlays(events, settings, opts, Math.round(introMs));
	pickedOf.set(events, { key, picks });
	return picks;
};
// WHICH OF THE GAME'S PARTS THE REEL HAS ANYBODY TO BE SEEN IN: those its plays
// are in, and as much round each as is seen of it, or gone by to work it out -
// slowing down to it, what led to it, the ball down after. The rest only run
// through (see between.ts), and staged for no more than that (see director.ts's
// ROUGH). Undefined, as many as there are: all of them.
const SEEN_BEFORE = { lines: 6, ms: 12_000 };
const SEEN_AFTER = { lines: 3, ms: 8000 };
export const partsSeen = (
	events: any[],
	parts: readonly { from: number; to: number }[],
	settings: KeyPlaySettings,
	opts: KeyOpts,
	// (The game so far, if its start is in: what comes before the tip.)
	tl: CourtTimeline | undefined,
): boolean[] | undefined => {
	if (!tl) {
		return undefined;
	}
	const lines = linesAt(
		events,
		momentsOf(events, { numPeriods: opts.numPeriods }),
		opts.numPeriods,
	);
	const kOf = new Map(lines.map(({ i }, k) => [i, k]));
	const seen = parts.map(() => false);
	for (const { i } of picksOf(
		events,
		settings,
		opts,
		costOf(tl, 0, tl.intro?.t1 ?? 0),
	)) {
		const k = kOf.get(i);
		if (k === undefined) {
			return undefined;
		}
		const { at } = lines[k]!;
		let a = Math.max(0, k - SEEN_BEFORE.lines);
		while (a > 0 && at - lines[a]!.at < SEEN_BEFORE.ms) {
			a -= 1;
		}
		let b = Math.min(lines.length - 1, k + SEEN_AFTER.lines);
		while (b < lines.length - 1 && lines[b]!.at - at < SEEN_AFTER.ms) {
			b += 1;
		}
		parts.forEach((part, n) => {
			if (part.from <= lines[b]!.i && part.to >= lines[a]!.i) {
				seen[n] = true;
			}
		});
	}
	return seen;
};

// The line a play's clip starts on: before the shot it came of, if it is
// what came of one - and a putback from the miss, the board and all.
const leadsFrom = (
	k: number,
	typeOf: (k: number) => string,
	straightOn: (k: number) => boolean = () => true,
): number => {
	let j = k;
	while (
		j > 0 &&
		k - j < 4 &&
		straightOn(j) &&
		LEADS_IN.test(typeOf(j - 1)) &&
		!isAttempt(typeOf(j))
	) {
		j--;
	}
	return j;
};

// The reel on the timeline: the stretches of it shown, of the game staged so
// far.
export const planKeyPlays = (
	// (Staged through `upTo` of the events, if not the whole game: see
	// parts.ts.)
	tl: CourtTimeline & { upTo?: number },
	events: any[],
	settings: KeyPlaySettings,
	opts: KeyOpts,
): KeySegment[] => {
	const beats = tl.beats;
	if (beats.length === 0) {
		return [{ t0: 0, t1: tl.end, cursor: 0, close: false }];
	}
	const typeOf = (k: number): string => {
		const e = events[beats[k]!.i];
		return typeof e?.type === "string" ? e.type : beats[k]!.type;
	};
	const ball = ballOf(tl);
	// A play's clip: from a few seconds before it - before the shot it came of,
	// if it is what came of one - to when the ball is down: through the net
	// and picked up to be taken out (and not on into that), a block run down.
	const clipOf = (k: number): { t0: number; t1: number } => {
		const b = beats[k]!;
		const from =
			beats[
				leadsFrom(
					k,
					typeOf,
					(j) => beats[j]!.preStart - beats[j - 1]!.end < CHAIN_MS,
				)
			]!;
		const t0 = Math.max(from.preStart, from.actionStart - LEAD_MS);
		let t1 = b.end + TAIL_MS;
		// (The shot that went in: off the attempt just before it - or, a
		// putback, straight up off the board.)
		const prev = beats[k - 1];
		const up = ball.shotFrom(
			prev && isAttempt(typeOf(k - 1)) ? prev.actionStart : b.preStart,
		);
		if (isMade(typeOf(k)) && up !== undefined) {
			const down = ball.settle(up);
			t1 = Math.max(Math.min(t1, down.t), (down.net ?? up) + NET_MS);
		} else {
			const down = ball.settle(b.actionStart);
			t1 = Math.max(t1, Math.min(down.t + 400, b.end + SETTLE_MS));
		}
		return { t0, t1 };
	};
	const at = new Map(beats.map((b, k) => [b.i, k]));
	const whole = events.length <= (tl.upTo ?? Infinity);
	const shown: { t0: number; t1: number; close: boolean }[] = [];
	for (const { i, what } of picksOf(
		events,
		settings,
		opts,
		costOf(tl, 0, tl.intro?.t1 ?? 0),
	)) {
		const k = at.get(i);
		if (k === undefined) {
			continue;
		}
		const b = beats[k]!;
		if (what === "tip") {
			shown.push({ t0: 0, t1: b.end + TAIL_MS, close: false });
		} else if (what === "close") {
			shown.push({
				t0: Math.min(b.preStart, beats[k - 1]?.end ?? b.preStart),
				t1: b.end + TAIL_MS,
				close: true,
			});
		} else if (what === "play" || what === "shot") {
			shown.push({ ...clipOf(k), close: false });
		} else if (whole) {
			shown.push({
				t0: Math.max(
					b.preStart,
					b.actionStart - (what === "horn" ? FINAL_MS : LEAD_MS),
				),
				t1: tl.end,
				close: false,
			});
		}
	}
	return reelCursors(
		settledSoFar(
			merge(
				// (Never left with the ball in the air: on till it comes down.)
				merge(shown).map((p) => ({
					...p,
					t1: ball.inAir(p.t1) ? ball.settle(p.t1).t + 300 : p.t1,
				})),
			),
			tl,
			whole,
		),
		tl,
		events.length,
	);
};

// THE REEL FILLED, any sport's: what has to be in it (`picked` - the start,
// the end, a close finish), then the best of the big plays (`candidates`,
// weighed `w`) one at a time to the length asked (`budget`, ms of watching:
// see `costOf`), then - with time left over - the rest, the ones that
// matter most (`w`) first. Merged into the stretches shown.
export type ReelCandidate = {
	// Its place in the game (for spreading equals out).
	k: number;
	w: number;
	t0: number;
	t1: number;
	kind: string;
	period: number;
};
type ReelOf<C, R> = {
	picked: { t0: number; t1: number; close: boolean }[];
	candidates: C[];
	rest: R[];
	costOf: (t0: number, t1: number) => number;
	budget: number;
	// A close finish shown on top of the budget, not out of it.
	closeOnTop: boolean;
};
type ReelRest = { k: number; w: number; t0: number; t1: number };
// (Which of them: `best` of the big plays, `more` of the rest - and what of
// the budget all of it takes.)
export const pickReel = <C extends ReelCandidate, R extends ReelRest>({
	picked,
	candidates,
	rest,
	costOf,
	budget,
	closeOnTop,
}: ReelOf<C, R>): { best: C[]; more: R[]; spent: number } => {
	let spent = 0;
	for (const p of merge(picked)) {
		spent += costOf(p.t0, p.t1);
	}
	// (On top of it, a close finish: what it takes, the rest of the game
	// still has.)
	if (closeOnTop) {
		for (const p of merge(picked.filter((x) => x.close))) {
			spent -= costOf(p.t0, p.t1);
		}
	}
	// (Among equals, spread through the game rather than bunched.)
	const sorted = [...candidates].sort(
		(a, b) => b.w - a.w || ((a.k * 7919) % 101) - ((b.k * 7919) % 101),
	);
	// The best of them one at a time: the more of a kind already in it, the
	// less the next of that kind counts, and the same for the plays of a
	// period - the whole game in it, every quarter its share, not five dunks
	// from the second quarter or half the reel from the fourth.
	const pool = sorted.map((c) => ({ c, cost: costOf(c.t0, c.t1) }));
	const best: C[] = [];
	const kinds = new Map<string, number>();
	const periods = new Map<number, number>();
	for (;;) {
		let next = -1;
		let value = -Infinity;
		pool.forEach(({ c, cost }, i) => {
			if (spent + cost > budget) {
				return;
			}
			const inPeriod = periods.get(c.period) ?? 0;
			const v =
				c.w *
				SAME_KIND ** (kinds.get(c.kind) ?? 0) *
				(inPeriod > 0 ? SAME_PERIOD ** inPeriod : NEW_PERIOD);
			if (v > value) {
				value = v;
				next = i;
			}
		});
		if (next < 0) {
			break;
		}
		const { c, cost } = pool.splice(next, 1)[0]!;
		spent += cost;
		best.push(c);
		kinds.set(c.kind, (kinds.get(c.kind) ?? 0) + 1);
		periods.set(c.period, (periods.get(c.period) ?? 0) + 1);
	}
	const more: R[] = [];
	for (const c of [...rest].sort((a, b) => b.w - a.w || a.k - b.k)) {
		const cost = costOf(c.t0, c.t1);
		if (spent + cost > budget) {
			continue;
		}
		spent += cost;
		more.push(c);
	}
	return { best, more, spent };
};
export const fillReel = (
	of: ReelOf<ReelCandidate, ReelRest>,
): { t0: number; t1: number; close: boolean }[] => {
	const { best, more } = pickReel(of);
	return merge([
		...of.picked,
		...[...best, ...more].map(({ t0, t1 }) => ({ t0, t1, close: false })),
	]);
};

// The stretches shown, each with the cursor the page is caught up to as it
// starts: the last line before the stretch - and no further, the stats
// after that line going in with the next one, the key play's own, which
// would be up on the page before it happens.
export const reelCursors = (
	list: { t0: number; t1: number; close: boolean }[],
	tl: Beats,
	eventsLength: number,
): KeySegment[] =>
	list.map((p) => {
		const k = tl.beats.findIndex((b) => b.actionStart >= p.t0);
		return {
			...p,
			t1: Math.min(p.t1, tl.end),
			cursor: k < 0 ? eventsLength : k === 0 ? 0 : tl.beats[k - 1]!.i + 1,
		};
	});

// A game staged only so far (see parts.ts): a stretch that runs on to the
// end of what is in, or near enough to be joined to what comes next (see
// merge), could still run on into that once it is in - left out till it
// is, so what was planned of the game so far stays as it was. (A part that
// ends in a break between periods ends long after its last play.)
export const settledSoFar = <T extends { t1: number }>(
	list: T[],
	tl: { end: number },
	whole: boolean,
): T[] => (whole ? list : list.filter((p) => p.t1 + JOIN_MS < tl.end));

export const merge = <T extends { t0: number; t1: number; close: boolean }>(
	list: T[],
): { t0: number; t1: number; close: boolean }[] => {
	const out: { t0: number; t1: number; close: boolean }[] = [];
	for (const p of [...list].sort((a, b) => a.t0 - b.t0)) {
		const prev = out.at(-1);
		if (prev && p.t0 <= prev.t1 + JOIN_MS) {
			prev.t1 = Math.max(prev.t1, p.t1);
			prev.close ||= p.close;
		} else {
			out.push({ t0: p.t0, t1: p.t1, close: p.close });
		}
	}
	return out;
};

// The stretch shown at t, if any, and the next one after it.
export const segmentAt = (
	plan: KeySegment[],
	t: number,
): { at?: KeySegment; next?: KeySegment } => {
	for (const s of plan) {
		if (t < s.t0) {
			return { next: s };
		}
		if (t < s.t1) {
			return { at: s };
		}
	}
	return {};
};

// Whether the picture is through all there is of the reel at t: past the
// last of the stretches - or none of them in yet (a game come to partway,
// nothing of what is staged of it in the reel). With more of the game still
// to come, the clock is held there (see show.ts keyWait) and the next part
// gone on into as it comes in (see courtFrames.ts): both by this.
export const reelOver = (plan: KeySegment[], t: number): boolean =>
	plan.length === 0 || t >= plan.at(-1)!.t1 - 1;

// How much there is still to be seen of it from t on (game ms), what it leaves
// out as good as nothing - or, no reel, of the game up to `end`.
export const shownFor = (
	plan: KeySegment[] | undefined,
	t: number,
	end: number,
): number =>
	plan
		? plan.reduce((ms, s) => ms + Math.max(0, s.t1 - Math.max(t, s.t0)), 0)
		: Math.max(0, end - t);

// From one stretch shown on to the next, cut past what is left out (not run
// through it: see between.ts), the picture dips to black - down
// over the last KEY_OUT_MS of the one (screen ms; `pace` game ms to a
// screen ms there), then up out of it into the next (see Court3D). How
// dark it is at t; not at the end of the last stretch, the end of the game -
// unless there is `more` of the game still to come (see show.ts keyMore).
// (`outMs`: a quicker dip, the condensed game's - see condensed.ts.)
export const KEY_OUT_MS = 240;
export const keyOutAt = (
	plan: KeySegment[],
	t: number,
	pace: number,
	more = false,
	outMs = KEY_OUT_MS,
): number => {
	const { at } = segmentAt(plan, t);
	if (!at || (at === plan.at(-1) && !more)) {
		return 0;
	}
	const left = (at.t1 - t) / Math.max(1e-6, pace);
	return Math.min(1, Math.max(0, 1 - left / outMs));
};
