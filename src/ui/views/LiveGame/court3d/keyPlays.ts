import { safeLocalStorage } from "../../../util/safeLocalStorage.ts";
import { takeHighlightsAsk } from "../../../util/highlightsAsk.ts";
import type { Beat, CourtTimeline } from "./director.ts";
import type { Beats } from "./timeline.ts";
import { fastAtIn } from "./evaluate.ts";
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
// The length is shared out over the periods, and each period's share is
// filled from its own plays alone: a game staged a period at a time (see
// parts.ts) starts on its reel as soon as the first is in, each period after
// planned as it comes - and what was planned of the game so far stays just
// as it was.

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

export const planKeyPlays = (
	// (Staged through `upTo` of the events, if not the whole game: see
	// parts.ts.)
	tl: CourtTimeline & { upTo?: number },
	events: any[],
	settings: KeyPlaySettings,
	{
		rate,
		numPeriods,
		mine,
		spread,
		edge,
	}: {
		rate: number;
		numPeriods: number;
		// The raw box score team (0, 1) of the viewer's own team, if playing.
		mine?: 0 | 1;
		// The pregame spread, the home team's (see Game.spread) - or, failing
		// it, home court's edge alone (points over a game; 0 on a neutral
		// floor).
		spread?: number;
		edge?: number;
	},
): KeySegment[] => {
	const beats = tl.beats;
	if (beats.length === 0) {
		return [{ t0: 0, t1: tl.end, cursor: 0, close: false }];
	}
	// (The game staged so far: through this many of its events.)
	const staged = Math.min(events.length, tl.upTo ?? Infinity);
	const typeOf = (b: Beat): string => {
		const e = events[b.i];
		return typeof e?.type === "string" ? e.type : b.type;
	};
	const ball = ballOf(tl);
	// A play's clip: from a few seconds before it - before the shot it came of,
	// if it is what came of one - to when the ball is down: through the net
	// and picked up to be taken out (and not on into that), a block run down.
	const clipOf = (k: number): { t0: number; t1: number } => {
		const b = beats[k]!;
		// (A putback: from the miss, the board and all.)
		let j = k;
		while (
			j > 0 &&
			k - j < 4 &&
			beats[j]!.preStart - beats[j - 1]!.end < CHAIN_MS &&
			LEADS_IN.test(typeOf(beats[j - 1]!)) &&
			!isAttempt(typeOf(beats[j]!))
		) {
			j--;
		}
		const from = beats[j]!;
		const t0 = Math.max(from.preStart, from.actionStart - LEAD_MS);
		let t1 = b.end + TAIL_MS;
		// (The shot that went in: off the attempt just before it - or, a
		// putback, straight up off the board.)
		const prev = beats[k - 1];
		const up = ball.shotFrom(
			prev && isAttempt(typeOf(prev)) ? prev.actionStart : b.preStart,
		);
		if (isMade(typeOf(b)) && up !== undefined) {
			const down = ball.settle(up);
			t1 = Math.max(Math.min(t1, down.t), (down.net ?? up) + NET_MS);
		} else {
			const down = ball.settle(b.actionStart);
			t1 = Math.max(t1, Math.min(down.t + 400, b.end + SETTLE_MS));
		}
		return { t0, t1 };
	};
	const before = momentsOf(events, {
		numPeriods,
		...(spread === undefined ? {} : { spread }),
		...(edge === undefined ? {} : { edge }),
	});
	// How it stands once the play and what it brings are done: just before
	// the next line.
	const after = (k: number) =>
		before[beats[k + 1]?.i ?? staged] ?? before[beats[k]!.i]!;
	const lead = (s: [number, number]) => Math.sign(s[0] - s[1]);

	const closeAt = (st: GameMoment | undefined): boolean =>
		!!st &&
		settings.closePoints > 0 &&
		settings.closeMinutes > 0 &&
		st.period >= numPeriods &&
		st.clock <= settings.closeMinutes * 60 &&
		Math.abs(st.score[0] - st.score[1]) <= settings.closePoints;
	const close = (b: Beat): boolean => closeAt(before[b.i]);
	const periodOf = (b: Beat) => before[b.i]?.period ?? 1;
	const lastPeriod = before.at(-1)!.period;
	// (`finish`: the end of the game, out of what is set aside for it.)
	const picked: {
		t0: number;
		t1: number;
		close: boolean;
		period: number;
		finish?: boolean;
	}[] = [];
	// The tip, and the end of the game (once it is in).
	const first = beats[0]!;
	picked.push({
		t0: 0,
		t1: first.end + TAIL_MS,
		close: false,
		period: periodOf(first),
	});
	const last = beats.at(-1)!;
	const whole = staged >= events.length;
	if (whole) {
		picked.push({
			t0: Math.max(last.preStart, last.actionStart - LEAD_MS),
			t1: tl.end,
			close: false,
			period: lastPeriod,
			finish: true,
		});
	}
	// And the last seconds of it before the horn, however it ends - dribbled
	// out, or a look for a shot that never comes - not a cut from the last
	// big play straight to the final. (The game's own horn only: a period
	// that ends on a shot has no end-of-period line, so the last one in the
	// play-by-play can be the third quarter's - and from there to the final
	// is the whole fourth, every play of it, out of the length.)
	const horn = beats.findLast((b) => typeOf(b) === "endOfPeriod");
	if (whole && horn && periodOf(horn) === lastPeriod) {
		picked.push({
			t0: Math.max(horn.preStart, horn.actionStart - FINAL_MS),
			t1: tl.end,
			close: false,
			period: lastPeriod,
			finish: true,
		});
	}
	// Every shot at the end of a period - any period, overtime too - got up
	// in its last seconds: in at the horn or off the rim, from the play that
	// gets it up till the ball is down.
	beats.forEach((b, k) => {
		const st = before[b.i];
		if (!st || !isAttempt(typeOf(b)) || st.clock > LAST_SHOT_S) {
			return;
		}
		const next = beats[k + 1];
		const { t0, t1 } = clipOf(next && !isAttempt(typeOf(next)) ? k + 1 : k);
		picked.push({ t0, t1, close: false, period: st.period });
	});
	// Every play of a close finish: from the end of the play before it.
	beats.forEach((b, k) => {
		if (close(b)) {
			picked.push({
				t0: Math.min(b.preStart, beats[k - 1]?.end ?? b.preStart),
				t1: b.end + TAIL_MS,
				close: true,
				period: periodOf(b),
			});
		}
	});

	// The rest of the time, the best of the big plays.
	const fxIn = (b: Beat, kind: string) =>
		tl.fx.find(
			(f) => f.kind === kind && f.t >= b.preStart - 1 && f.t <= b.end + 1,
		);
	const candidates: {
		k: number;
		w: number;
		t0: number;
		t1: number;
		kind: string;
		period: number;
	}[] = [];
	// (And, should there be time for more than the big plays, the rest - the
	// ones that matter most first.)
	const rest: {
		k: number;
		w: number;
		t0: number;
		t1: number;
		period: number;
	}[] = [];
	beats.forEach((b, k) => {
		if (close(b)) {
			return;
		}
		const e = events[b.i];
		const type = typeOf(b);
		const st = before[b.i];
		if (!st || !isPlay(type)) {
			return;
		}
		let w = 0;
		const made = isMade(type);
		const dunk = made ? fxIn(b, "dunk") : undefined;
		if (settings.dunks && dunk) {
			w += dunk.big ? 5 : 4;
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
		if (settings.swings) {
			const swing = Math.abs(after(k).p0 - st.p0);
			if (swing >= SWING_MIN) {
				w += swing * SWING_W;
			}
		}
		const { t0, t1 } = clipOf(k);
		if (w === 0) {
			rest.push({
				k,
				w: Math.abs(after(k).p0 - st.p0),
				t0,
				t1,
				period: st.period,
			});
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
		candidates.push({ k, w, t0, t1, kind, period: st.period });
	});

	// Each period its share of the length, as long as it is on the clock
	// (an overtime less than a quarter) - less any close finish in it, on
	// top of the length - filled from its own plays. What the players
	// called out before the tip take (see intro.ts), and the end of the
	// game, set aside first. (All of it from the play-by-play, there whole
	// from the start: the shares the same however much is staged.)
	const { regS, otS } = lengthsOf(events, numPeriods);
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
	const introEnd = tl.intro?.t1 ?? 0;
	const length = Math.max(
		0,
		settings.minutes * 60_000 * Math.max(0.25, rate) -
			costOf(tl, 0, introEnd) -
			FINISH_MS,
	);
	const cost = (t0: number, t1: number) =>
		t1 <= introEnd ? 0 : costOf(tl, Math.max(t0, introEnd), t1);
	const shown: { t0: number; t1: number; close: boolean }[] = picked.filter(
		(x) => x.finish,
	);
	// (In order: what one period leaves of its share, the next has - the
	// periods before it planned already, as they were staged. A period is
	// planned once all of it is in: its share filled from only some of its
	// plays, the rest coming in would change what it had - see parts.ts's
	// partsOf, a period staged in pieces.)
	const open = whole ? Infinity : (before[staged]?.period ?? Infinity);
	const periods = [
		...new Set([...picked, ...candidates, ...rest].map((x) => x.period)),
	]
		.filter((q) => q < open)
		.sort((a, b) => a - b);
	let left = 0;
	for (const q of periods) {
		const budget = (length * secsOf(q)) / gameS + left;
		const reel = fillReel({
			picked: picked.filter((x) => x.period === q && !x.finish),
			candidates: candidates.filter((x) => x.period === q),
			rest: rest.filter((x) => x.period === q),
			costOf: cost,
			budget,
			closeOnTop: settings.closeOnTop,
		});
		left = budget;
		for (const p of reel) {
			if (!(p.close && settings.closeOnTop)) {
				left -= cost(p.t0, p.t1);
			}
		}
		left = Math.max(0, left);
		shown.push(...reel);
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
export const fillReel = ({
	picked,
	candidates,
	rest,
	costOf,
	budget,
	closeOnTop,
}: {
	picked: { t0: number; t1: number; close: boolean }[];
	candidates: ReelCandidate[];
	rest: { k: number; w: number; t0: number; t1: number }[];
	costOf: (t0: number, t1: number) => number;
	budget: number;
	// A close finish shown on top of the budget, not out of it.
	closeOnTop: boolean;
}): { t0: number; t1: number; close: boolean }[] => {
	const shown = [...picked];
	let spent = 0;
	for (const p of merge(shown)) {
		spent += costOf(p.t0, p.t1);
	}
	// (On top of it, a close finish: what it takes, the rest of the game
	// still has.)
	if (closeOnTop) {
		for (const p of merge(shown.filter((x) => x.close))) {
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
	const pool = sorted.map((c) => ({ ...c, cost: costOf(c.t0, c.t1) }));
	const kinds = new Map<string, number>();
	const periods = new Map<number, number>();
	for (;;) {
		let best = -1;
		let value = -Infinity;
		pool.forEach((c, i) => {
			if (spent + c.cost > budget) {
				return;
			}
			const inPeriod = periods.get(c.period) ?? 0;
			const v =
				c.w *
				SAME_KIND ** (kinds.get(c.kind) ?? 0) *
				(inPeriod > 0 ? SAME_PERIOD ** inPeriod : NEW_PERIOD);
			if (v > value) {
				value = v;
				best = i;
			}
		});
		if (best < 0) {
			break;
		}
		const c = pool.splice(best, 1)[0]!;
		spent += c.cost;
		shown.push({ t0: c.t0, t1: c.t1, close: false });
		kinds.set(c.kind, (kinds.get(c.kind) ?? 0) + 1);
		periods.set(c.period, (periods.get(c.period) ?? 0) + 1);
	}
	for (const c of [...rest].sort((a, b) => b.w - a.w || a.k - b.k)) {
		const cost = costOf(c.t0, c.t1);
		if (spent + cost > budget) {
			continue;
		}
		spent += cost;
		shown.push({ t0: c.t0, t1: c.t1, close: false });
	}
	return merge(shown);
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
// ends in a break between periods ends long after its last play; one cut
// between two free throws, on the first of them - see parts.ts's
// sameCut.)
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

// From one stretch shown on to the next, the picture dips to black - down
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
