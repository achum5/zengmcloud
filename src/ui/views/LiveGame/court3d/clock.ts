import type { CourtTimeline, RawEvent } from "./director.ts";
import { whistledAt } from "./reviews.ts";
import { clockAt } from "./timeline.ts";
import { shownFast } from "./pictureSpeed.ts";

// THE CLOCKS ON SCREEN.
//
// Every play-by-play line carries the game clock when it happened; between
// two lines the clock runs down while the court shows the lead-in, reaching
// the line's time just as its text appears. It runs at real speed; where the
// picture runs fast through the walk up the floor (or cuts past it), the
// clock makes up the time the sim spent there. Through live play - a shot in
// the air, a rebound, a steal - it never stops: it runs on from one line
// straight into the next one's lead-in. Where the picture takes longer over
// it than the sim (the ball in the air longer than the sim gives the shot),
// it runs on true all the same, a little ahead of the sim's clock - and a
// little behind it where the picture is through with something sooner - and
// gives that back over the next trip up the floor - and with the period
// running out, it is out as time runs out, not crawling to 0.0 as the
// heave comes down (a shot as time runs out is up before it). After a
// whistle, a free throw or a ball out of bounds it waits for the ball to be
// back in play. The sim keeps no shot clock in the play-by-play, so the one
// on screen is read off possession: 24 when a team gets the ball, 14 after
// an offensive rebound, running with the game clock - and off once the game
// clock is shorter.

const SHOT_CLOCK_PRO = 24;
// A college game's (worker collegeLevel/simGame.ts COLLEGE_SHOT_CLOCK), 20
// after an offensive rebound.
const SHOT_CLOCK_COLLEGE = 30;

// The game's full shot clock, as its lines show it: a college game's run
// from 30, so some line reads more than a pro clock ever can. (`college`:
// a college game's for sure - a recap clip's few lines may never read
// past 24.)
export const shotClockLength = (
	events: RawEvent[],
	college = false,
): number => {
	if (college) {
		return SHOT_CLOCK_COLLEGE;
	}
	for (const e of events) {
		if (typeof e?.shotClock === "number" && e.shotClock > SHOT_CLOCK_PRO) {
			return SHOT_CLOCK_COLLEGE;
		}
	}
	return SHOT_CLOCK_PRO;
};
// The last seconds into a line run true even when the picture holds more
// than the sim's time (see buildClocks).
const LEAD_TRUE = 3.5;
// How far (seconds) the clock on screen may run ahead of the sim's - and, a
// shot still to go up, never out before it is (see buildClocks).
export const LEAD_MOST = 2.5;
const SHOT_UP = 0.1;
// The shot clock runs at most this much faster (or slower) than the game
// clock on screen, catching up with the sim's (see shotClockAt).
const RATE_MOST = 1.5;
// (In the last few seconds, no more than this share of what is left: what
// comes next gets the time the sim gives it.)
const LEAD_SHARE = 0.25;
// (The shot up already, or come down: more of it - what comes next is the
// ball taken out, or a board fought for.)
const LEAD_SHARE_GONE = 0.5;
// The clock ahead of the sim's gives that back over what comes after no
// faster than this share of the sim's time for it: it never runs visibly
// quick to (see the director's late).
const LEAD_BACK = 0.12;
// And down to this much (s) only - which it is brought up to as slowly,
// less ahead than that, or behind.
const LEAD_REST = 0.35;
// How far (seconds) it may run behind the sim's: a board come down with
// sooner than the sim has it, a trip over early. It runs true through that
// too, never hurried after the play. (Toward the end of a period, no more
// than this share of what is left: it is out as the sim's is.)
export const LAG_MOST = 1.5;
const LAG_SHARE = 0.1;
export const lagMost = (e: { clock: number }): number =>
	Math.min(LAG_MOST, Math.max(0, e.clock) * LAG_SHARE);
// What the director aims to leave the clock ahead by on a line (behind,
// below zero), from what it is ahead by on the last, the sim's time between
// them, and the most it may be ahead or behind (see leadMost, lagMost).
export const leadTo = (
	lead: number,
	gap: number,
	most: number,
	lag: number,
): number =>
	Math.max(
		-lag,
		Math.min(
			most,
			lead > LEAD_REST
				? Math.max(LEAD_REST, lead - gap * LEAD_BACK)
				: Math.min(LEAD_REST, lead + gap * LEAD_BACK),
		),
	);
// A whistle on a shot: the and-one, or the free throws.
export const SHOT_FOUL = /AndOne$|^pf(FG|TP)$/;
// A free throw: the clock stopped for it, the ball live off the last one
// missed or not.
const FREE_THROW = /^(ft|missFt)$/;
// A line with the shot already up, or come down: what its shot clock read
// holds nothing back.
const SHOT_GONE = /^(fg(?!a)|tp|miss|blk|drb|orb)/;
// A line that wins the other side's ball, still live.
const WINS_IT = /^(stl|drb)$/;
// What happens with the ball in play - what a trip thrown in after a dead
// ball can end in.
const IN_PLAY =
	/^(fga|tov$|stl$|pfNonShooting$|pfBonus$|outOfBounds$|heldBall$)/;

// HOW FAR AHEAD of the sim's (behind it, below zero) the clock on screen
// is as a line leaves it, the picture `shown` seconds over the stretch up
// to it, the clock reading `was` as that began (`last`, the sim's on the
// line before, less the `lead` it had there). It never goes back up; and,
// the ball in play all the while, it is as far either way as it gets running
// true: a little at most, and never so far that the period, or the shot
// clock with a shot still to go up, is out before the sim has it, or not
// out as it is. (Not ahead after a dead ball nothing was seen thrown in
// after - whatever is thrown about before it is put back in play - nor on
// past a whistle on the shot: it stops as he is hit.) One sum, for the
// clock and for the director staging to it (see Director.onTime).
export const leadOn = (
	e: RawEvent & { clock: number },
	o: {
		last: number;
		lead: number;
		was: number;
		shown: number;
		// The ball live since the last line - or thrown in and caught (`caught`).
		live: boolean;
		caught: boolean;
		shot: number | undefined;
	},
): number => {
	// (As it read on the last line.)
	const still = o.lead - (o.last - e.clock);
	const lag = -lagMost(e);
	if (!(o.live || (o.caught && IN_PLAY.test(e.type)))) {
		// (Dead: behind as it was, till it runs again.)
		return Math.max(still, o.lead < 0 ? Math.max(o.lead, lag) : 0);
	}
	const most =
		SHOT_FOUL.test(e.type) || FREE_THROW.test(e.type)
			? Math.max(0, still)
			: leadMost(e, o.shot);
	return Math.max(
		still,
		Math.min(most, Math.max(lag, o.shown - (o.was - e.clock))),
	);
};
// (The most it may be ahead as a line leaves it.)
export const leadMost = (
	e: RawEvent & { clock: number },
	shot: number | undefined,
): number =>
	SHOT_GONE.test(e.type)
		? Math.min(LEAD_MOST, Math.max(0, e.clock - SHOT_UP) * LEAD_SHARE_GONE)
		: Math.min(
				LEAD_MOST,
				Math.max(0, e.clock - SHOT_UP) * LEAD_SHARE,
				Math.max(0, (shot ?? Infinity) - SHOT_UP) * LEAD_SHARE,
			);
// The line after a shot's that says how it went.
const SHOT_OVER = /^(fg(?!a)|tp|miss|blk|pf(FG|TP)$)/;
// A shot is let go this soon after its line, if at all (ms).
const RELEASE_MOST = 2000;
// (And its line's time read no sooner than this (ms) before he gathers it.)
const GATHER_BACK = 500;

type Mark = { t: number; clock: number; period: number };

// A made basket (field goal or free throw; not an attempt - "fga..." - or a
// miss). The clock is reset by it; between free throws it doesn't matter.
const madeBasket = (e: RawEvent): boolean =>
	/^fg(?!a)/.test(e.type) || /^tp/.test(e.type) || e.type === "ft";

// The sim stops its clock on a made field goal this late in a period
// (seconds left): it starts again when the ball is inbounded.
const MAKE_STOPS = 120;

// A line the clock runs on through: the ball live. Not a turnover with no
// steal - the sim's are a whistle or the ball out of bounds, and the next
// trip's time starts when it is put back in play - nor a basket in the
// last two minutes of a period.
// (Nor one that counts as it was swatted on its way down: whistled. Nor a
// free throw missed with another to come: `next`, the line after it - see
// timedAfter.)
export const runsOn = (e: RawEvent, next?: RawEvent): boolean =>
	(e.goaltend === undefined &&
		!(
			e.type === "missFt" &&
			next &&
			/^(ft|missFt|sub|timeout)$/.test(next.type)
		) &&
		/^(fga|fg|tp|miss|blk|drb|orb)/.test(e.type) &&
		!e.type.endsWith("AndOne") &&
		!(
			(/^fg(?!a)/.test(e.type) || /^tp/.test(e.type)) &&
			typeof e.clock === "number" &&
			e.clock <= MAKE_STOPS
		)) ||
	(e.type === "stl" && e.outOfBounds !== true) ||
	e.type === "jumpBall";

// The next of the sim's lines after the i-th that carries the clock, shown yet
// or not.
export const timedAfter = (
	events: RawEvent[],
	i: number,
): RawEvent | undefined => {
	for (let k = i + 1; k < events.length; k++) {
		if (Number.isFinite(events[k]?.clock)) {
			return events[k];
		}
	}
	return undefined;
};

export type Clocks = {
	// Game clock marks in timeline order: at time t the clock read `clock`.
	marks: Mark[];
	// When the shot clock restarted, and from what.
	// `hold`: the clock is reset but not running - a basket was made, and it
	// starts again when the ball is inbounded (the next reset, at tl.poss).
	// `line`: not a reset at all - the sim's own reading on a line, which the
	// clock on screen reads exactly there (see shotClockAt).
	resets: { t: number; from: number; hold?: true; line?: true }[];
	// An Elam Ending: from when the game clock is off, played to a target
	// score instead.
	elam?: { t: number; target: number };
	// How long a period of it is (s), overtimes aside.
	length?: number;
};

export const buildClocks = (
	tl: CourtTimeline,
	events: RawEvent[],
	// A college game (see shotClockLength).
	college = false,
): Clocks => {
	const SHOT_CLOCK = shotClockLength(events, college);
	const RESET_ORB = SHOT_CLOCK === SHOT_CLOCK_PRO ? 14 : 20;
	const marks: Mark[] = [];
	const resets: Clocks["resets"] = [];
	let period = 1;
	let last: number | undefined;
	// What it read as the last clip ended, a period or more gone since.
	let gone: Mark | undefined;
	// From when the clock may run on toward the next line: the last line's
	// moment, if the ball stayed live.
	let live: number | undefined;
	// The last line that carried the sim's shot clock.
	let anchor:
		| { t: number; clock: number; shot: number; period: number }
		| undefined;
	// Whether this game's lines carry the shot clock at all (older saved
	// replays don't, and fall back to reading it off possession).
	let exact = false;
	// The game clock a period started at, while it still reads that: the
	// lines that open a period carry the shot clock as the last one left it
	// (the sim restarts it after logging them), so the new quarter came up
	// with the last one's 14 or 17 on it until the ball was inbounded. Before
	// any time has run in a period its shot clock is a full one.
	let fresh: number | undefined;
	const possStarts = tl.poss.map(([t]) => t).filter(Number.isFinite);
	const possStartSet = new Set(possStarts);
	// How far the clock on screen is ahead of the sim's (see LEAD_MOST).
	let lead = 0;
	// The first line of each clip of a reel after the first (see director's
	// newClip), and the sim's shot clock on it.
	const clipLines: { at: number; clock: number; shot?: number }[] = [];
	for (const [j, b] of tl.beats.entries()) {
		const e = events[b.i];
		if (!e) {
			continue;
		}
		if (e.type === "period" || e.type === "overtime") {
			period = typeof e.period === "number" ? e.period : period + 1;
			last = undefined;
			lead = 0;
			fresh = typeof e.clock === "number" ? e.clock : undefined;
			// (Between two clips of a reel - or after its last: nothing on the clock,
			// which reads as it did till the next one is cut to.)
			if ((e as { clipGap?: unknown }).clipGap === true) {
				last = fresh;
				live = undefined;
				gone = marks.at(-1);
				continue;
			}
		}
		// (Off for an Elam Ending: no reading to run it by.)
		if (typeof e.clock !== "number" || !Number.isFinite(e.clock)) {
			continue;
		}
		if (fresh !== undefined && e.clock < fresh) {
			fresh = undefined;
		}
		const logged = typeof e.shotClock === "number" ? e.shotClock : undefined;
		const shot =
			logged !== undefined && fresh !== undefined ? SHOT_CLOCK : logged;
		// A clip of a reel cut to: nothing of the last one's possession runs
		// on into it (see below).
		if (e.clipStart === true) {
			anchor = undefined;
			clipLines.push({
				at: b.actionStart,
				clock: e.clock,
				...(shot === undefined ? {} : { shot }),
			});
		}
		// The reading on the line - a shot's, as it goes up (see shotAt).
		const after = /^fga/.test(e.type) ? nextTimed(tl, events, j) : undefined;
		// (One called the other way at first, told once it has been looked at
		// again: the clock stopped at the whistle.)
		const at =
			whistledAt(tl.reviews, b.actionStart) ??
			shotAt(
				tl.ball,
				b,
				e,
				after ? { e: events[after.i]!, at: after.actionStart } : undefined,
			);
		// The lead-in runs the clock from the last line's reading to this one's -
		// unless the clock went up, which is a new period starting.
		if (last !== undefined && e.clock <= last) {
			// (What the clock read at the last line.)
			let was = last - lead;
			let from = Math.max(
				Math.min(live ?? b.preStart, b.preStart),
				marks.at(-1)?.t ?? -Infinity,
			);
			// Cut past the time between - a highlight cut to from the start of
			// its period, say: the clock jumps with the picture, at the cut, to
			// what it reads there - the line's, and the time the ball is live
			// from there to it - not run down to the play from the quarter's
			// start.
			const jump = lastCutIn(tl.cuts, from, at);
			if (jump !== undefined) {
				const goes =
					live === undefined
						? (inboundCaught(tl.ball, jump, b.actionStart) ?? jump)
						: jump;
				marks.push({
					t: Math.max(from, jump - 1),
					clock: gone?.clock ?? was,
					period: gone?.period ?? period,
				});
				was = Math.min(was, e.clock + Math.max(0, (at - goes) / 1000));
				from = jump;
			}
			let caught = false;
			if (live === undefined) {
				// A dead ball: the clock waits for it to be put back in play -
				// the inbound caught.
				const inbound = inboundCaught(tl.ball, from, b.actionStart);
				if (inbound !== undefined) {
					marks.push({ t: from, clock: was, period });
					from = inbound;
					caught = true;
				}
			}
			marks.push({ t: from, clock: was, period });
			// The time the sim spent in the lead-in that the picture runs through
			// fast (or cuts past): the clock runs true on either side of it and
			// makes up the rest there.
			// Where the picture holds more than the sim's time, the play itself -
			// what leads straight into the line - still runs true, and the
			// clock takes less of the time before it (waiting, if it must).
			const fast = fastIn(shownFast(tl), from, at);
			const cut = jump === undefined ? lastCutIn(tl.cuts, from, at) : undefined;
			const shown = (at - from) / 1000;
			// (The same whether the picture runs through part of it fast or
			// not: each trip is staged to the clock as this leaves it, whichever
			// way it is watched.)
			lead =
				cut !== undefined
					? Math.max(0, lead - (last - e.clock))
					: leadOn(e as RawEvent & { clock: number }, {
							last,
							lead,
							was,
							shown,
							live: live !== undefined,
							caught,
							shot,
						});
			const now = e.clock - lead;
			const gap = was - now;
			if (
				e.clock === 0 &&
				!upAtTheHorn(e) &&
				live !== undefined &&
				!fast &&
				cut === undefined &&
				shown > gap
			) {
				// Time running out: out on time, and stopped there.
				marks.push({ t: from + gap * 1000, clock: 0, period });
			} else if (fast) {
				const [f0, f1] = fast;
				const tail = Math.min((at - f1) / 1000, gap);
				const head = Math.min((f0 - from) / 1000, gap - tail);
				marks.push(
					{ t: f0, clock: was - head, period },
					{ t: f1, clock: now + tail, period },
				);
			} else if (cut !== undefined && gap > shown) {
				marks.push(
					{ t: cut - 1, clock: was - (cut - 1 - from) / 1000, period },
					{ t: cut, clock: now + (at - cut) / 1000, period },
				);
			} else if (shown > gap + 0.05 && shown > LEAD_TRUE) {
				// (The ball live all the while, it never stops: a little of it
				// runs down before that too, slower.)
				const tail = Math.min(live === undefined ? gap : gap * 0.75, LEAD_TRUE);
				marks.push({
					t: at - tail * 1000,
					clock: now + tail,
					period,
				});
			}
		} else {
			lead = 0;
		}
		marks.push({ t: at, clock: e.clock - lead, period });
		if (shot !== undefined) {
			// The sim's own shot clock (games simmed since it started logging
			// it). If it reads anything but the last line's, run down by the game
			// clock between them, the clock was reset in between - an offensive
			// rebound (to 14, up or down), a foul, a new possession - and that
			// happened on the earlier line, so it restarts there, not here.
			// (A new possession already gets its fresh clock when the ball is
			// inbounded - see tl.poss below - so it isn't restarted twice. One
			// that starts on this line, a steal, leaves the last one's to be -
			// also when the ball was loose for a moment before he had it: it is
			// his side's from when it was knocked away.)
			const own = possStartSet.has(b.actionStart)
				? b.actionStart
				: WINS_IT.test(e.type) &&
					  (e as { outOfBounds?: unknown }).outOfBounds !== true
					? possStarts.findLast(
							(t) => t > (anchor?.t ?? Infinity) && t < b.actionStart,
						)
					: undefined;
			if (
				anchor !== undefined &&
				anchor.period === period &&
				Math.abs(shot - (anchor.shot - (anchor.clock - e.clock))) > 0.5 &&
				!possStarts.some(
					(t) => t > (anchor?.t ?? Infinity) && t < (own ?? b.actionStart),
				)
			) {
				resets.push({
					t: anchor.t,
					from: Math.min(SHOT_CLOCK, shot + (anchor.clock - e.clock)),
				});
			}
			// A line that hands the ball over (a defensive rebound, a steal)
			// carries the clock of the possession that just ended; the new
			// one starts fresh there (tl.poss), so it isn't an anchor for it.
			if (own === undefined) {
				resets.push({ t: b.actionStart, from: shot, line: true });
				anchor = { t: b.actionStart, clock: e.clock, shot, period };
			}
			exact = true;
		}
		last = e.clock;
		gone = undefined;
		live = runsOn(e, timedAfter(events, b.i)) ? at : undefined;
		if (madeBasket(e)) {
			// Reset by the make, and stopped until the inbound - it doesn't run
			// on toward zero while the ball is dead.
			resets.push({ t: b.actionStart, from: SHOT_CLOCK, hold: true });
		}
		if (exact) {
			// Read off the sim, line by line - no guessing.
		} else if (e.type === "orb") {
			resets.push({ t: b.actionStart, from: RESET_ORB });
		} else if (
			e.type === "jumpBall" ||
			e.type === "period" ||
			e.type === "overtime"
		) {
			// A fresh clock to start a period, whoever has the ball.
			resets.push({ t: b.actionStart, from: SHOT_CLOCK });
		}
	}
	for (const [t] of tl.poss) {
		if (Number.isFinite(t)) {
			resets.push({ t, from: SHOT_CLOCK });
		}
	}
	// At each cut to a clip, the shot clock as it read there: running down
	// with the game clock to the sim's own reading on its first line (a fresh
	// one, without it).
	for (const c of clipLines) {
		const cut = lastCutIn(tl.clips ?? [], -Infinity, c.at + 1);
		if (cut === undefined) {
			continue;
		}
		const game = clockAt(marks, cut) ?? c.clock;
		resets.push({
			t: cut,
			from:
				c.shot === undefined
					? SHOT_CLOCK
					: Math.min(SHOT_CLOCK, c.shot + Math.max(0, game - c.clock)),
		});
	}
	// Stable, so at one moment the later entry - the more specific one - wins.
	resets.sort((a, b) => a.t - b.t);
	// The Elam target, from the first moment of the line it is set on (or the
	// next one shown, if that line has nothing of its own to show).
	const ei = events.findIndex(
		(e) =>
			e.type === "elamActive" &&
			typeof (e as { target?: unknown }).target === "number",
	);
	const at = ei < 0 ? undefined : tl.beats.find((b) => b.i >= ei);
	const longest = marks[0]?.clock ?? 0;
	return {
		marks,
		// (The first line of the game is a moment off its start at the most.)
		length: Math.ceil(longest / 60) * 60,
		resets,
		...(ei >= 0
			? {
					elam: {
						t: at ? at.preStart : tl.end,
						target: (events[ei] as unknown as { target: number }).target,
					},
				}
			: {}),
	};
};

// When the first pass from one man to another in [a, b) - the inbound, after
// a dead ball - is caught, if there is one: in the air to him, or bounced
// to him (down off the floor and up into his hands).
export const inboundCaught = (
	ball: CourtTimeline["ball"],
	a: number,
	b: number,
): number | undefined => {
	let lo = 0;
	let hi = ball.length;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (ball[mid]!.t0 < a) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	for (let i = lo; i < ball.length; i++) {
		const s = ball[i]!;
		if (s.t0 >= b) {
			break;
		}
		// (Not the ball handed over to the man who takes it out.)
		if (s.kind !== "fly" || !("pid" in s.from) || s.dead) {
			continue;
		}
		const up = ball[i + 1];
		const to =
			"pid" in s.to
				? s
				: up?.kind === "fly" &&
					  !("pid" in up.from) &&
					  "pid" in up.to &&
					  up.t0 - s.t1 < 1
					? up
					: undefined;
		if (to && to.t1 < b) {
			return to.t1;
		}
	}
	return undefined;
};

// The next line after the j-th that carries the clock.
const nextTimed = (
	tl: CourtTimeline,
	events: RawEvent[],
	j: number,
): CourtTimeline["beats"][number] | undefined => {
	for (let k = j + 1; k < tl.beats.length; k++) {
		const e = events[tl.beats[k]!.i];
		if (typeof e?.clock === "number" && Number.isFinite(e.clock)) {
			return tl.beats[k];
		}
	}
	return undefined;
};

// When the shot on a line at t is let go by him - the ball off his hands -
// if it is soon enough.
const releaseOf = (
	ball: CourtTimeline["ball"],
	t: number,
	pid: unknown,
): number | undefined => {
	let lo = 0;
	let hi = ball.length;
	while (lo < hi) {
		const mid = (lo + hi) >> 1;
		if (ball[mid]!.t0 < t) {
			lo = mid + 1;
		} else {
			hi = mid;
		}
	}
	for (let i = lo; i < ball.length; i++) {
		const s = ball[i]!;
		if (s.t0 > t + RELEASE_MOST) {
			break;
		}
		if (s.kind === "fly" && "pid" in s.from && s.from.pid === pid) {
			return s.t0;
		}
	}
	return undefined;
};

// Put back up, or tipped, as time runs out: the shot and how it went on one
// line, and up before the horn as any other.
const upAtTheHorn = (e: RawEvent): boolean =>
	e.clock === 0 && /^(fg|miss)(PutBack|TipIn)/.test(e.type);

// WHEN A LINE IS, FOR THE CLOCK: its own moment - but a shot's is as it
// goes up. The sim has a shot up on its line and in, or off, on the next,
// so long after; the picture has him gather it (the line's moment), let
// it go, and the ball get there - longer. The clock reads the line's time
// at the moment that leaves the ball the sim's time to get there: that
// long before it does, wherever the ball is then - on its way up already,
// the picture's shot longer in the air than the sim's - and no sooner
// than a moment before he gathers it. A shot the period ends on: as it
// is let go (it is up before the horn).
export const shotAt = (
	ball: CourtTimeline["ball"],
	b: { actionStart: number; preStart?: number },
	e: RawEvent,
	// The next line that carries the clock, and its moment (ms).
	next: { e: RawEvent; at: number } | undefined,
): number => {
	if (upAtTheHorn(e)) {
		return releaseOf(ball, b.actionStart, e.pid) ?? b.actionStart;
	}
	if (
		!/^fga/.test(e.type) ||
		!next ||
		typeof e.clock !== "number" ||
		typeof next.e.clock !== "number"
	) {
		return b.actionStart;
	}
	const release = releaseOf(ball, b.actionStart, e.pid);
	if (next.e.clock === 0) {
		return release === undefined
			? b.actionStart
			: Math.min(release, (b.actionStart + next.at) / 2);
	}
	const gap = e.clock - next.e.clock;
	if (!SHOT_OVER.test(next.e.type) || gap < 0) {
		return b.actionStart;
	}
	return Math.max(
		b.preStart ?? -Infinity,
		b.actionStart - GATHER_BACK,
		next.at - gap * 1000,
	);
};

// The part of the last fast stretch in [a, b) that is in it, if any.
const fastIn = (
	fast: [number, number][],
	a: number,
	b: number,
): [number, number] | undefined => {
	let out: [number, number] | undefined;
	for (const [f0, f1] of fast) {
		if (f0 >= b) {
			break;
		}
		if (f1 > a) {
			out = [Math.max(a, f0), Math.min(b, f1)];
		}
	}
	return out && out[1] - out[0] > 1 ? out : undefined;
};

// The last cut in [a, b), if any.
export const lastCutIn = (
	cuts: number[],
	a: number,
	b: number,
): number | undefined => {
	let out: number | undefined;
	for (const c of cuts) {
		if (c >= b) {
			break;
		}
		if (c >= a) {
			out = c;
		}
	}
	return out;
};

const lastAt = <T extends { t: number }>(list: T[], t: number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]!.t <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};

// The game clock (seconds left in the period) at time t, or undefined before
// the first line with a clock.
export const gameClockAt = (c: Clocks, t: number): number | undefined =>
	clockAt(c.marks, t);

// The period on at time t - or, between two, the one just ended.
export const periodAt = (c: Clocks, t: number): number | undefined =>
	c.marks[lastAt(c.marks, t)]?.period;

// THE BOARDS' TURNS, by the game's clock (see arenaAds.ts AdPlan): how many
// times by t they have changed over - at every :30 and :00 the clock comes
// to, a new period on from where the last one left them. (An Elam Ending's
// clock is off: by time.)
export const AD_SECONDS = 30;
export const adTurnAt = (c: Clocks, t: number): number => {
	const at = c.elam ? Math.min(t, c.elam.t) : t;
	const left = gameClockAt(c, at);
	if (left === undefined || !Number.isFinite(left)) {
		return 0;
	}
	const period = Math.max(1, periodAt(c, at) ?? 1);
	const each = Math.ceil((c.length ?? 0) / AD_SECONDS);
	const turn = Math.max(0, period * each - Math.ceil(left / AD_SECONDS));
	return turn + Math.floor((t - at) / (AD_SECONDS * 1000));
};

// THE LAST TWO MINUTES: from two minutes left in the last period a team can
// use only two more timeouts, and an overtime gives each team two of its own,
// so from then on - the breaks after included, and the final - the score bug
// carries the game's own count (see CustomScoreBug). Whether that's so at t.
export const FINAL_STRETCH = 2 * 60;
export const finalStretchAt = (
	c: Clocks,
	t: number,
	numPeriods: number,
): boolean => {
	const m = c.marks[lastAt(c.marks, t)];
	if (!m) {
		return false;
	}
	if (m.period > numPeriods) {
		return true;
	}
	const clock = gameClockAt(c, t);
	return (
		m.period === numPeriods && clock !== undefined && clock <= FINAL_STRETCH
	);
};

export const shotClockAt = (c: Clocks, t: number): number | undefined => {
	const game = gameClockAt(c, t);
	const i = lastAt(c.resets, t);
	if (game === undefined || i < 0) {
		return undefined;
	}
	const r = c.resets[i]!;
	if (r.hold) {
		return r.from > game ? undefined : r.from;
	}
	const start = gameClockAt(c, r.t);
	if (start === undefined || start < game) {
		return undefined;
	}
	// It runs with the game clock on screen - stopped when that is - down to
	// exactly what the sim has on its next line. (The game clock on screen
	// can be a little ahead of the sim's, and give it back - see LEAD_MOST -
	// so the shot clock runs that little faster or slower to get there: it
	// never jumps at the line.)
	const next = c.resets[i + 1];
	const end = next?.line ? gameClockAt(c, next.t) : undefined;
	const rate =
		next && end !== undefined && start - end > 0.5 && next.from < r.from
			? Math.min(
					RATE_MOST,
					Math.max(1 / RATE_MOST, (r.from - next.from) / (start - end)),
				)
			: 1;
	const left = Math.max(0, r.from - (start - game) * rate);
	// Turned off when it can't run out before the period does.
	return left > game ? undefined : left;
};

export const formatGameClock = (seconds: number): string => {
	if (seconds < 60) {
		return seconds.toFixed(1);
	}
	const s = Math.floor(seconds);
	return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}`;
};
