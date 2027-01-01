import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import {
	clockGame,
	clockGameWhen,
	type ClockGame,
} from "../../../../common/clockGame.ts";
import { COURT3D_SPEEDS } from "../../../../common/court3dSpeeds.ts";
import { haveOf, makeClockJoin, makeReach, type Have } from "./clockJoin.ts";
import { joinTakes, joinTook } from "./joinTime.ts";
import {
	clockPast,
	clockReelAt,
	clockReelLeft,
	clockReelNext,
	clockReelOn,
	clockSegments,
	planClockReel,
	stepClock,
	wholeOn,
	type ClockSegment,
	type ClockTimeline,
} from "./clockReel.ts";
import { partsOf, startsPeriod } from "./parts.ts";

// A game on the league's clock in 3D: its biggest plays, each as the clock
// gets to it, the same ones at the same moments on every device.

const TIP = 1_000_000;

// A trip every 15 seconds: threes and twos in and out, a trip to the
// line, a turnover now and then. `run`: the home side scores each of its trips from there on (0 to 1
// through the game), the visitors none.
const gameOf = (run = 2, periods = 4) => {
	const events: any[] = [{ type: "init", boxScore: {} }];
	const scoring: number[] = [];
	const periodEnds: number[] = [];
	const TYPES = ["fgAtRim", "missTp", "tp", "tov", "ft", "missAtRim"];
	let n = 0;
	for (let period = 0; period < periods; period++) {
		if (period > 0) {
			events.push({ type: "period", period: period + 1, clock: 720 });
		}
		for (let clock = 720; clock >= 0; clock -= 15) {
			const t = (n % 2) as 0 | 1;
			const pid = 1 + t * 10 + (n % 5);
			if (clock === 720) {
				if (period === 0) {
					events.push({ type: "jumpBall", t, pid, pid2: 30, clock });
				}
				continue;
			}
			const far = (period * 720 + 720 - clock) / (periods * 720) >= run;
			const type = far
				? t === 0
					? "fgAtRim"
					: "missTp"
				: TYPES[Math.floor(n / 2) % TYPES.length]!;
			const pts =
				type === "tp" ? 3 : type.startsWith("fg") ? 2 : type === "ft" ? 1 : 0;
			// (A trip to the line: both of them in.)
			for (let k = 0; k < (type === "ft" ? 2 : 1); k++) {
				events.push({ type, t, pid, clock });
				if (pts) {
					events.push({ type: "stat", t, pid, s: "pts", amt: pts });
					scoring.push(period * 720 + 720 - clock, t, pts);
				}
			}
			if (type.startsWith("miss")) {
				events.push({ type: "drb", t: 1 - t, pid: 30, clock });
			}
			n += 1;
		}
		events.push({ type: "endOfPeriod", clock: 0 });
		periodEnds.push((period + 1) * 720);
	}
	events.push({ type: "gameOver" });
	return { events, scoring, periodEnds };
};
const clockOf = (
	g: ReturnType<typeof gameOf>,
	msPerMinute: number,
	speed3d?: number,
): ClockGame =>
	clockGame({
		onClock: { tipAt: TIP, msPerMinute, speed3d },
		periodEnds: g.periodEnds,
		scoring: g.scoring,
		numPeriods: 4,
	} as any)!;

// Staged: a second of the clock a second of the game, a break sixteen, most
// of it run through fast.
const BREAK = 16_000;
const staged = (events: any[], from = 0, upTo = Infinity): ClockTimeline => {
	const beats: ClockTimeline["beats"] = [];
	const fast: [number, number][] = [];
	let at = 0;
	let before = 720;
	let end = 0;
	let first: number | undefined;
	for (const [i, e] of events.entries()) {
		if (e.type === "stat" || e.type === "init") {
			continue;
		}
		if (e.type === "period") {
			fast.push([at + 1000, at + BREAK - 1000]);
			at += BREAK;
			before = 720;
		}
		at += Math.max(0, before - (e.clock ?? before)) * 1000 + 50;
		before = e.clock ?? before;
		if (i < upTo) {
			end = at + 1000;
			beats.push({
				i,
				type: e.type,
				preStart: at - 1000,
				actionStart: at,
				end: at + 1000,
			});
			if (i >= from) {
				first ??= at - 1000;
			}
		}
	}
	return {
		beats,
		end,
		fast,
		...(from > 0 ? { from: first } : {}),
		...(upTo < events.length ? { upTo } : {}),
	};
};

// A league day of twenty minutes.
const PER_MINUTE = 2857;

describe("the plays picked", () => {
	const g = gameOf();
	const game = clockOf(g, PER_MINUTE);
	const { plays, rests, speed } = planClockReel(game, g.events);

	test("each as the clock gets to it, no two at once, tip and end among them", () => {
		assert.isAbove(plays.length, 30);
		for (const [n, play] of plays.entries()) {
			const e = g.events[play.k];
			if (typeof e.clock === "number") {
				const period = g.events
					.slice(0, play.k)
					.filter((x) => x.type === "period").length;
				assert.closeTo(
					play.at,
					clockGameWhen(game, { period, at: period * 720 + 720 - e.clock }),
					1,
				);
			}
			const next = plays[n + 1];
			if (next) {
				assert.isAtMost(play.at + play.tail, next.at - next.lead + 1e-6);
			}
		}
		assert.strictEqual(g.events[plays[0]!.k].type, "jumpBall");
		assert.strictEqual(g.events[plays.at(-1)!.k].type, "gameOver");
		assert.closeTo(plays.at(-1)!.at, game.endsAt, 1);
	});

	test("the same ones each time", () => {
		assert.deepStrictEqual(planClockReel(game, gameOf().events), {
			plays,
			rests,
			speed,
		});
	});

	test("a slower day has time for more of them", () => {
		const slow = planClockReel(clockOf(g, 3 * PER_MINUTE), g.events);
		assert.isAbove(slow.plays.length, 1.5 * plays.length);
	});

	test("a close finish gets more of its plays than one long decided", () => {
		const late = (run?: number) => {
			const h = gameOf(run);
			const c = clockOf(h, PER_MINUTE);
			const from = clockGameWhen(c, { period: 3, at: 4 * 720 - 180 });
			return planClockReel(c, h.events).plays.filter((x) => x.at >= from)
				.length;
		};
		assert.isAbove(late(), late(0.3));
	});

	test("halftime, longer than there is of it to watch: out warming up", () => {
		assert.strictEqual(rests.length, 1);
		const { from, to, period } = rests[0]!;
		assert.strictEqual(period, 2);
		assert.isAbove(from, game.periods[1]!.endsAt);
		assert.isAbove(to - from, 20_000);
		assert.isTrue(plays.every((x) => x.at <= from || x.at - x.lead >= to));
	});
});

describe("on the timeline", () => {
	const g = gameOf();
	const game = clockOf(g, PER_MINUTE);
	const plan = planClockReel(game, g.events);
	const tl = staged(g.events);
	const list = clockSegments(plan, tl, g.events.length);
	const beat = (k: number) => tl.beats.find((b) => b.i === k)!;

	test("each play's shot goes down the moment the clock gets to it", () => {
		for (const play of plan.plays) {
			const on = clockReelAt(list, play.at)!;
			assert.closeTo(on.t, beat(play.k).actionStart, 30);
		}
	});

	test("one stretch after another, the game going forward all the while", () => {
		for (const [n, seg] of list.entries()) {
			const next = list[n + 1];
			if (next) {
				assert.closeTo(seg.endsAt, next.startsAt, 1);
			}
			for (const [i, m] of seg.marks.entries()) {
				const was = seg.marks[i - 1];
				assert.isTrue(!was || (m.at > was.at && m.t >= was.t));
			}
		}
		const game3d = list.filter((x) => !x.rest);
		for (const [n, seg] of game3d.entries()) {
			assert.isTrue(n === 0 || seg.t0 >= game3d[n - 1]!.t1);
		}
	});

	test("never slower than life, but in a break", () => {
		for (const seg of list) {
			for (const [i, m] of seg.marks.entries()) {
				const was = seg.marks[i - 1];
				const inBreak = tl.beats.some(
					(b) =>
						b.type === "endOfPeriod" &&
						m.t >= b.actionStart - 1000 &&
						m.t <= b.actionStart + BREAK + 1000,
				);
				if (was && m.at - was.at > 100 && !inBreak && !seg.rest) {
					assert.isAbove((m.t - was.t) / (m.at - was.at), 0.9);
				}
			}
		}
	});

	test("a device that has only some of the game staged shows the same of it", () => {
		const parts = partsOf(g.events);
		const [a, b] = [parts[2]!, parts[5]!];
		const some = staged(g.events, a.from, b.to + 1);
		const mine = clockSegments(plan, some, g.events.length);
		let same = 0;
		for (let now = TIP; now < game.endsAt; now += 137) {
			const here = clockReelAt(mine, now);
			const there = clockReelAt(list, now)!;
			if (here && !here.seg.rest) {
				assert.closeTo(here.t, there.t, 1500);
				same += Math.abs(here.t - there.t) < 1 ? 1 : 0;
			} else if (here) {
				assert.deepStrictEqual(there.seg.rest, { period: 2 });
			}
		}
		assert.isAbove(same, 100);
		// (Nothing else of it is made out to be there.)
		assert.isTrue(
			mine.every((x) => x.rest || (x.t0 >= some.from! && x.t1 <= some.end)),
		);
	});

	test("what is on next is what the clock comes to once this is over", () => {
		for (let now = TIP - 5000; now < game.endsAt; now += 1370) {
			const next = clockReelNext(list, now);
			const here = clockReelAt(list, now);
			if (here?.seg.over) {
				assert.strictEqual(next, undefined);
				continue;
			}
			assert.isAbove(next!.at, now);
			assert.strictEqual(
				next!.seg,
				list[here ? list.indexOf(here.seg) + 1 : 0],
			);
			assert.strictEqual(next!.t, next!.seg.t0);
			assert.closeTo(clockReelAt(list, next!.at + 1)!.t, next!.t, 60);
		}
	});

	test("what is cut past in the middle of one is known before it is", () => {
		const some = {
			...tl,
			skips: tl.beats.flatMap(({ actionStart: at }, n) =>
				(tl.beats[n + 1]?.actionStart ?? at) - at > 4000
					? [[at + 700, at + 3000] as const]
					: [],
			),
		};
		let cuts = 0;
		for (const seg of clockSegments(plan, some, g.events.length)) {
			if (seg.rest) {
				continue;
			}
			const last = Math.min(seg.endsAt, seg.startsAt + 60_000);
			let was = seg.t0;
			let said: ReturnType<typeof clockPast>;
			for (let now = seg.startsAt; now < last; now += 16) {
				const { t } = clockReelAt([seg], now)!;
				if (t - was > 1000) {
					assert.isAtMost(said!.at, now);
					assert.closeTo(said!.t, t, 60);
					cuts += 1;
				} else {
					assert.isTrue(!said || said.at > now || said.t - was < 1000);
				}
				was = t;
				said = clockPast(seg, now);
			}
		}
		assert.isAbove(cuts, 20);
	});

	test("gone on into the next part only for a play this one has not all of", () => {
		const mine = list.filter((x) => !x.rest);
		let short = 0;
		for (let upTo = 20; upTo < g.events.length; upTo += 7) {
			const tl = staged(g.events, 0, upTo);
			const some = clockSegments(plan, tl, g.events.length);
			const plays = some.filter((x) => !x.rest);
			const last = plays.at(-1)!;
			const cut = plays.filter((x) => !wholeOn(x, mine, tl.end));
			assert.isTrue(cut.every((x) => x === last));
			for (const [n, seg] of plays.entries()) {
				const next = plays[n + 1];
				const on = clockReelOn(some, seg.startsAt + 1, mine, tl.end);
				const there = clockReelNext(some, seg.startsAt + 1, mine);
				if (next && some[some.indexOf(seg) + 1] === next && next !== last) {
					assert.isFalse(on.onward);
					assert.strictEqual(on.next!.seg, next);
					assert.strictEqual(on.next!.t, there!.t);
				} else if (!next) {
					// (Where the clock is by then - in the middle of this one, if
					// it was cut short.)
					assert.isTrue(on.onward || !!seg.over);
					assert.deepEqual(on.next, there);
				}
			}
			// (Up to where the two part ways only.)
			const first = plays[0]!;
			assert.isTrue(wholeOn(first, mine, first.t1));
			assert.isFalse(wholeOn(first, mine, first.t1 - 1));
			// (No further part in: this one, whatever it has.)
			assert.isFalse(clockReelOn(some, last.startsAt + 1, undefined, 0).onward);
			short += cut.length;
		}
		assert.isAbove(short, 5);
	});

	test("nothing staged yet: only the long break", () => {
		const none = clockSegments(plan, undefined, g.events.length);
		assert.deepStrictEqual(
			none.map((x) => x.rest),
			[{ period: 2 }],
		);
	});
});

describe("at a speed of its own", () => {
	const g = gameOf();
	const tl = staged(g.events);
	const at = (speed: number) => {
		const plan = planClockReel(clockOf(g, PER_MINUTE, speed), g.events);
		return { plan, list: clockSegments(plan, tl, g.events.length) };
	};
	const speeds = COURT3D_SPEEDS.map(at);

	test("the quicker, the more plays - none a blink", () => {
		for (const [n, { plan }] of speeds.entries()) {
			if (n > 0) {
				assert.isAtLeast(plan.plays.length, speeds[n - 1]!.plan.plays.length);
			}
			for (const play of plan.plays) {
				assert.isAtLeast(play.lead + play.tail, 2300 - 1e-6);
			}
		}
		assert.isAbove(
			speeds.at(-1)!.plan.plays.length,
			1.2 * speeds[0]!.plan.plays.length,
		);
		assert.deepStrictEqual(
			planClockReel(clockOf(g, PER_MINUTE), g.events),
			speeds[0]!.plan,
		);
	});

	test("each shot still goes down as the clock gets to it", () => {
		for (const { plan, list } of speeds) {
			for (const play of plan.plays) {
				const beat = tl.beats.find((b) => b.i === play.k)!;
				assert.closeTo(
					clockReelAt(list, play.at)!.t,
					beat.actionStart,
					60 * plan.speed,
				);
			}
		}
	});

	test("led into at that speed, the teams warming up at life's", () => {
		for (const { plan, list } of speeds) {
			for (const seg of list) {
				const [a, b] = seg.marks;
				const pace = (b!.t - a!.t) / (b!.at - a!.at);
				if (seg.rest) {
					assert.closeTo(pace, 1, 1e-6);
				} else if (seg.t0 > 0 && a!.t < b!.t) {
					assert.isAtLeast(pace, plan.speed - 1e-6);
				}
			}
		}
	});
});

describe("the picture's clock", () => {
	const g = gameOf();
	const game = clockOf(g, PER_MINUTE);
	const plan = planClockReel(game, g.events);
	const tl = staged(g.events);
	const list = clockSegments(plan, tl, g.events.length);

	const device = (cursor: number, on: ClockSegment[] = list) => {
		const s = {
			t: 0,
			last: undefined as number | undefined,
			pace: 1,
			paceAt: -1,
			snapCam: false,
			keyDip: -Infinity,
			keyHold: -Infinity,
			jumpTo: -1,
			readyFor: -1,
			clockAt: undefined as number | undefined,
		};
		const page = { cursor, jumps: 0 };
		return {
			s,
			page,
			frame: (now: number, room: number, making?: number) =>
				stepClock(
					s,
					{
						cursor: page.cursor,
						eventsLength: g.events.length,
						// (On through the next line, as the page goes.)
						onReady: () => {
							page.cursor = tl.beats.find((b) => b.i >= page.cursor)!.i + 1;
						},
						onJump: (to) => {
							page.cursor = to;
							page.jumps += 1;
						},
					},
					on,
					tl,
					now,
					room,
					true,
					making,
				),
		};
	};

	test("two devices, one come in late, drawing at their own pace: one picture", () => {
		const a = device(0);
		const b = device(0);
		for (let n = 0; n <= 3600; n++) {
			const ms = (n * 1000) / 60;
			a.frame(ms, TIP + 60_000 + ms);
			if (n >= 2400 && n % 3 === 0) {
				b.frame(9e6 + ms, TIP + 60_000 + ms);
			}
		}
		assert.closeTo(a.s.t, b.s.t, 1);
	});

	test("the page is taken along: every line, none before its time", () => {
		const d = device(0);
		for (let ms = 0; ms < game.endsAt - TIP + 5000; ms += 50) {
			const { seg } = d.frame(ms, TIP + ms);
			const shown = tl.beats.findLast((b) => b.i < d.page.cursor);
			if (seg && !seg.rest && shown) {
				assert.isAtMost(shown.actionStart, d.s.t + 1);
			}
		}
		assert.strictEqual(d.page.cursor, g.events.length);
		assert.isAbove(d.page.jumps, 10);
	});

	test("come in on at halftime: the first half in", () => {
		const { from, cursor } = plan.rests[0]!;
		const horn = g.events.findLastIndex(
			(event, i) => i < cursor && event.type === "endOfPeriod",
		);
		assert.isAbove(horn, 0);
		assert.isAbove(
			g.events.findIndex((event, i) => i >= cursor && event.type === "period"),
			0,
		);
		for (const on of [list, clockSegments(plan, undefined, 0)]) {
			const d = device(0, on);
			assert.deepStrictEqual(d.frame(5, from + 1000).seg?.rest, { period: 2 });
			assert.strictEqual(d.page.cursor, cursor);
			d.frame(21, from + 1016);
			assert.strictEqual(d.page.jumps, 1);
		}
	});

	test("nothing on: black, and ready where it comes up next", () => {
		const parts = partsOf(g.events);
		const some = staged(g.events, parts[4]!.from);
		const mine = clockSegments(plan, some, g.events.length);
		const d = device(0, mine);
		const first = mine.find((x) => !x.rest)!;
		const { seg } = d.frame(5, TIP + 1000);
		assert.isUndefined(seg);
		assert.strictEqual(d.s.keyHold, 5);
		assert.strictEqual(d.s.t, first.t0);
		assert.strictEqual(d.frame(21, first.startsAt + 1).seg, first);
	});

	test("made ready on a play that is over by then: on the next, and up as that begins", () => {
		const k = list.findIndex(
			(x, i) =>
				i > 4 &&
				!x.rest &&
				!list[i + 1]!.rest &&
				x.endsAt - x.startsAt > 2000 &&
				x.endsAt - x.startsAt < 4900 &&
				list[i + 1]!.startsAt - x.endsAt < 1000,
		);
		const seg = list[k]!;
		const next = list[k + 1]!;
		// (Three seconds to make its first picture ready, half a second in.)
		const d = device(0);
		const from = seg.startsAt + 500;
		for (let ms = 0; from + ms < next.startsAt; ms += 50) {
			const making = ms < 3000 ? 3000 - ms : undefined;
			assert.isUndefined(d.frame(ms, from + ms, making).seg);
			assert.strictEqual(d.s.t, next.t0);
		}
		assert.strictEqual(d.frame(1e4, next.startsAt + 1).seg, next);
		// (Ready at once: come in on that very play - and it stays on to its end.)
		const quick = device(0);
		assert.strictEqual(quick.frame(0, from).seg, seg);
		assert.strictEqual(quick.frame(3000, seg.endsAt - 100).seg, seg);
		assert.isUndefined(device(0).frame(0, seg.endsAt - 100).seg);
	});

	test("how long there is of it", () => {
		const some = clockSegments(
			plan,
			staged(g.events, 0, partsOf(g.events)[4]!.to + 1),
			g.events.length,
		);
		const end = some.at(-1)!.endsAt;
		assert.approximately(clockReelLeft(some, end - 2000), 2000, 0.01);
		assert.strictEqual(clockReelLeft(some, end + 2000), 0);
		assert.strictEqual(clockReelLeft(list, TIP), Infinity);
	});
});

describe("coming in on it", () => {
	const g = gameOf();
	const game = clockOf(g, PER_MINUTE);
	const parts = partsOf(g.events);
	// When the clock gets into a part, and through it.
	const into = (k: number) => {
		const e = g.events
			.slice(parts[k]!.from)
			.find((x) => typeof x.clock === "number" && x.type !== "period");
		const period = g.events
			.slice(0, g.events.indexOf(e))
			.filter((x) => x.type === "period").length;
		return clockGameWhen(game, { period, at: period * 720 + 720 - e.clock });
	};

	test("the part that is on once it is built, kept to while it is", () => {
		const join = makeClockJoin(game, g.events);
		const now = into(2) + 500;
		const takes = into(4) + 500 - now;
		assert.strictEqual(join(now, undefined, takes), 4);
		assert.strictEqual(join(now + takes / 2, undefined, takes), 4);
		// (In: from there on, one after another.)
		const have = (from: number, to: number): Have => ({
			line: parts[from]!.from,
			upTo: parts[to]!.to + 1,
		});
		assert.strictEqual(join(now + takes / 2, have(4, 4), takes), 4);
		assert.strictEqual(join(into(5) + 500, have(4, 4), takes), 5);
		assert.strictEqual(join(into(5) + 500, have(4, 6), takes), 5);
	});

	test("behind the clock: ahead of it again, once", () => {
		const join = makeClockJoin(game, g.events);
		const now = into(2) + 500;
		const takes = into(4) + 500 - now;
		join(now, undefined, takes);
		const later = into(5) + 500;
		const again = join(later, undefined, takes);
		assert.isAbove(again, 5);
		assert.strictEqual(join(later + 1000, undefined, takes), again);
	});

	test("what is in hand is time, not parts", () => {
		const join = makeClockJoin(game, g.events);
		const now = into(2) + 500;
		assert.strictEqual(join.hand(2, now), 0);
		assert.approximately(join.hand(3, now), (into(3) - now) / 15_000, 0.2);
		assert.isAbove(join.hand(5, now), join.hand(4, now));
		assert.strictEqual(join.hand(3, into(4)), 0);
	});

	test("so much of it in hand, and that far again once little is left", () => {
		const join = makeClockJoin(game, g.events);
		const now = into(2) + 500;
		const least = into(4) - into(2);
		const most = into(7) - into(2);
		const reach = makeReach(join.on, least, most);
		assert.strictEqual(reach(now), 4);
		assert.strictEqual(reach(now + 1000), 4);
		const later = into(5) + 500 - least;
		const far = join.on(later + most);
		assert.isAbove(far, 6);
		assert.strictEqual(reach(later), far);
		assert.strictEqual(reach(later + 1000), far);
	});

	test("in the break at the end of what is built: over, its last horn gone, and not before, nor in the middle of a period", () => {
		const join = makeClockJoin(game, g.events);
		const k = parts.findIndex(
			(_, k) => k > 0 && startsPeriod(g.events, parts[k]!.from),
		);
		const upTo = parts[k]!.from;
		const { endsAt } = game.periods[0]!;
		assert.isFalse(join.over(upTo, endsAt - 1000));
		assert.isFalse(join.over(upTo, endsAt + 1000));
		assert.isTrue(join.over(upTo, endsAt + 5000));
		assert.isFalse(join.over(parts[k - 1]!.from, endsAt + 5000));
		assert.isFalse(join.over(parts[k]!.to + 1, endsAt + 5000));
		assert.isFalse(join.over(undefined, endsAt + 5000));
	});

	test("what it comes up on built already, the rest not: where the clock is, then ahead of it once behind", () => {
		const join = makeClockJoin(game, g.events);
		const takes = into(4) - into(2);
		join.found(0, 1);
		assert.strictEqual(join(into(2) + 500, undefined, takes), 2);
		const have: Have = { line: parts[2]!.from, upTo: parts[3]!.to + 1 };
		assert.strictEqual(join(into(5) + 500, have, takes), 7);
	});

	test("built already: where the clock is, however late its picture", () => {
		const join = makeClockJoin(game, g.events);
		const takes = into(6) - into(2);
		join.left = 0;
		assert.strictEqual(join(into(2) + 500, undefined, takes), 2);
		// (The picture longer coming up than the part is on.)
		assert.strictEqual(join(into(4) + 500, undefined, takes), 4);
		// (Half of it: that much sooner.)
		const some = makeClockJoin(game, g.events);
		some.left = 0.5;
		const half = some(into(2) + 500, undefined, takes);
		assert.isAbove(half, 2);
		assert.isBelow(half, 6);
	});

	test("one staged already from before is gone on with", () => {
		const join = makeClockJoin(game, g.events);
		const now = into(3) + 500;
		join(now, undefined, 60_000);
		assert.strictEqual(
			join(now, { line: 0, upTo: parts[5]!.to + 1 }, 60_000),
			3,
		);
	});

	test("what is staged, off the timeline", () => {
		assert.isUndefined(haveOf(undefined));
		const [a, b] = [parts[3]!, parts[4]!];
		const have = haveOf(staged(g.events, a.from, b.to + 1) as any)!;
		assert.isTrue(have.line >= a.from && have.line <= a.to);
		assert.strictEqual(have.upTo, b.to + 1);
		assert.strictEqual(haveOf(staged(g.events) as any)!.upTo, Infinity);
	});

	describe("how long it takes, this device's own", () => {
		const kept = new Map<string, string>();
		beforeEach(() => {
			kept.clear();
			vi.stubGlobal("localStorage", {
				getItem: (k: string) => kept.get(k) ?? null,
				setItem: (k: string, v: string) => kept.set(k, v),
			});
		});
		afterEach(() => {
			vi.unstubAllGlobals();
		});
		test("slower at once, quicker half of the way", () => {
			assert.strictEqual(joinTakes(20_000), 20_000);
			joinTook(26_000, 20_000);
			assert.strictEqual(joinTakes(20_000), 26_000);
			joinTook(2000, 20_000);
			assert.strictEqual(joinTakes(20_000), 14_000);
		});
	});
});
