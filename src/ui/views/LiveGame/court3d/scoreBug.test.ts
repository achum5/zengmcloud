import { assert, describe, test } from "vitest";
import {
	buildClocks,
	finalStretchAt,
	FINAL_STRETCH,
	gameClockAt,
	periodAt,
	shotClockAt,
	type Clocks,
} from "./clock.ts";
import {
	breakText,
	buildFouls,
	buildMen,
	finalText,
	foulsAt,
	isBreak,
	isFinal,
	menAt,
	periodText,
	SHOT_LOW,
	shotClockText,
} from "./scoreBug.ts";
import { compile } from "./testGame.ts";

// Lines at one-second steps, in order: a beat for each.
const run = (events: any[], limits?: number[]) => {
	const beats = events.map((_, i) => ({
		i,
		type: events[i].type,
		preStart: i * 1000,
		actionStart: i * 1000,
		end: i * 1000 + 500,
	}));
	return buildFouls({ beats }, events, limits);
};

describe("the men on the floor, for a scoreboard", () => {
	const at = (events: any[]) =>
		buildMen(
			{
				beats: events.flatMap((e, i) =>
					e.type === "stat"
						? []
						: [
								{
									i,
									type: e.type,
									preStart: i * 1000,
									actionStart: i * 1000,
									end: i * 1000 + 500,
								},
							],
				),
			},
			events,
		);
	const starters = [0, 1].flatMap((t) =>
		[1, 2, 3, 4, 5].map((n) => ({ type: "stat", s: "gs", t, pid: t * 10 + n })),
	);

	test("his points and fouls with the line they come with, a man for another as he comes in", () => {
		const marks = at([
			...starters, // 0 to 9
			{ type: "jumpBall", t: 0, pid: 1 },
			{ type: "stat", s: "pts", t: 1, pid: 12, amt: 3 },
			{ type: "tpMake", t: 1, pid: 12 },
			{ type: "stat", s: "pf", t: 0, pid: 2, amt: 1 },
			{ type: "pfNonShooting", t: 0, pid: 2 },
			{ type: "sub", t: 0, pids: [6], pidsOff: [2] },
		]);
		assert.deepStrictEqual(
			menAt(marks, 0)?.[0].map((m) => m.pid),
			[1, 2, 3, 4, 5],
		);
		assert.strictEqual(menAt(marks, 11_900)?.[1][1]!.pts, 0);
		assert.strictEqual(menAt(marks, 12_000)?.[1][1]!.pts, 3);
		assert.strictEqual(menAt(marks, 14_000)?.[0][1]!.pf, 1);
		assert.deepStrictEqual(
			menAt(marks, 15_000)?.[0].map((m) => m.pid),
			[1, 3, 4, 5, 6],
		);
	});

	test("none for a play shown on its own", () => {
		assert.deepStrictEqual(
			at([
				{ type: "stat", s: "pts", t: 1, pid: 12, amt: 2 },
				{ type: "fgMake", t: 1, pid: 12 },
			]),
			[],
		);
	});
});

describe("team fouls on the score bug", () => {
	test("counted per team, starting over each period", () => {
		const marks = run([
			{ type: "period", period: 1 },
			{ type: "pfNonShooting", t: 0, clock: 600 },
			{ type: "pfFG", t: 1, clock: 500 },
			{ type: "pfTP", t: 0, clock: 400 },
			{ type: "period", period: 2 },
			{ type: "pfBonus", t: 1, clock: 700 },
		]);
		assert.deepStrictEqual(foulsAt(marks, 3500).fouls, [2, 1]);
		assert.deepStrictEqual(foulsAt(marks, 4000).fouls, [0, 0]);
		assert.deepStrictEqual(foulsAt(marks, 5000).fouls, [0, 1]);
		// Before anything at all.
		assert.deepStrictEqual(foulsAt(marks, -1).fouls, [0, 0]);
	});

	test("a team is in the bonus once the other team reaches the limit", () => {
		const events: any[] = [{ type: "period", period: 1 }];
		for (let k = 0; k < 5; k++) {
			events.push({ type: "pfNonShooting", t: 1, clock: 600 - k * 10 });
		}
		const marks = run(events);
		assert.deepStrictEqual(foulsAt(marks, 4000).bonus, [false, false]);
		// The visitors' fifth: the home team shoots.
		assert.deepStrictEqual(foulsAt(marks, 5000).bonus, [true, false]);
	});

	test("the lower limit in the last two minutes, and the overtime limit", () => {
		const late = run([
			{ type: "period", period: 1 },
			{ type: "pfNonShooting", t: 0, clock: 100 },
			{ type: "pfNonShooting", t: 0, clock: 50 },
		]);
		assert.deepStrictEqual(foulsAt(late, 2000).bonus, [false, true]);
		const ot = run([
			{ type: "overtime", period: 5 },
			...Array.from({ length: 4 }, (_, k) => ({
				type: "pfNonShooting",
				t: 0,
				clock: 290 - k * 10,
			})),
		]);
		assert.deepStrictEqual(foulsAt(ot, 4000).bonus, [false, true]);
	});

	test("a whole game adds up to the box score's fouls", () => {
		const { events, tl } = compile("a", 80);
		const marks = buildFouls(tl, events);
		// Every foul line lands in the running count of its period.
		const pf = events.filter(
			(e) => /^pf/.test(e.type) && (e.t === 0 || e.t === 1),
		).length;
		assert.isAbove(pf, 0);
		let counted = 0;
		let prev: [number, number] = [0, 0];
		for (const m of marks) {
			const d = m.fouls[0] + m.fouls[1] - (prev[0] + prev[1]);
			if (d > 0) {
				counted += d;
			}
			prev = m.fouls;
		}
		assert.strictEqual(counted, pf);
	});
});

describe("the final horn on the score bug", () => {
	// Through the play, the period and the clock; from the final horn on,
	// FINAL where the clock was - FINAL/OT after overtime.
	test("FINAL from the horn, not before", () => {
		const { tl } = compile("a", 150);
		const k = tl.beats.findIndex((b) => b.type === "gameOver");
		assert.isAbove(k, 0);
		// (The horn: the end of the last period, just before the line that
		// says the game is over.)
		const horn = tl.beats[k - 1]!;
		assert.strictEqual(horn.type, "endOfPeriod");
		assert.isFalse(isFinal(tl, horn.actionStart - 1));
		assert.isFalse(isFinal(tl, tl.beats[0]!.actionStart));
		assert.isTrue(isFinal(tl, horn.actionStart));
		assert.isTrue(isFinal(tl, tl.end));
		assert.strictEqual(finalText("Q4"), "FINAL");
		assert.strictEqual(finalText("H2"), "FINAL");
		assert.strictEqual(finalText("OT"), "FINAL/OT");
		assert.strictEqual(finalText("3OT"), "FINAL/3OT");
	}, 240_000);
});

describe("between periods on the score bug", () => {
	// From the horn that ends a period until the next one starts, END Q1 -
	// HALF at halftime - not the period just ended and 0.0; not after the
	// last one (FINAL), and never while one is being played.
	test("END Q1, HALF, END Q3 - from the horn to the next period", () => {
		const { tl, events } = compile("a", 150);
		const clocks = buildClocks(tl, events);
		const ends = tl.beats.filter((b) => b.type === "endOfPeriod");
		const starts = tl.beats.filter(
			(b) => b.type === "period" || b.type === "overtime",
		);
		assert.isAtLeast(ends.length, 4);
		for (const [k, end] of ends.entries()) {
			const next = starts.find((b) => b.actionStart > end.actionStart);
			assert.isFalse(isBreak(tl, end.actionStart - 1), `${k}`);
			if (!next) {
				// (The last: FINAL.)
				assert.isFalse(isBreak(tl, end.actionStart), `${k}`);
				assert.isTrue(isFinal(tl, end.actionStart), `${k}`);
				continue;
			}
			assert.isTrue(isBreak(tl, end.actionStart), `${k}`);
			assert.isTrue(isBreak(tl, next.actionStart - 1), `${k}`);
			// (Named after the one just ended, all through it.)
			for (const t of [end.actionStart, next.actionStart - 1]) {
				assert.strictEqual(periodAt(clocks, t), k + 1);
			}
			assert.isFalse(isBreak(tl, next.actionStart), `${k}`);
		}
		assert.strictEqual(periodText(2, 4), "Q2");
		assert.strictEqual(periodText(1, 2), "H1");
		assert.strictEqual(periodText(5, 4), "OT");
		assert.strictEqual(periodText(6, 4), "2OT");
		assert.strictEqual(breakText("Q1", 4), "END Q1");
		assert.strictEqual(breakText("Q2", 4), "HALF");
		assert.strictEqual(breakText("Q3", 4), "END Q3");
		assert.strictEqual(breakText("Q4", 4), "END Q4");
		assert.strictEqual(breakText("H1", 2), "HALF");
		assert.strictEqual(breakText("OT", 4), "END OT");
	}, 240_000);
});

describe("timeouts in the last two minutes on the score bug", () => {
	// From two minutes left in the last period, and all through overtime,
	// the bug shows the game's own timeouts (two at most), not TV's seven.
	test("from 2:00 left in the 4th, through the final - not in the 3rd", () => {
		const { tl, events } = compile("a", 150);
		const clocks = buildClocks(tl, events);
		let sawQ3Late = false;
		let sawQ4Early = false;
		let sawQ4Late = false;
		let period = 1;
		for (const b of tl.beats) {
			const e = events[b.i]!;
			if (e.type === "period" || e.type === "overtime") {
				period = typeof e.period === "number" ? e.period : period + 1;
			}
			const clock = gameClockAt(clocks, b.actionStart);
			if (clock === undefined || typeof e.clock !== "number") {
				continue;
			}
			const late = finalStretchAt(clocks, b.actionStart, 4);
			if (period === 3 && clock < FINAL_STRETCH) {
				sawQ3Late = true;
				assert.isFalse(late, `Q3 ${clock}`);
			} else if (period === 4 && clock > FINAL_STRETCH) {
				sawQ4Early = true;
				assert.isFalse(late, `Q4 ${clock}`);
			} else if (period >= 4 && clock <= FINAL_STRETCH) {
				sawQ4Late = true;
				assert.isTrue(late, `Q${period} ${clock}`);
			}
		}
		assert.isTrue(sawQ3Late && sawQ4Early && sawQ4Late);
		assert.isTrue(finalStretchAt(clocks, tl.end, 4));
		assert.isFalse(finalStretchAt(clocks, -1, 4));
	}, 240_000);

	test("all through overtime, its own two from the start", () => {
		const clocks: Clocks = {
			marks: [
				{ t: 0, clock: 130, period: 4 },
				{ t: 10_000, clock: 120, period: 4 },
				{ t: 20_000, clock: 0, period: 4 },
				{ t: 30_000, clock: 300, period: 5 },
				{ t: 40_000, clock: 290, period: 5 },
			],
			resets: [],
		};
		assert.isFalse(finalStretchAt(clocks, 5000, 4));
		assert.isTrue(finalStretchAt(clocks, 10_000, 4));
		// (The break before overtime.)
		assert.isTrue(finalStretchAt(clocks, 25_000, 4));
		assert.isTrue(finalStretchAt(clocks, 30_000, 4));
		assert.isTrue(finalStretchAt(clocks, 35_000, 4));
		// (Not the last period, in a game of five.)
		assert.isFalse(finalStretchAt(clocks, 10_000, 5));
	});
});

describe("the shot clock on the score bug", () => {
	// A new period starts with a full shot clock. The lines that open one
	// carry it as the last period left it (the sim restarts it after them):
	// the quarter came up with the last one's 14 on it until the inbound.
	test("a full 24 to start a period, not what the last one left", () => {
		const events: any[] = [
			{ type: "jumpBall", t: 0, clock: 720, shotClock: 24 },
			{ type: "fgaTp", t: 0, clock: 1.2, shotClock: 14.3 },
			{ type: "missTp", t: 0, clock: 0, shotClock: 14.3 },
			{ type: "endOfPeriod", t: 0, clock: 0, shotClock: 14.3 },
			{ type: "period", period: 2, clock: 720, shotClock: 14.3 },
			{ type: "sub", t: 1, clock: 720, shotClock: 14.3 },
			{ type: "fgaAtRim", t: 1, clock: 710.7, shotClock: 14.7 },
		];
		const tl = {
			beats: events.map((e, i) => ({
				i,
				type: e.type,
				preStart: i * 1000,
				actionStart: i * 1000 + 600,
				end: i * 1000 + 900,
			})),
			poss: [],
			fast: [],
			cuts: [],
			ball: [],
		};
		const clocks = buildClocks(tl as never, events);
		// (Off over the break.)
		assert.isUndefined(shotClockAt(clocks, 3600));
		for (const k of [4, 5]) {
			assert.strictEqual(gameClockAt(clocks, k * 1000 + 600), 720);
			assert.strictEqual(shotClockAt(clocks, k * 1000 + 600), 24, `${k}`);
		}
		// And on from there as the sim has it.
		assert.closeTo(shotClockAt(clocks, 6600)!, 14.7, 0.01);
	});

	// The picture taking longer over a shot in the air and the board off it
	// than the sim gives them, the game clock runs on ahead of the sim's - and
	// the shot clock with it: never back up at the next line (only to a
	// reset - the 14 off the offensive board).
	test("it runs with the game clock, never back up between resets", () => {
		const events: any[] = [
			{ type: "jumpBall", t: 0, clock: 720, shotClock: 24 },
			{ type: "fgaTp", t: 0, clock: 700, shotClock: 4, desperation: false },
			{ type: "missTp", t: 0, clock: 699.7, shotClock: 3.7 },
			{ type: "orb", t: 0, clock: 699.5, shotClock: 14 },
			{ type: "fgaAtRim", t: 0, clock: 698, shotClock: 12.5 },
			{ type: "fgAtRim", t: 0, clock: 697.8, shotClock: 12.3 },
		];
		const at = [600, 20600, 22600, 23800, 25600, 26600];
		const tl = {
			beats: events.map((e, i) => ({
				i,
				type: e.type,
				preStart: i === 0 ? 0 : at[i - 1]!,
				actionStart: at[i]!,
				end: at[i]! + 200,
			})),
			poss: [[600, 0]],
			fast: [],
			cuts: [],
			ball: [],
		};
		const clocks = buildClocks(tl as never, events);
		// (Ahead of the sim's by the board.)
		assert.isBelow(gameClockAt(clocks, 23800)!, 699.5 - 0.5);
		let was = shotClockAt(clocks, 600)!;
		for (let t = 650; t <= 26600; t += 50) {
			const now = shotClockAt(clocks, t)!;
			if (now > was + 1e-6) {
				assert.isAtLeast(now, 13.9, `${t}: ${was} to ${now}`);
			}
			// (Never out before the shot goes up.)
			assert.isAbove(now, 0, `${t}`);
			was = now;
		}
	});

	const told = (events: any[], at: number[], more: object = {}) =>
		buildClocks(
			{
				beats: events.map((e, i) => ({
					i,
					type: e.type,
					preStart: i === 0 ? 0 : at[i - 1]!,
					actionStart: at[i]!,
					end: at[i]! + 200,
				})),
				poss: [[600, 0]],
				fast: [],
				cuts: [],
				ball: [],
				...more,
			} as never,
			events,
		);

	// A foul with the shot clock run down, and a trip after it that ends in a
	// steal: the new possession starting on that very line is no reason to
	// leave this one's clock at 0 all the way to it.
	test("set again by the foul, a steal after it or not", () => {
		const clocks = told(
			[
				{ type: "jumpBall", t: 0, clock: 720, shotClock: 24 },
				{ type: "pfNonShooting", t: 1, clock: 709, shotClock: 13 },
				{ type: "stl", t: 1, clock: 693, shotClock: 8 },
			],
			[600, 11600, 27600],
			{
				poss: [
					[600, 0],
					[27600, 1],
				],
			},
		);
		assert.closeTo(shotClockAt(clocks, 11500)!, 13.1, 0.2);
		for (let t = 13000; t < 27500; t += 500) {
			assert.closeTo(shotClockAt(clocks, t)!, 8 + (27600 - t) / 1000, 0.3);
		}
	});

	// Put back up as time runs out, the sim's clock at 0 on the line: the horn
	// goes with it in the air, not with it in his hands.
	test("a putback at the horn is up before it", () => {
		const events = [
			{ type: "jumpBall", t: 0, clock: 20, shotClock: 24 },
			{ type: "orb", t: 0, pid: 7, clock: 0.3, shotClock: 14 },
			{ type: "fgPutBack", t: 0, pid: 7, clock: 0, shotClock: 13.7 },
		];
		const clocks = told(events, [600, 20300, 20900], {
			ball: [
				{ kind: "hold", t0: 20300, pid: 7, style: "hold" },
				{
					kind: "fly",
					t0: 22400,
					t1: 22700,
					from: { pid: 7 },
					to: { x: 89, y: 25, z: 10 },
				},
			],
		});
		assert.isAbove(gameClockAt(clocks, 22350)!, 0);
		assert.closeTo(gameClockAt(clocks, 22450)!, 0, 1e-6);
	});

	// Whole seconds as it counts down, never 0 while there is time on it;
	// in its last five, tenths.
	test("tenths in its last five seconds", () => {
		assert.strictEqual(shotClockText(24), "24");
		assert.strictEqual(shotClockText(14.2), "15");
		assert.strictEqual(shotClockText(5), "5");
		assert.strictEqual(shotClockText(4.96), "5");
		assert.strictEqual(shotClockText(4.9), "4.9");
		assert.strictEqual(shotClockText(4.31), "4.4");
		assert.strictEqual(shotClockText(0.04), "0.1");
		assert.strictEqual(shotClockText(0), "0.0");
		assert.isBelow(Number(shotClockText(4.31)), SHOT_LOW);
	});
});
