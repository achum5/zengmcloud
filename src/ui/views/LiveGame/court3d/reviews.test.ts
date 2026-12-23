import { assert, beforeAll, describe, test } from "vitest";
import { buildClocks, gameClockAt } from "./clock.ts";
import { compileCourt, type CourtTimeline, type RawEvent } from "./director.ts";
import { whereIs } from "./evaluate.ts";
import { officialsAt } from "./officials.ts";
import {
	type Asked,
	AT_MONITOR,
	flagrantReview,
	hasWord,
	hornReview,
	outReview,
	reviewSays,
	threeReview,
	whistledAt,
} from "./reviews.ts";
import { fakeGame } from "./testGame.ts";

const asked = (over: Partial<Asked> = {}): Asked => ({
	season: 2026,
	college: false,
	gid: 1,
	line: 100,
	period: 2,
	periods: 4,
	overtime: false,
	clock: 300,
	margin: 4,
	...over,
});
const LINES = Array.from({ length: 4000 }, (_, line) => line);
const share = (of: (line: number) => unknown) =>
	LINES.filter((line) => of(line)).length / LINES.length;

describe("what goes to the monitor", () => {
	test("out of bounds late in a close one often; before that only a challenge now and then", () => {
		const late = share((line) =>
			outReview(asked({ line, period: 4, clock: 60 }), 0),
		);
		assert.isAbove(late, 0.4);
		assert.isBelow(late, 0.7);
		const before = share((line) => outReview(asked({ line }), 0));
		assert.isAbove(before, 0.005);
		assert.isBelow(before, 0.05);
		assert.strictEqual(
			share((line) =>
				outReview(asked({ line, period: 4, clock: 60, margin: 20 }), 0),
			),
			0,
		);
	});

	test("nothing before the rule for it came in", () => {
		const g = { period: 4, clock: 60 };
		assert.strictEqual(
			share((line) => outReview(asked({ ...g, line, season: 2010 }), 0)),
			0,
		);
		assert.strictEqual(
			share((line) => outReview(asked({ line, season: 2018 }), 0)),
			0,
		);
		assert.strictEqual(
			share(
				(line) =>
					hornReview(asked({ line, season: 1998 }), 0.2) ||
					flagrantReview(asked({ line, season: 1998 })) ||
					threeReview(asked({ line, season: 1998 })),
			),
			0,
		);
	});

	test("a shot at the horn is, one with time left isn't", () => {
		assert.isTrue(hornReview(asked(), 0.2));
		assert.isFalse(hornReview(asked(), 4));
		assert.isFalse(hornReview(asked(), undefined));
	});
});

// A game with one out of bounds a coach asks about, one man who has a word
// about his foul, and a basket at the end of the first: this one's own number
// (gid) is one that draws the first two.
const scene = (seed: string) => {
	const { events, players } = fakeGame(seed, 60);
	const end = events.findIndex((e) => e.type === "endOfPeriod");
	events.splice(
		end,
		0,
		{ type: "fgaTp", t: 0, pid: 1, clock: 2 },
		{ type: "tp", t: 0, pid: 1, clock: 0.3 },
		// (What the sim notes between lines, no lines themselves.)
		...Array.from({ length: 12 }, () => ({
			type: "stat",
			t: 0,
			pid: 1,
			s: "min",
			amt: 0.1,
		})),
	);
	const outs = events.flatMap((e, i) =>
		e.type === "outOfBounds" && i < end ? [i] : [],
	);
	const fouls = events.flatMap((e, i) =>
		/^pf(FG|TP|NonShooting|Bonus)$/.test(e.type) ? [i] : [],
	);
	assert.isNotEmpty(outs);
	assert.isAbove(fouls.length, 2);
	for (let gid = 1; gid < 20_000; gid++) {
		const g = (line: number) =>
			asked({ gid, line, period: 1, clock: events[line]!.clock as number });
		if (
			outs.some((i) => outReview(g(i), 0)) &&
			fouls.filter((i) => hasWord(g(i), events[i]!.pid as number)).length > 3
		) {
			return { events, players, gid };
		}
	}
	throw new Error("none");
};

describe("a game with them in it", () => {
	let events: RawEvent[];
	let tl: CourtTimeline;
	let plain: CourtTimeline;
	beforeAll(() => {
		const s = scene("reviews9");
		events = s.events;
		tl = compileCourt({ ...s, season: 2026 });
		plain = compileCourt({ ...s, season: 1990 });
	}, 120_000);

	test("the sim's game, line for line", () => {
		assert.deepEqual(
			tl.beats.map((b) => b.i),
			plain.beats.map((b) => b.i),
		);
		assert.lengthOf(plain.reviews ?? [], 0);
	});

	test("the ball goes to the side the sim has it go to, play on again after", () => {
		const asks = tl.reviews!.filter((r) => r.kind === "challenge");
		assert.isNotEmpty(asks);
		for (const r of asks) {
			const k = tl.beats.findIndex((b) => Math.abs(b.actionStart - r.told) < 1);
			const e = events[tl.beats[k]!.i]!;
			assert.strictEqual(e.type, "outOfBounds");
			assert.strictEqual(r.team, e.t === 0 ? 0 : 1);
			assert.isAtLeast(tl.beats[k + 1]!.preStart, r.over - 1);
			assert.strictEqual(reviewSays(tl, r.t0)?.says, "challenge");
			assert.strictEqual(
				reviewSays(tl, r.told + 1000)?.says,
				"challenge successful",
			);
			assert.isUndefined(reviewSays(tl, r.call - 1000));
			assert.strictEqual(whistledAt(tl.reviews, r.told), r.call);
		}
	});

	test("the clock stands still from the whistle", () => {
		const clocks = buildClocks(tl, events);
		for (const r of tl.reviews!.filter((x) => x.kind === "challenge")) {
			assert.approximately(
				gameClockAt(clocks, r.over - 50)!,
				gameClockAt(clocks, r.call + 50)!,
				0.05,
			);
		}
	});

	test("two of them at the monitor, both for a challenge and for the shot at the horn", () => {
		for (const kind of ["challenge", "horn"] as const) {
			const r = tl.reviews!.find((x) => x.kind === kind);
			assert.isDefined(r, kind);
			const refs = officialsAt(tl, r!.t1 - 200);
			for (const p of AT_MONITOR) {
				const near = Math.min(
					...refs.map((q) => Math.hypot(q.x - p.x, q.y - p.y)),
				);
				assert.isBelow(near, 1.5, kind);
			}
		}
	});

	test("a word: the man in front of the official, for as long as it takes", () => {
		assert.isNotEmpty(tl.words ?? []);
		for (const w of tl.words!) {
			for (let t = w.t0; t < w.t1; t += 200) {
				const him = whereIs(tl, w.pid, t);
				const near = Math.min(
					...officialsAt(tl, t).map((q) =>
						Math.hypot(q.x - him.x, q.y - him.y),
					),
				);
				assert.isBelow(near, 6.5, `${w.pid} at ${t - w.t0}`);
			}
		}
	});
});
