import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { heardTurns, makeTurnsAre } from "./screenTurns.ts";

const BEAT = 1000 / 60;
// (The same numbers each time.)
const numbers = (seed: number) => () => {
	seed = (seed * 16807) % 2147483647;
	return seed / 2147483647;
};
// How far apart two moments are, a turn's time or many aside.
const apart = (a: number, b: number, every: number) => {
	const x = (((a - b) % every) + every) % every;
	return Math.min(x, every - x);
};

// The screen's turns as the page comes to them: a little after each, and now
// and then a lot - all that time only one of them, as a browser has it - told
// to a whole ms, as Safari's clock is.
const seen = (
	n: number,
	{ every = BEAT, from = 3.7, late = 0.02, by = 12, seed = 7 } = {},
) => {
	const r = numbers(seed);
	const out: number[] = [];
	for (let i = 0; i < n; i++) {
		const held = r() < late ? r() * by + 4 : r() * 1.2;
		const t = Math.floor(from + i * every + held);
		if (t > (out.at(-1) ?? -1)) {
			out.push(t);
		}
	}
	return out;
};

test("when the screen's turns are: told to a ms or two, however late the page came to some", () => {
	for (const [late, by] of [
		[0, 0],
		[0.02, 14],
		[0.1, 25],
		[0.2, 12],
	] as const) {
		for (const from of [0, 3.7, 9.1, 15.9]) {
			const are = makeTurnsAre();
			let off = 0;
			for (const [i, t] of seen(3600, { late, by, from }).entries()) {
				const { at, every } = are(t);
				expect(every).toBe(BEAT);
				if (i > 60) {
					off = Math.max(off, apart(at, from, BEAT));
				}
			}
			expect(off).toBeLessThan(2.2);
		}
	}
});

test("begun on one that came late: right within a second", () => {
	const are = makeTurnsAre();
	const [first, ...rest] = seen(60, { late: 0 });
	are(first! + 13);
	let last = { at: 0, every: 0 };
	for (const t of rest) {
		last = are(t);
	}
	expect(apart(last.at, 3.7, BEAT)).toBeLessThan(2);
});

test("a screen that asks for half as many, or twice: gone by, and back again", () => {
	const are = makeTurnsAre();
	let t0 = 0;
	for (const every of [BEAT, 1000 / 30, BEAT, 1000 / 120, 1000 / 90]) {
		let last = { at: 0, every: 0 };
		for (const t of seen(120, { every, from: t0 + 5, late: 0.03, by: 6 })) {
			// (To the ms, a screen of 90's gaps are 11 and 12.)
			last = are(t);
		}
		expect(Math.abs(last.every - every)).toBeLessThan(0.3);
		t0 += 121 * every;
	}
});

test("a page too busy to tell for a second: as it was before", () => {
	const are = makeTurnsAre();
	for (const t of seen(120, { late: 0 })) {
		are(t);
	}
	const r = numbers(3);
	let t = 121 * BEAT;
	for (let i = 0; i < 40; i++) {
		t += 12 + r() * 40;
		expect(are(t).every).toBe(BEAT);
	}
});

beforeEach(() => {
	vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
});
afterEach(() => {
	vi.useRealTimers();
	vi.unstubAllGlobals();
});

test("no word of any from the page: gone by with a clock, each turn once, soon after it, and what is between them after that", () => {
	const turns = heardTurns(() => performance.now());
	turns.hear({ at: 5, every: BEAT, said: 0 });
	const got: { now: number; on: number; late: number; at: number }[] = [];
	const between: number[] = [];
	turns.run((now, on, late) => {
		got.push({ now, on, late, at: performance.now() });
		turns.soon(() => {
			between.push(performance.now());
		});
	});
	vi.advanceTimersByTime(100);
	expect(got).toEqual([]);
	turns.wanted(true);
	vi.advanceTimersByTime(1000);
	expect(got.length).toBeGreaterThanOrEqual(59);
	expect(got.length).toBeLessThanOrEqual(61);
	for (const [i, g] of got.entries()) {
		expect(apart(g.now, 5, BEAT)).toBeLessThan(1e-6);
		if (i > 0) {
			expect(g.on).toBe(1);
			expect(g.now - got[i - 1]!.now).toBeCloseTo(BEAT, 6);
			expect(g.at - g.now).toBeGreaterThanOrEqual(3);
			expect(g.at - g.now).toBeLessThanOrEqual(5.5);
			expect(g.late).toBeCloseTo(g.at - g.now, 6);
		}
		// (On its own, well before the next.)
		const after = between[i];
		if (after !== undefined && i > 0) {
			expect(after - g.at).toBeGreaterThanOrEqual(0);
			expect(after - g.at).toBeLessThanOrEqual(1);
		}
	}
	// Nothing to show: none, till there is.
	turns.wanted(false);
	const n = got.length;
	vi.advanceTimersByTime(500);
	expect(got.length).toBe(n);
	turns.wanted(true);
	vi.advanceTimersByTime(50);
	expect(got.length).toBeGreaterThan(n);
	expect(got[n]!.on).toBeGreaterThan(25);
	turns.stop();
	const all = got.length;
	vi.advanceTimersByTime(100);
	expect(got.length).toBe(all);
});

test("a turn come to late: what is between them once the canvas is taken, not in the same go", () => {
	// (Safari's way: all that is due by the time it comes round done in one go,
	// and what a canvas has on it taken after.)
	let now = 0;
	let due: { at: number; f: () => void; id: number }[] = [];
	let ids = 0;
	vi.stubGlobal("setTimeout", (f: () => void, ms: number) => {
		ids += 1;
		due.push({ at: now + Math.max(4, ms), f, id: ids });
		return ids;
	});
	vi.stubGlobal("clearTimeout", (id: number | undefined) => {
		due = due.filter((d) => d.id !== id);
	});
	const turns = heardTurns(() => now);
	const did: { what: string; go: number; at: number }[] = [];
	let go = 0;
	turns.run(() => {
		did.push({ what: "turn", go, at: now });
		turns.soon(() => {
			did.push({ what: "between", go, at: now });
		});
	});
	turns.wanted(true);
	const r = numbers(5);
	let lates = 0;
	for (go = 0; go < 2000; go++) {
		due.sort((a, b) => a.at - b.at);
		const late = r() < 0.3 ? r() * 9 : 0;
		lates += late > 1 ? 1 : 0;
		now = Math.max(now, due[0]!.at + late);
		const by = due.filter((d) => d.at <= now);
		due = due.filter((d) => d.at > now);
		for (const { f } of by) {
			f();
		}
	}
	turns.stop();
	expect(lates).toBeGreaterThan(300);
	const ones = did.filter((d) => d.what === "turn");
	expect(ones.length).toBeGreaterThan(600);
	for (const [i, d] of did.entries()) {
		const before = did[i - 1];
		if (before && d.what === "between") {
			expect(before.what).toBe("turn");
			expect(d.go).toBeGreaterThan(before.go);
			expect(d.at - before.at).toBeLessThan(14);
		}
	}
	expect(did.length).toBeGreaterThan(ones.length * 1.9);
});

test("begun at the page's word, and without it when that is late: hardly any late", () => {
	// (Alex's iPhone, 12-25: of 600 turns the page came to 5 late, and a timer
	// on this thread to 25, 7 to 25 ms.)
	let now = 0;
	const r = numbers(9);
	type Due = { at: number; f: () => void; id: number };
	let due: Due[] = [];
	let ids = 0;
	const after = (at: number, f: () => void) => {
		ids += 1;
		due.push({ at, f, id: ids });
		return ids;
	};
	vi.stubGlobal("setTimeout", (f: () => void, ms: number) =>
		after(now + ms + (r() < 0.04 ? 7 + r() * 18 : r()), f),
	);
	vi.stubGlobal("clearTimeout", (id: number | undefined) => {
		due = due.filter((d) => d.id !== id);
	});
	const play = (from: number, n: number, words: boolean) => {
		now = from;
		due = [];
		const turns = heardTurns(() => now);
		const got: { now: number; on: number; at: number }[] = [];
		turns.run((t, on) => {
			got.push({ now: t, on, at: now });
		});
		turns.hear({ at: from, every: BEAT, said: from });
		turns.wanted(true);
		for (let i = 1; i <= n; i++) {
			const at = from + i * BEAT;
			const said = at + (r() < 0.02 ? 5 + r() * 9 : r() * 0.8);
			if (words) {
				after(said + 0.3, () => {
					turns.hear({ at, every: BEAT, said });
				});
			}
		}
		while (now < from + n * BEAT) {
			due.sort((a, b) => a.at - b.at);
			const d = due.shift()!;
			now = Math.max(now, d.at);
			d.f();
		}
		turns.stop();
		for (const [i, g] of got.entries()) {
			expect(apart(g.now, from, BEAT)).toBeLessThan(1e-6);
			if (i > 0) {
				expect(g.now - got[i - 1]!.now).toBeCloseTo(g.on * BEAT, 6);
			}
		}
		expect(got.reduce((sum, g) => sum + g.on, 0)).toBeGreaterThan(n - 3);
		return {
			late: got.filter((g) => g.at - g.now > BEAT * 0.4).length,
			told: turns.told!(),
			n: got.length,
		};
	};
	const alone = play(0, 6000, false);
	expect(alone.late).toBeGreaterThan(150);
	const both = play(200_000, 6000, true);
	expect(both.late).toBeLessThan(15);
	expect(both.n).toBeGreaterThan(5990);
	const [, atWord, without] = /word (\d+), without it (\d+)/.exec(both.told)!;
	expect(Number(atWord) + Number(without)).toBe(both.n);
	expect(Number(without)).toBeLessThan(200);
});

test("the turns told again a little elsewhere: none twice, none left out", () => {
	const turns = heardTurns(() => performance.now());
	const got: number[] = [];
	let ons = 0;
	turns.run((now, on) => {
		got.push(now);
		ons += on;
	});
	turns.wanted(true);
	const r = numbers(11);
	for (let i = 0; i < 100; i++) {
		vi.advanceTimersByTime(100);
		turns.hear({ at: 1000 + (r() - 0.5) * 2, every: BEAT, said: 0 });
	}
	expect(Math.abs(got.length - 600)).toBeLessThanOrEqual(2);
	expect(Math.abs(ons - 600)).toBeLessThanOrEqual(2);
	for (const [i, t] of got.entries()) {
		if (i > 5) {
			expect(Math.abs(t - got[i - 1]! - BEAT)).toBeLessThan(2.1);
		}
	}
	turns.stop();
});

test("how often the screen asks, as the court is told it: 60 a second, or held to fewer", () => {
	const turns = heardTurns(() => performance.now());
	for (const [every, beat] of [
		[BEAT, BEAT],
		[1000 / 120, BEAT],
		[1000 / 30, 1000 / 30],
	] as const) {
		turns.hear({ at: 0, every, said: 0 });
		expect(turns.beat()).toBe(beat);
	}
	expect(turns.asked()).toBe(performance.now());
	expect(turns.rest(0)).toBe(false);
	turns.stop();
});
