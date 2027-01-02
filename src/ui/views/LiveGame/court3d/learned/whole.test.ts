// The whole possession at once, on real held-out starts (as engine.test.ts).
import { beforeAll, describe, expect, test, vi } from "vitest";
import type { LearnedResult, LearnedStart } from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import {
	afterWhole,
	cameBy,
	openWhole,
	playWhole,
	type Whole,
	type WholePlay,
	type WholeStart,
} from "./whole.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const DIR = "public/img/possessions/";
const fs = await importNode("node:fs");
const read = (name: string): ArrayBuffer => {
	const buf: Uint8Array = fs.readFileSync(DIR + name);
	return buf.buffer.slice(
		buf.byteOffset,
		buf.byteOffset + buf.byteLength,
	) as ArrayBuffer;
};
let W: Whole;
beforeAll(async () => {
	W = await openWhole(read("whole.bin"));
});

const cases = fx as unknown as {
	start: LearnedStart;
	result: LearnedResult;
}[];

const plays = (
	start: WholeStart,
	result: LearnedResult,
	seed: number,
): WholePlay => {
	const g = playWhole(W, start, result, seed);
	expect(g).toBeDefined();
	return g!;
};

describe("the whole possession", () => {
	test("goes on from where they are to the sim's shot, at human paces", () => {
		let ended = 0;
		let fast = 0;
		let steps = 0;
		// (One of them, 23 seconds of it, is laid going back over half court with
		// it: not played.)
		let back = 0;
		for (const [q, c] of cases.entries()) {
			const g = playWhole(W, c.start, c.result, q + 1);
			if (!g) {
				back++;
				continue;
			}
			const n = Math.round(c.result.t * 10);
			expect(g.frames.length).toBe(n + 1);
			ended += g.endHolder === c.result.shooter ? 1 : 0;
			const last = g.frames[n]!.xy;
			expect(
				Math.hypot(
					last[2 * c.result.shooter]! - c.result.spot[0],
					last[2 * c.result.shooter + 1]! - c.result.spot[1],
				),
			).toBeLessThan(0.1);
			for (let m = 0; m < 10; m++) {
				expect(
					Math.hypot(
						g.frames[0]!.xy[2 * m]! - c.start.hist[0]![m]![0],
						g.frames[0]!.xy[2 * m + 1]! - c.start.hist[0]![m]![1],
					),
				).toBeLessThan(0.5);
			}
			for (let f = 1; f <= n; f++) {
				const p = g.frames[f - 1]!.xy;
				const { xy } = g.frames[f]!;
				for (let m = 0; m < 10; m++) {
					const ft = Math.hypot(
						xy[2 * m]! - p[2 * m]!,
						xy[2 * m + 1]! - p[2 * m + 1]!,
					);
					// (Nobody covers more than 3.2 ft in a tenth: 32 ft/s.)
					expect(ft).toBeLessThan(3.2);
					fast += ft > 2.4 ? 1 : 0;
					steps++;
				}
			}
		}
		expect(back).toBeLessThanOrEqual(1);
		expect(ended).toBe(cases.length - back);
		expect(fast / steps).toBeLessThan(0.002);
	});
	test("everybody has a man of theirs, and nobody two", () => {
		const { start, result } = cases[0]!;
		const { frames } = plays(start, result, 5);
		for (const fr of frames) {
			expect(new Set(fr.mu).size).toBe(10);
			for (let m = 0; m < 10; m++) {
				expect(fr.mu[fr.mu[m]!]).toBe(m);
				expect(start.men[fr.mu[m]!]!.off).toBe(!start.men[m]!.off);
			}
		}
	});
	test("the same seed plays the same, another another", () => {
		const { start, result } = cases[1]!;
		const at = (seed: number) =>
			plays(start, result, seed).frames.map((f) => [...f.xy]);
		expect(at(3)).toEqual(at(3));
		expect(at(3)).not.toEqual(at(4));
	});
	// (One of them on an old iPhone, the other on a new: the same game on both.)
	test("plays the same, to the bit, in a browser without four sums at once", async () => {
		const old = vi.spyOn(WebAssembly, "validate").mockReturnValue(false);
		const plain = vi.fn(async () => read("whole-plain.wasm"));
		const P = await openWhole(read("whole.bin"), plain);
		old.mockRestore();
		expect(plain).toHaveBeenCalledOnce();
		for (const [q, { start, result }] of cases.slice(0, 4).entries()) {
			const shot =
				q === 0
					? { ...result, made: true, dunks: true as const }
					: q === 1
						? { ...result, made: false, said: "floater" as const }
						: result;
			const of: WholeStart =
				q === 2 && start.holder !== shot.shooter
					? {
							...start,
							said: [
								{ m: start.holder, at: 0 },
								{ m: shot.shooter, at: Math.round(shot.t * 6) },
							],
						}
					: start;
			expect(playWhole(P, of, shot, 7)).toEqual(playWhole(W, of, shot, 7));
		}
	});
	// (Each in his turn, about when the game has him get it.)
	test("who has the ball is who the game says", () => {
		let off = 0;
		let n = 0;
		for (const [q, { start, result }] of cases.entries()) {
			const long = Math.round(result.t * 10);
			const mates = start.men.flatMap((m, i) =>
				m.off && i !== start.holder && i !== result.shooter ? [i] : [],
			);
			if (long < 50 || result.ast >= 0) {
				continue;
			}
			const order = [start.holder, mates[q % 3]!, mates[2]!, result.shooter];
			if (order[1] === order[2]) {
				order.splice(1, 1);
			}
			const said = order.map((m, k) => ({
				m,
				at: Math.round((k * long * 0.8) / (order.length - 1)),
			}));
			const g = playWhole(W, { ...start, said }, result, q + 1);
			if (!g) {
				continue;
			}
			const had: number[] = [];
			const at: number[] = [];
			for (const [k, { holder }] of g.frames.entries()) {
				if (holder >= 0 && holder !== had.at(-1)) {
					had.push(holder);
					at.push(k);
				}
			}
			expect(had).toEqual(order);
			for (const [k, t] of at.entries()) {
				off += Math.abs(t - said[k]!.at);
				n++;
			}
		}
		expect(n).toBeGreaterThan(12);
		expect(off / n).toBeLessThan(6);
	});
	test("two of the defense trade men on the way", () => {
		const c = cases.find(({ result }) => result.t > 8)!;
		const { start, result } = c;
		const was = plays(start, result, 5).frames[0]!.mu;
		const others = start.men.flatMap((m, i) =>
			m.off && i !== result.shooter ? [i] : [],
		);
		const of = [result.shooter, others[0]!] as const;
		const has = start.men.map((m, i) => (m.off ? -1 : was[i]!));
		const at = Math.round(result.t * 5);
		const { frames } = plays({ ...start, has, trade: { of, at } }, result, 5);
		expect(frames[0]!.mu[of[0]]).toBe(was[of[0]]);
		expect(frames.at(-1)!.mu[of[0]]).toBe(was[of[1]]);
		expect(frames.at(-1)!.mu[of[1]]).toBe(was[of[0]]);
	});
	test("a man who dunks it comes from farther out, nobody by him", () => {
		const sum = [0, 0, 0, 0];
		let n = 0;
		for (const [q, { start, result }] of cases.entries()) {
			const shot = {
				...result,
				made: true,
				kind: "rim" as const,
				spot: [6.5, 25] as [number, number],
				// (Nothing told of how he comes to it.)
				said: "jumper" as const,
			};
			const both = [shot, { ...shot, dunks: true as const }].map((r) =>
				playWhole(W, start, r, q + 1),
			);
			if (!both[0] || !both[1] || shot.t < 1.5) {
				continue;
			}
			n++;
			for (const [b, g] of both.entries()) {
				const { xy } = g!.frames.at(-11)!;
				const to = (x: number, y: number) =>
					Math.hypot(xy[2 * shot.shooter]! - x, xy[2 * shot.shooter + 1]! - y);
				sum[2 * b]! += to(...shot.spot);
				sum[2 * b + 1]! += Math.min(
					...start.men.flatMap((m, i) =>
						m.off ? [] : [to(xy[2 * i]!, xy[2 * i + 1]!)],
					),
				);
			}
		}
		expect(n).toBeGreaterThanOrEqual(8);
		const [far, room, farDunk, roomDunk] = sum.map((v) => v / n);
		expect(farDunk! - far!).toBeGreaterThan(1);
		expect(roomDunk! - room!).toBeGreaterThan(1);
	});
	test("a floater is come to on the move, a fadeaway is not", () => {
		const sum = [0, 0, 0];
		let n = 0;
		for (const [q, { start, result }] of cases.entries()) {
			const shot = {
				...result,
				made: true,
				kind: "post" as const,
				spot: [13, 25] as [number, number],
			};
			const ways = (["floater", "jumper", "fade"] as const).map((said) =>
				playWhole(W, start, { ...shot, said }, q + 1),
			);
			if (shot.t < 1.5 || ways.includes(undefined)) {
				continue;
			}
			n++;
			for (const [b, g] of ways.entries()) {
				const { xy } = g!.frames.at(-11)!;
				const x = xy[2 * shot.shooter]! - 5.25;
				const y = xy[2 * shot.shooter + 1]! - 25;
				sum[b]! += Math.hypot(x, y);
			}
		}
		expect(n).toBeGreaterThanOrEqual(8);
		const [floater, any, fade] = sum.map((v) => v / n);
		expect(floater! - any!).toBeGreaterThan(0.5);
		expect(any! - fade!).toBeGreaterThan(1);
	});
	test("goes on from the shot to the man who has it next, where he has it", () => {
		for (const [q, { start, result }] of cases.slice(0, 8).entries()) {
			const by = start.men.findIndex((m) => !m.off);
			const spot: [number, number] = [9, 21];
			const way = afterWhole(
				W,
				start,
				{
					how: "board",
					t: 2.4,
					rim: 1,
					shooter: result.shooter,
					kind: result.kind,
					from: result.spot,
					by,
					spot,
				},
				q + 1,
			);
			expect(way.length).toBe(25);
			for (let m = 0; m < 10; m++) {
				expect(
					Math.hypot(
						way[0]![2 * m]! - start.hist[0]![m]![0],
						way[0]![2 * m + 1]! - start.hist[0]![m]![1],
					),
				).toBeLessThan(0.5);
			}
			const at = way.at(-1)!;
			expect(
				Math.hypot(at[2 * by]! - spot[0], at[2 * by + 1]! - spot[1]),
			).toBeLessThan(0.1);
		}
	});
	test("after a basket he throws it in from behind the line, no dribble", () => {
		// (Out of the net at the other end, where all ten are as they would be had
		// the others just shot it there. One where he can't is not played: the
		// floor's own throw-in then.)
		let laid = 0;
		for (const [q, { start, result }] of cases.entries()) {
			const now = start.hist[0]!;
			const five = (off: boolean) =>
				start.men
					.flatMap((m, i) => (m.off === off ? [i] : []))
					.sort((a, b) => now[a]![0] - now[b]![0]);
			const [mine, theirs] = [five(true), five(false)];
			const at = start.men.map((m, i) =>
				m.off ? theirs[mine.indexOf(i)]! : mine[theirs.indexOf(i)]!,
			);
			// (Him on his way to the line with it.)
			const hist = start.hist.map((was, ago) =>
				at.map((from, i): [number, number] =>
					i === start.holder
						? [91 - 0.7 * ago, 27]
						: [94 - was[from]![0], 50 - was[from]![1]],
				),
			);
			// (Drawn again where he has no time to get out there, as the game does.)
			let g: WholePlay | undefined;
			for (let k = 0; !g && k < 2; k++) {
				g = playWhole(
					W,
					{
						...start,
						hist,
						came: "made",
						takesOut: {},
						held: 0,
						sc: 24,
						dribbles: false,
					},
					{ ...result, t: 14 },
					q + 1 + 100 * k,
				);
			}
			if (!g) {
				continue;
			}
			laid += 1;
			const got = g.frames.findIndex(
				(fr) => fr.holder >= 0 && fr.holder !== start.holder,
			);
			expect(got).toBeGreaterThan(0);
			// (Thrown by the floor as late as it gets there in time.)
			const his = g.frames.slice(0, got);
			expect(
				Math.max(...his.map((fr) => fr.xy[2 * start.holder]!)),
			).toBeGreaterThan(94.5);
			expect(his.some((fr) => fr.dribbles)).toBe(false);
			const next = g.frames[got]!;
			expect(next.xy[2 * next.holder]!).toBeLessThan(94);
		}
		expect(laid).toBeGreaterThan(cases.length / 2);
	});
	test("a dead ball is caught as the clock starts again, and by nobody before", () => {
		let laid = 0;
		for (const [q, { start, result }] of cases.entries()) {
			const t = 1 + 0.3 * (q % 8);
			const g = playWhole(
				W,
				{
					...start,
					hist: start.hist.map((was) =>
						was.map((at, i): [number, number] =>
							i === start.holder ? [30, -2] : at,
						),
					),
					came: "dead",
					takesOut: { in: t },
					held: 1,
					sc: 24,
					dribbles: false,
				},
				{ ...result, t: 9 },
				q + 1,
			);
			if (!g) {
				continue;
			}
			laid += 1;
			const got = g.frames.findIndex(
				(fr) => fr.holder >= 0 && fr.holder !== start.holder,
			);
			expect(Math.abs(got - Math.round(t * 10))).toBeLessThanOrEqual(2);
		}
		expect(laid).toBeGreaterThan(cases.length * 0.8);
	});
	test("how they came by the ball", () => {
		const by = (...types: string[]) =>
			cameBy(
				types.map((type) => ({ type })),
				types.length,
			);
		expect(by("drb", "bringUp")).toBe("board");
		expect(by("orb")).toBe("oboard");
		expect(by("stl", "init")).toBe("steal");
		expect(by("tp")).toBe("made");
		expect(by("ft")).toBe("dead");
		expect(by("stat")).toBe("cut");
	});
});
