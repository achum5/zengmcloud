// The engine as the game runs it, on real held-out starts (where the ten were
// as the half-court part began, and what the possession came to).
import { beforeAll, describe, expect, test } from "vitest";
import { ON_BALL_SHOT, onBallAir } from "./onBall.ts";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import { onFloor, runAt, shotFrame } from "./closeRuns.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import { type Nets, parseNets } from "./nets.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
let N: Nets;
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	N = parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
});

const cases = fx as unknown as {
	start: LearnedStart;
	result: LearnedResult;
}[];

describe("learned engine", () => {
	test("plays to the sim's result, at human paces", () => {
		const miss: number[] = [];
		let ended = 0;
		for (const [q, c] of cases.entries()) {
			const g = playLearned(N, c.start, c.result, q + 1);
			expect(g.frames.length).toBe(Math.round(c.result.t * 10) + 1);
			if (g.endHolder === c.result.shooter) {
				ended++;
				miss.push(g.shotMiss);
			}
			for (const [f, fr] of g.frames.entries()) {
				for (let m = 0; m < 10; m++) {
					const x = fr.xy[2 * m]!;
					const y = fr.xy[2 * m + 1]!;
					if (f > 0) {
						const p = g.frames[f - 1]!.xy;
						// (Nobody covers more than 3.2 ft in a tenth: 32 ft/s.)
						expect(Math.hypot(x - p[2 * m]!, y - p[2 * m + 1]!)).toBeLessThan(
							3.2,
						);
					}
				}
			}
		}
		expect(ended).toBeGreaterThanOrEqual(cases.length - 1);
		miss.sort((a, b) => a - b);
		expect(miss[Math.floor(miss.length / 2)]).toBeLessThan(1.5);
	});
	test("nobody runs far off the floor", () => {
		// (A man 1.5 ft out or more: in about 2 plays in 100, 440 staged from
		// these starts, 2,628 from whole games.)
		const SEEDS = 24;
		let out = 0;
		for (const [q, c] of cases.entries()) {
			for (let seed = 1; seed <= SEEDS; seed++) {
				const { frames } = playLearned(N, c.start, c.result, q * 37 + seed);
				if (
					frames.some((fr) =>
						fr.xy.some((v, k) => v < -1.5 || (k % 2 === 1 && v > 51.5)),
					)
				) {
					out++;
				}
			}
		}
		expect(out / (cases.length * SEEDS)).toBeLessThan(0.05);
	}, 480_000);
	test("a pass goes through open floor, by no defender", () => {
		// Each pass 8 ft or longer: how near a defender comes to the ball's
		// way - four times a tenth, from the passer's hands to the catch, not
		// where it is still within 2.5 ft of either man. (NBA passes counted so,
		// 22,183 of them in 81 games: within 1 ft 8.2%, 2 ft 21.4%, 3 ft 37.0%;
		// one in to a man by the rim 21% within 1 ft, one further out 6%.)
		const near: number[] = [];
		// (Ninety-six seeds a start, 6.7% and 6.6% of two engines in a row, which
		// ran 6.9 to 7.5 at thirty-two: at four, the ~70 passes left a share
		// within 1 ft a few points either way from one engine change to the
		// next for nothing but which passes the dice threw; at sixteen, four
		// lots of ~390 of the same engine still ran 4.4 to 6.3%, and 4.7 to
		// 7.2% of the next one - 5.2 and 5.8% over all four.)
		const SEEDS = 96;
		for (const [q, c] of cases.entries()) {
			const off = c.start.men.map((m) => m.off);
			for (let seed = 1; seed <= SEEDS; seed++) {
				const g = playLearned(N, c.start, c.result, q * 37 + seed);
				const F = g.frames;
				const at = (f: number, m: number): [number, number] => [
					F[f]!.xy[2 * m]!,
					F[f]!.xy[2 * m + 1]!,
				];
				for (let f = 1; f < F.length; f++) {
					const from = F[f - 1]!.holder;
					if (from < 0 || F[f]!.holder >= 0) {
						continue;
					}
					let c1 = f;
					while (c1 < F.length && F[c1]!.holder < 0) {
						c1++;
					}
					if (c1 >= F.length) {
						break;
					}
					const to = F[c1]!.holder;
					const [ax, ay] = at(f, from);
					const [bx, by] = at(c1, to);
					if (!off[to] || to === from || Math.hypot(bx - ax, by - ay) < 8) {
						continue;
					}
					// (Four times a tenth, men and ball straight between.)
					const tween = (k: number, w: number, m: number): [number, number] => {
						const [x0, y0] = at(k, m);
						const [x1, y1] = at(Math.min(k + 1, c1), m);
						return [x0 + (x1 - x0) * w, y0 + (y1 - y0) * w];
					};
					let best = Infinity;
					for (let k = f; k < c1; k++) {
						for (let q = 0; q < 4; q++) {
							const u = (k + q / 4 - f) / (c1 - f);
							const px = ax + (bx - ax) * u;
							const py = ay + (by - ay) * u;
							const [fx, fy] = tween(k, q / 4, from);
							const [tx, ty] = tween(k, q / 4, to);
							if (
								Math.hypot(px - fx, py - fy) < 2.5 ||
								Math.hypot(px - tx, py - ty) < 2.5
							) {
								continue;
							}
							for (let m = 0; m < 10; m++) {
								if (!off[m]) {
									const [dx, dy] = tween(k, q / 4, m);
									best = Math.min(best, Math.hypot(px - dx, py - dy));
								}
							}
						}
					}
					near.push(best);
				}
			}
		}
		const share = (ft: number) =>
			near.filter((d) => d < ft).length / near.length;
		console.log(
			`${near.length} passes: a defender within 1 ft of the way ${(share(1) * 100).toFixed(1)}%, 2 ft ${(share(2) * 100).toFixed(1)}%, 3 ft ${(share(3) * 100).toFixed(1)}%`,
		);
		// (These starts, 16 seeds each: along the ball's flight, within 1 ft
		// 4.4% and 2 ft 20.0% - the rest mostly past the passer's own man, up
		// over him in the picture: see floor/inGame.ts overAt. Before the
		// catch was drawn where the ball could get to him and the pass to the
		// shooter waited only while its way opened - engine.ts CATCH_LANE,
		// LANE_WAIT - 8.6% and 28.8%.)
		expect(near.length).toBeGreaterThan(160);
		// (6.7% over 5,100 passes before mates went in behind drives as often as
		// NBA mates, 6.8 since; 8.3 with men by the rim thrown it as often as NBA
		// ones, theirs 8.2; the 2,500 here run .5 either way.)
		expect(share(1)).toBeLessThan(0.09);
		// (23.8%, and 25.2 with passes in by the rim to a man who passes it on
		// down to the NBA's share: of the ~2,400 here that is within the draw,
		// .9 either way, and more of what is left goes to the man shooting it.
		// Our own games' trips, 9,300 passes each: 17.8% before, 16.4 since,
		// NBA 21.4.)
		expect(share(2)).toBeLessThan(0.265);
	}, 480_000);
	test("held for the last shot: one man keeps it out top, and then they play", () => {
		const off: number[] = [];
		const inside: number[] = [];
		let again = 0;
		for (const [q, c] of cases.entries()) {
			if (c.result.t < 7) {
				continue;
			}
			for (let seed = 1; seed <= 4; seed++) {
				const go = 4;
				// (Played again, as the game does - inGame.ts's TRIES - when the last
				// pass was still in the air at the end: 1 to 3 plays in 1,000.)
				let g = playLearned(N, c.start, { ...c.result, go }, q * 37 + seed);
				if (g.endHolder !== c.result.shooter) {
					again += 1;
					g = playLearned(
						N,
						c.start,
						{ ...c.result, go },
						(q * 37 + seed) * 1009,
					);
				}
				const { frames, endHolder } = g;
				expect(endHolder).toBe(c.result.shooter);
				// (At his place by 3.5 s on, and there till it begins, the 7.5 s
				// before the shot at the soonest.)
				const till = Math.round((c.result.t - 7.5) * 10);
				const his = frames.slice(0, till);
				for (const f of his) {
					expect([c.start.holder, -1]).toContain(f.holder);
				}
				const at = his.slice(45).map((f) => {
					const m = c.start.holder;
					return [f.xy[2 * m]!, f.xy[2 * m + 1]!] as const;
				});
				for (const [x, y] of at) {
					off.push(Math.hypot(x - at[0]![0], y - at[0]![1]));
					inside.push(Math.hypot(x - 5.25, y - 25));
				}
			}
		}
		const mid = (v: number[]) => v.sort((a, b) => a - b)[v.length >> 1];
		expect(off.length).toBeGreaterThan(100);
		expect(again).toBeLessThanOrEqual(3);
		expect(mid(off)).toBeLessThan(4);
		expect(mid(inside)).toBeGreaterThan(28);
	}, 60_000);
	test("the man who blocks it or fouls him is there as it goes", () => {
		// (Whoever of the five it is, wherever he starts from: one still 4 ft off
		// then and the game stages it all again - inGame.ts's ON_NEAR. 4% of 306
		// of these; asked for as any closeout is, 28% were. 24 draws of each:
		// one of all 51 runs from none to 16% by its seed alone, eight from 9 to 15,
		// and these 1,224 had 12%, and 15 since he goes to where he throws it
		// from - throwFrom.ts: more last passes caught in the last half second,
		// the shooter himself still on his way to his spot. Over 2,102 trips as
		// NBA teams began them no more are staged again for it than before.)
		let all = 0;
		let short = 0;
		for (const [q, c] of cases.entries()) {
			const at = c.start.hist.at(-1)!;
			for (const [on, m] of c.start.men.entries()) {
				const [x, y] = at[on]!;
				const way = Math.hypot(x - c.result.spot[0], y - c.result.spot[1]);
				// (Not from farther than a man gets to in the time.)
				if (m.off || way > 8 * c.result.t) {
					continue;
				}
				const foul = (q + on) % 2 === 0;
				for (let draw = 0; draw < 24; draw++) {
					const g = playLearned(
						N,
						c.start,
						{ ...c.result, on, ...(foul ? { onFoul: true as const } : {}) },
						q * 37 + on + draw * 7919,
					);
					const { xy } = g.frames.at(-1)!;
					const s = c.result.shooter;
					all += 1;
					short += +(
						Math.hypot(
							xy[2 * on]! - xy[2 * s]!,
							xy[2 * on + 1]! - xy[2 * s + 1]!,
						) > 4
					);
				}
			}
		}
		expect(all).toBeGreaterThan(50);
		expect(short / all).toBeLessThan(0.17);
	}, 400_000);
	test("the same seed plays the same possession", () => {
		const c = cases[0]!;
		const a = playLearned(N, c.start, c.result, 7);
		const b = playLearned(N, c.start, c.result, 7);
		expect(Array.from(a.frames.at(-1)!.xy)).toEqual(
			Array.from(b.frames.at(-1)!.xy),
		);
	});

	test("the man out at a jump shooter gets there as the NBA man whose run it was did", () => {
		const slow: number[] = [];
		let jumpers = 0;
		for (const [q, c] of cases.entries()) {
			const S = c.result.spot;
			if (!S || Math.hypot(S[0] - 5.25, S[1] - 25) < 14) {
				continue;
			}
			// (Over 48 of each, the mean is give or take .1 ft/s.)
			for (let seed = 0; seed < 120; seed++) {
				const g = playLearned(N, c.start, c.result, q * 37 + seed);
				if (g.endHolder !== c.result.shooter) {
					continue;
				}
				jumpers += 1;
				if (!g.out) {
					continue;
				}
				const { m, run } = g.out;
				const F = shotFrame(
					{ x: S[0], y: S[1] },
					{ x: 5.25, y: 25 },
					{ x: 47, y: 25 },
				);
				const his = (t: number) => onFloor(F, runAt(run, t, { x: 0, y: 0 }));
				const at = (n: number) => {
					const { xy } = g.frames.at(-1 - n)!;
					return Math.hypot(xy[2 * m]! - S[0], xy[2 * m + 1]! - S[1]);
				};
				const far = (t: number) => Math.hypot(his(t).x - S[0], his(t).y - S[1]);
				// (How much slower he closes over the last .4 s, ft/s.)
				slow.push((far(-400) - far(0) - (at(4) - at(0))) / 0.4);
			}
		}
		expect(jumpers).toBeGreaterThan(30);
		expect(slow.length / jumpers).toBeGreaterThan(0.6);
		expect(slow.reduce((a, b) => a + b, 0) / slow.length).toBeLessThan(0.6);
	}, 240_000);

	test("a pass still on its way to a man who shoots a three off it, the man off helping has not started back at him", () => {
		for (const d of [14, 18]) {
			const shot = onBallAir(ON_BALL_SHOT, 5, d, 0.5);
			expect(shot).toBeGreaterThan(-1);
			for (const spot of [2, 3, 4]) {
				expect(shot).toBeGreaterThan(onBallAir(spot, 5, d, 0.5) + 0.5);
			}
		}
	});
});
