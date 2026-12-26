import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { compileCourt } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import { shotWindows, withFloor } from "./floor/inGame.ts";
import { COURT_H, rimX } from "./geometry.ts";
import {
	GLASS_LAST,
	GLASS_LATEST,
	type GlassSide,
	glassAt,
	glassDraws,
	glassRow,
	glassSpot,
	glassWay,
	goingOn,
} from "./glass.ts";
import { setNets } from "./learned/load.ts";
import { type Nets, parseNets } from "./learned/nets.ts";
import { fakeGame, gidOf } from "./testGame.ts";

describe("3D game: the glass after a jumper, as NBA men played it", () => {
	test("theirs collapse on the rim, the shooter's far men get back, a better rebounder goes nearer in", () => {
		// (At the median draw, 0.6 s after it gets to the rim: NBA defenders
		// 12 ft out were about 4 ft nearer it; the shooter's men out past
		// 26 ft were on their way back.)
		const R = 0;
		const A = 1100;
		const at = (side: GlassSide, d0: number, u: number) =>
			glassAt(
				side,
				d0,
				{ out: Array(7).fill(u), round: Array(7).fill(0.5) },
				R,
				A,
				A + GLASS_LAST,
			).out;
		assert.isBelow(at(1, 12, 0.5), -3);
		assert.isAbove(at(0, 28, 0.5), 1.5);
		// (Theirs on the shooter went on out after him through the contest.)
		assert.isAbove(at(2, 20, 0.5), 2);
		assert.isBelow(at(1, 12, 0.1), at(1, 12, 0.9));
		const half = { out: Array(7).fill(0.5), round: Array(7).fill(0.5) };
		assert.strictEqual(glassAt(1, 12, half, R, A, R).out, 0);
		assert.strictEqual(glassAt(1, 12, half, R, A, R).round, 0);
		// (Still going on round and in or out after it, to 1.5 s.)
		const t = (ms: number) => glassAt(0, 10, half, R, A, A + ms);
		assert.notEqual(t(900).round, t(1500).round);
		const [a, b] = [t(GLASS_LATEST), t(GLASS_LATEST + 2000)];
		assert.closeTo(a.out, b.out, 1e-9);
		assert.closeTo(a.round, b.round, 1e-9);
		// (A good rebounder nearer in than a poor one; standing still at the
		// release, in with the rest, not as far as those already on the way.)
		const H = { x: 5.25, y: COURT_H / 2 };
		const of = (
			side: GlassSide,
			d0: number,
			vr: number,
			vt = 0,
			reb?: number,
			u = 0.5,
		) =>
			glassDraws(
				side,
				{ x: H.x + d0 * Math.cos(0.8), y: H.y + d0 * Math.sin(0.8) },
				{
					x: vr * Math.cos(0.8) - vt * Math.sin(0.8),
					y: vr * Math.sin(0.8) + vt * Math.cos(0.8),
				},
				H,
				u,
				0.5,
				reb,
				R,
				A,
			);
		assert.isBelow(
			of(1, 12, 0, 0, 1).out.at(-1)!,
			of(1, 12, 0, 0, 0).out.at(-1)!,
		);
		// (Every one of them in between: however far out he drew, a better one
		// is nearer, none of them stuck at the end.)
		assert.isBelow(
			of(1, 12, 0, 0, 1, 0.01).out[6]!,
			of(1, 12, 0, 0, 0, 0.01).out[6]!,
		);
		// (On his way in at 10 ft/s as it goes up: well in, most of all in the
		// first half second; on his way out, well out; on his way round toward
		// the middle, on round it.)
		assert.isBelow(of(1, 12, -10).out[0]!, 0.1);
		assert.isBelow(of(1, 12, -10).out[3]!, of(1, 12, 0).out[3]! - 0.1);
		assert.isAbove(of(0, 20, 8).out[0]!, 0.9);
		assert.isBelow(of(1, 12, 0, -6).round[0]!, 0.2);
	});

	test("a shot let go at the rim: the shooter's men by it go in, in at once off a dunk", () => {
		const half = { out: Array(7).fill(0.5), round: Array(7).fill(0.5) };
		assert.deepEqual(
			[3, 6, 15].map((far) => glassRow(1, far)),
			[4, 7, 1],
		);
		// (0.9 s after it gets there, a man 8 ft out: NBA ones a median 4 ft
		// nearer it off a shot from 4-10 ft, 2 ft off one from under it.)
		const at = (far: number, R: number, t: number) =>
			glassAt(glassRow(0, far), 8, half, R, 600, 600 + t).out;
		assert.isBelow(at(7, 0, 900), -3);
		assert.isBelow(at(2, 500, 900), -1.5);
		assert.isBelow(at(7, 0, 900), at(2, 500, 900));
		// (Up and in at once: no jump to where he would be as it gets there.)
		const H = { x: 5.25, y: COURT_H / 2 };
		const P = { x: H.x + 8, y: H.y };
		const way = glassWay(
			glassRow(0, 1),
			P,
			{ x: 0, y: 0 },
			H,
			{ out: Array(7).fill(0.05), round: Array(7).fill(0.5) },
			590,
			600,
		);
		for (let t = 590; t < 2100; t += 50) {
			const a = way(t);
			const b = way(t + 50);
			assert.isBelow(Math.hypot(b.x - a.x, b.y - a.y) / 0.05, 25);
		}
	});

	test("he goes on as he was going as it left the hand, ever less", () => {
		const P = { x: 20, y: 30 };
		const V = { x: -8, y: 3 };
		const moved = (ms: number) => {
			const q = goingOn(P, V, ms);
			return Math.hypot(q.x - P.x, q.y - P.y) / Math.hypot(V.x, V.y);
		};
		assert.closeTo(moved(100), 0.1, 0.01);
		assert.isBelow(moved(1000), 0.8);
		assert.isAbove(moved(2000), moved(1000));
		// (And off along that way, whatever he draws: no man sent back the
		// way he came the moment it is up.)
		const H = { x: 5.25, y: COURT_H / 2 };
		for (const u of [0.1, 0.5, 0.9]) {
			const draws = glassDraws(1, P, V, H, u, 0.5, undefined, 0, 1100);
			const way = glassWay(1, P, V, H, draws, 0, 1100);
			const q = way(200);
			assert.isAbove(
				((q.x - P.x) * V.x + (q.y - P.y) * V.y) / Math.hypot(V.x, V.y),
				0.75,
				`drawn ${u}`,
			);
		}
	});

	test("theirs before long, the shooter's men are off up the floor; ours again, they stay", () => {
		const H = { x: 5.25, y: COURT_H / 2 };
		const at = (
			P: { x: number; y: number },
			had: { t: number; ours: boolean },
			ms: number,
		) => {
			const V = { x: 0, y: 0 };
			const draws = glassDraws(0, P, V, H, 0.5, 0.5, undefined, 0, 1100, had);
			return glassWay(0, P, V, H, draws, 0, 1100)(ms).x;
		};
		for (const P of [
			{ x: 12, y: 32 },
			{ x: 25, y: 38 },
			{ x: 32, y: 20 },
		]) {
			const theirs = at(P, { t: 1800, ours: false }, 2300);
			assert.isAbove(theirs, at(P, { t: 1800, ours: true }, 2300) + 1);
			assert.isAbove(theirs, at(P, { t: 2600, ours: false }, 2300) + 0.5);
		}
		// (Out of a corner, round toward the middle as he goes: NBA men level
		// with the rim, 21 ft over, had come 20 degrees round 1 s after it got
		// there and 40 at 1.5; a man a bit behind it as far or farther.)
		for (const x of [3, 5.25, 8]) {
			const P = { x, y: 46 };
			const turned = (ms: number) => {
				let all = 0;
				let n = 0;
				for (let i = 1; i < 10; i++) {
					for (let j = 1; j < 10; j++) {
						const V = { x: 0, y: 0 };
						const draws = glassDraws(
							0,
							P,
							V,
							H,
							i / 10,
							j / 10,
							undefined,
							0,
							1100,
							{ t: 2200, ours: false },
						);
						const q = glassWay(0, P, V, H, draws, 0, 1100)(ms);
						all += Math.atan2(21, x - H.x) - Math.atan2(q.y - H.y, q.x - H.x);
						n += 1;
					}
				}
				return ((all / n) * 180) / Math.PI;
			};
			assert.isAbove(turned(2000), 12, `from ${x}`);
			assert.isAbove(turned(2600), 30, `from ${x}`);
			assert.isBelow(turned(2600), 60, `from ${x}`);
		}
		// (The men they play against go by none of it.)
		const them = (t: number) =>
			glassDraws(
				1,
				{ x: 15, y: 30 },
				{ x: 0, y: 0 },
				H,
				0.5,
				0.5,
				undefined,
				0,
				1100,
				{ t, ours: false },
			);
		assert.deepEqual(them(1500), them(2500));
	});

	test("where that has him: along the line to the rim, round toward the middle, never through it or off the floor", () => {
		const H = { x: 88.75, y: COURT_H / 2 };
		// (Out on the right wing, 15 ft: in 5 ft, round 20 degrees toward the
		// middle.)
		const P = {
			x: H.x - 15 * Math.cos(Math.PI / 3),
			y: H.y + 15 * Math.sin(Math.PI / 3),
		};
		const Q = glassSpot(P, H, { out: -5, round: (-20 * Math.PI) / 180 });
		assert.closeTo(Math.hypot(Q.x - H.x, Q.y - H.y), 10, 1e-6);
		assert.closeTo(
			Math.atan2(Q.y - H.y, H.x - Q.x),
			(40 * Math.PI) / 180,
			1e-6,
		);
		const In = glassSpot(P, H, { out: -40, round: 0 });
		assert.isAtLeast(Math.hypot(In.x - H.x, In.y - H.y), 1.4);
		const Corner = glassSpot({ x: 93, y: 49 }, H, { out: 10, round: 0 });
		assert.isAtMost(Corner.x, 93.5);
		assert.isAtMost(Corner.y, 49.5);
	});
});

describe("3D game: the glass in a staged game", () => {
	const importNode = (name: string) => import(/* @vite-ignore */ name);
	let N: Nets;
	beforeAll(async () => {
		const fs = await importNode("node:fs");
		const buf: Uint8Array = fs.readFileSync(
			"public/img/possessions/engine.bin",
		);
		N = parseNets(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		);
		setNets(N);
	});
	afterAll(() => {
		setNets(undefined);
	});

	test("on a jumper theirs go in toward the rim, every man on his way there at a man's pace, none stood waiting for it", () => {
		const went: number[] = [];
		const fast: string[] = [];
		// (Tenths the nine stood - under a tenth of a foot - from 0.3 s after
		// it gets to the rim to 1.2 s: NBA men 3-5%.)
		let stood = 0;
		let tenths = 0;
		// (And of the men away from the ball, how many push off hard - over 12
		// ft/s2 - in the 0.4 s after it leaves the hand: NBA men 4 in 100.
		// Sprung after their spots, all of them at that same moment, ours 45.)
		let hard = 0;
		let men = 0;
		// (Over six games: one game's two dozen jumpers move the median a
		// foot or more either way with how the rest of that game was staged,
		// and the tenths stood 0.07-0.16 a game - 17 staged games, 0.11.)
		for (const seed of [
			"glass",
			"glass2",
			"glass3",
			"glass4",
			"glass5",
			"glass6",
		]) {
			const { events, players } = fakeGame(seed, 60);
			const tl = compileCourt({
				events,
				players,
				gid: gidOf(seed),
				step: true,
				possession: true,
			});
			const wins = shotWindows(tl, events, 24_000);
			const { played } = withFloor(tl, events, players, gidOf(seed), N);
			for (const w of wins) {
				if (w.lose || !played.some(([, r]) => r === w.release)) {
					continue;
				}
				const rim = { x: rimX(w.team), y: COURT_H / 2 };
				if (Math.hypot(w.at.x - rim.x, w.at.y - rim.y) < 12) {
					continue;
				}
				const shot = tl.ball.find(
					(b) => b.kind === "fly" && b.t0 === w.release && !("pid" in b.to),
				);
				if (shot?.kind !== "fly") {
					continue;
				}
				for (const tr of tl.tracks.values()) {
					if (tr.pid < 0 || tr.pid === w.shooter) {
						continue;
					}
					const [p0, p1, p2, p3] = [-100, 100, 300, 500].map((ms) =>
						floorSpotOf(tr, w.release + ms),
					);
					if (p0 && p1 && p2 && p3) {
						if (Math.hypot(p1.x - w.at.x, p1.y - w.at.y) > 8) {
							men += 1;
							hard +=
								Math.hypot(
									p3.x - p2.x - (p1.x - p0.x),
									p3.y - p2.y - (p1.y - p0.y),
								) /
									0.2 /
									0.4 >
								12
									? 1
									: 0;
						}
					}
					for (let t = w.release; t < w.release + 3000; t += 100) {
						const a = floorSpotOf(tr, t);
						const b = floorSpotOf(tr, t + 100);
						if (a && b && Math.hypot(b.x - a.x, b.y - a.y) > 3.4) {
							fast.push(`${tr.pid} at ${Math.round(t)}`);
						}
					}
					for (let t = shot.t1 + 300; t < shot.t1 + 1200; t += 100) {
						const a = floorSpotOf(tr, t);
						const b = floorSpotOf(tr, t + 100);
						if (a && b) {
							tenths += 1;
							stood += Math.hypot(b.x - a.x, b.y - a.y) < 0.1 ? 1 : 0;
						}
					}
					const P = floorSpotOf(tr, w.release);
					const Q = floorSpotOf(tr, shot.t1 + GLASS_LAST);
					if (tr.team !== w.team && P && Q) {
						const d0 = Math.hypot(P.x - rim.x, P.y - rim.y);
						if (d0 >= 8 && d0 < 16) {
							went.push(Math.hypot(Q.x - rim.x, Q.y - rim.y) - d0);
						}
					}
				}
			}
		}
		assert.deepEqual(fast, []);
		assert.isBelow(stood / tenths, 0.12);
		assert.isBelow(hard / men, 0.1);
		assert.isAtLeast(went.length, 10);
		went.sort((a, b) => a - b);
		assert.isBelow(went[Math.floor(went.length / 2)]!, -1.5);
	}, 600_000);
});
