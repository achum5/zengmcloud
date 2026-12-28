import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { compileCourt } from "./director.ts";
import { floorSpotOf } from "./evaluate.ts";
import { shotWindows, withFloor } from "./floor/inGame.ts";
import { COURT_H, rimX } from "./geometry.ts";
import { GLASS_LAST } from "./glass.ts";
import { setNets } from "./learned/load.ts";
import { type Nets, parseNets } from "./learned/nets.ts";
import { fakeGame, gidOf } from "./testGame.ts";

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
