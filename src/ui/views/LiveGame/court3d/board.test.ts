import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { boardBall } from "./board.ts";
import { compileCourt } from "./director.ts";
import { evalBall, floorSpotOf } from "./evaluate.ts";
import { shotWindows, withFloor } from "./floor/inGame.ts";
import { setNets } from "./learned/load.ts";
import { type Nets, parseNets } from "./learned/nets.ts";
import { bodyOf } from "./poses.ts";
import { fakeGame, gidOf } from "./testGame.ts";

describe("3D game: THE BOARD, a miss off the rim to where the rebounder is", () => {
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

	test("the same man comes down with it when the game has it, from where he is on the floor, at a man's pace", () => {
		// (Over three games: one game has about 20 boards, and one ball more or
		// less come in from 3 ft off its man flips its tenth with how the rest
		// of that game was staged. 17 staged games: 2-3% of boards.)
		const body = bodyOf();
		let seen = 0;
		const far: string[] = [];
		const fast = new Set<string>();
		for (const seed of ["board", "board2", "board3"]) {
			const { events, players } = fakeGame(seed, 60);
			const stage = () =>
				compileCourt({
					events,
					players,
					gid: gidOf(seed),
					step: true,
					possession: true,
				});
			const tl = stage();
			const wins = shotWindows(tl, events, 24_000);
			// Every board the director has, before the floor: who and when.
			const boards = new Map<number, { r: number; top: number }>();
			for (const w of wins) {
				const b = boardBall(tl.ball, w.team, w.release, w.shooter);
				if (b) {
					boards.set(w.release, { r: b.r, top: b.top });
				}
			}
			const { played } = withFloor(tl, events, players, gidOf(seed), N);
			// (Nothing the game decides moves: the same man has it, from the same
			// moment.)
			for (const { r, top } of boards.values()) {
				assert.isTrue(
					tl.ball.some((s) => s.kind === "hold" && s.pid === r && s.t0 === top),
					`${r} at ${top}`,
				);
			}
			for (const [R, { r, top }] of boards) {
				if (!played.some(([, r2]) => r2 === R)) {
					continue;
				}
				const tr = tl.tracks.get(r)!;
				const at = floorSpotOf(tr, top);
				// The ball as it comes into his hands: right there over him, not
				// swerving in from feet away.
				const b = evalBall(tl, top - 20, () => body);
				if (!at) {
					continue;
				}
				seen += 1;
				if (Math.hypot(b.x - at.x, b.y - at.y) > 3) {
					far.push(`${seed}: ${r} at ${Math.round(top)}`);
				}
				for (let t = R; t < top; t += 100) {
					const a = floorSpotOf(tr, t);
					const c = floorSpotOf(tr, t + 100);
					// (NBA rebounders, 90th percentile: 13.4 ft/s.)
					if (a && c && Math.hypot(c.x - a.x, c.y - a.y) > 1.6) {
						fast.add(`${seed} ${R}`);
					}
				}
			}
			// (The same on every device: staged again, the same to the bit.)
			if (seed === "board") {
				const again = stage();
				withFloor(again, events, players, gidOf(seed), N);
				assert.deepEqual(again.ball, tl.ball);
			}
		}
		assert.isAtLeast(seen, 24);
		assert.isAtMost(far.length, Math.floor(seen * 0.1), far.join(", "));
		assert.isAtMost(fast.size, Math.floor(seen * 0.15));
	}, 600_000);
});
