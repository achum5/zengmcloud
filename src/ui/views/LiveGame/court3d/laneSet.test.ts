import { afterAll, assert, beforeAll, test } from "vitest";
import { compileCourt } from "./director.ts";
import { evalPlayer } from "./evaluate.ts";
import { setNets } from "./learned/load.ts";
import { parseNets } from "./learned/nets.ts";
import { fakeGame, gidOf } from "./testGame.ts";

// EVERYBODY SET ON THE LANE BEFORE THE SHOOTER HAS IT (see laneSet.ts).
//
// Staged the way the game is (every man stepped, the possession sim's
// bodies, each shot's play by the engine learned from NBA tracking), more
// than half the trips to the line had a man still walking the last feet
// to his lane space while the shooter was bouncing it - most of all after
// an and-one (Alex 2026-12-09).

const importNode = (name: string) => import(/* @vite-ignore */ name);
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	setNets(
		parseNets(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		),
	);
});
afterAll(() => {
	setNets(undefined);
});

test(
	"nobody walks to his spot while the shooter has the ball - nor runs there faster than a man runs",
	{ timeout: 240_000 },
	() => {
		const seed = "ftfeet";
		const { events, players } = fakeGame(seed, 160);
		const tl = compileCourt({
			events,
			players,
			gid: gidOf(seed),
			step: true,
			possession: true,
			learned: true,
		});
		let trips = 0;
		let andOnes = 0;
		for (let k = 0; k < tl.beats.length; k++) {
			const b = tl.beats[k]!;
			const e = events[b.i]!;
			if (e.type !== "ft" && e.type !== "missFt") {
				continue;
			}
			const shooter = e.pid as number;
			const prev = tl.beats[k - 1] ? events[tl.beats[k - 1]!.i] : undefined;
			if (
				prev &&
				(prev.type === "ft" || prev.type === "missFt") &&
				prev.pid === shooter
			) {
				continue;
			}
			// The official's bounce pass in to him, and his shot.
			const handed = tl.ball.find(
				(g) =>
					g.kind === "fly" &&
					g.t0 >= b.preStart &&
					"pid" in g.to &&
					g.to.pid === shooter &&
					!("pid" in g.from),
			);
			const release = tl.ball
				.filter(
					(g) =>
						g.kind === "fly" &&
						"pid" in g.from &&
						g.from.pid === shooter &&
						g.t0 <= b.actionStart,
				)
				.at(-1)?.t0;
			if (!handed || release === undefined) {
				continue;
			}
			trips += 1;
			if (prev && /AndOne$/.test(prev.type)) {
				andOnes += 1;
			}
			for (const [pid] of tl.tracks) {
				if (!evalPlayer(tl, pid, handed.t0).shown) {
					continue;
				}
				// Still from the bounce pass to the shot.
				let moved = 0;
				let last = evalPlayer(tl, pid, handed.t0);
				for (let t = handed.t0; t <= release - 100; t += 50) {
					const S = evalPlayer(tl, pid, t);
					moved += Math.hypot(S.x - last.x, S.y - last.y);
					last = S;
				}
				assert.isBelow(
					moved,
					0.5,
					`${pid} walking on the lane at ${Math.round(handed.t0)}`,
				);
				// On the way there, a frame at a time.
				let was = evalPlayer(tl, pid, b.preStart);
				for (let t = b.preStart; t <= handed.t0; t += 1000 / 60) {
					const S = evalPlayer(tl, pid, t);
					if (S.shown && was.shown) {
						assert.isBelow(
							Math.hypot(S.x - was.x, S.y - was.y) * 60,
							26,
							`${pid} at ${Math.round(t)}`,
						);
					}
					was = S;
				}
			}
		}
		assert.isAtLeast(trips, 20);
		assert.isAtLeast(andOnes, 3);
	},
);
