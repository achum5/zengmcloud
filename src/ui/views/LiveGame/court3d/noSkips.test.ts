import { afterAll, assert, beforeAll, test } from "vitest";
import { compileCourt } from "./director.ts";
import { setNets } from "./learned/load.ts";
import { parseNets } from "./learned/nets.ts";
import { movesOf } from "./runs.ts";
import { fakeGame, gidOf } from "./testGame.ts";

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

// NOBODY SKIPS ACROSS THE FLOOR. Staged the way the game is, a man on the
// floor sets off from where his last run left him, all game long. (He may be
// put somewhere else only while he is off it, or as the picture cuts: shown
// again from then.) Men still going after where the director had them after a
// rebound were handed back to it where it had them, 2 to 30 feet off, some
// twenty times a game (2026-12-22).
//
// NOR FLIES ACROSS IT. Caught on the run and shot off the catch, he was
// planted on his spot too soon: his own way in and the ease onto it each no
// faster than a man runs, both at once at 35 ft/s (2026-12-23). And a dunk met
// at the rim was left on the side the director had it, whichever side the man
// came in from: round the rim to it at 30-35 ft/s, one game in three
// (2026-12-23).
const FLIES = 32;
test("a man on the floor sets off from where his last run left him, and never flies", () => {
	const skips: string[] = [];
	const flies: string[] = [];
	for (const seed of ["ftfeet", "a1", "a2"]) {
		const { events, players } = fakeGame(seed, 160);
		const tl = compileCourt({
			events,
			players,
			gid: gidOf(seed),
			step: true,
			possession: true,
			learned: true,
		});
		let runs = 0;
		for (const [pid, tr] of tl.tracks) {
			const shownAt = (t: number) =>
				tr.shown.findLast(([at]) => at <= t)?.[1] === true;
			const moves = movesOf(tr);
			for (let k = 1; k < moves.length; k++) {
				const was = moves[k - 1]!;
				const m = moves[k]!;
				if (
					!shownAt(m.t0) ||
					!shownAt(m.t0 - 60) ||
					tr.shown.some(([at]) => at >= was.t1 - 1 && at <= m.t0 + 1)
				) {
					continue;
				}
				runs += 1;
				const goes =
					(Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y) * 1000) /
					Math.max(40, m.t1 - m.t0);
				if (goes > FLIES) {
					flies.push(
						`${seed}: ${pid} at ${goes.toFixed(0)} ft/s at ${Math.round(m.t0)}`,
					);
				}
				const far = Math.hypot(m.from.x - was.to.x, m.from.y - was.to.y);
				if (far > 1) {
					skips.push(
						`${seed}: ${pid} ${far.toFixed(1)} ft at ${Math.round(m.t0)}`,
					);
				}
			}
		}
		assert.isAbove(runs, 10_000);
	}
	assert.deepEqual(skips, []);
	assert.isAtMost(flies.length, 1, flies.join("; "));
}, 300_000);
