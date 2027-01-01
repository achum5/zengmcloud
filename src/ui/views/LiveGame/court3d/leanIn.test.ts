import { assert, test } from "vitest";
import { compileCourt } from "./director.ts";
import { bodyPoint, evalPlayer, poseOf, withBody } from "./evaluate.ts";
import { fastAt } from "./pictureSpeed.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { fakeGame, gidOf } from "./testGame.ts";

// Running round a turn, a man leans into it: his head over to the inside of
// it, the way the floor pushes him round - not thrown out over the outside
// of his feet. (Before: over to his left on a turn to his right, and the
// other way round - his head out of the turn in four samples in five.)
test("running round a turn, his head goes over to the inside of it", () => {
	const seed = "lean";
	const { events, players } = fakeGame(seed, 30);
	const tl = compileCourt({
		events,
		players,
		gid: gidOf(seed),
		step: true,
		possession: true,
	});
	const body = bodyOf();
	const H = 200;
	let n = 0;
	let inside = 0;
	for (const tr of tl.tracks.values()) {
		if (tr.pid < 0) {
			continue;
		}
		for (let t = H; t < tl.end - H; t += 100) {
			if (fastAt(tl, t - H) > 1.001 || fastAt(tl, t + H) > 1.001) {
				continue;
			}
			const a = evalPlayer(tl, tr.pid, t - H);
			const b = evalPlayer(tl, tr.pid, t + H);
			const st = evalPlayer(tl, tr.pid, t);
			if (!a.shown || !b.shown || !st.shown || st.z > 0.05) {
				continue;
			}
			// How hard the way he goes is bending round, and which way.
			const s = H / 1000;
			const ax = (a.x + b.x - 2 * st.x) / (s * s);
			const ay = (a.y + b.y - 2 * st.y) / (s * s);
			const pace = Math.hypot(b.x - a.x, b.y - a.y) / (2 * s);
			const ux = (b.x - a.x) / (2 * s * pace || 1);
			const uy = (b.y - a.y) / (2 * s * pace || 1);
			const side = ax * -uy + ay * ux;
			if (pace < 8 || Math.abs(side) < 10) {
				continue;
			}
			const me = withBody(st, body);
			const head = bodyPoint(me, skeleton(body, poseOf(me)).head);
			const off = (head.x - st.x) * -uy + (head.y - st.y) * ux;
			n += 1;
			if (Math.sign(off) === Math.sign(side) && Math.abs(off) > 0.05) {
				inside += 1;
			}
		}
	}
	assert.isAbove(n, 30);
	assert.isAbove(inside / n, 0.7, `${inside} of ${n} leaning in`);
}, 600_000);
