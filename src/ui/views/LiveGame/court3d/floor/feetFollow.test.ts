import { assert, test } from "vitest";
import { compileCourt } from "../director.ts";
import { evalPlayer } from "../evaluate.ts";
import { fastAt } from "../pictureSpeed.ts";
import { fakeGame, gidOf } from "../testGame.ts";

// The floor's plays (3D Plays) reshape where men go after the director has
// had a look at them: each man's steps are planned along where he goes now
// - his feet under him, not left on the floor where he went before, his legs
// stretched out after them as though he were sat on the floor.
test("with the floor's plays, every man's feet go with him", () => {
	const seed = "feet";
	const { events, players } = fakeGame(seed, 30);
	// (Each with ratings, so each steps his own way - see possession/gait.ts.)
	const rated = players.map((p, i) => {
		const big = ["PG", "SG", "SF", "PF", "C"].indexOf(p.pos ?? "SF") / 4;
		return {
			...p,
			ratings: {
				hgt: 20 + 65 * big,
				spd: 80 - 40 * big + (i % 3) * 5,
				jmp: 70 - 30 * big,
				stre: 40 + 35 * big,
				diq: 45 + (i % 4) * 8,
				oiq: 45 + (i % 5) * 6,
			},
		};
	});
	const tl = compileCourt({
		events,
		players: rated,
		gid: gidOf(seed),
		step: true,
		possession: true,
		floor: true,
	});
	let n = 0;
	let far = 0;
	const ex: string[] = [];
	for (const tr of tl.tracks.values()) {
		if (tr.pid < 0) {
			continue;
		}
		for (let t = 0; t < tl.end; t += 250) {
			if (fastAt(tl, t) > 1.001) {
				continue;
			}
			const st = evalPlayer(tl, tr.pid, t);
			if (!st.shown || !st.feet) {
				continue;
			}
			n += 1;
			const off = Math.max(
				...st.feet.map((f) => Math.hypot(f.x - st.x, f.y - st.y)),
			);
			if (off > 3.5) {
				far += 1;
				ex.push(`${tr.pid}@${t} ${st.anim} ${off.toFixed(1)}`);
			}
		}
	}
	assert.isAbove(n, 1000);
	// (Before his steps were planned afresh, one sample in thirteen.)
	assert.isBelow(
		far / n,
		0.002,
		`${far} of ${n} with a foot left behind: ${ex.slice(0, 12).join(", ")}`,
	);
}, 600_000);
