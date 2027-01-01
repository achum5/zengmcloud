import { assert, test } from "vitest";
import { compileCourt } from "./director.ts";
import { bodyPoint, evalPlayer, poseOf, withBody } from "./evaluate.ts";
import { fastAt } from "./pictureSpeed.ts";
import type { Pt3 } from "./geometry.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { fakeGame, gidOf } from "./testGame.ts";

// Jogging and running, a foot pushing off comes up off the floor as it was
// rolling up onto its toes - its knee going on as it was going, not flicked
// forward in the frame it leaves the floor. (Before: a runner's foot up on
// its toes only so far while down, all the way the moment it was up - the
// knee jumping on at better than twice the speed of the frames either side,
// at most push-offs.)
test("pushing off on the run, the knee goes on as it was going", () => {
	const seed = "lift";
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
	});
	const body = bodyOf();
	const STEP = 20;
	const ratios: number[] = [];
	for (const tr of tl.tracks.values()) {
		if (tr.pid < 0) {
			continue;
		}
		// The last few frames: whether each foot was down, and each knee.
		const was: { down: [boolean, boolean]; knee: [Pt3, Pt3]; jog: boolean }[] =
			[];
		for (let t = 0; t < tl.end; t += STEP) {
			const st = evalPlayer(tl, tr.pid, t);
			if (fastAt(tl, t) > 1.001 || !st.shown || !st.feet || st.z > 0.02) {
				was.length = 0;
				continue;
			}
			const me = withBody(st, body);
			const sk = skeleton(body, poseOf(me));
			was.push({
				down: [st.feet[0].down, st.feet[1].down],
				knee: [bodyPoint(me, sk.legR.mid), bodyPoint(me, sk.legL.mid)],
				jog: st.anim === "jog" || st.anim === "run",
			});
			if (was.length > 5) {
				was.shift();
			}
			if (was.length < 5) {
				continue;
			}
			// (Up off the floor between the second frame and the third: the
			// knee's speed then, against its speed the frame before and after.)
			for (const i of [0, 1] as const) {
				if (!was.every((w) => w.jog) || !was[1]!.down[i] || was[2]!.down[i]) {
					continue;
				}
				const v = (a: number) =>
					Math.hypot(
						was[a + 1]!.knee[i].x - was[a]!.knee[i].x,
						was[a + 1]!.knee[i].y - was[a]!.knee[i].y,
						was[a + 1]!.knee[i].z - was[a]!.knee[i].z,
					);
				const around = (v(0) + v(2)) / 2;
				if (around > 1e-3) {
					ratios.push(v(1) / around);
				}
			}
		}
	}
	ratios.sort((a, b) => a - b);
	const median = ratios[Math.floor(ratios.length / 2)]!;
	assert.isAbove(ratios.length, 100);
	assert.isBelow(
		median,
		1.4,
		`median ${median.toFixed(2)} of ${ratios.length}`,
	);
}, 600_000);
