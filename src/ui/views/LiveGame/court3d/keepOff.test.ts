import { assert, describe, test } from "vitest";
import {
	bodyPoint,
	evalBall,
	evalPlayer,
	floorSpotOf,
	poseOf,
	withBody,
} from "./evaluate.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { compileStepped } from "./testGame.ts";

// Wherever two men would end up in each other at real speed, one is kept off
// the other (see keepOff in director.ts): bodies meet, they don't pass
// through.

describe("keeping bodies apart", () => {
	test("hardly ever is one man drawn inside another", () => {
		const { tl } = compileStepped("apart", 80);
		const tracks = [...tl.tracks.values()];
		const fast = (t: number) => tl.fast.some(([a, b]) => t >= a && t < b);
		let live = 0;
		let inside = 0;
		for (let t = 0; t < tl.end; t += 50) {
			if (fast(t)) {
				continue;
			}
			live += 1;
			const at = tracks
				.map((tr) => floorSpotOf(tr, t))
				.filter((p) => p !== undefined);
			for (let i = 0; i < at.length; i++) {
				for (let j = i + 1; j < at.length; j++) {
					const d = Math.hypot(at[i]!.x - at[j]!.x, at[i]!.y - at[j]!.y);
					if (d < 0.9) {
						inside += 1;
					}
				}
			}
		}
		// (Counted per pair of men, per moment of real speed: left to how
		// the runs fell, about one in twenty.)
		assert.isAbove(live, 1000);
		assert.isBelow(inside / live, 0.01);
	});

	// Face to face - up on the man with the ball, both down in it - two men
	// each lean in only as far as leaves their heads apart, never one head
	// drawn in the other.
	test("two men face to face keep their heads apart", () => {
		const { tl } = compileStepped("apart", 80);
		const body = bodyOf();
		const fast = (t: number) => tl.fast.some(([a, b]) => t >= a && t < b);
		const pids = [...tl.tracks.keys()];
		const head = (pid: number, t: number) => {
			const st = withBody(evalPlayer(tl, pid, t), body);
			return st.shown
				? { st, at: bodyPoint(st, skeleton(body, poseOf(st)).head) }
				: undefined;
		};
		let close = 0;
		let met = 0;
		for (let t = 0; t < tl.end; t += 50) {
			if (fast(t)) {
				continue;
			}
			const heads = pids.map((pid) => head(pid, t));
			for (let i = 0; i < heads.length; i++) {
				for (let j = i + 1; j < heads.length; j++) {
					const a = heads[i];
					const b = heads[j];
					if (!a || !b || Math.hypot(a.st.x - b.st.x, a.st.y - b.st.y) > 3.5) {
						continue;
					}
					close += 1;
					const d = Math.hypot(
						a.at.x - b.at.x,
						a.at.y - b.at.y,
						a.at.z - b.at.z,
					);
					if (d < 1.6 * body.headR) {
						met += 1;
					}
				}
			}
		}
		assert.isAbove(close, 500);
		assert.isBelow(met / close, 0.005, `${met} of ${close}`);
	});

	test("a loose ball bounces round a man, not through him", () => {
		const body = bodyOf();
		let loose = 0;
		let inside = 0;
		for (const seed of ["apart", "e", "h"]) {
			const { tl } = compileStepped(seed, 80);
			const tracks = [...tl.tracks.values()];
			const fast = (t: number) => tl.fast.some(([a, b]) => t >= a && t < b);
			for (let t = 0; t < tl.end; t += 50) {
				const seg = tl.ball.findLast((b) => b.t0 <= t);
				if (fast(t) || (seg?.kind !== "bounce" && seg?.kind !== "rest")) {
					continue;
				}
				const B = evalBall(tl, t, () => body);
				if (B.z > 6.3) {
					continue;
				}
				loose += 1;
				// (Not the man picking it up: it comes to his feet.)
				const next = tl.ball.find((b) => b.t0 > t);
				const getting =
					next?.kind === "hold" && next.t0 - t < 700 ? next.pid : undefined;
				for (const tr of tracks) {
					const p = floorSpotOf(tr, t);
					if (
						tr.pid !== getting &&
						p &&
						Math.hypot(p.x - B.x, p.y - B.y) < 0.6
					) {
						inside += 1;
					}
				}
			}
		}
		// (Left to where it fell, about one in fifty.)
		assert.isAbove(loose, 100);
		assert.isBelow(inside / loose, 0.004, `${inside} of ${loose}`);
	});

	// No turnover is a charge, nor a moving screen: the sim's turnovers are
	// never offensive fouls - nobody is charged with one - so nobody is
	// knocked down by the man with the ball, and no official calls one (see
	// beatTurnover). Down on the floor is a shooter fouled going up (see
	// knockedDown.test.ts).
	test("no turnover is an offensive foul", () => {
		let turnovers = 0;
		for (const seed of ["apart", "e", "h", "c"]) {
			const { tl, events } = compileStepped(seed, 150);
			turnovers += events.filter((e) => e.type === "tov").length;
			assert.isFalse(
				tl.fx.some((f) => f.call === "offensive"),
				`${seed} offensive foul called`,
			);
			for (const tr of tl.tracks.values()) {
				for (const a of tr.acts) {
					if (a.anim !== "takeCharge" && a.anim !== "chargeDown") {
						continue;
					}
					const seg = tl.ball.findLast(
						(s) => s.kind === "hold" && s.t0 <= a.t0 + 300,
					);
					const by = seg?.kind === "hold" ? tl.tracks.get(seg.pid) : undefined;
					assert.strictEqual(by?.team, tr.team, `${seed} ${a.t0}`);
				}
			}
		}
		assert.isAbove(turnovers, 20);
	});

	test("kept off a man, he eases over and back - no jump", () => {
		const { tl } = compileStepped("apart", 80);
		let seen = 0;
		for (const tr of tl.tracks.values()) {
			for (const s of tr.sep ?? []) {
				seen += 1;
				assert.strictEqual(s.dx.at(-1), 0);
				assert.strictEqual(s.dy.at(-1), 0);
				assert.isBelow(Math.hypot(s.dx[0]!, s.dy[0]!), 0.05);
				for (let i = 1; i < s.dx.length; i++) {
					const step = Math.hypot(
						s.dx[i]! - s.dx[i - 1]!,
						s.dy[i]! - s.dy[i - 1]!,
					);
					// (No faster than a quick step aside: feet per 50 ms.)
					assert.isBelow(step, 0.75);
				}
			}
		}
		assert.isAbove(seen, 0);
	});
});
