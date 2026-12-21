import { assert, describe, test } from "vitest";
import { makeCamera, project } from "./camera.ts";
import { evalPlayer } from "./evaluate.ts";
import { CORE_MS, LOOP_MS, segAt, type LeadInSeg } from "./leadIn.ts";
import { bodyOf } from "./poses.ts";
import { WARMUP_MS, warmupMoment } from "./pregame.ts";
import { planShow, showAhead, showAim, showWarmAt } from "./pregameShow.ts";
import { fakeGame, gidOf } from "./testGame.ts";

const SEEDS = ["take-a", "take-b", "take-c", "take-d", "take-e", "take-f"];
const body = bodyOf();
const planOf = (seed: string) => {
	const { players } = fakeGame(seed, 30);
	const starters = ([0, 1] as const).map((side) =>
		players
			.filter((p) => p.team === side)
			.slice(0, 5)
			.map((p) => p.pid),
	) as [number[], number[]];
	return planShow(players, gidOf(seed), { starters });
};
type Plan = ReturnType<typeof planOf>;
const segsOf = (kind: LeadInSeg["kind"], until: number) => {
	const segs: LeadInSeg[] = [];
	for (let t = 0; t < until;) {
		const seg = segAt(t);
		if (seg.kind === kind) {
			segs.push(seg);
		}
		t = seg.t1;
	}
	return segs;
};
// The picture at the lead-in's t: its camera, on a wide picture, and who is
// where in it.
const pictureAt = (plan: Plan, t: number) => {
	const at = showWarmAt(plan, t);
	const m = warmupMoment(plan.warm, at, () => body);
	const aim = showAim(plan, t, false, m);
	return { at, m, aim, cam: makeCamera(aim.shot, 1280, 720, aim.rig) };
};
// How far a man's face is turned to the lens (1: square to it).
const turnedTo = (
	plan: Plan,
	pid: number,
	at: number,
	eye: { x: number; y: number },
) => {
	const part = plan.warm.parts.find((p) => p.tracks.has(pid))!;
	const st = evalPlayer(part, pid, at);
	const a = st.yaw + ((st.look ?? 0) * Math.PI) / 180;
	const d = Math.hypot(eye.x - st.x, eye.y - st.y);
	return (Math.cos(a) * (eye.x - st.x) + Math.sin(a) * (eye.y - st.y)) / d;
};

describe("the lead-in's takes", () => {
	test("in close on a man, his face is to the lens, and in the picture", () => {
		const turned: number[] = [];
		for (const seed of SEEDS) {
			const plan = planOf(seed);
			for (const kind of ["close0", "close1"] as const) {
				const [seg] = segsOf(kind, CORE_MS);
				const pid = plan.leadIn!.closeOn[kind === "close0" ? 0 : 1]!;
				let sum = 0;
				for (let k = 0; k <= 10; k++) {
					const t = seg!.t0 + ((seg!.t1 - seg!.t0 - 1) * k) / 10;
					const { at, m, aim, cam } = pictureAt(plan, t);
					assert.strictEqual(aim.focus, pid);
					sum += turnedTo(plan, pid, at, cam.pos) / 11;
					const st = m.players.find((p) => p.pid === pid)!;
					const face = project(cam, { x: st.x, y: st.y, z: st.z + 5.6 });
					assert.isTrue(
						face.x > 200 && face.x < 1080 && face.y > 60 && face.y < 430,
						`${seed} ${kind} ${k}: ${face.x}, ${face.y}`,
					);
				}
				turned.push(sum);
			}
		}
		// (A big feeding his shooters has his head going from one to the
		// other: turned less than a shooter's, still never away.)
		assert.isAbove(Math.min(...turned), 0.5);
	});

	test("nobody up against the lens of the floor and corner shots", () => {
		for (const seed of SEEDS) {
			const plan = planOf(seed);
			for (const kind of ["floor", "corner"] as const) {
				const [seg] = segsOf(kind, CORE_MS);
				for (let k = 0; k <= 10; k++) {
					const t = seg!.t0 + ((seg!.t1 - seg!.t0 - 1) * k) / 10;
					const { m, cam } = pictureAt(plan, t);
					for (const st of m.players) {
						const p = project(cam, { x: st.x, y: st.y, z: 4 });
						if (p.x > 0 && p.x < 1280 && p.depth > 0.6) {
							assert.isAbove(p.depth, 8, `${seed} ${kind} ${k}: ${st.pid}`);
						}
					}
				}
			}
		}
	});

	test("the same take on every device, another moment the next time round", () => {
		const a = planOf("take-a");
		const b = planOf("take-a");
		const until = CORE_MS + LOOP_MS;
		// (Asked in another order.)
		const times = Array.from({ length: 60 }, (_, k) => (k * until) / 60);
		const later = new Map(
			[...times].reverse().map((t) => [t, showWarmAt(b, t)] as const),
		);
		for (const t of times) {
			const at = showWarmAt(a, t);
			assert.strictEqual(at, later.get(t));
			assert.isTrue(at >= 0 && at <= WARMUP_MS);
		}
		for (const kind of ["floor", "close0", "corner", "close1"] as const) {
			const [one, two] = segsOf(kind, until);
			assert.isAbove(
				Math.abs(showWarmAt(a, one!.t0) - showWarmAt(a, two!.t0)),
				1000,
				kind,
			);
		}
	});

	test("worked out ahead, a little a frame: there by the cut, and the same", () => {
		const a = planOf("take-b");
		const b = planOf("take-b");
		for (let t = 0; t < CORE_MS; t += 16) {
			showAhead(a, t, undefined);
		}
		for (let t = CORE_MS - 1; t > 0; t = segAt(t).t0 - 1) {
			assert.strictEqual(showWarmAt(a, t), showWarmAt(b, t));
		}
	});
});
