import { assert, describe, test } from "vitest";
import { makeCamera, project } from "./camera.ts";
import { evalPlayer } from "./evaluate.ts";
import {
	calledAt,
	CORE_MS,
	coreMs,
	LOOP_MS,
	segAt,
	type LeadInSeg,
} from "./leadInTimes.ts";
import { bodyOf } from "./poses.ts";
import { WARMUP_MS, warmupMoment } from "./pregame.ts";
import { planShow, showAhead, showAim, showWarmAt } from "./pregameShow.ts";
import { fakeGame, gidOf } from "./testGame.ts";

const SEEDS = ["take-a", "take-b", "take-c", "take-d", "take-e", "take-f"];
const body = bodyOf();
const planOf = (seed: string, calls = false, clear?: [number, number]) => {
	const { players } = fakeGame(seed, 30);
	const starters = ([0, 1] as const).map((side) =>
		players
			.filter((p) => p.team === side)
			.slice(0, 5)
			.map((p) => p.pid),
	) as [number[], number[]];
	return planShow(players, gidOf(seed), {
		starters,
		...(calls ? { order: { calls } } : {}),
		...(clear ? { clear } : {}),
	});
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
	test("in close on a man, his face is to the lens to the end of it, and in the picture", () => {
		const turned: number[] = [];
		const least: number[] = [];
		for (const seed of SEEDS) {
			const plan = planOf(seed);
			for (const kind of ["close0", "close1"] as const) {
				const [seg] = segsOf(kind, CORE_MS);
				const pid = plan.leadIn!.closeOn[kind === "close0" ? 0 : 1]!;
				let sum = 0;
				let low = 1;
				for (let k = 0; k <= 10; k++) {
					const t = seg!.t0 + ((seg!.t1 - seg!.t0 - 1) * k) / 10;
					const { at, m, aim, cam } = pictureAt(plan, t);
					assert.strictEqual(aim.focus, pid);
					sum += turnedTo(plan, pid, at, cam.pos) / 11;
					low = Math.min(low, turnedTo(plan, pid, at, cam.pos));
					const st = m.players.find((p) => p.pid === pid)!;
					const face = project(cam, { x: st.x, y: st.y, z: st.z + 5.6 });
					assert.isTrue(
						face.x > 200 && face.x < 1080 && face.y > 60 && face.y < 430,
						`${seed} ${kind} ${k}: ${face.x}, ${face.y}`,
					);
				}
				turned.push(sum);
				least.push(low);
			}
		}
		assert.isAbove(Math.min(...turned), 0.6);
		// (Never round to a profile, nor his back, before it is over.)
		assert.isAbove(Math.min(...least), 0.4);
	}, 30_000);

	test("from the corner, a story card over the foot of it: men of theirs up clear of the card, no heads over the edge of it", () => {
		let clear = 0;
		let heads = 0;
		let n = 0;
		for (const seed of SEEDS) {
			const plan = planOf(seed);
			const [seg] = segsOf("corner", CORE_MS + LOOP_MS);
			for (let k = 0; k <= 6; k++) {
				const t = seg!.t0 + ((seg!.t1 - seg!.t0 - 1) * k) / 6;
				const { m, cam } = pictureAt(plan, t);
				n += 1;
				for (const p of m.players) {
					const chest = project(cam, { x: p.x, y: p.y, z: p.z + 3.9 });
					const top = project(cam, { x: p.x, y: p.y, z: p.z + 6.4 });
					if (p.team !== 0 || chest.x < 60 || chest.x > 1220) {
						continue;
					}
					// (The card's top half way down.)
					if (chest.y < 360) {
						clear += 1;
					} else if (top.y < 360) {
						heads += 1;
					}
				}
			}
		}
		assert.isAbove(clear / n, 3.5);
		assert.isBelow(heads / n, 0.5);
	}, 30_000);

	test("the starters called out one by one: each in close as his name is up, his face to the lens, beside the graphic", () => {
		const turned: number[] = [];
		for (const seed of SEEDS.slice(0, 3)) {
			const plan = planOf(seed, true, [0.65, 0.5]);
			const { starters } = plan.leadIn!;
			const last = segAt(coreMs({ calls: true }) - 1, { calls: true });
			const turn = last.t1 - last.t0;
			for (const side of [0, 1] as const) {
				const t0 = last.t0 - (side === 0 ? turn : 0);
				const seen: number[] = [];
				for (let t = t0; t < t0 + turn; t += 300) {
					const called = calledAt(t, { calls: true })!;
					assert.strictEqual(called.side, side);
					const pid = starters![side][called.slot]!;
					const { at, m, aim, cam } = pictureAt(plan, t);
					assert.strictEqual(aim.focus, pid, `${seed} ${t}`);
					if (seen.at(-1) !== pid) {
						seen.push(pid);
						turned.push(turnedTo(plan, pid, at, cam.pos));
					}
					const st = m.players.find((p) => p.pid === pid)!;
					const face = project(cam, { x: st.x, y: st.y, z: st.z + 5.6 });
					const mid = side === 0 ? 0.65 : 0.5;
					assert.isBelow(Math.abs(face.x / 1280 - mid), 0.2);
					assert.isTrue(face.y > 50 && face.y < 430, `${face.y}`);
				}
				assert.deepEqual(seen, [...starters![side]]);
			}
		}
		// (All but a few, square on or nearly.)
		turned.sort((a, b) => a - b);
		assert.isAbove(turned[Math.floor(turned.length * 0.1)]!, 0.4);
		assert.isAbove(turned[Math.floor(turned.length / 2)]!, 0.8);
	}, 30_000);

	test("a side's starters: a few of their faces in the picture, close enough to know them", () => {
		for (const seed of SEEDS) {
			const plan = planOf(seed);
			for (const kind of ["starters0", "starters1"] as const) {
				const [seg] = segsOf(kind, CORE_MS);
				const men = plan.leadIn!.starters![kind === "starters0" ? 0 : 1];
				let faces = 0;
				for (let k = 0; k <= 10; k++) {
					const t = seg!.t0 + ((seg!.t1 - seg!.t0 - 1) * k) / 10;
					const { at, m, cam } = pictureAt(plan, t);
					for (const st of m.players) {
						const p = project(cam, { x: st.x, y: st.y, z: st.z + 5.6 });
						if (p.x > 0 && p.x < 1280 && p.depth > 0.6) {
							assert.isAbove(p.depth, 7, `${seed} ${kind}: ${st.pid}`);
							if (
								men.includes(st.pid) &&
								turnedTo(plan, st.pid, at, cam.pos) > 0.3
							) {
								faces += 1 / 11;
							}
						}
					}
				}
				assert.isAbove(faces, 1.2, `${seed} ${kind}`);
			}
		}
	}, 30_000);

	test("nobody up against the lens of the floor and corner shots", () => {
		for (const seed of SEEDS) {
			const plan = planOf(seed);
			for (const kind of ["floor", "corner"] as const) {
				const [seg] = segsOf(kind, CORE_MS + LOOP_MS);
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
		const until = CORE_MS + 2 * LOOP_MS;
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
