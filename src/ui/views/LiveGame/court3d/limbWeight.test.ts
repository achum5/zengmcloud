import { assert, describe, test } from "vitest";
import type { CourtTimeline } from "./director.ts";
import {
	armsDrawn,
	bodyPoint,
	holdOf,
	type PlayerState,
	poseOf,
} from "./evaluate.ts";
import { outFrom } from "./bodyShape.ts";
import {
	bonesDrawn,
	clearAsDrawn,
	handsKeptOff,
	handsOffBodies,
	torsoOf,
} from "./handsOff.ts";
import { weightAt } from "./limbWeight.ts";
import { type AnimName, bodyOf, type Skeleton, type V3 } from "./poses.ts";

const FRAME = 1000 / 60;
const body = bodyOf();
const gap = (a: V3, b: V3) => Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);

// A man at one thing after another, a frame each: as he is posed, and as drawn.
const play = (
	frames: { anim: AnimName; holding?: boolean; ms?: number; phase?: number }[],
): { raw: Skeleton; drawn: Skeleton }[] => {
	const tl = {} as CourtTimeline;
	let t = 1000;
	return frames.map(({ anim, holding = false, ms = FRAME, phase = 0.5 }) => {
		t += ms;
		const st: PlayerState = {
			pid: 1,
			team: 0,
			shown: true,
			x: 50,
			y: 25,
			z: 0,
			yaw: 0.7,
			moving: false,
			holding,
			anim,
			phase,
		};
		const q = poseOf(st);
		const held = holding ? holdOf(st, body, q) : undefined;
		const raw = clearAsDrawn(
			handsKeptOff(armsDrawn(st, body, q, held), st),
			st,
			body,
			q,
			held?.ball,
		);
		return {
			raw,
			// (On the floor of the game: kept off himself through the steps already.)
			drawn: bonesDrawn(
				{ ...st, weight: weightAt(tl, 1, t), easedOff: true },
				body,
				q,
				held,
			),
		};
	});
};
const times = <T>(n: number, x: T): T[] => Array.from({ length: n }, () => x);

describe("a limb has weight", () => {
	test("an arm put elsewhere in a frame comes over in several", () => {
		const men = play([
			...times(4, { anim: "ready" as const }),
			...times(30, { anim: "cheer" as const }),
		]);
		const moved = gap(men[3]!.raw.armR.end, men[4]!.raw.armR.end);
		assert.isAbove(moved, 1, "the one and the other are far apart");
		const steps = men
			.slice(1)
			.map(({ drawn }, i) => gap(drawn.armR.end, men[i]!.drawn.armR.end));
		assert.isBelow(Math.max(...steps), moved * 0.35);
		// All of it gone by then, and each bone as long as ever it was.
		const { raw, drawn } = men.at(-1)!;
		assert.isBelow(gap(raw.armR.end, drawn.armR.end), 0.01);
		for (const { raw, drawn } of men) {
			for (const arm of ["armR", "armL"] as const) {
				const [a, b] = [raw[arm], drawn[arm]];
				assert.closeTo(gap(a.root, a.mid), gap(b.root, b.mid), 1e-3);
				assert.closeTo(gap(a.mid, a.end), gap(b.mid, b.end), 1e-3);
			}
		}
	});

	test("nothing of him is touched as long as nothing of him jumps", () => {
		for (const { raw, drawn } of play(times(12, { anim: "ready" }))) {
			assert.strictEqual(JSON.stringify(drawn), JSON.stringify(raw));
		}
	});

	test("his hands stay on a ball he holds", () => {
		const men = play([
			...times(4, { anim: "hold" as const, holding: true }),
			...times(6, { anim: "triple" as const, holding: true }),
		]);
		for (const { raw, drawn } of men) {
			assert.isBelow(gap(raw.armR.end, drawn.armR.end), 0.02);
			assert.isBelow(gap(raw.armL.end, drawn.armL.end), 0.02);
		}
	});

	test("a hand put on the ball in a frame comes to it in several, and is on it then", () => {
		const men = play([
			...times(4, { anim: "cheer" as const }),
			...times(30, { anim: "triple" as const, holding: true }),
		]);
		for (const arm of ["armR", "armL"] as const) {
			const moved = gap(men[3]!.raw[arm].end, men[4]!.raw[arm].end);
			assert.isAbove(moved, 0.5, "the ball is not where his hand was");
			const steps = men
				.slice(1)
				.map(({ drawn }, i) => gap(drawn[arm].end, men[i]!.drawn[arm].end));
			assert.isBelow(Math.max(...steps), moved * 0.6);
			const { raw, drawn } = men.at(-1)!;
			assert.isBelow(gap(raw[arm].end, drawn[arm].end), 0.01);
		}
	});

	test("a foot put elsewhere in a frame gets there in several, and no elbow or knee whips round", () => {
		const men = play([
			...times(4, { anim: "run" as const, phase: 0.1 }),
			...times(20, { anim: "run" as const, phase: 0.6 }),
			...times(20, { anim: "cheer" as const }),
		]);
		for (const limb of ["armR", "armL", "legR", "legL"] as const) {
			for (const joint of ["mid", "end"] as const) {
				const goes = men.slice(1).map(({ drawn }, i) =>
					gap(
						{
							f: drawn[limb][joint].f - drawn.pelvis.f,
							s: drawn[limb][joint].s - drawn.pelvis.s,
							u: drawn[limb][joint].u - drawn.pelvis.u,
						},
						{
							f: men[i]!.drawn[limb][joint].f - men[i]!.drawn.pelvis.f,
							s: men[i]!.drawn[limb][joint].s - men[i]!.drawn.pelvis.s,
							u: men[i]!.drawn[limb][joint].u - men[i]!.drawn.pelvis.u,
						},
					),
				);
				for (const [i, g] of goes.slice(1).entries()) {
					assert.isBelow(g - goes[i]!, 0.475, `${limb} ${joint} ${i + 2}`);
				}
			}
		}
	});

	test("after a cut he is as he is then", () => {
		const men = play([
			...times(4, { anim: "ready" as const }),
			{ anim: "cheer", ms: 400 },
		]);
		const { raw, drawn } = men.at(-1)!;
		assert.strictEqual(JSON.stringify(drawn), JSON.stringify(raw));
	});

	test("a leg kept off somebody in a frame comes off him in several", () => {
		const tl = {} as CourtTimeline;
		let t = 1000;
		const ankles = Array.from({ length: 40 }, (_, i) => {
			t += FRAME;
			const st: PlayerState = {
				pid: 1,
				team: 0,
				shown: true,
				x: 50,
				y: 25,
				z: 0,
				yaw: 0,
				moving: false,
				holding: false,
				anim: "ready",
				phase: 0.5,
				weight: weightAt(tl, 1, t),
				...(i < 4 ? {} : { legsOff: { R: [0, 0, 80, 0] } }),
			};
			const q = poseOf(st);
			return {
				is: bonesDrawn(st, body, q, undefined).legR.end,
				to: handsKeptOff(armsDrawn(st, body, q), st).legR.end,
			};
		});
		const goes = ankles.slice(1).map(({ is }, i) => gap(is, ankles[i]!.is));
		assert.strictEqual(goes[2], 0);
		assert.isBelow(Math.max(...goes), 0.35);
		const { is, to } = ankles.at(-1)!;
		assert.isAbove(gap(to, ankles[0]!.is), 0.5);
		assert.isBelow(gap(is, to), 0.02);
	});

	test("coming over with a man in the way it is stopped by him, and is as quick about it as before", () => {
		const tl = {} as CourtTimeline;
		let t = 1000;
		const deep: number[] = [];
		const hands: V3[] = [];
		for (let i = 0; i < 40; i++) {
			t += FRAME;
			const [p, q] = [0, 1.1].map((ahead, pid): PlayerState => ({
				pid,
				team: 0,
				shown: true,
				x: 50 + ahead,
				y: 25,
				z: 0,
				yaw: 0,
				moving: false,
				holding: false,
				anim: pid === 0 && i < 6 ? "cheer" : "ready",
				phase: 0.5,
				weight: weightAt(tl, pid, t),
			})) as [PlayerState, PlayerState];
			handsOffBodies([p, q], () => body);
			const him = torsoOf(q, body, bonesDrawn(q, body, poseOf(q), undefined));
			const arm = bonesDrawn(p, body, poseOf(p), undefined).armR;
			hands.push(arm.end);
			for (const u of [0, 0.25, 0.5, 0.75, 1]) {
				const at = bodyPoint(p, {
					f: arm.mid.f + (arm.end.f - arm.mid.f) * u,
					s: arm.mid.s + (arm.end.s - arm.mid.s) * u,
					u: arm.mid.u + (arm.end.u - arm.mid.u) * u,
				});
				deep.push(outFrom(him, at.x, at.y, at.z));
			}
		}
		assert.isAbove(Math.min(...deep.slice(5 * 5)), 0.6);
		const goes = hands.slice(1).map((h, i) => gap(h, hands[i]!));
		for (const [i, g] of goes.slice(1).entries()) {
			assert.isBelow(g - goes[i]!, 0.475, `frame ${i + 2}`);
		}
	});
});
