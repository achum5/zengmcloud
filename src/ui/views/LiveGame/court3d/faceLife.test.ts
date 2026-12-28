import { describe, expect, test } from "vitest";
import { newActing } from "./acting.ts";
import { type Track } from "./director.ts";
import { stillTimeline } from "./timelineBits.ts";
import type { PlayerState } from "./evaluate.ts";
import {
	BLINK,
	blinkAt,
	eyesOn,
	faceFrame,
	faceNow,
	GAZE,
	headTilt,
	wanderAt,
} from "./faceLife.ts";
import { type FaceRig, rigShape, RIG_VEC4 } from "./faceRig.ts";
import {
	type Face,
	type FaceUnit,
	JAW,
	newFace,
	UNIT_AT,
} from "./faceUnits.ts";
import { rimPt } from "./geometry.ts";
import type { AnimName } from "./poses.ts";

const man = (anim: AnimName, more: Partial<PlayerState> = {}): PlayerState =>
	({
		pid: 3,
		team: 0,
		shown: true,
		x: 40,
		y: 25,
		z: 0,
		yaw: 0,
		anim,
		phase: 0.5,
		moving: false,
		...more,
	}) as PlayerState;
const face = (st: PlayerState, t = 1000, heat = 0) =>
	faceNow(st, t, heat, undefined, 0, newFace());
// (So much of one of his muscles, his left and his right.)
const of = (f: Face, unit: FaceUnit) =>
	(f[UNIT_AT[unit]]! + f[UNIT_AT[unit] + 1]!) / 2;

// (A head standing straight at his place, facing the way he does: his face's
// middle 6.4 feet up; across, down, out of his face a unit each - see
// gpu/heads3d.ts headPose.)
const S = 0.003;
const upright = () => new Float32Array([0, 0, 6.4, 0, S, 0, 0, 0, -S, S, 0, 0]);
const RIG: FaceRig = {
	mouth: {
		x: 0,
		y: 140,
		z: 60,
		half: 40,
		tilt: 0,
		bow: 0,
		grin: 0,
		teeth: false,
	},
	jaw: { y: 92, z: -81 },
	uv: [0.002, 0.002],
	lids: [-1, 1].map((s) => ({
		inner: [s * 30, 20] as const,
		outer: [s * 90, 18] as const,
		up: [4, 7, 9, 10, 10, 9, 7, 4],
		low: [3, 5, 6, 6, 6, 6, 5, 3],
	})),
	brows: [-1, 1].map((s) => ({ x: s * 60, y: -10, half: 35 })),
};

const deep = {
	rig: RIG,
	eyes: [
		{ x: -60, y: 20, z: 40 },
		{ x: 60, y: 20, z: 40 },
	],
};

describe("his face through the game", () => {
	test("standing about: his own face, near enough at rest - no shout, no smile", () => {
		const f = face(man("easy"), 2000);
		expect(f[JAW]).toBeLessThan(0.05);
		expect(of(f, "smile")).toBeLessThan(0.1);
		expect(of(f, "browDown")).toBeLessThan(0.35);
	});
	test("a roar: his mouth wide open, his teeth, his brows a little down, his eyes narrowed - as far as real ones go", () => {
		const f = face(man("roar", { phase: 0.5 }));
		expect(f[JAW]).toBeGreaterThan(0.35);
		expect(f[JAW]).toBeLessThan(0.6);
		expect(of(f, "browDown")).toBeGreaterThan(0.2);
		expect(of(f, "browDown")).toBeLessThan(0.55);
		expect(of(f, "squint")).toBeGreaterThan(0.4);
		expect(of(f, "upper")).toBeGreaterThan(0.2);
	});
	test("a shout of a man who is glad: more of a smile in it, his brows less down", () => {
		const act = { ...newActing(), good: 1 };
		const mad = face(man("roar"));
		const glad = face(man("roar", { act }));
		expect(of(glad, "smile")).toBeGreaterThan(of(mad, "smile"));
		expect(of(glad, "browDown")).toBeLessThan(of(mad, "browDown"));
	});
	test("boxing out: his face set for it, each man his own way - brows down, eyes narrowed, no shout", () => {
		const ways = new Set<string>();
		for (let pid = 0; pid < 24; pid++) {
			const f = face(man("boxOut", { pid }));
			expect(of(f, "browDown")).toBeGreaterThan(0.12);
			expect(of(f, "squint")).toBeGreaterThan(0.2);
			expect(f[JAW]).toBeLessThan(0.5);
			ways.add(
				`${of(f, "stretch") > 0.15} ${of(f, "press") > 0.2} ${of(f, "rollLow") > 0.4} ${f[JAW]! > 0.06}`,
			);
		}
		expect(ways.size).toBeGreaterThan(2);
	});
	test("dapping a mate up: a smile", () => {
		expect(of(face(man("dap")), "smile")).toBeGreaterThan(0.3);
	});
	test("talking: his mouth going, open and shut syllable by syllable", () => {
		const opens = Array.from(
			{ length: 40 },
			(_, k) => face(man("talk"), 1000 + k * 40)[JAW]!,
		);
		expect(Math.max(...opens)).toBeGreaterThan(0.2);
		expect(Math.min(...opens)).toBeLessThan(0.1);
	});
	test("worn out: his mouth open with his breath; rested, shut", () => {
		const most = (heat: number) =>
			Math.max(
				...Array.from(
					{ length: 60 },
					(_, k) => face(man("easy"), k * 100, heat)[JAW]!,
				),
			);
		expect(most(0)).toBeLessThan(0.05);
		expect(most(1)).toBeGreaterThan(0.1);
	});
	test("his blinks: 15-20 a minute, each shut for a moment, his own times", () => {
		const count = (pid: number) => {
			let n = 0;
			let was = 0;
			for (let t = 0; t < 600_000; t += 10) {
				const b = blinkAt(pid, t);
				if (b >= 0.99 && was < 0.99) {
					n += 1;
				}
				was = b;
			}
			return n / 10;
		};
		const a = count(3);
		expect(a).toBeGreaterThan(14);
		expect(a).toBeLessThan(22);
		// (Shut no longer than a blink is.)
		let shut = 0;
		for (let t = 0; t < 60_000; t += 1) {
			shut += blinkAt(3, t) > 0.5 ? 1 : 0;
		}
		expect(shut / 60_000).toBeLessThan(0.05);
		const first = (pid: number) => {
			let t = 0;
			while (blinkAt(pid, t) < 0.99) {
				t += 5;
			}
			return t;
		};
		expect(first(3)).not.toBe(first(4));
		expect(BLINK.shut).toBeLessThan(BLINK.open);
	});
	test("a shooter's eyes held on the rim: no blink from his gather till the ball is gone", () => {
		const st = man("shoot");
		let k: ReturnType<typeof faceFrame> | undefined;
		for (let t = 0; t < 20_000; t += 14) {
			k = faceFrame(
				k,
				deep,
				stillTimeline(),
				st,
				t,
				0,
				undefined,
				undefined,
				[st],
				[40, 25, 0, 0],
				upright(),
			);
			// (His upper lids: see faceRig.ts rigNow.)
			expect(k.face[12]!).toBeLessThan(0.4);
		}
	});
});

describe("where his eyes are", () => {
	const ball = { x: 60, y: 30, z: 3 };
	test("shooting: on the rim he shoots at", () => {
		const st = man("shoot");
		const on = eyesOn(stillTimeline(), st, 1000, ball, [st]);
		expect(on).toEqual(rimPt(0));
	});
	test("the ball in another man's hands: on him, chest high", () => {
		const st = man("easy");
		const holder = man("easy", { pid: 9, x: 70, y: 10 });
		const on = eyesOn(stillTimeline(), st, 1000, { ...ball, holder: 9 }, [
			st,
			holder,
		]);
		expect(on?.x).toBe(70);
		expect(on?.y).toBe(10);
		expect(on?.z).toBeGreaterThan(3);
	});
	test("telling a man something: on whom he tells, then back on the ball", () => {
		const st = man("easy");
		const tl = stillTimeline();
		const track = (pid: number, start: { x: number; y: number }) =>
			({
				pid,
				team: 0,
				start,
				moves: [],
				acts: [],
				arms: [],
				faces: [],
				looks: [],
				shown: [[0, true]],
			}) as Track;
		const he = track(st.pid, { x: st.x, y: st.y });
		he.arms.push({
			kind: "talk",
			say: "point",
			at: 9,
			t0: 1000,
			t1: 1900,
		} as Track["arms"][number]);
		tl.tracks.set(st.pid, he);
		tl.tracks.set(9, track(9, { x: 70, y: 10 }));
		const on = eyesOn(tl, st, 1450, ball, [st]);
		expect(on?.x).toBeCloseTo(70, 0);
		expect(on?.y).toBeCloseTo(10, 0);
		expect(eyesOn(tl, st, 800, ball, [st])).toEqual(ball);
		expect(eyesOn(tl, st, 1950, ball, [st])).toEqual(ball);
	});
	test("loose: on the ball - not once it is put away, out of the building", () => {
		const st = man("easy");
		expect(eyesOn(stillTimeline(), st, 1000, ball, [st])).toEqual(ball);
		expect(
			eyesOn(stillTimeline(), st, 1000, { x: 5000, y: 20, z: 0.4 }, [st]),
		).toBeUndefined();
	});
	test("letting out a roar: his eyes his own", () => {
		const st = man("roar");
		expect(eyesOn(stillTimeline(), st, 1000, ball, [st])).toBeUndefined();
	});
	test("nothing to look at: never quite still, a little way off ahead", () => {
		const seen = new Set<string>();
		for (let t = 0; t < 20_000; t += 100) {
			const [x, y] = wanderAt(3, t);
			expect(Math.abs(x)).toBeLessThanOrEqual(9);
			expect(Math.abs(y)).toBeLessThanOrEqual(4);
			seen.add(`${x},${y}`);
		}
		expect(seen.size).toBeGreaterThan(8);
	});
});

describe("his head after his eyes", () => {
	const len = (o: Float32Array, i: number) =>
		Math.hypot(o[i]!, o[i + 1]!, o[i + 2]!);
	test("tipped up: his face up, the steps across and down it as long, square to each other", () => {
		const out = headTilt(upright(), 0.3, new Float32Array(12));
		// (Out of his face: up a little.)
		expect(out[11]! / S).toBeCloseTo(Math.sin(0.3), 5);
		for (const i of [3, 6, 9]) {
			expect(len(out, i)).toBeCloseTo(S, 8);
		}
		expect(
			out[3]! * out[6]! + out[4]! * out[7]! + out[5]! * out[8]!,
		).toBeCloseTo(0, 10);
		// (Round the top of his neck: his face's middle moved little.)
		expect(Math.hypot(out[0]!, out[1]!, out[2]! - 6.4)).toBeLessThan(0.25);
	});
	const gaze = (k: { face: Float32Array }) => [
		k.face[64]!,
		k.face[65]!,
		k.face[66]!,
	];
	test("the ball ahead of him, as high as his eyes: his eyes straight ahead, his head level", () => {
		const st = man("easy");
		const k = faceFrame(
			undefined,
			deep,
			stillTimeline(),
			st,
			1000,
			0,
			undefined,
			{ x: 60, y: 25, z: 6.34 },
			[st],
			[40, 25, 0, 0],
			upright(),
		);
		const [gx, gy, gz] = gaze(k);
		expect(gz).toBeGreaterThan(0.99);
		expect(Math.abs(gx!)).toBeLessThan(0.05);
		expect(Math.abs(gy!)).toBeLessThan(0.05);
		expect(k.tilt).toBeCloseTo(0, 3);
	});
	test("the ball going up over him: his eyes up as far as they go at once, his head after them - not all at once", () => {
		const st = man("easy");
		const at = [40, 25, 0, 0];
		const frame = (
			k: ReturnType<typeof faceFrame> | undefined,
			t: number,
			ball: { x: number; y: number; z: number },
		) =>
			faceFrame(
				k,
				deep,
				stillTimeline(),
				st,
				t,
				0,
				undefined,
				ball,
				[st],
				at,
				upright(),
			);
		const k0 = frame(undefined, 1000, { x: 60, y: 25, z: 6.34 });
		expect(k0.tilt).toBeCloseTo(0, 3);
		const up = { x: 46, y: 25, z: 16 };
		const k1 = frame(k0, 1050, up);
		// (His eyes up - y is down his face.)
		expect(k1.face[65]!).toBeLessThan(
			-Math.sin((GAZE.up - 1) * (Math.PI / 180)),
		);
		expect(k1.tilt).toBeGreaterThan(0.02);
		expect(k1.tilt).toBeLessThan(0.2);
		const k2 = frame(k1, 1600, up);
		expect(k2.tilt).toBeGreaterThan(0.2);
		// (Just come into sight: his head already where it goes.)
		expect(frame(undefined, 5000, up).tilt).toBeCloseTo(k2.tilt, 2);
	});
	test("worked out every other frame, his head goes on every one, and as it would have", () => {
		const st = man("easy");
		const run = (every: number) => {
			let k: ReturnType<typeof faceFrame> | undefined;
			const tilts: number[] = [];
			const blinks: number[] = [];
			for (let i = 0; i < 180; i++) {
				const t = 1000 + (i * 1000) / 60;
				k = faceFrame(
					k,
					deep,
					stillTimeline(),
					st,
					t,
					0,
					undefined,
					{ x: 46, y: 25, z: 6 + 5 * Math.abs(Math.sin(t / 300)) },
					[st],
					[40, 25, 0, 0],
					upright(),
					i % every === 0,
				);
				tilts.push(k.tilt);
				blinks.push(k.face[12]!);
			}
			return { tilts, blinks };
		};
		const all = run(1);
		const half = run(2);
		for (const [i, tilt] of all.tilts.entries()) {
			expect(Math.abs(half.tilts[i]! - tilt)).toBeLessThan(0.02);
			if (i > 1) {
				expect(half.tilts[i]).not.toBe(half.tilts[i - 1]);
			}
			if (i % 2 === 0) {
				expect(Math.abs(half.blinks[i]! - all.blinks[i]!)).toBeLessThan(0.05);
			}
		}
	});
	test("the ball off to his left: his eyes across that way, no further than they go", () => {
		const st = man("easy");
		const k = faceFrame(
			undefined,
			deep,
			stillTimeline(),
			st,
			1000,
			0,
			undefined,
			// (His left, facing along x: toward y's 0.)
			{ x: 40, y: -10, z: 6.34 },
			[st],
			[40, 25, 0, 0],
			upright(),
		);
		const [gx, , gz] = gaze(k);
		// (Across his face's drawing is his left.)
		expect(gx).toBeGreaterThan(0.5);
		expect(Math.atan2(gx!, gz!) * (180 / Math.PI)).toBeCloseTo(GAZE.yaw, 3);
	});
	test("his face's numbers: his face's shape as made, and how it is now", () => {
		const st = man("roar");
		const k = faceFrame(
			undefined,
			deep,
			stillTimeline(),
			st,
			1000,
			0,
			undefined,
			undefined,
			[st],
			[40, 25, 0, 0],
			upright(),
		);
		const shape = rigShape(RIG);
		expect(k.face.length).toBe(RIG_VEC4 * 4);
		expect([...k.face.subarray(0, 8)]).toEqual([...shape.subarray(0, 8)]);
		// (His jaw open, radians.)
		expect(k.face[8]!).toBeGreaterThan(0.1);
	});
});
