import { assert, describe, test } from "vitest";
import { poseOf } from "./evaluate.ts";
import { bodyOf, MESH_BUILD, mouthOf, poseAt, skeleton } from "./poses.ts";
import { chestFrame, heldBy, towelInHand, wornBy } from "./benchHeld.ts";
import { type Gear, mergeGear, parseGear } from "./gpu/gear.ts";

// The bench's bottle and towel as held.py exports them, and the
// photographers' gear they are drawn with.
const load = async (name: string): Promise<Gear> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(`public/img/arena/${name}.bin`);
	return parseGear(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

// A man on the bench posed in an act, at a moment of it.
const posed = (
	anim: "benchDrink" | "benchTowel" | "benchUpTowel",
	phase: number,
) => {
	const body = bodyOf();
	const st = {
		pid: 7,
		team: 0,
		shown: true,
		x: 10,
		y: -7.7,
		z: 0,
		yaw: Math.PI / 2,
		anim,
		phase,
		moving: false,
	} as Parameters<typeof poseOf>[0];
	return { st, body, sk: skeleton(body, poseOf(st)) };
};
const RED: [number, number, number] = [0.8, 0.1, 0.1];

describe("what the bench picks up, built in Blender", () => {
	test("reads, and goes in with the photographers' gear as one", async () => {
		const gear = await load("gear");
		const held = await load("held");
		const names = held.pieces.map((p) => p.name);
		assert.includeMembers(names, ["bottle", "towel", "towelWorn", "board"]);
		const all = mergeGear([gear, held]);
		assert.strictEqual(
			all.pieces.length,
			gear.pieces.length + held.pieces.length,
		);
		const points = all.points.byteLength / 12;
		assert.strictEqual(
			points,
			(gear.points.byteLength + held.points.byteLength) / 12,
		);
		let most = 0;
		for (const i of all.index) {
			most = Math.max(most, i);
		}
		assert.isBelow(most, points);
		// (Each of the bench's where it was, after the gear's.)
		const bottle = all.pieces.find((p) => p.name === "bottle")!;
		const was = held.pieces.find((p) => p.name === "bottle")!;
		assert.strictEqual(bottle.first, was.first + gear.index.length);
		assert.strictEqual(
			all.index[bottle.first],
			held.index[was.first]! + gear.points.byteLength / 12,
		);
		// The bottle about ten inches tall from its foot to its spout.
		assert.closeTo(bottle.eye.u - bottle.cradle.u, 0.8, 0.1);
	});

	test("the bottle comes up to his mouth, its spout in it, and is upright down by his chair", () => {
		const out = new Float32Array(16);
		for (const phase of [0.45, 0.55, 0.62]) {
			const { st, body, sk } = posed("benchDrink", phase);
			assert.strictEqual(heldBy(st, sk, body, RED, out), "bottle");
			// (Where its spout is: its grip, up it so far.)
			const tip = {
				f: out[4]! + out[12]! * 0.43,
				s: out[5]! + out[13]! * 0.43,
				u: out[6]! + out[14]! * 0.43,
			};
			const m = mouthOf(body, sk.head);
			const d = Math.hypot(tip.f - m.f, tip.s - m.s, tip.u - m.u);
			assert.isBelow(d, 0.2, `spout off his mouth at ${phase}`);
			// (Tipped up: its foot over its spout.)
			assert.isBelow(out[14]!, 0.2);
			// In his team's color.
			assert.deepEqual(
				[out[7], out[11], out[15]].map((x) => Math.round(x! * 10)),
				[8, 1, 1],
			);
		}
		const { st, body, sk } = posed("benchDrink", 0.24);
		assert.strictEqual(heldBy(st, sk, body, RED, out), "bottle");
		assert.isAbove(out[14]!, 0.95);
		// (Low beside his chair, out at his side.)
		assert.isBelow(out[6]!, 1.6);
		// And nothing in his hand before he gets down to it, nor after.
		for (const phase of [0, 0.1, 0.95, 1]) {
			const p = posed("benchDrink", phase);
			assert.isUndefined(heldBy(p.st, p.sk, p.body, RED, out));
		}
	});

	test("the towel hangs from his fist; waved over his head, it swings", () => {
		const out = new Float32Array(16);
		const { st, body, sk } = posed("benchTowel", 0.45);
		assert.strictEqual(heldBy(st, sk, body, RED, out), "towel");
		assert.closeTo(out[14]!, 1, 1e-6);
		// (In his hand at his face.)
		const m = mouthOf(body, sk.head);
		assert.isBelow(Math.hypot(out[4]! - m.f, out[6]! - m.u), 1);
		// (Swung one way and the other with his arm, as he waves it.)
		const ways = [0.432, 0.49, 0.548].map((phase) => {
			const up = posed("benchUpTowel", phase);
			heldBy(up.st, up.sk, up.body, RED, out);
			// (Up over his head, hanging from his fist.)
			assert.isAbove(out[6]!, 5.5);
			assert.isAbove(out[14]!, 0.8);
			return out[13]!;
		});
		assert.isAbove(Math.max(...ways), 0.2);
		assert.isBelow(Math.min(...ways), -0.2);
	});

	test("the towel round his neck: on his shoulders, made out to his size, put down when it is in his hand", async () => {
		const held = await load("held");
		const worn = held.pieces.find((p) => p.name === "towelWorn")!;
		assert.isDefined(worn);
		const out = new Float32Array(16);
		const typical = bodyOf(undefined, undefined, MESH_BUILD);
		for (const [hgt, wt] of [
			[72, 180],
			[78, 210],
			[86, 270],
		] as const) {
			const body = bodyOf(hgt, wt, MESH_BUILD);
			const sk = skeleton(body, poseAt("benchLean", 0));
			const st = { x: 10, y: -7.7, z: 0, yaw: Math.PI / 2 };
			assert.strictEqual(wornBy(st, sk, body, RED, out), "towelWorn");
			// (From the middle of his shoulders.)
			const fr = chestFrame(sk);
			assert.closeTo(out[4]!, (sk.armL.root.f + sk.armR.root.f) / 2, 1e-6);
			assert.closeTo(out[6]!, (sk.armL.root.u + sk.armR.root.u) / 2, 1e-6);
			// (Up his spine, as he is tall; forward, as he is round - across,
			// the two together: see gear.ts.)
			assert.closeTo(
				Math.hypot(out[12]!, out[13]!, out[14]!),
				body.H / typical.H,
				1e-6,
			);
			assert.closeTo(
				Math.hypot(out[8]!, out[9]!, out[10]!),
				body.shoulderW / typical.shoulderW,
				1e-6,
			);
			assert.closeTo(
				fr.f.f * fr.u.f + fr.f.s * fr.u.s + fr.f.u * fr.u.u,
				0,
				1e-9,
			);
		}
		// Off his neck while he wipes his face with it.
		assert.isTrue(towelInHand({ anim: "benchTowel", phase: 0.5 }));
		assert.isFalse(towelInHand({ anim: "benchTowel", phase: 0.05 }));
		assert.isFalse(towelInHand({ anim: "benchDrink", phase: 0.5 }));
	});

	test("the coach's board: face up on his knee, down at his side once he is up", () => {
		const body = bodyOf(undefined, undefined, MESH_BUILD);
		const out = new Float32Array(16);
		const base = { x: 0, y: 0, z: 0, yaw: 0, board: true } as const;
		const knelt = { ...base, anim: "coachBoard", phase: 0 } as const;
		const sk = skeleton(body, poseAt("coachBoard", 0));
		assert.strictEqual(heldBy(knelt, sk, body, RED, out), "board");
		assert.isAbove(out[14]!, 0.95);
		assert.isBelow(
			Math.hypot(out[4]! - sk.legL.mid.f, out[5]! - sk.legL.mid.s),
			0.3,
		);
		assert.isAbove(out[6]!, sk.legL.mid.u);
		// (The hand he draws with over it, clear of it.)
		const tip = sk.armR.tip!;
		assert.isBelow(Math.abs(tip.f - out[4]!), 0.62);
		assert.isBelow(Math.abs(tip.s - out[5]!), 0.42);
		assert.isAbove(tip.u, out[6]!);
		// (Up from it telling them: on his knee still, and as he goes from one
		// to the other.)
		const tells = skeleton(body, poseAt("coachTell", 0));
		for (const w of [0, 0.5]) {
			const st = {
				...base,
				anim: "coachTell",
				phase: 0,
				...(w > 0 && { from: { anim: "coachBoard", phase: 0, w } }),
			} as unknown as Parameters<typeof heldBy>[0];
			assert.strictEqual(heldBy(st, tells, body, RED, out), "board");
			assert.isAbove(out[14]!, 0.95);
			assert.isBelow(
				Math.hypot(out[4]! - tells.legL.mid.f, out[5]! - tells.legL.mid.s),
				0.3,
			);
		}
		const up = { ...base, anim: "walk", phase: 0 } as const;
		const stood = skeleton(body, poseAt("walk", 0));
		assert.strictEqual(heldBy(up, stood, body, RED, out), "board");
		assert.isBelow(Math.abs(out[14]!), 0.05);
		assert.isBelow(out[6]!, stood.armL.end.u);
		assert.isAbove(out[6]!, 0.6);
	});
});
