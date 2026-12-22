import { assert, describe, test } from "vitest";
import {
	CAM_EYE,
	CAM_UNDER,
	CAM_WRIST_R,
	cameraDown,
	camPoint,
	EYE_OF_HEAD,
} from "../cameraHold.ts";
import { poseOf } from "../evaluate.ts";
import { bodyOf, skeleton, type V3 } from "../poses.ts";
import {
	floorGearOf,
	GEAR_MATERIALS,
	type Gear,
	heldPiece,
	parseGear,
} from "./gear.ts";

// The gear as gear.py exports it.
const load = async (file = "gear"): Promise<Gear> => {
	const fs = await import(/* @vite-ignore */ "node:fs" as string);
	const buf: Uint8Array = fs.readFileSync(`public/img/arena/${file}.bin`);
	return parseGear(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
};

const near = (a: V3, b: V3, within: number, what: string) => {
	const d = Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u);
	assert.isBelow(d, within, what);
};

// A photographer posed (his pid one of theirs), his skeleton.
const posed = (
	h: number,
	w: number,
	anim: "kneelShoot" | "kneelLap" | "kneel",
) => {
	const b = bodyOf(h, w);
	const q = poseOf({
		pid: -21,
		team: 0,
		shown: true,
		x: 0,
		y: 0,
		z: 0,
		yaw: 0,
		anim,
		phase: 0,
		moving: false,
	} as Parameters<typeof poseOf>[0]);
	return { b, q, sk: skeleton(b, q) };
};

// Where a point of his camera is (his frame), it hung off his right wrist
// as gear.ts heldAt hangs it.
const onCamera = (
	wrist: V3,
	q: { camera: number; cameraLap: number },
	p: V3,
): V3 => {
	const down = cameraDown(q.camera, q.cameraLap);
	const off = camPoint({ f: 0, s: 0, u: 0 }, down, CAM_WRIST_R);
	return camPoint(
		{ f: wrist.f - off.f, s: wrist.s - off.s, u: wrist.u - off.u },
		down,
		p,
	);
};

describe("the photographers' gear built in Blender", () => {
	test("reads as the card draws it, every piece asked for there", async () => {
		const g = await load();
		const points = g.points.byteLength / 12;
		const dv = new DataView(g.points);
		for (const p of g.pieces) {
			assert.isAbove(p.count, 0, p.name);
			assert.strictEqual(p.count % 3, 0, p.name);
			for (let k = p.first; k < p.first + p.count; k++) {
				const i = g.index[k]!;
				assert.isBelow(i, points);
				assert.isBelow(dv.getUint8(i * 12 + 6), GEAR_MATERIALS.length);
			}
			for (let k = p.floorFirst; k < p.floorFirst + p.floorCount; k++) {
				assert.strictEqual(dv.getUint8(g.index[k]! * 12 + 6), 255);
			}
		}
		const names = new Set(g.pieces.map((p) => p.name));
		for (let pid = -21; pid > -41; pid--) {
			for (const k of [10, 60]) {
				assert.isTrue(names.has(heldPiece(pid, k)), heldPiece(pid, k));
				for (const y of [3.5, 41.5]) {
					for (const it of floorGearOf(pid, { x: 1, y }, k)) {
						assert.isTrue(names.has(it.piece), it.piece);
					}
				}
			}
		}
	});

	test("what the bench picks up and wears all of a piece", async () => {
		const g = await load("held");
		const dv = new DataView(g.points);
		const at = (k: number) =>
			[0, 2, 4].map((o) => dv.getInt16(g.index[k]! * 12 + o, true) * g.unit);
		for (const p of g.pieces) {
			for (let k = p.first; k < p.first + p.count; k++) {
				const [x, y, z] = at(k);
				assert.isBelow(Math.hypot(x!, y!, z!), 1.8, p.name);
			}
		}
	});

	test("the eyepiece where the hands hold it up to", async () => {
		const g = await load();
		for (const p of g.pieces.filter((p) => p.name.startsWith("cam"))) {
			near(p.eye, CAM_EYE, 0.01, p.name);
		}
	});

	test("up to his right eye, short or tall", () => {
		for (const [h, w] of [
			[66, 150],
			[74, 220],
			[70, 260],
		] as const) {
			const { b, q, sk } = posed(h, w, "kneelShoot");
			const eye = {
				f: sk.head.f + b.headR * EYE_OF_HEAD.f,
				s: sk.head.s + b.headR * EYE_OF_HEAD.s,
				u: sk.head.u + b.headR * EYE_OF_HEAD.u,
			};
			near(onCamera(sk.armR.end, q, CAM_EYE), eye, 0.05, `${h}"`);
		}
	});

	test("rested on his raised thigh, not in it; the moppers' knees free", () => {
		for (const [h, w] of [
			[66, 150],
			[74, 220],
			[70, 260],
		] as const) {
			const { b, q, sk } = posed(h, w, "kneelLap");
			const bottom = onCamera(sk.armR.end, q, { f: 0, s: 0, u: -CAM_UNDER });
			const { root, mid } = sk.legL;
			// (Over his thigh, the top of it under its bottom.)
			const t = (bottom.f - root.f) / (mid.f - root.f);
			assert.isAbove(t, 0.1);
			assert.isBelow(t, 0.9);
			const top = root.u + (mid.u - root.u) * t + b.thighR;
			assert.approximately(bottom.u, top, 0.06, `${h}"`);
			assert.approximately(bottom.s, root.s + (mid.s - root.s) * t, 0.1);
			const { q: free } = posed(h, w, "kneel");
			assert.strictEqual(free.cameraLap, 0);
			assert.strictEqual(free.camera, 0);
		}
	});
});
