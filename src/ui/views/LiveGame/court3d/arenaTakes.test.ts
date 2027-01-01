import { assert, describe, test } from "vitest";
import { arenaTake, clearWay, PLAIN, RICH } from "./arenaTakes.ts";
import { type Bowl, bowlMatrix, parseBowl } from "./bowlData.ts";
import { nearShown } from "./bowlGl.ts";
import { type Camera, cameraAt, project } from "./camera.ts";

const fs = await import(/* @vite-ignore */ "node:fs" as string);
const DIR = "public/img/arena";
const bowls = fs
	.readdirSync(DIR)
	.filter((f: string) => /^bowl.*\.bin$/.test(f))
	.map((file: string): [string, Bowl] => {
		const buf: Uint8Array = fs.readFileSync(`${DIR}/${file}`);
		return [
			file,
			parseBowl(
				buf.buffer.slice(
					buf.byteOffset,
					buf.byteOffset + buf.byteLength,
				) as ArrayBuffer,
			),
		];
	});

// How much of the picture has something of the building this near in front of
// it (feet), of a net of points over it.
const NET = 9;
const blocked = (
	bowl: Bowl,
	cam: Camera,
	w: number,
	h: number,
	near: number,
) => {
	const away = !nearShown(cam, bowl);
	const u = bowl.unit;
	const rays: [number, number, number][] = [];
	for (let i = 0; i < NET; i++) {
		for (let j = 0; j < NET; j++) {
			const x = ((i + 0.5) / NET - 0.5) * w;
			const y = (0.5 - (j + 0.5) / NET) * h;
			const f = cam.f;
			rays.push(
				(["x", "y", "z"] as const).map(
					(k) => cam.fwd[k] * f + cam.right[k] * x + cam.up[k] * y,
				) as [number, number, number],
			);
		}
	}
	const o = [cam.pos.x, cam.pos.y, cam.pos.z] as const;
	const hit = new Set<number>();
	const last = bowl.opaque - (away ? bowl.near.opaque : 0);
	const at = (i: number, k: number) =>
		bowl.pos[bowl.index[i]! * 3 + k]! * u - o[k]!;
	const lid = bowl.anchors.roof - o[2] < 10;
	for (let i = 0; i < last; i += 3) {
		// (A flat ceiling right overhead, and what is rolled up against it: at the
		// top of any picture taken under it.)
		if (lid && [0, 1, 2].every((c) => at(i + c, 2) > 0)) {
			continue;
		}
		const v = [0, 1, 2].map((c) => [0, 1, 2].map((k) => at(i + c, k)));
		if (
			[0, 1, 2].some(
				(k) =>
					Math.min(v[0]![k]!, v[1]![k]!, v[2]![k]!) > near ||
					Math.max(v[0]![k]!, v[1]![k]!, v[2]![k]!) < -near,
			)
		) {
			continue;
		}
		const [a, b, c] = v as [number[], number[], number[]];
		const e1 = b.map((q, k) => q - a[k]!);
		const e2 = c.map((q, k) => q - a[k]!);
		const cross = (p: readonly number[], q: readonly number[]) => [
			p[1]! * q[2]! - p[2]! * q[1]!,
			p[2]! * q[0]! - p[0]! * q[2]!,
			p[0]! * q[1]! - p[1]! * q[0]!,
		];
		const dot = (p: readonly number[], q: readonly number[]) =>
			p[0]! * q[0]! + p[1]! * q[1]! + p[2]! * q[2]!;
		for (const [r, d] of rays.entries()) {
			const p = cross(d, e2);
			const det = dot(e1, p);
			if (Math.abs(det) < 1e-9) {
				continue;
			}
			const s = -dot(a, p) / det;
			const q = cross([-a[0]!, -a[1]!, -a[2]!], e1);
			const t = dot(d, q) / det;
			const g = dot(e2, q) / det;
			if (
				s >= 0 &&
				t >= 0 &&
				s + t <= 1 &&
				g > 0 &&
				g * Math.hypot(...d) < near
			) {
				hit.add(r);
			}
		}
	}
	return hit.size / rays.length;
};

const FRAMING = { narrow: 0.5, wide: 0.5 };
const camOf = (
	bowl: Bowl,
	k: number,
	many: number,
	u: number,
	on: "rich" | "plain" | "narrow",
) => {
	const [w, h] = on === "narrow" ? [374, 281] : [844, 475];
	const { shot, rig } = arenaTake(bowl, (k + 0.5) / (many * 2), u, on, false);
	const cam = cameraAt(rig.at!, shot, w, h, rig.upright, FRAMING);
	return { cam, w, h, shot };
};

describe("the looks round the building", () => {
	for (const [file, bowl] of bowls) {
		test(`${file}: nothing in the way of any of them, nor any seat of it`, () => {
			for (const on of ["rich", "plain", "narrow"] as const) {
				const many = (on === "rich" ? RICH : PLAIN).length;
				for (let k = 0; k < many * 2; k++) {
					for (const u of [0, 1]) {
						const { cam, w, h } = camOf(bowl, k, many, u, on);
						const name = `${on} ${k} at ${u}`;
						assert.isBelow(blocked(bowl, cam, w, h, 25), 0.06, name);
						const away = !nearShown(cam, bowl);
						if (on !== "rich") {
							// (The near side of it not drawn: see PLAIN.)
							assert.isTrue(away, `${name}: the near side`);
						}
						const n = bowl.seats - (away ? bowl.near.seats : 0);
						for (let i = 0; i < n; i++) {
							const over = cam.pos.z - bowl.seat[i * 4 + 2]! * bowl.unit;
							const off = Math.hypot(
								cam.pos.x - bowl.seat[i * 4]! * bowl.unit,
								cam.pos.y - bowl.seat[i * 4 + 1]! * bowl.unit,
							);
							assert.isFalse(off < 4 && over < 7, `${name}: a fan`);
						}
						// Some of the floor in it, and the stands over that.
						const floor = project(cam, { x: 47, y: 25, z: 0 });
						assert.isBelow(floor.y, h * 1.15, `${name}: the floor`);
						assert.isAbove(floor.y, h * 0.5, `${name}: the floor`);
						assert.isDefined(bowlMatrix(cam));
					}
				}
			}
		});
	}
	test("each from both ends, none of them ever still", () => {
		for (const on of ["rich", "narrow"] as const) {
			const at = (pick: number, u: number) =>
				arenaTake(undefined, pick, u, on, false).rig.at!;
			assert.closeTo(at(0.01, 0).x + at(0.99, 0).x - 94, 0, 94);
			for (const pick of [0.01, 0.3, 0.6, 0.99]) {
				const a = at(pick, 0);
				const b = at(pick, 1);
				assert.isAbove(Math.hypot(a.x - b.x, a.y - b.y, a.z - b.z), 2);
			}
		}
	});
});

test("a camera with one way through every building goes clear of what stands in it", () => {
	const by = (file: string) => {
		const bowl = bowls.find(([f]: [string, Bowl]) => f === file)![1];
		return clearWay(
			bowl,
			{ x: 126, y: -24, z: 51 },
			{ x: 122, y: -14, z: 44 },
			{ x: 47, y: 27, z: 3 },
			155,
		);
	};
	// Nothing there in most of them: as it is. Down from Hinkle Fieldhouse's
	// low ceiling and past its arch.
	for (const file of ["bowl-garden.bin", "bowl-smith.bin"]) {
		assert.deepEqual(by(file), { y: 0, z: 0 }, file);
	}
	assert.isBelow(by("bowl-hinkle.bin").z, 0);
});
