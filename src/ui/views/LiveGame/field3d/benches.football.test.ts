import { describe, expect, test } from "vitest";
import { gearMesh, SEAT_D, SEAT_Z } from "./gridironGear.ts";
import { BENCH_OFF, FIELD_L, FIELD_W, SIDE_ROOM } from "./geometry.ts";
import { BENCHES } from "./sideline.ts";

const mesh = gearMesh(["#aa0000", "#0000aa"]);
const corners = Array.from({ length: mesh.v.length / 10 }, (_, i) => {
	const [x, y, z, nx, ny, nz, r, g, b, a] = mesh.v.slice(i * 10, i * 10 + 10);
	return { x, y, z, nx, ny, nz, r, g, b, a } as Record<string, number>;
});

describe("what stands on the sidelines in 3D", () => {
	test("a seat under every place the men sit, as high as they sit", () => {
		for (const [x0, x1] of BENCHES) {
			for (const y of [
				[-BENCH_OFF - SEAT_D, -BENCH_OFF],
				[FIELD_W + BENCH_OFF, FIELD_W + BENCH_OFF + SEAT_D],
			]) {
				const seat = corners.filter(
					(c) =>
						c.nz === 1 &&
						c.a === 1 &&
						Math.abs(c.z! - SEAT_Z) < 1e-6 &&
						[x0, x1].includes(c.x!) &&
						y.some((v) => Math.abs(v - c.y!) < 1e-6),
				);
				expect(seat.length).toBe(4);
			}
		}
	});

	test("all of it between the field and the wall, on the turf", () => {
		for (const { x, y, z } of corners) {
			const off = y! < FIELD_W / 2 ? -y! : y! - FIELD_W;
			expect(off).toBeGreaterThan(20);
			expect(off).toBeLessThan(SIDE_ROOM + 1.7);
			expect(x!).toBeGreaterThan(0);
			expect(x!).toBeLessThan(FIELD_L);
			expect(z!).toBeGreaterThanOrEqual(-0.1);
		}
	});

	test("few enough for a phone, all of them real numbers", () => {
		expect((mesh.solid.length + mesh.clear.length) / 3).toBeLessThan(5000);
		expect(corners.length).toBeLessThan(65536);
		expect(mesh.v.every(Number.isFinite)).toBe(true);
	});
});
