import { describe, expect, test } from "vitest";
import { drawBall, drawHoop } from "../arena.ts";
import { makeCamera, MAIN_RIG, project } from "../camera.ts";
import { type Frame, overlays } from "../scene.ts";
import { STANCHION } from "../stanchionModel.ts";
import { Pen, penPut } from "./pen.ts";

// Today's drawing of a basket, onto the pen: all of it something the pen
// can take (nothing asked of it that is not there), the ball going through
// in its turn - and its shapes what the page would fill and stroke.

const cam = makeCamera({ x: 20, width: 46, y: 24 }, 1200, 675, MAIN_RIG);
const ctxOf = (pen: Pen) => pen as unknown as CanvasRenderingContext2D;

describe("the pen", () => {
	test("takes all of a basket, the ball through it in its turn", () => {
		for (const side of [0, 1] as const) {
			for (const fx of [
				{ swish: 0, clank: 0, dunk: 0, t: 0 },
				{ swish: 1, clank: 0.5, dunk: 0.8, big: true, out: true, t: 400 },
			]) {
				const pen = new Pen();
				pen.begin(0.5, [0, 0, 1200, 675]);
				drawHoop(
					ctxOf(pen),
					cam,
					side,
					"#c8102e",
					"14",
					{ ...fx, ball: { x: 5.25, y: 25, z: 9.6 } },
					() => drawBall(ctxOf(pen), cam, { x: 5.25, y: 25, z: 9.6 }, 0.3),
					undefined,
					"5:57",
				);
				const kinds = pen.ops.map((o) => o.kind);
				expect(kinds.filter((k) => k === "ball")).toHaveLength(1);
				// (The ball after the back of the rim and the net, before the
				// front of them.)
				const at = kinds.indexOf("ball");
				expect(at).toBeGreaterThan(0);
				expect(at).toBeLessThan(kinds.length - 1);
				expect(pen.n).toBeGreaterThan(500);
				expect(pen.n % 3).toBe(0);
				for (let i = 0; i < pen.n * 8; i++) {
					expect(Number.isFinite(pen.data[i])).toBe(true);
				}
			}
		}
	});

	test("a filled square: two triangles over it", () => {
		const pen = new Pen();
		pen.begin(0.5, [0, 0, 100, 100]);
		const g = ctxOf(pen);
		g.fillStyle = "rgba(255, 0, 0, 0.5)";
		g.beginPath();
		g.moveTo(10, 10);
		g.lineTo(30, 10);
		g.lineTo(30, 30);
		g.lineTo(10, 30);
		g.closePath();
		g.fill();
		expect(pen.n).toBe(6);
		let area = 0;
		for (let t = 0; t < 2; t++) {
			const p = [0, 1, 2].map((k) => [
				pen.data[(t * 3 + k) * 8]!,
				pen.data[(t * 3 + k) * 8 + 1]!,
			]);
			area +=
				Math.abs(
					(p[1]![0]! - p[0]![0]!) * (p[2]![1]! - p[0]![1]!) -
						(p[2]![0]! - p[0]![0]!) * (p[1]![1]! - p[0]![1]!),
				) / 2;
		}
		expect(area).toBeCloseTo(400);
		// (Red, half as strong - as the card lays it over what is under it.)
		expect([...pen.data.subarray(2, 6)]).toEqual([0.5, 0, 0, 0.5]);
		// (A face's own color round it, a pixel wide: none on the card.)
		g.strokeStyle = "rgba(255, 0, 0, 0.5)";
		g.lineWidth = 1;
		g.stroke();
		expect(pen.n).toBe(6);
	});

	test("a line not quite solid goes over each pixel once", () => {
		const pen = new Pen();
		pen.begin(0.5, [0, 0, 100, 100]);
		const g = ctxOf(pen);
		g.strokeStyle = "rgba(255, 52, 36, 0.35)";
		g.lineWidth = 4;
		g.lineJoin = "round";
		g.beginPath();
		g.moveTo(10, 10);
		g.lineTo(50, 10);
		g.lineTo(50, 50);
		g.stroke();
		expect(pen.ops).toHaveLength(1);
		const op = pen.ops[0]!;
		expect(op.kind === "tris" && op.once).toBe(true);
	});

	test("the stanchion's faces each go round once, flat", () => {
		for (const part of STANCHION.parts) {
			for (const f of part.faces) {
				const pts = f.map((i) => part.pts[i]!);
				// (Its turn at each corner, about its normal: all one way.)
				let nx = 0;
				let ny = 0;
				let nz = 0;
				for (let i = 0; i < pts.length; i++) {
					const a = pts[i]!;
					const b = pts[(i + 1) % pts.length]!;
					nx += (a[1]! - b[1]!) * (a[2]! + b[2]!);
					ny += (a[2]! - b[2]!) * (a[0]! + b[0]!);
					nz += (a[0]! - b[0]!) * (a[1]! + b[1]!);
				}
				for (let i = 0; i < pts.length; i++) {
					const a = pts[i]!;
					const b = pts[(i + 1) % pts.length]!;
					const c = pts[(i + 2) % pts.length]!;
					const u = [0, 1, 2].map((k) => b[k]! - a[k]!);
					const v = [0, 1, 2].map((k) => c[k]! - b[k]!);
					const x = [
						u[1]! * v[2]! - u[2]! * v[1]!,
						u[2]! * v[0]! - u[0]! * v[2]!,
						u[0]! * v[1]! - u[1]! * v[0]!,
					];
					expect(x[0]! * nx + x[1]! * ny + x[2]! * nz).toBeGreaterThan(-1e-9);
				}
			}
		}
	});

	test("the ball where the page has it", () => {
		const pen = new Pen();
		pen.begin(0.5, [0, 0, 1200, 675]);
		const b = { x: 30, y: 20, z: 4 };
		drawBall(ctxOf(pen), cam, b, 0.2, false, 0, undefined, 0.5);
		const op = pen.ops[0]!;
		expect(op.kind).toBe("ball");
		const p = project(cam, b);
		if (op.kind === "ball") {
			expect(op.x).toBeCloseTo(p.x);
			expect(op.y).toBeCloseTo(p.y);
			expect(op.squash[0]).toBeGreaterThan(1);
			expect(op.squash[1]).toBeLessThan(1);
		}
	});

	test("the confetti drawn by the card, none of it on the page's sheet", () => {
		const t = 9000;
		const f = {
			cam,
			tl: { fx: [{ kind: "confetti", t: 0, team: 1 }], ball: [] },
			arena: {},
			moment: { t, players: [], ball: { x: 0, y: 0, z: 0 } },
		} as unknown as Frame;
		const items = overlays(f, 0 as never);
		expect(items).toHaveLength(1);
		const pen = new Pen();
		expect(penPut(pen, cam, items)).toEqual([]);
		// (Pieces in the air by now: each two triangles.)
		expect(pen.n).toBeGreaterThan(60);
		expect(pen.n % 6).toBe(0);
	});
});
