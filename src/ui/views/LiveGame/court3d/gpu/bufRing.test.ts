import { describe, expect, it } from "vitest";
import { BufRing } from "./bufRing.ts";

// A card that only notes the buffers made and deleted.
const card = () => {
	const made: object[] = [];
	const deleted: object[] = [];
	const gl = {
		createBuffer: () => {
			const b = {};
			made.push(b);
			return b;
		},
		deleteBuffer: (b: object) => {
			deleted.push(b);
		},
		bindBuffer: () => {},
		bufferData: () => {},
	};
	return { gl: gl as unknown as WebGL2RenderingContext, made, deleted };
};

describe("buffers taken in turn", () => {
	it("lets go of what was made, however few turns there were", () => {
		for (let turns = 0; turns <= 7; turns++) {
			const { gl, made, deleted } = card();
			const ring = new BufRing(3);
			for (let i = 0; i < turns; i++) {
				ring.next(gl, 0, 64);
			}
			expect(made.length).toBe(Math.min(turns, 3));
			ring.drop(gl);
			expect(deleted).toEqual(made);
		}
	});

	it("takes them in turn, and makes one again only for more room", () => {
		const { gl, made, deleted } = card();
		const ring = new BufRing(3);
		const first = [1, 2, 3].map(() => ring.next(gl, 0, 64));
		expect(new Set(first).size).toBe(3);
		expect([1, 2, 3].map(() => ring.next(gl, 0, 32))).toEqual(first);
		const bigger = ring.next(gl, 0, 128);
		expect(bigger).toBe(made[3]);
		expect(deleted).toEqual([first[0]]);
	});
});
