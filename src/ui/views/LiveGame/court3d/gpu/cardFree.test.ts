import { describe, expect, it } from "vitest";
import { freeCard, keepTrackOf, keptOn } from "./cardFree.ts";
import { glCounted } from "./glCount.ts";

// A card that only keeps count: what was made, what was deleted, in order.
type Thing = { kind: string; n: number };
const make = (c: FakeCard, kind: string): Thing | null =>
	c.lost ? null : { kind, n: ++c.n };
const del = (c: FakeCard, o: Thing | null) => {
	if (!c.lost && o) {
		c.deleted.push(`${o.kind}${o.n}`);
	}
};
class FakeCard {
	canvas = { width: 904, height: 679 };
	lost = false;
	deleted: string[] = [];
	n = 0;
	createTexture() {
		return make(this, "tex");
	}
	deleteTexture(o: Thing | null) {
		del(this, o);
	}
	createBuffer() {
		return make(this, "buf");
	}
	deleteBuffer(o: Thing | null) {
		del(this, o);
	}
	createFramebuffer() {
		return make(this, "fb");
	}
	deleteFramebuffer(o: Thing | null) {
		del(this, o);
	}
	createProgram() {
		return make(this, "prog");
	}
	deleteProgram(o: Thing | null) {
		del(this, o);
	}
	isContextLost() {
		return this.lost;
	}
	flush() {}
	getExtension(name: string) {
		return name === "WEBGL_lose_context"
			? {
					loseContext: () => {
						this.lost = true;
					},
				}
			: null;
	}
}
const asGl = (c: FakeCard) => c as unknown as WebGL2RenderingContext;

describe("freeCard", () => {
	it("deletes all the card was given and not yet deleted, framebuffers first, then loses it", () => {
		const card = new FakeCard();
		const gl = asGl(card);
		keepTrackOf(gl);
		const t1 = gl.createTexture();
		gl.createTexture();
		gl.createBuffer();
		gl.createProgram();
		gl.createFramebuffer();
		gl.deleteTexture(t1);
		expect(keptOn(gl)).toBe(4);
		expect(freeCard(gl)).toBe(4);
		expect(card.deleted[0]).toBe("tex1");
		expect(card.deleted[1]).toBe("fb5");
		expect([...card.deleted].sort()).toEqual(
			["buf3", "fb5", "prog4", "tex1", "tex2"].sort(),
		);
		expect(card.canvas).toEqual({ width: 1, height: 1 });
		expect(card.lost).toBe(true);
		expect(keptOn(gl)).toBe(0);
	});

	it("still keeps track under the meter's count (glCount wraps it after)", () => {
		const card = new FakeCard();
		const gl = asGl(card);
		keepTrackOf(gl);
		const n = glCounted(gl);
		gl.createTexture();
		gl.createBuffer();
		expect(n.calls).toBe(2);
		expect(keptOn(gl)).toBe(2);
		expect(freeCard(gl)).toBe(2);
		expect(card.deleted.sort()).toEqual(["buf2", "tex1"]);
	});

	it("a card already lost: nothing deleted, nothing thrown", () => {
		const card = new FakeCard();
		const gl = asGl(card);
		keepTrackOf(gl);
		gl.createTexture();
		card.lost = true;
		expect(freeCard(gl)).toBe(0);
		expect(card.canvas.width).toBe(904);
	});
});
