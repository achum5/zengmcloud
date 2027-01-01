import { afterEach, beforeEach, expect, test, vi } from "vitest";
import {
	CALL_NAMES,
	type CardTold,
	LISTS,
	MAKES,
	MATRICES,
} from "./cardWire.ts";
import { handedOf, makeFarCard } from "./farCard.ts";
import { makeNearCard, type NearCard, wordsOn } from "./nearCard.ts";

// A CARD THAT ONLY WRITES DOWN WHAT IT IS TOLD: the same said to it, however it
// came - by the court itself, or through the far card and the near one.
type Said = [string, ...unknown[]];
const plain = (x: unknown): unknown =>
	ArrayBuffer.isView(x)
		? [x.constructor.name, ...(x as unknown as Iterable<number>)]
		: x;
const makeCard = () => {
	const said: Said[] = [];
	const made: Record<string, number> = {};
	const make = (what: string) => ({
		what,
		n: (made[what] = (made[what] ?? 0) + 1),
	});
	const gl: Record<string, unknown> = {
		RGBA: 0x1908,
		UNSIGNED_BYTE: 0x1401,
		LINK_STATUS: 0x8b82,
		INVALID_INDEX: 0xffffffff,
		getSupportedExtensions: () => ["WEBGL_multi_draw"],
		getExtension: (name: string) =>
			name === "WEBGL_multi_draw"
				? {
						multiDrawElementsInstancedWEBGL: (...a: unknown[]) => {
							const k = a[8] as number;
							const of = (i: number) => [
								...(a[i] as Int32Array).subarray(
									a[i + 1] as number,
									(a[i + 1] as number) + k,
								),
							];
							said.push(["multi", a[0], of(1), a[3], of(4), of(6), k]);
						},
					}
				: null,
		getParameter: (what: number) => what & 0xff,
		getProgramParameter: () => true,
		getSyncParameter: () => 0x9119,
		isContextLost: () => false,
		checkFramebufferStatus: () => 0x8cd5,
		FRAMEBUFFER_COMPLETE: 0x8cd5,
		FRAMEBUFFER: 0x8d40,
		READ_FRAMEBUFFER: 0x8ca8,
		DRAW_FRAMEBUFFER: 0x8ca9,
		SCISSOR_TEST: 0x0c11,
		getUniformBlockIndex: () => 3,
		getUniformLocation: (p: unknown, name: string) => ({ p, name }),
	};
	const tells = [
		...CALL_NAMES,
		...LISTS,
		...MATRICES,
		"shaderSource",
		"bindAttribLocation",
		"linkProgram",
		"uniformBlockBinding",
		"bufferData",
		"bufferSubData",
		"texImage2D",
		"texSubImage2D",
		"texImage3D",
		"texSubImage3D",
		"drawBuffers",
		"invalidateFramebuffer",
	];
	for (const name of tells) {
		gl[name] = (...a: unknown[]) => {
			// (A list with where it starts and how many: those alone.)
			const i = a.findIndex((x) => ArrayBuffer.isView(x));
			if (i >= 0 && a.length > i + 1) {
				const list = a[i] as Float32Array;
				const [from, count] = a.slice(name === "bufferData" ? i + 2 : i + 1);
				a = [
					...a.slice(0, i),
					list.subarray(
						(from as number) ?? 0,
						count ? (from as number) + (count as number) : undefined,
					),
					...(name === "bufferData" ? [a[i + 1]] : []),
				];
			}
			said.push([name, ...a.map(plain)]);
		};
	}
	for (const name of MAKES) {
		gl[name] = () => make(name);
	}
	gl.createShader = (kind: number) => make(`shader ${kind}`);
	const canvas = {
		width: 100,
		height: 50,
		getContext: () => gl,
		addEventListener: () => {},
		removeEventListener: () => {},
	};
	return { gl, said, made, canvas: canvas as unknown as HTMLCanvasElement };
};

let near: NearCard;
let there: ReturnType<typeof makeCard>;
let far: ReturnType<typeof makeFarCard>;
let context: any;
const says = vi.fn();
beforeEach(() => {
	there = makeCard();
	near = makeNearCard(there.canvas, false, says)!;
	far = makeFarCard(near.here);
	context = far.canvas.getContext("webgl2");
	there.said.length = 0;
	for (const what of Object.keys(there.made)) {
		there.made[what] = 0;
	}
});
afterEach(() => {
	says.mockReset();
});
// (What came of the frame kept for its turn, and what is bound put back - see
// nearCard.ts: left out of what is told.)
const tell = ({ words, n, big }: CardTold, unseen = false) => {
	near.tell({ words: wordsOn(words), n, big }, unseen);
	if (!unseen) {
		const end = there.said.findLastIndex((s) => s[0] === "blitFramebuffer") - 2;
		there.said.splice(end);
		if (there.said.at(-1)?.[0] === "disable") {
			there.said.pop();
		}
	}
};
const over = (unseen = false) => {
	tell(far.card.take(), unseen);
};

test("what is told the far card is told the near one, word for word", () => {
	const gl = context;
	const direct = makeCard();
	const both = [gl, direct.gl as any];
	for (const c of both) {
		const buf = c.createBuffer();
		const tex = c.createTexture();
		c.bindBuffer(0x8892, buf);
		c.bufferData(0x8892, new Float32Array([1, 2.5, -3]), 0x88e4);
		c.bufferSubData(0x8892, 8, new Float32Array([9, 8, 7, 6]), 1, 2);
		c.bufferSubData(0x8892, 0, new Uint8Array([1, 2, 3, 4, 5]), 0, 5);
		c.activeTexture(0x84c3);
		c.bindTexture(0x0de1, tex);
		c.clearColor(0.25, 0.5, 0.75, 1);
		c.enable(0x0b71);
		c.blendFunc(1, 0x303);
		c.drawElements(4, 6, 0x1405, 12);
	}
	over();
	expect(there.said).toEqual(direct.said);
	expect(there.said.length).toBe(10);
});

test("a picture's rows: only as many of its numbers as it takes", () => {
	const gl = context;
	const rows = Float32Array.from({ length: 4 * 4 * 64 }, (_, i) => i);
	gl.bindTexture(0x0de1, gl.createTexture());
	const before = far.card.take();
	expect(before.n).toBeGreaterThan(0);
	gl.texSubImage2D(0x0de1, 0, 0, 0, 4, 3, 0x1908, 0x1406, rows);
	const { words, n, big } = far.card.take();
	expect(n).toBeLessThan(4 * 4 * 3 + 20);
	tell({ words, n, big });
	const list = there.said.at(-1)!.at(-1) as unknown[];
	expect(list[0]).toBe("Float32Array");
	expect(list.slice(1, 4 * 4 * 3 + 1)).toEqual([...rows.subarray(0, 48)]);
});

test("a long list goes beside the rest, and comes the same", () => {
	const gl = context;
	const long = Float32Array.from({ length: 100_000 }, (_, i) => i / 2);
	gl.bindBuffer(0x8892, gl.createBuffer());
	gl.bufferData(0x8892, long, 0x88e4);
	const f = far.card.take();
	expect(f.big.length).toBe(1);
	expect(f.n).toBeLessThan(100);
	// (Its own by then: the court goes on writing in the one it has.)
	long.fill(0);
	tell(f);
	const list = there.said.at(-1)![2] as unknown[];
	expect(list.length).toBe(100_001);
	expect(list[1001]).toBe(500);
});

test("frame after frame handed over as it is sent, each whole", () => {
	const gl = context;
	const buf = gl.createBuffer();
	gl.bindBuffer(0x8892, buf);
	over();
	for (let k = 0; k < 5; k++) {
		const long = new Float32Array(50_000).fill(k);
		gl.bufferData(0x8892, long, 0x88e4);
		gl.bufferSubData(0x8892, 0, new Float32Array([k, k + 1]), 0, 2);
		const f = far.card.take();
		tell(structuredClone(f, { transfer: handedOf(f) }));
		expect((there.said.at(-2)![2] as unknown[])[100]).toBe(k);
		expect(there.said.at(-1)![3]).toEqual(["Float32Array", k, k + 1]);
	}
});

test("frames of every length, each whole: what they go out in kept, a few of them", () => {
	const gl = context;
	gl.bindBuffer(0x8892, gl.createBuffer());
	over();
	const sent = new Set<ArrayBufferLike>();
	for (let k = 0; k < 60; k++) {
		const numbers = 2000 + ((k * 7919) % 120) * 1000;
		for (let at = 0; at < numbers; at += 2000) {
			gl.bufferSubData(0x8892, at * 4, new Float32Array(2000).fill(k), 0, 2000);
		}
		const f = far.card.take();
		sent.add(f.words);
		there.said.length = 0;
		tell(structuredClone(f));
		const said = there.said.filter((x) => x[0] === "bufferSubData");
		expect(said.length).toBe(Math.ceil(numbers / 2000));
		expect(said.every((x) => (x[3] as unknown[])[2000] === k)).toBe(true);
	}
	const kept = [...sent].filter((words) => words.byteLength > 0);
	expect(kept.length).toBeLessThanOrEqual(4);
});

test("a frame never seen: sent and drawn to keep, nothing on the canvas", () => {
	const gl = context;
	const kept = gl.createFramebuffer();
	gl.bindFramebuffer(0x8d40, kept);
	gl.drawArrays(4, 0, 3);
	gl.bindFramebuffer(0x8d40, null);
	gl.clear(0x4000);
	gl.drawArrays(4, 0, 6);
	over(true);
	const own = there.said[2]![2];
	expect(own).toMatchObject({ what: "createFramebuffer" });
	expect(there.said.map((s) => s[0])).toEqual([
		"bindFramebuffer",
		"drawArrays",
		"bindFramebuffer",
		// (Its work begun now, no picture of it to begin it.)
		"flush",
	]);
});

test("a program: made on the card, known here once it says so", () => {
	const gl = context;
	const p = gl.createProgram();
	const v = gl.createShader(0x8b31);
	const f = gl.createShader(0x8b30);
	gl.shaderSource(
		v,
		`#version 300 es
in vec3 aAt;
uniform float uGone;
uniform vec4 uTone;
layout(std140) uniform Light { vec4 a; float b; };
void main() { gl_Position = vec4(aAt, 1.) * uTone * a * b; }`,
	);
	gl.compileShader(v);
	gl.shaderSource(f, "#version 300 es\nvoid main() {}");
	gl.compileShader(f);
	gl.attachShader(p, v);
	gl.attachShader(p, f);
	gl.linkProgram(p);
	expect(gl.getProgramParameter(p, 0x91b1)).toBe(false);
	over();
	near.ask();
	const [[m]] = says.mock.calls as [[{ made: number[] }]];
	expect(m.made.length).toBe(1);
	far.card.hear(m);
	expect(gl.getProgramParameter(p, 0x91b1)).toBe(true);
	expect(gl.getAttribLocation(p, "aAt")).toBeGreaterThanOrEqual(0);
	const at = gl.getUniformLocation(p, "uTone");
	expect(at).not.toBe(null);
	expect(gl.getUniformLocation(p, "uNone")).toBe(null);
	gl.useProgram(p);
	gl.uniform4f(at, 1, 2, 3, 0.5);
	over();
	const last = there.said.at(-1)!;
	expect(last[0]).toBe("uniform4f");
	expect((last[1] as { name: string }).name).toBe("uTone");
	expect(last.slice(2)).toEqual([1, 2, 3, 0.5]);
});

test("the card lost: known here", () => {
	expect(context.isContextLost()).toBe(false);
	far.card.hear({ lost: true });
	expect(context.isContextLost()).toBe(true);
});

test("a picture of three numbers a pixel: sent as three, each row in whole fours", () => {
	const gl = context;
	gl.bindTexture(0x8c1a, gl.createTexture());
	gl.texStorage3D(0x8c1a, 1, 0x8051, 3, 2, 1);
	gl.texSubImage3D(0x8c1a, 0, 0, 0, 0, 3, 2, 1, 0x1907, 0x1401, {
		data: Uint8ClampedArray.from({ length: 24 }, (_, i) => i),
		width: 3,
		height: 2,
	});
	over();
	const last = there.said.at(-1)!;
	expect(last.slice(0, 11)).toEqual([
		"texSubImage3D",
		0x8c1a,
		0,
		0,
		0,
		0,
		3,
		2,
		1,
		0x1907,
		0x1401,
	]);
	expect((last[11] as unknown[]).slice(1, 25)).toEqual([
		0, 1, 2, 4, 5, 6, 8, 9, 10, 0, 0, 0, 12, 13, 14, 16, 17, 18, 20, 21, 22, 0,
		0, 0,
	]);
});

test("the court's canvas: drawn on a picture kept for its turn, copied on the canvas when that comes", () => {
	const gl = context;
	const small = gl.createFramebuffer();
	gl.enable(0x0c11);
	gl.bindFramebuffer(0x8d40, small);
	gl.drawArrays(4, 0, 3);
	gl.bindFramebuffer(0x8d40, null);
	gl.drawArrays(4, 0, 6);
	near.tell(
		(({ words, n, big }) => ({ words: wordsOn(words), n, big }))(
			far.card.take(),
		),
		false,
	);
	const into = () => {
		const at: unknown[] = [];
		let now: unknown;
		for (const [name, a, b] of there.said) {
			if (name === "bindFramebuffer" && a !== 0x8ca8) {
				now = b;
			} else if (/^(draw|blit)/.test(name)) {
				at.push(now);
			}
		}
		return at;
	};
	const [first, second, third] = into();
	// (Nothing on the canvas itself yet: neither what was drawn on it nor what
	// came of it.)
	expect(first).toMatchObject({ what: "createFramebuffer" });
	expect(second).toMatchObject({ what: "createFramebuffer" });
	expect(third).toMatchObject({ what: "createFramebuffer" });
	expect(new Set([first, second, third]).size).toBe(3);
	there.said.length = 0;
	near.show();
	expect(into()).toEqual([null]);
	// (Whole, whatever part of it the court draws in - and what it had bound,
	// bound again.)
	expect(there.said[0]).toEqual(["disable", 0x0c11]);
	expect(there.said.at(-1)).toEqual(["enable", 0x0c11]);
	expect(there.said.at(-2)).toEqual(["bindFramebuffer", 0x8ca9, second]);
});

test("a picture it is drawn into let go of while it is bound: back on the canvas", () => {
	const gl = context;
	const small = gl.createFramebuffer();
	gl.bindFramebuffer(0x8d40, small);
	gl.deleteFramebuffer(small);
	gl.drawArrays(4, 0, 3);
	over();
	const i = there.said.findIndex((s) => s[0] === "drawArrays");
	expect(there.said[i - 1]![0]).toBe("bindFramebuffer");
	expect(there.said[i - 1]![2]).toMatchObject({ what: "createFramebuffer" });
	expect(there.said[i - 1]![2]).not.toBe(there.said[0]![2]);
});

test("the canvas made another size: with the frame drawn that size, not before", () => {
	const gl = context;
	(far.canvas as { width: number }).width = 640;
	(far.canvas as { height: number }).height = 360;
	gl.viewport(0, 0, 640, 360);
	const [w] = [there.canvas.width];
	over();
	expect(there.canvas.width).toBe(w);
	near.show();
	expect([there.canvas.width, there.canvas.height]).toEqual([640, 360]);
});

test("pictures not all solid: read off one card of the thread's own, none of them left on it", () => {
	vi.useFakeTimers();
	const cards: { on: Set<object>; lost: boolean }[] = [];
	// (Every picture half seen through, its canvas none the wiser of its
	// colors: read off a card, they are as they were made.)
	class Canvas {
		width: number;
		height: number;
		constructor(w: number, h: number) {
			this.width = w;
			this.height = h;
		}
		getContext(kind: string) {
			if (kind === "2d") {
				return {
					drawImage: () => {},
					getImageData: (_x: number, _y: number, w: number, h: number) =>
						new Pixels(w, h),
				};
			}
			const card = { on: new Set<object>(), lost: false };
			cards.push(card);
			const put = () => {
				const o = {};
				card.on.add(o);
				return o;
			};
			const off = (o: object) => card.on.delete(o);
			return {
				canvas: this,
				isContextLost: () => card.lost,
				createTexture: put,
				createFramebuffer: put,
				deleteTexture: off,
				deleteFramebuffer: off,
				pixelStorei: () => {},
				bindTexture: () => {},
				bindFramebuffer: () => {},
				texImage2D: () => {},
				framebufferTexture2D: () => {},
				readPixels: (...a: unknown[]) => {
					(a[6] as Uint8Array).fill(7);
				},
				flush: () => {},
				getExtension: () => ({
					loseContext: () => {
						card.lost = true;
					},
				}),
			};
		}
	}
	class Pixels {
		data: Uint8ClampedArray;
		width: number;
		height: number;
		constructor(w: number, h: number) {
			this.data = new Uint8ClampedArray(w * h * 4);
			this.width = w;
			this.height = h;
		}
	}
	vi.stubGlobal("OffscreenCanvas", Canvas);
	vi.stubGlobal("ImageData", Pixels);
	try {
		const gl = context;
		gl.bindTexture(0x0de1, gl.createTexture());
		const send = () => {
			gl.texImage2D(0x0de1, 0, 0x8058, 0x1908, 0x1401, {
				width: 2,
				height: 2,
			});
			over();
			expect((there.said.at(-1)!.at(-1) as unknown[]).slice(1, 17)).toEqual(
				Array.from({ length: 16 }, () => 7),
			);
		};
		for (let i = 0; i < 20; i++) {
			send();
		}
		expect(cards).toHaveLength(1);
		// (What it reads into, and that is all.)
		expect(cards[0]!.on.size).toBe(1);
		// Let go of once no more come in, and one made again for the next.
		vi.advanceTimersByTime(10_000);
		expect(cards[0]!.on.size).toBe(0);
		expect(cards[0]!.lost).toBe(true);
		send();
		expect(cards).toHaveLength(2);
		vi.advanceTimersByTime(10_000);
	} finally {
		vi.unstubAllGlobals();
		vi.useRealTimers();
	}
});
