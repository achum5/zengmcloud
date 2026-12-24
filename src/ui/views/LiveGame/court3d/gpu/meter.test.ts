import { beforeEach, describe, expect, test, vi } from "vitest";

const lines: string[] = [];
vi.mock("../runLog.ts", () => ({
	logLine: (text: string) => {
		lines.push(text);
	},
	awayIn: () => false,
	sinceCut: () => undefined,
}));

const { makeMeter, meterHeld, meterTick, missedText } =
	await import("./meter.ts");

// Frames every `gap` ms from `from` for `ms`, paused or not: the time after.
const run = (
	m: ReturnType<typeof makeMeter>,
	from: number,
	ms: number,
	gap: number,
	still = false,
) => {
	let t = from;
	for (; t < from + ms; t += gap) {
		meterTick(
			m,
			null,
			t,
			1,
			{ eval: 1 },
			{ gpu: true, fps: 60, w: 100, h: 100, where: "Q1", still },
		);
	}
	return t;
};

describe("the frame rate meter", () => {
	beforeEach(() => {
		lines.length = 0;
	});

	test("paused frames (drawn at 30 on purpose) are left out of the frame rate and told apart", () => {
		const m = makeMeter();
		let t = run(m, 1000, 3000, 1000 / 60);
		t = run(m, t, 5000, 1000 / 30, true);
		t = run(m, t, 4000, 1000 / 60);
		const said = lines.filter((l) => l.includes("fps"));
		expect(said.length).toBeGreaterThan(0);
		for (const l of said) {
			// (Never "30 fps" or late off the paused frames.)
			expect(l).toMatch(/· (59|60|61) fps ·/);
			expect(l).toMatch(/· 0% late ·/);
		}
		expect(said.at(-1)).toMatch(/s: (59|60|61) fps \(play 100%, paused 5 s\)/);
	});

	test("held a while (the page round it busy), no slow frame and no frames lost", () => {
		const m = makeMeter();
		let t = run(m, 1000, 3000, 1000 / 60);
		// (Held 800 ms, not a frame drawn; on again.)
		t += 800;
		meterHeld(m, t);
		t = run(m, t, 3000, 1000 / 60);
		t += 900;
		meterHeld(m, t);
		run(m, t, 4000, 1000 / 60);
		expect(lines.filter((l) => l.includes("slow frame"))).toHaveLength(0);
		for (const l of lines.filter((l) => l.includes("fps"))) {
			expect(l).toMatch(/· 0% late ·/);
		}
		expect(lines.filter((l) => l.includes("fps")).at(-1)).toMatch(
			/s: (59|60|61) fps/,
		);
	});

	test("no line off the first moment played again after a pause", () => {
		const m = makeMeter();
		let t = run(m, 1000, 11_000, 1000 / 60, true);
		expect(lines.filter((l) => l.includes("fps"))).toHaveLength(0);
		t = run(m, t, 600, 1000 / 60);
		expect(lines.filter((l) => l.includes("fps"))).toHaveLength(0);
		run(m, t, 1000, 1000 / 60);
		expect(lines.filter((l) => l.includes("fps"))).toHaveLength(1);
	});
});

describe("late frames", () => {
	beforeEach(() => {
		lines.length = 0;
	});

	// Frames 1/60 s apart for 9.5 s, one of them `slow` ms after the one before
	// (with `parts` on it), under a second before the log's first line.
	// (`before`: on the frame before it.)
	const withLate = (
		slow: number,
		parts: Record<string, number>,
		before: Record<string, number> = { eval: 1 },
	) => {
		const m = makeMeter();
		const gap = 1000 / 60;
		let t = 1000;
		for (let i = 0; t < 10_500; i++) {
			const late = i === 500;
			t += late ? slow - gap : 0;
			const p = late ? parts : i === 499 ? before : { eval: 1 };
			meterTick(m, null, t, 1, p, {
				gpu: true,
				fps: 60,
				w: 100,
				h: 100,
			});
			t += gap;
		}
		return lines.filter((l) => l.includes("fps")).at(-1)!;
	};

	test("one the page kept is told by what kept it", () => {
		expect(withLate(60, { held: 40, ahead: 2, other: 0 })).toMatch(
			/% late \(held 1; 60 ms apart\) ·/,
		);
	});

	test("one the page didn't keep is told as not the page", () => {
		expect(withLate(40, { held: 1, ahead: 1, other: 0 })).toMatch(
			/% late \(not the page 1; 40 ms apart\) ·/,
		);
	});

	test("one the page didn't keep is told with what came just before it, beside the frames on time", () => {
		expect(withLate(40, { held: 1, ahead: 1, other: 0 })).toMatch(
			/ · late, not the page: 1 of \d+ \(after pictures sent 0, on time 0%; after the scoreboard painted 0, on time 0%; after the shot clocks painted 0, on time 0%; after memory cleared 0, on time 0%; page 3\.0 ms, on time 1\.0; 25 ms apart 0\) · /,
		);
		lines.length = 0;
		expect(withLate(27, { held: 1, ahead: 1, other: 0 })).toMatch(
			/late, not the page: 1 of \d+ \(.*; 25 ms apart 1\)/,
		);
	});

	test("pictures sent the card and the scoreboard painted just before one late are counted - not the numbers sent every frame", () => {
		const m = makeMeter();
		const gap = 1000 / 60;
		let t = 1000;
		for (let i = 0; t < 10_500; i++) {
			const late = i === 500;
			t += late ? 40 - gap : 0;
			const gl = {
				calls: 0,
				draws: 0,
				faces: 0,
				// (The men's numbers, every frame: not counted.)
				px: i === 499 ? 1e6 : 13_000,
				mips: 0,
				progs: 0,
				held: { pics: 0, points: 0, by: {} },
			};
			meterTick(m, null, t, 1, late ? { held: 1, ahead: 1, other: 0 } : {}, {
				gpu: true,
				fps: 60,
				w: 100,
				h: 100,
				gl,
				board: i === 499 || i === 200 ? 2 : 0,
			});
			t += gap;
		}
		expect(lines.filter((l) => l.includes("fps")).at(-1)).toMatch(
			/late, not the page: 1 of \d+ \(after pictures sent 1, on time 0%; after the scoreboard painted 1, on time 1%;/,
		);
	});

	test("the frames lost told by what kept them, over the whole time since the log's last line", () => {
		const m = makeMeter();
		const gap = 1000 / 60;
		let t = 1000;
		for (let i = 0; t < 11_500; i++) {
			// (Long before the last couple of seconds: 100 ms worked out ahead,
			// then one the page didn't keep.)
			const long = i === 60;
			const free = i === 90;
			t += long ? 100 - gap : free ? 25 - gap : 0;
			meterTick(
				m,
				null,
				t,
				1,
				{ held: 1, ahead: long ? 95 : 1, other: 0 },
				{ gpu: true, fps: 60, w: 100, h: 100 },
			);
			t += gap;
		}
		expect(lines.filter((l) => l.includes("fps")).at(-1)).toMatch(
			/ · frames lost 6 \(ahead 5, not the page 0\.5\)/,
		);
	});

	test("one after the card was waited for to time it is told as that", () => {
		expect(
			withLate(40, { held: 1, ahead: 1, other: 0 }, { eval: 1, timed: 9 }),
		).toMatch(/% late \(timing the card 1; 40 ms apart\) ·/);
	});
});

describe("calls to the card", () => {
	beforeEach(() => {
		lines.length = 0;
	});

	test("counted a frame (each from 0 again), the mean into the log", async () => {
		const { glCounted } = await import("./glCount.ts");
		class Card {
			drawArrays(_mode?: number, _first?: number, _count?: number) {
				return "drawn";
			}
			drawElementsInstanced(
				_mode: number,
				_count: number,
				_type: number,
				_at: number,
				_n: number,
			) {}
			uniform1f(x: number) {
				return x * 2;
			}
		}
		const card = new Card();
		const gl = glCounted(card as unknown as WebGL2RenderingContext);
		// (Still each one's own doing, and what it gives back.)
		expect(card.uniform1f(2)).toBe(4);
		expect(card.drawArrays()).toBe("drawn");
		expect(gl).toEqual({
			calls: 2,
			draws: 1,
			faces: 0,
			px: 0,
			mips: 0,
			progs: 0,
			held: { pics: 0, points: 0, by: {} },
		});
		const m = makeMeter();
		for (let t = 1000; t < 12_000; t += 1000 / 60) {
			for (let i = 0; i < 9; i++) {
				card.uniform1f(i);
			}
			// (300 points, 100 faces; 600, 200 faces, twice over.)
			card.drawArrays(4, 0, 300);
			card.drawElementsInstanced(4, 600, 0, 0, 2);
			meterTick(
				m,
				null,
				t,
				1,
				{ eval: 1 },
				{ gpu: true, fps: 60, w: 100, h: 100, gl },
			);
			expect(gl).toEqual({
				calls: 0,
				draws: 0,
				faces: 0,
				px: 0,
				mips: 0,
				progs: 0,
				held: { pics: 0, points: 0, by: {} },
			});
		}
		const said = lines.filter((l) => l.includes("fps"));
		expect(said).toHaveLength(1);
		expect(said[0]).toContain(
			"· 11 calls to the card (2 draws, 1k faces) · 0 MB on the card (pictures 0) ·",
		);
	});

	test("what the card keeps: each picture at each size, each list of points, taken off as let go of", async () => {
		const { glCounted, heldIn } = await import("./glCount.ts");
		const MB = 2 ** 20;
		class Card {
			activeTexture(_unit: number) {}
			bindTexture(_target: number, _t: object | null) {}
			texImage2D(..._a: unknown[]) {}
			texStorage2D(..._a: unknown[]) {}
			texStorage3D(..._a: unknown[]) {}
			generateMipmap(_target: number) {}
			deleteTexture(_t: object | null) {}
			bindVertexArray(_v: object | null) {}
			bindBuffer(_target: number, _b: object | null) {}
			bufferData(..._a: unknown[]) {}
			deleteBuffer(_b: object | null) {}
		}
		const card = new Card();
		const gl = glCounted(card as unknown as WebGL2RenderingContext);
		const T2D = 0x0de1;
		// A picture of 1024 x 1024 (RGBA) sent from a canvas, made smaller
		// all the way down: 4 MB and a third again.
		const a = {};
		card.activeTexture(0x84c0 + 3);
		card.bindTexture(T2D, a);
		card.texImage2D(T2D, 0, 0x1908, 0x1908, 0x1401, {
			width: 1024,
			height: 1024,
		});
		card.generateMipmap(T2D);
		expect(gl.held.pics / MB).toBeCloseTo(16 / 3, 3);
		// (Sent in the bowl's part of the frame: the bowl's.)
		expect(gl.held.by.other! / MB).toBeCloseTo(16 / 3, 3);
		heldIn(card as unknown as WebGL2RenderingContext, "bowl");
		expect(gl.held.by.other).toBe(0);
		expect(gl.held.by.bowl! / MB).toBeCloseTo(16 / 3, 3);
		// One of three colors (RGB8) given its size, on another unit: kept
		// as four.
		const b = {};
		card.activeTexture(0x84c0);
		card.bindTexture(T2D, b);
		card.texImage2D(T2D, 0, 0x8051, 512, 512, 0, 0x1907, 0x1401, null);
		expect(gl.held.pics / MB).toBeCloseTo(16 / 3 + 1, 3);
		heldIn(card as unknown as WebGL2RenderingContext, "bodies");
		expect(gl.held.by.bodies! / MB).toBeCloseTo(1, 3);
		// A stack of three 256 x 256, all its sizes: each layer's sizes.
		const c = {};
		card.bindTexture(0x8c1a, c);
		card.texStorage3D(0x8c1a, 9, 0x8058, 256, 256, 3);
		const stack = (3 * 4 * (4 ** 9 - 1)) / 3 / MB;
		expect(gl.held.pics / MB).toBeCloseTo(16 / 3 + 1 + stack, 3);
		// The first let go of; then the stack sent again smaller.
		card.deleteTexture(a);
		expect(gl.held.pics / MB).toBeCloseTo(1 + stack, 3);
		expect(gl.held.by.bowl).toBe(0);
		card.texStorage3D(0x8c1a, 1, 0x8058, 256, 256, 3);
		expect(gl.held.pics / MB).toBeCloseTo(1 + 0.75, 3);
		// Points: one list bound plainly, one as a shape's (its own, with
		// its shape bound).
		const p = {};
		const q = {};
		const shape = {};
		card.bindBuffer(0x8892, p);
		card.bufferData(0x8892, new Float32Array(1000), 0x88e4);
		card.bindVertexArray(shape);
		card.bindBuffer(0x8893, q);
		card.bindVertexArray(null);
		card.bindVertexArray(shape);
		card.bufferData(0x8893, 2000, 0x88e4);
		expect(gl.held.points).toBe(6000);
		card.deleteBuffer(p);
		expect(gl.held.points).toBe(2000);
	});
});

describe("the card's time on a whole frame", () => {
	beforeEach(() => {
		lines.length = 0;
	});

	test("each look since the log's last line, their mean finer than a ms", () => {
		const m = makeMeter();
		for (let t = 1000; t < 12_000; t += 1000 / 60) {
			// (A look every 2 s: 13, 14, 14, 15, 13 ms...)
			const look = Math.floor((t - 1000) / 2000);
			const whole = {
				ms: [13, 14, 14, 15, 13, 14][look] ?? 14,
				px: 4e5,
				at: 1000 + look * 2000,
			};
			meterTick(
				m,
				null,
				t,
				1,
				{ eval: 1 },
				{ gpu: true, fps: 60, w: 100, h: 100, whole },
			);
		}
		const said = lines.filter((l) => l.includes("fps"));
		expect(said).toHaveLength(1);
		expect(said[0]).toContain(
			"frame on the card 13.8 ms (5 looks, 13-15) at 0.40 MP",
		);
	});
});

describe("a frame drawn without the one worked out ahead for it", () => {
	beforeEach(() => {
		lines.length = 0;
	});

	test("what kept the page meanwhile is told with its slow line, held long enough to hear of a clear-up", () => {
		const m = makeMeter();
		const gap = 1000 / 60;
		let t = 1000;
		for (; t < 3000; t += gap) {
			meterTick(m, null, t, 1, { eval: 1 }, { gpu: true, fps: 60, w: 1, h: 1 });
		}
		// (Thrown away: worked out ahead 690 ms, the men most of it.)
		t += 720;
		const said = missedText({
			ahead: 690,
			parts: { eval: 30, men: 640, under: 12, pen: 0.4 },
			fresh: 6,
			held: 2,
			other: 4,
			most: 4,
			heads: 3,
		});
		meterTick(
			m,
			null,
			t,
			7,
			{ eval: 2, ahead: 690, held: 2, other: 4 },
			{ gpu: true, fps: 60, w: 1, h: 1, where: "pregame", gap: said },
		);
		// (Not told at once...)
		expect(lines.filter((l) => l.includes("slow frame"))).toHaveLength(0);
		for (t += gap; t < 4500; t += gap) {
			meterTick(m, null, t, 1, { eval: 1 }, { gpu: true, fps: 60, w: 1, h: 1 });
		}
		// (...but a little after.)
		const slow = lines.filter((l) => l.includes("slow frame"));
		expect(slow).toEqual([
			"slow frame 737 ms · work 7 (ahead 690, other 4, eval 2, held 2) · pregame · worked out ahead and thrown away 690 (men 640, eval 30, under 12, 6 men new to the card) · page busy 6 (4 at once) · 3 heads in",
		]);
	});

	test("never begun, or nothing of the page's", () => {
		expect(
			missedText({
				ahead: 0,
				fresh: 0,
				held: 700,
				other: 0,
				most: 0,
				heads: 0,
			}),
		).toBe("page busy 700 (700 at once)");
		expect(
			missedText({
				ahead: 0.4,
				fresh: 0,
				held: 0.2,
				other: 0,
				most: 0,
				heads: 0,
			}),
		).toBe("the page free (the card, the browser)");
		expect(
			missedText({
				ahead: 120,
				fresh: 1,
				held: 0,
				other: 0,
				most: 0,
				heads: 1,
			}),
		).toBe(
			"worked out ahead and thrown away 120 (1 man new to the card) · 1 head in",
		);
	});
});

describe("what was sent the card once", () => {
	beforeEach(() => {
		lines.length = 0;
	});

	test("a slow frame after pictures sent, made smaller and a program made says so", async () => {
		const { glCounted } = await import("./glCount.ts");
		class Card {
			texImage2D(..._a: unknown[]) {}
			texSubImage3D(..._a: unknown[]) {}
			generateMipmap(_t: number) {}
			linkProgram(_p: unknown) {}
		}
		const card = new Card();
		const gl = glCounted(card as unknown as WebGL2RenderingContext);
		const m = makeMeter();
		const gap = 1000 / 60;
		let t = 1000;
		const tick = () =>
			meterTick(
				m,
				null,
				t,
				1,
				{ eval: 1 },
				{ gpu: true, fps: 60, w: 1, h: 1, gl },
			);
		for (; t < 3000; t += gap) {
			tick();
		}
		// (A 2048 x 1592 picture from what it is sent from; three layers of
		// 2048 x 668 given their size; both made smaller; a program.)
		card.texImage2D(0, 0, 0, 0, 0, { width: 2048, height: 1592 });
		card.texSubImage3D(0, 0, 0, 0, 0, 2048, 668, 3, 0, 0, {});
		card.generateMipmap(0);
		card.generateMipmap(0);
		card.linkProgram({});
		tick();
		t += 700;
		tick();
		for (t += gap; t < 4500; t += gap) {
			tick();
		}
		expect(lines.filter((l) => l.includes("slow frame"))).toEqual([
			"slow frame 700 ms · work 1 (eval 1) · sent the card: the frame before 7.4 MP of pictures, 2 mipmaps made, 1 program made",
		]);
	});
});

describe("the frame before a slow one", () => {
	beforeEach(() => {
		lines.length = 0;
	});

	test("told with it when the page was long on it", () => {
		const m = makeMeter();
		const gap = 1000 / 60;
		let t = 1000;
		for (; t < 3000; t += gap) {
			meterTick(m, null, t, 1, { eval: 1 }, { gpu: true, fps: 60, w: 1, h: 1 });
		}
		meterTick(
			m,
			null,
			t,
			212,
			{ bowl: 190, eval: 2, men: 0.5 },
			{ gpu: true, fps: 60, w: 1, h: 1 },
		);
		t += 400;
		for (; t < 4500; t += gap) {
			meterTick(m, null, t, 1, { eval: 1 }, { gpu: true, fps: 60, w: 1, h: 1 });
		}
		expect(lines.filter((l) => l.includes("slow frame"))).toEqual([
			"slow frame 400 ms · work 1 (eval 1) · the frame before: work 212 (bowl 190, eval 2)",
		]);
	});
});
