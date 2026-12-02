import { beforeEach, describe, expect, test, vi } from "vitest";

const lines: string[] = [];
vi.mock("../runLog.ts", () => ({
	logLine: (text: string) => {
		lines.push(text);
	},
	awayIn: () => false,
	sinceCut: () => undefined,
}));

const { makeMeter, meterHeld, meterTick } = await import("./meter.ts");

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
		expect(gl).toEqual({ calls: 2, draws: 1, faces: 0 });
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
			expect(gl).toEqual({ calls: 0, draws: 0, faces: 0 });
		}
		const said = lines.filter((l) => l.includes("fps"));
		expect(said).toHaveLength(1);
		expect(said[0]).toContain("· 11 calls to the card (2 draws, 1k faces) ·");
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
