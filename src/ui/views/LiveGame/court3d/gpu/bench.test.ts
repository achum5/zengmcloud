import { describe, expect, test, vi } from "vitest";

const lines: string[] = [];
vi.mock("../runLog.ts", () => ({
	logLine: (text: string) => {
		lines.push(text);
	},
}));

// (Files share their modules: bench.ts as another left it says its lines to
// the log it was loaded with.)
vi.resetModules();
const { BENCH_STEPS, bench, benchStart, benchTick } =
	await import("./bench.ts");
const { HAIR3D } = await import("../hair3d.ts");

describe("the Test", () => {
	test("each way left out against as it is either side: what it saved", () => {
		// (The card slower as the test goes on, as a phone's may: as it is
		// 10 ms at first, 12 at the end; each way left out 3 ms less than
		// as it is round it.)
		const last = BENCH_STEPS.length - 1;
		benchStart(0);
		let n = 0;
		for (let t = 0; bench.step >= 0; t += 1000 / 60) {
			const step = bench.step;
			const drift = 10 + (2 * step) / last;
			const cut = BENCH_STEPS[step]!.cut !== undefined;
			n += 1;
			benchTick(t, 1, "play", n % 6 === 0 ? drift - (cut ? 3 : 0) : undefined);
		}
		const said = lines.find((l) => l.startsWith("test ("));
		expect(said).toBeDefined();
		expect(said).toContain("as is 1.0/60/10.0 (play)");
		expect(said).toContain(`${BENCH_STEPS[1]!.name} 1.0/60/`);
		expect(said!.match(/saved 3\.0/g)).toHaveLength(
			BENCH_STEPS.filter((s) => s.cut !== undefined).length,
		);
	});

	test("hair left out a while only when it is on as the test starts", () => {
		const hair = () => BENCH_STEPS.some((s) => s.cut === "hair");
		HAIR3D.on = false;
		benchStart(0);
		expect(hair()).toBe(false);
		HAIR3D.on = true;
		benchStart(0);
		expect(hair()).toBe(true);
		expect(BENCH_STEPS.at(-1)!.cut).toBeUndefined();
		HAIR3D.on = false;
		bench.step = -1;
	});
});
