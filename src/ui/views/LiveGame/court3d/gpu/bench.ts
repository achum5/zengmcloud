// THE CARD PUT TO THE TEST, a tap on the Test button under the frame rate
// away (see Court3D.tsx): the picture drawn a few seconds each way, the frames not
// waited for - the page's work on each in the frame itself, worked out
// ahead just after the frame before (see Court3D.tsx); and so, every man
// made ready every frame (none of them every few - see scene.ts readied),
// none of them made ready again at all, without the page's sheet and what
// is drawn over it - and the page's time in each frame (the middle one of
// each way) and frames a second told. What holds the frames back, on the
// device in hand. (The other ways - each frame waited for, ahead in the
// frame itself once what the card is to draw is sent on its way, without
// the men, at a quarter of the pixels, the men each a coarser body, the
// page kept busy a few ms in each frame or just after it, without the
// men's shadows, their reflections, their edges, with plain paint on them,
// each man's whole body, the page drawing the baskets as it did - there for
// when they are wanted again.)

import { logLine } from "../runLog.ts";

// What is left out (or cut down) of the picture, each way.
export type BenchCut =
	| "pixels"
	| "casts"
	| "shine"
	| "edges"
	| "plain"
	| "full"
	| "men"
	| "sheet"
	| "oldSheet"
	| "coarse"
	| "every"
	| "held";
// (`free`: the frames not waited for. `ahead`: the page's work on each
// worked out ahead - `flush`: in the frame itself, once what the card is
// to draw of it is sent on its way. `busy`: the page kept busy BUSY_MS in
// each frame, or just after it.)
type BenchStep = {
	name: string;
	cut?: BenchCut;
	free?: true;
	ahead?: true;
	flush?: true;
	busy?: "in" | "after";
};
export const BENCH_STEPS: readonly BenchStep[] = [
	{ name: "unwaited", free: true },
	{ name: "ahead", free: true, ahead: true },
	{ name: "ahead, all men each frame", free: true, ahead: true, cut: "every" },
	{ name: "ahead, men held", free: true, ahead: true, cut: "held" },
	{ name: "ahead, no sheet", free: true, ahead: true, cut: "sheet" },
	{ name: "ahead", free: true, ahead: true },
];
// (Each way so long, ms, the first of it let go by.)
const STEP_MS = 3000;
const SETTLE_MS = 600;

type Bench = {
	// The way it is drawn now (-1: not testing).
	step: number;
	from: number;
	// Each way's: the card's time on each frame, and when each was.
	ms: number[][];
	at: number[][];
	// What it came to.
	result: string;
};
export const bench: Bench = { step: -1, from: 0, ms: [], at: [], result: "" };

export const benchStart = (now: number) => {
	bench.step = 0;
	bench.from = now;
	bench.ms = BENCH_STEPS.map(() => []);
	bench.at = BENCH_STEPS.map(() => []);
	bench.result = "";
};
export const benchOn = (): boolean => bench.step >= 0;
export const benchStep = (): BenchStep | undefined =>
	bench.step >= 0 ? BENCH_STEPS[bench.step] : undefined;
export const BUSY_MS = 5;
// Nothing but work for the page, so long.
export const busyFor = (ms: number) => {
	const t0 = performance.now();
	while (performance.now() - t0 < ms) {
		// (Waiting.)
	}
};

const middle = (xs: readonly number[]) => {
	const s = [...xs].sort((a, b) => a - b);
	return s.length === 0 ? 0 : s[Math.floor(s.length / 2)]!;
};
// A frame drawn the way it is now, the card `ms` over all of it.
export const benchTick = (now: number, ms: number) => {
	if (bench.step < 0) {
		return;
	}
	if (now - bench.from > SETTLE_MS) {
		bench.ms[bench.step]!.push(ms);
		bench.at[bench.step]!.push(now);
	}
	if (now - bench.from < STEP_MS) {
		return;
	}
	bench.step += 1;
	bench.from = now;
	if (bench.step < BENCH_STEPS.length) {
		return;
	}
	bench.step = -1;
	bench.result = BENCH_STEPS.map((s, i) => {
		const at = bench.at[i]!;
		const fps =
			at.length > 1 ? (at.length - 1) / ((at.at(-1)! - at[0]!) / 1000) : 0;
		return `${s.name} ${middle(bench.ms[i]!).toFixed(1)}/${Math.round(fps)}`;
	}).join(" · ");
	logLine(`test (card ms/fps): ${bench.result}`);
};
// For the meter: what it is doing, or what it came to.
export const benchText = (): string =>
	bench.step >= 0
		? `TEST ${bench.step + 1}/${BENCH_STEPS.length}: ${BENCH_STEPS[bench.step]!.name}`
		: bench.result
			? `test (card ms/fps): ${bench.result}`
			: "";
