// THE CARD PUT TO THE TEST, a tap on the frame rate meter away (see
// meter.ts): the picture drawn a few seconds each way - all of it, the men
// each a coarser body than he would be (see men.ts lodFor), then with the
// frames not waited for: as they come, with the page kept busy a few ms in
// each frame, and just after each - and the card's time on a whole frame
// (the middle one of each way; not waited for, the page's own) and frames a
// second told. What costs the card what, on the device in hand; and whether
// the page's work after a frame is done alongside the card's on it. (The
// other ways - a quarter of its pixels, no men, without the men's shadows,
// their reflections, their edges, with plain paint on them, each man's
// whole body, the page drawing the baskets as it did - there for when they
// are wanted again.)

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
	| "coarse";
// (`free`: the frames not waited for. `busy`: the page kept busy BUSY_MS
// in each frame, or just after it.)
type BenchStep = {
	name: string;
	cut?: BenchCut;
	free?: true;
	busy?: "in" | "after";
};
export const BENCH_STEPS: readonly BenchStep[] = [
	{ name: "all" },
	{ name: "coarser men", cut: "coarse" },
	{ name: "unwaited", free: true },
	{ name: "+5 ms in it", free: true, busy: "in" },
	{ name: "+5 ms after", free: true, busy: "after" },
	{ name: "all", cut: undefined },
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
};
// For the meter: what it is doing, or what it came to.
export const benchText = (): string =>
	bench.step >= 0
		? `TEST ${bench.step + 1}/${BENCH_STEPS.length}: ${BENCH_STEPS[bench.step]!.name}`
		: bench.result
			? `test (card ms/fps): ${bench.result}`
			: "";
