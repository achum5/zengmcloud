// THE CARD PUT TO THE TEST, a tap on the frame rate meter away (see
// meter.ts): the picture drawn a few seconds each way - all of it, without
// the page's sheet, the sheet sent each way, sent from a canvas the browser
// keeps on the card, a quarter of its pixels, no men - and each frame
// waited for, the card's time on a whole frame (the middle one of each way)
// and frames a second told. What costs the card what, on the device in
// hand. (The other ways - without the men's shadows, their reflections,
// their edges, with plain paint on them, each man's whole body - there for
// when they are wanted again.)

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
	| "sendCanvas"
	| "sendPixels"
	| "cardSheet";
export const BENCH_STEPS: readonly { name: string; cut?: BenchCut }[] = [
	{ name: "all" },
	{ name: "no sheet", cut: "sheet" },
	{ name: "send canvas", cut: "sendCanvas" },
	{ name: "send pixels", cut: "sendPixels" },
	{ name: "card sheet", cut: "cardSheet" },
	{ name: "1/4 px", cut: "pixels" },
	{ name: "no men", cut: "men" },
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
export const benchOn = () => bench.step >= 0;
export const benchCut = (): BenchCut | undefined =>
	bench.step >= 0 ? BENCH_STEPS[bench.step]?.cut : undefined;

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
