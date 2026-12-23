// THE CARD PUT TO THE TEST, a tap on the Test button under the frame rate
// away (see Court3D.tsx): the picture drawn a few seconds each way, the
// frames not waited for and the page's work on each worked out ahead, as
// in a game - as it is, then a part of what the card draws left out or
// drawn more simply, as it is again, the next part, as it is again... (the
// stands left out, the men, their bodies, their bodies a size coarser) -
// and the page's time in each frame (the middle one of each way), frames
// a second, the card's own time on a frame (of those it was waited for,
// every few frames, the mean - the
// longest and shortest tenth left out: a phone's clock tells it to the ms
// alone, the mean of many finer than that; at sixty frames a second, how
// much of a frame it leaves to spare), what a way saved of it (against the
// mean of the two as it is either side: a phone's card is quicker or
// slower from one minute to the next on the same picture, 9.5 to 12.5 ms
// in Alex's 22:00 test, 2026-12-01) and the shot it was mostly on told.
// Whatever is left out and brings the frames back up is what holds them
// back, on the device in hand, on that shot - or, paused, on one moment
// drawn over and over at the full rate, the same for each way (see
// Court3D's still). (The other ways - each frame waited for, ahead in the
// frame itself once what the card is to draw is sent on its way, the page
// kept busy a few ms in each frame or just after it, each man's whole
// body, every man made ready every frame or none again at all, without the
// page's sheet or with it drawn as it was, the baskets, table and seats,
// the men's heads, a body coarser, the men painted plain, three pixels in
// four, the men's own shade, their shadows, their hands, their bodies with
// one man's pictures or one man's paint for all or drawn twice over, the
// stands, the numbers not sent - there for when they are wanted again. In
// Alex's tests, 2026-12-01, against 9 ms or so as it is: no men saved 4.3,
// no bodies 1.6, their own shade 0.1 to 1.2,
// three pixels in four 0.8, the numbers not sent 1.2 to 1.4, reflections,
// shadows, hands 1 at most, painted plain 0.1, the stands none - and their
// own shade worked out at half precision nothing. On 2026-12-02, against
// 14.5: no bodies 5.5, no men 6.1, reflections 1.0, the bigger stands 0.4,
// the numbers not sent 0.4 now only the hands in use are sent. And against
// 17.4: the bodies a size coarser 4.5, left out 7.9, drawn twice over 7.8
// more - with one man's pictures for all, or one man's paint, nothing
// either: what costs is how many faces they have (see men.ts LOD_TALL).
// With fewer of them, against 15.8 to 17.5: a size coarser 3.3, the
// bodies 7.7, the men 7.7, reflections 0.2 - and in play the card 8 to 12
// ms a frame, 58 to 59 frames a second. Half an hour later, the phone
// cooler, the same: as it is 8.7 to 9.6 ms (13.4 at the end), no men 3.5,
// no bodies 1, a size coarser nothing. Not the phone's own speed, the 9
// ms or 15 to 17 on the one paused picture (02:08: as it is 15.7, the
// stands 3.1, no men 6.4, then as it is 9.3 to the end): the rest of the
// picture the same either way - without the bodies 7.5 to 8.8 ms - and
// the bodies alone 1 to 3 ms or 7 to 8, the slow way from soon after a
// pause, as it is again fast the first time after no men, every test, and
// not after no bodies. Something of the men's own that a few seconds
// without them puts right. On 2026-12-04, against 7 to 8.3 at 0.21 MP: no
// men 5.2, the numbers held, no reflections or shadows, no hands, the
// painted fans 0.5 at most.)

import { HAIR3D } from "../hair3d.ts";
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
	| "held"
	| "bowl"
	| "props"
	| "shade"
	| "hands"
	| "heads"
	| "bodies"
	| "rows"
	| "pictures"
	| "twice"
	| "hair"
	| "under"
	| "fans"
	| "board"
	| "asMade"
	| "oldWork";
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
const AS_IS: BenchStep = { name: "as is", free: true, ahead: true };
// (Their reflections and shadows, their heads, then the men for the scale
// of it. On 2026-12-04 every test from a game begun the card's slow way -
// 13 to 17 ms a frame from a minute or so into it, the same faces - was
// its fast way, 9 ms, from the first as it is after no men on, and never
// after no bodies, no heads, no reflections or shadows, nor with the men's
// numbers sent into three copies in turn: see cardSpeed.ts. The
// scoreboard painted again (0 to 0.7 ms), the men's old programs (0.3),
// the stands (0 to 1.1), the baskets, table and seats (0 to 2), the
// bodies' faces in the order they were made (2 more: see faceOrder.ts):
// none here now. All that is round the court and the stands back since
// 2026-12-23: the people in the front rows are solid now, half the faces of
// a phone's frame.)
const STEPS: readonly BenchStep[] = [
	AS_IS,
	{ name: "no reflections or shadows", free: true, ahead: true, cut: "under" },
	AS_IS,
	{ name: "no heads", free: true, ahead: true, cut: "heads" },
	AS_IS,
	{ name: "no men", free: true, ahead: true, cut: "men" },
	AS_IS,
	{ name: "nothing round the court", free: true, ahead: true, cut: "props" },
	AS_IS,
	{ name: "no stands", free: true, ahead: true, cut: "bowl" },
	AS_IS,
];
// (Their hair too, when it is on as the test starts - the 3D Heads setting
// can turn it on or off at any time: see hair3d.ts.)
const HAIR_STEPS: readonly BenchStep[] = [
	{ name: "no hair", free: true, ahead: true, cut: "hair" },
	AS_IS,
];
const steps: BenchStep[] = [];
const stepsNow = () => {
	steps.splice(0, steps.length, ...STEPS, ...(HAIR3D.on ? HAIR_STEPS : []));
};
stepsNow();
export const BENCH_STEPS: readonly BenchStep[] = steps;
// (Each way so long, ms, the first of it let go by.)
const STEP_MS = 3500;
const SETTLE_MS = 600;
// (What each way's numbers are.)
const TOLD = "page ms/fps/card ms";

type Bench = {
	// The way it is drawn now (-1: not testing).
	step: number;
	from: number;
	// Each way's: the time on each frame, when each was, the card's own
	// time on those it was waited for, and the shots it was on (see
	// Court3D's shotName).
	ms: number[][];
	at: number[][];
	card: number[][];
	shots: Map<string, number>[];
	// What it came to.
	result: string;
};
export const bench: Bench = {
	step: -1,
	from: 0,
	ms: [],
	at: [],
	card: [],
	shots: [],
	result: "",
};

export const benchStart = (now: number) => {
	stepsNow();
	bench.step = 0;
	bench.from = now;
	bench.ms = BENCH_STEPS.map(() => []);
	bench.at = BENCH_STEPS.map(() => []);
	bench.card = BENCH_STEPS.map(() => []);
	bench.shots = BENCH_STEPS.map(() => new Map());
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
// (The longest and shortest tenth left out.)
const trimmedMean = (xs: readonly number[]) => {
	const s = [...xs].sort((a, b) => a - b);
	const cut = Math.floor(s.length / 10);
	const kept = s.slice(cut, s.length - cut);
	return kept.length === 0 ? 0 : kept.reduce((a, b) => a + b, 0) / kept.length;
};
// The shot a way was mostly on.
const mostly = (shots: Map<string, number> | undefined) =>
	[...(shots ?? [])].sort((a, b) => b[1] - a[1])[0]?.[0];
// A frame drawn the way it is now, `ms` over all of it (the page's, the
// frames not waited for; the card's, waited for), on `shot` - and the
// card's own time on it (`cardMs`), if it was waited for.
export const benchTick = (
	now: number,
	ms: number,
	shot?: string,
	cardMs?: number,
) => {
	if (bench.step < 0) {
		return;
	}
	if (now - bench.from > SETTLE_MS) {
		bench.ms[bench.step]!.push(ms);
		bench.at[bench.step]!.push(now);
		if (cardMs !== undefined) {
			bench.card[bench.step]!.push(cardMs);
		}
		if (shot) {
			const shots = bench.shots[bench.step]!;
			shots.set(shot, (shots.get(shot) ?? 0) + 1);
		}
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
		const shot = mostly(bench.shots[i]);
		const card = bench.card[i]!;
		// (What it saved: against as it is either side.)
		const either = [i - 1, i + 1]
			.filter((j) => BENCH_STEPS[j]?.cut === undefined && s.cut)
			.map((j) => bench.card[j]!)
			.filter((c) => c.length > 0)
			.map(trimmedMean);
		const saved =
			card.length > 0 && either.length > 0
				? either.reduce((a, b) => a + b, 0) / either.length - trimmedMean(card)
				: undefined;
		return `${s.name} ${middle(bench.ms[i]!).toFixed(1)}/${Math.round(fps)}${card.length > 0 ? `/${trimmedMean(card).toFixed(1)}` : ""}${saved === undefined ? "" : ` (saved ${saved.toFixed(1)})`}${shot ? ` (${shot})` : ""}`;
	}).join(" · ");
	logLine(`test (${TOLD}): ${bench.result}`);
};
// For the meter: what it is doing, or what it came to.
export const benchText = (): string =>
	bench.step >= 0
		? `TEST ${bench.step + 1}/${BENCH_STEPS.length}: ${BENCH_STEPS[bench.step]!.name}`
		: bench.result
			? `test (${TOLD}): ${bench.result}`
			: "";
