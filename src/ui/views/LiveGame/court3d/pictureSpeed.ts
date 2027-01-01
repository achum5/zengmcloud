import type { CourtTimeline } from "./director.ts";
import { lastFirst } from "./lastOf.ts";
import { sameExp, sameLog } from "./sameMath.ts";

// HOW FAST THE PICTURE RUNS through a game: asked where a game is staged and
// drawn, by its clock, and by the pages that only say how long it is - of a file
// of its own, those had the men's whole movement loaded with it (evaluate.ts:
// 7 MB of a phone, on every page of the game).

// Through a fast stretch the picture runs this many times over - its speed
// never changing quicker than the eye follows: by at most QUICKEN (the rate
// its log changes, a ms of the time the viewer sees), the same few percent
// quicker or slower every moment, never a lurch.
export const FAST = 18;
// Up to speed, it gets going at that rate straight from real speed, so it
// never lurches away from what just happened: in step with the timeline a
// steady climb, up to speed this long (ms) in - about half a second of the
// viewer's time.
const FAST_IN = 2800;
const QUICKEN = (FAST - 1) / FAST_IN;
// Back down into what comes next, it is braked over the viewer's time, eased
// on and eased off (smoothstep in the log of its speed) - no quicker at its
// most than it got up to speed: about 0.7 s of the viewer's time, so the
// play it slows into comes up out of the blur and is at real speed a beat
// before it starts (Alex's pick, 2026-12-08: it was 0.18 s, the picture
// jolting from 18x to 1x). Worked out in the viewer's time once (see
// BRAKE), the speed then read by how far a moment is from the end.
const BRAKE_MS = (1.5 * sameLog(FAST)) / QUICKEN;
// The brake, laid out: the picture's speed every BRAKE_STEP ms of the
// timeline back from the end of a fast stretch, out to where it is up at
// full speed - each of BRAKE_BITS steps of the viewer's time covering as
// much of the timeline as the picture runs through in it. (Worked out with
// nothing but adding, multiplying and sameMath's sums, the same to the bit
// on every device: staging reads it too - see Director.flashes.)
const BRAKE_STEP = 5;
const BRAKE_BITS = 2000;
const BRAKE: Float64Array = (() => {
	const lnFast = sameLog(FAST);
	const dv = BRAKE_MS / BRAKE_BITS;
	const far = new Float64Array(BRAKE_BITS + 1);
	const speed = new Float64Array(BRAKE_BITS + 1);
	speed[0] = 1;
	for (let j = 1; j <= BRAKE_BITS; j++) {
		const u = j / BRAKE_BITS;
		speed[j] = sameExp(lnFast * u * u * (3 - 2 * u));
		far[j] = far[j - 1]! + ((speed[j - 1]! + speed[j]!) / 2) * dv;
	}
	const out = new Float64Array(Math.ceil(far[BRAKE_BITS]! / BRAKE_STEP) + 1);
	let j = 0;
	for (let k = 0; k < out.length; k++) {
		const d = k * BRAKE_STEP;
		while (j < BRAKE_BITS && far[j + 1]! < d) {
			j++;
		}
		out[k] =
			j < BRAKE_BITS
				? speed[j]! +
					((speed[j + 1]! - speed[j]!) * (d - far[j]!)) /
						(far[j + 1]! - far[j]!)
				: FAST;
	}
	return out;
})();
// The picture's speed this long (ms of the timeline) before the end of a
// fast stretch, braking into it.
const brakeAt = (d: number): number => {
	const x = d / BRAKE_STEP;
	const k = Math.floor(x);
	if (k >= BRAKE.length - 1) {
		return FAST;
	}
	return BRAKE[k]! + (BRAKE[k + 1]! - BRAKE[k]!) * (x - k);
};
// How fast the picture is going this long (ms of the timeline) into a fast
// stretch, getting up to speed - and how long before the end of one it is
// back down under `speed`, braking.
export const speedInto = (ms: number): number =>
	Math.min(FAST, 1 + QUICKEN * ms);
export const brakeFrom = (speed: number): number => {
	let k = 0;
	while (k < BRAKE.length - 1 && BRAKE[k + 1]! < speed) {
		k++;
	}
	if (k >= BRAKE.length - 1) {
		return k * BRAKE_STEP;
	}
	return (k + (speed - BRAKE[k]!) / (BRAKE[k + 1]! - BRAKE[k]!)) * BRAKE_STEP;
};
// Whether this device watches whole possessions (see pacing.ts): only the
// dead ball run through fast, the ball brought up and the set got going
// played at real speed. Set by the page; never where a game is staged, so
// every device stages the same game.
let whole = false;
export const showWhole = (on: boolean) => {
	whole = on;
};
export const showsWhole = (tl: CourtTimeline): boolean => whole && !!tl.calm;
// The stretches the picture runs through fast, as this device shows them.
export const shownFast = (tl: CourtTimeline): [number, number][] =>
	whole && tl.calm ? tl.calm : tl.fast;
export const fastAt = (tl: CourtTimeline, t: number): number =>
	fastAtIn(shownFast(tl), t);
// The same, in a list of stretches of its own (where a game is staged: the
// picture as it is shown by default). A stretch too short to get all the
// way up to speed and down again is run through as fast as it can be, the
// way up and the way down the same as ever: never got up or down any
// quicker for it.
export const fastAtIn = (list: [number, number][], t: number): number => {
	const i = lastFirst(list, t);
	const f = i >= 0 ? list[i] : undefined;
	if (!f || t >= f[1]) {
		return 1;
	}
	return Math.min(speedInto(t - f[0]), brakeAt(f[1] - t));
};
