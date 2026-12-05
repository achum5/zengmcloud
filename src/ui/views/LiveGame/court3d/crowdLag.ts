// EACH FAN AT HIS OWN PACE: how many looks back at the crowd the card is
// given, how far apart (game ms), and for how many crowds - the side, either
// end, the visitors' fans (see scene.ts crowdLagAt, bowlGl.ts FAN_POSE).
export const CROWD_LAG_N = 8;
export const CROWD_LAG_MS = 110;
export const CROWD_BLOCKS = 4;

// Each fan's own pace (see bowlGl.ts FAN_POSE, which the courtside's fans
// follow here): a wave of the roar (s), putting off a visitor at the line
// (s), now and then on its feet for a finish (s), claps a second, and how
// high some jump with the roar (ft).
export const FAN_PACE = {
	wave: 0.817,
	distract: 0.18,
	nowAndThen: 3.27,
	clapHz: 2.94,
	jump: 0.3,
} as const;
// Which look back a fan goes by, from how quick he is (0..1): most of them
// within a few tenths of a second, a few slow.
export const fanLagOf = (quick: number): number =>
	Math.min(CROWD_LAG_N - 1, Math.floor(quick ** 1.6 * CROWD_LAG_N));
// How fast he goes, from 0..1.
export const fanPaceOf = (u: number): number => 0.8 + 0.45 * u;
// Whether his arms are out waving just now (`arms` as scene.ts Arms; the
// wall clock in seconds; `when` where in it he starts, `more` how long he
// keeps them out now and then).
export const wavingAt = (
	arms: number,
	nowS: number,
	pace: number,
	when: number,
	more: number,
): boolean => {
	const fract = (x: number) => x - Math.floor(x);
	if (arms === 1 || arms === 3) {
		const per = arms === 1 ? FAN_PACE.wave : FAN_PACE.distract;
		return fract((nowS * pace) / per + when) < 0.5;
	}
	if (arms === 2 || arms === 4) {
		return fract((nowS * pace) / FAN_PACE.nowAndThen + when) < 0.2 + 0.2 * more;
	}
	return false;
};
// Four numbers 0..1 from a seat's number, the same every time.
export const seatUnits = (i: number): [number, number, number, number] => {
	let h = Math.imul((i | 0) ^ 0x9e3779b9, 0x7feb352d);
	h ^= h >>> 15;
	h = Math.imul(h, 0x846ca68b);
	h ^= h >>> 16;
	return [0, 1, 2, 3].map((k) => ((h >>> (8 * k)) & 255) / 255) as [
		number,
		number,
		number,
		number,
	];
};
