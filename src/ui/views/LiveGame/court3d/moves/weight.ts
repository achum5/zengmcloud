// HIS WEIGHT ON EACH STEP, as NBA men's is on film. A man's body is not
// carried along over his feet at one height and one speed: it comes down
// onto each foot as that lands, his knee giving under it, lowest a moment
// after, and is pushed back up and on off it. The harder he pulls up, the
// further it drops and the more it checks as each foot bites (up to a
// quarter of a foot down onto a braking step, a foot and a half a second and
// more off his speed in the first tenth of it); setting off he is low over
// his first steps and drives up out of them; cutting, down over the plant.
//
// (Off 227 men in two games, hips' height over what bearing.ts's net says
// for the way he goes, and hips' place along his way over the smooth of it,
// both fitted as one curve a step round the moment it comes down: WEIGHT_AT
// (ms from it), at each how much for any step, by his pace and its square,
// by how hard he pulls up, gets going and is pushed across over the step,
// and by pulling up at pace. In feet, a man with legs LEG long - see
// bearing.ts.)
export const WEIGHT_AT = [
	-200, -133, -67, 0, 67, 133, 200, 267, 333, 400, 467,
] as const;
const APART = 200 / 3;
// prettier-ignore
const RISE: readonly (readonly number[])[] = [
	[0.065, 0.067, -0.017, -0.015, 0.03, 0.013, -0.006],
	[0.023, 0.049, -0.014, -0.022, 0.005, -0.032, -0.027],
	[0.025, 0.021, -0.029, -0.055, -0.026, -0.051, -0.048],
	[-0.029, -0.001, -0.024, -0.096, -0.022, -0.076, -0.045],
	[-0.082, 0.041, 0.023, -0.118, -0.015, -0.059, -0.007],
	[-0.074, 0.046, 0.011, -0.107, -0.038, -0.058, 0.01],
	[-0.024, 0.023, -0.023, -0.068, -0.064, -0.078, -0.008],
	[0.025, 0.035, -0.01, -0.041, -0.052, -0.06, -0.017],
	[0.022, 0.025, -0.004, -0.051, 0.018, 0.004, 0.005],
	[0.017, 0.023, -0.026, -0.055, 0.078, 0.074, 0.037],
	[-0.028, 0.019, -0.028, -0.099, -0.011, 0.026, -0.022],
];
// prettier-ignore
const CHECK: readonly (readonly number[])[] = [
	[0.001, -0.038, -0.001, 0.008, 0.15, 0.028, -0.008],
	[-0.05, 0.006, 0.024, 0.048, -0.006, -0.022, 0.008],
	[-0.051, 0.022, 0.015, 0.03, 0.042, 0.008, 0.032],
	[-0.037, 0.022, 0.002, 0.034, -0.053, -0.017, 0.06],
	[0.015, -0.012, -0.031, 0.024, -0.064, -0.008, 0.045],
	[0.03, -0.038, -0.007, 0.022, -0.078, -0.011, -0.001],
	[0.038, -0.018, 0.009, 0.004, -0.086, -0.011, -0.026],
	[0.042, 0.012, -0.019, -0.052, -0.041, -0.006, -0.003],
	[0.033, 0.016, -0.015, -0.064, -0.022, -0.002, 0.008],
	[-0.003, 0.016, 0.002, -0.03, 0.06, 0.023, -0.049],
	[-0.018, 0.011, 0.02, -0.026, 0.098, 0.019, -0.066],
];
// (Nothing of it stood still: from the first of these paces, all of it by
// the second, ft/s.)
const STEP_PACE = [1, 3] as const;
const stepsAt = (pace: number): number =>
	Math.max(
		0,
		Math.min(1, (pace - STEP_PACE[0]) / (STEP_PACE[1] - STEP_PACE[0])),
	);

// (Pushed no harder than this, for any of it, ft/s a second: past where all
// but one step in fifty on film was, it is not known how they go.)
const PUSH_MOST = 14;

// How far either side of a moment a step is felt (ms).
export const WEIGHT_FROM = WEIGHT_AT[0] - 1.5 * APART;
export const WEIGHT_TILL = WEIGHT_AT.at(-1)! + 1.5 * APART;

// A step's own: how high his hips ride and how far on they are at each of
// WEIGHT_AT round it, RISES of each - `out` from `from`.
export const WEIGHTS = WEIGHT_AT.length;
export const weighStep = (
	out: Float32Array,
	from: number,
	// As it comes down: his pace (ft/s); and over it, how hard he is pushed
	// along the way he goes (under 0, pulling up) and across it (ft/s a
	// second).
	pace: number,
	along: number,
	across: number,
): void => {
	const w = stepsAt(pace);
	const v = pace / 10;
	const brake = Math.min(PUSH_MOST, Math.max(0, -along)) / 10;
	const go = Math.min(PUSH_MOST, Math.max(0, along)) / 10;
	const over = Math.min(PUSH_MOST, Math.abs(across)) / 10;
	const sum = (r: readonly number[]) =>
		w *
		(r[0]! +
			r[1]! * v +
			r[2]! * v * v +
			r[3]! * brake +
			r[4]! * go +
			r[5]! * over +
			r[6]! * brake * v);
	for (let i = 0; i < WEIGHTS; i++) {
		out[from + i] = sum(RISE[i]!);
		out[from + WEIGHTS + i] = sum(CHECK[i]!);
	}
};

// Those `ms` after it came down (before, under 0): the curve through them
// from `from`.
export const weightAt = (
	own: Float32Array,
	from: number,
	ms: number,
): number => {
	let sum = 0;
	const x = (ms - WEIGHT_AT[0]) / APART;
	const mid = Math.round(x);
	for (let i = Math.max(0, mid - 1); i <= Math.min(WEIGHTS - 1, mid + 1); i++) {
		const d = Math.abs(x - i);
		sum +=
			own[from + i]! *
			(d < 0.5 ? 0.75 - d * d : d < 1.5 ? 0.5 * (1.5 - d) ** 2 : 0);
	}
	return sum;
};

// (How far down all of that has him on the middle, pulling up - feet, for each
// 10 ft/s a second of it. How low men ride pulling up is in moves/level.ts:
// his steps are up and down round that, not under it.)
const BRAKE_LOW = 0.15;
export const brakeLow = (pace: number, brake: number): number =>
	stepsAt(pace) * BRAKE_LOW * (Math.min(PUSH_MOST, Math.max(0, brake)) / 10);

// (And his arms drive with his legs: swung further apart than what
// bearing.ts says of his feet, by the same push - NBA men 1.3 to 1.5 times as
// far as it has them, half as far again as that with what is each man's own -
// and bent up as he sets off from slow, degrees. All of it from this pace, by
// this hard a push, ft/s and ft/s a second.)
const DRIVE_SWING = 0.6;
const DRIVE_BEND = 10;
const DRIVE_PACE = 4;
const DRIVE_ALL = 10;
export const drives = (pace: number, on: number): number =>
	Math.min(1, pace / DRIVE_PACE) * Math.max(0, Math.min(1, on / DRIVE_ALL));
// (Both of his arms, a shoulder or an elbow of each, so: how much more of the
// one, and less of the other.)
export const driveSwing = (one: number, other: number, drive: number): number =>
	((one - other) / 2) * DRIVE_SWING * drive;
export const driveBend = (drive: number, fresh: number): number =>
	DRIVE_BEND * drive * fresh;
// (And his arms stay back by his sides: as his feet go out in front of him to
// brake, what bearing.ts makes of them swings both his arms up after them,
// fists in front of his chest - NBA men's upper arms hang 12 to 16 degrees
// behind them however hard they brake, elbows out a little further, only
// their hands in front. Degrees back, and out, for each foot a second a
// second he pulls up past the first; all of that from the second of these
// paces.)
const STOP_BACK = 1.05;
const STOP_OUT = 0.2;
const STOP_ARMS = [2, 10] as const;
const STOP_ARMS_FROM = 2.5;
const STOP_ARMS_MOST = 18;
const armsStopping = (pace: number, brake: number): number =>
	Math.max(0, Math.min(STOP_ARMS_MOST, brake) - STOP_ARMS_FROM) *
	Math.max(
		0,
		Math.min(1, (pace - STOP_ARMS[0]) / (STOP_ARMS[1] - STOP_ARMS[0])),
	);
export const backStopping = (pace: number, brake: number): number =>
	STOP_BACK * armsStopping(pace, brake);
export const outStopping = (pace: number, brake: number): number =>
	STOP_OUT * armsStopping(pace, brake);
