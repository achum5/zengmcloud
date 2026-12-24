// HOW A MAN WAITS. Spaced in the corner, on the block with his man on him, a
// pass away on defense: the ball in play and nothing for him to do with it yet,
// a man off game film has one way of standing, and keeps it for seconds. Some of
// them are down in it - feet well past their shoulders, knees bent, chest over
// them, hands out - and some have stood up, their feet under them and their arms
// hung, most of their weight on one leg. Which it is goes by how near the ball
// is, a second or so ahead of it (a man sinks as it is swung his way), by who he
// is, and by nothing at all; and all of him goes together. Neither his feet nor
// how low he is by themselves say how he waits: half of each, and a new half of
// each every couple of seconds, had ten men at the same half crouch, always
// shuffling out of it.
//
// So there is one number for it, his poise: 0 as men wait in the middle, over 0
// down and set, under it stood easy (about 1 between men). How wide he sets his
// feet, how low he rides and where between his feet his weight is all go by it.
// Every bit of it is worked out from who he is and the time alone.
// (Off 227 men in two games' highlights: feet .65 alike a second on - ours had
// .35 - and as wide as they are bent over, .71 alike.)

const unit = (pid: number, k: number): number => {
	const x = Math.sin(pid * 12.9898 + k * 78.233) * 43758.5453;
	return x - Math.floor(x);
};
// (A number about 0, most within 1 of it and none past 3: the pid's own k-th.)
export const bellOf = (pid: number, k: number): number =>
	(unit(pid, k) + unit(pid, k + 1) + unit(pid, k + 2) - 1.5) * 2;

const smooth = (x: number): number => {
	const u = Math.min(1, Math.max(0, x));
	return u * u * (3 - 2 * u);
};
// (One held a while, then the next: `ms` each, `ease` of it going over.)
export const heldAwhile = (
	pid: number,
	t: number,
	k: number,
	ms: number,
	ease: number,
): number => {
	const at = t / ms + unit(pid, k);
	const i = Math.floor(at);
	const a = bellOf(pid + 0.37 * i, k + 1);
	const e = smooth((at - i - 1 + ease) / ease);
	return e > 0 ? a + (bellOf(pid + 0.37 * (i + 1), k + 1) - a) * e : a;
};

// THE BALL: this much down with it NEAR_FT away or less, as much the other way
// from FAR_FT. Read at each of POISE_READS (ms) round the moment.
export const POISE_READS: readonly number[] = [-900, -200, 500];
const NEAR_FT = 11;
const FAR_FT = 33;
const BY_BALL = 0.5;
export const poiseNear = (ft: number): number =>
	BY_BALL * (1 - 2 * smooth((ft - NEAR_FT) / (FAR_FT - NEAR_FT)));
// HIS OWN: always so, and for a while (ms) at a time.
const OWN = 0.45;
const WHILE = 0.8;
const WHILE_MS = 4200;
export const poiseOwn = (pid: number, t: number): number =>
	OWN * bellOf(pid, 150) + WHILE * heldAwhile(pid, t, 154, WHILE_MS, 0.16);

// HIS FEET, next to as wide as men on the middle stand.
const WIDE = 0.44;
const WIDE_LEAST = 0.58;
const WIDE_MOST = 1.8;
export const poiseWide = (poise: number): number =>
	Math.min(WIDE_MOST, Math.max(WIDE_LEAST, Math.exp(WIDE * poise)));

// HOW LOW, next to men on the middle (see bearing.ts tellLow: less, further
// down in his legs).
const LOW = 0.43;
export const poiseLow = (poise: number): number =>
	LOW * Math.max(-2, Math.min(2, poise));
// (And his chest that much further over them, degrees, past what his feet and
// his hips say of it.)
const LEAN = 3;
const LEAN_ALL = 2;
export const poiseLean = (poise: number): number =>
	LEAN_ALL + LEAN * Math.max(-1.5, Math.min(2, poise));

// How much he is waiting, going so fast (feet a second) and pushing off or
// pulling up so hard (ft/s a second): all of it stood or easing about, none of
// it from GOES - or once he loads up to burst off somewhere, his weight his
// first step's then (see possession/footsteps.ts HE LOADS, AND GOES).
const EASES = 2;
const GOES = 4.5;
const PUSHES = [3, 9] as const;
export const waiting = (pace: number, push: number): number =>
	(1 - smooth((pace - EASES) / (GOES - EASES))) *
	(1 - smooth((push - PUSHES[0]) / (PUSHES[1] - PUSHES[0])));

// HIS WEIGHT: how far his hips are over to one foot from the middle of the two,
// next to how far apart they are (-.5 right over his right foot, .5 his left).
// Down and set it stays about between them; stood easy he settles on one leg,
// then after a while the other.
const LEG_MS = 4600;
const LEG_EASY = 0.2;
const LEG_SET = 0.07;
export const LEG_MOST = 0.32;
export const weightOver = (pid: number, t: number, poise: number): number => {
	const most = LEG_SET + (LEG_EASY - LEG_SET) * smooth((0.8 - poise) / 1.6);
	const by = most * 1.5 * heldAwhile(pid, t, 160, LEG_MS, 0.2);
	return Math.max(-LEG_MOST, Math.min(LEG_MOST, by));
};
