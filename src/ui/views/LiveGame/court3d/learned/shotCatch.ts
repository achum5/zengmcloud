import { pow } from "../sameMath.ts";

// WHERE THE SHOOTER CATCHES IT FOR HIS JUMPER. NBA men catch it on the way: for
// a three let go 1.2 s after the catch, 3.1 ft from where it is shot (one in
// four over 5, one in ten over 7.5), and for a two 5 ft (8, 11); 1.6 s, a
// dribble or two, 6 ft and 8.6. The planner has about that. But its places
// were cut to those a man stood still could shoot from in the time, and to
// none further in to the rim than a line that a quarter of theirs were past:
// ours caught it near the spot, those for a two all straight out from it, and
// came in to the shot at a walk, with no way left to go.
//
// So each place is as likely as the planner has it times how much likelier NBA
// shooters were, that long before the shot: by how far off the spot it is, how
// straight out from the rim, and how far in (2,449 passes to a jump shooter,
// 81 SportVU games; fitted so that the planner's places for 3,183 of our shots
// come out as theirs). Fit it again when the planner changes.

type Law = {
	// (It has them caught on the spot, or by it, too often: this much against
	// one right on it, none for one as far off as a man goes at nearV ft/s.)
	near: number;
	nearV: number;
	// (This much for one as far off as any came: FAR.)
	far: number;
	// (And this much against one straight out from the spot - for one straight
	// in - less this over the time, s: they came across to it as often.)
	out: number;
	outSoon: number;
	// (Nor in here, ft from the rim, when he shoots it from further out: this
	// much against each DEEP_SOFT ft in.)
	deep: number;
	deepW: number;
};
const TWO: Law = {
	near: 0,
	nearV: 1,
	far: 0.5,
	out: 5.6,
	outSoon: 2.2,
	deep: 16.8,
	deepW: 4.6,
};
const THREE: Law = {
	near: 1,
	nearV: 2.7,
	far: 1.7,
	out: 0.9,
	outSoon: 0.8,
	deep: 17.7,
	deepW: 2.1,
};
const DEEP_SOFT = 1.5;
const DEEP_OFF = 2;
// (As far off as they came with 1 s, ft, and with the time to this power; past
// it, this much against each FAR_SOFT of that - and FAR_LEAST ft - more.)
const FAR = 10;
const FAR_ON = 1.25;
const FAR_W = 1.2;
const FAR_SOFT = 0.12;
const FAR_LEAST = 0.3;

const soft = (x: number): number => (x > 30 ? x : Math.log(1 + Math.exp(x)));

// How much likelier than the planner has it (log), caught `off` ft from where
// he shoots it and r ft from the rim, `left` s before he shoots it from rShot ft.
export const shotCatchLog = (
	three: boolean,
	left: number,
	off: number,
	r: number,
	rShot: number,
): number => {
	const L = three ? THREE : TWO;
	const tau = Math.max(0.5, left);
	const far = FAR * pow(tau, FAR_ON);
	return (
		L.far * Math.min(1, off / far) -
		FAR_W * soft((off - far) / (FAR_SOFT * far + FAR_LEAST)) -
		L.near * Math.max(0, 1 - off / (L.nearV * tau)) -
		((L.out - L.outSoon / tau) * (r - rShot)) / Math.max(1, off) -
		L.deepW * soft((Math.min(L.deep, rShot - DEEP_OFF) - r) / DEEP_SOFT)
	);
};
