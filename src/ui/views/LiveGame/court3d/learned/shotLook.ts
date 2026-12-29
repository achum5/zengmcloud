// HOW GOOD A LOOK IT IS. The sim says who shoots, from where and whether it goes
// in; how open he is was drawn knowing none of it, so what went in was as
// often as not the hard one: finishers had their man 2.2 ft off on makes and
// 2.4 on misses, and an NBA team's open layups go in nine times in ten, its
// smothered ones four.
//
// So the look is drawn by what became of it. The NBA says how likely each of
// its shots was to go in from how it was taken alone - how near the closest
// hand is to the ball, how fast he is going, how high he gets - and it is right:
// of the shots it has at 40%, 40 in a hundred go in (71 games of 2026-27). Any
// look a man gets from there is as likely as NBA men get it, times how likely
// he is to make it (or miss it) from that look. All in all the looks are the
// NBA's own; the ones that go in are the easier ones, by as much as theirs are;
// and a better shooter, who makes more of the hard ones, is seen to.

import { normalCdf } from "./closeouts.ts";
import { between } from "./screenUse.ts";

// By where it is taken: at the rim, the rest of the lane, out to the arc, a
// three. An ordinary shot's odds there (log), and how far a look is off that
// from one shot to the next.
const LOOKS = [
	{ odds: 1.28, off: 1.25 },
	{ odds: -0.1, off: 0.56 },
	{ odds: -0.27, off: 0.43 },
	{ odds: -0.53, off: 0.27 },
] as const;
export const LOOK_INSIDE = 10;
export const lookPlace = (three: boolean, far: number): 0 | 1 | 2 | 3 =>
	three ? 3 : far < 4 ? 0 : far < LOOK_INSIDE ? 1 : 2;

// (How much of how open he is is how far off his man is, by the same: the rest
// is his own pace, his legs, how high the hand is.)
const BY_MAN = [0.8, 0.6, 0.55, 0.7] as const;

// (What a shooter's rating is worth, from the worst of them to the best: as the
// sim has it. And how much harder ones a man takes for it, in spreads: the best
// NBA three-point shooters are guarded closer, and shoot from tighter spots;
// nearer in it is too little to tell.)
const SKILL = [2, 1.3, 1.3, 1.3] as const;
const HARDER = [0, 0, 0, 1] as const;
export const ORDINARY_SHOT = [50, 50, 58, 58] as const;
export const LOOK_RATED = ["dnk", "ins", "fg", "tp"] as const;

// HOW FAR OFF HIS NEAREST MAN IS as it goes, by all of that: the 2nd, 10th, 20th
// .. 90th and 98th in a hundred of NBA men, ft (81 SportVU games).
const MAN_AT = [0.02, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.98];
const MAN_OFF = [
	[0.0, 0.8, 1.4, 1.8, 2.1, 2.4, 2.8, 3.3, 3.9, 4.9, 8.7],
	[0.1, 1.1, 1.6, 1.9, 2.2, 2.5, 2.9, 3.2, 3.8, 4.6, 6.4],
	[1.3, 2.3, 3.0, 3.5, 4.0, 4.4, 4.8, 5.4, 6.1, 7.2, 10.6],
	[2.4, 3.8, 4.5, 4.9, 5.4, 5.9, 6.5, 7.2, 8.1, 10.1, 15.3],
] as const;

export type ShotLook = {
	// (How much easier than most from there, in spreads of NBA looks; harder,
	// less than 0.)
	ease: number;
	// (How far off his nearest man is as it goes, ft.)
	off: number;
};

// (Drawn over again till one stands: a miss of a layup takes a few.)
const DRAWS = 24;
export const shotLook = (
	place: 0 | 1 | 2 | 3,
	made: boolean,
	rated: number,
	rng: { next: () => number; normal: () => number },
): ShotLook => {
	const { odds, off } = LOOKS[place];
	const skill = (SKILL[place] * (rated - ORDINARY_SHOT[place])) / 100;
	let ease = 0;
	for (let k = 0; k < DRAWS; k++) {
		ease = rng.normal() - HARDER[place] * skill;
		const goes = 1 / (1 + Math.exp(-(odds + skill + off * ease)));
		if (rng.next() < (made ? goes : 1 - goes)) {
			break;
		}
	}
	const by = BY_MAN[place];
	const u = normalCdf(by * ease + Math.sqrt(1 - by * by) * rng.normal());
	const [k, a] = between(MAN_AT, u);
	const row = MAN_OFF[place];
	return {
		ease,
		off: a > 0 ? row[k]! + (row[k + 1]! - row[k]!) * a : row[k]!,
	};
};

// A MAN OF THEIRS NEAR HIM GOES ON SO HE IS THAT FAR OFF as it goes: put right
// a little at a time, from this long before it (tenths), by what he would be
// off by as he is going, no more than so much (ft/s). The man on him, in to it
// or short of it; anybody else, only short of it.
//
// Nobody backs away from a man about to shoot to leave him open: an open one is
// one they were late to. So told to be farther off than he is, a man comes no
// nearer. Only one a man comes in at with the ball gives ground (ft), and the
// one he has gone by is left farther behind.
export const LOOK_FROM = 16;
export const LOOK_MOST = 5;
// (No sooner than this put right, tenths; and left behind so much more, ft.)
const LOOK_LEAST = 4;
const LEFT_BEHIND = 3;
const GIVES_GROUND = 1.5;
// (Gone by: no farther in his way than this, ft.)
const BEATEN = 1;
// (How much he may, the shooter coming in with it: by how far in his way he
// is, ft.)
export const groundGiven = (inHisWay: number): number =>
	inHisWay < BEATEN ? LEFT_BEHIND : GIVES_GROUND;
export const toTheLook = (
	off: number,
	// (From where he shoots it: he is, and he goes, ft/s.)
	x: number,
	y: number,
	vx: number,
	vy: number,
	toRel: number,
	his: boolean,
	// (Farther off than he is by no more than this, ft.)
	give: number,
	most: number,
): [number, number] => {
	const T = Math.max(LOOK_LEAST, toRel) / 10;
	const now = Math.sqrt(x * x + y * y);
	const to = Math.min(off, now + give);
	const ex = x + vx * T;
	const ey = y + vy * T;
	const d = Math.sqrt(ex * ex + ey * ey);
	const short = to - d;
	if (short < 0 && !his) {
		return [0, 0];
	}
	const by = Math.max(-most, Math.min(most, short / T));
	// (Right through him: out the way he is from it now.)
	return d > 0.5
		? [(ex / d) * by, (ey / d) * by]
		: [(x / Math.max(0.1, now)) * by, (y / Math.max(0.1, now)) * by];
};

// WHOSE RUN OUT AT HIM he takes (closeRuns.ts): the likelier the nearer to that
// it ends, ft.
export const RUN_LIKE = 0.7;
