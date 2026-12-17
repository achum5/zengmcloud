// HIS FIRST BOUNCE: when a man who has caught it puts it on the floor - if
// he does at all - as NBA ones did (SportVU 2015-16, 21 games, 9,462 catches
// in the live half court, 85,915 tenths of a man with it caught and not yet
// bounced). Each tenth he has it still in his hands, the odds he lets it go
// into his first bounce then, from what that tenth is: how long he has had
// it, how long till it leaves him (the engine's frames have it all, the
// pass or the shot to come), how fast he is going, how far he has come
// with it, the nearest of theirs, the rim, and whether it leaves him in a
// shot. Fitted as one logistic hazard, those as below; drawn tenth by tenth
// (the same draw on every device), so he holds it, jabs, looks, and goes
// when they went - not held a beat and then bounced every time.
//
// Theirs: of catches held 1 to 1.5 s, 62% never bounced; 1.5 to 2 s, 38%;
// 2 to 3 s, 26%; 3 to 5 s, 17%. Ours, a beat held and then bounced every
// time (or at once on the move): 50, 9, 4 and 1%. With these odds (3 whole
// games): 65, 27, 15 and 4% - fewer than the odds give on our men's touches
// (63, 35, 21, 12), as a man the engine walks on with it is taken into his
// dribble by noCarry.ts. Bounces a touch in the half court 2.25 -> 1.98, the
// NBA's 1.41 (1.51 counted at the same height of ball as ours: their 10 Hz
// tracking misses the floor more often). Fit held out: logloss 0.161, 0.204
// with nothing.

// (Edges: how long he has had it, s; how long till it leaves him, s; the
// two together, s.)
const SINCE = [0.05, 0.15, 0.35, 0.55, 0.85, 1.45];
const LEFT = [0.25, 0.55, 0.95, 1.45, 2.05, 3.05];
const WHOLE = [0.55, 0.95, 1.45, 2.05, 3.05, 5.05];
// prettier-ignore
const W = [
	// the rest
	-9.364,
	// had it past each SINCE edge
	-0.719, 0.383, 0.339, 0.255, 0.348, 0.4,
	// past each LEFT edge
	1.996, 1.634, 0.284, -0.037, -0.126, -0.332,
	// past each WHOLE edge
	-0.531, 0.092, 0.04, 0.01, 0.034, 0.018,
	// pace (ft/s, to 20): log(1 + it), (it - 3, from 0) / 10
	2.158, -0.42,
	// the rim (ft, to 30) / 10, inside 8 ft
	0.158, 0.159,
	// the nearest of theirs (ft, to 15) / 10
	-0.1,
	// it leaves him in a shot; that, with a second or more to go
	-1.977, 2.258,
	// how far he has come with it (ft, to 15) / 10
	-1.688,
];

export type FirstBounceAt = {
	// Had it (s), till it leaves him (s).
	since: number;
	left: number;
	// His pace (ft/s), the nearest of theirs (ft), the rim (ft).
	pace: number;
	room: number;
	rim: number;
	shot: boolean;
	// How far he has come with it since he caught it (ft).
	went: number;
};

// The odds he goes into his first bounce this tenth.
export const firstBounceOdds = (a: FirstBounceAt): number => {
	let z = W[0]!;
	let k = 1;
	for (const e of SINCE) {
		z += a.since >= e ? W[k]! : 0;
		k++;
	}
	for (const e of LEFT) {
		z += a.left >= e ? W[k]! : 0;
		k++;
	}
	const whole = a.since + a.left;
	for (const e of WHOLE) {
		z += whole >= e ? W[k]! : 0;
		k++;
	}
	const v = Math.min(a.pace, 20);
	z += W[k++]! * Math.log(1 + v);
	z += (W[k++]! * Math.max(v - 3, 0)) / 10;
	z += (W[k++]! * Math.min(a.rim, 30)) / 10;
	z += a.rim < 8 ? W[k]! : 0;
	k++;
	z += (W[k++]! * Math.min(a.room, 15)) / 10;
	z += a.shot ? W[k]! : 0;
	k++;
	z += a.shot && a.left >= 0.95 ? W[k]! : 0;
	k++;
	z += (W[k++]! * Math.min(a.went, 15)) / 10;
	return 1 / (1 + Math.exp(-z));
};
