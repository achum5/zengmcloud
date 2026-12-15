// DEFENDING A MAN STILL UP THE FLOOR, as NBA defenders did: while the
// offense comes up the floor, each defender waits on his man where real
// ones were - how far from the rim, given how far out his man and the ball
// are - rather than up on him full court and run by. (The director's own
// rule had him 5-8 ft nearer his man than NBA men in transition: an arm's
// length off the man with it 40 ft out, where they sat 16 ft back.)
//
// Fitted on 75 SportVU games of 2015-16 (the 6 the 3D game is measured
// against held out): every tenth from a change of possession until the
// half court was set, 1 s on and later, each defender with the man he had
// once it was set; 2.2 million rows. The man on the ball and the four off
// it apart.

// (Rows: how far the man is from the rim (ft), from each of these to the
// next; columns: how far the ball is.)
export const TRANS_D_MAN = [25, 30, 35, 40, 45, 50, 60, 70, 85, 100];
export const TRANS_D_BALL = [0, 25, 40, 55, 70, 90, 120];
// TRANS_D_OFF[man][ball][q], TRANS_D_ON[man][q]: how far from the rim the
// defender is (ft) - the 10th, 25th, 50th, 75th, 90th percentiles.
// prettier-ignore
export const TRANS_D_OFF: number[][][] = [
	[[10.6,14.1,17.6,21.6,28.4],[14.0,16.4,18.9,21.5,24.5],[15.3,17.5,19.8,22.3,25.2],[16.5,18.5,21.0,24.0,28.3],[17.0,19.1,22.1,26.7,33.8],[17.4,18.4,21.2,23.7,28.6]],
	[[11.6,15.6,19.4,23.7,30.2],[15.1,18.1,21.2,24.3,27.7],[16.5,19.4,22.5,25.9,29.4],[18.6,21.4,24.6,28.2,32.9],[19.5,22.6,26.3,31.2,38.9],[18.7,21.0,25.2,30.0,35.8]],
	[[11.6,16.1,21.1,26.4,32.9],[15.9,19.3,22.8,26.8,31.2],[17.4,20.9,24.9,29.1,33.3],[20.5,23.8,27.8,32.0,37.0],[21.9,25.7,30.1,35.1,42.8],[21.0,25.9,30.3,34.3,40.4]],
	[[11.7,16.8,22.9,30.0,37.1],[16.8,20.3,24.7,30.0,36.0],[18.1,22.2,26.9,32.1,37.3],[22.2,26.2,31.0,35.8,41.2],[24.5,28.9,33.8,39.2,47.3],[23.6,27.8,33.0,37.4,43.2]],
	[[11.9,17.1,25.2,34.7,42.8],[17.4,21.4,26.8,34.0,41.7],[19.0,23.4,28.9,35.3,41.9],[23.0,28.1,33.8,39.6,45.3],[26.9,31.8,37.4,43.2,51.2],[25.1,30.9,35.7,42.5,50.2]],
	[[10.8,16.5,25.2,38.0,49.1],[18.3,23.2,30.2,40.1,48.8],[20.2,25.3,32.2,40.9,49.7],[23.7,30.0,37.2,44.9,51.9],[30.2,36.0,42.7,49.8,57.6],[27.9,33.5,41.0,49.1,55.3]],
	[[9.4,16.3,29.3,44.9,56.3],[19.4,25.0,34.3,47.2,57.4],[22.7,28.8,37.6,50.0,59.9],[24.7,32.0,41.3,52.0,61.0],[33.6,40.6,49.0,57.7,65.4],[29.7,38.3,48.1,57.3,64.8]],
	[[10.5,17.1,38.7,54.8,70.9],[19.1,27.2,42.7,60.8,71.1],[25.7,33.1,44.2,59.5,70.0],[26.4,34.1,44.8,58.8,70.1],[35.4,43.7,54.7,66.4,75.3],[35.2,42.5,53.9,65.8,73.8]],
	[[12.1,16.8,22.9,50.2,84.9],[12.1,16.8,22.9,50.2,84.9],[24.5,31.7,41.8,64.0,83.1],[30.1,37.6,47.9,59.5,72.6],[32.0,40.9,52.0,63.4,73.6],[33.0,43.2,53.3,67.6,77.1]],
];
// prettier-ignore
export const TRANS_D_ON: number[][] = [
	[16.9,19.1,20.9,22.8,25.0],
	[19.5,22.1,24.1,26.2,28.5],
	[22.5,24.8,26.9,29.4,31.9],
	[24.1,26.4,29.0,32.2,35.5],
	[25.0,27.7,31.0,35.0,39.1],
	[26.3,30.0,34.4,39.8,45.8],
	[29.2,33.9,39.9,47.4,55.2],
	[34.1,40.5,50.0,61.6,71.8],
	[36.7,46.3,59.2,69.4,76.6],
];
// TRANS_D_ANGLE[man]: where round the rim he is, as an angle from the line
// down the middle of the floor: off the ball, this much of his man's plus
// this much of the way on toward the ball's; on it, this much of his man's.
// prettier-ignore
export const TRANS_D_ANGLE: number[][] = [
	[0.891,0.088,0.907],
	[0.887,0.103,0.932],
	[0.85,0.092,0.941],
	[0.81,0.082,0.926],
	[0.774,0.074,0.891],
	[0.74,0.067,0.828],
	[0.666,0.026,0.736],
	[0.629,0.002,0.697],
	[0.46,-0.059,0.67],
];

// (Within a row or a column, between the middles of two of them; past the
// first or last middle, the first or last.)
// (Written to atI0, atI1 - the two either side - and atU, how far from the
// one to the other: nothing made for it, asked of every defender up the
// floor every step.)
let atI0 = 0;
let atI1 = 0;
let atU = 0;
const midOf = (edges: number[], i: number) => (edges[i]! + edges[i + 1]!) / 2;
const at = (edges: number[], v: number): void => {
	const n = edges.length - 1;
	if (v <= midOf(edges, 0)) {
		atI0 = 0;
		atI1 = 0;
		atU = 0;
		return;
	}
	if (v >= midOf(edges, n - 1)) {
		atI0 = n - 1;
		atI1 = n - 1;
		atU = 0;
		return;
	}
	let i = 0;
	while (v > midOf(edges, i + 1)) {
		i++;
	}
	atI0 = i;
	atI1 = i + 1;
	atU = (v - midOf(edges, i)) / (midOf(edges, i + 1) - midOf(edges, i));
};

// (His own draw `q` (0-1) among the five percentiles.)
const QS = [0.1, 0.25, 0.5, 0.75, 0.9];
const atQ = (row: number[], q: number): number => {
	if (q <= QS[0]!) {
		return row[0]!;
	}
	for (let k = 1; k < QS.length; k++) {
		if (q <= QS[k]!) {
			const u = (q - QS[k - 1]!) / (QS[k]! - QS[k - 1]!);
			return row[k - 1]! + (row[k]! - row[k - 1]!) * u;
		}
	}
	return row.at(-1)!;
};

// (Below the 10th percentile, in proportion to it: a man already that far
// back is that share of it from the rim, wherever the 10th goes.)
const atQLow = (row: number[], q: number): number =>
	q < QS[0]! ? (row[0]! * Math.max(0, q)) / QS[0]! : atQ(row, q);

// (Where a man `r` feet from the rim stands among them: the inverse of
// atQLow.)
const qAt = (row: number[], r: number): number => {
	if (r <= row[0]!) {
		return row[0]! > 1e-6 ? (QS[0]! * Math.max(0, r)) / row[0]! : QS[0]!;
	}
	for (let k = 1; k < QS.length; k++) {
		if (r <= row[k]!) {
			const span = row[k]! - row[k - 1]!;
			const u = span > 1e-6 ? (r - row[k - 1]!) / span : 1;
			return QS[k - 1]! + (QS[k]! - QS[k - 1]!) * u;
		}
	}
	return 1;
};

// (The five percentiles at a man `dm` and the ball `db` feet from the rim,
// between the cells either side.)
// (Into the one row kept for it - read straight off, before it is asked
// again.)
const ROW: number[] = QS.map(() => 0);
const rowAt = (dm: number, db: number, onBall: boolean): number[] => {
	at(TRANS_D_MAN, dm);
	const i0 = atI0;
	const i1 = atI1;
	const u = atU;
	at(TRANS_D_BALL, db);
	const k0 = atI0;
	const k1 = atI1;
	const w = atU;
	for (let j = 0; j < QS.length; j++) {
		if (onBall) {
			ROW[j] = TRANS_D_ON[i0]![j]! * (1 - u) + TRANS_D_ON[i1]![j]! * u;
		} else {
			const c0 =
				TRANS_D_OFF[i0]![k0]![j]! * (1 - w) + TRANS_D_OFF[i0]![k1]![j]! * w;
			const c1 =
				TRANS_D_OFF[i1]![k0]![j]! * (1 - w) + TRANS_D_OFF[i1]![k1]![j]! * w;
			ROW[j] = c0 * (1 - u) + c1 * u;
		}
	}
	return ROW;
};

// Where among NBA men a defender waits on his man up the floor (see
// transitionAim): at his own draw `q` - or, if he is back further than that
// already (`me`, where he is), where he is among them. Back, a defender
// gives ground as the play comes at him, keeping his place among them: he
// does not run back out up the floor to where his draw would have had him
// meet it. (NBA men a long way up the floor when the ball changes hands all
// but never go further out before coming back: the spread at a given man
// and ball is where each of them happened to be, not where each went to
// meet it.)
export const transitionQ = (
	man: { x: number; y: number },
	ball: { x: number; y: number },
	rim: { x: number; y: number },
	onBall: boolean,
	q: number,
	me?: { x: number; y: number },
): number => {
	const own = Math.max(q, QS[0]!);
	if (!me) {
		return own;
	}
	const row = rowAt(
		Math.hypot(man.x - rim.x, man.y - rim.y),
		Math.hypot(ball.x - rim.x, ball.y - rim.y),
		onBall,
	);
	return Math.min(own, qAt(row, Math.hypot(me.x - rim.x, me.y - rim.y)));
};

// Where a defender waits on his man `man` up the floor, the ball at `ball`,
// attacking the rim at `rim`: `q` his place among NBA men (see transitionQ).
export const transitionAim = (
	man: { x: number; y: number },
	ball: { x: number; y: number },
	rim: { x: number; y: number },
	onBall: boolean,
	q: number,
): { x: number; y: number } => {
	// (Out from the rim toward the floor is +x here.)
	const sx = rim.x < 47 ? 1 : -1;
	const mx = (man.x - rim.x) * sx;
	const my = man.y - rim.y;
	const dm = Math.hypot(mx, my);
	const bx = (ball.x - rim.x) * sx;
	const by = ball.y - rim.y;
	const db = Math.hypot(bx, by);
	at(TRANS_D_MAN, dm);
	const i0 = atI0;
	const i1 = atI1;
	const u = atU;
	let r = atQLow(rowAt(dm, db, onBall), q);
	// (Never out past his man.)
	r = Math.min(r, dm - 1.5);
	const a0 = TRANS_D_ANGLE[i0]!;
	const a1 = TRANS_D_ANGLE[i1]!;
	const am = Math.atan2(my, Math.max(mx, 0.01));
	const ab = Math.atan2(by, Math.max(bx, 0.01));
	const a = onBall
		? (a0[2]! * (1 - u) + a1[2]! * u) * am
		: (a0[0]! * (1 - u) + a1[0]! * u) * am +
			(a0[1]! * (1 - u) + a1[1]! * u) * (ab - am);
	return { x: rim.x + sx * r * Math.cos(a), y: rim.y + r * Math.sin(a) };
};

// HOW HARD HE GETS BACK: each defender 50 ft or more from the rim he now
// defends as the ball changes hands, his quickest second running back to
// it in the five after - by how far he has to go and how far ahead of all
// of theirs he already is. (15 SportVU games of 2015-16, the 6 the 3D game
// is measured against held out: 7,600 runs back. The median, at 60 ft out
// with none of theirs behind him, 13.5 ft/s on a push - the ball over half
// court within 4 s - and 11.1 not; 0.14 ft/s more a foot further out he
// is, from 50 ft to 95, and 0.10 less a foot nearer the rim he is than the
// nearest of theirs, to 25 ft: the man already back with nobody ahead of
// him eases back, the man the length of the floor away runs - within two
// tenths of the median in every band. A man's own draw about it the 10th,
// 25th, 50th, 75th, 90th percentiles of what is left. None quicker than 19
// ft/s at the 90th - nobody runs back flat out the way he would after a
// loose ball. Off a missed free throw the men up top, 52 ft out and 14
// ahead, got back at 6.1 ft/s, the men off the lane at 13.4, the shooter
// 11.6; ours, on one draw for every man wherever he was, at 11.0, 16.7 and
// 15.6.)
const RUN_BACK_AT = { push: 13.5, not: 11.1 };
const RUN_BACK_OUT: [number, number] = [50, 95];
const RUN_BACK_FAR = 0.14;
const RUN_BACK_AHEAD = 25;
const RUN_BACK_EASE = 0.1;
// prettier-ignore
const RUN_BACK_PUSH = [-3.0, -1.5, 0, 1.7, 3.4];
// prettier-ignore
const RUN_BACK = [-3.4, -1.7, 0, 1.5, 2.8];

// How fast (ft/s) a defender gets back, at `q` (0-1) among NBA men -
// harder on a push: `out` feet from the rim he gets back to, `ahead` feet
// nearer it than the nearest of theirs (behind one of them: less than 0).
export const runBackPace = (
	q: number,
	push: boolean,
	out: number,
	ahead: number,
): number =>
	(push ? RUN_BACK_AT.push : RUN_BACK_AT.not) +
	RUN_BACK_FAR *
		(Math.min(RUN_BACK_OUT[1], Math.max(RUN_BACK_OUT[0], out)) - 60) -
	RUN_BACK_EASE * Math.min(RUN_BACK_AHEAD, Math.max(0, ahead)) +
	atQ(push ? RUN_BACK_PUSH : RUN_BACK, q);
