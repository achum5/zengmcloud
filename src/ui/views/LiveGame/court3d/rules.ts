// WHAT THE RULES LEAVE A MAN. Where a man goes next is worked out from where the
// play wants him, his man, his legs, where NBA men went from there - and none
// of that knows a line, a clock or a count: how long he has stood in the lane,
// that his foot is on the sideline with the ball in his hands, that he has taken
// it over half court and may not take it back. An NBA man keeps to those without
// a thought. So whatever has him choose - the learned half court
// (learned/engine.ts), the stepped possession (possession/loop.ts) - what would
// have a referee blow his whistle is not his to choose.
//
// In the learned one, before he picks his next move, whatever else he is told
// (`breaks`: by how many feet each is from legal, every half foot counting for
// more than all he is told together; between two as far off, what he is told);
// and the pass goes to nobody who could not legally catch it there.
//
// By the NBA's rulebook. In feet and tenths of a second, in the frame of the
// basket attacked: x from its baseline, y across. Where a man is is his hips;
// his shoes and the ball on his dribble reach on from there (SHOES, HANDLER_ROOM).
// The same rules are read back off whole staged games by referee.ts.

const NEVER = 1e6;
export const breaks = (short: number): number =>
	short > 0 ? NEVER * Math.ceil(2 * short) : 0;

// (A shoe this far from his hips, standing or in a stride.)
const SHOES = 1.6;
// With the ball: his hips this far in off the sidelines and the baseline, and
// this far over the midcourt line - all of it the backcourt's (Rule 4 VI) -
// once he has it over (Rule 10 IX): his back foot, and the ball beside it.
export const HANDLER_ROOM = 1.7;
export const OVER_HALF = 47 - 2.75;

// The lane, lines and all, and his shoes with it (Rule 10 VI, VII): how far he
// is from being out of it, ft - 0 out of it.
const LANE_SIDE = 8 + SHOES;
const LANE_DEEP = 19.17 + SHOES;
// (His mate at work with the ball beside it, on the side `his` - see worksOn -
// out by the other side or up top, if he is not all but out on that one: that
// much farther to him.)
const BY_HIM = 8;
export const toLeaveLane = (x: number, y: number, his = 0): number => {
	const s = y - 25;
	const deep = LANE_DEEP - x;
	return Math.abs(s) >= LANE_SIDE || deep <= 0
		? 0
		: Math.min(
				LANE_SIDE - s + (his > 0 ? BY_HIM : 0),
				LANE_SIDE + s + (his < 0 ? BY_HIM : 0),
				deep,
			);
};
// Which side of the lane the man with the ball at (x, y) works from, down by it:
// 1 or -1, or 0, nowhere near it.
const WORKS = [3, LANE_SIDE + 8] as const;
export const worksOn = (x: number, y: number): number => {
	const s = Math.abs(y - 25);
	return x < LANE_DEEP && s > WORKS[0] && s < WORKS[1] ? Math.sign(y - 25) : 0;
};

// THREE SECONDS. In there with nothing to excuse him, he is gone by COUNT
// tenths on - and so never farther from out of it than a man going as he is gets
// in what is left of them, off no harder than OUT_PUSH ft/s/s, up to OUT_PACE
// ft/s. Stood by the line, that is a step at two and a half; in front of the
// rim, off at a little over a second (of the shortest count: see staysFor).
// (He used to be let stand till he could just get out at a run already, and was
// off at one: over 12 ft/s/s in 28% of his second second in there, NBA 11.)
export const COUNT = 26;
// (And the shot up just short of three seconds, he may stay for it: the count
// ends with it. Let off only if it was up by COUNT, men left the rim as the
// shot they were there for came: mates there 1.2 s before a jumper were there
// still for 43 of 100, NBA 62.)
const AT_SHOT = 3;
export const COUNT_AT_SHOT = COUNT + AT_SHOT;
export const countAtShot = (stays: number): number => stays + AT_SHOT;
// HOW LONG THEY REALLY STAY. No referee counts in tenths, and every man knows
// it: he looks for the whistle to come, one of them longer than the next. Of
// the NBA's in there 2.6 s with nothing to excuse them, 74 of 100 were still in
// there at 3, 52 at 3.5, 38 at 4, 20 at 5 (SportVU, 81 games; their shoes in the
// lane 3 s or more 76 times each 1,000 s of half court, hardly a
// whistle for it). Every one of ours gone by COUNT, they were on their way out from
// under the rim after 1.2 s: 58 of 100 NBA men within 8 ft of it were there a
// second later, 43 of ours, and too few were there as a shot went up. So a man
// has his own count each time he comes in (tenths): COUNT, and as much longer as
// his draw u (0..1) has him, never past STAYS_MOST - or, there `so far` tenths
// already, as much longer than that.
const STAYS_ON = 15;
export const STAYS_MOST = 50;
export const staysFor = (u: number, soFar = 0): number =>
	Math.min(
		STAYS_MOST,
		Math.round(Math.max(COUNT, soFar) - STAYS_ON * Math.log(1 - u)),
	);
// (Where one part of a game takes over from another in the middle of it, nobody
// can say how long whoever is in there has been: half of that, for both.)
export const IN_ALREADY = COUNT / 2;
const OUT_PUSH = 9;
const OUT_PACE = 9;
// (`left` tenths, going out at `out` ft/s.)
export const mayBeIn = (left: number, out = 0): number => {
	const T = Math.max(0, left) / 10;
	const v = Math.max(0, out);
	const up = Math.min(T, Math.max(0, OUT_PACE - v) / OUT_PUSH);
	return v * up + (OUT_PUSH * up * up) / 2 + Math.max(v, OUT_PACE) * (T - up);
};
// (And how long it takes him to be out of it from so far in, stood there, tenths.)
const UP_IN = (OUT_PACE * OUT_PACE) / (2 * OUT_PUSH);
export const goneIn = (to: number): number =>
	10 *
	(to <= UP_IN
		? Math.sqrt((2 * Math.max(0, to)) / OUT_PUSH)
		: OUT_PACE / OUT_PUSH + (to - UP_IN) / OUT_PACE);
// (As far from out of it as anybody in it is.)
export const MOST_IN = LANE_SIDE + BY_HIM / 2;
// Where he goes to be out of it, from (x, y), on his way to (tx, ty): the nearest
// of its lines, one nearer where he is going than the next worth a step more.
const PAST = 0.8;
const ON_HIS_WAY = 0.35;
export const outOfLane = (
	x: number,
	y: number,
	tx: number,
	ty: number,
): [number, number] => {
	const ways: [number, number][] = [
		[x, 25 - LANE_SIDE - PAST],
		[x, 25 + LANE_SIDE + PAST],
		[LANE_DEEP + PAST, y],
	];
	const cost = ([a, b]: [number, number]) =>
		Math.abs(a - x) +
		Math.abs(b - y) +
		ON_HIS_WAY * Math.sqrt((a - tx) * (a - tx) + (b - ty) * (b - ty));
	return ways.reduce((best, way) => (cost(way) < cost(best) ? way : best));
};
// A defender is excused while he guards somebody: within an arm's length of an
// attacker (Rule 10 VII), hips to hips.
export const ARMS_LENGTH = 5;
// (And where what he plays is only worked out, not yet played: this near, for a
// step either of them is moved after to leave him excused.)
export const WELL_WITHIN = 4;

// How far a move that ends at (x, y), going on (dx, dy) ft a tenth, leaves him
// from legal: nearer a line than `room` as it ends, or than `stop` where he
// could stop by - or back over half court (`back`: as far out as he may go).
// With the ball, HANDLER_ROOM both.
// (Stopping as a man with it does, 20 ft/s/s.)
const STOP = 50 / 20;
export const offLimits = (
	x: number,
	y: number,
	dx: number,
	dy: number,
	room: number,
	stop: number,
	back: number,
): number => {
	const X = x + STOP * dx * Math.abs(dx);
	const Y = y + STOP * dy * Math.abs(dy);
	return (
		Math.max(0, room - x, stop - X, Math.max(x, X) - back) +
		Math.max(0, room - Math.min(y, 50 - y), stop - Math.min(Y, 50 - Y))
	);
};
// THE FLOOR IS WHERE THEY PLAY (Rule 10 XV): an attacker without it stays on
// it, his hips, run off it no further than he is back from at once.
export const ON_THE_FLOOR = 0.5;
export const RUN_OFF = -2.5;

// (And the man the next pass is for, from this many tenths before he catches it:
// he comes to it so.)
export const TO_CATCH = 10;

// To catch it over half court he has to be over it: how long that takes him,
// tenths, from x, going out at `v` ft/s (in, under 0).
const COME_OVER = 14;
export const overIn = (x: number, v: number): number =>
	x <= OVER_HALF
		? 0
		: Math.ceil((10 * (x - OVER_HALF)) / Math.max(COME_OVER, -v));

// OVER HALF COURT WITH IT, HE PULLS UP SHORT OF THE LINE: from this long (ms)
// before he has it, he goes at it no faster than he can stop from by OVER_HALF,
// braking no harder than men do at a line (ft/s/s). A step of his, `dt` s of it
// from x0, where he was going at v0, held to that. (Well past it already, he was
// never over.)
export const PULLS_UP_FROM = 1000;
const PULL_UP = 20;
const PULL_UP_MOST = 30;
const NEVER_OVER = 1.5;
export const pullUpShort = (
	p: { x: number; vx: number },
	x0: number,
	v0: number,
	base: number,
	dt: number,
): boolean => {
	const s = base === 0 ? 1 : -1;
	const on = (p.x - x0) * s;
	const room = OVER_HALF - (x0 - base) * s;
	if (on <= 0 || room < -NEVER_OVER) {
		return false;
	}
	const most = Math.max(
		Math.sqrt(2 * PULL_UP * Math.max(0, room)),
		v0 * s - PULL_UP_MOST * dt,
	);
	if (on <= most * dt) {
		return false;
	}
	p.x = x0 + s * most * dt;
	p.vx = s * most;
	return true;
};
