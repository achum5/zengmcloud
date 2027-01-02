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

// A PLAY DRAWN ALL AT ONCE (learned/whole.ts) is drawn as NBA men went, lines
// and counts and all - only not always to the foot, nor to the tenth. What is
// left of it is kept to here. `way`: where the ten are, a tenth at a time;
// `has`: who has the ball (-1: in the air).
type Way = readonly Float32Array[];
type Has = (k: number) => number;

// Theirs with the ball stay on the floor (see ON_THE_FLOOR), and the one who has
// it in off the lines (HANDLER_ROOM), from a little before he gets it: nearer a
// line than GIVES more than that, the nearer the less he gets to it.
// (`out`: the man who throws it in, and when: he is out there till he has.)
const GIVES = 0.5;
const ROOM_OVER = 5;
const COMES_IN = 8;
export const keepOnFloor = (
	way: Way,
	off: readonly boolean[],
	has: Has,
	out?: { m: number; k: number },
): void => {
	const inFrom = (ft: number, room: number): number =>
		ft >= room + GIVES ? ft : room + GIVES / (1 + (room + GIVES - ft) / GIVES);
	for (let m = 0; m < off.length; m++) {
		if (!off[m]) {
			continue;
		}
		for (const [k, xy] of way.entries()) {
			const x = xy[2 * m]!;
			const y = xy[2 * m + 1]!;
			if (Math.min(x, LONG - x, y, 50 - y) >= HANDLER_ROOM + GIVES) {
				continue;
			}
			let w = 0;
			for (let t = -ROOM_OVER; t <= ROOM_OVER; t++) {
				if (k + t >= 0 && k + t < way.length && has(k + t) === m) {
					w = Math.max(w, 1 - Math.abs(t) / (ROOM_OVER + 1));
				}
			}
			const room = ON_THE_FLOOR + (HANDLER_ROOM - ON_THE_FLOOR) * w;
			// (From where he is as it starts - the man out there, as he comes in.)
			const on = Math.max(
				0,
				Math.min(1, m === out?.m ? (k - out.k) / COMES_IN : k / ROOM_OVER),
			);
			const Y = y < 25 ? inFrom(y, room) : 50 - inFrom(50 - y, room);
			const X = x < LONG / 2 ? inFrom(x, room) : LONG - inFrom(LONG - x, room);
			xy[2 * m] = x + (X - x) * on;
			xy[2 * m + 1] = y + (Y - y) * on;
		}
	}
};

// ONCE THEY HAVE IT OVER HALF COURT IT STAYS OVER (Rule 10 IX): whoever has it
// from then on is over there with it, from a little before he gets it - nearer
// the line than GIVES more than that, the nearer the less he gets to it. (`from`:
// since they have it in play.) He may be over it just past the line, both feet of
// his (AT_LINE), if only as he throws it on. False if they go back there with it -
// or he would have to hurry to be over it by then (OUT_HURRY on top of how he
// goes, ft a tenth) - or are not well over it eight seconds after that, its tenths.
const BACK_FAR = 8;
const AT_LINE = 46;
const EIGHT = 78;
export const keepOver = (
	way: Way,
	off: readonly boolean[],
	has: Has,
	from = 0,
): boolean => {
	const over = (x: number) =>
		way.findIndex((xy, k) => k >= from && has(k) >= 0 && xy[2 * has(k)]! <= x);
	const well = over(OVER_HALF);
	if ((well < 0 ? way.length : well) - from > EIGHT) {
		return false;
	}
	const first = over(AT_LINE);
	if (first < 0) {
		return true;
	}
	for (let k = first; k < way.length; k++) {
		if (has(k) >= 0 && way[k]![2 * has(k)]! > OVER_HALF + BACK_FAR) {
			return false;
		}
	}
	const room = OVER_HALF - GIVES;
	for (let m = 0; m < off.length; m++) {
		if (!off[m]) {
			continue;
		}
		let was = 0;
		for (let k = first; k < way.length; k++) {
			const xy = way[k]!;
			const x = xy[2 * m]!;
			if (x <= room) {
				was = 0;
				continue;
			}
			let w = 0;
			for (let t = -TO_CATCH; t <= ROOM_OVER; t++) {
				const at = k + t;
				if (at >= first && at < way.length && has(at) === m) {
					w = Math.max(
						w,
						1 - Math.abs(t) / ((t < 0 ? TO_CATCH : ROOM_OVER) + 1),
					);
				}
			}
			const on = w * Math.min(1, (k - first) / ROOM_OVER);
			const by = (room + GIVES - GIVES / (1 + (x - room) / GIVES) - x) * on;
			if (was - by > OUT_HURRY) {
				return false;
			}
			was = by;
			xy[2 * m] = x + by;
		}
	}
	return true;
};

// HE THROWS IT IN FROM BEHIND THE LINE (Rule 8 III): both feet out there as he
// lets it go at k, and over it as he steps into it. An NBA man is, give or take
// a foot of tracking: as far on as it takes, all along his way out from where he
// got it (0) and back in. False if he is nowhere near it, or would have to hurry
// out there (OUT_HURRY on top of how he goes, ft a tenth). (Out there by the
// line he is at as he throws it - after a basket, the one behind him.) And but
// after a basket he throws it from where it was given to him, his feet about
// there till it is gone.
const LONG = 94;
const OUT_BY = 2;
const OUT_FAR = 9;
const OUT_HURRY = 0.8;
// (After a basket he is on his way out with it as he gets it: so much on top, and
// one in ten NBA men have thrown it in by then - 0.4 s after getting it a foot from
// the line, 1 s from 5 ft, 1.3 s from 7; 800 of them, SportVU.)
const BACK_OUT = 1.25;
const HIS_SPOT = 1.5;
export const throwsFromOut = (
	way: Way,
	m: number,
	k: number,
	made: boolean,
): boolean => {
	const X = way[0]![2 * m]!;
	const Y = way[0]![2 * m + 1]!;
	// (Not one still on his way out there with it, as off a free throw.)
	if (!made && (X < 0 || X > LONG || Y < 0 || Y > 50)) {
		let gx = 0;
		let gy = 0;
		for (const [j, xy] of way.entries()) {
			if (j <= k) {
				const dx = xy[2 * m]! - X;
				const dy = xy[2 * m + 1]! - Y;
				const on = 1 / (1 + Math.hypot(dx, dy) / HIS_SPOT) - 1;
				gx = dx * on;
				gy = dy * on;
			}
			const u = Math.max(0, 1 - Math.max(0, j - k) / (2 * COMES_IN));
			const w = u * u * (3 - 2 * u);
			xy[2 * m]! += gx * w;
			xy[2 * m + 1]! += gy * w;
		}
	}
	const x = way[k]![2 * m]!;
	const y = way[k]![2 * m + 1]!;
	const over = [-x, x - LONG, -y, y - 50];
	const line = made ? 1 : over.indexOf(Math.max(...over));
	const short = OUT_BY - over[line]!;
	if (short <= 0) {
		return true;
	}
	if (!inTime(short, k, made)) {
		return false;
	}
	const set = Math.max(1, k - 2);
	for (const [j, xy] of way.entries()) {
		const u =
			j <= set ? j / set : Math.max(0, 1 - Math.max(0, j - k) / (2 * COMES_IN));
		xy[2 * m + (line >> 1)]! +=
			(line % 2 ? 1 : -1) * short * u * u * (3 - 2 * u);
	}
	return true;
};
// (So far short of it, by k: sped up and slowed again over it, half as fast again
// at the most.)
const inTime = (short: number, k: number, made: boolean): boolean =>
	short <= OUT_FAR && k >= outBy(short, made);
const outBy = (short: number, made: boolean): number =>
	Math.max(3, Math.ceil(2 + (1.5 * short) / (made ? BACK_OUT : OUT_HURRY)));
// (After a basket, the soonest he throws it in, of where he has it, tenths.)
export const throwsBy = (x: number): number => outBy(OUT_BY - (x - LONG), true);
// After a basket, when he can throw it in from out there, from k on till `last`,
// the way he goes: not before he has had the time to get there.
export const outThere = (
	way: Way,
	m: number,
	k: number,
	last: number,
): number | undefined => {
	for (let j = k; j <= last; j++) {
		const short = OUT_BY - (way[j]![2 * m]! - LONG);
		if (short <= 0 || inTime(short, j, true)) {
			return j;
		}
	}
	return undefined;
};

// And NBA men stay in the lane past the count now and then, no whistle blown: a
// defender with nobody to guard over four seconds in 17-24 of their plays in 100,
// an attacker over five in 4-7 (900 plays, SportVU). But a man does clear his
// count: a step out of it, or up to somebody, and back. So whoever would be in it
// too long - an attacker STAYS_MOST, a defender ALONE_MOST (Rule 10 VI, VII) -
// takes that step where he is nearest to it in his last two seconds or so, no
// faster than STEP_OUT ft/s on top of how he goes: eased out to it and back again.
// (His count up before he has had the time for it since the play began, he hurries:
// as much as it takes, up to STEP_LATE.)
// (`so`: how long each has been in there by then.)
const ALONE_MOST = 30;
const FROM_ON = 10;
const STEP_OUT = 6;
const STEP_LATE = 10;
const STEP_LEAST = 8;
const PAUSE = 1;
export const clearCounts = (
	way: Way,
	off: readonly boolean[],
	has: Has,
	so: readonly number[],
): void => {
	const n = way.length - 1;
	const x = (k: number, m: number) => way[k]![2 * m]!;
	const y = (k: number, m: number) => way[k]![2 * m + 1]!;
	const apart = (k: number, a: number, b: number) =>
		Math.hypot(x(k, a) - x(k, b), y(k, a) - y(k, b));
	let over = 0;
	while (over <= n && !(has(over) >= 0 && x(over, has(over)) < OVER_HALF)) {
		over++;
	}
	// (The man on the ball may stand off him anywhere.)
	const onBall: number[] = [];
	for (let k = 0; k <= n; k++) {
		const h = has(k);
		let on = h < 0 ? (onBall.at(-1) ?? -1) : -1;
		for (let m = 0; h >= 0 && m < off.length; m++) {
			if (!off[m] && (on < 0 || apart(k, m, h) < apart(k, on, h))) {
				on = m;
			}
		}
		onBall.push(on);
	}
	// (From where he is then to where nobody would count: out of the lane, or,
	// a defender, by the nearest of theirs.)
	const step = (k: number, m: number): [number, number] => {
		if (toLeaveLane(x(k, m), y(k, m)) === 0 || onBall[k] === m) {
			return [0, 0];
		}
		const [ox, oy] = outOfLane(x(k, m), y(k, m), x(k, m), y(k, m));
		let to: [number, number] = [ox - x(k, m), oy - y(k, m)];
		for (let a = 0; !off[m] && a < off.length; a++) {
			if (off[a]) {
				const ft = apart(k, a, m);
				const u = Math.max(0, ft - WELL_WITHIN) / Math.max(ft, 1e-6);
				if (ft < ARMS_LENGTH) {
					return [0, 0];
				}
				if (u * ft < Math.hypot(to[0], to[1])) {
					to = [(x(k, a) - x(k, m)) * u, (y(k, a) - y(k, m)) * u];
				}
			}
		}
		return to;
	};
	for (let m = 0; m < off.length; m++) {
		const most = off[m] ? STAYS_MOST : ALONE_MOST;
		let since = over - (over === 0 ? (so[m] ?? 0) : 0);
		// (Nowhere to take it yet: as soon as there is, his count goes on till
		// then. Up to here it has been looked for.)
		let looked = 0;
		for (let k = over; k <= n; k++) {
			const now = step(k, m);
			if (now[0] === 0 && now[1] === 0) {
				since = k + 1;
				continue;
			}
			if (k - since < most) {
				continue;
			}
			let best: { j: number; h: number; by: [number, number] } | undefined;
			let least = Infinity;
			for (let j = Math.max(looked, since + FROM_ON); j <= k; j++) {
				const by = step(j, m);
				const ft = Math.hypot(by[0], by[1]);
				const h = Math.max(
					STEP_LEAST,
					Math.ceil((15 * ft) / STEP_LATE),
					Math.min(j - PAUSE, Math.ceil((15 * ft) / STEP_OUT)),
				);
				if (ft >= least || j - h - PAUSE < 0 || j + h + PAUSE > n) {
					continue;
				}
				let his = false;
				for (let t = j - h - PAUSE; t <= j + h + PAUSE; t++) {
					his ||= has(t) === m;
				}
				if (!his) {
					best = { j, h, by };
					least = ft;
				}
			}
			if (!best) {
				looked = k + 1;
				continue;
			}
			const { j, h, by } = best;
			for (let t = j - h - PAUSE; t <= j + h + PAUSE; t++) {
				const u = Math.min(1, (h + PAUSE - Math.abs(t - j)) / h);
				const w = u * u * (3 - 2 * u);
				way[t]![2 * m]! += by[0] * w;
				way[t]![2 * m + 1]! += by[1] * w;
			}
			k = j + PAUSE;
			since = k + 1;
			looked = 0;
		}
	}
};
