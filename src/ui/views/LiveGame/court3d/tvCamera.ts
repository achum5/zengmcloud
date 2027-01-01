import { broadcastFocus, type Cover, type Shot, WIDE_FROM } from "./camera.ts";
import { OWN_FRAMING, type Stand, standFrame } from "./cameraView.ts";
import type { CourtTimeline } from "./director.ts";
import { offenseAt } from "./evaluate.ts";
import { COURT_H, COURT_W, endX, rimX } from "./geometry.ts";
import { LINE_Y } from "./handshake.ts";
import { ballWatchedAt, deadBallAt, type Moment, playAhead } from "./scene.ts";

// THE MAN ON A BROADCAST'S GAME CAMERA. His camera never moves: it is stood
// at midcourt, up in the stands, and he turns it, tips it and zooms it to
// frame the play. So his shot is worked out the way he has it - in angles
// from where he stands: which way to turn for everybody to be in the
// picture, how far in he can be with all of them in it, how far to tip it.
//
// Where the camera stands and how far in it is come off four real NBA
// broadcasts, their cameras solved from the painted lines of the floor
// (December 2026: Charlotte's 15.5 degrees down to the middle of the floor,
// the Warriors' and the Lakers' 16.5, the Clippers' 19): with the offense
// set, a slice 40 to 53 ft wide where he looks, 26 ft from midcourt - the
// baseline just inside the picture's edge; 64 to 71 with the men strung out
// up the floor. And tipped so that the floor is in the lower half of the
// picture, the far sideline 42 to 50% of the way down it, the near one at 93
// to 97, behind the score bug where that is: over the floor the crowd, under
// it the heads of the front rows and no more.
//
// How wide a slice of the floor (feet, across the middle of it from where
// he stands): as far in as he goes on a set, coming up the floor, at the
// line, on the tip - and as far out as he ever goes for all of them.
const RUN_WIDTH = 58;
const LINE_WIDTH = 38;
const TIP_WIDTH = 44;
const MOST_WIDTH = 70;
// A picture less wide for its height than a broadcast's (a phone's, one of
// several games at once) shows no more floor up and down for being taller,
// only crowd: he is in closer on it, so much of the way to the men as big in
// it as on a broadcast's.
const BROADCAST = 16 / 9;
const CLOSER = 0.5;
// AND HE LEAVES HIS ZOOM ALONE. As far in or out as he is, he stays, till
// somebody is all but out of the picture (this much room left beside him, a
// share of it), or he is this many times wider than he need be: then once,
// all the way to where he wants it. Following the men's every step in and out
// instead, the picture was never still.
const HELD_ROOM = 0.015;
const HELD_WIDE = 1.22;
// Room left at the picture's edges (a share of it): beside the men, and
// beside the ball, which never leaves it; over the board or the men's
// heads; under their feet, if it can't be kept over the score bug.
const SIDE_ROOM = 0.05;
const BALL_ROOM = 0.1;
const HEAD_ROOM = 0.045;
const FOOT_ROOM = 0.03;
// The near sideline this far down the picture - and no further under the
// bug's top edge than this - where there is room over the men for it.
const LINE_DOWN = 0.93;
const LINE_UNDER_BUG = 0.05;
// The basket, as it has to be in the picture: out to the baseline's far
// side of the board, and up to the board's top.
const END_X = COURT_W + 1;
const BOARD = { x: COURT_W - 4, y: COURT_H / 2, z: 13.3 };
const MAN_TALL = 7.2;
// Past half court (feet) the ball starts to bring the shot round to the
// basket, and how much further on it is all the way there.
const SET_OVER = 16;
// How far in toward the middle of the men he looks from the play itself.
const PLAY_SHARE = 0.65;

// WHAT HE IS FRAMING: the offense going at this rim (along the floor; none for
// no offense, the game over), a free throw or the tip.
type Framing = { attack?: number; at?: "line" | "tip" };
// ONE SHOT INTO THE NEXT. The last free throw in, the ball the other side's, the
// game over: what he is framing is another thing from one moment to the next, and
// he goes over to it as an operator does, easing his camera round and out as play
// starts up again - not there in half a second. So much of each he still has
// (`w`, 0 to 1), as of `t`.
export type TvOver = { t: number; of: (Framing & { w: number })[] };
// (How long that takes him, ms - and the game gone on further than this since he
// last had it in his picture, he is there already: a cut.)
const OVER_MS = 1600;
const OVER_GAP_MS = 400;
export const goingOver = (
	now: Framing,
	t: number,
	was: TvOver | undefined,
): TvOver => {
	if (!was || t < was.t || t - was.t > OVER_GAP_MS) {
		return { t, of: [{ ...now, w: 1 }] };
	}
	const by = (t - was.t) / OVER_MS;
	const same = (f: Framing) => f.attack === now.attack && f.at === now.at;
	const of = was.of.flatMap((f) => {
		const w = same(f) ? Math.min(1, f.w + by) : f.w - by;
		return w > 0 ? [{ ...f, w }] : [];
	});
	if (!was.of.some(same)) {
		of.push({ ...now, w: by });
	}
	return { t, of };
};

export type TvPlay = Framing & {
	// Everybody on the floor (and nobody off it), and the ball.
	men: readonly { x: number; y: number }[];
	ball: { x: number; y: number };
	// Who the shot is on along the floor (see broadcastFocus), and where the
	// ball is going (see playAhead).
	focus: { x: number };
	ahead: number;
	// What he was framing till now, still going over from it (none: all there).
	over?: TvOver;
	// The game run through, too quick to go with anybody (see lapse.ts): as much
	// of the floor as he ever has - or, all but over, on to where the ball is as
	// it is (along the floor).
	through?: { lands?: number };
};

// THE GAME RUN THROUGH, he all but leaves his camera alone too: turned with the
// ball from end to end no further than it takes to have it in the picture, this
// much of half of it to a side of where he looks. (How far over from the middle
// of the floor, a share of how far the ball is.)
const THROUGH_SIDE = 0.86;
export const throughLean = (width: number): number =>
	Math.max(0, 1 - ((width / 2) * THROUGH_SIDE) / (COURT_W / 2 - endX(0)));

const ease = (u: number) => {
	const v = Math.min(1, Math.max(0, u));
	return v * v * (3 - 2 * v);
};
const between = (x: number, a: number, b: number) =>
	Math.min(Math.max(a, b), Math.max(Math.min(a, b), x));

// Where he looks and how wide, as the operator's shot (see camera.ts
// operate): the point he looks at always on the line along the middle of the
// floor from where he stands (the picture tipped up and down by how high
// over it), so easing from one shot to the next turns, tips and zooms the
// camera and nothing else.
export const tvShot = (
	play: TvPlay,
	st: Stand,
	end: number,
	lens: number,
	aspect: number,
	bug?: Cover,
	// How far in he was, in this same shot (what it said last: `half`).
	was?: number,
): Shot & { half: number } => {
	const { men, ball, through } = play;
	const frame = standFrame(st, end);
	const { pos, mid } = frame;
	// The way to a point: how far off straight ahead, and how far down, each
	// for every foot out (tangents: as the picture itself is laid out).
	const turn = (x: number, y: number) =>
		Math.atan2(frame.along(x, y), Math.max(1, frame.out(x, y)));
	const down = (x: number, y: number, z: number) =>
		Math.atan2(
			pos.z - z,
			Math.hypot(frame.along(x, y), Math.max(1, frame.out(x, y))),
		);
	const closer = Math.min(1, aspect / BROADCAST) ** CLOSER;
	const halfOf = (width: number) =>
		Math.atan((width * closer) / lens / 2 / mid);

	const ballTurn = turn(ball.x, ball.y);
	const head = down(COURT_W / 2, 0, MAN_TALL);

	// What one of them asks of him: how far in (and how little of it he can do
	// with), and from how far in he is which way, and how far tipped.
	const framing = ({ attack, at }: Framing) => {
		const dir = attack !== undefined && attack > COURT_W / 2 ? 1 : -1;
		const endward = (x: number) => (dir > 0 ? x : COURT_W - x);
		const set =
			attack === undefined
				? 0
				: at === "line"
					? 1
					: ease((endward(ball.x) - COURT_W / 2) / SET_OVER);

		// Everybody who has to be in it (at the line, only those round the lane).
		let lo = Infinity;
		let hi = -Infinity;
		let sum = 0;
		let n = 0;
		let low = -Infinity;
		const take = (x: number, y: number) => {
			const a = turn(x, y);
			lo = Math.min(lo, a);
			hi = Math.max(hi, a);
		};
		for (const m of men) {
			if (at === "line" && endward(m.x) < COURT_W - 24) {
				continue;
			}
			take(m.x, m.y);
			low = Math.max(low, down(m.x, m.y, 0));
			sum += turn(m.x, m.y);
			n += 1;
		}
		if (attack !== undefined || n === 0) {
			take(ball.x, ball.y);
		}
		const middle = n > 0 ? sum / n : ballTurn;
		// On a set, the basket and the baseline behind it too - more and more as
		// the ball comes up to it.
		if (set > 0) {
			const end = turn(dir > 0 ? END_X : COURT_W - END_X, COURT_H / 2);
			lo -= Math.max(0, lo - end) * set;
			hi += Math.max(0, end - hi) * set;
		}

		// How far in: as far as a real one goes, out for all of them to be in it -
		// and for the men's feet and the top of the board both to be.
		const least =
			at === "line"
				? LINE_WIDTH
				: at === "tip"
					? TIP_WIDTH
					: RUN_WIDTH + (st.width - RUN_WIDTH) * set;
		const board = down(
			dir > 0 ? BOARD.x : COURT_W - BOARD.x,
			COURT_H / 2,
			BOARD.z,
		);
		const top = head + (board - head) * set;
		const tall = Math.max(0, low - top);
		const halfFor = (side: number) =>
			between(
				Math.max(
					(hi - lo) / 2 / (1 - 2 * side),
					Math.atan(
						(Math.tan(tall / 2) * aspect) / (1 - HEAD_ROOM - FOOT_ROOM),
					),
				),
				halfOf(least),
				halfOf(MOST_WIDTH),
			);

		// Which way: on the play and on ahead of it, no further round than leaves
		// all of them in it - or, too strung out for that, somewhere among them -
		// and never the ball out of it.
		const lookFor = (half: number) => {
			const play0 = turn(play.focus.x, ball.y);
			const lead = turn(play.ahead, COURT_H / 2) - turn(ball.x, COURT_H / 2);
			const want =
				attack === undefined
					? middle
					: play0 * PLAY_SHARE + middle * (1 - PLAY_SHARE) + lead * (1 - set);
			const room = half * (1 - 2 * SIDE_ROOM);
			const look = between(want, hi - room, lo + room);
			if (attack === undefined) {
				return look;
			}
			const keep = half * (1 - 2 * BALL_ROOM);
			return between(look, ballTurn - keep, ballTurn + keep);
		};
		return {
			wants: halfFor(SIDE_ROOM),
			needs: halfFor(HELD_ROOM),
			lookFor,
			top,
			floor: attack !== undefined,
		};
	};
	const all = (
		play.over?.of ?? [{ attack: play.attack, at: play.at, w: 1 }]
	).map((f) => ({ ...framing(f), w: ease(f.w) }));
	const sum = all.reduce((s, f) => s + f.w, 0);
	// (So much of each of them.)
	const mixed = (of: (f: (typeof all)[number]) => number) =>
		all.reduce((s, f) => s + of(f) * (f.w / sum), 0);

	const wants = through
		? halfOf(through.lands === undefined ? MOST_WIDTH : st.width)
		: mixed((f) => f.wants);
	const half =
		!through &&
		was !== undefined &&
		was >=
			Math.min(
				wants,
				mixed((f) => f.needs),
			) &&
		was <= wants * HELD_WIDE
			? was
			: wants;

	let look: number;
	if (through) {
		const over =
			through.lands ??
			COURT_W / 2 +
				(ball.x - COURT_W / 2) * throughLean((MOST_WIDTH * closer) / lens);
		const side = Math.abs(turn(END_X, COURT_H / 2)) - half;
		look = between(turn(over, COURT_H / 2), -side, side);
	} else {
		look = mixed((f) => f.lookFor(half));
	}

	// How far tipped: the near sideline at the foot of the picture, the bug
	// over it and the seats and not over the play; tipped down no further than leaves
	// the top of the board in the picture, nor up so far the lowest man's
	// feet are out of it.
	const f = 1 / (2 * Math.tan(half)); // (picture widths)
	const cy = aspect < WIDE_FROM ? OWN_FRAMING.narrow : OWN_FRAMING.wide;
	// How far down the camera itself points for something `d` down to be this
	// share of the way down the picture.
	const tipFor = (d: number, share: number) =>
		d - Math.atan((share - cy) / (f * aspect));
	const line = Math.atan2(pos.z, frame.edge / Math.cos(look));
	const tip = mixed(({ top, floor }) =>
		Math.max(
			Math.min(
				tipFor(
					line,
					bug ? Math.min(LINE_DOWN, bug.y0 + LINE_UNDER_BUG) : LINE_DOWN,
				),
				tipFor(top, HEAD_ROOM),
			),
			floor ? tipFor(down(ball.x, ball.y, 0), 1 - FOOT_ROOM) : -Infinity,
		),
	);

	const along = Math.tan(look) * mid;
	const flat = Math.hypot(along, mid);
	const z = pos.z - Math.tan(tip) * flat;
	return {
		...frame.at(along, mid),
		z,
		width: 2 * Math.hypot(flat, pos.z - z) * Math.tan(half),
		loose: true,
		half,
	};
};

// HOW MUCH OF WHAT IS IN FRONT OF HIM IS EVER IN IT: so far out past the near
// sideline (feet, along the floor), whatever he frames as above - at the foot
// of the picture, in the corner of it that is turned back to him, out at
// either end of the floor. (So as many of the rows in front of him are there
// as it takes, and never one more or less from frame to frame.)
export const tvFoot = (
	st: Stand,
	lens: number,
	aspect: number,
	bug?: Cover,
): number => {
	const { pos, mid, edge } = standFrame(st, 1);
	const closer = Math.min(1, aspect / BROADCAST) ** CLOSER;
	const cy = aspect < WIDE_FROM ? OWN_FRAMING.narrow : OWN_FRAMING.wide;
	const share = bug ? Math.min(LINE_DOWN, bug.y0 + LINE_UNDER_BUG) : LINE_DOWN;
	const end = Math.atan((END_X - COURT_W / 2) / mid);
	let foot = 0;
	for (const width of [st.width, MOST_WIDTH]) {
		const across = (width * closer) / lens / 2 / mid;
		// (As far round as he goes: the ball in the corner, the baseline behind
		// it halfway in from the picture's edge.)
		const look = Math.max(0, end - Math.atan(across) / 2);
		// (As the picture is laid out: for every foot out along the way he
		// points, so much down it.)
		const tall = (2 * across) / aspect;
		const tip =
			Math.atan2(pos.z, edge / Math.cos(look)) - Math.atan((share - cy) * tall);
		const low = (1 - cy) * tall;
		const out =
			(Math.cos(tip) - low * Math.sin(tip)) * Math.cos(look) -
			across * Math.sin(look);
		const down = Math.sin(tip) + low * Math.cos(tip);
		foot = Math.max(foot, edge - (pos.z * out) / down);
	}
	return foot;
};

// What he has to frame, at a moment of the game. (`span`: the handshake
// line after a college game, once it forms up - the two ends of it.)
export const tvPlayAt = (
	moment: Moment,
	tl: CourtTimeline,
	span: { lo: number; hi: number } | undefined,
	through?: TvPlay["through"],
	// What he was framing as of the last of these, in this same shot.
	was?: TvOver,
): TvPlay => {
	const { ball } = moment;
	const play = {
		ball,
		through,
		focus: broadcastFocus(moment),
		ahead: playAhead(tl, moment.t),
	};
	if (span) {
		return {
			...play,
			men: [
				{ x: span.lo, y: LINE_Y },
				{ x: span.hi, y: LINE_Y },
			],
		};
	}
	if (through) {
		return { ...play, men: [] };
	}
	const now = {
		// (The game over, the men alone.)
		attack:
			ballWatchedAt(tl, moment.t) > 0.5
				? rimX(offenseAt(tl, moment.t))
				: undefined,
		at: deadBallAt(tl, moment.t),
	};
	return {
		...play,
		...now,
		men: moment.players.filter((p) => p.y > -1.5 && p.y < COURT_H + 1.5),
		over: goingOver(now, moment.t, was),
	};
};
