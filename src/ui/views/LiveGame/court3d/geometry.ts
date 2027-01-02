import { type CourtMarks, PRO_MARKS } from "../../../../common/courtMarks.ts";
import { COURT_H, COURT_W, RIM_INSET } from "../courtSpots.ts";

// The 3D court lives in the same world as the 2D court - feet, x along the
// 94ft length, y across the 50ft width, display team 0 (away) attacking the
// LEFT rim and 1 (home) the RIGHT - plus z, the height off the floor.
export { COURT_H, COURT_W };

export type Side = 0 | 1;
export type Pt = { x: number; y: number };
export type Pt3 = { x: number; y: number; z: number };

export const RIM_Z = 10;
export const RIM_R = 0.75;
// A basketball is 9.4 inches across.
export const BALL_R = 0.39;
// WHERE A WRIST IS WITH ITS HAND ON THE IRON: this far out from the middle of
// the ring, out in front of it, and this far under it, the hand up and in over
// it from there (see ironHands.ts).
export const LIP_R = RIM_R + 0.14;
export const LIP_DOWN = 0.24;

export const other = (t: Side): Side => (t === 0 ? 1 : 0);

// THE BASKETS SWITCH AT HALFTIME. NBA rule 4, section I: the visitors pick
// the basket they attack in the first half, the teams change baskets for the
// second half, and every overtime counts as more of the second half. So in
// the first half the visitors (display team 0) attack the LEFT rim, the end
// their own bench is at, and the home team the right; from the second half
// on the other way round - each defending in front of its own bench, as
// visitors pick it to be at the end of a game. The benches, the table and
// the building stay where they are.
//
// Staged a part at a time, every part in the second half is staged with the
// baskets switched (see the director's playsHere), and the picture of a
// moment on from it drawn so (see switchedAt): what is worked out from
// which end a team attacks goes by `attacks`, the end it is.
//
// WHICH BENCH IS THE HOME TEAM'S goes by the building (see bowlData.ts's
// homeBench): the Celtics sit at the left one as seen on TV, the Bulls at the
// right. Where they sit at the left (`homeLeft`), the baskets go with the
// benches: the visitors attack the right rim, the end theirs is at, in the
// first half.
let switched = false;
let homeLeft = false;
export const basketsSwitched = (): boolean => switched;
// What a game staged so far says of its ends: when its second half begins, if
// it has got there, and whether the home team's bench is the left one.
export type Ends = { switchedFrom?: number; homeLeft?: boolean };
// What f works out, the home team's bench the left one or not, in the second
// half or not.
export const withEnds = <T>(left: boolean, second: boolean, f: () => T): T => {
	const was = switched;
	const wasLeft = homeLeft;
	switched = second !== left;
	homeLeft = left;
	try {
		return f();
	} finally {
		switched = was;
		homeLeft = wasLeft;
	}
};
// Whether each team attacks the other basket than the one named for it (the
// visitors the left, the home team the right) at t, in a game staged so far.
export const switchedAt = (tl: Ends, t: number): boolean =>
	(tl.switchedFrom !== undefined && t >= tl.switchedFrom) !==
	(tl.homeLeft === true);
// What f works out of a game at t: its benches and baskets as they are then.
export const withEndsAt = <T>(tl: Ends, t: number, f: () => T): T =>
	withEnds(
		tl.homeLeft === true,
		tl.switchedFrom !== undefined && t >= tl.switchedFrom,
		f,
	);
// (And of one part of it still being staged, all of it in the one half.)
export const withEndsOf = <T>(tl: Ends, f: () => T): T =>
	withEnds(tl.homeLeft === true, tl.switchedFrom !== undefined, f);
// The end a display team's bench is at (0 the left, 1 the right) - and, the
// other way round, the team whose bench is at an end.
export const benchEnd = (t: Side): Side => (homeLeft ? other(t) : t);
// The end a display team attacks (0 the left, 1 the right), and that end's
// rim.
export const attacks = (t: Side): Side => (switched ? other(t) : t);
export const endX = (end: Side): number =>
	end === 0 ? RIM_INSET : COURT_W - RIM_INSET;

// The rim a display team attacks, and which way along x that is.
export const rimX = (t: Side): number => endX(attacks(t));
export const attackDir = (t: Side): 1 | -1 => (attacks(t) === 1 ? 1 : -1);
// THE RIM A TEAM ATTACKS AT A MOMENT OF A GAME, from the game itself. What is
// worked out about a man at a moment - which way he faces with the ball - is
// kept for the frames that show it, and is worked out as often as not between
// frames, ahead of them (see evaluate.ts nextStepAhead, scene.ts cutAhead),
// where nobody has the baskets switched: going by `attacks` there, all
// through the second half he was turned to the hoop he defends, and stood
// dribbling with his back to the play till that ran out. So nothing kept by
// the moment goes by `attacks`. (Only while a part is still being laid out,
// not told yet when they switched, does it go by them as they are set.)
export const rimXAt = (tl: Ends, t: Side, at: number): number =>
	endX(
		(
			tl.switchedFrom === undefined && !tl.homeLeft
				? switched
				: switchedAt(tl, at)
		)
			? other(t)
			: t,
	);
// How far from the baseline he is, at the end team t attacks.
export const depthOf = (t: Side, p: Pt): number =>
	attacks(t) === 0 ? p.x : COURT_W - p.x;
export const rimPt = (t: Side, dz = 0): Pt3 => ({
	x: rimX(t),
	y: COURT_H / 2,
	z: RIM_Z + dz,
});

// A point given as depth from the attacked baseline and position across.
export const spot = (t: Side, depth: number, across: number): Pt => ({
	x: attacks(t) === 0 ? depth : COURT_W - depth,
	y: across,
});

export const dist = (a: Pt, b: Pt): number => Math.hypot(a.x - b.x, a.y - b.y);

// Keep a man in play inside the lines, feet and all: along the sideline as
// deep in the corner as a shooter stands, and as far in from the baseline.
export const SIDELINE_GAP = 1.6;
export const inPlayX = (x: number): number =>
	Math.min(COURT_W - SIDELINE_GAP, Math.max(SIDELINE_GAP, x));
export const inPlayY = (y: number): number =>
	Math.min(COURT_H - SIDELINE_GAP, Math.max(SIDELINE_GAP, y));
export const inPlay = (p: Pt): Pt => ({ x: inPlayX(p.x), y: inPlayY(p.y) });
// (Any spot the play sends a man to is one he could have the ball on. Off the
// floor is only for who throws it in - see THROWS_FROM - and who is not
// playing.)
export const clampPt = inPlay;

// Where a defender stands against his man: a step toward the rim he protects,
// pinched toward the middle of the floor.
export const guardSpot = (offense: Side, man: Pt, gap = 0.3): Pt => ({
	x: man.x + (rimX(offense) - man.x) * gap,
	y: man.y + (COURT_H / 2 - man.y) * 0.25,
});

// The scorer's table and the two benches sit along the far sideline, so a
// substitution or a huddle walks toward the camera's back wall.
export const TABLE: Pt = { x: COURT_W / 2, y: -2.2 };

// The scorer's table, along the middle of the far side (feet along the
// floor): 29 feet of it, as at a real one.
export const TABLE_X0 = 32.5;
export const TABLE_X1 = COURT_W - TABLE_X0;
// (Its front, and how deep and how high it is.)
export const TABLE_Y = -5;
export const TABLE_D = 2.2;
export const TABLE_H = 2.7;
// Each team's bench runs from a few courtside seats short of the table out
// toward its end of the floor - its far end a little past the baseline, as
// on TV - and every player not on the floor sits in a chair of his own
// (see benchChairs.ts).
export const BENCH_SEATS = 15;
export const SEAT_GAP = 2;
export const BENCH_LEN = BENCH_SEATS * SEAT_GAP + 0.6;
// (Its end nearest the table, this far along the floor from its baseline:
// its far chair no further out than a man can be stepped to - see stepper's
// finish.)
export const BENCH_END = 26.4;
export const BENCH_Y = -8.6;
export const benchStart = (t: Side): number =>
	benchEnd(t) === 0 ? BENCH_END - BENCH_LEN : COURT_W - BENCH_END;
export const seatSpot = (t: Side, i: number): Pt => ({
	x: benchStart(t) + 0.78 + Math.min(i, BENCH_SEATS - 1) * SEAT_GAP,
	y: BENCH_Y + 0.9,
});
// ON HIS FEET AT HIS CHAIR, he is out in front of it: a man gets up over his
// feet, and they are on the floor ahead of the seat - this far from where his
// hips are sat (feet), the backs of his legs clear of its front edge.
export const CHAIR_STEP = 1.38;
export const standSpot = (seat: Pt): Pt => ({
	x: seat.x,
	y: seat.y + CHAIR_STEP,
});
// The middle of its coaching box: where the coach paces, and his huddle.
export const benchX = (t: Side): number =>
	benchEnd(t) === 0 ? 18 : COURT_W - 18;

// THE SEATS BESIDE THE TABLE, between it and each bench, facing the floor:
// the front row's (the floor under the middle of each), from its left end -
// centred in the space, however many chairs that wide (feet) fit.
export const FLOOR_CHAIR = 2.05;
export const BESIDE_Y = BENCH_Y + 0.6;
export const BESIDE_W = TABLE_X0 - BENCH_END - 1.6;
export const besideX0 = (side: Side): number =>
	(side === 0 ? BENCH_END : TABLE_X1) + 0.8;
export const besideSeats = (side: Side): Pt[] => {
	const n = Math.floor(BESIDE_W / FLOOR_CHAIR);
	const first =
		besideX0(side) + (BESIDE_W - n * FLOOR_CHAIR) / 2 + FLOOR_CHAIR / 2;
	return Array.from({ length: n }, (_, k) => ({
		x: first + k * FLOOR_CHAIR,
		y: BESIDE_Y,
	}));
};
// The broadcast's sideline reporter works from the one of them next to the
// home bench: nobody else sits in it.
export const reporterSeat = (): Pt =>
	homeLeft ? besideSeats(0)[0]! : besideSeats(1).at(-1)!;

// Checking in: down on a knee in front of the scorer's table, on his own
// team's half of it, the next man along beside him - got to from his chair
// round the end of the table.
export const CHECK_IN_Y = -3.6;
export const checkInSpot = (t: Side, k: number): Pt => ({
	x: COURT_W / 2 + (benchEnd(t) === 0 ? -1 : 1) * (4.5 + Math.min(k, 3) * 2.3),
	y: CHECK_IN_Y,
});
// The point `u` of the way along a path (0 to 1), at an even pace.
export const pathAt = (path: Pt[], u: number): Pt => {
	let len = 0;
	for (let n = 1; n < path.length; n++) {
		len += Math.hypot(path[n]!.x - path[n - 1]!.x, path[n]!.y - path[n - 1]!.y);
	}
	let along = Math.max(0, Math.min(1, u)) * len;
	for (let n = 1; n < path.length; n++) {
		const a = path[n - 1]!;
		const b = path[n]!;
		const l = Math.hypot(b.x - a.x, b.y - a.y);
		if (along <= l || n === path.length - 1) {
			const v = l > 0 ? Math.min(1, along / l) : 1;
			return { x: a.x + (b.x - a.x) * v, y: a.y + (b.y - a.y) * v };
		}
		along -= l;
	}
	return { ...path[0]! };
};
// (Out in front of his chair first, clear of the knees of the men sat along
// the bench - this far out from where a man sits, feet - and along in
// front of them, not through them.)
export const BENCH_LANE = 3;
export const benchLaneY = (): number => BENCH_Y + 0.9 + BENCH_LANE;
// (And round the end of the table, along in front of the men down there
// already - to this far out in front of his place, feet, and down into it: a
// foot back, and that knee to the floor.)
export const CHECK_IN_FRONT = 1.3;
export const checkInPath = (seat: Pt, t: Side, k: number): Pt[] => {
	const corner = {
		x: benchEnd(t) === 0 ? TABLE_X0 - 0.8 : TABLE_X1 + 0.8,
		y: -4.4,
	};
	const spot = checkInSpot(t, k);
	const front = CHECK_IN_Y + CHECK_IN_FRONT;
	return [
		seat,
		{ x: seat.x, y: Math.max(seat.y, benchLaneY()) },
		corner,
		{ x: corner.x, y: front },
		{ x: spot.x, y: front },
		spot,
	];
};
// The way between a man's chair and a spot out on the floor, from the
// floor end (the spot itself left out): on the line between the two as far
// as the lane in front of the bench - no further along than the end of the
// scorer's table, and round it, up to the sideline, not along in front of
// the men down at the table - along the lane to in front of his chair, and
// back to where he is on his feet at it (`stood`).
export const benchWay = (
	seat: Pt,
	spot: Pt,
	t: Side,
	stood = standSpot(seat),
): Pt[] => {
	const lane = benchLaneY();
	const front = { x: seat.x, y: Math.max(seat.y, lane) };
	const way: Pt[] = [];
	if (spot.y > lane && lane > seat.y) {
		const left = benchEnd(t) === 0;
		const corner = left ? TABLE_X0 - 0.8 : TABLE_X1 + 0.8;
		const u = (spot.y - lane) / (spot.y - seat.y);
		const x = spot.x + (seat.x - spot.x) * u;
		const cross = {
			x: left ? Math.min(x, corner) : Math.max(x, corner),
			y: lane,
		};
		// (Past the table, where his line would be: in front of the men down
		// there - see checkInPath - or nearer.)
		const past = left ? spot.x > corner : spot.x < corner;
		const v = (corner - cross.x) / (spot.x - cross.x);
		if (past && lane + (spot.y - lane) * v < CHECK_IN_Y + CHECK_IN_FRONT) {
			way.push({ x: corner, y: Math.min(0, spot.y) });
		}
		if (Math.abs(cross.x - front.x) > 0.3) {
			way.push(cross);
		}
	}
	if (front.y - seat.y > 0.3) {
		way.push(front);
	}
	way.push(stood);
	return way;
};
export const HUDDLE_Y = 1.6;
export const huddleSpots = (t: Side): Pt[] => {
	const cx = benchX(t);
	return [0, 1, 2, 3, 4].map((i) => {
		const a = (i / 5) * Math.PI * 2 + 0.4;
		return { x: cx + Math.cos(a) * 2.6, y: HUDDLE_Y + Math.sin(a) * 1.7 };
	});
};
// A break, the way the NBA has it: the five sat on chairs set out in front
// of their bench, in a shallow arc (round from HUDDLE_ROUND feet out) - the
// middle one just in off the sideline - the coach down on a knee in front of
// them (HUDDLE_COACH feet out from the middle chair). Each chair turned in
// toward a point a little out past him (huddleFace) - and the man in it
// looking that way: turned right in to the coach, the five stood up in
// front of their chairs were in each other. Where each chair has a man's
// hips as he sits in it.
export const HUDDLE_GAP = 2.8;
const HUDDLE_ROUND = 9;
const HUDDLE_COACH = 3.65;
const HUDDLE_FACE = 5.6;
const HUDDLE_IN = 0.9;
export type Chair = Pt & { yaw: number };
export const huddleCoach = (t: Side): Pt => ({
	x: benchX(t),
	y: HUDDLE_IN + HUDDLE_COACH,
});
export const huddleFace = (t: Side): Pt => ({
	x: benchX(t),
	y: HUDDLE_IN + HUDDLE_FACE,
});
export const huddleChairs = (t: Side): Chair[] => {
	const cx = benchX(t);
	const a = HUDDLE_GAP / HUDDLE_ROUND;
	const f = huddleFace(t);
	return [-2, -1, 0, 1, 2].map((k) => {
		const x = cx + HUDDLE_ROUND * Math.sin(k * a);
		const y = HUDDLE_IN + HUDDLE_ROUND * (1 - Math.cos(k * a));
		return { x, y, yaw: Math.atan2(f.y - y, f.x - x) };
	});
};
// And the rest of them up off the bench, stood round them: one behind each
// chair, one round each end of the row, and a second row behind, looking in
// between those in front - nearest the middle first.
const BEHIND_CHAIR = 1.7;
export const behindChair = (c: Chair): Pt => ({
	x: c.x - Math.cos(c.yaw) * BEHIND_CHAIR,
	y: c.y - Math.sin(c.yaw) * BEHIND_CHAIR,
});
export const huddleFlanks = (t: Side): [Pt, Pt] => {
	const cx = benchX(t);
	// (The one nearer the table first.)
	const s = benchEnd(t) === 0 ? 1 : -1;
	return [
		{ x: cx + s * 7.8, y: 4 },
		{ x: cx - s * 7.8, y: 4 },
	];
};
// (And where a man on into the game straight from it waits, off the end of the
// row, out of the way of the five as they go: see the director's outOfHuddle.)
export const huddleExits = (t: Side): [Pt, Pt] => {
	const cx = benchX(t);
	const s = benchEnd(t) === 0 ? 1 : -1;
	return [
		{ x: cx + s * 9.1, y: -0.7 },
		{ x: cx - s * 9.1, y: -0.7 },
	];
};
export const huddleSecondRow = (t: Side): Pt[] =>
	(
		[
			[1.8, -2.75],
			[5.2, -1.8],
			[3.5, -3],
		] as const
	).flatMap(([dx, y]) => [
		{ x: benchX(t) - dx, y },
		{ x: benchX(t) + dx, y },
	]);

// Free throw alignment, by depth from the shooting team's baseline: the
// defense takes the spaces nearest the rim, the offense the spaces between.
export const FT_LINE_DEPTH = 19;
// The line is two inches wide, the near edge 15 feet from the glass.
export const FT_LINE_WIDTH = 2 / 12;
// The shooter toes the line from behind it: his front foot, out in front of
// him with the ball low on his dribble, a couple of inches short of it (a
// tall man's longer stride too).
export const FT_SHOOTER_DEPTH = FT_LINE_DEPTH + FT_LINE_WIDTH + 1.58;
// The lane spaces up each side of the lane (see courtMarks.ts: an NBA floor
// lines up below the block and above it, a college one above it). A man in
// one stands side on to the lane, his toes just short of its line: NBA men
// on film 0.8 to 1.6 feet out from it, ours had stood near two.
export const LANE_SPACES = PRO_MARKS.laneSpaces;
const LANE_OUT = 1.6;
const laneSpot = (
	space: number,
	side: 1 | -1,
	m: CourtMarks = PRO_MARKS,
): [number, number] => [
	m.laneStands[space]!,
	25 + side * (m.laneHalf + LANE_OUT),
];
// Which way a man on the lane faces, stood in his space: in across the lane,
// turned toward the rim only so much (LANE_TURN of the way) - his head comes
// round to the ball. (NBA men on the lane on film: hips square to the lane
// line 0 to 5 degrees off toward the baseline down by the block, 5 to 10 a
// space up, 12 to 18 two up - about a third of the way round to the rim.
// Ours faced the rim square, and in between free throws the shooter.)
const LANE_TURN = 0.3;
export const laneFacing = (t: Side, at: Pt): Pt => {
	const depth = depthOf(t, at);
	return spot(t, depth - LANE_TURN * (depth - RIM_INSET), COURT_H / 2);
};
const ftDefense = (m: CourtMarks): [number, number][] => [
	laneSpot(0, -1, m),
	laneSpot(0, 1, m),
	laneSpot(2, -1, m),
];
const ftOffense = (m: CourtMarks): [number, number][] => [
	laneSpot(1, 1, m),
	laneSpot(1, -1, m),
];
// About how long the officials can take to get to where the game next
// wants them (ms) - they run there (see crew.ts) - for whatever waits on
// one: the ball handed to the shooter at the line.
export const OFFICIALS_SETTLE = 4000;
// And from a foul's whistle till all three are where they belong for the
// free throws, the one who called it done telling the table (ms; see
// forTheLine in officialsPlan.ts): the shooter is not given the ball before.
export const CREW_AT_LINE = 7600;

// The official who hands the shooter the ball - the lead, under the basket
// - stands in the lane just in front of the rim, and holds it out toward
// the line.
export const FT_OFFICIAL: [number, number] = [5.2, 25.4];
export const ftOfficialBall = (t: Side): Pt3 => ({
	...spot(t, FT_OFFICIAL[0] + 0.85, FT_OFFICIAL[1]),
	z: 3.6,
});
// Over a break the three of them stand together by the table, out of the
// way of the huddles - and at a timeout the one in the middle holds the
// ball, out in front of him toward where it goes back in from, till it is
// given to the man who takes it out.
export const BREAK_OFFICIALS: [Pt, Pt, Pt] = [
	{ x: COURT_W / 2 - 2.4, y: 3.2 },
	{ x: COURT_W / 2 + 2.4, y: 3.2 },
	{ x: COURT_W / 2, y: 4.5 },
];
export const OFFICIAL_BALL_Z = 3.6;
export const breakOfficialBall = (toward: Pt): Pt3 => {
	const o = BREAK_OFFICIALS[2];
	const d = Math.hypot(toward.x - o.x, toward.y - o.y) || 1;
	return {
		x: o.x + ((toward.x - o.x) / d) * 0.85,
		y: o.y + ((toward.y - o.y) / d) * 0.85,
		z: OFFICIAL_BALL_Z,
	};
};
// Whether a point is the ball in his hands there.
export const atBreakOfficial = (p: Pt | Pt3): boolean =>
	"z" in p &&
	Math.abs(p.z - OFFICIAL_BALL_Z) < 0.2 &&
	Math.hypot(p.x - BREAK_OFFICIALS[2].x, p.y - BREAK_OFFICIALS[2].y) < 1.2;
// WHERE AN OFFICIAL STANDS WITH THE BALL in his hands at `p`, if one does: out
// at the circle for a tip, under the basket for a free throw, over a break, at
// the line where it goes in.
export const TOSS_BESIDE = 1.65;
export const TOSS: Pt = { x: COURT_W / 2, y: COURT_H / 2 + TOSS_BESIDE };
// THE CIRCLES THEY JUMP AT: center, and the foul line's at either end for a ball
// tied up down there - and the one a point is over the middle of, if it is.
const JUMPS_AT: readonly Pt[] = [
	COURT_W / 2,
	FT_LINE_DEPTH,
	COURT_W - FT_LINE_DEPTH,
].map((x) => ({ x, y: COURT_H / 2 }));
const OVER_IT = 0.6;
// (Held out over it for the toss at no other height: what else goes by over a foul
// line is no jump ball.)
export const TOSS_Z = 7;
export const circleUnder = (p: Pt3): Pt | undefined =>
	JUMPS_AT.find(
		(c, k) =>
			Math.hypot(p.x - c.x, p.y - c.y) < OVER_IT &&
			(k === 0 || Math.abs(p.z - TOSS_Z) < 0.1),
	);
// (`to`: where it goes from there - at a line, held out that way.)
export const officialWith = (p: Pt3, to?: Pt): Pt | undefined => {
	if (p.z < 2) {
		return undefined;
	}
	if (to && atThrowIn(p)) {
		const d = Math.hypot(to.x - p.x, to.y - p.y) || 1;
		return {
			x: p.x - ((to.x - p.x) / d) * HOLDS_OUT,
			y: p.y - ((to.y - p.y) / d) * HOLDS_OUT,
		};
	}
	const circle = circleUnder(p);
	if (circle) {
		return { x: circle.x, y: circle.y + TOSS_BESIDE };
	}
	if (atBreakOfficial(p)) {
		return BREAK_OFFICIALS[2];
	}
	for (const t of [0, 1] as const) {
		const ball = ftOfficialBall(t);
		if (Math.hypot(p.x - ball.x, p.y - ball.y) < 0.6) {
			return spot(t, ...FT_OFFICIAL);
		}
	}
	return undefined;
};
// A man throwing it in stands this far behind the line, feet, his hips: the
// step he takes into the pass comes down behind it too (Rule 8 III). After a
// basket he runs out to there and lets it go as he turns: a stride farther.
export const THROWS_FROM = 2.3;
export const TAKES_OUT_TO = 2.9;
// An official handing it in after a whistle: by the line this far along it
// from where it goes in, the ball held out to the man taking it (`side`, 1 or
// -1: which way along it he is). Just inside a sideline; behind the end line.
export const HANDS_IN = 5;
const HOLDS_OUT = 0.85;
export const throwInOfficial = (at: Pt, side: number): Pt => {
	const end = at.x < 0 || at.x > COURT_W;
	return end
		? {
				x: at.x < 0 ? -THROWS_FROM : COURT_W + THROWS_FROM,
				y: at.y + side * HANDS_IN,
			}
		: {
				x: at.x + side * HANDS_IN,
				y: at.y < COURT_H / 2 ? 1.6 : COURT_H - 1.6,
			};
};
export const throwInBall = (at: Pt, side: number): Pt3 => {
	const o = throwInOfficial(at, side);
	const d = Math.hypot(at.x - o.x, at.y - o.y) || 1;
	return {
		x: o.x + ((at.x - o.x) / d) * HOLDS_OUT,
		y: o.y + ((at.y - o.y) / d) * HOLDS_OUT,
		z: OFFICIAL_BALL_Z,
	};
};
export const atThrowIn = (p: Pt | Pt3): boolean =>
	"z" in p &&
	Math.abs(p.z - OFFICIAL_BALL_Z) < 0.05 &&
	p.y > 0 &&
	p.y < COURT_H &&
	(p.x < 0 || p.x > COURT_W || p.y < 1.8 || p.y > COURT_H - 1.8);
// The game over, the three of them go off together, over by the near corner
// at one end of the floor or the other (`right`), out of everybody's way -
// the last of them given the ball (see the director's ballIn).
export const lastOfficials = (right: boolean): [Pt, Pt, Pt] => {
	const X = (x: number) => (right ? COURT_W + x : -x);
	return [
		{ x: X(2.4), y: COURT_H + 1.5 },
		{ x: X(0.5), y: COURT_H + 1.7 },
		{ x: X(-1.4), y: COURT_H + 1.5 },
	];
};
export const lastOfficialBall = (right: boolean): Pt3 => {
	const o = lastOfficials(right)[2];
	const toward = { x: COURT_W / 2, y: COURT_H / 2 };
	const d = Math.hypot(toward.x - o.x, toward.y - o.y);
	return {
		x: o.x + ((toward.x - o.x) / d) * 0.85,
		y: o.y + ((toward.y - o.y) / d) * 0.85,
		z: OFFICIAL_BALL_Z,
	};
};
export const atLastOfficial = (p: Pt | Pt3): boolean => {
	const o = lastOfficials(p.x > COURT_W / 2)[2];
	return (
		"z" in p &&
		Math.abs(p.z - OFFICIAL_BALL_Z) < 0.2 &&
		Math.hypot(p.x - o.x, p.y - o.y) < 1.2
	);
};
export const FT_BACK: [number, number][] = [
	[27, 12],
	[27, 38],
	[30, 20],
	[30, 30],
];

// Where the j-th man not on the lane stands. FT_BACK covers a five-man game;
// a league that puts more on the floor (Number of Players on Court is a
// league setting) gets the extras spread out behind them, alternating sides,
// rather than nowhere at all - which is what crashed the free throw.
export const ftBackSpot = (k: number): [number, number] => {
	const fixed = FT_BACK[k];
	if (fixed) {
		return fixed;
	}
	const extra = k - FT_BACK.length;
	return [33 + 3 * Math.floor(extra / 2), extra % 2 === 0 ? 8 : 42];
};

// The j-th tallest defender and the j-th tallest of the shooter's teammates:
// the lane spots first, then back behind the arc.
export const ftDefenseSpot = (
	j: number,
	m: CourtMarks = PRO_MARKS,
): [number, number] => {
	const lane = ftDefense(m);
	return lane[j] ?? ftBackSpot(j - lane.length);
};
export const ftOffenseSpot = (
	j: number,
	m: CourtMarks = PRO_MARKS,
): [number, number] => ftOffense(m)[j] ?? ftBackSpot(j);

// THE FRONT ROW OF THE SEATS ON THE FLOOR, round it (arena.ts courtsideSeats
// sits people in them): behind each baseline, past the photographers, so far
// back (the middles of its seats, feet) and from one end to the other, the
// aisles through it, what holds the basket up in the middle; and all along
// the near sideline.
export const END_ROW = {
	back: 8,
	y0: -3,
	y1: COURT_H + 3,
	aisles: [8.5, COURT_H - 8.5],
} as const;
export const NEAR_ROW = {
	y: COURT_H + 6,
	x0: -2,
	x1: COURT_W + 2,
	aisles: [19, COURT_W / 2, COURT_W - 19],
} as const;
export const AISLE_HALF = 1.4;
// (The stanchion's base behind each basket, see stanchion.py: how far back
// from the baseline it starts and runs, and half its width - no seats in it.)
export const STANCHION_FRONT = 5;
export const STANCHION_BACK = 11.6;
export const STANCHION_HALF = 2.7;
// WHAT STANDS ON THE FLOOR and nobody goes through: the scorer's table, and
// what holds up each basket.
export type Block = { x0: number; x1: number; y0: number; y1: number };
export const BLOCKS: readonly Block[] = [
	{ x0: TABLE_X0, x1: TABLE_X1, y0: TABLE_Y - TABLE_D, y1: TABLE_Y },
	...[
		[-STANCHION_BACK, -STANCHION_FRONT] as const,
		[COURT_W + STANCHION_FRONT, COURT_W + STANCHION_BACK] as const,
	].map(([x0, x1]) => ({
		x0,
		x1,
		y0: COURT_H / 2 - STANCHION_HALF,
		y1: COURT_H / 2 + STANCHION_HALF,
	})),
];
// The way out of `b` from (x, y), and `room` clear of it, the nearest there is
// - none, clear of it already.
export const outOfBlock = (
	b: Block,
	x: number,
	y: number,
	room: number,
): Pt | undefined => {
	const left = x - b.x0 + room;
	const right = b.x1 + room - x;
	const far = y - b.y0 + room;
	const near = b.y1 + room - y;
	const least = Math.min(left, right, far, near);
	// (NaN - not on the floor - is in nothing.)
	if (!(least > 0)) {
		return undefined;
	}
	return least === left
		? { x: -left, y: 0 }
		: least === right
			? { x: right, y: 0 }
			: least === near
				? { x: 0, y: near }
				: { x: 0, y: -far };
};
export const endRowSeats = (row = 0): number[] => {
	const at: number[] = [];
	for (
		let y = END_ROW.y0 + FLOOR_CHAIR / 2 + (row % 2) * 0.5;
		y < END_ROW.y1;
		y += FLOOR_CHAIR
	) {
		if (!END_ROW.aisles.some((aisle) => Math.abs(y - aisle) < AISLE_HALF)) {
			at.push(y);
		}
	}
	return at;
};
export const nearRowSeats = (row = 0): number[] => {
	const at: number[] = [];
	for (
		let x = NEAR_ROW.x0 + FLOOR_CHAIR / 2 + (row % 2) * 0.5;
		x < NEAR_ROW.x1;
		x += FLOOR_CHAIR
	) {
		if (!NEAR_ROW.aisles.some((aisle) => Math.abs(x - aisle) < AISLE_HALF)) {
			at.push(x);
		}
	}
	return at;
};
export const byStanchion = (y: number): boolean =>
	Math.abs(y - COURT_H / 2) < STANCHION_HALF + FLOOR_CHAIR / 2;
// (The photographers sat along each baseline, either side of the basket: feet
// across the floor, and how far off it - in the back of their boxes on the
// floor, their knees clear of the lead official's lane along the line in
// front of them. See crew.ts, officials.ts LEAD_BACK.)
export const PHOTO_ROW = [
	3.5, 6, 8.5, 11, 13.5, 36.5, 39, 41.5, 44, 46.5,
] as const;
export const PHOTO_BACK = 4.6;
// (And what else stands there all game: the broadcast's camera at each near
// corner, and whoever mops up. Feet across the floor.)
export const CORNER_CAMERA_Y = COURT_H - 2.2;
export const MOP_Y = 16.2;

// WHAT A BASKET STANDS ON: its base, its column, its arm and what is on them
// (the left one's; the right one's is the same, mirrored) - none of it where
// the baskets hang from the ceiling (see bowlData.ts `hung`): the board, its
// clock and its rim alone. The props are cut so that no piece is part in it
// (tools/court3d-arena/propsPieces.mjs).
export const STAND_BOX = [-13, 15, -1, 3.93, 35, 12.95] as const;
// And the clock over the board, cut apart like it - not there where a
// building's own hangs elsewhere (see HungClock).
export const CLOCK_BOX = [2, 23, 12.95, 5, 27, 19] as const;
// A SHOT CLOCK BESIDE ITS BASKET'S MAST, in a building where the baskets hang
// (see bowlData.ts): how far off the middle of the board it is, to the right as
// a shooter sees it; its middle's height; half its face; how far that is from
// the baseline. (Its case is the building's own: tools/court3d-arena/arenas.py.)
export type HungClock = {
	off: number;
	z: number;
	halfW: number;
	halfH: number;
	d: number;
};
