// THE LEARNED POSSESSION ENGINE'S NETS (see README.md). Three small nets,
// every number in them fitted to NBA tracking (2015-16, 631 games), none set
// by hand:
//
// - the mover: every man, every few tenths of a second, picks his next 0.4 s
//   of movement (one of 1024 real moves, in his own frame) from what he sees;
// - the planner: when a man catches the ball, who catches it next, when and
//   where (or nobody: he keeps it and shoots);
// - the formation: where the other offensive men will be at that next catch;
// - the screen plan: at a catch, and just after a screen, the next ball
//   screen set for the man with it before the ball moves on: by whom, when
//   and where (or none). Same make as the planner.
//
// The weights come as one float16 blob (engine.bin): a u32 length, a JSON
// manifest naming each array and its shape, then the arrays.

import { LIN_ROOM_WASM, LIN_WASM } from "./lin.wasm.ts";
import type { Systems } from "./systems.ts";

// A layer: its weights and what is added to each sum. With the SIMD kernel
// (where the browser has one) they are in its memory only, at these byte
// addresses; without, here.
export type Mat = { nin: number; nout: number } & (
	| { k: Kernel; wo: number; bo: number }
	| { k?: undefined; w: Float32Array; b: Float32Array }
);

// The kernel (lin.wat): the sum, and room for x, out and the rows not 0 -
// room for a few men's rows at once (see linRows) - in its own memory at
// xo, oo and nzo, x and out in and out of it by the small one (linRoom.wat)
// that x and out here are views of.
type Kernel = {
	lin: (...a: number[]) => void;
	x: Float32Array;
	out: Float32Array;
	xo: number;
	oo: number;
	nzo: number;
	// (How big its memories are - no script sees the weights' one.)
	bytes: number;
};
const SCRATCH = 16384;
// (Where x and out are in the small one.)
const ROOM_X = 0;
const ROOM_OUT = SCRATCH * 4;
// (The suffixes of a layer's rows for new inputs, in the order they go in -
// see parseNets.)
const EXTRAS = ["r", "a", "h", "s", "t"] as const;

export type Settings = {
	lags: number[];
	ahead: number;
	oper: number;
	// (The man with the ball decides again this often (tenths), sooner
	// than the rest of the offense - his pace and his way change on a beat,
	// a hesitation, a cut; off if unsaid.)
	hper?: number;
	dper: number;
	tempO: number;
	tempD: number;
	vmax: number;
	// (A man to catch a pass kept able to pull up at his catch, braking no
	// harder than this (ft/s, each second), from every tenth of his move to
	// it - not run through it still going; off if unsaid.)
	stopC?: number;
	// (A jumper's shooter with the ball: going as he goes, still able to
	// brake, turn if he must and be stood at his spot as he shoots, at no
	// more than this (ft/s, each second); off if unsaid.)
	brakeA?: number;
	// (A catch this near his jumper (tenths) is the shooter's catch and
	// shoot: the pass goes where he can still be set at his spot in the
	// time left - the planner's spot drawn this many times, one kept as
	// likely as each is so - and he is set as it comes, as at his shot.)
	catchShoot?: number;
	catchDraws?: number;
	// (Where the shooter of a jumper takes his last pass, as NBA men took
	// it: no further inside his spot, toward the rim, than all but the
	// nearest few of them took it that long before the shot - [kind: rim,
	// post, mid, three][tenth before the shot, out to 5 s], ft beyond his
	// spot (less than 0 inside it) - and how hard; off if unsaid.)
	catchQ?: number[][];
	catchW?: number;
	// (Room for the catch, as NBA passes had it: a pass is caught where
	// the nearest other mate is no nearer than all but the nearest few NBA
	// catchers had theirs (catchRoom), and the other mates - not him, not
	// the passer - stay no nearer it than all but the nearest few NBA mates
	// did (catchKeep), each [tenth before the catch, out to 2 s], ft; and
	// how hard; off if unsaid.)
	catchRoom?: number[];
	catchKeep?: number[];
	keepW?: number;
	// (Room for the shot: the shooter's mates no nearer where he shoots than
	// all but the nearest few NBA mates were, [kind: rim, post, mid,
	// three][tenth before the shot, out to 3 s], ft; off if unsaid.)
	spotKeep?: number[][];
	// (Room between men, as NBA men kept it: a move that takes him within
	// `max` ft of another is the less likely the nearer, by the kind of
	// pair - the man with it and a mate (oh), two other mates (oo), two
	// defenders (dd) - every `step` ft out from 0, in logits; fitted so the
	// play's pairs come as near each other as NBA pairs did. Off if unsaid.)
	pairRoom?: {
		step: number;
		max: number;
		oh: number[];
		oo: number[];
		dd: number[];
	};
	// (Two defenders' own, fitted since, in dd's place: defRoom.ts.)
	defRoom?: number[];
	// (Out at the arc - one of two mates off the ball `rout` ft or more
	// from the rim - the formation lays them apart every `step` ft out to
	// `max`, in logits, and stood near each other a while they move on:
	// see engine.ts FORM_OUT, LINGER_OUT.)
	formOut?: { rout: number; step: number; max: number; oo: number[] };
	lingerOut?: Partial<{
		rout: number;
		near: number;
		after: number;
		room: number;
		w: number;
	}>;
	// (The three-second count: engine.ts LANE_COUNT.)
	laneCount?: Partial<{
		lane: number;
		ftLine: number;
		from: number;
		w: number;
		edge: number;
	}>;
	// (How long he has stood in one part of the floor: engine.ts ZONE_COUNT.)
	zoneCount?: Partial<{
		depth: number[];
		side: number[];
		from: number;
		edge: number;
		back: number;
		w: number[];
	}>;
	// (The man with it and the shooter keep the way between them open as
	// the pass to him comes: engine.ts OPEN_LANE.)
	openLane?: Partial<{ lead: number; ft: number; w: number; ends: number }>;
	// (Due to throw, he waits for the way to the man to open: engine.ts
	// LANE_WAIT.)
	laneWait?: Partial<{
		ends: number;
		most: number;
		again: number;
		ok: number[];
		flight: number;
		flightEnds: number;
		mostShooter: number;
		opening: number;
		from: number;
		look: number;
	}>;
	// (The catch drawn where the ball can get to him: engine.ts
	// CATCH_LANE.)
	catchLane?: Partial<{ w: number; ft: number; ends: number; ahead: number }>;
	// (The ball in the air kept clear by every man but its two: engine.ts
	// BALL_ROOM.)
	ballRoom?: Partial<{ gap: number; sig: number; ends: number }>;
	// (His way in to his shot, as NBA men with the ball went: how far from
	// where he shoots an NBA shooter with the ball still was each tenth
	// before it, out to 5 s - [kind: rim, post, mid, three][tenth][5%, 10%,
	// ... 95%], ft - and how hard ours is kept to his own place among them;
	// off if unsaid.)
	driveQ?: number[][][];
	driveW?: number;
	// (How hard the man on the shooter is kept to closing out as NBA ones
	// did - closeouts.ts; CLOSE_W if unsaid, 0 off.)
	closeW?: number;
	// (How hard the man with it going in at the rim is kept to beating his
	// man as NBA ones did - beat.ts; BEAT_W if unsaid, 0 off.)
	beatW?: number;
	// (How hard the shooter of a two off the rim, with the ball, is kept to
	// having done his going in as NBA ones had - pullUp.ts; PULL_W if
	// unsaid, 0 off.)
	pullW?: number;
	// (How hard the rim shooter's catch is kept as far out as NBA ones took
	// theirs - rimCatch.ts; RIM_CATCH_W if unsaid, 0 off.)
	rimCatchW?: number;
	// (The pass for a jumper timed as NBA ones were - jumpHold.ts; on if
	// unsaid, 0 off.)
	jumpHold?: number;
	// (The rim shooter's own touch caught as far out as NBA ones caught
	// theirs - rimCatch.ts OWN_CATCH_RANK; on if unsaid, 0 off. With it, a
	// man nearer his spot than the nearest NBA one keeps his own nearness
	// - engine.ts rankOf - not sent back out to theirs.)
	ownCatch?: number;
	// (The shooter's own touch before a shot credited with no pass, as NBA
	// ones had it for a basket or a miss - ownTouch.ts; on if unsaid, 0
	// off.)
	ownTouch?: number;
	// (The shooter may have the ball sooner, play it on and have it back, as
	// NBA ones did - ownTouch.ts playedOn; how likely, and how much the pass
	// for his shot counts beside it: engine.ts EARLY_W, LAST_W if unsaid. 0
	// and 1: off.)
	earlyTouch?: number;
	lastPassW?: number;
	// (A mate's catch weighed by the time and the way left to the shooter's
	// own touch - ownTouch.ts ownWay; on if unsaid, 0 off.)
	ownWay?: number;
	// (How much sooner than the planner's catch he looks to throw it, for the
	// waits for the way to be in it - engine.ts READY; 1 if unsaid, 0 off.)
	readyW?: number;
	// How much the length of the pass counts in where the man throwing it is
	// laid (mateRoom.ts PASS_LEN); 0: none.
	passLen?: number;
	// (And how much by how far from the rim NBA men threw one: throwFrom.ts.)
	throwFrom?: number;
	// (A man not to shoot it caught as far out as NBA ones were, where the
	// planner has him in closer - catchWhere.ts; on if unsaid, 0 off.)
	catchWhere?: number;
	// (And where he can be by then, as he is going; the same.)
	catchReach?: number;
	// (An action still to start let go, all in it with it, when the ball is
	// to move without it - engine.ts dropNext; on if unsaid, 0 off.)
	dropPlans?: number;
	// (A pass picked as likely as the planner's timing for it fits the time
	// it may be caught in - engine.ts samplePlan; on if unsaid, 0 off.)
	planFit?: number;
	// (The man down with an offensive board passes it on when NBA
	// rebounders did - boardHold.ts; on if unsaid, 0 off.)
	boardHold?: number;
	// The man who has just caught it no faster than NBA catchers who caught
	// theirs as he did (see catchPace.ts): 0 off; and how hard (PACE_W if
	// unsaid).
	catchPace?: number;
	catchPaceW?: number;
	// (A screen off the ball run off - offScreen.ts: 0 off; how hard the man
	// it is for is kept to his ground, to his way to it and to his place off
	// it.)
	offScreen?: number;
	offW?: number;
	offToW?: number;
	offWpW?: number;
	// (The man setting it to NBA screeners' pace on it, the man it is on to
	// his place by it, and a man off the ball slowing as a mate's man is run
	// into him: STAND_W, MAN_W, MEET_W if unsaid.)
	standW?: number;
	offManW?: number;
	meetW?: number;
	// (Each man told one way at a time - oneWay.ts; on if unsaid, 0 off.)
	oneWay?: number;
	// (How hard each man is held to going on the way he is going as NBA men did
	// - goOn.ts; GO_ON_W if unsaid, 0 off.)
	goOnW?: number;
	// (A man coming off a screen off the ball looked to as NBA ones were -
	// offLook.ts: 0 off; and what the action plan's screens off the ball are
	// weighed by, by who each is for.)
	offLook?: number;
	offLean?: {
		next?: number[];
		screener?: number;
		other?: number;
		kept?: number[];
	};
	// (A screen off the ball goes by the ways the two are on: offWays.ts; 0 off.)
	offWays?: number;
	// (Mates off the ball keep apart as NBA ones: offRoom.ts; 0 off.)
	offRoomW?: number;
	// (Asked again while he still has it, the planner's timing is the clock
	// from his catch, run on - engine.ts clockAt; on if unsaid, 0 off.)
	holdClock?: number;
	// (Looked elsewhere, he is laid a place of his own again for the new
	// catch - engine.ts rePick; on if unsaid, 0 off.)
	lookLay?: number;
	// (His wait for the way to open is part of the planner's timing, not
	// added to it - engine.ts samplePlan; on if unsaid, 0 off.)
	waitCounts?: number;
	// (The pass to the shooter weighed by the planner's timing and his NBA
	// hold together - engine.ts samplePlan; on if unsaid, 0 off.)
	shotFit?: number;
	// (The pass for the shot timed by the planner's timing and the
	// shooter's hold together - engine.ts samplePlan; on if unsaid, 0 off.)
	shotJoin?: number;
	// (The man the trip starts with, credited with the pass for the shot,
	// gives it straight to the shooter as often as NBA ones did -
	// ownTouch.ts assistFirst; on if unsaid, 0 off.)
	assistFirst?: number;
	// (How much of a man's own patience with the ball goes on top - patience.ts:
	// the time to his pass, his own touch before his shot, his keeping it all
	// the way; 1 each if unsaid, 0 off.)
	patience?: [number, number, number];
	// (How hard a defender off the ball is held to going as hard as a man like
	// him did - ../legs.ts; LEGS_W if unsaid, 0 off.)
	legsW?: number;
	closeBand?: number;
	closeKeep?: number;
	// (How hard the man on the man with it is kept to staying on him as NBA
	// ones did - onBall.ts; ON_BALL_W if unsaid, 0 off - and his band.)
	onBallW?: number;
	// (How hard a mate off the ball is kept to moving off the man with it as
	// NBA mates did - mateRoom.ts; MATE_W if unsaid, 0 off.)
	mateW?: number;
	// (How hard a mate is kept to going in behind the help as NBA ones did -
	// behindHelp.ts; IN_W if unsaid, 0 off.)
	behindW?: number;
	// (Mates who go in on a whole NBA way in - cutRuns.ts; 0 off.)
	cutRuns?: number;
	// (How hard he is kept to going round the rim as the ball comes as they did -
	// roundRim.ts; ROUND_W if unsaid, 0 off.)
	roundW?: number;
	// (And how the five are laid round him - FORM_ROOM if unsaid.)
	formRoom?: number[][][];
	// (How hard a mate with nothing else asked of him is kept to the smooth way
	// to his key - oneWay.ts; KEY_W if unsaid, 0 off - and how his key is laid
	// on from the way he is going, FORM_WAY if unsaid.)
	keyW?: number;
	formWay?: number[][][];
	// (And how far from where he is going now, FORM_MISS if unsaid.)
	formMiss?: number[][][];
	// (What laying a man in each place on the floor is worth - FORM_PLACE,
	// spacing.ts, if unsaid.)
	formPlace?: number[][];
	// (A handoff called is the next pass, and no other pass is one -
	// handoff.ts; on if unsaid, 0 off.)
	handoffs?: number;
	handUse?: number;
	// (What the offense runs, how often: engine.ts ACT_ODDS if unsaid.)
	actOdds?: number[];
	// (Who sets the ball screens, by how many of his mates are taller, and how
	// hard he is kept to his place after it: engine.ts SCR_WHO and SCR_OFF_W if
	// unsaid.)
	scrWho?: number[];
	scrOffW?: number;
	// (And how hard to NBA screeners' way there, screenWay.ts: 0 off.)
	scrWayW?: number;
	// (A look halfway through a man's move, nothing new since he chose it,
	// leans to where he is going - engine.ts CONT_SIG: how near a move's
	// start goes to his way to count, ft; 0 off, every look draws afresh.)
	contSig?: number;
	// (A move the less likely the harder its first tenth changes his pace
	// from his last - engine.ts ACCEL_FREE, ACCEL_SIG, ft/s/s; sig 0 off.)
	accelFree?: number;
	accelSig?: number;
	// (How hard a defender off the ball is kept as far from the man with it
	// as NBA help were - helpRoom.ts; HELP_W if unsaid, 0 off - and how far
	// either side of his draw, HELP_BAND if unsaid.)
	helpW?: number;
	helpBand?: number;
	// (How hard the help nearest a three shooter whose man is far off him
	// is kept to coming out at him as NBA help did - xOut.ts; closeW if
	// unsaid, 0 off.)
	xOutW?: number;
	// (How hard the nearest other defender to a man whose own has gone to
	// help is kept to taking him as NBA defenders did - rotate.ts; HELP_W if
	// unsaid, 0 off.)
	rotateW?: number;
	meetRimW?: number; // to meet a man coming in alone (meetRim.ts); 0 off
	// (How hard a defender on a man without the ball is kept to his place
	// between that man, the ball and the rim, as NBA defenders were -
	// place.ts; PLACE_W if unsaid, 0 off - and how much farther out of it than
	// his draw he may be, PLACE_BAND if unsaid.)
	placeW?: number;
	placeBand?: number;
	// (How much of what depth.ts takes out of the mover's lean toward the rim
	// is taken out of a defender off the ball - 1 if unsaid, 0 none; and its
	// numbers, DEPTH_TILT and DEPTH_TILT_LOW if unsaid.)
	depthW?: number;
	depthTilt?: number[][];
	depthLow?: number[];
	// (How much a defender off the ball goes with his man - withHim.ts:
	// WITH_OUT and WITH_SIDE if unsaid.)
	withHim?: number[][];
	// (How hard the man on the one a pass goes to next is kept to leaving
	// him before it as NBA men did - nextOff.ts; NEXT_W if unsaid, 0 off.)
	nextW?: number;
	// (How hard the man on the one a pass goes to next is kept to going back
	// at him as NBA men did just before the throw - recover.ts; closeW if
	// unsaid, 0 off.)
	recoverW?: number;
	// (How hard the men in a ball screen's coverage are kept to their places
	// in it - coverage.ts COVER_W if unsaid, 0 off - and their own share of
	// how NBA men differed, COVER_OWN if unsaid.)
	coverW?: number;
	coverOwn?: number;
	onBallBand?: number;
	// (The man on the man with it kept to his own place among NBA men, his
	// draw less and more this - onBall.ts ON_BALL_PLACE_BAND if unsaid, 0
	// off.)
	onBallPlace?: number;
	// (With a pass in the air to the man, the man on him kept to how NBA men
	// closed by when it lands - onBall.ts ON_BALL_AIR; 0 off: by his own
	// pace, the held table's.)
	onBallAir?: number;
	// (Alone on the man with it - no other defender nearer him - he has his
	// place among the NBA men who were: onBall.ts ON_BALL_AT_ON; 0 off.)
	onBallOn?: number;
	// (And how hard he is kept no further round the man with it than his own
	// draw among NBA men on the ball - onBall.ts ON_BALL_ROUND_W if unsaid, 0
	// off - and from what share on that draw is: ON_BALL_ROUND_FROM.)
	onBallRoundW?: number;
	onBallRoundFrom?: number;
	// (The man on the ball a screen was set on, round him between his draw
	// less and more this among NBA men: onBall.ts ON_BALL_SCR_BAND.)
	onBallScrBand?: number;
	// (How hard the man a screen is set on is kept to his side of it - see
	// screenRoute.ts SCREEN_SIDE.)
	screenSideW?: number;
	// (How hard the man with it is kept to the ground NBA men covered coming
	// to a screen for them and off it - screenUse.ts USE_W if unsaid, 0 off -
	// between his place among them less and more useBand, USE_BAND if unsaid;
	// and to going at its screener as straight as they did, USE_TO_W if unsaid.)
	useW?: number;
	useBand?: number;
	useToW?: number;
	// (With none, to his own next step among theirs - nextStep.ts STEP_W if unsaid, 0
	// off.)
	stepW?: number;
	// (How many times as often as passScreen.ts has it a ball screen comes with
	// a pass, settled as it is thrown - 1 if unsaid, 0 none.)
	passScreen?: number;
	// (Whether a planned ball screen is called off as the man it is for goes in
	// - screenOff.ts: 1 if unsaid, 0 no.)
	screenOff?: number;
	// (How hard a screener is kept to coming to the ball screen planned as
	// NBA ones came - screenCome.ts WALK_W if unsaid, 0 off - between his
	// draw less and more walkBand, WALK_BAND if unsaid.)
	walkW?: number;
	walkBand?: number;
	// (How hard the man with it who is to pass it is kept to going in as
	// NBA passers of his kind did before the throw - driveLate.ts
	// DRIVE_LATE_W if unsaid, 0 off - and, for the pass into a catch and
	// shoot, how far either side of his draw, DRIVE_KICK_BAND if unsaid.)
	driveLateW?: number;
	driveKickBand?: number;
	// (And how hard the defender nearest the way to the rim is kept to it -
	// onBall.ts LINE_W; 0 off.)
	lineW?: number;
	lineBand?: number;
	// (A jump shooter with the ball, on his way to his spot: no farther off
	// it than nearly all NBA ones were that long before the shot (spotFar,
	// their 90%), nor further in toward the rim than his spot than all but
	// the fewest were (spotIn, their 5%, below 0 inside it) - each [kind:
	// rim, post, mid, three][tenth before the shot, out to 5 s], ft - and how
	// hard the second; off if unsaid.)
	spotFar?: number[][];
	spotIn?: number[][];
	spotInW?: number;
	gsig: number;
	flightA: number;
	flightB: number;
	minLast: number;
	kmPlanner: number;
	nbPlanner: number;
	formGrid: [number, number, number];
	formKernBins: number;
	// (Nets fitted with each man's ratings beside him: which, in order, and
	// the league's mean and spread of each - see ../rated/inputs.ts.)
	rt?: { keys: string[]; mu: number[]; sd: number[] };
	// (The mover fitted with the action plan beside what each man sees -
	// engine.ts State.act; off if unsaid.)
	act?: boolean;
	// (Each NBA team's system of play, a tilt on the action planner's
	// choices - see systems.ts and engine.ts planAction.)
	sets?: Systems;
	// (Ball screens: how near the man screened one starts, ft; how long one
	// is held, tenths - each a tenth of the real ones, shortest to longest.)
	screenAt: number;
	screenHold: number[];
};

export type Nets = {
	settings: Settings;
	// (Each move: 4 points a tenth apart, ft, in the mover's frame - x the way
	// he faces.)
	vocab: Float32Array;
	nVocab: number;
	// (Its trunk's residual layers, t2 on, however many it was fitted with.)
	mover: Record<"e1" | "e2" | "t1" | "out", Mat> & { res: Mat[] };
	planner: PlannerNet;
	// (Where the blob has one.)
	screens?: PlannerNet;
	// (The action planner, where the blob has one: see actionsApply.)
	actions?: ActionsNet;
	// (A ball screen played out from when it is set, where the blob has it:
	// see screenOut.)
	screenNet?: ScreenNet;
	form: Record<"c1" | "c2" | "h1" | "h2" | "h3" | "o", Mat>;
	// (The formation's pull apart: by kind of man already laid - the catcher
	// or shooter, the passer, another - and feet off, 0 to 12.)
	kern: Float32Array;
};

export type ActionsNet = Record<(typeof ACTIONS_LAYERS)[number], Mat>;
export type ScreenNet = Record<(typeof SCREEN_LAYERS)[number], Mat>;
const SCREEN_LAYERS = ["l1", "l2", "o"] as const;
// (Its mixture's size, and what it draws: see screenOut.)
const SCR_KM = 8;
const SCR_D = 5;
const ACTIONS_LAYERS = [
	"c1",
	"c2",
	"m1",
	"m2",
	"p1",
	"eh",
	"em",
	"none",
	"score",
	"dt",
	"cov",
	"l1",
	"loc",
] as const;
// (Its waypoint mixture's size, start-time bins of 0.2 s and coverages:
// switch, trap, show, drop, level.)
export const ACT_KM = 6;
export const ACT_NB = 30;
export const ACT_NCOV = 5;

export type PlannerNet = Record<
	"c1" | "c2" | "m1" | "m2" | "pick" | "none" | "dt" | "l1" | "loc",
	Mat
>;
const PLANNER_LAYERS = [
	"c1",
	"c2",
	"m1",
	"m2",
	"pick",
	"none",
	"dt",
	"l1",
	"loc",
] as const;

const half = (h: number): number => {
	const s = h & 0x8000 ? -1 : 1;
	const e = (h >> 10) & 0x1f;
	const f = h & 0x3ff;
	if (e === 0) {
		return s * 2 ** -14 * (f / 1024);
	}
	if (e === 31) {
		return f ? Number.NaN : s * Infinity;
	}
	return s * 2 ** (e - 15) * (1 + f / 1024);
};

// The kernel's modules, if this browser can run them (SIMD: phones since
// 2021, Safari since 16.4); else the plain sum below, to the same bits.
type KernelModules = { lin: WebAssembly.Module; room: WebAssembly.Module };
let wasmMods: KernelModules | null | undefined;
const kernelModules = (): KernelModules | undefined => {
	if (wasmMods === undefined) {
		wasmMods = null;
		try {
			const [lin, room] = [LIN_WASM, LIN_ROOM_WASM].map((text) => {
				const bin = Uint8Array.from(atob(text), (c) => c.charCodeAt(0));
				return new WebAssembly.Module(bin);
			});
			wasmMods = { lin: lin!, room: room! };
		} catch {
			wasmMods = null;
		}
	}
	return wasmMods ?? undefined;
};
// (The weights' memory, `bytes` of it, and what puts numbers in it.)
const kernelOf = (mods: KernelModules, bytes: number) => {
	const room = new WebAssembly.Instance(mods.room).exports as {
		mem: WebAssembly.Memory;
	} & WebAssembly.Exports;
	const e = new WebAssembly.Instance(mods.lin, { room }).exports as {
		grow: (pages: number) => void;
		take: (to: number, from: number, n: number) => void;
		lin: Kernel["lin"];
	};
	e.grow(Math.ceil(bytes / 65536));
	const x = new Float32Array(room.mem.buffer, ROOM_X, SCRATCH);
	return {
		lin: e.lin,
		x,
		out: new Float32Array(room.mem.buffer, ROOM_OUT, SCRATCH),
		put: (at: number, a: Float32Array) => {
			for (let o = 0; o < a.length; o += SCRATCH) {
				const part = a.subarray(o, o + SCRATCH);
				x.set(part);
				e.take(at + o * 4, ROOM_X, part.length * 4);
			}
		},
	};
};

export const parseNets = (
	buf: ArrayBuffer,
	opts: { simd?: boolean } = {},
): Nets => {
	const dv = new DataView(buf);
	const n = dv.getUint32(0, true);
	const man = JSON.parse(
		new TextDecoder().decode(new Uint8Array(buf, 4, n)),
	) as {
		settings: Settings;
		arrays: Record<string, { shape: number[]; offset: number; at?: number }>;
	};
	const base = 4 + n;
	// (A layer's rows for new inputs come apart from it, each with the row
	// they go in at: `<layer>.wr` the men's ratings, `<layer>.wa` the action
	// plan's, `<layer>.wh` a man's place in his five by height, `<layer>.ws`
	// more of what has been run (engine.ts planAction), `<layer>.wt` the
	// offense's own way of playing (systems.ts) - one after the other where
	// they go in at the same row. A page on an older
	// version, which knows nothing of them, still finds every layer as it
	// was fitted without them and plays as it did.)
	const extras = (name: string) =>
		name.endsWith(".w")
			? EXTRAS.map((x) => man.arrays[`${name}${x}`]).filter(
					(x): x is { shape: number[]; offset: number; at?: number } =>
						x !== undefined,
				)
			: [];
	const rowsOf = (shape: number[]) => shape.reduce((a, b) => a * b, 1);
	const sizeOf = (name: string) => {
		const m = man.arrays[name];
		if (!m) {
			throw new Error(`engine.bin: no ${name}`);
		}
		return extras(name).reduce((s, x) => s + rowsOf(x.shape), rowsOf(m.shape));
	};
	const shapeOf = (name: string): number[] => {
		const m = man.arrays[name]!;
		const xs = extras(name);
		return xs.length
			? [xs.reduce((s, x) => s + x.shape[0]!, m.shape[0]!), ...m.shape.slice(1)]
			: m.shape;
	};
	const fill = (name: string, a: Float32Array) => {
		const m = man.arrays[name]!;
		const xs = extras(name);
		const read = (offset: number, from: number, to: number, into: number) => {
			for (let k = from; k < to; k++) {
				a[into + k - from] = half(dv.getUint16(base + offset + 2 * k, true));
			}
		};
		if (!xs.length) {
			read(m.offset, 0, a.length, 0);
			return a;
		}
		// (The layer's own rows up to where each goes in, then its rows.)
		const cols = m.shape[1]!;
		let from = 0;
		let into = 0;
		for (const x of xs) {
			const at = Math.max(from, (x.at ?? m.shape[0]!) * cols);
			read(m.offset, from, at, into);
			into += at - from;
			from = at;
			const nx = x.shape[0]! * cols;
			read(x.offset, 0, nx, into);
			into += nx;
		}
		read(m.offset, from, m.shape[0]! * cols, into);
		return a;
	};
	const arr = (name: string): { a: Float32Array; shape: number[] } => ({
		a: fill(name, new Float32Array(sizeOf(name))),
		shape: shapeOf(name),
	});
	// The weights of every layer, in the kernel's memory if there is one
	// (each 16-byte aligned), else on their own.
	const layerNames = Object.keys(man.arrays).filter(
		(k) => /^[afmprs]\.[\da-z]+\.[bw]$/.test(k) && k !== "f.kern.w",
	);
	const mods = opts.simd === false ? undefined : kernelModules();
	const at = new Map<string, number>();
	let mem: ReturnType<typeof kernelOf> | undefined;
	let k: Kernel | undefined;
	if (mods) {
		let o = 0;
		for (const name of layerNames) {
			at.set(name, o);
			o += Math.ceil((sizeOf(name) * 4) / 16) * 16;
		}
		const xo = o;
		const oo = xo + SCRATCH * 4;
		const nzo = oo + SCRATCH * 4;
		const bytes = nzo + SCRATCH * 4;
		mem = kernelOf(mods, bytes);
		k = { lin: mem.lin, x: mem.x, out: mem.out, xo, oo, nzo, bytes };
	}
	const layer = (name: string): Float32Array =>
		fill(name, new Float32Array(sizeOf(name)));
	const mat = (pre: string, name: string): Mat => {
		const w = `${pre}.${name}.w`;
		const b = `${pre}.${name}.b`;
		const shape = shapeOf(w);
		const size = { nin: shape[0]!, nout: shape[1]! };
		if (!k) {
			return { ...size, w: layer(w), b: layer(b) };
		}
		const wo = at.get(w)!;
		const bo = at.get(b)!;
		mem!.put(wo, layer(w));
		mem!.put(bo, layer(b));
		return { ...size, k, wo, bo };
	};
	const mats = <K extends string>(pre: string, names: readonly K[]) =>
		Object.fromEntries(names.map((k) => [k, mat(pre, k)])) as Record<K, Mat>;
	const vocab = arr("vocab");
	return {
		settings: man.settings,
		vocab: vocab.a,
		nVocab: vocab.shape[0]!,
		mover: {
			...mats("m", ["e1", "e2", "t1", "out"] as const),
			res: Array.from(
				{
					length:
						Object.keys(man.arrays).filter((k) => /^m\.t\d+\.w$/.test(k))
							.length - 1,
				},
				(_, r) => mat("m", `t${r + 2}`),
			),
		},
		planner: mats("p", PLANNER_LAYERS),
		...(man.arrays["s.c1.w"] ? { screens: mats("s", PLANNER_LAYERS) } : {}),
		...(man.arrays["a.c1.w"] ? { actions: mats("a", ACTIONS_LAYERS) } : {}),
		...(man.arrays["r.l1.w"] ? { screenNet: mats("r", SCREEN_LAYERS) } : {}),
		form: mats("f", ["c1", "c2", "h1", "h2", "h3", "o"] as const),
		kern: arr("f.kern.w").a,
	};
};

// (The kernel's sums for `rows` rows of x, left in its `out`.)
const linIn = (
	K: Kernel,
	x: ArrayLike<number>,
	m: Mat & { k: Kernel },
	relu: boolean,
	rows: number,
) => {
	K.x.set(x);
	K.lin(
		m.wo,
		m.bo,
		m.nin,
		m.nout,
		K.xo,
		K.oo,
		K.nzo,
		relu ? 1 : 0,
		rows,
		ROOM_X,
		ROOM_OUT,
	);
};

// y = x W + b (relu'd), x of length m.nin: in float32, every product and
// sum rounded to it, the kernel's way (lin.wat) - by the kernel where the
// browser has one, else here to the same bits. (Only the rows of x that are
// not 0 - after a relu, about half - four at a time.)
const fr = Math.fround;
const xs = new Float32Array(SCRATCH);
const nz = new Int32Array(SCRATCH);
export const lin = (
	x: ArrayLike<number>,
	m: Mat,
	relu: boolean,
	out: Float32Array = new Float32Array(m.nout),
): Float32Array => {
	const { nin, nout } = m;
	if (m.k) {
		linIn(m.k, x, m, relu, 1);
		out.set(m.k.out.subarray(0, nout));
		return out;
	}
	const { w, b } = m;
	for (let i = 0; i < nin; i++) {
		xs[i] = x[i]!;
	}
	let k = 0;
	for (let i = 0; i < nin; i++) {
		if (xs[i] !== 0) {
			nz[k++] = i;
		}
	}
	out.set(b);
	let q = 0;
	for (; q + 3 < k; q += 4) {
		const i0 = nz[q]!;
		const i1 = nz[q + 1]!;
		const i2 = nz[q + 2]!;
		const i3 = nz[q + 3]!;
		const x0 = xs[i0]!;
		const x1 = xs[i1]!;
		const x2 = xs[i2]!;
		const x3 = xs[i3]!;
		const r0 = i0 * nout;
		const r1 = i1 * nout;
		const r2 = i2 * nout;
		const r3 = i3 * nout;
		for (let j = 0; j < nout; j++) {
			out[j]! += fr(
				fr(
					fr(fr(x0 * w[r0 + j]!) + fr(x1 * w[r1 + j]!)) + fr(x2 * w[r2 + j]!),
				) + fr(x3 * w[r3 + j]!),
			);
		}
	}
	for (; q < k; q++) {
		const i = nz[q]!;
		const xi = xs[i]!;
		const r = i * nout;
		for (let j = 0; j < nout; j++) {
			out[j]! += fr(xi * w[r + j]!);
		}
	}
	if (relu) {
		for (let j = 0; j < nout; j++) {
			if (out[j]! < 0) {
				out[j] = 0;
			}
		}
	}
	return out;
};

// The same for `rows` rows of x at once (x and the result `rows` rows of
// m.nin and m.nout, one after another): each row's sums the very ones lin
// does for it alone - by the kernel in one call, the weights still in the
// cache from the row before (see lin.wat).
// (Into `into`, if given - room for them all, every one of them written -
// rather than a list made for them.)
export const linRows = (
	x: Float32Array,
	rows: number,
	m: Mat,
	relu: boolean,
	into?: Float32Array,
): Float32Array => {
	const { nin, nout } = m;
	const out = into
		? into.subarray(0, rows * nout)
		: new Float32Array(rows * nout);
	if (!m.k) {
		for (let r = 0; r < rows; r++) {
			lin(
				x.subarray(r * nin, (r + 1) * nin),
				m,
				relu,
				out.subarray(r * nout, (r + 1) * nout),
			);
		}
		return out;
	}
	const K = m.k;
	// (As many rows as the kernel's room takes at a time.)
	const most = Math.max(
		1,
		Math.min(
			Math.floor(SCRATCH / Math.max(nin, nout)),
			Math.floor(SCRATCH / (nin + 1)),
		),
	);
	for (let r0 = 0; r0 < rows; r0 += most) {
		const n = Math.min(most, rows - r0);
		linIn(K, x.subarray(r0 * nin, (r0 + n) * nin), m, relu, n);
		out.set(K.out.subarray(0, n * nout), r0 * nout);
	}
	return out;
};

// x + relu(x W + b): the trunk's residual layers.
const res = (x: Float32Array, m: Mat): Float32Array => {
	const y = lin(x, m, true);
	for (let j = 0; j < y.length; j++) {
		y[j]! += x[j]!;
	}
	return y;
};

// (Rows used there and then - what goes into a layer, put together; a score
// read off one - written over the next time one so long is wanted.)
const rowRoom = new Map<number, Float32Array>();
const rowFor = (n: number): Float32Array => {
	let a = rowRoom.get(n);
	if (!a) {
		a = new Float32Array(n);
		rowRoom.set(n, a);
	}
	return a;
};
// (Read before another is put together: into lin, each time.)
const cat = (
	a: ArrayLike<number>,
	b: ArrayLike<number>,
	c?: ArrayLike<number>,
): Float32Array => {
	const out = rowFor(a.length + b.length + (c?.length ?? 0));
	out.set(a);
	out.set(b, a.length);
	if (c) {
		out.set(c, a.length + b.length);
	}
	return out;
};
// (The team's own numbers a net was fitted with beside the rest of what it
// sees - systems.ts - as many as it takes; no team known, or none given: 0s,
// and it plays as the league does.)
const teamIn = (n: number, team?: ArrayLike<number>): number[] =>
	Array.from({ length: Math.max(0, n) }, (_, k) => team?.[k] ?? 0);
// (A layer of one score, that score.)
const scoreOf = (x: ArrayLike<number>, m: Mat): number =>
	lin(x, m, false, rowFor(m.nout))[0]!;

// The mover: his own features `me`, and the other nine (`ent`, nine rows of
// `ne`; `same` 1 for a teammate) -> a score for each of the moves.
export const moverLogits = (
	N: Nets,
	me: Float32Array,
	ent: Float32Array,
	same: ArrayLike<number>,
): Float32Array => {
	const P = N.mover;
	const ne = P.e1.nin;
	const we = P.e1.nout;
	const pool = new Float32Array(4 * we);
	// (Sums and maxes, mates and opponents apart.)
	const mx = [new Float32Array(we).fill(-1e9), new Float32Array(we).fill(-1e9)];
	const any = [false, false];
	for (let k = 0; k < same.length; k++) {
		const e1 = lin(ent.subarray(k * ne, (k + 1) * ne), P.e1, true);
		const e2 = lin(e1, P.e2, true);
		const g = same[k]! > 0.5 ? 0 : 1;
		any[g] = true;
		const off = g * 2 * we;
		for (let j = 0; j < we; j++) {
			pool[off + j]! += e2[j]!;
			if (e2[j]! > mx[g]![j]!) {
				mx[g]![j] = e2[j]!;
			}
		}
	}
	for (const g of [0, 1]) {
		// (As the net was taught: the max over nobody is -1000, times 0 = 0
		// for the others plus their own value; with nobody it reads -1000.)
		pool.set(
			any[g] ? mx[g]! : new Float32Array(we).fill(-1000),
			g * 2 * we + we,
		);
	}
	let x = lin(cat(me, pool), P.t1, true);
	for (const m of P.res) {
		x = res(x, m);
	}
	return lin(x, P.out, false);
};

// The movers deciding at the same tenth, all at once (each as moverLogits
// has him, to the bit): every man's nine others through the first two
// layers together, then every man through the trunk together.
// (Its sums' rows, each kept from one tenth to the next and written over:
// made new each time, they were most of all a part's staging made - and
// clearing up after it, on a phone short of memory, slower than the sums.
// Grown as more are wanted at once, never smaller. So what it hands back is
// read before it is asked again - as the movers' choices are, that tenth.)
const manyRoom: Float32Array[] = [];
const roomFor = (i: number, n: number): Float32Array => {
	let a = manyRoom[i];
	if (a === undefined || a.length < n) {
		a = new Float32Array(Math.max(n, 2 * (a?.length ?? 0)));
		manyRoom[i] = a;
	}
	return a;
};
const ENTS = 0;
const E1 = 1;
const E2 = 2;
const INS = 3;
const POOL = 4;
const MX0 = 5;
const MX1 = 6;
const TRUNK_A = 7;
const TRUNK_B = 8;
const LOGITS = 9;
// (Nobody on that side: the max read as -1000 - see moverLogits.)
const nobodyOf = new Map<number, Float32Array>();
const nobody = (we: number): Float32Array => {
	let a = nobodyOf.get(we);
	if (!a) {
		a = new Float32Array(we).fill(-1000);
		nobodyOf.set(we, a);
	}
	return a;
};
export const moverLogitsMany = (
	N: Nets,
	seen: readonly {
		me: Float32Array;
		ent: Float32Array;
		same: ArrayLike<number>;
	}[],
): Float32Array[] => {
	const P = N.mover;
	const ne = P.e1.nin;
	const we = P.e1.nout;
	let rows = 0;
	for (const v of seen) {
		rows += v.same.length;
	}
	const ents = roomFor(ENTS, rows * ne);
	let o = 0;
	for (const v of seen) {
		ents.set(v.ent.subarray(0, v.same.length * ne), o);
		o += v.same.length * ne;
	}
	const e2 = linRows(
		linRows(ents, rows, P.e1, true, roomFor(E1, rows * we)),
		rows,
		P.e2,
		true,
		roomFor(E2, rows * P.e2.nout),
	);
	const B = seen.length;
	const nt = P.t1.nin;
	const ins = roomFor(INS, B * nt);
	ins.fill(0, 0, B * nt);
	const pool = roomFor(POOL, 4 * we).subarray(0, 4 * we);
	const mx = [
		roomFor(MX0, we).subarray(0, we),
		roomFor(MX1, we).subarray(0, we),
	];
	const any = [false, false];
	let r = 0;
	for (let q = 0; q < B; q++) {
		const { me, same } = seen[q]!;
		pool.fill(0);
		mx[0]!.fill(-1e9);
		mx[1]!.fill(-1e9);
		any[0] = false;
		any[1] = false;
		for (let k = 0; k < same.length; k++, r++) {
			const g = same[k]! > 0.5 ? 0 : 1;
			any[g] = true;
			const off = g * 2 * we;
			const mg = mx[g]!;
			for (let j = 0; j < we; j++) {
				const v = e2[r * we + j]!;
				pool[off + j]! += v;
				if (v > mg[j]!) {
					mg[j] = v;
				}
			}
		}
		for (let g = 0; g < 2; g++) {
			pool.set(any[g] ? mx[g]! : nobody(we), g * 2 * we + we);
		}
		ins.set(me, q * nt);
		ins.set(pool, q * nt + me.length);
	}
	// (The trunk's rows, each layer's into the other of two, then the
	// last's.)
	let x = linRows(ins, B, P.t1, true, roomFor(TRUNK_A, B * P.t1.nout));
	let spare = TRUNK_B;
	for (const m of P.res) {
		const y = linRows(x, B, m, true, roomFor(spare, B * m.nout));
		for (let j = 0; j < y.length; j++) {
			y[j]! += x[j]!;
		}
		x = y;
		spare = spare === TRUNK_B ? TRUNK_A : TRUNK_B;
	}
	const lg = linRows(x, B, P.out, false, roomFor(LOGITS, B * P.out.nout));
	const nOut = P.out.nout;
	return seen.map((_, q) => lg.subarray(q * nOut, (q + 1) * nOut));
};

// The planner: context (`ctx`) and the four mates (`per`, four rows) -> the
// pick scores (four mates, then nobody), each mate's catch-time scores, and
// each mate's state for the where-head.
export const plannerApply = (
	N: Nets,
	ctx: Float32Array,
	per: Float32Array,
	P: PlannerNet = N.planner,
	team?: ArrayLike<number>,
): { pick: Float32Array; dt: Float32Array[]; m: Float32Array[] } => {
	const tm = teamIn(P.c1.nin - ctx.length, team);
	let c = lin(cat(ctx, tm), P.c1, true);
	c = res(c, P.c2);
	const F = P.m1.nin - c.length - tm.length;
	const pick = new Float32Array(5);
	const dt: Float32Array[] = [];
	const ms: Float32Array[] = [];
	for (let k = 0; k < 4; k++) {
		let m = lin(cat(per.subarray(k * F, (k + 1) * F), c, tm), P.m1, true);
		m = res(m, P.m2);
		pick[k] = scoreOf(m, P.pick);
		dt.push(lin(m, P.dt, false));
		ms.push(m);
	}
	pick[4] = scoreOf(c, P.none);
	return { pick, dt, m: ms };
};

// The action planner: what the offense runs next before the ball moves on,
// and who is in it. Option 0 none; 1-3 the man with the ball drives, posts,
// isolates; 4 + 3k + (0 mate k sets him a ball screen, 1 takes a handoff
// from him, 2 cuts); 16 + 3k + j' mate k screens for mate j (j' his place
// among the other three). A score for each (`logit`, 28) and what each
// option is (`E`, 27 of them) for the heads below. `per` 4 rows of the
// mates', `pair` 12 rows (k then j) of each pair's.
export const actionsApply = (
	N: Nets,
	ctx: Float32Array,
	per: Float32Array,
	pair: Float32Array,
): { logit: Float64Array; E: Float32Array[] } => {
	const P = N.actions!;
	let c = lin(ctx, P.c1, true);
	c = res(c, P.c2);
	const F = P.m1.nin - c.length;
	const ms: Float32Array[] = [];
	for (let k = 0; k < 4; k++) {
		const m = lin(cat(per.subarray(k * F, (k + 1) * F), c), P.m1, true);
		ms.push(res(m, P.m2));
	}
	const E: Float32Array[] = [];
	for (let o = 0; o < 3; o++) {
		E.push(
			lin(
				cat(c, [o === 0 ? 1 : 0, o === 1 ? 1 : 0, o === 2 ? 1 : 0]),
				P.eh,
				true,
			),
		);
	}
	for (let k = 0; k < 4; k++) {
		for (let o = 0; o < 3; o++) {
			E.push(
				lin(
					cat(ms[k]!, [o === 0 ? 1 : 0, o === 1 ? 1 : 0, o === 2 ? 1 : 0]),
					P.em,
					true,
				),
			);
		}
	}
	const Fp = P.p1.nin - 2 * c.length;
	let q = 0;
	for (let k = 0; k < 4; k++) {
		for (let j = 0; j < 4; j++) {
			if (j !== k) {
				E.push(
					lin(
						cat(ms[k]!, ms[j]!, pair.subarray(q * Fp, (q + 1) * Fp)),
						P.p1,
						true,
					),
				);
				q++;
			}
		}
	}
	const logit = new Float64Array(28);
	logit[0] = scoreOf(c, P.none);
	for (let o = 0; o < 27; o++) {
		logit[o + 1] = scoreOf(E[o]!, P.score);
	}
	return { logit, E };
};

// An option's start (bins of 0.2 s) and, for a ball screen or handoff, the
// defense's coverage.
export const actionsHeads = (
	N: Nets,
	e: Float32Array,
): { dt: Float32Array; cov: Float32Array } => ({
	dt: lin(e, N.actions!.dt, false),
	cov: lin(e, N.actions!.cov, false),
});

// Where one of the men in it is 1.5 s after it starts (role 0 the offense's
// main man, 1 his partner, 2 and 3 their defenders), from where he is now: a
// mixture (weights, means and log spreads, tens of feet). `cov` -1 none.
export const actionsWhere = (
	N: Nets,
	e: Float32Array,
	dt: number,
	role: number,
	cov: number,
): { lw: Float32Array; mu: Float32Array; ls: Float32Array } => {
	const P = N.actions!;
	const x = new Float32Array(e.length + 1 + 4 + ACT_NCOV + 1);
	x.set(e);
	x[e.length] = dt / 5;
	x[e.length + 1 + role] = 1;
	x[e.length + 5 + cov + 1] = 1;
	const o = lin(lin(x, P.l1, true), P.loc, false);
	const lw = new Float32Array(ACT_KM);
	const mu = new Float32Array(2 * ACT_KM);
	const ls = new Float32Array(2 * ACT_KM);
	for (let k = 0; k < ACT_KM; k++) {
		lw[k] = o[5 * k]!;
		mu[2 * k] = o[5 * k + 1]!;
		mu[2 * k + 1] = o[5 * k + 2]!;
		ls[2 * k] = Math.min(2, Math.max(-4, o[5 * k + 3]!));
		ls[2 * k + 1] = Math.min(2, Math.max(-4, o[5 * k + 4]!));
	}
	return { lw, mu, ls };
};

// A ball screen as it is set (screenSet in engine.ts: what the screener
// sees then, in his own frame to the rim): fitted on every NBA ball screen
// in 189 SportVU games, set by the action labeller's test. One mixture over
// five - the log of 1 + tenths he stands on it; where he is when the time it
// looks to is up, along his line to the rim and across it; where the man it
// is for is when the ball leaves his hands, the same way (tens of feet):
// weights, means and log spreads.
export const screenOut = (
	N: Nets,
	x: Float32Array,
): { lw: Float32Array; mu: Float32Array; ls: Float32Array } => {
	const P = N.screenNet!;
	const o = lin(lin(lin(x, P.l1, true), P.l2, true), P.o, false);
	const lw = new Float32Array(SCR_KM);
	const mu = new Float32Array(SCR_D * SCR_KM);
	const ls = new Float32Array(SCR_D * SCR_KM);
	for (let k = 0; k < SCR_KM; k++) {
		const b = (1 + 2 * SCR_D) * k;
		lw[k] = o[b]!;
		for (let j = 0; j < SCR_D; j++) {
			mu[SCR_D * k + j] = o[b + 1 + j]!;
			ls[SCR_D * k + j] = Math.min(2, Math.max(-4, o[b + 1 + SCR_D + j]!));
		}
	}
	return { lw, mu, ls };
};

// Where the picked mate catches it: a mixture (weights, means and log
// spreads, of the move from where he is, in tens of feet).
export const plannerWhere = (
	N: Nets,
	m: Float32Array,
	dt: number,
	P: PlannerNet = N.planner,
): { lw: Float32Array; mu: Float32Array; ls: Float32Array } => {
	const x = lin(cat(m, [dt / 5]), P.l1, true);
	const o = lin(x, P.loc, false);
	const K = N.settings.kmPlanner;
	const lw = new Float32Array(K);
	const mu = new Float32Array(2 * K);
	const ls = new Float32Array(2 * K);
	for (let k = 0; k < K; k++) {
		lw[k] = o[5 * k]!;
		mu[2 * k] = o[5 * k + 1]!;
		mu[2 * k + 1] = o[5 * k + 2]!;
		ls[2 * k] = Math.min(2, Math.max(-4, o[5 * k + 3]!));
		ls[2 * k + 1] = Math.min(2, Math.max(-4, o[5 * k + 4]!));
	}
	return { lw, mu, ls };
};

// The formation: one more man laid (slot j: 0 the man with the ball, 1-4 his
// mates in planner order), seeing the ones already laid -> a score for each
// 2 ft cell of the half court (x then y).
export const formLogits = (
	N: Nets,
	ctx: Float32Array,
	per: Float32Array,
	pos0: Float32Array,
	vel0: Float32Array,
	dt: number,
	endk: Float32Array,
	placed: ArrayLike<number>,
	j: number,
	pre: number,
	team?: ArrayLike<number>,
): Float32Array => {
	const P = N.form;
	const tm = teamIn(P.c1.nin - ctx.length, team);
	let c = lin(cat(ctx, tm), P.c1, true);
	c = res(c, P.c2);
	const F = per.length / 4;
	const nrmX = (x: number) => x / 47;
	const nrmY = (y: number) => (y - 25) / 25;
	const xin: number[] = [...c];
	for (let s = 0; s < 5; s++) {
		xin.push(s === j ? 1 : 0);
	}
	for (let f = 0; f < F; f++) {
		xin.push(j > 0 ? per[(j - 1) * F + f]! : 0);
	}
	const mx = pos0[2 * j]!;
	const my = pos0[2 * j + 1]!;
	xin.push(
		nrmX(mx),
		nrmY(my),
		vel0[2 * j]! / 20,
		vel0[2 * j + 1]! / 20,
		Math.min(dt, 24) / 5,
	);
	for (let s = 0; s < 5; s++) {
		xin.push(nrmX(pos0[2 * s]!), nrmY(pos0[2 * s + 1]!));
	}
	for (let s = 0; s < 5; s++) {
		xin.push(
			nrmX(endk[2 * s]!) * placed[s]!,
			nrmY(endk[2 * s + 1]!) * placed[s]!,
		);
	}
	for (let s = 0; s < 5; s++) {
		xin.push(placed[s]!);
	}
	for (let s = 0; s < 5; s++) {
		xin.push(
			((endk[2 * s]! - mx) / 30) * placed[s]!,
			((endk[2 * s + 1]! - my) / 30) * placed[s]!,
		);
	}
	xin.push(...tm);
	let x = lin(xin, P.h1, true);
	x = res(x, P.h2);
	x = res(x, P.h3);
	const lg = lin(x, P.o, false);
	const [nx, ny, gw] = N.settings.formGrid;
	const KB = N.settings.formKernBins;
	for (let s = 0; s < 5; s++) {
		if (!placed[s]) {
			continue;
		}
		const kind = s === pre ? 0 : s === 0 ? 1 : 2;
		const ex = endk[2 * s]!;
		const ey = endk[2 * s + 1]!;
		for (let cx = 0; cx < nx; cx++) {
			const dx = (cx + 0.5) * gw - ex;
			for (let cy = 0; cy < ny; cy++) {
				const dy = (cy + 0.5) * gw - ey;
				const d = Math.min(Math.hypot(dx, dy), KB);
				lg[cx * ny + cy]! += N.kern[kind * (KB + 1) + Math.floor(d)]!;
			}
		}
	}
	return lg;
};
