import type { Acting } from "./acting.ts";
import {
	addApart,
	BALLS,
	ballsOf,
	leanApart,
	startApart,
} from "./leanApart.ts";
import { breathOf } from "./loopTime.ts";
import {
	type Ease,
	type AtEase,
	easeAt as easeOf,
	easedArms,
	easedBack,
	easedFace,
	easedPose,
	easedSink,
	easeFrom,
	easesIn,
	type Free,
	looksAt,
	type Look,
} from "./atEase.ts";
import { type Aim, aimAt } from "./aims.ts";
import { facesLike } from "./facing.ts";
import type { Tended } from "./embrace.ts";
import { signalArm } from "./signalArms.ts";
import {
	bounceOf,
	crossHand,
	crossMs,
	crossSample,
	eachContact,
	type FeetApart,
	liveDribble,
	lastT0,
	otherHand,
	rateOf,
	type ContactSink,
	type CrossSegment,
} from "./dribbleClock.ts";
import type {
	Act,
	ArenaShot,
	BallEnd,
	BallSeg,
	FxKind,
	Fx,
	CourtTimeline,
	Gesture,
	Huddle,
	KeptSteps,
	Move,
	Sep,
	Sits,
	Track,
} from "./director.ts";
import {
	chestOn,
	chestOut,
	chestUp,
	loadFromSamples,
	pushOf,
	TIP_HS,
	tipOf,
	type Load,
} from "./bodyLean.ts";
import { dunkHeight } from "./dunkFlight.ts";
import { type HuddleWay, huddleSitting, huddleWays } from "./benchLife.ts";
import { backedAt, backedYaw } from "./backed.ts";
import { bankBy } from "./bank.ts";
import { BeatGrid } from "./beatGrid.ts";
export { bankFrom } from "./bank.ts";
import { turnBetween, wrapAngle } from "./turnCurve.ts";
import type { Staged } from "./parts.ts";
import {
	type RunSeen,
	runBefore,
	runCount,
	runMove,
	runMoveOr,
	runT0,
	runT1,
	SEEN_RUNS,
	seenOn,
	STILL_PLACES,
	STILL_RUNS,
	type StillLeg,
	type StillSeen,
	STRIDES_PER_RUN,
	stridesInto,
} from "./runs.ts";
import {
	COURT_H,
	COURT_W,
	HUDDLE_Y,
	RIM_Z,
	benchX,
	rimPt,
	endX,
	rimXAt,
	type Pt,
	type Pt3,
	type Side,
} from "./geometry.ts";
import {
	alongShape,
	evenShape,
	keepThrough,
	runShape,
	type RunShape,
} from "./motion.ts";
import {
	playAt,
	qBack,
	qMul,
	qPart,
	qRolled,
	qSpun,
	type Quat,
	SAMPLE_MS,
	spinAlong,
	spinOffFloor,
	turnAt,
	turnsOf,
} from "./physics.ts";
import { floorRollAt } from "./floorRoll.ts";
import {
	pow,
	sameCos,
	sameEverywhere,
	sameExp,
	sameHypot,
	sameLog,
} from "./sameMath.ts";
import {
	LEG_SHARE,
	type OwnGait,
	type StepKind,
	stepKindOf,
	stepsPerSecond,
} from "./possession/gait.ts";
import { ownTime } from "./ownTime.ts";
import { type Look as OwnLook, packageOf } from "./possession/packages.ts";
import {
	freshStart,
	LEN_MIN,
	stepThrough,
	strideOf,
	stridesThen,
	type StepLeg,
	type Stepping,
	type Stretch,
} from "./stepping.ts";
import {
	DOWN,
	GRAVITY,
	heightInAir,
	highOf,
	type InHand,
	inHandOf,
	palmDown,
} from "./bounce.ts";
import { armMoved } from "./contact.ts";
import {
	lipAhead,
	lipOf,
	lipWithin,
	outOfRing,
	ringBy,
	slamHand,
	SLAM_MS,
} from "./ironHands.ts";
import { type Torso, torsoShape } from "./bodyShape.ts";
import { degreesToMeet, leanOnto, PUSH } from "./press.ts";
import { type Feel, FEELS, whichArm } from "./feel.ts";
import {
	ANIMS,
	blockContact,
	LAYUPS,
	lobbedShown,
	baseOf,
	armReaching,
	mixArm,
	armOff,
	BALL_AT,
	bodyOf,
	bowed,
	CATCH_SHOWN,
	bounceAt,
	footTurned,
	hipsRest,
	strideHips,
	flexOf,
	footDown,
	gripOf,
	dribbleAhead,
	CROSS_AHEAD,
	CROSS_AT,
	bounceSpot,
	spotByMove,
	type BounceSpot,
	dribbleIn,
	inAhead,
	IN_BY,
	isGait,
	legDown,
	type LegClock,
	legPhases,
	legReachTo,
	legsOnClock,
	carried,
	caughtArms,
	targetHands,
	type BallAt,
	carryAt,
	holdBall,
	holdBetween,
	isMove,
	keyedSmooth,
	lerpPose,
	mirror,
	type DribbleMove,
	MOVE_BALL,
	moveAnim,
	moveWith,
	moveFloor,
	pose,
	dunkKeysOf,
	type ActKeys,
	poseNow,
	posed,
	shortLift,
	dribbleOver,
	handled,
	shortSteps,
	swingsFree,
	lenMost,
	RUN_STYLE_MID,
	runStyleOf,
	type RunStyle,
	guideHand,
	ownWay,
	tripleWith,
	shotWith,
	styledRun,
	styledStance,
	styleUnit,
	headOf,
	skeleton,
	SLIDE_NARROW,
	standingReach,
	palmOf,
	underPalm,
	type AnimName,
	type Body,
	FOOT_IN_MOST,
	FOOT_OUT_MOST,
	pastBack,
	type FootAt,
	type Hand,
	type Limb,
	type Pose,
	type Posed,
	type Skeleton,
	type V3,
	type HoldOn,
	POINT,
	JUMPER,
	v3,
} from "./poses.ts";
import type { HandGrip } from "./sculpt.ts";
import {
	type Brace,
	type FootPlanner,
	type FootStep,
	footPlanner,
	GATHER_LANDS,
	type HeldSpan,
	SLIDE_OFF,
	SLIDE_UNDER,
} from "./possession/footsteps.ts";
import { stepsApart } from "./possession/stepsApart.ts";
import {
	LEG_KEPT,
	legInto,
	goesX,
	goesY,
	heelUp,
	OWN_ROUND,
	roundOwn,
	SWING,
	SWING_ENDS,
	swingInto,
} from "./possession/legRoom.ts";
import {
	armsFor,
	type Catch,
	catchOf,
	handsAt,
	takenIn,
	type Taking,
} from "./moves/catch.ts";
import {
	type Follow,
	followAt,
	followed,
	followFor,
	type Following,
	thrownFor,
} from "./moves/follow.ts";
import { type Loose, type Take, takeOf, takesAt } from "./moves/takes.ts";
import {
	BEAT,
	chosen,
	LEAN_FREE,
	FACINGS,
	PARAM as FILM_PARAM,
	type FilmPath,
	PAD,
} from "./film/choose.ts";
import {
	bendThrough,
	passOn,
	leapBends,
	freeBends,
	shotBends,
	chainAt,
	FILM_MS,
	faceBy,
	type FilmChain,
	fitStep,
	type FootDone,
	footOnSteps,
	type Placed as HimAt,
	READS,
	type StepFit,
	stepsOn,
	addGive,
	givesJoined,
	givesOver,
	givesPacked,
	givesRead,
	turnedAt,
	turnsJoined,
	turnsLaid,
	turnsOff,
	turnsPacked,
	turnsRead,
} from "./film/chain.ts";
import { filmBeside, filmLeg } from "./film/beside.ts";
import { jumperTimingOf } from "./jumpers.ts";
import {
	AT as FILM_AT,
	BALL,
	HOLDS,
	BEATS,
	type FilmLib,
	bareOf,
	isBare,
	isLeap,
	isPass,
	isShot,
	LEAP_DOWN,
	LEAP_FROM,
	leapBeat,
	FREE_FROM,
	FREE_PER,
	shotBeat,
	SHOT_FROM,
	SHOT_ON,
} from "./film/library.ts";
import {
	type FilmBeats,
	type FilmHands,
	handsOnFilm,
	heldOnFilm,
	newHands,
	type OnBeats,
} from "./film/dribble.ts";
import { filmFor, filmIn } from "./film/load.ts";
import { onTakes, takenAt, takenYaw, takesBend } from "./film/takes.ts";
import {
	armSent,
	handTo,
	snapsBy,
	FOLLOW_MOST,
	followsBy,
	GIVE_MOST,
	givesBy,
	ridesBy,
	sentBy,
	type Throw,
	THROW_MOST,
	type Vec,
} from "./film/throw.ts";
import { CUT_DRIBBLE, CUT_MS, type CutBy, cutBy, cutOn } from "./film/cut.ts";
import {
	type ChainPass,
	passesOver,
	passFor,
	type PassTold,
} from "./film/passes.ts";
import { libraryNow } from "./moves/load.ts";
import { type Game, moverAhead, selfAt, shareOf } from "./mover/men.ts";
import {
	type Film,
	BLOCK,
	DUNK,
	finishFor,
	MADE,
	madeFor,
	finishesNow,
	filmTurnAt,
	SAYS as SAID,
	overAt,
	finishesVersion,
} from "./moves/finish.ts";
import { fellKeys, freeMs, goneAt, type Gone } from "./moves/falls.ts";
import { stagingBeat } from "./stagingTick.ts";
import { type Moved, movedAt, type Moves } from "./moves/read.ts";
import { trunkOf } from "./moves/retarget.ts";
import {
	asMenGo,
	bearing,
	bearingOwn,
	facesHoop,
	LEG,
	PATH_AT,
	SAYS,
	stoodAt,
	tellFoot,
	hoopCounts,
	tellHoop,
	TOLD_HOOP,
	tellLow,
	tellPath,
	TOLD,
} from "./moves/bearing.ts";
import { ballWay, type Held } from "./moves/ballWay.ts";
import {
	LOOK_MS,
	PIECE_ARMS,
	PIECE_AT,
	PIECE_LOW,
	PIECE_SAYS,
	PIECE_TOLD,
	type Piece,
	pickPiece,
	playPiece,
} from "./moves/pieces.ts";
import {
	CROSS_IN,
	CROSS_OUT,
	HANDLER_AT,
	HANDLER_SAYS,
	HANDLER_TOLD,
	type HandlerPiece,
	NEAR_MOST,
	pickHandler,
	playHandler,
} from "./moves/handler.ts";
import {
	HESITATES_STEP,
	type Hesitation,
	hesitatingAt,
	hesitationsIn,
} from "./moves/hesitates.ts";
import { thrownAt } from "./moves/thrown.ts";
import {
	bellOf,
	POISE_READS,
	poiseLean,
	poiseLow,
	poiseNear,
	poiseOwn,
	poiseWide,
	waiting,
	LEG_MOST,
	weightOver,
} from "./moves/poise.ts";
import { levelOf, paceLean, setLean } from "./moves/level.ts";
import { ridesLean, ridesLow } from "./moves/rides.ts";
import {
	backStopping,
	brakeLow,
	driveBend,
	driveSwing,
	drives,
	outStopping,
	WEIGHT_FROM,
	WEIGHT_TILL,
	WEIGHTS,
	weighStep,
	weightAt,
} from "./moves/weight.ts";
import {
	HANDS_SAYS,
	HANDS_WHILE,
	type HandsTold,
	handsPick,
	onBallHands,
} from "./moves/onBall.ts";
import {
	carriedOff,
	FOOTING_REACH,
	FOOTING_STEP,
	newSoles,
	pushedFrom,
	soleDown,
	toFooting,
	weightShared,
} from "./moves/footing.ts";
import { footAhead, footStrays, slideStep, strideOwn } from "./moves/slides.ts";
import { acrossOf, heelOver, leftBehind, toesUp } from "./moves/swing.ts";
import {
	type Stroll,
	type StrollFoot,
	strollHeel,
	strollRoll,
	strolls,
	strollUp,
} from "./moves/stroll.ts";
import {
	type Guard,
	handOn,
	KEEP_NEAR,
	KEEP_STEP,
	keptArm,
	keptWith,
	keptWithin,
	keptBy,
	onBallShare,
} from "./keepBall.ts";
import { keepIn, PLAYS_KEPT } from "./keepRound.ts";
import { heldClear, newSolid, solidInto } from "./ownBody.ts";
import { clipFrom, PUT_MS } from "./withinShot.ts";

// WHERE EVERYTHING IS AT A MOMENT.
//
// The director wrote down intentions over time; this reads them back at any
// instant t. Pure, so the renderer can ask about any frame (and a seek can jump
// anywhere) and the tests can sample a whole game.

const clamp01 = (u: number) => Math.min(1, Math.max(0, u));
const ease = (u: number) => 0.5 - 0.5 * Math.cos(Math.PI * clamp01(u));

// Index of the last item with key <= t (items sorted by key), or -1.
const lastIndex = <T>(list: T[], t: number, key: (x: T) => number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (key(list[mid]!) <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};

// The same for lists ordered by the first value in each pair.
const lastFirst = (
	list: readonly { readonly 0: number }[],
	t: number,
): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (list[mid]![0] <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};

// WHAT IS OFF HIS HEAD: the point `by` of it (his head's own units - across
// his face, down it, out of it: see gpu/heads3d.ts headPose) is at `at` (feet,
// his frame), its `down` and its `out` ways square to each other there.
export type OffHead = {
	by: readonly [number, number, number];
	at: V3;
	down: V3;
	out: V3;
	// The hand it is in (not shaded by it: none, set down).
	hand?: "L";
	// How far off his head it is, being taken off it (0 on it, 1 there: all of
	// the way, if not said).
	far?: number;
};
// An act's keys (see poses.ts ANIMS): each fraction of it, and the pose.
export type PlayerState = {
	pid: number;
	team: Side;
	shown: boolean;
	// Between two moments worked out (see poseBeat.ts): the one he is on his
	// way to - what his body is posed as.
	next?: PlayerState;
	// His pose worked out already, by whoever moves him (another sport's
	// men - see field3d gridiron.ts): what he is doing no matter here.
	posed?: Posed;
	// (And how each hand is held, with it: his right, his left.)
	grips?: readonly [HandGrip, HandGrip];
	// What goes on his head in his sport (see ownKit.ts onHeads), off it: in
	// his hand, or set down by him.
	offHead?: OffHead;
	// Where his feet are, as planned step by step (the new possession sim's
	// men - see footsteps): on the floor, how far up, which way each points,
	// how far up onto its toes. His legs reach for them (see poses.ts
	// reachFeet).
	feet?: readonly [FootHere, FootHere];
	// And how high his hips ride over them (a typical man's), and how much
	// of that is so - see ridingOf.
	ride?: readonly [number, number];
	// (Going over from one thing to the next: what that was worked out from -
	// how much he is on his steps, how long each foot is down, his pace - and
	// how high his hips go on as they were, feet, and how much of that is so
	// rather than where the next alone has them, 0 to 1: see hipsCarried.)
	riding?: readonly [number, number | undefined, number];
	// LEANT OFF A MAN HE WOULD BE IN (see apartNow): how far he is tipped over his
	// feet for it, forward and to his left (degrees) - last of all, on however he
	// holds himself.
	apart?: readonly [number, number];
	carry?: readonly [number, number];
	// (Just down out of a jump: how far his legs give to it, feet - see
	// givesDown.)
	gives?: number;
	// (Pushing up off the floor into a jump: how high his hips are over where
	// they are stood up straight, a typical man's feet, and how much of that is
	// so - see pushesUp.)
	springs?: readonly [number, number];
	// (And his legs, right and left, as men's are going up off that foot or
	// those feet: thigh, knee, how much of that is so - see legsOff - and how
	// much of a foot he is not pushing off is still his step's.)
	leap?: readonly [Leg, Leg];
	// How he carries himself going the way he goes, as men on film do, and
	// how much of him that is (see bearsAt).
	goes?: Bears;
	// Backpedalling at a pace, how far up out of the backpedal's crouch he
	// comes (0 to 1 - see BACK_UP).
	upright?: number;
	x: number;
	y: number;
	z: number;
	// Which way he faces on the floor, radians (0 = toward the right rim).
	yaw: number;
	anim: AnimName;
	// How far through the animation (0 to 1).
	phase: number;
	// His act's own keys this time, in place of its anim's: a finish at the
	// rim played from film (see moves/finish.ts).
	keys?: ActKeys;
	moving: boolean;
	// Getting going or pulling up, how long each leg's stride is, as a share
	// of a full one - right, left (see shortSteps).
	stepLen?: [number, number];
	// On steps of his own, how far each foot is through its own - see
	// LegClock: each leg's stride picture there, whatever beat his arms go
	// on.
	clock?: LegClock;
	// How hard he is getting going (up to 1, all he has) or pulling up (down
	// to -1): he drives into it, or sits back against it (see driven).
	drive?: number;
	// His own way of carrying himself, where he has one (see ownStyleOf) -
	// otherwise runStyleOf's, by who he is.
	style?: RunStyle;
	// How hard he is turning as he runs (to 1, all a man can; round to his
	// left positive): he leans into the turn (see banked).
	bank?: number;
	// All of him tipped over his feet (degrees, forward and to his left):
	// with how hard he is speeding up, pulling up and turning (see tipAt),
	// and rocked back off a man he has just come together with (joltAt).
	over?: [number, number];
	// (Of that, how much is for how hard he goes - see tipAt: the way men on
	// film lean has it in it already, see `goes`.)
	tip?: readonly [number, number];
	// Up against a man of theirs, his weight on him (see press.ts, pressAt):
	// the way to him across the floor, as long as how much he is (0 to 1).
	against?: readonly [number, number];
	// His chest on past that, on his hips (degrees, forward and to his left):
	// out over his feet to get going, up over them to stop, on into a turn or
	// off a man (see chestAt) - and how much of how he leans is this and his
	// weight over the foot he stands on (0 to 1), not `drive` and `bank`'s
	// own (see poseFor).
	chest?: [number, number, number];
	// Impulse in body coordinates during a contested finish (forward, left).
	finishHit?: [number, number];
	// Down out of a finish at the rim from film: how the filmed man has him,
	// and how much (see downOf).
	comesDown?: { q: Pose; w: number };
	// How far up off the floor he is for his legs to hang loose under him (0
	// on it, to 1 - see hanging): worked out from how high he is, if not said
	// (his picture is made standing on the floor, and told).
	aloft?: number;
	// Pulled up mid-stride: his foot up off the floor come down this far (0
	// to 1 - see footDown).
	down?: number;
	// The ball in his hands - not bouncing on a dribble - so it is drawn with
	// him, his hands on it.
	holding?: boolean;
	// Just after it came into his hands - caught, or picked up off his
	// dribble - how far his hands have closed on it (0 to 1): they meet it,
	// not snap to it. And just after he let it go - a shot, a pass - how
	// much they are still where it was: they come off it, not snap away.
	grip?: number;
	// (Picked up - off his dribble, off the floor - when: his hands close on it
	// from where his arms were then - see gripped.)
	gripFrom?: GripFrom;
	// How far through a bounce of his dribble (0 the ball in his hand at the
	// top), when he is dribbling: his hand rides it - this one.
	dribble?: number;
	dribbleHand?: Hand;
	// A bounce that takes it across to his other hand: the hand it leaves.
	dribbleFrom?: Hand;
	// (How, on the move, if not in front of him: see moveOver in poses.ts.)
	dribbleBy?: DribbleMove;
	// How tight on him the nearest of theirs in front of him is (0 to 1):
	// up on him, his dribble is kept in by his hip, not out in front.
	tight?: number;
	// How much he is working his man in front of him (0 to 1): down in his
	// stance, his other arm up in front of him (see frontAt).
	ready?: number;
	// How much room he has to dribble in, nobody of theirs near him (0 to
	// 1): the ball comes up that much higher (see frontAt).
	open?: number;
	// Where his bounce hits the floor (feet, from his hips: out in front of
	// him, and out to the side of the hand it is in), by how quick he goes
	// and how near the nearest of theirs is - his hand works it over there
	// (see bounceSpot).
	bounceTo?: BounceSpot;
	// That much higher (feet) at the top of his bounce, by how long it
	// takes (see dribbleClock).
	lift?: number;
	// How high the ball is at the top of it - the last of its tops, or the
	// next (feet, a typical man's: see highNow).
	high?: number;
	// How far round behind him each hand is with it, his right and his left,
	// taking it behind his back (0 to 1: see roundNow).
	round?: readonly [number, number];
	inHand?: InHand;
	// How much room there is in front of him (feet), with anybody that near
	// the way he faces: he leans in no further than that leaves (see
	// headKept).
	room?: number;
	// And to his left and right (feet), with anybody that near beside him:
	// he tips over to that side no further than that leaves.
	roomSide?: readonly [number, number];
	// How far each arm (right, left) is drawn in toward his chest, off a man
	// it would be in (0 to 1: see tuckAt).
	armsIn?: [number, number];
	// How low he keeps his dribble, his own way (-1 to 1: see dribbleLow).
	low?: number;
	// How easy he is about it (0 to 1): nobody near him, way out from the
	// rim, walking it up - stood up tall, the ball up round his waist, the
	// other arm loose (see calmAt).
	calm?: number;
	// His own way of dribbling it (0 to 1, the same every time: see easy in
	// poses.ts) - how far down in his stance, his other arm, how high.
	flair?: number;
	// Doing something with his arms on the run - a catch, a pass, a hand at
	// the ball: the stride his legs keep on with under it (see STRIDE_ACTS).
	stride?: Stride;
	// His hands up as a target for a pass on its way to him (0 to 1).
	target?: number;
	// A ball not in his hands but near them - in the air, loose, or in
	// another man's - from where he stands (feet; up, from his feet as he
	// is off the floor): his hands meet it (see sculpt.ts) - flat on it,
	// `held` in another man's hands or on his dribble.
	ballBy?: { x: number; y: number; z: number; held?: boolean };
	// A hand of his on another man's body - a hand check, an arm bar, boxing
	// him out - flat on him, its fingers open (see scene.ts, sculpt.ts).
	palmOn?: { R?: boolean; L?: boolean };
	// His arms round another man, his hand in his: where they go on him, and
	// how far he bends to him for it (see embrace.ts).
	hold?: HoldOn;
	// Whom his hands are at work on, and where on him (see embrace.ts).
	tends?: Tended;
	// An arm of his that would be inside another man's body kept off it: how
	// far its elbow and its hand go (three each, in his own frame, in steps
	// of HANDS_OFF_STEP feet - see handsOff.ts).
	handsOff?: {
		R?: [number, number, number, number, number, number];
		L?: [number, number, number, number, number, number];
	};
	// (And a leg of his that would be in another man's: how far its knee and its
	// ankle go, two each, in his own frame - see handsOff.ts legsOffBodies.)
	legsOff?: {
		R?: [number, number, number, number];
		L?: [number, number, number, number];
	};
	// (His arms eased out of the men, and of himself, through the steps either
	// side: he is on a timeline - see handsOff.ts.)
	easedOff?: boolean;
	// (How quick his hands go by his own body, feet a second: right, left.)
	handPace?: readonly [number, number];
	// The ball his, how far it and his hands on it go to be off the men of
	// theirs up on him (in his own frame, in steps of KEEP_STEP feet - see
	// keepBall.ts, keepAt).
	keep?: readonly [number, number, number];
	// How far the ball goes from where his move has it as it comes into his
	// hands, as they carry it and as it leaves them (see ballTrue.ts), and how
	// much of the way each hand goes with it (his own frame, feet).
	withBall?: WithBall;
	// He throws it, or has just caught it (see film/throw.ts).
	throws?: Throws;
	// Just into this out of what he did before (see film/cut.ts).
	cut?: Cut;
	// The ball in his hands, him stood with it: where it is now - see wayAt.
	ballAt?: BallAt;
	// On his dribble, how far each hand goes from where his arm works it to
	// be on the ball (his own frame, feet) - see pushOnto.
	push?: { R?: V3; L?: V3 };
	// The ball in his hands: how far round from the way he faces it faces
	// (radians; see facesTo).
	ballFace?: number;
	// Up for a dunk: the jump a typical player makes to throw it down (feet),
	// the rim, and how much his hands are on it (0 to 1). His own build
	// decides how high he really goes - see withBody.
	// (With only the hand he threw it down with on it, `one`.)
	dunk?: {
		leap: number;
		rim: Pt3;
		grip: number;
		one?: boolean;
	};
	// Throwing it down: the ball, his hand still on it, and how much the hand
	// or hands he threw it down with are on the iron (0 to 1) - see slammed.
	slam?: { ball?: Pt3; lip: number };
	// Up for the tip: the ball his hand goes to meet, how far on its way to
	// it his hand is (0 to 1) - and, once his own jump is known (see
	// withBody), where it is from his feet.
	// (`up`, jumping for one: the jump as it was worked out, for a man of that
	// reach. `wrist`: `at` is where his wrist is to be for it, not the ball.)
	// (`wr`: his hand bent back at the wrist, degrees, if not as for a tip.)
	tap?: {
		at: Pt3;
		w: number;
		rel?: V3;
		wr?: number;
		up?: { reach: number; leap: number };
		wrist?: true;
	};
	// Up at a shot out on the floor: when it is let go of (see contestOnto).
	aim?: number;
	// A finish caught on his way into it: how far his arms are out in front
	// for the ball (0 to 1 - see caughtArms).
	catching?: number;
	// A pass on its way to him, or just into his hands: where they are for it,
	// and how he goes with it (see takingAt, moves/catch.ts).
	taking?: Taking;
	// His jumper gone, his arms left up after it (see moves/follow.ts).
	follows?: Following;
	// Up for the ball where it will be: the jump a typical player makes to
	// get his hands there (feet) - his own reach decides how high he really
	// goes (see withBody).
	reach?: number;
	// His move done the other way round: his left doing what its right does.
	mirror?: boolean;
	// His legs turned under him from the way he faces (degrees - see Pose).
	legs?: number;
	// On his strides, each foot's own turn on top of that (degrees, right,
	// left - see Pose's footN): down, it points where it came down pointing
	// (see footLock).
	lock?: [number, number];
	// Stepping over out of the last move, how far he has gone since it
	// changed, in his own frame (feet ahead, to his side): a foot still down
	// stays where it was on the floor (see SLIP_MOST).
	slip?: [number, number];
	// His head turned from the way he faces, to keep the ball in sight
	// (degrees, the way his yaw turns - see lookAt).
	look?: number;
	// How far round ahead of his hips his chest is, coming round to
	// something (degrees, his right +): see CHEST BEFORE HIPS.
	ahead?: number;
	// Shuffling, the way he goes - ahead, and across to his left (a length
	// up to 1, as much of it as counts: none all but stood still): partly
	// ahead or behind as well as across, each foot steps out along it (see
	// slanted).
	way?: [number, number];
	// Turning where he stands: each leg's own turn (degrees - see Pose) and
	// how far each foot is up off the floor stepping round (0 to 1) - right,
	// left; turn, turn, up, up.
	pivot?: [number, number, number, number];
	// Just after a change of move: the last move as it was when it changed,
	// and how much of his pose is still that (1 all, 0 none) - and, if it
	// differs, how much of his arms and the turn of his shoulders - see
	// poseOf.
	from?: Blend;
	// One arm saying something while the rest of him goes on (see armAt):
	// which, its angles (as a pose has them), and how far into them it is
	// (0 to 1).
	arm?: ArmPose;
	// What he does with his hands and himself stood about, the ball dead (see
	// atEase.ts): over how he stands, under whatever that arm says.
	ease?: AtEase;
	// Real movement on him, as staged (see moves/): a captured man's, as
	// much of him as it says.
	moved?: Moved;
	// His breath, stood or sat at his ease (-1 out, 1 in - see loopTime.ts
	// breathOf): his chest up and back with it.
	breath?: number;
	// How he holds himself for how he feels (see acting.ts): his chest over
	// and his head down so far (degrees), and so much more of a breath.
	bears?: readonly [number, number, number];
	// How he is with those around him: what his eyes are on, his nods, his
	// face (see acting.ts).
	act?: Acting;
	// On the bench just off the floor, a white towel of his own: round his
	// neck, or in his hand (see benchLife.ts benchWorn, benchHeld.ts).
	towel?: boolean;
	// A coach with his board: on his knee in the huddle, in his hand there
	// and back (see crew.ts huddleWalk, benchHeld.ts).
	board?: boolean;
	// A cap in his hands, not on his head yet (see benchHeld.ts capBy): its
	// front's color and its panels', how much it is in both hands (0 in his
	// right only, to 1), and how far up on his head (0 to 1).
	cap?: { crown: string; panel: string; both: number; head: number };
};
// His legs on a stride - its gait and how far through it - for so much of
// them (0 to 1) under whatever his arms are doing.
export type Stride = {
	anim: AnimName;
	phase: number;
	w: number;
	// (Short steps, getting going or pulling up - see stepLen.)
	len?: [number, number];
};
// A move he is easing out of (see blendInto).
export type Blend = {
	// Stride height at the transition, including earlier blended poses.
	strideLift?: number;
	anim: AnimName;
	phase: number;
	stepLen?: [number, number];
	// The ball in his hands then: carried as that move carries it.
	held?: true;
	dribble?: number;
	dribbleHand?: Hand;
	dribbleFrom?: Hand;
	dribbleBy?: DribbleMove;
	tight?: number;
	ready?: number;
	open?: number;
	bounceTo?: BounceSpot;
	lift?: number;
	high?: number;
	round?: readonly [number, number];
	inHand?: InHand;
	low?: number;
	calm?: number;
	flair?: number;
	stride?: Stride;
	target?: number;
	mirror?: boolean;
	w: number;
	// When it changed, and how long he takes over it, all told (ms).
	since?: number;
	over?: number;
	arms?: number;
	// (How long they take over it, all told, ms.)
	armsMs?: number;
	// Turning where he stood as it changed (see pivot); each leg's turn under
	// him as it showed then (see legs), right, left; and the way he faced.
	pivot?: [number, number, number, number];
	turns?: [number, number];
	// And each foot's own turn then (see lock), and how hard he was going at
	// it (see drive).
	feet?: [number, number];
	drive?: number;
	bank?: number;
	facing?: number;
	down?: number;
	// Shuffling then, the way he went (see way).
	way?: [number, number];
	// Changed again while still easing out of the move before: that one,
	// and how much of it was still in him then.
	from?: Blend;
	// Stepped out of it, a foot at a time, rather than eased (see
	// startsOff) - or, easing between two gaits by how quick he goes (an
	// official's walk into his run), never stepped: his legs go with his
	// pace, back and forth with it.
	step?: true;
	paced?: true;
	// Where he was as it changed.
	spot?: [number, number];
	// Itself still stepping over out of the move before, how far he had gone
	// since that one changed, in his own frame then (see slipOf).
	slip?: [number, number];
	// (His act's own keys, as Doing has them.)
	keys?: ActKeys;
};
export type ArmPose = {
	hand: Hand;
	sh: number;
	el: number;
	ab: number;
	wr: number;
	w: number;
	// The elbow tucked in under it, as a shooter's is (see Pose).
	tuck?: number;
	// A finger out: pointing.
	point?: boolean;
	// Saying something with it (a point, a call for the ball, a wave) - not
	// an arm on a man.
	say?: boolean;
	// Its hand balled into a fist, or three fingers up - and, letting it out,
	// how far his mouth is open with it (0 to 1, at all of the arm).
	grip?: "fist" | "three" | "target";
	yell?: number;
	// His other arm saying something of its own with it (so much of it as `w`
	// of this one's): a helper's, one at the ball and one at his man.
	other?: {
		sh: number;
		el: number;
		ab: number;
		wr: number;
		w: number;
		point?: true;
		grip?: "target";
	};
	// Both arms the same way.
	both?: boolean;
	// As an act has his arms (see poses.ts), so far through it, whatever the
	// rest of him is doing - and as much of how it has him lean and turn
	// (see actedOver): not where these angles put them. (The left arm's for
	// the right's and the right's for the left's, `mirror`.)
	as?: { anim: AnimName; phase: number; mirror: boolean };
};

export {
	beatsAt,
	beatTime,
	CROSS_RATE,
	DRIBBLE_RATE,
	dribbleStart,
	rateOf,
} from "./dribbleClock.ts";

// Resolve the actual move once per bounce. The sound track and all
// views use the same movement samples as the player's pose.
const movingAt = (tr: Track, t: number) => spotAt(tr, t).moving;
const crossMoveAt = (tl: CourtTimeline, seg: CrossSegment, t: number) =>
	crossSample(tl, seg, t, movingAt, (tr, at) => feetApart(tl, tr, at));

export const dribbleContacts = (
	tl: CourtTimeline,
	emit: ContactSink,
	from?: number,
	to?: number,
) =>
	eachContact(tl, movingAt, emit, (tr, at) => feetApart(tl, tr, at), from, to);

// (How a bounce of a dribble goes: see bounce.ts.)
export { DOWN };

// Where his bounce hits the floor: see bounceSpot. Taken across to his
// other hand, it goes down between his feet, just in front of his shins -
// further out in front of him as he goes on through it.
// (NBA tracking: across, 0.1 ft in front of the middle of him - ours were
// 1.8 in front of his hips. Under his hips it went through his knees.)

export const offenseAt = (tl: CourtTimeline, t: number): Side => {
	const i = lastFirst(tl.poss, t);
	return i >= 0 ? tl.poss[i]![1] : 1;
};

// Whose ball it is as one man has it: when it changes hands, nobody is of
// the other mind the instant it does - one is quick to see it, the next a
// beat behind (see ownTime.ts) - so ten men never go from the one way of
// standing, and looking, to the other in the same frame.
const SEES_TURN = [60, 520] as const;
const sideAt = (tl: CourtTimeline, tr: Track, t: number): Side => {
	const i = lastFirst(tl.poss, t);
	if (i < 1) {
		return offenseAt(tl, t);
	}
	const [at, side] = tl.poss[i]!;
	const was = tl.poss[i - 1]![1];
	return was !== side &&
		t < at + SEES_TURN[1] &&
		t < at + ownTime(tr.pid, at, ...SEES_TURN)
		? was
		: side;
};

// A jump ball not yet tipped, or on its way still to whoever it is tipped to:
// nobody's ball, and nobody down in a stance for it.
const TIPPED_MS = 800;
const jumpBallAt = (tl: CourtTimeline, t: number): boolean =>
	tl.jumps?.some(([t0, tip]) => t >= t0 && t < tip + TIPPED_MS) ?? false;

// (The ball's segment at t is asked of it many times a frame, each a little
// after or before the last: the one found the time before looked at first -
// that one, or the next, if it is the one found by halves, as in a list in
// time order it is the only one it can be. Its list only pointed at: a game
// let go of is not kept for this.)
let ballSeen: WeakRef<readonly BallSeg[]> | undefined;
let ballSeenAt = -1;
// (While nobody moves - see whileStill - pointed at itself, till that is
// done: looking up what is only pointed at was most of what this took.)
let ballStill: readonly BallSeg[] | undefined;
const lastBallAt = (list: readonly BallSeg[], t: number): number => {
	if (
		ballStill === list ||
		(ballSeen !== undefined && ballSeen.deref() === list)
	) {
		if (stillNow !== 0) {
			ballStill = list;
		}
		const n = list.length;
		for (let h = ballSeenAt; h <= ballSeenAt + 1; h++) {
			if (
				h >= 0 &&
				h < n &&
				list[h]!.t0 <= t &&
				(h + 1 === n || list[h + 1]!.t0 > t)
			) {
				ballSeenAt = h;
				return h;
			}
		}
	} else {
		ballSeen = new WeakRef(list);
		ballStill = undefined;
	}
	ballSeenAt = lastT0(list, t);
	return ballSeenAt;
};
export const ballIndexAt = (tl: CourtTimeline, t: number): number =>
	Math.max(0, lastBallAt(tl.ball, t));
export const ballSegAt = (tl: CourtTimeline, t: number): BallSeg | undefined =>
	tl.ball[ballIndexAt(tl, t)];

// The ball in play at the i'th of its segments: in a man's hands, or on
// its way from one to another - straight there, or off the floor between
// them (a bounce pass is two flights, down to the floor and back up).
export const liveSeg = (list: readonly BallSeg[], i: number): boolean => {
	const s = list[i];
	if (s?.kind === "hold") {
		return true;
	}
	if (s?.kind !== "fly") {
		return false;
	}
	// (Down at the floor: where a bounce pass hits it.)
	const floor = (e: object): boolean => "z" in e && (e as Pt3).z < 1.5;
	const p = list[i - 1];
	const n = list[i + 1];
	const fromOk =
		"pid" in s.from ||
		(floor(s.from) &&
			p?.kind === "fly" &&
			"pid" in p.from &&
			Math.abs(p.t1 - s.t0) < 1);
	const toOk =
		"pid" in s.to ||
		(floor(s.to) &&
			n?.kind === "fly" &&
			"pid" in n.to &&
			Math.abs(n.t0 - s.t1) < 1);
	return fromOk && toOk;
};

// A bounce of his dribble. One man's dribbles back to back keep one beat -
// a switch of hands or a new move does not start the bounce over - and a
// switch goes down from one hand and comes up into the other.
const jumpZ = (act: Act, u: number): number => {
	if (act.zKeys) {
		return dunkHeight(act.zKeys, u);
	}
	if (!act.jump) {
		return 0;
	}
	const [a, b, peak] = act.jump;
	const v = (u - a) / (b - a);
	return v <= 0 || v >= 1 ? 0 : 4 * peak * v * (1 - v);
};

// Still up off the floor from what he was doing (a contest, say) as the
// next thing starts (going up for the board): as high as that jump has him
// till it would have had him down, this one's taking him on from there - not
// dropped to the floor in a frame to go up again. (Only a jump he was up in
// as this one started - not one of its own still to come.)
const stillUp = (tr: Track, act: Act, t: number): number => {
	let up = 0;
	const ai = lastT0(tr.acts, act.t0);
	for (let k = ai; k >= 0 && k >= ai - 4; k--) {
		const a = tr.acts[k]!;
		if (a === act || a.flash || a.quiet || t >= a.t1 || (!a.jump && !a.zKeys)) {
			continue;
		}
		const span = a.t1 - a.t0;
		if (jumpZ(a, (act.t0 - a.t0) / span) > 0.05) {
			up = Math.max(up, jumpZ(a, (t - a.t0) / span));
		}
	}
	return up;
};
// Whether it is a jump of his that has him up off the floor in `act` - in a game
// that goes by film, one he is still up in out of what he did before as well: over
// his feet as he was, not leant over them the way he is on the floor in a frame.
const upIn = (tl: CourtTimeline, tr: Track, act: Act, t: number): boolean =>
	!!(act.jump || act.zKeys) ||
	(!!filmFor(tl) && !staging && !making && stillUp(tr, act, t) > 0);

// HOW HE RUNS.
//
// A run gets up to speed in a few strides, holds it, and eases off into
// wherever it stops, as hard as a man can and no harder (see motion.ts) -
// not the cosine glide of a thing on a rail. A run that follows on from
// the last one (a beat after it, or none) carries its speed through the
// join, as much as the turn allows - straight on at full tilt, a right
// angle at a third of it - and the corner is rounded off, so he curves
// through it. Only turning back the way he came does he plant and stop.
// A run starting within this long of the last one's end follows on from
// it: the pause between them is taken up in the running.
export const FLOW_MS = 300;
// How long either side of a join he spends coming round the corner: the
// faster he goes through it, the wider he swings - up to this long.
const ROUND_MS = 420;
const ROUND_MS_PER_FTPS = 26;

const lenOf = (m: Move) => Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y);

// How fast (feet a second) he goes through the join from run a into run
// b, if b follows on from a.
const joinOf = (
	a: Move | undefined,
	b: Move | undefined,
): number | undefined => {
	// (Not one his path has him pull up at the end of, or set off on from a
	// standstill.)
	if (!a || !b || a.v1 === 0 || b.v0 === 0) {
		return undefined;
	}
	// (Nor the moment the picture cuts, that puts him somewhere else: nobody
	// runs that - see withinShot.ts.)
	if (a.t1 - a.t0 <= PUT_MS || b.t1 - b.t0 <= PUT_MS) {
		return undefined;
	}
	const gap = b.t0 - a.t1;
	if (gap < -1 || gap > FLOW_MS) {
		return undefined;
	}
	const la = lenOf(a);
	const lb = lenOf(b);
	if (la < 0.3 || lb < 0.3 || dist2(a.to, b.from) > 0.25) {
		return undefined;
	}
	const cos =
		((a.to.x - a.from.x) * (b.to.x - b.from.x) +
			(a.to.y - a.from.y) * (b.to.y - b.from.y)) /
		(la * lb);
	const keep = keepThrough(cos);
	if (keep < 0.1) {
		return undefined;
	}
	const va = la / Math.max(0.05, (a.t1 - a.t0 + gap / 2) / 1000);
	const vb = lb / Math.max(0.05, (b.t1 - b.t0 + gap / 2) / 1000);
	return Math.min(va, vb) * keep;
};

// Set in a screen or a post-up in the pause between two runs, he stops for
// it - however short - rather than running on through it.
const PLANTED = new Set<string>(["screen", "postUp"]);
const plantedBetween = (
	tr: Track,
	a: Move | undefined,
	b: Move | undefined,
): boolean => {
	if (!a || !b) {
		return false;
	}
	const t = (a.t1 + b.t0) / 2;
	const i = lastT0(tr.acts, t);
	for (let k = i; k >= 0 && k >= i - 3; k--) {
		const x = tr.acts[k]!;
		if (t < x.t1 && PLANTED.has(x.anim)) {
			return true;
		}
	}
	return false;
};

// A run as he really runs it: when it starts and ends (sharing any pause
// with a run it joins), and how fast he is going at each end.
type Run = {
	mv: Move;
	s0: number;
	s1: number;
	v0: number;
	v1: number;
	// (Pulled up to stand, not straight on into another run.)
	stands: boolean;
	// HOW LONG ITS MOVE IS, AND WHICH WAY, KEPT ON IT (see runLen): with the
	// ends it was worked out from, and the sums it was worked out in.
	lenAt: LenAt;
	// (How far along it he is, by when - its shape: kept on it too, see
	// shapeWith.)
	shape: RunShape | undefined;
	shapeSteady: boolean;
};
type LenAt = {
	fx: number;
	fy: number;
	tx: number;
	ty: number;
	L: number;
	ux: number;
	uy: number;
	hypot: (typeof Math)["hypot"] | undefined;
	// (Which while nobody moved it was last looked at in: see whileStill.)
	still: number;
};
// WORKED OUT ONCE A RUN, KEPT ONLY ROUND NOW. A run's sums, kept by its
// move for the frames after - but only the last MOVE_KEEP put in, the
// oldest let go as a new one comes. (Kept for every move, they were kept
// all game: his moves are, on his track - a run every fifth of a second,
// every man, and each run's sums with it, the heap ten megabytes a minute
// fuller and a phone slowed by it through the fourth quarter. Wanted
// again - played back, say - they are just worked out again, the same.
// And by a WeakMap still, the oldest known only weakly: a game let go of,
// its sums go with it. (Held in the ring itself instead, the moves a part's
// staging tried and let go stayed till their turn in it came round: a few
// megabytes more at the top of a part.)
const MOVE_KEEP = 4096;
const moveMemos: { forget: (k: Move) => void }[] = [];
class MoveMemo<V> {
	private readonly m = new WeakMap<Move, V>();
	private readonly ring: (WeakRef<Move> | undefined)[] = [];
	private at = 0;
	// (Told of each one put out - let go of, or another put in its place.)
	private readonly out: ((was: V) => void) | undefined;
	constructor(out?: (was: V) => void) {
		this.out = out;
		moveMemos.push(this);
	}
	get(k: Move): V | undefined {
		return this.m.get(k);
	}
	forget(k: Move): void {
		if (this.out) {
			const was = this.m.get(k);
			if (was !== undefined) {
				this.out(was);
			}
		}
		this.m.delete(k);
	}
	set(k: Move, v: V): void {
		const out = this.out;
		if (!this.m.has(k)) {
			const old = this.ring[this.at]?.deref();
			if (old !== undefined) {
				if (out) {
					const was = this.m.get(old);
					if (was !== undefined) {
						out(was);
					}
				}
				this.m.delete(old);
			}
			this.ring[this.at] = new WeakRef(k);
			this.at = (this.at + 1) % MOVE_KEEP;
		} else if (out) {
			out(this.m.get(k)!);
		}
		this.m.set(k, v);
	}
}
// (Worked out once a run - again only if the runs either side of it, or its
// times, are not what they were.) The runs either side are only pointed at,
// never held: held, each kept entry kept its neighbours' runs alive, they kept
// theirs, and a full clean-up had to walk that chain one link a pass with the
// page stopped - 100-200 ms hitches on phones, worst after a Key Plays cut,
// when whole stretches of runs are let go at once. A neighbour that has been
// let go can never be the one asked about, so the answer is the same.
export type RunKept = {
	prev?: WeakRef<Move>;
	next?: WeakRef<Move>;
	t0: number;
	t1: number;
	run: Run;
	// (Still the one kept for its move: false once put out of the memo -
	// see seenRuns.)
	kept: boolean;
};
const runs = new MoveMemo<RunKept>((was) => {
	was.kept = false;
});
const sameMove = (r: WeakRef<Move> | undefined, m: Move | undefined) =>
	r === undefined ? m === undefined : m !== undefined && r.deref() === m;
// WHILE NOBODY MOVES. All the men's runs, and what eases them aside, as they
// are till `f` is done - a part's strides worked out once it is staged, the
// ball's place in a man's hands: so each run is found once, and where a man
// was at a moment, asked of him again a little later (as each beat's look
// either side is of the beats about it), is not worked out again.
let stillNow = 0;
let stills = 0;
// (Every man looked at in it: forgotten, each of them, once it is done.)
const stillMen: StillSeen[] = [];
export const whileStill = <T>(f: () => T): T => {
	const was = stillNow;
	stillNow = ++stills;
	try {
		return f();
	} finally {
		stillNow = was;
		if (was === 0) {
			ballStill = undefined;
			onBallStill = undefined;
			watchedStill = undefined;
			for (const had of stillMen) {
				if (had.of !== 0) {
					forgetStill(had);
					had.of = 0;
				}
			}
			stillMen.length = 0;
		}
	}
};
// A FRAME OF THE PICTURE, a game staged already: nobody moves while it is
// worked out - the page takes what is staged between its frames, never in one
// - so his runs are found once in it, and where he was at a moment is worked
// out once, as in all that is staged. (A run was looked up in its memo, and
// the moves either side of it in what is only pointed at, hundreds of times
// a frame - 2026-12-23.) What is kept from frame to frame is still so.
let showing = false;
export const inOnePicture = <T>(f: () => T): T => {
	// (In one already: all it has found out is so in here too.)
	if (showing) {
		return f();
	}
	showing = true;
	try {
		return whileStill(() => inOneFrame(f));
	} finally {
		showing = false;
	}
};
const forgetStill = (had: StillSeen): void => {
	had.ks.fill(-1);
	had.runs.fill(undefined);
	had.legKs.fill(-1);
	had.kFrom = Number.NaN;
	had.at.fill(Number.NaN);
	had.on.fill(undefined);
	had.paceAt.fill(Number.NaN);
};
const newLeg = (): StillLeg => ({
	s0: Number.NaN,
	s1: Number.NaN,
	v0: Number.NaN,
	v1: Number.NaN,
	fx: Number.NaN,
	fy: Number.NaN,
	tx: Number.NaN,
	ty: Number.NaN,
	ux: Number.NaN,
	uy: Number.NaN,
	L: Number.NaN,
	shape: undefined,
	creeps: false,
	round: Number.NaN,
	swingX: Number.NaN,
	swingY: Number.NaN,
});
const stillOf = (tr: Track): StillSeen => {
	const seen = seenOn(tr);
	const had = seen.still;
	if (had !== undefined && had.of === stillNow) {
		return had;
	}
	if (had !== undefined) {
		// (Forgotten already, 0: as each picture ends.)
		if (had.of !== 0) {
			forgetStill(had);
		}
		had.of = stillNow;
		stillMen.push(had);
		return had;
	}
	const still: StillSeen = {
		of: stillNow,
		ks: new Int32Array(STILL_RUNS).fill(-1),
		runs: new Array<Run | undefined>(STILL_RUNS).fill(undefined),
		legKs: new Int32Array(STILL_RUNS).fill(-1),
		legs: Array.from({ length: STILL_RUNS }, newLeg),
		k: -1,
		kFrom: Number.NaN,
		kTill: Number.NaN,
		at: new Float64Array(STILL_PLACES).fill(Number.NaN),
		x: new Float64Array(STILL_PLACES),
		y: new Float64Array(STILL_PLACES),
		on: new Array<Run | undefined>(STILL_PLACES).fill(undefined),
		paceAt: new Float64Array(STILL_PLACES).fill(Number.NaN),
		pace: new Float64Array(STILL_PLACES),
	};
	seen.still = still;
	stillMen.push(still);
	return still;
};
// THE RUNS JUST FOUND (a track as the director lays it, not packed - see
// runs.ts): asked of runOf over and over, a man placed at one moment after
// another, mostly on the run he was on the time before. Each one found, with
// the moves either side of it then and its times: the very same three moves
// there now, its times the same, and what the memo above keeps for it still
// that, and it hands back what the memo would - without looking it up
// there, nor in what is only pointed at. (A few on each man, by his run:
// the one he is on, the next, the last. Kept on him out of sight: see
// runs.ts's seenOn.)
//
// (And while nobody's runs change - see whileStill - the one found is the one
// there is: nothing to look at again.)
const runOf = (tr: Track, k: number): Run => {
	if (stillNow === 0) {
		return runFound(tr, k);
	}
	const { ks, runs } = stillOf(tr);
	const i = k & (STILL_RUNS - 1);
	if (ks[i] === k) {
		return runs[i]!;
	}
	const run = runFound(tr, k);
	ks[i] = k;
	runs[i] = run;
	return run;
};
const runFound = (tr: Track, k: number): Run => {
	const moves = tr.runs === undefined ? tr.moves : undefined;
	let seen: RunSeen | undefined;
	if (moves !== undefined && k >= 0 && k < moves.length) {
		seen = seenOn(tr).runs[k & (SEEN_RUNS - 1)]!;
		const mv = moves[k]!;
		if (
			seen.k === k &&
			seen.mv === mv &&
			seen.got!.kept &&
			seen.prev === (k > 0 ? moves[k - 1] : undefined) &&
			seen.next === (k + 1 < moves.length ? moves[k + 1] : undefined) &&
			seen.t0 === mv.t0 &&
			seen.t1 === mv.t1
		) {
			return seen.got!.run;
		}
	}
	const mv = runMove(tr, k);
	const prev = runMoveOr(tr, k - 1);
	const next = runMoveOr(tr, k + 1);
	let got = runs.get(mv);
	if (
		!(
			got &&
			sameMove(got.prev, prev) &&
			sameMove(got.next, next) &&
			got.t0 === mv.t0 &&
			got.t1 === mv.t1
		)
	) {
		got = {
			prev: prev && new WeakRef(prev),
			next: next && new WeakRef(next),
			t0: mv.t0,
			t1: mv.t1,
			run: workRun(tr, mv, prev, next),
			kept: true,
		};
		runs.set(mv, got);
	}
	if (seen !== undefined) {
		seen.k = k;
		seen.mv = mv;
		seen.prev = prev;
		seen.next = next;
		seen.t0 = mv.t0;
		seen.t1 = mv.t1;
		seen.got = got;
	}
	return got.run;
};
const workRun = (
	tr: Track,
	mv: Move,
	prev: Move | undefined,
	next: Move | undefined,
): Run => {
	// Going as fast as his path was worked out to have him, where it was -
	// otherwise as fast as the turn into it from the last run allows.
	// (Not into a pause the run either side has the measure of itself - it
	// keeps to its own time there, and the two would not meet.)
	const vIn =
		mv.v0 !== undefined || prev?.v1 !== undefined
			? undefined
			: plantedBetween(tr, prev, mv)
				? undefined
				: joinOf(prev, mv);
	const vOut =
		mv.v1 !== undefined || next?.v0 !== undefined
			? undefined
			: plantedBetween(tr, mv, next)
				? undefined
				: joinOf(mv, next);
	return {
		mv,
		s0: vIn === undefined ? mv.t0 : (prev!.t1 + mv.t0) / 2,
		s1: vOut === undefined ? mv.t1 : (mv.t1 + next!.t0) / 2,
		v0: mv.v0 ?? vIn ?? 0,
		v1: mv.v1 ?? vOut ?? 0,
		stands: next === undefined || next.t0 - mv.t1 > 1,
		lenAt: {
			fx: Number.NaN,
			fy: Number.NaN,
			tx: Number.NaN,
			ty: Number.NaN,
			L: 0,
			ux: 0,
			uy: 0,
			hypot: undefined,
			still: 0,
		},
		shape: undefined,
		shapeSteady: false,
	};
};
// A RUN'S MOVE, HOW LONG AND WHICH WAY: asked of a run every time he is
// placed on it - millions of times a game staged, each a hypotenuse worked
// out the same on every device (see sameMath), a few percent of all the
// staging took. Kept on the run, worked out again only if its move's ends
// are not where they were (the staging moves men's runs about as it goes),
// or the sums it is worked out in are not those it was (on the page, or
// staged): the very numbers lenOf comes to, every time. The way along it
// written here, runUx and runUy.
let runUx = 0;
let runUy = 0;
const runLen = (run: Run): number => {
	const k = run.lenAt;
	// (Looked at already while nobody moves: see whileStill.)
	if (stillNow !== 0) {
		if (k.still === stillNow) {
			runUx = k.ux;
			runUy = k.uy;
			return k.L;
		}
		k.still = stillNow;
	}
	const { from, to } = run.mv;
	if (
		Object.is(k.fx, from.x) &&
		Object.is(k.fy, from.y) &&
		Object.is(k.tx, to.x) &&
		Object.is(k.ty, to.y) &&
		k.hypot === Math.hypot
	) {
		runUx = k.ux;
		runUy = k.uy;
		return k.L;
	}
	const L = lenOf(run.mv);
	k.fx = from.x;
	k.fy = from.y;
	k.tx = to.x;
	k.ty = to.y;
	k.L = L;
	k.ux = L > 0 ? (to.x - from.x) / L : 0;
	k.uy = L > 0 ? (to.y - from.y) / L : 0;
	k.hypot = Math.hypot;
	runUx = k.ux;
	runUy = k.uy;
	return L;
};

// How far along a run (feet) he is at t: getting going, on at his pace and
// pulling up the way a man does (see motion.ts) - worked out once a run.
const alongRun = (run: Run, t: number): number =>
	alongShape(shapeOf(run), (t - run.s0) / 1000);

// Where a run has him at t - carried on past its end, or back before its
// start, at the speed he goes through the join, for rounding a corner.
// (Written here, runX and runY, not handed back: asked of every man several
// times a frame - see rawSpotAt.)
let runX = 0;
let runY = 0;
// (And how long its move is, runL.)
let runL = 0;
const onRunAt = (run: Run, t: number): void => {
	const { mv, s0, s1 } = run;
	const L = runLen(run);
	const ux = runUx;
	const uy = runUy;
	const d =
		t > s1
			? L + (run.v1 * (t - s1)) / 1000
			: t < s0
				? (-run.v0 * (s0 - t)) / 1000
				: alongShape(shapeWith(run, L), (t - s0) / 1000);
	runX = mv.from.x + ux * d;
	runY = mv.from.y + uy * d;
	runL = L;
};

// Off one run and onto the next, round a corner: the two runs, each
// carried on through the join, blended from the one into the other - so he
// curves through it with no kink in where he is or how fast he is going.
// (Blended as they are, the two would swing him round hardest halfway, three
// times as hard as an even turn; the swing is taken back out, so the way he
// is going comes round smoothly from the one run's to the other's.)
const smooth = (u: number) => u * u * (3 - 2 * u);
// (How long either side of the join he takes coming round it - none, not
// handed on through it.)
const cornerSpan = (a: Run, b: Run): number => {
	// (Only where the one hands on to the other, going on through it - both
	// of them: rounded on one side of the join and not the other, he would
	// jump at it.)
	if (Math.abs(b.s0 - a.s1) > 1 || a.v1 <= 0 || b.v0 <= 0) {
		return 0;
	}
	const d = Math.min(
		ROUND_MS,
		Math.max(80, a.v1 * ROUND_MS_PER_FTPS),
		(a.s1 - a.s0) * 0.5,
		(b.s1 - b.s0) * 0.5,
	);
	return d <= 10 ? 0 : d;
};
// (Written here, roundX and roundY - true if he is coming round it then.)
let roundX = 0;
let roundY = 0;
// (Where the one of them he is on has him then, `on`, is as onRunAt last left
// it, if it was just asked - see placeAt: not worked out over again.)
const roundedAt = (a: Run, b: Run, t: number, on?: Run): boolean => {
	const tj = a.s1;
	const d = cornerSpan(a, b);
	if (d === 0 || Math.abs(t - tj) >= d) {
		return false;
	}
	const u = (t - (tj - d)) / (2 * d);
	const w = smooth(u);
	let pbx = runX;
	let pby = runY;
	let bl = runL || 1;
	if (on !== a) {
		onRunAt(a, t);
	}
	const pax = runX;
	const pay = runY;
	// (Each run's way - see unit: as long as its move.)
	const al = runL || 1;
	if (on !== b) {
		onRunAt(b, t);
		pbx = runX;
		pby = runY;
		bl = runL || 1;
	}
	const adx = a.mv.to.x - a.mv.from.x;
	const ady = a.mv.to.y - a.mv.from.y;
	const bdx = b.mv.to.x - b.mv.from.x;
	const bdy = b.mv.to.y - b.mv.from.y;
	const k = ((3 * d) / 1000) * u * u * (1 - u) * (1 - u);
	roundX = pax + (pbx - pax) * w + ((bdx / bl) * b.v0 - (adx / al) * a.v1) * k;
	roundY = pay + (pby - pay) * w + ((bdy / bl) * b.v0 - (ady / al) * a.v1) * k;
	return true;
};

// How he goes, by how fast he really goes (feet a second, at his quickest
// along it): a sprint flat out, a run, a jog, a walk at a stroll - whatever
// he was told to do. A defensive slide or a backpedal is for a step or two
// at a man's side, not for covering ground: faster than a man can slide or
// backpedal, he opens up and runs. And drifting for the ball at a run is a
// run.
const SPRINT_FTPS = 19;
const JOG_FTPS = 11;
const WALK_FTPS = 5.5;
const DRIBBLE_WALK_FTPS = 7;
const SLIDE_FTPS = 11.5;
const BACK_FTPS = 12.5;
const DRIFT_FTPS = 9;
const shapeOf = (run: Run): RunShape => shapeWith(run, runLen(run));
// (Its move's length worked out already - see onRunAt.)
const shapeWith = (run: Run, L: number): RunShape => {
	// (Kept on the run, not looked up by its move - asked of every man many
	// times a frame, the looking up was a few percent of all the staging
	// took. Its times and paces are the run's own; worked out again if its
	// move's length has changed since, or how it goes - the staging asks
	// where men are while it is still moving them about.)
	const steady = run.mv.steady === true;
	const got = run.shape;
	if (got !== undefined && got.L === L && run.shapeSteady === steady) {
		return got;
	}
	const { s0, s1, v0, v1 } = run;
	const shape = (steady ? evenShape : runShape)(L, (s1 - s0) / 1000, v0, v1);
	run.shape = shape;
	run.shapeSteady = steady;
	return shape;
};
const gaitFor = (v: number): AnimName =>
	v >= SPRINT_FTPS
		? "sprint"
		: v >= JOG_FTPS
			? "run"
			: v >= WALK_FTPS
				? "jog"
				: "walk";
// How fast he really covers the ground through the middle of a run - the
// run itself, and whatever eases him aside on top of it while he is on it
// (see keepOff, keepApart in director.ts): his legs go at that, not slower.
// (The middle third of it: a step aside eased back as he sets off is not
// the pace he goes at.)
const groundSpeeds = new MoveMemo<number>();
const groundSpeed = (tr: Track, run: Run): number => {
	let v = groundSpeeds.get(run.mv);
	if (v === undefined) {
		v = 0;
		const { s0, s1 } = run;
		// (Looked for in loops: nothing made each time it is asked.)
		let aside = false;
		const sep = tr.sep;
		if (sep) {
			for (let j = 0; j < sep.length && !aside; j++) {
				const x = sep[j]!;
				aside = x.t0 < s1 && x.t0 + x.dx.length * SEP_MS > s0;
			}
		}
		const nudges = tr.nudges;
		if (nudges) {
			for (let j = 0; j < nudges.length && !aside; j++) {
				const x = nudges[j]!;
				aside = x.t0 < s1 && x.t1 > s0;
			}
		}
		if (aside) {
			for (let t = s0 + (s1 - s0) * 0.35; t <= s1 - (s1 - s0) * 0.35; t += 40) {
				whereAt(tr, t - 10);
				const px = wX;
				const py = wY;
				whereAt(tr, t + 10);
				v = Math.max(v, Math.hypot(wX - px, wY - py) / 0.02);
			}
		}
		groundSpeeds.set(run.mv, v);
	}
	return v;
};
// (A stride eased out of, on his own steps' beat - and the one it was
// itself easing out of, if a stride too.)
// How much of his legs a blend draws as a stride's picture: its move's own,
// a stride under it, or one it was still easing out of.
const strideShare = (b: Blend): number => {
	const own =
		STEP_KINDS[b.anim] !== undefined
			? 1
			: b.stride && b.stride.w > 0 && STEP_KINDS[b.stride.anim] !== undefined
				? clamp01(b.stride.w)
				: 0;
	const f = b.from;
	if (!f || !(f.w > 0)) {
		return own;
	}
	const w = clamp01(f.w);
	return own * (1 - w) + strideShare(f) * w;
};
const onBeat = (f: Blend, phase: number, mirror?: boolean): Blend => {
	// (And a stride under it - his legs on the run through a catch - on
	// that same beat: not back on its own as he goes on out of it.)
	const stride =
		f.stride && STEP_KINDS[f.stride.anim] !== undefined
			? { ...f.stride, phase }
			: f.stride;
	const from = f.from ? onBeat(f.from, phase, mirror) : undefined;
	const out = { ...f };
	if (STEP_KINDS[f.anim] !== undefined) {
		out.phase = phase;
		out.mirror = (mirror ?? f.mirror) ? true : undefined;
	}
	if (stride) {
		out.stride = stride;
	}
	if (from) {
		out.from = from;
	}
	return out;
};
// HIS OWN STRIDE, where he has one (the new possession sim's men - see
// possession/gait.ts): his steps go round as quickly as a man with legs as
// long as his (see stepInchesOf) and his own way of running takes them at
// the pace, so each is as long as that makes it - and he shows the slowest
// gait that takes strides that long (see poses.ts lenMost): a jog, on
// toward a run as his strides lengthen to a run's; a run, on toward a
// sprint; then a sprint.
const STEP_KINDS: Partial<Record<AnimName, StepKind>> = {
	walk: "walk",
	dribbleWalk: "walk",
	carry: "walk",
	jog: "run",
	run: "run",
	sprint: "run",
	dribble: "run",
	drift: "run",
	back: "backpedal",
	slide: "backpedal",
};
// (Strides a second at pace v on a gait - or nothing, for steps that keep
// no beat of his own.)
const ownBeat = (
	own: OwnGait,
	anim: AnimName,
): ((v: number) => number) | undefined => {
	const how = STEP_KINDS[anim];
	return how === undefined
		? undefined
		: (v: number) =>
				stepsPerSecond(how, v, stepInchesOf(own.inches), own.sig) / 2;
};
// (As ownBeat's, at v - nothing made for it: asked of every run, a gait at
// a time.)
const ownLen = (own: OwnGait, anim: AnimName, v: number): number =>
	v /
	((stepsPerSecond(STEP_KINDS[anim]!, v, stepInchesOf(own.inches), own.sig) /
		2) *
		strideOf(anim));
const OWN_GAITS: AnimName[] = ["walk", "jog", "run", "sprint"];
const ownGaitFor = (v: number, own: OwnGait, from: AnimName): AnimName => {
	// (From `from` on - or, not one of them, the last alone: as a slice from
	// -1.)
	const i0 = OWN_GAITS.indexOf(from);
	for (let i = i0 < 0 ? OWN_GAITS.length - 1 : i0; i < OWN_GAITS.length; i++) {
		const g = OWN_GAITS[i]!;
		if (ownLen(own, g, v) <= lenMost(g)) {
			return g;
		}
	}
	return "sprint";
};
const runAnim = (tl: CourtTimeline, tr: Track, run: Run): AnimName => {
	const anim = run.mv.anim;
	const own = tl.gaits?.get(tr.pid);
	// His legs go at the pace he holds most of the way: come in off a sprint
	// and settled into a run for the length of the floor, he runs it. (Only a
	// run that is mostly getting going or pulling up goes at the quicker end.)
	const shape = shapeOf(run);
	const v =
		shape.T - shape.ta - shape.td >= shape.T / 2
			? shape.vc
			: Math.max(shape.vc, run.v0, run.v1);
	switch (anim) {
		case "run":
		case "jog":
			return own
				? ownGaitFor(Math.max(v, groundSpeed(tr, run)), own, "walk")
				: gaitFor(Math.max(v, groundSpeed(tr, run)));
		// Sent hard: no slower than a run - but a sprint only at a sprint's
		// pace, not a sprinter's stride over a few quick steps.
		case "sprint":
			return own
				? ownGaitFor(Math.max(v, groundSpeed(tr, run)), own, "run")
				: gaitFor(Math.max(v, groundSpeed(tr, run), JOG_FTPS));
		case "walk":
			return own
				? ownGaitFor(Math.max(0, v - 2), own, "walk") === "walk"
					? "walk"
					: ownGaitFor(v, own, "jog")
				: v > WALK_FTPS + 2
					? gaitFor(v)
					: "walk";
		// Walking it, short steps; attacking, long ones.
		case "dribble":
			return v > DRIBBLE_WALK_FTPS ? "dribble" : "dribbleWalk";
		case "slide":
		case "shuffle":
			return v > SLIDE_FTPS ? gaitFor(v) : anim;
		case "back":
			return v > BACK_FTPS ? gaitFor(v) : anim;
		case "drift":
			return v > DRIFT_FTPS ? gaitFor(v) : anim;
		default:
			return anim;
	}
};

// Whether a run goes the way his back faces, slowly enough to backpedal:
// asked halfway along it, once a run. (The new possession sim's men: see
// stepWayAt.)
const backwards = new MoveMemo<boolean>();
const backward = (tl: CourtTimeline, tr: Track, run: Run): boolean => {
	let b = backwards.get(run.mv);
	if (b === undefined) {
		const dx = run.mv.to.x - run.mv.from.x;
		const dy = run.mv.to.y - run.mv.from.y;
		const d = Math.hypot(dx, dy);
		const v = Math.max(shapeOf(run).vc, run.v0, run.v1);
		if (d < 0.5 || v > BACK_FTPS + 1) {
			b = false;
		} else {
			const yaw = yawAt(tl, tr, (run.s0 + run.s1) / 2);
			b = (dx * Math.cos(yaw) + dy * Math.sin(yaw)) / d < -0.4;
		}
		backwards.set(run.mv, b);
	}
	return b;
};

// Where he is on the floor and what his feet are doing, without asking which
// way he faces (which depends on where the ball is - see yawAt).
type Spot = {
	x: number;
	y: number;
	moveIndex: number;
	moving: boolean;
	// The run he is on, and which way he is heading along it (round a
	// corner, the way the curve goes).
	run?: Run;
	hx: number;
	hy: number;
	// How fast he is going round a corner, if he is (feet a second) - and
	// how far into it (0 where he starts round, 1 at the join).
	round?: number;
	near?: number;
};

// Where he is, eased aside off anybody he would be standing on (see
// keepApart in director.ts) - and kept off anybody he would still be in (see
// keepOff).
// (Without which way he is heading round a corner, where only where he is
// is wanted.)
const spotAt = (tr: Track, t: number, heading = true): Spot => {
	let kept: SpotTable | undefined;
	if (frameFrom >= 0) {
		kept = frameTableOf(tr);
		const was = kept?.get(heading ? t : -1 - t);
		if (was) {
			return was;
		}
	}
	const s = nudgedAt(tr, t, heading);
	const out = tr.sep ? keptOff(tr.sep, s, t) : s;
	// (His own, new for this: moved over, not copied.)
	if (tr.sits && sitsOf(tr.sits, t)) {
		out.x = out.x + offX;
		out.y = out.y + offY;
	}
	if (frameFrom >= 0) {
		kept ??= tableFor(tr);
		kept.set(heading ? t : -1 - t, out);
	}
	return out;
};
// WHERE HE IS, ONLY THAT. Most of the asking where a man is - how hard he
// drives and leans into a turn, how fast he goes, where he was a moment
// ago - wants only that, and the run he is on: written here, wX, wY, wRun
// (undefined stood), nothing made for it. Asked of every man hundreds of
// times a frame, each a Spot made, it was a good part of all the memory a
// frame throws away (see iPhone's collector, sweeping the whole page as it
// goes). The same as spotAt's, to the last bit.
let wX = 0;
let wY = 0;
let wRun: Run | undefined;
const whereAt = (tr: Track, t: number): void => {
	// (Nobody moving, looked for here first: near all it is asked of is here,
	// next to none of it in the frame's.)
	let still: StillSeen | undefined;
	let i = 0;
	if (stillNow !== 0) {
		still = stillOf(tr);
		i = Math.round(t / STILL_EVERY) & (STILL_PLACES - 1);
		if (still.at[i] === t) {
			wX = still.x[i]!;
			wY = still.y[i]!;
			wRun = still.on[i];
			return;
		}
	}
	const kept = frameFrom >= 0 ? frameTableOf(tr)?.get(-1 - t) : undefined;
	if (kept) {
		wX = kept.x;
		wY = kept.y;
		wRun = kept.moving ? kept.run : undefined;
		return;
	}
	whereNow(tr, t);
	if (!still) {
		return;
	}
	still.at[i] = t;
	still.x[i] = wX;
	still.y[i] = wY;
	still.on[i] = wRun;
};
// (Most moments asked are on tens of ms, or half that: a slot each.)
const STILL_EVERY = 10;
const whereNow = (tr: Track, t: number): void => {
	placeAt(tr, t, false);
	let x = atX;
	let y = atY;
	const run = atMoving ? atRun : undefined;
	if (nudgeOf(tr.nudges, t)) {
		x = x + offX;
		y = y + offY;
	}
	if (tr.sep && sepOf(tr.sep, t)) {
		x = x + offX;
		y = y + offY;
	}
	if (tr.sits && sitsOf(tr.sits, t)) {
		x = x + offX;
		y = y + offY;
	}
	wX = x;
	wY = y;
	wRun = run;
};
// Where his runs alone have him at t: not eased aside off anybody (see
// nudgedAt, keptOff).
export const runSpotOf = (tr: Track, t: number): Pt => {
	placeAt(tr, t, false);
	return { x: atX, y: atY };
};
// (The same, written into `out`: nothing made - asked of every man at
// every step of a play laid out.)
export const runSpotTo = (tr: Track, t: number, out: Pt): void => {
	placeAt(tr, t, false);
	out.x = atX;
	out.y = atY;
};
// Where he is on the floor at t, as evalPlayer has him - only that, not
// the rest of him: for whoever only follows where he goes (the officials
// watching the ball, a step at a time - see crew.ts).
export const whereIs = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): { x: number; y: number } => {
	const tr = tl.tracks.get(pid);
	if (!tr) {
		return { x: 0, y: 0 };
	}
	const here = spotAt(tr, t);
	return { x: here.x, y: here.y };
};
// JUST CUT TO. Some of what a man does carries on from what he did before
// it - his strides from run to run, his steps through a stretch of them,
// the way the ball's print faces from hand to hand since the tip - worked
// out from where it began and kept as the game plays on. Cut straight to a
// moment far on (the next of the key plays, a replay), all of that since it
// began was worked out in one frame: most of a second on a phone, the
// picture stuck. Just after a cut nothing on the screen is there for it to
// carry on from, so (asked through this) it begins afresh a little before
// the moment shown instead - and carries on from there as the game plays.
let cutTo = false;
export const fromCut = <T>(f: () => T): T => {
	const was = cutTo;
	cutTo = true;
	try {
		return f();
	} finally {
		cutTo = was;
	}
};

// A FRAME'S SPOTS. Where each man is at each moment asked, kept while one
// frame is worked out (see momentAt): asked the same of the same man again
// and again in one frame - his lean, his drive, his gait, which way the
// ball faces, the men about his hands - nearly half the times. Only while a
// frame is (nothing changes his runs then), and each a copy.
// (Kept by the moment in a table of numbers of its own: a Map, keyed by a
// moment - a number with a fraction, often - was most of what asking where
// a man is cost, half a million times a part as it is staged. The same
// moments found the same: +0 and -0 one, as a Map has them.)
const SPARE_SLOTS = 256;
class SpotTable {
	private keys = new Float64Array(16);
	private vals: (Spot | undefined)[] = new Array<Spot | undefined>(16).fill(
		undefined,
	);
	// (The top bits of the moment's bits mixed: 32 less the table's.)
	private shift = 28;
	private n = 0;
	private nan: Spot | undefined;
	// Emptied to be taken again - if not grown past SPARE_SLOTS (then
	// false, and let go).
	cleared(): boolean {
		if (this.keys.length > SPARE_SLOTS) {
			return false;
		}
		if (this.n > 0) {
			this.vals.fill(undefined);
			this.n = 0;
		}
		this.nan = undefined;
		return true;
	}
	private slot(k: number): number {
		hashF64[0] = k;
		return Math.imul(hashI32[0]! ^ hashI32[1]!, 0x9e3779b1) >>> this.shift;
	}
	get(key: number): Spot | undefined {
		if (Number.isNaN(key)) {
			return this.nan;
		}
		const k = key + 0;
		const mask = this.keys.length - 1;
		for (let i = this.slot(k); ; i = (i + 1) & mask) {
			const v = this.vals[i];
			if (v === undefined || this.keys[i] === k) {
				return v;
			}
		}
	}
	set(key: number, v: Spot): void {
		if (Number.isNaN(key)) {
			this.nan = v;
			return;
		}
		const k = key + 0;
		const mask = this.keys.length - 1;
		let i = this.slot(k);
		while (this.vals[i] !== undefined && this.keys[i] !== k) {
			i = (i + 1) & mask;
		}
		if (this.vals[i] === undefined) {
			this.n += 1;
		}
		this.keys[i] = k;
		this.vals[i] = v;
		if (this.n * 2 > this.keys.length) {
			const keys = this.keys;
			const vals = this.vals;
			this.keys = new Float64Array(keys.length * 2);
			this.vals = new Array<Spot | undefined>(keys.length * 2).fill(undefined);
			this.shift -= 1;
			const m2 = this.keys.length - 1;
			for (let j = 0; j < keys.length; j++) {
				const w = vals[j];
				if (w !== undefined) {
					let q = this.slot(keys[j]!);
					while (this.vals[q] !== undefined) {
						q = (q + 1) & m2;
					}
					this.keys[q] = keys[j]!;
					this.vals[q] = w;
				}
			}
		}
	}
}
const hashF64 = new Float64Array(1);
const hashI32 = new Int32Array(hashF64.buffer);
// (The tables a frame took, a man each, emptied as it ends and kept for the
// frames after: a table a man a frame, new each time, was a good part of all
// a part's staging made. Only so many, and none grown big, kept. The frame
// going on has them from `frameFrom` on - none going on, -1 - and a man's is
// found by looking through them, only the men on the floor: a map of them
// made for every frame, and for every stretch his turning is worked out
// through, was one more thing made each time.)
const frameTables: SpotTable[] = [];
const frameMen: Track[] = [];
let frameFrom = -1;
// (Which of them it is: for what is looked over once in each.)
let frameNo = 0;
const frameTableOf = (tr: Track): SpotTable | undefined => {
	for (let i = frameFrom; i < frameMen.length; i++) {
		if (frameMen[i] === tr) {
			return frameTables[i];
		}
	}
	return undefined;
};
const spareTables: SpotTable[] = [];
const SPARE_TABLES = 64;
const tableFor = (tr: Track): SpotTable => {
	const t = spareTables.pop() ?? new SpotTable();
	frameTables.push(t);
	frameMen.push(tr);
	return t;
};
const framesTablesEnd = (mark: number): void => {
	while (frameTables.length > mark) {
		const t = frameTables.pop()!;
		frameMen.pop();
		if (spareTables.length < SPARE_TABLES && t.cleared()) {
			spareTables.push(t);
		}
	}
};
export const inOneFrame = <T>(f: () => T): T => {
	const was = frameFrom;
	const mark = frameTables.length;
	if (was < 0) {
		frameNo += 1;
	}
	frameFrom = mark;
	try {
		return f();
	} finally {
		frameFrom = was;
		framesTablesEnd(mark);
	}
};

// Kept off a man: the way over, sampled every SEP_MS, eased through the
// samples (Catmull-Rom).
export const SEP_MS = 50;
// (Over no faster than this, feet a sample.)
export const SEP_STEP = 0.7;
let crAt = 0;
let crV = 0;
const catmullRom = (a: number[], i: number, u: number) => {
	const n = a.length;
	const p0 = a[Math.max(0, i - 1)]!;
	const p1 = a[i]!;
	const p2 = a[Math.min(n - 1, i + 1)]!;
	const p3 = a[Math.min(n - 1, i + 2)]!;
	const c1 = 0.5 * (p2 - p0);
	const c2 = p0 - 2.5 * p1 + 2 * p2 - 0.5 * p3;
	const c3 = 0.5 * (p3 - p0) + 1.5 * (p1 - p2);
	crAt = p1 + u * (c1 + u * (c2 + u * c3));
	crV = ((c1 + u * (2 * c2 + 3 * u * c3)) * 1000) / SEP_MS;
};
// (How far over, written here - offX, offY - and true if he is kept off a
// man at t.)
let offX = 0;
let offY = 0;
const sepOf = (list: Sep[], t: number): boolean => {
	const k = lastT0(list, t);
	if (k < 0) {
		return false;
	}
	const { t0, dx, dy } = list[k]!;
	const f = (t - t0) / SEP_MS;
	if (f >= dx.length - 1) {
		return false;
	}
	const i = Math.floor(f);
	const u = f - i;
	catmullRom(dx, i, u);
	offX = crAt;
	catmullRom(dy, i, u);
	offY = crAt;
	return true;
};
// HIS HIPS BEHIND HIS WEIGHT, his weight on his spot (see sitsBack.ts): how far
// behind it, every SITS_MS, eased round those (a cubic B-spline, nothing before
// the first nor after the last of them) - so many to the foot.
export const SITS_MS = 240;
export const SITS_PER_FT = 100;
const sitsOf = (list: Sits[], t: number): boolean => {
	const k = lastT0(list, t);
	if (k < 0) {
		return false;
	}
	const { t0, by } = list[k]!;
	const f = (t - t0) / SITS_MS;
	const n = by.length / 2;
	if (f >= n + 3) {
		return false;
	}
	const i = Math.floor(f);
	const u = f - i;
	const v = 1 - u;
	const uu = u * u;
	const w3 = (uu * u) / 6;
	const w2 = (1 + 3 * u + 3 * uu - 3 * uu * u) / 6;
	const w1 = (4 - 6 * uu + 3 * uu * u) / 6;
	const w0 = (v * v * v) / 6;
	let x = 0;
	let y = 0;
	if (i < n) {
		x += w3 * by[2 * i]!;
		y += w3 * by[2 * i + 1]!;
	}
	if (i >= 1 && i - 1 < n) {
		x += w2 * by[2 * i - 2]!;
		y += w2 * by[2 * i - 1]!;
	}
	if (i >= 2 && i - 2 < n) {
		x += w1 * by[2 * i - 4]!;
		y += w1 * by[2 * i - 3]!;
	}
	if (i >= 3) {
		x += w0 * by[2 * i - 6]!;
		y += w0 * by[2 * i - 5]!;
	}
	offX = x / SITS_PER_FT;
	offY = y / SITS_PER_FT;
	return true;
};
// Where his weight is on the floor at t: where the play has him.
export const weightSpotOf = (tr: Track, t: number): Pt | undefined => {
	const p = floorSpotOf(tr, t);
	if (p && tr.sits && sitsOf(tr.sits, t)) {
		p.x -= offX;
		p.y -= offY;
	}
	return p;
};
// How far over all of these have him at t, written into `out`.
export const asideTo = (
	nudges: Track["nudges"],
	sep: Sep[],
	t: number,
	out: Pt,
): void => {
	const nudged = nudgeOf(nudges, t);
	out.x = nudged ? offX : 0;
	out.y = nudged ? offY : 0;
	if (sepOf(sep, t)) {
		out.x += offX;
		out.y += offY;
	}
};
const keptOff = (list: Sep[], s: Spot, t: number): Spot => {
	// (Its own: nudgedAt's, new for this - moved over, not copied.)
	if (sepOf(list, t)) {
		s.x = s.x + offX;
		s.y = s.y + offY;
	}
	return s;
};

export const NUDGE_RAMP = 450;
const nudgedAt = (tr: Track, t: number, heading = true): Spot => {
	const s = rawSpotAt(tr, t, heading);
	// (rawSpotAt's, new for this: moved over, not copied.)
	if (nudgeOf(tr.nudges, t)) {
		s.x = s.x + offX;
		s.y = s.y + offY;
	}
	return s;
};
// (How far he is nudged at t, written here - offX, offY - and true if at
// all.)
const nudgeOf = (
	list: Track["nudges"],
	t: number,
	// (Only his own weight thrown: see moves/thrown.ts.)
	thrown = false,
): boolean => {
	if (!list || list.length === 0) {
		return false;
	}
	let dx = 0;
	let dy = 0;
	for (let i = lastT0(list, t); i >= 0; i--) {
		const n = list[i]!;
		// (None lasts long: the ones begun long before are over.)
		if (t - n.t0 > NUDGE_LONGEST) {
			break;
		}
		if (t >= n.t1 || (thrown && n.thrown === undefined)) {
			continue;
		}
		const r = Math.min(n.ramp ?? NUDGE_RAMP, (n.t1 - n.t0) / 2);
		const u = Math.min(1, (t - n.t0) / r, (n.t1 - t) / r);
		const w = u * u * (3 - 2 * u);
		dx += n.dx * w;
		dy += n.dy * w;
	}
	offX = dx;
	offY = dy;
	return dx !== 0 || dy !== 0;
};
const NUDGE_LONGEST = 15000;

// Eased aside off a man - nudged (see nudgedAt) or kept off him (see
// keptOff): how fast that has him going at t (feet a second), and how far
// it has taken him all told, over and back. (Written here, not handed back:
// it is asked for every man, every frame.)
let asideV = 0;
let asideD = 0;
const asideAt = (tr: Track, t: number): void => {
	let vx = 0;
	let vy = 0;
	let d = 0;
	const list = tr.nudges ?? [];
	for (let i = lastT0(list, t); i >= 0; i--) {
		const n = list[i]!;
		if (t - n.t0 > NUDGE_LONGEST) {
			break;
		}
		const len = Math.hypot(n.dx, n.dy);
		if (t >= n.t1) {
			d += 2 * len;
			continue;
		}
		const r = Math.min(n.ramp ?? NUDGE_RAMP, (n.t1 - n.t0) / 2);
		const a = (t - n.t0) / r;
		const b = (n.t1 - t) / r;
		const u = Math.min(1, a, b);
		const w = u * u * (3 - 2 * u);
		if (u < 1) {
			const dw = ((6 * u * (1 - u) * 1000) / r) * (a < b ? 1 : -1);
			vx += n.dx * dw;
			vy += n.dy * dw;
		}
		d += a < b ? len * w : len * (2 - w);
	}
	asideV = Math.hypot(vx, vy);
	const sep = tr.sep;
	const k = sep ? lastT0(sep, t) : -1;
	if (sep && k >= 0) {
		const base = sepBase(sep);
		const { t0, dx, dy, dl } = sep[k]!;
		const f = (t - t0) / SEP_MS;
		if (f >= dx.length - 1) {
			d += base[k + 1]!;
		} else {
			const i = Math.floor(f);
			const u = f - i;
			catmullRom(dx, i, u);
			const sx = crV;
			catmullRom(dy, i, u);
			asideV += Math.hypot(sx, crV);
			d += base[k]! + dl[i]! + (dl[i + 1]! - dl[i]!) * u;
		}
	}
	asideD = d;
};
// How far he had been kept off men before each time it starts.
const sepBases = new WeakMap<Sep[], number[]>();
const sepBase = (list: Sep[]): number[] => {
	let base = sepBases.get(list);
	if (base?.length !== list.length + 1) {
		base = [0];
		for (const x of list) {
			base.push(base.at(-1)! + (x.dl.at(-1) ?? 0));
		}
		sepBases.set(list, base);
	}
	return base;
};
// An inch or two over a second or more - creeping slower than any walk,
// not part of a run on through: he is standing there, not walking.
const creeping = (run: Run): boolean =>
	!(run.v0 || run.v1) && creepsFor(run, runLen(run));
// (Its move's length worked out already - see placeAt.)
const creepsFor = (run: Run, L: number): boolean =>
	!(run.v0 || run.v1) && L < 1.5 && L < (0.7 * (run.s1 - run.s0)) / 1000;
// Since when he has stood where he is (his last move done), and till when
// (his next one under way). A new-sim man's creeping is laid as one run
// from still to still (toMoves): that is him stood there all through it,
// for whatever he does stood - not a move that he stops at the end of.
const stoodSpan = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): [number, number] => {
	let mi = runBefore(tr, t);
	let ni = mi + 1;
	const n = runCount(tr);
	if (tl.gaits?.has(tr.pid)) {
		while (mi >= 0 && creeping(runOf(tr, mi))) {
			mi--;
		}
		while (ni < n && creeping(runOf(tr, ni))) {
			ni++;
		}
	}
	return [mi >= 0 ? runT1(tr, mi) : 0, ni < n ? runT0(tr, ni) : Infinity];
};
// Where his runs alone have him at t, written here - nothing made for it
// (see whereAt): atHow is which of these it is - before his first run (0),
// stood at the end of one (1), creeping (2), on one (3), or coming round a
// corner, which way he heads round it asked (4).
let atHow = 0;
let atX = 0;
let atY = 0;
let atK = -1;
let atMoving = false;
let atRun: Run | undefined;
let atHx = 0;
let atHy = 0;
let atRound = 0;
let atNear = 0;
// THE SAME, WHILE NOBODY MOVES (see whileStill): the run he is on kept from the
// moment asked before, and what placing him on each takes worked out once a
// run - its way, its shape, the corner off it onto the next (see StillLeg) -
// and only read here. Millions of moments a game staged, nearly every one of
// them on a corner between two runs: looked up run by run, sum by sum, over
// and over, it was a tenth of all the staging took. The very sums below, to the
// last bit.
const legOf = (tr: Track, still: StillSeen, k: number): StillLeg => {
	const i = k & (STILL_RUNS - 1);
	const leg = still.legs[i]!;
	if (still.legKs[i] === k) {
		return leg;
	}
	const run = runOf(tr, k);
	const L = runLen(run);
	const { from, to } = run.mv;
	leg.s0 = run.s0;
	leg.s1 = run.s1;
	leg.v0 = run.v0;
	leg.v1 = run.v1;
	leg.fx = from.x;
	leg.fy = from.y;
	leg.tx = to.x;
	leg.ty = to.y;
	leg.ux = runUx;
	leg.uy = runUy;
	leg.L = L;
	leg.shape = shapeWith(run, L);
	leg.creeps = creepsFor(run, L);
	leg.round = -1;
	still.legKs[i] = k;
	return leg;
};
// (How far along it - see onRunAt.)
const alongLeg = (leg: StillLeg, t: number): number =>
	t > leg.s1
		? leg.L + (leg.v1 * (t - leg.s1)) / 1000
		: t < leg.s0
			? (-leg.v0 * (leg.s0 - t)) / 1000
			: alongShape(leg.shape!, (t - leg.s0) / 1000);
// (Round the corner off his k'th run onto the next, if he is coming round it
// then - see roundedAt. How far along each of them he is, asked already of the
// one he is on: `da`, `db`, NaN not.)
const cornerAt = (
	tr: Track,
	a: StillLeg,
	b: StillLeg,
	k: number,
	t: number,
	da: number,
	db: number,
): boolean => {
	let d = a.round;
	if (d < 0) {
		d = cornerSpan(runOf(tr, k), runOf(tr, k + 1));
		a.round = d;
		a.swingX = b.ux * b.v0 - a.ux * a.v1;
		a.swingY = b.uy * b.v0 - a.uy * a.v1;
	}
	if (d === 0 || Math.abs(t - a.s1) >= d) {
		return false;
	}
	const u = (t - (a.s1 - d)) / (2 * d);
	const w = smooth(u);
	const la = Number.isNaN(da) ? alongLeg(a, t) : da;
	const lb = Number.isNaN(db) ? alongLeg(b, t) : db;
	const pax = a.fx + a.ux * la;
	const pay = a.fy + a.uy * la;
	const pbx = b.fx + b.ux * lb;
	const pby = b.fy + b.uy * lb;
	const by = ((3 * d) / 1000) * u * u * (1 - u) * (1 - u);
	roundX = pax + (pbx - pax) * w + a.swingX * by;
	roundY = pay + (pby - pay) * w + a.swingY * by;
	return true;
};
const placeStill = (tr: Track, t: number, heading: boolean): void => {
	const still = stillOf(tr);
	if (!(t >= still.kFrom && t < still.kTill)) {
		const j = runBefore(tr, t);
		still.k = j;
		still.kFrom = j < 0 ? -Infinity : runT0(tr, j);
		still.kTill = j + 1 < runCount(tr) ? runT0(tr, j + 1) : Infinity;
	}
	let k = still.k;
	if (k < 0) {
		atHow = 0;
		atX = tr.start.x;
		atY = tr.start.y;
		atK = -1;
		atMoving = false;
		atRun = undefined;
		return;
	}
	let leg = legOf(tr, still, k);
	if (t >= leg.s1 && still.kTill !== Infinity) {
		const next = legOf(tr, still, k + 1);
		if (t >= next.s0) {
			leg = next;
			k += 1;
		}
	}
	atK = k;
	atRun = runOf(tr, k);
	if (t >= leg.s1) {
		atHow = 1;
		atX = leg.tx;
		atY = leg.ty;
		atMoving = false;
		return;
	}
	const d = alongLeg(leg, t);
	if (leg.creeps) {
		atHow = 2;
		atX = leg.fx + leg.ux * d;
		atY = leg.fy + leg.uy * d;
		atMoving = false;
		return;
	}
	atMoving = true;
	atHow = 3;
	let a = leg;
	let b = leg;
	let ka = k;
	let q = false;
	if (leg.v0 > 0 && k > 0 && t - leg.s0 < ROUND_MS) {
		ka = k - 1;
		a = legOf(tr, still, ka);
		q = cornerAt(tr, a, b, ka, t, Number.NaN, d);
	}
	if (
		!q &&
		leg.v1 > 0 &&
		leg.s1 - t < ROUND_MS &&
		(k === still.k ? still.kTill !== Infinity : k + 1 < runCount(tr))
	) {
		ka = k;
		a = leg;
		b = legOf(tr, still, k + 1);
		q = cornerAt(tr, a, b, ka, t, d, Number.NaN);
	}
	if (!q) {
		atX = leg.fx + leg.ux * d;
		atY = leg.fy + leg.uy * d;
		atHx = leg.tx - leg.fx;
		atHy = leg.ty - leg.fy;
		return;
	}
	const x = roundX;
	const y = roundY;
	atX = x;
	atY = y;
	if (!heading) {
		return;
	}
	let hx = leg.tx - leg.fx;
	let hy = leg.ty - leg.fy;
	let ax = x;
	let ay = y;
	if (cornerAt(tr, a, b, ka, t + 8, Number.NaN, Number.NaN)) {
		ax = roundX;
		ay = roundY;
	}
	let bx = x;
	let by = y;
	if (cornerAt(tr, a, b, ka, t - 8, Number.NaN, Number.NaN)) {
		bx = roundX;
		by = roundY;
	}
	const gone = (ax - bx) ** 2 + (ay - by) ** 2;
	if (gone > 1e-6) {
		hx = ax - bx;
		hy = ay - by;
	}
	atHow = 4;
	atRound = Math.sqrt(gone) / 0.016;
	atNear = smooth01(1 - Math.abs(t - a.s1) / a.round);
	atHx = hx;
	atHy = hy;
};
const placeAt = (tr: Track, t: number, heading: boolean): void => {
	if (stillNow !== 0) {
		placeStill(tr, t, heading);
		return;
	}
	let k = runBefore(tr, t);
	if (k < 0) {
		atHow = 0;
		atX = tr.start.x;
		atY = tr.start.y;
		atK = -1;
		atMoving = false;
		atRun = undefined;
		return;
	}
	let run = runOf(tr, k);
	// Already on his way into the next run, in the pause before it.
	if (t >= run.s1 && k + 1 < runCount(tr)) {
		const next = runOf(tr, k + 1);
		if (t >= next.s0) {
			run = next;
			k += 1;
		}
	}
	const { mv } = run;
	atK = k;
	atRun = run;
	if (t >= run.s1) {
		atHow = 1;
		atX = mv.to.x;
		atY = mv.to.y;
		atMoving = false;
		return;
	}
	onRunAt(run, t);
	let x = runX;
	let y = runY;
	if (creepsFor(run, runL)) {
		atHow = 2;
		atX = x;
		atY = y;
		atMoving = false;
		return;
	}
	let hx = mv.to.x - mv.from.x;
	let hy = mv.to.y - mv.from.y;
	// Coming round a corner: off the end of the last run and onto this one,
	// or off this one onto the next - heading the way the curve goes. (A
	// short run can be all corners, one at either end.)
	let a: Run | undefined;
	let b: Run | undefined;
	let q = false;
	// (Only between two runs he has: the first or last of his - one he was
	// set off on already going, a reel's cut to him, say - has nobody on
	// the other side of it to round into.)
	if (run.v0 > 0 && k > 0 && t - run.s0 < ROUND_MS) {
		a = runOf(tr, k - 1);
		b = run;
		q = roundedAt(a, b, t, run);
	}
	if (!q && run.v1 > 0 && k + 1 < runCount(tr) && run.s1 - t < ROUND_MS) {
		a = run;
		b = runOf(tr, k + 1);
		q = roundedAt(a, b, t, run);
	}
	atMoving = true;
	atHow = 3;
	if (q) {
		x = roundX;
		y = roundY;
		if (heading) {
			let ax = x;
			let ay = y;
			if (roundedAt(a!, b!, t + 8)) {
				ax = roundX;
				ay = roundY;
			}
			let bx = x;
			let by = y;
			if (roundedAt(a!, b!, t - 8)) {
				bx = roundX;
				by = roundY;
			}
			const gone = (ax - bx) ** 2 + (ay - by) ** 2;
			if (gone > 1e-6) {
				hx = ax - bx;
				hy = ay - by;
			}
			const d = cornerSpan(a!, b!);
			atHow = 4;
			atRound = Math.sqrt(gone) / 0.016;
			atNear = smooth01(1 - Math.abs(t - a!.s1) / d);
		}
	}
	atX = x;
	atY = y;
	atHx = hx;
	atHy = hy;
};
const rawSpotAt = (tr: Track, t: number, heading = true): Spot => {
	placeAt(tr, t, heading);
	switch (atHow) {
		case 0:
			return { x: atX, y: atY, moveIndex: -1, moving: false, hx: 0, hy: 0 };
		case 1:
			return {
				...atRun!.mv.to,
				moveIndex: atK,
				moving: false,
				hx: 0,
				hy: 0,
			};
		case 2:
			return { x: atX, y: atY, moveIndex: atK, moving: false, hx: 0, hy: 0 };
		case 4:
			return {
				x: atX,
				y: atY,
				moveIndex: atK,
				moving: true,
				run: atRun,
				hx: atHx,
				hy: atHy,
				round: atRound,
				near: atNear,
			};
		default:
			return {
				x: atX,
				y: atY,
				moveIndex: atK,
				moving: true,
				run: atRun,
				hx: atHx,
				hy: atHy,
			};
	}
};

// How many strides into his run he is at t, counting the runs it follows
// on from - so his legs keep their rhythm through a join. (Each run's at
// the stride of the steps he takes on it - a slide he pushes across in is
// a shuffle's - so where one hands on to the next they come out the same.)
// (A run straight on from the last - planted, but with hardly a moment
// between - carries on his strides from where they were.)
const STRIDE_ON_MS = 220;
const STEP_BACK_MS = 3000;
// (And how long each leg's stride is then - see shortSteps.)
const stridesAt = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	run: Run,
	t: number,
): { ph: number; len: [number, number] } => {
	return stridesThen(steppingOf(tl, tr, k, run), t);
};

// How fast a run has him going at t (feet a second).
const paceOn = (run: Run, t: number): number => {
	const u = Math.min(run.s1, Math.max(run.s0, t));
	const a = Math.max(run.s0, u - 4);
	const b = Math.min(run.s1, u + 4);
	return b > a ? ((alongRun(run, b) - alongRun(run, a)) * 1000) / (b - a) : 0;
};
// (How much of what is kept round now: see keepRound.ts.)
const KEEP_RUNS = 96;
const KEEP_FOOTFALLS = 256;
// WORKED OUT ONCE FOR A PIECE OF THE GAME, as it goes in one picture of it: a
// pass caught, a ball picked up, by who does it there. The pieces themselves -
// a flight of the ball, an act - are in every picture of the game further on,
// the same ones; so what is worked out off a picture is kept with that picture
// (`on`: it, or a man's track in it), and goes with it. (Kept by the piece,
// with the picture it was for said beside it, each kept that picture for as
// long as the game was on: a live game, a new one every few seconds as the
// rest of it is built, had ten of them and everything about everybody in them
// after two minutes - half of all the court had in memory.)
const keptOf = <K extends object, V>() => {
	const all = new WeakMap<object, WeakMap<K, V>>();
	return (on: object): WeakMap<K, V> => {
		let kept = all.get(on);
		if (!kept) {
			kept = new WeakMap();
			all.set(on, kept);
		}
		return kept;
	};
};
// (How much of it there is for a game, all its men: see the tempo tests.)
export const keptFor = (tl: CourtTimeline): number => {
	let n = 0;
	for (const tr of tl.tracks.values()) {
		n +=
			(steppings.get(tr)?.size ?? 0) +
			(footfalls.get(tr)?.size ?? 0) +
			(pushLeads.get(tr)?.size ?? 0) +
			(footsAt.get(tr)?.size ?? 0);
	}
	return n;
};
export const KEPT_MOST = 3 * KEEP_RUNS + KEEP_FOOTFALLS;

// HIS STRIDES THROUGH A RUN (see stepping.ts), once a run - carried on
// from the run before, where he goes straight on from it.
//
// THE SAME STRIDES, HOWEVER THE GAME IS SHOWN. Carried on from the run
// before, and that from the one before it, his legs at a moment were as
// far back as they had been worked out from: played straight through, from
// the last time he stood; just cut to (the next key play, a league-mate's
// game joined late - see fromCut), from a moment back; a clip, from where
// it starts. Each showed him on another stride - on one leg here, the
// other there, the ball he dribbles up at his hand here and down on the
// floor there - for the rest of a trip down the floor. So how his strides
// are as each run begins is worked out once, as the part of the game it is
// in is staged (see stageStarts: straight through from the part's first
// run, in the same sums on every device - see starts.ts), and kept on the
// run's move; shown, each run goes on from that - however it is shown, on
// any device.
const steppings = new WeakMap<Track, Map<Move, Stepping>>();
// (Working them out to keep: see stageStarts.)
let staging = false;
// (Every man's steps of it known by now, and kept with it.)
const stepsReady = new WeakSet<CourtTimeline>();
const stepped = (byMove: Map<Move, Stepping>, run: Run): boolean => {
	const had = byMove.get(run.mv);
	return had !== undefined && had.s0 === run.s0 && had.s1 === run.s1;
};
// (Whether run k's strides go on from the run before's.)
// (Going as filmed all through it - see AS FILMED - his strides are the film's:
// what is counted here shows nowhere, and is begun afresh on every such run.)
const goesOnFrom = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	run: Run,
): boolean =>
	(run.v0 > 0 || runT0(tr, k) - runT1(tr, k - 1) <= STRIDE_ON_MS) &&
	!filmedThrough(tl, tr, run);
// (The run as a stretch to stride through - see stepping.ts: how far along
// he is at t, on past the end at the pace he ends on, and how fast.)
class RunStretch implements Stretch {
	readonly s0: number;
	readonly s1: number;
	readonly beat: Stretch["beat"];
	private readonly run: Run;
	private readonly L: number;
	constructor(run: Run, L: number, beat: Stretch["beat"]) {
		this.s0 = run.s0;
		this.s1 = run.s1;
		this.beat = beat;
		this.run = run;
		this.L = L;
	}
	along(t: number): number {
		const { run } = this;
		return t <= run.s1
			? alongRun(run, t)
			: this.L + (run.v1 * (t - run.s1)) / 1000;
	}
	pace(t: number): number {
		return paceOn(this.run, t);
	}
}
// (Run j's strides worked out as if just cut to.)
const stepAfresh = (tl: CourtTimeline, tr: Track, j: number) =>
	fromCut(() => steppingOf(tl, tr, j, runOf(tr, j)));
// (A leg carried on from another gait's, S0 feet a stride, to one S feet a
// stride - its foot, up, going on over from the stride it has now, from
// where it is through its swing on these steps, which may count it
// differently, turned round from running into a backpedal, say.)
const carriedOn = (leg: StepLeg, S0: number, S: number, most: number) => {
	const len = Math.min(most, Math.max(LEN_MIN, (leg.len * S0) / S));
	return leg.up === undefined ? { len } : { len, up: len, from: -1 };
};
const steppingOf = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	run: Run,
): Stepping => {
	let byMove = steppings.get(tr);
	if (!byMove) {
		byMove = new Map();
		steppings.set(tr, byMove);
	}
	if (stepped(byMove, run)) {
		return byMove.get(run.mv)!;
	}
	// (Each run goes on from the one before (see below), and that one from
	// the one before it: a long stretch of short runs - the learned plays lay
	// one every tenth of a second - was worked out hundreds deep, one inside
	// another, past the room a phone's worker has for that (Alex's iPhone,
	// 2026-11-30: the game would not stage, and dropped to the 2D court). So
	// the ones before it that it goes on from, not yet worked out, are worked
	// out first, earliest first - each from the one before, just done.)
	// (Never more than STEP_BACK_MS of them, though: further back than
	// that - asked about a moment a little before one just cut to, say,
	// his strides there begun afresh at the cut and none before it worked
	// out - they are begun afresh that far back, as cut to, not worked out
	// all the way from the last he was shown going through, a minute or
	// more of runs in one frame: a third of a second on a phone.)
	const has = !staging && (run.mv.strides ?? run.mv.legs) !== undefined;
	if (!cutTo && !has) {
		let j = k;
		while (
			j > 0 &&
			goesOnFrom(tl, tr, j, j === k ? run : runOf(tr, j)) &&
			!stepped(byMove, runOf(tr, j - 1))
		) {
			if (run.mv.t0 - runT0(tr, j - 1) > STEP_BACK_MS) {
				stepAfresh(tl, tr, j);
				break;
			}
			j--;
		}
		for (let i = j; i < k; i++) {
			steppingOf(tl, tr, i, runOf(tr, i));
		}
	}
	const anim = stepsOf(tl, tr, run);
	const S = strideOf(anim);
	const L0 = runLen(run);
	const own = tl.gaits?.get(tr.pid);
	const beat = own ? ownBeat(own, anim) : undefined;
	const stretch = new RunStretch(run, L0, beat);
	const most = beat ? lenMost(anim) : 1;
	let { ph, R, L } = freshStart(anim, stretch);
	const first = legPhases(anim, ph);
	const before = k > 0 ? runOf(tr, k - 1) : undefined;
	const kept = has ? keptStrides(run.mv) : undefined;
	if (kept) {
		ph = kept[0]!;
		R = keptLeg(kept, 1, 3);
		L = keptLeg(kept, 2, 5);
	} else if (
		before &&
		goesOnFrom(tl, tr, k, run) &&
		// (Just cut to, his strides through the run before not worked out
		// yet: begun afresh on this one - see fromCut.)
		!(cutTo && !stepped(byMove, before))
	) {
		// (Counted at the stride he was showing as it ended - backpedaling by
		// then, say - so he goes on from where his feet were: each foot's
		// stride as long in feet as it was.)
		const was = steppingOf(tl, tr, k - 1, before);
		const m = was.ph.length - 1;
		const ended = endStepsOf(tl, tr, k - 1, before);
		const S0 = strideOf(ended);
		const took = stepsOf(tl, tr, before);
		ph = was.ph[m]! + runLen(before) * (1 / S0 - 1 / strideOf(took));
		if (first && legPhases(took, 0)) {
			const S1 = strideOf(took);
			R = carriedOn(was.legR, S1, S, most);
			L = carriedOn(was.legL, S1, S, most);
		} else if (anim === "shuffle" && took === "shuffle") {
			R = { len: was.legR.len };
			L = { ...R };
		}
	}
	// (Kept where they go on from the run before: a run begun afresh begins
	// the same however it is shown.)
	if (staging && before && goesOnFrom(tl, tr, k, run)) {
		run.mv.strides =
			R.up === undefined &&
			R.from === undefined &&
			L.up === undefined &&
			L.from === undefined
				? [ph, R.len, L.len]
				: [
						ph,
						R.len,
						L.len,
						R.up ?? Number.NaN,
						R.from ?? Number.NaN,
						L.up ?? Number.NaN,
						L.from ?? Number.NaN,
					];
	}
	const out = stepThrough(anim, stretch, ph, R, L);
	keepIn(byMove, run.mv, out, KEEP_RUNS);
	return out;
};

// (A run's strides as kept: its own, as staged - or as they came in, his
// for the whole part, read out at the run's - see Move's legs - into the one
// list written afresh each time, so read there and then.)
const stridesRead = new Float64Array(STRIDES_PER_RUN);
const keptStrides = (mv: Move): ArrayLike<number> | undefined => {
	if (mv.strides || !mv.legs) {
		return mv.strides;
	}
	stridesInto(mv.legs, mv.leg!, stridesRead);
	return stridesRead;
};
// (A leg as kept - see Move's strides.)
const keptLeg = (a: ArrayLike<number>, len: number, up: number): StepLeg => {
	const leg: StepLeg = { len: a[len]! };
	if (a.length > 3 && !Number.isNaN(a[up]!)) {
		leg.up = a[up]!;
	}
	if (a.length > 3 && !Number.isNaN(a[up + 1]!)) {
		leg.from = a[up + 1]!;
	}
	return leg;
};

// Hands up for the ball, on their way as it is on its: they come up TO it, from
// about TARGET_FROM ms before it gets to him over TARGET_RAMP - each catch its
// own, up to TARGET_OWN either way - and are there as it is, not thrown up as it
// leaves the passer and held out stiff till it comes. (29 catches off film,
// marked by eye: his hands a fifth of the way up 363 ms before the ball is in
// them, half of them 297 to 462, and four fifths 132 before. Ours were all the
// way up 500 before.) No sooner than TARGET_LEAD before it leaves the passer (or
// comes off the floor on its way), and done TARGET_DONE before it is there.
const TARGET_LEAD = 240;
const TARGET_FROM = 470;
const TARGET_RAMP = 420;
const TARGET_OWN = 90;
const TARGET_DONE = 50;
const CHAIN_GAP = 20;
const targetAt = (tl: CourtTimeline, pid: number, t: number): number => {
	if (!plain && !touchesIt(tl, pid, t)) {
		return 0;
	}
	const i = ballIndexAt(tl, t);
	let from: number | undefined;
	// (Far enough on to see a bounce pass off the dribble coming: the
	// dribble, the gather, and both legs of it.)
	for (let k = i; k < tl.ball.length && k <= i + 4; k++) {
		const s = tl.ball[k]!;
		// (Once it is on its way - a bounce pass's first leg - the leg that
		// gets to him counts from then, however late it starts.)
		if (from === undefined && s.t0 > t + TARGET_LEAD) {
			break;
		}
		if (s.kind !== "fly") {
			from = undefined;
			continue;
		}
		from ??= s.t0;
		if ("pid" in s.to) {
			// (Somebody else's - but maybe on to him as soon as it gets there:
			// caught and moved on in one touch, his hands were flung up in a
			// frame as it left again.)
			if (s.to.pid !== pid) {
				from = undefined;
				continue;
			}
			if (t >= s.t1) {
				return 0;
			}
			// From when it set off his way - and if that was knocked out of
			// the air on its way to somebody else, he never saw it coming.
			// (Not from before it stopped in somebody's hands on the way - an
			// official's, say, handing it on.)
			let j = k;
			for (; j > 0; j--) {
				const x = tl.ball[j - 1]!;
				if (
					x.kind !== "fly" ||
					"pid" in x.to ||
					x.t1 < tl.ball[j]!.t0 - CHAIN_GAP
				) {
					break;
				}
			}
			const was = tl.ball[j - 1];
			const lead =
				was?.kind === "fly" && was.t1 >= tl.ball[j]!.t0 - CHAIN_GAP
					? 0
					: TARGET_LEAD;
			const own = hash01(pid, s.t1 / 1000);
			const start = Math.max(
				tl.ball[j]!.t0 - lead,
				s.t1 - TARGET_FROM + TARGET_OWN * (2 * own - 1),
			);
			const u = clamp01(
				(t - start) /
					Math.max(1, Math.min(TARGET_RAMP, s.t1 - TARGET_DONE - start)),
			);
			return u * u * (3 - 2 * u);
		}
	}
	return 0;
};

// How tense the building is at t (0 to 1): a close game, late.
export const seatsAt = (tl: CourtTimeline, t: number): number => {
	const s = tl.seats ?? [];
	const i = lastFirst(s, t);
	return i >= 0 ? s[i]![1] : 1;
};

export const tensionAt = (tl: CourtTimeline, t: number): number => {
	const i = lastFirst(tl.tension, t);
	return i >= 0 ? tl.tension[i]![1] : 0;
};

// The building on its feet for the play at t (0 or 1): the last possessions
// of a close one. (A game staged before this was worked out has none: on its
// feet all the way through crunch time, as it was then.)
export const onFeetAt = (tl: CourtTimeline, t: number): number => {
	if (!tl.feet) {
		return tensionAt(tl, t) >= 1 ? 1 : 0;
	}
	const i = lastFirst(tl.feet, t);
	return i >= 0 ? tl.feet[i]![1] : 0;
};

// The picture of an act: his own way of it, or the way the play has him do
// it.
const actAnimOf = (tl: CourtTimeline, pid: number, act: Act): AnimName =>
	// (A jumper - a fadeaway too - each man his own way of it.)
	(act.anim === "shoot" || act.anim === "fade") && act.form
		? act.lean
			? (`${act.form}_${act.lean}` as const)
			: act.form
		: act.anim === "shoot"
			? act.push
				? "shootPush"
				: act.lean
					? act.lean === "L"
						? "shootLeanL"
						: "shootLeanR"
					: shotWith(pid, act.arms)
			: act.anim === "catch" && act.catchAt
				? CATCH_SHOWN[act.catchAt]
				: act.anim === "pass" && act.outlet
					? "passOutlet"
					: act.anim === "board" && act.oneHand
						? "boardOne"
						: // (A pass held on to longer than a quick one is let go
							// later in it than his own way's snap allows for - and
							// one handed on with the ball dead is no time for it.)
							(act.anim === "pass" || act.anim === "passBounce") &&
							  ((!act.clock && act.t1 - act.t0 > PASS_OWN_MS) ||
									stoppageAt(tl, act.t0) !== undefined)
							? act.anim
							: act.lobbed === undefined
								? ownWay(act.anim, pid, act.t0)
								: lobbedShown(act.anim);

// Sat on his chair in the huddle, his own way of listening (see
// benchLife.ts huddleWays) - all five's worked out once a huddle.
const huddlesSat = new WeakMap<Huddle, Map<number, HuddleWay>>();
const huddleSat = (tl: CourtTimeline, pid: number, act: Act, t: number) => {
	const h = tl.huddles?.find(
		(x) =>
			x.called <= act.t0 &&
			x.t1 >= act.t1 &&
			x.seats.some((s) => s.pid === pid),
	);
	if (!h) {
		return { anim: act.anim, phase: loopPhase(t, 0.25, pid) };
	}
	let ways = huddlesSat.get(h);
	if (!ways) {
		ways = huddleWays(
			h.seats.flatMap(({ pid }) => {
				const sat = tl.tracks
					.get(pid)
					?.acts.find(
						(a) => a.anim === act.anim && a.t0 >= h.called && a.t1 <= h.t1,
					);
				return sat ? [{ pid, t0: sat.t0, t1: sat.t1 }] : [];
			}),
			Math.round(h.called) + h.team,
		);
		huddlesSat.set(h, ways);
	}
	return huddleSitting(
		ways.get(pid) ?? { anim: "benchLean" },
		{ pid, t0: act.t0, t1: act.t1 },
		t,
	);
};

// A FINISH AT THE RIM FROM FILM (see moves/finish.ts) - or a man run down
// from behind for a block (see chaseDown.ts): a filmed one that
// goes its way, laid over his move - off the floor, the ball let go (thrown
// down), his hands off the rim after hanging on it, and down again as it
// has him - for how he comes in to it; or none, its own keys. Laid over his
// move as his act goes through it (see actClock): a hang held for less of
// it, so is the film's. A layup up off the floor as its jump has him; a
// dunk, as its heights do (see Act.zKeys). Worked out once an act (again as
// more come in).
const filmed = new WeakMap<Act, { v: number; film: Film | undefined }>();
// (Laid over so many acts at once, the last asked for: more than are ever on
// the go together. A game's worth of them would be megabytes; one let go is
// laid out again, the same, if it is ever looked back at.)
const FILMS_KEPT = 4;
const filmedLast: Act[] = [];
// (Whether an act is a finish at the rim film can play: a layup, or a dunk -
// up at the rim, the heights of it its own. Not one off a lob: he goes up for
// those with nothing in his hands, his arms his own - see LOB_UP_N.)
const filmable = (act: Act): boolean =>
	(act.jump !== undefined &&
		act.lobbed === undefined &&
		(LAYUPS.has(act.anim) || MADE.has(act.anim))) ||
	(act.rim !== undefined &&
		act.zKeys !== undefined &&
		act.thrownUp === undefined) ||
	act.anim === "chaseDown";
// (His hands on the rim after it, or on through it - see Act.rim.)
const hungOn = (act: Act): boolean => (act.rim?.grip.length ?? 0) > 0;
const filmedKeys = (
	tl: CourtTimeline,
	tr: Track,
	act: Act,
	anim: AnimName,
): Film | undefined => {
	if (!filmable(act) || finishesNow().length === 0) {
		return undefined;
	}
	const v = finishesVersion();
	const had = filmed.get(act);
	if (had?.v === v) {
		return had.film;
	}
	const ms = act.t1 - act.t0;
	// (Off the floor and back on it, as far through the act.)
	const air = airOf(act);
	const dunk = act.rim !== undefined;
	let film: Film | undefined;
	if (air) {
		const off = (air[0] - act.t0) / ms;
		const land = (air[1] - act.t0) / ms;
		const tOff = act.t0 + off * ms;
		// (Let go as the ball leaves his hand - up out of it to the rim, or
		// thrown down through it.)
		let release: number | undefined;
		for (
			let i = ballIndexAt(tl, tOff);
			i < tl.ball.length && tl.ball[i]!.t0 < act.t1;
			i++
		) {
			const s = tl.ball[i]!;
			if (s.kind === "fly" && "pid" in s.from && s.from.pid === tr.pid) {
				release = (s.t0 - act.t0) / ms;
				break;
			}
		}
		// (Hung on the rim: his hands off it as the last of his grip goes.)
		const grip = act.rim?.grip ?? [];
		let free: number | undefined;
		for (let k = grip.length - 1; k > 0; k--) {
			if (grip[k - 1]![1] > 0) {
				free = grip[k]![1] > 0 ? undefined : grip[k]![0];
				break;
			}
		}
		const was = spotAt(tr, tOff - FINISH_PACE_MS, false);
		const then = spotAt(tr, tOff, false);
		const p = (u: number) => actClock(act, clamp01(u));
		if (
			release !== undefined &&
			release > off &&
			release < land &&
			(free === undefined || (free > release && free < land))
		) {
			const span = {
				off: p(off),
				release: p(release),
				land: p(land),
				ms,
				before: off * ms,
				after: (1 - land) * ms,
				up: (release - off) * ms,
				down: (land - release) * ms,
				...(free !== undefined ? { free: p(free) } : {}),
			};
			const pace =
				Math.hypot(then.x - was.x, then.y - was.y) / (FINISH_PACE_MS / 1000);
			const draw = hash01(tr.pid + 0.25, act.t0 / 1000);
			film = MADE.has(act.anim)
				? madeFor(anim, span, pace, hash01(tr.pid, 23.7), draw)
				: finishFor(
						anim,
						span,
						pace,
						draw,
						dunk ? DUNK : act.anim === "chaseDown" ? BLOCK : undefined,
						dunk ? dunkKeysOf(anim, act.oneFoot, hungOn(act)) : undefined,
					);
		}
	}
	filmed.set(act, { v, film });
	if (film) {
		filmedLast.push(act);
		if (filmedLast.length > FILMS_KEPT) {
			filmed.delete(filmedLast.shift()!);
		}
	}
	return film;
};
// (How he comes in to it: his pace over this long before he leaves the
// floor, ms.)
const FINISH_PACE_MS = 250;
// DOWN OUT OF A FINISH. A man comes down on legs that give, his arms on their
// way down after the ball, and is a step or two getting back to what he does
// next. So as his act ends the filmed man's landing goes on (see Film tail),
// what he does next coming in over it over DOWN_MS: his feet his own steps'.
// The film, how long since (ms) and how much of it there is still.
const DOWN_MS = 420;
type Down = { film: Film; act: Act; since: number; w: number };
// (Off into something else before it is done, the rest of it goes over this
// long, ms: not all at once.)
const DOWN_CUT_MS = 180;
const cameDown = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): Down | undefined => {
	let cut = 1;
	for (let k = lastT0(tr.acts, t); k >= 0; k--) {
		const act = tr.acts[k]!;
		if (act.flash || act.quiet) {
			continue;
		}
		const since = t - act.t1;
		if (since >= DOWN_MS) {
			return undefined;
		}
		if (!filmable(act)) {
			cut *= 1 - smooth01((t - act.t0) / DOWN_CUT_MS);
			if (cut <= 0) {
				return undefined;
			}
			continue;
		}
		if (since < 0) {
			return undefined;
		}
		const film = filmedKeys(tl, tr, act, actAnimOf(tl, tr.pid, act));
		return film?.tail
			? { film, act, since, w: cut * (1 - smooth01(since / DOWN_MS)) }
			: undefined;
	}
	return undefined;
};
// LOSING HIS FEET, from film (see moves/falls.ts): his poses through it,
// worked out once an act; and how he has gone since it began.
const fallen = new WeakMap<Act, ActKeys>();
const fallenLast: Act[] = [];
const fallKeys = (act: Act): ActKeys | undefined => {
	if (!act.fell) {
		return undefined;
	}
	let keys = fallen.get(act);
	if (!keys) {
		keys = fellKeys(act.fell);
		fallen.set(act, keys);
		fallenLast.push(act);
		if (fallenLast.length > FILMS_KEPT) {
			fallen.delete(fallenLast.shift()!);
		}
	}
	return keys;
};
const fallGone: Gone = { f: 0, s: 0, turn: 0, up: 0 };
const goneNow = (act: Act, t: number): Gone =>
	goneAt(act.fell!, t - act.t0, act.mirror === true, fallGone);
// (Up off his feet - his seat on the floor and them up off it - as far as
// his legs are long.)
const fallUp = (act: Act, t: number, inches: number | undefined): number => {
	const up = goneNow(act, t).up;
	return (
		up *
		(inches === undefined ? 1 : ownBody(inches).hipH / TYPICAL.hipH) *
		smooth01((t - act.t0) / FALL_EASE_MS) *
		smooth01((act.t1 - t) / FALL_EASE_MS)
	);
};
const FALL_EASE_MS = 120;
// (Turned as the filmed man was from the way he faced as he lost it - come
// round to that from the way he was going to face, as it takes him, and
// thrown further round if he is. His hands off the floor, he turns on his
// feet to where he goes next, over his first steps there: not round on the
// hand he is propped on.)
const FALL_TAKES_MS = 220;
const FALL_THROWN_MS = 380;
const FALL_TURNS_MS = 600;
const fallYaw = (tl: CourtTimeline, tr: Track, act: Act, t: number): number => {
	const fell = act.fell!;
	const ownAt = (at: number): number =>
		fell.yaw +
		(fell.round ?? 0) * smooth01((at - act.t0) / FALL_THROWN_MS) +
		goneNow(act, Math.min(at, act.t1)).turn;
	const ms = t - act.t0;
	// (Never free, if it isn't his own hands that get him up.)
	const free = Math.min(freeMs(fell), act.t1 - act.t0);
	const own = ownAt(t);
	const up = ms > free;
	const w = up
		? 1 - smooth01((ms - free) / (act.t1 - act.t0 + FALL_TURNS_MS - free))
		: smooth01(ms / FALL_TAKES_MS);
	if (w >= 1) {
		return wrapAngle(own);
	}
	// (From the way he faced as it took him, and to the way he goes once he is
	// up: the one way round all through it - not the shorter as it is from
	// one frame to the next, spun back round himself as where he is going
	// comes round behind him.)
	const other = yawAt(tl, tr, up ? act.t1 + FALL_TURNS_MS : act.t0);
	const from = other - ownAt(act.t0 + (up ? free : 0));
	const way = wrapAngle(from) + wrapAngle(other - own - from);
	return wrapAngle(own + way * (1 - w));
};
// (The going he is in, or only just up from.)
const fallOn = (tr: Track, t: number): Act | undefined => {
	for (let k = lastT0(tr.acts, t); k >= 0; k--) {
		const a = tr.acts[k]!;
		if (a.anim === "offFeet") {
			return t < a.t1 + FALL_TURNS_MS ? a : undefined;
		}
		if (a.t0 < t - FALL_TURNS_MS) {
			return undefined;
		}
	}
	return undefined;
};

// The act running now, if any (they rarely overlap; the later one wins).
const actAt = (tr: Track, t: number): Act | undefined => {
	const ai = lastT0(tr.acts, t);
	for (let k = ai; k >= 0 && k >= ai - 3; k--) {
		const a = tr.acts[k]!;
		if (t < a.t1 && !(a.flash || a.quiet)) {
			return a;
		}
	}
	return undefined;
};

// (His body on another man's as men on film had theirs - set for a screen, or
// holding one off under the hoop - nothing of his own in the picture for it: see
// realBodies in film/leaps.ts.)
const HELD_AS: Partial<Record<AnimName, number>> = {
	screen: HOLDS.screen,
	fight: HOLDS.fights,
	boxOut: HOLDS.boxes,
};
const holdsAt = (tr: Track, t: number): Act | undefined => {
	const ai = lastT0(tr.acts, t);
	for (let k = ai; k >= 0 && k >= ai - 3; k--) {
		const a = tr.acts[k]!;
		if (t < a.t1 && a.quiet && HELD_AS[a.anim] !== undefined) {
			return a;
		}
	}
	return undefined;
};

// Roughly where the ball is - a holder's spot rather than his hands - for
// deciding which way people look. (The hands depend on which way he looks.)
// (Where a ball's end is: a man's spot, or a place.)
const nearAt = (
	tl: CourtTimeline,
	p: Pt3 | { pid: number },
	when: number,
): Pt => {
	if ("pid" in p) {
		const tr = tl.tracks.get(p.pid);
		return tr ? spotAt(tr, when) : { x: 47, y: 25 };
	}
	return p;
};
const ballNear = (tl: CourtTimeline, t: number): Pt => {
	const seg = ballSegAt(tl, t);
	if (!seg) {
		return { x: 47, y: 25 };
	}
	if (seg.kind === "hold") {
		const tr = tl.tracks.get(seg.pid);
		return tr ? spotAt(tr, t) : { x: 47, y: 25 };
	}
	if (seg.kind === "fly") {
		const a = nearAt(tl, seg.from, seg.t0);
		const b = nearAt(tl, seg.to, seg.t1);
		const u = clamp01((t - seg.t0) / (seg.t1 - seg.t0));
		return { x: a.x + (b.x - a.x) * u, y: a.y + (b.y - a.y) * u };
	}
	if (seg.kind === "bounce") {
		if (seg.free) {
			const { along } = floorRollAt(seg.free, (t - seg.t0) / 1000);
			return {
				x: seg.from.x + seg.free.ux * along,
				y: seg.from.y + seg.free.uy * along,
			};
		}
		const u = clamp01((t - seg.t0) / (seg.t1 - seg.t0));
		return {
			x: seg.from.x + (seg.to.x - seg.from.x) * u,
			y: seg.from.y + (seg.to.y - seg.from.y) * u,
		};
	}
	if (seg.kind === "path") {
		return playAt(seg.pts, t - seg.t0, seg.impacts);
	}
	return seg.at;
};

const dist2 = (a: Pt, b: Pt) => (a.x - b.x) ** 2 + (a.y - b.y) ** 2;

const angleTo = (from: Pt, to: Pt, fallback: number): number => {
	const dx = to.x - from.x;
	const dy = to.y - from.y;
	return dx * dx + dy * dy < 0.01 ? fallback : Math.atan2(dy, dx);
};

// Moving like this, he faces the ball, not where he is going.
const EYES_ON_BALL = new Set<AnimName>([
	"slide",
	"shuffle",
	"closeout",
	"drift",
]);

const PASSES = new Set<AnimName>([
	"pass",
	"passSnap",
	"passBounce",
	"passBounceSnap",
	"passOverhead",
	"passOutlet",
	"passPush",
	"passBouncePush",
	"passSide",
	"passBounceSide",
	"passWide",
	"passBounceWide",
	"passBehind",
	"passNoLook",
	"passWrap",
	"passBounceWrap",
	"passWhip",
	"passTouch",
	"passDump",
]);
export const PASS_TURN = 250;
const PASS_OWN_MS = 300;
export const PASS_PICK_UP = new Set<AnimName>([
	"dribble",
	"dribbleWalk",
	"back",
]);
// On the move with a pass coming to him, he opens up to it - from as soon
// as he can see it coming (ms) - round toward the ball as far as running on
// lets him (radians off the way he goes).
const CATCH_OPEN_MS = 400;
const CATCH_OPEN_MAX = (95 * Math.PI) / 180;
const RUN_OPEN_MAX = (60 * Math.PI) / 180;
// (Throwing it on the move, his hips no further round than this toward it -
// unless it goes further round off them than PASS_ARM: see plannedYaw.)
const PASS_OPEN_MAX = (45 * Math.PI) / 180;
const PASS_ARM = (70 * Math.PI) / 180;
// ...on the move faster than this, that is (ft a second). Slower, he turns
// to it as a man stood does, his feet stepping round under him: NBA passers
// going 3-6 ft a second throw back the way they came as often as stood ones
// (26% of passes 8 ft+, 23%), at 6-10 ft a second still 19%, at 10+ only 6%
// (21 SportVU games).
const PASS_SQUARE_FTPS = 8;
// (Eased between: from squared up at this pace or slower to opened up only
// so far by PASS_SQUARE_FTPS - not flipped from one to the other as his pace
// in a frame goes either side of one line.)
const PASS_SQUARE_FROM = 6;
// Opened up off the way he goes (`heading`) toward what he would face, `d`
// round from it, no further than `most`. With that right round behind him,
// round to the side he is turned to already (`yaw`, as far as he has come),
// not whichever a hair's difference points: a pass coming at him from
// straight behind, he is not swung from one side right through the way he
// goes to the other as it crosses behind him.
const OPEN_BEHIND = Math.PI * 0.85;
// (Set whenever the way he is turned already decides it - see
// targetOnBeat. And, where all it decides is which side of a way he goes he
// comes round, that way and the side he comes round not asked how he is
// turned: turned that side of it already, and not behind it, he faces the
// very same.)
let turnedDecides = false;
let turnedOff = Number.NaN;
let turnedSide = 0;
// (Decided more than once on the way to it - which way he faces on the run,
// then how far round he still is as he pulls up out of it - no one side says he
// faces the same: asked afresh each time. Kept by the last of them only, he was
// turned one way watched straight through and another jumped in on.)
const sideDecides = (heading: number, side: number): void => {
	if (turnedDecides && !(turnedOff === heading && turnedSide === side)) {
		turnedOff = Number.NaN;
		return;
	}
	turnedDecides = true;
	turnedOff = heading;
	turnedSide = side;
};
const openTo = (
	heading: number,
	d: number,
	most: number,
	yaw: number | undefined,
): number => {
	const behind = Math.abs(d) > OPEN_BEHIND;
	if (behind) {
		sideDecides(heading, Math.sign(d));
	}
	const side =
		behind && yaw !== undefined
			? Math.sign(wrapAngle(yaw - heading)) || Math.sign(d)
			: Math.sign(d);
	return heading + side * Math.min(Math.abs(d), most);
};
const passComing = (tl: CourtTimeline, pid: number, t: number): boolean => {
	const i = ballIndexAt(tl, t);
	for (let k = i; k <= i + 2 && k < tl.ball.length; k++) {
		const s = tl.ball[k]!;
		// (Not yet thrown, and not about to be.)
		if (k > i && tl.ball[k - 1]!.kind !== "fly" && s.t0 - t > CATCH_OPEN_MS) {
			return false;
		}
		if (s.kind !== "fly") {
			if (k > i) {
				return false;
			}
			continue;
		}
		if ("pid" in s.to) {
			return s.to.pid === pid;
		}
	}
	return false;
};

// Carried by something other than his own run - nudged or kept off a man
// (see spotAt) - more than by the run, and faster than a step: the way he is
// really going (radians). Undefined when his run is what takes him.
const carriedHeading = (tr: Track, t: number): number | undefined => {
	if (!asideAround(tr, t - OFFSET_DT, t + OFFSET_DT)) {
		return undefined;
	}
	whereAt(tr, t - OFFSET_DT);
	const ax = wX;
	const ay = wY;
	whereAt(tr, t + OFFSET_DT);
	const vx = ((wX - ax) * 1000) / (2 * OFFSET_DT);
	const vy = ((wY - ay) * 1000) / (2 * OFFSET_DT);
	const v2 = vx * vx + vy * vy;
	if (v2 < OFFSET_BACK_FTPS * OFFSET_BACK_FTPS) {
		return undefined;
	}
	// (His own weight thrown over to take the ball across is his own way too.)
	placeAt(tr, t - OFFSET_DT, false);
	const threw = nudgeOf(tr.nudges, t - OFFSET_DT, true);
	const pax = atX + (threw ? offX : 0);
	const pay = atY + (threw ? offY : 0);
	placeAt(tr, t + OFFSET_DT, false);
	const throws = nudgeOf(tr.nudges, t + OFFSET_DT, true);
	const px = ((atX + (throws ? offX : 0) - pax) * 1000) / (2 * OFFSET_DT);
	const py = ((atY + (throws ? offY : 0) - pay) * 1000) / (2 * OFFSET_DT);
	const ox = vx - px;
	const oy = vy - py;
	if (ox * ox + oy * oy <= px * px + py * py) {
		return undefined;
	}
	// (Faster than a step - or, slower, carried back the other way from
	// his run: going that way at a jog, he faces it, not jogs backward.)
	return v2 >= OFFSET_GO_FTPS * OFFSET_GO_FTPS || vx * px + vy * py < 0
		? Math.atan2(vy, vx)
		: undefined;
};
// (Whether anything but his runs could have him anywhere at a or b - a
// nudge under way then (see nudgedAt), or kept off a man (see keptOff).
// Nothing: he is where his runs have him at both, carried by nothing else -
// found out without working out where he is four times over, for every
// turn of every man.)
const asideAround = (tr: Track, a: number, b: number): boolean => {
	const list = tr.nudges;
	if (list) {
		for (let i = lastT0(list, b); i >= 0; i--) {
			const n = list[i]!;
			if (a - n.t0 > NUDGE_LONGEST) {
				break;
			}
			if (n.t1 > a) {
				return true;
			}
		}
	}
	const sep = tr.sep;
	return sep !== undefined && (keptOffAt(sep, a) || keptOffAt(sep, b));
};
const keptOffAt = (list: Sep[], t: number): boolean => {
	const k = lastT0(list, t);
	return k >= 0 && (t - list[k]!.t0) / SEP_MS < list[k]!.dx.length - 1;
};

// Which way he means to face at t: at what he is doing (a shot faces the rim),
// where he is running, or - standing - at the ball.
// Carried a long way by something other than his own run - stepped up into
// the way of a man with the ball and back to his own (see stopTheBall), kept
// off a man - faster than a step, and the other way from how he would face:
// he faces where he is really going. Facing where his run would have him
// heading, he ran backward at full speed. (Carried off to the side of how he
// faces - a slide with the ball, say - he goes on as he was.)
export const yawTarget = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	yawNow?: number,
): number => {
	// (Side on to the man in front of him, the ball his own: see sideOnAt.)
	const planned = takenBack(
		tl,
		tr,
		t,
		plannedYaw(tl, tr, t, yawNow) + sideOnAt(tl, tr, t),
		yawNow,
	);
	const carried = carriedHeading(tr, t);
	if (carried === undefined || actAt(tr, t)?.look) {
		return planned;
	}
	return Math.abs(wrapAngle(carried - planned)) > CARRIED_TURN
		? carried
		: planned;
};
const DEG = Math.PI / 180;
// TAKING IT BACK OUT. Dribbling the way he came - backing out of an attack,
// giving ground to a man up on him, out to the arc for the next one - he
// turns as every man on the move does (see watching): only so far off the
// way he goes as his pace lets him (BALL_OPEN). A step back, squared up to
// the rim; any more of it, side on to where he came from and out of there in
// push steps, the hand he dribbles with on the way he goes and his other
// shoulder to his man - and, stopped, square again - his head on the rim or
// his man all along. (Off NBA broadcast film - a guard dribbling back out
// over the arc from a screen, 7 ft a second: his hips 65-70 degrees round
// from the rim, his feet stepping wide apart and closing; square again half a
// second after he stops. Ours backpedaled it, square to the rim, 45 times a
// game, as much as 2.4 seconds on end.)
// And so with it in his hands: caught on his way out to the arc, his last
// steps still taking him back, he opens to whoever threw it and comes round
// to the rim as he stops - not swung square to it the moment it is his and
// backpedaled to a stop. (NBA men with it in their hands past 20 ft go back
// from the rim 19 seconds a game, 15 of them carried on from a catch on
// their way out, over within a second: 21 SportVU games. He goes back; it is
// how he is turned that a backpedal gets wrong.)
const BALL_OPEN: [number, number][] = [
	[1.5, Math.PI],
	[3, 112 * DEG],
	[8, 100 * DEG],
	[12, 75 * DEG],
	[16, 45 * DEG],
];
const takenBack = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	yaw: number,
	yawNow: number | undefined,
): number => {
	if (!tl.gaits?.has(tr.pid)) {
		return yaw;
	}
	const i = ballIndexAt(tl, t);
	const seg = tl.ball[i];
	if (seg?.kind !== "hold" || seg.pid !== tr.pid || squaringUp(tr, t)) {
		return yaw;
	}
	// (In a move of his own, it turns him - but for taking a pass in, or stood
	// up to the rim with it: ways to have it, not moves.)
	const act = actAt(tr, t);
	const bounced = seg.style === "dribble" || seg.style === "cross";
	if (act && (bounced || !(CATCHES.has(act.anim) || act.anim === "triple"))) {
		return yaw;
	}
	const from = readFrom(tl, t, WATCH_DT);
	whereAt(tr, from);
	const ax = wX;
	const ay = wY;
	whereAt(tr, from + 2 * WATCH_DT);
	const dx = wX - ax;
	const dy = wY - ay;
	const most = alongPts(
		BALL_OPEN,
		Math.hypot(dx, dy) / ((2 * WATCH_DT) / 1000),
	);
	const heading = Math.atan2(dy, dx);
	// (About to shoot it straight off a pass, he squares up for it: see
	// squareUpAt.)
	if (
		Math.abs(wrapAngle(yaw - heading)) <= most ||
		(!bounced && squareUpAt(tl, tr, t))
	) {
		return yaw;
	}
	// (Round the side the rim is on. Going straight back from it, either side
	// as near: the side he is turned to already - or, squared up, his
	// dribbling hand's. With it in his hands, his feet not under a dribble,
	// already so going less than straight back - opened to the man who threw
	// it him, he isn't swung over to the other side, square to the rim on the
	// way, as he goes.)
	const toRim = angleTo(
		spotAt(tr, t, false),
		{ x: rimXAt(tl, tr.team, t), y: COURT_H / 2 },
		yaw,
	);
	const rim = wrapAngle(toRim - heading);
	let side = Math.sign(rim);
	const either = Math.abs(rim) > (bounced ? EITHER_SIDE : HELD_SIDE);
	if (!bounced && !either) {
		// (Whichever way he is turned already: found once, kept.)
		return heading + side * most;
	}
	turnedDecides = true;
	turnedOff = Number.NaN;
	if (either) {
		const now = wrapAngle((yawNow ?? yaw) - heading);
		side =
			Math.abs(now) > EITHER_SIDE
				? bounced && bouncingHand(tl, i, seg, t) === "L"
					? 1
					: -1
				: Math.sign(now);
	}
	const faces = heading + side * most;
	// (Over from the one side to the other as the way he goes comes round
	// behind him: past the rim, not round the other way, his back to it.)
	if (yawNow !== undefined) {
		const to = wrapAngle(faces - toRim);
		const now = wrapAngle(yawNow - toRim);
		if (to * now < 0 && Math.abs(to) + Math.abs(now) > PAST_RIM) {
			return toRim;
		}
	}
	return faces;
};
// (This far round from the way he goes, neither side is the nearer: on his
// dribble, and with it held.)
const EITHER_SIDE = 158 * DEG;
const HELD_SIDE = 130 * DEG;
const PAST_RIM = 140 * DEG;
// The finishes at the rim that keep the way he faced as he left the floor.
const FINISH_FACING = new Set<AnimName>([
	...LAYUPS,
	"layupHop",
	"layupClutch",
	"floater",
	"floaterKick",
	// (Or running a man down from behind for it: carried on by.)
	"chaseDown",
] as AnimName[]);
// THROWING IT: HOW HIS HIPS FACE. One facing for the whole of a pass -
// turning to it before it goes (PASS_TURN), throwing it, on till it is done -
// by how fast he goes as he lets it go (`t0`, the throw's start: over the
// PASS_TURN before it): stood or near enough, squared up to it (`to`); on
// the move, his legs striding on under it (see STRIDE_ACTS), his hips with
// his legs, opened up toward it only so far - PASS_OPEN_MAX, or as much
// further as it goes round off them past PASS_ARM - and his shoulders, his
// arms and his eyes turn the rest (see passLook); eased between the two. Not
// squared right up to it as he picks up his dribble and then swung back to
// his run as he throws it, nor flipped from one to the other within the
// throw as his pace in a frame goes either side of a line: his hips turned
// round to it and straight back.
const passFacing = (
	tl: CourtTimeline,
	tr: Track,
	t0: number,
	t: number,
	here: Spot,
	to: number,
	yawNow: number | undefined,
): number => {
	const from = readFrom(tl, t0, PASS_TURN);
	const was = spotAt(tr, from, false);
	const then = spotAt(tr, t0);
	const pace =
		t0 > from
			? Math.hypot(then.x - was.x, then.y - was.y) / ((t0 - from) / 1000)
			: 0;
	const w = smooth01(
		(pace - PASS_SQUARE_FROM) / (PASS_SQUARE_FTPS - PASS_SQUARE_FROM),
	);
	// (The way he goes: now - or, stood now, or slow enough to square up to it,
	// as he threw it: one way the whole of it.)
	const way =
		w > 0 && here.moving && here.hx * here.hx + here.hy * here.hy > 1e-6
			? here
			: then.moving && then.hx * then.hx + then.hy * then.hy > 1e-6
				? then
				: undefined;
	if (!way) {
		return to;
	}
	const heading = Math.atan2(way.hy, way.hx);
	const d = wrapAngle(to - heading);
	// (Squared up to it no further off the way he goes than his pace lets
	// him with the ball - see takenBack: thrown back past where he is going,
	// side on to it, his shoulders and arms the rest.)
	const most = Math.min(Math.abs(d), alongPts(BALL_OPEN, pace));
	if (w <= 0 && most === Math.abs(d)) {
		return to;
	}
	const open = wrapAngle(
		openTo(
			heading,
			d,
			Math.max(PASS_OPEN_MAX, Math.abs(d) - PASS_ARM),
			yawNow,
		) - heading,
	);
	// (Squared up, round the same side he opens up to.)
	const square = (Math.sign(open) || 1) * most;
	return heading + square + (open - square) * w;
};
// SQUARED UP BEFORE HE GOES DOWN. A man who shoots a jumper straight off
// the catch is turned to the rim by the time he starts down into it - his
// hips, his feet with them (see possession/footsteps.ts SET FOR HIS JUMP) -
// however far round from the pass that is: he comes round on his last steps
// as it comes and as he takes it, his hands and eyes on the ball, and goes
// down into his dip already square, not spun round through it on feet set
// the old way. (NBA catch-and-shoot jumpers, 485 over 21 SportVU games:
// from the ball in on him to it leaving his hands, 0.6 s at the median
// whether he turns 30 degrees for it or 150 - the turn is over before the
// dip, the dip and the rise take the rest. Ours turned from the pass to the
// rim only once the shot was under way: 22 of 150 still 30 degrees or more
// off the rim as the dip began, up to right round, spun 500 degrees a
// second through it.) So from SQUARE_LEAD before his dip (ms) the way he
// would face eases onto the rim, all of it by SQUARE_BY before it - his
// turning, at a pivot's rate, catching it up as he goes down.
//
// Caught sooner than that before his dip - stepping into it, drifting off
// his man - and never on the floor, he turns as he has it, over SQUARE_OVER:
// his last steps are taken square, his feet put down to shoot off, not one
// way with the ball in his hands and then swung round on his pivot foot, the
// foot dragged with him.
const SQUARE_LEAD = 400;
const SQUARE_BY = 80;
const SQUARE_OVER = 450;
const plannedYaw = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	yawNow?: number,
): number => {
	const was = plannedYawOf(tl, tr, t, yawNow);
	const sq = squareUpAt(tl, tr, t);
	return sq ? was + wrapAngle(sq.yaw - was) * sq.w : was;
};
// (How much he is squared up to the rim for a jumper straight off the catch
// at t - none, if there is none coming: before its dip only, the shot then
// facing it as it does.)
const squareUpAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): { yaw: number; w: number } | undefined => {
	const act = actAt(tr, t);
	if (act && !CATCHES.has(act.anim)) {
		return undefined;
	}
	const set = catchToShoot(tl, tr, t, SET_HELD);
	if (set?.dip === undefined || t >= set.dip) {
		return undefined;
	}
	const by = set.dip - SQUARE_BY;
	const from = set.held
		? Math.min(set.dip - SQUARE_LEAD, set.caught)
		: set.dip - SQUARE_LEAD;
	const w = smooth01((t - from) / Math.min(SQUARE_OVER, by - from));
	if (w <= 0) {
		return undefined;
	}
	const here = spotAt(tr, t, false);
	return {
		yaw: angleTo(here, { x: rimXAt(tl, tr.team, t), y: COURT_H / 2 }, 0),
		w,
	};
};
const plannedYawOf = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	yawNow?: number,
): number => {
	const here = spotAt(tr, t);
	const own = tl.gaits?.has(tr.pid) === true;
	const fi = lastFirst(tr.faces, t);
	const face = fi >= 0 ? tr.faces[fi]![1] : 1;
	const fallback = face === 1 ? 0 : Math.PI;
	const act = actAt(tr, t);
	// Stood waiting on a pass he will shoot straight off: his feet already
	// turned to the rim, only his hands and eyes to the man throwing it -
	// not square to the passer, and swung right round on it once it is in
	// his hands.
	// (Or shuffled in to it on his last steps, opening up to it - see
	// stepIntoShots.)
	const stepping =
		here.moving &&
		here.moveIndex >= 0 &&
		runMove(tr, here.moveIndex).anim === "shuffle" &&
		runMove(tr, here.moveIndex).face !== undefined;
	if ((!here.moving || stepping) && (!act || CATCHES.has(act.anim))) {
		const set = catchToShoot(tl, tr, t);
		if (set) {
			const base = angleTo(here, set.from, fallback);
			const to = wrapAngle(
				angleTo(here, { x: rimXAt(tl, tr.team, t), y: 25 }, fallback) - base,
			);
			return base + Math.max(-SET_TURN, Math.min(SET_TURN, to)) * set.w;
		}
	}
	const holds = act ? undefined : holdsAt(tr, t);
	if (holds?.look) {
		return angleTo(here, holds.look, fallback);
	}
	if (act?.look) {
		// (Up for a finish at the rim - a layup, a dunk - he faces as he went
		// up the whole way: carried on past the middle of the rim, not swung
		// round on it in the air to keep it in front of him.)
		const rise = act.zKeys?.findIndex(([, z]) => z > 0) ?? -1;
		const up =
			act.jump && FINISH_FACING.has(act.anim)
				? act.jump[0]
				: act.rim && rise > 0
					? act.zKeys![rise - 1]![0]
					: undefined;
		const from =
			up === undefined
				? here
				: spotAt(tr, Math.min(t, act.t0 + up * (act.t1 - act.t0)));
		// (Turned away first, a shoulder into a man right up on him.)
		const to = angleTo(
			from,
			act.turnFrom && t < act.turnFrom.until ? act.turnFrom.look : act.look,
			fallback,
		);
		// Caught on the move, he opens up to it only as far as going on at
		// his pace lets him (see takenBack) - not turned right round on it,
		// carried on backward.
		// And a pass thrown on the move, his legs striding on under it (see
		// STRIDE_ACTS): his hips stay with his legs, opened up toward it only
		// so far - his shoulders, his arms and his eyes turn the rest (see
		// passLook) - not swung round to it and straight back.
		if (PASSES.has(act.anim)) {
			return passFacing(tl, tr, act.t0, t, here, to, yawNow);
		}
		if (
			act.anim === "catch" &&
			here.moving &&
			here.hx * here.hx + here.hy * here.hy > 1e-6
		) {
			const heading = Math.atan2(here.hy, here.hx);
			const d = wrapAngle(to - heading);
			return Math.abs(d) <= CATCH_OPEN_MAX
				? to
				: openTo(
						heading,
						d,
						Math.max(CATCH_OPEN_MAX, alongPts(BALL_OPEN, watchPace(tl, tr, t))),
						yawNow,
					);
		}
		return to;
	}
	const mv = runMoveOr(tr, here.moveIndex);
	// Taking it out after a basket: the way he goes, and round past the line.
	const out = act ? undefined : takingOut(tl, tr, t);
	if (out && t < out.till) {
		const w = smooth01((t - out.round) / OUT_ROUND);
		const way =
			t < out.round &&
			here.moving &&
			here.hx * here.hx + here.hy * here.hy > 1e-6
				? Math.atan2(here.hy, here.hx)
				: out.way;
		return way + out.by * w;
	}
	// About to pass it, he turns to it first - as far as he will throw it
	// from (see passFacing) - not round on it as it leaves his hands. (Or to
	// reach for it - standing, or picking up his dribble for it: round to it
	// before his hand goes out.)
	if (!act) {
		const nx = tr.acts[lastT0(tr.acts, t + PASS_TURN)];
		if (nx && nx.t0 > t && nx.look && PASSES.has(nx.anim)) {
			return passFacing(
				tl,
				tr,
				nx.t0,
				t,
				here,
				angleTo(here, nx.look, fallback),
				yawNow,
			);
		}
		if (
			nx &&
			nx.t0 > t &&
			nx.look &&
			GRABS.has(nx.anim) &&
			(!here.moving ||
				(mv !== undefined && PASS_PICK_UP.has(mv.anim) && mv.t1 <= nx.t0 + 40))
		) {
			return angleTo(here, nx.look, fallback);
		}
	}
	// Without the ball, the play on: as NBA men do (see LEARNED FROM FILM) - all
	// but the man on the ball, whose stance is its own.
	const nba =
		own && !act && gaitNow(tl, tr, here, mv) !== "post"
			? facesLearned(tl, tr, t, here, mv)
			: undefined;
	const on =
		nba === undefined || sideAt(tl, tr, t) === tr.team
			? 0
			: guardsBall(tl, tr, t);
	if (nba !== undefined && on <= 0) {
		return nba;
	}
	const told = goingYaw(tl, tr, t, here, mv, own, fallback, yawNow);
	return nba === undefined ? told : nba + wrapAngle(told - nba) * on;
};
const gaitNow = (
	tl: CourtTimeline,
	tr: Track,
	here: Spot,
	mv: Track["moves"][number] | undefined,
) => (here.run ? heldPace(tl, tr, here.run) : mv?.anim);
const goingYaw = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Spot,
	mv: Track["moves"][number] | undefined,
	own: boolean,
	fallback: number,
	yawNow: number | undefined,
): number => {
	// How he is going: a slide too fast to be one is a run, say. (Or held
	// up on his feet through a moment's slide - see stepsOf: opened up the
	// same.)
	const paced = here.run ? paceAnim(tl, tr, here.run) : mv?.anim;
	const gait = here.run ? heldPace(tl, tr, here.run) : paced;
	if (
		mv &&
		here.moving &&
		gait !== "back" &&
		!(gait && EYES_ON_BALL.has(gait)) &&
		passComing(tl, tr.pid, t)
	) {
		const heading =
			here.hx * here.hx + here.hy * here.hy > 1e-6
				? Math.atan2(here.hy, here.hx)
				: Math.atan2(mv.to.y - mv.from.y, mv.to.x - mv.from.x);
		const d = wrapAngle(angleTo(here, ballNear(tl, t), heading) - heading);
		// (Only as far round as his pace keeps him off it: drifting a step,
		// near enough stood, he faces it - as stood there, or walking on
		// still watching (see watching) - not turned off it the way he
		// drifts, and back onto it as he stops for it.)
		const most = Math.max(
			CATCH_OPEN_MAX,
			alongPts(WATCH_MOST, watchPace(tl, tr, t)),
		);
		return openTo(heading, d, most, yawNow);
	}
	// A defensive slide too quick to be one - opened up and running, back
	// in front of a drive, say - is turned the way he goes only as far
	// round off the ball as running lets him: his head and shoulders still
	// on it, not his back to the man coming at him.
	if (
		mv &&
		here.moving &&
		(mv.anim === "slide" || mv.anim === "shuffle") &&
		(gait === "run" || gait === "sprint" || gait !== paced)
	) {
		const heading =
			here.hx * here.hx + here.hy * here.hy > 1e-6
				? Math.atan2(here.hy, here.hx)
				: Math.atan2(mv.to.y - mv.from.y, mv.to.x - mv.from.x);
		const d = wrapAngle(angleTo(here, ballNear(tl, t), heading) - heading);
		return openTo(heading, d, RUN_OPEN_MAX, yawNow);
	}
	// A defensive slide keeps his eyes on the ball whichever way he goes -
	// and so does a man drifting along the arc for it.
	if (mv && here.moving && gait && EYES_ON_BALL.has(gait)) {
		return (
			guardsFacing(tl, tr, t, here, ballNear(tl, t), fallback) +
			angledOff(tl, tr, t, here, fallback, true)
		);
	}
	// Backing his man down in the post: his back to the rim.
	if (mv && here.moving && gait === "post") {
		return (
			angleTo(here, { x: rimXAt(tl, tr.team, t), y: 25 }, fallback) + Math.PI
		);
	}
	if (mv && here.moving) {
		const dx = mv.to.x - mv.from.x;
		const dy = mv.to.y - mv.from.y;
		const d = Math.hypot(dx, dy);
		// Walking the ball a few steps, or backing out of an attack, a man
		// with the ball stays squared up to his man and the rim.
		if (
			d < 8 &&
			mv.face !== undefined &&
			(mv.anim === "dribble" || mv.anim === "back")
		) {
			const own = ballSegAt(tl, t);
			if (own?.kind === "hold" && own.pid === tr.pid && own.style !== "hold") {
				const toRim = angleTo(
					here,
					{ x: rimXAt(tl, tr.team, t), y: 25 },
					fallback,
				);
				// (Going at a drive's pace, he goes the way he is going, his
				// shoulders turned toward the rim no further than DRIVE_OPEN -
				// not side on to his drive for the length of a short run: a
				// stepped drive is mostly short runs.)
				if (gait === "dribble" && mv.anim === "dribble" && d > 0.5) {
					const heading =
						here.hx * here.hx + here.hy * here.hy > 1e-6
							? Math.atan2(here.hy, here.hx)
							: Math.atan2(dy, dx);
					const off = wrapAngle(toRim - heading);
					if (Math.abs(off) < DRIVE_BACK) {
						return heading + Math.max(-DRIVE_OPEN, Math.min(DRIVE_OPEN, off));
					}
				}
				return toRim;
			}
		}
		// Dribbling into a pull-up: as he gets there he opens up to the rim,
		// turned into his shot over the last of his dribble - not run in
		// facing the way he goes, stopped, and spun round on it where he
		// stands. (Only so far round that he still dribbles on forward: the
		// rest of the turn is his gather.)
		if (mv.anim === "dribble" && d >= 3) {
			const next = tr.acts[lastT0(tr.acts, t + PULLUP_OPEN_MS)];
			const own =
				next && next.t0 > t && PULLUP_SHOTS.has(next.anim)
					? ballSegAt(tl, t)
					: undefined;
			if (own?.kind === "hold" && own.pid === tr.pid) {
				const heading =
					here.hx * here.hx + here.hy * here.hy > 1e-6
						? Math.atan2(here.hy, here.hx)
						: Math.atan2(dy, dx);
				const to = wrapAngle(
					angleTo(here, { x: rimXAt(tl, tr.team, t), y: 25 }, fallback) -
						heading,
				);
				const u = Math.min(1, Math.max(0, 1 - (next!.t0 - t) / PULLUP_OPEN_MS));
				const e = u * u * (3 - 2 * u);
				return (
					heading +
					Math.max(-PULLUP_OPEN_MOST, Math.min(PULLUP_OPEN_MOST, to)) * e
				);
			}
		}
		if (d >= 3) {
			const heading =
				here.hx * here.hx + here.hy * here.hy > 1e-6
					? Math.atan2(here.hy, here.hx)
					: Math.atan2(dy, dx);
			if (gait === "back") {
				return heading + Math.PI;
			}
			// Told to face against where he is going: a slide with his man, or a
			// backpedal - he keeps his eyes on the ball, unless he has had to
			// open up and run.
			if (
				mv.face !== undefined &&
				mv.face * dx < 0 &&
				d < 14 &&
				gait !== "run" &&
				gait !== "sprint"
			) {
				// (The ball his own, there is no keeping his eyes on it: he goes
				// the way he dribbles - across the floor and a little back from
				// where he attacks, as a drive at the rim from the wing or the
				// baseline does - squared up to the rim only dribbling it back
				// out. Eyes on the ball in his own hands had him face straight
				// down the floor, side on to his drive.)
				const own = ballSegAt(tl, t);
				if (own?.kind === "hold" && own.pid === tr.pid) {
					return -mv.face * dx > BACK_OUT * d
						? angleTo(here, { x: rimXAt(tl, tr.team, t), y: 25 }, fallback)
						: heading;
				}
				return (
					guardsFacing(tl, tr, t, here, ballNear(tl, t), fallback) +
					angledOff(tl, tr, t, here, fallback, true)
				);
			}
			return own
				? watching(tl, tr, t, here, mv, heading, fallback, yawNow)
				: heading;
		}
		if (own) {
			const heading =
				here.hx * here.hx + here.hy * here.hy > 1e-6
					? Math.atan2(here.hy, here.hx)
					: Math.atan2(dy, dx);
			return watching(tl, tr, t, here, mv, heading, fallback, yawNow);
		}
	}
	return watchYaw(tl, tr, t, here, mv, fallback);
};
// LEARNED FROM FILM (see facing.ts): which way a man without the ball faces, the
// play on - or nothing, where it has nothing to say: the ball his, or loose with
// no shot up, a stoppage, a pass on its way to him (he turns to it), something he
// was told to look at.
//
// Which of the two ways he takes, watching the ball or going, and how far off it
// he stands are his own, and he makes up his mind to them over and over: FACES_MIND
// from one to the next (ms). (On film a man who watches when he might as well have
// turned to go is as likely to be at it still half as much after half a second, a
// quarter after a second, and after two it says nothing any more.)
const FACES_MIND = 1300;
const FACES_GOING = 267;
const FACES_GOES = 800;
// (How much of the spread NBA men have about those ways is his own - the rest is
// what the reading of a broadcast's picture puts there.)
const FACES_OWN = 0.85;
const FACES_FAST = 32;
const facesLearned = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
	mv: Track["moves"][number] | undefined,
): number | undefined => {
	const i = ballIndexAt(tl, t);
	const seg = tl.ball[i];
	if (
		!seg ||
		(seg.kind === "hold" && (seg.dead || seg.pid === tr.pid)) ||
		hisStoppageAt(tl, tr.pid, t) !== undefined ||
		jumpBallAt(tl, t)
	) {
		return undefined;
	}
	const li = lastFirst(tr.looks, t);
	const told = li >= 0 ? tr.looks[li]! : undefined;
	if (told?.[1] && (!mv || told[0] >= mv.t0)) {
		return undefined;
	}
	// In a man's hands, on its way from one to another, or shot.
	let ball: 0 | 1 | 2 | 3 = 0;
	let since = 0;
	if (seg.kind !== "hold") {
		const to = whoseAt(tl, i, false);
		if (to === tr.pid) {
			return undefined;
		}
		ball = 1;
		if (to < 0 || whoseAt(tl, i, true) < 0) {
			const shot = tl.ball[shotLastUp(tl, i)];
			if (shot?.kind !== "fly") {
				return undefined;
			}
			ball = t < shot.t1 ? 2 : 3;
			since = (t - shot.t0) / 1000;
		}
	}
	const side = sideAt(tl, tr, t);
	if (side === undefined) {
		return undefined;
	}
	const { x, y } = here;
	const rx = rimXAt(tl, side, t) - x;
	const ry = COURT_H / 2 - y;
	const rim = Math.hypot(rx, ry);
	if (rim < 0.5) {
		return undefined;
	}
	// How he goes, and will be going.
	const t0 = readFrom(tl, t, FACES_GOING);
	whereAt(tr, t0);
	let ax = wX;
	let ay = wY;
	whereAt(tr, t0 + 2 * FACES_GOING);
	const vx = ((wX - ax) * 500) / FACES_GOING;
	const vy = ((wY - ay) * 500) / FACES_GOING;
	whereAt(tr, t);
	ax = wX;
	ay = wY;
	whereAt(tr, t + FACES_GOES);
	const ux = ((wX - ax) * 1000) / FACES_GOES;
	const uy = ((wY - ay) * 1000) / FACES_GOES;
	if (Math.max(Math.hypot(vx, vy), Math.hypot(ux, uy)) > FACES_FAST) {
		return undefined;
	}
	const at = ball === 3 ? { x: x + rx, y: y + ry } : ballWatched(tl, t);
	// (The rim straight ahead of him, as he sees it.)
	const c = rx / rim;
	const s = ry / rim;
	const seen = (px: number, py: number): [number, number] => [
		px * c + py * s,
		py * c - px * s,
	];
	const pid =
		side === tr.team ? guardOf(tl, tr.pid, t) : whomAt(tr, t, "guard");
	const man = pid < 0 ? undefined : tl.tracks.get(pid);
	if (man) {
		whereAt(man, t);
	}
	const f = facesLike({
		rim,
		ball: seen(at.x - x, at.y - y),
		man: man ? seen(wX - x, wY - y) : undefined,
		going: seen(vx, vy),
		goes: seen(ux, uy),
		offense: side === tr.team,
		whose: ball,
		since,
	});
	// (How many are below a normal score, to one in a hundred.)
	const watches = 1 / (1 + Math.exp(-1.7 * facesOwn(tr.pid, t, 211))) < f.watch;
	return (
		Math.atan2(ry, rx) +
		(watches ? f.to : f.way) +
		(FACES_OWN * facesOwn(tr.pid, t, 217)) /
			Math.sqrt(Math.max(1, watches ? f.toK : f.wayK))
	);
};
// (A normal score of his own that wanders, no moment of it likelier to be far out
// than another.)
const facesOwn = (pid: number, t: number, k: number): number => {
	const at = t / FACES_MIND + styleUnit(pid, k);
	const i = Math.floor(at);
	const w = smooth01(at - i);
	const a = bellOf(pid + 0.37 * i, k);
	const b = bellOf(pid + 0.37 * (i + 1), k);
	return (a + (b - a) * w) / Math.sqrt(1 - 2 * w * (1 - w));
};
// (The last shot up and nobody has had it since: which of the ball's segments,
// -1 none.)
const SHOT_Z = 8.5;
const shotLastUp = (tl: CourtTimeline, i: number): number => {
	for (let j = i; j >= 0; j--) {
		const s = tl.ball[j]!;
		if (s.kind === "hold") {
			return -1;
		}
		if (s.kind === "fly" && "pid" in s.from) {
			return !("pid" in s.to) && s.to.z > SHOT_Z ? j : -1;
		}
	}
	return -1;
};
// (Who of theirs has him, a pid: -1 nobody.)
const guardOf = (tl: CourtTimeline, pid: number, t: number): number => {
	for (const tr of tl.tracks.values()) {
		if (tr.aims && whomAt(tr, t, "guard") === pid) {
			return tr.pid;
		}
	}
	return -1;
};
// (Where the ball is, for a man watching it: while nobody moves - see
// whileStill - every man on the floor asks it of the same beats, one man after
// another, so each beat's is kept till that is done.)
let watchedStill: { tl: CourtTimeline; at: Map<number, Pt> } | undefined;
const ballWatched = (tl: CourtTimeline, t: number): Pt => {
	if (stillNow === 0) {
		return ballNear(tl, t);
	}
	if (watchedStill?.tl !== tl) {
		watchedStill = { tl, at: new Map() };
	}
	let ball = watchedStill!.at.get(t);
	if (!ball) {
		const { x, y } = ballNear(tl, t);
		ball = { x, y };
		watchedStill!.at.set(t, ball);
	}
	return ball;
};
// WAITING ON IT. Off the ball on offense, a man stood where he would shoot it
// from is turned as much to the rim as to the ball, open to the both of them;
// going somewhere, more to the ball. (How much of him is to the ball, the
// rest to the rim, up to and from so many feet a second: 66 seconds of NBA men
// spotting up off film .48 to .51, and moving .29 to .15 - and so much of his
// own way of standing to it, see standsOwn. Between the two of them, the rim one
// way and the ball the other, he can't be open to both, and it is the ball he
// turns to: more and more of it the further apart they are past a quarter turn,
// WAITS_APART the cosine it is all of it at. Half to each he would stand with
// his back to the ball, or spin about on next to nothing.)
const WAITS_BALL = 0.48;
const GOES_BALL = 0.65;
const WAITS_PACE = [2, 4] as const;
const WAITS_APART = 0.87;
const WAITS_OWN = 0.6;
// What he faces stood there: what he was told to look at since he set off,
// or - the ball his own - the rim; on the offense the ball and a little of
// the rim, on the defense the ball.
const watchYaw = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
	mv: Track["moves"][number] | undefined,
	fallback: number,
): number => {
	const li = lastFirst(tr.looks, t);
	const told = li >= 0 ? tr.looks[li]! : undefined;
	if (told?.[1] && (!mv || told[0] >= mv.t0)) {
		return angleTo(here, told[1], fallback);
	}
	const ball = ballWatched(tl, t);
	const seg = ballSegAt(tl, t);
	const rx = rimXAt(tl, tr.team, t);
	if (seg?.kind === "hold" && seg.pid === tr.pid) {
		return angleTo(here, { x: rx, y: 25 }, fallback);
	}
	if (sideAt(tl, tr, t) === tr.team) {
		// (The way to the ball and the way to the rim, each a unit long -
		// as numbers, nothing made: asked of every man every beat.)
		const ax = ball.x - here.x;
		const ay = ball.y - here.y;
		const al = Math.hypot(ax, ay) || 1;
		const bx = rx - here.x;
		const by = 25 - here.y;
		const bl = Math.hypot(bx, by) || 1;
		const w =
			WAITS_BALL +
			(GOES_BALL - WAITS_BALL) *
				Math.max(
					smooth01(-(ax * bx + ay * by) / (al * bl) / WAITS_APART),
					smooth01(
						(watchPace(tl, tr, t) - WAITS_PACE[0]) /
							(WAITS_PACE[1] - WAITS_PACE[0]),
					),
				);
		return (
			Math.atan2(
				(ay / al) * w + (by / bl) * (1 - w),
				(ax / al) * w + (bx / bl) * (1 - w),
			) +
			WAITS_OWN * standsOwn(tl, tr, t)
		);
	}
	return (
		guardsFacing(tl, tr, t, here, ball, fallback) +
		angledOff(tl, tr, t, here, fallback, false)
	);
};
// HIS BACK TO THE BASKET. A man guarding somebody without the ball doesn't stand
// square to it wherever it is: he stands between his man and the rim, his back
// to that, and comes round to the ball only about a third of the way there is
// to it - his head does the rest. (26 men on defense in whole possessions of a
// championship game's film, 200 seconds of it off the ball: the way his hips
// face is .76 of the way out from the rim and .61 of the way to the ball; .51
// from the rim stood and .66 going, the ball no more than .54 in front of him.
// Ours .95 in front of him, and the rim as often as not.) The ball coming at
// him, he turns to it; it his to guard, all the way. And a man told whom he
// guards does it (see aims.ts), as long as it is a man without the ball: one
// told nothing turns to the ball, as anybody watching it does.
const GUARDS_OUT = 0.62;
const GUARDS_BALL = 0.61;
const GUARDS_NEAR = [4, 9] as const;
// (Right under the rim, out from it is no way at all.)
const GUARDS_RIM = 6;
const guardsFacing = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
	ball: Pt,
	fallback: number,
): number => {
	const to = angleTo(here, ball, fallback);
	const side = sideAt(tl, tr, t);
	const his = filmFor(tl) ? 1 : side === tr.team ? 0 : guardsOff(tl, tr, t);
	if (his <= 0 || side === undefined || side === tr.team) {
		return to;
	}
	const { x, y } = here;
	const bx = ball.x - x;
	const by = ball.y - y;
	const far = Math.hypot(bx, by);
	const near =
		1 - smooth01((far - GUARDS_NEAR[0]) / (GUARDS_NEAR[1] - GUARDS_NEAR[0]));
	const on = Math.max(near, guardsBall(tl, tr, t));
	// (The rim behind him: the one the others go at.)
	const ox = x - rimXAt(tl, side, t);
	const oy = y - COURT_H / 2;
	const w =
		(his * (1 - on) * GUARDS_OUT) / Math.max(GUARDS_RIM, Math.hypot(ox, oy));
	return w <= 0 || far < 1e-3
		? to
		: Math.atan2(
				oy * w + (by / far) * GUARDS_BALL,
				ox * w + (bx / far) * GUARDS_BALL,
			) +
				his * (1 - on) * standsOwn(tl, tr, t);
};
// Whom he is told he is to guard, or screen, at t (see aims.ts): a pid, -1
// nobody.
const whomAt = (tr: Track, t: number, what: Aim[1]): number => {
	const aims = tr.aims;
	const k = aims ? aimAt(aims, t) : -1;
	return k >= 0 && aims![k]![1] === what ? aims![k]![2] : -1;
};
// How much he is at guarding a man without the ball, 0 to 1: told whom, and
// the ball theirs - in the hands of one of them, or on its way from one to
// another. (A shot gone up, a ball loose: that is what he turns to, out of it
// and back into it over GUARDS_LET ms.)
const GUARDS_LET = 350;
const guardsOff = (tl: CourtTimeline, tr: Track, t: number): number => {
	if (whomAt(tr, t, "guard") < 0) {
		return 0;
	}
	return smooth01(ballLately(tl, tr, t, GUARDS_LET));
};
// (How much of the last `ms` the ball was live and one of theirs' - or, nobody
// said, in anybody's hands: from none of it to all, a little at a time, however
// quickly it goes from one thing to the next.)
const ballLately = (
	tl: CourtTimeline,
	tr: Track | undefined,
	t: number,
	ms: number,
): number => {
	let of = 0;
	let till = t;
	for (let i = ballIndexAt(tl, t); i >= 0 && till > t - ms; i--) {
		const s = tl.ball[i]!;
		const from = Math.max(t - ms, Math.min(till, s.t0));
		if (tr ? theirBall(tl, tr, i) > 0 : s.kind === "hold") {
			of += till - from;
		}
		till = from;
	}
	return of / ms;
};
// (Whether the ball is live and one of theirs' at its i'th segment, 1 or 0.)
const theirBall = (tl: CourtTimeline, tr: Track, i: number): number => {
	const pid = i < 0 || !liveSeg(tl.ball, i) ? -1 : whoseAt(tl, i, true);
	const team = tl.tracks.get(pid)?.team;
	return team !== undefined && team !== tr.team ? 1 : 0;
};
// (Whose it is at its i'th segment, a pid: whoever has it, or - on its way
// between two of them, off the floor or straight there - whoever it is from,
// or to. -1: nobody's.)
const whoseAt = (tl: CourtTimeline, i: number, from: boolean): number => {
	const s = tl.ball[i];
	if (s?.kind === "hold") {
		return s.dead ? -1 : s.pid;
	}
	if (s?.kind !== "fly") {
		return -1;
	}
	const end = from ? s.from : s.to;
	if ("pid" in end) {
		return end.pid;
	}
	const next = tl.ball[from ? i - 1 : i + 1];
	const there = next?.kind === "fly" ? (from ? next.from : next.to) : undefined;
	return there && "pid" in there ? there.pid : -1;
};
// HIS OWN WAY OF STANDING TO IT. No two of them stand to the same ball alike, nor
// one of them to two balls: a little more open, a little more closed (radians)
// - his for as long as one man has it, and as it goes to the next he sets
// himself anew while it is in the air: he moves his feet because the ball
// moved. (The same men off film: half of them within 20 degrees of where the
// ball and the rim have him, a fifth more than 42 off it.)
const STANDS_OWN = 16 * DEG;
const standsOwn = (tl: CourtTimeline, tr: Track, t: number): number => {
	const i = ballIndexAt(tl, t);
	const s = tl.ball[i];
	const own = (pid: number) =>
		pid < 0 ? 0 : STANDS_OWN * bellOf(tr.pid + 0.37 * pid, 147);
	const a = own(whoseAt(tl, i, true));
	if (s?.kind !== "fly") {
		return a;
	}
	const b = own(whoseAt(tl, i, false));
	// (Off the floor on its way: set by the time it bounced.)
	return "pid" in s.from
		? a + (b - a) * smooth01((t - s.t0) / Math.max(1, s.t1 - s.t0))
		: b;
};
// ANGLED TO HIS MAN. A man guarding the ball is hardly ever square to it: he
// stands with his chest turned off it, one side of his man taken away - and
// their heads by each other, not nose to nose, as low as the two of them are.
// Going across with him, he opens the way he goes, his lead foot and that
// shoulder first. (64 NBA men on the ball off film, 12-23: nearly still, half
// of them more than 19 degrees off it, either way; going across at 4 to 14
// feet a second, 3.4 degrees round the way they go for each foot a second.
// Ours were within 7 of it, going under 6.) How far round from facing the ball
// his chest is, then: his own way of it, OFF_OWN degrees (the spread between
// one time and another - short of film's, some of which is only how near a
// body can be read), a while at a time (OFF_WHILE, ms); and - `going`, sliding
// or backing off - opened OFF_BY for each foot a second across, OFF_MOST at the
// most (past that he runs with him, and opens as a man running does: see
// watching).
const OFF_OWN = 15;
const OFF_WHILE = 3500;
const OFF_BY = 2.2;
const OFF_MOST = 38;
const angledOff = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
	fallback: number,
	going: boolean,
): number => {
	const on = onBallOnBeat(tl, Math.floor(t / ON_STEP));
	if (on.guard !== tr.pid || on.w <= 0) {
		return 0;
	}
	const at = t / OFF_WHILE + styleUnit(tr.pid, 144);
	const i = Math.floor(at);
	const a = bellOf(tr.pid + 0.37 * i, 145);
	const b = bellOf(tr.pid + 0.37 * (i + 1), 145);
	// (Round to the other side in a step or two, not all the while.)
	let off = OFF_OWN * (a + (b - a) * smooth01((at - i) * 4 - 3));
	if (going) {
		const x = here.x;
		const y = here.y;
		const from = readFrom(tl, t, WATCH_DT);
		whereAt(tr, from);
		const x0 = wX;
		const y0 = wY;
		whereAt(tr, from + 2 * WATCH_DT);
		const s = (2 * WATCH_DT) / 1000;
		const vx = (wX - x0) / s;
		const vy = (wY - y0) / s;
		if (Math.hypot(vx, vy) < TIP_JUMP) {
			const to = angleTo({ x, y }, ballNear(tl, t), fallback);
			const open = OFF_BY * (vy * Math.cos(to) - vx * Math.sin(to));
			off += OFF_MOST * Math.tanh(open / OFF_MOST);
		}
	}
	return off * DEG * on.w;
};
// GOING HIS WAY, STILL WATCHING. The new possession sim's men: going
// slowly he faces what he would stood there (see watchYaw), and turns the
// way he goes only as he picks up pace - not swung right round onto where
// he walks every time he sets off a step, and back round onto the ball
// every time he stops (a turret: an eighth of their walking turned at full
// speed). (WATCH_MOST: the furthest round off the way he goes his body
// goes, by how fast he goes, read over WATCH_DT either side, ms - as NBA
// men's hips on a broadcast's film, even at a sprint still turned a little
// to the ball.)
//
// AND HIS HEAD DOES THE WATCHING, NOT ONLY HIS HIPS: walking somewhere with
// the ball off to one side of him, a man's body turns half the way to it
// and his head the rest (see lookToward) - his body more only as far as his
// head can't go on round (LOOK_MOST), or as he comes to a stand, or as he
// picks up to a run and carries his head with his chest (WATCH_SHARE, by
// his pace). Not his hips swung right round onto the ball and held there as
// far round as his pace lets them, whichever way he goes: side on to it,
// push-stepping across the floor over half the time he walks. And the ball
// so far round behind him that neither will do - his body as far as it goes
// and his head as far as that - he turns and goes backward facing it, at up
// to WATCH_BACK_UNDER feet a second: no more than a walk on the offense, a
// backpedal on the defense, the one thing they do differently - and backing
// off his man with his dribble, a step or two of it: he keeps the ball away
// from him and his eyes on him, square to the rim to 4 feet a second and
// turned the way he goes from 8 (SportVU's bounces: see facingOf in
// learned/dribbleMoves.ts).
//
// As the men on a broadcast's film do (SAM 3D Body; one game and few men,
// so a rough guide), their hips forward / side on (54-120 degrees) /
// backward to the way they go: offense 54 / 31 / 15% at 2-4 ft/s, 53 / 47 /
// 0% at 4-7, defense 49 / 18 / 33% and 29 / 32 / 39%. Ours, held as far
// round as they went, had 32 / 59 / 9 and 38 / 59 / 4, defense 28 / 38 / 33
// and 29 / 60 / 12.
const WATCH_DT = 250;
// (And how far on he looks to where he is off to, ms - all of the way he will
// be going by then, if he will be going so much quicker, feet a second.)
const WATCH_AHEAD = 300;
const WATCH_GOES = 3;
// (Setting off: all of it slower than the first of these, none quicker than
// the second.)
const WATCH_GOING = [11, 15] as const;
// (And so much less of him held round to the ball while he pushes off.)
const WATCH_LESS = 0.6;
const WATCH_MOST: [number, number][] = [
	[1, Math.PI],
	[2.5, 90 * DEG],
	[6, 80 * DEG],
	[9, 55 * DEG],
	[12, 35 * DEG],
	[15, 22 * DEG],
	[18, 12 * DEG],
	[24, 0],
];
// (RUNNING, HE GOES THE WAY HE FACES. 227 NBA men off two games' film, their
// hips and chest within 22 / 45 / 67 degrees of the way they went: 30 / 52 /
// 66% of the time at 6 to 9 feet a second, 56 / 75 / 87% at 9 to 12, 81 / 95
// / 96% quicker - the ball anywhere about them. Ours, held round to it as
// far as they went: 10 / 21 / 76, 12 / 60 / 96 and 39 / 99 - a trot side on,
// pattering, a run half turned. So the share of the way to it his body goes
// falls off as he picks up, and what his head can't reach he leaves - from
// the first of WATCH_LEAVE, all of it by the second.)
const WATCH_SHARE: [number, number][] = [
	[1.5, 1],
	[2.5, 0.6],
	[5, 0.6],
	[7.5, 0.42],
	[10.5, 0.24],
	[14, 0.14],
	[24, 0],
];
const WATCH_LEAVE = [4, 8] as const;
const WATCH_BACK_UNDER = { offense: 3.5, defense: 6.5, dribbler: 6 };
// (Going backward already, he keeps on with it as long as it is this much
// nearer in front, and this much quicker - degrees, feet a second: not
// turned back round to the front and round again as it wavers about the
// line.)
const WATCH_BACK_KEEP = [20, 0.75] as const;
// (HIS OWN SHOT UP. Off from where he came down, an NBA shooter backs away
// square to the rim with his eyes on it till it is in or somebody has it,
// and only then turns and goes: backward, any way more than WATCH_SHOT_BACK
// round from it, to as quick as a defender's backpedal and a little over -
// quicker, he has turned and run already. Kept watching this long, ms, after
// it is settled: he sees it before he turns.)
const WATCH_SHOT_BACK = 115 * DEG;
const WATCH_SHOT_UNDER = 7.5;
const WATCH_SHOT_AFTER = 350;
const alongPts = (pts: [number, number][], v: number): number => {
	if (v <= pts[0]![0]) {
		return pts[0]![1];
	}
	for (let i = 1; i < pts.length; i++) {
		const b = pts[i]!;
		if (v <= b[0]) {
			const a = pts[i - 1]!;
			return a[1] + ((b[1] - a[1]) * (v - a[0])) / (b[0] - a[0]);
		}
	}
	return pts.at(-1)![1];
};
// (How fast he goes, read over WATCH_DT either side: ft a second.)
const watchPace = (tl: CourtTimeline, tr: Track, t: number): number => {
	const at = readFrom(tl, t, WATCH_DT) + WATCH_DT;
	if (stillNow === 0) {
		return pacedOver(tr, at, WATCH_DT);
	}
	// (Asked three and four times over of a beat, for one thing and another:
	// kept as where he was is - see whereAt.)
	const still = stillOf(tr);
	const i = Math.round(at / STILL_EVERY) & (STILL_PLACES - 1);
	if (still.paceAt[i] !== at) {
		still.pace[i] = pacedOver(tr, at, WATCH_DT);
		still.paceAt[i] = at;
	}
	return still.pace[i]!;
};
// (And how fast his bounce has him going - see spot in evalPlayer: read
// over this long either side, ms, about half a bounce.)
const SPOT_DT = 260;
// (The ground he covers from `dt` ms before t to as long after it: ft a
// second.)
const pacedOver = (tr: Track, t: number, dt: number): number => {
	whereAt(tr, t - dt);
	const ax = wX;
	const ay = wY;
	whereAt(tr, t + dt);
	return Math.hypot(wX - ax, wY - ay) / ((2 * dt) / 1000);
};
// OFF SOMEWHERE, THE BALL DEAD. All that is for a ball in play. Once it is
// dead - a whistle, a timeout, the game over - there is nothing for him to
// keep in front of him: a man on his way somewhere (to the bench, the line,
// his next hand to shake) turns and walks there, and only his head looks
// about. Not carried off side on, push-stepping bent-kneed the length of
// the floor with his chest to a ball lying on it. (On his way: covering
// TRIP_FT over TRIP_DT either side, none of his watching left by the second
// of them - a step or two over where he stands is stepped as he stands, not
// turned round for.)
const TRIP_DT = 600;
const TRIP_FT = [1.5, 3] as const;
// (How much of his watching a man going somewhere at t still does, 0 to 1.)
const watchLeft = (tl: CourtTimeline, tr: Track, t: number): number => {
	if (hisStoppageAt(tl, tr.pid, t) === undefined) {
		return 1;
	}
	const ft =
		(pacedOver(tr, readFrom(tl, t, TRIP_DT) + TRIP_DT, TRIP_DT) * 2 * TRIP_DT) /
		1000;
	return 1 - smooth01((ft - TRIP_FT[0]) / (TRIP_FT[1] - TRIP_FT[0]));
};
// STROLLING. The ball dead, a man on his way somewhere at no more than a
// walk is on nobody and ready for nothing: he walks as people do, up
// straight - not as a man going as slowly in the middle of a play (see
// moves/stroll.ts). How much of him, 0 to 1: up out of a play's way of going
// over STROLL_IN ms of a stoppage, and back down into it by the time he is
// back in his stance at the end of it - and none of it quicker than a
// brisk walk (STROLL_PACE, feet a second: into a trot over it).
const STROLL_IN = 700;
const STROLL_PACE = [6.6, 8.6] as const;
// (His pace over WATCH_DT either side, feet a second: read from `from`, most
// of all in the middle of it - and none of it a step no man takes, a sub put
// down at the scorers' table off the bench: that leaves it a little at a
// time, the rest of it as it was.)
const STROLL_READS = [1, 3, 5, 5, 3, 1] as const;
const strollPace = (tr: Track, from: number): number => {
	const ms = (2 * WATCH_DT) / STROLL_READS.length;
	whereAt(tr, from);
	let x = wX;
	let y = wY;
	let go = 0;
	let of = 0;
	for (let i = 0; i < STROLL_READS.length; i++) {
		whereAt(tr, from + (i + 1) * ms);
		const v = (Math.hypot(wX - x, wY - y) * 1000) / ms;
		if (v < TIP_JUMP) {
			go += v * STROLL_READS[i]!;
			of += STROLL_READS[i]!;
		}
		x = wX;
		y = wY;
	}
	return of > 0 ? go / of : 0;
};
// (Slowing off a run or going off on one, he straightens up into it, or comes
// down out of it, over STROLL_EASE beats either side: not from one to the
// other as fast as he brakes past STROLL_PACE, his hips thrown up half a foot
// in a frame or two.)
const STROLL_EASE = 7;
// (How much of a stroll his pace leaves him, at beat `b` alone.)
const strollPaced = (
	tl: CourtTimeline,
	tr: Track,
	kept: BeatGrid,
	b: number,
): number => {
	let w = kept.get(b, 1);
	if (Number.isNaN(w)) {
		const v = strollPace(tr, readFrom(tl, b * TURN_STEP, WATCH_DT));
		w = 1 - smooth01((v - STROLL_PACE[0]) / (STROLL_PACE[1] - STROLL_PACE[0]));
		kept.set(b, 1, w);
	}
	return w;
};
const strollWorked = (
	tl: CourtTimeline,
	tr: Track,
	kept: BeatGrid,
	b: number,
): number => {
	const t = b * TURN_STEP;
	const s = hisStoppageAt(tl, tr.pid, t);
	if (!s) {
		return 0;
	}
	const inTo = (t - s[0] - DEAD_LAG) / STROLL_IN;
	const outOf = s[2] === FOR_GOOD ? 1 : (s[1] - s[2] - t) / STROLL_IN;
	const w = smooth01(Math.min(inTo, outOf));
	if (w <= 0) {
		return 0;
	}
	let easy = 0;
	for (let i = 1 - STROLL_EASE; i < STROLL_EASE; i++) {
		easy += (STROLL_EASE - Math.abs(i)) * strollPaced(tl, tr, kept, b + i);
	}
	return (w * easy) / (STROLL_EASE * STROLL_EASE);
};
// (Worked out once a beat and kept - see beatGrid.ts - and read between two:
// his steps as they are planned, how he turns, and each frame three times
// over all ask it. Forgotten with his steps - see forgetSteps.)
const STROLL_KEEP = 2;
const strollKept = new WeakMap<Track, BeatGrid>();
const strollOnBeat = (
	tl: CourtTimeline,
	tr: Track,
	kept: BeatGrid,
	b: number,
): number => {
	let w = kept.get(b);
	if (Number.isNaN(w)) {
		w = strollWorked(tl, tr, kept, b);
		kept.set(b, 0, w);
	}
	return w;
};
const strollAt = (tl: CourtTimeline, tr: Track, t: number): number => {
	if (!hisStoppageAt(tl, tr.pid, t)) {
		return 0;
	}
	let kept = strollKept.get(tr);
	if (!kept) {
		kept = new BeatGrid(2, STROLL_KEEP);
		strollKept.set(tr, kept);
	}
	const b = Math.floor(t / TURN_STEP);
	const u = t / TURN_STEP - b;
	const w = strollOnBeat(tl, tr, kept, b);
	return u > 0 ? w + (strollOnBeat(tl, tr, kept, b + 1) - w) * u : w;
};
const onHisDribble = (tl: CourtTimeline, pid: number, t: number): boolean => {
	const s = tl.ball[ballIndexAt(tl, t)];
	return s?.kind === "hold" && s.pid === pid && s.style !== "hold";
};
// (Whether a shot of his is still up at t, or was a moment ago.)
const ownShotUp = (tl: CourtTimeline, pid: number, t: number): boolean => {
	const i = ballIndexAt(tl, t);
	for (let k = i; k >= 0; k--) {
		const s = tl.ball[k]!;
		if (s.kind === "hold") {
			// (In somebody's hands no longer than it takes him to see it.)
			if (t - s.t0 > WATCH_SHOT_AFTER) {
				return false;
			}
		} else if (s.kind === "fly" && "pid" in s.from) {
			return (
				s.from.pid === pid &&
				!s.dead &&
				!("pid" in s.to) &&
				s.to.z >= 6 &&
				(t < s.t1 + WATCH_SHOT_AFTER || !droppedIn(tl, k))
			);
		}
	}
	return false;
};
// PULLING UP, HE STOPS FIRST, AND COMES ROUND TO THE BALL AFTER. A man at a run
// with the ball behind him or off to a side doesn't spin round to it while he
// brakes: his hips open as far as side on over his last steps and stay there
// till he has stopped, and come the rest of the way after (NBA men on film 60
// degrees off their way as they come down through 6 feet a second, 73 with it
// done 200 ms on, 88 at 600 - ours 76 and 96 and 140, spun right round on the
// brake). So up to STOP_OPEN off the way he came at the pace he has now, each
// man a little more or less of it; past that, less the more he has lost, off
// STOP_WAS (ms) either side of then - all he can hold back by STOP_BY of it,
// ft/s.
const STOP_WAS = 480;
const STOP_OPEN: [number, number][] = [
	[0, 90 * DEG],
	[3, 75 * DEG],
	[6, 60 * DEG],
	[9, 45 * DEG],
];
const STOP_OWN = 10 * DEG;
const STOP_BY = 4;
const watching = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Spot,
	mv: Track["moves"][number] | undefined,
	heading: number,
	fallback: number,
	yawNow: number | undefined,
): number => {
	const to = watchingOn(tl, tr, t, here, mv, heading, fallback, yawNow);
	const from = readFrom(tl, t, WATCH_DT) + WATCH_DT;
	whereAt(tr, from);
	const ax = wX;
	const ay = wY;
	whereAt(tr, from - 2 * STOP_WAS);
	const bx = wX;
	const by = wY;
	const was = Math.hypot(ax - bx, ay - by) / ((2 * STOP_WAS) / 1000);
	if (was >= TIP_JUMP) {
		return to;
	}
	const now = watchPace(tl, tr, t);
	// (How much of him is still in the stop.)
	const w = smooth01((was - now) / STOP_BY);
	if (w <= 0) {
		return to;
	}
	const way = Math.atan2(ay - by, ax - bx);
	const d = wrapAngle(to - way);
	const a = Math.abs(d);
	const open = alongPts(STOP_OPEN, now) + STOP_OWN * bellOf(tr.pid, 146);
	if (a <= open) {
		return to;
	}
	// (What he would face right behind him: round to it the way he is turned
	// already.)
	let side = Math.sign(d);
	if (a > Math.PI * 0.85) {
		sideDecides(way, side);
		if (yawNow !== undefined) {
			side = Math.sign(wrapAngle(yawNow - way)) || side;
		}
	}
	const all = side === Math.sign(d) ? a : TAU - a;
	return way + side * (open + (all - open) * (1 - w));
};
const watchingOn = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Spot,
	mv: Track["moves"][number] | undefined,
	heading: number,
	fallback: number,
	yawNow: number | undefined,
): number => {
	// (Nothing to watch - see OFF SOMEWHERE, THE BALL DEAD.)
	const left = watchLeft(tl, tr, t);
	if (left <= 0) {
		return heading;
	}
	// ABOUT TO GO, HE TURNS TO GO. A man setting off isn't still side on to
	// his way when he is up to a run, his eyes on the ball: his hips open to
	// where he is off to as he loads for it (NBA men on film 71 degrees off it
	// 800 ms before they pass 5 feet a second, 50 with 200 to go, 27 as they
	// pass it - ours 53). So he faces what he would at the pace he will have
	// WATCH_AHEAD on, if that is quicker, and by the way he will be going.
	const now = watchPace(tl, tr, t);
	let v = now;
	let off = 0;
	if (now < WATCH_GOING[1]) {
		const from = readFrom(tl, t, WATCH_DT) + WATCH_DT;
		whereAt(tr, from);
		const ax = wX;
		const ay = wY;
		whereAt(tr, from + 2 * WATCH_AHEAD);
		const soon = Math.hypot(wX - ax, wY - ay) / ((2 * WATCH_AHEAD) / 1000);
		if (soon > now && soon < TIP_JUMP) {
			// (Less and less of it as he is up to a run already.)
			const w =
				1 -
				smooth01((now - WATCH_GOING[0]) / (WATCH_GOING[1] - WATCH_GOING[0]));
			v = now + (soon - now) * w;
			off = smooth01((soon - now) / WATCH_GOES) * w;
			heading += wrapAngle(Math.atan2(wY - ay, wX - ax) - heading) * off;
		}
	}
	const most = alongPts(WATCH_MOST, v) * left * (1 - WATCH_LESS * off);
	const d = wrapAngle(watchYaw(tl, tr, t, here, mv, fallback) - heading) * left;
	const a = Math.abs(d);
	const shot = ownShotUp(tl, tr.pid, t);
	const back = shot ? WATCH_SHOT_BACK : most + LOOK_MOST * DEG;
	const under = shot
		? WATCH_SHOT_UNDER
		: WATCH_BACK_UNDER[
				sideAt(tl, tr, t) !== tr.team
					? "defense"
					: onHisDribble(tl, tr.pid, t)
						? "dribbler"
						: "offense"
			];
	if (a > back && v < under) {
		return heading + d;
	}
	// (Near enough either line, the way he is turned decides it: only there
	// is it asked - see targetOnBeat.)
	if (a > back - WATCH_BACK_KEEP[0] * DEG && v < under + WATCH_BACK_KEEP[1]) {
		sideDecides(heading, Math.sign(d));
		if (
			yawNow !== undefined &&
			Math.abs(wrapAngle(yawNow - heading)) > Math.PI / 2
		) {
			return heading + d;
		}
	}
	const share = alongPts(WATCH_SHARE, v) * a * (1 - WATCH_LESS * off);
	const want =
		share +
		Math.max(0, a - LOOK_MOST * DEG - share) *
			(1 - smooth01((v - WATCH_LEAVE[0]) / (WATCH_LEAVE[1] - WATCH_LEAVE[0])));
	if (want <= most) {
		return heading + Math.sign(d) * want;
	}
	// (What he would face right round behind him: round to the side he is
	// turned to already, not whichever a hair's difference points.)
	const behind = a > Math.PI * 0.85;
	if (behind) {
		sideDecides(heading, Math.sign(d));
	}
	const side =
		yawNow !== undefined && behind
			? Math.sign(wrapAngle(yawNow - heading)) || Math.sign(d)
			: Math.sign(d);
	return heading + side * most;
};

// A pass to him he shoots straight off (see plannedYaw): from this long
// before it is thrown (ms) he turns his feet to the rim - by the time it is
// thrown, this far round from facing the passer (radians) - and shoots no
// later than this after it is in his hands (ms).
const SET_LEAD = 900;
const SET_TURN = (75 * Math.PI) / 180;
const SET_SHOOT = 1200;
// (Just caught it, in his catch: still the pass he caught.)
const SET_CAUGHT = 600;
// (And held till he shoots it, never bounced: no longer than this, ms.)
const SET_HELD = 2400;
const catchToShoot = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	// (How long after he has it he is still shooting it off that pass, held.)
	most = 0,
):
	| { from: Pt; w: number; dip?: number; caught: number; held: boolean }
	| undefined => {
	const list = tl.ball;
	const k0 = ballIndexAt(tl, t);
	let k = k0;
	const cur = list[k0];
	if (cur?.kind === "hold" && cur.pid === tr.pid) {
		while (k > 0 && list[k]!.kind === "hold") {
			const h = list[k]!;
			if (h.kind !== "hold" || h.pid !== tr.pid) {
				break;
			}
			k -= 1;
		}
	} else {
		while (k < list.length && k < k0 + 3 && list[k]!.kind !== "fly") {
			k += 1;
		}
	}
	// (A bounce pass is two flights - to the floor, and up off it to him:
	// the one up to him, thrown as the one down to the floor was.)
	let pass = list[k];
	let thrown = pass;
	if (pass?.kind === "fly" && !("pid" in pass.to)) {
		const up = list[k + 1];
		if (
			up?.kind === "fly" &&
			!("pid" in up.from) &&
			"pid" in up.to &&
			Math.abs(up.t0 - pass.t1) < 1
		) {
			k += 1;
			pass = up;
		}
	} else if (pass?.kind === "fly" && !("pid" in pass.from) && k > 0) {
		const down = list[k - 1];
		if (
			down?.kind === "fly" &&
			"pid" in down.from &&
			!("pid" in down.to) &&
			Math.abs(pass.t0 - down.t1) < 1
		) {
			thrown = down;
		}
	}
	if (
		!pass ||
		pass.kind !== "fly" ||
		!thrown ||
		thrown.kind !== "fly" ||
		!("pid" in pass.to) ||
		pass.to.pid !== tr.pid ||
		!("pid" in thrown.from) ||
		thrown.from.pid === tr.pid ||
		thrown.t0 - t > SET_LEAD ||
		t - pass.t1 > Math.max(most, SET_CAUGHT)
	) {
		return undefined;
	}
	let held = true;
	let j = k + 1;
	while (j < list.length) {
		const h = list[j]!;
		if (h.kind !== "hold" || h.pid !== tr.pid) {
			break;
		}
		held &&= h.style === "hold";
		j += 1;
	}
	if (!held && t - pass.t1 > SET_CAUGHT) {
		return undefined;
	}
	const shot = list[j];
	if (
		!shot ||
		shot.kind !== "fly" ||
		!("pid" in shot.from) ||
		shot.from.pid !== tr.pid ||
		"pid" in shot.to ||
		shot.t0 - pass.t1 > (held ? Math.max(most, SET_SHOOT) : SET_SHOOT)
	) {
		return undefined;
	}
	const passer = tl.tracks.get(thrown.from.pid);
	if (!passer) {
		return undefined;
	}
	const u = Math.min(1, Math.max(0, 1 - (thrown.t0 - t) / SET_LEAD));
	// (A jumper off both feet: when he starts down into it - see SQUARED UP
	// BEFORE HE GOES DOWN.)
	let dip: number | undefined;
	for (let i = lastT0(tr.acts, shot.t0); i >= 0; i--) {
		const a = tr.acts[i]!;
		if (a.t0 < pass.t1 - SET_CAUGHT) {
			break;
		}
		if (a.t1 > shot.t0 && !a.flash && !a.quiet && a.jump && UP_BOTH(a.anim)) {
			dip = a.t0;
			break;
		}
	}
	return {
		from: spotAt(passer, thrown.t0, false),
		w: u * u * (3 - 2 * u),
		caught: pass.t1,
		held,
		...(dip === undefined ? {} : { dip }),
	};
};

// Turning takes a moment: he turns toward wherever he means to face no
// faster than a player can pivot. Worked out step by step on a steady beat,
// from a moment well enough back that he had settled - the same moment for
// every frame near this one, so the next frame turns him the way this one
// did - and eased between beats. No state that depends on which frames were
// drawn before, so any frame can be asked for and every viewing agrees.
const TURN_STEP = 40;
// Dribbling into a pull-up (see plannedYaw): how long before he goes up he
// starts opening up to the rim (ms), and how far round from the way he goes
// he gets while still dribbling.
// Dribbling it back away from where he attacks, by more than this share of
// the way he goes (the cosine): backing it out, still squared up to the rim
// (see plannedYaw) - less, he goes the way he dribbles.
const BACK_OUT = 0.7;
// Driving it, how far round toward the rim his shoulders turn off the way
// he goes (radians) - and, the rim further round than this behind him, he
// is taking it back out: squared up to it (see plannedYaw).
const DRIVE_OPEN = (30 * Math.PI) / 180;
const DRIVE_BACK = (100 * Math.PI) / 180;
const PULLUP_OPEN_MS = 700;
const PULLUP_OPEN_MOST = (75 * Math.PI) / 180;
const PULLUP_SHOTS = new Set<AnimName>([
	"shoot",
	"setShot",
	"setShotDeep",
	"shootQuick",
	"shootQuickKick",
	"shootQuickSplit",
	"fade",
	"fadeOne",
]);
// Carried by an offset (see yawTarget): how fast (feet a second), read over
// this long either side (ms).
const OFFSET_GO_FTPS = 7;
// ...or, carried back against his own run, this fast (a jog).
const OFFSET_BACK_FTPS = 4;
const OFFSET_DT = 60;
// How far round from how he would face that has to be (radians), and how
// near to facing it he is when he has turned to it.
const CARRIED_TURN = (100 * Math.PI) / 180;
const CARRIED_FACING = Math.PI / 3;
// (Radians a ms.)
export const TURN_RATE = (Math.PI * 3) / 1000;
const TURN_MAX = TURN_RATE * TURN_STEP;
const TURN_SETTLE = 1000;
const TURN_ANCHOR = 2000;
const TAU = Math.PI * 2;
// A step of turning, and which way he is turning (0 once he faces where he
// means to).
// (Written to stepYaw and stepSense, not handed back: a beat at a time
// through every man's turning as a part is staged - see yawFrom - each a
// thing made.)
let stepYaw = 0;
let stepSense = 0;
const turnStep = (
	yaw: number,
	sense: number,
	target: number,
	max = TURN_MAX,
): void => {
	let d = wrapAngle(target - yaw);
	// Turning right round, he keeps on the way he was already turning; from
	// a standstill, he comes round facing the camera - not whichever way a
	// hair's difference happens to point.
	if (Math.abs(d) > Math.PI * 0.8) {
		const other = d - Math.sign(d) * TAU;
		if (
			sense !== 0
				? Math.sign(other) === sense
				: Math.sin(yaw + other / 2) > Math.sin(yaw + d / 2)
		) {
			d = other;
		}
	}
	const step = Math.max(-max, Math.min(max, d));
	stepYaw = yaw + step;
	stepSense = Math.abs(d) <= max ? 0 : Math.sign(step);
};
// HOW QUICKLY HE TURNS, BY THE BEAT. Most of what decides how quickly he
// comes round at a beat is not the way he is turned already - whether he
// is going fast enough there to open up off his run (openedUp), going his
// way at a pace he could spin round onto (rushed), calm, sliding, turning a
// step at a time - and each beat is worked through from one moment he is
// turned from and again from the next (see yawSince). So each of those is
// found once a beat and kept, as bits (see beatGrid.ts): a beat's first
// number for openedUp's and rushed's, its second for the rest.
const turnBits = new WeakMap<Track, BeatGrid>();
const OPEN_KNOWN = 1;
const OPEN_NONE = 2;
const RUSH_KNOWN = 4;
const RUSH_CAN = 8;
const CALM_BIT = 1;
const SLIDE_BIT = 4;
const BODY_BIT = 16;
// (What is kept at beat k, slot i: 0 for nothing yet.)
const turnBitsAt = (bits: BeatGrid, k: number, i: number): number => {
	const v = bits.get(k / TURN_STEP, i);
	return Number.isNaN(v) ? 0 : v;
};
// (Whether `is` holds at beat k: kept under `bit` - known - and the bit
// above it - so.)
// (Which it is said by the bit: calm, sliding or bodied - asked only if
// not kept.)
const turnBitOn = (
	bits: BeatGrid,
	k: number,
	bit: number,
	tl: CourtTimeline,
	tr: Track,
): boolean => {
	const f = turnBitsAt(bits, k, 1);
	if ((f & bit) !== 0) {
		return (f & (bit << 1)) !== 0;
	}
	const yes =
		bit === CALM_BIT
			? calm(tl, tr, k)
			: bit === SLIDE_BIT
				? sliding(tr, k)
				: bodied(tl, tr, k);
	bits.set(k / TURN_STEP, 1, f | bit | (yes ? bit << 1 : 0));
	return yes;
};
// Going at a pace one way while still facing well round from it - turned
// back on himself - he plants and comes round onto it, quicker than a man
// turns where he stands: not run on with his legs going the wrong way. (NBA men
// off film, 9 feet a second and more, 110 degrees or more round: at a peak of
// 140 to 220 a second, over a second and more. At more than a pivot's rate ours
// were spun round in a third of one, at up to 670.)
const RUSH_TURN = 0.6;
const RUSH_FTPS = 5;
const rushed = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	yaw: number,
	target: number,
	bits: BeatGrid,
): boolean => {
	if (Math.abs(wrapAngle(target - yaw)) < Math.PI / 2) {
		return false;
	}
	// (Not going his way at a pace there: as found before.)
	const f = turnBitsAt(bits, k, 0);
	if ((f & RUSH_KNOWN) !== 0 && (f & RUSH_CAN) === 0) {
		return false;
	}
	const b = spotAt(tr, k);
	if (!b.moving || b.hx * b.hx + b.hy * b.hy < 1e-6) {
		bits.set(k / TURN_STEP, 0, f | RUSH_KNOWN);
		return false;
	}
	// (Only round onto the way he is going.)
	if (Math.abs(wrapAngle(target - Math.atan2(b.hy, b.hx))) > 0.5) {
		return false;
	}
	if ((f & RUSH_KNOWN) !== 0) {
		return true;
	}
	const from = readFrom(tl, k, TURN_STEP);
	const a = spotAt(tr, from, false);
	const c = from === k - TURN_STEP ? b : spotAt(tr, from + TURN_STEP, false);
	const fast =
		Math.hypot(c.x - a.x, c.y - a.y) / (TURN_STEP / 1000) >= RUSH_FTPS;
	bits.set(k / TURN_STEP, 0, f | RUSH_KNOWN | (fast ? RUSH_CAN : 0));
	return fast;
};
// Stood off the ball with nothing coming to him, a man on the offense
// follows it round at an easier pace - his eyes do the quick part - not
// whipped round on the spot every time it moves. (Nor any man whipped
// round: on film a turn of 45 degrees or more takes most of a second, at
// a peak of about 150 a second, and is rarely undone a moment later.)
const CALM_TURN = 0.4;
const calm = (tl: CourtTimeline, tr: Track, k: number): boolean => {
	if (sideAt(tl, tr, k) !== tr.team) {
		return false;
	}
	whereAt(tr, k);
	if (wRun !== undefined) {
		return false;
	}
	if (actAt(tr, k)) {
		return false;
	}
	const seg = ballSegAt(tl, k);
	if (seg?.kind === "hold" && seg.pid === tr.pid) {
		return false;
	}
	return !passComing(tl, tr.pid, k);
};
// The ball dead and nobody hurrying (see strollAt), he comes round as a man
// out for a walk does: over a couple of steps, at under 200 degrees a second
// - whatever he has just done. Only for a man he is up to, a hand he is about
// to shake (STROLL_MEETS ms) or is shaking, is he round to it on a pivot's
// rate, the hands to meet. (On that out of it too, he shook one and was
// whipped half round to the next in a third of a second, his feet hopping
// after him.)
const STROLL_TURN = 0.36;
const STROLL_MEETS = 400;
const STROLLS_KNOWN = 16;
const STROLLS = 32;
const strollsRound = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	bits: BeatGrid,
): boolean => {
	const f = turnBitsAt(bits, k, 0);
	if ((f & STROLLS_KNOWN) !== 0) {
		return (f & STROLLS) !== 0;
	}
	const next = tr.acts[lastT0(tr.acts, k + STROLL_MEETS)];
	const meets = next !== undefined && next.t1 > k && !next.flash && !next.quiet;
	const yes = !meets && strollAt(tl, tr, k) > 0.5;
	bits.set(k / TURN_STEP, 0, f | STROLLS_KNOWN | (yes ? STROLLS : 0));
	return yes;
};
// The new possession sim's men turn as a body does - stepping round with
// it, a foot at a time (see possession/footsteps.ts) - no quicker than
// BODY_TURN of a pivot's rate: not whipped half round in a third of a
// second on feet left pointing the old way. Unless rushed round onto where
// he is going, with the ball in his hands or coming to him, or in a move of
// his own or about to be (a catch, a shot) - each timed on a pivot's rate.
// (NBA men off film turned over 200 degrees a second 3.3 times a minute, over
// 250 1.3 times: ours, at half a pivot's rate, 4.7 and 1.7; at this 3.2 and .9.)
const BODY_TURN = 0.42;
const BODY_TURN_NEAR = 600;
// TURNED IN TIME FOR WHAT. What a man has to be round to by a moment is what
// his hands meet there: the ball, or another man's hand. Those are timed on a
// pivot's rate, from BODY_TURN_NEAR before to the end of them. Nothing else he
// does is - set in a screen, his man boxed out, round a screen, up at a shot, he
// comes round to it as a body does - and none of them, once it is over, has him
// in a hurry for what he faces next. (Any move of his at all, from 600 ms
// before it to 600 ms after, he turned on a pivot's rate: his screen done with,
// his pass gone, he was whipped right round at 540 degrees a second to watch
// the ball. Three men in four turned over 300 a second were just out of
// something, or in something like that. NBA men off film turn that quickly a
// third of a time a minute; ours did 1.5 times.)
const TURNS_BY = new Set<AnimName>([
	...PASSES,
	"catch",
	"catchHigh",
	"catchLow",
	"catchSide",
	"snatch",
	"pickup",
	"poke",
	"reach",
	"rebound",
	"board",
	"boardOne",
	"boardHigh",
	"tip",
	"tipShot",
	"block",
	"blockSwat",
	"blockTwo",
	"chaseDown",
	"lowFive",
	"highFive",
	"dap",
	"dapHug",
	"dapPat",
]);
const bodied = (tl: CourtTimeline, tr: Track, k: number): boolean => {
	if (!tl.gaits?.has(tr.pid)) {
		return false;
	}
	const seg = ballSegAt(tl, k);
	if (seg?.kind === "hold" && seg.pid === tr.pid) {
		return false;
	}
	return !committedAt(tl, tr, k);
};
// (A move of his own about - a catch, a pass, a shot - or a pass on its
// way to him: he turns to it as it is.)
const committedAt = (tl: CourtTimeline, tr: Track, k: number): boolean => {
	for (let i = lastT0(tr.acts, k + BODY_TURN_NEAR); i >= 0; i--) {
		const a = tr.acts[i]!;
		if (a.t1 > k && !a.flash && !a.quiet && TURNS_BY.has(a.anim)) {
			return true;
		}
		if (a.t0 < k - 4 * BODY_TURN_NEAR) {
			break;
		}
	}
	return passComing(tl, tr.pid, k);
};
// HE TURNS WHEN THERE IS SOMETHING TO TURN FOR. A man waiting off the ball
// keeps the feet he is stood on: what he watches moves about in front of him
// and his eyes and his head go with it (see lookToward). Only once it is
// STAY_ROUND off the way he faces (radians) does he come round to it - and then
// all the way. Shuffled after it instead, a few degrees at a time, he was
// always turning a little, and his feet never still under him. (NBA men stood
// or easing about off film come round a third less than ours did.) None of it
// going anywhere, from STAY_PACE feet a second.
const STAY_ROUND = (26 * Math.PI) / 180;
const STAY_PACE = 2.2;
const STAY_KNOWN = 1;
const STAY_CAN = 2;
const staysPut = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	yaw: number,
	want: number,
	bits: BeatGrid,
): boolean => {
	if (Math.abs(wrapAngle(want - yaw)) >= STAY_ROUND) {
		return false;
	}
	const f = turnBitsAt(bits, k, 2);
	if ((f & STAY_KNOWN) !== 0) {
		return (f & STAY_CAN) !== 0;
	}
	const can =
		turnBitOn(bits, k, BODY_BIT, tl, tr) && watchPace(tl, tr, k) < STAY_PACE;
	bits.set(k / TURN_STEP, 2, STAY_KNOWN | (can ? STAY_CAN : 0));
	return can;
};
// Worked-out beats, kept per player: by the beat, and which settling
// moment it was worked out from - the way he faces and which way he is
// turning (see beatGrid.ts). A beat is worked out from a moment no more
// than TURN_ANCHOR * 2.5 before it (see yawSince), so the moments go round
// three to a slot: two that share one are too far apart ever to work out
// the same beat. (Two that shared one, a beat worked out from the one was
// carried on from by the other - as if from its own - and how he turned
// came to hang on which was asked first, and what was kept in between.)
// One worked out from a part's taking over, off the steady beat of them,
// is kept by that moment: seldom any.
const TURN_SLOTS = 3;
type TurnsKept = {
	yaw: BeatGrid;
	sense: BeatGrid;
	off?: Map<number, { yaw: BeatGrid; sense: BeatGrid }>;
};
const beatYaws = new WeakMap<Track, TurnsKept>();
// (Stretches of beats kept, played on the page: a minute or so.)
const BEATS_KEPT = 6;
// (Forgotten when where they are is changed after the fact - see
// keepBodiesSolid in solid.ts, and the floor's plays, floor/inGame.ts - his
// planned steps and how he leans with the rest: steps planned along where
// he went before, and kept, leave his feet behind on the floor as he goes
// on, his legs stretched out after them.)
// (His steps and what they were worked out from: of use only while his own
// are - see startsIn. Which way he is turned is asked of him by others too.)
// (And what is kept of all of them together - see onBallKept, stoodSteps:
// kept since this many were forgotten.)
let forgotten = 0;
const forgetSteps = (tr: Track) => {
	forgotten += 1;
	openSteps.delete(tr);
	strollKept.delete(tr);
	poiseKept.delete(tr);
	easedYaws.delete(tr);
	sideKept.delete(tr);
	endSteps.delete(tr);
	steppings.delete(tr);
	footfalls.delete(tr);
	footsAt.delete(tr);
	pushLeads.delete(tr);
	doings.delete(tr);
	footPlans.delete(tr);
	wayReads.delete(tr);
	beatTargets.delete(tr);
	wayHeld.delete(tr);
	tips.delete(tr);
	roomSteps.delete(tr);
	roomCurves.delete(tr);
	bareSteps.delete(tr);
	stepStates.delete(tr);
	fars.delete(tr);
	tuckSteps.delete(tr);
	tuckCurves.delete(tr);
};
// What is kept of all of a game's men together, by the step - none of it from
// before any of theirs was forgotten.
type Together<V> = Map<number, V> & { since?: number };
const together = <V>(
	all: WeakMap<CourtTimeline, Together<V>>,
	tl: CourtTimeline,
): Together<V> => {
	let kept = all.get(tl);
	if (!kept) {
		kept = new Map();
		all.set(tl, kept);
	}
	if (kept.since !== forgotten) {
		kept.clear();
		kept.since = forgotten;
	}
	return kept;
};
// (All that is kept of each man's runs: see director.ts's KEPT OF HIS RUNS.)
export const forgetRuns = (tracks: Iterable<Track>) => {
	for (const tr of tracks) {
		for (const mv of tr.moves) {
			for (const memo of moveMemos) {
				memo.forget(mv);
			}
		}
	}
};
export const forgetTurns = (tracks: Iterable<Track>) => {
	for (const tr of tracks) {
		beatYaws.delete(tr);
		turnBits.delete(tr);
		glances.delete(tr);
		turnGaps.delete(tr);
		forgetSteps(tr);
	}
};
// (Worked out from two moments back over the first TURN_BLEND after the
// later one takes over, eased from the earlier's to its own: where the two
// disagree - a man turned well round, the long way one time and the short
// the other - not snapped from one to the other in a frame, whipped round a
// hundred degrees and more between two frames. Each is worked out turn by
// turn, never wrapped round, so how far apart they are goes on smoothly
// from the moment the later takes over - eased across that, whole turns
// apart left out, not the nearer way round each moment: two half a turn
// apart, that flips side from one moment to the next.)
const TURN_BLEND = 1000;
// (Agreed, to hand over: radians.)
const TURN_AGREE = 0.5;
// Where the part of the game `g` is in took over (see parts.ts), if it did
// (and before `below`): on the beat, the first at or after it. (None:
// -Infinity.) Nobody's turning is worked out from before then: what came
// before it in the game so far is not what the part has of it, staged on
// its own - a clip of it, on any device - and so a moment on from the part
// taking over he turns the same, however it is played.
const turnBeat = (t: number) => Math.ceil(t / TURN_STEP) * TURN_STEP;
// (None: not a list made each time asked.)
const NO_TIMES: readonly number[] = [];
const tookOver = (tl: CourtTimeline, g: number, below = Infinity): number => {
	const s = tl as Staged;
	let at = -Infinity;
	if (s.from !== undefined && s.from <= g && turnBeat(s.from) < below) {
		at = turnBeat(s.from);
	}
	if (s.fresh !== undefined && s.fresh <= g && turnBeat(s.fresh) < below) {
		at = Math.max(at, turnBeat(s.fresh));
	}
	for (const x of s.took ?? NO_TIMES) {
		if (x <= g && turnBeat(x) < below) {
			at = Math.max(at, turnBeat(x));
		}
	}
	return at;
};
// Taken over there by a part put on the end of the game so far - not the
// start of a part staged on its own, nothing before it (see tookOver).
const seamAt = (tl: CourtTimeline, at: number): boolean => {
	for (const x of (tl as Staged).took ?? NO_TIMES) {
		if (turnBeat(x) === at) {
			return true;
		}
	}
	return false;
};
// (How many beats on from `beat` he can look before the next cut's.)
const beatsToCut = (tl: CourtTimeline, t: number, beat: number): number => {
	let last = Infinity;
	for (const x of tl.cuts) {
		if (x > t) {
			last = Math.min(last, Math.max(0, (turnBeat(x) - beat) / TURN_STEP - 2));
		}
	}
	return last;
};
// Where the part `t` is in took over, if there is nothing before it - not
// put on the end of the game so far, where he turns on smoothly into it
// (see yawOnBeat).
const freshAt = (tl: CourtTimeline, t: number): number => {
	const took = tookOver(tl, t);
	return seamAt(tl, took) ? -Infinity : took;
};
// Where to read how fast he goes from, `back` ms before `t` (and as far on
// past it): not from before where his part took over (see tookOver) - the
// stretch moved on past it.
const readFrom = (tl: CourtTimeline, t: number, back: number): number =>
	Math.max(t - back, tookOver(tl, t));
const yawOnBeat = (tl: CourtTimeline, tr: Track, g: number): number => {
	const took = tookOver(tl, g);
	const now = yawSince(tl, tr, g, took);
	const u = (g - took) / TURN_BLEND;
	if (u >= 1 || !seamAt(tl, took)) {
		return now;
	}
	// (On the end of the game so far: eased over from the way it had him
	// turning, over TURN_BLEND - not snapped round as the part takes over.)
	const before = tookOver(tl, took, took);
	const gap = gapSince(tl, tr, g, took, before);
	return now - gap * (1 - smooth01(u));
};
// HOW FAR APART the two have him, at `g`: followed beat by beat from the part
// taking over at `took` - the nearer way round there, and on from it as each
// turns. (Each starts its count of whole turns again every TURN_ANCHOR, never
// both at the same beat: taken as they stand, the one a turn on from the other
// from one beat to the next, he was eased across all of that - spun right
// round, and back, in half a second.)
const turnGaps = new WeakMap<
	Track,
	{ tl: CourtTimeline; took: number; at: number; gap: number }
>();
const gapSince = (
	tl: CourtTimeline,
	tr: Track,
	g: number,
	took: number,
	before: number,
): number => {
	const apart = (at: number) =>
		yawSince(tl, tr, at, took) - yawSince(tl, tr, at, before);
	let kept = turnGaps.get(tr);
	if (!kept || kept.tl !== tl || kept.took !== took || kept.at > g) {
		kept = { tl, took, at: took, gap: wrapAngle(apart(took)) };
		turnGaps.set(tr, kept);
	}
	while (kept.at + TURN_STEP <= g) {
		kept.at += TURN_STEP;
		kept.gap += wrapAngle(apart(kept.at) - kept.gap);
	}
	// (Asked for between two beats: on from the one before it.)
	return kept.at < g ? kept.gap + wrapAngle(apart(g) - kept.gap) : kept.gap;
};
// (Worked out from no further back than `took`.)
const yawSince = (
	tl: CourtTimeline,
	tr: Track,
	g: number,
	took: number,
): number => {
	const from = Math.max(
		took,
		Math.floor((g - TURN_SETTLE) / TURN_ANCHOR) * TURN_ANCHOR,
	);
	const now = yawFrom(tl, tr, g, from);
	const before = Math.max(took, from - TURN_ANCHOR);
	const g0 = from + TURN_SETTLE;
	if (g < g0 || before >= from) {
		return now;
	}
	// Handed over the first beat the two agree, whole turns apart left
	// out: two that went round opposite ways, then came to the same, are a
	// whole turn apart - eased across that from the moment the later took
	// over, he spun a whole turn more, as it went. (At the latest so that
	// it is all handed over by the time the next takes over.)
	let at = g0;
	let gap = yawFrom(tl, tr, at, from) - yawFrom(tl, tr, at, before);
	while (
		at < g &&
		at < g0 + TURN_ANCHOR - TURN_BLEND &&
		Math.abs(wrapAngle(gap)) > TURN_AGREE
	) {
		at += TURN_STEP;
		gap = yawFrom(tl, tr, at, from) - yawFrom(tl, tr, at, before);
	}
	const u = (g - at) / TURN_BLEND;
	if (u >= 1) {
		return now;
	}
	const was = yawFrom(tl, tr, g, before);
	if (
		u <= 0 &&
		at < g0 + TURN_ANCHOR - TURN_BLEND &&
		Math.abs(wrapAngle(gap)) > TURN_AGREE
	) {
		return was;
	}
	const laps = TAU * Math.round(gap / TAU);
	return was + (now - was - laps) * smooth01(u);
};
const yawFrom = (
	tl: CourtTimeline,
	tr: Track,
	g: number,
	from: number,
): number => {
	let kept = beatYaws.get(tr);
	if (!kept) {
		kept = {
			yaw: new BeatGrid(TURN_SLOTS, BEATS_KEPT),
			sense: new BeatGrid(TURN_SLOTS, BEATS_KEPT, true),
		};
		beatYaws.set(tr, kept);
	}
	// (Which slot the moment it is worked out from goes in: or a part's
	// taking over, off the steady beat of them, its own.)
	let yaws = kept.yaw;
	let senses = kept.sense;
	let at = 0;
	if (from % TURN_ANCHOR === 0) {
		const n = Math.round(from / TURN_ANCHOR) % TURN_SLOTS;
		at = n < 0 ? n + TURN_SLOTS : n;
	} else {
		let own = (kept.off ??= new Map()).get(from);
		if (!own) {
			own = {
				yaw: new BeatGrid(1, BEATS_KEPT),
				sense: new BeatGrid(1, BEATS_KEPT, true),
			};
			kept.off.set(from, own);
		}
		yaws = own.yaw;
		senses = own.sense;
	}
	let k = g;
	while (k > from && Number.isNaN(yaws.get(k / TURN_STEP, at))) {
		k -= TURN_STEP;
	}
	let yaw: number;
	let sense: number;
	if (k > from) {
		yaw = yaws.get(k / TURN_STEP, at);
		sense = senses.get(k / TURN_STEP, at);
	} else {
		yaw = targetOnBeat(tl, tr, from);
		sense = 0;
	}
	const own = tl.gaits?.has(tr.pid) === true;
	k = Math.max(k, from) + TURN_STEP;
	if (k > g) {
		return yaw;
	}
	// (Where every man is, kept through the beats: worked out for one,
	// asked again by the next - see inOneFrame.)
	let bits = turnBits.get(tr);
	if (!bits) {
		bits = new BeatGrid(3, BEATS_KEPT, true);
		turnBits.set(tr, bits);
	}
	// (In the frame being worked out, if there is one - or one of its own:
	// nothing made for it.)
	const fresh = frameFrom < 0;
	const mark = frameTables.length;
	if (fresh) {
		frameFrom = mark;
	}
	try {
		for (; k <= g; k += TURN_STEP) {
			const want = own
				? heldTarget(tl, tr, k, yaw)
				: targetOnBeat(tl, tr, k, yaw);
			const target = openedUp(
				tl,
				tr,
				k,
				yaw,
				own && sense === 0 && staysPut(tl, tr, k, yaw, want, bits) ? yaw : want,
				bits,
			);
			turnStep(
				yaw,
				sense,
				target,
				strollsRound(tl, tr, k, bits)
					? TURN_MAX * STROLL_TURN
					: (target !== want && target !== yaw) ||
						  rushed(tl, tr, k, yaw, target, bits)
						? TURN_MAX * RUSH_TURN
						: turnBitOn(bits, k, CALM_BIT, tl, tr)
							? TURN_MAX * CALM_TURN
							: turnBitOn(bits, k, BODY_BIT, tl, tr)
								? TURN_MAX * BODY_TURN
								: turnBitOn(bits, k, SLIDE_BIT, tl, tr)
									? TURN_MAX * SLIDE_TURN
									: TURN_MAX,
			);
			yaw = stepYaw;
			sense = stepSense;
			yaws.set(k / TURN_STEP, at, yaw);
			senses.set(k / TURN_STEP, at, sense);
		}
		return yaw;
	} finally {
		if (fresh) {
			frameFrom = -1;
			framesTablesEnd(mark);
		}
	}
};
// A LOOK IS NOT A TURN (the new possession sim's men). What he would face,
// with no move of his own about, swings about - the
// ball moved on and back, a step that goes against his run for a moment,
// the ball his and his dribble wandering off the way he means to go - and
// his body does not go after every swing: his head and shoulders do
// (see lookToward), his hips turn only to what he will go on facing. So
// it is read over HOLD_LOOK either side, every HOLD_EVERY, and his body
// turns to the middle of those (the median, each read as far round from
// now's): a swing over and back in under about HOLD_LOOK leaves it where
// it was, a turn that lasts turns it from its start - no later. (Not in a
// move of his own or with a pass on its way to him - then he turns to it as
// it is. A move of his own about to start, or just done with, is only what
// he would face over that part of the look either side: walked up to slap
// a man's hand, he is not swung off it onto the ball as he slows and
// straight back as his hand goes out, nor a moment's swing as he walks off
// out of one taken for a turn. On film men turn their hips 45 degrees or
// more some 14 times a minute and hardly ever there and back inside a
// second: read over 400 ms either side, they turned 18 times a minute,
// nearly 5 of them back the way they came.)
const HOLD_LOOK = 800;
const HOLD_EVERY = 2 * TURN_STEP;
// (Agreed with now's this nearly - radians - it is now's, as it was.)
const HOLD_SAME = Math.PI / 6;
// COMING UP TO IT, HE TURNS TO IT. What he is about to do that his hands meet
// nothing in - set a screen, box his man out, get round a screen - he knows of,
// and is on his way round to it this long before it starts (ms): square as he
// gets there, not swung round on it once he is in it.
const TURNS_AHEAD = 320;
// (Stretches of beats kept, played on the page - see beatGrid.ts.)
const HOLD_KEEP = 2 * PLAYS_KEPT;
// WHAT HE WOULD FACE, BY THE BEAT. Asked of each beat over and over: for
// the look either side of the beats about it (heldTarget), and again as
// each moment he is turned from works through it (yawFrom - two of them
// over a hand-over). The way he is turned already only decides it for
// something right round behind him (see openTo, watching) - so it is
// worked out once a beat, with whether that was so, and only then worked
// out again for the way he is turned. (Kept as his turning is: see
// beatGrid.ts. Each beat: what he would face, and - a byte - 1 if the way
// he is turned decides it; the two kept and let go of together.)
// (And the last few it does decide, which way and side - see turnedOff: each
// asked again as he is turned from one moment and the next, a second or two
// apart, mostly turned to that side already.)
const SIDES_KEPT = 128;
const beatTargets = new WeakMap<
	Track,
	{
		yaw: BeatGrid;
		decides: BeatGrid;
		held: BeatGrid;
		// (Three to a beat, in the slot its number falls in: which beat, the
		// way, the side.)
		sides: Float64Array;
	}
>();
const targetOnBeat = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	yawNow?: number,
): number => {
	// (Kept for the beat - and not decided by the way he is turned, if that
	// is asked: as it is, nothing else to it.)
	if (k % TURN_STEP === 0) {
		const kept = beatTargets.get(tr);
		if (kept) {
			const b = k / TURN_STEP;
			const y = kept.yaw.get(b);
			if (
				!Number.isNaN(y) &&
				(yawNow === undefined || kept.decides.get(b) !== 1)
			) {
				return y;
			}
		}
	}
	return targetWorked(tl, tr, k, yawNow);
};
const targetWorked = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	yawNow?: number,
): number => {
	const was = turnedDecides;
	const wasOff = turnedOff;
	const wasSide = turnedSide;
	try {
		if (k % TURN_STEP !== 0) {
			return yawTarget(tl, tr, k, yawNow);
		}
		let kept = beatTargets.get(tr);
		if (!kept) {
			kept = {
				yaw: new BeatGrid(1, HOLD_KEEP),
				decides: new BeatGrid(1, HOLD_KEEP, true),
				held: new BeatGrid(1, HOLD_KEEP),
				sides: new Float64Array(3 * SIDES_KEPT).fill(Number.NaN),
			};
			beatTargets.set(tr, kept);
		}
		const b = k / TURN_STEP;
		const slot = 3 * (b & (SIDES_KEPT - 1));
		let y = kept.yaw.get(b);
		let decides = kept.decides.get(b) === 1;
		if (Number.isNaN(y)) {
			turnedDecides = false;
			y = yawTarget(tl, tr, k);
			decides = turnedDecides;
			kept.yaw.set(b, 0, y);
			kept.decides.set(b, 0, decides ? 1 : 0);
			if (decides) {
				kept.sides[slot] = b;
				kept.sides[slot + 1] = turnedOff;
				kept.sides[slot + 2] = turnedSide;
			}
		}
		if (yawNow === undefined || !decides) {
			return y;
		}
		if (kept.sides[slot] === b) {
			// (None: not a number, and nothing is so of it.)
			const off =
				wrapAngle(yawNow - kept.sides[slot + 1]!) * kept.sides[slot + 2]!;
			if (off > 0 && off <= Math.PI / 2) {
				return y;
			}
		}
		return yawTarget(tl, tr, k, yawNow);
	} finally {
		turnedDecides = was;
		turnedOff = wasOff;
		turnedSide = wasSide;
	}
};
// (What he turns to on the beat, kept: the same whichever moment he is
// turned from - unless the way he is turned decides what he would face
// there - and asked again by the next. The look either side read off the
// beats kept, and its middle found in a row of numbers kept for it.)
const HOLD_N = HOLD_LOOK / HOLD_EVERY;
// (A row for each look being read at once: what he would face on a beat
// can ask how another man is turned, and so read his look in the middle
// of this one's.)
const holdRows: Float64Array[] = [];
let holdDepth = 0;
const heldTarget = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	yawNow: number,
): number => {
	// (Kept for the beat, the way he is turned not deciding it: what was
	// held there, as below.)
	if (k % TURN_STEP === 0) {
		const kept = beatTargets.get(tr);
		const b = k / TURN_STEP;
		if (kept && !Number.isNaN(kept.yaw.get(b)) && kept.decides.get(b) === 0) {
			const was = kept.held.get(b);
			if (!Number.isNaN(was)) {
				return was;
			}
		}
	}
	const want = targetOnBeat(tl, tr, k, yawNow);
	const kept = beatTargets.get(tr);
	const b = k / TURN_STEP;
	const keep = kept !== undefined && (b | 0) === b && kept.decides.get(b) === 0;
	if (keep) {
		const was = kept.held.get(b);
		if (!Number.isNaN(was)) {
			return was;
		}
	}
	// (What he means to face held over a look either side; how far round off
	// the way he goes a dribble back out lets him, not: he turns out of there
	// as he goes - see takenBack.)
	const was = turnedDecides;
	const wasOff = turnedOff;
	turnedDecides = false;
	const held = takenBack(tl, tr, k, heldOver(tl, tr, k, want), yawNow);
	if (keep && !turnedDecides) {
		kept.held.set(b, 0, held);
	}
	turnedDecides = was;
	turnedOff = wasOff;
	return held;
};
const heldOver = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	want: number,
): number => {
	if (actAt(tr, k) || passComing(tl, tr.pid, k)) {
		return want;
	}
	const next = tr.acts[lastT0(tr.acts, k + TURNS_AHEAD)];
	if (
		next?.look &&
		next.t0 > k &&
		!next.flash &&
		!next.quiet &&
		!TURNS_BY.has(next.anim) &&
		!ballIsHis(tl, tr.pid, k)
	) {
		return angleTo(spotAt(tr, k), next.look, want);
	}
	const took = tookOver(tl, k);
	const n = HOLD_N;
	const offs = (holdRows[holdDepth] ??= new Float64Array(2 * HOLD_N + 1));
	let nan = false;
	// (How many of them are further off now's than HOLD_SAME, one way and the
	// other: no more than half of them either way, and the middle one is no
	// further off either - most of the time, and no need to put them in order.)
	let over = 0;
	let under = 0;
	// (Each beat's read where targetOnBeat keeps it, if it is kept there -
	// as targetOnBeat would hand it back: only one not kept yet asked of it.
	// The look either side asked of every man every beat, a call each was a
	// good part of all it took.)
	let kept = beatTargets.get(tr);
	holdDepth++;
	try {
		for (let j = -n; j <= n; j++) {
			const g = Math.max(took, k + j * HOLD_EVERY);
			let y =
				kept && g % TURN_STEP === 0 ? kept.yaw.get(g / TURN_STEP) : Number.NaN;
			if (Number.isNaN(y)) {
				y = targetOnBeat(tl, tr, g);
				kept = beatTargets.get(tr);
			}
			const off = wrapAngle(y - want);
			if (off > HOLD_SAME) {
				over++;
			} else if (off < -HOLD_SAME) {
				under++;
			} else {
				nan ||= Number.isNaN(off);
			}
			offs[j + n] = off;
		}
	} finally {
		holdDepth--;
	}
	if (!nan && over <= n && under <= n) {
		return want;
	}
	// (In order: each put in after those no bigger.)
	for (let j = 1; j <= 2 * n; j++) {
		const off = offs[j]!;
		let i = j;
		while (i > 0 && offs[i - 1]! > off) {
			offs[i] = offs[i - 1]!;
			i--;
		}
		offs[i] = off;
	}
	let mid = offs[n]!;
	if (nan) {
		// (Not a number among them: in the order a list's sort leaves them.)
		const list: number[] = [];
		for (let j = -n; j <= n; j++) {
			const y = targetOnBeat(tl, tr, Math.max(took, k + j * HOLD_EVERY));
			list.push(wrapAngle(y - want));
		}
		list.sort((a, b) => a - b);
		mid = list[n]!;
	}
	return Math.abs(mid) <= HOLD_SAME ? want : want + mid;
};
// TOO QUICK TO GO BACKWARD. Going faster than a man backpedals or slides,
// he has opened up and runs: turned the way he goes, his chest no further
// round off it toward what he would face than RUN_OPEN_MAX - his head does
// the rest (see lookAt) - not run on flat out with his back or his side to
// where he goes. Every man, whatever he is doing: up at a shot as he flies
// by the shooter, a swipe at a dunker from behind, going up for a board on
// the run - his hips go with his legs, his arms and eyes to the ball. (How
// fast he goes read over OPEN_DT either side, ms, eased in between
// OPEN_FROM and OPEN_BY feet a second. Not a pass, nor a catch, on the run:
// they open him up as far as they do - see plannedYaw - nor his own shot or
// the hop back into it, squared up to the rim, nor a charge taken, knocked
// back off his feet.)
const OPEN_FROM = 10;
const OPEN_BY = 13;
const OPEN_DT = 100;
const OWN_TURN = new Set<AnimName>([
	...PASSES,
	...PULLUP_SHOTS,
	"catch",
	"stepBack",
	"stepBackLow",
	"takeCharge",
	"offFeet",
]);
const openedUp = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	yaw: number,
	want: number,
	bits: BeatGrid,
): number => {
	// (Not going fast enough there to open up at all: as found before.)
	const f = turnBitsAt(bits, k, 0);
	if ((f & OPEN_KNOWN) !== 0 && (f & OPEN_NONE) !== 0) {
		return want;
	}
	const act = actAt(tr, k);
	if (act && OWN_TURN.has(act.anim)) {
		bits.set(k / TURN_STEP, 0, f | OPEN_KNOWN | OPEN_NONE);
		return want;
	}
	const from = readFrom(tl, k, OPEN_DT);
	whereAt(tr, from);
	const ax = wX;
	const ay = wY;
	whereAt(tr, from + 2 * OPEN_DT);
	const vx = wX - ax;
	const vy = wY - ay;
	const u = clamp01(
		(Math.hypot(vx, vy) / ((2 * OPEN_DT) / 1000) - OPEN_FROM) /
			(OPEN_BY - OPEN_FROM),
	);
	if (u <= 0) {
		bits.set(k / TURN_STEP, 0, f | OPEN_KNOWN | OPEN_NONE);
		return want;
	}
	const heading = Math.atan2(vy, vx);
	const d = wrapAngle(want - heading);
	const most = Math.PI - (Math.PI - RUN_OPEN_MAX) * u;
	if (Math.abs(d) <= most) {
		return want;
	}
	// (What he would face right round behind him: round to the side he is
	// turned to already, not whichever a hair's difference points.)
	const side =
		Math.abs(d) > Math.PI * 0.85
			? Math.sign(wrapAngle(yaw - heading)) || Math.sign(d)
			: Math.sign(d);
	return heading + side * most;
};
// Down in his stance sliding with his man, he comes round slower, whatever he
// is about to do (a pivot's rate never his: see bodied) - his head
// goes to a pass whipping by him (see lookAt), his body after it, a step at
// a time: not swivelled half round in a third of a second on the foot he
// is down on.
const SLIDE_TURN = 0.55;
const sliding = (tr: Track, t: number): boolean => {
	const m = runMoveOr(tr, runBefore(tr, t));
	return (
		m !== undefined && m.t1 > t && (m.anim === "shuffle" || m.anim === "slide")
	);
};
// And a man gets going round and slows as he comes onto it - never from
// stood still to turning flat out in a frame, nor stopped dead in the next,
// like a turret. What shows is that turning run through a short bell, a
// beat apart either side (each beat taken from this one, so it never goes
// the long way round): a turn begins a touch before its reason and ends a
// touch after, halfway round at the same moment - so he is as far round
// by a pass or a shot as the director counted on (TURN_RATE).
const TURN_EASE = [1, 4, 6, 4, 1];
const TURN_EASE_SUM = 16;
// COMING ROUND AS PEOPLE DO. That is a man turning to something at once - a
// pass, a shot, the ball in his hands. With nothing hurrying him he comes round
// over most of a second, however far it is: under way before he goes, quickest
// halfway, settling at the end of it - so a small turn is a slow one and a big
// one quick, no two alike. (NBA men off film, slow or stood, 70 degrees or
// more: their hips a tenth to nine tenths of the way round in .61 s at the
// median, their chests in .82, at a peak of anywhere from 170 to 360 degrees a
// second. Ours, through the short bell: .42 and .49, every one of them at the
// 230 a second his turning was held to - a turret's.) So, as far as nothing
// hurries him (see unhurriedAt), it is run through a longer bell, out to
// HIPS_BELL beats either side: halfway round when he was, all the same.
//
// CHEST BEFORE HIPS. His shoulders come round over longer still (CHEST_BELL):
// they are on their way while his feet are still planted, and his hips come
// after them and by them (see chestAhead). As he runs, how he is told to carry
// himself has that in it (see moves/bearing.ts).
//
// (Each read every other beat: a turn is far slower than that. How much each of
// those counts for, from ROUND_OUT of them back to as many on: 1 in all.)
const ROUND_EVERY = 2;
const HIPS_BELL = 10;
const CHEST_BELL = 16;
const ROUND_OUT = CHEST_BELL / ROUND_EVERY - 1;
const roundBell = (beats: number) =>
	Float64Array.from({ length: 2 * ROUND_OUT + 1 }, (_, i) => {
		const u = Math.min(1, Math.abs((i - ROUND_OUT) * ROUND_EVERY) / beats);
		// (Worked out before anybody stages: by name.)
		return ((0.5 + 0.5 * sameCos(Math.PI * u)) * ROUND_EVERY) / beats;
	});
// (Less than this between them and the short bell, all told: radians.)
const ROUND_LEAST = 0.004;
const HIPS_ROUND = roundBell(HIPS_BELL);
const CHEST_ROUND = roundBell(CHEST_BELL);
// (His chest ahead of his hips: going faster than the first of these it has that
// in the way he runs, all of it from the second: feet a second. How long his
// hips take is the same whatever his pace - a man running comes round no
// quicker than one stood.)
const ROUND_PACE = [4.5, 9] as const;
// How far nothing hurries his turning at beat g, 0 to 1: neither the ball his,
// or on its way to him, nor a move of his own about (see bodied), any of the
// time the bell takes in.
const unhurriedAt = (
	tl: CourtTimeline,
	tr: Track,
	g: number,
	took: number,
): number => {
	let bits = turnBits.get(tr);
	if (!bits) {
		bits = new BeatGrid(3, BEATS_KEPT, true);
		turnBits.set(tr, bits);
	}
	let w = 0;
	for (let i = 0; i < CHEST_ROUND.length; i++) {
		const k = g + (i - ROUND_OUT) * ROUND_EVERY * TURN_STEP;
		if (turnBitOn(bits, Math.max(took, k), BODY_BIT, tl, tr)) {
			w += CHEST_ROUND[i]!;
		}
	}
	return w;
};
// (And how much further round than that his chest is, radians: written here.)
let chestRound = 0;
const yawEased = (
	tl: CourtTimeline,
	tr: Track,
	g: number,
	kept: Eased,
): number => {
	const c = onBeatKept(tl, tr, g, kept);
	const half = (TURN_EASE.length - 1) / 2;
	// (Not back past where his part took over, if there is nothing before
	// it: see tookOver.)
	const took = freshAt(tl, g);
	let off = 0;
	for (let i = 0; i < TURN_EASE.length; i++) {
		if (i !== half) {
			off +=
				TURN_EASE[i]! *
				wrapAngle(
					onBeatKept(tl, tr, Math.max(took, g + (i - half) * TURN_STEP), kept) -
						c,
				);
		}
	}
	off /= TURN_EASE_SUM;
	chestRound = 0;
	if (tl.gaits?.has(tr.pid) !== true) {
		return c + off;
	}
	// (Not from the far side of a cut.)
	let from = took;
	let to = Infinity;
	for (const x of tl.cuts) {
		if (x <= g) {
			from = Math.max(from, turnBeat(x));
		} else {
			to = Math.min(to, turnBeat(x) - TURN_STEP);
		}
	}
	let hips = 0;
	let chest = 0;
	for (let i = 0; i < CHEST_ROUND.length; i++) {
		const k = g + (i - ROUND_OUT) * ROUND_EVERY * TURN_STEP;
		const d = wrapAngle(
			onBeatKept(
				tl,
				tr,
				k < g ? Math.max(Math.min(from, g), k) : Math.min(Math.max(to, g), k),
				kept,
			) - c,
		);
		hips += HIPS_ROUND[i]! * d;
		chest += CHEST_ROUND[i]! * d;
	}
	// (Not turning, or as good as: nothing to ask how hurried it is of.)
	if (Math.abs(hips - off) + Math.abs(chest - off) > ROUND_LEAST) {
		const w = unhurriedAt(tl, tr, g, took);
		off += (hips - off) * w;
		chestRound =
			(chest - off) *
			w *
			(1 -
				smooth01(
					(watchPace(tl, tr, g) - ROUND_PACE[0]) /
						(ROUND_PACE[1] - ROUND_PACE[0]),
				));
	}
	return (
		c +
		off +
		(filmFor(tl) ? stoodOff(tl, tr, g, c, off, from, to, took, kept) : 0)
	);
};
// HE TURNS WHEN THERE IS SOMETHING TO TURN FOR. The game has him square to the
// ball wherever it goes: stood in a corner his hips went round after every pass
// and every dribble of it, and back. A man's eyes do that, and his head (see
// lookAt). His body stays the way it is till he would be a good way round from
// it, and comes round then. (Men on film, stood: 20 degrees or more in half a
// second one time in ten. Ours: 32.) So, by film, he faces the mean of the way
// he is told to over SQUARE_BELL beats either side - as far off from that as he
// can be and still see it well: SQUARE_MOST, less the faster he goes (none at
// the second of SQUARE_PACE, feet a second), none as anything hurries him.
const SQUARE_BELL = 40;
const SQUARE_MOST = (30 * Math.PI) / 180;
const SQUARE_PACE = [1, 6] as const;
const SQUARE_OUT = SQUARE_BELL / ROUND_EVERY - 1;
const stoodOff = (
	tl: CourtTimeline,
	tr: Track,
	g: number,
	c: number,
	off: number,
	from: number,
	to: number,
	took: number,
	kept: Eased,
): number => {
	const pace = watchPace(tl, tr, g);
	const most =
		SQUARE_MOST *
		(1 - smooth01((pace - SQUARE_PACE[0]) / (SQUARE_PACE[1] - SQUARE_PACE[0])));
	if (most <= 0) {
		return 0;
	}
	let sum = 0;
	let all = 0;
	for (let i = -SQUARE_OUT; i <= SQUARE_OUT; i++) {
		const k = g + i * ROUND_EVERY * TURN_STEP;
		const w = 1 - (i / (SQUARE_OUT + 1)) ** 2;
		sum +=
			w *
			wrapAngle(
				onBeatKept(
					tl,
					tr,
					k < g ? Math.max(Math.min(from, g), k) : Math.min(Math.max(to, g), k),
					kept,
				) - c,
			);
		all += w;
	}
	const d = sum / all - off;
	if (Math.abs(d) <= ROUND_LEAST) {
		return 0;
	}
	return (d / Math.sqrt(1 + (d / most) ** 2)) * unhurriedAt(tl, tr, g, took);
};
// (Each beat's kept: asked of every man many times a frame - his room,
// the arms of the men near him, his lean - and five beats round it each
// time, each of those back through its anchors; as many as 14 out, his turning
// unhurried. And each beat's own, the
// last few: the five round one beat are four of the five round the next -
// worked out once, not five times over.)
const ON_BEAT_KEPT = 128;
type Eased = {
	tl: CourtTimeline;
	at: BeatGrid;
	// (A beat's own in the slot its number falls in - and which beat it is,
	// NaN none.)
	beats: Float64Array;
	yaws: Float64Array;
	// (The last moment between two beats asked for, and which way he was
	// turned: asked a dozen times over of every man in a frame.)
	t: number;
	yaw: number;
	// (And all told: see yawAt.)
	shownAt: number;
	shown: number;
};
const easedYaws = new WeakMap<Track, Eased>();
const onBeatKept = (
	tl: CourtTimeline,
	tr: Track,
	g: number,
	kept: Eased,
): number => {
	const b = g / TURN_STEP;
	if ((b | 0) !== b) {
		return yawOnBeat(tl, tr, g);
	}
	const slot = b & (ON_BEAT_KEPT - 1);
	if (kept.beats[slot] === b) {
		return kept.yaws[slot]!;
	}
	const y = yawOnBeat(tl, tr, g);
	kept.beats[slot] = b;
	kept.yaws[slot] = y;
	return y;
};
const easedOf = (tl: CourtTimeline, tr: Track): Eased => {
	let kept = easedYaws.get(tr);
	if (kept?.tl !== tl) {
		kept = {
			tl,
			at: new BeatGrid(2, 2 * PLAYS_KEPT),
			beats: new Float64Array(ON_BEAT_KEPT).fill(Number.NaN),
			yaws: new Float64Array(ON_BEAT_KEPT),
			t: Number.NaN,
			yaw: 0,
			shownAt: Number.NaN,
			shown: 0,
		};
		easedYaws.set(tr, kept);
	}
	return kept;
};
const yawEasedKept = (
	tl: CourtTimeline,
	tr: Track,
	g: number,
	kept: Eased,
): number => {
	let y = kept.at.get(g / TURN_STEP);
	if (Number.isNaN(y)) {
		y = backedYaw(tr.backs, g, yawEased(tl, tr, g, kept));
		if (tr.takes) {
			y = takenYaw(filmFor(tl), tr.takes, g, y);
		}
		const chest = chestRound;
		kept.at.set(g / TURN_STEP, 0, y);
		kept.at.set(g / TURN_STEP, 1, chest);
	}
	return y;
};
// WHICH WAY HE FACES: as the game has him turn - or, with the ball or just about to
// have it, come round to that as a real man does (see film/chain.ts, turnsLaid).
const yawAt = (tl: CourtTimeline, tr: Track, t: number): number => {
	const kept = easedOf(tl, tr);
	if (kept.shownAt === t) {
		return kept.shown;
	}
	const told = yawTold(tl, tr, t);
	if (making || !filmFor(tl)) {
		return told;
	}
	const ch = hasBallBy(tl, tr, t, TURNS_BALL)
		? filmOf(tl, tr, footPlanOf(tl, tr), t)
		: undefined;
	const yaw = ch ? told + turnedAt(ch, t) : told;
	kept.shownAt = t;
	kept.shown = yaw;
	return yaw;
};
const yawTold = (tl: CourtTimeline, tr: Track, t: number): number => {
	const kept = easedOf(tl, tr);
	if (kept.t === t) {
		return kept.yaw;
	}
	const start = freshAt(tl, t);
	const g = Math.max(start, Math.floor(t / TURN_STEP) * TURN_STEP);
	const a = yawEasedKept(tl, tr, g, kept);
	const u = (t - g) / TURN_STEP;
	if (u <= 0) {
		return a;
	}
	const b = yawEasedKept(tl, tr, g + TURN_STEP, kept);
	// A fresh clip starts at rest. Never borrow a tangent from a
	// previous possession that won't be present on standalone playback.
	const prev = g === start ? a : yawEasedKept(tl, tr, g - TURN_STEP, kept);
	const next = yawEasedKept(tl, tr, g + 2 * TURN_STEP, kept);
	kept.yaw = turnBetween(prev, a, b, next, u);
	kept.t = t;
	return kept.yaw;
};
// How far round ahead of the way he is turned his chest is at t (see CHEST
// BEFORE HIPS), degrees, his right +. (Less than CHEST_LEAST of it, nobody
// sees.)
const CHEST_LEAST = 0.5;
const chestAhead = (tl: CourtTimeline, tr: Track, t: number): number => {
	const kept = easedOf(tl, tr);
	const g = Math.max(freshAt(tl, t), Math.floor(t / TURN_STEP) * TURN_STEP);
	yawEasedKept(tl, tr, g, kept);
	const a = kept.at.get(g / TURN_STEP, 1);
	yawEasedKept(tl, tr, g + TURN_STEP, kept);
	const b = kept.at.get(g / TURN_STEP + 1, 1);
	const deg = ((a + ((b - a) * (t - g)) / TURN_STEP) * 180) / Math.PI;
	return Math.abs(deg) <= CHEST_LEAST ? 0 : deg - Math.sign(deg) * CHEST_LEAST;
};
// Round in a spin move: from the way he faces as he plants to the way he
// faces coming out of it - the long way, right round, the way his right
// hand takes him (turning to his right) or his left's (see spinBy in
// director.ts).
const SPIN_IN = 0.06;
const SPIN_OUT = 0.9;
// (Of a 360: from his takeoff to the ball going up over his head - see the
// dunk360's keys.)
const SPIN_360: [number, number] = [0.15, 0.42];
// (How far round he still is, down out of a finish: see Film round.)
const roundYet = (tl: CourtTimeline, tr: Track, t: number): number => {
	const down = cameDown(tl, tr, t);
	const round = (down?.film.round ?? 0) * (down?.w ?? 0);
	return down?.act.mirror === true || down?.act.oneHand === "L"
		? -round
		: round;
};
const spinYawAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): number | undefined => {
	const a = actAt(tr, t);
	// (A 360 - his own way of a windmill, see millWith: right round in the
	// air from his takeoff to the ball going up over his head, the way his
	// right hand takes him.)
	if (a?.anim === "windmill" && ownWay(a.anim, tr.pid, a.t0) === "dunk360") {
		const u = clamp01(
			(actClock(a, clamp01((t - a.t0) / (a.t1 - a.t0))) - SPIN_360[0]) /
				(SPIN_360[1] - SPIN_360[0]),
		);
		return u <= 0 || u >= 1
			? undefined
			: wrapAngle(
					yawAt(tl, tr, t) + (a.mirror ? -TAU : TAU) * (u * u * (3 - 2 * u)),
				);
	}
	const fell = fallOn(tr, t);
	if (fell) {
		// (Down out of a finish into it, still as far round as that left him.)
		return wrapAngle(fallYaw(tl, tr, fell, t) + roundYet(tl, tr, t));
	}
	// (A finish at the rim from film: his hips round as the filmed man's
	// went - see moves/finish.ts.)
	if (a && filmable(a)) {
		const film = filmedKeys(tl, tr, a, actAnimOf(tl, tr.pid, a));
		const turn = film
			? filmTurnAt(film, actClock(a, clamp01((t - a.t0) / (a.t1 - a.t0))))
			: 0;
		return turn === 0
			? undefined
			: wrapAngle(
					yawAt(tl, tr, t) +
						(a.mirror === true || a.oneHand === "L" ? -turn : turn),
				);
	}
	const round = a?.anim === "spinMove" ? 0 : roundYet(tl, tr, t);
	if (round !== 0) {
		return wrapAngle(yawAt(tl, tr, t) + round);
	}
	if (a?.anim !== "spinMove") {
		return undefined;
	}
	const y0 = yawAt(tl, tr, a.t0);
	const turn = (a.mirror ? -TAU : TAU) + wrapAngle(yawAt(tl, tr, a.t1) - y0);
	const u = clamp01(
		((t - a.t0) / (a.t1 - a.t0) - SPIN_IN) / (SPIN_OUT - SPIN_IN),
	);
	return wrapAngle(y0 + turn * spinTurned(u));
};
// How far round a spin he is, `u` of the way through it: most of it early,
// off the plant - half way round in under two fifths of it - then slowing as
// he comes out of it going (CMU 78, trials 13, 14 and 17), not eased in and
// out evenly either side of the middle. (Getting up to that over his push off
// it: not at 1,700 degrees a second in a frame, his arms whipped along.)
const spinTurned = (u: number) => 1 - pow(1 - pow(u, 1.8), 3.3);

// OFF THE BALL.
//
// Standing his ground while the ball is in play somewhere else, a man is no
// statue: a shooter sinks into his stance and shows his hands, a defender
// works his hands into the lane. Which, and when, comes from who he is and
// when he stopped - the same every viewing. (What he says to the others is
// no matter of luck: see signals.ts.)
const OFF_BALL: Record<"ready" | "stance", [AnimName, number][]> = {
	ready: [
		["spotUp", 1500],
		["spotUp", 1800],
	],
	stance: [
		["stanceHands", 1100],
		["stanceHands", 1400],
		["stanceDeny", 1300],
		["floorSlap", 900],
		["stanceWide", 1500],
	],
};
// (As often as he did either before he talked with his hands instead: so
// much of the time none of it, a beat of standing.)
const LIFE_NONE = { ready: 0.8, stance: 0.5 } as const;
// HIS OWN RHYTHM. A loop of his - bouncing in his stance, swaying where he
// stands - goes at its own pace for him, a little quicker or slower than
// the next man's (up to LOOP_OWN either way), and drifts a little over
// time: never five men bouncing like metronomes, every one to the same
// beat. (Loops a second at its own pace, `per`; the same for a loop held as
// part of something he does and one he just stands in - see evalPlayer.)
const LOOP_OWN = 0.14;
const LOOP_DRIFT = 0.06;
const LOOP_DRIFT_MS = 9000;
const loopPhase = (t: number, per: number, pid: number): number => {
	const own = 1 + LOOP_OWN * (2 * hash01(pid, 3.7) - 1);
	const w = (2 * Math.PI) / LOOP_DRIFT_MS;
	const ph = hash01(pid, 8.1) * 2 * Math.PI;
	// (The pace's drift integrated: a little ahead, then a little behind.)
	const drift = (LOOP_DRIFT / w) * (Math.sin(t * w + ph) - Math.sin(ph));
	return ((t + drift) / 1000) * per * own + pid * 0.37;
};
// A beat of standing (ms), with at most one of them in it.
const LIFE_EVERY = 2300;
const hash01 = (a: number, b: number): number => {
	const x = Math.sin(a * 12.9898 + b * 78.233) * 43758.5453;
	return x - Math.floor(x);
};
const offBall = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	base: "ready" | "stance",
): { anim: AnimName; phase: number } | undefined => {
	// Only with the ball in play: in a man's hands, or on its way between
	// two - not at a free throw.
	if (!liveSeg(tl.ball, ballIndexAt(tl, t))) {
		return undefined;
	}
	const beat = tl.beats[lastIndex(tl.beats, t, (b) => b.preStart)];
	if (beat && (beat.type === "ft" || beat.type === "missFt")) {
		return undefined;
	}
	// Since when he has stood here, and until he next moves or acts.
	let [since, until] = stoodSpan(tl, tr, t);
	const ai = lastT0(tr.acts, t);
	for (let k = ai; k >= 0 && k >= ai - 3; k--) {
		since = Math.max(since, tr.acts[k]!.t1);
	}
	until = Math.min(until, tr.acts[ai + 1]?.t0 ?? Infinity);
	const k = Math.floor((t - since - 300) / LIFE_EVERY);
	if (k < 0) {
		return undefined;
	}
	const h = hash01(tr.pid, since / 1000 + k);
	if (h < LIFE_NONE[base]) {
		return undefined;
	}
	const list = OFF_BALL[base];
	const [anim, dur] = list[Math.floor(h * 1000) % list.length]!;
	const start =
		since +
		300 +
		k * LIFE_EVERY +
		hash01(tr.pid + 1, since / 1000 + k) * (LIFE_EVERY - dur - 200);
	if (t < start || t >= start + dur || start + dur > until) {
		return undefined;
	}
	return { anim: ownWay(anim, tr.pid, start), phase: (t - start) / dur };
};

// THE BALL IN HIS HANDS, HIM STOOD WITH IT. Nobody holds it live like a
// statue, upright with it clutched to his chest: caught facing the rim
// within a shot or a drive of it, he sits down in his triple threat (his
// own way of it - see tripleWith), the ball on his hip, knees bent, chest
// over them, ready to shoot it, drive it or move it; and with his man up on
// him he works him, a jab step at him. The ball never stays where it is: it
// goes from his hip across him, up to his chin, over his head and back (see
// wayAt), and he goes down over it and up with it. Only out past where he is any threat, or turned away from the rim
// (a pass to make, his back to his man in the post), does he stand up taller
// with it held in to his body. Whatever staged the play - the scripted
// director's own triple threat (see liveHands in director.ts) or the learned
// engine's holds, laid a step at a time - his body says the same.
// (Facing the rim within this (radians), this near it (feet): facing up.)
const FACE_UP_TURN = 1.15;
const FACE_UP_FAR = 40;
// (No jab step in as close as this; and only with a man of theirs this near
// to sell it to - as liveHands has them.)
const HELD_CLOSE = 9;
const HELD_MAN = 10;
// (A beat after he is set before the first; then one a slot at most, some
// slots none; and done this long before he next moves or acts.)
const HELD_SET = 350;
const HELD_EVERY = 1500;
const HELD_SOME = 0.6;
const HELD_DONE = 120;
const HELD_STANCES = new Set<AnimName>([
	"hold",
	"triple",
	"tripleHigh",
	"tripleSweep",
]);
const FACING_UP = new Set<AnimName>([
	"triple",
	"tripleHigh",
	"tripleSweep",
	"jab",
	"jabRip",
	"shotFake",
	"shotFakeBig",
]);
const facesUp = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
): boolean => {
	const rx = rimXAt(tl, tr.team, t);
	const d = Math.hypot(rx - here.x, COURT_H / 2 - here.y);
	if (
		d > FACE_UP_FAR ||
		here.x < 0 ||
		here.x > COURT_W ||
		here.y < 0 ||
		here.y > COURT_H
	) {
		return false;
	}
	const off = wrapAngle(
		yawAt(tl, tr, t) - Math.atan2(COURT_H / 2 - here.y, rx - here.x),
	);
	return Math.abs(off) <= FACE_UP_TURN;
};
// (Stood with it from, till: since he last moved or acted, or it came into
// his hands; till he next moves or acts, or it leaves them.)
const heldSpan = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): [number, number] => {
	let [since, until] = stoodSpan(tl, tr, t);
	const ai = lastT0(tr.acts, t);
	for (let k = ai; k >= 0 && k >= ai - 3; k--) {
		since = Math.max(since, tr.acts[k]!.t1);
	}
	until = Math.min(until, tr.acts[ai + 1]?.t0 ?? Infinity);
	const bi = ballIndexAt(tl, t);
	since = Math.max(since, tl.ball[bi]!.t0);
	until = Math.min(until, tl.ball[bi + 1]?.t0 ?? Infinity);
	return [since, until];
};
// (One stance the whole time he stands there with it - how he faces once
// set: turning to a man to pass it to, he passes it out of his triple
// threat, not stood up out of it a frame before the throw.)
const heldStance = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
	dead: boolean,
): AnimName => {
	if (dead) {
		return "hold";
	}
	// (Straight on from facing up already - his own triple threat, a jab, a
	// fake, laid as acts - he stays in it.)
	const [since, until] = heldSpan(tl, tr, t);
	const before = tr.acts[lastT0(tr.acts, t)];
	if (before && before.t1 >= since - 1 && FACING_UP.has(before.anim)) {
		return tripleWith(tr.pid);
	}
	const set = Math.min(since + HELD_SET, (since + until) / 2);
	return facesUp(tl, tr, Number.isFinite(set) ? set : t, here)
		? tripleWith(tr.pid)
		: "hold";
};
// WHERE THE BALL IS IN HIS HANDS, him stood with it live (see
// moves/ballWay.ts): from when they have closed on it till they are about to
// do something else with it - his own move's then, a shot, a pass, a fake, and
// over from the one to the other in WAY_EASE ms. (Not on the go with it:
// gone by WAY_PACE feet a second.)
const WAY_EASE = 260;
const WAY_PACE = [5, 10] as const;
const WAY_NEAR = 15;
const WAY_KEY = 71;
// (Nobody on him, he carries it on the go as well: gone by EASY_PACE.)
const EASY_PACE = [10, 15] as const;
// TAKING IT OUT AFTER A BASKET. A man who throws it in from behind the line,
// nobody of theirs near him, is in no hurry and has nobody to look over: out he
// goes the way he is going, his back to the floor, the ball at his belt or his
// chest; round to the floor as he steps over the line; and in with it. (Cup
// final film, every one of them. Ours went out side on and crouched, his eyes
// up the floor, working the ball - over his head and all - as if guarded.) When
// it came into his hands, when he starts round and is about to throw it, the
// way he was going till then and how far round he has to come.
const LEFT_ALONE = 9;
const OUT_ROUND = 620;
const OUT_ROUND_BY = 80;
type TakingOut = {
	from: number;
	round: number;
	till: number;
	way: number;
	by: number;
};
const takenOut = keptOf<BallSeg, { out?: TakingOut }>();
const takingOut = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): TakingOut | undefined => {
	const bi = ballIndexAt(tl, t);
	const seg = tl.ball[bi];
	if (seg?.kind !== "hold" || seg.pid !== tr.pid || seg.style !== "hold") {
		return undefined;
	}
	const kept = takenOut(tr);
	const known = kept.get(seg);
	if (known) {
		return known.out;
	}
	const out = takesItOut(tl, tr, bi);
	kept.set(seg, out ? { out } : {});
	return out;
};
const takesItOut = (
	tl: CourtTimeline,
	tr: Track,
	bi: number,
): TakingOut | undefined => {
	let k = bi;
	for (; ; k++) {
		const s = tl.ball[k];
		if (
			s?.kind !== "hold" ||
			s.pid !== tr.pid ||
			s.style !== "hold" ||
			s.dead
		) {
			break;
		}
	}
	const next = tl.ball[k];
	if (next?.kind !== "fly" || !("pid" in next.to)) {
		return undefined;
	}
	const at = spotAt(tr, next.t0, false);
	if (at.x > 0 && at.x < COURT_W) {
		return undefined;
	}
	for (const o of tl.tracks.values()) {
		if (o.pid >= 0 && o.team !== tr.team) {
			const q = spotAt(o, next.t0, false);
			if (Math.hypot(q.x - at.x, q.y - at.y) < LEFT_ALONE) {
				return undefined;
			}
		}
	}
	const { since } = heldSince(tl, tr.pid, bi);
	const act = tr.acts[lastT0(tr.acts, next.t0)];
	const till = act && PASSES.has(act.anim) && act.t0 > since ? act.t0 : next.t0;
	// (Over the line: the last time he was in bounds with it.)
	let over = since;
	for (let s = till; s > since; s -= 50) {
		const p = spotAt(tr, s, false);
		if (p.x > 0 && p.x < COURT_W) {
			over = s;
			break;
		}
	}
	const round = Math.max(
		since,
		Math.min(over - OUT_ROUND / 3, till - OUT_ROUND_BY - OUT_ROUND),
	);
	const a = spotAt(tr, Math.max(since, round - 150), false);
	const ax = a.x;
	const ay = a.y;
	const b = spotAt(tr, round + 150, false);
	const outward = at.x < COURT_W / 2 ? Math.PI : 0;
	const way =
		Math.hypot(b.x - ax, b.y - ay) > 0.3
			? Math.atan2(b.y - ay, b.x - ax)
			: outward;
	const to = tl.tracks.get(next.to.pid);
	const q = to
		? spotAt(to, next.t1, false)
		: { x: COURT_W / 2, y: COURT_H / 2 };
	return {
		from: since,
		round,
		till,
		way,
		by: wrapAngle(Math.atan2(q.y - at.y, q.x - at.x) - way),
	};
};
const wayAt = (tl: CourtTimeline, tr: Track, t: number): BallAt | undefined => {
	const bi = ballIndexAt(tl, t);
	const mine = (s: BallSeg | undefined) =>
		s?.kind === "hold" && s.pid === tr.pid && s.style === "hold" && !s.dead;
	if (!mine(tl.ball[bi])) {
		return undefined;
	}
	const { since } = heldSince(tl, tr.pid, bi);
	let k = bi + 1;
	while (mine(tl.ball[k])) {
		k += 1;
	}
	const till = tl.ball[k]?.t0 ?? tl.end;
	const ai = lastT0(tr.acts, t);
	let from = Math.max(since + GRIP_MS, takenOver(tl, bi)?.until ?? -Infinity);
	for (let i = ai; i >= 0 && tr.acts[i]!.t1 > since; i--) {
		if (!HELD_ACTS.has(tr.acts[i]!.anim)) {
			from = Math.max(from, tr.acts[i]!.t1);
		}
	}
	let to = till;
	for (let i = ai + 1; i < tr.acts.length && tr.acts[i]!.t0 < till; i++) {
		if (!HELD_ACTS.has(tr.acts[i]!.anim)) {
			to = tr.acts[i]!.t0;
			break;
		}
	}
	// (Bounced no more for the last of a game decided - see letUp.ts: at his
	// belt, his chest, till he is done with it.)
	const { letUp } = tl;
	const idle =
		letUp !== undefined && t >= letUp.t0 && from < Math.min(till, letUp.t1);
	// (Live only: over by the whistle, not as it goes.)
	if (!tl.warmup && !idle) {
		const dead = deadSpansOf(tl);
		const di = lastFirst(dead, t);
		for (let i = Math.max(0, di); i <= di + 1; i++) {
			const x = dead[i];
			if (!x) {
				continue;
			}
			if (t < x[0] + DEAD_LAG) {
				to = Math.min(to, x[0] + DEAD_LAG);
			} else {
				from = Math.max(from, x[2] === FOR_GOOD ? Infinity : x[1] - x[2]);
			}
		}
	}
	if (t <= from || t >= to) {
		return undefined;
	}
	const easy = idle || takingOut(tl, tr, t) !== undefined;
	const pace = easy ? EASY_PACE : WAY_PACE;
	const w =
		smooth01((t - from) / WAY_EASE) *
		smooth01((to - t) / WAY_EASE) *
		(1 - smooth01((paceOver(tr, t) - pace[0]) / (pace[1] - pace[0])));
	if (w <= 0) {
		return undefined;
	}
	const p = spotAt(tr, since, false);
	const held: Held = easy
		? "easy"
		: Math.hypot(rimXAt(tl, tr.team, since) - p.x, COURT_H / 2 - p.y) < WAY_NEAR
			? "near"
			: "far";
	const { u, s } = ballWay(
		hash01(tr.pid + WAY_KEY, since / 1000),
		t - since,
		till - since,
		held,
	);
	return [u, s, w];
};
// (Facing up with it, his hands are as free as stood: a jab is his foot's.)
const HELD_ACTS = new Set<AnimName>([...HELD_STANCES, "jab"]);
const heldLife = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
): { anim: AnimName; phase: number } | undefined => {
	const [since, till] = heldSpan(tl, tr, t);
	const until = till - HELD_DONE;
	const k = Math.floor((t - since - HELD_SET) / HELD_EVERY);
	if (k < 0) {
		return undefined;
	}
	const h = hash01(tr.pid + 0.5, since / 1000 + k);
	if (h >= HELD_SOME) {
		return undefined;
	}
	// (Only with a man of theirs up on him to sell it to.)
	let near = HELD_MAN;
	for (const o of tl.tracks.values()) {
		if (o.pid >= 0 && o.team !== tr.team) {
			const q = spotAt(o, t, false);
			near = Math.min(near, Math.hypot(q.x - here.x, q.y - here.y));
		}
	}
	if (near >= HELD_MAN) {
		return undefined;
	}
	if (
		Math.hypot(rimXAt(tl, tr.team, t) - here.x, COURT_H / 2 - here.y) <
		HELD_CLOSE
	) {
		return undefined;
	}
	const anim = "jab";
	const dur = 520;
	const start =
		since +
		HELD_SET +
		k * HELD_EVERY +
		hash01(tr.pid + 1.5, since / 1000 + k) * Math.max(0, HELD_EVERY - dur);
	if (t < start || t >= start + dur || start + dur > until) {
		return undefined;
	}
	return { anim, phase: (t - start) / dur };
};

// THE BALL DEAD.
//
// After a whistle - a foul, a ball out of bounds, a sub, the trip to the
// line - nobody stays down in his stance, or crouched ready, for seconds on
// end: he stands up easy, puts his hands on his hips or on his knees a
// while, and sinks back into it a moment before the ball is back in play -
// in an inbounder's hands, or off the shooter's at the line. The ball's own
// path says when: out of anybody's hands and play (or in the shooter's,
// going through his routine), for long enough to be a stoppage - not just
// dropped through the net and straight back in.
const DEAD_MIN = 4000;
// He stands up once it has been dead a moment, and is back down in it this
// long before it is live.
const DEAD_LAG = 600;
const DEAD_LEAD = 1100;
// (At the line, the men out on the floor stay stood till the last one is
// on its way - then go.)
const LINE_LEAD = 250;
// (In play for less than this between two stoppages - a free throw with
// another to come, the ball tossed to the official - is no time to get
// down in it.)
const LIVE_GAP = 1500;
// A stoppage: from, to, and how long before its end he is back down in it.
type Stoppage = [number, number, number];
// (The game over: never back down in it - nor once the game's own time is
// up, the picture still on them walking off: see stoppageAt.)
const FOR_GOOD = 0;
const deadSpans = new WeakMap<CourtTimeline, Stoppage[]>();
const AT_LINE = new Set(["ft", "missFt"]);
const HUDDLES = new Set(["timeout", "endOfPeriod"]);
// (And still in them through what comes straight after, before anybody
// walks back out: the next period called, the subs made, another timeout.)
const STILL_HUDDLED = new Set([
	"period",
	"overtime",
	"sub",
	"timeout",
	"timeouts",
]);
// (Out of the huddle, he walks back out onto the floor: stood easy in it
// till then.)
const HUDDLE_LEAD = 300;
const BETWEEN = new Set(["sub", "timeout", "timeouts"]);
export const deadSpansOf = (tl: CourtTimeline): Stoppage[] => {
	const known = deadSpans.get(tl);
	if (known) {
		return known;
	}
	// At the line, the ball is dead all through a free throw with another
	// to come - and through the last till it leaves his hand.
	const lines: [number, number][] = [];
	const shots = new Set<number>();
	tl.beats.forEach((b, i) => {
		if (!AT_LINE.has(b.type)) {
			return;
		}
		let k = i + 1;
		while (k < tl.beats.length && BETWEEN.has(tl.beats[k]!.type)) {
			k++;
		}
		const next = tl.beats[k];
		if (next && AT_LINE.has(next.type)) {
			lines.push([b.preStart, b.end]);
			return;
		}
		// (Its shot: the last throw out of a man's hands before it gets
		// there.)
		const shot = tl.ball.findLast(
			(s) =>
				s.kind === "fly" &&
				"pid" in s.from &&
				s.t0 >= b.preStart &&
				s.t0 < b.actionStart,
		);
		const end = shot ? shot.t0 : b.actionStart;
		lines.push([b.preStart, end]);
		shots.add(end);
	});
	// Alternating stretches, dead or live, from the first: in play in a
	// man's hands, passed or shot out of them, or off the rim - not lying
	// where it was thrown, or bouncing loose.
	const runs: { t0: number; t1: number; live: boolean }[] = [];
	let li = 0;
	const add = (t0: number, t1: number, live: boolean) => {
		if (t1 <= t0) {
			return;
		}
		while (li < lines.length && lines[li]![1] <= t0) {
			li++;
		}
		const line = lines[li];
		if (live && line && line[0] < t1) {
			add(t0, line[0], true);
			add(Math.max(t0, line[0]), Math.min(t1, line[1]), false);
			add(line[1], t1, true);
			return;
		}
		const last = runs.at(-1);
		if (last && last.live === live) {
			last.t1 = t1;
		} else {
			runs.push({ t0, t1, live });
		}
	};
	tl.ball.forEach((s, i) => {
		const next = tl.ball[i + 1]?.t0 ?? tl.end;
		if (s.kind === "fly") {
			const end = Math.min(s.t1, next);
			add(s.t0, end, "pid" in s.from || liveSeg(tl.ball, i));
			add(end, next, "pid" in s.to);
		} else {
			add(s.t0, next, s.kind === "hold" || s.kind === "path");
		}
	});
	const out: Stoppage[] = [];
	// (A timeout, the break between periods: off in the huddles, the ball
	// with whoever took it there - dead, whoever has it.)
	tl.beats.forEach((b, i) => {
		if (!HUDDLES.has(b.type) || b.end - b.actionStart < DEAD_MIN) {
			return;
		}
		let end = b.end;
		for (
			let k = i + 1;
			k < tl.beats.length && STILL_HUDDLED.has(tl.beats[k]!.type);
			k++
		) {
			end = Math.max(end, tl.beats[k]!.end);
		}
		out.push([b.actionStart, end, HUDDLE_LEAD]);
	});
	// (The game over: dead for good, whoever has it.)
	const over = tl.beats.find((b) => b.type === "gameOver");
	if (over) {
		out.push([over.actionStart, Math.max(over.end, tl.end), FOR_GOOD]);
	}
	// (And let go of before it is, decided: from then on nobody is playing,
	// the ball bounced till the horn or not - see letUp.ts.)
	if (tl.letUp) {
		const { t0, t1 } = tl.letUp;
		out.push([t0, Math.max(t1, over?.actionStart ?? t1), FOR_GOOD]);
	}
	for (let i = 0; i < runs.length; i++) {
		const r = runs[i]!;
		if (r.live) {
			continue;
		}
		let t1 = r.t1;
		// (Through a moment in play to the next stoppage.)
		while (
			i + 2 < runs.length &&
			runs[i + 1]!.t1 - runs[i + 1]!.t0 < LIVE_GAP
		) {
			i += 2;
			t1 = runs[i]!.t1;
		}
		if (t1 - r.t0 >= DEAD_MIN) {
			out.push([r.t0, t1, shots.has(t1) ? LINE_LEAD : DEAD_LEAD]);
		}
	}
	// (Each period begins afresh - see parts.ts: the break before it over with
	// the one, and begun again with the other, as each has it staged on its
	// own.)
	const enters = (tl as { enters?: number }).enters;
	const own = [
		...(enters === undefined ? [] : [[-Infinity, enters] as const]),
		...(tl.gaps ?? []),
	].reduce(
		(list, [g0, g1]) =>
			list.flatMap((s): Stoppage[] =>
				s[0] < g1 && s[1] > g0
					? [
							...(s[0] < g0 ? [[s[0], g0, HUDDLE_LEAD] as Stoppage] : []),
							...(s[1] > g1 ? [[g1, s[1], s[2]] as Stoppage] : []),
						]
					: [s],
			),
		out,
	);
	// (In time order, one where two run into each other.)
	own.sort((a, b) => a[0] - b[0]);
	const merged: Stoppage[] = [];
	for (const s of own) {
		const last = merged.at(-1);
		if (last && s[0] <= last[1]) {
			if (s[1] > last[1]) {
				last[1] = s[1];
				last[2] = s[2];
			} else if (s[1] === last[1]) {
				last[2] = Math.min(last[2], s[2]);
			}
		} else {
			merged.push([...s]);
		}
	}
	deadSpans.set(tl, merged);
	return merged;
};
// The stoppage it is at t, if any, a moment into it.
const stoppageAt = (tl: CourtTimeline, t: number): Stoppage | undefined =>
	inStoppage(deadSpansOf(tl), t);
export const deadAt = (tl: CourtTimeline, t: number): boolean =>
	stoppageAt(tl, t) !== undefined;
const inStoppage = (list: Stoppage[], t: number): Stoppage | undefined => {
	const s = list[lastFirst(list, t)];
	return s && t >= s[0] + DEAD_LAG && (t < s[1] - s[2] || s[2] === FOR_GOOD)
		? s
		: undefined;
};
// The one HE may stand easy in: each man takes the whistle in, and gets back
// down ready for the ball, in his own time (see ownTime.ts) - one stood up
// at once, the next still down in it a second on - DEAD_LAG and the lead
// about what it comes to over all of them. (Worked out once a man, with the
// stoppages.)
const STANDS_UP = [200, 1500] as const;
const hisStops = new WeakMap<Stoppage[], Map<number, Stoppage[]>>();
const hisStoppageAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): Stoppage | undefined => {
	const all = deadSpansOf(tl);
	let men = hisStops.get(all);
	if (!men) {
		men = new Map();
		hisStops.set(all, men);
	}
	let his = men.get(pid);
	if (!his) {
		his = all.map(([t0, t1, lead]): Stoppage => [
			t0 + ownTime(pid, t0, ...STANDS_UP) - DEAD_LAG,
			t1,
			lead === FOR_GOOD
				? FOR_GOOD
				: ownTime(pid, t1, lead * 0.5, lead * 2 + 250),
		]);
		men.set(pid, his);
	}
	return inStoppage(his, t);
};
// The same warming up, too (see pregame.ts): nobody on him, all the time the ball is somebody else's, till it is about
// to come to him: his knees bent, his hands up for it, so long before it is
// thrown (ms).
const WARM_READY = 650;
const NO_BALL: Stoppage = [0, Infinity, 0];
const easeAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): Stoppage | undefined => {
	if (!tl.warmup) {
		return hisStoppageAt(tl, pid, t);
	}
	for (let i = Math.max(0, ballIndexAt(tl, t)); i < tl.ball.length; i++) {
		const s = tl.ball[i]!;
		if (s.kind === "fly" && "pid" in s.to && s.to.pid === pid) {
			return t < s.t0 - WARM_READY ? [0, s.t0, WARM_READY] : undefined;
		}
	}
	return NO_BALL;
};
// How worn down he is (0 fresh, 1 run ragged): the game seconds since he
// was fresh (see director.ts rested), from this many on to this many - and
// sooner the shorter he is on endurance (see tires). By the game's own
// clock, not by what is staged before it: the same in a clip of the game as
// in all of it.
const FRESH_SECS = 85;
const SPENT_SECS = 430;
const tirednessAt = (tl: CourtTimeline, tr: Track, t: number): number => {
	const { rested, beats } = tl;
	let since = 0;
	for (let i = (rested?.length ?? 0) - 1; i >= 0; i--) {
		const r = rested![i]!;
		if (r.pid === tr.pid && r.t <= t) {
			since = r.secs;
			break;
		}
	}
	const b =
		beats[
			Math.max(
				0,
				lastIndex(beats, t, (x) => x.preStart),
			)
		];
	return clamp01(
		(((b?.secs ?? 0) - since - FRESH_SECS) / (SPENT_SECS - FRESH_SECS)) *
			(tl.tires?.get(tr.pid) ?? 1),
	);
};
// WHAT HE DOES THROUGH A STOPPAGE (see atEase.ts): each man's own, planned as
// it is come to, the last few stoppages' of his kept.
const EASES_KEPT = 3;
const eases = new WeakMap<Track, Map<number, Ease>>();
// (How a man waits on the lane - see poses.ts laneSet - and how far into it he
// is all the way there.)
const SETS: Partial<Record<AnimName, "knees" | "hips" | "hang">> = {
	laneSet: "knees",
	laneSetHips: "hips",
	laneSetUp: "hang",
};
const SET_BY = 0.6;
// (What he has to do at `at`, and till when: an act of his; the ball, his or
// on its way to him; on his way somewhere; or nothing, stood where he is.)
const freeAt = (tl: CourtTimeline, tr: Track, at: number): Free => {
	const ai = lastT0(tr.acts, at);
	const act = actAt(tr, at);
	if (act) {
		return {
			is: "busy",
			t0: act.t0,
			t1: act.t1,
			...(easesIn(act.anim) ? { act: act.anim } : {}),
		};
	}
	let t1 = tr.acts[ai + 1]?.t0 ?? Infinity;
	for (let i = Math.max(0, ballIndexAt(tl, at)); i < tl.ball.length; i++) {
		const s = tl.ball[i]!;
		if (s.t0 >= t1) {
			break;
		}
		if (
			s.kind === "fly"
				? "pid" in s.to && s.to.pid === tr.pid
				: s.kind === "hold" && s.pid === tr.pid
		) {
			if (s.t0 > at) {
				t1 = s.t0;
				break;
			}
			const till = tl.ball[i + 1]?.t0 ?? Infinity;
			return { is: "busy", t0: at, t1: Math.max(till, at + 1) };
		}
	}
	const [stood, moves] = stoodSpan(tl, tr, at);
	if (stood > at) {
		return { is: "walks", t0: at, t1: Math.min(t1, stood) };
	}
	if (moves > at) {
		// (Set on the lane next, down onto his knees or up: he goes on into it
		// as he is, if that is how he stands.)
		const next = tr.acts[ai + 1];
		const sets =
			next && next.t0 === t1 && t1 <= moves && next.anim === "laneSet"
				? SETS[actAnimOf(tl, tr.pid, next)]
				: undefined;
		return {
			is: "stands",
			t0: at,
			t1: Math.min(t1, moves),
			...(sets
				? { on: { way: sets, t1: next!.t0 + (next!.t1 - next!.t0) * SET_BY } }
				: {}),
		};
	}
	const k = runBefore(tr, moves + 1);
	return {
		is: "walks",
		t0: at,
		t1: Math.min(t1, Math.max(at + 1, k >= 0 ? runT1(tr, k) : at + 1)),
	};
};
// (A man near enough to say something to: feet.)
const BY_HIM = 8;
const manBy = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	far: number,
	most: number,
): Track | undefined => {
	whereAt(tr, t);
	const x = wX;
	const y = wY;
	const by: { o: Track; d: number }[] = [];
	for (const o of tl.tracks.values()) {
		if (o === tr || o.pid < 0 || !shownAt(tl, o.pid, t)) {
			continue;
		}
		whereAt(o, t);
		// (His own men sooner than theirs.)
		const d = Math.hypot(wX - x, wY - y) * (o.team === tr.team ? 1 : 1.7);
		if (d < most) {
			by.push({ o, d });
		}
	}
	by.sort((a, b) => a.d - b.d || a.o.pid - b.o.pid);
	return by[Math.min(by.length - 1, Math.floor(far * far * 3))]?.o;
};
// (None of it while the picture runs fast.)
const easePlanAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): Ease | undefined => {
	const stop = easeAt(tl, tr.pid, t);
	if (!stop) {
		return undefined;
	}
	const since = Math.max(0, stop[0] + (tl.warmup ? 0 : DEAD_LAG));
	const kept = perTrack(eases, tr);
	let e = kept.get(since);
	if (!e) {
		e = easeFrom(since, stop[1] - stop[2]);
		keepIn(kept, since, e, EASES_KEPT);
	}
	return e;
};
// An act of his with the ball in play that is only his standing about in it -
// hands on his hips, a chance gone - the same way.
const actEases = new WeakMap<Act, Ease>();
const easedAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): AtEase | undefined => {
	let e = easePlanAt(tl, tr, t);
	if (!e) {
		const act = actAt(tr, t);
		if (!act || !easesIn(act.anim)) {
			return undefined;
		}
		e = actEases.get(act);
		if (!e) {
			e = easeFrom(act.t0, act.t1);
			actEases.set(act, e);
		}
	}
	const { since } = e;
	return easeOf(
		e,
		tr.pid,
		t,
		(at) => freeAt(tl, tr, at),
		tirednessAt(tl, tr, since),
		(at) => manBy(tl, tr, at, 0, BY_HIM) !== undefined,
	);
};
// AND HE LOOKS ROUND: not at the ball all through it, dead in an official's
// hands, but at the man next to him, over at his bench, at the floor, up at
// the board - and back at what is going on. How far round (degrees, to his
// left) and down for each, and how much of him it has, next to following
// the ball (see lookAt).
const LOOK_FAR = 40;
const LOOK_IN = 500;
// (Where it is off him is taken over the next so many beats of his turn (see
// TURN_STEP), each as much as the others: one he turns away from, or who goes
// by behind him, he lets go of over a moment, before it is out of his sight -
// taken only as it stood, his head was thrown right round in three frames.)
const LOOK_BEATS = 6;
// (How long it is from the nearest thing he does that is more than standing
// about, ms.)
const offActs = (tr: Track, t: number): number => {
	const i = lastT0(tr.acts, t);
	let off = Infinity;
	// (The one he is in, however long he has been at it: past the first six
	// seconds of it he was free of it from one frame to the next.)
	for (let j = i; j >= 0 && (j === i || t - tr.acts[j]!.t0 < 6000); j--) {
		const a = tr.acts[j]!;
		if (!easesIn(a.anim)) {
			off = Math.max(0, t - a.t1);
			break;
		}
	}
	for (let j = i + 1; j < tr.acts.length; j++) {
		const a = tr.acts[j]!;
		if (a.t0 - t >= LOOK_IN) {
			break;
		}
		if (!easesIn(a.anim)) {
			off = Math.min(off, a.t0 - t);
			break;
		}
	}
	return off;
};
const EYES_DOWN = { play: 0, man: 0, bench: 0, board: -17, floor: 17 } as const;
const lookRound = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): { deg: number; w: number; nod: number } | undefined => {
	const e = easePlanAt(tl, tr, t);
	if (!e || t < e.since || t > e.until) {
		return undefined;
	}
	const { from, to, u } = looksAt(e, tr.pid, t);
	const kept = easedOf(tl, tr);
	const beat = Math.max(freshAt(tl, t), Math.floor(t / TURN_STEP) * TURN_STEP);
	const into = (t - beat) / TURN_STEP;
	const last = beatsToCut(tl, t, beat);
	const one = (l: Look): [number, number] => {
		const { at, far, t0 } = l;
		if (at === "play") {
			return [0, 0];
		}
		if (at === "floor") {
			return [(far - 0.5) * 50, 1];
		}
		let x = COURT_W / 2;
		let y = COURT_H / 2;
		let o: Track | undefined;
		if (at === "man") {
			// (Whoever it was as he looked: the one man all through it.)
			if (l.who === undefined) {
				l.who = manBy(tl, tr, t0, far, LOOK_FAR)?.pid ?? null;
			}
			o = l.who === null ? undefined : tl.tracks.get(l.who);
			if (!o) {
				return [0, 0];
			}
		} else if (at === "bench") {
			x = benchX(tr.team === 0 ? 0 : 1);
			y = HUDDLE_Y;
		}
		let round = 0;
		let seen = 0;
		for (let i = 0; i <= LOOK_BEATS; i++) {
			const when = beat + Math.min(last, i) * TURN_STEP;
			if (o) {
				whereAt(o, when);
				x = wX;
				y = wY;
			}
			whereAt(tr, when);
			const deg =
				(wrapAngle(
					Math.atan2(y - wY, x - wX) - yawEasedKept(tl, tr, when, kept),
				) *
					180) /
				Math.PI;
			const off = Math.abs(deg);
			// (Behind him, he does not look.)
			const w =
				(1 - smooth01((off - LOOK_BACK) / 25)) *
				(i === 0 ? 1 - into : i === LOOK_BEATS ? into : 1);
			round += Math.sign(deg) * Math.min(off, LOOK_MOST) * w;
			seen += w;
		}
		return seen > 0 ? [round / seen, seen / LOOK_BEATS] : [0, 0];
	};
	const [d0, w0] = one(from);
	const [d1, w1] = one(to);
	const a = w0 * (1 - u);
	const b = w1 * u;
	// (In at the start of it and out by its end, and none of it at anything he
	// is doing: a slap of the hands, a shot, a word.)
	const on = Math.min(
		smooth01((t - e.since) / LOOK_IN),
		smooth01((e.until - t) / LOOK_IN),
		smooth01(offActs(tr, t) / LOOK_IN),
	);
	const w = (a + b) * on;
	return w > 0
		? {
				deg: (d0 * a + d1 * b) / (a + b),
				w,
				nod: (EYES_DOWN[from.at] * a + EYES_DOWN[to.at] * b) * on,
			}
		: undefined;
};

// The hand the ball is in, with whoever has it at t: on its way down, the
// hand it left; on its way up, the hand it goes to - and in both hands, as
// good as his right.
const ballHand = (tl: CourtTimeline, pid: number, t: number): Hand => {
	const bi = ballIndexAt(tl, t);
	const seg = tl.ball[bi];
	if (seg?.kind !== "hold" || seg.pid !== pid || seg.style === "hold") {
		return "R";
	}
	const beat =
		seg.style === "cross" ? crossMoveAt(tl, seg, t) : bounceOf(tl, bi, t);
	return beat.hand;
};
// Up on the man with the ball, the hand on the ball's side is down at it
// and the other up - his right hand the ball on the defender's left - and
// they trade, a beat behind, when it goes across (see the guard loop: 0 his
// left down, 0.5 his right).
const GUARD_SAMPLES = 12;
// Up on an inbounder, his arms waving (an act of its own): from where his
// hands were on the ball before it to where they are after, waving about as
// long as it lasts in between - never both arms swapped over in a frame as
// it starts or ends.
const guardWave = (tl: CourtTimeline, act: Act, u: number): number => {
	const a = ANIMS.guard;
	const cycles =
		((act.t1 - act.t0) / 1000) * (a.kind === "loop" ? a.fps / a.n : 1);
	const at = (t: number) => {
		const seg = ballSegAt(tl, t);
		return seg?.kind === "hold" ? guardHands(tl, seg.pid, t) : 0;
	};
	const from = at(act.t0);
	const to = at(act.t1);
	let way = to - from + Math.round(cycles - (to - from));
	if (way < 0) {
		way += 1;
	}
	return from + u * way;
};
const guardHands = (tl: CourtTimeline, man: number, t: number): number => {
	// How much of the last little while it has been in his left - eased, so
	// the hands go across together and smoothly, never in jumps.
	let left = 0;
	for (let i = 0; i < GUARD_SAMPLES; i++) {
		left += ballHand(tl, man, t - 110 - i * 20) === "L" ? 1 : 0;
	}
	return smooth01(left / GUARD_SAMPLES) * 0.5;
};

// How much of the way he is going is across the way he faces (0 straight
// ahead or back, 1 square to his side).
// Whether a slide goes across the way he faces (push steps) rather than
// toward or away from it (drop steps): decided for the whole run, by how he
// faces halfway along it, so his feet never switch from one to the other
// mid-stride.
const sidewaysRuns = new MoveMemo<boolean>();
const sideways = (tl: CourtTimeline, tr: Track, run: Run): boolean => {
	let s = sidewaysRuns.get(run.mv);
	if (s === undefined) {
		const dx = run.mv.to.x - run.mv.from.x;
		const dy = run.mv.to.y - run.mv.from.y;
		const d = Math.hypot(dx, dy);
		if (d < 0.05) {
			s = false;
		} else {
			const yaw = yawAt(tl, tr, (run.s0 + run.s1) / 2);
			s = Math.abs(Math.cos(yaw) * dy - Math.sin(yaw) * dx) / d > 0.6;
		}
		sidewaysRuns.set(run.mv, s);
	}
	return s;
};

// Whether a run takes him the way his back faces, by how he faces halfway
// along it: once a run.
const givingGrounds = new MoveMemo<boolean>();
const givingGround = (tl: CourtTimeline, tr: Track, run: Run): boolean => {
	let g = givingGrounds.get(run.mv);
	if (g === undefined) {
		const yaw = yawAt(tl, tr, (run.s0 + run.s1) / 2);
		g =
			(run.mv.to.x - run.mv.from.x) * Math.cos(yaw) +
				(run.mv.to.y - run.mv.from.y) * Math.sin(yaw) <
			0;
		givingGrounds.set(run.mv, g);
	}
	return g;
};

// Up on the ball, now and then he pokes at it - a quick swipe that gets
// nothing - with the hand on its side as he starts it. Never the moment he
// has got there.
const SWIPE_EVERY = 2600;
const SWIPE_MS = 420;
const SWIPE_SHARE = 0.09;
const swipeAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	man: number,
): { anim: AnimName; phase: number; mirror?: boolean } | undefined => {
	const k = Math.floor(t / SWIPE_EVERY);
	if (hash01(tr.pid + 7, k) >= SWIPE_SHARE) {
		return undefined;
	}
	const start =
		k * SWIPE_EVERY + hash01(tr.pid + 3, k) * (SWIPE_EVERY - SWIPE_MS);
	if (t < start || t >= start + SWIPE_MS) {
		return undefined;
	}
	if (runBefore(tr, start) >= 0 && stoodSpan(tl, tr, start)[0] > start - 400) {
		return undefined;
	}
	return {
		anim: ownWay("poke", tr.pid, start),
		phase: (t - start) / SWIPE_MS,
		mirror: ballHand(tl, man, start) === "R",
	};
};

// What his body is doing at t - the move he makes, how far through it, the
// ball in his hands and his dribble - apart from where he is and which way
// he faces.
type Doing = {
	anim: AnimName;
	phase: number;
	z: number;
	mirror?: boolean;
	dunk?: PlayerState["dunk"];
	tap?: PlayerState["tap"];
	aim?: number;
	catching?: number;
	reach?: number;
	holding: boolean;
	grip?: number;
	gripFrom?: GripFrom;
	dribble?: number;
	dribbleHand?: Hand;
	dribbleFrom?: Hand;
	dribbleBy?: DribbleMove;
	tight?: number;
	ready?: number;
	open?: number;
	bounceTo?: BounceSpot;
	lift?: number;
	high?: number;
	round?: readonly [number, number];
	inHand?: InHand;
	low?: number;
	calm?: number;
	flair?: number;
	stride?: Stride;
	target?: number;
	// Stepping over off a man (not a shuffle he set off on).
	aside?: true;
	// Pulling up, or stood a moment between runs: his foot up off the floor
	// come down (see footDown).
	down?: number;
	stepLen?: [number, number];
	drive?: number;
	bank?: number;
	// On the strides of one of his runs - his legs, or under whatever his
	// arms are doing, his stride's: which, and when on it (in a moment's
	// stand between it and the next, its end).
	gait?: { k: number; at: number };
	// His act's own keys this time, in place of its anim's: a finish at the
	// rim played from film (see moves/finish.ts).
	keys?: ActKeys;
};
// Eased aside off a man fast enough that he steps over (feet a second) - and
// once he is stepping, a moment's slowing between one push and the next
// doesn't stand him up for a frame or two. (Whether a slowing is that short
// is asked on a grid, so it comes out the same all through it - never on
// and off frame to frame.)
const STEP_FTPS = 1;
const STEP_GRID = 50;
const STEP_HOLD_MS = 150;
const fastAsideAt = (tr: Track, t: number): boolean => {
	asideAt(tr, t);
	return asideV > STEP_FTPS;
};
const steppingAt = (tr: Track, t: number): boolean => {
	if (!tr.nudges && !tr.sep) {
		return false;
	}
	if (fastAsideAt(tr, t)) {
		return true;
	}
	const g = Math.floor(t / STEP_GRID) * STEP_GRID;
	let last = g;
	while (last > g - STEP_HOLD_MS && !fastAsideAt(tr, last)) {
		last -= STEP_GRID;
	}
	if (!(last > g - STEP_HOLD_MS)) {
		return false;
	}
	for (
		let next = g + STEP_GRID;
		next <= last + STEP_HOLD_MS;
		next += STEP_GRID
	) {
		if (fastAsideAt(tr, next)) {
			return true;
		}
	}
	return false;
};
// Stood watching - arms folded, hands on his hips - he doesn't glide off in
// it: once he is on his way somewhere, he walks there.
const STANDING = new Set<AnimName>([
	"crossed",
	"hips",
	"stretch",
	"shakeOut",
	"shortsTug",
	"soleWipe",
	"crouch",
	"laneSet",
	"laneSetUp",
	"laneSetHips",
	"flex",
	"fistPump",
	"armsWide",
	"skyPoint",
	"tooSmall",
	"raiseRoof",
	"roar",
	"roarUp",
	"chestPound",
	"jerseyTug",
	"celebrate",
	"celebrateBoth",
	"protest",
	"protestUp",
	"protestShrug",
	"protestArm",
	"point",
	"thanks",
	"thanksBoth",
	"direct",
	"waveBall",
	"clap",
	"talk",
	"plead",
	"interview",
]);
// How his feet go on a run at t: the gait for its pace, and how far through
// his strides he is.
// (Not yet round to the way he is going - opening up out of a backpedal,
// say - he backpedals on until his hips come round past this far off it,
// rather than run forward with his back to where he goes.)
const OPEN_UP = (110 * Math.PI) / 180;
// (And turning round into one - dropping back off a jog, say - he runs on
// the way he faces until his back comes round past this far off it, rather
// than backpedal while he goes the way he faces.)
const TURN_ROUND = (70 * Math.PI) / 180;
// (Setting off, he turns as he goes if he is round within this long, ms.)
const SET_OFF_TURN_MS = 150;
// (How long either side it has to hold, ms: a backpedal only when he is
// turned for a moment, not a dip down into one for a frame and back up.)
const GAIT_HOLD = 45;
// (The new possession sim's men going backward up on their feet - not in
// their stance - at a walk, or at no more than a walk's pace off a jog or a
// run: walking backward, not dropped into a defender's backpedal, arms out,
// for a step or two. Feet a second, over BACK_PACE_DT ms either side - not
// off one quick run of a tenth of a second, down into a backpedal and
// straight back up out of it - and held across his runs as his gaits are,
// GAIT_BAND either side of it: see heldPace. And not up out of his stance
// going back - rising out of it into a run, his man gone by him: his steps
// back are his backpedal still - not stood up for a step or two walking
// backward on his way from the one to the other (see offStance).)
const BACK_WALK_FTPS = 8.5;
const BACK_PACE_DT = 350;
const backWalks = (
	tl: CourtTimeline,
	tr: Track,
	run: Run,
	anim: AnimName,
): boolean =>
	(anim === "walk" ||
		anim === "drift" ||
		((anim === "jog" || anim === "run") && slowBack(tr, run))) &&
	!offStance(tl, tr, run);
// (Whether this run is one of a stretch, joined end to end, up on his feet
// at a walking-backward pace straight off runs down in his stance - and the
// stretch shorter than STANCE_LEAST: he goes on up into something else, a
// run, a quicker backpedal. Longer, he has stood up and walks backward.)
const offStances = new MoveMemo<boolean>();
const offStance = (tl: CourtTimeline, tr: Track, run: Run): boolean => {
	let off = offStances.get(run.mv);
	if (off === undefined) {
		off = false;
		let k = runBefore(tr, run.mv.t0);
		while (k > 0 && runMoveOr(tr, k) !== run.mv) {
			k -= 1;
		}
		if (runMoveOr(tr, k) === run.mv) {
			const joined = (j: number) =>
				runT0(tr, j + 1) - runT1(tr, j) <= STANCE_GAP;
			const paceAt = (j: number) =>
				heldPace(tl, tr, j === k ? run : runOf(tr, j));
			// (Up, at a walking-backward pace - as backWalks has it.)
			const slow = (j: number) => {
				const p = paceAt(j);
				return (
					p === "walk" ||
					p === "drift" ||
					((p === "jog" || p === "run") &&
						slowBack(tr, j === k ? run : runOf(tr, j)))
				);
			};
			let a = k;
			while (a > 0 && joined(a - 1) && slow(a - 1)) {
				a -= 1;
			}
			if (a > 0 && joined(a - 1) && LOW_PACE.has(paceAt(a - 1))) {
				let b = k;
				while (b + 1 < runCount(tr) && joined(b) && slow(b + 1)) {
					b += 1;
				}
				off = runT1(tr, b) - runT0(tr, a) < STANCE_LEAST;
			}
		}
		offStances.set(run.mv, off);
	}
	return off;
};
const slowBacks = new MoveMemo<boolean>();
const slowBack = (tr: Track, run: Run, depth = 0): boolean => {
	let slow = slowBacks.get(run.mv);
	if (slow === undefined) {
		const v = pacedOver(tr, (run.s0 + run.s1) / 2, BACK_PACE_DT);
		if (v <= BACK_WALK_FTPS - GAIT_BAND || v > BACK_WALK_FTPS + GAIT_BAND) {
			slow = v <= BACK_WALK_FTPS;
		} else {
			let k = runBefore(tr, run.mv.t0);
			while (k > 0 && runMoveOr(tr, k) !== run.mv) {
				k -= 1;
			}
			slow =
				runMoveOr(tr, k) === run.mv &&
				k > 0 &&
				depth < GAIT_BACK &&
				run.mv.t0 - runT1(tr, k - 1) <= STANCE_GAP
					? slowBack(tr, runOf(tr, k - 1), depth + 1)
					: v <= BACK_WALK_FTPS;
		}
		slowBacks.set(run.mv, slow);
	}
	return slow;
};
const FORWARD = new Set<AnimName>([
	"walk",
	"jog",
	"run",
	"sprint",
	"dribble",
	"dribbleWalk",
]);
// How far round he is turned off the way he goes, `heading`, at `when`
// (radians). (See shownSteps.)
const offWay = (
	tl: CourtTimeline,
	tr: Track,
	heading: number,
	when: number,
): number => Math.abs(wrapAngle(yawAt(tl, tr, when) - heading));
// The steps he shows on a run at t: its own - or, turned far enough from
// the way he goes, a backpedal; or, round far enough, forward again. (The
// new possession sim's men: the way his feet go at t - see ownSteps.)
const shownSteps = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	run: Run,
	t: number,
	anim: AnimName,
): AnimName => {
	const own = tl.gaits?.has(tr.pid) === true;
	if (!own && !FORWARD.has(anim) && anim !== "back") {
		return anim;
	}
	const here = spotAt(tr, t);
	if (!here.moving || here.hx * here.hx + here.hy * here.hy <= 1e-6) {
		return anim;
	}
	if (own) {
		return ownSteps(tl, tr, run, t);
	}
	// (Turned that far from the way he goes for a moment either side, not
	// just in passing - a wobble as one run gives way to the next is no
	// backpedal for a frame.) The way he really goes, carried along by
	// something other than his run (see carriedHeading).
	const carried = carriedHeading(tr, t);
	const heading =
		carried !== undefined &&
		Math.abs(wrapAngle(carried - yawAt(tl, tr, t))) < CARRIED_FACING
			? carried
			: Math.atan2(here.hy, here.hx);
	const off0 = offWay(tl, tr, heading, t);
	let off = off0;
	if (
		(anim !== "back" && off0 > OPEN_UP) ||
		(anim === "back" && off0 < TURN_ROUND)
	) {
		const pick = anim === "back" ? Math.max : Math.min;
		off = pick(
			off0,
			offWay(tl, tr, heading, t - GAIT_HOLD),
			offWay(tl, tr, heading, t + GAIT_HOLD),
		);
	}
	if (
		anim !== "back" &&
		off > OPEN_UP &&
		// (Setting off with his back still to the way he goes, and round to
		// it within a moment, he turns as he goes - not a backpedal for a
		// sliver of a step, and his legs thrown from the one to the other as
		// he comes round.)
		!(
			t - run.mv.t0 < SET_OFF_TURN_MS &&
			offWay(
				tl,
				tr,
				heading,
				Math.min(run.mv.t1, run.mv.t0 + SET_OFF_TURN_MS),
			) <= OPEN_UP
		)
	) {
		return "back";
	}
	if (anim === "back" && off < TURN_ROUND) {
		const ahead = paceAnim(tl, tr, run);
		return FORWARD.has(ahead) ? ahead : "slide";
	}
	return anim;
};
// HOW HIS FEET GO (the new possession sim's men): his pace (see heldPace)
// stepped the way he goes against the way he faces at t (see stepWayAt) -
// forward, across (push steps) or back - one way at a time, held: the same
// for the run as a whole (see stepsOf) and moment to moment along it.
// Down in his stance: a slide stepping up, push steps across, drop steps
// back. Up on his feet: his gait forward, push steps across (not a walk or
// a jog with his legs twisted round under him - a help defender sliding
// over with his eyes on the ball, his feet stepping out and closing,
// pointing the way he faces: see footsteps.ts SLIDE_OFF), walking
// backward going back at a walk's pace, a backpedal quicker.
const ownSteps = (
	tl: CourtTimeline,
	tr: Track,
	run: Run,
	t: number,
): AnimName => {
	const pace = heldPace(tl, tr, run);
	switch (pace) {
		case "slide":
		case "shuffle":
		case "back": {
			const way = stepWayAt(tl, tr, t);
			return way === ACROSS ? "shuffle" : way === BACK ? "back" : "slide";
		}
		case "walk":
		case "jog":
		case "run":
		case "sprint":
		case "drift": {
			const way = stepWayAt(tl, tr, t);
			return way === BACK
				? backWalks(tl, tr, run, pace)
					? "backWalk"
					: "back"
				: way === ACROSS
					? "sideStep"
					: pace;
		}
		// (Backing it out, squared up: dribbling back.)
		case "dribble":
		case "dribbleWalk":
			return stepWayAt(tl, tr, t) === BACK ? "back" : pace;
		default:
			return pace;
	}
};
// WHICH WAY HIS FEET GO (the new possession sim's men): forward, across or
// back, from the way he goes against the way he faces (`off`) - read every
// WAY_GRID ms, over WAY_DT either side - and taken up only for a stretch of
// it at least WAY_HOLD long: a moment the other way (a look round at the
// ball, the path wavering at a walk's pace) is not a few frames of walking
// backward, or of push steps, in the middle of his walk. Taken up as the
// stretch starts, held to the next such stretch - however long that is in
// coming: on the move a while with no way of his own for long (his path
// wavering about an edge between two, a moment the one way and a moment
// the other), he keeps to the one he had, not over to whichever he went
// last and back. A reading near an edge - within WAY_BAND of it - or stood
// (under WAY_STILL feet a second) is neither, and breaks nothing; stood
// longer than WAY_GAP ends the stretch. Set off from such a stand, his feet
// go the way he takes up next: he turns into his run as he goes, his hips
// coming round to it - not a few push steps, or a step or two backward, the
// way he went before he stopped or the way his hips are still turned.
// (Across only under SLIDE_UNDER feet a second: quicker, he has opened up
// and runs - forward or back, either side of square.)
const FWD = 1;
const ACROSS = 2;
const BACK = 3;
type StepWay = 0 | typeof FWD | typeof ACROSS | typeof BACK;
// (A reading of him stood: neither way, as one near an edge is.)
const STOOD_WAY = 4;
type WayReading = StepWay | typeof STOOD_WAY;
const noWay = (r: WayReading) => r === 0 || r === STOOD_WAY;
const WAY_GRID = 50;
const WAY_DT = 150;
const WAY_STILL = 1;
const WAY_HOLD = 400;
const WAY_GAP = 300;
// (How far back to look at a time for the last stretch he took up - and on,
// for the next - ms; and how many times that far back, at most, before the
// way he went last stands for it.)
const WAY_SCAN = 3000;
const WAY_DEPTH = 10;
const WAY_BAND = (10 * Math.PI) / 180;
// (Across from SLIDE_OFF's first edge; back from this far round.)
const WAY_BACK = (120 * Math.PI) / 180;
// (Stretches of readings kept, played on the page - see beatGrid.ts.)
const WAY_KEEP = 4;
const wayReads = new WeakMap<Track, BeatGrid>();
const wayHeld = new WeakMap<Track, BeatGrid>();
const wayRead = (tl: CourtTimeline, tr: Track, g: number): WayReading => {
	let memo = wayReads.get(tr);
	if (!memo) {
		memo = new BeatGrid(1, WAY_KEEP, true);
		wayReads.set(tr, memo);
	}
	const had = memo.get(g);
	if (!Number.isNaN(had)) {
		return had as WayReading;
	}
	let r: WayReading = STOOD_WAY;
	{
		const t = g * WAY_GRID;
		whereAt(tr, t - WAY_DT);
		const ax = wX;
		const ay = wY;
		whereAt(tr, t + WAY_DT);
		const dx = wX - ax;
		const dy = wY - ay;
		const v = Math.hypot(dx, dy) / ((2 * WAY_DT) / 1000);
		if (v >= WAY_STILL) {
			const off = Math.abs(wrapAngle(Math.atan2(dy, dx) - yawAt(tl, tr, t)));
			const [e1, e2] =
				v < SLIDE_UNDER ? [SLIDE_OFF[0], WAY_BACK] : [Math.PI / 2, Math.PI / 2];
			r =
				off < e1 - WAY_BAND
					? FWD
					: off > e2 + WAY_BAND
						? BACK
						: off > e1 + WAY_BAND && off < e2 - WAY_BAND
							? ACROSS
							: 0;
		}
		memo.set(g, 0, r);
	}
	return r;
};
// (From reading i on the way `z` goes - over readings that are neither,
// no more than WAY_GAP's worth in a row - to the last reading it is, as far
// as `most` readings on.)
const wayReach = (
	tl: CourtTimeline,
	tr: Track,
	i: number,
	dir: 1 | -1,
	z: StepWay,
	most: number,
) => {
	const gap = WAY_GAP / WAY_GRID;
	let last = i;
	let none = 0;
	for (let j = i + dir; Math.abs(j - i) <= most; j += dir) {
		const r = wayRead(tl, tr, j);
		if (r === z) {
			last = j;
			none = 0;
		} else if (!noWay(r) || ++none > gap) {
			break;
		}
	}
	return last;
};
const stepWayAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	depth = 0,
): StepWay => {
	const g = Math.round(t / WAY_GRID);
	let memo = wayHeld.get(tr);
	if (!memo) {
		memo = new BeatGrid(1, WAY_KEEP, true);
		wayHeld.set(tr, memo);
	}
	const had = memo.get(g);
	if (!Number.isNaN(had)) {
		return had as StepWay;
	}
	let way: StepWay;
	const need = WAY_HOLD / WAY_GRID;
	const gap = WAY_GAP / WAY_GRID;
	let first: StepWay = 0;
	let i = g;
	// (Back to a time on a grid WAY_SCAN apart, at least WAY_SCAN back: the
	// moments either side of it share the way he held there, worked out once.)
	const span = WAY_SCAN / WAY_GRID;
	const lo = Math.floor((g - span) / span) * span;
	// (Readings of him stood one after another, back from the last of his
	// way, and whether they came to more than `gap`: a stand.)
	let still = 0;
	let stood = false;
	way = 0;
	while (i >= lo) {
		let z = wayRead(tl, tr, i);
		while (noWay(z) && i > lo) {
			still = z === STOOD_WAY ? still + 1 : 0;
			stood ||= still > gap;
			i -= 1;
			z = wayRead(tl, tr, i);
		}
		if (noWay(z)) {
			break;
		}
		still = 0;
		first ||= z;
		const b = wayReach(tl, tr, i, 1, z, need);
		const a = wayReach(tl, tr, i, -1, z, need - (b - i));
		if (b - a >= need) {
			way = z;
			break;
		}
		i = a - 1;
	}
	// (No stretch in all that: as he had it then.)
	if (way === 0 && i <= lo && lo > 0 && depth < WAY_DEPTH) {
		way = stepWayAt(tl, tr, lo * WAY_GRID, depth + 1);
	}
	// (The last he took up was before he stood - or there was none: the next,
	// on from here until he stands again, if he takes one up.)
	if (way === 0 || stood) {
		let none = 0;
		for (let j = g + 1; j <= g + WAY_SCAN / WAY_GRID; j++) {
			const z = wayRead(tl, tr, j);
			if (noWay(z)) {
				none = z === STOOD_WAY ? none + 1 : 0;
				if (none > gap) {
					break;
				}
				continue;
			}
			none = 0;
			const b = wayReach(tl, tr, j, 1, z, need);
			if (b - j >= need) {
				way = z;
				break;
			}
			j = b;
		}
	}
	// (Nothing taken up yet: the way he goes now, or forward.)
	if (way === 0) {
		way = first || FWD;
	}
	memo.set(g, 0, way);
	return way;
};
// The steps a run ends on (see stridesAt), worked out once - and, like
// the turns, forgotten when where men are is changed after the fact.
const endSteps = new WeakMap<Track, AnimName[]>();
const endStepsOf = (
	tl: CourtTimeline,
	tr: Track,
	j: number,
	run: Run,
): AnimName => {
	let memo = endSteps.get(tr);
	if (!memo) {
		memo = [];
		endSteps.set(tr, memo);
	}
	return (memo[j] ??= shownSteps(
		tl,
		tr,
		j,
		run,
		run.mv.t1 - 1,
		stepsOf(tl, tr, run),
	));
};
const gaitOf = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	run: Run,
	t: number,
): { anim: AnimName; phase: number; len?: [number, number] } => {
	const anim = stepsOf(tl, tr, run);
	const { ph: phase, len: own } = stridesAt(tl, tr, k, run, t);
	const shown = shownSteps(tl, tr, k, run, t, anim);
	// (Short steps, slow - see shortSteps. On the other gait's, each as long
	// in feet.)
	const most = tl.gaits?.has(tr.pid) ? lenMost(shown) : 1;
	const len: [number, number] =
		shown === anim
			? own
			: [lenIn(own[0], most, anim, shown), lenIn(own[1], most, anim, shown)];
	const short = len[0] !== 1 || len[1] !== 1;
	// (At the other gait's stride, so his feet stay planted - over this run
	// only: where it starts, his feet are where the one before left them.)
	const out: { anim: AnimName; phase: number; len?: [number, number] } = {
		anim: shown,
		phase:
			shown === anim
				? phase
				: phase + alongRun(run, t) * (1 / strideOf(shown) - 1 / strideOf(anim)),
	};
	if (short) {
		out.len = len;
	}
	return out;
};
// (A step as long in feet at another stride - `a`'s laid at `b`'s - no
// shorter than LEN_MIN, no longer than `most`.)
const lenIn = (len: number, most: number, a: AnimName, b: AnimName) =>
	Math.min(most, Math.max(LEN_MIN, (len * strideOf(a)) / strideOf(b)));
// UP ON THE BALL: this near the man with it, and still in front of him -
// nearer the rim he goes at than he is - at no more than a slide's pace, a
// defender stays down in his stance through every step: across with him,
// stepping up, giving ground (see stepsOf). Not up out of it on a run, a jog
// or a walk alongside him, his legs running one way under him and his eyes
// the other: only beaten, behind him, does he turn and run. (Asked halfway
// along a run, once a run.)
const ON_BALL_FT = 8;
const onBallRuns = new MoveMemo<boolean>();
const upOnBall = (tl: CourtTimeline, tr: Track, run: Run): boolean => {
	let on = onBallRuns.get(run.mv);
	if (on === undefined) {
		on = false;
		const t = (run.s0 + run.s1) / 2;
		const seg = ballSegAt(tl, t);
		const v = Math.max(shapeOf(run).vc, run.v0, run.v1);
		const them = seg?.kind === "hold" ? tl.tracks.get(seg.pid) : undefined;
		if (them && them.team !== tr.team && v <= SLIDE_FTPS) {
			const B = floorSpotOf(them, t);
			const D = floorSpotOf(tr, t);
			if (B && D && Math.hypot(B.x - D.x, B.y - D.y) <= ON_BALL_FT) {
				const rim = rimXAt(tl, them.team, t);
				on =
					Math.hypot(D.x - rim, D.y - COURT_H / 2) <
					Math.hypot(B.x - rim, B.y - COURT_H / 2);
			}
		}
		onBallRuns.set(run.mv, on);
	}
	return on;
};

// The pace he goes at, as his legs go at it - up on the ball, a slide.
const paceAnim = (tl: CourtTimeline, tr: Track, run: Run): AnimName => {
	const own = runAnim(tl, tr, run);
	return (own === "run" || own === "jog" || own === "walk") &&
		upOnBall(tl, tr, run)
		? "slide"
		: own;
};

// HIS STANCE HELD (the new possession sim's men): down in his stance -
// sliding with his man - for less than STANCE_LEAST ms between runs up on
// his feet either side, he stays up on his feet through it, at his pace. A
// man gets down into his stance and back up over the best part of a second,
// not for a moment and straight back up: his arms flung out, his feet
// spread and his trunk down over them, and up again, is a flinch. And the
// other way about: up out of it for less than that between runs down in it
// either side - his man a step further off for a moment, his pace a touch
// past a slide's - he stays down in it, as long as a slide can go that
// quick. (Down only to a stance he holds a while either side; in and out of
// it every few tenths of a second, holding neither, he is up on his feet.)
const STANCE_LEAST = 700;
const STANCE_GAP = 60;
const PACE_LEAST = 150;
const DRIBBLE_PACE = new Set<AnimName>(["dribble", "dribbleWalk"]);
const LOW_PACE = new Set<AnimName>(["slide", "shuffle", "back"]);
const UP_PACE = new Set<AnimName>(["walk", "jog", "run", "sprint", "drift"]);
const heldPaces = new MoveMemo<AnimName>();
const rawPaces = new MoveMemo<AnimName>();
// HIS GAIT HELD (the new possession sim's men): up from a walk to a jog, or a
// jog to a run, only once his pace is GAIT_BAND (ft/s) past where the one
// gives way to the other - and back down only once it is that far under it.
// His pace read a tenth of a second at a time wavers a little either side of
// the line as he goes along at it, and a man going at about that pace does
// not walk three steps, jog two and walk again - his arms, his trunk and the
// spring in his steps changing every second. (Carried over his runs before
// this one, back no further than GAIT_BACK of them, joined end to end.)
const GAIT_BAND = 1;
const GAIT_BACK = 12;
const steadyPaces = new MoveMemo<AnimName>();
const heldPace = (tl: CourtTimeline, tr: Track, run: Run): AnimName => {
	const own = tl.gaits?.get(tr.pid);
	if (!own) {
		return paceAnim(tl, tr, run);
	}
	let got = steadyPaces.get(run.mv);
	if (got !== undefined) {
		return got;
	}
	let k = runBefore(tr, run.mv.t0);
	while (k > 0 && runMoveOr(tr, k) !== run.mv) {
		k -= 1;
	}
	got = keptPace(tl, tr, run);
	if (runMoveOr(tr, k) === run.mv && ladderOf(got) !== undefined) {
		let a = k;
		while (
			a > 0 &&
			k - a < GAIT_BACK &&
			runT0(tr, a) - runT1(tr, a - 1) <= STANCE_GAP
		) {
			a -= 1;
		}
		let prev: AnimName | undefined;
		for (let j = a; j <= k; j++) {
			const r = j === k ? run : runOf(tr, j);
			const g = j === k ? got : keptPace(tl, tr, r);
			prev = prev === undefined ? g : banded(own, prev, g, paceOf(tr, r));
		}
		got = prev ?? got;
	}
	steadyPaces.set(run.mv, got);
	return got;
};
// (From gait `was` to `now` at pace v: only as far as v is GAIT_BAND past
// the line. Up on his feet his gaits are one ladder - walk, jog, run,
// sprint - and his dribble another: walking it, attacking it.)
const DRIBBLES: AnimName[] = ["dribbleWalk", "dribble"];
const ladderOf = (a: AnimName): AnimName[] | undefined =>
	OWN_GAITS.includes(a)
		? OWN_GAITS
		: DRIBBLES.includes(a)
			? DRIBBLES
			: undefined;
const banded = (
	own: OwnGait,
	was: AnimName,
	now: AnimName,
	v: number,
): AnimName => {
	const L = ladderOf(now);
	if (!L || ladderOf(was) !== L || was === now) {
		return now;
	}
	const ip = L.indexOf(was);
	const ig = L.indexOf(now);
	const at = Math.max(0, ig > ip ? v - GAIT_BAND : v + GAIT_BAND);
	const c = L.indexOf(
		L === DRIBBLES
			? at > DRIBBLE_WALK_FTPS
				? "dribble"
				: "dribbleWalk"
			: ownGaitFor(at, own, "walk"),
	);
	return L[
		ig > ip ? Math.max(ip, Math.min(ig, c)) : Math.min(ip, Math.max(ig, c))
	]!;
};
// (His pace on a run, as runAnim reads it.)
const paceOf = (tr: Track, run: Run): number => {
	const shape = shapeOf(run);
	const v =
		shape.T - shape.ta - shape.td >= shape.T / 2
			? shape.vc
			: Math.max(shape.vc, run.v0, run.v1);
	return Math.max(v, groundSpeed(tr, run));
};
const keptPace = (tl: CourtTimeline, tr: Track, run: Run): AnimName => {
	const own = tl.gaits?.get(tr.pid);
	if (!own) {
		return paceAnim(tl, tr, run);
	}
	let got = heldPaces.get(run.mv);
	if (got === undefined) {
		got = heldPaceOf(tl, tr, run, own);
		heldPaces.set(run.mv, got);
	}
	return got;
};
// (Up on his feet, or on his dribble; down in his stance, or up.)
const kin = (x: AnimName) => (UP_PACE.has(x) ? 1 : DRIBBLE_PACE.has(x) ? 2 : 0);
const stance = (x: AnimName) => (LOW_PACE.has(x) ? 1 : UP_PACE.has(x) ? 2 : 0);
// (Worked out the first time it is asked of a run - see keptPace -, apart:
// what it works it out with made only then, not each time it is asked.)
const heldPaceOf = (
	tl: CourtTimeline,
	tr: Track,
	run: Run,
	own: OwnGait,
): AnimName => {
	let k = runBefore(tr, run.mv.t0);
	while (k > 0 && runMoveOr(tr, k) !== run.mv) {
		k -= 1;
	}
	const raw = (j: number) => {
		const mv = runMove(tr, j);
		let p = rawPaces.get(mv);
		if (p === undefined) {
			p = paceAnim(tl, tr, mv === run.mv ? run : runOf(tr, j));
			rawPaces.set(mv, p);
		}
		return p;
	};
	let got = runMoveOr(tr, k) === run.mv ? raw(k) : paceAnim(tl, tr, run);
	const joined = (j: number) => runT0(tr, j + 1) - runT1(tr, j) <= STANCE_GAP;
	// (Up on his feet, or on his dribble, a pace for less than PACE_LEAST
	// between runs at one other such pace either side - a walk for 50 ms
	// at the slow end of a jog - is that pace: not a walk's legs for
	// three frames.)
	if (kin(got) > 0 && runMoveOr(tr, k) === run.mv) {
		let a = k;
		let b = k;
		while (a > 0 && joined(a - 1) && raw(a - 1) === got) {
			a -= 1;
		}
		while (b + 1 < runCount(tr) && joined(b) && raw(b + 1) === got) {
			b += 1;
		}
		if (
			runT1(tr, b) - runT0(tr, a) < PACE_LEAST &&
			a > 0 &&
			b + 1 < runCount(tr) &&
			joined(a - 1) &&
			joined(b) &&
			raw(a - 1) === raw(b + 1) &&
			kin(raw(a - 1)) === kin(got)
		) {
			got = raw(a - 1);
		}
	}
	const sk = stance(got);
	if (!(sk > 0 && stance(raw(k)) === sk && runMoveOr(tr, k) === run.mv)) {
		return got;
	}
	const held = (a: number, b: number) =>
		runT1(tr, b) - runT0(tr, a) >= STANCE_LEAST;
	// (Down in his stance, or up on his feet: the runs either side of j
	// the same, joined end to end - no further than makes a stretch held:
	// all that is asked of it. Followed right to its ends from every run of
	// it, a man up on his feet the length of the floor was gone through over
	// and over.)
	const stretchOf = (j: number): [number, number] => {
		const s = stance(raw(j));
		let a = j;
		let b = j;
		while (a > 0 && !held(a, b) && joined(a - 1) && stance(raw(a - 1)) === s) {
			a -= 1;
		}
		while (
			b + 1 < runCount(tr) &&
			!held(a, b) &&
			joined(b) &&
			stance(raw(b + 1)) === s
		) {
			b += 1;
		}
		return [a, b];
	};
	const [a, b] = stretchOf(k);
	const other = 3 - sk;
	if (
		!held(a, b) &&
		a > 0 &&
		b + 1 < runCount(tr) &&
		joined(a - 1) &&
		joined(b) &&
		stance(raw(a - 1)) === other &&
		stance(raw(b + 1)) === other
	) {
		const before = stretchOf(a - 1);
		const after = stretchOf(b + 1);
		const by = held(...before)
			? a - 1
			: held(...after)
				? b + 1
				: other === 2
					? a - 1
					: -1;
		if (by >= 0) {
			// (His pace on this run, and the quickest of the stretch: none
			// of it past what a slide can go, to stay down through it.)
			const quick = (j: number) => {
				const r = j === k ? run : runOf(tr, j);
				const sh = shapeOf(r);
				return Math.max(sh.vc, r.v0, r.v1, groundSpeed(tr, r));
			};
			if (other === 2) {
				got = ownGaitFor(quick(k), own, "walk");
			} else {
				let most = 0;
				for (let j = a; j <= b; j++) {
					most = Math.max(most, quick(j));
				}
				if (most <= SLIDE_FTPS + GAIT_BAND) {
					got = raw(by);
				}
			}
		}
	}
	return got;
};

// The steps he takes on a run.
const stepsOf = (tl: CourtTimeline, tr: Track, run: Run): AnimName => {
	// (The new possession sim's men: as his feet go halfway along it - see
	// ownSteps.)
	if (tl.gaits?.has(tr.pid)) {
		return ownSteps(tl, tr, run, (run.s0 + run.s1) / 2);
	}
	const anim = paceAnim(tl, tr, run);
	// Sliding with his man - or shuffling a step or two: push steps when he
	// goes across the way he faces, drop steps when he gives ground, short
	// steps up when he steps up.
	if (anim === "slide" || anim === "shuffle") {
		return sideways(tl, tr, run)
			? "shuffle"
			: givingGround(tl, tr, run)
				? "back"
				: "slide";
	}
	// Drifting along the arc square to the ball, the same: push steps, not a
	// run with his legs turned only so far under him and his feet sliding
	// the rest of the way.
	if (anim === "drift" && sideways(tl, tr, run)) {
		return "sideStep";
	}
	// Going the way his back faces - easing off from the ball while he
	// watches it, or backing out with it squared up to the rim - at no more
	// than a backpedal's pace: he backpedals, not runs forward while he goes
	// backward. (Decided for the whole run, by how he faces halfway along it,
	// so his legs don't switch mid-stride.)
	if (
		(anim === "walk" ||
			anim === "jog" ||
			anim === "run" ||
			anim === "dribble" ||
			anim === "dribbleWalk" ||
			anim === "drift") &&
		backward(tl, tr, run)
	) {
		return "back";
	}
	return anim;
};

// Between two runs with hardly a moment between them, he plants on the last
// stride and goes - he does not stand up into his stance for a frame or two.
const BRIDGE_MS = 220;
const bridgeAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
):
	| {
			anim: AnimName;
			phase: number;
			down: number;
			len?: [number, number];
			gait: { k: number; at: number };
	  }
	| undefined => {
	const k = runBefore(tr, t);
	const m = runMoveOr(tr, k);
	const next = m ? runMoveOr(tr, k + 1) : undefined;
	if (
		!m ||
		!next ||
		t < m.t1 ||
		t >= next.t0 ||
		next.t0 - m.t1 > BRIDGE_MS ||
		Math.hypot(m.to.x - m.from.x, m.to.y - m.from.y) < 0.5
	) {
		return undefined;
	}
	// (Not through a move with the ball: that is all of him.)
	const seg = ballSegAt(tl, t);
	if (seg?.kind === "hold" && seg.pid === tr.pid && seg.style === "cross") {
		return undefined;
	}
	const run = runOf(tr, k);
	// (On the steps he was taking as it ended - a backpedal, say, not
	// whatever stopped dead reads as - the ones the next run's strides
	// count on from: see stridesAt.)
	const at = Math.min(t, run.s1, run.mv.t1 - 1);
	const g = gaitOf(tl, tr, k, run, at);
	return ANIMS[g.anim].kind === "cycle"
		? {
				...g,
				down: footDownAt(tr, k, at),
				gait: { k, at },
			}
		: undefined;
};
// Pulling up to a stop, over the last of it his foot up off the floor comes
// down - and setting off from one, it goes back up into his stride over the
// first of it - rather than hanging in the air while he stands there.
const STOP_STEP_MS = 140;
// (Where one run hands on to the next, as the two of them go through it
// together: not planted at the end of the one and up in his stride at the
// start of the other.)
// (And the stop he is pulling up to may be a run or two on: the last of a
// pull-up is laid as runs of its own, a step's time or less each - taken
// as it came, his foot would hang up in his stride and then drop to the
// floor in a frame as the last of them began. The same setting off.)
const footDownAt = (tr: Track, k: number, t: number): number => {
	const { stop, start } = stopsAbout(tr, k, t, STOP_STEP_MS);
	return Math.max(
		stop === undefined ? 0 : smooth01(1 - (stop.s1 - t) / STOP_STEP_MS),
		start === undefined ? 0 : 1 - smooth01((t - start.s0) / STOP_STEP_MS),
	);
};
// (One run handing on to the next: where it ends, the next begins.)
const runsMeet = (a: Run, b: Run) => Math.abs(a.s1 - b.s0) <= 1;
// The run he pulls up to a stop at the end of, and the one he set off from
// a stop at the start of, round t: this run's own ends - or, his pace
// across a join still a stop's (a run handing on to one going on at more
// is no stop), on over the runs it hands on through as far as `within` (ms)
// of t.
const stopsAbout = (
	tr: Track,
	k: number,
	t: number,
	within: number,
): { stop?: Run; start?: Run } => {
	let stop: Run | undefined;
	for (let j = k; ; j++) {
		const r = runOf(tr, j);
		const next = j + 1 < runCount(tr) ? runOf(tr, j + 1) : undefined;
		const on = next !== undefined && runsMeet(r, next);
		if ((on ? Math.max(r.v1, next.v0) : r.v1) < LEGS_FTPS) {
			stop = r;
			break;
		}
		if (!on || next.s0 - t > within) {
			break;
		}
	}
	let start: Run | undefined;
	for (let j = k; ; j--) {
		const r = runOf(tr, j);
		const prev = j > 0 ? runOf(tr, j - 1) : undefined;
		const on = prev !== undefined && runsMeet(prev, r);
		if ((on ? Math.max(r.v0, prev.v1) : r.v0) < LEGS_FTPS) {
			start = r;
			break;
		}
		if (!on || t - prev.s1 > within) {
			break;
		}
	}
	const out: { stop?: Run; start?: Run } = {};
	if (stop) {
		out.stop = stop;
	}
	if (start) {
		out.start = start;
	}
	return out;
};

// A defender up on the man dribbling, in front of him (feet): from the
// farther, he starts to keep the ball in; by the nearer, it is by his hip.
const TIGHT_FAR = 3.4;
const TIGHT_NEAR = 2.2;
// WORKING HIS MAN. His man in front of him this near (feet: from the
// farther, more so; all of it by the nearer), he is down in his stance,
// leaning in, his other arm up in front of him - not stood up strolling it
// with that arm out loose. (Real handlers off broadcast film, attacking
// their man: knees bent 50 to 65 degrees, leaning in 25 to 35 - ours stood
// half up out of it, 16 to 19, with nobody right up on him; 28 now.)
const READY_FAR = 9;
const READY_NEAR = 5;
// ROOM TO DRIBBLE IN. The nearest of theirs, anywhere round him, this near
// (feet) or nearer, his bounce is kept down by his hip; from there out to
// the farther, it comes up higher and higher, round his waist with nobody
// near him. (NBA tracking, 4,000 dribbles on the move: the top of the
// bounce 3.3 ft with a man within 4 ft of him, 3.5 at 4 to 7, 4.0 at 7 to
// 12, 4.2 farther off - ours was 2.8 whoever was where.)
const OPEN_NEAR = 4.5;
const OPEN_FAR = 11;
// How tight on him his man is, how much he is working him, and how much
// room he has (0 to 1 each).
const frontAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Spot,
): { tight: number; ready: number; open: number; near: number } => {
	// In front of him: the way he is going, or standing, toward the rim.
	// (Working him, either: his man between him and the rim, going across
	// him, is as much in his way.)
	const rx0 = rimXAt(tl, tr.team, t) - here.x;
	const ry0 = COURT_H / 2 - here.y;
	const rn = Math.hypot(rx0, ry0) || 1;
	const rx = rx0 / rn;
	const ry = ry0 / rn;
	let fx = rx;
	let fy = ry;
	if (here.moving && Math.hypot(here.hx, here.hy) > 1e-6) {
		const n = Math.hypot(here.hx, here.hy);
		fx = here.hx / n;
		fy = here.hy / n;
	}
	let tight = 0;
	let ready = 0;
	let near = Infinity;
	for (const o of tl.tracks.values()) {
		if (o.team === tr.team) {
			continue;
		}
		const si = lastFirst(o.shown, t);
		if (si < 0 || !o.shown[si]![1]) {
			continue;
		}
		const p = spotAt(o, t, false);
		const dx = p.x - here.x;
		const dy = p.y - here.y;
		const d = Math.hypot(dx, dy);
		near = Math.min(near, d);
		if (d >= READY_FAR || d < 0.01) {
			continue;
		}
		const front = clamp01(((dx * fx + dy * fy) / d - 0.1) / 0.5);
		tight = Math.max(
			tight,
			clamp01((TIGHT_FAR - d) / (TIGHT_FAR - TIGHT_NEAR)) * front,
		);
		ready = Math.max(
			ready,
			clamp01((READY_FAR - d) / (READY_FAR - READY_NEAR)) *
				Math.max(front, clamp01(((dx * rx + dy * ry) / d - 0.1) / 0.5)),
		);
	}
	return {
		tight,
		ready,
		open: clamp01((near - OPEN_NEAR) / (OPEN_FAR - OPEN_NEAR)),
		near,
	};
};
// (No one in front of him: one for every man, never changed.)
const NO_FRONT: Readonly<{
	tight: number;
	ready: number;
	open: number;
	near: number;
}> = { tight: 0, ready: 0, open: 0, near: Infinity };
// SIDE ON TO HIS MAN. Up on a man in front of him, stood or walking it, a
// man with the ball turns side on to him: all of him round away from the
// man by up to SIDE_MOST (radians) - his hips, his shoulders and his feet
// with them, so the one on his other hand's side is out in front - the
// ball on his far side, his head still on his man (see sideLook). From
// SIDE_FAR in (feet), more so, and all of it by SIDE_NEAR; all of it up to
// SIDE_SLOW (feet a second), none from SIDE_QUICK - on his way by him he
// goes the way he goes (see plannedYaw). Not in a move of his own, nor about
// to pass it, reach with it or pull up into his shot: squared up to that.
// Over to his other hand, he comes round the other way with it. Each
// moment's the mean of the SIDE_EASE either side (ms, more of the nearer):
// into it and out of it, and round from the one side to the other with a
// crossover, over half a second - a run of crossovers rocks him a little,
// not side to side and back with each - never in a frame.
// (NBA handlers sizing a man up off broadcast replays - Harden, Fears,
// Pritchard, LaMelo Ball: side on to a man 3 to 5 ft off, 40 to 60
// degrees, the ball by his back hip; square to him again from about 8 ft.
// Ours, learned plays: a man in front of him within 4.5 ft, stood, his hips
// and his shoulders 8 to 15 degrees round from him - chest to chest.)
const SIDE_MOST = (45 * Math.PI) / 180;
// (His head goes back round on his man no further than this: over his
// shoulder.)
const SIDE_LOOK = (75 * Math.PI) / 180;
// (Turned further round than that off where he would look - going as men on
// film do, his back to it - less and less, as watching the ball: straight
// behind him is over neither shoulder.)
const sideLook = (side: number): number => {
	const s = wrapAngle(side);
	const a = Math.abs(s);
	const back = LOOK_BACK * DEG;
	return (
		Math.sign(s) *
		Math.min(a, SIDE_LOOK) *
		(a <= back ? 1 : Math.max(0, (Math.PI - a) / (Math.PI - back)))
	);
};
const SIDE_FAR = 8;
const SIDE_NEAR = 4;
const SIDE_SLOW = 3;
const SIDE_QUICK = 8;
const SIDE_EASE = 240;
const SIDE_GRID = 40;
// (How quick he goes, read over this long either side, ms.)
const SIDE_PACE_DT = 150;
// (About to pass it, reach with it or pull up into his shot: turning to that
// already.)
const squaringUp = (tr: Track, t: number): boolean => {
	const nx = tr.acts[lastT0(tr.acts, t + PULLUP_OPEN_MS)];
	return (
		nx !== undefined &&
		nx.t0 > t &&
		(PULLUP_SHOTS.has(nx.anim) ||
			(nx.t0 - t < PASS_TURN &&
				nx.look !== undefined &&
				(PASSES.has(nx.anim) || GRABS.has(nx.anim))))
	);
};
// How much he is side on to his man, at a moment (-1 to 1: round to his
// right, the ball in his right hand, positive).
const sideNow = (tl: CourtTimeline, tr: Track, t: number): number => {
	const post = postedAt(tl, tr, t);
	const side = sideStood(tl, tr, t);
	return post > 0
		? side + (postSide(tl, tr, t) * POST_ROUND - side) * post
		: side;
};
const sideStood = (tl: CourtTimeline, tr: Track, t: number): number => {
	const i = ballIndexAt(tl, t);
	const seg = tl.ball[i];
	if (
		!liveDribble(seg) ||
		seg.pid !== tr.pid ||
		actAt(tr, t) ||
		squaringUp(tr, t)
	) {
		return 0;
	}
	const a = spotAt(tr, t - SIDE_PACE_DT, false);
	const b = spotAt(tr, t + SIDE_PACE_DT, false);
	// (His weight thrown over and back with the ball takes him nowhere: stood
	// with it all the same.)
	let gx = b.x - a.x;
	let gy = b.y - a.y;
	if (nudgeOf(tr.nudges, t - SIDE_PACE_DT, true)) {
		gx += offX;
		gy += offY;
	}
	if (nudgeOf(tr.nudges, t + SIDE_PACE_DT, true)) {
		gx -= offX;
		gy -= offY;
	}
	const pace = Math.hypot(gx, gy) / ((2 * SIDE_PACE_DT) / 1000);
	const slow = clamp01((SIDE_QUICK - pace) / (SIDE_QUICK - SIDE_SLOW));
	if (slow <= 0) {
		return 0;
	}
	// His man: in front of him, the way he goes or toward the rim (as
	// frontAt has it).
	const here = spotAt(tr, t);
	const rx0 = rimXAt(tl, tr.team, t) - here.x;
	const ry0 = COURT_H / 2 - here.y;
	const rn = Math.hypot(rx0, ry0) || 1;
	const rx = rx0 / rn;
	const ry = ry0 / rn;
	let fx = rx;
	let fy = ry;
	if (here.moving && Math.hypot(here.hx, here.hy) > 1e-6) {
		const n = Math.hypot(here.hx, here.hy);
		fx = here.hx / n;
		fy = here.hy / n;
	}
	let on = 0;
	for (const o of tl.tracks.values()) {
		if (o.team === tr.team) {
			continue;
		}
		const si = lastFirst(o.shown, t);
		if (si < 0 || !o.shown[si]![1]) {
			continue;
		}
		const p = spotAt(o, t, false);
		const dx = p.x - here.x;
		const dy = p.y - here.y;
		const d = Math.hypot(dx, dy);
		if (d >= SIDE_FAR || d < 0.01) {
			continue;
		}
		const front = Math.max(
			clamp01(((dx * fx + dy * fy) / d - 0.1) / 0.5),
			clamp01(((dx * rx + dy * ry) / d - 0.1) / 0.5),
		);
		on = Math.max(
			on,
			smooth01((SIDE_FAR - d) / (SIDE_FAR - SIDE_NEAR)) * front,
		);
	}
	if (on <= 0) {
		return 0;
	}
	return (bouncingHand(tl, i, seg, t) === "L" ? -1 : 1) * on * slow;
};
// POSTED UP. Down by the basket with his man right up on him between him
// and it, the ball his and going nowhere much, a man has his back to him:
// round past side on (POST_ROUND times SIDE_MOST, a hip and a shoulder into
// him), the ball out in front of him away from the man - held, or on his
// dribble as he backs him in - and comes round to the rim to shoot it, or
// to whoever he throws it to. Only a stay there (all POST_MS round the
// moment, near enough): caught and gone, or gone by him, he faces up to it.
// (Ours, 16 a game a second and more long, each of them chest to chest with
// his man, square to the rim, 12-22: nobody was ever posted up.)
const POST_ROUND = 3;
const POST_IN = [3, 4.5] as const;
const POST_OUT = [12, 15.5] as const;
const POST_MAN = [2.5, 3.3] as const;
const POST_PACE = [3.5, 6.5] as const;
const POST_MS = 400;
const POST_DT = 100;
// (Stood with it, not in a move of his own.)
const POST_HELD = /^(triple|catch|hold|jab|board|snatch|rebound)/;
const falls = (x: number, [a, b]: readonly [number, number]) =>
	1 - smooth01((x - a) / (b - a));
const postedNow = (tl: CourtTimeline, tr: Track, t: number): number => {
	const seg = tl.ball[ballIndexAt(tl, t)];
	if (seg?.kind !== "hold" || seg.pid !== tr.pid || seg.t0 > t) {
		return 0;
	}
	whereAt(tr, t);
	const x = wX;
	const y = wY;
	const rx = rimXAt(tl, tr.team, t) - x;
	const ry = COURT_H / 2 - y;
	const far = Math.hypot(rx, ry);
	if (far <= POST_IN[0] || far >= POST_OUT[1]) {
		return 0;
	}
	const act = actAt(tr, t);
	if ((act && !POST_HELD.test(act.anim)) || squaringUp(tr, t)) {
		return 0;
	}
	whereAt(tr, t - SIDE_PACE_DT);
	const ax = wX;
	const ay = wY;
	whereAt(tr, t + SIDE_PACE_DT);
	const pace = Math.hypot(wX - ax, wY - ay) / ((2 * SIDE_PACE_DT) / 1000);
	if (pace >= POST_PACE[1]) {
		return 0;
	}
	let on = 0;
	for (const o of tl.tracks.values()) {
		if (o.team === tr.team || o.pid < 0) {
			continue;
		}
		const si = lastFirst(o.shown, t);
		if (si < 0 || !o.shown[si]![1]) {
			continue;
		}
		whereAt(o, t);
		const dx = wX - x;
		const dy = wY - y;
		const d = Math.hypot(dx, dy);
		if (d < POST_MAN[1] && d > 0.01) {
			on = Math.max(
				on,
				falls(d, POST_MAN) *
					smooth01(((dx * rx + dy * ry) / (d * far) - 0.4) / 0.4),
			);
		}
	}
	return (
		on *
		falls(pace, POST_PACE) *
		falls(far, POST_OUT) *
		(1 - falls(far, POST_IN))
	);
};
const postKept = new WeakMap<Track, NumberTable>();
// How much he is posted up at t (0 to 1).
const postedAt = (tl: CourtTimeline, tr: Track, t: number): number => {
	if (!tl.gaits?.has(tr.pid)) {
		return 0;
	}
	// (Nowhere near it, or it is not his: none, not worked out.)
	const seg = tl.ball[ballIndexAt(tl, t)];
	if (seg?.kind !== "hold" || seg.pid !== tr.pid) {
		return 0;
	}
	whereAt(tr, t);
	if (
		Math.hypot(rimXAt(tl, tr.team, t) - wX, COURT_H / 2 - wY) >=
		POST_OUT[1] + 1
	) {
		return 0;
	}
	let kept = postKept.get(tr);
	if (!kept || kept.size > SIDE_KEPT) {
		kept = new NumberTable();
		postKept.set(tr, kept);
	}
	const g = Math.round(t / POST_DT);
	const n = POST_MS / POST_DT;
	let sum = 0;
	for (let k = g - n; k <= g + n; k++) {
		let p = kept.get(k);
		if (p === undefined) {
			p = postedNow(tl, tr, k * POST_DT);
			kept.set(k, p);
		}
		sum += p;
	}
	return smooth01((sum / (2 * n + 1) - 0.45) / 0.35);
};
// Which way round he has his back to him, all the time he has the ball: by
// the hand he first puts it on the floor with (the man's side off it) - or,
// never on the floor, his own way of it. (Since his part of the game took over
// - see tookOver: brought up over a join, he went the one way round in the
// game and the other in a clip of it, which has nothing from before.)
const postSide = (tl: CourtTimeline, tr: Track, t: number): 1 | -1 => {
	let i = ballIndexAt(tl, t);
	const took = tookOver(tl, t);
	const his = (s: BallSeg | undefined) =>
		s?.kind === "hold" && s.pid === tr.pid;
	while (i > 0 && tl.ball[i]!.t0 > took && his(tl.ball[i - 1])) {
		i -= 1;
	}
	for (; his(tl.ball[i]); i++) {
		const s = tl.ball[i]!;
		if (s.kind === "hold" && s.style === "dribble") {
			return bounceOf(tl, i, Math.max(s.t0, took)).hand === "L" ? -1 : 1;
		}
	}
	return tr.pid % 3 === 0 ? -1 : 1;
};
// The hand he dribbles it with, this hold of it - through a bounce over to
// his other hand, the one it goes to once it is off the floor.
const bouncingHand = (
	tl: CourtTimeline,
	i: number,
	seg: Extract<BallSeg, { kind: "hold" }>,
	t: number,
): "L" | "R" =>
	seg.style === "cross" ? crossHand(seg, t) : bounceOf(tl, i, t).hand;
// (Each man's, by SIDE_GRID step: at that moment, and eased - the last
// SIDE_KEPT of them, a minute and more of the game: not all of it.)
const SIDE_KEPT = 2048;
// NUMBERS BY A WHOLE NUMBER, as a Map of them has them - got, put, how many,
// all let go - kept in rows of plain numbers, found by halving nothing and
// making nothing: a Map's looking up was most of what sideOnGrid took.
// (Anything not a whole number in 32 bits - none expected - in a Map
// beside them, counted with them.)
class NumberTable {
	private keys = new Int32Array(64);
	private vals = new Float64Array(64);
	private used = new Uint8Array(64);
	private n = 0;
	private other: Map<number, number> | undefined;
	get size(): number {
		return this.n + (this.other?.size ?? 0);
	}
	private slot(k: number): number {
		const mask = this.keys.length - 1;
		let i = Math.imul(k, 0x9e3779b1) >>> 0;
		i = (i ^ (i >>> 16)) & mask;
		while (this.used[i] === 1 && this.keys[i] !== k) {
			i = (i + 1) & mask;
		}
		return i;
	}
	get(k: number): number | undefined {
		if ((k | 0) !== k) {
			return this.other?.get(k);
		}
		const i = this.slot(k);
		return this.used[i] === 1 ? this.vals[i] : undefined;
	}
	set(k: number, v: number): void {
		if ((k | 0) !== k) {
			(this.other ??= new Map()).set(k, v);
			return;
		}
		let i = this.slot(k);
		if (this.used[i] !== 1) {
			if (4 * (this.n + 1) > 3 * this.keys.length) {
				this.grow();
				i = this.slot(k);
			}
			this.used[i] = 1;
			this.keys[i] = k;
			this.n += 1;
		}
		this.vals[i] = v;
	}
	clear(): void {
		this.used.fill(0);
		this.n = 0;
		this.other?.clear();
	}
	private grow(): void {
		const { keys, vals, used } = this;
		this.keys = new Int32Array(2 * keys.length);
		this.vals = new Float64Array(2 * keys.length);
		this.used = new Uint8Array(2 * keys.length);
		for (let j = 0; j < keys.length; j++) {
			if (used[j] === 1) {
				const i = this.slot(keys[j]!);
				this.used[i] = 1;
				this.keys[i] = keys[j]!;
				this.vals[i] = vals[j]!;
			}
		}
	}
}
const sideKept = new WeakMap<Track, { now: NumberTable; eased: NumberTable }>();
const sideOnGrid = (tl: CourtTimeline, tr: Track, g: number): number => {
	let kept = sideKept.get(tr);
	if (!kept) {
		kept = { now: new NumberTable(), eased: new NumberTable() };
		sideKept.set(tr, kept);
	}
	const was = kept.eased.get(g);
	if (was !== undefined) {
		return was;
	}
	if (kept.now.size > SIDE_KEPT) {
		kept.now.clear();
		kept.eased.clear();
	}
	const n = SIDE_EASE / SIDE_GRID;
	let sum = 0;
	let all = 0;
	for (let k = -n; k <= n; k++) {
		const at = g + k;
		let s = kept.now.get(at);
		if (s === undefined) {
			s = sideNow(tl, tr, at * SIDE_GRID);
			kept.now.set(at, s);
		}
		const w = n + 1 - Math.abs(k);
		sum += s * w;
		all += w;
	}
	kept.eased.set(g, sum / all);
	return sum / all;
};
// How far round he is turned side on to his man at t (radians, the way his
// yaw turns): the new possession sim's men only.
export const sideOnAt = (tl: CourtTimeline, tr: Track, t: number): number => {
	if (!tl.gaits?.has(tr.pid)) {
		return 0;
	}
	const u = t / SIDE_GRID;
	const g = Math.floor(u);
	const a = sideOnGrid(tl, tr, g);
	const f = u - g;
	return SIDE_MOST * (f > 0 ? a + (sideOnGrid(tl, tr, g + 1) - a) * f : a);
};
// EASY ABOUT IT. Nobody of theirs near him (feet: from the farther in, less
// so, and not at all by the nearer), way out from the rim (from the nearer
// out, more so, all of it by the farther - though some, alone, anywhere),
// walking it or stood (feet a second: up to the slower, all of it; none by
// the quicker): stood up tall bouncing it, the ball up round his waist, the
// other arm loose (0 to 1).
// (Each man's own way of dribbling it: see flair.)
const FLAIR_KEY = 4241;
const SPOT_KEY = 5237;
const HIGH_KEY = 5381;
const CALM_FAR = 10;
const CALM_NEAR = 3.5;
const CALM_RIM: [number, number] = [24, 36];
const CALM_ANYWHERE = 0.55;
const CALM_SLOW = 8;
const CALM_QUICK = 14;
const calmAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Spot,
): number => {
	let near = Infinity;
	for (const o of tl.tracks.values()) {
		if (o.team === tr.team) {
			continue;
		}
		const si = lastFirst(o.shown, t);
		if (si < 0 || !o.shown[si]![1]) {
			continue;
		}
		const p = spotAt(o, t, false);
		near = Math.min(near, Math.hypot(p.x - here.x, p.y - here.y));
	}
	const alone = clamp01((near - CALM_NEAR) / (CALM_FAR - CALM_NEAR));
	if (alone <= 0) {
		return 0;
	}
	const out = clamp01(
		(Math.hypot(rimXAt(tl, tr.team, t) - here.x, COURT_H / 2 - here.y) -
			CALM_RIM[0]) /
			(CALM_RIM[1] - CALM_RIM[0]),
	);
	const slow = clamp01(
		(CALM_QUICK - speedAt(tr, t)) / (CALM_QUICK - CALM_SLOW),
	);
	return alone * slow * (CALM_ANYWHERE + (1 - CALM_ANYWHERE) * out);
};
// How long his hands take to close on a pass coming to him, as it gets
// there.
export const GRIP_MS = 110;
// (And on the ball picked up - off his dribble, off the floor, out of a
// move: brought across from his side into both hands over about a fifth of
// a second, as a man gathers it, not snapped there in three frames - at
// GRIP_MS his hands went a foot and more a tenth of a second, the arms'
// sharpest jolt after a pass.)
const GATHER_MS = 200;
// (And picked up to go straight up with it, it has the farthest to come: off
// the bounce at one hip, across him and up by his head. So it takes this long,
// or this share of the time till it goes if that is less: in a fifth of a second
// it shot across him in two or three frames, at up to 89 ft/s.)
const UP_WITH_MS = 340;
const UP_WITH_SHARE = 0.6;
// (Never past when it goes, though: picked up and passed on in a tenth and
// a half, his hands on it by then - over the time he has, no quicker than
// GRIP_MS.)
const gatherMs = (tl: CourtTimeline, k: number): number => {
	const first = tl.ball[k]!;
	if (first.kind !== "hold") {
		return GATHER_MS;
	}
	let j = k + 1;
	for (; j < tl.ball.length; j++) {
		const x = tl.ball[j]!;
		if (x.kind !== "hold" || x.pid !== first.pid || x.style !== "hold") {
			break;
		}
	}
	const next = tl.ball[j];
	const has = (next?.t0 ?? Infinity) - first.t0;
	// (Straight on up with it to shoot: see UP_WITH_MS.)
	const most =
		next?.kind === "fly" && !("pid" in next.to)
			? Math.min(UP_WITH_MS, Math.max(GATHER_MS, has * UP_WITH_SHARE))
			: GATHER_MS;
	return Math.min(most, Math.max(GRIP_MS, has));
};
const GRIP_FLOOR_MS = 50;
// TAKEN INTO HIS HANDS - up off his dribble, off the floor, out of a move -
// the ball comes from where it was into where he holds it as his hands close
// on it, the two together (see closedOn): if the hold at `bi` is that (or
// held on straight from one that is), the first of those holds and when the
// hand-over is done. Meanwhile it is drawn on its own, where it is on its way
// - not in his hands already (see scene.ts), jumped there in a frame.
const takenOver = (
	tl: CourtTimeline,
	bi: number,
): { k: number; until: number } | undefined => {
	const seg = tl.ball[bi];
	if (seg?.kind !== "hold" || seg.style !== "hold") {
		return undefined;
	}
	let k = bi;
	for (; k > 0; k--) {
		const x = tl.ball[k - 1]!;
		if (x.kind !== "hold" || x.pid !== seg.pid || x.style !== "hold") {
			break;
		}
	}
	const prev = tl.ball[k - 1];
	const ms =
		prev?.kind === "rest"
			? GRIP_FLOOR_MS
			: (prev?.kind === "hold" && prev.pid === seg.pid) ||
				  prev?.kind === "bounce" ||
				  prev?.kind === "path"
				? gatherMs(tl, k)
				: undefined;
	return ms === undefined ? undefined : { k, until: tl.ball[k]!.t0 + ms };
};
const LET_GO_MS = 140;
// How far his hands are still on the ball, `ms` after it left them, in a
// move that holds it `anim`'s way: both hands come off it over LET_GO_MS,
// the one hand all at once (see grip below; and the director, keeping his
// arms out of the glass as they are drawn through a dunk).
export const letGo = (anim: AnimName, ms: number): number =>
	ms <= 0 ? 1 : gripOf(anim) === "two" ? 1 - smooth01(ms / LET_GO_MS) : 0;
const GRABS = new Set<AnimName>(["poke", "reach"]);
const ballIsHis = (tl: CourtTimeline, pid: number, t: number): boolean => {
	const seg = ballSegAt(tl, t);
	return seg?.kind === "hold" && seg.pid === pid;
};
// (When the ball came into his hands - held on straight from the hold at
// `bi` back - and the ball's move before that, at `k`.)
const heldSince = (
	tl: CourtTimeline,
	pid: number,
	bi: number,
): { since: number; k: number } => {
	let since = tl.ball[bi]!.t0;
	let k = bi - 1;
	for (; k >= 0; k--) {
		const x = tl.ball[k]!;
		if (x.kind !== "hold" || x.pid !== pid || x.style !== "hold") {
			break;
		}
		since = x.t0;
	}
	return { since, k };
};
// HIS HANDS CLOSE ON IT FROM WHERE THEY WERE ON IT. Picked up - off his
// dribble, off the floor - his arms go from how he had them as he took it
// (the hand on top of the bounce, down at it on the floor) to how he holds
// it, the ball with them: not from wherever the move he is in now would
// swing them (his run's arm, away off the ball), the ball going on in
// between them, out of both hands for the fifth of a second it takes.
type GripArms = Pick<
	Pose,
	| "shN"
	| "elN"
	| "abN"
	| "wrN"
	| "elbowN"
	| "shF"
	| "elF"
	| "abF"
	| "wrF"
	| "elbowF"
>;
// (Worked out once a pick-up, and not from inside another's: how he was
// then is how the moves before it had him, which ease from the ones before
// them - and a pick-up there would ask after the one before it, and so on
// back.)
// (And only for a man whose hands are drawn closing on it: how he was then is
// him and every man near him over the steps either side of that moment, all
// of it in one frame - and what works out where men are over the steps to come
// asks after a man at every one of them, his hands never looked at. A tenth of
// a second and more of the page at a cut, or as a pass was about to be thrown:
// Alex's iPhone, 12-24. So a moment of him says when, and his arms are found
// as his hands are.)
type GripFrom = { pid: number; t: number };
const gripsOf = new WeakMap<GripFrom, { tl: CourtTimeline; cut: boolean }>();
const gripFromAt = (tl: CourtTimeline, pid: number, t: number): GripFrom => {
	const from = { pid, t };
	gripsOf.set(from, { tl, cut: cutTo });
	return from;
};
const gripArmsKept = new WeakMap<CourtTimeline, Map<string, GripArms>>();
let gripArmsIn = false;
const gripArmsOf = (from: GripFrom): GripArms | undefined => {
	const { tl, cut } = gripsOf.get(from)!;
	let kept = gripArmsKept.get(tl);
	if (!kept) {
		kept = new Map();
		gripArmsKept.set(tl, kept);
	}
	const { pid, t } = from;
	const key = `${pid}:${t}`;
	const had = kept.get(key);
	if (had || gripArmsIn) {
		return had;
	}
	gripArmsIn = true;
	try {
		const then = () => inOnePicture(() => evalPlayer(tl, pid, t));
		const q = poseOf(cut ? fromCut(then) : then());
		const arms: GripArms = {
			shN: q.shN,
			elN: q.elN,
			abN: q.abN,
			wrN: q.wrN,
			elbowN: q.elbowN,
			shF: q.shF,
			elF: q.elF,
			abF: q.abF,
			wrF: q.wrF,
			elbowF: q.elbowF,
		};
		kept.set(key, arms);
		return arms;
	} finally {
		gripArmsIn = false;
	}
};
// When his hands start for a ball coming to him, and when they have it, if they
// are on their way to it at t: GRIP_MS before it gets there, whatever it came
// off on the way - a rebound's last few feet off the rim are its own flight,
// a frame or two long, and his hands closed on it in those - but never before
// whoever had it last let it go.
const comingTo = (
	tl: CourtTimeline,
	pid: number,
	bi: number,
	t: number,
): readonly [number, number] | undefined => {
	for (let k = bi; ; k++) {
		const seg = tl.ball[k];
		if (!seg || !isLoose(seg) || seg.t1 - t >= GRIP_MS) {
			return undefined;
		}
		if (seg.kind === "fly" && "pid" in seg.to) {
			if (seg.to.pid !== pid || !ballIsHis(tl, pid, seg.t1 + 1)) {
				return undefined;
			}
			const from = seg.t1 - GRIP_MS;
			while (tl.ball[k]!.t0 > from && k > 0 && isLoose(tl.ball[k - 1]!)) {
				k--;
			}
			return [Math.max(tl.ball[k]!.t0, from), seg.t1];
		}
	}
};
const isLoose = (
	seg: BallSeg,
): seg is Extract<BallSeg, { kind: "fly" | "path" | "bounce" }> =>
	seg.kind === "fly" || seg.kind === "path" || seg.kind === "bounce";
// How far his hands have closed on the ball at t (1 all the way), held
// since it came to him (the hold at `bi`, and any before it straight on).
// (Off the floor, his hands are on it already as he takes it; thrown to him,
// they came to it as it got to him - see doingAt.)
const closedOn = (
	tl: CourtTimeline,
	pid: number,
	bi: number,
	t: number,
): number => {
	const { since, k } = heldSince(tl, pid, bi);
	const was = tl.ball[k];
	if (was?.kind === "fly" && "pid" in was.to && was.to.pid === pid) {
		return 1;
	}
	const off = was?.kind === "rest" ? GRIP_FLOOR_MS : gatherMs(tl, k + 1);
	return smooth01((t - since) / off);
};
// WHAT HE IS DOING AT A MOMENT, WORKED OUT ONCE. Easing from one move into
// the next (see blendInto) looks back at what he was doing a moment ago -
// at the same moments of the game, whatever the frame - so the frames on
// either side of this one ask after the same moments again: kept, the last
// few hundred moments a man, for the timeline they were worked out on.
const DOING_KEEP = 512;
const doings = new WeakMap<
	Track,
	{ tl: CourtTimeline; at: Map<number, Doing> }
>();
const doingAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here?: Spot,
): Doing => {
	if (here !== undefined) {
		return doingNow(tl, tr, t, here);
	}
	let kept = doings.get(tr);
	if (kept?.tl !== tl) {
		kept = { tl, at: new Map() };
		doings.set(tr, kept);
	}
	let d = kept.at.get(t);
	if (d === undefined) {
		d = doingNow(tl, tr, t, spotAt(tr, t));
		// (The longest kept is the first to go: no frame has to work them
		// all out again at once.)
		keepIn(kept.at, t, d, DOING_KEEP);
	}
	return d;
};
// AN ACT'S WAY BACK OUT. Most acts end going back into a stand over their
// last stretch - the ball gone, the shot up, the hand back from a reach.
// Laid short (a pass is about 0.3 s, its way back 90 ms), that way back is
// tens of feet a second for his hands: arms flung down to his sides in two
// frames. Given less than BACK_MS for it, he gets only as far back as a
// body does in the time there is; the rest of the way he comes out of it
// into whatever he does next, as any move eases into the next. (`u` how far
// through the act, `ms` how long it is laid.) Not a catch's last stretch,
// though: that is no way back out but the give, the ball brought into his
// chest at its own pace as it comes into his hands - slowed down like the
// rest, he went on into his next move with it still held out at arm's
// length where it met him, and eased it in from there over the next third
// of a second.
const BACK_MS = 240;
// How far through his move he is, his act that far through its time (see
// Act.clock): as far as its time, unless it says otherwise.
const actClock = (act: Act, u: number): number =>
	act.clock && act.clock.length > 0 ? atClock(act.clock, u) : u;
export const atClock = (k: NonNullable<Act["clock"]>, u: number): number => {
	if (u <= k[0]![0]) {
		return k[0]![1];
	}
	for (let i = 1; i < k.length; i++) {
		const [u1, p1] = k[i]!;
		if (u <= u1) {
			const [u0, p0] = k[i - 1]!;
			return u1 > u0 ? p0 + ((p1 - p0) * (u - u0)) / (u1 - u0) : p1;
		}
	}
	return k.at(-1)![1];
};
const actPhase = (anim: AnimName, u: number, ms: number): number => {
	const a = ANIMS[anim];
	if (a.kind !== "act" || a.keys.length < 3 || CATCHES.has(baseOf(anim))) {
		return u;
	}
	const k0 = a.keys.at(-2)![0];
	const tail = (1 - k0) * ms;
	return u <= k0 || tail >= BACK_MS ? u : k0 + ((u - k0) * tail) / BACK_MS;
};
// A finish caught on his way into it (see Act.caught): his hands come out
// in front of his chest for the ball as he gathers into his last strides,
// there till it comes, and given back in with it into the finish over
// CAUGHT_GIVE - not the finish's arms, the ball still in the air to him.
const CAUGHT_REACH = 150;
const CAUGHT_GIVE = 220;
const catchingAt = (t0: number, caught: number, t: number): number => {
	if (t >= caught) {
		return smooth01(1 - (t - caught) / CAUGHT_GIVE);
	}
	const reach = Math.max(60, Math.min(CAUGHT_REACH, caught - t0));
	return smooth01((t - t0) / reach);
};
const doingNow = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Spot,
): Doing => {
	const pid = tr.pid;
	const standing = actAt(tr, t);
	const act =
		standing &&
		((STANDING.has(standing.anim) && here.moving && here.run) ||
			// (A hand at the ball once it is his - the steal he poked at
			// come into his hands and away on his dribble: done reaching.)
			(GRABS.has(standing.anim) && ballIsHis(tl, pid, t)))
			? undefined
			: standing;
	const shot = act && filmShotAt(tl, tr, t);
	let anim: AnimName;
	let phase: number;
	let z = 0;
	let dunk: PlayerState["dunk"];
	let tap: PlayerState["tap"];
	let aim: number | undefined;
	let catching = 0;
	let reach: number | undefined;
	let mirrored = false;
	let aside = false;
	let bridged: ReturnType<typeof bridgeAt>;
	let gait: Doing["gait"];
	let down = 0;
	let stepLen: [number, number] | undefined;
	let drive = 0;
	let bank = 0;
	let keys: ActKeys | undefined;
	if (shot) {
		// (All of him the film's but how high he is.)
		anim = "ready";
		const a = ANIMS.ready;
		phase = loopPhase(t, (a.kind === "loop" ? a.fps : 2) / a.n, pid);
		z = jumpZ(act, (t - act.t0) / (act.t1 - act.t0));
		if (act.reach && act.jump) {
			reach = act.jump[2];
		}
	} else if (act && easesIn(act.anim)) {
		// (Stood about: what he does in it is laid over how he stands - see
		// atEase.ts.)
		anim = "easy";
		const a = ANIMS.easy;
		phase = loopPhase(t, (a.kind === "loop" ? a.fps : 2) / a.n, pid);
	} else if (act) {
		mirrored = act.mirror === true || act.oneHand === "L";
		const u = (t - act.t0) / (act.t1 - act.t0);
		anim = actAnimOf(tl, pid, act);
		const a = ANIMS[anim];
		// (A loop on the same beat as when he does it standing of his own
		// accord - so one held for a while and then just stood in, a
		// defender's stance, say, goes on as it was, not to another frame.)
		phase =
			a.kind === "act"
				? actPhase(anim, actClock(act, clamp01(u)), act.t1 - act.t0)
				: anim === "guard"
					? guardWave(tl, act, u)
					: a.kind === "loop"
						? loopPhase(t, a.fps / a.n, pid)
						: (t - act.t0) / 1000;
		keys =
			fallKeys(act) ??
			filmedKeys(tl, tr, act, anim)?.keys ??
			(act.rim && act.zKeys
				? dunkKeysOf(anim, act.oneFoot, hungOn(act), act.thrownUp)
				: undefined);
		if (anim === "chairSit") {
			({ anim, phase } = huddleSat(tl, pid, act, t));
		}
		// (Filmed, its keys are laid over his move as the act goes through
		// it: see moves/finish.ts.)
		if (keys) {
			phase = actClock(act, clamp01(u));
		}
		z = Math.max(jumpZ(act, u), stillUp(tr, act, t));
		if (act.fell && anim === "offFeet") {
			z += fallUp(act, t, tl.gaits?.get(pid)?.inches);
		}
		if (act.reach && act.jump) {
			reach = act.jump[2];
		}
		if (act.caught !== undefined) {
			catching = catchingAt(act.t0, act.caught, t);
		}
		aim = act.aim;
		if (act.tap) {
			const { at, w, inches } = act.tap;
			tap = {
				at,
				w: keyAt(w, clamp01(u)),
				up: {
					reach: inches === undefined ? TYPICAL_REACH : standsTo(inches),
					leap: act.jump![2],
				},
				...(inches === undefined ? {} : { wrist: true as const }),
			};
		}
		if (act.rim && act.zKeys) {
			dunk = {
				leap: Math.max(...act.zKeys.map((k) => k[1])),
				rim: act.rim.at,
				grip: keyAt(act.rim.grip, clamp01(u)),
				...(act.rim.one ? { one: true } : {}),
			};
		}
	} else if (here.moving && here.run) {
		({
			anim,
			phase,
			len: stepLen,
		} = gaitOf(tl, tr, here.moveIndex, here.run, t));
		gait = { k: here.moveIndex, at: t };
		z = liftOf(anim, phase, stepLen);
		drive = driveOf(tr, anim, t);
		bank = bankOf(tr, anim, t);
		const k = here.moveIndex;
		down = footDownAt(tr, k, t);
	} else if ((bridged = bridgeAt(tl, tr, t))) {
		({ anim, phase, down, len: stepLen, gait } = bridged);
		drive = driveOf(tr, anim, t);
	} else {
		const seg = ballSegAt(tl, t);
		// A dribble move: all of him through each bounce of it.
		const move =
			seg?.kind === "hold" && seg.pid === pid && seg.style === "cross"
				? crossMoveAt(tl, seg, t)
				: undefined;
		const jump = jumpBallAt(tl, t);
		const stop = jump ? undefined : easeAt(tl, pid, t);
		if (move) {
			anim = moveWith(moveAnim(move.move, move.from), pid);
		} else if (seg && seg.kind === "hold" && seg.pid === pid) {
			// (With the ball himself - at the line, say - it is dead till he
			// makes it live.)
			anim =
				seg.style === "hold"
					? heldStance(
							tl,
							tr,
							t,
							here,
							(!tl.warmup && stoppageAt(tl, t) !== undefined) || !!jump,
						)
					: "dribbleIdle";
		} else if (stop) {
			anim = "easy";
		} else if (jump || sideAt(tl, tr, t) === tr.team) {
			anim = "ready";
		} else {
			// Up on the man with the ball, or set in his stance off it.
			const man = seg?.kind === "hold" ? tl.tracks.get(seg.pid) : undefined;
			const on =
				man !== undefined &&
				man.team !== tr.team &&
				dist2(spotAt(man, t), here) < 7 * 7;
			// (The new possession sim's men: up on his feet off the ball -
			// down in his stance only up on the man with it.)
			anim = on ? "guard" : tl.gaits?.has(pid) ? "help" : "stance";
		}
		const a = ANIMS[anim];
		const fps = a.kind === "loop" ? a.fps : 2;
		phase = move
			? move.ph
			: anim === "guard" && seg?.kind === "hold"
				? guardHands(tl, seg.pid, t)
				: loopPhase(t, fps / a.n, pid);
		const life:
			| { anim: AnimName; phase: number; mirror?: boolean }
			| undefined = jumpBallAt(tl, t)
			? undefined
			: anim === "ready" || anim === "stance"
				? offBall(tl, tr, t, anim)
				: anim === "guard" && seg?.kind === "hold"
					? swipeAt(tl, tr, t, seg.pid)
					: seg?.kind === "hold" &&
						  seg.pid === pid &&
						  anim !== "hold" &&
						  // (Going by film, he does as that man did.)
						  !(filmFor(tl) && filmOf(tl, tr, footPlanOf(tl, tr), t))
						? heldLife(tl, tr, t, here)
						: undefined;
		if (
			(anim === "ready" ||
				anim === "stance" ||
				anim === "help" ||
				anim === "guard" ||
				STOOD.has(anim)) &&
			steppingAt(tr, t)
		) {
			// Eased aside off a man: he steps over, not slides (up on his
			// feet, a step across). (The new possession sim's men down in
			// their stance only up on the man with the ball: anybody else
			// eased over a step is not thrown down into a defender's slide,
			// arms out, and straight back up out of it.)
			asideAt(tr, t);
			anim =
				anim === "help" || (tl.gaits?.has(pid) === true && anim !== "guard")
					? "sideStep"
					: "shuffle";
			phase = asideD / strideOf(anim);
			aside = true;
		} else if (life) {
			anim = life.anim;
			phase = life.phase;
			mirrored = life.mirror === true;
		}
	}
	// An act on the run with only his arms in it - a catch, a pass, a hand
	// at the ball, a man fought off - his legs keep on with his stride, not
	// stood still under him while he goes on at a run.
	// Shoved aside in it - a box-out, a fight for the ball - he steps over.
	// (Onto it or off it, he eases over - see blendInto.)
	let stride: Stride | undefined;
	if (act && STRIDE_ACTS.has(act.anim) && z <= 0) {
		const run = here.moving ? here.run : undefined;
		if (run && Math.max(shapeOf(run).vc, run.v0, run.v1) >= STRIDE_FTPS) {
			stride = { ...gaitOf(tl, tr, here.moveIndex, run, t), w: 1 };
			gait = { k: here.moveIndex, at: t };
		} else if (steppingAt(tr, t)) {
			asideAt(tr, t);
			const over = tl.gaits?.has(pid) ? "sideStep" : "shuffle";
			stride = { anim: over, phase: asideD / strideOf(over), w: 1 };
		}
	}
	const bi = ballIndexAt(tl, t);
	const seg = tl.ball[bi];
	const has = seg?.kind === "hold" && seg.pid === pid ? seg : undefined;
	// Where his dribble is, and the hand on the ball: through a bounce that
	// changes hands, the one it left on the way down, the one it goes to on
	// the way up.
	const bounce = has?.style === "dribble" ? bounceNow(tl, bi, t) : undefined;
	const beat = has?.style === "cross" ? crossNow(tl, bi, has, t) : bounce;
	// (Through a crossover as through the dribble either side of it: his
	// hands as high, his stance the same - not dropped a foot for it and
	// thrown back up into the next bounce in a frame.)
	const bouncing = has?.style === "dribble" || has?.style === "cross";
	// (Bounced to himself, the ball dead: nobody in front of him, whoever is
	// near - stood up easy, all the way, over it.)
	const live = bouncing && liveDribble(has);
	const front = live ? frontAt(tl, tr, t, here) : NO_FRONT;
	const tight = front.tight;
	// (The new sim's men only: today's 3D as it was.)
	const ready = tl.gaits?.has(pid) ? front.ready : 0;
	const low = live ? tl.dribbleLow?.get(tr.pid) : undefined;
	// Where it hits the floor, by how quick he goes and how near his man is
	// (see bounceSpot) - his own way about it. (Backing his man down, out in
	// front of him as it was: his back is to the man.)
	// (How quick he goes over about a bounce of it, not that instant: a man
	// pulling up in a step, or off from a stand, has the ball come in to his
	// hip or out ahead of him with him - his hand over where it goes down
	// not thrown a foot and a half the moment his feet stop.)
	const dribblePace =
		bouncing && anim !== "back"
			? pacedOver(tr, readFrom(tl, t, SPOT_DT) + SPOT_DT, SPOT_DT)
			: 0;
	const spot =
		bouncing && anim !== "back"
			? bounceSpot(
					dribblePace,
					front.near,
					hash01(tr.pid, SPOT_KEY) - 0.5,
					hash01(tr.pid, SPOT_KEY + 1) - 0.5,
					ready * baseWide(dribblePace),
				)
			: undefined;
	// As high as the length of this bounce and the next has it (see dribbleClock).
	const lift = bounce?.lift ?? 0;
	// (Not easy about it, working his man.)
	const easy = live ? calmAt(tl, tr, t, here) * (1 - ready) : bouncing ? 1 : 0;
	// Since it came into his hands - or went out of them.
	let grip: number | undefined;
	let gripFrom: GripFrom | undefined;
	let coming: readonly [number, number] | undefined;
	if (has?.style === "hold") {
		const g = closedOn(tl, pid, bi, t);
		grip = g < 1 ? g : undefined;
		if (grip !== undefined) {
			gripFrom = gripFromAt(tl, pid, heldSince(tl, pid, bi).since - BEFORE);
		}
	} else if ((coming = comingTo(tl, pid, bi, t))) {
		// A pass coming to him: his hands come together to where it will be
		// as it gets there. (Not a shot he swats away, or a ball he tips on:
		// both hands on it for a frame and off it the next.)
		grip = smooth01((t - coming[0]) / Math.max(1, coming[1] - coming[0]));
	} else if (seg) {
		// (Gone from him - or put on the floor: his hands come off it as he
		// pushes it down, not out of the air.)
		// (From as far as they had closed on it: picked up and put straight
		// back down, not all the way.)
		// (Not off one hand - pulled round in a spin, laid up, say - as if
		// he had had it in both.)
		// (And from when it left his hold, past a dribble begun and lost
		// before his hands were off it - knocked away as he puts it down: not
		// both hands thrown off it in a frame as it goes.)
		// (Nor all at once as it goes through the net or off the rim, a dunk
		// or a layup let go right on it: off it since it left them, however
		// many ways it has gone since.)
		let k = bi - 1;
		let off = seg.t0;
		while (k > 0 && t - off < LET_GO_MS && tl.ball[k]!.kind !== "hold") {
			off = tl.ball[k]!.t0;
			k--;
		}
		const put = tl.ball[k];
		if (
			put?.kind === "hold" &&
			put.pid === pid &&
			put.style !== "hold" &&
			off - put.t0 < LET_GO_MS
		) {
			off = put.t0;
			k -= 1;
		}
		const was = tl.ball[k];
		const by = t - off < LET_GO_MS ? actAt(tr, off - 1) : undefined;
		if (
			t - off < LET_GO_MS &&
			was?.kind === "hold" &&
			was.pid === pid &&
			was.style === "hold" &&
			!(by && gripOf(by.anim) !== "two")
		) {
			grip = closedOn(tl, pid, k, off) * (1 - smooth01((t - off) / LET_GO_MS));
		}
	}
	// (Each only if he has it - laid in the same order every time, and
	// nothing made for the ones he hasn't: this is worked out for every man
	// a few times a frame.)
	const d: Doing = { anim, phase, z } as Doing;
	if (mirrored) {
		d.mirror = true;
	}
	if (keys) {
		d.keys = keys;
	}
	if (aside) {
		d.aside = true;
	}
	if (dunk) {
		d.dunk = dunk;
	}
	if (tap) {
		d.tap = tap;
	}
	if (aim !== undefined) {
		d.aim = aim;
	}
	if (catching > 0) {
		d.catching = catching;
	}
	if (reach) {
		d.reach = reach;
	}
	d.holding =
		has?.style === "hold" && !(t < (takenOver(tl, bi)?.until ?? -Infinity));
	if (grip !== undefined) {
		d.grip = grip;
	}
	if (gripFrom) {
		d.gripFrom = gripFrom;
	}
	d.dribble = beat?.ph;
	d.dribbleHand = beat?.hand;
	if (beat && beat.from !== beat.to) {
		d.dribbleFrom = beat.from;
		if ("move" in beat && beat.move !== "front") {
			d.dribbleBy = beat.move;
		}
	}
	if (tight > 0) {
		d.tight = tight;
	}
	if (ready > 0) {
		d.ready = ready;
	}
	if (front.open > 0) {
		d.open = front.open;
	}
	if (spot) {
		d.bounceTo = spot;
	}
	if (beat) {
		d.inHand = beat.inHand;
		if (beat.high !== undefined) {
			d.high = beat.high;
			const round = roundNow(tl, bi, t);
			if (round) {
				d.round = round;
			}
		}
	}
	if (lift) {
		d.lift = lift;
	}
	if (easy > 0) {
		d.calm = easy;
	}
	if (bouncing) {
		d.flair = hash01(tr.pid, FLAIR_KEY);
	}
	if (low) {
		d.low = low;
	}
	if (stride) {
		d.stride = stride;
	}
	if (down > 0) {
		d.down = down;
	}
	if (stepLen) {
		d.stepLen = stepLen;
	}
	if (drive !== 0 && !(has && LOW_STANCE.has(anim))) {
		d.drive = drive;
	}
	if (bank !== 0) {
		d.bank = bank;
	}
	if (gait) {
		d.gait = gait;
	}
	d.target = act || has ? undefined : targetAt(tl, pid, t) || undefined;
	return d;
};

// HOW HARD HE IS GOING AT IT on his strides, getting going or pulling up
// (see PlayerState's drive): as hard as he has sped up or slowed down over
// the last DRIVE_MS, against all he has (feet a second, a second) - his body
// leaning into it a moment behind, not flicked from the one way to the
// other as one run he keeps on changing hands to the next, or planted
// stood up in a frame - on his feet going forward, not sliding or
// backpedalling, and nothing to speak of left out.
const DRIVE_FULL = 28;
const DRIVE_MIN = 0.08;
const DRIVE_MS = 200;
// Average three successive acceleration readings, interpolating between
// overlapping averages. A 150 ms ramp limits even a full stop to about
// six degrees of extra knee bend per frame at 30 fps.
const DRIVE_BEAT = 50;
const DRIVES = new Set<AnimName>(["run", "sprint", "jog", "dribble"]);
// (Not which way he heads round a corner: where he is is all it takes.)
const paceAt = (tr: Track, t: number): number => {
	whereAt(tr, t);
	return wRun ? paceOn(wRun, t) : 0;
};
// (Any sport's man, going at `pace` (feet a second) at t: over `ms`, its
// windows `lags` further back.)
export const driveFrom = (
	pace: (t: number) => number,
	t: number,
	ms = DRIVE_MS,
	lags?: number[],
): number => driveBy(paceBy, pace, t, ms, lags);
// (The same, his pace `pace(of, t)` - nothing made to ask it: every man,
// every frame.)
const driveSample = <C>(
	pace: (of: C, t: number) => number,
	of: C,
	t: number,
	ms: number,
): number => {
	const change = pace(of, t) - pace(of, t - ms);
	return Math.max(-1, Math.min(1, (change * 1000) / ms / DRIVE_FULL));
};
const driveBy = <C>(
	pace: (of: C, t: number) => number,
	of: C,
	t: number,
	ms: number,
	lags?: number[],
): number => {
	if (ms <= 0 || lags?.length === 0) {
		return 0;
	}
	let d = 0;
	if (lags) {
		// Other sports supply their own exact sampling times.
		for (const lag of lags) {
			d += driveSample(pace, of, t - lag, ms);
		}
		d /= lags.length;
	} else {
		// A new reading enters gradually as the oldest leaves. The two
		// shared samples retain full weight, independent of render rate.
		const beat = Math.floor(t / DRIVE_BEAT) * DRIVE_BEAT;
		const u = (t - beat) / DRIVE_BEAT;
		d =
			(u * driveSample(pace, of, beat, ms) +
				driveSample(pace, of, beat - DRIVE_BEAT, ms) +
				driveSample(pace, of, beat - 2 * DRIVE_BEAT, ms) +
				(1 - u) * driveSample(pace, of, beat - 3 * DRIVE_BEAT, ms)) /
			3;
	}
	return driveShown(d);
};
const driveShown = (d: number) =>
	(Math.sign(d) * Math.max(0, Math.abs(d) - DRIVE_MIN)) / (1 - DRIVE_MIN);
const paceBy = (pace: (t: number) => number, t: number) => pace(t);
// (A staged man's readings, beat by beat - his runs packed, so they never
// change: the four in use kept, [beat, at it, one back, two, three], and
// each frame only a new beat's worked out, as it comes. Played forward,
// one reading a beat, not four a frame - the same numbers.)
const driveKept = new WeakMap<Track, Float64Array>();
const driveStaged = (tr: Track, t: number): number => {
	if (!tr.runs) {
		return driveBy(paceAt, tr, t, DRIVE_MS);
	}
	const beat = Math.floor(t / DRIVE_BEAT) * DRIVE_BEAT;
	let k = driveKept.get(tr);
	if (!k) {
		k = new Float64Array(5).fill(Number.NaN);
		driveKept.set(tr, k);
	}
	if (k[0] !== beat) {
		if (k[0] === beat - DRIVE_BEAT) {
			k[4] = k[3]!;
			k[3] = k[2]!;
			k[2] = k[1]!;
		} else {
			k[2] = driveSample(paceAt, tr, beat - DRIVE_BEAT, DRIVE_MS);
			k[3] = driveSample(paceAt, tr, beat - 2 * DRIVE_BEAT, DRIVE_MS);
			k[4] = driveSample(paceAt, tr, beat - 3 * DRIVE_BEAT, DRIVE_MS);
		}
		k[1] = driveSample(paceAt, tr, beat, DRIVE_MS);
		k[0] = beat;
	}
	const u = (t - beat) / DRIVE_BEAT;
	return driveShown((u * k[1]! + k[2]! + k[3]! + (1 - u) * k[4]!) / 3);
};
const driveOf = (tr: Track, anim: AnimName, t: number): number =>
	DRIVES.has(anim)
		? driveStaged(tr, t)
		: LOW_STANCE.has(anim)
			? defensiveBrake(driveStaged(tr, t))
			: 0;

// A defender is already low. Absorb a stop with up to eight more degrees
// of knee bend, without pitching forward when pushing off sideways.
export const defensiveBrake = (drive: number) => Math.min(0, drive) / 3;

const spotOn = (tr: Track, t: number, out: Pt) => {
	whereAt(tr, t);
	out.x = wX;
	out.y = wY;
};
const bankOf = (tr: Track, anim: AnimName, t: number): number =>
	DRIVES.has(anim) ? bankBy(spotOn, tr, t) : 0;
// How far off the floor his stride takes him (short steps: see shortLift).
const liftOf = (
	anim: AnimName,
	ph: number,
	len: [number, number] | undefined,
): number => (len ? shortLift(anim, len, ph) : bounceAt(anim, ph));

// One move into the next eases in: for a moment after the change his body
// is part the way from how the last move had it to how this one wants it -
// not snapped there between one frame and the next. Into a dribble move his
// hands and shoulders get there quicker than his feet: a bounce is over in a
// third of a second, and the ball has to go where they take it.
export const BLEND_MS = 160;
// (Pulled up out of a run into where he stands, a step with each foot:
// longer.)
export const SETTLE_MS = 300;
// (Setting off from where he stands, a step each foot - see startsOff.)
export const START_MS = 220;
// (Stood easy, standing up out of his stance or bending over onto his
// knees and back: in no hurry.)
export const STOOD_MS = 500;
const MOVE_ARMS_MS = 60;
// (Into a pass - picking up his dribble for it on the move, say - his arms
// get to it as it goes, however long the rest of him takes to settle: not
// let go from down where his dribble had them. Over all the time he has
// till it goes (see letGoIn) - never quicker than PASS_ARMS_MS, a quick pass
// gone a tenth of a second or so after he takes the ball (see director.ts)
// - not there in a tenth and then waiting with it: a ball taken up over his
// head from down at his hips, in a tenth, is his hands two feet in a frame.)
const PASS_ARMS_MS = 100;
// (How long from `t` until he lets the ball go (ms): the pass leaving his
// hands, a second from then at the most.)
const LET_GO_LOOK = 1000;
const letGoIn = (tl: CourtTimeline, pid: number, t: number): number => {
	for (let i = Math.max(0, ballIndexAt(tl, t)); i < tl.ball.length; i++) {
		const s = tl.ball[i]!;
		if (s.t0 > t + LET_GO_LOOK) {
			break;
		}
		if (
			s.kind === "fly" &&
			"pid" in s.from &&
			s.from.pid === pid &&
			s.t0 >= t
		) {
			return s.t0 - t;
		}
	}
	return Infinity;
};
// (And how long from `t` until it is in his hands.)
const comesIn = (tl: CourtTimeline, pid: number, t: number): number => {
	for (let i = Math.max(0, ballIndexAt(tl, t)); i < tl.ball.length; i++) {
		const s = tl.ball[i]!;
		if (s.t0 > t + LET_GO_LOOK) {
			break;
		}
		if (s.kind === "hold" && s.pid === pid) {
			return Math.max(0, s.t0 - t);
		}
	}
	return Infinity;
};
// (Into a catch, his hands are out for it - up high, or down low, where it
// comes - when it gets there, a tenth of a second or so into his catch
// (see CATCH_HIT in director.ts), however long the rest of him takes to
// settle: not still down where his run had them, the ball meeting them
// halfway up.)
const CATCH_ARMS_MS = 80;
const CATCHES = new Set<AnimName>([
	"catch",
	"catchHigh",
	"catchLow",
	"catchSide",
]);
// (Behind his back, the move starts with his hand out in front where the
// ball comes up into it, and sweeps it back from there: no time to hold it
// where it was.)
const BACK_ARMS_MS = 25;
export const BLEND_DEPTH = 8;
// HOW ONE MOVE EASES INTO THE NEXT, any sport's: how much of the last is
// left `since` ms into a change that takes `ms` - eased in and out.
export const blendEase = (since: number, ms: number): number => {
	const u = Math.min(1, since / ms);
	return 1 - u * u * (3 - 2 * u);
};
// (How far through it is with that much of the last left.)
const blendEased = (left: number): number =>
	0.5 + Math.sin(Math.asin(1 - 2 * clamp01(left)) / 3);
// (And how fast that goes, a ms.)
export const blendEaseRate = (since: number, ms: number): number => {
	const u = Math.min(1, Math.max(0, since / ms));
	return (6 * u * (1 - u)) / ms;
};
// How long a change takes: setting off from where he stands, a step each
// foot (`stepOff`); a slow one (`slow` - from one way of standing into
// another, or pulled up out of a run into where he stands, a step with each
// foot), and, stood easy, in no hurry (`stood`); otherwise the usual.
export const blendMsOf = (
	stepOff: boolean,
	slow: boolean,
	stood: boolean,
): number =>
	stepOff ? START_MS : !slow ? BLEND_MS : stood ? STOOD_MS : SETTLE_MS;
const FLICK_MS = 40;
// An arm thrown up - fighting for the ball, contesting, reaching - comes
// back down on its own time, not snapped to his side with the rest of him
// (unless what he goes into wants his hands: a catch, a shot).
const ARMS_UP = new Set<AnimName>([
	"fight",
	"contest",
	"contestTwo",
	"contestFace",
	"block",
	"blockTwo",
	"chaseDown",
	"blockSwat",
	"tipShot",
	"tip",
	"rebound",
	"reach",
	"reachSwipe",
	"hack",
	"hackTwo",
	"hackBody",
	"hackHandsUp",
	"threeUp",
	"goggles",
	"shush",
	"iceVeins",
	"signalUp",
	"signalStop",
	"signalTry",
	"signalChop",
	"cheer",
	"celebrate",
	"celebrateBoth",
]);
const ARMS_DOWN_MS = 320;
const SLIVER_MS = 80;
// (And under a frame of it, a blip.)
const BLIP_MS = 20;
const armsComeDown = (tr: Track, t: number, from: AnimName, to: AnimName) =>
	ARMS_UP.has(from) && !ARMS_UP.has(to) && !actAt(tr, t);
// Still bringing them down after the rest of him has finished easing over.
const armsDown = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	now: Doing,
): Blend | undefined => {
	const i = lastT0(tr.acts, t);
	for (let k = i; k >= 0 && k >= i - 3; k--) {
		const a = tr.acts[k]!;
		if (a.t1 > t || t - a.t1 >= ARMS_DOWN_MS || a.flash || a.quiet) {
			continue;
		}
		if (!armsComeDown(tr, t, a.anim, now.anim)) {
			return undefined;
		}
		// When it ended: when he stopped doing it - cut short, set off at a
		// run in the middle of it, then, not when it was meant to end (or
		// the arms come down out of the run he was already on: not at all,
		// the arms up there one frame and gone the next).
		let end = a.t1;
		let before = doingAt(tl, tr, end - 1);
		if (before.anim !== a.anim) {
			const first = doingAt(tl, tr, a.t0 + 1);
			if (first.anim === a.anim) {
				let lo = a.t0 + 1;
				let hi = end - 1;
				before = first;
				for (let n = 0; n < 12 && hi - lo > 0.5; n++) {
					const mid = (lo + hi) / 2;
					const d = doingAt(tl, tr, mid);
					if (d.anim === a.anim) {
						lo = mid;
						before = d;
					} else {
						hi = mid;
					}
				}
				end = lo;
			}
		}
		// (As far up as they got: a moment's act hardly raised them.)
		const arms =
			(1 - smooth01((t - end) / ARMS_DOWN_MS)) *
			Math.min(1, (end - a.t0) / BLEND_MS);
		return arms <= 0.02
			? undefined
			: {
					anim: before.anim,
					phase: before.phase,
					target: before.target,
					...(before.mirror ? { mirror: true } : {}),
					w: 0,
					arms,
				};
	}
	return undefined;
};
// (Doing the same as `now`, to blend out of: the same move - not stepping
// over off a man into strides he set off on, nor dribbling it into holding
// it, his feet and hands not where they were either; and not, `once`, the
// same act done over - a second contest straight off the first: further
// through it a moment ago than now, it is a new one.)
const sameDoing = (d: Doing, now: Doing, once: boolean): boolean =>
	d.anim === now.anim &&
	(d.aside === true) === (now.aside === true) &&
	(d.dribble === undefined) === (now.dribble === undefined) &&
	d.stride?.anim === now.stride?.anim &&
	!(once && d.phase > now.phase + 0.02);
// What he was doing at `t`, as against `now`. A man goes on doing what he is
// doing nearly all the time, and every frame asks it of him several times over,
// each at moments of its own: so first at the FLICK_MS moment of the game before
// it, the same for every frame and worked out already as the frames came by it
// (see doingAt). The same as now there, it is taken to be the same at `t`;
// something else, and it is worked out at `t` itself.
const doingAgo = (
	tl: CourtTimeline,
	tr: Track,
	now: Doing,
	once: boolean,
	t: number,
): Doing => {
	const d = doingAt(tl, tr, Math.floor(t / FLICK_MS) * FLICK_MS);
	return sameDoing(d, now, once) ? d : doingAt(tl, tr, t);
};
// (The first of the two moments `a` and `b` he was doing something else
// at - `dropping`, down into his stance off it or up out of it too - and
// what.)
const unlike = (
	tl: CourtTimeline,
	tr: Track,
	now: Doing,
	once: boolean,
	a: number,
	b: number,
	dropping: boolean | ((from: AnimName, to: AnimName) => boolean) = false,
): { at: number; d: Doing } | undefined => {
	const by =
		dropping === true ? dropsIn : dropping === false ? undefined : dropping;
	const da = doingAgo(tl, tr, now, once, a);
	const db = doingAgo(tl, tr, now, once, b);
	if (!sameDoing(da, now, once) && (!by || by(da.anim, now.anim))) {
		return { at: a, d: da };
	}
	if (!sameDoing(db, now, once) && (!by || by(db.anim, now.anim))) {
		return { at: b, d: db };
	}
	// (Something else again that long ago, then - so a step of what is
	// looked for could be in between, too short to be at either.)
	if (by && !sameDoing(da, now, once) && sameDoing(db, now, once)) {
		for (let at = b - BLIP_MS; at > a; at -= BLIP_MS) {
			const d = doingAt(tl, tr, at);
			if (!sameDoing(d, now, once)) {
				return by(d.anim, now.anim) ? { at, d } : undefined;
			}
		}
	}
	return undefined;
};
// (Only his legs changed part way through an act: see blendInto.)
const onlyLegs = (before: Doing, now: Doing, once: boolean): boolean =>
	before.anim === now.anim &&
	once &&
	before.phase <= now.phase &&
	(before.dribble === undefined) === (now.dribble === undefined);
// HIS HANDS ONLY SO FAST. Out of one move into the next his arms go over as
// the rest of him does - but with a long way to go, from down at his sides
// to up over his head for a rebound, no quicker than a man's arms get up
// speed and stop again: flung up there in the tenth of a second or two the
// rest of him eases over, his hands went a foot and a half in a frame. (Up
// there by the time the ball is in them, though - and with it in them, it is
// the move's to say.) Eased from still to still over `far` feet, a hand
// pulls hardest at the ends: no harder than ARM_PUSH there (feet a second,
// each second), so the time it takes goes by the root of how far it is.
// (No longer than what he was doing before is looked back for: START_MS, or
// this, his arms going up - see blendInto.) As the game is staged off him
// (see `plain`), HAND_MS a foot: how his arms are drawn moves nobody.
const ARM_PUSH = 240;
const HAND_MS = 50;
const armMs = (far: number): number =>
	plain ? far * HAND_MS : 1000 * Math.sqrt((6 * far) / ARM_PUSH);
const ARMS_FAR_MS = 420;
const throwsUp = (from: AnimName, to: AnimName): boolean =>
	ARMS_UP.has(to) && !ARMS_UP.has(from);
// (Or into a pass, some of the way on into its follow-through - see passArms.)
const passing = (anim: AnimName): boolean => PASSES.has(baseOf(anim));
const armsLong = (from: AnimName, to: AnimName): boolean =>
	throwsUp(from, to) || (passing(to) && !passing(from));
// (Going at the ball, or at an arm: there when it is, however far.)
const MEETS = new Set<AnimName>([
	"block",
	"blockTwo",
	"chaseDown",
	"blockSwat",
	"tipShot",
	"tip",
	"tipSet",
	"reach",
	"reachSwipe",
	"poke",
	"pokeSwipe",
	"pokeChop",
	"strip",
	"pickup",
	"hack",
	"hackTwo",
	"hackBody",
	"hackHandsUp",
]);
// (Where a pose has a hand from its shoulder, near enough to say how far it
// has to go, round his shoulder: feet, an ordinary man's arm.)
const UPPER_ARM = 1.02;
const FOREARM = 0.84;
const handFar = (a: Pose, b: Pose, side: "N" | "F"): number => {
	const at = (q: Pose): V3 => {
		const sh = q[`sh${side}`] * DEG;
		const el = sh + q[`el${side}`] * DEG;
		const down = UPPER_ARM * Math.cos(sh) + FOREARM * Math.cos(el);
		const ab = q[`ab${side}`] * DEG;
		return {
			f: UPPER_ARM * Math.sin(sh) + FOREARM * Math.sin(el),
			s: down * Math.sin(ab),
			u: -down * Math.cos(ab),
		};
	};
	const p = at(a);
	const q = at(b);
	const P = Math.hypot(p.f, p.s, p.u);
	const Q = Math.hypot(q.f, q.s, q.u);
	const turn = Math.acos(
		Math.max(
			-1,
			Math.min(1, (p.f * q.f + p.s * q.s + p.u * q.u) / Math.max(1e-6, P * Q)),
		),
	);
	return Math.hypot(P - Q, (turn * (P + Q)) / 2);
};
type Far = {
	within: number;
	before: AnimName;
	from: number;
	now: AnimName;
	far: number;
};
const FARS_KEPT = 8 * PLAYS_KEPT;
const fars = new WeakMap<Track, Map<number, Far>>();
// (How far his hands have to go from the one move to where the next has them
// `within` ms on: feet, the further of the two.)
const handsFar = (
	tl: CourtTimeline,
	tr: Track,
	hi: number,
	before: Doing,
	now: Doing,
	within = BLEND_MS,
): number => {
	// (The same all the way over, and asked for every frame of it: kept.)
	// (By when it changed: the steps ahead of a frame ask after the next.)
	const kept = plain ? undefined : perTrack(fars, tr).get(hi);
	if (
		kept &&
		kept.within === within &&
		kept.before === before.anim &&
		kept.from === before.phase &&
		kept.now === now.anim
	) {
		return kept.far;
	}
	const there = doingAt(tl, tr, hi + within);
	const same = there.anim === now.anim;
	const a = poseNow(before.anim, before.phase);
	const b = poseNow(now.anim, same ? there.phase : now.phase);
	const far = Math.max(handFar(a, b, "N"), handFar(a, b, "F"));
	if (same && !plain) {
		const far0 = {
			within,
			before: before.anim,
			from: before.phase,
			now: now.anim,
			far,
		};
		keepIn(perTrack(fars, tr), hi, far0, FARS_KEPT);
	}
	return far;
};
// Into a pass, his arms are its by the time it goes - or a way they have to
// go too far for that, some of the way on into his follow-through.
const PASS_LATE = 1.5;
const passArms = (
	tl: CourtTimeline,
	tr: Track,
	hi: number,
	before: Doing,
	now: Doing,
): number => {
	const goes = letGoIn(tl, tr.pid, hi);
	if (plain) {
		return Math.min(ARMS_FAR_MS, Math.max(PASS_ARMS_MS, goes));
	}
	const far = handsFar(tl, tr, hi, before, now, Math.min(goes, ARMS_FAR_MS));
	return Math.min(
		ARMS_FAR_MS,
		Math.max(PASS_ARMS_MS, goes, Math.min(goes * PASS_LATE, armMs(far))),
	);
};
// Into a catch, they are out for it by the time it comes.
const catchArms = (
	tl: CourtTimeline,
	tr: Track,
	hi: number,
	before: Doing,
	now: Doing,
): number =>
	plain
		? CATCH_ARMS_MS
		: Math.max(
				CATCH_ARMS_MS,
				Math.min(
					BLEND_MS,
					armMs(handsFar(tl, tr, hi, before, now, CATCH_ARMS_MS)),
					comesIn(tl, tr.pid, hi),
				),
			);
const armsFar = (
	tl: CourtTimeline,
	tr: Track,
	hi: number,
	before: Doing,
	at: Doing,
	whole: number,
): number => {
	// (As he was going into it: his hands closed on a ball since, his arms are
	// as far through as they were - not back to where the rest of him is, and
	// the ball in them with it.)
	const now = at.holding && !plain ? doingAt(tl, tr, hi) : at;
	if (
		before.holding ||
		before.dribble !== undefined ||
		now.holding ||
		MEETS.has(now.anim)
	) {
		return 0;
	}
	const far = handsFar(tl, tr, hi, before, now);
	const ms = Math.min(
		throwsUp(before.anim, now.anim) ? ARMS_FAR_MS : START_MS,
		armMs(far),
	);
	const free = comesIn(tl, tr.pid, hi);
	// (Settling on his feet, the rest of him takes longer over it than that:
	// his arms with it, nothing to hurry for.)
	return ms <=
		(!plain && STOOD.has(now.anim) ? Math.min(whole, free) : BLEND_MS)
		? 0
		: Math.max(BLEND_MS, Math.min(ms, free));
};
// AND ON THE WAY IT WAS GOING. An act broken off part way - a shot faked and
// brought down, a reach given up on - does not stop dead where it was as the
// next move takes over, his arms standing still for a frame or two and off
// again: it goes on, slower and slower, over about COASTS ms, while the next
// comes in over it. (All of what he eases out of is its move still: as fast
// as his arms were going as it changed, they go on from there.)
const COASTS = 70;
const goesOn = (
	tl: CourtTimeline,
	tr: Track,
	was: Doing,
	at: number,
	since: number,
): number => {
	if (plain || ANIMS[was.anim].kind !== "act") {
		return was.phase;
	}
	const act = actAt(tr, at);
	if (!act || at >= act.t1 - 1 || actAnimOf(tl, tr.pid, act) !== was.anim) {
		return was.phase;
	}
	const on = at + COASTS * (1 - Math.exp(-since / COASTS));
	const ms = act.t1 - act.t0;
	const u = actClock(act, clamp01((on - act.t0) / ms));
	return was.keys ? u : actPhase(was.anim, u, ms);
};
// AS IT CHANGED: how he was at `lo`, the last of what he did `before` - the
// same for every frame and every step he eases out of it through, however far
// he is through that: worked out once. (Not as the game is staged: there where
// men are is changed after the fact.)
type Changed = {
	before: Doing;
	depth: number;
	// (What he was coming out of still, then.)
	prior: Blend | undefined;
	// (And him so, to ease out of: how much of it is the frame's.)
	was: Blend;
};
const CHANGED_KEPT = 16;
const changes = new WeakMap<Track, Map<number, Changed>>();
const asItChanged = (
	tl: CourtTimeline,
	tr: Track,
	lo: number,
	before: Doing,
	depth: number,
): Changed => {
	if (plain) {
		return changedAt(tl, tr, lo, before, depth);
	}
	const kept = perTrack(changes, tr);
	const had = kept.get(lo);
	if (had && had.before === before && had.depth === depth) {
		return had;
	}
	const out = changedAt(tl, tr, lo, before, depth);
	keepIn(kept, lo, out, CHANGED_KEPT);
	return out;
};
const changedAt = (
	tl: CourtTimeline,
	tr: Track,
	lo: number,
	before: Doing,
	depth: number,
): Changed => {
	// How he looked as it changed: the last move - itself, maybe, still
	// easing out of the one before it, and that out of the one before (a
	// few quick changes in a row must not drop any of them in a frame).
	const prior =
		depth + 1 < BLEND_DEPTH
			? blendInto(tl, tr, lo, before, depth + 1)
			: undefined;
	// The turn of his legs then, eased out of too - not snapped round (as
	// they showed, part the way out of the move before, if they were: each
	// foot still pointing where it pointed on the floor as that changed).
	const facing = yawAt(tl, tr, lo);
	const there = spotAt(tr, lo);
	const own = flippedLegs(
		tl,
		tr,
		lo,
		before.anim,
		legsAt(tl, tr, there, facing, before.anim, lo),
	);
	const way =
		PUSH_STEPS.has(before.anim) && there.moving
			? wayOf(tr, facing, lo)
			: undefined;
	const ownPv = pivotOf(tl, tr, facing, before, lo);
	const turns = ([0, 1] as const).map((i) => {
		const to = own + (ownPv?.[i] ?? 0);
		return prior && prior.w > 0
			? to + (legTurnFrom(prior, i, facing, before.anim) - to) * prior.w
			: to;
	}) as [number, number];
	const ownLock = ownPv ? undefined : footLock(tl, tr, lo, before, own, way);
	const slip = prior && prior.w > 0 ? slipOf(there, facing, prior) : undefined;
	// (How hard he was going at it as it changed: as it showed, itself
	// maybe easing out of the move before.)
	const drive =
		(before.drive ?? 0) +
		((prior?.drive ?? 0) - (before.drive ?? 0)) * (prior?.w ?? 0);
	const bank = blendedBank(before.bank, prior);
	const feet = ([0, 1] as const).map(
		(i) =>
			(ownLock?.[i] ?? 0) +
			((prior?.feet?.[i] ?? 0) - (ownLock?.[i] ?? 0)) * (prior?.w ?? 0),
	) as [number, number];
	const pv: [number, number, number, number] | undefined =
		prior?.pivot || ownPv
			? ([0, 1, 2, 3].map(
					(i) =>
						(ownPv?.[i] ?? 0) +
						((prior?.pivot?.[i] ?? 0) - (ownPv?.[i] ?? 0)) * (prior?.w ?? 0),
				) as [number, number, number, number])
			: undefined;
	const was: Blend = {
		anim: before.anim,
		phase: before.phase,
		// Only carry stride lift here. stillUp owns the height of a jump.
		strideLift:
			(isGait(before.anim) ? before.z * (1 - (prior?.w ?? 0)) : 0) +
			liftedOut(prior),
		dribble: before.dribble,
		dribbleHand: before.dribbleHand,
		...(before.dribbleFrom ? { dribbleFrom: before.dribbleFrom } : {}),
		...(before.dribbleBy ? { dribbleBy: before.dribbleBy } : {}),
		...(before.tight ? { tight: before.tight } : {}),
		...(before.ready ? { ready: before.ready } : {}),
		...(before.open ? { open: before.open } : {}),
		...(before.bounceTo ? { bounceTo: before.bounceTo } : {}),
		...(before.lift ? { lift: before.lift } : {}),
		...(before.high === undefined ? {} : { high: before.high }),
		...(before.round ? { round: before.round } : {}),
		...(before.inHand ? { inHand: before.inHand } : {}),
		...(before.low ? { low: before.low } : {}),
		...(before.calm ? { calm: before.calm } : {}),
		...(before.flair !== undefined ? { flair: before.flair } : {}),
		...(before.stride ? { stride: before.stride } : {}),
		...(before.down ? { down: before.down } : {}),
		...(before.stepLen ? { stepLen: before.stepLen } : {}),
		// (His hands most of the way onto it as it changed - picked up as he
		// went up into a floater, or a pass all but in them as he goes
		// straight into his dribble - count as on it: not his arms back
		// where they were before for a frame.)
		...((before.holding || before.grip !== undefined) &&
		(before.grip ?? 1) >= 0.5
			? { held: true }
			: {}),
		target: before.target,
		...(before.mirror ? { mirror: true } : {}),
		...(before.keys ? { keys: before.keys } : {}),
		w: 0,
		...(pv ? { pivot: pv } : {}),
		...(turns[0] || turns[1] ? { turns } : {}),
		...(feet[0] || feet[1] ? { feet } : {}),
		...(drive ? { drive } : {}),
		...(bank ? { bank } : {}),
		...(way === undefined ? {} : { way }),
		facing,
		spot: [there.x, there.y],
		...(slip ? { slip } : {}),
		...(prior ? { from: prior } : {}),
	};
	return { before, depth, prior, was };
};
const blendInto = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	now: Doing,
	// How far back inside other blends this is looking (see BLEND_DEPTH).
	depth = 0,
): Blend | undefined => {
	// (A change of move - or, the same move, from stepping over off a man
	// into strides he set off on, or from dribbling it into holding it: his
	// feet and hands are not where they were either.)
	// (And the same move done over - a second contest straight off the
	// first: further through it a moment ago than now, it is a new one.)
	const once = ANIMS[now.anim].kind === "act";
	const anim = now.anim;
	// (Back as far as the longest of these eases goes - stepping off, too.)
	let lo = t - Math.max(BLEND_MS, START_MS);
	let before = doingAgo(tl, tr, now, once, lo);
	let settling = false;
	let stancing = false;
	let striding = false;
	if (sameDoing(before, now, once)) {
		// The same as a moment ago - but maybe something else in between,
		// and back: out of that, then. (Looked for at the same moments of
		// the game whatever the frame, and all the way back to BLEND_MS ago
		// - a sliver of something found some frames and missed in others,
		// he flickers in and out of it.)
		const g = Math.floor(t / FLICK_MS) * FLICK_MS;
		let flick: { at: number; d: Doing } | undefined;
		for (let at = g; at > lo - FLICK_MS && !flick; at -= FLICK_MS) {
			const d = doingAt(tl, tr, at);
			if (!sameDoing(d, now, once)) {
				flick = { at, d };
			}
		}
		// (Looked for the whole settle ago and halfway back to it: a step
		// too short to span the gap between that and BLEND_MS ago is not
		// lost in it for a few frames, and found again after.)
		const back = STOOD.has(anim) ? STOOD_MS : SETTLE_MS;
		const settle =
			flick || !(PIVOTS.has(anim) || SETTLE_FROM.has(anim))
				? undefined
				: unlike(tl, tr, now, once, t - back, t - (back + BLEND_MS) / 2);
		// (The new possession sim's men, down into their stance off a run or
		// up out of it: looked for as far back as that takes - see
		// STANCE_MS.)
		const down =
			flick || settle || !tl.gaits?.has(tr.pid)
				? undefined
				: unlike(
						tl,
						tr,
						now,
						once,
						t - STANCE_MS,
						t - (STANCE_MS + BLEND_MS) / 2,
						true,
					);
		// (Nor from one gait of his into another - see STRIDE_MS.)
		const gait =
			flick || settle || down || !tl.gaits?.has(tr.pid)
				? undefined
				: unlike(
						tl,
						tr,
						now,
						once,
						t - STRIDE_MS,
						t - (STRIDE_MS + BLEND_MS) / 2,
						regaits,
					);
		// (Nor his arms thrown up, or into a pass: see HAND_MS. A pass he is
		// settling into as well: the settle over, his arms may not be there.)
		const goes = passing(anim);
		const up =
			flick || down || gait || !(goes || (!settle && ARMS_UP.has(anim)))
				? undefined
				: unlike(
						tl,
						tr,
						now,
						once,
						t - ARMS_FAR_MS,
						t - (ARMS_FAR_MS + START_MS) / 2,
						armsLong,
					);
		if (flick) {
			lo = flick.at;
			before = flick.d;
		} else if (down) {
			lo = down.at;
			before = down.d;
			stancing = true;
		} else if (gait) {
			lo = gait.at;
			before = gait.d;
			striding = true;
		} else if (up) {
			lo = up.at;
			before = up.d;
		} else if (settle) {
			// Still settling, maybe - out of whatever came last before this,
			// found below: not whatever he was doing the whole settle ago (a
			// moment's shuffle out of standing, and then a point, settles out
			// of the shuffle all the way, not out of it and then all at once).
			lo = settle.at;
			before = settle.d;
			settling = true;
		} else {
			return armsDown(tl, tr, t, now);
		}
	}
	// When it changed - to the moment, and what he was doing the moment
	// before: never something before that. (A sliver of something between
	// two moves - the dribble picked up the instant before the pass goes -
	// found some frames and missed in others, he flickers between easing
	// out of it and out of what came before it.)
	let hi = t;
	// (Looked for back from now a blip at a time first, not just bisected
	// for: what he does can change and change back in between - a stride
	// under a contest ended by the jump, say - and a bisection finds the
	// one change some frames and the other in others. At the same moments
	// of the game whatever the frame, too: a sliver shorter than a blip.)
	for (
		let at = Math.floor((t - BLIP_MS / 2) / BLIP_MS) * BLIP_MS;
		at > lo;
		at -= BLIP_MS
	) {
		const d = doingAt(tl, tr, at);
		if (!sameDoing(d, now, once)) {
			lo = at;
			before = d;
			break;
		}
		hi = at;
	}
	for (let k = 0; k < 12 && hi - lo > 0.5; k++) {
		const mid = (lo + hi) / 2;
		const d = doingAt(tl, tr, mid);
		if (sameDoing(d, now, once)) {
			hi = mid;
		} else {
			lo = mid;
			before = d;
		}
	}
	// (Nor a sliver of this same move, only some way of it apart - the last
	// instant of a stride as a pass starts, say: out of what came before
	// that, or he eases out of the one some frames and the other in others.)
	if (before.anim === anim) {
		const back = doingAt(tl, tr, lo - BLIP_MS);
		if (back.anim !== anim) {
			lo -= BLIP_MS;
			before = back;
		}
	}
	const stance = tl.gaits?.has(tr.pid) === true && dropsIn(before.anim, anim);
	const regait = tl.gaits?.has(tr.pid) === true && regaits(before.anim, anim);
	// (Found looking back the settle - but down into his stance off a run,
	// or up out of it, or from one gait into another, that change is eased
	// over longer still: out of it still, then, not dropped with a third of
	// it left.)
	if (settling && !slowOver(before.anim, anim) && !stance && !regait) {
		return armsDown(tl, tr, t, now);
	}
	if (stancing && !stance) {
		return armsDown(tl, tr, t, now);
	}
	if (striding && !regait) {
		return armsDown(tl, tr, t, now);
	}
	// (A moment of something else between an arm thrown up and this - his
	// feet catching up with him - is no change of its own: out of that arm,
	// then, or it comes down in fits and starts.)
	if (!ARMS_UP.has(before.anim)) {
		const i = lastT0(tr.acts, hi);
		for (let k = i; k >= 0 && k >= i - 3; k--) {
			const a = tr.acts[k]!;
			if (
				a.t1 <= hi &&
				hi - a.t1 < SLIVER_MS &&
				ARMS_UP.has(a.anim) &&
				!(a.flash || a.quiet)
			) {
				hi = a.t1;
				lo = hi - 1;
				before = doingAt(tl, tr, lo);
				break;
			}
		}
	}
	const ease = (ms: number) => blendEase(t - hi, ms);
	// (Out of strides that had all but stopped into another way of
	// going - a jog pulled up and then a backpedal, say - he steps off
	// into it as from standing.)
	const stepOff =
		startsOff(before.anim, anim) ||
		(crossesOver(before.anim, anim) && paceAt(tr, lo) < STEP_OFF_PACE);
	const whole = stance
		? STANCE_MS
		: regait && !stepOff
			? STRIDE_MS
			: blendMsOf(
					stepOff,
					slowOver(before.anim, anim),
					STOOD.has(anim) && PIVOTS.has(before.anim),
				);
	const w = ease(whole);
	const slowArms = armsComeDown(tr, t, before.anim, anim);
	const legsOnly = onlyLegs(before, now, once);
	// (His arms still going after the rest of him is there.)
	const armsMs = slowArms
		? ARMS_DOWN_MS
		: isMove(anim) || legsOnly || (actBack(before.anim) && PIVOTS.has(anim))
			? 0
			: PASSES.has(baseOf(anim))
				? PASSES.has(baseOf(before.anim))
					? 0
					: passArms(tl, tr, hi, before, now)
				: CATCHES.has(baseOf(anim))
					? CATCHES.has(baseOf(before.anim))
						? 0
						: catchArms(tl, tr, hi, before, now)
					: armsFar(tl, tr, hi, before, now, whole);
	if (
		w <= 0.02 &&
		!(armsMs > 0 && ease(armsMs) > 0.02) &&
		!(legsOnly && t - hi < START_MS)
	) {
		return undefined;
	}
	const { prior, was } = asItChanged(tl, tr, lo, before, depth);
	// (Only his legs changed part way through an act - into another stride,
	// or a step aside off a man - and his arms go on with it: not held where
	// they were as it changed and eased on from there. A pass's throw, the
	// ball gone from hands still on their way to it; a catch's give, his
	// hands not left out at arm's length where the ball met them while it
	// sits in them - a catch on the move changes stride two or three times
	// in its fifth of a second, and each change held his arms out where
	// they were for the next one. Still coming out of what they did before
	// it, they get there as they would have, just as they were going (into a
	// pass, by the time it goes - see passArms): out of what came before it
	// still, by as much as was left (of that alone - `from` below all of its
	// arms - and not of the act as it was as his legs changed: counted out of
	// both, a fifth of the way was gone in a frame), and on from there at the
	// rate it was going. Not the ball out of his dribble and away, though:
	// that changes what his hands do, eased as any move.)
	const armsLeft = legsOnly && prior ? (prior.arms ?? prior.w) : 0;
	let on: { arms: number; ms: number } | undefined;
	if (legsOnly) {
		on = { arms: 0, ms: 0 };
		if (armsLeft > 0.02) {
			const u0 = blendEased(armsLeft);
			const goes =
				PASSES.has(baseOf(anim)) && prior!.armsMs === undefined
					? letGoIn(tl, tr.pid, hi)
					: Infinity;
			const left = Math.min(
				START_MS,
				Number.isFinite(goes)
					? Math.max(PASS_ARMS_MS * (1 - u0), goes)
					: (prior!.armsMs ?? BLEND_MS) * (1 - u0),
			);
			on.ms = left / (1 - u0);
			on.arms = blendEase(u0 * on.ms + t - hi, on.ms);
		}
		if (w <= 0.02 && on.arms <= 0.02) {
			return undefined;
		}
	}
	const out: Blend = {
		...was,
		phase: goesOn(tl, tr, before, lo, t - hi),
		w,
		since: hi,
		over: whole,
	};
	if (stepOff) {
		out.step = true;
	}
	if (isMove(anim)) {
		out.arms = ease(
			baseOf(anim) === "crossBackR" || baseOf(anim) === "crossBackL"
				? BACK_ARMS_MS
				: MOVE_ARMS_MS,
		);
	} else if (slowArms) {
		out.arms = ease(ARMS_DOWN_MS);
	} else if (actBack(before.anim) && PIVOTS.has(anim)) {
		out.arms = ease(BLEND_MS);
	} else if (armsMs > 0) {
		out.arms = CATCHES.has(baseOf(anim))
			? Math.min(w, ease(armsMs))
			: ease(armsMs);
		out.armsMs = armsMs;
	}
	if (on) {
		out.arms = on.arms;
		out.armsMs = on.ms;
	}
	if (prior && legsOnly && armsLeft > 0.02) {
		out.from = { ...prior, arms: 1 };
	}
	return out;
};

// WITH AN ARM, ON THE MOVE.
//
// Whatever his feet are doing - running, sliding, dribbling - a man can
// still say something with a hand: point out the man he has or the screen
// coming, put a hand up for the ball, wave a teammate on. With his free arm
// (not the one on the ball), and never while all of him is in something
// else (a shot, a catch, a screen) or his hands are up for a pass coming.
const ARM_IN = 0.22;
const ARM_OUT = 0.25;
// The picture running through it fast, no arm says anything - up for a
// frame or two, it would only flash: it goes as the picture speeds up, gone
// at this many times over, and comes back as it slows. (A gesture that
// leaves less than this long of itself (ms) on the screen is left out
// altogether.)
const ARM_FAST = 4;
const ARM_SEEN = 300;
const armSeens = [
	new WeakMap<Gesture, boolean>(),
	new WeakMap<Gesture, boolean>(),
];
const seenOnScreen = (tl: CourtTimeline, g: Gesture): boolean => {
	const armSeen = armSeens[whole && tl.calm ? 1 : 0]!;
	let seen = armSeen.get(g);
	if (seen === undefined) {
		let screen = 0;
		for (let t = g.t0; t < g.t1; t += 20) {
			const f = fastAt(tl, t);
			if (f < ARM_FAST) {
				screen += 20 / f;
			}
		}
		seen = screen >= ARM_SEEN;
		armSeen.set(g, seen);
	}
	return seen;
};
// A jumper's follow-through as he lands, held on after.
const FOLLOW = poseNow("shoot", 1);
const smooth01 = (u: number) => {
	const v = clamp01(u);
	return v * v * (3 - 2 * v);
};
// Where what he says it to is, at t - and which way that is from the way he
// faces (to his right, positive), and how far.
const saidTo = (
	tl: CourtTimeline,
	at: Gesture["at"],
	t: number,
): Pt | undefined => {
	if (typeof at !== "number") {
		return at;
	}
	const who = tl.tracks.get(at);
	return who && spotAt(who, t);
};
const bearingOf = (
	tl: CourtTimeline,
	at: Gesture["at"],
	t: number,
	from: Pt,
	facing: number,
): number => {
	const P = saidTo(tl, at, t);
	return P ? wrapAngle(Math.atan2(P.y - from.y, P.x - from.x) - facing) : 0;
};
const farOf = (
	tl: CourtTimeline,
	at: Gesture["at"],
	t: number,
	from: Pt,
): number => {
	const P = saidTo(tl, at, t);
	return P ? Math.hypot(P.x - from.x, P.y - from.y) : 0;
};
// WHOM HE IS TELLING, at t: his head round to him as he says it (see
// talkLook) and his eyes with it (see faceLife.ts) - a helper looking from
// the ball to his man and back.
const TELLING = new Set(["point", "wave", "sweep", "guide"]);
const TELL_IN = 200;
const TELL_OUT = 280;
const TELL_BEFORE = 120;
export const tellsAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): { at: Pt; w: number } | undefined => {
	const g = tr.arms[lastT0(tr.arms, t + TELL_BEFORE)];
	if (
		g?.kind !== "talk" ||
		t >= g.t1 ||
		!TELLING.has(g.say!) ||
		!seenOnScreen(tl, g)
	) {
		return undefined;
	}
	const at = saidTo(tl, g.at, t);
	const w =
		smooth01((t - g.t0 + TELL_BEFORE) / TELL_IN) *
		smooth01((g.t1 - t) / Math.min(TELL_OUT, (g.t1 - g.t0) * 0.5));
	return at && { at, w };
};
const TELL_MOST = 75;
const TELL_OF_IT = 0.85;
const NOT_TOLD = { deg: 0, w: 0 } as const;
const talkLook = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
	yaw: number,
): { deg: number; w: number } => {
	const told = tr.arms.length > 0 ? tellsAt(tl, tr, t) : undefined;
	if (!told) {
		return NOT_TOLD;
	}
	const rel =
		(wrapAngle(Math.atan2(told.at.y - here.y, told.at.x - here.x) - yaw) *
			180) /
		Math.PI;
	const a = Math.abs(rel);
	const reach = a <= LOOK_BACK ? 1 : Math.max(0, (180 - a) / (180 - LOOK_BACK));
	const w =
		told.w * TELL_OF_IT * clamp01((ARM_FAST - fastAt(tl, t)) / (ARM_FAST - 1));
	return { deg: Math.sign(rel) * Math.min(a, TELL_MOST) * reach * w, w };
};
const armAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
	yaw: number,
	// His free hand: either, the one not on the ball, or neither.
	free: Hand | "both" | "none",
): ArmPose | undefined => {
	const list = tr.arms;
	const gi = lastT0(list, t);
	const g: Gesture | undefined =
		gi >= 0 && t < list[gi]!.t1 ? list[gi] : undefined;
	if (!g || free === "none") {
		return undefined;
	}
	const u = (t - g.t0) / (g.t1 - g.t0);
	if (g.kind === "follow") {
		// (As it is drawn, his arms after his shot have reasons of their own:
		// see followOf.)
		if (!plain) {
			return undefined;
		}
		// Held up from the moment he lands - his shooting hand, if it is
		// free - and let down slowly at the end.
		const w = smooth01((1 - u) / 0.45);
		const hand: Hand = g.mirror ? "L" : "R";
		return free === otherHand(hand) || w <= 0.02
			? undefined
			: {
					hand,
					sh: FOLLOW.shN,
					el: FOLLOW.elN,
					ab: FOLLOW.abN,
					wr: FOLLOW.wrN,
					tuck: FOLLOW.tuck,
					w,
				};
	}
	// (Run through fast, the picture is no time for one - see ARM_FAST.)
	if (!seenOnScreen(tl, g)) {
		return undefined;
	}
	const w = smooth01(u / ARM_IN) * smooth01((1 - u) / ARM_OUT);
	if (w <= 0.02) {
		return undefined;
	}
	if (g.kind === "as") {
		// (His own hand of the two, where it is one - or the one he has free.)
		const hand: Hand =
			free === "both" || g.both ? (g.mirror ? "L" : "R") : free;
		return g.anim === undefined || (g.both && free !== "both")
			? undefined
			: {
					hand,
					sh: 0,
					el: 0,
					ab: 0,
					wr: 0,
					w,
					...(g.both ? { both: true } : {}),
					as: { anim: g.anim, phase: u, mirror: hand === "L" },
				};
	}
	const bearing = bearingOf(tl, g.at, t, here, yaw);
	// The arm on that side as he started, if it is free - the same arm all
	// the way through.
	const t0 = Math.min(g.t1, g.t0 + 120);
	const side: Hand =
		bearingOf(tl, g.at, t0, spotAt(tr, t0), yawAt(tl, tr, t0)) >= 0 ? "R" : "L";
	const hand: Hand = free === "both" ? side : free;
	// Out from that shoulder (degrees): across his body, a little at most.
	const out = Math.max(
		-25,
		Math.min(95, ((hand === "R" ? bearing : -bearing) * 180) / Math.PI),
	);
	if (g.kind === "point") {
		// (Easy about it: the arm loose, the elbow bent, out at him at his
		// chest - a little flick of it.)
		return g.easy
			? {
					hand,
					sh: 80 + 5 * Math.sin(u * Math.PI * 3),
					el: 32,
					ab: out * 0.9,
					wr: 8,
					w,
					point: true,
				}
			: { hand, sh: 98, el: 4, ab: out, wr: 8, w, point: true };
	}
	if (g.kind === "talk") {
		const far = farOf(tl, g.at, t, here);
		return signalArm(
			g.say ?? "point",
			tr.pid,
			g.t0,
			t - g.t0,
			g.t1 - g.t0,
			hand,
			(bearing * 180) / Math.PI,
			far,
			free === "both",
			g.to === undefined
				? 0
				: (bearingOf(tl, g.to, t, here, yaw) * 180) / Math.PI,
		);
	}
	if (g.kind === "bar") {
		// A forearm in a man's back: out in front of him, bent, at his chest.
		return { hand, sh: 64, el: 76, ab: Math.max(0, out), wr: 6, w };
	}
	if (g.kind === "slap") {
		// Out to him, low, the palm open.
		return { hand, sh: 72, el: 18, ab: Math.max(0, out), wr: 24, w };
	}
	if (g.kind === "hand") {
		// Up high, open - pumped once or twice.
		const pump = Math.sin(u * Math.PI * 4) * 7;
		return { hand, sh: 160 + pump, el: 16, ab: 16, wr: 18, w };
	}
	// CELEBRATING ON THE WAY BACK. Three fingers held up high, shaken a
	// little; a fist pumped; his arm out and bent up in a flex; a fist
	// knocked on his chest - shouting, the loud ones.
	if (g.kind === "three") {
		const shake = Math.sin(u * Math.PI * 6) * 5;
		return { hand, sh: 166 + shake, el: 8, ab: 26, wr: 0, w, grip: "three" };
	}
	if (g.kind === "fist") {
		const pump = Math.sin(u * Math.PI * 5);
		return {
			hand,
			sh: 128 + 22 * pump,
			el: 62 - 26 * pump,
			ab: 22,
			wr: 0,
			w,
			grip: "fist",
			yell: 0.9,
		};
	}
	if (g.kind === "flex") {
		const squeeze = Math.sin(u * Math.PI * 4) * 6;
		return {
			hand,
			sh: 88,
			el: 112 + squeeze,
			ab: 74,
			wr: 0,
			w,
			grip: "fist",
			yell: 1,
		};
	}
	if (g.kind === "pound") {
		// (Twice, on the far side of his chest from the arm.)
		const knock = Math.abs(Math.sin(u * Math.PI * 2));
		return {
			hand,
			sh: 58 + 14 * knock,
			el: 128 - 10 * knock,
			ab: -18,
			wr: 0,
			w,
			grip: "fist",
			yell: 0.8,
		};
	}
	// Come on: the forearm swept in at him and out again.
	const s = Math.sin(u * Math.PI * 6);
	return {
		hand,
		sh: 92,
		el: 48 + 34 * s,
		ab: Math.max(0, out),
		wr: 22,
		w,
	};
};

// ONE PASS AWAY.
//
// Up on his man one pass from the ball, a defender gets his arm out into the
// passing lane - the arm on his man's side, reaching toward a point in the
// lane between the ball and him. It comes in as he gets up on his man and
// goes as the ball gets farther away (or so near the lane is gone), so it
// eases rather than snaps - and never swaps arms while it is out.
const DENY_FROM = new Set<AnimName>([
	"stance",
	"stanceHands",
	"stancePoint",
	"stanceDeny",
	"stanceWide",
	"floorSlap",
	"shuffle",
	"slide",
]);
const denyArm = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
	yaw: number,
	anim: AnimName,
): ArmPose | undefined => {
	if (!DENY_FROM.has(anim)) {
		return undefined;
	}
	const bi = ballIndexAt(tl, t);
	const seg = tl.ball[bi];
	if (seg?.kind !== "hold") {
		return undefined;
	}
	const holder = tl.tracks.get(seg.pid);
	if (!holder || holder.team === tr.team) {
		return undefined;
	}
	// Since the ball came to this man (and his last dribble aside), and until
	// it leaves him.
	let since = seg.t0;
	for (let k = bi - 1; k >= 0; k--) {
		const x = tl.ball[k]!;
		if (x.kind !== "hold" || x.pid !== seg.pid) {
			break;
		}
		since = x.t0;
	}
	let until = Infinity;
	for (let k = bi + 1; k < tl.ball.length; k++) {
		const x = tl.ball[k]!;
		if (x.kind !== "hold" || x.pid !== seg.pid) {
			until = x.t0;
			break;
		}
	}
	const B = spotAt(holder, t);
	// His man: the nearest of theirs, the ball aside - and how sure that is
	// (how much nearer than the next).
	let man: Pt | undefined;
	let near = Infinity;
	let next = Infinity;
	for (const o of tl.tracks.values()) {
		if (o.team === tr.team || o === holder) {
			continue;
		}
		const si = lastFirst(o.shown, t);
		if (si < 0 || !o.shown[si]![1]) {
			continue;
		}
		const p = spotAt(o, t);
		const d = Math.hypot(p.x - here.x, p.y - here.y);
		if (d < near) {
			next = near;
			near = d;
			man = p;
		} else if (d < next) {
			next = d;
		}
	}
	if (!man) {
		return undefined;
	}
	const far = Math.hypot(man.x - B.x, man.y - B.y);
	const lane = { x: B.x + (man.x - B.x) * 0.7, y: B.y + (man.y - B.y) * 0.7 };
	const bearing = wrapAngle(Math.atan2(lane.y - here.y, lane.x - here.x) - yaw);
	const deg = (Math.abs(bearing) * 180) / Math.PI;
	// The arm on his man's side, whichever side of him the lane is - out to
	// that side, or straight out in front of him for a lane there. (His man
	// right in front of him or behind him, which side that is is not clear:
	// no arm, so it never swaps from one to the other.)
	const toMan = wrapAngle(Math.atan2(man.y - here.y, man.x - here.x) - yaw);
	const side = toMan >= 0 ? 1 : -1;
	const manDeg = (Math.abs(toMan) * 180) / Math.PI;
	// (Down while he turns, or while it is not clear which man is his: it
	// changes sides only then.)
	const turning = Math.abs(wrapAngle(yaw - yawAt(tl, tr, t - 100)));
	const w =
		smooth01((7 - near) / 2.5) *
		smooth01((26 - far) / 4) *
		smooth01((far - 9) / 3) *
		smooth01((125 - deg) / 30) *
		smooth01((manDeg - 8) / 12) *
		smooth01((172 - manDeg) / 12) *
		smooth01((0.22 - turning) / 0.12) *
		smooth01((next - near) / 2) *
		smooth01((t - since) / 350) *
		smooth01((until - t) / 300);
	if (w <= 0.05) {
		return undefined;
	}
	return {
		hand: side > 0 ? "R" : "L",
		sh: 90,
		el: 12,
		ab: Math.min(85, Math.max(0, (bearing * side * 180) / Math.PI)),
		wr: 36,
		w,
	};
};

// UP AGAINST HIS MAN.
//
// A man with the ball and the man on him are never two men who happen to be
// near each other - nor is a cutter and the man chasing him. With his man
// tight on him, a ball handler's free arm comes up as a bar between him and
// the ball, and a cutter's comes up to fight him off; and on the move, the
// man guarding either one rides him - a hand on his hip, feeling where he
// goes. All of it eases in as the two close and out as they part.
const ENGAGE_NEAR = 4.6;
// Off the ball, only this close.
const FIGHT_NEAR = 3.2;
const RIDE_FROM = new Set<AnimName>([
	"shuffle",
	"slide",
	"back",
	"backWalk",
	"walk",
	"help",
	"run",
	"jog",
	"sprint",
	"stance",
	"stanceHands",
]);
// How fast a man goes at t (feet a second).
const speedAt = (tr: Track, t: number): number => {
	const a = spotAt(tr, t - 150);
	const b = spotAt(tr, t);
	return Math.hypot(b.x - a.x, b.y - a.y) / 0.15;
};
// The nearest man on the floor of the other side to one at P.
const nearestOf = (
	tl: CourtTimeline,
	team: Side,
	P: Pt,
	t: number,
	but?: number,
): { tr: Track; at: Pt; d: number } | undefined => {
	let best: { tr: Track; at: Pt; d: number } | undefined;
	for (const o of tl.tracks.values()) {
		if (o.team === team || o.pid === but) {
			continue;
		}
		const p = floorSpotOf(o, t);
		if (!p) {
			continue;
		}
		const d = Math.hypot(p.x - P.x, p.y - P.y);
		if (!best || d < best.d) {
			best = { tr: o, at: p, d };
		}
	}
	return best;
};
// His hand out at a man `d` feet away, `deg` degrees round from straight
// ahead to that hand's side, `up` feet over his hips: `them` short of the
// middle of the other man (feet), and never further out than `most` - on
// him, never into him, however close the two of them are.
const ARM_BODY = bodyOf();
const reachAt = (
	q: Pose,
	hand: Hand,
	d: number,
	deg: number,
	them: number,
	most: number,
	up: number,
): { sh: number; el: number; ab: number } => {
	const r = Math.max(0.7, Math.min(most, d - them));
	// (Round toward his front till his shoulder can get it there: a man
	// beside and behind him is reached for out to the side, the arm never
	// swung back and up behind him - see SHOULDER_BACK.)
	let reached = { sh: 0, el: 0, ab: 0 };
	for (let at = Math.max(0, Math.min(100, deg)); at >= 0; at -= 10) {
		const a = (at * Math.PI) / 180;
		reached = armReaching(ARM_BODY, q, hand, {
			f: r * Math.cos(a),
			s: Math.max(0.45, r * Math.sin(a)),
			u: up,
		});
		if (reached.sh >= REACH_BACK && reached.el <= REACH_BEND) {
			break;
		}
	}
	return reached;
};
// (How far back, and how bent, an arm reaching out at a man goes.)
const REACH_BACK = -45;
const REACH_BEND = 125;
// A defender's hand on the man he rides: on his side - let go as he
// crosses in front, and only put back once he is past, on the other, so it
// never swaps while it is on him.
const rideArm = (
	tl: CourtTimeline,
	tr: Track,
	him: Track,
	t: number,
	here: Pt,
	yaw: number,
	w0: number,
	q: Pose,
): ArmPose | undefined => {
	const H = spotAt(him, t);
	const bearing = wrapAngle(Math.atan2(H.y - here.y, H.x - here.x) - yaw);
	const deg = (Math.abs(bearing) * 180) / Math.PI;
	const t0 = t - 250;
	const me0 = spotAt(tr, t0);
	const him0 = spotAt(him, t0);
	const before = wrapAngle(
		Math.atan2(him0.y - me0.y, him0.x - me0.x) - yawAt(tl, tr, t0),
	);
	if (Math.sign(before) !== Math.sign(bearing)) {
		return undefined;
	}
	const w =
		w0 *
		smooth01((speedAt(him, t) - 4) / 3) *
		smooth01((140 - deg) / 30) *
		smooth01((deg - 15) / 20);
	if (w <= 0.05) {
		return undefined;
	}
	const hand = bearing >= 0 ? "R" : "L";
	const d = Math.hypot(H.x - here.x, H.y - here.y);
	return { hand, ...reachAt(q, hand, d, deg, 0.65, 2, 0.4), wr: 12, w };
};
// An attacker's free forearm up between him and the man on him: out toward
// him on that arm's side, from straight ahead round to beside him - never
// reaching back across his body.
const barArm = (
	free: Hand,
	here: Pt,
	yaw: number,
	them: Pt,
	w0: number,
	q: Pose,
	up = 1.45,
): ArmPose | undefined => {
	const bearing = wrapAngle(Math.atan2(them.y - here.y, them.x - here.x) - yaw);
	const deg = ((free === "R" ? bearing : -bearing) * 180) / Math.PI;
	const w = w0 * smooth01((deg + 30) / 30) * smooth01((150 - deg) / 30);
	if (w <= 0.05) {
		return undefined;
	}
	const d = Math.hypot(them.x - here.x, them.y - here.y);
	return { hand: free, ...reachAt(q, free, d, deg, 0.85, 1.6, up), wr: 0, w };
};
// (On his dribble, his forearm across at the other man's waist, low in
// his stance as the two of them are - the upper arm hanging, the forearm
// level, as handlers' are on film: not folded up at his chest.)
const DRIBBLE_BAR_UP = 0.55;
const engageArm = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
	yaw: number,
	now: { anim: AnimName; phase: number; dribbleHand?: Hand; holding?: boolean },
): ArmPose | undefined => {
	const seg = ballSegAt(tl, t);
	if (seg?.kind !== "hold" || actAt(tr, t)) {
		return undefined;
	}
	const holder = tl.tracks.get(seg.pid);
	if (!holder) {
		return undefined;
	}
	const q = poseNow(now.anim, now.phase);
	const offense = holder.team;
	if (tr === holder) {
		// On his dribble, his man tight on him.
		const free =
			now.dribbleHand === "R" ? "L" : now.dribbleHand === "L" ? "R" : undefined;
		if (seg.style === "hold" || !free || isMove(now.anim)) {
			return undefined;
		}
		const D = nearestOf(tl, offense, here, t);
		if (!D || D.d > ENGAGE_NEAR) {
			return undefined;
		}
		return barArm(
			free,
			here,
			yaw,
			D.at,
			smooth01((ENGAGE_NEAR - D.d) / 1.4),
			q,
			DRIBBLE_BAR_UP,
		);
	}
	if (tr.team === offense) {
		// Cutting, with his man on his hip: fighting him off.
		if (speedAt(tr, t) < 8) {
			return undefined;
		}
		const D = nearestOf(tl, offense, here, t);
		if (!D || D.d > FIGHT_NEAR) {
			return undefined;
		}
		const bearing = wrapAngle(
			Math.atan2(D.at.y - here.y, D.at.x - here.x) - yaw,
		);
		const deg = (Math.abs(bearing) * 180) / Math.PI;
		return barArm(
			bearing >= 0 ? "R" : "L",
			here,
			yaw,
			D.at,
			smooth01((FIGHT_NEAR - D.d) / 1) * smooth01((deg - 15) / 20),
			q,
			1.6,
		);
	}
	if (!RIDE_FROM.has(now.anim)) {
		return undefined;
	}
	// On the man with the ball, as he goes somewhere with it.
	if (seg.style !== "hold") {
		const H = spotAt(holder, t);
		const d = Math.hypot(H.x - here.x, H.y - here.y);
		const D = nearestOf(tl, offense, H, t);
		if (D?.tr === tr && d <= ENGAGE_NEAR) {
			return rideArm(
				tl,
				tr,
				holder,
				t,
				here,
				yaw,
				smooth01((ENGAGE_NEAR - d) / 1.4),
				q,
			);
		}
	}
	// On a cutter: the nearest of theirs to him, and him the nearest of
	// ours to that one.
	const A = nearestOf(tl, tr.team, here, t, holder.pid);
	if (!A || A.d > FIGHT_NEAR) {
		return undefined;
	}
	if (nearestOf(tl, offense, A.at, t)?.tr !== tr) {
		return undefined;
	}
	return rideArm(
		tl,
		tr,
		A.tr,
		t,
		here,
		yaw,
		smooth01((FIGHT_NEAR - A.d) / 1),
		q,
	);
};

// Just where he is on the floor at t, if he is on it - cheap, for asking
// of every man at every step.
export const floorSpotOf = (tr: Track, t: number): Pt | undefined => {
	const si = lastFirst(tr.shown, t);
	if (si < 0 || !tr.shown[si]![1]) {
		return undefined;
	}
	whereAt(tr, t);
	return { x: wX, y: wY };
};
// (The same, written into `out` - false, and `out` as it was, if he is not
// on the floor: nothing made, for a man looked at every step.)
export const floorSpotTo = (tr: Track, t: number, out: Pt): boolean => {
	const si = lastFirst(tr.shown, t);
	if (si < 0 || !tr.shown[si]![1]) {
		return false;
	}
	whereAt(tr, t);
	out.x = wX;
	out.y = wY;
	return true;
};

// (How far that is from where his runs alone have him, written into `out` -
// none, not on the floor: the one less the other, he placed on his runs once
// for both.)
export const offRunsTo = (tr: Track, t: number, out: Pt): void => {
	out.x = 0;
	out.y = 0;
	const si = lastFirst(tr.shown, t);
	if (si < 0 || !tr.shown[si]![1]) {
		return;
	}
	whereNow(tr, t);
	out.x = wX - atX;
	out.y = wY - atY;
};

// An arm saying something, or up against his man, at t - as it is worked out
// at that very moment (see armAt, denyArm, engageArm).
const armNow = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): ArmPose | undefined => {
	const si = lastFirst(tr.shown, t);
	if (si < 0 || !tr.shown[si]![1]) {
		return undefined;
	}
	const here = spotAt(tr, t);
	const now = doingAt(tl, tr, t, here);
	const yaw = yawAt(tl, tr, t);
	const said =
		tr.arms.length > 0
			? armAt(
					tl,
					tr,
					t,
					here,
					yaw,
					actAt(tr, t) || now.holding || (now.target ?? 0) > 0
						? "none"
						: now.dribbleHand === "R"
							? "L"
							: now.dribbleHand === "L"
								? "R"
								: "both",
				)
			: undefined;
	if (said) {
		return { ...said, say: true };
	}
	// (By film his arms are that man's, who had men on him too: one more laid
	// over them came up beside his head for a second, and down again.)
	return filmFor(tl) && filmedAt(tl, tr, t)
		? undefined
		: (denyArm(tl, tr, t, here, yaw, now.anim) ??
				engageArm(tl, tr, t, here, yaw, now));
};
// Each of those comes and goes on its own reasons - his man close enough,
// his pace, the ball in a man's hands - and never snaps up or drops in a
// frame for it: it is worked out every ARM_GRID ms (kept, so a moment is
// worked out once), and what shows is the last ARM_TAPS of those, run
// smoothly from one to the next - an arm a beat behind its reason, easing
// in and out, the way a man's are.
const ARM_GRID = 50;
const ARM_TAPS = 4;
// (As he is drawn, over more of them - and in to the start and the end of it
// as an arm gets going and stops, a point let fall from up at his shoulder to
// his side in a tenth of a second no more. As the game is staged off him,
// the few.)
const ARM_DRAWN = 6;
const ARM_KEEP = 64 * PLAYS_KEPT;
const armGrids = new WeakMap<Track, Map<number, ArmPose | null>>();
const armOnGrid = (
	tl: CourtTimeline,
	tr: Track,
	kept: Map<number, ArmPose | null>,
	k: number,
): ArmPose | undefined => {
	const had = kept.get(k);
	if (had !== undefined) {
		return had ?? undefined;
	}
	const a = armNow(tl, tr, k * ARM_GRID);
	keepIn(kept, k, a ?? null, ARM_KEEP);
	return a;
};
// Two of those the same arms doing the same: their angles run from one to the
// other.
const sameArms = (a: ArmPose, b: ArmPose): boolean =>
	a === b ||
	(a.hand === b.hand &&
		a.both === b.both &&
		a.as?.anim === b.as?.anim &&
		a.as?.mirror === b.as?.mirror);
const armTap = (j: number, f: number, n: number): number =>
	(j === 0 ? 1 - f : j === n ? f : 1) / n;
// (`bars`: how much of an arm up between him and his man there is - see
// howHandled.)
const easedArm = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	bars: number,
): ArmPose | undefined => {
	const k = Math.floor(t / ARM_GRID);
	const f = t / ARM_GRID - k;
	const n = plain ? ARM_TAPS : ARM_DRAWN;
	// (As far behind its reason either way: the more of them, the further on
	// it looks too.)
	const first = k + 1 - (ARM_TAPS + n) / 2;
	// How much each grid moment counts: the last ARM_TAPS up to k, run on
	// toward the ARM_TAPS up to k + 1. (Every man, every frame: summed as it
	// goes, next to nothing made on the way - and nothing of it shared, as
	// working one out asks after other men, and them after theirs.)
	const kept = perTrack(armGrids, tr);
	let taps: (ArmPose | undefined)[] | undefined;
	let total = 0;
	for (let j = 0; j <= n; j++) {
		const c = armTap(j, f, n);
		let a = c > 0 ? armOnGrid(tl, tr, kept, first + j) : undefined;
		if (a && bars < 1 && !a.say) {
			a = bars > 0 ? { ...a, w: a.w * bars } : undefined;
		}
		if (a && a.w > 0) {
			taps ??= [];
			taps[j] = a;
			total += c * a.w;
		}
	}
	if (!taps) {
		return undefined;
	}
	// What most of it is - the one arm, the other, both on his hips, an act's
	// arms - and its angles as they run.
	let all = 0;
	let most: ArmPose | undefined;
	for (let i = 0; i <= n && all <= total / 2; i++) {
		const x = taps[i];
		if (!x) {
			continue;
		}
		let of = 0;
		for (let j = 0; j <= n; j++) {
			const a = taps[j];
			if (a && sameArms(x, a)) {
				of += armTap(j, f, n) * a.w;
			}
		}
		if (of > all) {
			all = of;
			most = x;
		}
	}
	// (Going over from one of those to another, the one comes down before the
	// other goes up: never from the one to the other in a frame.)
	const share = 2 * all - total;
	const w = plain ? share : smooth01(share);
	if (!most || w <= 0.02) {
		return undefined;
	}
	const { hand } = most;
	let sh = 0;
	let el = 0;
	let ab = 0;
	let wr = 0;
	let tuck = 0;
	let yell = 0;
	let phase = 0;
	let tucked = false;
	let say = false;
	let last: ArmPose | undefined;
	let other: ArmPose["other"];
	let osh = 0;
	let oel = 0;
	let oab = 0;
	let owr = 0;
	let also = 0;
	for (let j = 0; j <= n; j++) {
		const a = taps[j];
		if (!a || !sameArms(most, a)) {
			continue;
		}
		const c = armTap(j, f, n) * a.w;
		sh += a.sh * c;
		el += a.el * c;
		ab += a.ab * c;
		wr += a.wr * c;
		tuck += (a.tuck ?? 0) * c;
		yell += (a.yell ?? 0) * c;
		phase += (a.as?.phase ?? 0) * c;
		tucked ||= a.tuck !== undefined;
		say ||= a.say === true;
		last = a;
		const o = a.other;
		if (o && o.w > 0) {
			const oc = c * o.w;
			osh += o.sh * oc;
			oel += o.el * oc;
			oab += o.ab * oc;
			owr += o.wr * oc;
			also += oc;
			other = o;
		}
	}
	const out: ArmPose = {
		hand,
		sh: sh / all,
		el: el / all,
		ab: ab / all,
		wr: wr / all,
		w: Math.min(1, w),
	};
	if (tucked) {
		out.tuck = tuck / all;
	}
	if (last!.point) {
		out.point = true;
	}
	if (say) {
		out.say = true;
	}
	if (last!.grip) {
		out.grip = last!.grip;
	}
	if (yell > 0) {
		out.yell = yell / all;
	}
	if (other) {
		out.other = {
			...other,
			sh: osh / also,
			el: oel / also,
			ab: oab / also,
			wr: owr / also,
			w: also / all,
		};
	}
	if (last!.both) {
		out.both = true;
	}
	if (last!.as) {
		out.as = { ...last!.as, phase: phase / all };
	}
	return out;
};

// The hand his dribble is in at t (none, not dribbling it).
const dribbleHandAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): Hand | undefined => {
	const bi = ballIndexAt(tl, t);
	const seg = tl.ball[bi];
	if (seg?.kind !== "hold" || seg.pid !== pid || seg.style === "hold") {
		return undefined;
	}
	const beat =
		seg.style === "cross" ? crossMoveAt(tl, seg, t) : bounceOf(tl, bi, t);
	return beat.hand;
};
// His dribble about to come over into the hand saying something: that arm
// down out of the way as it comes, not gone in a frame when it gets there.
const ARM_CLEAR_MS = 150;
const clearOf = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	arm: ArmPose | undefined,
): ArmPose | undefined => {
	if (!arm) {
		return arm;
	}
	let lo = t;
	let hi = t + ARM_CLEAR_MS;
	let hand = dribbleHandAt(tl, pid, hi);
	if (!hand) {
		// (Out of his dribble by then: the hand it is in as that ends - over
		// into this one for a moment, picked up out of it.)
		for (let i = ballIndexAt(tl, hi); i > 0 && !hand; i--) {
			const { t0 } = tl.ball[i]!;
			if (t0 - 1 <= t) {
				break;
			}
			hi = t0 - 1;
			hand = dribbleHandAt(tl, pid, hi);
		}
	}
	if (hand !== arm.hand) {
		return arm;
	}
	for (let n = 0; n < 10; n++) {
		const mid = (lo + hi) / 2;
		if (dribbleHandAt(tl, pid, mid) === arm.hand) {
			hi = mid;
		} else {
			lo = mid;
		}
	}
	const w = arm.w * smooth01((hi - t) / ARM_CLEAR_MS);
	return w > 0 ? { ...arm, w } : undefined;
};

// Whether a man is on the floor at t (see Track.shown) - all a picture of
// it needs to know of the men on the bench, before working out anything
// more of them.
export const shownAt = (tl: CourtTimeline, pid: number, t: number): boolean => {
	const tr = tl.tracks.get(pid);
	if (!tr) {
		return false;
	}
	const si = lastFirst(tr.shown, t);
	return si >= 0 ? tr.shown[si]![1] : false;
};

// THE SAME MAN AT THE SAME MOMENT, WORKED OUT ONCE. A frame asks after the
// man with the ball again for where the ball is in his hands, the officials
// after whoever has it, and a pass in the air after the passer and the
// catcher at either end of it - the same moments every frame it flies. A
// timeline never changes once made (a new one comes whole), so what a man
// was doing at a moment is kept for the last few moments asked about.
const MEMO_MOMENTS = 8;
const memos = new WeakMap<
	CourtTimeline,
	Map<number, Map<number, PlayerState>>
>();
// HIS HIPS CARRY ON FROM ONE THING TO THE NEXT. Going over from one act to
// another, the two poses are mixed joint by joint (see blendInto): his hips
// came out as high as half of one man's legs and half of another's put them,
// and going up or down as those did - not as he was. A run into a contest: his
// hips coming up at 9 ft/s, stopped in a frame. A body as heavy as a man's
// never does that. So they go on from as high as they were, as fast as they
// were going, slowing, while what he does now - it alone - takes them over, as
// long as he takes to go over to it: with no jump in either, at either end.
type Carry = {
	since: number;
	anim: AnimName;
	// How high they were (feet, a typical man's), how fast going up (ft/ms).
	at: number;
	v: number;
};
const CARRIES = 8;
const carries = new WeakMap<Track, Carry[]>();
// How long before it his speed is read over (ms).
const CARRY_SPAN = 12;
// No faster than this goes on (ft/ms): a jump of its own, not his.
const CARRY_MOST = 0.012;
// How high his hips would ride on his steps doing what he does now alone,
// nothing of what he comes out of in it.
const aloneRide = (st: PlayerState): readonly [number, number] | undefined => {
	if (!st.riding) {
		return st.ride;
	}
	const [on, duty, pace] = st.riding;
	return st.goes && borneIn(st.anim, st.goes)
		? borneRide({ ...st.goes, w: 1 }, on, undefined)
		: ridingOf({ ...st, from: undefined, goes: undefined }, on, duty, pace);
};
// (So much higher than q has them: `by` for what he does now alone.)
const carriedBy = (q: Pose, st: PlayerState, by: number): number => {
	const [on, w] = st.carry!;
	return by * (1 - w) + (on - hipsRest(q, st.ride)) * w;
};
const hipsOf = (st: PlayerState): number => {
	const q = poseOf(st);
	return hipsRest(q, q.feetAt && q.hips) + (q.carried ?? 0);
};
const carryOf = (
	tl: CourtTimeline,
	pid: number,
	anim: AnimName,
	since: number,
): Carry => {
	const tr = tl.tracks.get(pid)!;
	let mine = carries.get(tr);
	if (!mine) {
		mine = [];
		carries.set(tr, mine);
	}
	// (Two changes can be half a ms apart: each its own.)
	const had = mine.find(
		(c) => c.anim === anim && Math.abs(c.since - since) < 1.5,
	);
	if (had) {
		return had;
	}
	// (Asked once: not kept, in place of moments a frame asks after again.)
	const goneAt = (t: number) =>
		hipsCarried(tl, pid, t, evalPlain(tl, pid, t, false));
	const was = goneAt(since - 1);
	const before = goneAt(since - 1 - CARRY_SPAN);
	const at = hipsOf(was);
	const v = before.shown ? (at - hipsOf(before)) / CARRY_SPAN : 0;
	const c: Carry = {
		since,
		anim,
		at,
		v: Math.max(-CARRY_MOST, Math.min(CARRY_MOST, v)),
	};
	mine.push(c);
	if (mine.length > CARRIES) {
		mine.shift();
	}
	return c;
};
// (The same man at the same moment the same one each time he is asked for: so
// his pose is worked out once.)
const carrying = new WeakMap<PlayerState, PlayerState>();
// (Nothing in what he comes out of but ways of going.)
const allGoing = (f: Blend, goes: Bears | undefined): boolean =>
	borneIn(f.anim, goes) && (!f.from || f.from.w <= 0 || allGoing(f.from, goes));
const hipsCarried = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	st: PlayerState,
): PlayerState => {
	const f = st.from;
	// (Drawn only: the director's own looks at him stay as they were. And on
	// planned feet, that his legs reach for however high his hips are: with
	// none, his feet would go up and down with them, into the floor.)
	if (
		plain ||
		!st.shown ||
		st.moved ||
		!st.feet ||
		!f?.over ||
		f.since === undefined
	) {
		return st;
	}
	// (From one way of going to another: his hips as men's are going so, in
	// both alike - see BEARS.)
	const s = t - f.since;
	if (
		s < 0 ||
		s >= f.over ||
		(borneIn(st.anim, st.goes) && allGoing(f, st.goes))
	) {
		return st;
	}
	const had = carrying.get(st);
	if (had) {
		return had;
	}
	const c = carryOf(tl, pid, st.anim, f.since);
	const u = s / f.over;
	const u3 = u * u * u;
	const on: PlayerState = {
		...st,
		carry: [
			c.at + c.v * f.over * (u - u3 * (6 - 8 * u + 3 * u * u)),
			1 - u3 * (10 - 15 * u + 6 * u * u),
		],
	};
	carrying.set(st, on);
	return on;
};
// NEAR ENOUGH, for where he has the ball as a part is staged and who is in its
// way from there (see solid.ts ballRuns): him as he is laid, not on the steps he
// takes, nor eased off the men round him. Those are all his run planned, and
// all of theirs he steps beside - and planned again once nobody's runs change
// any more: a seventh of what staging a part took (2026-12-23). The ball within
// a quarter of a foot of where it is drawn, nine times in ten. (Not kept.)
let roughly = false;
export const nearEnough = <T>(f: () => T): T => {
	const was = roughly;
	roughly = true;
	try {
		return whileStill(f);
	} finally {
		roughly = was;
	}
};
export const evalPlayer = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): PlayerState => {
	if (roughly) {
		return plainNow(tl, pid, t, true);
	}
	if (t === quickNow) {
		return evalQuick(tl, pid, t);
	}
	const st = evalUncut(tl, pid, t);
	const cut = st.shown ? cutAt(tl, pid, t, st) : undefined;
	if (!cut) {
		return st;
	}
	let on = cutStates.get(st);
	if (!on) {
		on = { ...st, cut };
		cutStates.set(st, on);
	}
	return on;
};
const cutStates = new WeakMap<PlayerState, PlayerState>();
// UP INTO A JUMP AND DOWN OUT OF IT, HIS LEGS UNDER HIM. NBA men come down on
// legs all but straight and go on down into them, half a foot and more, slower
// and slower for a tenth of a second or two, and up out of it again in a third
// of one - and go up the same way: down into them, and up off the floor already
// going as fast as they leave it (50 of the one off film, 75 of the other).
// Stopped at the floor in a frame, on straight legs, he came down like a post,
// and went up as if shot off it. So from the floor on he goes on down as fast as
// he came, stops over GIVES_BY feet for one up as long as GIVES_AIR ms, and comes
// up - and before it, over PUSHES_BY, the same the other way round. (A jump that
// is film has the film's own.)
const GIVES_BY = 0.55;
const PUSHES_BY = 0.6;
const GIVES_AIR = 680;
const GIVES_UP = 380;
const PUSHES_DOWN = 260;
// (Feet a ms, for each ms he was up: half of what the ground pulls.)
const GIVES_V = 32.2 / 2 / 1e6;
const givesDown = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): number | undefined => {
	const ai = lastT0(tr.acts, t);
	let most = 0;
	const last = Math.min(tr.acts.length - 1, ai + 2);
	for (let k = Math.max(0, ai - 3); k <= last; k++) {
		const a = tr.acts[k]!;
		const up = a.flash || a.quiet ? undefined : airOf(a);
		if (!up) {
			continue;
		}
		if (t > up[0] && t < up[1]) {
			return undefined;
		}
		const lands = t >= up[1];
		const air = up[1] - up[0];
		const v = GIVES_V * air;
		const long = Math.min(1.2, air / GIVES_AIR);
		const by = (lands ? GIVES_BY : PUSHES_BY) * long * Math.sqrt(long);
		const down = (2 * by) / v;
		const over = lands ? GIVES_UP : PUSHES_DOWN;
		const s = lands ? t - up[1] : up[0] - t;
		if (s < down + over && !filmDoes(tl, tr, a)) {
			most = Math.max(
				most,
				s < down
					? v * s - (v * v * s * s) / (4 * by)
					: by * (1 - smooth01((s - down) / over)),
			);
		}
	}
	return most || undefined;
};
// (That much under stood up straight - and no more than a little for whatever
// else has his hips down already: the further of the two, near enough.)
const givenDown = (q: Posed, st: PlayerState, by: number): number => {
	const had = q.carried ?? 0;
	const under = Math.max(0, -(hipsRest(q, st.ride) + had));
	return (
		had +
		under -
		Math.sqrt(Math.sqrt(under * under * under * under + by * by * by * by))
	);
};
const givesOn = new WeakMap<PlayerState, PlayerState>();
const legsGive = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	st: PlayerState,
): PlayerState => {
	if (
		!filmFor(tl) ||
		staging ||
		making ||
		plain ||
		!st.shown ||
		st.moved ||
		!st.feet
	) {
		return st;
	}
	let on = givesOn.get(st);
	if (!on) {
		const gives = givesDown(tl, tl.tracks.get(pid)!, t);
		on = gives ? { ...st, gives } : st;
		givesOn.set(st, on);
	}
	return on;
};
// UP OFF THE FLOOR BY HIS OWN LEGS. A man does not begin to go up as his feet
// leave the floor: by then he is going as fast as he ever will. NBA men's hips
// come up at 6.8 feet a second the frame before their feet leave the floor on a
// jump shot, of 7.3 just after, and 7.3 of 8 on a finish at the rim (36 and 17
// off film) - from the bottom of it a fifth of a second before, half a foot and
// more lower down, to legs straight and up on his toes. Ours stood there and were
// lifted off it, a tenth of the way there. So into every jump, whatever it is
// for: down over SPRING_LOW ms, then up SPRING_MS, faster and faster and as fast at
// the end of it as the jump has him go; and his legs still long under him as he
// leaves the floor, his jump's own again by SPRING_OFF of the way to its top.
const SPRING_MS = 270;
const SPRING_LOW = 240;
const SPRING_DEEP = 0.92;
const SPRING_TOES = 0.22;
const SPRING_OFF = 0.8;
// (Under this, feet a second, it is no jump: a hop as he sets his feet.)
const SPRING_LEAST = 2.5;
// (The stretch of his steps he goes up off the end of into it: none, and there is
// no floor under feet of his own to push off.)
const stepsInto = (
	tl: CourtTimeline,
	tr: Track,
	off: number,
): readonly [FootPlan, number] | undefined => {
	const plan = footPlanOf(tl, tr);
	if (!plan || plan.spans.length === 0) {
		return undefined;
	}
	const k = lastT0(plan.spans, off - 1);
	return plan.spans[k]?.t1 === off ? [plan, k] : undefined;
};
const pushesUp = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): readonly [number, number] | undefined => {
	const ai = lastT0(tr.acts, t);
	const last = Math.min(tr.acts.length - 1, ai + 3);
	for (let k = Math.max(0, ai - 3); k <= last; k++) {
		const a = tr.acts[k]!;
		if (a.flash || a.quiet || (!a.jump && !a.zKeys)) {
			continue;
		}
		const up = airOf(a);
		if (!up || t >= up[1] || t < up[0] - SPRING_MS - SPRING_LOW) {
			continue;
		}
		// (Up still from another as this one starts: no floor to push off.)
		let still = false;
		for (let j = Math.max(0, k - 4); j <= k + 4 && !still; j++) {
			const b = tr.acts[j];
			still = !!b && b !== a && !b.flash && !b.quiet && upOver(b, up[0]);
		}
		if (still) {
			continue;
		}
		// (As fast as it has him go up, feet a ms.)
		const D = a.t1 - a.t0;
		const v = jumpZ(a, (up[0] + 25 - a.t0) / D) / 25 + GRAVITY_MS * 12.5;
		if (v < SPRING_LEAST / 1000) {
			continue;
		}
		if (!stepsInto(tl, tr, up[0])) {
			continue;
		}
		const toes = SPRING_TOES * Math.min(1, v / 0.007);
		if (t >= up[0]) {
			const s = (t - up[0]) / ((up[1] - up[0]) * 0.5 * SPRING_OFF);
			return s < 1 ? [toes, 1 - smooth01(s)] : undefined;
		}
		const over = Math.min(SPRING_MS, (2 * SPRING_DEEP) / v);
		const s = up[0] - t;
		return s <= over
			? [toes - v * s + (v * s * s) / (2 * over), 1]
			: [toes - (v * over) / 2, 1 - smooth01((s - over) / SPRING_LOW)];
	}
	return undefined;
};
const GRAVITY_MS = 32.2 / 1e6;
const upOver = (a: Act, t: number): boolean => {
	const up = a.jump || a.zKeys ? airOf(a) : undefined;
	return !!up && t > up[0] + 1 && t < up[1];
};
// HIS LEGS GO WITH HOW HE LEAVES THE FLOOR. Off one foot, the other knee is what
// drives him up: through from behind him and up in front over the last quarter of
// a second on the floor, highest as he leaves it - and down again as he goes up,
// long under him by the top. Off both, both hang. Ours had the free foot down
// beside the other until he was off the floor, then the knee lifted in the air and
// held there - off two feet as well. NBA men's at the rim, off film: thigh (degrees
// from straight down, forward) and knee, every LEAP_EACH ms from LEAP_FROM before
// he leaves the floor, his time up as long as LEAP_AIR.
const LEAP_FROM_MS = 300;
const LEAP_EACH = 100;
const LEAP_AIR = 580;
type Legs = readonly (readonly [number, number])[];
const LEAP_DRIVES: Legs = [
	[-8, 62],
	[22, 92],
	[56, 104],
	[74, 98],
	[64, 74],
	[43, 46],
	[27, 30],
	[21, 34],
	[24, 40],
	[28, 46],
];
const LEAP_PUSHES: Legs = [
	[55, 58],
	[50, 62],
	[32, 50],
	[6, 24],
	[4, 34],
	[12, 44],
	[18, 42],
	[20, 36],
	[20, 32],
	[24, 42],
];
const LEAP_BOTH: Legs = [
	[50, 78],
	[48, 74],
	[34, 58],
	[12, 28],
	[9, 26],
	[9, 24],
	[12, 24],
	[14, 27],
	[17, 32],
	[25, 44],
];
// (Which leg is a little ahead of the other off both, degrees.)
const LEAP_APART = 5;
type Leg = readonly [number, number, number, number];
const legThen = (legs: Legs, u: number, k: 0 | 1): number => {
	const at = Math.max(0, Math.min(legs.length - 1.001, u));
	const i = Math.floor(at);
	const f = at - i;
	const p1 = legs[i]![k];
	const p2 = legs[i + 1]![k];
	const p0 = legs[Math.max(0, i - 1)]![k];
	const p3 = legs[Math.min(legs.length - 1, i + 2)]![k];
	return (
		p1 +
		0.5 *
			f *
			(p2 -
				p0 +
				f * (2 * p0 - 5 * p1 + 4 * p2 - p3 + f * (3 * (p1 - p2) + p3 - p0)))
	);
};
// (A foot come down this short a time before he goes, or up off it no longer than
// this, he pushes off too: ms.)
const LEAP_ONE = 90;
const legsOff = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	// (His legs up there a filmed man's.)
	filmed: boolean,
): readonly [Leg, Leg] | undefined => {
	const ai = lastT0(tr.acts, t);
	const last = Math.min(tr.acts.length - 1, ai + 3);
	for (let k = Math.max(0, ai - 3); k <= last; k++) {
		const a = tr.acts[k]!;
		if (a.flash || a.quiet || UP_BOTH(a.anim)) {
			continue;
		}
		const up = airOf(a);
		if (!up || t > up[1] || t < up[0] - LEAP_FROM_MS) {
			continue;
		}
		const into = stepsInto(tl, tr, up[0]);
		if (!into) {
			return undefined;
		}
		const steps = stepsIn(tl, tr, ...into, up[0]);
		// (Since when each has been up off the floor as he goes, if it is.)
		const off = steps.map((f) => {
			let i = f.length - 1;
			while (i >= 0 && f[i]!.t0 > up[0] - 1) {
				i--;
			}
			return i >= 0 && f[i]!.t1 < up[0] - LEAP_ONE ? f[i]!.t1 : undefined;
		});
		if (off[0] !== undefined && off[1] !== undefined) {
			return undefined;
		}
		const s = t - up[0];
		const u =
			(LEAP_FROM_MS + (s > 0 ? (s * LEAP_AIR) / (up[1] - up[0]) : s)) /
			LEAP_EACH;
		// (A dunk's own, up there: only how he goes up is his legs'.)
		const own = a.zKeys || filmed ? smooth01((s - 60) / 200) : 0;
		const leg = (side: 0 | 1): Leg => {
			const free = off[side];
			const one = free !== undefined || off[1 - side] !== undefined;
			const legs =
				free !== undefined ? LEAP_DRIVES : one ? LEAP_PUSHES : LEAP_BOTH;
			const from =
				free === undefined ? up[0] - 60 : Math.max(free, up[0] - LEAP_FROM_MS);
			const on = smooth01((t - from) / (free === undefined ? 60 : 110));
			return [
				legThen(legs, u, 0) + (one ? 0 : side === 0 ? LEAP_APART : -LEAP_APART),
				legThen(legs, u, 1),
				on * (1 - own),
				// (Coming down, both feet where he puts them.)
				free === undefined || s > (up[1] - up[0]) / 2 ? 1 : 1 - on,
			];
		};
		return [leg(0), leg(1)];
	}
	return undefined;
};
const leaping = (q: Posed, [r, l]: readonly [Leg, Leg]): Posed => {
	const w = Math.max(r[2], l[2]);
	if (w <= 0) {
		return q;
	}
	const flex = flexOf(q);
	const on = (own: number, to: number, by: number) => own + (to - own) * by;
	return {
		...q,
		plant: q.plant * (1 - w),
		hipN: on(q.hipN + flex * w, r[0], r[2]),
		kneeN: on(q.kneeN, r[1], r[2]),
		hipF: on(q.hipF + flex * w, l[0], l[2]),
		kneeF: on(q.kneeF, l[1], l[2]),
	};
};
const pushOn = new WeakMap<PlayerState, PlayerState>();
const pushing = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	st: PlayerState,
): PlayerState => {
	if (plain || !st.shown || st.moved || st.gives || (!st.feet && st.z <= 0)) {
		return st;
	}
	let on = pushOn.get(st);
	if (!on) {
		const tr = tl.tracks.get(pid)!;
		const springs = pushesUp(tl, tr, t);
		const leap =
			springs || st.z > 0 ? legsOff(tl, tr, t, !!st.keys) : undefined;
		on = springs || leap ? { ...st, springs, leap } : st;
		if (leap && st.feet && (leap[0][3] < 1 || leap[1][3] < 1)) {
			on.feet = st.feet.map((f, i) =>
				leap[i]![3] < 1
					? {
							...f,
							w: f.w * leap[i]![3],
							land: undefined,
							lifted: undefined,
							landed: undefined,
						}
					: f,
			) as unknown as [FootHere, FootHere];
		}
		pushOn.set(st, on);
	}
	return on;
};
// (His hips there, as much as he pushes, over wherever else they would be.)
const pushedTo = (
	q: Posed,
	st: PlayerState,
	[to, w]: readonly [number, number],
): number => {
	const had = q.carried ?? 0;
	return had + (to - hipsRest(q, st.ride) - had) * w;
};
const evalUncut = (tl: CourtTimeline, pid: number, t: number): PlayerState => {
	// (Asked first: what it is of another moment is worked out by then.)
	const throws = throwsAt(tl, pid, t);
	const plainly = pushing(
		tl,
		pid,
		t,
		legsGive(tl, pid, t, hipsCarried(tl, pid, t, evalPlain(tl, pid, t))),
	);
	const st = throws && plainly.shown ? { ...plainly, throws } : plainly;
	if (!st.shown || !onHim(st)) {
		return st;
	}
	// (The ball his: kept off the men on him - see keepAt.)
	let kept = keptStates.get(st);
	if (!kept) {
		const keep = keepAt(tl, pid, t);
		kept = keep ? { ...st, keep } : st;
		keptStates.set(st, kept);
	}
	return kept;
};
// OUT OF ONE MOVE AND INTO THE NEXT (see film/cut.ts): him the moment before and
// the moment after, how long ago - and, worked out once, how far off he was then.
// In a game that goes by film.
type CutAt = {
	at: number;
	was?: PlayerState;
	is?: PlayerState;
	body?: Body;
	by?: CutBy;
};
export type Cut = {
	at: CutAt;
	// (How much of it there still is: right arm, left arm, legs and the ball.)
	w: readonly [number, number, number];
};
const cutsOf = new WeakMap<Track, CutAt[]>();
const CUTS_KEPT = 6;
// The last moment, no longer ago than CUT_DRIBBLE, that he went over into
// something else: a move of his begun or done, the ball come into his hands, put
// on the floor or let go.
const cutBefore = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): number | undefined => {
	let b = t - CUT_DRIBBLE;
	const first = b;
	const ai = lastT0(tr.acts, t);
	for (let k = ai; k >= 0 && k >= ai - 3; k--) {
		const a = tr.acts[k]!;
		if (a.t0 <= t && !(a.flash || a.quiet)) {
			b = Math.max(b, a.t1 <= t ? a.t1 : a.t0);
		}
	}
	for (let i = lastBallAt(tl.ball, t); i >= 0 && tl.ball[i]!.t0 > b; i--) {
		const seg = tl.ball[i]!;
		const was = tl.ball[i - 1];
		if (
			(seg.kind === "hold" && seg.pid === tr.pid) ||
			(was?.kind === "hold" && was.pid === tr.pid)
		) {
			b = seg.t0;
		}
	}
	return b > first ? b : undefined;
};
const cutAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	st: PlayerState,
): Cut | undefined => {
	if (!filmFor(tl) || staging || making || plain || st.moved) {
		return undefined;
	}
	const tr = tl.tracks.get(pid);
	const b = tr && cutBefore(tl, tr, t);
	if (b === undefined) {
		return undefined;
	}
	const since = t - b;
	const left = 1 - smooth01(since / CUT_MS);
	// (A ball he had, on the floor now: his hand that puts it there on it for as
	// long as it is - see onDribble.)
	const down =
		st.dribble !== undefined &&
		st.dribbleHand !== undefined &&
		st.inHand !== undefined
			? (1 - smooth01(st.dribble / st.inHand[0])) *
				(1 - smooth01(since / CUT_DRIBBLE))
			: 0;
	if (left <= 0 && down <= 0) {
		return undefined;
	}
	let mine = cutsOf.get(tr!);
	if (!mine) {
		mine = [];
		cutsOf.set(tr!, mine);
	}
	let at = mine.find((c) => c.at === b);
	if (!at) {
		at = { at: b };
		const was = evalPlayer(tl, pid, b - BEFORE);
		const is = was.shown ? evalUncut(tl, pid, b + BEFORE) : was;
		if (
			was.shown &&
			is.shown &&
			!was.moved &&
			!is.moved &&
			Math.abs(was.x - is.x) + Math.abs(was.y - is.y) < 0.5
		) {
			at.was = was;
			at.is = is;
		}
		mine.push(at);
		if (mine.length > CUTS_KEPT) {
			mine.shift();
		}
	}
	if (!at.was) {
		return undefined;
	}
	const puts = at.was.holding === true && at.is!.dribble !== undefined;
	const hand = (which: Hand) =>
		puts && st.dribbleHand === which ? down : left;
	const w = [hand("R"), hand("L"), left] as const;
	return w[0] + w[1] + w[2] > 0 ? { at, w } : undefined;
};
// (How far off he was, drawn the size of `body`.)
const cutOf = ({ at }: Cut, body: Body): CutBy | undefined => {
	if (at.body !== body) {
		at.body = body;
		const [was, is] = [at.was!, at.is!].map((x) => withBody(x, body)) as [
			PlayerState,
			PlayerState,
		];
		at.by = cutBy(
			armsDrawn(was, body),
			armsDrawn(is, body),
			was.holding && is.holding
				? [
						holdOf(was, body, poseOf(was)).ball,
						holdOf(is, body, poseOf(is)).ball,
					]
				: undefined,
		);
	}
	return at.by;
};

// THE BALL LEAVING HIS HANDS, OR JUST IN THEM (see film/throw.ts): how it flies
// from him, or came to him, in the way he moves himself, and how long till it
// goes, or since (ms). In a game that goes by film.
export type Throws = {
	// (Still to go, or gone this long: under 0.)
	goes?: { ms: number; fly: Flown };
	came?: { ms: number; v: Vec };
};
type Flown = {
	// Him as he lets it go, and how long he has had it by then (ms).
	st: PlayerState;
	had: number;
	// Off him, how much of that his arms by themselves had yet to go, and into the
	// hands it goes to (feet a second).
	v: Vec;
	snap: Vec;
	into: Vec | undefined;
	// (By whose size this was worked out: how he throws it; where his hands are as
	// it leaves them, and how much on it.)
	body?: Body;
	how?: Throw;
	on?: readonly [R: number, L: number];
	hands?: readonly [R: V3, L: V3];
	// (And where his arms by themselves have them then.)
	own?: readonly [R: V3, L: V3];
};
const thrown = new WeakMap<BallSeg, Flown | null>();
// (A typical man, inches.)
const THROWER = 79;
// (How fast a man goes himself then, feet a second: over this long, ms.)
const GOES_OVER = 40;
const goingAt = (tl: CourtTimeline, st: PlayerState, t: number): Vec => {
	const was = evalPlain(tl, st.pid, t - GOES_OVER);
	const k = 1000 / GOES_OVER;
	return [(st.x - was.x) * k, (st.y - was.y) * k, (st.z - was.z) * k];
};
const NO_THROWS = /^(dunk|block|tip|rebound|board|handoff)/;
const thrownBy = (tl: CourtTimeline, seg: FlySeg): Flown | undefined => {
	const had = thrown.get(seg);
	if (had !== undefined) {
		return had ?? undefined;
	}
	// (Asked for again while it is worked out: not known yet.)
	thrown.set(seg, null);
	if (!("pid" in seg.from) || seg.t1 - seg.t0 < 60) {
		return undefined;
	}
	const { pid } = seg.from;
	const st = evalPlayer(tl, pid, seg.t0 - BEFORE);
	// (Off his dribble and gone again: his hands only just closed on it.)
	if (
		!st.shown ||
		!(st.holding || (st.grip ?? 0) > 0.5) ||
		NO_THROWS.test(st.anim)
	) {
		return undefined;
	}
	const his = (x: PlayerState): Pt3 =>
		heldBall(x, ownBody(tl.gaits?.get(x.pid)?.inches ?? THROWER));
	const a = his(st);
	const to = "pid" in seg.to ? evalPlayer(tl, seg.to.pid, seg.t1) : undefined;
	const b = to ? his(to) : (seg.to as Pt3);
	const T = (seg.t1 - seg.t0) / 1000;
	const x = (b.x - a.x) / T;
	const y = (b.y - a.y) / T;
	const z = (b.z - a.z) / T + 0.5 * GRAVITY * T;
	const me = goingAt(tl, st, seg.t0 - BEFORE);
	const him = to && goingAt(tl, to, seg.t1);
	const v = [x - me[0], y - me[1], z - me[2]] as const;
	const was = his(evalPlayer(tl, pid, seg.t0 - BEFORE - GOES_OVER));
	const k = 1000 / GOES_OVER;
	const i = ballIndexAt(tl, seg.t0 - BEFORE);
	let since = tl.ball[i]?.t0 ?? seg.t0;
	for (let j = i - 1; j >= 0 && seg.t0 - since < THROW_MOST; j--) {
		const was = tl.ball[j]!;
		if (was.kind !== "hold" || was.pid !== pid || was.style !== "hold") {
			break;
		}
		since = was.t0;
	}
	const out: Flown = {
		st,
		had: seg.t0 - since,
		v,
		snap: [x - (a.x - was.x) * k, y - (a.y - was.y) * k, z - (a.z - was.z) * k],
		into: him && [x - him[0], y - him[1], z - GRAVITY * T - him[2]],
	};
	thrown.set(seg, out);
	return out;
};
const throwsAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): Throws | undefined => {
	if (!filmFor(tl) || staging || making || plain || tl.ball.length === 0) {
		return undefined;
	}
	const i = ballIndexAt(tl, t);
	let goes: Throws["goes"];
	let came: Throws["came"];
	// (Gone from him not long ago, whoever has it by now.)
	for (let j = i; j >= 0 && t - tl.ball[j]!.t0 < FOLLOW_MOST; j--) {
		const seg = tl.ball[j]!;
		if (seg.kind === "fly" && "pid" in seg.from && seg.from.pid === pid) {
			const fly = thrownBy(tl, seg);
			goes = fly && { ms: seg.t0 - t, fly };
			break;
		}
		if (seg.kind === "hold" && seg.pid === pid) {
			break;
		}
	}
	if (!goes) {
		for (let j = i + 1; j < tl.ball.length; j++) {
			const seg = tl.ball[j]!;
			const was = tl.ball[j - 1]!;
			if (
				seg.t0 - t > THROW_MOST ||
				!(
					(was.kind === "hold" && was.pid === pid && was.style === "hold") ||
					(was.kind === "fly" && "pid" in was.to && was.to.pid === pid)
				)
			) {
				break;
			}
			if (seg.kind === "fly") {
				const ms = seg.t0 - t;
				const fly =
					"pid" in seg.from && seg.from.pid === pid
						? thrownBy(tl, seg)
						: undefined;
				goes = fly && { ms, fly };
				break;
			}
		}
	}
	for (let j = i; j >= 0; j--) {
		const seg = tl.ball[j]!;
		if (seg.kind === "fly" && "pid" in seg.to && seg.to.pid === pid) {
			const ms = t - seg.t1;
			const v = ms > 0 && ms < GIVE_MOST ? thrownBy(tl, seg)?.into : undefined;
			came = v && { ms, v };
			break;
		}
		if (seg.kind !== "hold" || seg.pid !== pid || t - seg.t0 > GIVE_MOST) {
			break;
		}
	}
	return goes || came
		? { ...(goes && { goes }), ...(came && { came }) }
		: undefined;
};
// (His arms all but out by then: no ball is thrown from the chest - and with
// some way to go yet, for his hands to stop in.)
const ARMS_OUT = 0.9;
// (How much further that way his hand goes till his arm is out, feet.)
const reachesOut = (
	{ root, mid, end }: Limb,
	way: readonly [number, number, number],
): number => {
	const f = end.f - root.f;
	const s = end.s - root.s;
	const u = end.u - root.u;
	const all =
		ARMS_OUT *
		(Math.hypot(mid.f - root.f, mid.s - root.s, mid.u - root.u) +
			Math.hypot(end.f - mid.f, end.s - mid.s, end.u - mid.u));
	const along = f * way[0] + s * way[1] + u * way[2];
	const room = all * all - (f * f + s * s + u * u);
	return room <= 0 ? 0 : Math.sqrt(along * along + room) - along;
};
// (How he throws it: off the hand that goes furthest with it, the other let go as
// it runs out of arm.)
const howThrown = (fly: Flown, body: Body): Throw => {
	if (fly.body !== body) {
		const st = withBody(fly.st, body);
		const own = skeleton(body, poseOf(st));
		fly.own = [own.armR.end, own.armL.end];
		const { sk, ball } = holdAsMoved(st, body, poseOf(st));
		const { armR, armL } = sk;
		const pace = Math.max(1e-6, Math.hypot(...fly.v));
		const way = inFrame(st, ...fly.v).map((x) => (x * KEEP_STEP) / pace) as [
			number,
			number,
			number,
		];
		const [R, L] = [armR, armL].map((arm) =>
			onBallShare(arm, ball) > 0.5 ? reachesOut(arm, way) : -1,
		) as [number, number];
		fly.body = body;
		const far = Math.max(0, R, L);
		const snap = inFrame(st, ...fly.snap);
		fly.how = {
			left: L > R,
			far: v3(way[0] * far, way[1] * far, way[2] * far),
			snap: v3(snap[0] * KEEP_STEP, snap[1] * KEEP_STEP, snap[2] * KEEP_STEP),
			had: fly.had,
		};
		const then = handsThrown({ sk: { ...own, armR, armL }, ball }, fly.how, 0);
		fly.on = [
			onBallShare(then.sk.armR, then.ball),
			onBallShare(then.sk.armL, then.ball),
		];
		fly.hands = [then.sk.armR.end, then.sk.armL.end];
	}
	return fly.how!;
};
// (A way over the floor, in his own frame, in steps of KEEP_STEP.)
const inFrame = (
	st: PlayerState,
	x: number,
	y: number,
	z: number,
): readonly [number, number, number] => {
	const c = Math.cos(st.yaw) / KEEP_STEP;
	const s = Math.sin(st.yaw) / KEEP_STEP;
	return [x * c + y * s, x * s - y * c, z / KEEP_STEP];
};
const heldThrown = (h: HeldBall, st: PlayerState, body: Body): HeldBall => {
	const { goes, came } = st.throws!;
	if (goes && goes.ms >= 0) {
		return handsThrown(
			h,
			howThrown(goes.fly, body),
			goes.ms,
			came && givesTo(st, came),
		);
	}
	if (!came) {
		return h;
	}
	const { armR, armL } = h.sk;
	const by = keptWithin([armR, armL], h.ball, givesTo(st, came));
	const on = (arm: Limb): Limb => {
		const w = onBallShare(arm, h.ball) * KEEP_STEP;
		return w > 0
			? armSent(arm, { f: by[0] * w, s: by[1] * w, u: by[2] * w }, 0)
			: arm;
	};
	return {
		sk: { ...h.sk, armR: on(armR), armL: on(armL) },
		ball: {
			f: h.ball.f + by[0] * KEEP_STEP,
			s: h.ball.s + by[1] * KEEP_STEP,
			u: h.ball.u + by[2] * KEEP_STEP,
		},
	};
};
// (On the way it came, his hands giving with it.)
const givesTo = (
	st: PlayerState,
	{ ms, v }: NonNullable<Throws["came"]>,
): readonly [number, number, number] => {
	const pace = Math.hypot(...v);
	const k = givesBy(ms, pace) / Math.max(1e-6, pace);
	return inFrame(st, v[0] * k, v[1] * k, v[2] * k);
};
// (His hands with it, `ms` before it goes: `gives`, on by that too, just come to
// him.)
const handsThrown = (
	h: HeldBall,
	how: Throw,
	ms: number,
	gives: readonly [number, number, number] = [0, 0, 0],
): HeldBall => {
	const by = sentBy(how, ms);
	const { armR, armL } = h.sk;
	const { left } = how;
	const eased = smooth01(1 - ms / THROW_MOST);
	const goes = (k: "f" | "s" | "u", i: 0 | 1 | 2): number =>
		by[k] + gives[i] * KEEP_STEP;
	const [f, s, u] = [goes("f", 0), goes("s", 1), goes("u", 2)];
	const hand = (arm: Limb): Limb => {
		const on = onBallShare(arm, h.ball);
		return armSent(arm, v3(f * on, s * on, u * on), eased * on);
	};
	const R = hand(armR);
	const L = hand(armL);
	// (The ball with the hand it goes off, as far as that is on it.)
	const [was, now] = left ? [armL, L] : [armR, R];
	const on = onBallShare(was, h.ball);
	const carried = (k: "f" | "s" | "u", by: number): number =>
		h.ball[k] + by * (1 - on) + (now.end[k] - was.end[k]) * on;
	return {
		sk: { ...h.sk, armR: R, armL: L },
		ball: v3(carried("f", f), carried("s", s), carried("u", u)),
	};
};
// (His arms on after it, gone: those of his hands that were on it.)
const armsThrown = (sk: Skeleton, st: PlayerState, body: Body): Skeleton => {
	const goes = st.throws?.goes;
	if (!goes || goes.ms > 0) {
		return sk;
	}
	const { v } = goes.fly;
	howThrown(goes.fly, body);
	const pace = Math.max(1e-6, Math.hypot(...v));
	const [far, w] = followsBy(-goes.ms, pace);
	const k = (far * KEEP_STEP) / pace;
	const way = inFrame(st, v[0] * k, v[1] * k, v[2] * k);
	// (And his hands after it, off his wrists: pointing the way it went, down.)
	const [f, s, u] = inFrame(st, v[0] / pace, v[1] / pace, v[2] / pace);
	const flat = Math.max(1e-6, Math.hypot(f, s));
	const up = Math.max(-0.6, Math.min(0.1, u * KEEP_STEP)) - 0.35;
	const to = { f: f / flat, s: s / flat, u: up };
	const snap = snapsBy(-goes.ms) * w;
	// (Coming down as his arms do, from where they were as it left them - not
	// kept up there for as long as they are his hands' after it, and drawn down
	// by his own shoulder to where his arms are by then.)
	const rides = ridesBy(-goes.ms);
	const after = (arm: Limb, was: V3, own: V3, held: number): Limb =>
		held > 0
			? handTo(
					armSent(
						arm,
						{
							f:
								(was.f + way[0] - arm.end.f + (arm.end.f - own.f) * rides) *
								w *
								held,
							s:
								(was.s + way[1] - arm.end.s + (arm.end.s - own.s) * rides) *
								w *
								held,
							u:
								(was.u + way[2] - arm.end.u + (arm.end.u - own.u) * rides) *
								w *
								held,
						},
						w,
					),
					to,
					snap * held,
				)
			: arm;
	const [R, L] = goes.fly.on!;
	const [atR, atL] = goes.fly.hands!;
	const [ownR, ownL] = goes.fly.own!;
	return {
		...sk,
		armR: after(sk.armR, atR, ownR, R),
		armL: after(sk.armL, atL, ownL, L),
	};
};

// A MAN RUN THROUGH QUICK (see scene.ts fastLegs): him as he is, but not eased
// off the men round him - his arms drawn in, his head and his weight kept off
// them or on them. Each of those is worked out every ROOM_STEP and eased
// through six of them, and a frame of the game at eight times its speed is
// past them all: every man's six steps worked out again for each picture, half
// of all it took, for an ease nobody could see in it. (Not kept: asked for as
// he goes at any other speed, he is all there.)
export const evalQuick = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): PlayerState => hipsCarried(tl, pid, t, plainNow(tl, pid, t, true));
// (A moment of it worked out: every man so, him with the ball too, and the ball
// in his hands where he has it so. Only at the moment itself: what is kept of
// any other - where a pass is caught - is as it is at any speed.)
let quickNow: number | undefined;
export const quickMoment = <T>(t: number, f: () => T): T => {
	const was = quickNow;
	quickNow = t;
	try {
		return f();
	} finally {
		quickNow = was;
	}
};
// (In his hands, on his dribble, or his hands closing on it up off that -
// kept off his man all through that, not over to that side of him in a frame
// once he has it.)
const onHim = (
	st: Pick<PlayerState, "holding" | "dribble" | "grip">,
): boolean =>
	st.holding === true || st.dribble !== undefined || st.grip !== undefined;
const keptStates = new WeakMap<PlayerState, PlayerState>();
// A man at a step (h, ROOM_STEP's) as the things eased through the steps
// see him (see handsOff.ts): as he is bare at it (see bareAtStep - worked
// out already, for his arms drawn in off the men round him), his arms drawn
// in as they are there, on the beat of his steps, the ball he has kept off
// the men on him - not his feet worked out under him (see plainNow). (Kept:
// his own hands off the men, theirs off him and the ball off them all ask.)
const stepStates = new WeakMap<Track, Map<number, PlayerState>>();
export const evalStep = (
	tl: CourtTimeline,
	pid: number,
	h: number,
): PlayerState => {
	const tr = tl.tracks.get(pid);
	if (!tr) {
		return playerAt(tl, pid, h, true);
	}
	if (plain) {
		return stepNow(tl, tr, h);
	}
	const kept = perTrack(stepStates, tr);
	let st = kept.get(h);
	if (!st) {
		st = stepNow(tl, tr, h);
		keepIn(kept, h, st, STEPS_KEPT);
	}
	return st;
};
const stepNow = (tl: CourtTimeline, tr: Track, h: number): PlayerState => {
	const near = nearStep(tl, tr, h);
	if (!near.shown) {
		return near;
	}
	const off = plain ? undefined : apartMean(tl, tr.pid, h);
	const held = onHim(near);
	if (!off && !held) {
		return near;
	}
	const st = off ? leantOff({ ...near }, off) : { ...near };
	const keep = held ? keepAt(tl, tr.pid, h) : undefined;
	if (keep) {
		st.keep = keep;
	} else {
		// (Posed already, to see who is in whom: that pose, leant.)
		const q = poses.get(near);
		if (q) {
			poses.set(st, st.apart ? leantPose({ ...q }, st.apart) : q);
		}
	}
	return st;
};
// (Him at the step but for what the rest of them, so far, make of him: how he
// is leant off a man he would be in - see apartNow - and the ball kept off
// them. Kept: every man near him asks.)
const nearSteps = new WeakMap<Track, Map<number, PlayerState>>();
const nearStep = (tl: CourtTimeline, tr: Track, h: number): PlayerState => {
	if (plain) {
		return nearNow(tl, tr, h);
	}
	const kept = perTrack(nearSteps, tr);
	let st = kept.get(h);
	if (!st) {
		st = nearNow(tl, tr, h);
		keepIn(kept, h, st, FRONT_KEPT);
	}
	return st;
};
const nearNow = (tl: CourtTimeline, tr: Track, h: number): PlayerState => {
	const { pid } = tr;
	const bare = withWay(tl, bareAtStep(tl, tr, h).st, h);
	if (!bare.shown || bare.moved) {
		return bare;
	}
	// (One copy of him, as he is bare kept: the rest set on it.)
	const st = { ...bare };
	// (His arms swung in time with his own steps, his own way of carrying
	// them - as plainNow has them: swung to where they are not, they are
	// kept off a man they are not at.)
	const style = ownStyleOf(tl, pid);
	if (style) {
		st.style = style;
	}
	const striding = STEP_KINDS[st.anim] !== undefined;
	if ((striding || st.from) && !feetAct(tr, h)) {
		const beat = beatAlone(tl, tr, h);
		if (beat !== undefined) {
			if (striding) {
				st.phase = beat;
			}
			if (st.from) {
				st.from = onBeat(
					st.from,
					beat,
					striding ? st.mirror === true : undefined,
				);
			}
		}
	}
	// (And as men on film go, his arms, his chest and his weight on his steps
	// theirs - see plainNow: kept off a man as his stride's own picture has
	// them, it is arms he does not have that are, and his own are thrown out
	// of the man in the frame they get to him.)
	const bears = bearsAt(tl, tr, h, st);
	if (bears) {
		bouncesTo(st, bears.spot);
		st.goes = bears;
		st.x += bears.onX * bears.w;
		st.y += bears.onY * bears.w;
	}
	const w = tuckStep(tl, tr, perTrack(tuckSteps, tr), h);
	if (w[0] > 0 || w[1] > 0) {
		st.armsIn = [w[0], w[1]];
	}
	const on = pressMean(tl, pid, h);
	if (on) {
		pressed(tl, st, tr, on, h);
	}
	return st;
};
// Where each man on the floor stands at t (his feet's spot, not worked out
// any further than that).
export const standingAt = (
	tl: CourtTimeline,
	t: number,
): { pid: number; x: number; y: number }[] => {
	const out: { pid: number; x: number; y: number }[] = [];
	for (const tr of tl.tracks.values()) {
		if (tr.pid < 0) {
			continue;
		}
		const si = lastFirst(tr.shown, t);
		if (si < 0 || !tr.shown[si]![1]) {
			continue;
		}
		const p = spotAt(tr, t, false);
		out.push({ pid: tr.pid, x: p.x, y: p.y });
	}
	return out;
};
// A man at a moment, all but the ball kept off the men on him.
// (`kept`: kept for whatever asks for him at that moment again - not a
// moment looked at only once, a step the ball kept off the men on him is
// worked out at (see keepRaw): kept, it would put out of the memo a moment
// the frames ask for again and again.)
const evalPlain = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	kept = true,
): PlayerState => {
	let byT = memos.get(tl);
	if (!byT) {
		byT = new Map();
		memos.set(tl, byT);
	}
	const had = byT.get(t)?.get(pid);
	if (had) {
		return had;
	}
	const st = plainNow(tl, pid, t);
	if (kept) {
		let at = byT.get(t);
		if (!at) {
			at = new Map();
			keepIn(byT, t, at, MEMO_MOMENTS);
		}
		at.set(pid, st);
	}
	return st;
};
// How far each foot is through its own steps (see LegClock): down, how far
// through its time down (0 to 1); swinging through, 1 and how far through
// that.
export const clockOf = (
	feet: readonly [FootHere, FootHere],
): LegClock | undefined => {
	const x = (f: FootHere) =>
		f.air
			? undefined
			: f.down
				? f.stance
				: f.swing === undefined
					? undefined
					: 1 + f.swing;
	const r = x(feet[0]);
	const l = x(feet[1]);
	return r === undefined && l === undefined ? undefined : [r, l];
};
// (Where the ball is in his hands, on him as he is: see wayAt.)
const waysAt = (
	tl: CourtTimeline,
	st: PlayerState,
	t: number,
): BallAt | undefined => {
	const tr = st.holding && st.shown ? tl.tracks.get(st.pid) : undefined;
	const at = tr && wayAt(tl, tr, t);
	// (Going by film of a man holding it, his hands have it where that man's did.)
	const f = at && filmNow(tl, tr!, t);
	const w = f ? 1 - f.held * f.w : 1;
	return at && w < 1 ? (w > 0 ? [at[0], at[1], at[2] * w] : undefined) : at;
};
const withWay = (
	tl: CourtTimeline,
	st: PlayerState,
	t: number,
): PlayerState => {
	const ballAt = waysAt(tl, st, t);
	return ballAt ? { ...st, ballAt } : st;
};
const NOT_UPRIGHT: Pick<PlayerState, "upright"> = {};
const plainNow = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	// (See playerAt.)
	bare = false,
): PlayerState => {
	// (Moving by himself: see mover/men.ts.)
	const self = bare ? 0 : selfShare(tl, pid, t);
	const alone = self >= 1 ? byHimself(tl, pid, t) : undefined;
	if (alone) {
		const off = apartAt(tl, tl.tracks.get(pid)!, t);
		return off ? leantOff(alone, off) : alone;
	}
	// (Nobody else's yet: what follows is put on him as it is worked out, not
	// all of him made over again for each of it.)
	const st = playerAt(tl, pid, t, bare);
	const at = waysAt(tl, st, t);
	if (at) {
		st.ballAt = at;
	}
	const style = ownStyleOf(tl, pid);
	if (style) {
		st.style = style;
	}
	const tr = tl.tracks.get(pid);
	const striding = STEP_KINDS[st.anim] !== undefined && !feetAct(tr, t);
	const feet = tr && st.shown ? feetAt(tl, tr, t) : undefined;
	if (tr && feet) {
		// (On steps of his own his stride's bob is theirs - see ridingOf -
		// never his stride picture's: nor is the picture's carried on out
		// of a stride he eases out of (see playerAt), or he is thrown up
		// off the floor in a frame, going into a catch off his run, a
		// shot, a shuffle - and dropped back onto it as the next move
		// comes.)
		const lifted = liftedOut(st.from);
		if (lifted > 0) {
			st.z = Math.max(0, st.z - lifted);
		}
		// (Up off the floor other than as his stride has him - a jump - his
		// feet as high as his move has them: only over the floor his own.)
		const shot = st.z > 0 ? filmShotAt(tl, tr, t) : undefined;
		const aloft = !shot && st.z > AIR_Z && jumpingAt(tr, t);
		// (Each leg's stride picture on its own foot's steps - see LegClock.)
		const clock = aloft ? undefined : clockOf(feet.feet);
		st.feet = aloft
			? [
					aloftFoot(feet.feet[0], !!filmFor(tl)),
					aloftFoot(feet.feet[1], !!filmFor(tl)),
				]
			: feet.feet;
		if (shot) {
			// (As filmed, but as high as he is here.)
			const up = st.z;
			st.aloft = 0;
			// (And down onto the floor as that man's came down, whatever is left of it.)
			st.feet = st.feet.map((f) =>
				f.down
					? f
					: {
							...f,
							lift: f.lift + up * smooth01((1 - (f.swing ?? 0)) / FILM_LANDS),
						},
			) as [FootHere, FootHere];
		}
		if (clock) {
			st.clock = clock;
		}
		// (Or a stride under a move done on the run - a catch, say: his legs
		// that stride's, as far as it has them.)
		const under =
			!striding &&
			st.stride !== undefined &&
			st.stride.w > 0 &&
			STEP_KINDS[st.stride.anim] !== undefined &&
			!feetAct(tr, t)
				? st.stride
				: undefined;
		// (His stride's beat his steps': his arms and hips go with them.)
		const beatAt = feet.phase ?? feet.after ?? beatPast(tl, tr, t);
		if (under) {
			st.stride = { ...under, phase: beatAt ?? under.phase };
		} else if (striding) {
			st.phase = beatAt ?? st.phase;
		}
		// (A foot swinging through, mid-swing, his stride's own, as far as
		// his legs are drawn as a stride's - his move's, one under it, or
		// one he is easing out of or into: a walk into holding the ball he
		// has just caught, a catch on the run into his jog - handed over
		// between that and his own step only as fast as the one eases into
		// the other, not thrown from the one to the other in a frame. Going as
		// men on film do - see bearsAt - it is his own all the way through:
		// his steps have it off the floor as theirs were, see moves/swing.ts.)
		const fw = !aloft && st.from ? clamp01(st.from.w) : 0;
		const share = aloft
			? 0
			: (striding ? 1 : under ? clamp01(under.w) : 0) * (1 - fw) +
				(fw > 0 ? strideShare(st.from!) * fw : 0);
		const bears = bearsAt(tl, tr, t, st);
		const given = bears ? 0 : share;
		if (given > 0) {
			st.feet = st.feet.map((f) =>
				f.down || f.swing === undefined || f.air || !f.stride
					? f
					: {
							...f,
							w: f.w * (1 - ownSwing(f.swing, f.swingMs) * given),
							on: f.w,
						},
			) as [FootHere, FootHere];
		}
		// (Easing out of a stride on these same steps - a jog into a walk,
		// or a backpedal - its arms swing on in time with them as they
		// ease out, not thrown to where they were on the beat it had by
		// how far he had gone.)
		// (Turned the way his strides go, if he is striding - not the way
		// a move he eases into has his hands: a left-handed contest off a
		// backpedal is no backpedal swung the other way round.)
		if (st.from && beatAt !== undefined) {
			st.from = onBeat(
				st.from,
				beatAt,
				STEP_KINDS[st.anim] !== undefined ? st.mirror === true : undefined,
			);
		}
		const pace = paceOver(tr, t);
		// (Up off the floor between two stretches, out of riding as his
		// steps had him only as fast as his legs go over to his move's own
		// - see feetUp - not his hips dropped to where those put them in a
		// frame as he leaves the floor, a foot left hanging under him
		// dropped with them; and back into it as fast, coming down.)
		// (And the rest of him where his weight on his steps has him: checked
		// as each foot bites, his feet where they came down.)
		if (bears) {
			const on = bears.w * (feet.ease ?? 0);
			bouncesTo(st, bears.spot);
			st.goes = bears;
			st.x += bears.onX * on;
			st.y += bears.onY * on;
			// (As filmed, how far he is tipped over his feet for how hard he goes
			// is in how he carries himself already.)
			const by = (bears.film ?? 0) * bears.w;
			if (by > 0 && st.tip && st.over) {
				st.over = [st.over[0] - st.tip[0] * by, st.over[1] - st.tip[1] * by];
				st.tip = [st.tip[0] * (1 - by), st.tip[1] * (1 - by)];
			}
		}
		const ride =
			aloft && !feet.up
				? undefined
				: bears
					? borneRide(
							bears,
							feet.ease ?? 0,
							// (All of him going so: none of it a stride's.)
							bears.w >= 1
								? undefined
								: ridingOf(st, feet.ease ?? 0, feet.duty, pace),
						)
					: ridingOf(st, feet.ease ?? 0, feet.duty, pace);
		const riding = st.from
			? ([feet.ease ?? 0, feet.duty, pace] as const)
			: undefined;
		if (riding && !ride) {
			st.riding = riding;
		}
		if (ride) {
			const { upright } =
				!aloft && pace > BACK_UP_FROM ? uprightOf(st, pace) : NOT_UPRIGHT;
			if (!aloft && striding && feet.beat) {
				st.feet = hipsThen(st, feet.beat, ride[1], feet.duty);
			}
			st.ride = ride;
			if (riding) {
				st.riding = riding;
			}
			if (upright !== undefined) {
				st.upright = upright;
			}
		}
		// (Up off the floor between steps only as his stride's picture has
		// him, of what of his hips does not ride as it has them - less as
		// he slows, none stood.)
		if (striding) {
			st.z =
				feet.phase === undefined
					? 0
					: bounceAt(st.anim, feet.phase) *
						FOOT_BOUNCE *
						clamp01((feet.pace - FOOT_BOUNCE_V[0]) / FOOT_BOUNCE_V[1]) *
						(1 - (ride?.[1] ?? 0));
		} else if (!aloft && ride && isGait(st.anim)) {
			// (Walking backward no more than that either.)
			st.z *= 1 - ride[1];
		}
	} else if (tr && st.from && (st.from.w > 0 || (st.from.arms ?? 0) > 0)) {
		// (Up off his feet altogether - off the end of his steps into a
		// jump: the stride he eases out of still on the beat his steps
		// had, not thrown to where it would be counted by how far he went.)
		const beatAt = beatPast(tl, tr, t);
		if (beatAt !== undefined) {
			st.from = onBeat(st.from, beatAt);
		}
		const bears = bearsAt(tl, tr, t, st);
		if (bears) {
			st.goes = bears;
		}
	}
	if (st.goes?.pass) {
		byFilm(st, 1 - st.goes.pass.w);
	}
	if (tr && st.goes?.film && st.taking) {
		const film = boardArms(tl, tr, t) * st.goes.film;
		if (film > 0) {
			byFilm(st, 1 - film);
		}
	}
	// (Real movement on him, as staged - see moves/: up and down as the
	// captured man went, not as his stride's picture has him.)
	const mv = !st.shown
		? undefined
		: self > 0
			? himselfOn(tl, st, t)
			: movedAt(
					(tl as CourtTimeline & { moves?: Moves }).moves,
					libraryNow(),
					pid,
					t,
				);
	if (mv) {
		// (His eyes where they were, on the ball or the way he goes:
		// his head turned back for his shoulders turned as the captured
		// man's were, and for his hips drawn round off his path.)
		const look =
			(st.look ?? 0) -
			(mv.off.yaw * 180) / Math.PI +
			trunkOf(mv.j).twist * mv.w;
		// (Drawn where the captured man's steps take him - see
		// moves/player.ts's HELD.)
		st.x += mv.off.x;
		st.y += mv.off.y;
		st.yaw += mv.off.yaw;
		st.look = Math.max(-LOOK_MOST, Math.min(LOOK_MOST, look));
		st.moved = mv;
		st.z *= 1 - mv.w;
	}
	return st;
};
// MOVING BY HIMSELF (see mover/men.ts): a man without the ball, the network's all
// through, but for his eyes - on the ball, as anybody's are - and what he says
// with an arm. (Nothing else of him worked out: his steps, his arms and how he
// carries himself are all in it.)
const NO_SEG = { keys: [], plants: [] } as unknown as Moved["seg"];
const NOT_OFF = { x: 0, y: 0, yaw: 0 };
const movedSelf = (j: Float32Array, w: number): Moved => ({
	j,
	w,
	seg: NO_SEG,
	lib: [],
	k: 0,
	off: NOT_OFF,
});
const himselfOn = (
	tl: CourtTimeline,
	st: PlayerState,
	t: number,
): Moved | undefined => {
	const me = selfAt(tl, st.pid, t, st);
	return me && movedSelf(me.j, me.w);
};
const selfShare = (tl: CourtTimeline, pid: number, t: number): number =>
	plain || staging || making ? 0 : shareOf(tl, pid, t);
const selfNow = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): PlayerState | undefined =>
	selfShare(tl, pid, t) >= 1 ? byHimself(tl, pid, t) : undefined;
// (The men on the floor with anything to keep their hands off: not one moving
// by himself - his arms are a real man's, never through his own body - with
// nobody within ALONE feet of him.)
const ALONE = 4.2;
export const standingNear = (tl: CourtTimeline, t: number) => {
	const all = standingAt(tl, t);
	return all.filter(
		(p) =>
			all.some((q) => q !== p && Math.hypot(q.x - p.x, q.y - p.y) < ALONE) ||
			selfShare(tl, p.pid, t) < 1,
	);
};
const byHimself = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): PlayerState | undefined => {
	const tr = tl.tracks.get(pid)!;
	const g = tr.arms[lastT0(tr.arms, t)];
	if (g && t < g.t1 + ARM_AFTER) {
		return undefined;
	}
	const me = selfAt(tl, pid, t);
	if (!me) {
		return undefined;
	}
	const { x, y, yaw, j } = me;
	const moving = spotAt(tr, t).moving;
	const look = lookToward(tl, t, me, yaw, tr) + trunkOf(j).twist;
	return {
		pid,
		team: tr.team,
		shown: true,
		x,
		y,
		z: 0,
		yaw,
		anim: moving ? "jog" : "ready",
		phase: 0,
		moving,
		look: Math.max(-LOOK_MOST, Math.min(LOOK_MOST, look)),
		moved: movedSelf(j, 1),
	};
};
// (An arm on its way back down.)
const ARM_AFTER = 400;
const offSpans = new WeakMap<CourtTimeline, (readonly [number, number])[]>();
const bodyFor = (tl: CourtTimeline, pid: number): Body =>
	ownBody(tl.gaits?.get(pid)?.inches ?? 78);
const TURNS_IN = [40, 200, 360] as const;
const GAME: Game = {
	spot: (tr, t) => spotAt(tr, t),
	// (The way he has meant to face over the moments before: a man takes some
	// time to come round to it, his own way.)
	yaw: (tl, tr, t) => {
		let x = 0;
		let y = 0;
		for (const back of TURNS_IN) {
			const at = Math.floor((t - back) / TURN_STEP) * TURN_STEP;
			const yaw = targetOnBeat(tl, tr, at);
			x += Math.cos(yaw);
			y += Math.sin(yaw);
		}
		return Math.atan2(y, x);
	},
	ball: (tl, t) => ballSpot(tl, t),
	off: (tl) => {
		let on = offSpans.get(tl);
		if (!on) {
			on = [
				...deadSpansOf(tl).map(([a, b]) => [a, b] as const),
				...shownFast(tl),
				...(tl.jumps ?? []).map(([a, tip]) => [a, tip + TIPPED_MS] as const),
			].sort((a, b) => a[0] - b[0]);
			offSpans.set(tl, on);
		}
		return on;
	},
	him: (tl, pid, t) => {
		const st = plainNow(tl, pid, t, true);
		if (!st.shown) {
			return undefined;
		}
		const b = bodyFor(tl, pid);
		return {
			sk: armsDrawn(st, b, poseOf(st)),
			on: (p) => bodyPoint(st, p),
			down: [st.feet?.[0].down ?? true, st.feet?.[1].down ?? true],
			ankle: b.ankleH,
			leg: b.thigh + b.shin,
		};
	},
	apart: (tl, tr, t) => {
		const me = spotAt(tr, t);
		let d = Infinity;
		for (const o of tl.tracks.values()) {
			if (o.pid >= 0 && o.pid !== tr.pid && shownAt(tl, o.pid, t)) {
				const s = spotAt(o, t);
				d = Math.min(d, (s.x - me.x) ** 2 + (s.y - me.y) ** 2);
			}
		}
		return Math.sqrt(d);
	},
	leg: (tl, pid) => {
		const b = bodyFor(tl, pid);
		return b.thigh + b.shin;
	},
	hoopX: 41.75,
};
// The men on the floor made ahead, a little at a time: over the next step of
// the game's - or, just cut to, all there is of them then.
export const selvesAhead = (
	tl: CourtTimeline,
	pids: readonly number[],
	t: number,
	cut = false,
): (() => void)[] =>
	moverAhead(GAME, tl, pids, t, cut).map((bit) => () => {
		inOnePicture(bit);
	});

// HIS FEET, STEP BY STEP (the new possession sim's men - see
// possession/footsteps.ts): planned a stretch at a time - all his time on
// the floor, through whatever he does there (a screen, a jab, setting his
// feet for a shot), stepping to where it has his feet; each stretch ending
// as he leaves the floor or goes into a move his legs go their own way in
// (sat down, knocked over) - the first time it is looked at.
export type FootHere = {
	x: number;
	y: number;
	// How far up off where it stands (feet), which way it points (radians),
	// how far up onto its toes (0 to 1).
	lift: number;
	yaw: number;
	roll: number;
	// How much his legs go to it, rather than to his move's own (0 to 1):
	// eased over from his move's into a stretch and back out of it (see
	// FOOT_EASE_MS).
	w: number;
	// Down on the floor (if up on its toes), not swinging through.
	down: boolean;
	// Up off the floor with him in his jump: as high as his move has it -
	// only where it is over the floor is the plan's.
	air?: boolean;
	// (And off it already as he left it, swinging through: it goes on with him,
	// as high up under him as it was - not left behind over the floor, dropped
	// to it in the one frame.)
	along?: boolean;
	// (And still as it was on the floor - see FootAt.)
	round?: boolean;
	// Swinging through from one step to the next: how far through (0 to 1) -
	// and where it comes down, from under him as he will be then, and where
	// it came up from, from under him as he was then (each here from where
	// he is now), and how much his legs go there (as w).
	swing?: number;
	land?: Swung;
	lifted?: Swung;
	// (Down: where it came down, from under him as he was then (here from
	// where he is now), and how much of that his hips still give to it -
	// see LOAD_MS.)
	landed?: Swung;
	keep?: number;
	// (How long it is up, all told - ms - and how far over the floor it goes.)
	swingMs?: number;
	takes?: readonly [number, number];
	// (And whether it is a stride - see STRIDE_LEAST.)
	stride?: boolean;
	// (Down between two steps: how far through its time down, 0 to 1 - see
	// LegClock - and how far down at the hips he has time to come for it, see
	// deepFor.)
	stance?: number;
	deep?: number;
	// (How much of a walking man's step it is - down, or coming down: see
	// walksOnto.)
	walks?: number;
	// (How much his legs go to his feet at all, as w is before a stride's
	// own picture takes a foot swinging through - see hipsOver.)
	on?: number;
	// (How much of it is as filmed, and how far round his knee is then - see
	// FootAt.)
	film?: number;
	knee?: number;
	straight?: number;
};
// (Where a foot swinging through comes down or came up: when (ms), and how
// much lower his hips ride then than now - a typical man's feet, see
// hipsThen.)
// (And coming down on his heel, its toes up over it so far, under 0 - as
// `roll` there.)
type Swung = {
	x: number;
	y: number;
	w: number;
	t: number;
	drop?: number;
	roll?: number;
	deep?: number;
};
// (A stretch's edges: what his legs are doing on the other side - up in a
// jump, so they go over to it once he is off the floor, and come down out
// of it onto his steps; or in a move of their own on the floor (sat down,
// knocked over), so they ease over to it and back on the floor.)
type FootEdge = "air" | "act";
type FootSpan = {
	t0: number;
	t1: number;
	// (On the floor from when to when round it - see PlayerGoer.)
	on: readonly [number, number];
	into?: FootEdge;
	out?: FootEdge;
	// (Up off both feet as it ends - a jump shot - not off one: from his
	// dip, when he starts down into it, ms.)
	upBoth?: boolean;
	dip?: number;
};
// (Jumps he goes up off both feet for: set on them first.)
const UP_BOTH = (anim: AnimName): boolean =>
	(anim.startsWith("shoot") && anim !== "shootStand") || anim === "fade";
type FootPlanAside = { plan: FootPlanner; from: number; upTo: number };
type FootPlan = {
	spans: FootSpan[];
	plans: (FootPlanner | undefined)[];
	// Where each was begun: its stretch's start - or, just cut to far into
	// it, a moment before what was shown (see fromCut).
	from: number[];
	// And how far on each has been worked out (ms).
	upTo: number[];
	// The other one of a stretch the play shown and the next one are both in,
	// and whether the one above is the next one's (see planNear).
	aside?: (FootPlanAside | undefined)[];
	next?: boolean[];
	// Which are the steps kept with the game, read out of it and held now
	// (see keptSteps) - and the stretches, the last asked for last.
	kept?: boolean[];
	read?: number[];
	// How far through them their steps alone are kept (see stepsIn).
	lean?: number;
	// What he is carried off his path by, to be over his feet (see footingAt).
	footing?: Footing;
	// The film he goes by through each stretch (see AS FILMED).
	films?: (Filmed | undefined)[];
	// (As he is by it at the moment asked for last.)
	now?: FilmNow;
	// (And when, before that is known.)
	ranges?: [number, number][][];
};
// (Just cut to more than so far into a stretch, ms: his steps begun this
// long before the moment shown.)
const FOOT_CUT = 3000;
const FOOT_BACK = 1000;
const footPlans = new WeakMap<Track, FootPlan>();
// (Worked out ahead of a cut, a piece of it here and a piece there: as far on
// from the last as this, ms, it is still the same place.)
const FOOT_ON = 8000;
// THE PLAY SHOWN, AND THE ONE CUT TO NEXT. The next is worked out while this
// one is still on (see scene.ts's cutAhead), a piece of it between each two
// frames - and a man may be in the one long stretch through both, his steps
// begun afresh for the next at the moment cut to. With room for only one of
// the two, each frame of this play threw the next one's out and planned his
// steps from the stretch's start - a minute and more of them - and the next
// piece threw those out again: ten frames' work and more in each, for the last
// seconds of a play. So the two are kept, side by side - the one asked for
// last the plan's own, the other put aside - and only ever its own is begun
// afresh for either: which of the two is the next play's, `next` says.
//
// The one to go on with at `t`, made the plan's own: the one worked out up to
// about there, or else the shown play's for a frame of it, the next one's for
// a piece of that. (Once cut to, the next is the play shown.)
const planNear = (plan: FootPlan, k: number, t: number): void => {
	const other = plan.aside?.[k];
	const now = plan.plans[k];
	const next = plan.next?.[k] === true;
	const near = (from: number, upTo: number, on: number) =>
		t >= from && t - upTo <= on;
	const isHere =
		!other ||
		!now ||
		near(plan.from[k]!, plan.upTo[k]!, next ? FOOT_ON : FOOT_CUT) ||
		(!near(other.from, other.upTo, next ? FOOT_CUT : FOOT_ON) &&
			next === cutTo);
	if (!isHere) {
		plan.aside![k] = { plan: now, from: plan.from[k]!, upTo: plan.upTo[k]! };
		plan.plans[k] = other.plan;
		plan.from[k] = other.from;
		plan.upTo[k] = other.upTo;
		plan.next![k] = !next;
	}
	if (!cutTo && plan.next?.[k] && t >= plan.from[k]!) {
		plan.next[k] = false;
	}
};
// (A stretch shorter than this, ms, is not worth stepping.)
const FOOT_SPAN_LEAST = 400;
// Up off the floor between steps all his stride has him from this much
// faster than so slow (feet a second), none slower - (as a share of how far
// up his stride's own picture has him) where his hips do not ride as his
// stride has them (see ridingOf).
const FOOT_BOUNCE_V = [2, 6] as const;
const FOOT_BOUNCE = 0.4;
// HIS HIPS OVER HIS OWN STEPS (see poses.ts strideHips): riding as his
// stride has them, not as low as his stride picture's lower foot puts them
// (a little higher or lower each step as one leg or the other is the lower,
// and down, not up, as it leaves the floor) - eased over from the move
// before as he eases out of it (as much as each is a stride: none of a
// move that is not), and as his steps take over his legs from his move's
// and give them back (`ease`).
//
// And down in his legs as hard as he gets going, pulls up or cuts - his
// knees bent under him over the feet he plants (see sunk): not stopped dead
// from a run, or set off, at the height he runs at.
//
// And backpedalling at a pace, up on his legs: down in his stance giving
// ground a step or two at a time, but going back fast - getting back on
// the break, say - his hips about as high as a man's running forward at
// that pace, BACK_UP feet higher than the backpedal's picture by
// BACK_UP_BY feet a second, eased up from BACK_UP_FROM. (NBA men on film,
// side-on: hips over the lower ankle some 0.81 of the leg backpedalling a
// jog's pace or more, the same as running forward; down in the picture's
// backpedal at every pace, 0.69 to 0.71, against 0.85 to 0.9 forward.)
// His trunk up out of the backpedal's forward lean as far again, by
// BACK_LEAN_OFF degrees (film: some 16 degrees on at a jog's pace, 7 going
// back hard, against the picture's 22).
const BACK_UP = 0.4;
const BACK_LEAN_OFF = 12;
const BACK_UP_FROM = 4;
const BACK_UP_BY = 9;
// (How fast he goes over BACK_UP_DT either side of t, ms: smooth from one
// run to the next, as his hips are - not dropped to nothing for a moment
// between two.)
const BACK_UP_DT = 120;
const paceOver = (tr: Track, t: number): number => {
	const a = spotAt(tr, t - BACK_UP_DT, false);
	const b = spotAt(tr, t + BACK_UP_DT, false);
	return Math.hypot(b.x - a.x, b.y - a.y) / ((2 * BACK_UP_DT) / 1000);
};
const backUpright = (pace: number): number =>
	clamp01((pace - BACK_UP_FROM) / (BACK_UP_BY - BACK_UP_FROM));
const backUp = (anim: AnimName, pace: number): number =>
	anim === "back" ? BACK_UP * backUpright(pace) : 0;
// (Each move as much of it as shows: the one he is in, and each he is
// still easing out of - itself, maybe, still easing out of the one before
// it, as blendPose shows them - not only the last: or, changing again
// before the last change is over, his hips go from what the two of them
// showed to all of the one he was easing into, in a frame.)
type Ridden = {
	anim: AnimName;
	phase: number;
	stride?: Blend["stride"];
	stepLen?: [number, number];
	from?: Blend;
};
// (Or, `arms`, only his arms still easing out of it.)
const easedOutOf = (st: Ridden, arms = false): [Ridden, number][] => {
	const out: [Ridden, number][] = [];
	let share = 1;
	let at: Ridden | undefined = st;
	for (let k = 0; at && share > 0.001 && k <= BLEND_DEPTH; k++) {
		const f: Blend | undefined = at.from;
		const fw: number = f ? clamp01((arms ? f.arms : undefined) ?? f.w) : 0;
		out.push([at, share * (1 - fw)]);
		share *= fw;
		at = fw > 0 ? f : undefined;
	}
	return out;
};
// (Eased out of a backpedal, or into one, as he eases from the one move to
// the other - not his trunk thrown up or down in a frame as they hand over.)
const uprightOf = (
	st: PlayerState,
	pace: number,
): Pick<PlayerState, "upright"> => {
	let w = 0;
	for (const [m, share] of easedOutOf(st)) {
		w += m.anim === "back" ? share : 0;
	}
	return w > 0 ? { upright: w * backUpright(pace) } : {};
};
const ridingOf = (
	st: PlayerState,
	ease: number,
	duty?: number,
	pace = 0,
): [number, number] | undefined => {
	// (Each on the same steps - see onBeat - as long down on each.)
	let w = 0;
	let hips = 0;
	let up = 0;
	for (const [m, share] of easedOutOf(st)) {
		const h =
			share > 0 ? strideHips(m.anim, m.phase, m.stepLen, duty) : undefined;
		if (h !== undefined) {
			w += share;
			hips += h * share;
			up += backUp(m.anim, pace) * share;
		}
	}
	if (w <= 0 || ease <= 0) {
		return undefined;
	}
	return [(hips + up) / w - sunk(st.over), w * ease];
};
// HOW HE CARRIES HIMSELF AS HE GOES, as NBA men on film do (see
// moves/bearing.ts): on steps of his own in any of these, told his path and
// his steps, the rest of him is what theirs was - not a picture of a walk, a
// jog, a slide. `w`: how much of him is, easing out of something else he was
// at, or into it.
// (`easy`: and how much of that is a stroll - see strollAt.)
// (`waves`: how much of his arms is a guard's waved at a man throwing it in -
// an act of its own - and not how men have them, see WAVES_IN.)
export type Bears = {
	q: Pose;
	hips: number;
	w: number;
	easy: number;
	waves: number;
	// How far his weight on his steps has him from where his path does (x, y:
	// feet, on the floor) - see weighsOn.
	onX: number;
	onY: number;
	// How much of him goes as filmed (see AS FILMED) - and his hands with the ball
	// in them, holding it.
	film?: number;
	filmed?: number;
	// (In his jump shot: how far the ball is on his shooting hand, not between
	// the two, whether that is his left, how far his fingers are laid on it -
	// till his wrist snaps through - whether he has let it go, and how far
	// through it he is.)
	shot?: ShotHands;
	held?: number;
	// (Passing it, or taking a pass, on film of one: how much his arms are that
	// man's - and which hand of his it goes from, or comes to, if just the one.)
	pass?: { w: number; one: "L" | "R" | undefined };
	// On his dribble, or just off it: his arms so (see moves/handler.ts), and
	// where the ball comes down by him.
	hands?: Pose;
	spot?: BounceSpot;
	// How much each hand is on his dribble (0 to 1, his right and his left):
	// all of it, the one it is in; coming on, or off, one it comes over into
	// or has just come out of.
	on?: readonly [number, number];
};
const BEARS = new Set<AnimName>([
	"walk",
	"jog",
	"run",
	"sprint",
	"drift",
	"back",
	"backWalk",
	"sideStep",
	"slide",
	"shuffle",
	"dribble",
	"dribbleWalk",
	"dribbleIdle",
	"dribbleHesi",
	"dribbleHesiBack",
	"dribbleJab",
	"dribbleJabDeep",
	"dribbleRocker",
	"dribbleShake",
	"dribbleInOutR",
	"dribbleInOutL",
	"dribbleInOutBigR",
	"dribbleInOutBigL",
	"ready",
	"help",
	"guard",
	// (Stood with the ball in his hands, those his stance's, the rest of him as
	// alive as any man waiting: his weight from one foot to the other, his chest
	// and his knees never still.)
	"hold",
	"triple",
	"tripleHigh",
	"tripleSweep",
	"easy",
]);
// (Up on a man throwing it in, his arms waving, eased into and out of it over
// this long, ms.)
const WAVES_IN = 250;
const wavesAt = (tr: Track, t: number): number => {
	const act = actAt(tr, t);
	return act?.anim === "guard"
		? smooth01(Math.min(t - act.t0, act.t1 - t) / WAVES_IN)
		: 0;
};
// (His back to the basket, and through what he goes into off it: down in his
// legs, this much on that scale - see postGame.ts.)
const LOW_BACKED = 2;
// (Of those, down in his stance as he goes, LOW_DOWN below the middle of
// men going as fast - in .3 of a foot, as all he is told of how low he is; his own way of it, LOW_OWN of how low that has him; and up
// and down as he goes, as a man on film did - see WHAT HE DOES OF HIS OWN.
// Film: men sliding .26 below it on
// the middle, one in ten 1.2 below; backpedalling, right on it.)
const BEARS_LOW = new Set<AnimName>(["slide", "shuffle", "guard"]);
// (Sat down in his triple threat, this much below men on the middle, and at the
// least so far down in how he waits: he is about to go. See moves/poise.ts.)
const FACED_UP = new Set<AnimName>(["triple", "tripleHigh", "tripleSweep"]);
const LOW_FACED = 1.4;
// (Down for the ball held low, up on his feet with it up over his head: all
// of that with it as low as the first of these (feet), none as high as the
// other.)
const SUNK_WAY = [2.6, 5] as const;
// (And his weight over onto the foot on the side it is on: his hips this far
// that way, feet, for each it is.)
const WAY_SHIFT = 0.24;
const sunkFor = ([u, , w]: BallAt): number =>
	1 +
	w * (0.25 - 1.45 * smooth01((u - SUNK_WAY[0]) / (SUNK_WAY[1] - SUNK_WAY[0])));
const POISE_FACED = 0.9;
const LOW_DOWN = 0.3;
const LOW_OWN = 0.45;
// (How low he goes along is one thing, how he sits in his stance another: one
// or the other, by how far `down` in it he is.)
const ownLow = (style: RunStyle, down: number): number =>
	style.rides + (style.low - style.rides) * down;
// (And on the ball, this much lower again: film's men on it 2.8 feet up at the
// hips to 3.0 for ours.)
const LOW_ON = 0.4;
// (His arms his own to swing: no ball in them, or on its way in or out.)
// (Closing on it, or coming off it, they are his move's only as far as his
// hands are on it - see gripped: given up all at once, they were thrown from
// how he was swinging them to how his stride's picture has them, and back, in
// a frame.)
const armsFree = (x: {
	anim: AnimName;
	dribble?: number;
	holding?: boolean;
	held?: unknown;
	grip?: number;
}): number =>
	x.dribble === undefined && !x.holding && !x.held ? 1 - (x.grip ?? 0) : 0;
// (Holding the ball, how much his arms are the film's: see AS FILMED. All of
// it right up to letting go of his shot - and as his hands close on it, or come
// off it, no less than that: catching it as filmed, never his stride's arms for
// the moment before it is a catch.)
const armsHeld = (
	x: { anim: AnimName; dribble?: number },
	goes: Bears | undefined,
): number =>
	x.dribble !== undefined || !goes
		? 0
		: PASSED.has(x.anim)
			? Math.max(goes.pass?.w ?? 0, goes.held ?? 0)
			: BEARS.has(x.anim)
				? Math.max(goes.held ?? 0, goes.shot?.w ?? 0, goes.pass?.w ?? 0)
				: 0;
// (With the ball: his arms his move's, the rest of him as men go.)
const BORNE_KEYS = [
	"legs",
	"lean",
	"twist",
	"tilt",
	"hipTilt",
	"sideBend",
	"lines",
	"hipN",
	"kneeN",
	"hipF",
	"kneeF",
	"wide",
	"wideN",
	"wideF",
	"spinN",
	"spinF",
	"footN",
	"footF",
	"toe",
	"toeN",
	"toeF",
	"plant",
] as const satisfies readonly (keyof Pose)[];
const borneUnder = (q: Pose, goes: Bears, anim: AnimName): Pose => {
	const borne = goes.q;
	const out = { ...q };
	if (BEARS.has(anim)) {
		for (const k of BORNE_KEYS) {
			out[k] = borne[k];
		}
		return out;
	}
	// (Passing it, or taking one, as much as he goes as filmed: his chest round
	// to where it goes, or comes from, as that man's was if his arms are.)
	const by = goes.filmed ?? 0;
	const round = goes.pass?.w ?? 0;
	for (const k of BORNE_KEYS) {
		out[k] = q[k] + (borne[k] - q[k]) * (k === "twist" ? round : by);
	}
	return out;
};
// (His own way of it, the same all game, as men on film were.)
const ownBearings = new Map<number, Float32Array>();
const ownBearing = (pid: number): Float32Array => {
	let own = ownBearings.get(pid);
	if (!own) {
		own = bearingOwn((k) => styleUnit(pid, 90 + k));
		ownBearings.set(pid, own);
	}
	return own;
};
// ON THE BALL: how he has his hands and his chest guarding the man with it, as
// men doing it on film (see moves/onBall.ts), laid over how he goes. Whoever
// of theirs is nearest a man with the ball in play is on him: all of it this
// near him (feet), none this far off.
const ON_NEAR = [7.5, 10] as const;
// Worked out every ON_STEP ms, kept, and read over so many of them either side
// of now: a pass, another man picking him up, one thing done with his hands
// and then the next, all eased - no hand goes over in a frame.
const ON_STEP = 80;
const ON_BACK = 3;
const ON_FORWARD = 2;
// (The ball this far - feet - to the side of the man with it that his hand on
// it is.)
const ON_SIDE = 1.2;
// (Going ahead at this pace and up - feet a second - he runs: after a man who
// has beaten him, his arms swing as anybody's.)
const ON_RUNS = [7, 11] as const;
type OnBall = { guard: number; man: number; w: number };
const NOBODY_ON: OnBall = { guard: -1, man: -1, w: 0 };
const onBallKept = new WeakMap<CourtTimeline, Together<OnBall>>();
const ON_KEEP = 32 * PLAYS_KEPT;
// (Who is on the ball, of everybody's together: asked of every beat any of
// them looks back over for which way he was turned.)
const ON_BALL_KEEP = 128 * PLAYS_KEPT;
// (And while nobody moves - see whileStill - all of them, till that is done:
// each man's strides are worked out all through a part, one man after
// another, and every one of the five guarding asks it of every beat.)
let onBallStill: { tl: CourtTimeline; kept: Map<number, OnBall> } | undefined;
// (Who guards the man with the ball at t, as they all are right then, and how
// near him he is, 0 to 1.)
export const onBallAt = (tl: CourtTimeline, t: number): OnBall =>
	onBallWorked(tl, t);
const onBallWorked = (tl: CourtTimeline, t: number): OnBall => {
	const seg = ballSegAt(tl, t);
	const man =
		seg?.kind === "hold" && !seg.dead ? tl.tracks.get(seg.pid) : undefined;
	if (!man) {
		return NOBODY_ON;
	}
	whereAt(man, t);
	const x = wX;
	const y = wY;
	// (Out of bounds with it, throwing it in, he is nobody's to guard so.)
	if (x < 0 || x > COURT_W || y < 0 || y > COURT_H) {
		return NOBODY_ON;
	}
	let guard = -1;
	let near: number = ON_NEAR[1];
	for (const tr of tl.tracks.values()) {
		if (tr.team !== man.team && shownAt(tl, tr.pid, t)) {
			whereAt(tr, t);
			const d = Math.hypot(wX - x, wY - y);
			if (d < near) {
				near = d;
				guard = tr.pid;
			}
		}
	}
	return guard < 0
		? NOBODY_ON
		: {
				guard,
				man: man.pid,
				w: smooth01((ON_NEAR[1] - near) / (ON_NEAR[1] - ON_NEAR[0])),
			};
};
const onBallOnBeat = (tl: CourtTimeline, b: number): OnBall => {
	// (A game being staged, its ball still being written: as it is now.)
	if (plain) {
		return onBallWorked(tl, b * ON_STEP);
	}
	// (Shown, not staged: kept from frame to frame - see inOnePicture.)
	const apart = stillNow !== 0 && !showing;
	if (apart && onBallStill?.tl !== tl) {
		onBallStill = { tl, kept: new Map() };
	}
	const kept = apart ? onBallStill!.kept : together(onBallKept, tl);
	let on = kept.get(b);
	if (!on) {
		on = onBallWorked(tl, b * ON_STEP);
		keepIn(kept, b, on, apart ? Infinity : ON_BALL_KEEP);
	}
	return on;
};
// How much he is the man guarding the ball at t (0 to 1), eased between
// beats.
// (Or, `his`, how much he is the man with it, guarded.)
const guardsBall = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	his = false,
): number => {
	const b = Math.floor(t / ON_STEP);
	const u = t / ON_STEP - b;
	const on = (k: number) => {
		const q = onBallOnBeat(tl, k);
		return (his ? q.man : q.guard) === tr.pid ? q.w : 0;
	};
	const w = on(b);
	return w + (on(b + 1) - w) * u;
};
type HandsOwn = {
	while: number;
	habit: Float32Array;
	was: Float32Array;
	next: Float32Array;
};
const handsOwns = new Map<number, HandsOwn>();
const handsAwhile = (pid: number, i: number): Float32Array =>
	handsPick((k) => styleUnit(pid + 0.37 * i, 200 + k));
const handsOwn = (pid: number, i: number): HandsOwn => {
	let own = handsOwns.get(pid);
	if (!own) {
		own = {
			while: i,
			habit: handsPick((k) => styleUnit(pid, 200 + k)),
			was: handsAwhile(pid, i),
			next: handsAwhile(pid, i + 1),
		};
		handsOwns.set(pid, own);
	} else if (own.while !== i) {
		own.was = own.while === i - 1 ? own.next : handsAwhile(pid, i);
		own.next = handsAwhile(pid, i + 1);
		own.while = i;
	}
	return own;
};
const HANDS_TOLD: HandsTold = [0, 0, 0, 0, 0];
// (How he goes, told off where he is this long either side, ms.)
const ON_PACE = 80;
// How he has them on beat `b`: SAYS' numbers, and how much of him it is last.
const handsWorked = (
	tl: CourtTimeline,
	tr: Track,
	b: number,
): Float32Array | undefined => {
	const on = onBallOnBeat(tl, b);
	const man =
		on.guard === tr.pid && on.w > 0 ? tl.tracks.get(on.man) : undefined;
	if (!man) {
		return undefined;
	}
	const t = b * ON_STEP;
	whereAt(tr, t - ON_PACE);
	const bx = wX;
	const by = wY;
	whereAt(tr, t + ON_PACE);
	let vx = ((wX - bx) * 500) / ON_PACE;
	let vy = ((wY - by) * 500) / ON_PACE;
	if (Math.hypot(vx, vy) >= TIP_JUMP) {
		vx = 0;
		vy = 0;
	}
	const yaw = yawAt(tl, tr, t);
	const c = Math.cos(yaw);
	const s = Math.sin(yaw);
	const [f, l] = offHim(vx, vy, c, s);
	const runs = smooth01((f - ON_RUNS[0]) / (ON_RUNS[1] - ON_RUNS[0]));
	if (runs >= 1) {
		return undefined;
	}
	whereAt(tr, t);
	const x = wX;
	const y = wY;
	whereAt(man, t);
	const dx = wX - x;
	const dy = wY - y;
	// (The ball off to the side of him it is on, as his own man looks at him.)
	const his = yawAt(tl, man, t);
	const [ahead, over] = offHim(dx, dy, c, s);
	HANDS_TOLD[0] = ahead;
	HANDS_TOLD[1] = over;
	HANDS_TOLD[2] =
		((ballHand(tl, on.man, t) === "L" ? 1 : -1) *
			ON_SIDE *
			(Math.sin(his) * dy + Math.cos(his) * dx)) /
		Math.max(1, Math.hypot(dx, dy));
	HANDS_TOLD[3] = f;
	HANDS_TOLD[4] = l;
	const at = t / HANDS_WHILE + styleUnit(tr.pid, 141);
	const i = Math.floor(at);
	const own = handsOwn(tr.pid, i);
	const out = new Float32Array(HANDS_SAYS + 1);
	onBallHands(HANDS_TOLD, own.habit, own.was, own.next, smooth01(at - i), out);
	out[HANDS_SAYS] = on.w * (1 - runs);
	return out;
};
const handsKept = new WeakMap<Track, Map<number, Float32Array | null>>();
const handsOnBeat = (
	tl: CourtTimeline,
	tr: Track,
	b: number,
): Float32Array | null => {
	let kept = handsKept.get(tr);
	if (!kept) {
		kept = new Map();
		handsKept.set(tr, kept);
	}
	let q = kept.get(b);
	if (q === undefined) {
		q = handsWorked(tl, tr, b) ?? null;
		keepIn(kept, b, q, ON_KEEP);
	}
	return q;
};
// How much of him is on the ball at `t` (0 to 1), how he has his hands and his
// chest left in ON_SAYS. (Nothing told across a cut: `from`, `to`.)
const ON_SAYS = new Float32Array(HANDS_SAYS);
const guardingAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	from: number,
	to: number,
): number => {
	const at = t / ON_STEP;
	let all = 0;
	let w = 0;
	ON_SAYS.fill(0);
	for (let b = Math.ceil(at - ON_BACK); b <= Math.floor(at + ON_FORWARD); b++) {
		if (b * ON_STEP < from || b * ON_STEP >= to) {
			continue;
		}
		const u = b < at ? (at - b) / ON_BACK : (b - at) / ON_FORWARD;
		const share = (1 - u * u) ** 2;
		all += share;
		const q = handsOnBeat(tl, tr, b);
		if (q) {
			const k = share * q[HANDS_SAYS]!;
			w += k;
			for (let i = 0; i < HANDS_SAYS; i++) {
				ON_SAYS[i] = ON_SAYS[i]! + k * q[i]!;
			}
		}
	}
	if (w <= 0) {
		return 0;
	}
	for (let i = 0; i < HANDS_SAYS; i++) {
		ON_SAYS[i] = ON_SAYS[i]! / w;
	}
	return w / all;
};
// (His arms theirs, forward of straight down as theirs were whatever his chest
// does; and his chest down as theirs was, ON_LEAN of the way from how he goes.)
const ON_LEAN = 0.75;
const SAYS_AT = Object.fromEntries(SAYS.map((k, i) => [k, i])) as Record<
	(typeof SAYS)[number],
	number
>;
const ON_ARMS = [
	["shN", "elN", "abN", "elbowN"],
	["shF", "elF", "abF", "elbowF"],
] as const;
const onTheBall = (says: Float32Array, w: number): void => {
	const lean = SAYS_AT.lean;
	says[lean] = says[lean]! + (ON_SAYS[8]! - says[lean]!) * ON_LEAN * w;
	for (const [i, arm] of ON_ARMS.entries()) {
		for (const [j, key] of arm.entries()) {
			const at = SAYS_AT[key];
			const to = ON_SAYS[i * 4 + j]! - (j === 0 ? says[lean]! : 0);
			says[at] = says[at]! + (to - says[at]!) * w;
		}
	}
};
const BEAR_TOLD = new Float64Array(TOLD);
const BEAR_SAYS = new Float32Array(SAYS.length);
const STROLL_FEET: [StrollFoot, StrollFoot] = [
	{ ahead: 0, since: 0, until: 0, yaw: 0 },
	{ ahead: 0, since: 0, until: 0, yaw: 0 },
];
const STROLL = {} as Stroll;
// (Film's men's ankles, a man with legs LEG long - see bearing.ts.)
const FILM_ANKLE = 0.25;
const BEAR_AT: Pt = { x: 0, y: 0 };
// A point on the floor `dx`, `dy` from him, forward and to his left of the way
// he faces (`c`, `s`: the cosine and the sine of it).
const offHim = (
	dx: number,
	dy: number,
	c: number,
	s: number,
): [number, number] => [dx * c + dy * s, dx * s - dy * c];
// (A foot has been down this long, ms, before its next step at the most, a man
// going: any longer and he had stood on it.)
const STOOD_LONG = 400;
// Where a foot is at `t`, on its way between its steps or down on one (x, y,
// the way it points), and how far through its round it is (see stoodAt). Up, it
// is left behind him as men's are on film (see moves/swing.ts leftBehind).
const BEAR_STEP = new Float64Array(4);
// (Both of his as they are now: see goingAs.)
const NOW_STEPS = new Float64Array(8);
const stepAt = (steps: readonly FootStep[], t: number): void => {
	const i = Math.max(0, lastT0(steps, t));
	const a = steps[i]!;
	const b = steps[i + 1];
	if (!b || t <= a.t1) {
		BEAR_STEP[0] = a.x;
		BEAR_STEP[1] = a.y;
		BEAR_STEP[2] = a.yaw;
		BEAR_STEP[3] = stoodAt(
			t < a.t0 ? 9 : (t - a.t0) / 1000,
			!b || !Number.isFinite(a.t1) ? 9 : (a.t1 - t) / 1000,
		);
		return;
	}
	const T = Math.max(1, b.t0 - a.t1);
	const u = clamp01((t - a.t1) / T);
	// (How far his hips go while it is up: as much of its step as it is up for.)
	const goes = T / (T + Math.min(STOOD_LONG, Math.max(0, a.t1 - a.t0)));
	const { pace, across } = swungAs(
		(b.x - a.x) * goes,
		(b.y - a.y) * goes,
		T,
		a.yaw,
	);
	const e = u * u * (3 - 2 * u) - goes * leftBehind(pace, across, u);
	BEAR_STEP[0] = a.x + (b.x - a.x) * e;
	BEAR_STEP[1] = a.y + (b.y - a.y) * e;
	BEAR_STEP[2] = a.yaw + wrapAngle(b.yaw - a.yaw) * e;
	BEAR_STEP[3] = 1 + u;
};
// (How much he stands on a foot of his at `t`, 0 to 1: none of it swinging
// through or as it comes down or goes up, all of it STOOD_ON ms from either.)
const STOOD_ON = 400;
const stoodOn = (steps: readonly FootStep[], t: number): number => {
	const i = Math.max(0, lastT0(steps, t));
	const a = steps[i]!;
	const till = steps[i + 1] ? a.t1 - t : Infinity;
	return smooth01(Math.min(i > 0 ? t - a.t0 : Infinity, till) / STOOD_ON);
};
// How far round from the way he faces a foot points (radians, to his left),
// `yaw` so far off it as it was put down: no further out or in than men's go
// on film (degrees, all but one in two hundred). He turning on past that over
// it, it is round on its ball with him - see A FOOT TURNS ON ITS BALL in
// poses.ts, drawn so - and the same either side of straight back. (Told as it
// was put down, a man come right round over his feet had one go from half a
// turn off to his left to half a turn off to his right in a frame - further
// than any man's on film, either way - and his chest was thrown with it.)
const BEAR_TOES_OUT = 84;
const BEAR_TOES_IN = 53;
const toesOff = (foot: 0 | 1, yaw: number): number => {
	const side = foot === 0 ? -1 : 1;
	const out = (wrapAngle(yaw) * 180 * side) / Math.PI;
	return (
		(pastBack(
			out,
			Math.max(-BEAR_TOES_IN, Math.min(BEAR_TOES_OUT, out)),
			(BEAR_TOES_OUT - BEAR_TOES_IN) / 2,
		) *
			side *
			Math.PI) /
		180
	);
};
// (His path either side of now, no further than he has been on the floor and
// not across a cut: BEAR_SPOTS spots, twice BEAR_SPOT ms apart, a stretch
// between two of them round each of PATH_AT's moments - none told from less
// than BEAR_LEAST ms of it.)
const BEAR_SPOTS = PATH_AT.length + 1;
const BEAR_SPOT = 400 / 6;
const BEAR_LEAST = 20;
const BEAR_PATH = new Float64Array(BEAR_SPOTS * 3);
// WHAT HE DOES OF HIS OWN AS HE GOES, as men on film did (see
// moves/pieces.ts): as one of them did for a while, one going as he goes all
// through it, then as another, DOES_EASE either side of going over (ms) - his
// trunk slower, DOES_SWAY: film's men keep theirs far longer than their hands.
// Each man's whiles his own, some longer than others - never two men's hands
// moving over together.
const DOES_WHILE = 1800;
const DOES_SHIFT = 200;
const DOES_EASE = 230;
const DOES_SWAY = 450;
const doesFrom = (pid: number, i: number): number =>
	(i + styleUnit(pid, 140)) * DOES_WHILE +
	(styleUnit(pid + 0.37 * i, 142) * 2 - 1) * DOES_SHIFT;
// (How he goes is told every DOES_STEP looks of it: his way over DOES_PATH
// either side, ms, his turn from the look before to the one after - as film's
// were. The way he faces is the way his feet point, between the two of them:
// they are kept with the game, and the way he turns over them is worked out
// from well back for every moment asked for ahead - it was most of what this
// took.)
const DOES_STEP = 3;
const DOES_MOST = 16;
const DOES_TOLD = new Float32Array(PIECE_TOLD * DOES_MOST);
const DOES_YAWS = new Float64Array(DOES_MOST + 2);
const DOES_FEET = new Float64Array((DOES_MOST + 2) * 2);
const DOES_PATH = 67;
const doesWorked = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	size: number,
	i: number,
): Piece => {
	const t0 = doesFrom(tr.pid, i) - DOES_EASE;
	const t1 = doesFrom(tr.pid, i + 1) + DOES_EASE;
	const long = Math.ceil((t1 - t0) / LOOK_MS) + 1;
	const n = Math.floor((long - 1) / DOES_STEP) + 1;
	// (Nothing told across a cut: as he is that side of it the middle of this
	// is.)
	const [from, to] = clearRound(tl, tr, (t0 + t1) / 2);
	const every = DOES_STEP * LOOK_MS;
	const within = (at: number) => Math.max(from, Math.min(to - 1, at));
	for (let k = 0; k < n + 2; k++) {
		const t = within(t0 + (k - 1) * every);
		const span = lastT0(plan.spans, t);
		const on = span >= 0 && t <= plan.spans[span]!.t1;
		const [R, L] = on ? stepsIn(tl, tr, plan, span, t) : [];
		if (R && L && R.length > 0 && L.length > 0) {
			stepAt(R, t);
			const right = BEAR_STEP[2]!;
			DOES_FEET[k * 2] = BEAR_STEP[3]!;
			stepAt(L, t);
			DOES_FEET[k * 2 + 1] = BEAR_STEP[3]!;
			DOES_YAWS[k] = right + wrapAngle(BEAR_STEP[2]! - right) / 2;
		} else {
			// (Up off the floor between steps: no say on where his feet are.)
			DOES_FEET[k * 2] = Number.NaN;
			DOES_FEET[k * 2 + 1] = Number.NaN;
			DOES_YAWS[k] = yawAt(tl, tr, t);
		}
	}
	const pace = 1 / Math.sqrt(size);
	for (let k = 0; k < n; k++) {
		const t = within(t0 + k * every);
		const a = Math.max(from, t - DOES_PATH);
		const b = Math.min(to - 1, t + DOES_PATH);
		whereAt(tr, a);
		const ax = wX;
		const ay = wY;
		whereAt(tr, b);
		const ms = Math.max(BEAR_LEAST, b - a);
		const vx = ((wX - ax) * 1000) / ms;
		const vy = ((wY - ay) * 1000) / ms;
		const jumps = Math.hypot(vx, vy) >= TIP_JUMP;
		const yaw = DOES_YAWS[k + 1]!;
		const c = Math.cos(yaw);
		const s = Math.sin(yaw);
		const o = k * PIECE_TOLD;
		DOES_TOLD[o] = jumps ? 0 : (vx * c + vy * s) * pace;
		DOES_TOLD[o + 1] = jumps ? 0 : (vx * s - vy * c) * pace;
		DOES_TOLD[o + 2] =
			((wrapAngle(DOES_YAWS[k]! - yaw) + wrapAngle(yaw - DOES_YAWS[k + 2]!)) *
				1000) /
			(2 * every);
		const x = (ax + wX) / 2;
		const y = (ay + wY) / 2;
		DOES_TOLD[o + 3] = facesHoop(
			endX(x < COURT_W / 2 ? 0 : 1) - x,
			COURT_H / 2 - y,
			yaw,
		);
		DOES_TOLD[o + 4] = DOES_FEET[k * 2 + 2]!;
		DOES_TOLD[o + 5] = DOES_FEET[k * 2 + 3]!;
	}
	return pickPiece(
		DOES_TOLD,
		n,
		DOES_STEP,
		long,
		styleUnit(tr.pid, 143),
		styleUnit(tr.pid + 0.37 * i, 144),
	);
};
const DOES_KEEP = 8;
const doesKept = new WeakMap<FootPlan, Map<number, Piece>>();
const pieceOf = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	size: number,
	i: number,
): Piece => {
	let kept = doesKept.get(plan);
	if (!kept) {
		kept = new Map();
		doesKept.set(plan, kept);
	}
	let piece = kept.get(i);
	if (!piece) {
		// (The oldest let go as one comes - not all of them, the ones he is in
		// worked out again: that was a third of all of this.)
		piece = doesWorked(tl, tr, plan, size, i);
		keepIn(kept, i, piece, DOES_KEEP);
	}
	return piece;
};
// What he does so at `t`, left in DOES: PIECE_SAYS numbers.
// (And how his ribs are bent over his hips, on his dribble: no piece has that.)
const DOES = new Float32Array(PIECE_SAYS + 1);
const SIDE_BEND = SAYS.indexOf("sideBend");
const doesAt = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	size: number,
	t: number,
) => {
	DOES.fill(0);
	let i = Math.floor(t / DOES_WHILE - styleUnit(tr.pid, 140));
	if (t < doesFrom(tr.pid, i)) {
		i--;
	} else if (t >= doesFrom(tr.pid, i + 1)) {
		i++;
	}
	const from = doesFrom(tr.pid, i);
	const to = doesFrom(tr.pid, i + 1);
	const over = (since: number, ease: number) =>
		smooth01((since + ease) / (2 * ease));
	const play = (j: number, start: number, w: number, trunk: number) => {
		if (trunk > 0) {
			playPiece(
				pieceOf(tl, tr, plan, size, j),
				(t - start + DOES_EASE) / LOOK_MS,
				w,
				trunk,
				DOES,
			);
		}
	};
	const arms0 = over(t - from, DOES_EASE);
	const arms1 = over(t - to, DOES_EASE);
	const trunk0 = over(t - from, DOES_SWAY);
	const trunk1 = over(t - to, DOES_SWAY);
	play(i - 1, doesFrom(tr.pid, i - 1), 1 - arms0, 1 - trunk0);
	play(i, from, arms0 - arms1, trunk0 - trunk1);
	play(i + 1, to, arms1, trunk1);
};
// HIS DRIBBLE, AS HANDLERS ON FILM HAD THEIRS (see moves/handler.ts): all of
// it, from the ball put down to it picked up, bounce by bounce - for a few of
// them as one of those men did, then as another. The hand it is in changes as
// it is on the floor, and he goes over with it.
type Dribbled = {
	t0: number;
	t1: number;
	// When it is on the floor - one more before the first of them, one after
	// the last - and the hand that has it from each of those to the next.
	hits: number[];
	hands: Hand[];
	// From which of those to which he does as one man, and as which: as far as
	// anybody has asked (see partsTo).
	parts: { a: number; b: number; piece: HandlerPiece }[];
	// How much further out to its side his arm has it, from each to the next,
	// clear of his own leg (degrees: see outBy).
	out: number[];
	// How high it comes up between each and the next (feet: see highBetween).
	high: number[];
	// How near the nearest of theirs is, every NEAR_EVERY of it (see howNear).
	near: number[];
	// Where he hesitates with it (see moves/hesitates.ts).
	hesitates?: readonly Hesitation[];
};
const dribbles = new WeakMap<readonly BallSeg[], Map<number, Dribbled>>();
const DRIBBLES_KEPT = 12;
// (No more bounces than this as one of them.)
const PART_MOST = 6;
// (No beat known of a dribble with one bounce or none: this long, ms.)
const BEAT_MS = 500;
const onDribbleOf = (s: BallSeg | undefined, pid: number): boolean =>
	s?.kind === "hold" && s.pid === pid && s.style !== "hold";
const dribbledIn = (
	tl: CourtTimeline,
	tr: Track,
	i: number,
): Dribbled | undefined => {
	const { ball } = tl;
	const { pid } = tr;
	if (!onDribbleOf(ball[i], pid)) {
		return undefined;
	}
	let start = i;
	while (onDribbleOf(ball[start - 1], pid)) {
		start--;
	}
	let all = dribbles.get(ball);
	if (!all) {
		all = new Map();
		dribbles.set(ball, all);
	}
	const kept = all.get(start);
	if (kept) {
		return kept;
	}
	let end = i + 1;
	while (onDribbleOf(ball[end], pid)) {
		end++;
	}
	const t0 = ball[start]!.t0;
	const t1 = ball[end]?.t0 ?? tl.end;
	const floors: number[] = [];
	dribbleContacts(
		tl,
		(who, t) => {
			if (who === pid) {
				floors.push(t);
			}
		},
		t0,
		t1,
	);
	const handOn = (t: number): Hand => {
		const k = ballIndexAt(tl, t);
		const seg = ball[k];
		return seg?.kind !== "hold" || seg.style === "hold"
			? "R"
			: seg.style === "cross"
				? // (By when this bounce hits the floor - in his stride, through his
					// legs: see inStride in dribbleClock.ts - not when most do: his arms
					// had it in the other hand from the one the ball came up to.)
					crossMoveAt(tl, seg, t).hand
				: bounceOf(tl, k, t).hand;
	};
	const n = floors.length;
	const gap = (k: number) => (n > 1 ? floors[k + 1]! - floors[k]! : BEAT_MS);
	const hits =
		n === 0
			? [t0 - BEAT_MS * (1 - DOWN), t0 + BEAT_MS * DOWN]
			: [floors[0]! - gap(0), ...floors, floors[n - 1]! + gap(n - 2)];
	const hands = [handOn(t0 + 1)];
	for (let k = 0; k < n; k++) {
		hands.push(handOn(Math.min(t1 - 1, floors[k]! + 1)));
	}
	const it: Dribbled = {
		t0,
		t1,
		hits,
		hands,
		parts: [],
		out: [],
		high: [],
		near: [],
	};
	keepIn(all, start, it, DRIBBLES_KEPT);
	return it;
};
// HOW HIGH HE HAS IT AT THE TOP OF EACH BOUNCE, as men do going so (see highOf in
// bounce.ts) - each a little his own way of it (OWN_HIGH feet from the lowest
// to the highest), the better with it the lower (`dribbleLow`), and no two
// bounces of his alike: as far off it as EACH_HIGH either way, half of that
// carried into the next. (NBA tracking: one man's .15 ft off another's, going
// the same; one bounce of his .3 or .4 off his others, what is off in one .4
// of it still there in the next.)
const OWN_HIGH = 0.4;
const FINE_LOW = 0.17;
const EACH_HIGH = 0.5;
const EACH_ON = 0.45;
const HIGH_DT = 200;
const HIGH_GAIN_DT = 500;
// (How near him the nearest of theirs is, feet.)
const nearestTheirs = (tl: CourtTimeline, tr: Track, t: number): number => {
	let near = NEAR_MOST;
	whereAt(tr, t);
	const [x, y] = [wX, wY];
	for (const o of tl.tracks.values()) {
		if (o.team !== tr.team && shownAt(tl, o.pid, t)) {
			whereAt(o, t);
			near = Math.min(near, Math.hypot(wX - x, wY - y));
		}
	}
	return near;
};
// (Worked out so often, ms, and in between those on the line from one to the
// next: every frame there is, it was a twentieth of all it takes to pose ten
// men.)
const NEAR_EVERY = 100;
const howNear = (
	tl: CourtTimeline,
	tr: Track,
	his: Dribbled,
	t: number,
): number => {
	const at = Math.max(0, Math.min(his.t1 - his.t0, t - his.t0)) / NEAR_EVERY;
	const i = Math.floor(at);
	const near = (k: number) =>
		(his.near[k] ??= nearestTheirs(
			tl,
			tr,
			Math.min(his.t1, his.t0 + k * NEAR_EVERY),
		));
	const a = near(i);
	return a + (near(i + 1) - a) * (at - i);
};
const highBetween = (
	tl: CourtTimeline,
	tr: Track,
	his: Dribbled,
	k: number,
): number => {
	const kept = his.high[k];
	if (kept !== undefined) {
		return kept;
	}
	const { hits, hands } = his;
	const last = hits.length - 2;
	const t = Math.max(
		his.t0,
		Math.min(his.t1 - 1, (hits[k]! + hits[k + 1]!) / 2),
	);
	const [from, to] = clearRound(tl, tr, t);
	const x = wX;
	const y = wY;
	const pace = pacedOver(tr, t, HIGH_DT);
	const on = t + HIGH_GAIN_DT;
	const near = nearestTheirs(tl, tr, t);
	wX = x;
	wY = y;
	const own = (j: number) => hash01(tr.pid + 0.0017 * hits[j]!, HIGH_KEY) - 0.5;
	const high =
		highOf({
			gap: (hits[k + 1]! - hits[k]!) / 1000,
			near,
			pace,
			gain:
				from <= t && on + HIGH_DT < to ? pacedOver(tr, on, HIGH_DT) - pace : 0,
			came: k > 0 && hands[k - 1] !== hands[k],
			goes: k < last && hands[k + 1] !== hands[k],
		}) +
		OWN_HIGH * (hash01(tr.pid, HIGH_KEY) - 0.5) -
		FINE_LOW * (tl.dribbleLow?.get(tr.pid) ?? 0) +
		EACH_HIGH * (own(k) + EACH_ON * (k > 0 ? own(k - 1) : 0));
	his.high[k] = high;
	return high;
};
// The bounce he is on (see dribbleClock.ts), as high as he has it: how high it
// is at the top of it, `high` - over to the next while it is off his hand -
// and how long that has it in his hand, down and up. (On the learned floor,
// the ball in play. Stood taking it across, a move of its own has his hands
// and the ball going round them: as it was.)
type BounceNow = {
	ph: number;
	inHand: InHand;
	high?: number;
};
const highNow = <T extends BounceNow>(
	tl: CourtTimeline,
	i: number,
	b: T,
	at: number,
	top: number,
	floor: number,
	next: number,
): T & BounceNow => {
	const seg = tl.ball[i];
	if (seg?.kind !== "hold" || !tl.gaits?.has(seg.pid) || !liveDribble(seg)) {
		return b;
	}
	const tr = tl.tracks.get(seg.pid);
	const his = tr && dribbledIn(tl, tr, i);
	if (!his) {
		return b;
	}
	const last = his.hits.length - 1;
	const k = Math.max(1, Math.min(last, lastFirstHit(his.hits, floor + 1)));
	const high = highBetween(tl, tr, his, k - 1);
	const to = k < last ? highBetween(tl, tr, his, k) : high;
	const inHand = inHandOf(
		(floor - top) / 1000,
		(next - floor) / 1000,
		high,
		to,
		at,
	);
	const out: T & BounceNow = b;
	out.inHand = inHand;
	out.high =
		high + (to - high) * smooth01((b.ph - inHand[0]) / (inHand[1] - inHand[0]));
	return out;
};
// (The last of them by then.)
const lastFirstHit = (hits: readonly number[], t: number): number => {
	let k = hits.length - 1;
	while (k > 0 && hits[k]! > t) {
		k--;
	}
	return k;
};
const bounceNow = (tl: CourtTimeline, i: number, t: number) => {
	const b = bounceOf(tl, i, t);
	return highNow(tl, i, b, DOWN, b.top, b.floor, b.next);
};
const crossNow = (
	tl: CourtTimeline,
	i: number,
	seg: CrossSegment,
	t: number,
) => {
	const b = crossMoveAt(tl, seg, t);
	return b.still
		? (b as typeof b & BounceNow)
		: highNow(tl, i, b, MOVE_BALL[b.move].down, b.top, b.impact, b.next);
};
// BEHIND HIS BACK, HIS HAND TAKES IT THERE: round the outside of his hip as it
// comes up, behind him by the time he lets it go, and out in front of him again
// at once - and his other hand comes back beside his hip for it, part of the
// way (ROUND_MEETS). How far round each is with it at `t`, his right and his
// left. (Off men on film doing it: a third of a second from beside him to
// behind him, back in front in less.)
const ROUND_IN = 340;
const ROUND_AFTER = 240;
const ROUND_MEETS = 0.45;
const roundNow = (
	tl: CourtTimeline,
	i: number,
	t: number,
): readonly [number, number] | undefined => {
	const pid = (tl.ball[i] as { pid?: number }).pid;
	let r = 0;
	let l = 0;
	// (The one he is on, about to be on, or just off.)
	for (let k = Math.max(0, i - 1); k <= i + 1; k++) {
		const seg = tl.ball[k];
		if (
			seg?.kind !== "hold" ||
			seg.style !== "cross" ||
			seg.move !== "back" ||
			seg.pid !== pid ||
			(k > i && seg.t0 > t + ROUND_IN)
		) {
			continue;
		}
		const end = (tl.ball[k + 1]?.t0 ?? tl.end) - BEFORE;
		if (k < i && end < t - ROUND_AFTER) {
			continue;
		}
		let was = -1;
		for (const at of [t - ROUND_AFTER, t, t + ROUND_IN]) {
			const b = crossNow(tl, k, seg, Math.max(seg.t0, Math.min(end, at)));
			if (b.still || b.move !== "back" || b.top === was) {
				continue;
			}
			was = b.top;
			const own = MOVE_BALL.back.down;
			const off = b.top + (b.inHand[0] / own) * (b.impact - b.top);
			const on =
				b.impact + ((b.inHand[1] - own) / (1 - own)) * (b.next - b.impact);
			const by = (at: number) =>
				t < at
					? smooth01(1 - (at - t) / ROUND_IN)
					: smooth01(1 - (t - at) / ROUND_AFTER);
			const leaves = by(off);
			const meets = ROUND_MEETS * by(on);
			r = Math.max(r, b.from === "R" ? leaves : meets);
			l = Math.max(l, b.from === "L" ? leaves : meets);
		}
	}
	return r > 0 || l > 0 ? [r, l] : undefined;
};
// How he goes from bounce `a` of it on, as those men are matched on it - each
// half of a bounce, as long as it is in the one hand - and the one he does as.
const PART_TOLD = new Float32Array(HANDLER_TOLD * (PART_MOST * 2 + 1));
const PART_TURN = 200;
const handlerWorked = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	size: number,
	his: Dribbled,
	a: number,
): HandlerPiece => {
	const { hits, hands } = his;
	let b = a + 1;
	while (b < hits.length - 1 && b - a < PART_MOST && hands[b] === hands[a]) {
		b++;
	}
	const beats = b - a;
	const n = beats * 2 + 1;
	const cross =
		(a > 0 && hands[a - 1] !== hands[a] ? CROSS_IN : 0) +
		(b < hits.length - 1 && hands[b] !== hands[a] ? CROSS_OUT : 0);
	const left = his.hands[a] === "L" ? 1 : -1;
	const [from, to] = clearRound(tl, tr, (hits[a]! + hits[b]!) / 2);
	const within = (at: number) => Math.max(from, Math.min(to - 1, at));
	const pace = 1 / Math.sqrt(size);
	const ms: number[] = [];
	for (let k = 0; k < beats; k++) {
		ms.push(hits[a + k + 1]! - hits[a + k]!);
	}
	// (Where each foot is, and how far through its round - and back, the way
	// they point, between the two of them: see doesWorked.)
	const feet = [new Float64Array(3), new Float64Array(3)] as const;
	const facing = (t: number): number => {
		const span = lastT0(plan.spans, t);
		const on = span >= 0 && t <= plan.spans[span]!.t1;
		const [R, L] = on ? stepsIn(tl, tr, plan, span, t) : [];
		if (R && L && R.length > 0 && L.length > 0) {
			stepAt(R, t);
			const right = BEAR_STEP[2]!;
			feet[0].set([BEAR_STEP[0]!, BEAR_STEP[1]!, BEAR_STEP[3]!]);
			stepAt(L, t);
			feet[1].set([BEAR_STEP[0]!, BEAR_STEP[1]!, BEAR_STEP[3]!]);
			return right + wrapAngle(BEAR_STEP[2]! - right) / 2;
		}
		feet[0].fill(Number.NaN);
		feet[1].fill(Number.NaN);
		return yawAt(tl, tr, t);
	};
	for (let k = 0; k < n; k++) {
		const h = a + (k >> 1);
		const t = within(k % 2 === 0 ? hits[h]! : (hits[h]! + hits[h + 1]!) / 2);
		const t0 = within(t - DOES_PATH);
		const t2 = within(t + DOES_PATH);
		whereAt(tr, t0);
		const ax = wX;
		const ay = wY;
		whereAt(tr, t2);
		const x = (ax + wX) / 2;
		const y = (ay + wY) / 2;
		const s = Math.max(BEAR_LEAST, t2 - t0) / 1000;
		const vx = (wX - ax) / s;
		const vy = (wY - ay) / s;
		const jumps = Math.hypot(vx, vy) >= TIP_JUMP;
		const before = facing(within(t - PART_TURN));
		const after = facing(within(t + PART_TURN));
		const yaw = facing(t);
		const c = Math.cos(yaw);
		const w = Math.sin(yaw);
		const o = k * HANDLER_TOLD;
		PART_TOLD[o] = jumps ? 0 : (vx * c + vy * w) * pace;
		PART_TOLD[o + 1] = jumps ? 0 : (vx * w - vy * c) * pace * left;
		PART_TOLD[o + 2] =
			((wrapAngle(before - yaw) + wrapAngle(yaw - after)) * 1000 * left) /
			(2 * PART_TURN);
		PART_TOLD[o + 3] = facesHoop(
			endX(x < COURT_W / 2 ? 0 : 1) - x,
			COURT_H / 2 - y,
			yaw,
		);
		for (let i = 0; i < 2; i++) {
			// (The one on the ball's side first.)
			const foot = feet[left > 0 ? 1 - i : i]!;
			const dx = (foot[0]! - x) / size;
			const dy = (foot[1]! - y) / size;
			PART_TOLD[o + 4 + i] = foot[2]!;
			PART_TOLD[o + 8 + i * 2] = dx * c + dy * w;
			PART_TOLD[o + 9 + i * 2] = (dx * w - dy * c) * left;
		}
		let near = NEAR_MOST;
		let manX = c * NEAR_MOST;
		let manY = w * NEAR_MOST;
		for (const o2 of tl.tracks.values()) {
			if (o2.team !== tr.team && shownAt(tl, o2.pid, t)) {
				whereAt(o2, t);
				const off = Math.hypot(wX - x, wY - y);
				if (off < near) {
					near = off;
					manX = wX - x;
					manY = wY - y;
				}
			}
		}
		PART_TOLD[o + 6] = manX * c + manY * w;
		PART_TOLD[o + 7] = (manX * w - manY * c) * left;
	}
	return pickHandler(
		PART_TOLD,
		ms,
		cross,
		styleUnit(tr.pid, 152),
		styleUnit(tr.pid + 0.0013 * hits[a]!, 153),
	);
};
// How he is with it at `t`, left in HANDLES: how much of him is (`w`: his arms
// go over to it and back as his moves do - see blendOwn), what of each of
// HANDLER_SAYS there is, his own right and left - and of each arm, how much
// lies on top of what bearing.ts says of it.
const ARM_KEYS = ["sh", "el", "ab", "elbow"] as const;
// (Which of what a handler's trunk does is which of what his own does, and
// which of it is the other way about with the ball in his left.)
const TRUNK_AT = (
	["lean", "twist", "tilt", "hipTilt", "sideBend", "hips", "low"] as const
).map((k): readonly [number, number, boolean] => [
	HANDLER_AT[k],
	k === "low"
		? PIECE_LOW
		: k === "sideBend"
			? PIECE_SAYS
			: PIECE_AT.indexOf(SAYS.indexOf(k)),
	k === "twist" || k === "tilt" || k === "hipTilt" || k === "sideBend",
]);
// HIS BODY GOES WITH HIS FEET, THE BALL WITH HIS HAND. Stood with it, or
// working at his man, a handler's trunk is all in the dribble. Off on it he is
// running: his chest and hips rise and fall on his own steps, and how far over
// he is comes from his pace, as anybody's does (bearing.ts has both). What a
// man on film did there went with HIS steps - and read here by the bounce, on
// another man's feet, it came at some other moment of them: his chest thrown
// forward and back and his hips dropped once every bounce, two to three times
// as far as film has a handler's, a gallop over legs that ran. So his trunk is
// that man's all of it up to the first of these paces (ft/s), none of it from
// the second: film's handlers are 12 degrees further over than bearing.ts has
// a man at a stand, 6 at 3 ft/s, 4 at 6 and level with it from 8.
const HANDLES_STOOD = [1, 8] as const;
// (His pace over so long either side, ms: a step and more, not what one step
// makes of it.)
const HANDLES_PACE = 250;
const HANDLES = {
	w: 0,
	stood: 0,
	// How near the nearest of theirs is (feet): see moves/rides.ts.
	near: 0,
	trunk: new Float32Array(TRUNK_AT.length),
	arms: [new Float32Array(4), new Float32Array(4)] as const,
	free: [0, 0] as [number, number],
	spot: [0, 0] as [number, number],
	on: [0, 0] as [number, number],
};
const HANDLED = new Float32Array(HANDLER_SAYS);
// (His weight thrown as hard as men throw it, taking the ball across: his chest
// that much further over, degrees, and down in his legs at least this far, as
// moves/level.ts has it - see moves/thrown.ts.)
const THROWN_LEAN = 12;
const THROWN_LOW = -0.75;
const DOES_LEAN = PIECE_AT.indexOf(SAYS.indexOf("lean"));
// (Hesitating as hard as men do, his chest that much further up over his hips,
// degrees, all through it, and how tall he is at the slowest of it and how low
// as he goes, as moves/level.ts has it - see moves/hesitates.ts. All of it on a
// man this near, feet, none of it the second; the most of it by who has the
// best hands.)
const HESITATES_UP = 9;
const HESITATES_TALL = 0.25;
const HESITATES_LOW = 0.5;
const HESITATES_NEAR = [8, 14] as const;
const HESITATES_FINE = [0.7, 0.3] as const;
const HESITATES: [number, number] = [0, 0];
const hesitationsOf = (
	tl: CourtTimeline,
	tr: Track,
	his: Dribbled,
): readonly Hesitation[] => {
	if (his.hesitates) {
		return his.hesitates;
	}
	const [from, to] = clearRound(tl, tr, his.t0 + 1);
	const [x, y] = [wX, wY];
	const first = Math.max(from, his.t0 - HESITATES_STEP * 4);
	const last = Math.min(to - 1, tl.end, his.t1 + HESITATES_STEP * 4);
	const at: Pt[] = [];
	for (let t = first; t <= last; t += HESITATES_STEP) {
		whereAt(tr, t);
		at.push({ x: wX, y: wY });
	}
	const [least, more] = HESITATES_FINE;
	const hands = least + more * (tl.dribbleLow?.get(tr.pid) ?? 0);
	his.hesitates = hesitationsIn(at, first).map(({ t, hard }) => ({
		t,
		hard:
			hard *
			hands *
			(1 -
				smooth01(
					(nearestTheirs(tl, tr, t) - HESITATES_NEAR[0]) /
						(HESITATES_NEAR[1] - HESITATES_NEAR[0]),
				)),
	}));
	wX = x;
	wY = y;
	return his.hesitates;
};
const HANDLES_ARMS = new Float32Array(8);
const HANDS_KEYS = [
	["shN", "elN", "abN", "elbowN"],
	["shF", "elF", "abF", "elbowF"],
] as const;
// (Onto his dribble, and off it, over so long, ms - and shown off it still, a
// while after: his move easing out of it.)
const HANDLES_IN = 300;
const HANDLES_AFTER = 700;
// (As it comes over from one hand to the other, the one on it and the other off
// it over so long, ms.)
const COMES_OVER = 200;
const handlerAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): Dribbled | undefined => {
	// (The one he is on, or just off, or about to be on.)
	let i = ballIndexAt(tl, t);
	const now = i;
	while (
		i >= 0 &&
		!onDribbleOf(tl.ball[i], tr.pid) &&
		(tl.ball[i + 1]?.t0 ?? Infinity) > t - HANDLES_AFTER
	) {
		i--;
	}
	if (
		!onDribbleOf(tl.ball[i], tr.pid) ||
		(tl.ball[i + 1]?.t0 ?? Infinity) <= t - HANDLES_AFTER
	) {
		i = now;
		while (
			i < tl.ball.length &&
			!onDribbleOf(tl.ball[i], tr.pid) &&
			(tl.ball[i + 1]?.t0 ?? Infinity) < t + HANDLES_IN
		) {
			i++;
		}
	}
	const his = dribbledIn(tl, tr, i);
	return !his || his.t0 > t + HANDLES_IN ? undefined : his;
};
// (Which of its bounces he is on.)
const onBounce = ({ hits }: Dribbled, t: number): number => {
	const last = hits.length - 1;
	let k = 0;
	while (k < last - 1 && t >= hits[k + 1]!) {
		k++;
	}
	return k;
};
// (How much of it is his: in as it starts, out as it is over.)
const howHandled = ({ t0, t1 }: Dribbled, t: number): number =>
	smooth01((t - t0 + HANDLES_IN / 2) / HANDLES_IN) *
	(1 - smooth01((t - t1) / HANDLES_IN));
const stoodWithIt = (
	tl: CourtTimeline,
	tr: Track,
	size: number,
	t: number,
): number => {
	const [from, to] = clearRound(tl, tr, t);
	const t0 = Math.max(Math.min(from, t), t - HANDLES_PACE);
	const t1 = Math.min(Math.max(to - 1, t), t + HANDLES_PACE);
	whereAt(tr, t0);
	const x = wX;
	const y = wY;
	whereAt(tr, t1);
	const s = Math.max(BEAR_LEAST, t1 - t0) / 1000;
	const pace = Math.hypot(wX - x, wY - y) / s / Math.sqrt(size);
	const [none, all] = HANDLES_STOOD;
	return 1 - Math.max(0, Math.min(1, (pace - none) / (all - none)));
};
const handlesAt = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	size: number,
	his: Dribbled,
	t: number,
) => {
	const { hits, parts, hands } = his;
	const over = (since: number, ease: number) =>
		smooth01((since + ease) / (2 * ease));
	HANDLES.w = howHandled(his, t);
	HANDLES.stood = stoodWithIt(tl, tr, size, t);
	HANDLES.near = howNear(tl, tr, his, t);
	HANDLES.trunk.fill(0);
	HANDLES.arms[0].fill(0);
	HANDLES.arms[1].fill(0);
	HANDLES.free.fill(0);
	HANDLES.spot.fill(0);
	const last = hits.length - 1;
	const k = onBounce(his, t);
	const through = (t - hits[k]!) / (hits[k + 1]! - hits[k]!);
	const beat = k + through;
	for (;;) {
		const a = parts.at(-1)?.b ?? 0;
		if (a >= last || (a > 0 && hits[a]! >= t + DOES_SWAY)) {
			break;
		}
		const piece = handlerWorked(tl, tr, plan, size, his, a);
		parts.push({ a, b: a + piece.beats, piece });
	}
	for (const part of parts) {
		const since = part.a > 0 ? t - hits[part.a]! : Infinity;
		const till = part.b < last ? t - hits[part.b]! : -Infinity;
		if (since <= -DOES_SWAY || till >= DOES_SWAY) {
			continue;
		}
		const arms = over(since, DOES_EASE) - over(till, DOES_EASE);
		const trunk = over(since, DOES_SWAY) - over(till, DOES_SWAY);
		HANDLED.fill(0);
		playHandler(part.piece, beat - part.a, 1, HANDLED);
		const left = hands[part.a] === "L";
		for (const [q, , other] of TRUNK_AT) {
			HANDLES.trunk[q]! +=
				HANDLED[q]! * trunk * HANDLES.stood * (left && other ? -1 : 1);
		}
		const on = left ? 1 : 0;
		for (let q = 0; q < 4; q++) {
			HANDLES.arms[on][q]! += HANDLED[HANDLER_AT.shN + q]! * arms;
			HANDLES.arms[1 - on]![q]! += HANDLED[HANDLER_AT.shF + q]! * arms;
		}
		HANDLES.free[1 - on]! += arms;
		HANDLES.spot[0] += HANDLED[HANDLER_AT.spotF]! * arms;
		HANDLES.spot[1] += HANDLED[HANDLER_AT.spotS]! * arms;
	}
	// (Clear of his leg while he has it, and in between two such as much as
	// both are.)
	const out = his.out[k] ?? 0;
	const beside = (j: number) =>
		hands[j] === hands[k] ? Math.min(out, his.out[j] ?? 0) : 0;
	const was = beside(k - 1);
	const next = beside(k + 1);
	HANDLES.arms[hands[k] === "L" ? 1 : 0][2]! +=
		was +
		(out - was) * smooth01(through / OUT_IN) -
		(out - next) * smooth01((through - 1 + OUT_IN) / OUT_IN);
	const all =
		t < his.t0
			? smooth01(1 - (his.t0 - t) / (HANDLES_IN / 2))
			: 1 - smooth01((t - his.t1) / HANDLES_IN);
	for (const [i, hand] of (["R", "L"] as const).entries()) {
		HANDLES.on[i] =
			all *
			(hands[k] === hand
				? 1
				: Math.max(
						hands[k - 1] === hand
							? 1 - smooth01((t - hits[k]!) / COMES_OVER)
							: 0,
						hands[k + 1] === hand
							? smooth01(1 - (hits[k + 1]! - t) / COMES_OVER)
							: 0,
					));
	}
};
// OUT ROUND HIS OWN LEG. A man on film has the ball by his knee, or out past
// it, or in front of him between the two of them - and this one's are not
// always just where that man's were. So for each bounce, how much further out
// from his side his arm has to be for the ball under his hand to be clear of
// them (degrees), looked at as he has it - and out by that, and back, all
// through that bounce: his arm goes with the ball, not the ball round his leg
// on its own.
const OUT_IN = 0.3;
const OUT_LOOKS = [0.28, 0.42, 0.56, 0.7, 0.82];
const OUT_MOST = 30;
const OUT_DROP = 1.2;
const outBy = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	inches: number,
	his: Dribbled,
	k: number,
): number => {
	const { hits, hands } = his;
	const size = (ownBody(inches).thigh + ownBody(inches).shin) / LEG;
	const side = hands[k] === "L" ? 1 : -1;
	let most = 0;
	for (const x of OUT_LOOKS) {
		const at = hits[k]! + (hits[k + 1]! - hits[k]!) * x;
		const span = lastT0(plan.spans, at);
		if (span < 0 || at < his.t0 || at > his.t1 || at > plan.spans[span]!.t1) {
			continue;
		}
		const [from, to] = clearRound(tl, tr, at);
		handlesAt(tl, tr, plan, size, his, at);
		DOES.fill(0);
		for (const [q, of] of TRUNK_AT) {
			DOES[of] = HANDLES.trunk[q]!;
		}
		const q = goingAs(
			new PlayerGoer(tl, tr, plan.spans[span]!.on),
			at,
			from,
			to,
			(t) => stepsIn(tl, tr, plan, span, t),
			tr.pid,
			inches,
			0,
			0,
			0,
			DOES,
			0,
			true,
		)?.hands;
		if (!q) {
			continue;
		}
		const sk = skeleton(TYPICAL, {
			...q,
			[side > 0 ? "wrF" : "wrN"]:
				-90 - (side > 0 ? q.shF + q.elF : q.shN + q.elN),
		});
		const arm = side > 0 ? sk.armL : sk.armR;
		const ball = underPalm(arm);
		// (His own frame, as roundLegs has the floor's.)
		const on = (v: V3): Pt3 => ({ x: v.f, y: -v.s, z: v.u });
		const legs: ReturnType<typeof limbsOf> = [];
		for (const { root, mid, end } of [sk.legR, sk.legL]) {
			legs.push(
				[on(root), on(mid), 0, TYPICAL.thighR * SHORTS],
				[on(mid), on(end), 0, TYPICAL.calfR * 0.9],
			);
		}
		const clear = roundLegs(on(ball), 0, legs, [0, side]);
		const by = Math.abs(clear.y + ball.s);
		most = Math.max(
			most,
			(Math.atan(by / Math.max(OUT_DROP, arm.root.u - ball.u)) * 180) / Math.PI,
		);
	}
	return Math.min(OUT_MOST, most);
};
// (This bounce's, and those either side.)
const clearOfLegs = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	inches: number,
	his: Dribbled,
	t: number,
) => {
	const k = onBounce(his, t);
	const last = his.hits.length - 2;
	for (let j = Math.max(0, k - 1); j <= Math.min(last, k + 1); j++) {
		his.out[j] ??= outBy(tl, tr, plan, inches, his, j);
	}
};
// (What he sells with a move on his dribble - up out of it for a hesitation,
// a shoulder thrown at his man - is his trunk's and his hips', over how he
// has the ball: `share` of the way that far through it, laid on DOES.)
const SELLS = new Set<AnimName>([
	"dribbleHesi",
	"dribbleHesiBack",
	"dribbleJab",
	"dribbleJabDeep",
	"dribbleRocker",
	"dribbleShake",
	"dribbleInOutR",
	"dribbleInOutL",
	"dribbleInOutBigR",
	"dribbleInOutBigL",
]);
const standsAt = (q: Pose): number => {
	const leg = (hip: number, knee: number) =>
		TYPICAL.thigh * Math.cos((hip * Math.PI) / 180) +
		TYPICAL.shin * Math.cos(((knee - hip) * Math.PI) / 180);
	return Math.max(leg(q.hipN, q.kneeN), leg(q.hipF, q.kneeF));
};
const sellsAt = (m: Ridden, share: number) => {
	const q = poseNow(m.anim, m.phase);
	const q0 = poseNow(m.anim, 0);
	const up =
		((standsAt(q) - standsAt(q0)) * LEG) / (TYPICAL.thigh + TYPICAL.shin);
	for (const [k, by] of [
		["lean", q.lean - q0.lean],
		["twist", q.twist - q0.twist],
		["tilt", q.tilt - q0.tilt],
		["hips", up],
	] as const) {
		DOES[PIECE_AT.indexOf(SAYS.indexOf(k))]! += by * share;
	}
};
// (Where the ball comes down by him on his dribble, as those men had it - and
// where a move that has its own way with it has it, out of that or into it.)
const spotted = (x: Blend, spot: BounceSpot): Blend => {
	const out = { ...x };
	bouncesTo(out, spot);
	return out;
};
// (Set on one of his own.)
const bouncesTo = (x: PlayerState | Blend, spot: BounceSpot | undefined) => {
	if (!spot) {
		return;
	}
	if (x.dribble !== undefined && BEARS.has(x.anim)) {
		x.bounceTo = spot;
	}
	if (x.from) {
		x.from = spotted(x.from, spot);
	}
};
// (And how much of it with his hands on his man with the ball, over how he
// has them - see onTheBall - or strolling, the ball dead.)
const DOES_ON = 1;
const DOES_STROLL = 0.5;
// (And his arms that much more of it going across or back, all of it from the
// second of these on, feet a second: read off film ten times a second and one
// man eased into the next, what a slide does to a man's hands comes out short.)
const DOES_ACROSS = 0.35;
const DOES_ACROSS_PACE = [1.5, 3.5] as const;
const acrossHands = (vx: number, vy: number, c: number, s: number): number => {
	const pace = Math.hypot(vx, vy);
	const w = smooth01(
		(pace - DOES_ACROSS_PACE[0]) / (DOES_ACROSS_PACE[1] - DOES_ACROSS_PACE[0]),
	);
	const ahead = w > 0 ? Math.max(0, (vx * c + vy * s) / pace) : 0;
	return 1 + DOES_ACROSS * w * (1 - ahead * ahead);
};
const DOES_MORE = new Float32Array(SAYS.length);
const doesMore = (
	does: Float32Array,
	says: Float32Array,
	arms: number,
	trunk: number,
) => {
	for (let k = 0; k < PIECE_LOW; k++) {
		const w = PIECE_ARMS[k] ? arms : trunk;
		if (w > 0) {
			const at = PIECE_AT[k]!;
			says[at] = says[at]! + does[k]! * w;
		}
	}
	says[SIDE_BEND] = says[SIDE_BEND]! + does[PIECE_SAYS]! * trunk;
};
// From when to when he is on the floor round `t`, no cut in it.
const CLEAR: [number, number] = [0, 0];
const clearRound = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): readonly [number, number] => {
	let from = Number.NEGATIVE_INFINITY;
	let to = Number.POSITIVE_INFINITY;
	for (const x of tl.cuts) {
		if (x <= t) {
			from = Math.max(from, x);
		} else {
			to = Math.min(to, x);
		}
	}
	const si = lastFirst(tr.shown, t);
	if (si >= 0) {
		from = Math.max(from, tr.shown[si]![0]);
		to = Math.min(to, tr.shown[si + 1]?.[0] ?? Number.POSITIVE_INFINITY);
	}
	CLEAR[0] = from;
	CLEAR[1] = to;
	return CLEAR;
};
// What each of a man's last steps weighs on him (see moves/weight.ts): worked
// out once, off his path round it, and kept while it is felt - WEIGHT_STEPS of
// them, more than are felt at once.
const WEIGHT_STEPS = 8;
type Weighed = {
	// Which steps, and where each one's go (0 to WEIGHT_STEPS).
	steps: (FootStep | undefined)[];
	next: number;
	own: Float32Array;
	// Which way he was going as each came down (x, y).
	way: Float32Array;
};
const weighed = new WeakMap<object, Weighed>();
// (His pace and way as a step comes down, off his path WEIGHT_PACE ms either
// side of it; how hard he is pushed over it, off how that changes WEIGHT_PUSH
// ms either side of WEIGHT_MID after - as smooth as film's men's were.)
const WEIGHT_PACE = 350;
const WEIGHT_MID = 100;
const WEIGHT_PUSH = 500;
const weighedOf = (who: Goer): Weighed => {
	const key = who.tr ?? who;
	let his = weighed.get(key);
	if (!his) {
		his = {
			steps: new Array<FootStep | undefined>(WEIGHT_STEPS).fill(undefined),
			next: 0,
			own: new Float32Array(WEIGHT_STEPS * WEIGHTS * 2),
			way: new Float32Array(WEIGHT_STEPS * 2),
		};
		weighed.set(key, his);
	}
	return his;
};
const weighedAt = (
	who: Goer,
	his: Weighed,
	step: FootStep,
	from: number,
	to: number,
): number => {
	const had = his.steps.indexOf(step);
	if (had >= 0) {
		return had;
	}
	const i = his.next;
	his.next = (i + 1) % WEIGHT_STEPS;
	his.steps[i] = step;
	const within = (t: number) => Math.max(from, Math.min(to - 1, t));
	// (How fast he goes from one moment to another: not at all over a jump
	// of his path, or no time.)
	const over = (a: number, b: number): [number, number] => {
		if (b - a < BEAR_LEAST) {
			return [0, 0];
		}
		who.spot(a, BEAR_AT);
		const { x, y } = BEAR_AT;
		who.spot(b, BEAR_AT);
		const vx = ((BEAR_AT.x - x) * 1000) / (b - a);
		const vy = ((BEAR_AT.y - y) * 1000) / (b - a);
		return Math.hypot(vx, vy) < TIP_JUMP ? [vx, vy] : [0, 0];
	};
	const [vx, vy] = over(
		within(step.t0 - WEIGHT_PACE),
		within(step.t0 + WEIGHT_PACE),
	);
	const mid = within(step.t0 + WEIGHT_MID);
	const before = within(mid - WEIGHT_PUSH);
	const after = within(mid + WEIGHT_PUSH);
	const came = over(before, mid);
	const goes = over(mid, after);
	const s = Math.max(BEAR_LEAST, after - before) / 2000;
	const ax = (goes[0] - came[0]) / s;
	const ay = (goes[1] - came[1]) / s;
	const pace = Math.hypot(vx, vy);
	const ux = pace > 0 ? vx / pace : 0;
	const uy = pace > 0 ? vy / pace : 0;
	his.way[i * 2] = ux;
	his.way[i * 2 + 1] = uy;
	weighStep(
		his.own,
		i * WEIGHTS * 2,
		pace,
		ax * ux + ay * uy,
		ax * uy - ay * ux,
	);
	// (Across or back, that much more: see moves/slides.ts.)
	const yaw = who.yaw(within(step.t0));
	const [ahead, left] = offHim(ux, uy, Math.cos(yaw), Math.sin(yaw));
	slideStep(
		his.own,
		i * WEIGHTS * 2,
		pace,
		ahead,
		step.foot === 0 ? -left : left,
	);
	return i;
};
// (How fast he goes from one of BEAR_PATH's spots to another: as over.)
const BEAR_PACE: [number, number] = [0, 0];
const bearPace = (i: number, j: number): [number, number] => {
	const at = (k: number, n: number) => BEAR_PATH[k * 3 + n]!;
	const s = (at(j, 0) - at(i, 0)) / 1000;
	const on = s * 1000 > BEAR_LEAST ? 1 / s : 0;
	BEAR_PACE[0] = (at(j, 1) - at(i, 1)) * on;
	BEAR_PACE[1] = (at(j, 2) - at(i, 2)) * on;
	if (Math.hypot(BEAR_PACE[0], BEAR_PACE[1]) >= TIP_JUMP) {
		BEAR_PACE.fill(0);
	}
	return BEAR_PACE;
};
// HIS WEIGHT ON HIS STEPS at `t` (see moves/weight.ts): how much higher his
// hips ride for it, how far on it has him (x, y) - feet, a man with legs LEG
// long - how hard he is getting going (x, y - ft/s a second), at what pace,
// how hard he is pulling up, and from what pace, how much of his pace he is
// only now getting, how tall and how far over that has him (degrees), his pace
// all in all and how hard he is pushed across it.
const WEIGHS = new Float64Array(13);
const weighsOn = (
	who: Goer,
	feet: readonly [readonly FootStep[], readonly FootStep[]],
	t: number,
	from: number,
	to: number,
	yaw: number,
): void => {
	WEIGHS.fill(0);
	// (Low as he is pushed, whatever step he is on: off his way over the first
	// half of BEAR_PATH's spots and the last.)
	const mid = BEAR_SPOTS >> 1;
	const came = bearPace(0, mid - 1);
	const [cx, cy] = [came[0], came[1]];
	const goes = bearPace(mid, BEAR_SPOTS - 1);
	const s = (BEAR_SPOT * mid * 2) / 1000;
	const ax = (goes[0] - cx) / s;
	const ay = (goes[1] - cy) / s;
	const ux = (cx + goes[0]) / 2;
	const uy = (cy + goes[1]) / 2;
	const pace = Math.hypot(ux, uy);
	const on = Math.hypot(goes[0], goes[1]);
	const off = Math.hypot(cx, cy);
	// (Getting going, by the way he is off to and how fast he will be; pulling
	// up, by the way he came - a man setting off from a stand, or back the way
	// he came, is pushing as hard before he has any pace at all.)
	const go = on > 0 ? Math.max(0, ax * goes[0] + ay * goes[1]) / on : 0;
	WEIGHS[5] = on;
	WEIGHS[7] = off;
	if (on > 0) {
		WEIGHS[3] = (goes[0] * go) / on;
		WEIGHS[4] = (goes[1] * go) / on;
		// (How much of that is new to him.)
		WEIGHS[8] = Math.max(
			0,
			Math.min(1, 1 - (cx * goes[0] + cy * goes[1]) / (on * on)),
		);
	}
	if (off > 0) {
		WEIGHS[6] = Math.max(0, -(ax * cx + ay * cy)) / off;
	}
	// (And how tall that has him, and how far over - see moves/level.ts.)
	const ahead = pace > 0 ? (ux * Math.cos(yaw) + uy * Math.sin(yaw)) / pace : 0;
	WEIGHS[10] =
		paceLean(pace, ahead) + setLean(on, go * Math.max(0, ahead), WEIGHS[8]!);
	WEIGHS[0] = brakeLow(off, WEIGHS[6]!);
	const across = pace > 0 ? Math.abs(ax * uy - ay * ux) / pace : 0;
	WEIGHS[9] = levelOf(pace, Math.max(on, off), ahead, go, WEIGHS[6]!, across);
	WEIGHS[11] = pace;
	WEIGHS[12] = across;

	const his = weighedOf(who);
	for (const steps of feet) {
		for (let i = lastT0(steps, t - WEIGHT_FROM); i >= 0; i--) {
			const step = steps[i]!;
			const ms = t - step.t0;
			// (None across a cut.)
			if (ms > WEIGHT_TILL || step.t0 < from) {
				break;
			}
			if (step.t0 >= to) {
				continue;
			}
			const k = weighedAt(who, his, step, from, to);
			const at = k * WEIGHTS * 2;
			const on = weightAt(his.own, at + WEIGHTS, ms);
			WEIGHS[0]! += weightAt(his.own, at, ms);
			WEIGHS[1]! += on * his.way[k * 2]!;
			WEIGHS[2]! += on * his.way[k * 2 + 1]!;
		}
	}
};
// All of that at `t`, worked out into BEAR_SAYS and GOING_ON, and how much of
// a stroll he is on (none, he isn't on steps at all): `down`, how much of what
// he does he does down in his stance, `up`, how much faced up; `st`, him, if he
// is on his dribble.
const borneSays = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	k: number,
	inches: number,
	t: number,
	down: number,
	up: number,
	style: RunStyle,
	st?: PlayerState,
): number | undefined => {
	const [from, to] = clearRound(tl, tr, t);
	const easy = strollAt(tl, tr, t);
	const on = easy < 1 ? guardingAt(tl, tr, t, from, to) : 0;
	const body = ownBody(inches);
	const size = (body.thigh + body.shin) / LEG;
	const handles = st ? handlerAt(tl, tr, t) : undefined;
	if (handles) {
		clearOfLegs(tl, tr, plan, inches, handles, t);
	}
	doesAt(tl, tr, plan, size, t);
	let thrown = 0;
	if (st && handles) {
		handlesAt(tl, tr, plan, size, handles, t);
		// (His trunk goes over to it as he gets on his dribble, as much as he is
		// stood with it.)
		const his = HANDLES.w * HANDLES.stood;
		for (let k = 0; k < PIECE_SAYS; k++) {
			if (!PIECE_ARMS[k]) {
				DOES[k] = DOES[k]! * (1 - his);
			}
		}
		for (const [k, to] of TRUNK_AT) {
			DOES[to] = DOES[to]! + HANDLES.trunk[k]! * HANDLES.w;
		}
		// (Taking it across, his chest over it: see moves/thrown.ts.)
		thrown = thrownAt(tr.nudges, t) * HANDLES.w;
		DOES[DOES_LEAN]! += THROWN_LEAN * thrown;
		// (Hesitating, his chest up over his hips, and down in his legs as he
		// goes on: see moves/hesitates.ts.)
		hesitatingAt(hesitationsOf(tl, tr, handles), t, HESITATES);
		const [up, on] = HESITATES;
		if (up > 0 || on > 0) {
			DOES[DOES_LEAN]! -= HESITATES_UP * Math.max(up, on) * HANDLES.w;
			DOES[PIECE_LOW]! +=
				(HESITATES_TALL * up - HESITATES_LOW * on) * HANDLES.w;
		}
		for (const [m, share] of easedOutOf(st)) {
			if (share > 0 && SELLS.has(m.anim)) {
				sellsAt(m, share);
			}
		}
	}
	const poise = poiseAt(tl, tr, t);
	return goingSays(
		new PlayerGoer(tl, tr, plan.spans[k]!.on),
		t,
		from,
		to,
		(at) => stepsIn(tl, tr, plan, k, at),
		tr.pid,
		inches,
		easy,
		LOW_DOWN * down +
			LOW_FACED * up +
			LOW_ON * on +
			LOW_BACKED * backedAt(tr.backs, t) +
			LOW_OWN * ownLow(style, Math.max(on, down)),
		on,
		DOES,
		poise + Math.max(0, POISE_FACED - poise) * up,
		handles !== undefined,
		thrown,
	)
		? easy
		: undefined;
};
// WORKED OUT EVERY BORNE_MS OF THE GAME, not every frame: between two of
// those, on the curve through them and the next either side - every joint of
// him within a tenth of an inch of where it would be, half the time, and under
// an inch 99 times in 100; it was a sixth of all it takes to pose ten men. (A
// referee's is kept so too: see walker.ts.) The same whenever it is asked for,
// and the step he is looked at ahead of time at (see evalStep) has it done for
// the frames that get there. Worked out there and then where that is no
// curve: by a cut or an end of his steps, on his dribble, and going over from
// one way of standing to another.
const BORNE_MS = 60;
// (As far ahead as the steps look, and behind.)
const BORNE_KEPT = 32 * PLAYS_KEPT;
// (SAYS' numbers, then GOING_ON's and how much of a stroll.)
const BORNE_SAYS = SAYS.length + 3;
type BorneKept = {
	k: number;
	down: number;
	up: number;
	says: Float64Array | undefined;
};
const bornes = new WeakMap<Track, Map<number, BorneKept>>();
const HIPS_SAY = SAYS.indexOf("hips");
// (His hips halfway from the curve through those to the one that turns least
// going by them - see curveBy: a body as heavy as his goes up and down smoothly,
// where each number worked out alone is off a little one way or the other. All
// the way there, a tenth of his spring at a run was gone with it.)
const HIPS_SMOOTH = 0.5;
// (A curve by b and then c, `a` before them and `d` after, that never turns
// all at once: drawn a sixth of the way in to those either side of each.)
const curveBy = (a: number, b: number, c: number, d: number, u: number) => {
	const v = 1 - u;
	return (
		(v * v * v * a +
			(3 * u * u * u - 6 * u * u + 4) * b +
			(3 * v * v * v - 6 * v * v + 4) * c +
			u * u * u * d) /
		6
	);
};
const BORNE_NOW = new Float64Array(BORNE_SAYS);
const borneThrough = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	k: number,
	inches: number,
	t: number,
	down: number,
	up: number,
	style: RunStyle,
): number | undefined => {
	const now = () => borneSays(tl, tr, plan, k, inches, t, down, up, style);
	if ((down !== 0 && down !== 1) || (up !== 0 && up !== 1)) {
		return now();
	}
	const g = Math.floor(t / BORNE_MS) * BORNE_MS;
	const span = plan.spans[k]!;
	const [from, to] = clearRound(tl, tr, t);
	if (
		g - BORNE_MS < Math.max(from, span.t0) ||
		g + 2 * BORNE_MS >= Math.min(to, span.t1)
	) {
		return now();
	}
	const kept = perTrack(bornes, tr);
	const at = (x: number): Float64Array | undefined => {
		let b = kept.get(x);
		if (!b || b.k !== k || b.down !== down || b.up !== up) {
			const easy = borneSays(tl, tr, plan, k, inches, x, down, up, style);
			let says: Float64Array | undefined;
			if (easy !== undefined) {
				says = new Float64Array(BORNE_SAYS);
				says.set(BEAR_SAYS);
				says.set(GOING_ON, SAYS.length);
				says[BORNE_SAYS - 1] = easy;
			}
			b = { k, down, up, says };
			kept.delete(x);
			keepIn(kept, x, b, BORNE_KEPT);
		}
		return b.says;
	};
	const b = at(g);
	if (!b) {
		return now();
	}
	const u = (t - g) / BORNE_MS;
	const a = at(g - BORNE_MS);
	const c = at(g + BORNE_MS);
	const d = at(g + 2 * BORNE_MS);
	if (!a || !c || !d) {
		return now();
	}
	for (let i = 0; i < BORNE_SAYS; i++) {
		BORNE_NOW[i] = curveThrough(a[i]!, b[i]!, c[i]!, d[i]!, u);
	}
	// (His hips on toward the smoothest curve by those: see HIPS_SMOOTH - over
	// to it from where he is worked out there and then, and back.)
	const i = HIPS_SAY;
	const w =
		HIPS_SMOOTH *
		(g - 2 * BORNE_MS < Math.max(from, span.t0) ? smooth01(u) : 1) *
		(g + 3 * BORNE_MS >= Math.min(to, span.t1) ? 1 - smooth01(u) : 1);
	BORNE_NOW[i] =
		BORNE_NOW[i]! +
		(curveBy(a[i]!, b[i]!, c[i]!, d[i]!, u) - BORNE_NOW[i]!) * w;
	for (let i = 0; i < SAYS.length; i++) {
		BEAR_SAYS[i] = BORNE_NOW[i]!;
	}
	GOING_ON[0] = BORNE_NOW[SAYS.length]!;
	GOING_ON[1] = BORNE_NOW[SAYS.length + 1]!;
	return BORNE_NOW[BORNE_SAYS - 1]!;
};
// How he carries himself at `now` (see HOW HE CARRIES HIMSELF). Up off the
// floor - into a jump off his steps - it is how he was going as he left it,
// as far as he is still easing out of that. (Forgotten in the
// frame his feet were up, he eased out of his stride's own picture instead,
// bent over at the waist where he had run upright: a man going up off a run
// to contest a shot, his chest thrown forward over his hips and back.)
const bearsAt = (
	tl: CourtTimeline,
	tr: Track,
	now: number,
	st: PlayerState,
): Bears | undefined => {
	if (plain) {
		return undefined;
	}
	let w = 0;
	let low = 0;
	let faced = 0;
	// (A stride under a move, or under the one he is still easing out of.)
	let under = false;
	for (const [m, share] of easedOutOf(st)) {
		if (m.stride && m.stride.w > 0 && BEARS.has(m.stride.anim)) {
			under = true;
		}
		if (BEARS.has(m.anim)) {
			w += share;
			low += BEARS_LOW.has(m.anim) ? share : 0;
			faced += FACED_UP.has(m.anim) ? share : 0;
		}
	}
	// (Or only his arms still on their way out of one, his legs all his move's:
	// from where they were as he went, not from its picture's all at once.)
	let of = w;
	if (w <= 0) {
		for (const [m, share] of easedOutOf(st, true)) {
			if (BEARS.has(m.anim)) {
				of += share;
				low += BEARS_LOW.has(m.anim) ? share : 0;
				faced += FACED_UP.has(m.anim) ? share : 0;
			}
		}
	}
	// (A pass thrown or caught: his only as men on film do it.)
	let passed = 0;
	for (const [m, share] of easedOutOf(st)) {
		passed += PASSED.has(m.anim) ? share : 0;
	}
	if (of <= 0 && !under && passed <= 0) {
		return undefined;
	}
	const plan = footPlanOf(tl, tr);
	const k = plan ? lastT0(plan.spans, now) : -1;
	const own = tl.gaits?.get(tr.pid);
	if (!plan || !own || k < 0) {
		return undefined;
	}
	const t = Math.min(now, plan.spans[k]!.t1);
	const f = filmNow(tl, tr, t);
	// (All of it that man's, as much as he goes as filmed.)
	const pass = of <= 0 && !under;
	if (f) {
		w += passed * f.w;
	} else if (pass) {
		return undefined;
	}
	const up = of > 0 ? faced / of : 0;
	const sunk = st.ballAt ? sunkFor(st.ballAt) : 1;
	const down = of > 0 ? low / of : 0;
	const style = st.style ?? RUN_STYLE_MID;
	const arms = f ? guardsBall(tl, tr, t) * (1 - leapsBy(tl, tr, t)) : 0;
	const handles = handlerAt(tl, tr, t);
	const filmed = (by?: Bears) =>
		filmBears(
			f!,
			by,
			arms,
			yawAt(tl, tr, t),
			(ownBody(own.inches).thigh + ownBody(own.inches).shin) / LEG,
			w,
			by || arms > 0 ? wavesAt(tr, now) : 0,
			handles,
			shotHands(tl, tr, now),
		);
	if (f && (pass || f.w >= 1) && arms <= 0 && !handles) {
		return filmed();
	}
	const easy = handles
		? borneSays(tl, tr, plan, k, own.inches, t, down, up * sunk, style, st)
		: borneThrough(tl, tr, plan, k, own.inches, t, down, up * sunk, style);
	if (easy === undefined) {
		return undefined;
	}
	const goes = goingNow(handles !== undefined && easy < 1);
	// (Bent over with his hands on his knees: down in his legs for it, his hips
	// back over his heels - see atEase.ts.)
	const e = st.ease;
	const back = e ? easedBack(e) : 0;
	const over = st.ballAt ? WAY_SHIFT * st.ballAt[1] * st.ballAt[2] : 0;
	const yaw = back > 0 || over !== 0 ? yawAt(tl, tr, t) : 0;
	const all: Bears = {
		q: goes.q,
		hips: goes.hips - (e ? easedSink(e) : 0),
		onX: goes.onX - back * Math.cos(yaw) + over * Math.sin(yaw),
		onY: goes.onY - back * Math.sin(yaw) - over * Math.cos(yaw),
		w,
		easy,
		waves: wavesAt(tr, now),
		...(goes.hands
			? {
					hands: goes.hands,
					spot: [HANDLES.spot[0], HANDLES.spot[1]],
					on: [HANDLES.on[0], HANDLES.on[1]],
				}
			: {}),
	};
	return f ? filmed(all) : all;
};
// (Waiting, where his path has his hips between his feet counts this much less:
// they stay where he has his weight, his path easing this way and that under
// him - never further over than WAIT_SHIFT feet.)
// And how low he is and how far his chest is over are his poise's to hold, not
// his to go through as he likes: WAIT_HELD less of that. (See moves/pieces.ts.)
const WAIT_HELD = 0.5;
const WAIT_STEADY = 0.5;
const WAIT_SHIFT = 0.4;
// (And stood easy, all his weight on the one leg: his shoulders so far over
// it and his hips so far round, degrees, his weight half his feet's width over.)
const LEG_TILT = 15;
const LEG_TURN = 16;
const LEG_HIP = 9;
// (How far his weight has him from where his path does, x and y: with SAYS'
// numbers in BEAR_SAYS, all goingSays leaves.)
const GOING_ON = new Float64Array(2);
// (The middle of a foot down, its ankle put down at (x, y) pointing `toes`, as
// he has it now facing `yaw`: turned with him on its ball - into MID_FOOT.)
const MID_FOOT: Pt = { x: 0, y: 0 };
const midFoot = (
	x: number,
	y: number,
	toes: number,
	yaw: number,
	foot: 0 | 1,
	body: Body,
): void => {
	const toe = body.foot * BALL_AT;
	const is = footTurned(toes, yaw, foot);
	MID_FOOT.x = x + toe * (Math.cos(toes) - Math.cos(is) / 2);
	MID_FOOT.y = y + toe * (Math.sin(toes) - Math.sin(is) / 2);
};
// How anybody on steps of his own carries himself at `t` (see Goer), on the
// floor so from `from` till `to`: `feet`, his steps through a moment, each
// foot's; `easy`, how much of a stroll he is on; `down`, how much lower than
// men on the middle; `on`, how much he is on the ball (see guardingAt);
// `does`, what he does of his own as he goes (see doesAt); `poise`, how he waits
// (see poiseAt).
const goingSays = (
	who: Goer,
	t: number,
	from: number,
	to: number,
	steps: (at: number) => readonly [FootStep[], FootStep[]],
	pid: number,
	inches: number,
	easy: number,
	down: number,
	on: number,
	does?: Float32Array,
	poise = 0,
	// On his dribble (see handlesAt).
	handles = false,
	// How far into taking the ball across, his weight thrown over with it (see
	// moves/thrown.ts).
	thrown = 0,
): boolean => {
	const body = ownBody(inches);
	const size = (body.thigh + body.shin) / LEG;
	const told = BEAR_TOLD;
	const yaw = who.yaw(t);
	const c = Math.cos(yaw);
	const s = Math.sin(yaw);
	who.spot(t, BEAR_AT);
	const hereX = BEAR_AT.x;
	const hereY = BEAR_AT.y;
	// (His way from each spot to the next, out from now either way: past the
	// ends of it, as it was there.)
	for (let i = 0; i < BEAR_SPOTS; i++) {
		const at = Math.max(
			Math.min(from, t),
			Math.min(Math.max(to - 1, t), t + BEAR_SPOT * (2 * i - BEAR_SPOTS + 1)),
		);
		who.spot(at, BEAR_AT);
		BEAR_PATH[i * 3] = at;
		BEAR_PATH[i * 3 + 1] = BEAR_AT.x;
		BEAR_PATH[i * 3 + 2] = BEAR_AT.y;
	}
	let vx = 0;
	let vy = 0;
	let nowX = 0;
	let nowY = 0;
	let facedAgo = yaw;
	let facedNext = yaw;
	for (let n = 0; n < PATH_AT.length; n++) {
		// (Now; then back from it; then on from it.)
		const i = n <= 2 ? 2 - n : n;
		if (n === 3) {
			vx = nowX;
			vy = nowY;
		}
		const ms = BEAR_PATH[i * 3 + 3]! - BEAR_PATH[i * 3]!;
		if (ms > BEAR_LEAST) {
			const x = ((BEAR_PATH[i * 3 + 4]! - BEAR_PATH[i * 3 + 1]!) * 1000) / ms;
			const y = ((BEAR_PATH[i * 3 + 5]! - BEAR_PATH[i * 3 + 2]!) * 1000) / ms;
			if (Math.hypot(x, y) < TIP_JUMP) {
				vx = x;
				vy = y;
			}
		}
		if (n === 0) {
			nowX = vx;
			nowY = vy;
		}
		const faced =
			i === 2
				? yaw
				: who.yaw(
						Math.max(
							Math.min(from, t),
							Math.min(Math.max(to - 1, t), t + PATH_AT[i]!),
						),
					);
		if (i === 0) {
			facedAgo = faced;
		} else if (i === 4) {
			facedNext = faced;
		}
		tellPath(
			told,
			i,
			vx * c + vy * s,
			vx * s - vy * c,
			i === 2 ? 0 : wrapAngle(yaw - faced),
			size,
		);
	}
	const ago = Math.max(Math.min(from, t), t + PATH_AT[0]);
	const next = Math.min(Math.max(to - 1, t), t + PATH_AT[4]);
	const feet = steps(next);
	// (Waiting, his weight on one foot more than the other: his hips over that
	// way between his feet, and his feet told from there.)
	if (feet[0].length === 0 || feet[1].length === 0) {
		return false;
	}
	weighsOn(who, feet, t, Math.min(from, t), Math.max(to, t + 1), yaw);
	const push = Math.hypot(WEIGHS[3]!, WEIGHS[4]!);
	// (Going both before it and after it, he waits for nothing: pulled up from
	// one run and straight off on another, slow and pushed by nothing for the
	// moment between, he isn't stood up out of it and thrown down again.)
	const stands = waiting(
		Math.max(Math.hypot(nowX, nowY), Math.min(WEIGHS[5]!, WEIGHS[7]!)),
		Math.max(push, WEIGHS[6]!),
	);
	const slow = stands * (1 - easy);
	let shiftX = 0;
	let shiftY = 0;
	stepAt(feet[0], t);
	NOW_STEPS.set(BEAR_STEP, 0);
	stepAt(feet[1], t);
	NOW_STEPS.set(BEAR_STEP, 4);
	let onLeg = 0;
	// (Both feet under him: coming down onto one, his hips go over between them
	// as his weight comes onto it, and back to where his way has them before
	// he picks one up - not after a foot as it goes by under him, thrown over
	// and back with every step.)
	const both = stands > 0 ? stoodOn(feet[0], t) * stoodOn(feet[1], t) : 0;
	if (both > 0) {
		midFoot(NOW_STEPS[0]!, NOW_STEPS[1]!, NOW_STEPS[2]!, yaw, 0, body);
		const rx = MID_FOOT.x;
		const ry = MID_FOOT.y;
		midFoot(NOW_STEPS[4]!, NOW_STEPS[5]!, NOW_STEPS[6]!, yaw, 1, body);
		const x = MID_FOOT.x - rx;
		const y = MID_FOOT.y - ry;
		// (Where the way he drifts has him between them counts for less - and
		// however far over that is, no further onto the one foot for this than
		// he ever is.)
		const has =
			((hereX - rx) * x + (hereY - ry) * y) / Math.max(1, x * x + y * y) - 0.5;
		const at = Math.max(-0.5, Math.min(0.5, has));
		const by = Math.max(
			Math.min(0, -LEG_MOST - at),
			Math.min(
				Math.max(0, LEG_MOST - at),
				weightOver(pid, t, poise) - WAIT_STEADY * at,
			),
		);
		onLeg = stands * both * by;
		const over =
			(stands * both * by) /
			Math.max(1, (Math.hypot(x, y) * Math.abs(by)) / WAIT_SHIFT);
		shiftX = x * over;
		shiftY = y * over;
	}
	const [shiftOn, shiftBy] = offHim(shiftX, shiftY, c, s);
	const footOff = (p: [number, number]): [number, number] => {
		p[0] -= shiftOn;
		p[1] -= shiftBy;
		return p;
	};
	who.spot(ago, BEAR_AT);
	const agoX = BEAR_AT.x;
	const agoY = BEAR_AT.y;
	const agoC = Math.cos(facedAgo);
	const agoS = Math.sin(facedAgo);
	who.spot(next, BEAR_AT);
	const nextX = BEAR_AT.x;
	const nextY = BEAR_AT.y;
	const nextC = Math.cos(facedNext);
	const nextS = Math.sin(facedNext);
	for (const foot of [0, 1] as const) {
		const mine = feet[foot];
		stepAt(mine, ago);
		const came = footOff(
			offHim(BEAR_STEP[0]! - agoX, BEAR_STEP[1]! - agoY, agoC, agoS),
		);
		stepAt(mine, next);
		const goes = footOff(
			offHim(BEAR_STEP[0]! - nextX, BEAR_STEP[1]! - nextY, nextC, nextS),
		);
		const o = foot * 4;
		const toes = toesOff(foot, yaw - NOW_STEPS[o + 2]!);
		const now = offHim(NOW_STEPS[o]! - hereX, NOW_STEPS[o + 1]! - hereY, c, s);
		const ahead = now[0];
		tellFoot(
			told,
			foot,
			NOW_STEPS[o + 3]!,
			footOff(now),
			came,
			goes,
			toes,
			size,
		);
		const step = mine[Math.max(0, lastT0(mine, t))]!;
		const strides = STROLL_FEET[foot];
		strides.ahead = ahead / size;
		strides.since = t < step.t0 ? 9000 : t - step.t0;
		strides.until = Number.isFinite(step.t1) ? step.t1 - t : 9000;
		strides.yaw = toes;
	}
	const says = BEAR_SAYS;
	if (easy < 1) {
		const hands = acrossHands(nowX, nowY, c, s);
		tellHoop(
			told,
			endX(hereX < COURT_W / 2 ? 0 : 1) - hereX,
			COURT_H / 2 - hereY,
			yaw,
		);
		// (Taking it across he is down in his legs for all of it: over, stopped and
		// pushed back, not up out of them between the one push and the next.)
		// (On his dribble, as tall as men ride on theirs: see moves/rides.ts.)
		const w = handles ? HANDLES.w : 0;
		const hoop = told[TOLD_HOOP]!;
		const rides =
			w > 0
				? WEIGHS[9]! * (1 - w) +
					w *
						ridesLow(
							WEIGHS[11]!,
							HANDLES.near,
							hoop,
							Math.hypot(WEIGHS[3]!, WEIGHS[4]!),
							WEIGHS[6]!,
							WEIGHS[12]!,
						)
				: WEIGHS[9]!;
		const level = rides + thrown * Math.min(0, THROWN_LOW - rides);
		tellLow(
			told,
			level +
				(does ? does[PIECE_LOW]! * (1 - WAIT_HELD * slow) : 0) -
				down -
				poiseLow(poise) * slow,
		);
		DOES_MORE.fill(0);
		if (does) {
			doesMore(does, DOES_MORE, hands, 1);
			DOES_MORE[SAYS_AT.lean]! *= 1 - WAIT_HELD * slow;
			DOES_MORE[SAYS_AT.hips]! *= 1 - WAIT_HELD * slow;
		}
		DOES_MORE[SAYS_AT.lean]! +=
			poiseLean(poise) * slow +
			WEIGHS[10]! +
			(w > 0 ? w * ridesLean(WEIGHS[11]!, HANDLES.near, hoop, WEIGHS[6]!) : 0);
		bearing(told, ownBearing(pid), DOES_MORE, says);
		if (handles) {
			for (const foot of [0, 1] as const) {
				ARM_KEYS.forEach((k, i) => {
					const at = SAYS_AT[`${k}${foot === 0 ? "N" : "F"}`];
					HANDLES_ARMS[foot * 4 + i] =
						HANDLES.arms[foot][i]! +
						HANDLES.free[foot]! * (says[at]! - DOES_MORE[at]!);
				});
			}
		}
		// (His weight on it - see weighsOn - and no further than men go for it.)
		const { hips } = SAYS_AT;
		says[hips] = asMenGo(hips, says[hips]! + WEIGHS[0]!);
		const drive = drives(WEIGHS[5]!, push);
		if (drive > 0) {
			const { shN, shF, elN, elF } = SAYS_AT;
			const sh = driveSwing(says[shN]!, says[shF]!, drive);
			const el = driveSwing(says[elN]!, says[elF]!, drive);
			const up = driveBend(drive, WEIGHS[8]!);
			says[shN] = says[shN]! + sh;
			says[shF] = says[shF]! - sh;
			says[elN] = says[elN]! + el + up;
			says[elF] = says[elF]! - el + up;
		}
		const back = backStopping(WEIGHS[7]!, WEIGHS[6]!);
		if (back > 0) {
			const { shN, shF, abN, abF } = SAYS_AT;
			const out = outStopping(WEIGHS[7]!, WEIGHS[6]!);
			says[shN] = says[shN]! - back;
			says[shF] = says[shF]! - back;
			says[abN] = says[abN]! + out;
			says[abF] = says[abF]! + out;
		}
		if (on > 0) {
			onTheBall(says, on);
			if (does) {
				doesMore(does, says, on * DOES_ON * hands, 0);
			}
		}
	}
	if (easy > 0) {
		strolls(STROLL_FEET, FILM_ANKLE, (i) => styleUnit(pid, 150 + i), STROLL);
		for (let i = 0; i < SAYS.length; i++) {
			const q = STROLL[SAYS[i]!];
			says[i] = easy < 1 ? says[i]! + (q - says[i]!) * easy : q;
		}
		if (does) {
			doesMore(does, says, easy * DOES_STROLL, 0);
		}
		// (Stood on one leg, his shoulders come over the hip he is on, that hip
		// up, and his hips round a little after it.)
		const { tilt, hipTilt, legs, twist } = SAYS_AT;
		says[tilt] = says[tilt]! + easy * LEG_TILT * onLeg;
		says[hipTilt] = says[hipTilt]! - easy * LEG_HIP * onLeg;
		says[legs] = says[legs]! + easy * LEG_TURN * onLeg;
		says[twist] = says[twist]! - easy * LEG_TURN * onLeg;
	}
	GOING_ON[0] = WEIGHS[1]! * size * (1 - easy) + shiftX;
	GOING_ON[1] = WEIGHS[2]! * size * (1 - easy) + shiftY;
	return true;
};
type Going = Pick<Bears, "q" | "hips" | "onX" | "onY" | "hands">;
const GOING_FROM = pose({ plant: 0, lines: 1 });
// Him so, as last left in BEAR_SAYS and GOING_ON. (`handles`: with his arms on
// his dribble - not strolling with it, the ball dead: they hang as men's do.)
const goingNow = (handles: boolean): Going => {
	const says = BEAR_SAYS;
	const q = { ...GOING_FROM };
	for (let i = 0; i < SAYS.length - 1; i++) {
		q[SAYS[i] as keyof Pose] = says[i]!;
	}
	const hands = handles ? { ...q } : undefined;
	if (hands) {
		for (const foot of [0, 1] as const) {
			for (let i = 0; i < 4; i++) {
				hands[HANDS_KEYS[foot][i]!] = HANDLES_ARMS[foot * 4 + i]!;
			}
		}
	}
	return {
		q,
		hands,
		hips:
			TYPICAL.ankleH +
			((says[SAYS.length - 1]! - FILM_ANKLE) * (TYPICAL.thigh + TYPICAL.shin)) /
				LEG,
		onX: GOING_ON[0]!,
		onY: GOING_ON[1]!,
	};
};
// How somebody goes, all at once (see goingSays; its last is whether he is on
// his dribble).
export const goingAs = (
	...told: Parameters<typeof goingSays>
): Going | undefined =>
	goingSays(...told) ? goingNow(told[12] === true) : undefined;
// (How high his hips ride: as men's do going so, as much as he goes as they
// do - and as much of the rest of him as rides on a stride's.)
export const borneRide = (
	bears: Bears,
	ease: number,
	ride: [number, number] | undefined,
): [number, number] | undefined => {
	const w = bears.w * ease;
	return w <= 0 ? ride : [bears.hips, Math.max(w, ride?.[1] ?? 0)];
};
// HOW FAR DOWN IN HIS LEGS (feet, a typical man's) for all of him tipped
// over his feet (see tipAt) - pulling up, SINK_BRAKE a degree he is tipped
// back; getting going, SINK_GO a degree tipped on; cutting, SINK_TURN a
// degree tipped in - SINK_MOST at the most. As men do: braking hard, their
// hips come down a third to half a foot over the last steps, knees bent
// 60 to 90 degrees; setting off, low over the first; planting to cut, down
// over the plant. (Dos'Santos et al. 2018, Harper et al. 2022.)
const SINK_BRAKE = 0.045;
const SINK_GO = 0.02;
const SINK_TURN = 0.025;
const SINK_MOST = 0.5;
export const sunk = (over: readonly [number, number] | undefined): number =>
	over
		? Math.min(
				SINK_MOST,
				SINK_BRAKE * Math.max(0, -over[0]) +
					SINK_GO * Math.max(0, over[0]) +
					SINK_TURN * Math.abs(over[1]),
			)
		: 0;
// (And how much lower than now his hips ride as each foot swinging through
// comes down, and as it came up - on his stride's beat, `beat` (its right
// foot down at the first, a stride the second long, ms): his legs reach for
// a foot coming down from where his hips will be then, so a runner springs
// up off one step and comes down onto the next, his hips not let down
// through the air to get to it as though he were on the floor all along.)
const hipsThen = (
	st: PlayerState,
	beat: readonly [number, number],
	w: number,
	duty?: number,
): readonly [FootHere, FootHere] => {
	const feet = st.feet!;
	// (Walking by his feet - see walksOnto - a walk's rise and fall, highest over
	// the foot he is on, whatever his stride's picture is.)
	const walks = ((feet[0].walks ?? 0) + (feet[1].walks ?? 0)) / 2;
	const high = (phase: number): number | undefined => {
		const own = strideHips(st.anim, phase, st.stepLen, duty);
		return own === undefined || walks <= 0 || st.anim === "walk"
			? own
			: own + (strideHips("walk", phase, undefined, duty)! - own) * walks;
	};
	const now = high(st.phase);
	if (now === undefined || beat[1] <= 0) {
		return feet;
	}
	const at = (p: Swung): Swung => {
		const then = high(frac((p.t - beat[0]) / beat[1]));
		return then === undefined ? p : { ...p, drop: (now - then) * w };
	};
	return feet.map((f) =>
		f.down || f.swing === undefined
			? f.down && f.landed
				? { ...f, landed: at(f.landed) }
				: f
			: {
					...f,
					...(f.land ? { land: at(f.land) } : {}),
					...(f.lifted ? { lifted: at(f.lifted) } : {}),
				},
	) as [FootHere, FootHere];
};
// His legs over from his move's to his own steps, or back, over this long
// (ms) - with his move on either side of the stretch.
const FOOT_EASE_MS = 140;
// What he is doing that is not his stride: anything but an act done on the
// run - and one of those that takes him up off the floor.
const feetAct = (tr: Track | undefined, t: number): Act | undefined => {
	const a = tr ? actAt(tr, t) : undefined;
	return a && (!STRIDE_ACTS.has(a.anim) || a.jump || a.zKeys) ? a : undefined;
};
// Acts done stood on his feet: his steps go on under them - his move has
// the rest of him, and where it would have his feet he steps to (see
// ownFeetAt). (Any other act not done on the run - sat down on the bench,
// knocked to the floor, getting up off it - has his legs its own way, as
// does any jump while he is up in it.)
const FLOOR_ACTS = new Set<AnimName>([
	...STANDING,
	// (Stood about - walked up to a man to talk, say - or with a hand up to
	// his head or to the crowd: left out, his last step was cut short and his
	// legs and arms thrown over to the picture of it in a frame.)
	"easy",
	"wipe",
	"headHands",
	"headHip",
	"headDown",
	"goggles",
	"shush",
	"iceVeins",
	"nightNight",
	"threeUp",
	"beckon",
	"clapCall",
	"timeoutT",
	"screen",
	"triple",
	"hold",
	"jab",
	"jabRip",
	"shotFake",
	"snatch",
	"pickup",
	"setShot",
	"follow",
	"guard",
	"postUp",
	"callPlay",
	"dribbleHesi",
	"dribbleJab",
	"dribbleRocker",
	"dribbleShake",
	"dribbleInOutR",
	"dribbleInOutL",
	"lowFive",
	"waitFive",
	"dap",
	"dapPat",
	"dapHug",
	"helpUp",
	"tipSet",
]);
const legsOwn = (a: Act): boolean =>
	!(STRIDE_ACTS.has(a.anim) || FLOOR_ACTS.has(a.anim) || a.jump || a.zKeys);
// (Up off the floor: higher than this, feet.)
const AIR_Z = 0.02;
// When he is up off the floor in an act, if he is (ms): his jump.
const airs = new WeakMap<Act, [number, number] | null>();
const airOf = (a: Act): [number, number] | undefined => {
	let up = airs.get(a);
	if (up === undefined) {
		up = airIn(a) ?? null;
		airs.set(a, up);
	}
	return up ?? undefined;
};
// Up in a jump at t: one of his acts has him off the floor (not the bob of
// his stride, eased out of as he goes into one).
export const jumpingAt = (tr: Track, t: number): boolean => {
	const ai = lastT0(tr.acts, t);
	for (let k = ai; k >= 0 && k >= ai - 4; k--) {
		const a = tr.acts[k]!;
		const up = a.flash || a.quiet ? undefined : airOf(a);
		if (up && t > up[0] && t < up[1]) {
			return true;
		}
	}
	return false;
};
export const airIn = (a: Act): [number, number] | undefined => {
	const D = a.t1 - a.t0;
	if (!(D > 0)) {
		return undefined;
	}
	if (a.jump) {
		const [u0, u1, peak] = a.jump;
		return u1 > u0 && peak > 0 ? [a.t0 + u0 * D, a.t0 + u1 * D] : undefined;
	}
	if (!a.zKeys) {
		return undefined;
	}
	const N = 200;
	let u0 = -1;
	let u1 = -1;
	for (let i = 0; i <= N; i++) {
		if (jumpZ(a, i / N) > AIR_Z) {
			if (u0 < 0) {
				u0 = Math.max(0, (i - 1) / N);
			}
			u1 = Math.min(1, (i + 1) / N);
		}
	}
	return u0 < 0 ? undefined : [a.t0 + u0 * D, a.t0 + u1 * D];
};
// A foot up in the air with him (see FootHere.air).
// (Written out, not copied: a copy of one of these - no two with the same
// things on them - cost a phone's browser more than working it out did.)
// (By film (`film`): turned round on its ball, up over its toes and his hips
// down for it as it had him on the floor - see FootAt round.)
const aloftFoot = (
	p: FootHere,
	film: boolean,
	roll = p.roll,
	w = p.w,
): FootHere => ({
	x: p.x,
	y: p.y,
	lift: p.down ? 0 : p.lift,
	yaw: p.yaw,
	roll,
	w,
	down: false,
	air: true,
	along: p.air ? p.along : !p.down,
	round: film,
	swing: p.swing,
	land: p.land,
	lifted: p.lifted,
	landed: p.landed,
	keep: p.keep,
	swingMs: p.swingMs,
	takes: p.takes,
	stride: p.stride,
	stance: p.stance,
	deep: p.deep,
	walks: p.walks,
	on: p.on,
});
// Where what he is doing has his feet at t, on the floor - right, left - if
// it is an act done stood on his feet: its picture's, for a man his size,
// round the way he faces. (A loop - a screen held, his triple threat - as it
// starts: it only breathes from there.)
const ownBodies = new Map<number, Body>();
const ownBody = (inches: number): Body => {
	let b = ownBodies.get(inches);
	if (!b) {
		b = bodyOf(inches);
		ownBodies.set(inches, b);
	}
	return b;
};
// HIS STEPS FIT HIS LEGS. The figure's legs are shorter for his height than
// a real man's (see poses.ts ATHLETE: under half of him, against over a
// half): stepped as a real man his height steps, every step would be too
// long for them - his feet planted out past where his legs reach, his hips
// sunk to get to them, his legs splayed. So his steps are planned as a real
// man's whose legs are as long as his are (inches): a shorter man's, a
// little quicker and each a little shorter at the pace.
export const stepInchesOf = (inches: number): number =>
	(ownBody(inches).hipH * 12) / LEG_SHARE;
// (Where a pose has his feet, right and left, over the floor.)
const feetOf = (q: Pose, body: Body, p: Pt, yaw: number): [Pt, Pt] => {
	const sk = skeleton(body, q);
	const c = Math.cos(yaw);
	const sn = Math.sin(yaw);
	// (His left is (sin, -cos) - see bodyPoint.)
	const at = (v: V3): Pt => ({
		x: p.x + v.f * c + v.s * sn,
		y: p.y + v.f * sn - v.s * c,
	});
	return [at(sk.legR.end), at(sk.legL.end)];
};
// Taking it between his legs at t - or about to, his feet going to it from
// THROUGH_LEAD before (ms), and till THROUGH_DONE of the way through the
// bounce: the hand it leaves.
const THROUGH_LEAD = 220;
const THROUGH_DONE = 0.8;
const throughLegs = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): Hand | undefined => {
	const i = ballIndexAt(tl, t);
	for (let k = i; k <= i + 1; k++) {
		const seg = tl.ball[k];
		if (seg?.kind !== "hold" || seg.pid !== pid) {
			return undefined;
		}
		if (seg.style !== "cross" || seg.move !== "legs") {
			continue;
		}
		const ms = crossMs(seg);
		const n = Math.max(0, Math.floor((t + THROUGH_LEAD - seg.t0) / ms));
		if (t + THROUGH_LEAD < seg.t0) {
			return undefined;
		}
		const from = t < seg.t0 + (n - 1 + THROUGH_DONE) * ms ? n - 1 : n;
		const left = from % 2 ? otherHand(seg.hand ?? "R") : (seg.hand ?? "R");
		const end = tl.ball[k + 1]?.t0 ?? Infinity;
		return seg.t0 + from * ms < end - 1 &&
			t < seg.t0 + (from + THROUGH_DONE) * ms
			? left
			: undefined;
	}
	return undefined;
};
const ownFeetAt = (
	tl: CourtTimeline,
	tr: Track,
	inches: number,
	t: number,
): [Pt, Pt] | undefined => {
	const act = actAt(tr, t);
	if (!act) {
		const from = throughLegs(tl, tr.pid, t);
		return (
			from &&
			feetOf(
				poseNow(moveAnim("legs", from), MOVE_BALL.legs.down),
				ownBody(inches),
				spotAt(tr, t, false),
				yawAt(tl, tr, t),
			)
		);
	}
	// (Set for a screen, his base is his steps' to plan: see bracesIn. And
	// stood about.)
	if (legsOwn(act) || act.anim === "screen" || easesIn(act.anim)) {
		return undefined;
	}
	const u = clamp01((t - act.t0) / (act.t1 - act.t0));
	if (jumpZ(act, u) > 0) {
		return undefined;
	}
	const anim = actAnimOf(tl, tr.pid, act);
	const film = filmedKeys(tl, tr, act, anim);
	const q = film
		? keyedSmooth(film.keys, actClock(act, u))
		: act.rim && act.zKeys
			? keyedSmooth(
					dunkKeysOf(anim, act.oneFoot, hungOn(act), act.thrownUp),
					actClock(act, u),
				)
			: poseNow(
					anim,
					ANIMS[anim].kind === "act"
						? actPhase(anim, actClock(act, u), act.t1 - act.t0)
						: 0,
				);
	const left = act.mirror === true || act.oneHand === "L";
	const turn = film ? filmTurnAt(film, actClock(act, u)) : 0;
	return feetOf(
		left ? mirror(q) : q,
		ownBody(inches),
		spotAt(tr, t, false),
		yawAt(tl, tr, t) + (left ? -turn : turn),
	);
};
// Down in his stance: his feet spread wide.
const STANCE_FEET = new Set<AnimName>([
	"stance",
	"guard",
	"shuffle",
	"slide",
	"stanceWide",
	"stanceHands",
	"stanceDeny",
	"stancePoint",
]);
// HOW HE WAITS. Between one thing and the next a man has one way of standing,
// and keeps to it: up straight on his legs with his feet under him and his arms
// hung, the ball the far side of the floor - or sat down over a wide base, his
// chest over his knees, it a pass away - for seconds on end, all of him together
// (see moves/poise.ts). Read every POISE_STEP ms, kept, eased between.
const POISE_STEP = 200;
const POISE_EASY = -0.9;
const poiseKept = new WeakMap<Track, BeatGrid>();
const poiseOnBeat = (
	tl: CourtTimeline,
	tr: Track,
	kept: BeatGrid,
	b: number,
): number => {
	let p = kept.get(b);
	if (Number.isNaN(p)) {
		// (How near the ball is, over the last of it and the next: he sinks as
		// it comes his way and stands up after it has gone.)
		const t = b * POISE_STEP;
		let near = 0;
		for (const at of POISE_READS) {
			const from = Math.max(t + at, tookOver(tl, t));
			const ball = ballNear(tl, from);
			whereAt(tr, from);
			near += poiseNear(Math.hypot(ball.x - wX, ball.y - wY));
		}
		// (The ball dead, as he stands with it nowhere near him, wherever it is.)
		const easy = strollAt(tl, tr, t);
		p =
			(near / POISE_READS.length) * (1 - easy) +
			POISE_EASY * easy +
			poiseOwn(tr.pid, t);
		kept.set(b, 0, p);
	}
	return p;
};
const poiseAt = (tl: CourtTimeline, tr: Track, t: number): number => {
	let kept = poiseKept.get(tr);
	if (!kept) {
		kept = new BeatGrid(1, 2);
		poiseKept.set(tr, kept);
	}
	const b = Math.floor(t / POISE_STEP);
	const u = t / POISE_STEP - b;
	const p = poiseOnBeat(tl, tr, kept, b);
	return p + (poiseOnBeat(tl, tr, kept, b + 1) - p) * u;
};
// How much he has the hoop he is nearer at his back or his side (see
// possession/footsteps.ts GUARD_SPREAD): all of it square to it or further
// round, none facing it, or a long way off - or the ball dead, guarding
// nothing (see strollAt).
const guardsHoop = (tl: CourtTimeline, tr: Track, t: number): number => {
	const live = 1 - strollAt(tl, tr, t);
	whereAt(tr, t);
	const x = endX(wX < COURT_W / 2 ? 0 : 1) - wX;
	const y = COURT_H / 2 - wY;
	const off = Math.hypot(x, y);
	const near = hoopCounts(off) * live;
	if (near <= 0 || off <= 0) {
		return 0;
	}
	const yaw = yawAt(tl, tr, t);
	const at = (x * Math.cos(yaw) + y * Math.sin(yaw)) / off;
	return near * Math.min(1, 1 - at);
};
// On a handler's wide base (see possession/footsteps.ts BASE_SPREAD): the
// man dribbling it, as much as he is working the man in front of him (see
// frontAt). His bounce goes down that much further out, past his feet (see
// bounceSpot): each foot that much wider (feet) stood, walking it, and not
// at all once he runs (going so quick, feet a second).
const BASE_WIDE: [number, number][] = [
	[1.2, 0.37],
	[3, 0.2],
	[6.5, 0.2],
	[8, 0],
];
const baseWide = (pace: number): number => {
	for (let i = 0; i < BASE_WIDE.length; i++) {
		const [v, w] = BASE_WIDE[i]!;
		if (pace <= v) {
			if (i === 0) {
				return w;
			}
			const [v0, w0] = BASE_WIDE[i - 1]!;
			return w0 + ((w - w0) * (pace - v0)) / (v - v0);
		}
	}
	return 0;
};
const handlerBase = (tl: CourtTimeline, tr: Track, t: number): number => {
	const seg = tl.ball[ballIndexAt(tl, t)];
	if (
		seg?.kind !== "hold" ||
		seg.pid !== tr.pid ||
		(seg.style !== "dribble" && seg.style !== "cross")
	) {
		return 0;
	}
	return frontAt(tl, tr, t, spotAt(tr, t)).ready;
};
// Rolling up onto its toes over the last of its time down (ms, at most
// this share of it) - his heel coming up off the floor, slowly and then
// quicker (ROLL_ON), his ankle up and forward over his toes (see poses.ts
// reachFeet): the length of his foot a lever that keeps his leg reaching back
// as he pushes off. (NBA men on film, walking or running: flat till a fifth of
// a second before it leaves the floor, a third of the way up a fifteenth of a
// second before. Up from halfway through every step, ours walked with their
// knees bent over it.)
const ROLL_MS = 200;
// A WALKING MAN COMES DOWN ONTO HIS STEP. His hips, let down as his heel
// reaches the floor out in front of him, stay down as his weight comes onto
// it - his knee giving a little under him - and rise up over it from there:
// over the first LOAD_SHARE of his time on it, LOAD_MS at the most. Not
// thrown back up the moment it is down, his hips bounced off the bottom of
// every step. (How much of that a man walking keeps - see reachFeet.)
const LOAD_MS = 360;
const LOAD_SHARE = 0.55;
const ROLL_ON = 1.5;
const ROLL_SHARE = 0.7;
// (And never quicker than this, ms, all the way up: an ankle pushes his heel
// up only so fast. A quick step - a slide, a shuffle back, a step to start
// off - down for less than twice this is up off the floor before it is all
// the way up onto its toes, not thrown up onto them in a frame or two, his
// ankle up and forward a few inches and his knee jutting out over it.)
const ROLL_QUICK_MS = 150;
// (How far up onto its toes a foot down for so long, ms, gets by the time
// it comes up, 0 to 1: as far as men's do stepping on so - `heel`, see
// moves/swing.ts - if it has the time.)
const rolledBy = (ms: number, heel = 1): number =>
	Math.min(heel, Math.min(ROLL_MS, ms * ROLL_SHARE) / ROLL_QUICK_MS);
// (Up off it with no step after - his stretch ends: a shot, say, off a
// walk - it settles back down flat over so long, ms: not dropped off its
// toes in a frame, his knee thrown straight.)
const ROLL_SETTLE_MS = 160;
const footPlanOf = (tl: CourtTimeline, tr: Track): FootPlan | undefined => {
	const own = tl.gaits?.get(tr.pid);
	if (!own || runCount(tr) === 0) {
		return undefined;
	}
	let plan = footPlans.get(tr);
	if (plan) {
		return plan;
	}
	// (No further back, or on, than a part joined live is his: see
	// CourtTimeline's liveJoins.)
	const { from = -Infinity, to = Infinity } = tl.liveJoins ?? {};
	const start = Math.max(runT0(tr, 0), from);
	const end = Math.min(runT1(tr, runCount(tr) - 1), to);
	// (On from when he came on till he goes off, wherever his first run begins
	// and his last ends: only on already as the game begins, or still as it
	// ends, does he go by them. A part's last run of a man going off is over a
	// moment before he is out of sight, and the game it is joined into has him
	// run again, parts later: his stretch ended by his last run was one there
	// and another here - his steps kept with the part never found again, and
	// planned all over in the middle of the picture. See keptSteps.)
	const on: [number, number][] = [];
	tr.shown.forEach(([w, shown], k) => {
		const off = tr.shown[k + 1]?.[0];
		const a = k > 0 ? Math.max(from, w) : Math.max(start, w);
		const b = off === undefined ? end : Math.min(to, off);
		// (On over a live join: said again there, still on the floor.)
		const last = on.at(-1);
		if (last && last[1] === w && tl.liveJoins?.at.includes(w) && shown) {
			last[1] = b;
		} else if (shown && b > a) {
			// (A shot of the picture at a time: just cut to, he has his feet
			// under him where it has him - no step of his is begun on one side
			// of a cut and comes down on the other.)
			let since = a;
			for (const c of tl.cuts) {
				if (c < since || c >= b) {
					continue;
				}
				if (c > since) {
					on.push([since, c]);
				}
				since = c + PUT_MS;
			}
			on.push([since, b]);
		}
	});
	// (His legs not his steps': up in a jump, or in a move of their own.)
	const busy: {
		t0: number;
		t1: number;
		edge: FootEdge;
		anim?: AnimName;
		dip?: number;
	}[] = [];
	for (const a of tr.acts) {
		if (a.flash || a.quiet) {
			continue;
		}
		if (filmDoes(tl, tr, a)) {
			continue;
		}
		if (legsOwn(a)) {
			busy.push({ t0: a.t0, t1: a.t1, edge: "act" });
			continue;
		}
		const up = airOf(a);
		if (up) {
			busy.push({ t0: up[0], t1: up[1], edge: "air", anim: a.anim, dip: a.t0 });
		}
	}
	busy.sort((a, b) => a.t0 - b.t0);
	const spans: FootSpan[] = [];
	for (const [a, b] of on) {
		let from = a;
		let into: FootEdge | undefined;
		for (const x of busy) {
			if (x.t1 <= from || x.t0 >= b) {
				continue;
			}
			if (x.t0 - from >= FOOT_SPAN_LEAST) {
				spans.push({
					t0: from,
					t1: x.t0,
					on: [a, b],
					into,
					out: x.edge,
					...(x.anim && UP_BOTH(x.anim) ? { upBoth: true, dip: x.dip } : {}),
				});
			}
			if (x.t1 > from) {
				from = x.t1;
				into = x.edge;
			}
		}
		if (b - from >= FOOT_SPAN_LEAST) {
			spans.push({ t0: from, t1: b, on: [a, b], into });
		}
	}
	plan = { spans, plans: spans.map(() => undefined), from: [], upTo: [] };
	footPlans.set(tr, plan);
	return plan;
};
// (Where a planner reads his hips at a moment: written afresh each time it
// asks, read there and then - see footsteps.ts StepIn.at.)
const stepsAt: Pt = { x: 0, y: 0 };
// THE LEGS OF THE MEN BY A SPOT at t (see possession/legRoom.ts), for a man
// about to put a foot down there: within BESIDE_NEAR feet of it, on steps of
// their own then. One of two men has to go first: the one steps as he would,
// the other finds room beside him, his steps told every one of the first's to
// come - the first never asks after his. By who they are, so that it is the
// same two ways about on every device, however the game is shown.
const BESIDE_NEAR = 3;
// (Their steps wanted no further on than they are sure of: a step is changed
// only till the next has come down.)
const BESIDE_SURE = 800;
// (Two men come at each other no quicker than about this, feet a second: one
// so far off is not looked for again till he could be here - nor for as long
// before, a step's times looked at over again for the next.)
const BESIDE_QUICK = 30;
type Beside = {
	men: Track[];
	// (Each of them in turn, nowhere near as last looked for: from when, till
	// when.)
	far: number[];
	// (And all of them.)
	from: number;
	till: number;
};
const besideOf = (tl: CourtTimeline, tr: Track): Beside => ({
	men: [...tl.tracks.values()].filter((o) => o.pid >= 0 && o.pid < tr.pid),
	far: [],
	from: 0,
	till: 0,
});
const legsBeside = (
	tl: CourtTimeline,
	by: Beside,
	t: number,
	x: number,
	y: number,
	out: Float64Array,
): number => {
	if (t >= by.from && t < by.till) {
		return 0;
	}
	const { men, far } = by;
	let legs = 0;
	let from = -Infinity;
	let till = Infinity;
	for (let i = 0; i < men.length; i++) {
		const was = far[2 * i]!;
		const on = far[2 * i + 1]!;
		if (t >= was && t < on) {
			from = Math.max(from, was);
			till = Math.min(till, on);
			continue;
		}
		const o = men[i]!;
		const plan = footPlanOf(tl, o);
		const k = plan ? lastT0(plan.spans, t) : -1;
		let clear = 0;
		let back = t;
		let ox = 0;
		let oy = 0;
		if (!plan || k < 0 || t > plan.spans[k]!.t1) {
			// (Not on steps of his own till then.)
			clear = plan?.spans[k + 1]?.t0 ?? Infinity;
		} else {
			whereAt(o, t);
			ox = wX;
			oy = wY;
			const d = Math.hypot(ox - x, oy - y);
			const ms = Math.max(0, ((d - BESIDE_NEAR) * 1000) / BESIDE_QUICK);
			clear = t + ms;
			back = t - ms;
		}
		if (clear > t) {
			// (On from the time before, if the two meet.)
			if (back <= on && clear >= was) {
				back = Math.min(back, was);
				clear = Math.max(clear, on);
			}
			far[2 * i] = back;
			far[2 * i + 1] = clear;
			from = Math.max(from, back);
			till = Math.min(till, clear);
			continue;
		}
		// (One of them near.)
		till = -Infinity;
		if (!plan || (legs + 2) * LEG_KEPT > out.length) {
			continue;
		}
		// (Begun after this, just cut to: none of his known.)
		planNear(plan, k, t);
		if (plan.plans[k] && t < plan.from[k]!) {
			continue;
		}
		const height = stepInchesOf(tl.gaits!.get(o.pid)!.inches) / 12;
		const feet = stepsIn(tl, o, plan, k, t, BESIDE_SURE);
		if (feet[0].length === 0 || feet[1].length === 0) {
			continue;
		}
		// (Going as filmed: his legs as he has them.)
		const film = plan.films?.[k] ? filmNow(tl, o, t) : undefined;
		if (film && film.w > 0.5) {
			for (const f of [0, 1] as const) {
				filmLeg(
					out,
					(legs + f) * LEG_KEPT,
					height,
					film.size,
					film.says,
					film.sink,
					film.him,
					f === 0 ? 1 : -1,
					film.feet[f],
				);
			}
			legs += 2;
			continue;
		}
		for (const f of [0, 1] as const) {
			const i = lastT0(feet[f], t);
			const s = feet[f][Math.max(0, i)]!;
			const n = i < 0 ? undefined : feet[f][i + 1];
			let { x: fx, y: fy, yaw } = s;
			let up = 0;
			if (n && t > s.t1) {
				const ms = Math.max(1, n.t0 - s.t1);
				const u = Math.min(1, (t - s.t1) / ms);
				const other = feet[f === 0 ? 1 : 0];
				const mid = (s.t1 + n.t0) / 2;
				const by = other[lastT0(other, mid)];
				let wx = n.round ? goesX(n.round) : 0;
				let wy = n.round ? goesY(n.round) : 0;
				if (by && by.t0 <= mid && by.t1 >= mid) {
					roundOwn(s.x, s.y, n.x, n.y, n.yaw, by.x, by.y, f);
					wx += OWN_ROUND.x;
					wy += OWN_ROUND.y;
				}
				const g = SWING;
				g.sx = s.x;
				g.sy = s.y;
				g.sYaw = s.yaw;
				g.nx = n.x;
				g.ny = n.y;
				g.nYaw = n.yaw;
				g.wx = wx;
				g.wy = wy;
				whereAt(o, s.t1);
				g.ax = wX;
				g.ay = wY;
				g.aYaw = yawAt(tl, o, s.t1);
				whereAt(o, n.t0);
				g.bx = wX;
				g.by = wY;
				g.bYaw = yawAt(tl, o, n.t0);
				g.cx = ox;
				g.cy = oy;
				g.cYaw = yawAt(tl, o, t);
				g.u = u;
				g.ms = ms;
				swingInto();
				fx = g.x;
				fy = g.y;
				up = g.up;
				yaw = g.yaw;
			} else if (n) {
				up = heelUp(s.t1 - t);
			}
			FOOT_BESIDE[f * 4] = fx;
			FOOT_BESIDE[f * 4 + 1] = fy;
			FOOT_BESIDE[f * 4 + 2] = yaw;
			FOOT_BESIDE[f * 4 + 3] = up;
		}
		legs = legsOn(out, legs, height, ox, oy);
	}
	by.from = from;
	by.till = till;
	return legs;
};
// (His two legs, him `height` ft with his hips over (x, y), onto their feet -
// each where, pointing which way and how far up: FOOT_BESIDE - put into `out`
// after the `legs` there.)
const legsOn = (
	out: Float64Array,
	legs: number,
	height: number,
	x: number,
	y: number,
): number => {
	const yaw =
		FOOT_BESIDE[2]! + wrapAngle(FOOT_BESIDE[6]! - FOOT_BESIDE[2]!) / 2;
	for (const f of [0, 1] as const) {
		const toe = FOOT_BESIDE[f * 4 + 2]!;
		legInto(
			out,
			(legs + f) * LEG_KEPT,
			height,
			x,
			y,
			-Math.sin(yaw),
			Math.cos(yaw),
			f === 0 ? 1 : -1,
			FOOT_BESIDE[f * 4]!,
			FOOT_BESIDE[f * 4 + 1]!,
			FOOT_BESIDE[f * 4 + 3]!,
			Math.cos(toe),
			Math.sin(toe),
		);
	}
	return legs + 2;
};
const FOOT_BESIDE = new Float64Array(8);
// AS FILMED. Off the ball, going about on his feet, a man goes as real men on
// film did: film of them, stretch after stretch, picked for the whole of the
// way he goes and run one into the next (see film/). His steps are theirs, put
// down where his path has him; how he carries himself is read off it. With the
// ball, set for a screen or with his feet where a move of his wants them, his
// steps are planned as ever - and from the one to the other he steps over.
type Filmed = {
	chains: FilmChain[];
	// (What it takes to put each step where it is, by the one of them he is on:
	// see fitStep.)
	fits: Map<FootStep, StepFit>;
	by?: FilmChain;
	// (How the ball goes in each stretch of that one, next to his own: see
	// film/dribble.ts.)
	beats: Map<number, FilmBeats | undefined>;
};
// (Looked at this often, ms, for whether he goes so - and no stretch of it
// shorter than this.)
const FILM_LOOK = 100;
const FILM_LEAST = 700;
// (Down out of a jump, or on his way up into one, his own steps so long.)
const FILM_LANDED = 500;
const FILM_JUMPS = 800;
// (On this far either side of it, to ease into it and out of. And how: OVER THE
// MOVE NEXT TO IT, as he eases into that or out of it - so long past where it
// begins, FILM_LAP, the last FILM_EASE of it over to his own steps, no further than
// halfway to the next of it - not before he gets to it. Eased out of by then, he
// stood up straight as he goes by no film for a fifth of a second between the
// stance he was in and the man he goes to put his body on: up, over and down again,
// three ways in a second.)
const FILM_ON_OVER = 400;
const FILM_LAP = 380;
const FILM_EASE = 260;
// (Stood easy, or doing something with his hands as he goes - a catch, a pass,
// a hand at the ball: his feet are the film's.)
// (And never stood easy, the ball dead: all of the film is of the ball in play,
// men down in their stance and at each other. Going by it at the line and after a
// whistle, they were down and up again for nobody, over and over - so till he is
// back down in it for the next ball he goes as he does without film, but for
// what it has of just that: his free throw.)
const filmedAt = (tl: CourtTimeline, tr: Track, t: number): boolean => {
	const act = actAt(tr, t);
	const does =
		(act !== undefined && filmDoes(tl, tr, act)) || freeFilmAt(tl, tr, t);
	return (
		(!act ||
			((easesIn(act.anim) || HANDS_ONLY.has(act.anim)) && !legsOwn(act)) ||
			does) &&
		(does || easeAt(tl, tr.pid, t) === undefined) &&
		backedAt(tr.backs, t) === 0
	);
};
// (At the line his film is on from as far back in it as it goes, eased into while
// he stands there with it - and on till his arms are down again after: not in and
// out of it in the shot itself, his arms down and up again on the way.)
const FREE_IN = 400;
const FREE_OUT = 600;
const freeFilmAt = (tl: CourtTimeline, tr: Track, t: number): boolean =>
	filmShotsOf(tl, tr).some(
		(s) =>
			s.free &&
			t >= s.go - FREE_FROM * FILM_MS - FREE_IN &&
			t < s.till + FREE_OUT,
	);
// HIS JUMP SHOT, AS FILMED: a jumper off both feet, out of catching it or off
// his dribble, all of it film of a man shooting his - his legs down into it and
// up, his arms, how he comes down and what his hands do after - run so that he
// leaves the floor, lets it go and is down again as he does here (see bendTo).
// Up off the floor as high as his own jump has him. (Only with film to go by
// well before it and after, as far as it goes: any other, as it ever was.)
// AND ANY OTHER JUMP WITHOUT THE BALL, at a shot of theirs: his arms and all.
// (`up`: which hand goes up at it, both of them, or - in a shot of his own -
// none told.)
// (`free`: a free throw, his feet on the floor all through it - and `after`, the
// follow-through he holds, his film's too. `till`: the end of it.)
type FilmShot = {
	act: Act;
	after?: Act;
	till: number;
	free?: true;
	up?: number;
	go: number;
	off: number;
	land: number;
	left: boolean;
};
const SHOT_CLEAR = [600, 400] as const;
const LEAPS: Partial<Record<AnimName, number>> = {
	contest: BALL.up,
	contestTwo: BALL.upBoth,
	contestFace: BALL.up,
	board: BALL.board,
	rebound: BALL.upBoth,
};
const filmShots = new WeakMap<Track, FilmShot[]>();
const NO_SHOTS: FilmShot[] = [];
const filmShotsOf = (tl: CourtTimeline, tr: Track): FilmShot[] => {
	const lib = filmFor(tl);
	if (
		!(lib?.shots || lib?.leaps || lib?.frees.length) ||
		!tl.gaits?.has(tr.pid)
	) {
		return NO_SHOTS;
	}
	let shots = filmShots.get(tr);
	if (shots) {
		return shots;
	}
	shots = [];
	filmShots.set(tr, shots);
	for (const [i, act] of tr.acts.entries()) {
		const free = lib.frees.length > 0 && act.anim === "setShot" && !act.flash;
		const shot =
			lib.shots &&
			(act.anim === "shoot" || act.anim === "fade") &&
			act.form !== undefined &&
			!act.lean;
		// (Up for the ball, he takes it - no more than a hand to it is not one.)
		const leap =
			lib.leaps && !act.tap && (act.anim === "board" ? lib.boards : !act.reach)
				? LEAPS[act.anim]
				: undefined;
		const go =
			act.t0 +
			(shot ? jumperTimingOf(act.form!) : JUMPER).release * (act.t1 - act.t0);
		const up = free
			? ([go, go] as const)
			: (shot || leap !== undefined) && !act.flash && !act.quiet
				? airOf(act)
				: undefined;
		if (!up) {
			continue;
		}
		const next = tr.acts[i + 1];
		const after =
			free && next?.anim === "follow" && next.t0 - act.t1 < 1
				? next
				: undefined;
		const till = after?.t1 ?? act.t1;
		const from = act.t0 - SHOT_CLEAR[0];
		const to = free ? till : act.t1 + SHOT_CLEAR[1];
		let clear = !ballHis(tl, tr.pid, from, to, heldDead).length;
		for (let t = from; clear && t <= to; t += FILM_LOOK) {
			const si = lastFirst(tr.shown, t);
			clear =
				si >= 0 &&
				tr.shown[si]![1] &&
				(free || (t >= act.t0 && t < till) || filmedAt(tl, tr, t));
		}
		if (clear) {
			const left = act.mirror === true || act.oneHand === "L";
			shots.push({
				act,
				till,
				...(after ? { after } : {}),
				...(free ? { free } : {}),
				go: shot || free ? go : (up[0] + up[1]) / 2,
				off: up[0],
				land: up[1],
				left,
				...(shot || free
					? {}
					: { up: left && leap === BALL.up ? BALL.upLeft : leap }),
			});
		}
	}
	return shots;
};
// (The one he is in at `t`.)
// (Coming down onto a foot, over this much of its swing.)
const FILM_LANDS = 0.25;
const filmShotAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): FilmShot | undefined =>
	filmShotsOf(tl, tr).find((s) => t >= s.act.t0 && t < s.till);
const filmDoes = (tl: CourtTimeline, tr: Track, act: Act): boolean =>
	filmShotsOf(tl, tr).some((s) => s.act === act || s.after === act);
// (How much of him goes by film of a man up in a jump like his, without the
// ball: from as it says he is about to go up till he is well down again.)
const LEAP_EASE = 200;
const leapsBy = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	// (Only a jump of this kind.)
	of?: number,
): number => {
	let most = 0;
	for (const { up, off, land } of filmShotsOf(tl, tr)) {
		if (of === undefined ? up !== undefined : up === of) {
			const from = off - LEAP_FROM * FILM_MS;
			const till = land + (BEATS - LEAP_DOWN) * FILM_MS;
			const in_ = smooth01((t - from) / LEAP_EASE);
			most = Math.max(most, in_ * (1 - smooth01((t - till) / LEAP_EASE)));
		}
	}
	return most;
};
// (Up for the ball, his hands as filmed but for this long either side of having
// it, ms: just then they are on it.)
const BOARD_MEET = 180;
const boardArms = (tl: CourtTimeline, tr: Track, t: number): number => {
	const w = leapsBy(tl, tr, t, BALL.board);
	if (w <= 0) {
		return 0;
	}
	let meets = 0;
	for (const { up, go } of filmShotsOf(tl, tr)) {
		if (up === BALL.board) {
			meets = Math.max(meets, 1 - smooth01(Math.abs(t - go) / BOARD_MEET));
		}
	}
	return w * (1 - meets);
};
// (The film run to each of them that it is for - and nothing else's this near one
// that he goes through whole, see film/takes.ts, frames.)
const BEND_NEAR = 7;
const bent = (
	tl: CourtTimeline,
	tr: Track,
	lib: FilmLib,
	ch: FilmChain,
): FilmChain => {
	const at = (t: number) => (t - ch.t0) / FILM_MS;
	const end = ch.t0 + (ch.n - 1) * FILM_MS;
	const bends: [number, number][] = [];
	for (const s of filmShotsOf(tl, tr)) {
		if (s.act.t0 >= ch.t0 && s.act.t1 <= end && !takenAt(tr.takes, s.go)) {
			const when = { off: at(s.off), go: at(s.go), land: at(s.land) };
			bends.push(
				...(s.free
					? freeBends(lib, ch, when.go)
					: (s.up === undefined ? shotBends : leapBends)(lib, ch, when)),
			);
		}
	}
	for (const [t, comes] of passesOf(tl, tr.pid)) {
		const by =
			t >= ch.t0 && t <= end && !takenAt(tr.takes, t)
				? passOn(lib, ch, at(t), comes)
				: undefined;
		if (by !== undefined) {
			bends.push([at(t), by]);
		}
	}
	const taken = takesBend(lib, tr.takes, ch);
	if (bends.length > 0) {
		ch.bend = bendThrough(bends);
	}
	if (taken.length > 0) {
		// (A shot taken as one real man took it is bent for that alone.)
		const near = BEND_NEAR * FILM_MS;
		ch.bend = [
			...(ch.bend ?? []).filter(
				([x]) => !takenAt(tr.takes, ch.t0 + x * FILM_MS, near, near),
			),
			...taken,
		].sort((a, b) => a[0] - b[0]);
	}
	return ch;
};
// (Held with the ball dead: not by film.)
const heldDead = (s: HoldSeg): boolean => s.dead === true;
const filmRanges = (
	tl: CourtTimeline,
	tr: Track,
	span: FootSpan,
): [number, number][] => {
	const from = span.t0 + (span.into === "air" ? FILM_LANDED : 0);
	const to = span.t1 - (span.out === "air" ? FILM_JUMPS : 0);
	const his = ballHis(tl, tr.pid, from, to, heldDead);
	const out: [number, number][] = [];
	let since: number | undefined;
	for (let t = from; ; t += FILM_LOOK) {
		const on =
			t < to && !his.some(([a, b]) => t >= a && t < b) && filmedAt(tl, tr, t);
		if (on) {
			since ??= t;
		} else if (since !== undefined) {
			const till = Math.min(t, to);
			if (till - since >= FILM_LEAST) {
				out.push([since, till]);
			}
			since = undefined;
		}
		if (t >= to) {
			return out;
		}
	}
};
// (How low he is down on the man with the ball, feet at the hips, a typical
// man's - NBA men on film, on the middle - and how much that counts; and near
// a hoop, which way he faces off it.)
const FILM_ON_LOW = 2.8;
// (On his dribble with a man on him, how low he is, and how much that counts, stood
// and at a pace (feet a second): men on film in the half court are 25 degrees over
// from the hips on it, at any pace, where one bringing it up with nobody by him
// stands up.)
const FILM_WITH = { low: 2.5, stood: 6, going: 24, pace: 9 };
const FILM_LOW = 17.6;
const FILM_HOOP = [2.5, 1.75] as const;
const FILM_HOOP_FAR = [40, 10] as const;
// (Whether he has the ball at `t`: held, or the hand he has it in on his dribble
// and how far on it is from the floor to the floor again: by the ball's own
// clock - just when it is down between his legs goes by his steps, and those by
// this.)
// (`line`: which way a pass goes from him, or comes to him from, on the floor.)
// (`when`: when that pass is; `held`: how long he has it before he throws it.)
type OnBeat = {
	hand: number;
	beat: number;
	line: number;
	when: number;
	held: number;
};
const ON_BEAT: OnBeat = { hand: 0, beat: 0, line: 0, when: 0, held: 0 };
// (Passes into each man's hands and out of them: when, ms, which - the way to
// the man at the other end of it, and how long he has had it in his hands.)
type Passed = [t: number, comes: boolean, line: number, held: number];
type Passes = { n: number; by: Map<number, Passed[]> };
const HIS_PASSES = new WeakMap<CourtTimeline, Passes>();
const passesOf = (tl: CourtTimeline, pid: number): Passed[] => {
	let p = HIS_PASSES.get(tl);
	if (p?.n !== tl.ball.length) {
		p = { n: tl.ball.length, by: new Map() };
		HIS_PASSES.set(tl, p);
		const add = (
			who: number,
			t: number,
			comes: boolean,
			other: number,
			then: number,
			held: number,
		) => {
			const him = tl.tracks.get(who);
			const mate = tl.tracks.get(other);
			if (!him || !mate) {
				return;
			}
			whereAt(him, t);
			const x = wX;
			const y = wY;
			whereAt(mate, then);
			const pass: Passed = [t, comes, Math.atan2(wY - y, wX - x), held];
			const his = p!.by.get(who);
			if (his) {
				his.push(pass);
			} else {
				p!.by.set(who, [pass]);
			}
		};
		// (Out of one man's hands and into another's, off no rim.)
		let from: BallSeg | undefined;
		let left = 0;
		let since = 0;
		for (const s of tl.ball) {
			if (s.kind === "hold") {
				if (from?.kind === "hold" && from.pid !== s.pid && left > 0) {
					add(from.pid, left, false, s.pid, s.t0, left - since);
					add(s.pid, s.t0, true, from.pid, left, 0);
				}
				if (
					from?.kind !== "hold" ||
					from.pid !== s.pid ||
					from.style !== "hold" ||
					left > 0
				) {
					since = s.t0;
				}
				from = s;
				left = 0;
			} else if (s.kind === "path" || s.kind === "rest" || !from) {
				from = undefined;
			} else if (left === 0) {
				left = s.t0;
			}
		}
	}
	return p.by.get(pid) ?? NO_PASSES;
};
const NO_PASSES: Passed[] = [];
// (Done with a shot of his, nothing else yet for him to do: the ball not his
// again, or on its way to him, no other jump of his begun, his side still on
// offence.)
const shotStill = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	shot: FilmShot,
): boolean => {
	if (t - shot.go >= SHOT_ON * FILM_MS || sideAt(tl, tr, t) !== tr.team) {
		return false;
	}
	const seg = tl.ball[ballIndexAt(tl, t)];
	const soon = t + SHOT_FROM * FILM_MS;
	return (
		!(seg?.kind === "hold" && seg.pid === tr.pid) &&
		!filmShotsOf(tl, tr).some((s) => s.go > shot.go && s.off <= soon) &&
		!passesOf(tl, tr.pid).some(([at]) => at > shot.go + 1 && at <= soon)
	);
};
const ballIn = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	out: OnBeat,
): void => {
	const i = ballIndexAt(tl, t);
	const seg = tl.ball[i];
	out.hand = BALL.none;
	out.beat = 0;
	for (const s of filmShotsOf(tl, tl.tracks.get(pid)!)) {
		// (His hand still up after it - till there is anything else for him.)
		if (
			s.up === undefined &&
			!s.free &&
			t > s.till &&
			!shotStill(tl, tl.tracks.get(pid)!, t, s)
		) {
			continue;
		}
		const on =
			(s.free
				? ((t - s.go) / FILM_MS + FREE_FROM) / FREE_PER
				: s.up === undefined
					? shotBeat((t - s.go) / FILM_MS)
					: leapBeat((t - s.off) / FILM_MS, (s.land - s.off) / FILM_MS)) /
			BEATS;
		if (on >= 0 && on < 1 && (!s.free || t < s.till)) {
			out.hand = s.free
				? s.left
					? BALL.freeLeft
					: BALL.free
				: (s.up ?? (s.left ? BALL.shotLeft : BALL.shot));
			out.beat = on;
			return;
		}
	}
	const his = seg?.kind === "hold" && seg.pid === pid;
	if (!his || seg.style === "hold") {
		out.hand = his ? BALL.held : BALL.none;
		// (A pass on its way to him or from him, the nearer of two.)
		let near = Infinity;
		for (const [at, comes, line, held] of passesOf(tl, pid)) {
			const on = ((t - at) / FILM_MS + SHOT_FROM) / BEATS;
			if (on >= 0 && on < 1 && Math.abs(t - at) < near) {
				near = Math.abs(t - at);
				out.hand = comes ? BALL.comes : BALL.goes;
				out.beat = on;
				out.line = line;
				out.when = at;
				out.held = held;
			}
		}
		if (out.hand === BALL.none) {
			const lib = filmFor(tl)!;
			const him = tl.tracks.get(pid)!;
			const holds = lib.screens ? holdsAt(him, t) : undefined;
			if (holds) {
				out.hand = BALL.screens;
				out.beat = HELD_AS[holds.anim]!;
			} else if (lib.guards && sideAt(tl, him, t) !== him.team) {
				out.hand = BALL.guards;
			}
		}
		return;
	}
	let hand: Hand;
	let on: number;
	if (seg.style === "cross") {
		hand = crossHand(seg, t);
		on = (t - seg.t0) / crossMs(seg) - MOVE_BALL[seg.move ?? "front"].down;
	} else {
		const b = bounceOf(tl, i, t);
		hand = b.hand;
		on = b.ph - DOWN;
	}
	out.hand = hand === "L" ? BALL.left : BALL.right;
	out.beat = on - Math.floor(on);
};
// HIS PASSES AND CATCHES, each by film of a man making one like it: see
// film/passes.ts. (From how high to how high he may have the ball for it, feet,
// a typical man, by what the game has him do: anywhere in that, as men do.)
const PASS_HIGH: Partial<Record<AnimName, PassTold["high"]>> = {
	catchHigh: [5.4, 9],
	catchLow: [0, 3.5],
	passOverhead: [5.2, 9],
	passBounce: [0, 3.7],
	passBouncePush: [0, 3.7],
	passBounceSide: [0, 3.7],
	passBounceSnap: [0, 3.7],
	passPush: [4, 6],
};
const PASS_MID: PassTold["high"] = [3.2, 5.2];
// (No higher than he has time to get it up to off his dribble, or from where he
// took it: from so high, feet, so much a millisecond.)
const PASS_UP = [3.2, 0.008] as const;
const passHigh = (
	tr: Track,
	t: number,
	comes: boolean,
	held: number,
): PassTold["high"] => {
	const act = actAt(tr, comes ? t : t - 1);
	const does =
		act?.anim === "catch" && act.catchAt ? CATCH_SHOWN[act.catchAt] : act?.anim;
	const high = (does && PASS_HIGH[does]) ?? PASS_MID;
	const most = comes ? Infinity : PASS_UP[0] + held * PASS_UP[1];
	return most < high[1] ? [Math.min(high[0], most), most] : high;
};
// (How high men on film have their hips for one of those down low, one up high,
// and any other - and what a foot off that counts, squared.)
const PASS_LOW = { low: 2.75, mid: 3, high: 3.3, by: 10 };
// HOW FAR OVER HIS CHEST CAN BE at `t`, degrees, him at (x, y) facing `yaw`: no
// further than leaves two heads room between them, what there is each man's as
// far as he faces the other. So the film he goes by is of a man as upright as
// the one up on him makes him - not one bent right over, and then stood up off
// that (see headKept, for what is left).
type Others = { men: Track[]; clear: Float64Array };
const othersOf = (tl: CourtTimeline, tr: Track): Others => ({
	men: [...tl.tracks.values()].filter((o) => o.pid >= 0 && o.pid !== tr.pid),
	clear: new Float64Array(tl.tracks.size).fill(-Infinity),
});
// EACH MAN HIS OWN WAY: he goes, more often than not, as a few of the men on
// film did - the same ones all game, and men built as he is. What film of each
// of them counts against him: its legs this much longer than his or shorter
// (OWN_TALL of them all - men differ by .04 or so), squared, no more than
// OWN_MOST of that - and as he has a liking for him or not.
const OWN_TALL = 0.04;
const OWN_MOST = 4;
const OWN_KEPT = 64;
// (And his free throw one man's, every time: any other's counts this much more.)
const OWN_FREE = 40;
const filmOwns = new Map<number, { lib: FilmLib; own: Float64Array }>();
const filmOwn = (
	lib: FilmLib,
	pid: number,
	inches: number,
): Float64Array | undefined => {
	const { tall } = lib.head;
	if (!tall?.length || (FILM_PARAM.tall === 0 && FILM_PARAM.liking === 0)) {
		return undefined;
	}
	const had = filmOwns.get(pid);
	if (had?.lib === lib) {
		return had.own;
	}
	const mid = tall.toSorted((a, b) => a - b)[tall.length >> 1]!;
	const his = legsLong(inches);
	const own = Float64Array.from(tall, (legs, m) => {
		const off = (his - legs / mid) / OWN_TALL;
		return (
			FILM_PARAM.tall * Math.min(OWN_MOST, off * off) +
			FILM_PARAM.liking * styleUnit(pid + 0.61 * m, 260)
		);
	});
	let free = -1;
	for (const m of lib.frees) {
		if (free < 0 || own[m]! < own[free]!) {
			free = m;
		}
	}
	for (const m of lib.frees) {
		if (m !== free) {
			own[m] = own[m]! + OWN_FREE;
		}
	}
	if (filmOwns.size >= OWN_KEPT) {
		filmOwns.clear();
	}
	filmOwns.set(pid, { lib, own });
	return own;
};
// (From his hips up to his head, a typical man's, feet.)
const HIPS_TO_HEAD = 2.6;
// (Where each man is and which way he faces, a frame of film at a time: every
// man near him asks.)
const FRAME_AT = new WeakMap<Track, BeatGrid>();
const frameAt = (o: Track, frame: number, k: 0 | 1): number => {
	let kept = FRAME_AT.get(o);
	if (!kept) {
		kept = new BeatGrid(3, PLAYS_KEPT);
		FRAME_AT.set(o, kept);
	}
	const had = kept.get(frame, k);
	if (!Number.isNaN(had)) {
		return had;
	}
	whereAt(o, frame * FILM_MS);
	kept.set(frame, 0, wX);
	kept.set(frame, 1, wY);
	return k === 0 ? wX : wY;
};
const leanRoom = (
	tl: CourtTimeline,
	{ men, clear }: Others,
	t: number,
	x: number,
	y: number,
	yaw: number,
	size: number,
	// (That way, and so many others round from it, all the same apart.)
	out: Float64Array,
	ways: number,
): void => {
	const need = 2 * TYPICAL.headR * HEADS_FACING;
	const frame = Math.round(t / FILM_MS);
	for (let i = 0; i < men.length; i++) {
		if (t < clear[i]!) {
			continue;
		}
		const o = men[i]!;
		const dx = (frameAt(o, frame, 0) - x) / size;
		const dy = (frameAt(o, frame, 1) - y) / size;
		const far = Math.sqrt(dx * dx + dy * dy);
		if (far > 2 * HEADS_NEAR) {
			// (Too far off for a while yet, both of them at a sprint.)
			clear[i] = t + ((far - HEADS_NEAR) * 1000 * size) / 60;
			continue;
		}
		const si = lastFirst(o.shown, t);
		if (far > HEADS_NEAR || si < 0 || !o.shown[si]![1]) {
			continue;
		}
		const kept = FRAME_AT.get(o)!;
		let his = kept.get(frame, 2);
		if (Number.isNaN(his)) {
			his = yawTold(tl, o, frame * FILM_MS);
			kept.set(frame, 2, his);
		}
		const at = Math.max(0, -(dx * Math.cos(his) + dy * Math.sin(his)) / far);
		// (Only the ways with the other's head in them.)
		const to = ((Math.atan2(dy, dx) - yaw) * ways) / TAU;
		const wide =
			(Math.asin(Math.min(1, need / Math.max(far, need))) * ways) / TAU;
		for (let v = Math.ceil(to - wide); v <= to + wide; v++) {
			const a = yaw + (v * TAU) / ways;
			const c = Math.cos(a);
			const s = Math.sin(a);
			const ahead = dx * c + dy * s;
			const aside = Math.abs(dy * c - dx * s);
			if (ahead <= 0 || aside >= need) {
				continue;
			}
			const room =
				(ahead - Math.sqrt(need * need - aside * aside)) /
				((1 + at) * HIPS_TO_HEAD);
			if (room < 1) {
				const w = ((v % ways) + ways) % ways;
				out[w] = Math.min(
					out[w]!,
					(Math.asin(Math.max(0, room)) * 180) / Math.PI,
				);
			}
		}
	}
};
// (How firmly he is held to the game's path at the frame `x`: see givesOver. All
// the more the nearer another man is, by his own shot and jumps, and where the
// film stops and moves of his own go on.)
const FIRM_NEAR = [4, 1.5] as const;
const FIRM = { near: 6, up: 6, over: 60 };
const filmFirm = (
	tl: CourtTimeline,
	tr: Track,
	span: FootSpan,
	{ men }: Others,
	ch: FilmChain,
	p: FilmPath,
	x: number,
): number => {
	const t = ch.t0 + x * FILM_MS;
	const frame = Math.round(t / FILM_MS);
	const hx = p.x[PAD + x]! * ch.size;
	const hy = -p.y[PAD + x]! * ch.size;
	let near = Infinity;
	for (const o of men) {
		const si = lastFirst(o.shown, t);
		if (si < 0 || !o.shown[si]![1]) {
			continue;
		}
		const dx = frameAt(o, frame, 0) - hx;
		const dy = frameAt(o, frame, 1) - hy;
		near = Math.min(near, dx * dx + dy * dy);
	}
	const by = smooth01(
		(FIRM_NEAR[0] - Math.sqrt(near)) / (FIRM_NEAR[0] - FIRM_NEAR[1]),
	);
	const has = p.ball[PAD + x]!;
	const over =
		(ch.from > span.t0 && t < ch.from) || (ch.to < span.t1 && t > ch.to);
	return (
		1 +
		FIRM.near * by +
		(isShot(has) || isLeap(has) ? FIRM.up : 0) +
		(over ? FIRM.over : 0)
	);
};
const allOf = <T>(g: Generator<undefined, T>): T => {
	for (;;) {
		const x = g.next();
		if (x.done) {
			return x.value;
		}
	}
};
// (Guarding: no faster than this, a typical man's feet a second, so many frames
// either side.)
const GUARD_PACE = 9;
const GUARD_OVER = 4;
function* filmOver(
	tl: CourtTimeline,
	tr: Track,
	span: FootSpan,
	from: number,
	to: number,
	size: number,
): Generator<undefined, { chain: FilmChain; steps: [FootStep[], FootStep[]] }> {
	const lib = filmFor(tl)!;
	const t0 = Math.max(span.t0, from - FILM_ON_OVER);
	// (Up to a live join, his next step as he goes on past it: see stepsIn.)
	const last = span.t1 === tl.liveJoins?.to ? Infinity : span.t1;
	const t1 = Math.min(last, to + FILM_ON_OVER);
	const n = Math.max(2, Math.floor((t1 - t0) / FILM_MS) + 1);
	const m = n + 2 * PAD;
	const col = () => new Float64Array(m);
	const p: FilmPath = {
		n,
		x: col(),
		y: col(),
		yaw: col(),
		hoopF: col(),
		hoopS: col(),
		low: col(),
		lowBy: col(),
		ball: new Uint8Array(m),
		beat: col(),
		goal: col(),
		line: col(),
		told: col(),
		lean: new Uint8Array(Math.ceil(n / BEAT) * FACINGS).fill(LEAN_FREE),
		own: filmOwn(lib, tr.pid, tl.gaits!.get(tr.pid)!.inches),
	};
	const room = new Float64Array(FACINGS);
	const firm = col();
	const others = othersOf(tl, tr);
	const [on, off] = span.on;
	let yaw = 0;
	let goal = 0;
	for (let i = 0; i < m; i++) {
		const t = t0 + (i - PAD) * FILM_MS;
		const at = Math.max(on, Math.min(off, t));
		whereAt(tr, at);
		let x = wX;
		let y = wY;
		// (Past the end of it, on as he was going.)
		if (at !== t) {
			const by = Math.sign(at - t) * 150;
			whereAt(tr, at + by);
			x += ((wX - x) * (t - at)) / by;
			y += ((wY - y) * (t - at)) / by;
		}
		const w = yawTold(tl, tr, at);
		yaw = i === 0 ? w : yaw + wrapAngle(w - yaw);
		const g = goalWay(tl, tr, at, x, y);
		goal = i === 0 ? g : goal + wrapAngle(g - goal);
		p.goal[i] = -goal;
		// (The film's left is to the left.)
		p.x[i] = x / size;
		p.y[i] = -y / size;
		p.yaw[i] = -yaw;
		const hx = endX(x < COURT_W / 2 ? 0 : 1) - x;
		const hy = COURT_H / 2 - y;
		const near = smooth01(
			(FILM_HOOP_FAR[0] - Math.hypot(hx, hy) / size) / FILM_HOOP_FAR[1],
		);
		const way = yaw - Math.atan2(hy, hx);
		p.hoopF[i] = FILM_HOOP[0] * Math.cos(way) * near;
		p.hoopS[i] = FILM_HOOP[1] * Math.sin(way) * near;
		const taken = takenAt(tr.takes, at) !== undefined;
		firm[i] =
			t < from || t > to || taken || !hasBallBy(tl, tr, at, TURNS_BALL)
				? TURNS.told
				: upAt(tr, at) > FLIES
					? TURNS.up
					: TURNS.by;
		if (i >= PAD && i < PAD + n) {
			ballIn(tl, tr.pid, at, ON_BEAT);
			p.ball[i] = ON_BEAT.hand;
			if (
				isPass(ON_BEAT.hand) &&
				Math.abs(ON_BEAT.when - at) < 1.5 * FILM_MS &&
				firm[i] === TURNS.by
			) {
				firm[i] = ON_BEAT.hand === BALL.comes ? TURNS.comes : TURNS.goes;
			}
			p.beat[i] = ON_BEAT.beat;
			if (isPass(ON_BEAT.hand)) {
				const high = passHigh(
					tr,
					ON_BEAT.when,
					ON_BEAT.hand === BALL.comes,
					ON_BEAT.held,
				);
				p.line[i] = -ON_BEAT.line;
				p.low[i] =
					high[0] > PASS_MID[1]
						? PASS_LOW.high
						: high[1] <= PASS_MID[1]
							? PASS_LOW.low
							: PASS_LOW.mid;
				p.lowBy[i] = PASS_LOW.by;
			} else {
				p.line[i] = 0;
				const his = p.ball[i] === BALL.right || p.ball[i] === BALL.left;
				p.low[i] = his ? FILM_WITH.low : FILM_ON_LOW;
				p.lowBy[i] =
					(his
						? FILM_WITH.stood +
							(FILM_WITH.going - FILM_WITH.stood) *
								smooth01(watchPace(tl, tr, at) / FILM_WITH.pace)
						: FILM_LOW) *
					guardsBall(tl, tr, at, his) *
					(1 - leapsBy(tl, tr, at));
			}
			const no = isBare(p.ball[i]!) || isLeap(p.ball[i]!);
			p.told[i] = no || taken ? 1 : 1 - facesFree(tl, tr, at);
			// (The film's left is to the left: round the other way.)
			// (Asked for where one film can go over to another only.)
			if (i >= PAD && i < PAD + n && (i - PAD) % BEAT === 0) {
				const ways = no ? 1 : FACINGS;
				room.fill(Infinity);
				leanRoom(tl, others, at, x, y, yaw, size, room, ways);
				const row = ((i - PAD) / BEAT) * FACINGS;
				for (let v = 0; v < FACINGS; v++) {
					p.lean[row + v] = Math.min(LEAN_FREE, Math.floor(room[v]!));
				}
			}
		}
		if (i % 64 === 63) {
			yield;
		}
	}
	// (Running back or up with it, men on defence and off go alike.)
	for (let i = PAD; lib.guards && i < PAD + n; i++) {
		if (p.ball[i] === BALL.guards) {
			const dx = p.x[i + GUARD_OVER]! - p.x[i - GUARD_OVER]!;
			const dy = p.y[i + GUARD_OVER]! - p.y[i - GUARD_OVER]!;
			const far = (GUARD_PACE * 2 * GUARD_OVER * FILM_MS) / 1000;
			if (dx * dx + dy * dy > far * far) {
				p.ball[i] = BALL.none;
			}
		}
	}
	// (His turning, laid with all of it known: before his film is chosen, which goes
	// by it - on his dribble as he is told, for want of the film's own - and then with
	// the film's own turning in it, where that is whom he faces as.)
	const told = p.yaw;
	const own = col();
	p.yaw = turnsLaid(told, firm, own);
	const { at, film } = chosen(lib, p);
	const chain: FilmChain = { from, to, t0, n, size, at, film };
	// (But a shot taken as one real man took it: his film, all of it.)
	onTakes(lib, tr.takes, chain);
	bent(tl, tr, lib, chain);
	const faces = Float64Array.from(told);
	const which = new Int32Array(m).fill(-1);
	for (let i = PAD; i < m; i++) {
		const free = i < PAD + n && p.told[i]! < 0.5;
		const way = free
			? -faceBy(
					lib,
					chain,
					i - PAD,
					(q) => -p.goal[PAD + q]!,
					() => -told[i]!,
				)
			: told[i]!;
		faces[i] = faces[i - 1]! + wrapAngle(way - faces[i - 1]!);
		which[i] = free ? faceBy.at : -1;
	}
	for (let i = PAD + 2; i < m - 2; i++) {
		// (Five frames on end of the one stretch of film: all of what is told there of
		// how he turns is a degree and a half at a time.)
		if (
			which[i]! >= 0 &&
			which[i - 2] === which[i] &&
			which[i + 2] === which[i]
		) {
			own[i] = (faces[i - 2]! - 2 * faces[i]! + faces[i + 2]!) / 4;
		}
	}
	p.yaw = turnsLaid(faces, firm, own);
	chain.turn = turnsOff(n, (i) => told[PAD + i]! - p.yaw[PAD + i]!);
	// (Where he is at the frame `x` of it, or between two.)
	const himAt = (x: number, him: HimAt) => {
		const i = Math.max(-PAD, Math.min(n + PAD - 2, Math.floor(x)));
		const j = PAD + i;
		const u = Math.min(1, x - i);
		him.x = (p.x[j]! + (p.x[j + 1]! - p.x[j]!) * u) * size;
		him.y = -(p.y[j]! + (p.y[j + 1]! - p.y[j]!) * u) * size;
		him.yaw = -(p.yaw[j]! + (p.yaw[j + 1]! - p.yaw[j]!) * u);
	};
	chain.give = givesOver(lib, chain, himAt, (x) =>
		filmFirm(tl, tr, span, others, chain, p, x),
	);
	const himGives = (x: number, him: HimAt) => {
		himAt(x, him);
		addGive(chain, t0 + x * FILM_MS, him);
	};
	const steps = stepsOn(
		lib,
		chain,
		(h, him) => himGives(h / 2, him),
		(h) => upAt(tr, t0 + (h * FILM_MS) / 2) > FLIES,
	);
	// (With room for his legs beside the men by him.)
	yield;
	const by = besideOf(tl, tr);
	yield* filmBeside(
		lib,
		chain,
		steps,
		from,
		to,
		stepInchesOf(tl.gaits!.get(tr.pid)!.inches) / 12,
		(at, him) => himGives((at - t0) / FILM_MS, him),
		(at, x, y, out) => legsBeside(tl, by, at, x, y, out),
	);
	// (Down as it ends, down for good.)
	if (t1 >= last) {
		for (const feet of steps) {
			const last = feet.at(-1);
			if (last && last.t1 > t0 + (n - 1.6) * FILM_MS) {
				last.t1 = Infinity;
			}
		}
	}
	return { chain, steps };
}
// (Whether he goes as filmed all through a run of his, and nothing of his own.)
const filmedThrough = (tl: CourtTimeline, tr: Track, run: Run): boolean => {
	if (!filmFor(tl)) {
		return false;
	}
	const plan = footPlanOf(tl, tr);
	const k = plan ? lastT0(plan.spans, run.s0) : -1;
	if (k < 0) {
		return false;
	}
	const span = plan!.spans[k]!;
	const over =
		plan!.films?.[k]?.chains.map((c): [number, number] => [c.from, c.to]) ??
		((plan!.ranges ??= [])[k] ??= filmRanges(tl, tr, span));
	return over.some(([from, to]) => run.s0 >= from && run.s1 <= to);
};
// (How long his legs are, next to a typical man's on film.)
const legsLong = (inches: number): number => {
	const body = ownBody(inches);
	return (body.thigh + body.shin) / LEG;
};
export const legsSize = (tl: CourtTimeline, pid: number): number =>
	legsLong(tl.gaits?.get(pid)?.inches ?? 79);
// (Two parts' film, the one on from the other at `at`: he goes on from the one
// stretch into the next as from any other.)
export const chainsOver = (
	before: FilmChain[],
	after: FilmChain[],
	at: number,
): FilmChain[] => {
	const a = before.at(-1);
	const b = after[0];
	if (!a || !b || a.to < at || b.from > at) {
		return [...before, ...after];
	}
	// (Told by the first one's frames: those of the other lie between them.)
	const by = (b.t0 - a.t0) / FILM_MS;
	const x = (at - a.t0) / FILM_MS;
	const has = a.at.findLastIndex((q) => q < x) + 1;
	const out: FilmChain = {
		...a,
		to: b.to,
		// (So many frames, whole: up to the other's last, wherever between two of
		// the first one's that is.)
		n: Math.ceil(b.n + by),
		at: a.at.slice(0, has),
		film: a.film.slice(0, has),
	};
	for (const [i, q] of b.at.entries()) {
		if (by + (b.at[i + 1] ?? Infinity) <= x) {
			continue;
		}
		const on = Math.max(0, Math.ceil(x - by - q));
		if (q + on < (b.at[i + 1] ?? b.n)) {
			out.at.push(by + q + on);
			out.film.push(b.film[i]! + on);
		}
	}
	out.give = givesJoined(a, b, at, out);
	out.turn = turnsJoined(a, b, at, out);
	return [...before.slice(0, -1), out, ...after.slice(1)];
};
// (Film being chosen for a man: every man faces as he is told to the while,
// not by film that may yet be chosen - see yawAt.)
let making = false;
const whileMaking = <T>(f: () => T): T => {
	const was = making;
	making = true;
	try {
		return f();
	} finally {
		making = was;
	}
};
// (The way from him to the middle of the baseline behind the hoop he goes at:
// near the hoop itself it would swing right round as he goes by it.)
const goalWay = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	x: number,
	y: number,
): number =>
	Math.atan2(
		COURT_H / 2 - y,
		(rimXAt(tl, tr.team, t) < COURT_W / 2 ? 0 : COURT_W) - x,
	);
// HOW MUCH HE FACES AS THE FILM HAS HIM at `t` (0 to 1), not as he is told to:
// on his dribble, with nothing he has to be turned for - in a move of his own,
// about to pass it or pull up into his shot, backing his man down. Eased, each
// moment's the mean of those round it as sideOnAt's is.
const FACES_FREE = new WeakMap<Track, NumberTable>();
const facesFreeNow = (tl: CourtTimeline, tr: Track, t: number): number => {
	const seg = tl.ball[ballIndexAt(tl, t)];
	return liveDribble(seg) &&
		seg.pid === tr.pid &&
		seg.t0 <= t &&
		!actAt(tr, t) &&
		!squaringUp(tr, t)
		? 1 - postedAt(tl, tr, t)
		: 0;
};
// (The ball not his, all that while round it: never.)
const hasBallBy = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	by: number,
): boolean => {
	for (let i = ballIndexAt(tl, t + by); i >= 0; i--) {
		const s = tl.ball[i]!;
		if (s.kind === "hold" && s.pid === tr.pid) {
			return true;
		}
		if (s.t0 < t - by) {
			break;
		}
	}
	return false;
};
const hisDribble = (tl: CourtTimeline, tr: Track, t: number): boolean =>
	hasBallBy(tl, tr, t, SIDE_EASE + SIDE_GRID);
// HOW FIRMLY HE FACES AS HE IS TOLD, HIS TURNING LAID (see film/chain.ts,
// turnsLaid): so long (ms) before he has the ball and after he has let it go, he
// comes round as he can - all the more as he is told to as he catches it, as he
// throws it and as he is up off the floor in his shot; and just as he is told with
// no ball to come, and where the film stops and moves of his own go on.
const TURNS_BALL = 900;
const TURNS = { by: 1, comes: 2, goes: 5, up: 60, told: 1e4 };
const facesFree = (tl: CourtTimeline, tr: Track, t: number): number => {
	if (!filmFor(tl) || !tl.gaits?.has(tr.pid)) {
		return 0;
	}
	if (!hisDribble(tl, tr, t)) {
		return 0;
	}
	let kept = FACES_FREE.get(tr);
	if (!kept || kept.size > SIDE_KEPT) {
		kept = new NumberTable();
		FACES_FREE.set(tr, kept);
	}
	const n = SIDE_EASE / SIDE_GRID;
	const u = t / SIDE_GRID;
	const g = Math.floor(u);
	const f = u - g;
	let sum = 0;
	for (let k = -n; k <= n + 1; k++) {
		const w =
			Math.max(0, n + 1 - Math.abs(k)) * (1 - f) +
			Math.max(0, n + 1 - Math.abs(k - 1)) * f;
		let s = kept.get(g + k);
		if (s === undefined) {
			s = facesFreeNow(tl, tr, (g + k) * SIDE_GRID);
			kept.set(g + k, s);
		}
		sum += s * w;
	}
	return smooth01((sum / ((n + 1) * (n + 1)) - 0.5) / 0.5);
};
// (All of his k'th stretch, a little at a time.)
function* filmedIn(
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	k: number,
): Generator<undefined, void> {
	const span = plan.spans[k]!;
	const size = legsLong(tl.gaits!.get(tr.pid)!.inches);
	const chains: FilmChain[] = [];
	let feet: [FootStep[], FootStep[]] | undefined;
	const on = (next: [FootStep[], FootStep[]], at: number) => {
		feet = feet
			? [onOver(feet[0], next[0], at, 0), onOver(feet[1], next[1], at, ON_OVER)]
			: next;
	};
	let till = span.t0;
	function* planned(to: number): Generator<undefined, void> {
		if (to > till || to === span.t1) {
			const from = Math.max(span.t0, till - (till > span.t0 ? FOOT_BACK : 0));
			const end =
				to < span.t1
					? Math.min(span.t1, to + STEPS_PAST)
					: stepsTill(tl, tr, span);
			const p = plannerOf(tl, tr, plan, k, from, end);
			for (let t = from + PLAN_ON; t < end; t += PLAN_ON) {
				p.through(t);
				yield;
			}
			p.through(end);
			on(p.feet, till);
		}
	}
	for (const [from, to] of ((plan.ranges ??= [])[k] ??= filmRanges(
		tl,
		tr,
		span,
	))) {
		if (from > till) {
			yield* planned(from);
		}
		const { chain, steps } = yield* filmOver(tl, tr, span, from, to, size);
		chains.push(chain);
		on(steps, from);
		till = to;
	}
	if (till < span.t1 || !feet) {
		yield* planned(span.t1);
	}
	plan.plans[k] = leanOf(feet!);
	plan.from[k] = span.t0;
	plan.upTo[k] = Infinity;
	(plan.films ??= [])[k] = {
		chains,
		fits: new Map(),
		beats: new Map(),
	};
}
// How much of him goes as filmed at `t`, by the i'th film of his stretch.
const filmShare = (
	chains: readonly FilmChain[],
	i: number,
	span: FootSpan,
	t: number,
): number => {
	const { from, to } = chains[i]!;
	if (t >= from && t <= to) {
		return 1;
	}
	const next = t < from ? chains[i - 1]?.to : chains[i + 1]?.from;
	const by = t < from ? from - t : t - to;
	if (t < from ? from <= span.t0 : to >= span.t1) {
		return 0;
	}
	const lap = Math.min(
		FILM_LAP,
		next === undefined ? FILM_LAP : Math.abs(next - (t < from ? from : to)) / 2,
	);
	return smooth01((lap - by) / Math.min(FILM_EASE, lap));
};
// And by which film that is, and how much of him (FILM_SHARE).
let FILM_SHARE = 0;
const filmOf = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan | undefined,
	t: number,
): FilmChain | undefined => {
	if (!plan || roughly || plain || !filmFor(tl)) {
		return undefined;
	}
	const k = lastT0(plan.spans, t);
	if (k < 0 || t > plan.spans[k]!.t1) {
		return undefined;
	}
	// (His steps in a game whose steps come from its builder, still on their way:
	// shown with no film meanwhile, see stepsIn. Not planned to find that out -
	// planning them asks which way he faces, and that, on the ball, asks here.)
	if (
		!plan.films?.[k] &&
		tl.keptSteps &&
		!staging &&
		!keptSteps(tl, tr, plan, k)
	) {
		return undefined;
	}
	stepsIn(tl, tr, plan, k, t);
	const chains = plan.films?.[k]?.chains;
	if (!chains) {
		return undefined;
	}
	for (let i = 0; i < chains.length; i++) {
		const c = chains[i]!;
		if (t >= c.from - FILM_LAP && t <= c.to + FILM_LAP) {
			FILM_SHARE = filmShare(chains, i, plan.spans[k]!, t);
			if (FILM_SHARE > 0) {
				return c;
			}
		}
	}
	return undefined;
};
// (And all that is read off it then: how he carries himself, each foot, how
// much further down his hips are for them.)
// (One of them a man, written over as another moment of his is asked for: read
// there and then.)
type FilmNow = {
	of?: Filmed;
	t: number;
	w: number;
	says: Float64Array;
	feet: [FootDone, FootDone];
	at: [number, number];
	steps: [FootStep[], FootStep[]];
	sink: number;
	him: HimAt;
	// (How far off the game's path: see givesOver.)
	give: { x: number; y: number };
	size: number;
	hands?: FilmHands;
	// (How much that man has it in his hands: see heldOnFilm.)
	held: number;
	pass: Bears["pass"];
};
const newFoot = (): FootDone => ({
	x: 0,
	y: 0,
	yaw: 0,
	lift: 0,
	roll: 0,
	down: false,
	sink: 0,
});
const FITS_KEPT = 12;
const filmHim = (
	tl: CourtTimeline,
	tr: Track,
	span: FootSpan,
	ch: FilmChain,
	t: number,
	out: HimAt,
) => {
	const on = Math.max(span.on[0], Math.min(span.on[1], t));
	whereAt(tr, on);
	out.x = wX;
	out.y = wY;
	addGive(ch, t, out);
	out.yaw = yawAt(tl, tr, on);
};
// (Up into his shot this long before he lets it go, ms: his arms his shot's.)
const PASS_SHOT = 520;
const PASS_PACE = 200;
const chainPasses = new WeakMap<FilmChain, ChainPass[]>();
const passesOn = (
	tl: CourtTimeline,
	tr: Track,
	lib: FilmLib,
	ch: FilmChain,
): ChainPass[] => {
	let all = chainPasses.get(ch);
	if (!all) {
		all = [];
		chainPasses.set(ch, all);
		const at = (t: number) => (t - ch.t0) / FILM_MS;
		for (const [t, comes, line, held] of passesOf(tl, tr.pid)) {
			// (Nor for one taken as a real man took it: his arms and all.)
			if (
				t < ch.from - PASS_NEAR ||
				t > ch.to + PASS_NEAR ||
				(comes && takenAt(tr.takes, t))
			) {
				continue;
			}
			whereAt(tr, t - PASS_PACE);
			const x = wX;
			const y = wY;
			whereAt(tr, t + PASS_PACE);
			const pace =
				(Math.sqrt((wX - x) * (wX - x) + (wY - y) * (wY - y)) * 500) /
				PASS_PACE /
				ch.size;
			ballIn(tl, tr.pid, t - PASS_FROM, ON_BEAT);
			const any = tr.pid * 0.754_877 + t * 0.000_569_84;
			const by = passFor(lib, ch, at(t), comes, {
				// (The way he faces by this very film, whoever asks: see yawAt.)
				line: wrapAngle(line - yawTold(tl, tr, t) - turnedAt(ch, t)),
				high: passHigh(tr, t, comes, held),
				pace,
				from: bareOf(ON_BEAT.hand),
				any: any - Math.floor(any),
			});
			if (by) {
				const shot = filmShotsOf(tl, tr).find(
					(s) => s.up === undefined && s.go > t,
				);
				all.push({
					at: at(t),
					comes,
					till: shot ? at(shot.go - PASS_SHOT) : Infinity,
					...by,
				});
			}
		}
	}
	return all;
};
const PASS_FROM = 11 * FILM_MS;
const PASS_NEAR = 18 * FILM_MS;
const filmNow = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): FilmNow | undefined => {
	const lib = filmFor(tl);
	const plan = lib && footPlanOf(tl, tr);
	const ch = filmOf(tl, tr, plan, t);
	if (!ch || !lib) {
		return undefined;
	}
	const k = lastT0(plan!.spans, t);
	const span = plan!.spans[k]!;
	const w = FILM_SHARE;
	const of = plan!.films![k]!;
	const now = (plan!.now ??= {
		t: 0,
		w: 0,
		says: new Float64Array(READS),
		feet: [newFoot(), newFoot()],
		at: [0, 0],
		steps: [[], []],
		sink: 0,
		him: { x: 0, y: 0, yaw: 0 },
		give: { x: 0, y: 0 },
		size: ch.size,
		held: 0,
		pass: undefined,
	});
	if (now.t === t && now.of === of) {
		return now;
	}
	const steps = stepsIn(tl, tr, plan!, k, t);
	const { fits } = of;
	if (of.by !== ch) {
		fits.clear();
		of.beats.clear();
		of.by = ch;
	}
	const fitOf = (s: FootStep): StepFit => {
		let f = fits.get(s);
		if (!f) {
			f = fitStep(lib, ch, s, (at, out) => filmHim(tl, tr, span, ch, at, out));
			fits.set(s, f);
			if (fits.size > FITS_KEPT) {
				fits.delete(fits.keys().next().value!);
			}
		}
		return f;
	};
	now.of = of;
	now.t = t;
	now.w = w;
	now.steps = steps;
	now.sink = 0;
	chainAt(lib, ch, t, now.says);
	now.held = Math.max(heldOnFilm(lib, ch, t), leapsBy(tl, tr, t, BALL.board));
	now.pass = passesOver(lib, ch, passesOn(tl, tr, lib, ch), t, now.says);
	now.give.x = 0;
	now.give.y = 0;
	addGive(ch, t, now.give);
	filmHim(tl, tr, span, ch, t, now.him);
	const { him, says } = now;
	const up = upAt(tr, t);
	for (const foot of [0, 1] as const) {
		const i = lastT0(steps[foot], t);
		const p = now.feet[foot];
		now.at[foot] = i;
		footOnSteps(lib, ch, steps[foot], i, t, him, says, foot, fitOf, p, up);
		now.sink = Math.max(now.sink, p.sink);
	}
	return now;
};
// His arms on his dribble, off that film: that man's as the ball is where it is.
const filmHands = (f: FilmNow, his: Dribbled): FilmHands => {
	const of = f.of!;
	const by: OnBeats = {
		beatsAt: (t) => {
			const k = onBounce(his, t);
			return k + (t - his.hits[k]!) / (his.hits[k + 1]! - his.hits[k]!);
		},
		handAfter: (k) =>
			his.hands[Math.max(0, Math.min(his.hands.length - 1, k))] === "L"
				? BALL.left
				: BALL.right,
	};
	const out = (f.hands ??= newHands());
	handsOnFilm(filmIn()!, of.by!, f.t, by, of.beats, out);
	return out;
};
// (For tests and tools: the film he goes by at `t`, and his steps round then.)
export const filmTold = (tl: CourtTimeline, pid: number, t: number) => {
	const tr = tl.tracks.get(pid)!;
	const plan = footPlanOf(tl, tr);
	const ch = filmOf(tl, tr, plan, t);
	const k = plan ? lastT0(plan.spans, t) : -1;
	const near = (s: FootStep) => s.t1 > t - 600 && s.t0 < t + 600;
	return {
		film: ch && {
			t0: ch.t0,
			size: ch.size,
			from: ch.from,
			to: ch.to,
			at: ch.at.map((a) => ch.t0 + a * FILM_MS),
			film: ch.film,
			bend: ch.bend,
		},
		steps: k < 0 ? [] : stepsIn(tl, tr, plan!, k, t).map((x) => x.filter(near)),
		now: filmNow(tl, tr, t),
		passes: ch ? passesOn(tl, tr, filmFor(tl)!, ch) : [],
	};
};
// (And every pass of his and catch: when, whether it comes to him, which way.)
export const passesTold = passesOf;
// (And how he has the ball, or is up in a jump, and how far on in it.)
export const ballTold = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): { hand: number; beat: number } => {
	ballIn(tl, pid, t, ON_BEAT);
	return { hand: ON_BEAT.hand, beat: ON_BEAT.beat };
};
// (His foot so, for his leg to go to.)
const filmFootHere = (f: FilmNow, foot: 0 | 1): FootHere => {
	const p = f.feet[foot];
	const s = f.steps[foot][f.at[foot]];
	const n = f.steps[foot][f.at[foot] + 1];
	const out: FootHere = {
		x: p.x,
		y: p.y,
		lift: p.lift,
		yaw: p.yaw,
		roll: p.roll,
		w: 1,
		down: p.down,
		film: f.w,
		knee: f.says[foot === 0 ? FILM_AT.kneeOutN : FILM_AT.kneeOutF]!,
		straight: Math.cos(
			(f.says[foot === 0 ? FILM_AT.kneeN : FILM_AT.kneeF]! * Math.PI) / 360,
		),
	};
	if (p.down) {
		if (n && s) {
			out.stance = clamp01((f.t - s.t0) / Math.max(1, s.t1 - s.t0));
		}
	} else if (s && n) {
		out.swing = clamp01((f.t - s.t1) / Math.max(1, n.t0 - s.t1));
	}
	return out;
};
// (`ease`: how much of them are his at all, out of a move whose legs are its
// own or into one.)
const filmFeet = (
	f: FilmNow,
	r: FootHere | undefined,
	l: FootHere | undefined,
	ease: number,
): [FootHere, FootHere] => {
	const one = (p: FootHere | undefined, foot: 0 | 1): FootHere => {
		const q = filmFootHere(f, foot);
		q.w = ease;
		if (f.w >= 1 || !p) {
			return q;
		}
		// (Easing into it, or out: his foot over from the one to the other.)
		const { w } = f;
		return {
			...p,
			x: p.x + (q.x - p.x) * w,
			y: p.y + (q.y - p.y) * w,
			lift: p.lift + (q.lift - p.lift) * w,
			roll: p.roll + (q.roll - p.roll) * w,
			yaw: p.yaw + wrapAngle(q.yaw - p.yaw) * w,
			film: w,
			knee: q.knee,
			straight: q.straight,
		};
	};
	return [one(r, 0), one(l, 1)];
};
// How he goes as filmed, over from how he would by his own steps (`own`, as
// much as it is not all film).
const filmBears = (
	f: FilmNow,
	own: Bears | undefined,
	arms: number,
	yaw: number,
	size: number,
	w: number,
	waves: number,
	handled?: Dribbled,
	shot?: ShotHands,
): Bears => {
	const { says, held, pass } = f;
	const k = own ? f.w : 1;
	const h = k * (1 - arms);
	const from = own?.q ?? GOING_FROM;
	const on = (was: number, i: number, by: number) =>
		was + (says[i]! - was) * by;
	const q: Pose = {
		...GOING_FROM,
		legs: on(from.legs, FILM_AT.legs, k),
		lean: on(from.lean, FILM_AT.lean, k),
		twist: on(from.twist, FILM_AT.twist, k),
		tilt: on(from.tilt, FILM_AT.tilt, k),
		hipN: on(from.hipN, FILM_AT.hipN, k),
		kneeN: on(from.kneeN, FILM_AT.kneeN, k),
		hipF: on(from.hipF, FILM_AT.hipF, k),
		kneeF: on(from.kneeF, FILM_AT.kneeF, k),
		wideN: on(from.wideN, FILM_AT.wideN, k),
		wideF: on(from.wideF, FILM_AT.wideF, k),
		spinN: on(from.spinN, FILM_AT.spinN, k),
		spinF: on(from.spinF, FILM_AT.spinF, k),
		toeN: on(from.toeN, FILM_AT.toeN, k),
		toeF: on(from.toeF, FILM_AT.toeF, k),
		shN: on(from.shN, FILM_AT.shN, h),
		elN: on(from.elN, FILM_AT.elN, h),
		abN: on(from.abN, FILM_AT.abN, h),
		wrN: on(from.wrN, FILM_AT.wrN, h),
		shF: on(from.shF, FILM_AT.shF, h),
		elF: on(from.elF, FILM_AT.elF, h),
		abF: on(from.abF, FILM_AT.abF, h),
		wrF: on(from.wrF, FILM_AT.wrF, h),
		elbowN: on(from.elbowN, FILM_AT.elbowN, h),
		elbowF: on(from.elbowF, FILM_AT.elbowF, h),
		hipTilt: on(from.hipTilt, FILM_AT.hipTilt, k),
		sideBend: on(from.sideBend, FILM_AT.sideBend, k),
		neckOn: on(from.neckOn, FILM_AT.neckOn, k),
		neckBy: on(from.neckBy, FILM_AT.neckBy, k),
	};
	if (shot) {
		q.wrN += (shot.wrN - q.wrN) * shot.w * h;
		q.wrF += (shot.wrF - q.wrF) * shot.w * h;
	}
	const hips =
		TYPICAL.ankleH +
		((says[FILM_AT.hips]! - f.sink - FILM_ANKLE) *
			(TYPICAL.thigh + TYPICAL.shin)) /
			LEG;
	const c = Math.cos(yaw);
	const s = Math.sin(yaw);
	const onX =
		(says[FILM_AT.swayF]! * c + says[FILM_AT.swayS]! * s) * size + f.give.x;
	const onY =
		(says[FILM_AT.swayF]! * s - says[FILM_AT.swayS]! * c) * size + f.give.y;
	const hands = own?.hands;
	// (On his dribble: his arms that man's too, with the ball - see filmHands.)
	const by = hands && handled ? filmHands(f, handled) : undefined;
	const w1 = by ? by.w * k : 0;
	const w2 = by && by.w > 0 ? k : 0;
	const arm = (was: number, i: number) =>
		was * (1 - w1) + (by?.arms[i] ?? 0) * w2;
	return {
		q,
		...(hands
			? {
					hands: {
						...q,
						shN: arm(hands.shN, FILM_AT.shN),
						elN: arm(hands.elN, FILM_AT.elN),
						abN: arm(hands.abN, FILM_AT.abN),
						elbowN: arm(hands.elbowN, FILM_AT.elbowN),
						shF: arm(hands.shF, FILM_AT.shF),
						elF: arm(hands.elF, FILM_AT.elF),
						abF: arm(hands.abF, FILM_AT.abF),
						elbowF: arm(hands.elbowF, FILM_AT.elbowF),
					},
					spot: by
						? [
								own.spot![0] * (1 - w1) + by.spot[0] * w2,
								own.spot![1] * (1 - w1) + by.spot[1] * w2,
							]
						: own.spot,
					on: own.on,
				}
			: {}),
		hips: own ? own.hips + (hips - own.hips) * k : hips,
		onX: own ? own.onX + (onX - own.onX) * k : onX,
		onY: own ? own.onY + (onY - own.onY) * k : onY,
		w,
		easy: own ? own.easy * (1 - k) : 0,
		waves: waves * Math.max(1 - k, arms),
		film: k,
		filmed: f.w,
		...(held > 0 ? { held: held * k } : {}),
		...(pass ? { pass: { ...pass, w: pass.w * f.w } } : {}),
		...(shot ? { shot } : {}),
	};
};
// HIS HANDS ON IT IN HIS JUMP SHOT: the ball up off between his palms onto his
// shooting hand from so long before he lets it go to so long, ms - and his
// wrists, that no film here tells well enough, as his own shot has them: cocked
// under it, snapped through it. (His other hand comes off it just before.)
type ShotHands = {
	w: number;
	wrN: number;
	wrF: number;
	on: number;
	left: boolean;
	seat: number;
	guide: number;
	free: boolean;
	at: number;
};
const SHOT_ONTO = [620, 380] as const;
const SHOT_WRISTS = 200;
const SHOT_SEAT_OFF = 60;
const SHOT_GUIDE_OFF = 90;
const shotHands = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): ShotHands | undefined => {
	const s = filmShotAt(tl, tr, t);
	if (!s || s.up !== undefined) {
		return undefined;
	}
	const { act, go, left, till } = s;
	const at = clamp01((t - act.t0) / (act.t1 - act.t0));
	const q = poseNow(actAnimOf(tl, tr.pid, act), at);
	return {
		w: smooth01(Math.min(t - act.t0, till - t) / SHOT_WRISTS),
		wrN: left ? q.wrF : q.wrN,
		wrF: left ? q.wrN : q.wrF,
		on: smooth01((t - go + SHOT_ONTO[0]) / (SHOT_ONTO[0] - SHOT_ONTO[1])),
		left,
		seat: smooth01((go - t) / SHOT_SEAT_OFF),
		guide: 1 - smooth01((go - t) / SHOT_GUIDE_OFF),
		free: t > go,
		at,
	};
};
// (Up to a live join, his next step planned as he goes on past it - not his last
// one here hurried down for the end of it, a foot over by a foot and more in a
// hundredth of a second: see onOver.)
const stepsTill = (
	tl: CourtTimeline,
	tr: Track,
	{ t1 }: { t1: number },
): number =>
	t1 === tl.liveJoins?.to
		? Math.max(t1, Math.min(t1 + STEPS_PAST, runT1(tr, runCount(tr) - 1)))
		: t1;
// (His steps by themselves, planned from `from` till `to` in the k'th stretch.)
const plannerOf = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	k: number,
	from: number,
	to: number,
): FootPlanner => {
	const own = tl.gaits!.get(tr.pid)!;
	const { t0, t1, into, out: ends, upBoth, dip } = plan.spans[k]!;
	const out = to >= t1 ? ends : undefined;
	const moveAt = (at: number) => runMove(tr, Math.max(0, runBefore(tr, at)));
	const legs = stepInchesOf(own.inches);
	const by = besideOf(tl, tr);
	return footPlanner({
		from,
		to,
		// (Down out of a jump, on both feet - where it has them.)
		set: from === t0 && into === "air",
		...(upBoth && to >= t1 ? { up: true, dip } : {}),
		...(out === "air" ? { off: true } : {}),
		own: (at) => ownFeetAt(tl, tr, own.inches, at),
		at: (at) => {
			whereAt(tr, at);
			stepsAt.x = wX;
			stepsAt.y = wY;
			return stepsAt;
		},
		yaw: (at) => yawAt(tl, tr, at),
		stance: (at) => STANCE_FEET.has(moveAt(at)?.anim ?? "ready"),
		base: (at) => handlerBase(tl, tr, at),
		wide: (at) => poiseWide(poiseAt(tl, tr, at)),
		guards: (at) => guardsHoop(tl, tr, at) * (1 - backedAt(tr.backs, at)),
		...(tr.backs ? { leant: (at) => backedAt(tr.backs, at) } : {}),
		onBall: (at) => guardsBall(tl, tr, at),
		ahead: (at) => footAhead(tr.pid, at),
		uneven: (at) => strideOwn(tr.pid, at),
		strays: (at) => footStrays(tr.pid, at),
		stroll: (at) => strollAt(tl, tr, at),
		// (Set with the ball in his hands: his pivot foot.)
		held: pivotHolds(
			tl,
			tr.pid,
			from,
			to,
			from === t0 && into === "air" ? plan.spans[k - 1]?.t1 : undefined,
		),
		inside: ballHis(tl, tr.pid, from, to),
		braces: bracesIn(tl, tr, from, to),
		cadence: (mode, v) => stepsPerSecond(stepKindOf(mode), v, legs, own.sig),
		height: legs / 12,
		beside: (at, x, y, out) => legsBeside(tl, by, at, x, y, out),
	});
};
// His steps through t in the k'th stretch: each foot's, right, left.
// (Planned once the part of the game it is in was staged, and kept - see
// stageStarts - the very steps, however the game is shown, on any device:
// not begun afresh a moment back when cut to far into a stretch, his feet
// somewhere else for the rest of it.)
const stepsIn = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	k: number,
	t: number,
	// (Asked for another man's: planned no further on than so long past it.)
	past?: number,
): [FootStep[], FootStep[]] => {
	// (Stretches gone by, planned to their end: only their steps kept - not
	// all that planning them read off the game on the way, every man's
	// path, the way he faced, on a grid, all game long. Asked of again,
	// played back, they are the same steps. Gone by in the game as shown, not
	// where it is cut to next: this play still goes by the ones before that.)
	if (!cutTo) {
		for (let j = plan.lean ?? 0; j < k; j++) {
			const p = plan.plans[j];
			if (p && p.through !== PLANNED && p.done()) {
				plan.plans[j] = leanOf(p.feet);
			}
			if (plan.aside) {
				plan.aside[j] = undefined;
			}
		}
		plan.lean = Math.max(plan.lean ?? 0, k);
	}
	if (keptSteps(tl, tr, plan, k)) {
		return plan.plans[k]!.feet;
	}
	// (By film - but for a game whose steps come from its builder, his here
	// still on their way: shown meanwhile as with no film, planned only as far
	// as the moment shown. Which film he goes by is chosen for the whole of
	// his stretch at once, and for whoever is beside him with it: seconds, the
	// picture stood still - see stageCourt.ts STRIDES AHEAD.)
	if (filmFor(tl) && (staging || !tl.keptSteps)) {
		if (!plan.films?.[k]) {
			// (The very film a builder has him on: chosen in the same sums.)
			sameEverywhere(() => whileMaking(() => allOf(filmedIn(tl, tr, plan, k))));
		}
		return plan.plans[k]!.feet;
	}
	planNear(plan, k, t);
	let planner = plan.plans[k];
	// (Begun after it, just cut to - and now wanted before that: from the
	// stretch's start this time. Or worked out up to a moment shown a while
	// before, and cut to far on in the same stretch - stood in the corner
	// through a trip down the floor and the next, his steps were worked on
	// from the first through all that was skipped, in the one frame: begun
	// afresh, as cut to - the shown play's put aside, not thrown out: see
	// planNear.)
	const next = plan.next?.[k] === true;
	if (
		planner &&
		(t < plan.from[k]! ||
			(cutTo && t - plan.upTo[k]! > (next ? FOOT_ON : FOOT_CUT)))
	) {
		if (cutTo !== next) {
			(plan.aside ??= [])[k] = {
				plan: planner,
				from: plan.from[k]!,
				upTo: plan.upTo[k]!,
			};
		}
		planner = undefined;
	}
	if (!planner) {
		const { t0 } = plan.spans[k]!;
		const to = stepsTill(tl, tr, plan.spans[k]!);
		const from = cutTo && t - t0 > FOOT_CUT ? t - FOOT_BACK : t0;
		planner = plannerOf(tl, tr, plan, k, from, to);
		plan.plans[k] = planner;
		plan.from[k] = from;
		plan.upTo[k] = from;
		(plan.next ??= [])[k] = cutTo;
	}
	planner.through(t, past);
	if (past === undefined) {
		plan.upTo[k] = Math.max(plan.upTo[k]!, t);
	}
	return planner.feet;
};
// THE SCREENS HE SETS, over [from, to] (see footsteps.ts SET TO BE RUN
// INTO): the moment in each the man he screens is nearest him, looked for
// every BRACE_STEP ms - and how wide he plants himself, his own way of it: 3 to
// 4 1/2 ft from ankle to ankle for a man 6 ft 11 in at an NBA screen.
const BRACE_STEP = 50;
const BRACE_WIDE = 1.6;
const BRACE_OWN = 0.3;
const THROWN_WIDE = [0.85, 1.4] as const;
const THROWN_ABOUT = 160;
const THROWN_REACH = 2;
const THROWN_RUN = 750;
const THROWN_PACE = 400;
const THROWN_STOOD = 6.5;
const bracesIn = (
	tl: CourtTimeline,
	tr: Track,
	from: number,
	to: number,
): Brace[] => {
	const out: Brace[] = [];
	for (const a of tr.acts) {
		if (a.anim !== "screen" || a.quiet || a.t1 <= from || a.t0 >= to) {
			continue;
		}
		let near = Infinity;
		let at = (a.t0 + a.t1) / 2;
		for (
			let t = Math.max(from, a.t0);
			t <= Math.min(to, a.t1);
			t += BRACE_STEP
		) {
			whereAt(tr, t);
			const x = wX;
			const y = wY;
			for (const o of tl.tracks.values()) {
				if (o.team === tr.team || o.pid < 0) {
					continue;
				}
				whereAt(o, t);
				const d = Math.hypot(wX - x, wY - y);
				if (d < near) {
					near = d;
					at = t;
				}
			}
		}
		out.push({
			at,
			wide: BRACE_WIDE + BRACE_OWN * (2 * styleUnit(tr.pid, 151) - 1),
		});
	}
	// (And his feet out wide under him as he throws his weight over with the
	// ball - one base for a run of them, his weight over and back on it: see
	// moves/thrown.ts.)
	let last: { a: number; b: number; wide: number } | undefined;
	const setFor = () => {
		if (last) {
			const { a, b, wide } = last;
			out.push({
				at: (a + b) / 2,
				wide,
				about: THROWN_ABOUT + (b - a) / 2,
				reach: THROWN_REACH,
			});
		}
	};
	for (const n of tr.nudges ?? []) {
		const at = (n.t0 + n.t1) / 2;
		if (!n.thrown || at <= from || at >= to) {
			continue;
		}
		// (Going somewhere, he does it in his stride, off the one foot.)
		whereAt(tr, at - THROWN_PACE);
		const x = wX;
		const y = wY;
		whereAt(tr, at + THROWN_PACE);
		if (Math.hypot(wX - x, wY - y) * 1000 > THROWN_STOOD * 2 * THROWN_PACE) {
			continue;
		}
		const wide = THROWN_WIDE[0] + (THROWN_WIDE[1] - THROWN_WIDE[0]) * n.thrown;
		if (last && at - last.b < THROWN_RUN) {
			last.b = at;
			last.wide = Math.max(last.wide, wide);
			continue;
		}
		setFor();
		last = { a: at, b: at, wide };
	}
	setFor();
	return out.sort((a, b) => a.at - b.at);
};
// When he is set on his pivot foot with the ball in his hands (as the
// travel rule has him - see noCarry.ts), over [from, to]: till it leaves
// them, thrown or handed on as the next piece of it starts, pushed down on
// his dribble PIVOT_LET_GO of the way into its first bounce (his hand on it
// only the first of its way down - see pushOnto).
const PIVOT_LET_GO = 0.12;
const pivotHolds = (
	tl: CourtTimeline,
	pid: number,
	from: number,
	to: number,
	// (Down at `from` out of the air, up in it since then.)
	up = -Infinity,
): HeldSpan[] => {
	const ball = tl.ball;
	const out: HeldSpan[] = [];
	for (let j = Math.max(0, lastT0(ball, from)); j < ball.length - 1; j++) {
		const s = ball[j]!;
		if (s.t0 > to) {
			break;
		}
		if (
			s.kind === "hold" &&
			s.pid === pid &&
			(s.set !== undefined || s.steps !== undefined)
		) {
			const n = ball[j + 1]!;
			const t1 =
				n.kind === "hold" && n.pid === pid && n.style !== "hold"
					? n.t0 + (PIVOT_LET_GO * 1000) / rateOf(n)
					: n.t0;
			if (t1 > from) {
				out.push(
					s.steps === undefined
						? [s.set!, t1]
						: [
								s.set ?? Infinity,
								t1,
								s.t0,
								s.t0 < up ? -1 : s.steps,
								// (On his dribble: down before his second step.)
								n.kind === "hold" && n.pid === pid ? 1 : GATHER_LANDS,
							],
				);
			}
		}
	}
	return out;
};
// When the ball is his, over [from, to], from a stride before he has it.
const STRIDE_BEFORE = 700;
type HoldSeg = Extract<BallSeg, { kind: "hold" }>;
const ballHis = (
	tl: CourtTimeline,
	pid: number,
	from: number,
	to: number,
	// (Only those it says.)
	only?: (s: HoldSeg) => boolean,
): [number, number][] => {
	const { ball } = tl;
	const out: [number, number][] = [];
	for (let j = Math.max(0, lastT0(ball, from)); j < ball.length; j++) {
		const s = ball[j]!;
		if (s.t0 - STRIDE_BEFORE > to) {
			break;
		}
		if (s.kind === "hold" && s.pid === pid && (!only || only(s))) {
			const till = ball[j + 1]?.t0 ?? tl.end;
			const last = out.at(-1);
			if (last && last[1] >= s.t0 - STRIDE_BEFORE) {
				last[1] = till;
			} else {
				out.push([s.t0 - STRIDE_BEFORE, till]);
			}
		}
	}
	return out;
};
// (Steps all there: nothing more to plan.)
const PLANNED = () => {};
const DONE = () => true;
// (Only his steps kept of it, all planned.)
const leanOf = (feet: FootPlanner["feet"]): FootPlanner => ({
	steps: [],
	feet,
	through: PLANNED,
	done: DONE,
});
// THE STEPS KEPT WITH THE GAME ARE HELD AS THE GAME HOLDS THEM - numbers end
// to end (see KeptSteps) - and read out into steps only for the stretches he
// is shown in now: so many, those asked for last (the one he is in, the ones
// either side of it, one looked back at). Asked for again, played back or
// cut back to, one is read out again, the very same steps. Every stretch
// kept as read, each man's steps piled up a second time over as the game was
// watched: 20 MB of a phone's memory by its end.
const READ_STRETCHES = 4;
const keptSteps = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	k: number,
): boolean => {
	if (plan.kept?.[k]) {
		const read = plan.read!;
		if (read.at(-1) !== k) {
			read.splice(read.indexOf(k), 1);
			read.push(k);
		}
		return true;
	}
	if ((staging && !stepsReady.has(tl)) || !tl.keptSteps) {
		return false;
	}
	const span = plan.spans[k]!;
	const had = keptIn(tl, tr.pid, span.t0, span.t1);
	if (!had) {
		return false;
	}
	plan.plans[k] = leanOf(had.feet);
	const lib = filmFor(tl);
	if (lib) {
		(plan.films ??= [])[k] = {
			chains: had.chains.map((c) => bent(tl, tr, lib, c)),
			fits: new Map(),
			beats: new Map(),
		};
	}
	plan.from[k] = span.t0;
	plan.upTo[k] = Infinity;
	if (plan.aside) {
		plan.aside[k] = undefined;
	}
	if (plan.next) {
		plan.next[k] = false;
	}
	(plan.kept ??= [])[k] = true;
	// (The one asked for longest ago let go of - see READ_STRETCHES.)
	const read = (plan.read ??= []);
	read.push(k);
	if (read.length > READ_STRETCHES) {
		const old = read.shift()!;
		plan.plans[old] = undefined;
		if (plan.films) {
			plan.films[old] = undefined;
		}
		plan.kept[old] = false;
	}
	return true;
};
// (Kept with whichever part it is of - or, going on over a live join, with
// the parts either side of it: each its own to there, one after the other.)
const keptIn = (
	tl: CourtTimeline,
	pid: number,
	t0: number,
	t1: number,
): { feet: [FootStep[], FootStep[]]; chains: FilmChain[] } | undefined => {
	const key = `${t0}|${t1}`;
	for (const part of tl.keptSteps!) {
		const his = part.get(pid);
		const i = his?.at.get(key);
		if (his && i !== undefined) {
			const { a } = his;
			let j = i + KEPT_SPAN;
			const films = a[i + 5]!;
			const step = (foot: 0 | 1): FootStep => {
				const x: FootStep = {
					foot,
					t0: a[j]!,
					t1: a[j + 1]!,
					x: a[j + 2]!,
					y: a[j + 3]!,
					yaw: a[j + 4]!,
				};
				j += KEPT_STEP;
				return x;
			};
			const R = Array.from({ length: a[i + 2]! }, () => step(0));
			const L = Array.from({ length: a[i + 3]! }, () => step(1));
			for (let n = a[i + 4]!; n > 0; n--) {
				const at = a[j]! % KEPT_UP;
				const x = at < R.length ? R[at]! : L[at - R.length]!;
				x[a[j]! >= KEPT_UP ? "up" : "round"] = a[j + 1]!;
				j += KEPT_ROUND;
			}
			const chains: FilmChain[] = [];
			const { inches } = tl.gaits!.get(pid)!;
			for (const end = j + films; j < end;) {
				const c: FilmChain = {
					from: a[j]!,
					to: a[j + 1]!,
					t0: a[j + 2]!,
					n: a[j + 3]!,
					size: legsLong(inches),
					at: [],
					film: [],
				};
				const m = a[j + 4]!;
				j += KEPT_FILM;
				for (let q = 0; q < m; q++, j++) {
					c.at.push(Math.floor(a[j]! / FILM_FRAMES));
					c.film.push(a[j]! % FILM_FRAMES);
				}
				c.give = givesRead(a, j, c.n);
				j += Math.ceil(c.give.length / 4);
				c.turn = turnsRead(a, j, c.n);
				j += turnsRead.long;
				chains.push(c);
			}
			return { feet: [R, L], chains };
		}
	}
	const at = tl.liveJoins?.at.findLast((x) => x > t0 && x < t1);
	const before = at === undefined ? undefined : keptIn(tl, pid, t0, at);
	const after = before && keptIn(tl, pid, at!, t1);
	return (
		after && {
			feet: [
				onOver(before.feet[0], after.feet[0], at!, 0),
				onOver(before.feet[1], after.feet[1], at!, ON_OVER),
			],
			chains: chainsOver(before.chains, after.chains, at!),
		}
	);
};
// (The stretches whose steps came with none of the parts - a man's to be
// planned with the picture on: see the tests.)
export const stepsUnkept = (
	tl: CourtTimeline,
): { pid: number; t0: number; t1: number }[] =>
	[...tl.tracks.values()].flatMap((tr) =>
		(footPlanOf(tl, tr)?.spans ?? [])
			.filter(({ t0, t1 }) => !tl.keptSteps || !keptIn(tl, tr.pid, t0, t1))
			.map(({ t0, t1 }) => ({ pid: tr.pid, t0, t1 })),
	);
// (How far past a live join the part before it plans his steps, ms.)
const STEPS_PAST = 600;
// A FOOT ON OVER A LIVE JOIN. Each part has planned his steps by itself -
// the one up to it, the other from it on, as if he began there. So down
// where the one last put it, it comes up for the first of the other's he
// has time to swing it through to - and, stood there, steps over to where
// the other has it down as it begins: his right foot first, his left so
// long (ms) after it.
const ON_OVER = 240;
const ON_OVER_SWING = 220;
// (No quicker through the air than this, nor down for less.)
const ON_OVER_LEAST = 140;
const onOver = (
	before: FootStep[],
	after: FootStep[],
	at: number,
	wait: number,
): FootStep[] => {
	const out = before.filter((s) => s.t0 <= at);
	const last = out.at(-1);
	if (!last) {
		return after;
	}
	// (The soonest it can be down again.)
	const soonest = Math.max(
		last.t0 + 2 * ON_OVER_LEAST,
		Math.min(last.t1, at) + ON_OVER_LEAST,
	);
	const next: FootStep[] = [];
	for (const s of after) {
		if (next.length > 0 || s.t0 >= soonest) {
			next.push(s);
			continue;
		}
		const down = Math.max(soonest, at + ON_OVER_SWING + wait);
		if (s.t1 - down >= ON_OVER_LEAST) {
			next.push({ ...s, t0: down });
		}
	}
	const first = next[0];
	if (!first) {
		return out;
	}
	out[out.length - 1] = {
		...last,
		t1: Math.min(
			last.t1,
			Math.max(last.t0 + ON_OVER_LEAST, first.t0 - ON_OVER_SWING),
		),
	};
	return [...out, ...next];
};
// (A stretch kept: when, how many steps of each foot, and how many of them go
// round somebody's leg - then each step, and which those are, each with how
// far: see FootStep.round.)
const KEPT_SPAN = 6;
const KEPT_STEP = 5;
const KEPT_ROUND = 2;
// (And those lifted higher than its film has them, so many on: FootStep.up.)
const KEPT_UP = 65536;
// (Each piece of film he goes by: from, till, when its first frame is, how many
// of them, how many stretches - and each of those one number: the frame it is
// from, so many times over, and the frame of film it is there.)
const KEPT_FILM = 5;
const FILM_FRAMES = 65536;
// (A man's stretches as kept - see KeptSteps - and where each is in them.)
export const keptStepsOf = (
	a: Float64Array,
): { a: Float64Array; at: Map<string, number> } => {
	const at = new Map<string, number>();
	for (let i = 0; i < a.length;) {
		at.set(`${a[i]}|${a[i + 1]}`, i);
		i +=
			KEPT_SPAN +
			KEPT_STEP * (a[i + 2]! + a[i + 3]!) +
			KEPT_ROUND * a[i + 4]! +
			a[i + 5]!;
	}
	return { a, at };
};
// Striding, a foot swinging through goes as his stride's own picture has it
// (fit to how people run and walk: the heel folded up behind him, the knee
// driven through) - its leg over to that from where it came up off the
// floor, over so much of its swing, and back to where it comes down over
// the last so much.
// (Over SWING_EASE_MS at least, each way: a quick step's leg not thrown
// from where it came up to its stride's picture in a frame or two - a snap
// at the knee - when the two are far apart, as they are stepping round
// in a quick turn.)
const SWING_INTO = 0.3;
const SWING_OUT_OF = 0.35;
const SWING_EASE_MS = 120;
const ownSwing = (u: number, ms = Infinity): number => {
	const least = SWING_EASE_MS / Math.max(1, ms);
	return (
		smooth01(u / Math.max(SWING_INTO, least)) *
		smooth01((1 - u) / Math.max(SWING_OUT_OF, least))
	);
};
// (Only on a stride, though - not a step setting his feet for his jump, see
// FootStep.set: a step on the way it points, at least so far
// (feet) and no further off it than so much (radians) - his stride's picture
// swings a leg out in front of his hips, and a step round or across with
// it would kick his foot out to his side. Any other step swings straight
// from where it came up to where it comes down, his knee bent as that
// takes.)
const STRIDE_LEAST = 0.6;
const STRIDE_OFF = (35 * Math.PI) / 180;
// HOW A FOOT SWINGS: up off the floor and its heel up over its toes as men's
// on film are, by how fast he goes and which way off the way he faces (see
// moves/swing.ts) - over one swing: how far he goes by it (dx, dy), how long
// it takes (ms) and the way he faces as it comes down.
const SWUNG = { pace: 0, across: 0 };
const swungAs = (
	dx: number,
	dy: number,
	ms: number,
	yaw: number,
): typeof SWUNG => {
	const d = Math.hypot(dx, dy);
	SWUNG.pace = (d * 1000) / ms;
	SWUNG.across = d < 0.05 ? 1 : acrossOf(wrapAngle(Math.atan2(dy, dx) - yaw));
	return SWUNG;
};
// (And how fast that is for a man strolling - none of it across or back.)
const strolled = (
	s: FootStep,
	n: FootStep,
	who: Goer,
	turn: ((t: number) => number) | undefined,
): number => {
	const { x, y } = hipsInto(who, s.t1, hipC0);
	const to = hipsInto(who, n.t0, hipC1);
	const { pace, across } = swungAs(
		to.x - x,
		to.y - y,
		Math.max(1, n.t0 - s.t1),
		turn ? turn(n.t0) : n.yaw,
	);
	return pace * (1 - across);
};
// WALKING ONTO A STEP `n`, that foot down at `s` before: with the other foot
// still on the floor as it comes down, or only just off it, and going on by it
// the way he faces, further than WALK_FROM feet - 0 to 1. A runner lands on it
// out of the air, WALK_AIR ms of it or more.
const WALK_AIR = 60;
const WALK_FROM = 1;
const walksOnto = (
	s: FootStep | undefined,
	n: FootStep,
	other: readonly FootStep[] | undefined,
): number => {
	const o = s && other ? lastT0(other, n.t0) : -1;
	if (o < 0) {
		return 0;
	}
	const both = clamp01(1 + (other![o]!.t1 - n.t0) / WALK_AIR);
	const dx = n.x - s!.x;
	const dy = n.y - s!.y;
	const d = Math.hypot(dx, dy);
	return both <= 0 || d <= WALK_FROM
		? 0
		: both *
				Math.min(1, d / WALK_FROM - 1) *
				(1 - acrossOf(wrapAngle(Math.atan2(dy, dx) - n.yaw)));
};
// (No higher off the floor than this for every second it is up: a foot only
// so quick up off it and back down.)
const SWING_RISE = 4;
// (Its heel no further up as it leaves the floor than it had the time to
// come up - see ROLL_QUICK_MS - and what it was short made up over so much
// of the way through.)
const ROLL_MADE_UP = 0.3;
// (Where his hips are - where he is - at a moment: written into one of
// these, nothing made for it. See whereAt.)
const hipC = { x: 0, y: 0 };
const hipC0 = { x: 0, y: 0 };
const hipC1 = { x: 0, y: 0 };
const hipsInto = (who: Goer, t: number, out: Pt): Pt => {
	who.spot(t, out);
	return out;
};
// HOW FAR DOWN HE CAN COME FOR A FOOT (feet, at his hips): no further than he
// could fall and be back up again while he is on it, and DEEP_AROUND ms more
// coming down onto it and going off it. A foot down for a tenth of a second,
// out wide of him, never let him down half a foot and threw him back up; one
// he stands on, as far as he needs.
const DEEP_AROUND = 50;
const deepFor = (step: FootStep): number => {
	const s = (step.t1 - step.t0 + DEEP_AROUND) / 1000;
	return (GRAVITY / 2) * (s / 2) * (s / 2);
};
// WHOEVER WALKS THE FLOOR on steps of his own: where his hips are over it at
// a moment (written into `out`), and which way he faces. A player, off his
// track; anybody else - an official - off wherever he is worked out (see
// walker.ts). His feet, how he carries himself going: the same for all.
export type Goer = {
	// (A player's own track: what is kept of him is kept by it.)
	readonly tr?: Track;
	spot: (t: number, out: Pt) => void;
	yaw: (t: number) => number;
};
// HELD UP BY HIS FEET (see moves/footing.ts): how far off his path he is at `t`
// for the floor under them to hold him up as he goes - into FOOTING. Nothing
// on the run: there his steps are under him as they are, and he is falling
// from each into the next as men do (NBA men on film, going 5 ft/s and quicker,
// are out past their feet as often as ours are).
const FOOTING = { x: 0, y: 0 };
const FOOTING_PACE: readonly [number, number] = [3, 6];
// (His weight shared between his feet stood, not stepping from one to the
// other.)
const FOOTING_STANDS: readonly [number, number] = [1, 2.5];
// (His weight out in front of his hips, bent over them a little: in lengths of
// his foot.)
const WEIGHT_AHEAD = 0.3;
// (A foot counts for this long before it is down and after it is up, ms: his
// weight comes onto it and goes off it, not all of it at once.)
const FOOTING_SOFT = 60;
// (As many moments kept as are read round one shown, and some.)
const FOOTING_KEPT = 128;
// (Each by its stretch of steps, and its moment in it.)
const FOOTING_SPAN = 1e7;
type Footing = {
	// What the floor does not have for him, by moment: which each is, how much.
	wants: Float64Array;
	off: Float64Array;
	// And what he is carried off by, by moment.
	at: Float64Array;
	by: Float64Array;
	// The stretch of his steps last asked for, and from when to when he is off
	// his path for them, no cut in it.
	k: number;
	back: number;
	on: number;
	clearFrom: number;
	clearTo: number;
};
const footingSoles = newSoles();
const footingOff: Pt = { x: 0, y: 0 };
// (Where his path has him: x, y at each of three moments.)
const footingPath = new Float64Array(6);
const footingWants = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	kept: Footing,
	k: number,
	j: number,
	from: number,
	to: number,
	body: Body,
): number => {
	const i = j & (FOOTING_KEPT - 1);
	const which = k * FOOTING_SPAN + j;
	if (kept.wants[i] === which) {
		return i;
	}
	kept.wants[i] = which;
	kept.off[i * 2] = 0;
	kept.off[i * 2 + 1] = 0;
	const t = j * FOOTING_STEP;
	for (let n = 0; n < 3; n++) {
		whereAt(tr, Math.max(from, Math.min(to, t + (n - 1) * FOOTING_STEP)));
		footingPath[n * 2] = wX;
		footingPath[n * 2 + 1] = wY;
	}
	const [ax, ay, bx, by, cx, cy] = footingPath as unknown as [
		number,
		number,
		number,
		number,
		number,
		number,
	];
	const pace = (Math.hypot(cx - ax, cy - ay) * 1000) / (2 * FOOTING_STEP);
	const w =
		1 -
		smooth01((pace - FOOTING_PACE[0]) / (FOOTING_PACE[1] - FOOTING_PACE[0]));
	if (w <= 0) {
		return i;
	}
	const yaw = yawAt(tl, tr, t);
	footingSoles.n = 0;
	for (const steps of stepsIn(tl, tr, plan, k, t)) {
		const s = steps[lastT0(steps, t + FOOTING_SOFT)];
		if (s && t <= s.t1 + FOOTING_SOFT) {
			// (Turned with him on its ball, as it is drawn.)
			const toe = body.foot * BALL_AT;
			soleDown(
				footingSoles,
				s.x + toe * Math.cos(s.yaw),
				s.y + toe * Math.sin(s.yaw),
				footTurned(s.yaw, yaw, s.foot),
				body.foot,
			);
		}
	}
	if (footingSoles.n === 0) {
		return i;
	}
	weightShared(
		footingSoles,
		1 -
			smooth01(
				(pace - FOOTING_STANDS[0]) / (FOOTING_STANDS[1] - FOOTING_STANDS[0]),
			),
	);
	// (Where his weight is, and where his going as he does has the floor push:
	// the least of what either of them, or anywhere between, is off by - over
	// his feet he is held up, and so he is braking onto them.)
	const overX = bx + WEIGHT_AHEAD * body.foot * Math.cos(yaw);
	const overY = by + WEIGHT_AHEAD * body.foot * Math.sin(yaw);
	const goesX = pushedFrom(ax, bx, cx) - bx;
	const goesY = pushedFrom(ay, by, cy) - by;
	let least = Infinity;
	for (let n = 0; n <= 2 && least > 0; n++) {
		toFooting(
			footingSoles,
			overX + (goesX * n) / 2,
			overY + (goesY * n) / 2,
			body.foot,
			footingOff,
		);
		const off = footingOff.x * footingOff.x + footingOff.y * footingOff.y;
		if (off < least) {
			least = off;
			kept.off[i * 2] = footingOff.x * w;
			kept.off[i * 2 + 1] = footingOff.y * w;
		}
	}
	return i;
};
// (Up off the floor - or his feet off his steps, in a move of their own - he
// goes on as he left it, back onto his path over the first so long of it, ms,
// and off it for how he comes down over the last: how long that is after the
// k'th stretch of his steps, and before it. Whether or not there is a stretch
// on the other side of it: a clip that starts with him in the air has none.)
const FOOTING_AIR = 150;
const footingOut = (spans: readonly FootSpan[], k: number): number => {
	const b = spans[k + 1];
	return spans[k]!.out
		? Math.min(FOOTING_AIR, b?.into ? (b.t0 - spans[k]!.t1) / 2 : FOOTING_AIR)
		: 0;
};
const footingInto = (spans: readonly FootSpan[], k: number): number => {
	const a = spans[k - 1];
	return spans[k]!.into
		? Math.min(FOOTING_AIR, a?.out ? (spans[k]!.t0 - a.t1) / 2 : FOOTING_AIR)
		: 0;
};
const footingAt = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	t: number,
): void => {
	FOOTING.x = 0;
	FOOTING.y = 0;
	const kept = (plan.footing ??= {
		wants: new Float64Array(FOOTING_KEPT).fill(-Infinity),
		off: new Float64Array(FOOTING_KEPT * 2),
		at: new Float64Array(FOOTING_KEPT).fill(-Infinity),
		by: new Float64Array(FOOTING_KEPT * 2),
		k: -1,
		back: Infinity,
		on: -Infinity,
		clearFrom: 0,
		clearTo: 0,
	});
	if (t < kept.back || t >= kept.on) {
		const { spans } = plan;
		let k = lastT0(spans, t);
		const next = spans[k + 1];
		if (next && t >= next.t0 - footingInto(spans, k + 1)) {
			k += 1;
		} else if (k < 0 || t >= spans[k]!.t1 + footingOut(spans, k)) {
			return;
		}
		// (On his path again from here back, and from here on.)
		const [clearFrom, clearTo] = clearRound(tl, tr, t);
		kept.k = k;
		kept.back = Math.max(spans[k]!.t0 - footingInto(spans, k), clearFrom);
		kept.on = Math.min(spans[k]!.t1 + footingOut(spans, k), clearTo);
		kept.clearFrom = clearFrom;
		kept.clearTo = clearTo;
	}
	const { k, clearFrom, clearTo } = kept;
	const back = kept.back / FOOTING_STEP;
	const on = kept.on / FOOTING_STEP;
	const first = Math.floor(t / FOOTING_STEP) - 1;
	const u = t / FOOTING_STEP - 1 - first;
	for (let n = 0; n < 4; n++) {
		const m = first + n;
		const i = m & (FOOTING_KEPT - 1);
		const which = k * FOOTING_SPAN + m;
		if (kept.at[i] !== which) {
			let x = 0;
			let y = 0;
			const body = ownBody(tl.gaits!.get(tr.pid)!.inches);
			const { t0, t1 } = plan.spans[k]!;
			const from = Math.max(
				Math.ceil(Math.max(t0, clearFrom) / FOOTING_STEP),
				m - FOOTING_REACH,
			);
			const to = Math.min(
				Math.floor(Math.min(t1, clearTo) / FOOTING_STEP),
				m + FOOTING_REACH,
			);
			for (let j = from; j <= to; j++) {
				const q = footingWants(
					tl,
					tr,
					plan,
					kept,
					k,
					j,
					clearFrom,
					clearTo,
					body,
				);
				const ox = kept.off[q * 2]!;
				const oy = kept.off[q * 2 + 1]!;
				if (ox !== 0 || oy !== 0) {
					const c = carriedOff(
						Math.abs(m - j),
						Math.min(m, j) - back,
						on - Math.max(m, j),
					);
					x += ox * c;
					y += oy * c;
				}
			}
			kept.at[i] = which;
			kept.by[i * 2] = x;
			kept.by[i * 2 + 1] = y;
		}
		const c =
			n === 0
				? ((2 - u) * u - 1) * u * 0.5
				: n === 1
					? (3 * u - 5) * u * u * 0.5 + 1
					: n === 2
						? ((4 - 3 * u) * u + 1) * u * 0.5
						: (u - 1) * u * u * 0.5;
		FOOTING.x += c * kept.by[i * 2]!;
		FOOTING.y += c * kept.by[i * 2 + 1]!;
	}
};
const offPath = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan | undefined,
	t: number,
): void => {
	if (plan) {
		footingAt(tl, tr, plan, t);
		const ch = filmOf(tl, tr, plan, t);
		if (ch) {
			const off = 1 - FILM_SHARE;
			FOOTING.x *= off;
			FOOTING.y *= off;
		}
	} else {
		FOOTING.x = 0;
		FOOTING.y = 0;
	}
};
class PlayerGoer implements Goer {
	readonly tl: CourtTimeline;
	readonly tr: Track;
	// (On the floor from when to when, this time - no further back, or on:
	// before he steps onto it his track has him on the bench. A foot in the
	// air as he does was off his hips over there, flung out after him.)
	readonly on: readonly [number, number];
	readonly plan: FootPlan | undefined;
	// (`onPath`: where his path has him, not where his feet hold him up.)
	constructor(
		tl: CourtTimeline,
		tr: Track,
		on: readonly [number, number],
		onPath = false,
	) {
		this.tl = tl;
		this.tr = tr;
		this.on = on;
		this.plan = plain || onPath ? undefined : footPlanOf(tl, tr);
	}
	spot(t: number, out: Pt): void {
		const at = Math.max(this.on[0], Math.min(this.on[1], t));
		offPath(this.tl, this.tr, this.plan, at);
		whereAt(this.tr, at);
		out.x = wX + FOOTING.x;
		out.y = wY + FOOTING.y;
	}
	yaw(t: number): number {
		return yawAt(
			this.tl,
			this.tr,
			Math.max(this.on[0], Math.min(this.on[1], t)),
		);
	}
}
// (Pushing up off the floor into a jump: over his last so long on it, ms.)
const PUSH_MS = 350;
export const footOn = (
	mine: FootStep[],
	t: number,
	who: Goer,
	other?: FootStep[],
	foot?: 0 | 1,
	turn?: (t: number) => number,
	// (How much of a stroll he is on - see strollAt.)
	easy = 0,
	// (When he goes up off the floor, in a jump, if he does.)
	jumps?: number,
): FootHere | undefined => {
	const i = lastT0(mine, t);
	const s = mine[Math.max(0, i)];
	if (!s) {
		return undefined;
	}
	if (i < 0 || t <= s.t1) {
		const left = s.t1 - t;
		const over = Math.min(ROLL_MS, (s.t1 - s.t0) * ROLL_SHARE);
		let roll =
			i < 0 || !Number.isFinite(s.t1)
				? 0
				: pow(clamp01(1 - left / over), ROLL_ON);
		let heeled = 0;
		if (roll > 0) {
			const n = mine[i + 1];
			let heel = 1;
			if (n) {
				const { x, y } = hipsInto(who, s.t1, hipC0);
				const to = hipsInto(who, n.t0, hipC1);
				const { pace, across } = swungAs(
					to.x - x,
					to.y - y,
					Math.max(1, n.t0 - s.t1),
					turn ? turn(n.t0) : n.yaw,
				);
				heel = heelOver(pace, across, 0) / POINT;
			}
			roll *= rolledBy(s.t1 - s.t0, heel);
		}
		if (easy > 0 && i >= 0) {
			// (Strolling: down onto his heel, and up off his toes.)
			const b = mine[i - 1];
			const n = mine[i + 1];
			// (How fast into the step and out of it, only while it tells.)
			const came = b && t - s.t0 < LOAD_MS ? strolled(b, s, who, turn) : 0;
			const goes = n && left < LOAD_MS ? strolled(s, n, who, turn) : 0;
			heeled = (strollHeel(came, 1) / POINT) * easy;
			const as =
				strollRoll(t - s.t0, Number.isFinite(s.t1) ? left : 9000, came, goes) /
				POINT;
			roll += (as - roll) * easy;
		}
		// (Just down: where it came down from under him as he was then - as a
		// foot coming down has it, see `land` below - his hips still let
		// down for that, easing off it as he comes on over it.)
		const load = Math.min(LOAD_MS, (s.t1 - s.t0) * LOAD_SHARE);
		const keep = i >= 0 && load > 0 ? 1 - smooth01((t - s.t0) / load) : 0;
		let landed: Swung | undefined;
		if (keep > 0) {
			const c = hipsInto(who, t, hipC);
			const c0 = hipsInto(who, s.t0, hipC0);
			const o = { x: s.x - c0.x, y: s.y - c0.y };
			if (turn) {
				const a = wrapAngle(turn(t) - turn(s.t0));
				const ca = Math.cos(a);
				const sa = Math.sin(a);
				const x = o.x * ca - o.y * sa;
				o.y = o.x * sa + o.y * ca;
				o.x = x;
			}
			landed = {
				x: c.x + o.x,
				y: c.y + o.y,
				w: 1,
				t: s.t0,
				...(heeled < 0 ? { roll: heeled } : {}),
			};
		}
		// (How far through its time down - only between two steps: down
		// for good, it is through none of it. Or he jumps off it: all of it
		// as he leaves the floor, his hips up off it over his push, not
		// thrown up out of how far they were down for it the frame he goes.)
		const goes = jumps !== undefined && jumps <= s.t1;
		const end = goes ? jumps : s.t1;
		const came = goes ? Math.max(s.t0, end - PUSH_MS) : s.t0;
		const stance =
			i >= 0 && Number.isFinite(end) && end > came && (goes || mine[i + 1])
				? clamp01((t - came) / (end - came))
				: undefined;
		return {
			x: s.x,
			y: s.y,
			lift: 0,
			yaw: s.yaw,
			roll,
			w: 1,
			down: true,
			...(landed ? { landed, keep } : {}),
			...(stance === undefined ? {} : { stance, deep: deepFor(s) }),
			walks: walksOnto(mine[i - 1], s, other),
		};
	}
	const n = mine[i + 1];
	if (!n) {
		const top = rolledBy(s.t1 - s.t0);
		return {
			x: s.x,
			y: s.y,
			lift: 0,
			yaw: s.yaw,
			roll: (1 - smooth01((t - s.t1) / ROLL_SETTLE_MS)) * top,
			w: 1,
			down: true,
		};
	}
	// Through the air from one spot to the next: coming up off the one and
	// down onto the other, over the floor; between, swung through with him,
	// from where it was off his hips as it came up to where it will be as
	// it comes down (so it comes up off the floor behind him and goes with
	// him, not left behind - and is never ahead of where it comes down).
	const T = Math.max(1, n.t0 - s.t1);
	const u = clamp01((t - s.t1) / T);
	const p = u * u * (3 - 2 * u);
	const c0 = hipsInto(who, s.t1, hipC0);
	const c1 = hipsInto(who, n.t0, hipC1);
	const c = hipsInto(who, t, hipC);
	const d = Math.hypot(n.x - s.x, n.y - s.y);
	const stride =
		!n.set &&
		d >= STRIDE_LEAST &&
		Math.abs(wrapAngle(Math.atan2(n.y - s.y, n.x - s.x) - n.yaw)) <= STRIDE_OFF;
	const m = smooth01(u / SWING_ENDS) * smooth01((1 - u) / SWING_ENDS);
	// (Only the other foot down through the middle of this swing.)
	const mid = (s.t1 + n.t0) / 2;
	const o = other?.[lastT0(other, mid)];
	const own = !!o && o.t0 <= mid && o.t1 >= mid;
	if (own) {
		roundOwn(s.x, s.y, n.x, n.y, n.yaw, o.x, o.y, foot);
	}
	const out = Math.sin(Math.PI * p);
	// (Round his own other foot - and round the next man's leg.)
	const roundsX = (own ? OWN_ROUND.x : 0) + (n.round ? goesX(n.round) : 0);
	const roundsY = (own ? OWN_ROUND.y : 0) + (n.round ? goesY(n.round) : 0);
	// (Turning as it goes through - `turn`, which way he faces when: carried
	// round with him, where it was off his hips and how it pointed as it
	// came up, to where it will be and how it will point as it comes down -
	// not left out behind him the way he was going, his knee knocked in
	// across him swinging it through, nor turned in on the way.)
	let yaw = s.yaw + wrapAngle(n.yaw - s.yaw) * p;
	let faces = n.yaw;
	const off0 = { x: s.x - c0.x, y: s.y - c0.y };
	const off1 = { x: n.x - c1.x, y: n.y - c1.y };
	if (turn) {
		const b0 = turn(s.t1);
		const b1 = turn(n.t0);
		faces = b1;
		const b = turn(t);
		const rel0 = wrapAngle(s.yaw - b0);
		yaw = b + rel0 + wrapAngle(wrapAngle(n.yaw - b1) - rel0) * p;
		const spin = (o: { x: number; y: number }, a: number) => {
			const ca = Math.cos(a);
			const sa = Math.sin(a);
			const x = o.x * ca - o.y * sa;
			o.y = o.x * sa + o.y * ca;
			o.x = x;
		};
		spin(off0, wrapAngle(b - b0));
		spin(off1, wrapAngle(b - b1));
	}
	const { pace, across } = swungAs(c1.x - c0.x, c1.y - c0.y, T, faces);
	// (Left behind him as he goes, then coming through - see swing.ts.)
	const behind = leftBehind(pace, across, u);
	const at = (k: "x" | "y") => {
		const floor = s[k] + (n[k] - s[k]) * p;
		const withHim =
			c[k] + off0[k] + (off1[k] - off0[k]) * p - (c1[k] - c0[k]) * behind;
		return (
			floor + (withHim - floor) * m + (k === "x" ? roundsX : roundsY) * out
		);
	};
	const heel = heelOver(pace, across, u) / POINT;
	const heel0 = heelOver(pace, across, 0) / POINT;
	const short = heel0 - rolledBy(s.t1 - s.t0, heel0);
	const roll = Math.max(0, heel - short * (1 - smooth01(u / ROLL_MADE_UP)));
	const lift = Math.min((SWING_RISE * T) / 1000, toesUp(pace, across, u));
	const by = easy > 0 ? easy * (1 - across) : 0;
	return {
		x: at("x"),
		y: at("y"),
		lift: lift + (strollUp(pace, u) - lift) * by,
		yaw,
		roll: roll + (strollHeel(pace, u) / POINT - roll) * by,
		w: 1,
		down: false,
		swing: u,
		swingMs: T,
		takes: [n.x - s.x, n.y - s.y],
		walks: walksOnto(s, n, other),
		land: {
			x: c.x + n.x - c1.x,
			y: c.y + n.y - c1.y,
			w: 1,
			t: n.t0,
			deep: deepFor(n),
			...(by > 0 ? { roll: (strollHeel(pace, 1) / POINT) * by } : {}),
		},
		lifted: {
			x: c.x + s.x - c0.x,
			y: c.y + s.y - c0.y,
			w: 1,
			t: s.t1,
			roll: heel0 - short,
		},
		stride,
	};
};
// His feet up in his jump, `w` of the way to where the k'th stretch has
// them at its edge (as it ends, he leaving the floor off them - up on his
// toes; as it starts, he coming down onto them).
const feetUp = (
	tl: CourtTimeline,
	tr: Track,
	plan: FootPlan,
	k: number,
	w: number,
	roll: number,
	t: number,
):
	| { feet: [FootHere, FootHere]; pace: number; ease: number; up: true }
	| undefined => {
	const span = plan.spans[k]!;
	const at = roll > 0 ? span.t1 : span.t0;
	const [R, L] = stepsIn(tl, tr, plan, k, at);
	const easy = strollAt(tl, tr, at);
	const who = new PlayerGoer(tl, tr, span.on);
	const turn = (h: number) => who.yaw(h);
	const jumps = roll > 0 ? at : undefined;
	const r = footOn(R, at, who, L, 0, turn, easy, jumps);
	const l = footOn(L, at, who, R, 1, turn, easy, jumps);
	if (!r || !l || w <= 0) {
		return undefined;
	}
	// (Rolled onto its toes - or back off them - from as it was at the edge,
	// as his legs go over to his move's: not up onto them, or flat, in a
	// frame as he leaves the floor or comes down.)
	const film = !!filmFor(tl);
	const up = (p: FootHere): FootHere => {
		const f = aloftFoot(p, film, p.roll + (roll - p.roll) * (1 - w), p.w * w);
		if (f.along) {
			const c0 = hipsInto(who, at, hipC0);
			const c1 = hipsInto(who, t, hipC1);
			const by = who.yaw(t) - who.yaw(at);
			const c = Math.cos(by);
			const s = Math.sin(by);
			const x = p.x - c0.x;
			const y = p.y - c0.y;
			f.x = c1.x + x * c - y * s;
			f.y = c1.y + x * s + y * c;
			f.yaw = p.yaw + by;
		}
		return f;
	};
	return { feet: [up(r), up(l)], pace: 0, ease: w, up: true };
};
// Where his stride would be at t on the beat of his last steps, past the
// end of the stretch they were in (up in a jump off them, or into a move
// with legs of its own): from his right foot's last two times down. Only
// from steps already worked out.
const beatPast = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): number | undefined => {
	const plan = footPlanOf(tl, tr);
	if (!plan) {
		return undefined;
	}
	let k = plan.spans.length - 1;
	while (k >= 0 && plan.spans[k]!.t0 > t) {
		k--;
	}
	const span = plan.spans[k];
	if (!span || (!keptSteps(tl, tr, plan, k) && !plan.plans[k])) {
		return undefined;
	}
	const at = Math.min(t, span.t1);
	planNear(plan, k, at);
	if (at < plan.from[k]! || at > plan.upTo[k]!) {
		return undefined;
	}
	const [R] = stepsIn(tl, tr, plan, k, at);
	const i = lastT0(R, at);
	const s0 = R[i];
	const s9 = i >= 1 ? R[i - 1] : undefined;
	return s0 && s9 && s0.t0 > s9.t0 ? (t - s0.t0) / (s0.t0 - s9.t0) : undefined;
};
// Where his stride is at t, on his right foot's steps: from it coming down
// to the next (`phase`) - or, before it is first down in the stretch or
// after it is last, on the beat it is on there (`after`).
const beatOn = (R: ReturnType<typeof stepsIn>[0], t: number) => {
	const i = lastT0(R, t);
	const s0 = R[i];
	const s1 = R[i + 1];
	const phase =
		s0 && s1 && i >= 0 ? clamp01((t - s0.t0) / (s1.t0 - s0.t0)) : undefined;
	// (His right foot down for the last time in this stretch - stopping, or
	// to go up off it - where his stride would be on the beat it was on:
	// for the stride he eases out of, its arms on from where they were.)
	const s9 = i >= 1 ? R[i - 1] : undefined;
	// (Nor down yet in this stretch: where it is on the beat of its first two
	// times down - his arms on that beat already as it lands, not thrown over
	// to it from where his strides counted by how far he has gone had them.)
	const s2 = R[i + 2];
	const off =
		!s0 && s1 && s2 && s2.t0 > s1.t0
			? (t - s1.t0) / (s2.t0 - s1.t0)
			: undefined;
	const after =
		phase === undefined && s0 && s9 && s0.t0 > s9.t0
			? (t - s0.t0) / (s0.t0 - s9.t0)
			: off === undefined
				? undefined
				: off - Math.floor(off);
	return { s0, s1, phase, after };
};
// (How much of the stride from one step to the next that foot is down.)
const downOf = (
	a: FootStep | undefined,
	b: FootStep | undefined,
): number | undefined =>
	a && b && Number.isFinite(a.t1)
		? clamp01((a.t1 - a.t0) / (b.t0 - a.t0))
		: undefined;
// How much of a stride he is on that foot: as much as he is halfway through
// this one of his right foot's, `i`, on from the last one's and over to the
// next one's as he goes - not from the one to the other the moment it lands,
// his hips' rise and fall thrown to another place in it (see poses.ts
// strideHips).
const dutyOn = (
	R: readonly FootStep[],
	i: number,
	phase: number,
): number | undefined => {
	const own = downOf(R[i], R[i + 1]);
	const j = phase < 0.5 ? i - 1 : i + 1;
	const to = own === undefined ? undefined : downOf(R[j], R[j + 1]);
	return to === undefined ? own : own! + (to - own!) * Math.abs(phase - 0.5);
};
// (That alone, his feet not worked out with it - only from steps already
// worked out: see evalStep.)
const beatAlone = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): number | undefined => {
	const plan = footPlanOf(tl, tr);
	const k = plan ? lastT0(plan.spans, t) : -1;
	const span = plan?.spans[k];
	if (!plan || !span) {
		return undefined;
	}
	planNear(plan, k, t);
	if (t <= span.t1 && t >= plan.from[k]! && t <= plan.upTo[k]!) {
		const b = beatOn(stepsIn(tl, tr, plan, k, t)[0], t);
		return b.phase ?? b.after ?? beatPast(tl, tr, t);
	}
	return beatPast(tl, tr, t);
};
const feetAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	onPath = false,
):
	| {
			feet: [FootHere, FootHere];
			phase?: number;
			// (Past his last stride in the stretch: where it would be, on
			// the beat it was on - not thrown to where his strides counted
			// by how far he has gone have it.)
			after?: number;
			beat?: readonly [number, number];
			duty?: number;
			pace: number;
			ease?: number;
			// (Between two stretches, up in his jump - see feetUp.)
			up?: boolean;
	  }
	| undefined => {
	const plan = roughly ? undefined : footPlanOf(tl, tr);
	if (!plan || plan.spans.length === 0) {
		return undefined;
	}
	const k = lastT0(plan.spans, t);
	const span = plan.spans[k];
	if (!span || t > span.t1) {
		// Up in his jump between two stretches: his feet going over from where
		// the one left them to where his jump has them, as he leaves the floor
		// - and from there to where the next puts them down, as he comes down.
		const next = plan.spans[k + 1];
		const ease = Math.min(
			FOOT_EASE_MS,
			((next?.t0 ?? Infinity) - (span?.t1 ?? -Infinity)) / 2,
		);
		if (span?.out === "air" && t - span.t1 < ease) {
			return feetUp(tl, tr, plan, k, 1 - smooth01((t - span.t1) / ease), 1, t);
		}
		if (next?.into === "air" && next.t0 - t < ease) {
			return feetUp(
				tl,
				tr,
				plan,
				k + 1,
				1 - smooth01((next.t0 - t) / ease),
				0,
				t,
			);
		}
		return undefined;
	}
	const [R, L] = stepsIn(tl, tr, plan, k, t);
	const film = onPath ? undefined : filmNow(tl, tr, t);
	const who = new PlayerGoer(tl, tr, span.on, onPath);
	let r: FootHere | undefined;
	let l: FootHere | undefined;
	// (All of him as filmed: his own way through these steps not asked for.)
	if (!film || film.w < 1) {
		const turn = (at: number) => who.yaw(at);
		const easy = strollAt(tl, tr, t);
		const jumps = span.out === "air" ? span.t1 : undefined;
		r = footOn(R, t, who, L, 0, turn, easy, jumps);
		l = footOn(L, t, who, R, 1, turn, easy, jumps);
		if (!r || !l) {
			return undefined;
		}
	}
	const { s0, s1, phase, after } = beatOn(R, t);
	const w = smooth01(
		Math.min(
			span.into === "act" ? (t - span.t0) / FOOT_EASE_MS : 1,
			span.out === "act" ? (span.t1 - t) / FOOT_EASE_MS : 1,
		),
	);
	if (w <= 0) {
		return undefined;
	}
	const h0 = hipsInto(who, t - 50, hipC0);
	const h1 = hipsInto(who, t + 50, hipC1);
	const pace = Math.hypot(h1.x - h0.x, h1.y - h0.y) * 10;
	const eased = (p: FootHere): FootHere =>
		w >= 1
			? p
			: {
					...p,
					w: p.w * w,
					...(p.land ? { land: { ...p.land, w: p.land.w * w } } : {}),
					...(p.lifted ? { lifted: { ...p.lifted, w: p.lifted.w * w } } : {}),
					...(p.landed ? { landed: { ...p.landed, w: p.landed.w * w } } : {}),
				};
	return {
		feet: film
			? filmFeet(film, r && eased(r), l && eased(l), w)
			: [eased(r!), eased(l!)],
		phase,
		...(after === undefined ? {} : { after }),
		...(phase === undefined
			? {}
			: {
					beat: [s0!.t0, s1!.t0 - s0!.t0] as const,
					duty: dutyOn(R, lastT0(R, t), phase),
				}),
		pace,
		ease: w,
	};
};

// (His feet in the way he faces, by the steps he has planned: for the ball
// to go between them - see inStride in dribbleClock.ts. Off where his path has
// him: asked of every bounce of a dribble at once, seconds before he gets there,
// and how his feet hold him up there is only worked out as he does - offHeld.)
const feetApart = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): FeetApart | undefined => {
	const steps = feetAt(tl, tr, t, true);
	if (!steps || steps.up || (steps.ease ?? 1) < 1) {
		return undefined;
	}
	const [r, l] = steps.feet;
	whereAt(tr, t);
	const x = wX;
	const y = wY;
	const yaw = yawAt(tl, tr, t);
	const c = Math.cos(yaw);
	const s = Math.sin(yaw);
	const mx = (r.x + l.x) / 2 - x;
	const my = (r.y + l.y) / 2 - y;
	return {
		apart: (l.x - r.x) * c + (l.y - r.y) * s,
		f: mx * c + my * s,
		s: mx * s - my * c,
	};
};
// (The same place off where he is as he gets there, turned `yaw`.)
const offHeld = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	yaw: number,
	gap: { f: number; s: number },
): { f: number; s: number } => {
	const tr = tl.tracks.get(pid)!;
	offPath(tl, tr, plain ? undefined : footPlanOf(tl, tr), t);
	const { x, y } = FOOTING;
	const c = Math.cos(yaw);
	const s = Math.sin(yaw);
	return { f: gap.f - x * c - y * s, s: gap.s - x * s + y * c };
};

// HIS OWN WAY OF CARRYING HIMSELF, where he has one (the new possession
// sim's men): his packages' (see possession/packages.ts) - running, down in
// his stance, walking - each a little his own on top, by who he is (a
// third of how far apart runStyleOf sets men), so two men with the same
// package are not one man twice.
const OWN_SPREAD = 0.35;
// (And down in his stance - up on the man with the ball - only this much of
// the way from up on his feet to the full crouch of it: a stance a real
// defender holds through a possession, not a drill's.)
const OWN_DEPTH = 0.62;
const ownStyles = new WeakMap<CourtTimeline, Map<number, RunStyle>>();
const ownStyleOf = (tl: CourtTimeline, pid: number): RunStyle | undefined => {
	const own = tl.gaits?.get(pid);
	if (!own) {
		return undefined;
	}
	let byPid = ownStyles.get(tl);
	if (!byPid) {
		byPid = new Map();
		ownStyles.set(tl, byPid);
	}
	let style = byPid.get(pid);
	if (!style) {
		const d = runStyleOf(pid);
		const mid = RUN_STYLE_MID;
		const run = packageOf(own.sig.run)?.look;
		const stance = packageOf(own.sig.stance)?.look;
		const walk = packageOf(own.sig.walk)?.look;
		const jit = (k: "swing" | "elbow" | "carry" | "lean" | "roll" | "low") =>
			(d[k] - mid[k]) * OWN_SPREAD;
		// (A package's look is from an ordinary man's: so many times his
		// swing and roll, so many degrees on his elbows, carry and lean.)
		const of = (
			look: OwnLook | undefined,
			k: "swing" | "elbow" | "carry" | "lean" | "roll",
		) =>
			(k === "swing" || k === "roll"
				? mid[k] * (look?.[k] ?? 1)
				: mid[k] + (look?.[k] ?? 0)) + jit(k);
		style = {
			swing: of(run, "swing"),
			elbow: of(run, "elbow"),
			carry: of(run, "carry"),
			lean: of(run, "lean"),
			roll: of(run, "roll"),
			low: Math.min(1, Math.max(-1, (stance?.low ?? 0) + jit("low"))),
			rides: Math.min(1, Math.max(-1, (run?.low ?? 0) + d.rides)),
			depth: OWN_DEPTH,
			hands: d.hands,
			walk: {
				swing: of(walk, "swing"),
				elbow: of(walk, "elbow"),
				carry: of(walk, "carry"),
				lean: of(walk, "lean"),
				roll: of(walk, "roll"),
			},
		};
		byPid.set(pid, style);
	}
	return style;
};

// WHERE THE COURT SENDS HIM, MOMENT BY MOMENT (see moves/stage.ts): from
// t0, `n` moments `dt` apart, where he is on the floor and the way he
// faces, as evalPlayer has him - and whether he is only on his feet then
// (going somewhere, or stood: what he does `plain` says is that, and the
// ball not in his hands) - or nothing, not shown. (Worked out a stretch at
// a time, the way he faces once a beat for all of it; and on a run, only
// which gait - not how far through a stride.)
export type Course<P = boolean> = {
	x: number;
	y: number;
	yaw: number;
	plain: P;
};
export const courseOf = <P = boolean>(
	tl: CourtTimeline,
	pid: number,
	t0: number,
	n: number,
	dt: number,
	// What his move is - and the ball in his hands, if it is: dribbling it
	// or holding it.
	plain: (anim: AnimName, ball?: "dribble" | "hold") => P,
	// (Only the moments wanted: the rest, nothing.)
	want: (j: number) => boolean = () => true,
	exactYaw = false,
): (Course<P | undefined> | undefined)[] => {
	const out: (Course<P | undefined> | undefined)[] = [];
	const tr = tl.tracks.get(pid);
	if (!tr) {
		return Array.from({ length: n }, () => undefined);
	}
	// (The way he faces once every other moment, the beat nearest it - and
	// between, halfway: near enough for where he is going.)
	const facing = new Map<number, number>();
	const yaw = (j: number) => {
		const at = (i: number) => {
			let y = facing.get(i);
			if (y === undefined) {
				y = yawOnBeat(
					tl,
					tr,
					Math.round((t0 + i * dt) / TURN_STEP) * TURN_STEP,
				);
				facing.set(i, y);
			}
			return y;
		};
		if (j % 2 === 0 || j + 1 >= n) {
			return at(j);
		}
		const a = at(j - 1);
		return a + wrapAngle(at(j + 1) - a) / 2;
	};
	for (let j = 0; j < n; j++) {
		const t = t0 + j * dt;
		const si = lastFirst(tr.shown, t);
		if (!want(j) || si < 0 || !tr.shown[si]![1]) {
			out.push(undefined);
			continue;
		}
		const here = spotAt(tr, t);
		const seg = ballSegAt(tl, t);
		const ball =
			seg?.kind === "hold" && seg.pid === pid
				? seg.style === "dribble"
					? "dribble"
					: "hold"
				: undefined;
		// (As doingNow.)
		const standing = actAt(tr, t);
		const act =
			standing &&
			((STANDING.has(standing.anim) && here.moving && here.run) ||
				(GRABS.has(standing.anim) && ballIsHis(tl, pid, t)))
				? undefined
				: standing;
		const is = act
			? plain(actAnimOf(tl, pid, act), ball)
			: here.moving && here.run
				? plain(stepsOf(tl, tr, here.run), ball)
				: plain(doingAt(tl, tr, t, here).anim, ball);
		out.push({
			x: here.x,
			y: here.y,
			yaw: spinYawAt(tl, tr, t) ?? (exactYaw ? yawAt(tl, tr, t) : yaw(j)),
			plain: is,
		});
	}
	return out;
};

// Blend the height actually present when the move changed. A gait
// held between runs can have a stride pose with no vertical motion.
const liftedOut = (from: Blend | undefined): number =>
	from && from.w > 0 ? (from.strideLift ?? 0) * from.w : 0;
// (Whether a move's arms draw in off a man: see playerAt.)
const tucks = (anim: AnimName, dribbleHand?: Hand, holding?: boolean) =>
	TUCKS.has(anim) || (dribbleHand !== undefined && holding !== true) ? 1 : 0;
// (Back through each move he is easing out of, too: out of a side step
// into a walk for a frame, then stood ready - the walk's arms are still
// mostly the side step's, not drawn in all at once as the walk is.)
const tucksIn = (x: Blend, depth: number): number => {
	const a = tucks(x.anim, x.dribbleHand, x.held === true);
	const f = x.from;
	const fa = f ? (f.arms ?? f.w) : 0;
	return f && fa > 0 && depth < 3 ? a + (tucksIn(f, depth + 1) - a) * fa : a;
};
// The room he has off the men round him (see roomAt), doing so. (A man in his
// arms, or his hand in his, is in no room of his: it opens up as he goes into
// that and closes as he comes out of it - not his head and chest thrown in on
// him in a frame.)
const roomsFor = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	{ anim, phase }: { anim: AnimName; phase: number },
	from: Blend | undefined,
): ReturnType<typeof roomAt> => {
	const near =
		from && from.w > 0
			? easedOutOf({ anim, phase, from }).reduce(
					(sum, [m, share]) => sum + (EMBRACES.has(m.anim) ? share : 0),
					0,
				)
			: EMBRACES.has(anim)
				? 1
				: 0;
	return near < 0.999 ? opened(roomAt(tl, tr, t), near * ROOM_FAR) : undefined;
};
const roomed = (
	st: PlayerState,
	[room, left, right]: NonNullable<ReturnType<typeof roomAt>>,
): void => {
	if (room !== undefined) {
		st.room = room;
	}
	if (left !== undefined || right !== undefined) {
		st.roomSide = [left ?? ROOM_FAR, right ?? ROOM_FAR];
	}
};
// HOW HE TAKES THE PASS COMING TO HIM, or just come: worked out once a pass,
// from the pass itself, how he goes as it gets to him and what he does with
// it (see moves/catch.ts). None for one taken on his way up into a finish,
// say: that move has its own way of it (see Act.caught) - nor a ball handed
// him at a dead ball.
// (No further back than this has he still got to do with one, ms.)
const TAKING_FOR = 900;
const catches = keptOf<BallSeg, { then: BallSeg; c: Catch | undefined }>();
const catchBy = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
): Catch | undefined => {
	const seg = tl.ball[k]!;
	const then = tl.ball[k + 1];
	if (
		seg.kind !== "fly" ||
		seg.dead ||
		then?.kind !== "hold" ||
		then.pid !== tr.pid
	) {
		return undefined;
	}
	const all = catches(tl);
	const kept = all.get(seg);
	if (kept?.then === then) {
		return kept.c;
	}
	const c = catchNow(tl, tr, k);
	all.set(seg, { then, c });
	return c;
};
// What he does with the ball he has from the k'th of its segments on, and when
// his hands are wanted for that (ms after `caught`).
const thenDoes = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	caught: number,
	// (What he may be at that is no more than having it.)
	having?: AnimName,
): Pick<Loose, "next" | "within" | "goes"> => {
	let n = k;
	while (n < tl.ball.length) {
		const x = tl.ball[n]!;
		if (x.kind !== "hold" || x.pid !== tr.pid || x.style !== "hold") {
			break;
		}
		n++;
	}
	const after = tl.ball[n];
	const next =
		after?.kind === "hold" && after.pid === tr.pid
			? "dribble"
			: after?.kind === "fly"
				? "pid" in after.to || after.to.z < 1
					? "pass"
					: "shot"
				: "hold";
	const goes = after?.t0 ?? Infinity;
	const move = tr.acts.find(
		(a) =>
			a.t0 > caught - 60 &&
			a.anim !== "catch" &&
			a.anim !== having &&
			!STANDING.has(a.anim),
	);
	const within =
		Math.min(
			next === "shot" ? goes - SHOT_WANTS : goes,
			next === "pass" ? (move ? move.t0 + 40 : Infinity) : Infinity,
			move && next !== "shot" && next !== "pass" ? move.t0 + 40 : Infinity,
		) - caught;
	return { next, within, goes: goes - caught };
};
const catchNow = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
): Catch | undefined => {
	const seg = tl.ball[k] as Extract<BallSeg, { kind: "fly" }>;
	const caught = seg.t1;
	const act = actAt(tr, caught);
	if (act && act.anim !== "catch" && !STANDING.has(act.anim)) {
		return undefined;
	}
	// (Off the floor, it is thrown when it leaves the passer - see targetAt.)
	let j = k;
	while (j > 0) {
		const x = tl.ball[j - 1]!;
		if (
			x.kind !== "fly" ||
			"pid" in x.to ||
			x.t1 < tl.ball[j]!.t0 - CHAIN_GAP
		) {
			break;
		}
		j--;
	}
	const first = tl.ball[j] as Extract<BallSeg, { kind: "fly" }>;
	// (Come loose to him - tipped, off the rim - it is from where it was.)
	const by = "pid" in first.from ? first.from.pid : undefined;
	const from = by === undefined ? undefined : tl.tracks.get(by);
	if (by === tr.pid || (by !== undefined && !from)) {
		return undefined;
	}
	// (Dropped to him out of the net, it is nobody's pass: his hands are under it
	// where it comes down.)
	if (
		"z" in first.from &&
		first.from.z < RIM_Z - 1 &&
		tl.ball[j - 1]?.kind === "path"
	) {
		return undefined;
	}
	const { next, within } = thenDoes(tl, tr, k + 1, caught);
	const face = yawAt(tl, tr, caught);
	const fx = Math.cos(face);
	const fy = Math.sin(face);
	let px: number;
	let py: number;
	if (from) {
		whereAt(from, first.t0);
		px = wX;
		py = wY;
	} else {
		({ x: px, y: py } = first.from as Pt3);
	}
	whereAt(tr, caught + 60);
	const ax = wX;
	const ay = wY;
	whereAt(tr, caught - 60);
	const vx = (ax - wX) / 0.12;
	const vy = (ay - wY) / 0.12;
	whereAt(tr, caught);
	const dx = px - wX;
	const dy = py - wY;
	const far = Math.hypot(dx, dy);
	const at = act?.catchAt;
	const luck = (i: number): number =>
		2 *
		(hash01((by ?? -9) + i, first.t0 / 97) +
			hash01(tr.pid + 2 * i, caught / 89) +
			hash01(i + 5, (caught - first.t0) / 7 + far) -
			1.5);
	return catchOf({
		thrown: first.t0,
		caught,
		comes:
			j < k
				? "low"
				: at === "high" || at === "low" || at === "side"
					? at
					: "straight",
		side: act?.mirror ? -1 : 1,
		far,
		on: vx * fx + vy * fy,
		across: vy * fx - vx * fy,
		from: far > 1 ? (dy * fx - dx * fy) / far : 0,
		next,
		within,
		luck: [luck(1), luck(2), luck(3)],
	});
};
// HOW HE TAKES A OFF_LOOSE ONE, up off the rim or off the floor (see
// moves/takes.ts), and what he does with it - the k'th of the ball's segments
// in his hands from the first: worked out once each.
const OFF_LOOSE = new Map<AnimName, "air" | "hop" | "floor">([
	["board", "air"],
	["snatch", "hop"],
	["pickup", "floor"],
]);
// (A man of theirs this near him is right on him, and this far off no part
// of it, feet; he is there under it going no faster than this, feet a second.)
const ON_HIM = [2, 6.5] as const;
const UNDER_IT = 4;
const UNDER_MOST = 900;
// (None of it goes on longer than this, held up over his head: ms.)
const TAKES_FOR = 1600;
const takes = keptOf<BallSeg, { act: Act; c: Take | undefined }>();
const takeBy = (tl: CourtTimeline, tr: Track, k: number): Take | undefined => {
	const seg = tl.ball[k];
	if (seg?.kind !== "hold" || seg.pid !== tr.pid) {
		return undefined;
	}
	const act = actAt(tr, seg.t0);
	const from = act && OFF_LOOSE.get(act.anim);
	if (!from) {
		return undefined;
	}
	const all = takes(tl);
	const kept = all.get(seg);
	if (kept?.act === act) {
		return kept.c;
	}
	const c = takeNow(tl, tr, k, act, from);
	all.set(seg, { act, c });
	return c;
};
const takeNow = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	act: Act,
	from: "air" | "hop" | "floor",
): Take => {
	const caught = tl.ball[k]!.t0;
	const ms = act.t1 - act.t0;
	const { next, within, goes } = thenDoes(tl, tr, k, caught, "hold");
	const on = tr.acts.find((a) => a.t0 > caught && a.t0 < act.t1);
	// (Where his move has the ball as he takes it: a typical man's.)
	const { sk, ball } = holdBall(
		TYPICAL,
		poseNow(
			actAnimOf(tl, tr.pid, act),
			actPhase(act.anim, clamp01((caught - act.t0) / ms), ms),
		),
		act.anim,
	);
	const face = yawAt(tl, tr, caught);
	whereAt(tr, caught);
	const x = wX;
	const y = wY;
	let near = Infinity;
	let side = 0;
	for (const o of tl.tracks.values()) {
		if (o.pid < 0 || o.team === tr.team) {
			continue;
		}
		whereAt(o, caught + 120);
		const d = Math.hypot(wX - x, wY - y);
		if (d < near) {
			near = d;
			side = ((wY - y) * Math.cos(face) - (wX - x) * Math.sin(face)) / (d || 1);
		}
	}
	let waits = 0;
	for (let ago = 80; ago <= UNDER_MOST; ago += 80) {
		whereAt(tr, caught - ago);
		const ax = wX;
		const ay = wY;
		whereAt(tr, caught - ago + 80);
		if (Math.hypot(wX - ax, wY - ay) / 0.08 > UNDER_IT) {
			break;
		}
		waits = ago;
	}
	// (Still at something else - boxing out, say - his arms are that's.)
	for (const a of tr.acts) {
		if (a !== act && a.t0 < act.t0 && a.t1 > caught - waits) {
			waits = Math.max(0, caught - a.t1);
		}
	}
	const inches = tl.gaits?.get(tr.pid)?.inches ?? 79;
	const draw = (i: number): number => hash01(tr.pid + 3 * i, caught / 101 + i);
	return takeOf({
		from,
		caught,
		landed: act.jump ? act.t0 + act.jump[1] * ms : caught,
		peak: act.jump?.[2] ?? 0,
		meet: {
			f: ball.f - (sk.armR.root.f + sk.armL.root.f) / 2,
			s: 0,
			u: ball.u - (sk.armR.root.u + sk.armL.root.u) / 2,
		},
		one: act.oneHand !== undefined,
		waits,
		crowd: clamp01((ON_HIM[1] - near) / (ON_HIM[1] - ON_HIM[0])),
		side,
		big: clamp01((inches - 76) / 7),
		dead: stoppageAt(tl, caught) !== undefined,
		next,
		within,
		goes,
		ends: (on?.t0 ?? act.t1) - caught,
		own: hash01(tr.pid, 71.9),
		draw: [draw(1), draw(2), draw(3)],
	});
};
const takingAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): { c?: Catch; now: Taking | undefined } | undefined => {
	const i = ballIndexAt(tl, t);
	// (Just come to him: his in his hands, held on straight from it.)
	for (let k = i; k >= 0; k--) {
		const s = tl.ball[k]!;
		if (s.kind === "hold" && s.pid === tr.pid) {
			if (s.t0 < t - TAKES_FOR) {
				break;
			}
			continue;
		}
		if (k === i) {
			break;
		}
		const loose = takeBy(tl, tr, k + 1);
		if (loose) {
			const now = takesAt(loose, t);
			if (now) {
				return { now };
			}
		} else if (s.kind === "fly" && s.t1 >= t - TAKING_FOR) {
			const c = catchBy(tl, tr, k);
			const h = c && handsAt(c, t);
			if (h) {
				return { c, now: armsFor(h) };
			}
		}
		break;
	}
	// (Or on its way: see targetAt - or to come down to him off the rim, him
	// under it with his hands up already.)
	let far = false;
	for (let k = i; k < tl.ball.length && k <= i + 4; k++) {
		const s = tl.ball[k]!;
		if (s.kind === "hold" && s.t0 > t && s.pid === tr.pid) {
			const c = s.t0 < t + UNDER_MOST ? takeBy(tl, tr, k) : undefined;
			const now = c && takesAt(c, t);
			return now ? { now } : undefined;
		}
		far ||= s.t0 > t + TARGET_LEAD && s.kind !== "fly";
		if (far) {
			continue;
		}
		if (s.kind === "fly" && s.t1 > t && "pid" in s.to && s.to.pid === tr.pid) {
			const c = catchBy(tl, tr, k);
			if (!c) {
				continue;
			}
			const h = handsAt(c, t);
			return { c, now: h ? armsFor(h) : undefined };
		}
	}
	return undefined;
};
// HIS ARMS LEFT UP AFTER HIS SHOT, till he has a reason to bring them down:
// worked out once a jumper, from how it goes, how he comes down and what he
// does next (see moves/follow.ts).
// (No jumper's follow-through is looked for further back than this, ms; and
// he is off running at this pace, feet a second.)
const FOLLOWS_FOR = 3600;
const RUNS_OFF = 8;
const follows = keptOf<BallSeg, { act: Act; f: Follow }>();
const followOf = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): { f: Follow; left: boolean } | undefined => {
	for (let k = ballIndexAt(tl, t); k >= 0; k--) {
		const s = tl.ball[k]!;
		if (s.t0 < t - FOLLOWS_FOR) {
			return undefined;
		}
		if (s.kind !== "fly" || !("pid" in s.from) || s.from.pid !== tr.pid) {
			continue;
		}
		if (s.dead) {
			return undefined;
		}
		const act = actAt(tr, s.t0 - 1);
		const shot = !("pid" in s.to) && s.to.z >= 6;
		// (Flicked off the end of one arm out there: straight back in with it.)
		if (
			!act ||
			FLICKED.has(act.anim) ||
			!(shot
				? PULLUP_SHOTS.has(act.anim) || TOUCH_SHOTS.has(act.anim)
				: PASSES.has(act.anim))
		) {
			return undefined;
		}
		// (Or gone up as the filmed men do, his arms down again as theirs.)
		if (
			filmDoes(tl, tr, act) ||
			filmedKeys(tl, tr, act, actAnimOf(tl, tr.pid, act))
		) {
			return undefined;
		}
		const left = act.mirror === true || act.oneHand === "L";
		const all = follows(tl);
		const kept = all.get(s);
		if (kept?.act === act) {
			return { f: kept.f, left };
		}
		const f = (shot ? followNow : thrownNow)(tl, tr, k, act);
		all.set(s, { act, f });
		return { f, left };
	}
	return undefined;
};
const FLICKED = new Set<AnimName>([
	"passBehind",
	"passNoLook",
	"passWrap",
	"passBounceWrap",
	"passDump",
]);
// (Flipped up there with the one hand, his other out for his balance.)
const TOUCH_SHOTS = new Set<AnimName>([
	"hook",
	"hookSky",
	"floater",
	"floaterKick",
]);
const followNow = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	act: Act,
): Follow => {
	const shot = tl.ball[k] as Extract<BallSeg, { kind: "fly" }>;
	const release = shot.t0;
	const ms = act.t1 - act.t0;
	const landed = act.jump ? act.t0 + act.jump[1] * ms : release + 250;
	// (His wrist through, as the picture of it has it: see jumpers.ts.)
	const at = clamp01((release - act.t0) / ms);
	const through = Math.min(0.09, 1 - at);
	const last = release + FOLLOWS_FOR;
	let runs = Infinity;
	for (let t = landed + 60; t < last; t += 80) {
		whereAt(tr, t + 80);
		const x = wX;
		const y = wY;
		whereAt(tr, t - 40);
		if (Math.hypot(x - wX, y - wY) / 0.12 > RUNS_OFF) {
			runs = t - 60;
			break;
		}
	}
	return followFor({
		release,
		landed,
		rim: shot.t1,
		runs,
		busy: busyFrom(tr, release),
		ball: backTo(tl, tr, k),
		made: droppedIn(tl, k),
		falling:
			act.anim === "fade" ||
			act.anim === "fadeOne" ||
			TOUCH_SHOTS.has(act.anim),
		own: hash01(tr.pid, 41.3),
		both: hash01(tr.pid, 57.9),
		draw: hash01(tr.pid + 0.5, release / 1000),
		arms: poseNow(actAnimOf(tl, tr.pid, act), at + through),
		through: through * ms,
	});
};
// (On to something else of his after it has gone, at `t`; and the ball on its
// way back to him, after the k'th of its segments.)
const busyFrom = (tr: Track, t: number): number => {
	const next = tr.acts.find(
		(a) => a.t0 > t && a.anim !== "follow" && !STANDING.has(a.anim),
	);
	return next ? next.t0 - 120 : Infinity;
};
const backTo = (tl: CourtTimeline, tr: Track, k: number): number => {
	const last = tl.ball[k]!.t0 + FOLLOWS_FOR;
	for (let i = k + 1; i < tl.ball.length; i++) {
		const s = tl.ball[i]!;
		if (s.t0 > last) {
			break;
		}
		if (s.kind === "hold" && s.pid === tr.pid) {
			return s.t0 - 350;
		}
		if (s.kind === "fly" && "pid" in s.to && s.to.pid === tr.pid) {
			return catchBy(tl, tr, i)?.up ?? s.t0;
		}
	}
	return Infinity;
};
// (The same for a pass of his.)
const PASS_THROUGH = 0.32;
const thrownNow = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	act: Act,
): Follow => {
	const pass = tl.ball[k] as Extract<BallSeg, { kind: "fly" }>;
	const release = pass.t0;
	const ms = act.t1 - act.t0;
	const at = clamp01((release - act.t0) / ms);
	const through = Math.min(PASS_THROUGH, Math.max(0.1, 0.8 - at));
	// (Off the floor to him, as far as both of the ways it goes.)
	const next = tl.ball[k + 1];
	const end = "pid" in pass.to || next?.kind !== "fly" ? pass : next;
	whereAt(tr, release - 60);
	const x = wX;
	const y = wY;
	whereAt(tr, release + 60);
	const pace = Math.hypot(wX - x, wY - y) / 0.12;
	const to = "pid" in end.to ? tl.tracks.get(end.to.pid) : undefined;
	const hereX = wX;
	const hereY = wY;
	if (to) {
		whereAt(to, end.t1);
	}
	return thrownFor({
		release,
		far: Math.hypot(wX - hereX, wY - hereY),
		pace,
		busy: busyFrom(tr, release),
		ball: backTo(tl, tr, k),
		own: hash01(tr.pid, 63.7),
		draw: hash01(tr.pid + 0.5, release / 1000),
		arms: poseNow(actAnimOf(tl, tr.pid, act), at + through),
		through: through * ms,
	});
};
// (Down through the ring, off the rim or not, soon after it got there.)
const droppedIn = (tl: CourtTimeline, k: number): boolean => {
	const shot = tl.ball[k] as Extract<BallSeg, { kind: "fly" }>;
	for (let i = k + 1; i <= k + 2; i++) {
		const s = tl.ball[i];
		if (s?.kind !== "path") {
			continue;
		}
		for (let j = 5; j < s.pts.length; j += 3) {
			if (s.pts[j - 3]! >= RIM_Z && s.pts[j]! < RIM_Z) {
				const to = shot.to as Pt3;
				const rim = rimPt(
					to.x > COURT_W / 2 === rimPt(0).x > COURT_W / 2 ? 0 : 1,
				);
				return Math.hypot(s.pts[j - 2]! - rim.x, s.pts[j - 1]! - rim.y) < 0.8;
			}
		}
	}
	return false;
};
// (Whose hands it is in, going to or gone from about then - nobody else's
// arms are any of this: asked of every man many times a frame, answered
// once for each move of the ball's. The last few kept.)
const TOUCHES_KEPT = 8;
type Touched = { i: number; n: number; by: number[] };
const touches = new WeakMap<readonly BallSeg[], Touched[]>();
const touchesIt = (tl: CourtTimeline, pid: number, t: number): boolean => {
	const list = tl.ball;
	const i = ballIndexAt(tl, t);
	let last = touches.get(list);
	if (!last) {
		last = [];
		touches.set(list, last);
	}
	let x = last[i % TOUCHES_KEPT];
	if (!x || x.i !== i || x.n !== list.length) {
		const by: number[] = [];
		const from = (list[i]?.t0 ?? 0) - FOLLOWS_FOR;
		let k = Math.min(list.length - 1, i + 4);
		for (; k >= 0 && (k >= i || list[k]!.t0 >= from); k--) {
			const s = list[k]!;
			if (s.kind === "fly") {
				if ("pid" in s.to) {
					by.push(s.to.pid);
				}
				if ("pid" in s.from) {
					by.push(s.from.pid);
				}
			} else if (s.kind === "hold" && list[k - 1]?.kind !== "hold") {
				// (Come up with it off the floor or off the rim.)
				by.push(s.pid);
			}
		}
		x = { i, n: list.length, by };
		last[i % TOUCHES_KEPT] = x;
	}
	return x.by.includes(pid);
};
// (What he eases out of, his hands up for the ball no further than `up` in any
// of it. A copy: it is the same one every frame of it - see asItChanged.)
// (His arms as filmed at a pass: so much `less` of what else reaches for it, or
// follows through with it.)
const byFilm = (st: PlayerState, less: number): void => {
	if (st.taking) {
		st.taking = { ...st.taking, w: st.taking.w * less };
	}
	if (st.catching) {
		st.catching *= less;
	}
	if (st.follows) {
		const { wN, wF } = st.follows;
		st.follows = { ...st.follows, wN: wN * less, wF: wF * less };
	}
	if (st.target !== undefined) {
		st.target = st.target * less || undefined;
	}
	if (st.from) {
		st.from = upNoMore(st.from, less);
	}
};
const upNoMore = (b: Blend, up: number): Blend => {
	const from = b.from && upNoMore(b.from, up);
	const target =
		b.target === undefined ? undefined : Math.min(b.target, up) || undefined;
	if (from === b.from && target === b.target) {
		return b;
	}
	const out = { ...b, target };
	if (from) {
		out.from = from;
	}
	return out;
};
// (Which way he is turned at t, and no more of him: all a staging pass wants
// of evalPlayer, at a part of what it costs.)
export const turnedTo = (tl: CourtTimeline, tr: Track, t: number): number =>
	spinYawAt(tl, tr, t) ?? yawAt(tl, tr, t);
// (Which way he would face at t - on a beat, see TURN_STEP - before his turning
// comes into it: at a tenth of what that costs.)
export const wouldFace = (tl: CourtTimeline, tr: Track, t: number): number =>
	targetOnBeat(tl, tr, t);
// (A shot wants his hands from his dip on: this long before it goes, ms.)
const SHOT_WANTS = 300;
// How much more of a breath a man run ragged takes, stood getting it back.
const EASY_BLOWS = 1.6;
const playerAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	// Without his arms drawn in off anybody (see tuckAt) - nor told the room
	// he has off the men round him (see openAtStep).
	bare = false,
): PlayerState => {
	const tr = tl.tracks.get(pid);
	if (!tr) {
		return {
			pid,
			team: 0,
			shown: false,
			x: 0,
			y: 0,
			z: 0,
			yaw: 0,
			anim: "ready",
			phase: 0,
			moving: false,
		};
	}
	const si = lastFirst(tr.shown, t);
	const shown = si >= 0 ? tr.shown[si]![1] : false;
	const here = spotAt(tr, t);
	const doing = doingAt(tl, tr, t, here);
	const from = shown ? blendInto(tl, tr, t, doing) : undefined;
	// (The bob of his stride comes in as his legs do - not all of him up
	// off the floor in a frame, setting off from where he stood - and goes
	// as they do, out of his stride into a move of his: not all of him
	// down onto the floor in a frame, up into his layup off the run.)
	const lifted = liftedOut(from);
	const now =
		from && from.w > 0 && isGait(doing.anim)
			? { ...doing, z: doing.z * (1 - from.w) + lifted }
			: lifted > 0
				? { ...doing, z: doing.z + lifted }
				: doing;
	const yaw = spinYawAt(tl, tr, t) ?? yawAt(tl, tr, t);
	const rooms = shown && !bare ? roomsFor(tl, tr, t, now, from) : undefined;
	// (Easing between a move whose arms draw in off a man and one whose arms
	// do not - out of a fight for the ball into his stance, say - drawn in as
	// much as his arms are of the one that does: not all at once, nor let go
	// in a frame, on top of arms still mostly the other move's.)
	// (Back through each move he is easing out of, too: see tucksIn.)
	const fArms = from ? (from.arms ?? from.w) : 0;
	const tuckW =
		fArms > 0
			? tucks(now.anim, now.dribbleHand, now.holding) +
				(tucksIn(from!, 1) - tucks(now.anim, now.dribbleHand, now.holding)) *
					fArms
			: tucks(now.anim, now.dribbleHand, now.holding);
	// (Nor what he does with them stood about: on his hips, on his knees.)
	const tucked = shown && !bare && tuckW > 0 ? tuckAt(tl, tr, t) : undefined;
	const ease = shown && !plain ? easedAt(tl, tr, t) : undefined;
	const armsW = tuckW * (ease ? 1 - easedArms(ease) : 1);
	const armsIn =
		tucked && armsW < 1
			? ([tucked[0] * armsW, tucked[1] * armsW] as [number, number])
			: tucked;
	const legs = flippedLegs(
		tl,
		tr,
		t,
		now.anim,
		legsAt(tl, tr, here, yaw, now.anim, t, from === undefined),
	);
	const way =
		PUSH_STEPS.has(now.anim) && here.moving ? wayOf(tr, yaw, t) : undefined;
	const pivot = shown ? pivotOf(tl, tr, yaw, now, t) : undefined;
	const lock =
		shown && !pivot ? footLock(tl, tr, t, now, legs, way) : undefined;
	const slip = from && from.w > 0 ? slipOf(here, yaw, from) : undefined;
	const pl = shown ? passLook(tl, tr.pid, t, here, yaw) : NO_PASS_LOOK;
	// (Turned side on to his man, his head back round on him - or on whoever
	// he looks at instead: see sideOnAt.)
	const side = !shown
		? 0
		: filmFor(tl)
			? sideOnAt(tl, tr, t) + yawAt(tl, tr, t) - yawTold(tl, tr, t)
			: sideOnAt(tl, tr, t);
	// (His eyes on the man he passes to, nothing else of his looking about -
	// his head free the instant it is out of his hands looked round on top
	// of it: a jerk of 30 degrees as it went.)
	const told = shown ? talkLook(tl, tr, t, here, yaw) : NOT_TOLD;
	const round = shown && !plain ? lookRound(tl, tr, t) : undefined;
	const follows = shown ? lookAt(tl, t, here, yaw, now, from, tr, side) : 0;
	const look = shown
		? (((round ? follows + (round.deg - follows) * round.w : follows) +
				scanLook(tl, tr, t, here, yaw - side, now) -
				((filmFor(tl)
					? sideLook(side)
					: Math.max(-SIDE_LOOK, Math.min(SIDE_LOOK, side))) *
					180) /
					Math.PI) *
				(1 - told.w) +
				told.deg) *
				(1 - pl.w) +
			pl.deg
		: 0;
	// (His hands on the ball, or closing on it, neither arm is out saying
	// anything: an arm up against his man as he picks up his dribble comes
	// in to the ball with the other - not still easing down as he goes up
	// with it.)
	const free =
		(now.grip !== undefined ? 1 - now.grip : now.holding ? 0 : 1) *
		clamp01((ARM_FAST - fastAt(tl, t)) / (ARM_FAST - 1));
	// (An arm a beat behind its reason never takes the hand his dribble has
	// just come over into.)
	// (On his dribble, his free arm is where a handler on film has it, that man's
	// own man as near him and on the same side - see moves/handler.ts: not up
	// between the two of them over that. As the game is staged off him, it is.)
	const handled = shown && !plain ? handlerAt(tl, tr, t) : undefined;
	const eased =
		shown && free > 0
			? easedArm(tl, tr, t, handled ? 1 - howHandled(handled, t) : 1)
			: undefined;
	const said =
		eased?.hand === now.dribbleHand
			? undefined
			: now.dribbleHand === undefined
				? eased
				: clearOf(
						tl,
						pid,
						t,
						eased?.other ? { ...eased, other: undefined } : eased,
					);
	const arm =
		said && free < 1
			? said.w * free > 0.02
				? { ...said, w: said.w * free }
				: undefined
			: said;
	// (Up in a jump - not the lift of a stride - none of it, eased out as
	// he goes up; nor with his hands on the ball, or at it - where it goes
	// was worked out off him stood plain: see ballFree.)
	const leap = actAt(tr, t);
	const up =
		(leap && upIn(tl, tr, leap, t) ? 1 - smooth01(now.z / 1.2) : 1) *
		ballFree(tr, t);
	const leans = shown && !plain && tr.pid >= 0 && up > 0;
	const tip = leans ? tipAt(tl, tr, t, yaw) : undefined;
	// (Bodies coming together only with the ball in play: not daps and hugs
	// at a stoppage, a huddle, the end.)
	const jolt = leans && !stoppageAt(tl, t) ? joltAt(tl, tr, t, yaw) : undefined;
	const over = plus(
		overOf(tip, jolt, up),
		shown && !plain ? knockedAt(tr, t, yaw) : undefined,
	);
	const chest = leans
		? chestAt(tl, tr, t, yaw, tip?.[0] ?? 0, ranOf(now.anim, from))
		: undefined;
	// (Each of the rest only if he has it, in this order: set one by one,
	// not spread in from a little object made for each.)
	offPath(tl, tr, plain ? undefined : footPlanOf(tl, tr), t);
	const out: PlayerState = {
		pid,
		team: tr.team,
		shown,
		x: here.x + FOOTING.x,
		y: here.y + FOOTING.y,
		yaw,
		moving: here.moving,
		...now,
	};
	const down = shown && !plain ? cameDown(tl, tr, t) : undefined;
	if (down) {
		const q = keyedSmooth(down.film.tail!, down.since);
		out.comesDown = {
			q: down.act.mirror === true || down.act.oneHand === "L" ? mirror(q) : q,
			w: down.w,
		};
	}
	if (leap?.rim && now.z > 0) {
		// (Drawn from film, his hand over the rim as the game has it: see
		// moves/finish.ts Over.)
		const film = filmedKeys(tl, tr, leap, actAnimOf(tl, pid, leap));
		if (film?.over) {
			const o = film.over;
			const w = overAt(
				o,
				actClock(leap, clamp01((t - leap.t0) / (leap.t1 - leap.t0))),
			);
			const way = yawAt(tl, tr, t);
			const c = Math.cos(way);
			const sn = Math.sin(way);
			const s = (leap.mirror || leap.oneHand === "L" ? -o.s : o.s) * w;
			out.x += o.f * w * c + s * sn;
			out.y += o.f * w * sn - s * c;
			out.z = Math.max(0, out.z + o.u * w);
		}
	}
	if (
		shown &&
		!plain &&
		leap?.jump &&
		now.z > 0 &&
		(LAYUPS.has(leap.anim) ||
			leap.anim === "floater" ||
			leap.anim === "floaterKick") &&
		!stoppageAt(tl, t)
	) {
		const hit = finishImpactAt(tl, tr, t, yaw, leap.t0);
		if (hit) {
			out.finishHit = hit;
		}
	}
	let lessUp: Blend | undefined;
	if (shown && !plain && touchesIt(tl, pid, t)) {
		const took = takingAt(tl, tr, t);
		if (took) {
			if (took.now) {
				out.taking = took.now;
			}
			// (His hands up for it no sooner than he has them up: on the run,
			// his arms his stride's till it gets near.)
			// (In whatever he is easing out of too: his hands were no further up
			// for it in that.)
			if (took.c && t < took.c.caught) {
				const up = took.now?.w ?? 0;
				if (out.target !== undefined) {
					out.target = Math.min(out.target, up) || undefined;
				}
				lessUp = from && upNoMore(from, up);
			}
		}
		const after = followOf(tl, tr, t);
		const f = after && followAt(after.f, t);
		if (f) {
			if (after.left) {
				f.left = true;
			}
			out.follows = f;
		}
	}
	if (over) {
		out.over = over;
	}
	if (tip) {
		out.tip = [tip[0] * up, tip[1] * up];
	}
	if (chest) {
		const k = chest[1]! * up;
		out.chest = [
			chest[0]! * k,
			(TIP_TRUNK * (tip?.[1] ?? 0) + JOLT_TRUNK * (jolt?.[1] ?? 0)) * up,
			k,
		];
	}
	if (legs !== 0) {
		out.legs = legs;
	}
	if (lock) {
		out.lock = lock;
	}
	if (slip) {
		out.slip = slip;
	}
	if (look !== 0) {
		out.look =
			look *
			(arm?.as ? 1 - faceInHand(arm) : 1) *
			(ease ? 1 - easedFace(ease) : 1);
	}
	if (ease) {
		out.ease = ease;
	}
	// (Breathing, stood about: the harder, the more worn down he is.)
	if (now.anim === "easy" && !plain) {
		out.breath = breathOf(pid, t) * (1 + EASY_BLOWS * tirednessAt(tl, tr, t));
	}
	if (round && round.nod !== 0) {
		out.bears = [0, round.nod * (ease ? 1 - easedFace(ease) : 1), 0];
	}
	const ahead = shown && !plain ? chestAhead(tl, tr, t) : 0;
	if (ahead !== 0) {
		out.ahead = ahead;
	}
	if (way !== undefined) {
		out.way = way;
	}
	if (pivot) {
		out.pivot = pivot;
	}
	if (from) {
		out.from = lessUp ?? from;
	}
	if (arm) {
		out.arm = arm;
	}
	if (rooms) {
		roomed(out, rooms);
	}
	if (armsIn) {
		out.armsIn = armsIn;
	}
	if (leans && !bare) {
		pressed(tl, out, tr, pressAt(tl, pid, t), t);
	}
	const off = shown && !plain && !bare ? apartAt(tl, tr, t) : undefined;
	return off ? leantOff(out, off) : out;
};

// KEPT OFF THE MAN IN FRONT OF HIM. Two men face to face - a man up on the
// man with the ball, both down in it - each leans in no further than leaves
// their heads apart: how much room there is in front of him, along the way
// he faces, for the two of them to put their heads in, as they would have
// them (feet: see headsRoom). And how much to his left and to his right, to
// the nearest man there (more of it the further off ahead or behind he is,
// past ROOM_SIDE, and the nearer in line with him, inside ROOM_BESIDE), if
// any is nearer than ROOM_FAR: a man up against his shoulder, he is not
// tipped over into him either. Worked out every ROOM_STEP, each the mean of it and
// those either side, and eased between: a man coming into it, or going by
// across it, and his lean goes over a quarter of a second, never in a
// frame.
// (As far out as a head bent right over goes - so it comes into it as
// gently as it goes on.)
const ROOM_FAR = 7.6;
const ROOM_SIDE = 0.9;
const ROOM_BESIDE = 0.8;
export const ROOM_STEP = 80;
// (Each man's steps kept - him as he is at them bare, and the curves through
// them: as far round as anything worked out from them reads them, and those of
// the next cut worked out in between them (see THE FRONT) - its first a second
// and a half before it, the game at up to twice its pace till then. Kept only
// thirty, a third of what a cut was worked out ahead for was gone again by the
// cut: all of it in the one frame.)
// Kept only eight, the next a frame wanted pushed out the one after it, and
// so on round - every step worked out two and three times over, and the
// steps worked out ahead between frames gone before the frame got to them.)
const STEPS_KEPT = 64;
// (And those the frames read again as they get there, a second and more after
// they were worked out: his room and his arms - a few numbers each -, who is
// leant on whom and off whom, and him at the step.)
const FRONT_KEPT = 84;
// (In front, to his left, to his right.)
type Rooms = readonly [number, number, number];
const roomOf = (along: number, side: number): number =>
	along +
	Math.max(0, side - ROOM_SIDE) * 3 +
	Math.max(0, ROOM_BESIDE - along) * 6;
// Where he would have his head at a step, were nobody in its way: as he is
// then, with no room told him - what each man's room is worked out from, and
// so nothing in it asks for one. (Him so kept, and his pose, for what is asked
// of him bare at the step: see bareAtStep.)
type Open = { st: PlayerState; pose?: Posed; head?: Pt3 };
const openSteps = new WeakMap<Track, Map<number, Open>>();
const openAtStep = (tl: CourtTimeline, tr: Track, t: number): Open => {
	const steps = perTrack(openSteps, tr);
	let o = steps.get(t);
	if (!o) {
		// (Moving by himself, that is him: nothing of the game's own of him is
		// worked out for the men round him.)
		o = {
			st: selfNow(tl, tr.pid, t) ?? playerAt(tl, tr.pid, t, true),
		};
		keepIn(steps, t, o, STEPS_KEPT);
	}
	return o;
};
const openPose = (o: Open): Posed => (o.pose ??= poseOf(o.st));
const openHead = (tl: CourtTimeline, tr: Track, t: number): Pt3 => {
	const o = openAtStep(tl, tr, t);
	if (!o.head) {
		o.head = bodyPoint(o.st, headOf(TYPICAL, openPose(o)));
	}
	return o.head;
};
// The room in front of him with a man there (feet, twice as far as half way
// to him: see headKept), their heads where each would have it: his own
// `ahead` of him, the man's `there` ahead and `aside` of his. Two heads need
// so much between them - less of it ahead the further one is to the side of
// the other: past each other's ears, two men up on each other get down in it
// as low as they like, as they do, no man with his nose on the other's. What
// they are short of it each gives as much of as he leans in: a man down in
// it at one stood up over his dribble, all of it his.
const headsRoom = (
	ahead: number,
	there: number,
	aside: number,
	along: number,
): number => {
	const clear = TYPICAL.headR * HEADS_FACING;
	const need = Math.sqrt(Math.max(0, 4 * clear * clear - aside * aside));
	const short = need - (there - ahead);
	const mine = Math.max(0.05, ahead);
	const his = Math.max(0.05, along - there);
	const most = ahead - short * (short > 0 ? mine / (mine + his) : 1);
	return 2 * (most + clear) + Math.max(0, aside - 2 * clear) * 6;
};
// (Half as much as they need, in head radii: a hand's breadth between them.)
const HEADS_FACING = 1.5;
// (Men no further off than this ahead of him, and to the side, feet: past it
// their heads can't meet.)
const HEADS_NEAR = 5;
const HEADS_ASIDE = 3;
// Where everybody on the floor stands at a step: asked by each of them, for
// the men round him (see roomNow, tuckNow, pressNow) - worked out once.
// (`up`: how far off the floor he is, by what he is doing.)
type Stood = { tr: Track; x: number; y: number; up: number };
// (Higher than this he is up off the floor: feet.)
const FLIES = 0.12;
const upAt = (tr: Track, t: number): number => {
	const act = actAt(tr, t);
	return act
		? Math.max(
				jumpZ(act, (t - act.t0) / Math.max(1, act.t1 - act.t0)),
				stillUp(tr, act, t),
			)
		: 0;
};
const stoodSteps = new WeakMap<CourtTimeline, Together<readonly Stood[]>>();
const stoodAtStep = (tl: CourtTimeline, t: number): readonly Stood[] => {
	const steps = together(stoodSteps, tl);
	let men = steps.get(t);
	if (!men) {
		const on: Stood[] = [];
		for (const tr of tl.tracks.values()) {
			const si = lastFirst(tr.shown, t);
			if (si >= 0 && tr.shown[si]![1]) {
				const p = spotAt(tr, t, false);
				on.push({ tr, x: p.x, y: p.y, up: upAt(tr, t) });
			}
		}
		men = on;
		keepIn(steps, t, men, STEPS_KEPT);
	}
	return men;
};
// (One of them up off the floor and the other not, their heads are one over
// the other, not side by side: that much more room, feet, for how much higher
// one is - a head's height of it none, all there is by the time his feet are
// at the other's chest.)
const overHeads = (higher: number): number =>
	Math.max(0, Math.abs(higher) - 2 * TYPICAL.headR) * 4;
const roomNow = (tl: CourtTimeline, tr: Track, t: number): Rooms => {
	const here = spotAt(tr, t, false);
	const yaw = spinYawAt(tl, tr, t) ?? yawAt(tl, tr, t);
	const fx = Math.cos(yaw);
	const fy = Math.sin(yaw);
	let ahead = ROOM_FAR;
	let left = ROOM_FAR;
	let right = ROOM_FAR;
	const up = upAt(tr, t);
	for (const p of stoodAtStep(tl, t)) {
		const o = p.tr;
		if (o === tr) {
			continue;
		}
		const over = overHeads(p.up - up);
		if (over >= ROOM_FAR) {
			continue;
		}
		const dx = p.x - here.x;
		const dy = p.y - here.y;
		const along = dx * fx + dy * fy;
		// (His left, as bodyPoint has it.)
		const by = dx * fy - dy * fx;
		if (along > 0 && along < HEADS_NEAR && Math.abs(by) < HEADS_ASIDE) {
			const mine = openHead(tl, tr, t);
			const his = openHead(tl, o, t);
			const hx = his.x - mine.x;
			const hy = his.y - mine.y;
			const out = (mine.x - here.x) * fx + (mine.y - here.y) * fy;
			ahead = Math.min(
				ahead,
				headsRoom(
					out,
					out + hx * fx + hy * fy,
					Math.abs(hx * fy - hy * fx),
					along,
				) +
					Math.max(0, ROOM_BESIDE - along) * 6 +
					over,
			);
		}
		if (by > 0 && by < left) {
			left = Math.min(left, roomOf(by, Math.abs(along)) + over);
		}
		if (by < 0 && -by < right) {
			right = Math.min(right, roomOf(-by, Math.abs(along)) + over);
		}
	}
	return [ahead, left, right];
};
const roomSteps = new WeakMap<Track, Map<number, Rooms>>();
const roomStep = (
	tl: CourtTimeline,
	tr: Track,
	steps: Map<number, Rooms>,
	g: number,
): Rooms => {
	let r = steps.get(g);
	if (r === undefined) {
		r = roomNow(tl, tr, g);
		keepIn(steps, g, r, FRONT_KEPT);
	}
	return r;
};
// (Each step's means - the four the curve through it is eased along, for
// each of in front, left and right - worked out once a step, not every
// frame: see stepMeans.)
const roomCurves = new WeakMap<Track, Map<number, Float64Array>>();
const roomAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): readonly [number?, number?, number?] | undefined => {
	const g = Math.floor(t / ROOM_STEP) * ROOM_STEP;
	let curves = roomCurves.get(tr);
	if (!curves) {
		curves = new Map();
		roomCurves.set(tr, curves);
	}
	let m = curves.get(g);
	if (!m) {
		let steps = roomSteps.get(tr);
		if (!steps) {
			steps = new Map();
			roomSteps.set(tr, steps);
		}
		m = stepMeans(3, g, (h) => roomStep(tl, tr, steps, h));
		keepIn(curves, g, m, STEPS_KEPT);
	}
	const u = (t - g) / ROOM_STEP;
	const ahead = roomWay(m, 0, u);
	const left = roomWay(m, 1, u);
	const right = roomWay(m, 2, u);
	return ahead === undefined && left === undefined && right === undefined
		? undefined
		: [ahead, left, right];
};
// (That much more room, each way.)
const opened = (
	rooms: ReturnType<typeof roomAt>,
	by: number,
): ReturnType<typeof roomAt> => {
	if (!rooms || by <= 0) {
		return rooms;
	}
	const wider = (room: number | undefined) =>
		room !== undefined && room + by < ROOM_FAR ? room + by : undefined;
	const all = [wider(rooms[0]), wider(rooms[1]), wider(rooms[2])] as const;
	return all.every((room) => room === undefined) ? undefined : all;
};
const roomWay = (m: Float64Array, i: number, u: number): number | undefined => {
	const room = Math.max(
		0,
		curveThrough(m[i * 4]!, m[i * 4 + 1]!, m[i * 4 + 2]!, m[i * 4 + 3]!, u),
	);
	return room < ROOM_FAR ? room : undefined;
};
// A step's means: for each of `n` things worked out every ROOM_STEP (`at`),
// the mean of it and those either side at the step before `g`, at `g`, and
// the two after - each thing's four in a row.
export const stepMeans = (
	n: number,
	g: number,
	at: (h: number) => ArrayLike<number>,
): Float64Array => {
	const m = new Float64Array(n * 4);
	// (Each step asked for once.)
	const steps = [-2, -1, 0, 1, 2, 3].map((k) => at(g + k * ROOM_STEP));
	for (let k = 0; k < 4; k++) {
		const a = steps[k]!;
		const b = steps[k + 1]!;
		const c = steps[k + 2]!;
		for (let i = 0; i < n; i++) {
			m[i * 4 + k] = (a[i]! + b[i]! + c[i]!) / 3;
		}
	}
	return m;
};

// Between samples b and c (one step apart), with a before and d after: on a
// smooth curve through them all (Catmull-Rom), not straight from one to the
// next - whose corners, every step, read as a twitch: a body leaning off a
// man, an arm drawn in, moving at one speed and then all at once another.
export const curveThrough = (
	a: number,
	b: number,
	c: number,
	d: number,
	u: number,
): number =>
	0.5 *
	(2 * b +
		(c - a) * u +
		(2 * a - 5 * b + 4 * c - d) * u * u +
		(3 * b - a - 3 * c + d) * u * u * u);

// (Not two men meant to be up against each other: dapping up after the
// game, hugging - see dapHug, and embrace - or one pulling the other up off
// the floor by the hands.)
export const EMBRACES = new Set<AnimName>([
	"dap",
	"dapPat",
	"dapHug",
	"embrace",
	"embraceUp",
	"embraceMan",
	"embraceManUp",
	"embraceGrin",
	"embraceManGrin",
	"shake",
	"shakeHeld",
	"shakeOff",
	"handOver",
	"helpUp",
	"pulledUp",
]);
// HIS HEAD KEPT OFF THEIRS. His head no further out in front of him than
// half that room, less what two heads need (see headsRoom) - nor out to his
// left or right past half the room that side, less a head apart (in head
// radii): all of him as posed, his trunk's
// lean, tipped over his feet getting going or pulling up (Pose.pitch), and
// tipped or bent over to one side (roll, tilt). As much of that given up
// as it takes - his lean no more than LEAN_GIVE degrees of it (a man bent
// right over, his head down by the other's chest, stays bent) - and with
// none of it left, still too near, leant back off him or away to the side
// as far as LEAN_BACK: two men chest to chest stand up tall, not nose to
// nose. Measured on the man he is as posed (two looks at him to get it
// right, past the one to see if it needs it - only when it does).
const HEADS_APART = 1.6;
const LEAN_GIVE = 22;
const LEAN_BACK = 6;
type Kept = { lean: number; pitch: number; roll: number; tilt: number };
// ... AND A MAN GOING AS MEN ON FILM DO: his head no further that way than the room
// there is, bent back over from his hips as far as takes it there - what he leans
// that way given up, and LEAN_BACK past that. A man either side of him, halfway
// between the two. Where it goes is one place that moves as they do: not so much
// given up on this side of a line and none of it, or over the other way, a hair
// past it - his head thrown a foot over in a frame.
const headClear = (
	p: Posed,
	room: number | undefined,
	side: readonly [number, number] | undefined,
): Posed => {
	const { torso, neck, headR } = TYPICAL;
	const spine = torso + neck + headR;
	const h = headOf(TYPICAL, p);
	const deg = (by: number) =>
		(Math.asin(Math.max(-1, Math.min(1, by / spine))) * 180) / Math.PI;
	let lean = 0;
	let tilt = 0;
	if (room !== undefined) {
		const over = h.f - (room / 2 - headR * HEADS_FACING);
		if (over > 0) {
			// (Bent right over he stays bent: none of it then but what he may give.)
			const back = LEAN_BACK * clamp01((LEAN_GIVE - p.lean) / LEAN_BACK);
			lean = Math.min(
				deg(over),
				Math.min(LEAN_GIVE, Math.max(0, p.lean)) + Math.max(0, p.pitch) + back,
			);
		}
	}
	if (side) {
		const left = side[0] / 2 - headR * HEADS_APART;
		const right = headR * HEADS_APART - side[1] / 2;
		const to =
			left < right ? (left + right) / 2 : Math.max(right, Math.min(left, h.s));
		const by = to - h.s;
		if (by !== 0) {
			const has = p.roll + p.tilt;
			tilt =
				by > 0
					? Math.min(deg(by), Math.max(0, -has) + LEAN_BACK)
					: Math.max(deg(by), -Math.max(0, has) - LEAN_BACK);
		}
	}
	return lean === 0 && tilt === 0
		? p
		: { ...p, lean: p.lean - lean, tilt: p.tilt + tilt };
};
const headKept = (
	p: Posed,
	room: number | undefined,
	side: readonly [number, number] | undefined,
	// (Going as men on film do, so far: see headClear.)
	film = 0,
): Posed => {
	if (room === undefined && side === undefined) {
		return p;
	}
	if (film > 0) {
		const on = headClear(p, room, side);
		if (film >= 1) {
			return on;
		}
		const was = headKept(p, room, side);
		return on === p && was === p
			? p
			: {
					...p,
					lean: was.lean + (on.lean - was.lean) * film,
					pitch: was.pitch + (on.pitch - was.pitch) * film,
					roll: was.roll + (on.roll - was.roll) * film,
					tilt: was.tilt + (on.tilt - was.tilt) * film,
				};
	}
	const clear = TYPICAL.headR * HEADS_APART;
	const most = [
		room === undefined ? Infinity : room / 2 - TYPICAL.headR * HEADS_FACING,
		side ? side[0] / 2 - clear : Infinity,
		side ? side[1] / 2 - clear : Infinity,
	] as const;
	// (His head in his own frame: how far past each it is - forward, to his
	// left, to his right.)
	const past = (q: Posed): [number, number, number] => {
		const h = headOf(TYPICAL, q);
		return [h.f - most[0], h.s - most[1], -h.s - most[2]];
	};
	const now = past(p);
	const ahead = now[0] > 0;
	// (Out to his left or his right past it - the further, if both.)
	const by = now[1] > 0 || now[2] > 0 ? (now[1] >= now[2] ? 1 : 2) : 0;
	if (!ahead && by === 0) {
		return p;
	}
	// All of what takes his head that way given up: his lean and tip
	// forward for the room in front of him, his tip and bend to one side for
	// the room that side - each on its own.
	const sideOf = (a: number) =>
		by === 1 ? Math.min(a, 0) : by === 2 ? Math.max(a, 0) : a;
	const free: Kept = {
		lean: ahead && p.lean > 0 ? Math.max(0, p.lean - LEAN_GIVE) : p.lean,
		pitch: ahead ? Math.min(p.pitch, 0) : p.pitch,
		roll: sideOf(p.roll),
		tilt: sideOf(p.tilt),
	};
	const mix = (fore: number, aside: number, back = 0, away = 0): Posed => ({
		...p,
		lean: free.lean + (p.lean - free.lean) * fore - back,
		pitch: free.pitch + (p.pitch - free.pitch) * fore,
		roll: free.roll + (p.roll - free.roll) * aside,
		tilt: free.tilt + (p.tilt - free.tilt) * aside + away,
	});
	// (How much of it he keeps - his head on a straight line from where it
	// is with none of it to where it is with k of it.)
	const keep = (at: number, none: number, k: number): number =>
		at > 0 && at - none > 1e-6 ? clamp01((k * -none) / (at - none)) : k;
	const noneF = ahead ? past(mix(0, 1))[0] : 0;
	const noneS = by > 0 ? past(mix(1, 0))[by]! : 0;
	let fore = ahead ? keep(now[0], noneF, 1) : 1;
	let aside = by > 0 ? keep(now[by]!, noneS, 1) : 1;
	// (And once more from where that puts it: his body isn't quite straight
	// in it.)
	if ((fore > 0 && fore < 1) || (aside > 0 && aside < 1)) {
		const then = past(mix(fore, aside));
		if (fore > 0 && fore < 1) {
			fore = keep(then[0], noneF, fore);
		}
		if (aside > 0 && aside < 1) {
			aside = keep(then[by]!, noneS, aside);
		}
	}
	// None of it left, and still in him: back off him, or away to the side.
	// (His trunk leant or bent over from his hips, his head on top of it.)
	const rad = Math.PI / 180;
	const spine = TYPICAL.torso + TYPICAL.neck + TYPICAL.headR;
	const off = (over: number) =>
		over > 0
			? Math.min(LEAN_BACK, Math.asin(Math.min(1, over / spine)) / rad)
			: 0;
	return mix(
		fore,
		aside,
		ahead && fore === 0 && free.lean <= 0 ? off(noneF) : 0,
		by > 0 && aside === 0 ? (by === 1 ? -off(noneS) : off(noneS)) : 0,
	);
};
// Only his arms carried as he goes or stands - not a hand put on a man on
// purpose, nor one up at the ball.
const TUCKS = new Set<AnimName>([
	"run",
	"jog",
	"sprint",
	"walk",
	"shuffle",
	"slide",
	"back",
	"backWalk",
	"drift",
	"stance",
	"stanceHands",
	"guard",
	"ready",
	"help",
	"easy",
	"crouch",
]);
// HIS HANDS KEPT OUT OF ANOTHER MAN. An arm of his that would be in a man
// next to him - out wide in his stance, swung as he runs by - is drawn in
// toward his own chest (TUCK), as far as keeps the hand off him: no nearer
// the line of the man's back, from his hips to his chest, than ARM_CLEAR
// (feet), nor his head than his head's size. Worked out every ROOM_STEP,
// each the mean of it and those either side, and eased between, as his room
// is (see roomAt): never in a frame.
const TUCK = { sh: 22, el: 105, ab: 14 };
const ARM_CLEAR = 0.55;
// And off another man's head, past its size (feet): a hand up in his face
// is up in front of it, not on it - his fingers short of it too.
const FACE_CLEAR = 0.7;
// (His head as it is drawn: a cartoon's, bigger than headR - and his nose
// out in front of it.)
const FACE_HEAD = 1.35;
// AS IT LOOKS. From the main camera - high over the near sideline, the
// floor under it foreshortened, the men drawn upright on it - a hand a
// little further off than another man's head is drawn up over his face,
// and looks to be in it. How far apart the two look (feet), then: across,
// and up the picture, a foot further off the same as SEEN_TILT feet
// higher. (Only a step or two apart in depth - further, plainly not near
// him.) His face as it is drawn, this many times headR.
const SEEN_TILT = 0.55;
const SEEN_DEPTH = 2.5;
const SEEN_HEAD = 1.55;
const seenOff = (h: Pt3, head: Pt3): number =>
	Math.abs(h.y - head.y) > SEEN_DEPTH
		? Infinity
		: Math.hypot(h.x - head.x, h.z - head.z - SEEN_TILT * (h.y - head.y));
// A man as he is at a step, without his arms drawn in (see tuckNow) -
// worked out once for both of the things that ask: his own hands' room off
// the men near him, and where his body is for each of them working out
// theirs. (His pose and skeleton only once something asks for them.)
type Bare = {
	st: PlayerState;
	// (Him with no room told him, and his pose so: see openAtStep.)
	open: Open;
	pose?: Pose;
	sk?: Skeleton;
	body?: { hip: Pt3; chest: Pt3; head: Pt3 };
	// (His body, for a man up against him - see pressTorso.)
	torso?: Torso;
};
const bareSteps = new WeakMap<Track, Map<number, Bare>>();
const bareAtStep = (tl: CourtTimeline, tr: Track, t: number): Bare => {
	let steps = bareSteps.get(tr);
	if (!steps) {
		steps = new Map();
		bareSteps.set(tr, steps);
	}
	let b = steps.get(t);
	if (!b) {
		const open = openAtStep(tl, tr, t);
		b = { st: open.st, open };
		const rooms =
			open.st.shown && !open.st.moved
				? roomsFor(tl, tr, t, open.st, open.st.from)
				: undefined;
		if (rooms) {
			b.st = { ...open.st };
			roomed(b.st, rooms);
		}
		keepIn(steps, t, b, STEPS_KEPT);
	}
	return b;
};
const bareSkeleton = (b: Bare): Skeleton => {
	// (Posed the once: his head kept in the room he has is all there is to it
	// past how he would be with none told him - see ownPoseOf.)
	b.pose ??=
		b.st.moved || b.st.feet
			? poseOf(b.st)
			: headKept(openPose(b.open), b.st.room, b.st.roomSide);
	b.sk ??= skeleton(TYPICAL, b.pose);
	return b.sk;
};
// Where a man's body is (his hips, chest and head), every ROOM_STEP, without
// his arms drawn in (they make no odds to it).
const bodyAtStep = (tl: CourtTimeline, tr: Track, t: number) => {
	const b = bareAtStep(tl, tr, t);
	if (!b.body) {
		const sk = bareSkeleton(b);
		b.body = {
			hip: bodyPoint(b.st, sk.pelvis),
			chest: bodyPoint(b.st, sk.chest),
			head: bodyPoint(b.st, sk.head),
		};
	}
	return b.body;
};
// THE MEN BY THE MAN WITH THE BALL (see keepBall.ts): each man, theirs or
// his own side's, this near him (KEEP_NEAR), his hips, chest and head, and across them, as he is
// drawn at that moment (a typical man's build - see TYPICAL). (Nothing that
// works out a man at a moment asks for another man at it - only the ball
// does - so this asks nothing back of him.)
// (Those shown, near enough across the floor - where they stand - to be
// looked at.)
const menAround = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	me: { x: number; y: number },
): Track[] => {
	const out: Track[] = [];
	for (const o of tl.tracks.values()) {
		if (o === tr || o.pid < 0) {
			continue;
		}
		const si = lastFirst(o.shown, t);
		if (si < 0 || !o.shown[si]![1]) {
			continue;
		}
		const p = spotAt(o, t, false);
		if (Math.hypot(p.x - me.x, p.y - me.y) <= KEEP_NEAR + 1) {
			out.push(o);
		}
	}
	return out;
};
const anyNear = (tl: CourtTimeline, tr: Track, t: number): boolean =>
	menAround(tl, tr, t, spotAt(tr, t, false)).length > 0;
const guardsAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	me: { x: number; y: number },
): Guard[] | undefined => {
	let out: Guard[] | undefined;
	for (const o of menAround(tl, tr, t, me)) {
		const q = evalStep(tl, o.pid, t);
		if (
			!q.shown ||
			(o.team === tr.team && EMBRACES.has(q.anim)) ||
			Math.hypot(q.x - me.x, q.y - me.y) > KEEP_NEAR
		) {
			continue;
		}
		const sk = skeleton(TYPICAL, poseOf(q));
		const across = (l: Limb, r: Limb): [number, number] => {
			const L = bodyPoint(q, l.root);
			const R = bodyPoint(q, r.root);
			const n = Math.hypot(L.x - R.x, L.y - R.y);
			return n < 1e-6
				? [Math.sin(q.yaw), -Math.cos(q.yaw)]
				: [(L.x - R.x) / n, (L.y - R.y) / n];
		};
		(out ??= []).push({
			a: bodyPoint(q, sk.pelvis),
			b: bodyPoint(q, sk.chest),
			h: bodyPoint(q, sk.head),
			sa: across(sk.legL, sk.legR),
			sb: across(sk.armL, sk.armR),
		});
	}
	return out;
};
const toSegment = (p: Pt3, a: Pt3, b: Pt3): number => {
	const ab = { x: b.x - a.x, y: b.y - a.y, z: b.z - a.z };
	const L = ab.x * ab.x + ab.y * ab.y + ab.z * ab.z || 1;
	const u = clamp01(
		((p.x - a.x) * ab.x + (p.y - a.y) * ab.y + (p.z - a.z) * ab.z) / L,
	);
	return Math.hypot(
		p.x - a.x - ab.x * u,
		p.y - a.y - ab.y * u,
		p.z - a.z - ab.z * u,
	);
};
const tuckedArms = (p: Pose, w: readonly [number, number]): Pose => {
	if (w[0] <= 0 && w[1] <= 0) {
		return p;
	}
	const mix = (a: number, b: number, k: number) => a + (b - a) * k;
	return {
		...p,
		shN: mix(p.shN, TUCK.sh, w[0]),
		elN: mix(p.elN, TUCK.el, w[0]),
		abN: mix(p.abN, TUCK.ab, w[0]),
		shF: mix(p.shF, TUCK.sh, w[1]),
		elF: mix(p.elF, TUCK.el, w[1]),
		abF: mix(p.abF, TUCK.ab, w[1]),
	};
};
const NO_TUCK: readonly [number, number] = [0, 0];
// Up off the floor more than his stride lifts him (feet): in the air, his
// arms his own.
const TUCK_AIR = 0.3;
// (The men near enough across the floor to be in the way of his hands -
// a man leaning in at him from a step and a half off as well.)
const TUCK_NEAR = 5;
const SAYING = 0.2;
const tuckNow = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): readonly [number, number] => {
	// The men near him first - where he is drawn is where he stands (see
	// playerAt) - and nobody near, nothing to tuck from: none of his pose
	// worked out to find that out. (Most of what a frame costs, worked out
	// for every man every step whether or not anybody was near him.)
	const me = spotAt(tr, t, false);
	const by: Track[] = [];
	for (const p of stoodAtStep(tl, t)) {
		const o = p.tr;
		if (o === tr) {
			continue;
		}
		if (Math.hypot(p.x - me.x, p.y - me.y) < TUCK_NEAR) {
			by.push(o);
		}
	}
	if (by.length === 0) {
		return NO_TUCK;
	}
	const bare = bareAtStep(tl, tr, t);
	const st = bare.st;
	// (Dribbling, only his other hand - the arm he keeps his man off with.)
	const dribbling = st.dribbleHand !== undefined;
	if (
		!st.shown ||
		st.holding ||
		st.grip !== undefined ||
		st.z > TUCK_AIR ||
		(!TUCKS.has(st.anim) && !dribbling)
	) {
		return NO_TUCK;
	}
	const near = by.map((o) => bodyAtStep(tl, o, t));
	const sk0 = bareSkeleton(bare);
	const sk1 = skeleton(TYPICAL, tuckedArms(bare.pose!, [1, 1]));
	// (How far the hand is into the nearest man's body: its room off the
	// line of his back past ARM_CLEAR, or off his head past its size - the
	// less of the two.)
	const headClear = TYPICAL.headR * FACE_HEAD + FACE_CLEAR;
	const seenClear = TYPICAL.headR * SEEN_HEAD + FACE_CLEAR;
	const clear = (arm: Limb): number => {
		const tip = arm.tip ?? arm.end;
		const h = bodyPoint(st, {
			f: (arm.end.f + tip.f) / 2,
			s: (arm.end.s + tip.s) / 2,
			u: (arm.end.u + tip.u) / 2,
		});
		return Math.min(
			...near.map((q) =>
				Math.min(
					toSegment(h, q.hip, q.chest) - ARM_CLEAR,
					Math.hypot(h.x - q.head.x, h.y - q.head.y, h.z - q.head.z) -
						headClear,
					seenOff(h, q.head) - seenClear,
				),
			),
		);
	};
	const way = (a0: Limb, a1: Limb) => {
		const d0 = clear(a0);
		if (d0 >= 0) {
			return 0;
		}
		const d1 = clear(a1);
		return d1 > d0 + 0.02 ? clamp01(-d0 / (d1 - d0)) : 1;
	};
	// (Nor an arm saying something - pointing, calling for it, waving him
	// through: he says it, and away from the man.)
	const said = st.arm?.say && st.arm.w > SAYING ? st.arm : undefined;
	const saying = (hand: Hand) => !!said && (said.both || said.hand === hand);
	return [
		st.dribbleHand === "R" || saying("R") || said?.other
			? 0
			: way(sk0.armR, sk1.armR),
		st.dribbleHand === "L" || saying("L") || said?.other
			? 0
			: way(sk0.armL, sk1.armL),
	];
};
const tuckSteps = new WeakMap<Track, Map<number, readonly [number, number]>>();
const tuckStep = (
	tl: CourtTimeline,
	tr: Track,
	steps: Map<number, readonly [number, number]>,
	g: number,
): readonly [number, number] => {
	let r = steps.get(g);
	if (r === undefined) {
		r = tuckNow(tl, tr, g);
		keepIn(steps, g, r, FRONT_KEPT);
	}
	return r;
};
// (Each step's means, as roomAt's: worked out once a step.)
const tuckCurves = new WeakMap<Track, Map<number, Float64Array>>();
const tuckAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): [number, number] | undefined => {
	const g = Math.floor(t / ROOM_STEP) * ROOM_STEP;
	let curves = tuckCurves.get(tr);
	if (!curves) {
		curves = new Map();
		tuckCurves.set(tr, curves);
	}
	let m = curves.get(g);
	if (!m) {
		let steps = tuckSteps.get(tr);
		if (!steps) {
			steps = new Map();
			tuckSteps.set(tr, steps);
		}
		m = stepMeans(2, g, (h) => tuckStep(tl, tr, steps, h));
		keepIn(curves, g, m, STEPS_KEPT);
	}
	// (Nobody near him over all of it: none.)
	if (
		m[0] === 0 &&
		m[1] === 0 &&
		m[2] === 0 &&
		m[3] === 0 &&
		m[4] === 0 &&
		m[5] === 0 &&
		m[6] === 0 &&
		m[7] === 0
	) {
		return undefined;
	}
	const u = (t - g) / ROOM_STEP;
	const w0 = clamp01(curveThrough(m[0]!, m[1]!, m[2]!, m[3]!, u));
	const w1 = clamp01(curveThrough(m[4]!, m[5]!, m[6]!, m[7]!, u));
	return w0 > 0.01 || w1 > 0.01 ? [w0, w1] : undefined;
};

const perTrack = <V>(
	all: WeakMap<Track, Map<number, V>>,
	tr: Track,
): Map<number, V> => {
	let m = all.get(tr);
	if (!m) {
		m = new Map();
		all.set(tr, m);
	}
	return m;
};
export const stepOf = (t: number): number =>
	Math.floor(t / ROOM_STEP) * ROOM_STEP;

// THE FRONT. Everybody at a step is worked out from the others at the steps
// round it, and they from those round theirs: a man's room from where the rest
// have their heads three steps on, how he leans off a man from the two of
// them a step on, the ball kept off the men on whoever has it from all of that
// three on again. So what a frame reads of the one step it is in goes a second
// and more on, and further for a man the ball is on its way to: where he
// catches it is worked out as it is thrown.
//
// Each step worked out as it was first asked for, that came all at once. Of
// the men without the ball a frame reads eight steps on, of the man with it
// fourteen: the frame a man caught it had six steps of everybody to work out,
// the frame a long pass was thrown a dozen - 20 to 30 ms on a computer, a tenth
// of a second and more on a phone, the picture stopped at every other catch
// (Alex's iPhone, 12-24). And a frame come late for it was on into the next
// step, with that to do as well.
//
// So everybody is worked out along one front, as far on as anything reads,
// whoever has the ball: a step's worth a step, in the time between frames
// (see courtFrames.ts stepSoon) - and before a pass a little further every
// step, there by the time it is thrown (see frontsFor). It is the same work, all of
// it wanted in the end; only never more than a step of it at once. `h`: the
// step everybody is worked out at, as the rest see them. What that is worked
// out from goes on four steps past it, what is worked out from it stops short.
const FRONT_ON = 15;
// (The first step of it anything at a moment cut to reads.)
const FRONT_BACK = 7;
// (Where a man has the ball, where he is about to: this far on from it.)
const FRONT_CATCH = 8;
const fronts = new WeakMap<CourtTimeline, Map<number, true>>();
const FRONTS_KEPT = 96;
// (So many men in a piece: about as long as any of the rest take.)
const FRONT_MEN = 3;
export const frontAhead = (tl: CourtTimeline, h: number): (() => void)[] => {
	const men = (at: number) =>
		standingAt(tl, at).map(({ pid }) => tl.tracks.get(pid)!);
	const out: (() => void)[] = [];
	const some = (at: number, f: (tr: Track) => void) => {
		const on = men(at);
		for (let i = 0; i < on.length; i += FRONT_MEN) {
			out.push(() => {
				for (const tr of on.slice(i, i + FRONT_MEN)) {
					f(tr);
				}
			});
		}
	};
	some(h + 4 * ROOM_STEP, (tr) => {
		openAtStep(tl, tr, h + 4 * ROOM_STEP);
	});
	out.push(() => {
		for (const tr of men(h + ROOM_STEP)) {
			bareAtStep(tl, tr, h + ROOM_STEP);
		}
		pressStep(tl, h + ROOM_STEP);
	});
	some(h, (tr) => {
		nearStep(tl, tr, h);
	});
	out.push(
		() => {
			apartStep(tl, h - ROOM_STEP);
		},
		// (And the ball off the men on whoever has it then.)
		() => {
			const at = h - 4 * ROOM_STEP;
			const seg = tl.ball[ballIndexAt(tl, at)];
			const tr = seg?.kind === "hold" ? tl.tracks.get(seg.pid) : undefined;
			if (tr) {
				keepStep(tl, tr, at);
			}
			let done = fronts.get(tl);
			if (!done) {
				done = new Map();
				fronts.set(tl, done);
			}
			keepIn(done, h, true, FRONTS_KEPT);
		},
	);
	return out.map((piece) => () => {
		inOnePicture(piece);
	});
};
// NOTHING OF ANYBODY WORKED OUT YET (cut to, say), the first step of the front
// is as much for each man as thirty of the rest: what he is doing and how he
// came to it, the strides and the steps he is on, all of him from those. So
// that first, a man and one of the three at a time - with three men's to a
// piece, as on, it was a stop of its own.
export const frontBegun = (tl: CourtTimeline, h: number): (() => void)[] => {
	const at = h + 4 * ROOM_STEP;
	return standingAt(tl, at)
		.map(({ pid }) => tl.tracks.get(pid)!)
		.flatMap((tr) => [
			() => {
				doingAt(tl, tr, at);
			},
			() => {
				feetAt(tl, tr, at);
			},
			() => {
				openAtStep(tl, tr, at);
			},
		])
		.map((piece) => () => {
			inOnePicture(piece);
		});
};
// The steps of it the moments from one to another read, nothing of it worked
// out yet (cut to, say).
export const frontsOver = (from: number, to: number): number[] => {
	const out: number[] = [];
	const last = stepOf(to) + FRONT_ON * ROOM_STEP;
	for (let h = stepOf(from) - FRONT_BACK * ROOM_STEP; h <= last;) {
		out.push(h);
		h += ROOM_STEP;
	}
	return out;
};
// The steps of it to work out over the step `t` is in, for the frames of the
// next to find there - those not worked out yet: up to FRONT_ON past the next
// one, and its share of those a pass on its way wants.
// (A pass is looked out for this long before it is wanted.)
const FRONT_PASS = 1500;
const PASS_ASKED = 450;
export const frontsFor = (tl: CourtTimeline, t: number): number[] => {
	const g = stepOf(t) + ROOM_STEP;
	const done = fronts.get(tl);
	const out: number[] = [];
	const upTo = (from: number, to: number, most: number) => {
		for (let h = from; h <= to && most > 0; h += ROOM_STEP) {
			if (!done?.has(h)) {
				out.push(h);
				most -= 1;
			}
		}
	};
	const base = g + FRONT_ON * ROOM_STEP;
	upTo(g + FRONT_CATCH * ROOM_STEP, base, Infinity);
	let share = 0;
	let far = base;
	for (let i = ballIndexAt(tl, t) + 1; i < tl.ball.length; i++) {
		const seg = tl.ball[i]!;
		const by = tl.ball[i - 1]!;
		// (Asked about first as it leaves his hands - or a while before, a
		// pass: see ballTrue.ts ballNext.)
		const at = by.kind === "fly" ? by.t0 - PASS_ASKED : by.t0;
		if (at - t > FRONT_PASS) {
			break;
		}
		if (seg.kind !== "hold" || by.kind === "hold") {
			continue;
		}
		const to = stepOf(seg.t0) + FRONT_CATCH * ROOM_STEP;
		if (to > base) {
			let n = 0;
			for (let h = base + ROOM_STEP; h <= to; h += ROOM_STEP) {
				n += done?.has(h) ? 0 : 1;
			}
			share = Math.max(share, n / Math.max(1, (at - g) / ROOM_STEP));
			far = Math.max(far, to);
		}
	}
	upTo(base + ROOM_STEP, far, Math.ceil(share));
	return out;
};
// WHAT THE FRAMES OF THE NEXT STEP READ of these men, from the front: whom each
// has a hand on, then the curves through his own steps - his arms, his room
// off the men round him, the ball kept off them.
export const nextStepAhead = (
	tl: CourtTimeline,
	pids: readonly number[],
	t: number,
): (() => void)[] => {
	const g = stepOf(t) + ROOM_STEP;
	return [
		() => {
			inOnePicture(() => {
				feelStep(tl, g + (2 + FEEL_SPAN) * ROOM_STEP);
			});
		},
		() => {
			inOnePicture(() => {
				for (const pid of pids) {
					const tr = tl.tracks.get(pid);
					if (tr && selfShare(tl, pid, g) < 1) {
						tuckAt(tl, tr, g);
						roomAt(tl, tr, g);
						keepAt(tl, pid, g);
					}
				}
			});
		},
	];
};

// WATCHING THE BALL. Off it - running, down in his stance, stood waiting
// for it - a man turns his head to keep the ball in sight: as far round as
// a neck goes (LOOK_MOST), and a moment behind it (LOOK_LAG), as people
// are; less and less the further round behind him it is, not at all
// straight behind. Not the man with it, not in a move with its own eyes on
// something (a shot, a pass, a catch), not in the huddle - and not while
// the picture runs through fast, his head whipped round with every pass.
const LOOK_MOST = 70;
// (His head turned round far, his shoulders come round some with it -
// LOOK_TWIST of every degree past LOOK_TWIST_FROM - and his neck turned the
// rest: see lookTwist, neckLook.)
const LOOK_TWIST_FROM = 35;
const LOOK_TWIST = 0.45;
const LOOK_LAG = 120;
const LOOK_BACK = 115;
// (The huddle's start and end, eased over so long - and where the ball is
// taken over the last LOOK_SPAN, every LOOK_EVERY: a head turned through
// a moment, not snapped round in a frame as the ball is gone on.)
const LOOK_EASE = 500;
const LOOK_SPAN = 200;
const LOOK_NEAR = 1.5;
const LOOK_NEAR_EASE = 4;
const LOOK_EVERY = 40;
const FREE_HEAD = new Set<AnimName>([
	"run",
	"sprint",
	"jog",
	"walk",
	"drift",
	"ready",
	"help",
	"stance",
	"guard",
	"easy",
	"laneSet",
	"laneSetUp",
	"laneSetHips",
	"tip",
	"tipSet",
	"boxOut",
	"boxOutHigh",
	"boxOutWide",
	"back",
	"backWalk",
	"slide",
	"shuffle",
	"sideStep",
	"closeout",
	"spotUp",
	"spotUpLow",
	"callBall",
	"clapCall",
	"stanceHands",
	"stancePoint",
	"stanceDeny",
	"stanceWide",
	"floorSlap",
	"hips",
	"stretch",
	"shakeOut",
	"shortsTug",
	"soleWipe",
	"crouch",
]);
const LED_HEAD = new Set<AnimName>([...FREE_HEAD, "dribble", "dribbleWalk"]);
const LED_SIDE = 0.35;
const lookAt = (
	tl: CourtTimeline,
	t: number,
	here: Pt,
	yaw: number,
	now: Doing,
	from: Blend | undefined,
	tr: Track,
	side: number,
): number => {
	// (Easing out of one move, itself easing out of another: as free as
	// each of them, as much as each still shows.)
	const free = (anim: AnimName, held: boolean | undefined, hand?: Hand) =>
		FREE_HEAD.has(anim) && !held && hand === undefined ? 1 : 0;
	const freed = (f: Blend | undefined, own: number): number =>
		f
			? own * (1 - f.w) +
				freed(f.from, free(f.anim, f.held, f.dribbleHand)) * f.w
			: own;
	const loose =
		(1 - huddledAt(tl, t)) *
		clamp01((ARM_FAST - fastAt(tl, t)) / (ARM_FAST - 1));
	if (loose <= 0) {
		return 0;
	}
	// (His hands closing on it, as much as they have: let go of all at once as
	// it was in them, his head jumped.)
	const w = freed(
		from,
		free(now.anim, now.holding, now.dribbleHand) * (1 - (now.grip ?? 0)),
	);
	// (And with the ball his, his eyes ahead of him as he turns all the same:
	// see EYES FIRST. Not turning side on to his man, his eyes on him.)
	const led = (f: Blend | undefined, own: number): number =>
		f ? own * (1 - f.w) + led(f.from, LED_HEAD.has(f.anim) ? 1 : 0) * f.w : own;
	const more =
		tr && !plain && w < 1
			? Math.max(0, led(from, LED_HEAD.has(now.anim) ? 1 : 0) - w) *
				(1 - clamp01(Math.abs(side) / LED_SIDE))
			: 0;
	if (w <= 0 && more <= 0) {
		return 0;
	}
	const look = lookToward(tl, t, here, yaw, tr);
	return (look * w + eyesRound * more) * loose;
};
// EYES ON THE PASS. With the ball, a man's head comes round to the one he
// is about to pass it to - over the last PASS_LOOK ms before it goes, all
// the way by PASS_LOOK_SET before, and back once it is gone - as far as a
// neck and shoulders go (PASS_LOOK_MOST); not with it on its way to him
// still, and not while the picture runs through fast.
const PASS_LOOK = 700;
const PASS_LOOK_SET = 250;
const PASS_LOOK_OFF = 250;
// By his own eyes for it (see passEyes): how much longer the poorest passer
// stares it down, how much later the finest sees it - and, a fine enough
// passer, at the most how many of his passes go without a look.
const STARE_MORE = 0.9;
const SEE_LATE = 0.45;
const NO_LOOK_FROM = 0.3;
const NO_LOOK_MOST = 0.3;
// (As far round as he can see behind him without his feet: his head over
// his shoulder, his shoulders turned with it - see lookTwist - past where
// a look at the ball goes, LOOK_MOST: about to throw it to a man behind
// him, he looks back to him over his shoulder.)
const PASS_LOOK_MOST = 110;
const NO_PASS_LOOK = { deg: 0, w: 0 } as const;
const passLook = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	here: Pt,
	yaw: number,
): { deg: number; w: number } => {
	const i = ballIndexAt(tl, t);
	const now = tl.ball[i];
	const fast = clamp01((ARM_FAST - fastAt(tl, t)) / (ARM_FAST - 1));
	if (!now || fast <= 0) {
		return NO_PASS_LOOK;
	}
	// The pass he is about to make - or has just made, on its way or already
	// there. (Caught and passed straight on: his head comes round from the
	// moment it is in his hands, not before.)
	let pass: Extract<BallSeg, { kind: "fly" }> | undefined;
	let since = Infinity;
	if (now.kind === "hold" && now.pid === pid) {
		// (From when it came into his hands: dribbling it and then picking
		// it up is all the one having it.)
		let got = i;
		while (got > 0) {
			const b = tl.ball[got - 1]!;
			if (b.kind !== "hold" || b.pid !== pid) {
				break;
			}
			got -= 1;
		}
		since = t - tl.ball[got]!.t0;
		for (let k = i + 1; k < tl.ball.length && k <= i + 3; k++) {
			const s = tl.ball[k]!;
			if (s.t0 - t > PASS_LOOK) {
				break;
			}
			if (s.kind === "fly") {
				pass = s;
				break;
			}
		}
	} else {
		for (let k = i; k >= 0 && k >= i - 2; k--) {
			const s = tl.ball[k]!;
			if (t - s.t0 >= PASS_LOOK_OFF) {
				break;
			}
			if (s.kind === "fly" && "pid" in s.from && s.from.pid === pid) {
				pass = s;
				break;
			}
		}
	}
	if (
		!pass ||
		!("pid" in pass.from) ||
		pass.from.pid !== pid ||
		!("pid" in pass.to) ||
		pass.to.pid === pid
	) {
		return NO_PASS_LOOK;
	}
	const to = tl.tracks.get(pass.to.pid);
	if (!to) {
		return NO_PASS_LOOK;
	}
	// His own eyes for it (see passEyes): a poor passer stares it down long
	// before it goes; a fine one sees it late - and now and then throws it
	// without a look at all.
	const eyes = tl.passEyes?.get(pid) ?? 0;
	// (Or has his eyes on somebody else through it: see flair.ts.)
	const me = tl.tracks.get(pid);
	const other = me && actAt(me, pass.t0 - 1)?.eyes;
	if (!other && eyes > NO_LOOK_FROM) {
		const x = Math.sin(pid * 12.9898 + pass.t0 * 0.0137) * 43758.5453;
		if (
			x - Math.floor(x) <
			NO_LOOK_MOST * ((eyes - NO_LOOK_FROM) / (1 - NO_LOOK_FROM))
		) {
			return NO_PASS_LOOK;
		}
	}
	const lookFor =
		PASS_LOOK * (eyes < 0 ? 1 - STARE_MORE * eyes : 1 - SEE_LATE * eyes);
	const set = Math.min(PASS_LOOK_SET, lookFor * 0.6);
	const w =
		t < pass.t0
			? Math.min(
					smooth01((lookFor - (pass.t0 - t)) / (lookFor - set)),
					smooth01(since / set),
				)
			: 1 - smooth01((t - pass.t0) / PASS_LOOK_OFF);
	const at = other ?? spotAt(to, Math.min(t, pass.t0));
	const rel =
		(wrapAngle(Math.atan2(at.y - here.y, at.x - here.x) - yaw) * 180) / Math.PI;
	const a = Math.abs(rel);
	const reach = a <= LOOK_BACK ? 1 : Math.max(0, (180 - a) / (180 - LOOK_BACK));
	return {
		deg: Math.sign(rel) * Math.min(a, PASS_LOOK_MOST) * reach * w * fast,
		w: w * fast,
	};
};
// READING THE FLOOR. On his dribble with nothing yet to do with it, a fine
// passer has his head up and round the floor - to one man of his and on to
// the next, a look back at his man between - where a poorer one keeps his
// eyes on what is in front of him. (By his own eyes for it: see passEyes.)
// From how fine a passer (eyes), how long on each look (ms) and how long
// his head takes to come round to the next, and how often the next is his
// man in front of him.
// And stood with it in his hands every man looks for somebody to give it to:
// it is what he is holding it for (SCAN_HELD of the finest's at the least).
const SCAN_FROM = 0.15;
const SCAN_EVERY = 900;
const SCAN_TURN = 300;
const SCAN_AHEAD = 0.35;
const SCAN_HELD = 0.8;
// (How long after he puts it down, and before he picks it up, his head is
// still down - and how long it takes to come up and go back down.)
const SCAN_IN = 150;
const SCAN_EASE = 300;
// (Up to how fast he is going (feet a second) he looks round all he does,
// and from how fast not at all.)
const SCAN_PACE = [6, 15] as const;
const scanLook = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
	yaw: number,
	now: Doing,
): number => {
	const eyes = tl.passEyes?.get(tr.pid) ?? 0;
	// (Whatever he is at with it - a jab, a step aside: his eyes go on.)
	const holds = now.holding;
	const fast =
		holds || eyes > SCAN_FROM
			? clamp01((ARM_FAST - fastAt(tl, t)) / (ARM_FAST - 1))
			: 0;
	if (fast <= 0) {
		return 0;
	}
	// On his dribble: from a beat after he puts it down to a beat before he
	// picks it up - and not in a move of his, a crossover or a jab, his eyes
	// on his man for it - his head coming up and going back down, not
	// snapped there.
	const style = holds ? "hold" : "dribble";
	const dribbling = (s: BallSeg | undefined) =>
		s?.kind === "hold" && s.pid === tr.pid && s.style === style && !s.dead;
	const i = ballIndexAt(tl, t);
	if (!dribbling(tl.ball[i])) {
		return 0;
	}
	let a = i;
	while (a > 0 && dribbling(tl.ball[a - 1])) {
		a -= 1;
	}
	let b = i + 1;
	while (b < tl.ball.length && dribbling(tl.ball[b])) {
		b += 1;
	}
	let edge =
		smooth01((t - tl.ball[a]!.t0 - SCAN_IN) / SCAN_EASE) *
		smooth01(((tl.ball[b]?.t0 ?? Infinity) - t - SCAN_IN) / SCAN_EASE);
	const ai = lastT0(tr.acts, t);
	const before = ai >= 0 ? tr.acts[ai] : undefined;
	if (before && t < before.t1) {
		return 0;
	}
	edge *=
		smooth01((t - (before?.t1 ?? -Infinity)) / SCAN_EASE) *
		smooth01(((tr.acts[ai + 1]?.t0 ?? Infinity) - t) / SCAN_EASE);
	// (Stood, or walking it up - not on his way at the rim, his eyes on it
	// and on whoever is in his way.)
	edge *=
		1 -
		smooth01((paceAt(tr, t) - SCAN_PACE[0]) / (SCAN_PACE[1] - SCAN_PACE[0]));
	if (edge <= 0) {
		return 0;
	}
	const mates: Track[] = [];
	for (const o of tl.tracks.values()) {
		if (o.team === tr.team && o.pid !== tr.pid && shownAt(tl, o.pid, t)) {
			mates.push(o);
		}
	}
	if (mates.length === 0) {
		return 0;
	}
	// Where his eyes are on the n-th look: at his man (none), or a teammate.
	const k = (t + tr.pid * 211) / SCAN_EVERY;
	const n = Math.floor(k);
	const at = (m: number): number => {
		const x = Math.sin(tr.pid * 78.233 + m * 12.9898) * 43758.5453;
		const r = x - Math.floor(x);
		if (r < SCAN_AHEAD) {
			return 0;
		}
		const o =
			mates[Math.floor(((r - SCAN_AHEAD) / (1 - SCAN_AHEAD)) * mates.length)]!;
		const P = spotAt(o, t);
		const rel =
			(wrapAngle(Math.atan2(P.y - here.y, P.x - here.x) - yaw) * 180) / Math.PI;
		const a = Math.abs(rel);
		const reach =
			a <= LOOK_BACK ? 1 : Math.max(0, (180 - a) / (180 - LOOK_BACK));
		return Math.sign(rel) * Math.min(a, LOOK_MOST) * reach;
	};
	const u = smooth01(((k - n) * SCAN_EVERY) / SCAN_TURN);
	const amt = Math.max(
		holds ? SCAN_HELD : 0,
		clamp01((eyes - SCAN_FROM) / (1 - SCAN_FROM)) * 0.5 + 0.5,
	);
	return (at(n - 1) * (1 - u) + at(n) * u) * amt * fast * edge;
};
// Off the floor - sat on the bench, stood at it - the same: his head turned
// to follow the play, in front of him.
export const benchLook = (
	tl: CourtTimeline,
	t: number,
	at: Pt,
	yaw: number,
): number => {
	const w =
		(1 - huddledAt(tl, t)) *
		clamp01((ARM_FAST - fastAt(tl, t)) / (ARM_FAST - 1));
	return w > 0 ? lookToward(tl, t, at, yaw) * w : 0;
};
// GLANCING BACK. The ball round behind him, further than his neck takes
// his eyes (LOOK_BACK) - running back up the floor ahead of it, say - now
// and then a look back at it over his shoulder: GLANCE_ON ms of every
// GLANCE_EVERY, each man on his own beat, eased round and back over
// GLANCE_EASE - over the shoulder it was nearer as the look began, and held
// over that one for the look, not swung across to the other as it goes by
// straight behind him (see glanceOf). Between, his eyes up the floor.
// (Eased in over the GLANCE_FROM degrees before LOOK_BACK: not a look over
// the one shoulder thrown to the other in a frame as the ball comes round.)
const GLANCE_EVERY = 1500;
const GLANCE_ON = 1180;
// (Over in a fifth of a second, his head came off the one shoulder and round
// to the ball on the other side of him at 1300 degrees a second.)
const GLANCE_EASE = 380;
const GLANCE_FROM = 45;
const GLANCE_KEY = 41;
// (Round as far as a neck goes, looking back over a shoulder.)
const GLANCE_MOST = 80;
const GLANCE_PAST = 60;
// (Turning, degrees a second: up to the first, glancing back as ever; from
// the second on, not.)
const GLANCE_TURN = [200, 400] as const;
// (Looked at every GLANCE_EVERY_LOOK ms of it; turning, over any
// GLANCE_TURN_LOOKS of those.)
const GLANCE_EVERY_LOOK = 100;
const GLANCE_TURN_LOOKS = 5;
const GLANCES_KEPT = 16;
// EYES FIRST. A man about to turn has looked where he is turning to before his
// shoulders start round, and they before his hips: his head is off ahead of
// the rest of him and stays ahead of it till he is nearly round. (NBA men off
// film turning 70 degrees or more: their heads 24 degrees ahead of their hips a
// fifth of a second before they are halfway round, 18 ahead halfway. Ours, on
// the ball whatever his body was about to do, 15 and 6.) So where his head goes
// is worked out from the way he will be turned EYES_LEAD beats on - the mean of
// them: a head comes round over a moment, never thrown - as far as his neck
// takes it from the way he is turned now. A ball he can see before and after it
// he goes on watching all the way round; one he turns away from he lets go of
// first.
const EYES_LEAD = [1, 3, 5, 7, 9, 11, 13, 15] as const;
// (His head's turn for that alone, nothing to look at, degrees: written by
// lookToward.)
let eyesRound = 0;
// (How far his head comes round to what is `rel` degrees off the way his body
// faces: as far as it goes, and less and less of it past his shoulder.)
const headTo = (rel: number): number => {
	const off = Math.abs(rel);
	const reach =
		off <= LOOK_BACK ? 1 : Math.max(0, (180 - off) / (180 - LOOK_BACK));
	return Math.sign(rel) * Math.min(off, LOOK_MOST) * reach;
};
// His head turned to his man, but never so far that the ball is out of the
// corner of his eye (EYES_KEEP degrees off where he looks): his man and the
// ball, both of them in sight. As far as he can look to the ball at all
// (`ball`), and with it straight behind him he looks for that alone.
const EYES_KEEP = 85;
const bothSeen = (man: number, ball: number, rel: number): number => {
	const off = Math.abs(rel);
	const seen = Math.max(
		Math.min(ball, rel - EYES_KEEP),
		Math.min(Math.max(ball, rel + EYES_KEEP), man),
	);
	return off <= LOOK_BACK
		? seen
		: ball + (seen - ball) * smooth01((180 - off) / (180 - LOOK_BACK));
};
// His head's turn to the ball, as far as it goes (degrees).
const lookToward = (
	tl: CourtTimeline,
	t: number,
	here: Pt,
	yaw: number,
	tr?: Track,
): number => {
	const b = ballBearing(tl, t, here);
	const ahead = tr !== undefined && !plain;
	eyesRound = 0;
	if (!b && !ahead) {
		return 0;
	}
	let front = 0;
	let a = 0;
	let round = 0;
	const kept = ahead ? easedOf(tl, tr) : undefined;
	const start = ahead ? freshAt(tl, t) : 0;
	const beat = Math.max(start, Math.floor(t / TURN_STEP) * TURN_STEP);
	const u = (t - beat) / TURN_STEP;
	// (Not into what comes after a cut: how many beats on that is.)
	const last = ahead ? beatsToCut(tl, t, beat) : Infinity;
	// (Which way he is turned so many beats on from now: near enough for his
	// eyes, straight from one beat to the next.)
	const turned = (beats: number): number => {
		const k = beat + beats * TURN_STEP;
		const y = yawEasedKept(tl, tr!, k, kept!);
		return y + wrapAngle(yawEasedKept(tl, tr!, k + TURN_STEP, kept!) - y) * u;
	};
	let was = ahead ? turned(0) : 0;
	const n = ahead ? EYES_LEAD.length : 1;
	const minds = ahead ? mindsHisMan(tl, tr, t, here) : 0;
	const manYaw = mindsYaw;
	for (let i = 0; i < n; i++) {
		if (ahead) {
			// (Turn on turn: spun round on it, further than half round, it is
			// still the way he is turning.)
			const next = turned(Math.min(last, EYES_LEAD[i]!));
			round += wrapAngle(next - was);
			was = next;
		}
		let to = (round * 180) / Math.PI;
		eyesRound += Math.max(-LOOK_MOST, Math.min(LOOK_MOST, to)) / n;
		if (b) {
			const rel = (wrapAngle(b.yaw - yaw - round) * 180) / Math.PI;
			const ball = headTo(rel) * b.near;
			to +=
				minds > 0
					? ball +
						(bothSeen(
							headTo((wrapAngle(manYaw - yaw - round) * 180) / Math.PI),
							ball,
							rel,
						) -
							ball) *
							minds
					: ball;
			a += Math.abs(rel) / n;
		}
		front += Math.max(-LOOK_MOST, Math.min(LOOK_MOST, to)) / n;
	}
	if (!b) {
		return front;
	}
	const back = smooth01((a - LOOK_BACK + GLANCE_FROM) / GLANCE_FROM);
	if (tr === undefined || back <= 0) {
		return front;
	}
	const ph =
		(((t + hash01(tr.pid, GLANCE_KEY) * GLANCE_EVERY) % GLANCE_EVERY) +
			GLANCE_EVERY) %
		GLANCE_EVERY;
	const g =
		ph < GLANCE_ON
			? smooth01(ph / GLANCE_EASE) * smooth01((GLANCE_ON - ph) / GLANCE_EASE)
			: 0;
	if (g <= 0) {
		return front;
	}
	const { side, w } = glanceOf(tl, tr, t - ph);
	return w > 0
		? front + (side * GLANCE_MOST * b.near - front) * g * Math.min(back, w)
		: front;
};
// HIS MAN, AND THE BALL. Guarding a man without it he has the two of them to
// keep in sight: his eyes on the ball, and every so often - each man on his own
// beat, never the same twice - over to his man to see he is still there
// (MINDS_ON ms of it, over and back in MINDS_EASE each), and on him as he
// picks up to go somewhere (MINDS_GOES, feet a second), MINDS_MOST of the way.
// The ball on its way through the air, he watches that. Written to mindsYaw,
// which way his man is (radians); said back, how much he looks there, 0 to 1.
const MINDS_EVERY = 3200;
const MINDS_ON = 1250;
const MINDS_EASE = 450;
const MINDS_GOES = [6, 12] as const;
const MINDS_MOST = 0.7;
const MINDS_PASS = 500;
const MINDS_NEAR = [6, 16] as const;
const MINDS_KEY = 43;
let mindsYaw = 0;
const mindsHisMan = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	here: Pt,
): number => {
	const screens = whomAt(tr, t, "screen");
	const his =
		screens >= 0 ? 1 : guardsOff(tl, tr, t) * (1 - guardsBall(tl, tr, t));
	const man =
		his > 0
			? tl.tracks.get(screens >= 0 ? screens : whomAt(tr, t, "guard"))
			: undefined;
	if (!man) {
		return 0;
	}
	whereAt(man, t);
	mindsYaw = Math.atan2(wY - here.y, wX - here.x);
	// (Told of him just now, or done with him in a moment: his head comes round
	// to him, and off him, not thrown there.)
	const aims = tr.aims!;
	const on = aimAt(aims, t);
	const told = Math.min(
		smooth01((t - aims[on]![0]) / MINDS_EASE),
		smooth01(((aims[on + 1]?.[0] ?? Infinity) - t) / MINDS_EASE),
	);
	if (screens >= 0) {
		// (Off to screen him, it is him he looks at, as he gets near.)
		const far = Math.hypot(wX - here.x, wY - here.y);
		return (
			MINDS_MOST *
			told *
			smooth01((MINDS_NEAR[1] - far) / (MINDS_NEAR[1] - MINDS_NEAR[0]))
		);
	}
	const at = t / MINDS_EVERY + hash01(tr.pid, MINDS_KEY);
	const k = Math.floor(at);
	const ph =
		(at - k) * MINDS_EVERY -
		hash01(tr.pid, MINDS_KEY + 0.37 * k) * (MINDS_EVERY - MINDS_ON);
	const look =
		ph > 0 && ph < MINDS_ON
			? smooth01(ph / MINDS_EASE) * smooth01((MINDS_ON - ph) / MINDS_EASE)
			: 0;
	const v = pacedOver(man, t, WATCH_DT);
	const goes =
		v < TIP_JUMP
			? MINDS_MOST *
				smooth01((v - MINDS_GOES[0]) / (MINDS_GOES[1] - MINDS_GOES[0]))
			: 0;
	const w = Math.max(look, goes);
	if (w <= 0) {
		return 0;
	}
	const free = smooth01(ballLately(tl, undefined, t, MINDS_PASS));
	return w * free * his * told;
};
type Glance = { side: number; w: number };
const glances = new WeakMap<Track, Map<number, Glance>>();
// One look back, from `t0` on: over which shoulder, and how much of it - as
// it is all the way through, decided at its start, not given up partway
// (a head thrown back round in a frame): the ball behind him at its start,
// halfway and end (see `back`), over that one shoulder or not come round
// past straight back the other way by more than GLANCE_PAST, and him not
// turning hard (GLANCE_TURN, the faster half) - a man coming round has his
// head come round with him, not thrown over a shoulder and back.
const glanceOf = (tl: CourtTimeline, tr: Track, t0: number): Glance => {
	let kept = glances.get(tr);
	const was = kept?.get(t0);
	if (was) {
		return was;
	}
	let side = 0;
	let held = 1;
	let turn = 0;
	const yaws: number[] = [];
	for (let s = t0; s <= t0 + GLANCE_ON && held > 0; s += GLANCE_EVERY_LOOK) {
		const yaw = yawAt(tl, tr, s);
		const b = ballBearing(tl, s, spotAt(tr, s, false));
		if (!b) {
			held = 0;
			break;
		}
		const rel = (wrapAngle(b.yaw - yaw) * 180) / Math.PI;
		if (yaws.length === 0) {
			side = Math.sign(rel) || 1;
		}
		yaws.push(yaw);
		if (yaws.length > GLANCE_TURN_LOOKS) {
			turn = Math.max(
				turn,
				Math.abs(wrapAngle(yaw - yaws[yaws.length - 1 - GLANCE_TURN_LOOKS]!)),
			);
		}
		const mine = side * rel;
		if (mine < 0) {
			held = Math.min(held, smooth01((GLANCE_PAST - 180 - mine) / GLANCE_PAST));
		}
	}
	const rate =
		(turn * 180 * 1000) / Math.PI / (GLANCE_TURN_LOOKS * GLANCE_EVERY_LOOK);
	const w =
		held *
		(1 - smooth01((rate - GLANCE_TURN[0]) / (GLANCE_TURN[1] - GLANCE_TURN[0])));
	const out = { side, w };
	if (!kept) {
		kept = new Map();
		glances.set(tr, kept);
	} else if (kept.size > GLANCES_KEPT) {
		kept.clear();
	}
	kept.set(t0, out);
	return out;
};
// Which way the ball is from `here` as he sees it - a moment behind it,
// over a moment (see LOOK_LAG): its way (radians), and how far off it is
// to look at (0, coming right by him, to 1).
export const ballBearing = (
	tl: CourtTimeline,
	t: number,
	here: Pt,
): { yaw: number; near: number } | undefined => {
	// (The way to it over that time, each moment's as much as the others':
	// between one step of LOOK_EVERY and the next, the one eased into the
	// other.)
	const end = t - LOOK_LAG;
	const g = Math.floor(end / LOOK_EVERY) * LOOK_EVERY;
	const f = (end - g) / LOOK_EVERY;
	let sx = 0;
	let sy = 0;
	let near = 0;
	const n = LOOK_SPAN / LOOK_EVERY;
	for (let i = -1; i < n; i++) {
		const b = ballOnGrid(tl, g - i * LOOK_EVERY);
		if (!b) {
			continue;
		}
		const k = i === -1 ? f : i === n - 1 ? 1 - f : 1;
		const d = Math.sqrt(dist2(here, b));
		if (d > 1e-6) {
			sx += ((b.x - here.x) / d) * k;
			sy += ((b.y - here.y) / d) * k;
		}
		// (Coming right by him, or in his hands: ahead - not swung round
		// after it as it goes by under his nose.)
		near += clamp01((d - LOOK_NEAR) / LOOK_NEAR_EASE) * k;
	}
	return sx * sx + sy * sy < 1e-9
		? undefined
		: { yaw: Math.atan2(sy, sx), near: near / n };
};
// (Where the ball is at each step of LOOK_EVERY, as ballBearing takes it:
// worked out once for everybody looking at it - every man on the floor and
// on the benches, the officials - frame after frame, not again for each.
// Each step's the same whoever asks, and his runs and the ball's never
// change once staged: see sharedJoins.)
const ballGrid = new WeakMap<CourtTimeline, Map<number, Pt | null>>();
const BALL_GRID_KEPT = 128;
const ballOnGrid = (tl: CourtTimeline, t: number): Pt | undefined => {
	if (staging) {
		return ballSpot(tl, t);
	}
	let kept = ballGrid.get(tl);
	if (!kept) {
		kept = new Map();
		ballGrid.set(tl, kept);
	}
	const was = kept.get(t);
	if (was !== undefined) {
		return was ?? undefined;
	}
	if (kept.size >= BALL_GRID_KEPT) {
		kept.clear();
	}
	const b = ballSpot(tl, t);
	const at = b ? { x: b.x, y: b.y } : undefined;
	kept.set(t, at ?? null);
	return at;
};
// Where one end of the ball's flight is on the floor at `when`: the spot,
// or where the man it leaves or goes to is.
export const endSpotAt = (
	tl: CourtTimeline,
	e: BallEnd,
	when: number,
): Pt | undefined => {
	if (!("pid" in e)) {
		return e;
	}
	const tr = tl.tracks.get(e.pid);
	return tr ? spotAt(tr, when) : undefined;
};
// Where the ball is on the floor at t, near enough to look at: with
// whoever has it, along its way to wherever it is going.
const ballSpot = (tl: CourtTimeline, t: number): Pt | undefined => {
	const seg = tl.ball[ballIndexAt(tl, t)];
	if (!seg) {
		return undefined;
	}
	const endAt = (e: BallEnd, when: number) => endSpotAt(tl, e, when);
	if (seg.kind === "hold") {
		const tr = tl.tracks.get(seg.pid);
		return tr ? spotAt(tr, t) : undefined;
	}
	if (seg.kind === "rest") {
		return seg.at;
	}
	if (seg.kind === "path") {
		return playAt(seg.pts, t - seg.t0, seg.impacts);
	}
	const u = seg.t1 > seg.t0 ? clamp01((t - seg.t0) / (seg.t1 - seg.t0)) : 1;
	const a = seg.kind === "fly" ? endAt(seg.from, seg.t0) : seg.from;
	const z = seg.kind === "fly" ? endAt(seg.to, seg.t1) : seg.to;
	return a && z ? { x: a.x + (z.x - a.x) * u, y: a.y + (z.y - a.y) * u } : a;
};
// How far into a huddle - a timeout, the break between periods, and on
// through the calls made in it - he is at t (0 to 1, eased in and out).
const huddles = new WeakMap<CourtTimeline, [number, number][]>();
const huddledAt = (tl: CourtTimeline, t: number): number => {
	let spans = huddles.get(tl);
	if (!spans) {
		spans = [];
		tl.beats.forEach((b, i) => {
			if (!HUDDLES.has(b.type)) {
				return;
			}
			let end = b.end;
			for (
				let k = i + 1;
				k < tl.beats.length && STILL_HUDDLED.has(tl.beats[k]!.type);
				k++
			) {
				end = Math.max(end, tl.beats[k]!.end);
			}
			spans!.push([b.actionStart, end]);
		});
		huddles.set(tl, spans);
	}
	let most = 0;
	for (const [a, b] of spans) {
		if (t > a && t < b) {
			most = Math.max(
				most,
				Math.min(1, (t - a) / LOOK_EASE, (b - t) / LOOK_EASE),
			);
		}
	}
	return most;
};

// Push steps, a foot out and the other closed up after it (see slanted).
const PUSH_STEPS = new Set<AnimName>(["shuffle", "sideStep"]);
// The way he shuffles, in his frame: the way he gets from a moment before
// to a moment after - so it comes round a corner as he does, not in a frame
// or two - and as much of it as counts, none all but stood still (turning
// back the way he came, say: which foot leads changes over there, not in a
// frame).
const WAY_MS = 60;
const WAY_FTPS = 3;
const wayOf = (tr: Track, yaw: number, t: number): [number, number] => {
	const a = spotAt(tr, t - WAY_MS, false);
	const b = spotAt(tr, t + WAY_MS, false);
	const dx = b.x - a.x;
	const dy = b.y - a.y;
	const d = Math.hypot(dx, dy);
	if (d < 1e-6) {
		return [0, 0];
	}
	const on = smooth01((d * 1000) / (2 * WAY_MS) / WAY_FTPS) / d;
	const c = Math.cos(yaw);
	const sn = Math.sin(yaw);
	// (His left is the floor's clockwise.)
	return [(dx * c + dy * sn) * on, (dx * sn - dy * c) * on];
};

// SHUFFLING ON A SLANT.
//
// A shuffle steps straight out to his side - and going partly ahead or back
// as well, his feet would slide that way under him. So each foot steps out
// the way he goes instead: as far out from under him, but only so much of it
// across and the rest ahead (the foot he leads with) or behind (the other) -
// his hips square, his feet together at the close the same as ever. (Going
// so nearly straight ahead or back that which foot leads is no way to tell,
// not at all.)
// How far ahead a foot goes for a turn of his hip (feet a radian, a typical
// man down in his stance - his hips turned the two ways at once): so much of
// how high his legs stand his hips.
const SLANT_REACH = 0.735 * bodyOf().hipH;
// (Of a step out that far: how much goes ahead or back, as the turn of his
// hip it takes, and how much less goes across.)
const slantOf = (way: [number, number], d: number) => {
	const [f, s] = way;
	const m = Math.hypot(f, s);
	const side = Math.abs(s) / m;
	const on = smooth01((side - 0.3) / 0.3) * Math.min(1, m);
	return {
		on,
		ahead: ((d * (f / m) * on) / SLANT_REACH) * (180 / Math.PI),
		across: d * (1 - side) * on,
	};
};
const slanted = (q: Pose, way: [number, number]): Pose => {
	const [f, s] = way;
	const m = Math.hypot(f, s);
	const d = q.wide - SLIDE_NARROW;
	if (m < 1e-3 || d <= 0) {
		return q;
	}
	const { on, ahead, across } = slantOf(way, d);
	if (on <= 0) {
		return q;
	}
	// (His left leads going to his left.)
	return {
		...q,
		wideN: q.wideN - across,
		wideF: q.wideF - across,
		hipN: q.hipN + (s > 0 ? -ahead : ahead),
		hipF: q.hipF + (s > 0 ? ahead : -ahead),
	};
};

// And the foot that moves comes up off the floor a little as it goes - the
// lead foot out through the push, the trail foot in through the close - not
// swept along it: bent more at the knee at the middle of its step, and at
// the hip with it, so it comes up rather than back. (Degrees more at the
// knee; at the hip, that share of it.) It gets going and slows to land, too
// - not out at twice his pace from the moment it leaves the floor to the
// moment it is down, both feet sliding as the one hands on to the other:
// the foot down goes back under him as ever, the one up eased over its
// step.
const SLIDE_LIFT = 14;
const LIFT_HIP = 0.45;
// How much his left leads, shuffling `way`: all of it going to his left,
// none going to his right - and going so nearly straight ahead or back that
// which foot leads is no way to tell, half and half, so as the way he goes
// comes round past straight ahead the lead goes over from the one foot to
// the other, not in a frame. (Out of how much of the way is across him.)
const LEAD_SURE = 0.35;
// (And barely going anywhere - setting off, pulling up - neither foot leads,
// rather than the one and then the other as the way he is barely going
// swings round: the lead comes in as he gets going, by this much way.)
const LEAD_PACE = 0.25;
const leftLeads = (way: [number, number]): number | undefined => {
	const m = Math.hypot(way[0], way[1]);
	if (m < 1e-6) {
		return undefined;
	}
	const lead = smooth01((way[1] / m + LEAD_SURE) / (2 * LEAD_SURE));
	return 0.5 + (lead - 0.5) * smooth01(m / LEAD_PACE);
};
const liftedStep = (q: Pose, way: [number, number], ph: number): Pose => {
	const [f, s] = way;
	const m = Math.hypot(f, s);
	if (m < 1e-3) {
		return q;
	}
	const at = frac(ph);
	const u = at < 0.5 ? 2 * at : 2 * at - 1;
	const k = SLIDE_LIFT * Math.sin(Math.PI * u) * Math.min(1, m);
	// (How far out it is, eased, beyond where it would be going evenly - its
	// feet's spread so far through the push, or left through the close.)
	const d = q.wide - SLIDE_NARROW;
	const even = at < 0.5 ? u : 1 - u;
	const eased = u * u * u * (u * (u * 6 - 15) + 10);
	const e =
		even > 1e-3 && d > 0
			? (d / even) * (at < 0.5 ? eased - u : u - eased) * Math.min(1, m)
			: 0;
	const { ahead, across } = slantOf(way, e);
	// (His left leads going to his left; pushing, the lead foot moves.)
	const left = leftLeads(way)!;
	const far = at < 0.5 ? left : 1 - left;
	const lead = s > 0 ? ahead : -ahead;
	return {
		...q,
		kneeN: q.kneeN + k * (1 - far),
		hipN: q.hipN + (k * LIFT_HIP - lead) * (1 - far),
		wideN: q.wideN + (e - across) * (1 - far),
		kneeF: q.kneeF + k * far,
		hipF: q.hipF + (k * LIFT_HIP + lead) * far,
		wideF: q.wideF + (e - across) * far,
	};
};

// Going one way while he looks another - a few steps aside with his eyes on
// the ball, or not yet round from his last way - his legs go the way he
// goes, his hips turned under him as far as hips turn; past that, they
// give up on it, and right round (backing off) not at all. Eased in as he
// gets going and out as he pulls up, so he is square again when he stops.
const LEGS_TURN = 75;
const LEGS_EASE_MS = 220;
const LEGS_GIVE = 40;
// (Into or out of a run he joins at hardly more than a standstill, the same:
// at that pace which way it heads is no way to turn his hips.)
export const LEGS_FTPS = 2;
// (Round a corner slower than this, they come back under him toward the
// join - eased in from where he starts round it, not let go of in a frame.)
const CORNER_FTPS = 5;
// (His legs turned under him for going `off` degrees from the way he faces
// - any sport's man. His left is the floor's clockwise.)
export const legsTurned = (off: number): number => {
	const a = Math.abs(off);
	const turn =
		a <= LEGS_TURN
			? a
			: LEGS_TURN * Math.max(0, 1 - (a - LEGS_TURN) / LEGS_GIVE);
	return turn < 0.5 ? 0 : -Math.sign(off) * turn;
};
const legsOf = (
	tr: Track,
	here: Spot,
	yaw: number,
	anim: AnimName,
	t: number,
): number => {
	const run = here.run;
	// (Backpedalling, his legs go back the way he goes; closing out, his
	// chop steps go the way he goes.)
	const back = anim === "back" || anim === "backWalk";
	if (
		!here.moving ||
		!run ||
		!(isGait(anim) || back || anim === "slide" || anim === "closeout")
	) {
		return 0;
	}
	if (here.hx * here.hx + here.hy * here.hy < 1e-6) {
		return 0;
	}
	const off =
		(wrapAngle(Math.atan2(here.hy, here.hx) - yaw + (back ? Math.PI : 0)) *
			180) /
		Math.PI;
	const turned = legsTurned(off);
	if (turned === 0) {
		return 0;
	}
	// Into it as he gets going from a standstill, out of it as he pulls up
	// to one - on the clock, not his pace, which drops away too fast at
	// the very end for his hips to follow. (Pulled up to stand, not at all:
	// both feet down, his legs coming round under him would swing them
	// round over the floor - they step round one and then the other as he
	// settles, the turn they had as he stopped eased out of a foot at a
	// time; see settleLegs.)
	// (And round a corner, the pace he goes round it at: turned right back
	// on himself, all but stood still at the turn, not swung round with
	// it.)
	// (The stop he pulls up to, or set off from, a run or two on if that is
	// where it is: see stopsAbout.)
	const { stop, start } = stopsAbout(tr, here.moveIndex, t, LEGS_EASE_MS);
	const ease =
		(start === undefined ? 1 : smooth01((t - start.s0) / LEGS_EASE_MS)) *
		(stop === undefined || stop.stands
			? 1
			: smooth01((stop.s1 - t) / LEGS_EASE_MS)) *
		(here.round === undefined
			? 1
			: 1 - (here.near ?? 1) * (1 - smooth01(here.round / CORNER_FTPS)));
	return turned * ease;
};
// (Stood where a run he pulled up from left him, still in its strides, the
// turn it had them at as he stopped - till he settles out of them; or, off
// again on the same strides, eased out of it as he gets going.)
const legsAt = (
	tl: CourtTimeline,
	tr: Track,
	here: Spot,
	yaw: number,
	anim: AnimName,
	t: number,
	carried = false,
): number => {
	const k = here.moveIndex;
	const held = (run: Run) => {
		const end = run.s1 - 1;
		return legsOf(tr, spotAt(tr, end), yawAt(tl, tr, end), anim, end);
	};
	if (!here.moving) {
		const run = k >= 0 ? runOf(tr, k) : undefined;
		return run?.stands && t >= run.s1
			? held(run)
			: legsOf(tr, here, yaw, anim, t);
	}
	const own = legsOf(tr, here, yaw, anim, t);
	const run = here.run;
	if (
		!carried ||
		!run ||
		k <= 0 ||
		run.v0 > LEGS_FTPS ||
		t - run.s0 >= LEGS_EASE_MS
	) {
		return own;
	}
	const before = runOf(tr, k - 1);
	return before.stands
		? own + held(before) * (1 - smooth01((t - run.s0) / LEGS_EASE_MS))
		: own;
};
// Turned and away out of a backpedal, his legs come round under him over a
// couple of steps - eased over from the turn they had under him as he went
// back - not swung from back the way he went to out ahead of him in a frame
// or two as his hips go round. (The last moment he was backpedalling: looked
// for back a FLICK_MS at a time, at the same moments whatever the frame,
// past nothing but strides.)
const FLIP_MS = 320;
const FLIPS_TO = new Set<AnimName>([
	"run",
	"sprint",
	"jog",
	"walk",
	"dribble",
	"dribbleWalk",
	"carry",
]);
const flippedLegs = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	anim: AnimName,
	own: number,
): number => {
	if (!FLIPS_TO.has(anim)) {
		return own;
	}
	for (
		let at = Math.floor(t / FLICK_MS) * FLICK_MS;
		at > t - FLIP_MS;
		at -= FLICK_MS
	) {
		const d = doingAt(tl, tr, at);
		if (d.anim === "back") {
			// (Not a moment's backpedal in passing, his legs never round for
			// it: that is eased out of like any other change.)
			if (doingAt(tl, tr, at - FLICK_MS).anim !== "back") {
				return own;
			}
			const was = legsOf(tr, spotAt(tr, at), yawAt(tl, tr, at), "back", at);
			return own + (was - own) * (1 - smooth01((t - at) / FLIP_MS));
		}
		if (!FLIPS_TO.has(d.anim)) {
			return own;
		}
	}
	return own;
};

// A FOOT DOWN STAYS POINTED WHERE IT CAME DOWN. On his strides - cutting,
// going round a corner, a backpedal getting going - a foot on the floor
// doesn't turn with him: it points where it pointed as it came down till
// it comes up, and goes round to where the rest of him has it only while
// it is up. (As far as hips turn: past that, it goes round with him. And
// turning on the spot with his arms at something on the run - a box-out,
// say - his feet step round as they do standing: see pivotOf.)
//
// When each foot came down and came up on a run, on the steps he shows
// on it - worked out once, along with his strides (see steppingOf); a
// run that goes on from the last carries on from when that one's feet
// came down and up.
// (And whether it is down as the run ends, or how far through its swing;
// one that came down as the run started - sliding back the way he came,
// say - which way it came down pointing; and one that came up then, when.)
type Footfalls = {
	on: number[];
	off: number[];
	down?: boolean;
	swing?: number;
	from?: Map<number, number>;
	cut?: number;
};
type FallsMemo = {
	of: Stepping;
	by: Map<AnimName, [Footfalls, Footfalls]>;
};
const footfalls = new WeakMap<Track, Map<Move, FallsMemo>>();
const fallsMemo = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	run: Run,
): FallsMemo => {
	let byMove = footfalls.get(tr);
	if (!byMove) {
		byMove = new Map();
		footfalls.set(tr, byMove);
	}
	const st = steppingOf(tl, tr, k, run);
	let memo = byMove.get(run.mv);
	if (!memo || memo.of !== st) {
		memo = { of: st, by: new Map() };
		keepIn(byMove, run.mv, memo, KEEP_RUNS);
	}
	return memo;
};
// Push steps - a slide's, say - as a gait's legs: his feet go out and come
// together the same either way he goes (see stride in poses), so which one
// is down is which way he goes - the foot he leads with down through the
// close, the other through the push. (Which he leads with, as he goes
// halfway along the run - or, going straight on from push steps on the run
// before, the foot that led on those: his feet go on stepping as they were,
// not each put half a step on in a frame. Which way he goes having come
// round to his other side, the other foot leads - see leftLeads.)
const PUSH_DUTY = 0.5;
const pushLeads = new WeakMap<Track, Map<Move, boolean>>();
const leadsLeft = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	run: Run,
): boolean => {
	let memo = pushLeads.get(tr);
	if (!memo) {
		memo = new Map();
		pushLeads.set(tr, memo);
	}
	let left = memo.get(run.mv);
	if (left === undefined) {
		const was =
			k > 0 && (run.v0 > 0 || run.mv.t0 - runT1(tr, k - 1) <= STRIDE_ON_MS)
				? runOf(tr, k - 1)
				: undefined;
		if (was && PUSH_STEPS.has(endStepsOf(tl, tr, k - 1, was))) {
			left = leadsLeft(tl, tr, k - 1, was);
		} else {
			const mid = (run.s0 + run.s1) / 2;
			left = wayOf(tr, yawAt(tl, tr, mid), mid)[1] > 0;
		}
		keepIn(memo, run.mv, left, KEEP_RUNS);
	}
	return left;
};
const stepLegs = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	run: Run,
	anim: AnimName,
	ph: number,
): ReturnType<typeof legPhases> => {
	if (!PUSH_STEPS.has(anim)) {
		return legPhases(anim, ph);
	}
	const left = leadsLeft(tl, tr, k, run);
	const trail = frac(ph);
	const lead = frac(ph - 0.5);
	return {
		r: left ? trail : lead,
		l: left ? lead : trail,
		duty: PUSH_DUTY,
		back: false,
	};
};
const footfallsOf = (
	tl: CourtTimeline,
	tr: Track,
	k: number,
	run: Run,
	anim: AnimName,
): [Footfalls, Footfalls] | undefined => {
	const g0 = stepLegs(tl, tr, k, run, anim, 0);
	if (!g0) {
		return undefined;
	}
	const memo = fallsMemo(tl, tr, k, run);
	const st = memo.of;
	const had = memo.by.get(anim);
	if (had) {
		return had;
	}
	// (On the steps he shows, his strides as gaitOf counts them.)
	const own = stepsOf(tl, tr, run);
	const extra = anim === own ? 0 : 1 / strideOf(anim) - 1 / strideOf(own);
	const n = st.ph.length - 1;
	const dt = n > 0 ? (st.s1 - st.s0) / n : 0;
	const when = (i: number) => st.s0 + i * dt;
	const at = (i: number) =>
		st.ph[i]! + (extra === 0 ? 0 : alongRun(run, when(i)) * extra);
	const through = (ph: number, leg: 0 | 1) => {
		const g = stepLegs(tl, tr, k, run, anim, ph)!;
		return footThrough(g, leg === 0 ? g.r : g.l);
	};
	// (Gone on from the run before on the same sort of steps: from when its
	// feet last came down and up. Set off from a stand: from now.)
	let before: [Footfalls, Footfalls] | undefined;
	if (
		k > 0 &&
		(run.v0 > 0 || runT0(tr, k) - runT1(tr, k - 1) <= STRIDE_ON_MS)
	) {
		const was = runOf(tr, k - 1);
		const ended = endStepsOf(tl, tr, k - 1, was);
		const g = stepLegs(tl, tr, k - 1, was, ended, 0);
		if (g && g.back === g0.back && g.duty === g0.duty) {
			before = footfallsOf(tl, tr, k - 1, was, ended);
		}
	}
	const out = ([0, 1] as const).map((leg): Footfalls => {
		const f: Footfalls = before
			? { on: [before[leg].on.at(-1)!], off: [before[leg].off.at(-1)!] }
			: { on: [st.s0], off: [st.s0] };
		const kept = before?.[leg].from?.get(f.on[0]!);
		if (kept !== undefined) {
			f.from = new Map([[f.on[0]!, kept]]);
		}
		let c0 = through(at(0), leg);
		// (Down as the run before ended and up now, or the other way about:
		// it came up just now, or down - pointing as it was turned in the
		// air, not snapped round to where his legs have it.)
		const b = before?.[leg];
		if (b?.down !== undefined && b.down !== c0 < g0.duty) {
			if (c0 < g0.duty) {
				const up = b.off.at(-1)!;
				const on = lastBy(b.on, up);
				const turn =
					wrapAngle(
						footAt(tl, tr, anim, up, true) -
							(b.from?.get(on) ?? footAt(tl, tr, anim, on, true)),
					) *
					(1 - smooth01(b.swing ?? 0));
				f.on.push(st.s0);
				(f.from ??= new Map()).set(
					st.s0,
					footAt(tl, tr, anim, st.s0, true) - turn,
				);
			} else {
				f.off.push(st.s0);
				f.cut = st.s0;
			}
		}
		for (let i = 1; i <= n; i++) {
			const c1 = through(at(i), leg);
			if (c1 < c0 - 0.5) {
				f.on.push(when(i - 1) + (dt * (1 - c0)) / (1 - c0 + c1));
			} else if (c0 < g0.duty && c1 >= g0.duty) {
				f.off.push(when(i - 1) + (dt * (g0.duty - c0)) / (c1 - c0));
			}
			c0 = c1;
		}
		f.down = c0 < g0.duty;
		if (!f.down) {
			f.swing = (c0 - g0.duty) / (1 - g0.duty);
		}
		return f;
	}) as [Footfalls, Footfalls];
	memo.by.set(anim, out);
	return out;
};
// EACH FOOT PUT DOWN from `from` up to `to` (timeline ms) by every man
// going at least `least` (feet a second): when, whose, where and how fast he
// was going - for the sound of it (see sound/cues.ts), so it is the very
// foot the picture puts down. Not one up in a jump.
export const footsDown = (
	tl: CourtTimeline,
	from: number,
	to: number,
	least: number,
	emit: (pid: number, t: number, at: Pt, pace: number) => void,
) => {
	for (const [pid, tr] of tl.tracks) {
		const n = runCount(tr);
		for (let k = Math.max(0, runBefore(tr, from)); k < n; k++) {
			if (runT0(tr, k) >= to) {
				break;
			}
			if (runT1(tr, k) <= from) {
				continue;
			}
			const run = runOf(tr, k);
			if (
				Math.max(
					paceOn(run, run.s0),
					paceOn(run, (run.s0 + run.s1) / 2),
					paceOn(run, run.s1),
				) < least
			) {
				continue;
			}
			const falls = footfallsOf(tl, tr, k, run, endStepsOf(tl, tr, k, run));
			if (!falls) {
				continue;
			}
			for (const { on } of falls) {
				for (const t of on) {
					// (One down from the run before was that one's.)
					if (t <= run.s0 || t < from || t >= to) {
						continue;
					}
					const pace = paceOn(run, t);
					if (pace < least) {
						continue;
					}
					const act = actAt(tr, t);
					const at = act?.jump || act?.zKeys ? undefined : floorSpotOf(tr, t);
					if (at) {
						emit(pid, t, at, pace);
					}
				}
			}
		}
	}
};
// How far a leg is through its stride from its foot coming down (0) - down
// till the gait's duty, then up - forward or backpedalling.
const footThrough = (
	g: NonNullable<ReturnType<typeof legPhases>>,
	phi: number,
): number => (g.back ? frac(g.duty - phi) : phi);
const frac = (x: number) => x - Math.floor(x);
// The last of them by t (a moment's leeway either side of the moment).
const lastBy = (xs: number[], t: number): number => {
	let lo = 0;
	let hi = xs.length - 1;
	if (xs[0]! > t + 2) {
		return xs[0]!;
	}
	while (lo < hi) {
		const mid = (lo + hi + 1) >> 1;
		if (xs[mid]! <= t + 2) {
			lo = mid;
		} else {
			hi = mid - 1;
		}
	}
	return xs[lo]!;
};
// Which way a foot would point at a moment on these steps - his legs
// turned under him from the way he faces. (As one came down or up: the same
// every frame till the next, so kept.)
const footsAt = new WeakMap<Track, Map<string, number>>();
const footAt = (
	tl: CourtTimeline,
	tr: Track,
	anim: AnimName,
	at: number,
	keep = false,
): number => {
	let memo = keep ? footsAt.get(tr) : undefined;
	if (keep && !memo) {
		memo = new Map();
		footsAt.set(tr, memo);
	}
	const key = `${anim} ${at}`;
	const had = memo?.get(key);
	if (had !== undefined) {
		return had;
	}
	const yaw = yawAt(tl, tr, at);
	// (His legs as they are shown then: coming round out of a backpedal, as
	// far round as they have come - see flippedLegs - not where they are
	// going. A foot down as they come round stays where it came down, not
	// swung round with them.)
	const legs = flippedLegs(
		tl,
		tr,
		at,
		anim,
		legsOf(tr, spotAt(tr, at), yaw, anim, at),
	);
	const out = yaw - (legs * Math.PI) / 180;
	if (memo) {
		keepIn(memo, key, out, KEEP_FOOTFALLS);
	}
	return out;
};
// Each foot's own turn (degrees, right, left) on top of his legs' `legs`
// at t, doing `d`: down, as much as keeps it pointing where it came down
// pointing; up, eased back off over its swing. (Shuffling, turned so far
// that the way he goes has come round to his other side - `way`, as he
// shows it - the foot that steps is the other one: each foot's turn is the
// other's, going over to it as the way he goes comes round - see
// leftLeads.)
const footLock = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	d: Doing,
	legs: number,
	way?: [number, number],
): [number, number] | undefined => {
	const g = d.gait;
	if (!g) {
		return undefined;
	}
	const anim = d.stride ? d.stride.anim : d.anim;
	const run = runOf(tr, g.k);
	const now = stepLegs(
		tl,
		tr,
		g.k,
		run,
		anim,
		d.stride ? d.stride.phase : d.phase,
	);
	if (!now) {
		return undefined;
	}
	const falls = footfallsOf(tl, tr, g.k, run, anim);
	if (!falls) {
		return undefined;
	}
	// (His legs turned under him as this move has them: under his arms at
	// something on the run, not at all.)
	const turned = (from: number, to: number) =>
		footTurn(hipsTurn(legs + (wrapAngle(to - from) * 180) / Math.PI) - legs);
	const out = ([0, 1] as const).map((leg) => {
		const c = footThrough(now, leg === 0 ? now.r : now.l);
		const f = falls[leg];
		const from = (on: number) =>
			f.from?.get(on) ?? footAt(tl, tr, d.anim, on, true);
		if (c < now.duty) {
			return turned(from(lastBy(f.on, g.at)), footAt(tl, tr, d.anim, t));
		}
		// (Up, from as it was as it came up - over the time till it comes
		// down, if it came up as the run started.)
		const off = lastBy(f.off, g.at);
		const next = off === f.cut ? f.on.find((x) => x > off) : undefined;
		const u =
			next === undefined
				? (c - now.duty) / (1 - now.duty)
				: clamp01((g.at - off) / (next - off));
		return (
			turned(from(lastBy(f.on, off)), footAt(tl, tr, d.anim, off, true)) *
			(1 - smooth01(u))
		);
	}) as [number, number];
	const left = PUSH_STEPS.has(anim) && way ? leftLeads(way) : undefined;
	if (left !== undefined) {
		const w = leadsLeft(tl, tr, g.k, run) ? 1 - left : left;
		const [r, l] = out;
		out[0] = r + (l - r) * w;
		out[1] = l + (r - l) * w;
	}
	return Math.abs(out[0]) < 0.05 && Math.abs(out[1]) < 0.05 ? undefined : out;
};

// A foot down turned from where his leg points no further than a leg turns
// (degrees, hip and knee together - about FOOT_TURN): turned on further,
// it pivots round on the floor with him, not left pointing where it came
// down with his ankle wrung round past where an ankle goes. (Eased into it,
// so the pivot doesn't start with a jolt.)
const FOOT_TURN = 48;
const FOOT_EASE = 16;
export const footTurn = (deg: number) => {
	const a = Math.abs(deg);
	if (a <= FOOT_TURN - FOOT_EASE) {
		return deg;
	}
	return (
		Math.sign(deg) *
		(FOOT_TURN -
			FOOT_EASE * Math.exp(-(a - (FOOT_TURN - FOOT_EASE)) / FOOT_EASE))
	);
};
// (And with a turn of its own on top - a slide's feet turned out - no
// further than this: past it, it goes round with him.)
const FOOT_MOST = 50;

// TURNING WHERE HE STANDS.
//
// Turned round on the spot, his feet don't spin under him with the rest of
// him: one stays where it was, turned on, while the other steps round after
// him - every PIVOT_MS the other way about, a PIVOT_STEP_MS step up off the
// floor to where he will be facing by the end of it. (Only as far as hips
// turn: past that, the planted foot goes round with him.)
export const PIVOT_MS = 160;
const PIVOT_STEP_MS = 110;
// A step's lift (degrees at the hip and knee, a full step of the turn), and
// how far round a step is a full one (radians).
export const PIVOT_HIP = 16;
export const PIVOT_KNEE = 34;
const PIVOT_FULL = 0.35;
const PIVOTS = new Set<AnimName>([
	"ready",
	"stance",
	"easy",
	"crouch",
	"laneSet",
	"laneSetUp",
	"laneSetHips",
	"guard",
	"hold",
	"triple",
	"tripleHigh",
	"tripleSweep",
	"dribbleIdle",
	"boxOut",
	"boxOutHigh",
	"boxOutWide",
	"callPlay",
	"spotUp",
	"spotUpLow",
	"callBall",
	"clapCall",
	"stanceHands",
	"stancePoint",
	"stanceDeny",
	"stanceWide",
	"floorSlap",
	"point",
	"thanks",
	"thanksBoth",
	"direct",
	"waveBall",
	"crossed",
	"clap",
	"hips",
	"stretch",
	"shakeOut",
	"shortsTug",
	"talk",
	"interview",
	"protest",
	"protestUp",
	"protestShrug",
	"protestArm",
	// (Hands at work, feet where they are.)
	"contest",
	"contestTwo",
	"contestFace",
	"reach",
	"reachSwipe",
	"hack",
	"hackTwo",
	"hackBody",
	"hackHandsUp",
	"poke",
	"pokeSwipe",
	"pokeChop",
	"fight",
	"bump",
	"getOver",
	"catch",
	"catchHigh",
	"catchLow",
	"catchSide",
	"pass",
	"passSnap",
	"passBounce",
	"passBounceSnap",
	"passOverhead",
	"passOutlet",
	"passPush",
	"passBouncePush",
	"passSide",
	"passBounceSide",
	"passWide",
	"passBounceWide",
	"shotFake",
	"shotFakeBig",
	"jab",
	"jabRip",
	"strip",
	"screen",
	"screenChest",
	"screenWide",
	"highFive",
	"lowFive",
	"waitFive",
	"dap",
	"dapPat",
	"dapHug",
	"signalUp",
	"signalStop",
	"signalTry",
	"signalChop",
	"signalSide",
	"threeUp",
	"goggles",
	"shush",
	"iceVeins",
	"shimmy",
	"nightNight",
	"cheer",
	"crouch",
	"flex",
	"fistPump",
	"armsWide",
	"skyPoint",
	"tooSmall",
	"raiseRoof",
	"roar",
	"roarUp",
	"chestPound",
	"jerseyTug",
]);
// A leg turned under him from the way he faces (degrees): as far as hips
// turn - and further round than that, back with him by the time he is
// facing the other way.
export const hipsTurn = (d: number) => {
	const w = ((((d + 180) % 360) + 360) % 360) - 180;
	const a = Math.abs(w);
	return (
		Math.sign(w) *
		(a <= LEGS_TURN ? a : (LEGS_TURN * (180 - a)) / (180 - LEGS_TURN))
	);
};
// A leg's turn under him (degrees, right or left) as a move he is easing
// out of had it, now that he faces `yaw`. Pulled up into where he stands,
// where it pointed on the floor: turning round as he settles, he turns on
// the foot he is down on, not with it slid round under him. (On the move,
// with him.)
export const legTurnFrom = (
	f: Blend,
	i: 0 | 1,
	yaw: number,
	to: AnimName,
): number =>
	hipsTurn(
		(f.turns?.[i] ?? 0) +
			(f.facing === undefined || !PIVOTS.has(to)
				? 0
				: (wrapAngle(yaw - f.facing) * 180) / Math.PI),
	);
// Which way each foot points on the floor, and how far up off it (a full
// step 1), any sport's: [right, left, right's lift, left's lift] - for a man
// facing `yawAt` (radians) over time.
export type PivotBeat = {
	// A step every so long (ms), each so long up off the floor (ms); how far
	// round a step is a full one, and how little turn it takes before a foot
	// comes up off the floor at all (radians, over two beats) - less than
	// that, it turns on the floor.
	every: number;
	step: number;
	full: number;
	dead: number;
};
const PIVOT_BEAT: PivotBeat = {
	every: PIVOT_MS,
	step: PIVOT_STEP_MS,
	full: PIVOT_FULL,
	dead: 0,
};
// On the court, a man turning where he stands takes his time over it, as
// people do: a step every quarter second and more, up off the floor a
// fifth of one - not tapping his feet round every few frames - and turned
// only a little, round on the balls of his feet without lifting them.
const COURT_PIVOT: PivotBeat = {
	every: 280,
	step: 210,
	full: 0.4,
	dead: 0.1,
};
export const pivotFeet = (
	yawAt: (t: number) => number,
	t: number,
	beat: PivotBeat = PIVOT_BEAT,
): [number, number, number, number] => {
	const k = Math.floor(t / beat.every);
	const g = k * beat.every;
	// (Right steps round on even beats, left on odd.)
	const leg = (even: boolean): [number, number] => {
		if ((k % 2 === 0) !== even) {
			return [yawAt(g), 0];
		}
		const a = yawAt(g - beat.every);
		const d = wrapAngle(yawAt(g + beat.every) - a);
		const u = clamp01((t - (g + beat.every - beat.step)) / beat.step);
		return [
			a + d * smooth01(u),
			Math.sin(Math.PI * u) *
				Math.min(1, Math.max(0, Math.abs(d) - beat.dead) / beat.full),
		];
	};
	const [r, rl] = leg(true);
	const [l, ll] = leg(false);
	return [r, l, rl, ll];
};
const pivotOf = (
	tl: CourtTimeline,
	tr: Track,
	yaw: number,
	now: Doing,
	t: number,
): [number, number, number, number] | undefined => {
	// (Off the floor, his legs go round with him - eased in and out of it as
	// he comes up off it and down onto it, not switched on in full the frame
	// the last of a stride's lift is gone.)
	const ground = groundedAt(now.z);
	if (ground <= 0 || !PIVOTS.has(now.anim)) {
		return undefined;
	}
	const [rf, lf, rl, ll] = pivotFeet((at) => yawAt(tl, tr, at), t, COURT_PIVOT);
	// (As far as hips turn - and further round than that, back with him by
	// the time he is facing the other way. His left is the floor's
	// clockwise.)
	const spin = (feet: number) => {
		const d = (wrapAngle(feet - yaw) * 180) / Math.PI;
		const a = Math.abs(d);
		return (
			-Math.sign(d) *
			(a <= LEGS_TURN ? a : (LEGS_TURN * (180 - a)) / (180 - LEGS_TURN))
		);
	};
	const r = spin(rf) * ground;
	const l = spin(lf) * ground;
	return Math.abs(r) < 0.5 && Math.abs(l) < 0.5 && rl < 0.01 && ll < 0.01
		? undefined
		: [r, l, rl * ground, ll * ground];
};

// The arms and the turn of his shoulders, which can ease into a move on
// their own time (see blendInto).
export const UPPER: (keyof Pose)[] = [
	"shN",
	"elN",
	"abN",
	"wrN",
	"shF",
	"elF",
	"abF",
	"wrF",
	"elbowN",
	"elbowF",
	"flare",
	"tuck",
	"free",
	"twist",
	"tilt",
	"sideBend",
	"lines",
	"onHipN",
	"onHipF",
	"foldN",
	"foldF",
	"teeN",
	"teeF",
	"onHeadN",
	"onHeadF",
	"onKneeN",
	"onKneeF",
	"flexN",
	"flexF",
];
// Acts that are all arms - done on the run (from this fast, feet a second),
// his legs keep on striding.
const STRIDE_FTPS = 3;
const STRIDE_ACTS = new Set<AnimName>([
	"catch",
	"catchHigh",
	"catchLow",
	"catchSide",
	"pass",
	"passSnap",
	"passBounce",
	"passBounceSnap",
	"passOverhead",
	"passOutlet",
	"passPush",
	"passBouncePush",
	"passSide",
	"passBounceSide",
	"passWide",
	"passBounceWide",
	"passBehind",
	"passNoLook",
	"passWrap",
	"passBounceWrap",
	"passWhip",
	"passTouch",
	"reach",
	"reachSwipe",
	"poke",
	"pokeSwipe",
	"pokeChop",
	"callBall",
	"contest",
	"contestTwo",
	"contestFace",
	"boxOut",
	"boxOutHigh",
	"boxOutWide",
	"fight",
	"bump",
	"getOver",
	// (A swipe at the ball chasing a man down, a hand going up at his shot
	// on the way to it: his legs run on under it, not slid along the floor
	// in the lunge.)
	"hack",
	"hackTwo",
	"hackBody",
	"hackHandsUp",
	"block",
	"blockTwo",
	"blockSwat",
	"tipShot",
	"reel",
]);
// (Those of them done with his hands alone: see filmedAt.)
const HANDS_ONLY = new Set<AnimName>(
	[...STRIDE_ACTS].filter((a) => !/^(boxOut|fight|bump|getOver)/.test(a)),
);
// (And of those a pass, out of his hands or into them: all of him but his arms,
// and which way his chest is round to it, as men on film give one or take it.)
const PASSED = new Set<AnimName>(
	[...HANDS_ONLY].filter((a) => /^(catch|pass)/.test(a)),
);
const borneIn = (anim: AnimName, goes: Bears | undefined): boolean =>
	BEARS.has(anim) || (goes?.film !== undefined && PASSED.has(anim));
const STRIDE_LEGS: (keyof Pose)[] = [
	"hipN",
	"kneeN",
	"hipF",
	"kneeF",
	"wide",
	"plant",
	"toe",
	"toeN",
	"toeF",
];
// A pose with its legs on a stride (see Stride).
const strode = (
	q: Pose,
	s: Stride | undefined,
	clock?: LegClock,
	bears?: Bears,
): Pose => {
	if (!s || s.w <= 0) {
		return q;
	}
	const legs =
		bears && BEARS.has(s.anim)
			? bears.q
			: shortSteps(
					legsOnClock(poseNow(s.anim, s.phase), s.anim, s.phase, clock),
					s.anim,
					s.len,
					s.phase,
					0,
					clock,
				);
	const out = { ...q };
	for (const k of STRIDE_LEGS) {
		out[k] = q[k] + (legs[k] - q[k]) * s.w;
	}
	return out;
};
// The pose a blend shows: its move's, itself easing out of the one before.
// (`ownW`: how far he is on steps of his own - see shortSteps.)
// (And, whose it is - `pid` - his own guide hand on a jumper, as it showed:
// not his arm dropped from up over his head to his side in a frame as the
// shot gives way to what comes after.)
const blendPose = (
	f: Blend,
	style?: RunStyle,
	ownW = 0,
	pid?: number,
	// (On no steps of his own: see settleLegs.)
	floor = false,
	// (Each leg on its own steps - see LegClock.)
	clock?: LegClock,
	bears?: Bears,
): Pose => {
	const own = blendOwn(f, style, ownW, pid, clock, bears);
	const g = f.from;
	if (!g || (g.w <= 0 && (g.arms ?? 0) <= 0)) {
		return own;
	}
	// (What he eases out of, worked out once: each blend eases out of the
	// one before, and that out of the one before it - asked for twice at
	// each, a man going from move to move every tenth of a second worked
	// out the ones before twice, four times, eight - tens of milliseconds
	// in a frame.)
	const was = blendPose(g, style, ownW, pid, floor, clock, bears);
	const eased = easedFrom(own, was, g.w, g.arms);
	// (Itself still settling out of a run, his feet stepping into it, as he
	// went on into something else: from there - as he was - not from the two
	// eased together, both feet slid over to it in a frame. A foot still
	// waiting its turn then, where it was on the floor then - see slipped.)
	if (
		g.w > 0 &&
		g.w < 1 &&
		(g.step === true || (!g.paced && stepsOver(g.anim, f.anim))) &&
		!(bears && borneIn(g.anim, bears) && borneIn(f.anim, bears))
	) {
		const ref = standRef(f);
		const p = settleStep(eased, own, was, 1 - g.w, ref, floor);
		if (!f.slip) {
			return p;
		}
		const legs = settleLegs(own, was, 1 - g.w, ref, floor);
		return slipped(p, f.slip, 1 - legs.n.on, 1 - legs.f.on, f.turns ?? [0, 0]);
	}
	return eased;
};
const blendOwn = (
	f: Blend,
	style: RunStyle | undefined,
	ownW: number,
	pid: number | undefined,
	clock: LegClock | undefined,
	bears: Bears | undefined,
): Pose => {
	const borne = bears && borneIn(f.anim, bears) ? bears.q : undefined;
	const waves = f.anim === "guard" ? (bears?.waves ?? 0) : 0;
	const loose = borne && BEARS.has(f.anim) ? armsFree(f) : 0;
	const free =
		borne && loose > 0 ? targetHands(borne, f.anim, f.target) : undefined;
	if (free && waves <= 0 && loose >= 1) {
		return free;
	}
	if (borne && f.dribble !== undefined && bears?.hands) {
		return handled(bears.hands, f, bears.hips, bears.on);
	}
	// (Drawn the other way round, his right leg's picture is his left.)
	const legClock = f.mirror && clock ? ([clock[1], clock[0]] as const) : clock;
	const posedAs0 = posed(
		f.anim,
		f.phase,
		swingsFree(f.anim) ? undefined : f.dribble,
		f.dribbleHand,
		0,
		f.dribbleFrom,
		f.tight,
		f.low,
		f.calm,
		f.flair,
		f.ready,
		f.open,
		f.bounceTo,
		f.lift,
		f.keys,
		f.dribbleBy,
		f.inHand,
	);
	const posedAs = legsOnClock(posedAs0, f.anim, f.phase, legClock);
	const as =
		pid === undefined ? posedAs : guideHand(posedAs, f.anim, f.phase, pid);
	const short = shortSteps(
		legsKept(as, f),
		f.anim,
		f.stepLen,
		f.phase,
		ownW,
		legClock,
	);
	const m0 = strode(f.mirror ? mirror(short) : short, f.stride, clock, bears);
	const m1 = style ? styledRun(m0, f.anim, style) : m0;
	const m = targetHands(
		swingsFree(f.anim) ? dribbleOver(m1, f) : m1,
		f.anim,
		f.dribble === undefined ? f.target : 0,
	);
	const own0 = footDown(f.held ? carried(m, f.anim) : m, f.down ?? 0);
	const own1 =
		PUSH_STEPS.has(f.anim) && f.way !== undefined
			? liftedStep(slanted(own0, f.way), f.way, f.phase)
			: own0;
	const own = style
		? styledStance(own1, f.anim, style, f.dribble !== undefined || !!f.held)
		: own1;
	const all = borne ? borneUnder(own, bears!, f.anim) : own;
	const held = armsHeld(f, bears);
	return free
		? easedFrom(all, free, 0, Math.max((1 - waves) * loose, held))
		: held > 0
			? easedFrom(all, borne!, 0, held)
			: all;
};
// A pose `q` part the way back to what he was (`was`): `w` of the way - his
// arms and shoulders, `arms` of it, if they go on their own time. Any
// sport's.
export const easedFrom = (
	q: Pose,
	was: Pose,
	w: number,
	arms?: number,
): Pose => {
	const p = lerpPose(q, was, w);
	if (arms !== undefined) {
		for (const key of UPPER) {
			p[key] = q[key] + (was[key] - q[key]) * arms;
		}
	}
	return p;
};

// Where he stands, as it starts: its pose at the top of its cycle.
const standRef = (x: {
	anim: AnimName;
	dribble?: number;
	dribbleHand?: Hand;
	target?: number;
	dribbleFrom?: Hand;
	dribbleBy?: DribbleMove;
	tight?: number;
	ready?: number;
	open?: number;
	bounceTo?: BounceSpot;
	lift?: number;
	inHand?: InHand;
	low?: number;
	calm?: number;
	flair?: number;
	mirror?: boolean;
}): Pose => {
	const q = posed(
		x.anim,
		0,
		x.dribble,
		x.dribbleHand,
		x.target,
		x.dribbleFrom,
		x.tight,
		x.low,
		x.calm,
		x.flair,
		x.ready,
		x.open,
		x.bounceTo,
		x.lift,
		undefined,
		x.dribbleBy,
		x.inHand,
	);
	return x.mirror ? mirror(q) : q;
};

// Pulled up out of a run into where he stands, his feet step there - the
// one with furthest to go first, then the other, each up off the floor and
// back down - rather than sliding over to it as the one pose eases into the
// other: `u` of the way (0 to 1), from `was` to `to`.
const SETTLE_FROM = new Set<AnimName>([
	"run",
	"jog",
	"sprint",
	"walk",
	"dribble",
	"dribbleWalk",
	"back",
	"backWalk",
	"slide",
	"shuffle",
	"sideStep",
	"closeout",
	"drift",
	"carry",
]);
// (And from one way of moving his feet in his stance into another - a
// slide into a drop step, say - each foot steps over, not both slid.)
const FOOTWORK = new Set<AnimName>(["shuffle", "back", "slide"]);
// (And standing up out of his stance to stand easy, or back down into it:
// his feet stepped in under him and out again, not slid.)
const STOOD = new Set<AnimName>([
	"easy",
	"hips",
	"stretch",
	"shakeOut",
	"shortsTug",
	"soleWipe",
	"crouch",
]);
// (And setting off from where he stands: his feet step off into his
// strides one and then the other, not both swept round under him - as
// quick as he goes, though, not a settle's slow step.)
const startsOff = (from: AnimName, to: AnimName) =>
	PIVOTS.has(from) && SETTLE_FROM.has(to);
// (From running into shuffling, sliding or backpedalling, or back - stepped
// off into only from all but a standstill, under STEP_OFF_PACE feet a
// second: going, both feet stepped over in a fifth of a second fling his
// legs.)
const SIDEWAYS = new Set<AnimName>([
	"back",
	"backWalk",
	"shuffle",
	"slide",
	"sideStep",
]);
const crossesOver = (from: AnimName, to: AnimName) =>
	(FORWARD.has(from) && SIDEWAYS.has(to)) ||
	(SIDEWAYS.has(from) && FORWARD.has(to));
const STEP_OFF_PACE = 3;
// (The new possession sim's men, from one gait up on their feet into
// another - a walk into a jog, a jog into a backpedal-walk or push steps
// across - over this long, ms: a step or two, his arms and trunk coming
// round to it as his feet do, not thrown over in a sixth of a second.)
const STRIDE_MS = 320;
const STRIDES = new Set<AnimName>([
	"walk",
	"jog",
	"run",
	"sprint",
	"dribble",
	"dribbleWalk",
	"drift",
	"carry",
	"backWalk",
	"sideStep",
]);
const regaits = (from: AnimName, to: AnimName) =>
	from !== to && STRIDES.has(from) && STRIDES.has(to);
// (The new possession sim's men, down into their stance off a run, or up
// out of it onto one - arms out, feet spread, trunk down over them, or back
// up - over this long, ms: a body's pace, not a flinch. And up off the floor
// into whatever he goes on to, low over his first steps: up from bending down
// to a ball there and off with it, too.)
const STANCE_MS = 320;
const LOW_STANCE = new Set<AnimName>(["back", "shuffle", "slide"]);
const dropsIn = (from: AnimName, to: AnimName) =>
	(FORWARD.has(from) && LOW_STANCE.has(to)) ||
	(LOW_STANCE.has(from) && FORWARD.has(to)) ||
	((from === "offFeet" || from === "reel") && to !== from) ||
	(from === "pickup" && STRIDES.has(to));
// (Out of something done where he stands, his feet are where it left them -
// see legsKept.)
// (One gone back into his stance at its end: something done, held, and
// then come out of.)
const actBack = (anim: AnimName) => {
	const a = ANIMS[anim];
	return PIVOTS.has(anim) && a.kind === "act" && a.keys.length >= 3;
};
const stepsOver = (from: AnimName, to: AnimName) =>
	(PIVOTS.has(to) && SETTLE_FROM.has(from)) ||
	(PIVOTS.has(to) && actBack(from)) ||
	(FOOTWORK.has(from) && FOOTWORK.has(to)) ||
	(PIVOTS.has(from) && PIVOTS.has(to) && STOOD.has(from) !== STOOD.has(to)) ||
	startsOff(from, to);
// (Stood easy, his hands go to his hips or his knees, and back, in no
// hurry either: as long as a step over.)
const slowOver = (from: AnimName, to: AnimName) =>
	(stepsOver(from, to) && !startsOff(from, to)) ||
	(STOOD.has(from) && STOOD.has(to));
const SETTLE_HIP = 14;
const SETTLE_KNEE = 30;
// (A full step for a leg this far from where it is going - degrees at the
// hip, half that again of its knee, and his feet's spread at so many a
// foot.)
const SETTLE_FULL = 30;
const SETTLE_SPREAD = 40;
// Each step's share of the way, overlapping - or, on no steps of his own
// (`floor`), the one and then the other: not both up off the floor at once
// over the middle of it, a hop, his hips let down onto whichever foot is
// lower as both are up. (On steps of his own his feet are where they are
// planned, and his hips over them - see reachFeet.)
const SETTLE_STEP = 0.6;
const SETTLE_STEP_FLOOR = 0.5;
// Two legs this near to as far to go (degrees, see settleLegs) go over
// from the one first to the other first gradually.
const SETTLE_TIE = 6;
// (One foot this much higher than the other - in legs' lengths, about - is
// up off the floor.)
const SETTLE_UP = 0.12;
// (Stepping over only on his feet: not off them, up in the air - though
// rolled up onto his toes is on them. Going up, as much less of it as he is
// up through that much either side - not let go in a frame on the way up.)
const SETTLE_AIR = 0.25;
const SETTLE_AIR_EASE = 0.13;
const groundedAt = (z: number) =>
	1 - smooth01((z - SETTLE_AIR + SETTLE_AIR_EASE) / (2 * SETTLE_AIR_EASE));
type SettleLeg = { on: number; up: number };
const settleLegs = (
	to: Pose,
	was: Pose,
	u: number,
	// (Which goes first, reckoned against where he stands at the start of
	// it - not the stand's own breathing, which would have them swap over
	// halfway.)
	toRef: Pose = to,
	floor = false,
): { n: SettleLeg; f: SettleLeg } => {
	const share = floor ? SETTLE_STEP_FLOOR : SETTLE_STEP;
	const away = (q: Pose) => {
		const spread = Math.abs(was.wide - q.wide) * SETTLE_SPREAD;
		return [
			Math.abs(was.hipN - q.hipN) +
				0.5 * Math.abs(was.kneeN - q.kneeN) +
				spread,
			Math.abs(was.hipF - q.hipF) +
				0.5 * Math.abs(was.kneeF - q.kneeF) +
				spread,
		] as const;
	};
	const [dn, df] = away(to);
	const [rn, rf] = toRef === to ? [dn, df] : away(toRef);
	// (Each leg gets there only while it is up: not slid the rest of the
	// way once it is down again. And at a step's own pace over its share of
	// the time, getting going and slowing to land - not of a way there that
	// is itself eased in and out, quickest just as the one lands and the
	// other goes: a foot flung most of the way over in a frame or two.)
	const gone = blendEased(1 - u);
	const leg = (d: number, from: number) => {
		const v = clamp01((gone - from) / share);
		return {
			on: smooth01(v),
			up: Math.sin(Math.PI * v) * Math.min(1, d / SETTLE_FULL),
		};
	};
	// The foot already up off the floor first - then the one he stands on,
	// or (both down) the one with furthest to go.
	const wasFlex = flexOf(was);
	const RAD = Math.PI / 180;
	const lift = (hip: number, knee: number) =>
		-Math.cos((hip + wasFlex) * RAD) - Math.cos((hip + wasFlex - knee) * RAD);
	const up = lift(was.hipN, was.kneeN) - lift(was.hipF, was.kneeF);
	// (How surely the near one goes first: the foot that is up, the more
	// clearly up it is - eased over into the one with furthest to go as
	// both come down, not switched from one frame to the next.)
	// (Near enough the same way to go, neither leg first outright - eased
	// from the one to the other, not switched as the two pass by a hair.)
	const byFar = smooth01((rn - rf) / SETTLE_TIE + 0.5);
	const lifted = Math.min(1, Math.abs(up) / SETTLE_UP);
	const first = byFar + ((up > 0 ? 1 : 0) - byFar) * lifted;
	return {
		n: leg(dn, (1 - first) * (1 - share)),
		f: leg(df, first * (1 - share)),
	};
};
export const settleStep = (
	p: Pose,
	to: Pose,
	was: Pose,
	u: number,
	toRef: Pose = to,
	floor = false,
): Pose => {
	const { n, f } = settleLegs(to, was, u, toRef, floor);
	const wasFlex = flexOf(was);
	const toFlex = flexOf(to);
	const at = (a: number, b: number, w: number) => a + (b - a) * w;
	const wN = at(was.wide + was.wideN, to.wide + to.wideN, n.on);
	const wF = at(was.wide + was.wideF, to.wide + to.wideF, f.on);
	// His hips go from as high as the one had them to as high as the other
	// does as his first foot steps over, the foot still waiting bent (or
	// straightened) under him as they go to stay on the floor: not left
	// standing him up as high as before till its own turn - the foot that
	// stepped over come down short of the floor, then dropped onto it, his
	// hips with it, the moment the other comes up.
	// (On steps of his own, his hips are over his planned feet anyway - see
	// reachFeet: the legs only eased over as they were.)
	const wasN = floor
		? legDown(was.hipN + wasFlex, was.kneeN, was.wide + was.wideN)
		: 0;
	const wasF = floor
		? legDown(was.hipF + wasFlex, was.kneeF, was.wide + was.wideF)
		: 0;
	const by = floor
		? (Math.max(
				legDown(to.hipN + toFlex, to.kneeN, to.wide + to.wideN),
				legDown(to.hipF + toFlex, to.kneeF, to.wide + to.wideF),
			) -
				Math.max(wasN, wasF)) *
			Math.max(n.on, f.on)
		: 0;
	const kept = (
		hip: number,
		knee: number,
		wide: number,
		from: number,
		on: number,
	): [number, number] => {
		if (!floor || on >= 1) {
			return [hip, knee];
		}
		const now = legDown(hip, knee, wide);
		const want = now + (from + by - now) * (1 - on);
		return Math.abs(want - now) < 1e-4
			? [hip, knee]
			: legReachTo(hip, knee, wide, want);
	};
	const [hN, kN] = kept(
		at(was.hipN + wasFlex, to.hipN + toFlex, n.on),
		at(was.kneeN, to.kneeN, n.on),
		wN,
		wasN,
		n.on,
	);
	const [hF, kF] = kept(
		at(was.hipF + wasFlex, to.hipF + toFlex, f.on),
		at(was.kneeF, to.kneeF, f.on),
		wF,
		wasF,
		f.on,
	);
	// (His hips' bend over his feet goes with each leg as it steps, not
	// with both at once - which would slide the one still down.)
	return {
		...p,
		plant: 0,
		hipN: hN + SETTLE_HIP * n.up,
		kneeN: kN + SETTLE_KNEE * n.up,
		toeN: at(was.toeN, to.toeN, n.on),
		wideN: wN - p.wide,
		hipF: hF + SETTLE_HIP * f.up,
		kneeF: kF + SETTLE_KNEE * f.up,
		toeF: at(was.toeF, to.toeF, f.on),
		wideF: wF - p.wide,
	};
};

// At the end of something he does where he stands - a pass stepped into,
// say - his feet stay where it had them: back under him after, a foot at a
// time as he settles into what comes next (see actBack), not both slid
// back over the floor at once as it ends.
const LEG_KEYS: (keyof Pose)[] = [
	"hipN",
	"hipF",
	"kneeN",
	"kneeF",
	"toeN",
	"toeF",
	"wide",
	"wideN",
	"wideF",
];
const legsKept = (
	q: Pose,
	x: {
		anim: AnimName;
		phase: number;
		dribble?: number;
		dribbleHand?: Hand;
		target?: number;
		dribbleFrom?: Hand;
		dribbleBy?: DribbleMove;
		tight?: number;
		ready?: number;
		open?: number;
		bounceTo?: BounceSpot;
		lift?: number;
		inHand?: InHand;
		low?: number;
		calm?: number;
		flair?: number;
	},
): Pose => {
	const a = ANIMS[x.anim];
	if (!actBack(x.anim) || a.kind !== "act") {
		return q;
	}
	const k0 = a.keys.at(-2)![0];
	if (x.phase <= k0 || k0 >= 1) {
		return q;
	}
	const was = posed(
		x.anim,
		k0,
		x.dribble,
		x.dribbleHand,
		x.target,
		x.dribbleFrom,
		x.tight,
		x.low,
		x.calm,
		x.flair,
		x.ready,
		x.open,
		x.bounceTo,
		x.lift,
		undefined,
		x.dribbleBy,
		x.inHand,
	);
	const out = { ...q };
	for (const k of LEG_KEYS) {
		out[k] = was[k];
	}
	return out;
};

// Getting going hard he drives into it - leaning on into his first steps,
// his arms pumping - and pulling up hard he sits down into it, his hips
// back and down over bent knees, his chest still out over them. (His arms
// left be with the ball in them, or on it.) As men in motion capture do
// (CMU 78, trials 25, 32 and 33): pulling up, his hips down to three
// quarters of their height, not leant back. Getting going, the capture's
// men bent 45 to 60 degrees over their first steps from a stand - NBA
// players getting going in a game, off broadcast film with the camera
// solved off the painted lines, no more than 35 to 40, and that from the
// 22 to 28 they run at (see GAITS.run): leant into it a little more, not
// folded over.
const DRIVE_LEAN = 16;
const BRACE_LEAN = 3;
const driveLean = (d: number) => (d < 0 ? BRACE_LEAN : DRIVE_LEAN) * d;
// Maximum extra knee bend when pulling up (degrees).
const BRACE_SINK = 24;
const DRIVE_PUMP = 0.45;
const DRIVE_ELBOW = 12;
// Keep the ankle's forward position as the knee folds. All court rigs
// share the thigh/shin ratio, so the angles are independent of height.
const braceLeg = (hip: number, knee: number, sink: number) => {
	if (sink <= 0) {
		return { hip, knee };
	}
	const rad = Math.PI / 180;
	const { thigh, shin } = TYPICAL;
	const forward =
		thigh * Math.sin(hip * rad) + shin * Math.sin((hip - knee) * rad);
	const down =
		thigh * Math.cos(hip * rad) + shin * Math.cos((hip - knee) * rad);
	if (down <= 0) {
		return { hip, knee };
	}
	// A trailing foot may already be near full horizontal reach. Limit
	// the sink before the leg folds level with the hip. Retain at least
	// half the existing vertical distance to avoid a singular joint.
	const square = thigh * thigh + shin * shin;
	const cross = 2 * thigh * shin;
	let bend = Math.min(180, knee + sink) * rad;
	let height2 = square + cross * Math.cos(bend) - forward * forward;
	const minimum = 0.25 * down * down;
	if (height2 < minimum) {
		height2 = minimum;
		const cosine = (height2 + forward * forward - square) / cross;
		bend = Math.acos(Math.max(-1, Math.min(1, cosine)));
	}
	const line = Math.atan2(forward, Math.sqrt(height2));
	const offset = Math.atan2(
		shin * Math.sin(bend),
		thigh + shin * Math.cos(bend),
	);
	return { hip: (line + offset) / rad, knee: bend / rad };
};

export const driven = (
	p: Pose,
	d: number,
	arms: boolean,
	// (How far up each leg is, stepping over into his next move - see
	// settleLegs: a leg coming up and down again takes none of the sink, or
	// the foot coming down drops onto the floor in a frame.)
	up?: readonly [number, number],
): Pose => {
	if (d < 0) {
		const sink = -BRACE_SINK * d;
		const near = braceLeg(p.hipN, p.kneeN, sink * (1 - (up?.[0] ?? 0)));
		const far = braceLeg(p.hipF, p.kneeF, sink * (1 - (up?.[1] ?? 0)));
		return {
			...p,
			lean: p.lean + driveLean(d),
			hipN: near.hip,
			kneeN: near.knee,
			hipF: far.hip,
			kneeF: far.knee,
		};
	}
	if (!arms) {
		return { ...p, lean: p.lean + driveLean(d) };
	}
	const mid = (p.shN + p.shF) / 2;
	const k = 1 + DRIVE_PUMP * d;
	return {
		...p,
		lean: p.lean + driveLean(d),
		shN: mid + (p.shN - mid) * k,
		shF: mid + (p.shF - mid) * k,
		elN: p.elN + DRIVE_ELBOW * d,
		elF: p.elF + DRIVE_ELBOW * d,
	};
};

// CONTACT, SEEN. Two men of the two teams coming together hard - a screen
// run into, a drive into a body, a box-out met, a closeout into a man -
// each gives with it: rocked back off the other, quick, and back over his
// feet (see overFeet in poses.ts) a moment later. Worked out from where
// they go, the same for anybody coming together whatever brought it about:
// touching (JOLT_GAP, middle to middle), the two closing on each other at
// JOLT_CLOSE a second and more (feet) - all of it at JOLT_FULL - this
// many degrees at the most, in over JOLT_IN ms and out over JOLT_OUT.
const JOLT_GAP = 1.75;
const JOLT_CLOSE = 3.5;
const JOLT_FULL = 11;
const JOLT_DEG = 12;
const JOLT_IN = 90;
const JOLT_OUT = 380;
// (Looked for every JOLT_DT ms.)
const JOLT_DT = 50;
// (Found a stretch of the game at a time - JOLT_CHUNK ms - every pair of
// them the once, and kept for the last JOLT_KEEP stretches looked at: a
// picture goes on through the game, but a look at one man at a time over
// all of it - the director's tests - goes back over the same stretches for
// each. A stretch is a few hundred bytes to a few kilobytes.)
const JOLT_CHUNK = 2000;
const JOLT_KEEP = 600;
type Jolt = {
	t: number;
	a: number;
	b: number;
	ux: number;
	uy: number;
	k: number;
};
const contacts = new WeakMap<CourtTimeline, Map<number, Jolt[]>>();
const joltsIn = (tl: CourtTimeline, c: number): Jolt[] => {
	let byC = contacts.get(tl);
	if (!byC) {
		byC = new Map();
		contacts.set(tl, byC);
	}
	const kept = byC.get(c);
	if (kept) {
		// (Looked at again: the last to go.)
		byC.delete(c);
		byC.set(c, kept);
		return kept;
	}
	const men = [...tl.tracks.values()].filter((tr) => tr.pid >= 0);
	const t0 = c * JOLT_CHUNK;
	// Where each is, on the floor, every JOLT_DT ms, from a little before
	// the stretch to its end: sample i at t0 + (i - pad) JOLT_DT.
	const pad = 2;
	const n = JOLT_CHUNK / JOLT_DT + pad - 1;
	const at = men.map((tr) => {
		const out: (Pt | undefined)[] = [];
		for (let i = 0; i <= n; i++) {
			const u = t0 + (i - pad) * JOLT_DT;
			const si = lastFirst(tr.shown, u);
			out.push(si >= 0 && tr.shown[si]![1] ? spotAt(tr, u, false) : undefined);
		}
		return out;
	});
	const jolts: Jolt[] = [];
	for (let i = 0; i < men.length; i++) {
		for (let j = i + 1; j < men.length; j++) {
			if (men[i]!.team === men[j]!.team) {
				continue;
			}
			const A = at[i]!;
			const B = at[j]!;
			const gap = (q: number) => {
				const p = A[q];
				const r = B[q];
				return p && r ? Math.hypot(p.x - r.x, p.y - r.y) : undefined;
			};
			// Coming together hard, in this stretch (each once: here only).
			for (let q = 2; q <= n; q++) {
				const d = gap(q);
				const d1 = gap(q - 1);
				const d2 = gap(q - 2);
				if (
					d === undefined ||
					d1 === undefined ||
					d2 === undefined ||
					!(d < JOLT_GAP && d1 >= JOLT_GAP)
				) {
					continue;
				}
				const close = ((d2 - d) * 1000) / (2 * JOLT_DT);
				if (close < JOLT_CLOSE) {
					continue;
				}
				const p = A[q]!;
				const r = B[q]!;
				jolts.push({
					t: t0 + (q - pad) * JOLT_DT,
					a: men[i]!.pid,
					b: men[j]!.pid,
					ux: (p.x - r.x) / (d || 1),
					uy: (p.y - r.y) / (d || 1),
					k: Math.min(close, JOLT_FULL) / JOLT_FULL,
				});
			}
		}
	}
	keepIn(byC, c, jolts, JOLT_KEEP);
	return jolts;
};
// Normalized collision impulse only. A slow post lean or an earlier
// possession must not register as a hit while the shooter is in the air.
export const finishImpactAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	yaw: number,
	gather: number,
): [number, number] | undefined => {
	const [x, y] = impactVector(tl, tr, t, gather);
	if (x === 0 && y === 0) {
		return undefined;
	}
	const c = Math.cos(yaw);
	const s = Math.sin(yaw);
	return [x * c + y * s, x * s - y * c];
};

const NO_IMPACT = [0, 0] as const;
const impactVector = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	impactSince = -Infinity,
): readonly [number, number] => {
	let jx = 0;
	let jy = 0;
	const c1 = Math.floor(t / JOLT_CHUNK);
	const c0 = Math.floor((t - JOLT_IN - JOLT_OUT) / JOLT_CHUNK);
	for (let c = c0; c <= c1; c++) {
		for (const j of joltsIn(tl, c)) {
			const since = t - j.t;
			if (
				(j.a !== tr.pid && j.b !== tr.pid) ||
				j.t < impactSince ||
				since < 0 ||
				since >= JOLT_IN + JOLT_OUT
			) {
				continue;
			}
			const e =
				since < JOLT_IN
					? smooth01(since / JOLT_IN)
					: 1 - smooth01((since - JOLT_IN) / JOLT_OUT);
			// (Pushed back off him: the way from him to me.)
			const s = j.a === tr.pid ? 1 : -1;
			jx += j.ux * s * j.k * e;
			jy += j.uy * s * j.k * e;
		}
	}
	const m = Math.hypot(jx, jy);
	if (m > 1) {
		jx /= m;
		jy /= m;
	}
	return m === 0 ? NO_IMPACT : [jx, jy];
};

export const joltAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	yaw: number,
): [number, number] | undefined => {
	const [jx, jy] = impactVector(tl, tr, t);
	const wx = JOLT_DEG * jx;
	const wy = JOLT_DEG * jy;
	if (Math.abs(wx) < 0.05 && Math.abs(wy) < 0.05) {
		return undefined;
	}
	const fx = Math.cos(yaw);
	const fy = Math.sin(yaw);
	// (Over to his left: (sin, -cos) of the way he faces - see toBody.)
	return [wx * fx + wy * fy, wx * fy - wy * fx];
};

// UP AGAINST A MAN, HIS WEIGHT ON HIM (see press.ts): two men of the two
// teams near enough to touch, and at it - boxing out, posting up, a screen
// and the man run into it (PUSH); a man and the man on his hip, going the
// same way (RIDE_PACE, one past the other, feet a second), with the ball or
// without it - a cutter ridden through the lane, two after the same spot;
// or any two stood up against each other (STOOD_PACE) - each tipped over
// his feet onto the other till their bodies meet. Worked out every
// ROOM_STEP from the two as they are bare at it (see bareAtStep), each step
// the mean of it and those either side, and eased between, as his room off
// the men round him is (see roomAt) - the weight coming on as they come
// together, never in a frame.
//
// (Not up in the air, down on the floor, or with a hand at the ball: see
// ballFree. Nor with the ball dead.)
const PRESS_NEAR = 2.7;
// (Two men stood up against each other, not at it as such: this near, to
// this much further.)
const STOOD_NEAR = 1.7;
const STOOD_EASE = 0.4;
const STOOD_PACE = 3;
const POST_REACH = 0.6;
const RIDE_PACE = 3.5;
// (At it as such: all of it up to this much quicker one than the other,
// feet a second, none of it by that much more again - run into, he is up
// against him till one of them goes on by.)
const PRESS_PACE = 7;
// (Nobody over further than this, in between two of them, degrees.)
const PRESS_MOST = 14;
const PRESS_DOWN =
	/^(fall|takeCharge|chargeDown|offFeet|sit|hurt|kneel|chair|helpUp)/;
// (How far he is tipped, degrees, across the floor; the way to the man, as
// long as how much he is up against him.)
type Press = readonly [number, number, number, number];
const NO_PRESS: Press = [0, 0, 0, 0];
const pressSteps = new WeakMap<
	CourtTimeline,
	Map<number, ReadonlyMap<number, Press>>
>();
const NOBODY_PRESSED: ReadonlyMap<number, Press> = new Map();
const pressBodies = new WeakMap<CourtTimeline, Map<number, Body>>();
// (His own height: his hips and shoulders, and his weight on a man, as
// high as they are.)
const pressBody = (tl: CourtTimeline, pid: number): Body => {
	const inches = tl.gaits?.get(pid)?.inches;
	if (inches === undefined) {
		return TYPICAL;
	}
	let of = pressBodies.get(tl);
	if (!of) {
		of = new Map();
		pressBodies.set(tl, of);
	}
	let b = of.get(pid);
	if (!b) {
		b = bodyOf(inches);
		of.set(pid, b);
	}
	return b;
};
// His body at a step.
const pressTorso = (tl: CourtTimeline, tr: Track, b: Bare): Torso => {
	if (!b.torso) {
		// (A typical man's bones as he is posed, worked out already for his
		// arms - see bareSkeleton - as much bigger as he is.)
		const { st } = b;
		const body = pressBody(tl, tr.pid);
		const sk = bareSkeleton(b);
		const k = body.H / TYPICAL.H;
		const at = (p: V3) =>
			bodyPoint(st, k === 1 ? p : { f: p.f * k, s: p.s * k, u: p.u * k });
		const across = (l: Limb, r: Limb): [number, number] => {
			const L = bodyPoint(st, l.root);
			const R = bodyPoint(st, r.root);
			const n = Math.hypot(L.x - R.x, L.y - R.y);
			return n < 1e-6
				? [Math.sin(st.yaw), -Math.cos(st.yaw)]
				: [(L.x - R.x) / n, (L.y - R.y) / n];
		};
		b.torso = torsoShape(
			at(sk.pelvis),
			at(sk.chest),
			across(sk.legL, sk.legR),
			across(sk.armL, sk.armR),
			at(sk.head),
			body,
			0,
		);
	}
	return b.torso;
};
const pressStep = (
	tl: CourtTimeline,
	h: number,
): ReadonlyMap<number, Press> => {
	let steps = pressSteps.get(tl);
	if (!steps) {
		steps = new Map();
		pressSteps.set(tl, steps);
	}
	let r = steps.get(h);
	if (!r) {
		r = pressNow(tl, h);
		keepIn(steps, h, r, FRONT_KEPT);
	}
	return r;
};
const pressNow = (tl: CourtTimeline, h: number): ReadonlyMap<number, Press> => {
	const men = stoodAtStep(tl, h).filter((m) => m.tr.pid >= 0);
	let out: Map<number, [number, number, number, number]> | undefined;
	let still: boolean | undefined;
	const pace = (tr: Track): Pt => {
		whereAt(tr, h - ROOM_STEP / 2);
		const x = wX;
		const y = wY;
		whereAt(tr, h + ROOM_STEP / 2);
		return {
			x: ((wX - x) * 1000) / ROOM_STEP,
			y: ((wY - y) * 1000) / ROOM_STEP,
		};
	};
	const add = (pid: number, x: number, y: number, onX: number, onY: number) => {
		out ??= new Map();
		let p = out.get(pid);
		if (!p) {
			p = [0, 0, 0, 0];
			out.set(pid, p);
		}
		p[0] += x;
		p[1] += y;
		p[2] += onX;
		p[3] += onY;
	};
	for (let i = 0; i < men.length; i++) {
		for (let j = i + 1; j < men.length; j++) {
			const a = men[i]!;
			const b = men[j]!;
			const dx = b.x - a.x;
			const dy = b.y - a.y;
			const d2 = dx * dx + dy * dy;
			if (
				a.tr.team === b.tr.team ||
				d2 >= PRESS_NEAR * PRESS_NEAR ||
				d2 < 1e-4
			) {
				continue;
			}
			still ??= stoppageAt(tl, h) !== undefined;
			if (still) {
				return NOBODY_PRESSED;
			}
			const d = Math.sqrt(d2);
			const va = pace(a.tr);
			const vb = pace(b.tr);
			const past = Math.hypot(va.x - vb.x, va.y - vb.y);
			if (past >= PRESS_PACE * 2) {
				continue;
			}
			const A = bareAtStep(tl, a.tr, h);
			const B = bareAtStep(tl, b.tr, h);
			if (
				A.st.z > TUCK_AIR ||
				B.st.z > TUCK_AIR ||
				EMBRACES.has(A.st.anim) ||
				EMBRACES.has(B.st.anim) ||
				PRESS_DOWN.test(A.st.anim) ||
				PRESS_DOWN.test(B.st.anim)
			) {
				continue;
			}
			const ka = PUSH[A.st.anim];
			const kb = PUSH[B.st.anim];
			// How much they are up against each other at all.
			let w = 0;
			if (ka !== undefined || kb !== undefined) {
				w = 1 - smooth01(past / PRESS_PACE - 1);
			} else {
				const quick = Math.max(Math.hypot(va.x, va.y), Math.hypot(vb.x, vb.y));
				const ride = 1 - smooth01(past / RIDE_PACE - 1);
				// (Posted up, his man has a body on him from further off.)
				const post =
					ride > 0 ? Math.max(postedAt(tl, a.tr, h), postedAt(tl, b.tr, h)) : 0;
				w =
					Math.max(ride, 1 - smooth01(quick / STOOD_PACE - 1)) *
					(1 - smooth01((d - STOOD_NEAR - POST_REACH * post) / STOOD_EASE));
			}
			w *= Math.min(ballFree(a.tr, h), ballFree(b.tr, h));
			if (w < 0.02) {
				continue;
			}
			const ux = dx / d;
			const uy = dy / d;
			const meet = degreesToMeet(
				pressTorso(tl, a.tr, A),
				pressTorso(tl, b.tr, B),
				ux,
				uy,
				a.tr.pid < b.tr.pid ? 1 : -1,
			);
			const need = meet.along;
			const lean = leanOnto(need) * w;
			const on = need > 0 ? lean / need : w;
			const share = (ka ?? 0.7) / ((ka ?? 0.7) + (kb ?? 0.7));
			const by = (meet.aside * on) / 2;
			add(
				a.tr.pid,
				ux * lean * share - uy * by,
				uy * lean * share + ux * by,
				ux * on,
				uy * on,
			);
			add(
				b.tr.pid,
				-ux * lean * (1 - share) + uy * by,
				-uy * lean * (1 - share) - ux * by,
				-ux * on,
				-uy * on,
			);
		}
	}
	if (!out) {
		return NOBODY_PRESSED;
	}
	for (const p of out.values()) {
		const over = Math.hypot(p[0], p[1]) / PRESS_MOST;
		if (over > 1) {
			p[0] /= over;
			p[1] /= over;
		}
		const all = Math.hypot(p[2], p[3]);
		if (all > 1) {
			p[2] /= all;
			p[3] /= all;
		}
	}
	return out;
};
// At a step: the mean of it and those either side. (None, up against
// nobody.)
const pressMean = (
	tl: CourtTimeline,
	pid: number,
	h: number,
): Press | undefined => {
	const a = pressStep(tl, h - ROOM_STEP).get(pid);
	const b = pressStep(tl, h).get(pid);
	const c = pressStep(tl, h + ROOM_STEP).get(pid);
	if (!a && !b && !c) {
		return undefined;
	}
	const of = (i: 0 | 1 | 2 | 3) =>
		((a ?? NO_PRESS)[i] + (b ?? NO_PRESS)[i] + (c ?? NO_PRESS)[i]) / 3;
	return [of(0), of(1), of(2), of(3)];
};
const pressAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): Press | undefined => {
	const g = stepOf(t);
	const a = pressMean(tl, pid, g - ROOM_STEP);
	const b = pressMean(tl, pid, g);
	const c = pressMean(tl, pid, g + ROOM_STEP);
	const d = pressMean(tl, pid, g + 2 * ROOM_STEP);
	if (!a && !b && !c && !d) {
		return undefined;
	}
	const u = (t - g) / ROOM_STEP;
	const of = (i: 0 | 1 | 2 | 3) =>
		curveThrough(
			(a ?? NO_PRESS)[i],
			(b ?? NO_PRESS)[i],
			(c ?? NO_PRESS)[i],
			(d ?? NO_PRESS)[i],
			u,
		);
	return [of(0), of(1), of(2), of(3)];
};
// A HAND ON THE MAN HE IS NEAR (see feel.ts): each man with a man of theirs
// within an arm of him (FEEL_NEAR), the two of them going much the same way
// (FEEL_PAST, feet a second one past the other) and he no faster than he can
// keep a hand on anybody (FEEL_PACE), has one on him - a man on defense more
// often than not, the other as often as he has a spot to keep (FEEL_SHARE) -
// and has it there for a while (FEEL_WHILE). With his arms his own only:
// not at the ball, up in the air, or saying something; the man guarding the
// ball, whose hands are his work on it (see moves/onBall.ts), less often and
// only right up on him (FEEL_ON) - but on a man backing him down. Worked out every ROOM_STEP from where the men are
// at it, the mean of five of them - a hand is a third of a second getting
// there, and coming off - and eased between.
const FEEL_NEAR = [2.9, 3.7] as const;
const FEEL_PAST = [5.5, 10.5] as const;
const FEEL_PACE = [9, 14] as const;
const FEEL_WHILE = 3200;
const FEEL_FROM = [0.3, 0.5] as const;
const FEEL_SHARE = { defense: 0.93, offense: 0.5 };
// (Of two men, one with his back to the other can't: the one behind him
// does - as many of them as of the men on defense. From this far round,
// degrees.)
const FEEL_BACK = [110, 150] as const;
const FEEL_ON = { near: [2.3, 3.1] as const, share: 0.7 };
// (Right up on him - run into, going round him - a hand is on him the quicker
// they go by: this much more of FEEL_PAST, from this near.)
const FEEL_UP = 3.5;
const FEEL_UP_NEAR = [1.8, 2.8] as const;
// (Up on each other, both of his on him this often.)
const FEEL_BOTH = 0.35;
// (A man already in at his shoulder leaves the arm nowhere to go: none of it by
// this near his shoulder - so far out to its side and ahead of him, feet - all
// of it from this far.)
const FEEL_IN = [0.7, 1.15] as const;
const SHOULDER = { s: 0.7, f: 0.3 };
const FEEL_SPAN = 3;
const feelSteps = new WeakMap<
	CourtTimeline,
	Together<ReadonlyMap<number, readonly Feel[]>>
>();
const NOBODY_FELT: ReadonlyMap<number, readonly Feel[]> = new Map();
// (On him or not: a hand held halfway to a man is on nobody.)
const onto = (w: number): number =>
	smooth01((w - FEEL_FROM[0]) / (FEEL_FROM[1] - FEEL_FROM[0]));
const feelNow = (
	tl: CourtTimeline,
	h: number,
): ReadonlyMap<number, readonly Feel[]> => {
	const men = stoodAtStep(tl, h).filter((m) => m.tr.pid >= 0);
	let out: Map<number, Feel[]> | undefined;
	let still: boolean | undefined;
	const pace = (tr: Track): Pt => {
		whereAt(tr, h - ROOM_STEP / 2);
		const x = wX;
		const y = wY;
		whereAt(tr, h + ROOM_STEP / 2);
		return {
			x: ((wX - x) * 1000) / ROOM_STEP,
			y: ((wY - y) * 1000) / ROOM_STEP,
		};
	};
	for (const me of men) {
		let mine: { q: Stood; d: number }[] | undefined;
		for (const q of men) {
			if (q.tr.team === me.tr.team) {
				continue;
			}
			const d = Math.hypot(q.x - me.x, q.y - me.y);
			if (d < FEEL_NEAR[1] && d > 0.01) {
				(mine ??= []).push({ q, d });
			}
		}
		if (!mine) {
			continue;
		}
		still ??= stoppageAt(tl, h) !== undefined;
		if (still) {
			return NOBODY_FELT;
		}
		const v = pace(me.tr);
		const go = falls(Math.hypot(v.x, v.y), FEEL_PACE);
		if (go <= 0) {
			continue;
		}
		const { st } = bareAtStep(tl, me.tr, h);
		if (
			!FEELS.has(st.anim) ||
			!armsFree(st) ||
			st.target !== undefined ||
			st.z > TUCK_AIR
		) {
			continue;
		}
		const free = go * ballFree(me.tr, h);
		if (free <= 0) {
			continue;
		}
		const guards = guardsBall(tl, me.tr, h);
		const share =
			offenseAt(tl, h) === me.tr.team ? FEEL_SHARE.offense : FEEL_SHARE.defense;
		// (Each arm on the one man it is most for.)
		let R: Feel | undefined;
		let L: Feel | undefined;
		for (const { q, d } of mine) {
			// (The two of them, for this while.)
			const two = me.tr.pid * 1.37 + q.tr.pid * 0.61;
			const i = Math.floor(h / FEEL_WHILE + hash01(two, 3.1));
			const draw = hash01(two + i, 11.7);
			if (draw >= FEEL_SHARE.defense) {
				continue;
			}
			const his = bareAtStep(tl, q.tr, h).st;
			const way = Math.atan2(q.y - me.y, q.x - me.x);
			const turned = Math.cos(his.yaw - way);
			if (
				draw >=
				share +
					(FEEL_SHARE.defense - share) *
						(1 - falls(180 - (Math.acos(turned) * 180) / Math.PI, FEEL_BACK))
			) {
				continue;
			}
			const u = pace(q.tr);
			let w =
				free *
				falls(d, FEEL_NEAR) *
				falls(
					Math.hypot(u.x - v.x, u.y - v.y) - FEEL_UP * falls(d, FEEL_UP_NEAR),
					FEEL_PAST,
				);
			if (guards > 0 && w > 0) {
				const on = draw < FEEL_ON.share ? falls(d, FEEL_ON.near) : 0;
				w *= 1 - guards * (1 - Math.max(on, postedAt(tl, q.tr, h)));
			}
			if (w <= FEEL_FROM[0] || his.z > TUCK_AIR) {
				continue;
			}
			let deg = ((st.yaw - way) * 180) / Math.PI;
			deg -= 360 * Math.round(deg / 360);
			const [r, l] = whichArm(
				deg,
				2 * hash01(two, 5.3) - 1,
				d < FEEL_NEAR[0] && hash01(two + i, 23.9) < FEEL_BOTH ? 1 : 0,
			);
			// (His left is s, -c: see bodyPoint.)
			const room = (side: 1 | -1) => {
				const c = Math.cos(st.yaw);
				const s = Math.sin(st.yaw);
				return (
					1 -
					falls(
						Math.hypot(
							me.x + c * SHOULDER.f + side * s * SHOULDER.s - q.x,
							me.y + s * SHOULDER.f - side * c * SHOULDER.s - q.y,
						),
						FEEL_IN,
					)
				);
			};
			const f: Feel = {
				pid: q.tr.pid,
				R: onto(w * r) * room(-1),
				L: onto(w * l) * room(1),
				up: hash01(two, 7.7),
				round: 2 * hash01(two, 9.1) - 1,
			};
			if (f.R > (R?.R ?? 0.02)) {
				R = f;
			}
			if (f.L > (L?.L ?? 0.02)) {
				L = f;
			}
		}
		if (R || L) {
			(out ??= new Map()).set(
				me.tr.pid,
				R === L
					? [R!]
					: [...(R ? [{ ...R, L: 0 }] : []), ...(L ? [{ ...L, R: 0 }] : [])],
			);
		}
	}
	return out ?? NOBODY_FELT;
};
const feelStep = (tl: CourtTimeline, h: number) => {
	const steps = together(feelSteps, tl);
	let r = steps.get(h);
	if (!r) {
		r = feelNow(tl, h);
		keepIn(steps, h, r, STEPS_KEPT);
	}
	return r;
};
// Whom he has a hand on at `t`, and how much of which: none, nobody.
export const feelsAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): readonly Feel[] | undefined => {
	const g = stepOf(t);
	const u = (t - g) / ROOM_STEP;
	// (How much each step counts: the mean of FEEL_SPAN either side at each of
	// the four steps round it, and the curve through those.)
	const n = 2 * FEEL_SPAN + 1;
	const c = [
		curveThrough(1, 0, 0, 0, u) / n,
		curveThrough(0, 1, 0, 0, u) / n,
		curveThrough(0, 0, 1, 0, u) / n,
		curveThrough(0, 0, 0, 1, u) / n,
	];
	let out: { -readonly [K in keyof Feel]: Feel[K] }[] | undefined;
	for (let k = -1 - FEEL_SPAN; k <= 2 + FEEL_SPAN; k++) {
		const at = feelStep(tl, g + k * ROOM_STEP).get(pid);
		if (!at) {
			continue;
		}
		let by = 0;
		for (let j = 0; j < 4; j++) {
			if (Math.abs(k - (j - 1)) <= FEEL_SPAN) {
				by += c[j]!;
			}
		}
		for (const f of at) {
			out ??= [];
			const o = out.find((x) => x.pid === f.pid);
			if (o) {
				o.R += f.R * by;
				o.L += f.L * by;
			} else {
				out.push({ ...f, R: f.R * by, L: f.L * by });
			}
		}
	}
	return out;
};
// Him, that much of his weight on the man he is up against: tipped onto
// him over his own feet - and that much nearer him with nothing more held
// back for it (see headKept: how far they lean has their heads apart
// already).
const pressed = (
	tl: CourtTimeline,
	st: PlayerState,
	tr: Track,
	p: Press | undefined,
	t: number,
): PlayerState => {
	if (!p) {
		return st;
	}
	const leap = actAt(tr, t);
	const up =
		(leap && upIn(tl, tr, leap, t) ? 1 - smooth01(st.z / 1.2) : 1) *
		ballFree(tr, t);
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	const x = p[0] * up;
	const y = p[1] * up;
	if (Math.abs(x) > 0.05 || Math.abs(y) > 0.05) {
		st.over = [
			(st.over?.[0] ?? 0) + x * c + y * s,
			(st.over?.[1] ?? 0) + x * s - y * c,
		];
	}
	const ox = p[2] * up;
	const oy = p[3] * up;
	st.against = [ox, oy];
	// (How far each of those takes his head: all of him gone with it, his
	// trunk on him as it was.)
	const reach = (TYPICAL.H * Math.PI) / 180;
	const further = (room: number, by: number) =>
		Math.max(0, room + 2 * by * reach);
	if (st.roomSide) {
		const left = x * s - y * c;
		st.roomSide = [
			further(st.roomSide[0], left),
			further(st.roomSide[1], -left),
		];
	}
	return st;
};

// CLEAR OF A MAN HE WOULD BE IN (see leanApart.ts): any two men, of one side or
// both, near enough to be in each other as each of them is posed, each leant
// over his own feet off the other by his share of what has them clear. Worked
// out every ROOM_STEP over the stretch from the one before it to the one after,
// looked at half way between them as well - a man running by another is through
// him and gone in a step - each then the mean of it and those either side, and
// eased between: he is leaning off him before they meet, never in a frame.
//
// (No further apart than this: two men bent down at each other, head to head.)
const APART_NEAR = 4.2;
// (Up off the floor or with his hands on the ball, he is where the ball needs
// him - see ballFree: the other man gives, this many times as much as he does,
// and he does none of it.)
const APART_BUSY = 0.1;
const APART_FREE = [0.05, 0.35] as const;
// (Nobody further over than this, degrees.)
const APART_MOST = 11;
type Apart = readonly [number, number];
const NO_APART: Apart = [0, 0];
const NOBODY_APART: ReadonlyMap<number, Apart> = new Map();
const apartSteps = new WeakMap<
	CourtTimeline,
	Together<ReadonlyMap<number, Apart>>
>();
// (Him at a step, as so many balls.)
const ballSteps = new WeakMap<Track, Map<number, Float64Array>>();
const ballsAtStep = (tl: CourtTimeline, tr: Track, h: number): Float64Array => {
	const kept = perTrack(ballSteps, tr);
	let balls = kept.get(h);
	if (!balls) {
		const st = nearStep(tl, tr, h);
		const body = pressBody(tl, tr.pid);
		balls = ballsOf(
			new Float64Array(BALLS * 4),
			skeleton(TYPICAL, poseOf(st)),
			body,
			body.H / TYPICAL.H,
			(p) => bodyPoint(st, p),
		);
		keepIn(kept, h, balls, STEPS_KEPT);
	}
	return balls;
};
const BETWEEN_A = new Float64Array(BALLS * 4);
const BETWEEN_B = new Float64Array(BALLS * 4);
const between = (out: Float64Array, a: Float64Array, b: Float64Array) => {
	for (let i = 0; i < out.length; i++) {
		out[i] = (a[i]! + b[i]!) / 2;
	}
	return out;
};
// (How free he is to lean.)
const leanFree = (
	tl: CourtTimeline,
	tr: Track,
	st: PlayerState,
	h: number,
): number => {
	const leap = actAt(tr, h);
	return (
		(leap && upIn(tl, tr, leap, h) ? 1 - smooth01(st.z / 1.2) : 1) *
		ballFree(tr, h)
	);
};
// (Could the two of them be in each other at a step: how near the line from the
// one's feet to under his head comes to the other's.)
const LINE_NEAR = 2;
const lineUp = (tl: CourtTimeline, a: Track, b: Track, h: number): boolean => {
	const p = openAtStep(tl, a, h).st;
	const q = openAtStep(tl, b, h).st;
	const m = openHead(tl, a, h);
	const n = openHead(tl, b, h);
	return (
		linesApart(p.x, p.y, m.x, m.y, q.x, q.y, n.x, n.y) < LINE_NEAR * LINE_NEAR
	);
};
// (Two lines across the floor: the nearest they come, squared.)
const linesApart = (
	ax: number,
	ay: number,
	bx: number,
	by: number,
	cx: number,
	cy: number,
	dx: number,
	dy: number,
): number => {
	const side = (x: number, y: number) =>
		(bx - ax) * (y - ay) - (by - ay) * (x - ax);
	const other = (x: number, y: number) =>
		(dx - cx) * (y - cy) - (dy - cy) * (x - cx);
	if (side(cx, cy) * side(dx, dy) < 0 && other(ax, ay) * other(bx, by) < 0) {
		return 0;
	}
	return Math.min(
		offLine(ax, ay, cx, cy, dx, dy),
		offLine(bx, by, cx, cy, dx, dy),
		offLine(cx, cy, ax, ay, bx, by),
		offLine(dx, dy, ax, ay, bx, by),
	);
};
const offLine = (
	x: number,
	y: number,
	ax: number,
	ay: number,
	bx: number,
	by: number,
): number => {
	const vx = bx - ax;
	const vy = by - ay;
	const u = clamp01(
		((x - ax) * vx + (y - ay) * vy) / (vx * vx + vy * vy || 1e-9),
	);
	return (ax + vx * u - x) ** 2 + (ay + vy * u - y) ** 2;
};
// (Meant to be up against another man, or down on the floor.)
const leansOff = (st: PlayerState): boolean =>
	st.shown && !EMBRACES.has(st.anim) && !PRESS_DOWN.test(st.anim);
const apartNow = (tl: CourtTimeline, h: number): ReadonlyMap<number, Apart> => {
	const men = stoodAtStep(tl, h);
	let out: Map<number, [number, number]> | undefined;
	const add = (pid: number, x: number, y: number) => {
		out ??= new Map();
		const p = out.get(pid);
		if (p) {
			p[0] += x;
			p[1] += y;
		} else {
			out.set(pid, [x, y]);
		}
	};
	for (let i = 0; i < men.length; i++) {
		const a = men[i]!;
		if (a.tr.pid < 0) {
			continue;
		}
		for (let j = i + 1; j < men.length; j++) {
			const b = men[j]!;
			if (
				b.tr.pid < 0 ||
				Math.hypot(b.x - a.x, b.y - a.y) > APART_NEAR ||
				!leansOff(nearStep(tl, a.tr, h)) ||
				!leansOff(nearStep(tl, b.tr, h))
			) {
				continue;
			}
			const fa = leanFree(tl, a.tr, nearStep(tl, a.tr, h), h);
			const fb = leanFree(tl, b.tr, nearStep(tl, b.tr, h), h);
			const ka = Math.max(APART_BUSY, fa);
			const kb = Math.max(APART_BUSY, fb);
			const sa = ka / (ka + kb);
			const sb = kb / (ka + kb);
			// (Nowhere near each other through any of it, from where each of them
			// stands to where he has his head: not looked at.)
			if (
				!lineUp(tl, a.tr, b.tr, h) &&
				!lineUp(tl, a.tr, b.tr, h - ROOM_STEP) &&
				!lineUp(tl, a.tr, b.tr, h + ROOM_STEP)
			) {
				continue;
			}
			startApart();
			let wasA: Float64Array | undefined;
			let wasB: Float64Array | undefined;
			for (let k = -1; k <= 1; k++) {
				const at = h + k * ROOM_STEP;
				const A = nearStep(tl, a.tr, at);
				const B = nearStep(tl, b.tr, at);
				if (!A.shown || !B.shown) {
					wasA = undefined;
					wasB = undefined;
					continue;
				}
				const nowA = ballsAtStep(tl, a.tr, at);
				const nowB = ballsAtStep(tl, b.tr, at);
				if (wasA && wasB) {
					addApart(
						between(BETWEEN_A, wasA, nowA),
						between(BETWEEN_B, wasB, nowB),
						sa,
						sb,
						A.z,
						B.z,
					);
				}
				addApart(nowA, nowB, sa, sb, A.z, B.z);
				wasA = nowA;
				wasB = nowB;
			}
			const lean = leanApart();
			if (!lean) {
				continue;
			}
			const na = (180 / Math.PI) * sa * smoothUp(fa, APART_FREE);
			const nb = (180 / Math.PI) * sb * smoothUp(fb, APART_FREE);
			if (na > 0) {
				add(a.tr.pid, -lean.x * na, -lean.y * na);
			}
			if (nb > 0) {
				add(b.tr.pid, lean.x * nb, lean.y * nb);
			}
		}
	}
	return out ?? NOBODY_APART;
};
const smoothUp = (x: number, [from, to]: readonly [number, number]): number =>
	smooth01((x - from) / (to - from));
const apartStep = (
	tl: CourtTimeline,
	h: number,
): ReadonlyMap<number, Apart> => {
	const steps = together(apartSteps, tl);
	let r = steps.get(h);
	if (!r) {
		r = apartNow(tl, h);
		keepIn(steps, h, r, FRONT_KEPT);
	}
	return r;
};
const apartMost = (tl: CourtTimeline, pid: number, h: number): Apart => {
	const p = apartStep(tl, h).get(pid);
	if (!p) {
		return NO_APART;
	}
	const far = Math.hypot(p[0], p[1]);
	return far > APART_MOST
		? [(p[0] * APART_MOST) / far, (p[1] * APART_MOST) / far]
		: p;
};
const apartMean = (
	tl: CourtTimeline,
	pid: number,
	h: number,
): Apart | undefined => {
	const a = apartMost(tl, pid, h - ROOM_STEP);
	const b = apartMost(tl, pid, h);
	const c = apartMost(tl, pid, h + ROOM_STEP);
	return a === NO_APART && b === NO_APART && c === NO_APART
		? undefined
		: [(a[0] + b[0] + c[0]) / 3, (a[1] + b[1] + c[1]) / 3];
};
const apartCurves = new WeakMap<Track, Map<number, Float64Array | null>>();
const apartAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
): Apart | undefined => {
	if (tr.pid < 0) {
		return undefined;
	}
	const g = stepOf(t);
	const kept = perTrack(apartCurves, tr);
	let m = kept.get(g);
	if (m === undefined) {
		m = stepMeans(2, g, (h) => apartMost(tl, tr.pid, h));
		if (m.every((x) => x === 0)) {
			m = null;
		}
		keepIn(kept, g, m, STEPS_KEPT);
	}
	if (!m) {
		return undefined;
	}
	const u = (t - g) / ROOM_STEP;
	return [
		curveThrough(m[0]!, m[1]!, m[2]!, m[3]!, u),
		curveThrough(m[4]!, m[5]!, m[6]!, m[7]!, u),
	];
};
const leantOff = (st: PlayerState, [x, y]: Apart): PlayerState => {
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	st.apart = [x * c + y * s, x * s - y * c];
	return st;
};

// ALL OF HIM OVER HIS FEET (see overFeet in poses.ts). Speeding up, a
// man's weight is out ahead of his feet; pulling up, his feet are out ahead
// of it; running round a turn he leans in to it from the floor up - as far
// as the push of it would tip a body over its feet (the angle whose tangent
// is it against gravity), TIP_SHARE of that (his trunk does some of the
// rest: see driven, banked), TIP_MOST degrees at the most. How hard, from
// where he goes either side of the moment (TIP_HS ms each way) - smooth,
// and a touch ahead of it, as a body gets ready for what it is about to do.
const TIP_TS = new Float64Array(2 * TIP_HS.length + 1);
const TIP_XS = new Float64Array(2 * TIP_HS.length + 1);
const TIP_YS = new Float64Array(2 * TIP_HS.length + 1);
// (And over to his side, his trunk on over his hips TIP_TRUNK as much again
// into a turn - near enough one line from the foot he has down up through
// him, not upright on hips swung out over it, nor his head in past it: see
// the feet put out wide to lean him, footsteps.ts. Off a man he has come
// together with, JOLT_TRUNK.)
const TIP_TRUNK = 0.5;
const JOLT_TRUNK = 1;
const NOT_OVER = [0, 0, 0] as const;
// (Faster than this, feet a second, he has not run there: he was put
// there.)
const TIP_JUMP = 40;
const loadOn = (tl: CourtTimeline, tr: Track, t: number): Load | undefined => {
	// Not across a cut, his coming on or going off the floor, or a jump from
	// one place to another with no cut (a man put on from the bench, say,
	// found to the ms): only the windows clear of it, and eased out to none
	// as it comes within the shortest.
	let near = Infinity;
	for (const c of tl.cuts) {
		near = Math.min(near, Math.abs(c - t));
	}
	for (const [on] of tr.shown) {
		near = Math.min(near, Math.abs(on - t));
	}
	if (near <= TIP_HS[0]!) {
		return undefined;
	}
	// (Where he is at each of the moments either side, in order: TIP_AT[n]
	// is t, TIP_AT[n - 1 - j] and TIP_AT[n + 1 + j] are TIP_HS[j] either
	// side of it. Written into these, nothing made for it: every man, every
	// few frames.)
	const n = TIP_HS.length;
	const ts = TIP_TS;
	const xs = TIP_XS;
	const ys = TIP_YS;
	ts[n] = t;
	// Never read a position across a known cut, even for jump detection.
	let radius = 0;
	while (radius < n && TIP_HS[radius]! < near) {
		const h = TIP_HS[radius++]!;
		ts[n - radius] = t - h;
		ts[n + radius] = t + h;
	}
	for (let i = n - radius; i <= n + radius; i++) {
		whereAt(tr, ts[i]!);
		xs[i] = wX;
		ys[i] = wY;
	}
	for (let i = n - radius + 1; i <= n + radius; i++) {
		let a = ts[i - 1]!;
		let b = ts[i]!;
		let ax = xs[i - 1]!;
		let ay = ys[i - 1]!;
		let bx = xs[i]!;
		let by = ys[i]!;
		if ((Math.hypot(ax - bx, ay - by) * 1000) / (b - a) <= TIP_JUMP) {
			continue;
		}
		while (b - a > 8) {
			const m = (a + b) / 2;
			whereAt(tr, m);
			const mx = wX;
			const my = wY;
			if (
				Math.hypot(ax - mx, ay - my) / (m - a) >=
				Math.hypot(mx - bx, my - by) / (b - m)
			) {
				b = m;
				bx = mx;
				by = my;
			} else {
				a = m;
				ax = mx;
				ay = my;
			}
		}
		near = Math.min(near, Math.abs((a + b) / 2 - t));
	}
	return loadFromSamples(xs, ys, near, GRAVITY);
};
// (Worked out every TIP_DT ms and eased between, kept for the moments
// round now - each a frame or three, all the same for any device. As many
// as reach from the furthest back a frame looks to the furthest on - the
// steps ahead of it too, see STEPS_KEPT - each worked out once.)
const TIP_DT = 50;
const TIP_KEEP = 48;
type Leant = {
	load: Load;
	push: [number, number];
	tip: [number, number] | undefined;
};
const tips = new WeakMap<
	Track,
	{ tl: CourtTimeline; samples: Map<number, Leant | undefined> }
>();
const tipOn = (tl: CourtTimeline, tr: Track, g: number): Leant | undefined => {
	// The same track can be replayed with a different set of cuts.
	let cache = tips.get(tr);
	if (cache?.tl !== tl) {
		cache = { tl, samples: new Map() };
		tips.set(tr, cache);
	}
	const m = cache.samples;
	if (m.has(g)) {
		return m.get(g);
	}
	const load = loadOn(tl, tr, g * TIP_DT);
	const v = load && { load, push: pushOf(load), tip: tipOf(load) };
	keepIn(m, g, v, TIP_KEEP);
	return v;
};
const tipAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	yaw: number,
): [number, number] | undefined => {
	const g = Math.floor(t / TIP_DT);
	const u = t / TIP_DT - g;
	const a = tipOn(tl, tr, g)?.tip;
	const b = u > 0 ? tipOn(tl, tr, g + 1)?.tip : a;
	if (!a && !b) {
		return undefined;
	}
	const wx = (a?.[0] ?? 0) * (1 - u) + (b?.[0] ?? 0) * u;
	const wy = (a?.[1] ?? 0) * (1 - u) + (b?.[1] ?? 0) * u;
	const fx = Math.cos(yaw);
	const fy = Math.sin(yaw);
	// (Over to his left: (sin, -cos) of the way he faces - see toBody.)
	return [wx * fx + wy * fy, wx * fy - wy * fx];
};
// HIS CHEST, OUT AHEAD OF HIS FEET OR UP OVER THEM (see chestOn, chestUp),
// CHEST_LAG ms behind the push of them: his legs go first and the rest of
// him comes on over them. And the weight of it, half of him, takes a moment
// to bring round: his push over CHEST_OVER samples either side, not the
// jerk of one (film: his chest comes round 18 degrees a second or less half
// the time, 73 or less nine times in ten). So many degrees on past `tip`,
// all of him over his feet - and how much of it is so.
const CHEST_LAG = 50;
const CHEST_OVER = 3;
const CHEST = new Float64Array(2);
const chestAt = (
	tl: CourtTimeline,
	tr: Track,
	t: number,
	yaw: number,
	tip: number,
	// (How much of what he shows is a run's picture: what he comes up out
	// of, running on.)
	ran: number,
): Float64Array => {
	const fx = Math.cos(yaw);
	const fy = Math.sin(yaw);
	const at = (t - CHEST_LAG) / TIP_DT;
	let push = 0;
	let all = 0;
	for (let g = Math.ceil(at - CHEST_OVER - 1); g <= at + CHEST_OVER + 1; g++) {
		const w = CHEST_OVER + 1 - Math.abs(g - at);
		const p = tipOn(tl, tr, g)?.push;
		push += p ? w * (p[0] * fx + p[1] * fy) : 0;
		all += w;
	}
	const now = t / TIP_DT;
	const g = Math.floor(now);
	const u = now - g;
	const a = tipOn(tl, tr, g)?.load;
	const b = u > 0 ? tipOn(tl, tr, g + 1)?.load : a;
	const pace =
		((a?.[2] ?? 0) * fx + (a?.[3] ?? 0) * fy) * (1 - u) +
		((b?.[2] ?? 0) * fx + (b?.[3] ?? 0) * fy) * u;
	CHEST[0] = chestOn(push / all, pace, tip) - tip - chestUp(pace) * ran;
	CHEST[1] = (a?.[4] ?? 0) * (1 - u) + (b?.[4] ?? 0) * u;
	return CHEST;
};
// (How much of a man is in a run's picture, back through each move he is
// easing out of.)
const RUN_LEANT = new Set<AnimName>(["jog", "run", "sprint"]);
const ranOf = (anim: AnimName, from: Blend | undefined, depth = 0): number => {
	const own = RUN_LEANT.has(anim) ? 1 : 0;
	return from && from.w > 0 && depth < 3
		? own + (ranOf(from.anim, from.from, depth + 1) - own) * clamp01(from.w)
		: own;
};
// HIS WEIGHT OVER THE FOOT HE STANDS ON. A foot comes up and all of him goes
// over the other one, SWAY_HIPS degrees, his chest further, SWAY: as far as
// the foot is through its swing, most of it halfway - and both up at a run,
// one going up as the other comes down, less of it. (Film: his chest some 3
// degrees over toward the foot he is on, walking or running, on the mean of
// a step - as these have it, measured the same way. Only of a man at
// something as he steps - screening, boxing out: going, he is borne as men
// on film are, his hips' line and his shoulders' with it.)
const SWAY = 4.5;
const SWAY_HIPS = 1.1;
const swayOf = (feet: PlayerState["feet"]): number => {
	if (!feet) {
		return 0;
	}
	const up = (f: FootHere) =>
		f.swing === undefined || f.air ? 0 : Math.sin(Math.PI * f.swing) * f.w;
	return up(feet[0]) - up(feet[1]);
};
// Acts with his hands on the ball, or at it - or on a man's, a dap, a high
// five - and how long (ms) the lean eases out before one and back in
// after.
const BALL_ACTS =
	/^(block|tip|catch|board|rebound|snatch|pickup|pass|hack|reach|poke|strip|heave|shoot|setShot|layup|dunk|hook|floater|fade|scoop|finger|reverse|euro|power|windmill|tomahawk|dap|highFive|reachFive|lowFive|waitFive|chestBump|helpUp)/;
const BALL_EASE = 260;
const ballFree = (tr: Track, t: number): number => {
	const k = lastT0(tr.acts, t + BALL_EASE);
	let w = 1;
	for (let i = k; i >= 0 && i >= k - 4; i--) {
		const a = tr.acts[i]!;
		if (!BALL_ACTS.test(a.anim) || a.flash || a.quiet) {
			continue;
		}
		const off = t < a.t0 ? a.t0 - t : t > a.t1 ? t - a.t1 : 0;
		w = Math.min(w, smooth01(off / BALL_EASE));
		if (w === 0) {
			break;
		}
	}
	return w;
};
// Knocked over backwards by a man coming through him in the air (see
// Act.knock): further over the longer he is up, and back over his feet once
// they are down - or on down to the floor, what he does then.
const knockedAt = (
	tr: Track,
	t: number,
	yaw: number,
): [number, number] | undefined => {
	const ai = lastT0(tr.acts, t);
	for (let k = ai; k >= 0 && k >= ai - 2; k--) {
		const a = tr.acts[k]!;
		if (!a.knock || a.flash || t >= a.t1 + a.knock.ms) {
			continue;
		}
		const { x, y, w } = a.knock;
		const deg =
			((w * Math.max(0, Math.min(t, a.t1) - (a.knock.from ?? a.t0))) / 1000) *
			(1 - smooth01((t - a.t1) / a.knock.ms));
		const fx = Math.cos(yaw);
		const fy = Math.sin(yaw);
		return [deg * (x * fx + y * fy), deg * (x * fy - y * fx)];
	}
	return undefined;
};
const plus = (
	a: [number, number] | undefined,
	b: [number, number] | undefined,
): [number, number] | undefined =>
	a && b ? [a[0] + b[0], a[1] + b[1]] : (a ?? b);
const overOf = (
	a: [number, number] | undefined,
	b: [number, number] | undefined,
	k: number,
): [number, number] | undefined =>
	a || b
		? [((a?.[0] ?? 0) + (b?.[0] ?? 0)) * k, ((a?.[1] ?? 0) + (b?.[1] ?? 0)) * k]
		: undefined;
// (Staging a game, the director's own looks at where the ball is in a
// man's hands are as they were before men leaned over their feet: the game
// plays out the same - see compileCourt.)
let plain = false;
export const plainly = <T>(fn: () => T): T => {
	const was = plain;
	plain = true;
	try {
		return fn();
	} finally {
		plain = was;
	}
};

// Coming round a corner on the run he leans into it (see bankFrom): his
// shoulders tipped over to the inside of the turn, and turned a little
// into it.
// Use the same blend at a transition boundary and while drawing it, so
// a second cut starts at the lean still visible from the first.
const blendedBank = (bank = 0, from?: Blend) =>
	from && from.w > 0 ? bank + ((from.bank ?? 0) - bank) * from.w : bank;

const BANK_TILT = 13;
const BANK_TWIST = 5;
export const banked = (p: Pose, b: number): Pose => ({
	...p,
	tilt: p.tilt + BANK_TILT * b,
	twist: p.twist + BANK_TWIST * b,
});

// STEPPING OVER, A FOOT DOWN STAYS DOWN. Going on out of one move into
// another a foot at a time (see settleStep), the foot still waiting its
// turn is where it was on the floor as the move changed: his leg reaching
// back (or round) to it as he goes on over it, as far as SLIP_MOST - put
// on the leg as how far back at the hip (for its foot so far behind or
// ahead of him: SLIP_LEG feet a radian) and out to his side.
const SLIP_MOST = 0.5;
const SLIP_LEG = 2.4;
const slipOf = (
	here: Pt,
	yaw: number,
	f: Blend,
): [number, number] | undefined => {
	if (!f.spot) {
		return undefined;
	}
	const wx = f.spot[0] - here.x;
	const wy = f.spot[1] - here.y;
	const c = Math.cos(yaw);
	const sn = Math.sin(yaw);
	let df = wx * c + wy * sn;
	let ds = wx * sn - wy * c;
	const d = Math.hypot(df, ds);
	if (d < 0.01) {
		return undefined;
	}
	if (d > SLIP_MOST) {
		df *= SLIP_MOST / d;
		ds *= SLIP_MOST / d;
	}
	return [df, ds];
};
const slipped = (
	p: Pose,
	sl: [number, number],
	wn: number,
	wf: number,
	// (Each leg's turn under him, if not as the pose has it.)
	turns?: [number, number],
) => {
	const leg = (spin: number, w: number) => {
		const a = (spin * Math.PI) / 180;
		const c = Math.cos(a);
		const sn = Math.sin(a);
		// (Into the leg's own frame, turned under him.)
		const f = sl[0] * c + sl[1] * sn;
		const s = -sl[0] * sn + sl[1] * c;
		return { hip: ((f / SLIP_LEG) * 180 * w) / Math.PI, s: s * w };
	};
	const n = leg(turns ? turns[0] : p.legs + p.spinN, wn);
	const f = leg(turns ? turns[1] : p.legs + p.spinF, wf);
	return {
		...p,
		hipN: p.hipN + n.hip,
		wideN: p.wideN - n.s,
		hipF: p.hipF + f.hip,
		wideF: p.wideF + f.s,
	};
};

// (A spot on the floor in his own frame - and how much his leg goes to it.)
const bodySpot = (st: PlayerState, p: Swung): NonNullable<FootAt["land"]> => {
	const d = toBody(st, { x: p.x, y: p.y, z: 0 });
	return {
		f: d.f,
		s: d.s,
		w: p.w,
		...(p.drop ? { drop: p.drop } : {}),
		...(p.roll ? { roll: p.roll } : {}),
		...(p.deep === undefined ? {} : { deep: p.deep }),
	};
};

// His shoulders' turn for his head turned `look` degrees (see LOOK_TWIST),
// as a pose's twist (his left +; his look is to his right +).
const lookTwist = (st: PlayerState): number => {
	const look = st.look ?? 0;
	const a = Math.abs(look) - LOOK_TWIST_FROM;
	return a > 0 ? -Math.sign(look) * LOOK_TWIST * a : 0;
};
// His head's turn on his neck, from his shoulders (degrees, his right +):
// his look less what his shoulders turned with it - as much of that as is
// still his own, not the captured man's (see poseOf).
// (And less what they are ahead of his hips, and HEAD_STILL of how they swing
// with his arms as he goes: his eyes stay on what he looks at, his shoulders
// going round under them - film's heads follow two thirds of a quick swing of
// the chest at the most, some of that only how film is read. Ours went with
// all of it: nodded round at every step.)
const HEAD_STILL = 0.5;
export const neckLook = (st: PlayerState): number =>
	(st.look ?? 0) +
	(lookTwist(st) - (st.ahead ?? 0)) * (1 - (st.moved?.w ?? 0)) +
	(st.goes ? HEAD_STILL * st.goes.q.twist * st.goes.w : 0);
// (How far round his shoulders are for the two of them, as a pose's twist.)
const turnedTwist = (st: PlayerState): number =>
	lookTwist(st) - (st.ahead ?? 0);

// His pose: his move's, eased in from the last one's just after a change -
// and an arm in whatever it is saying.
// (Worked out once for each state of him: drawing him and keeping his hands
// off the men round him ask for the same pose of him - see scene.ts
// momentNow, sculpt.ts build - a whole pose of him worked out and thrown
// away each time, every man every frame. Read only: never changed. Not
// kept as the director stages a game, plainly: see plainly.)
const poses = new WeakMap<PlayerState, Posed>();
// (And of that, what his move has him do, before anything of how he holds
// himself is on it: see ownPoseOf, samePose.)
const movePoses = new WeakMap<PlayerState, Pose>();
export const poseOf = (st: PlayerState): Posed => {
	if (plain) {
		return poseOfState(st);
	}
	let q = poses.get(st);
	if (!q) {
		q = st.posed ?? poseOfState(st);
		poses.set(st, q);
	}
	return q;
};
// (Him with his arms on another man - see feel.ts: his pose as it was worked
// out without, if it was.)
export const holdOnto = (st: PlayerState, hold: HoldOn): void => {
	const q = poses.get(st);
	st.hold = hold;
	if (q) {
		poses.set(st, { ...q, holdOn: hold });
	}
};
// (A state as another with only his head, his eyes otherwise: the pose of him
// worked out for that one his too.)
export const samePose = (of: PlayerState, st: PlayerState): void => {
	const q = poses.get(of);
	if (!q || st.from !== of.from) {
		return;
	}
	if (turnedTwist(st) === turnedTwist(of)) {
		poses.set(st, borne(q, st, 0, 0));
		return;
	}
	// (His shoulders round with his head: only that of it worked out again.)
	const own = movePoses.get(of);
	if (own) {
		movePoses.set(st, own);
	}
};
// (His pose with his shoulders round after his head so far, a breath in him,
// and how he holds himself - see PlayerState bears. None of it, or not a
// hair's breadth of how he holds himself: the same one.)
const BEARS_LEAST = 0.1;
const borne = <P extends Pose>(
	q: P,
	st: PlayerState,
	turned: number,
	breath: number,
): P => {
	let [lean, nod, deep] = st.bears ?? NOT_BORNE;
	if (
		Math.abs(lean) + Math.abs(nod) + Math.abs(deep) * BREATH_LEAN <
		BEARS_LEAST
	) {
		if (!turned && !breath) {
			return q;
		}
		lean = nod = deep = 0;
	}
	return {
		...q,
		twist: q.twist + turned,
		lean: q.lean + lean - BREATH_LEAN * (breath + deep),
		nod: q.nod + nod,
	};
};
const NOT_BORNE = [0, 0, 0] as const;
// (His shoulders round with the ball to the side it is on, and over it held
// low: this many degrees a foot.)
const WAY_TWIST = 13;
const WAY_LEAN = 6;
const poseOfState = (st: PlayerState): Posed => {
	const q = poseMoved(st);
	const at = st.ballAt;
	const off = st.apart;
	if (!at && !off) {
		return q;
	}
	const out = { ...q };
	if (at) {
		const [u, s, w] = at;
		out.twist += WAY_TWIST * s * w;
		out.lean += WAY_LEAN * Math.max(-2, Math.min(1, 4 - u)) * w;
	}
	return off ? leantPose(out, off) : out;
};
// (That much over his feet: see PlayerState.apart.)
const leantPose = (q: Posed, off: readonly [number, number]): Posed => {
	q.pitch += off[0];
	q.roll += off[1];
	if (q.moved) {
		q.moved = { ...q.moved, tip: off };
	}
	return q;
};
const poseMoved = (st: PlayerState): Posed => {
	const m = st.moved;
	if (!m) {
		return ownPoseOf(st);
	}
	// (All of him the captured man's: his own feet not worked out.)
	const q = ownPoseOf(m.w >= 1 ? { ...st, feet: undefined } : st);
	// His trunk leant, tipped and turned as the captured man's - as the
	// skeleton has it, so his body is drawn round it - and none of him
	// tipped over his feet: the capture has that in it already.
	const t = trunkOf(m.j);
	const w = m.w;
	const turn = (a: number, b: number) =>
		a + (((((b - a + 180) % 360) + 360) % 360) - 180) * w;
	return {
		...q,
		lean: q.lean + (t.lean - q.lean) * w,
		twist: turn(q.twist, t.twist),
		tilt: q.tilt + (t.tilt - q.tilt) * w,
		hipTilt: q.hipTilt * (1 - w),
		sideBend: q.sideBend * (1 - w),
		lines: q.lines * (1 - w),
		pitch: q.pitch * (1 - w),
		roll: q.roll * (1 - w),
		moved: {
			...m,
			x: st.x,
			y: st.y,
			yaw: st.yaw,
			arms: st.dribble !== undefined,
			...(st.arm && st.arm.w > 0
				? {
						arm: {
							hand: st.arm.hand,
							w: st.arm.w,
							...(st.arm.both ? { both: true } : {}),
						},
					}
				: {}),
		},
	};
};
// Brace with the free arm once the guide hand has separated. Let the
// torso yield only after the ball leaves, then recover before landing.
// Filmed gathers have their own guide-hand timing, so leave them intact.
const absorbFinish = (p: Pose, st: PlayerState): Pose => {
	const hit = st.finishHit;
	if (!hit || plain || st.z <= 0) {
		return p;
	}
	const release =
		st.anim === "floater" || st.anim === "floaterKick" ? 0.5 : 0.6;
	const after = st.phase - release;
	const air = smooth01(st.z / 0.5) * smooth01((0.93 - st.phase) / 0.15);
	const yieldToHit =
		st.holding || st.grip !== undefined ? 0 : air * smooth01(after / 0.12);
	const brace = st.keys ? yieldToHit : air * smooth01((after + 0.12) / 0.12);
	if (brace <= 0) {
		return p;
	}
	const [forward, left] = hit;
	const strength = Math.hypot(forward, left);
	// A defender on the free-arm side folds that elbow toward the
	// ribs. Contact on the shooting side opens the other arm for balance.
	const across = st.mirror ? -left : left;
	const fold = brace * (14 * strength - 8 * across);
	const spread = brace * (6 * strength + 14 * across);
	return {
		...p,
		lean: p.lean + 9 * forward * yieldToHit,
		tilt: p.tilt + 11 * left * yieldToHit,
		...(st.mirror
			? { elN: p.elN + fold, abN: p.abN + spread }
			: { elF: p.elF + fold, abF: p.abF + spread }),
	};
};
// How far his chest comes up and back with a breath in (degrees).
const BREATH_LEAN = 0.6;
// (Bent to the man he has hold of: see embrace.ts.)
const heldTo = (p: Pose, on: HoldOn | undefined): Posed =>
	on
		? {
				...p,
				lean: p.lean + on.lean,
				kneeN: p.kneeN + on.knee,
				kneeF: p.kneeF + on.knee,
				nod: p.nod + on.nod,
				holdOn: on,
			}
		: p;
// (He is on his way off a foot from this far through its time down.)
const LEAVE_FROM = 0.4;
// (Down out of a finish as the filmed man - see cameDown: all that film says of
// him. How far he is tipped over his feet, and the like, is his own still.)
const downInto = (p: Pose, to: Pose, w: number): Pose => {
	const q = { ...p };
	for (const k of SAID) {
		q[k] += (to[k] - q[k]) * w;
	}
	return q;
};
const ownPoseOf = (st: PlayerState): Posed => {
	const gone = st.carry ? { by: 0 } : undefined;
	let own = gone || plain ? undefined : movePoses.get(st);
	if (!own) {
		own = absorbFinish(
			reachesUp(hanging(poseFor(st, gone), st.aloft ?? aloftAt(st.z)), st),
			st,
		);
		if (st.comesDown) {
			own = downInto(own, st.comesDown.q, st.comesDown.w);
		}
		if (!gone && !plain) {
			movePoses.set(st, own);
		}
	}
	const p0 = heldTo(own, st.hold);
	const p = borne(p0, st, turnedTwist(st), st.breath ?? 0);
	const q1: Posed = humane(st.armsIn ? tuckedArms(p, st.armsIn) : p);
	const q2 = st.taking ? { ...q1, taken: st.taking.w } : q1;
	const q3 = gone ? { ...q2, carried: carriedBy(q2, st, gone.by) } : q2;
	const q5 = st.gives ? { ...q3, carried: givenDown(q3, st, st.gives) } : q3;
	const q4 = st.leap ? leaping(q5, st.leap) : q5;
	const q = st.springs ? { ...q4, carried: pushedTo(q4, st, st.springs) } : q4;
	if (!st.feet) {
		return headKept(
			st.z === 0 ? q : { ...q, up: st.z },
			st.room,
			st.roomSide,
			st.goes?.film,
		);
	}
	// (His planned feet, in his own frame - see reachFeet.)
	const feetAt = st.feet.map((p): FootAt => {
		// (Off the floor itself, wherever he is up off it.)
		const v = toBody(st, { x: p.x, y: p.y, z: 0 });
		const at: FootAt = {
			f: v.f,
			s: v.s,
			lift: p.along ? p.lift : p.lift + v.u,
			yaw: wrapAngle(st.yaw - p.yaw),
			roll: p.roll,
			w: p.w,
			down: p.down,
		};
		if (p.air) {
			at.air = true;
			if (p.along) {
				at.along = v.u;
			}
			if (p.round) {
				at.round = true;
			}
		}
		if (p.swing !== undefined) {
			at.swing = p.swing;
		}
		if (p.on !== undefined) {
			at.on = p.on;
		}
		if (p.walks) {
			at.walks = p.walks;
		}
		if (p.film && p.knee !== undefined) {
			at.film = p.film;
			at.knee = p.knee;
			at.straight = p.straight;
		}
		if ((p.down || p.air) && p.stance !== undefined) {
			at.leave = smooth01((p.stance - LEAVE_FROM) / (1 - LEAVE_FROM));
			at.deep = p.deep;
		}
		if (p.land) {
			at.land = bodySpot(st, p.land);
		}
		if (p.lifted) {
			at.lifted = bodySpot(st, p.lifted);
		}
		if (p.landed && p.keep) {
			at.landed = bodySpot(st, p.landed);
			at.keep = p.keep;
		}
		return at;
	}) as [FootAt, FootAt];
	const out: Posed = { ...q, feetAt };
	turnHips(
		out,
		feetAt,
		st.ride ? (HIPS_RUN[st.anim] ?? 0) * clamp01(st.ride[1]) : 0,
	);
	if (st.goes && st.goes.w > 0) {
		// (Up in a jump, by film, only as much as his legs still go to his feet:
		// his hips not square again in a frame once they are his jump's own.)
		const on = feetAt[0].round
			? clamp01(Math.max(feetAt[0].w, feetAt[1].w))
			: 1;
		out.legs += (st.goes.q.legs - out.legs) * st.goes.w * on;
	}
	// (How far below him the floor is - see poses.ts footLies.)
	if (st.z !== 0) {
		out.up = st.z;
	}
	if (st.ride) {
		out.hips = st.ride;
	}
	return headKept(out, st.room, st.roomSide, st.goes?.film);
};

// HIS HIPS OVER HIS FEET. Stepping on his own feet, his hips and legs turn
// under him the way his feet point - halfway between the two, each turned
// out as far as the other - not left square to the way he faces while his
// feet point off another way, his knees caving in over them and his feet
// crossing under him. His shoulders still face where he faces, turned on
// his hips as far as a body turns (LEGS_MOST degrees, eased into over the
// last LEGS_SOFT of it): past that, it is his feet that are turned. (As
// much as his legs go to his feet: none of it as they ease over to a move
// of his own - a shot, say - whose legs are its own.)
const LEGS_MOST = 55;
const LEGS_SOFT = 15;
const LEGS_TOE_OUT = 10;
const LEGS_SWING = 0.85;
// And running on steps of his own, his hips turning with his legs: each hip
// coming through with its own leg as it swings, round so far (degrees) as
// it is halfway through - and his shoulders, turned the other way by his
// arms, staying square. As runners' pelvises do (some 10 to 15 degrees
// through a stride: Schache et al. 1999, Novacheck 1998).
const HIPS_RUN: Partial<Record<AnimName, number>> = {
	jog: 6,
	run: 8,
	sprint: 9,
	dribble: 4,
};
export const hipsOver = (
	q: Pose,
	feet: readonly [FootAt, FootAt],
	swingTurn = 0,
): Pose => {
	const out = { ...q };
	turnHips(out, feet, swingTurn);
	return out;
};
// (The same, on a pose that is his already.)
const turnHips = (
	q: Pose,
	feet: readonly [FootAt, FootAt],
	swingTurn: number,
): void => {
	const [R, L] = feet;
	// (As far as his legs go to his feet at all - not a foot swinging
	// through as his stride's picture has it.)
	const w = clamp01(Math.min(R.on ?? R.w, L.on ?? L.w));
	if (w <= 0) {
		return;
	}
	// (Each the way it points, less how far it turns out (his right foot's
	// round to his right) - a foot swinging through counting for less the
	// further through it is, so his hips stay over the foot he is on, not
	// swung round with one going through the air.)
	const out = (LEGS_TOE_OUT * Math.PI) / 180;
	const k = (p: FootAt) =>
		p.swing === undefined ? 1 : 1 - LEGS_SWING * Math.sin(Math.PI * p.swing);
	const kR = k(R);
	const kL = k(L);
	// (Each no further round from the way he faces than a foot is drawn -
	// as far as his hips turn and a foot on them: one planted pointing on
	// back behind him as he comes round turns on its ball anyway (see
	// turnedOn in poses.ts), so his hips go no further round with it - nor
	// swing from one to the other of two feet pointing near opposite ways
	// as one of them comes up.)
	const rad = Math.PI / 180;
	const reach = (yaw: number, side: number) => {
		const out = side * wrapAngle(yaw);
		return (
			side *
			pastBack(
				out / rad,
				Math.min(
					LEGS_MOST + FOOT_OUT_MOST,
					Math.max(-(LEGS_MOST + FOOT_IN_MOST), out / rad),
				),
				(FOOT_OUT_MOST - FOOT_IN_MOST) / 2,
			) *
			rad
		);
	};
	const yR = reach(R.yaw, -1);
	const yL = reach(L.yaw, 1);
	const mid =
		Math.atan2(
			Math.sin(yR + out) * kR + Math.sin(yL - out) * kL,
			Math.cos(yR + out) * kR + Math.cos(yL - out) * kL,
		) / rad;
	// (His right hip round to his left as his right leg swings through -
	// within how far a body turns, as the rest of it is.)
	const swung = (p: FootAt) =>
		p.swing === undefined || p.down ? 0 : Math.sin(Math.PI * p.swing);
	const m = mid + swingTurn * (swung(R) - swung(L));
	// (His feet pointing back behind him - round further than a body turns
	// and steps round after - his hips come back square to him the further
	// round they are: not round as far as they go one way, then the other,
	// as his feet go past straight back.)
	const a = Math.abs(m);
	const knee = LEGS_MOST - LEGS_SOFT;
	const most =
		a <= knee ? a : knee + LEGS_SOFT * (1 - Math.exp(-(a - knee) / LEGS_SOFT));
	const turn = Math.sign(m) * (a <= 90 ? most : (most * (180 - a)) / 90);
	q.legs += (turn - q.legs) * w;
	q.spinN *= 1 - w;
	q.spinF *= 1 - w;
};

// HIS LEGS UP IN THE AIR. A move that draws his heels up under him as he
// hangs (see Pose.curlN) only does it off the floor: all of it this high up
// (feet), none of it standing - whenever in the move the play has him leave
// the floor and come back down, which is the play's to say, not the move's.
export const HANG_Z = 0.4;
export const aloftAt = (z: number): number =>
	z <= 0 ? 0 : Math.min(1, z / HANG_Z);
const hanging = (p: Pose, k: number): Pose =>
	k >= 1 || !(p.curlN || p.curlF || p.raiseN || p.raiseF)
		? p
		: {
				...p,
				curlN: p.curlN * k,
				curlF: p.curlF * k,
				raiseN: p.raiseN * k,
				raiseF: p.raiseF * k,
			};

// WHAT A BODY CAN DO. However his move, his turns and what his arms are
// saying stack up, no joint goes past where a man's goes: the wrist folded
// forward no more than about 85 degrees (a shooter's gooseneck) or cocked
// back 80, the elbow bent no more than about 150, the arm swung back
// behind him no more than about 70 - each eased into its end, not stopped
// dead at it, so a swing that would go past slows into it.
const WRIST_FWD = -88;
const WRIST_BACK = 82;
const ELBOW_MOST = 152;
const SHOULDER_BACK = -72;
const LIMIT_EASE = 14;
// (Past `to - LIMIT_EASE` toward the end, eased in to it.)
const softMin = (v: number, to: number) =>
	v >= to + LIMIT_EASE
		? v
		: to + LIMIT_EASE * Math.exp((v - to - LIMIT_EASE) / LIMIT_EASE);
const softMax = (v: number, to: number) => -softMin(-v, -to);
const humane = (p: Pose): Pose =>
	p.wrN > WRIST_FWD + LIMIT_EASE &&
	p.wrF > WRIST_FWD + LIMIT_EASE &&
	p.wrN < WRIST_BACK - LIMIT_EASE &&
	p.wrF < WRIST_BACK - LIMIT_EASE &&
	p.elN < ELBOW_MOST - LIMIT_EASE &&
	p.elF < ELBOW_MOST - LIMIT_EASE &&
	p.shN > SHOULDER_BACK + LIMIT_EASE &&
	p.shF > SHOULDER_BACK + LIMIT_EASE
		? p
		: {
				...p,
				wrN: softMax(softMin(p.wrN, WRIST_FWD), WRIST_BACK),
				wrF: softMax(softMin(p.wrF, WRIST_FWD), WRIST_BACK),
				elN: softMax(p.elN, ELBOW_MOST),
				elF: softMax(p.elF, ELBOW_MOST),
				shN: softMin(p.shN, SHOULDER_BACK),
				shF: softMin(p.shF, SHOULDER_BACK),
			};
const ownMove = (st: PlayerState, style: RunStyle, ownW: number): Pose => {
	const borne = st.goes && borneIn(st.anim, st.goes) ? st.goes.q : undefined;
	const waves = st.anim === "guard" ? (st.goes?.waves ?? 0) : 0;
	const loose = borne && BEARS.has(st.anim) ? armsFree(st) : 0;
	const free =
		borne && loose > 0 ? targetHands(borne, st.anim, st.target) : undefined;
	if (free && waves <= 0 && loose >= 1) {
		return free;
	}
	if (borne && st.dribble !== undefined && st.goes?.hands) {
		return handled(st.goes.hands, st, st.goes.hips, st.goes.on);
	}
	// (Drawn the other way round, his right leg's picture is his left.)
	const clock =
		st.mirror && st.clock ? ([st.clock[1], st.clock[0]] as const) : st.clock;
	// (His hands up for the ball laid on once his stride's arms are worked
	// out - see targetHands.)
	const own = guideHand(
		legsOnClock(
			posed(
				st.anim,
				st.phase,
				swingsFree(st.anim) ? undefined : st.dribble,
				st.dribbleHand,
				0,
				st.dribbleFrom,
				st.tight,
				st.low,
				st.calm,
				st.flair,
				st.ready,
				st.open,
				st.bounceTo,
				st.lift,
				st.keys,
				st.dribbleBy,
				st.inHand,
			),
			st.anim,
			st.phase,
			clock,
		),
		st.anim,
		st.phase,
		st.pid,
	);
	const short = shortSteps(
		st.z > 0 ? own : legsKept(own, st),
		st.anim,
		st.stepLen,
		st.phase,
		ownW,
		clock,
	);
	// (And his hand on the ball, dribbling on it - see dribbleOver.)
	const m1 = styledRun(
		strode(st.mirror ? mirror(short) : short, st.stride, st.clock, st.goes),
		st.anim,
		style,
	);
	const m = targetHands(
		swingsFree(st.anim) ? dribbleOver(m1, st) : m1,
		st.anim,
		// (Not dribbling it - see posed.)
		st.dribble === undefined ? st.target : 0,
	);
	// The ball in his hands - not just now coming into them - his arms
	// carry it as the move does (and as the one before did, if he had it
	// then), so going from the one to the other they ease over too.
	const carry = st.holding === true && st.grip === undefined;
	const q0 = footDown(carry ? carried(m, st.anim) : m, st.down ?? 0);
	// (His own way of it on top - see runStyleOf.)
	const q = styledStance(
		PUSH_STEPS.has(st.anim) && st.way !== undefined
			? liftedStep(slanted(q0, st.way), st.way, st.phase)
			: q0,
		st.anim,
		style,
		st.dribble !== undefined || st.holding === true || st.grip !== undefined,
	);
	const all = borne ? borneUnder(q, st.goes!, st.anim) : q;
	const held = armsHeld(st, st.goes);
	return free
		? easedFrom(all, free, 0, Math.max((1 - waves) * loose, held))
		: held > 0
			? easedFrom(all, borne!, 0, held)
			: all;
};
// (Down in his knees for a pass that comes to him low.)
const takenDown = (p: Pose, a: Taking): Pose => {
	const sink = a.knee * a.w;
	if (sink <= 0) {
		return p;
	}
	const near = braceLeg(p.hipN, p.kneeN, sink);
	const far = braceLeg(p.hipF, p.kneeF, sink);
	return {
		...p,
		hipN: near.hip,
		kneeN: near.knee,
		hipF: far.hip,
		kneeF: far.knee,
	};
};
// (`gone`: told how much higher his hips are with only what he does now in
// his legs, nothing of what he comes out of - see hipsCarried.)
const poseFor = (st: PlayerState, gone?: { by: number }): Pose => {
	const style = st.style ?? runStyleOf(st.pid);
	// (On steps of his own as far as his hips ride them - see ridingOf.)
	const ownW = st.ride ? clamp01(st.ride[1]) : 0;
	const q = ownMove(st, style, ownW);
	// (How much of him is as men on film are, going so: how he leans and
	// turns has how hard he goes in it already.)
	const borne = st.goes?.w ?? 0;
	const f = st.from;
	const qc = st.catching ? caughtArms(q, st.catching) : q;
	// (What he eases out of, worked out once for both that ask - see
	// blendPose.)
	const from =
		f && (f.w > 0 || (f.arms ?? 0) > 0)
			? blendPose(f, style, ownW, st.pid, !st.feet, st.clock, st.goes)
			: undefined;
	const blended = from ? easedFrom(qc, from, f!.w, f!.arms) : qc;
	// (Backpedalling at a pace, up out of its crouch - see BACK_UP.)
	const upped = st.upright
		? {
				...blended,
				lean: blended.lean - BACK_LEAN_OFF * st.upright * ownW * (1 - borne),
			}
		: blended;
	const took = st.taking
		? takenDown(takenIn(upped, st.taking), st.taking)
		: upped;
	const eased = st.follows ? followed(took, st.follows) : took;
	const fw = f && f.w > 0 ? f.w : 0;
	const ground = groundedAt(st.z);
	// (Not on steps of his own out of a move whose legs were still going -
	// a slide into a backpedal, a pass let go on the run back into the run:
	// his feet step as they are planned, and the one still going on as he
	// eases out of it is no stand to step over from, each leg stepped
	// across as it goes and thrown back the moment the other is up first.)
	const was =
		fw > 0 &&
		fw < 1 &&
		ground > 0 &&
		(f!.step === true || (!f!.paced && stepsOver(f!.anim, st.anim))) &&
		!(st.goes && borneIn(f!.anim, st.goes) && borneIn(st.anim, st.goes)) &&
		!(st.feet && (SETTLE_FROM.has(f!.anim) || (f!.stride?.w ?? 0) > 0))
			? from
			: undefined;
	const steps = was
		? settleLegs(q, was, 1 - fw, standRef(st), !st.feet)
		: undefined;
	let p = steps
		? settleStep(eased, q, was!, 1 - fw, standRef(st), !st.feet)
		: eased;
	if (steps && ground < 1) {
		p = lerpPose(eased, p, ground);
	}
	if (gone) {
		gone.by = hipsRest(q, aloneRide(st)) - hipsRest(p, st.ride);
	}
	// (Easing out of the last move, out of how hard he was going at it then
	// too.)
	const drive =
		((st.drive ?? 0) +
			((fw > 0 ? (f!.drive ?? 0) : 0) - (st.drive ?? 0)) * fw) *
		(1 - borne);
	if (drive) {
		p = driven(
			p,
			drive,
			st.dribble === undefined && !st.holding && st.grip === undefined,
			steps ? [steps.n.up * ground, steps.f.up * ground] : undefined,
		);
	}
	const bank = blendedBank(st.bank, f) * (1 - borne);
	if (bank) {
		p = banked(p, bank);
	}
	// (His own from here on, written over: not a new man for each of these.)
	let his = false;
	const own = () => {
		if (!his) {
			his = true;
			p = { ...p };
		}
		return p;
	};
	if ((st.over || st.chest) && !plain) {
		const [ahead, aside] = st.over ?? NOT_OVER;
		const [on, by, k] = st.chest ?? NOT_OVER;
		const sway = k > 0 ? swayOf(st.feet) * k * (1 - borne) : 0;
		// (His chest where the load on him has it, not where `drive` and
		// `bank` would: those his arms, his knees and his shoulders' turn.
		// Borne as men on film are, that has all of it: what all of him tips
		// over his feet for it is taken off.)
		const lean = p.lean - k * driveLean(drive);
		const [tipOn, tipBy] = st.tip ?? NOT_OVER;
		const o = own();
		o.pitch += ahead;
		o.roll = o.roll + aside + SWAY_HIPS * sway;
		o.lean = lean + chestOut(lean + o.pitch, on) * (1 - borne) - tipOn * borne;
		o.tilt =
			o.tilt +
			by * (1 - borne) -
			tipBy * borne +
			(SWAY - SWAY_HIPS) * sway -
			k * BANK_TILT * bank;
	}
	// His legs turned under him - and turning on the spot, a leg each (see
	// pivotOf). Easing out of the last move, each foot points where it
	// pointed on the floor as it changed - not swung round with him as he
	// turns - till it steps (or eases) round to where this one has it.
	const pv = st.pivot;
	const fp = fw > 0 ? f!.pivot : undefined;
	const turned = st.legs ?? 0;
	const fromAt = (i: 0 | 1) =>
		fw > 0 ? legTurnFrom(f!, i, st.yaw, st.anim) : 0;
	const onN = steps ? fw + (1 - steps.n.on - fw) * ground : fw;
	const onF = steps ? fw + (1 - steps.f.on - fw) * ground : fw;
	if (turned || pv || fp || fromAt(0) || fromAt(1)) {
		const legAt = (i: 0 | 1, on: number) => {
			const to = turned + (pv?.[i] ?? 0);
			return to + (fromAt(i) - to) * on;
		};
		const lift = (i: 2 | 3) =>
			(pv?.[i] ?? 0) + ((fp?.[i] ?? 0) - (pv?.[i] ?? 0)) * fw;
		const o = own();
		o.legs = 0;
		o.spinN = legAt(0, onN);
		o.spinF = legAt(1, onF);
		o.hipN += PIVOT_HIP * lift(2);
		o.kneeN += PIVOT_KNEE * lift(2);
		o.hipF += PIVOT_HIP * lift(3);
		o.kneeF += PIVOT_KNEE * lift(3);
	}
	// And each foot down on his strides pointing where it came down - easing
	// out of the last move, from where it pointed then. (Not on steps of his
	// own, planned: those point where his plan has them - see reachFeet - and
	// a turn of a foot's own from the old strides' footfalls turns his knee
	// round with it, about the line from his hip to his ankle: a foot that
	// pointed in as it came up, his knee knocked in across him all through
	// its swing.)
	const lk = st.feet ? undefined : st.lock;
	const ff = !st.feet && fw > 0 ? f!.feet : undefined;
	if (lk || ff) {
		const turnAt = (i: 0 | 1, on: number) =>
			(lk?.[i] ?? 0) + ((ff?.[i] ?? 0) - (lk?.[i] ?? 0)) * on;
		// (On top of any turn of its own the move gives it - a slide's feet
		// turned out - and no further round, the two together, than
		// FOOT_MOST. Not eased in: a foot down left pointing where it came
		// down right up to it.)
		const turnedOut = (base: number, turn: number) =>
			base === 0
				? turn
				: Math.max(-FOOT_MOST, Math.min(FOOT_MOST, base + turn));
		const o = own();
		o.footN = turnedOut(o.footN, turnAt(0, onN));
		o.footF = turnedOut(o.footF, turnAt(1, onF));
	}
	// Stepping over, a foot not yet up stays where it was on the floor as
	// he goes on over it - not carried along under him till it steps.
	const sl = st.slip;
	if (steps && sl) {
		p = slipped(p, sl, (1 - steps.n.on) * ground, (1 - steps.f.on) * ground);
	}
	if (st.ease) {
		p = easedPose(p, st.ease);
	}
	const a = st.arm;
	if (!a || a.w <= 0) {
		return p;
	}
	const mix = (v: number, to: number) => v + (to - v) * a.w;
	const tuck = a.tuck === undefined ? p.tuck : mix(p.tuck, a.tuck);
	if (a.as) {
		return actedOver(p, a.as, a.w, a.hand, a.both === true);
	}
	const one = armed(p, a.hand, a, a.w);
	const both = a.other
		? armed(one, otherHand(a.hand), a.other, a.other.w * a.w)
		: one;
	return tuck === p.tuck ? both : { ...both, tuck };
};
// One arm of his in what it is saying - off his hip, or out of his folded
// arms, as it does.
const armed = <P extends Pose>(
	p: P,
	hand: Hand,
	a: { sh: number; el: number; ab: number; wr: number },
	w: number,
): P => {
	const mix = (v: number, to: number) => v + (to - v) * w;
	return hand === "R"
		? {
				...p,
				shN: mix(p.shN, a.sh),
				elN: mix(p.elN, a.el),
				abN: mix(p.abN, a.ab),
				wrN: mix(p.wrN, a.wr),
				elbowN: mix(p.elbowN, 0),
				onHipN: mix(p.onHipN, 0),
				foldN: mix(p.foldN, 0),
				teeN: mix(p.teeN, 0),
				onHeadN: mix(p.onHeadN, 0),
				onKneeN: mix(p.onKneeN, 0),
				flexN: mix(p.flexN, 0),
			}
		: {
				...p,
				shF: mix(p.shF, a.sh),
				elF: mix(p.elF, a.el),
				abF: mix(p.abF, a.ab),
				wrF: mix(p.wrF, a.wr),
				elbowF: mix(p.elbowF, 0),
				onHipF: mix(p.onHipF, 0),
				foldF: mix(p.foldF, 0),
				teeF: mix(p.teeF, 0),
				onHeadF: mix(p.onHeadF, 0),
				onKneeF: mix(p.onKneeF, 0),
				flexF: mix(p.flexF, 0),
			};
};

// WITH AN ACT'S ARMS, whatever the rest of him does (see ArmPose `as`): `w` of
// them, the one arm (`hand`) or both - where they hang, where a hand of his
// is put (on his head, over his heart, his face), and most of how the act
// has him lean, turn and hold his head for it.
const ACT_ARM = [
	["shN", "shF"],
	["elN", "elF"],
	["abN", "abF"],
	["wrN", "wrF"],
	["elbowN", "elbowF"],
	["onHipN", "onHipF"],
	["foldN", "foldF"],
	["teeN", "teeF"],
	["onHeadN", "onHeadF"],
	["onKneeN", "onKneeF"],
	["flexN", "flexF"],
	["faceN", "faceF"],
	["heartN", "heartF"],
] as const satisfies [keyof Pose, keyof Pose][];
const ACT_TRUNK = 0.7;
// (How a man stands with nothing on: what an act's lean is from.)
const ACT_LEAN = 6;
const actedOver = <P extends Pose>(
	p: P,
	as: NonNullable<ArmPose["as"]>,
	w: number,
	hand: Hand,
	both: boolean,
): P => {
	const q = poseNow(as.anim, as.phase);
	const out: Pose = { ...p };
	for (const pair of ACT_ARM) {
		for (const k of [0, 1] as const) {
			if (both || (hand === "R") === (k === 0)) {
				const v = q[pair[as.mirror ? 1 - k : k]!];
				out[pair[k]] += (v - out[pair[k]]) * w;
			}
		}
	}
	const t = w * ACT_TRUNK * (both ? 1 : 0.6);
	const side = as.mirror ? -1 : 1;
	out.lean += t * (q.lean - ACT_LEAN);
	out.twist += side * t * q.twist;
	out.tilt += side * t * q.tilt;
	out.nod += t * q.nod;
	out.faceHi += w * (q.faceHi - out.faceHi);
	out.tuck += w * (q.tuck - out.tuck);
	if (both) {
		out.clasp += w * (q.clasp - out.clasp);
		out.claspOut += w * (q.claspOut - out.claspOut);
		out.claspUp += w * (q.claspUp - out.claspUp);
		out.claspApart += w * (q.claspApart - out.claspApart);
	}
	return out as P;
};

// How far his face is in his hand as an act's arm has it (0 to 1): there, he
// looks at nothing round him - his head stays where the hand is.
const faceInHand = ({ as, w }: ArmPose): number => {
	if (!as) {
		return 0;
	}
	const q = poseNow(as.anim, as.phase);
	return w * Math.min(1, Math.max(q.faceN, q.faceF));
};

// A value through an act, from its keys (0 before the first, the last after
// the last), eased between them.
export const keyAt = (keys: [number, number][], u: number): number => {
	if (keys.length === 0 || u <= keys[0]![0]) {
		return keys[0]?.[1] ?? 0;
	}
	for (let i = 1; i < keys.length; i++) {
		const [u1, v1] = keys[i]!;
		if (u <= u1) {
			const [u0, v0] = keys[i - 1]!;
			return v0 + (v1 - v0) * ease(u1 === u0 ? 1 : (u - u0) / (u1 - u0));
		}
	}
	return keys.at(-1)![1];
};

// Up for a dunk, as high as his own reach needs: a typical player's jump,
// less for a seven-footer, more for a guard - so every dunker's hands get
// over the rim. Everything that draws him or puts the ball in his hands
// asks this first; asking twice changes nothing.
const TYPICAL = bodyOf();
const TYPICAL_REACH = standingReach(TYPICAL);
// (Hung on the rim, this far at the most does it pull him, feet.)
const RIM_PULL = 0.4;
export const withBody = (st0: PlayerState, body: Body): PlayerState => {
	const st = st0.tap && !st0.tap.rel ? tapFor(st0, body) : st0;
	const r = st.reach;
	if (r !== undefined && r > 0 && st.z > 0) {
		// Up for a rebound: his hands where a typical player's would get to.
		const more =
			holdBall(body, poseNow(st.anim, st.phase), st.anim).ball.u -
			holdBall(TYPICAL, poseNow(st.anim, st.phase), st.anim).ball.u;
		return { ...st, z: st.z * Math.max(0.3, (r - more) / r), reach: 0 };
	}
	const d = st.dunk;
	if (!d || d.leap <= 0 || st.z <= 0) {
		return st;
	}
	const scale = Math.max(
		0.4,
		(d.leap + TYPICAL_REACH - standingReach(body)) / d.leap,
	);
	const up = { ...st, z: st.z * scale, dunk: { ...d, leap: 0 } };
	if (d.grip <= 0) {
		return up;
	}
	// During a hang the rim supports the body. Resolve any reach deficit
	// at the shoulders by moving the airborne body toward the grip - as
	// much as his hands are on it, and no further than they can pull him: on
	// past that, they slip off it (see the director's dunkTravel).
	const short = shortOfRim(
		body,
		skeleton(body, poseOf(up)),
		up,
		d.rim,
		oneOnRim(st),
		st.mirror === true,
	);
	const pull = Math.hypot(short.f, short.s, short.u) * d.grip;
	const w = pull > RIM_PULL ? (d.grip * RIM_PULL) / pull : d.grip;
	const shift = bodyPoint(up, {
		f: short.f * w,
		s: short.s * w,
		u: short.u * w,
	});
	return { ...up, ...shift, dunk: { ...up.dunk, grip: w } };
};

// HOW FAR HIS ARMS ARE SHORT OF THE RIM: how far his body has to move (his
// own forward, left and up, feet) for the hand or hands on it to reach it
// from his shoulders without lengthening either arm - the same wrist
// targets as onRim. Nothing, with it in reach. Hanging on it, the rim takes
// him that far (see withBody); a body swinging on under it past where his
// arm can hold it, the hand comes off it (see the director's dunk).
export const shortOfRim = (
	body: Body,
	sk: Skeleton,
	st: Placed,
	rim: Pt3,
	single: boolean,
	mirrored: boolean,
): V3 => {
	const c = Math.cos(st.yaw);
	const sn = Math.sin(st.yaw);
	const dx = rim.x - st.x;
	const dy = rim.y - st.y;
	const at = { f: dx * c + dy * sn, s: dx * sn - dy * c, u: rim.z - st.z };
	const reach = body.upper + body.fore;
	let f = 0;
	let s = 0;
	let u = 0;
	for (const side of [-1, 1] as const) {
		if (single && side !== (mirrored ? 1 : -1)) {
			continue;
		}
		const df = at.f - sk.chest.f - f;
		const ds = at.s + side * ((single ? 0 : 0.42) - body.shoulderW) - s;
		const du = at.u - sk.chest.u + body.shoulderDrop - u;
		const length = Math.hypot(df, ds, du);
		if (length > reach) {
			const amount = 1 - reach / length;
			f += df * amount;
			s += ds * amount;
			u += du * amount;
		}
	}
	return { f, s, u };
};

// THE BALL KEPT OFF THE MEN ON HIM (see keepBall.ts): how far it and the
// hands on it go, worked out every ROOM_STEP - him and the men on him as
// they are drawn then, a typical man's build: the ball where his move has
// it, in his hands, or on his dribble from under his hand down the way it
// bounces - each the most of it and those either side, the mean of that
// and those either side, and eased between, as his room off the men round
// him is (see roomAt): kept off a man coming up on him as he comes, not
// thrown round him in a frame.
// (Down the bounce, these shares of the way from his hand to the floor.)
const KEEP_DOWN = [0, 0.25, 0.5, 0.75];
const NO_KEEP: readonly [number, number, number] = [0, 0, 0];
// (Each man's steps kept this many - two seconds' worth: the ball is asked
// for at the top of his bounce, where it left his hands, as well as now.)
const KEEP_KEPT = 64;
const keepRaw = (
	tl: CourtTimeline,
	tr: Track,
	h: number,
): readonly [number, number, number] => {
	// (Only with the ball his, and somebody near him.)
	const seg = tl.ball[ballIndexAt(tl, h)];
	if (
		seg?.kind !== "hold" ||
		seg.pid !== tr.pid ||
		seg.t0 > h ||
		!anyNear(tl, tr, h)
	) {
		return NO_KEEP;
	}
	const st = evalPlain(tl, tr.pid, h, false);
	if (!st.shown || !onHim(st)) {
		return NO_KEEP;
	}
	const guards = guardsAt(tl, tr, h, st);
	if (!guards) {
		return NO_KEEP;
	}
	const body = TYPICAL;
	let balls: V3[] = [];
	let arms: Limb[] = [];
	let sk: Skeleton;
	if (st.holding || st.grip !== undefined) {
		const held = holdOf(st, body, poseOf(st));
		sk = held.sk;
		balls = [held.ball];
		arms = [sk.armR, sk.armL].filter((a) => handOn(a, held.ball));
	} else {
		// On his dribble: his hand on it at the top of the bounce, and as it
		// is now, and the ball all the way down from under that hand toward
		// the floor (see underHand, bounceFloor) - the whole of the bounce
		// kept off them, the same all through it.
		sk = skeleton(body, poseOf(st));
		const hand = st.dribbleHand;
		if (hand !== undefined) {
			const of = (k: Skeleton, x: Hand) => (x === "R" ? k.armR : k.armL);
			const top = of(skeleton(body, poseOf(atTop(st))), hand);
			const from = st.dribbleFrom;
			const up = underPalm(top);
			const down =
				st.dribbleBy && from !== undefined
					? {
							...moveFloor(body, st.dribbleBy, otherHand(from), false),
							u: BALL_R,
						}
					: bounceFloor(st, hand, from !== undefined && from !== hand);
			balls = KEEP_DOWN.map((k) => ({
				f: up.f + (down.f - up.f) * k,
				s: up.s + (down.s - up.s) * k,
				u: up.u + (down.u - up.u) * k,
			}));
			arms = [top, of(sk, hand)];
			if (from !== undefined && from !== hand) {
				arms.push(of(sk, from));
			}
		}
	}
	return (
		(balls.length > 0 && arms.length > 0
			? keptBy(st, body, sk, balls, arms, guards)
			: undefined) ?? NO_KEEP
	);
};
const keepSteps = new WeakMap<
	Track,
	Map<number, readonly [number, number, number]>
>();
const keepStep = (
	tl: CourtTimeline,
	tr: Track,
	h: number,
): readonly [number, number, number] => {
	const steps = perTrack(keepSteps, tr);
	let r = steps.get(h);
	if (r === undefined) {
		r = keepRaw(tl, tr, h);
		keepIn(steps, h, r, KEEP_KEPT);
	}
	return r;
};
// WHAT HIM AT t IS WORKED OUT FROM, a little at a time, that of it not worked out yet:
// as THE FRONT goes - everybody at the steps round it, a man at a time, whom each has a
// hand on, how everybody is off everybody -, then, `keep`, the ball in his hands off the
// men on him. (See ballTrue.ts asksFor. `what` it is, whose, and of which step.)
// (Off everybody at a step: from who has a hand on whom two either side of it, and that
// from everybody as he is by himself three more.)
const ROUND_ON = 5;
const ROUND_PRESS = 2;
const OPEN_FIRST = 8;
type Round = {
	what: number;
	pid?: number;
	t: number;
	// (About how much of it there is: a step of one man's is one.)
	much: number;
	work: () => void;
};
export const roundHim = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	keep: boolean,
): Round[] => {
	const g = stepOf(t);
	const steps = (from: number, to: number) => {
		const out: number[] = [];
		for (let h = from; h <= to; h += ROOM_STEP) {
			out.push(h);
		}
		return out;
	};
	const out: Round[] = [];
	const [from, to] = keep ? [-3, 4] : [-1, 2];
	const kept = together(apartSteps, tl);
	const apart = steps(g + from * ROOM_STEP, g + to * ROOM_STEP).filter(
		(h) => !kept.has(h),
	);
	if (apart.length > 0) {
		const a = apart[0]!;
		const b = apart.at(-1)!;
		for (const { pid: his } of standingAt(tl, g)) {
			const tr = tl.tracks.get(his)!;
			const open = perTrack(openSteps, tr);
			for (const h of steps(
				a - ROUND_ON * ROOM_STEP,
				b + ROUND_ON * ROOM_STEP,
			)) {
				if (!open.has(h)) {
					out.push({
						what: 1,
						pid: his,
						t: h,
						// (None of him yet: how he came to it, his strides, his steps.)
						much:
							open.size === 0 || h === a - ROUND_ON * ROOM_STEP
								? OPEN_FIRST
								: 1,
						work: () => {
							openAtStep(tl, tr, h);
						},
					});
				}
			}
		}
		const pressed = pressSteps.get(tl);
		for (const h of steps(
			a - ROUND_PRESS * ROOM_STEP,
			b + ROUND_PRESS * ROOM_STEP,
		)) {
			if (!pressed?.has(h)) {
				out.push({
					what: 2,
					t: h,
					much: 4,
					work: () => {
						pressStep(tl, h);
					},
				});
			}
		}
		for (const h of apart) {
			out.push({
				what: 3,
				t: h,
				much: 4,
				work: () => {
					apartStep(tl, h);
				},
			});
		}
	}
	const tr = keep ? tl.tracks.get(pid) : undefined;
	if (tr) {
		const his = perTrack(keepSteps, tr);
		for (const h of steps(g - 2 * ROOM_STEP, g + 3 * ROOM_STEP)) {
			if (!his.has(h)) {
				out.push({
					what: 4,
					pid,
					t: h,
					much: 2,
					work: () => {
						keepStep(tl, tr, h);
					},
				});
			}
		}
	}
	return out;
};
const keepCurves = new WeakMap<Track, Map<number, Float64Array>>();
const keepAt = (
	tl: CourtTimeline,
	pid: number,
	t: number,
): readonly [number, number, number] | undefined => {
	const tr = tl.tracks.get(pid);
	if (!tr) {
		return undefined;
	}
	const g = stepOf(t);
	const curves = perTrack(keepCurves, tr);
	let m = curves.get(g);
	if (!m) {
		// (Each step as the most of it and those either side - kept off
		// him a little before he comes up, and while he is on him, not only
		// at the steps he is deepest in.)
		const most = (h: number) => {
			let best = keepStep(tl, tr, h);
			let bestL = Math.hypot(best[0], best[1], best[2]);
			for (const x of [h - ROOM_STEP, h + ROOM_STEP]) {
				const r = keepStep(tl, tr, x);
				const L = Math.hypot(r[0], r[1], r[2]);
				if (L > bestL) {
					best = r;
					bestL = L;
				}
			}
			return best;
		};
		m = stepMeans(3, g, most);
		keepIn(curves, g, m, KEEP_KEPT);
	}
	if (m.every((v) => v === 0)) {
		return undefined;
	}
	const u = (t - g) / ROOM_STEP;
	const k = [0, 1, 2].map((i) =>
		Math.round(
			curveThrough(m[i * 4]!, m[i * 4 + 1]!, m[i * 4 + 2]!, m[i * 4 + 3]!, u) /
				KEEP_STEP,
		),
	) as [number, number, number];
	return k[0] === 0 && k[1] === 0 && k[2] === 0 ? undefined : k;
};
// How much a hand of his is on his dribble (0 to 1): the one it is in, or
// leaves, all of it; one it comes to, or has left, less and less the further
// off that is (see Bears). (Kept off the men on him, or not, by whose hand it
// was at that very moment, his other hand jumped a foot as it came over.)
export const handDribbles = (st: PlayerState, hand: Hand): number => {
	const on = st.goes?.on;
	const has =
		st.dribble !== undefined &&
		(st.dribbleHand === hand || (!on && st.dribbleFrom === hand));
	return has ? 1 : (on?.[hand === "R" ? 0 : 1] ?? 0);
};
// (A hand of his on the ball - holding it, or on his dribble - gone where
// the ball is kept.)
const keptHand = (arm: Limb, st: PlayerState, hand: Hand): Limb => {
	const w = st.keep ? handDribbles(st, hand) : 0;
	return w <= 0
		? arm
		: keptArm(
				arm,
				w === 1
					? st.keep!
					: [st.keep![0] * w, st.keep![1] * w, st.keep![2] * w],
			);
};
// His skeleton with the hands on his dribble where the ball is kept (see
// keepBall.ts) - as the ball under them is (see underHand).
export const keptDribble = (sk: Skeleton, st: PlayerState): Skeleton =>
	st.keep && !st.holding && st.grip === undefined
		? {
				...sk,
				armR: keptHand(sk.armR, st, "R"),
				armL: keptHand(sk.armL, st, "L"),
			}
		: sk;

// HIS ARMS AS THEY ARE DRAWN, his hands not yet kept off the men (see
// handsOff.ts): on the ball he holds, closing on it or coming off it (see
// gripped), his dribble kept off the men on him, pushing the ball down,
// on the rim. Whatever draws him (sculpt.ts build) and whatever keeps his
// hands off the men ask this, so the two agree.
export const armsDrawn = (
	st: PlayerState,
	body: Body,
	q: Pose = poseOf(st),
	held: { sk: Skeleton } | undefined = st.holding || st.grip !== undefined
		? holdOf(st, body, q)
		: undefined,
): Skeleton => {
	const sk = ridden(
		armsThrown(
			pushedOn(
				held
					? gripped(held.sk, st, body, q)
					: keptDribble(onRim(skeleton(body, q), st, body), st),
				st,
			),
			st,
			body,
		),
		st,
	);
	const by = st.cut && cutOf(st.cut, body);
	return clearOfRing(by ? cutOn(sk, by, st.cut!.w) : sk, st);
};

// HIS HANDS GO WITH THE BALL (see ballTrue.ts): holding it, the ball and they
// go as far as his arms do (see holdOf); taking it or just after he let it go,
// each hand by as much as it is on it.
export type WithBall = { by?: V3; R?: V3; L?: V3 };
const ridden = (sk: Skeleton, st: PlayerState): Skeleton => {
	const r = st.withBall;
	return r?.R || r?.L
		? {
				...sk,
				armR: r.R ? armRidden(sk.armR, r.R, 1) : sk.armR,
				armL: r.L ? armRidden(sk.armL, r.L, 1) : sk.armL,
			}
		: sk;
};
const armRidden = (arm: Limb, by: V3, w: number): Limb =>
	w > 0
		? armMoved(arm, withinArm(arm, { f: by.f * w, s: by.s * w, u: by.u * w }))
		: arm;
// (No farther than his arm is long: past that it swings round with it, as straight as
// it goes. Only stopped where it got to the end of itself, an arm already straight didn't
// go with it at all.)
const withinArm = (arm: Limb, by: V3): V3 => {
	const { root, end } = arm;
	const f = end.f + by.f - root.f;
	const s = end.s + by.s - root.s;
	const u = end.u + by.u - root.u;
	const far = Math.hypot(f, s, u);
	const all = armLong(arm);
	if (far <= all) {
		return by;
	}
	const k = all / far;
	return {
		f: root.f + f * k - end.f,
		s: root.s + s * k - end.s,
		u: root.u + u * k - end.u,
	};
};
const armLong = ({ root, mid, end }: Limb): number =>
	(Math.hypot(mid.f - root.f, mid.s - root.s, mid.u - root.u) +
		Math.hypot(end.f - mid.f, end.s - mid.s, end.u - mid.u)) *
	0.999;

// A world point in his own frame - forward, to his left, up from his feet.
export const toBody = (st: PlayerState, p: Pt3): V3 => {
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	const dx = p.x - st.x;
	const dy = p.y - st.y;
	return { f: dx * c + dy * s, s: dx * s - dy * c, u: p.z - st.z };
};

// (An arm part the way to another, each bone its own length - see mixArm.)
export const mixLimb = (a: Limb, b: Limb, w: number, side: 1 | -1): Limb =>
	mixArm({ ...a, tip: a.tip ?? a.end }, { ...b, tip: b.tip ?? b.end }, w, side);

// The ball just come into his hands: his arms part the way from where they
// were to it (see grip).
export const gripped = (
	held: Skeleton,
	st: PlayerState,
	body: Body,
	q: Pose,
): Skeleton => {
	const g = st.grip;
	if (g === undefined || g >= 1) {
		return held;
	}
	const from = st.gripFrom && gripArmsOf(st.gripFrom);
	const free = onRim(skeleton(body, from ? { ...q, ...from } : q), st, body);
	// (Off his dribble, kept off the men on him as it was on it.)
	return {
		...held,
		armR: mixLimb(keptHand(free.armR, st, "R"), held.armR, g, -1),
		armL: mixLimb(keptHand(free.armL, st, "L"), held.armL, g, 1),
	};
};

// The ball in his hands and his arms on it, the way his move holds it - and,
// easing out of a move that held it another way (in both hands, into one
// that has it all in one hand from the start - cupped for a windmill out of
// a rebound, pushed out for a pass, pulled round in a spin - or up on his
// shooting hand), where that one had it as it changed, as much as his arms
// are still in it: it goes over from the one hold to the other, not across
// in a frame.
// Whatever draws him and whatever puts the ball in his hands both ask
// this, so the two agree.
export const holdOf = (
	st: PlayerState,
	body: Body,
	q: Pose,
): { sk: Skeleton; ball: V3 } => {
	const moved = holdAsMoved(st, body, q);
	const h = st.throws ? heldThrown(moved, st, body) : moved;
	// (Kept off the men on him - see keepBall.ts: the ball, and the hands
	// on it with it, as far as his arms go.)
	const kept = st.keep ? heldMoved(h, st.keep) : h;
	if (plain) {
		return kept;
	}
	// (On its way down out of his hand into the ring: see slammed.)
	if (st.slam?.ball) {
		const at = toBody(st, st.slam.ball);
		return heldMoved(kept, [
			(at.f - kept.ball.f) / KEEP_STEP,
			(at.s - kept.ball.s) / KEEP_STEP,
			(at.u - kept.ball.u) / KEEP_STEP,
		]);
	}
	// (And out of his own face and chest: see ownBody.ts.)
	const { armR, armL } = kept.sk;
	const off = heldClear(
		solidInto(HOLDER, body, kept.sk, neckLook(st), bowed(q, kept.sk)),
		kept.ball,
		[
			[armR, -1, onBallShare(armR, kept.ball)],
			[armL, 1, onBallShare(armL, kept.ball)],
		],
	);
	const clear = off
		? heldMoved(kept, [off.f / KEEP_STEP, off.s / KEEP_STEP, off.u / KEEP_STEP])
		: kept;
	// (Held another way in his last move: over from there, his hands with it.)
	const from = st.cut && cutOf(st.cut, body)?.ball;
	let own = clear;
	if (from) {
		const w = st.cut!.w[2];
		const { ball } = clear;
		own = {
			...clear,
			ball: v3(ball.f + from.f * w, ball.s + from.s * w, ball.u + from.u * w),
		};
	}
	// (As it comes into his hands, as they carry it and send it on its way: see
	// ballTrue.ts.)
	const by = st.holding ? st.withBall?.by : undefined;
	if (!by) {
		return own;
	}
	const { sk, ball } = own;
	return {
		sk: {
			...sk,
			armR: armRidden(sk.armR, by, onBallShare(sk.armR, ball)),
			armL: armRidden(sk.armL, by, onBallShare(sk.armL, ball)),
		},
		ball: v3(ball.f + by.f, ball.s + by.s, ball.u + by.u),
	};
};
// How far a ball on its way into his hands has to go to be out of him: his head,
// his trunk, his legs (his own frame, feet).
export const ballClear = (
	st: PlayerState,
	body: Body,
	ball: V3,
): V3 | undefined => {
	const q = poseOf(st);
	const sk = skeleton(body, q);
	return heldClear(
		solidInto(HOLDER, body, sk, neckLook(st), bowed(q, sk)),
		ball,
		[],
	);
};
const HOLDER = newSolid();
// (The ball and the hands on it gone that way, KEEP_STEPs of it.)
const heldMoved = (
	h: { sk: Skeleton; ball: V3 },
	by: readonly [number, number, number],
): { sk: Skeleton; ball: V3 } => {
	const k = keptWithin([h.sk.armR, h.sk.armL], h.ball, by);
	const on = (arm: Limb) => keptWith(arm, h.ball, k);
	return {
		sk: { ...h.sk, armR: on(h.sk.armR), armL: on(h.sk.armL) },
		ball: {
			f: h.ball.f + k[0] * KEEP_STEP,
			s: h.ball.s + k[1] * KEEP_STEP,
			u: h.ball.u + k[2] * KEEP_STEP,
		},
	};
};
const holdAsMoved = (
	st: PlayerState,
	body: Body,
	q: Pose,
): { sk: Skeleton; ball: V3 } => {
	// (His hands still closing on it, it goes where they will have it once
	// they are on it - his pose as it will be then, carrying it eased over
	// from his last move as that one is: not carried his move's way all at
	// once, and then eased back toward the last one's the moment they are
	// on it, the ball jumping in his hands.)
	// Both grips ride the same blended skeleton. Rebuilding the outgoing
	// pose here loses the player's stance and blends the arm motion twice.
	const pose =
		st.grip !== undefined
			? poseOf({ ...st, grip: undefined, holding: true })
			: q;
	const h = heldThrough(body, pose, st, 1, st.goes);
	return st.ballAt ? carryAt(body, h, pose, st.ballAt) : h;
};
// The ball in his hands as a move has it, eased out of the way the one before
// had it - and that out of the one before it: his legs changing part way into
// a pass, what he is easing out of is the pass itself, his hands still on
// their way to it from where he held it.
// (And how much his hands on it are the film's, in any he is easing out of:
// through one he was hardly in, too, or they went over in a frame.)
const filmChanges = (
	x: Pick<PlayerState, "from">,
	goes: Bears | undefined,
	filmed: number,
): boolean => {
	for (let f = x.from; f?.held && (f.arms ?? f.w) > 0; f = f.from) {
		if (armsHeld(f, goes) !== filmed) {
			return true;
		}
	}
	return false;
};
const heldThrough = (
	body: Body,
	pose: Pose,
	x: Pick<PlayerState, "anim" | "mirror" | "from" | "dribble">,
	share: number,
	goes: Bears | undefined,
): HeldBall => {
	const own = holdBall(body, pose, x.anim, false, x.mirror === true);
	const filmed = armsHeld(x, goes);
	let now = own;
	if (filmed > 0) {
		const pass = goes?.shot ? undefined : goes?.pass;
		now = holdBetween(body, pose, pass?.one, pass?.w);
		if (goes?.shot) {
			const { on, left, guide } = goes.shot;
			// (The ball set on his hand as a shooter's is - his elbows out as far as
			// that man had them, not under the ball one moment and out the next.)
			const set = holdBall(body, pose, "shoot", false, left, true);
			const { armR, armL } = now.sk;
			now = holdOver(
				now,
				{
					ball: set.ball,
					sk: {
						...set.sk,
						armR: elbowAs(set.sk.armR, armR),
						armL: elbowAs(set.sk.armL, armL),
					},
				},
				on,
			);
			if (guide > 0) {
				now = guideOff(now, skeleton(body, pose), left, guide);
			}
		}
		now = holdOver(own, now, filmed);
	}
	const f = x.from;
	const w = f ? (f.arms ?? f.w) : 0;
	if (
		!f ||
		!f.held ||
		share * w <= 0.005 ||
		(!gripChanges(x) && !filmChanges(x, goes, filmed))
	) {
		return now;
	}
	const was = heldThrough(body, pose, f, share * w, goes);
	return holdOver(now, was, w);
};
// (Over from the one hold of it to the other, so far.)
type HeldBall = { sk: Skeleton; ball: V3 };
// (His hand where it is, his elbow out the way it is in `as`.)
const elbowAs = (arm: Limb, { root, mid }: Limb): Limb =>
	armSent(arm, STILL, 0, {
		f: mid.f - root.f,
		s: mid.s - root.s,
		u: mid.u - root.u,
	});
const STILL: V3 = { f: 0, s: 0, u: 0 };
// (His other hand off it as he shoots it, so far: to where that man had his.)
const guideOff = (
	h: HeldBall,
	own: Skeleton,
	left: boolean,
	w: number,
): HeldBall => ({
	sk: left
		? { ...h.sk, armR: mixLimb(h.sk.armR, own.armR, w, -1) }
		: { ...h.sk, armL: mixLimb(h.sk.armL, own.armL, w, 1) },
	ball: h.ball,
});
const holdOver = (now: HeldBall, was: HeldBall, w: number): HeldBall => ({
	sk: {
		...now.sk,
		armR: mixLimb(now.sk.armR, was.sk.armR, w, -1),
		armL: mixLimb(now.sk.armL, was.sk.armL, w, 1),
	},
	ball: {
		f: now.ball.f + (was.ball.f - now.ball.f) * w,
		s: now.ball.s + (was.ball.s - now.ball.s) * w,
		u: now.ball.u + (was.ball.u - now.ball.u) * w,
	},
});
// Held another way, or in the other hand, in any of the moves he is still
// easing out of.
const gripChanges = (
	x: Pick<PlayerState, "anim" | "mirror" | "from">,
): boolean => {
	const grip = gripOf(x.anim);
	for (let f = x.from; f?.held && (f.arms ?? f.w) > 0; f = f.from) {
		if (
			gripOf(f.anim) !== grip ||
			(f.mirror === true) !== (x.mirror === true)
		) {
			return true;
		}
	}
	return false;
};

// Up for the tip, as high as his own reach needs to get his hand to the ball
// (his jump worked out by his height as the game goes by it: see director.ts
// tipLeapOf - or a typical player's, for a block) - and where the ball is from
// his feet up there.
const reaches = new Map<number, number>();
const standsTo = (inches: number): number => {
	let r = reaches.get(inches);
	if (r === undefined) {
		r = standingReach(bodyOf(inches));
		reaches.set(inches, r);
	}
	return r;
};
const tapFor = (st: PlayerState, body: Body): PlayerState => {
	const t = st.tap!;
	const { up } = t;
	const z = up
		? st.z * Math.max(0.4, 1 + (up.reach - standingReach(body)) / up.leap)
		: st.z;
	const at = { ...st, z };
	return { ...at, tap: { ...t, rel: toBody(at, t.at) } };
};
// His tipping hand up to where it meets the ball; a hand going at a ball or at
// an arm (see SWIPES), its palm on the near side of it, a ball's width short of
// its middle.
const TAP_SHORT = 0.42;
const onBall = (sk: Skeleton, st: PlayerState, body: Body): Skeleton => {
	const t = st.tap;
	if (!t || t.w <= 0) {
		return sk;
	}
	const at = t.rel ?? toBody(st, t.at);
	const right = !st.mirror;
	const arm = right ? sk.armR : sk.armL;
	const side = right ? -1 : 1;
	const sh = arm.root;
	const d = {
		f: at.f - sh.f,
		s: at.s - sh.s,
		u: at.u - sh.u,
	};
	const L = Math.hypot(d.f, d.s, d.u) || 1;
	const k = Math.max(0, L - (t.wrist ? 0 : TAP_SHORT)) / L;
	const hand = armOff(
		body,
		sk,
		{ f: sh.f + d.f * k, s: sh.s + d.s * k, u: sh.u + d.u * k },
		t.wr ?? 20,
		side,
	);
	return right
		? { ...sk, armR: mixLimb(sk.armR, hand, t.w, -1) }
		: { ...sk, armL: mixLimb(sk.armL, hand, t.w, 1) };
};

// A HAND GOING AT SOMETHING - a hack, a reach in, a poke at his dribble -
// steered onto it as it gets there (see onBall), not swung through the air
// beside it: through each move, how far on its way to it the hand is.
const SWIPES: Partial<Record<AnimName, [number, number][]>> = {
	hack: [
		[0.16, 0],
		[0.38, 1],
		[0.56, 1],
		[0.78, 0],
	],
	reach: [
		[0.2, 0],
		[0.42, 1],
		[0.58, 1],
		[0.8, 0],
	],
	poke: [
		[0.14, 0],
		[0.34, 1],
		[0.56, 1],
		[0.76, 0],
	],
};
// (Only what is in reach of his arm - this many times its length from his
// shoulder - and his hand on the near side of it.)
const SWIPE_REACH = 1.25;
// (The men a swipe at a man can be at, across the floor.)
const SWIPE_NEAR = 6;
// The ball - another man's, or loose - if it is in reach of the hand he
// goes at it with; or else the nearest hand of a man of theirs. In his own
// frame, from his feet, with how far on its way there his hand is.
// (How much of the way there his hand is, as his pose shows it: easing out of
// one swipe into another - or out of a swipe into anything else - as much of
// each as his arms are of each, not the new one's all at once.)
const swipeWeight = (st: PlayerState): number => {
	const keys = SWIPES[st.anim];
	const own = keys ? keyAt(keys, st.phase) : 0;
	const f = st.from;
	const fa = f ? (f.arms ?? f.w) : 0;
	if (!f || fa <= 0) {
		return own;
	}
	const fk = SWIPES[f.anim];
	const was =
		fk && (f.mirror === true) === (st.mirror === true) ? keyAt(fk, f.phase) : 0;
	return own + (was - own) * fa;
};
// (Steered on as it comes into reach, from SWIPE_EASE of his reach in - not
// snapped onto it the frame it is in - and only onto what is in front of his
// shoulder, from SWIPE_BACK behind it on: never wrenched round behind him.)
const SWIPE_EASE = 0.2;
const SWIPE_BACK = 0.25;
// (Two things in reach - the ball, a man's two hands - his hand goes at the
// surest, the others' pull on it falling away steeply; the ball first.)
const SWIPE_SHARP = 4;
const SWIPE_BALL = 4;
export const swipeOnto = (
	st: PlayerState,
	body: Body,
	ball: Pt3 & { holder?: number },
	others: { st: PlayerState; body: Body }[],
	teamOf: (pid: number) => number | undefined,
): PlayerState["tap"] => {
	if (st.holding || (!SWIPES[st.anim] && !(st.from && SWIPES[st.from.anim]))) {
		return undefined;
	}
	const w = swipeWeight(st);
	if (w <= 0) {
		return undefined;
	}
	const sk = skeleton(body, poseOf(st));
	const arm = st.mirror ? sk.armL : sk.armR;
	const sh = bodyPoint(st, arm.root);
	const most =
		(body.upper + body.fore + body.handR * 2.2) * SWIPE_REACH + TAP_SHORT;
	// How surely it is his to go at (0 to 1): in reach, and in front of him.
	const sure = (p: Pt3) => {
		const d = Math.hypot(p.x - sh.x, p.y - sh.y, p.z - sh.z);
		const inReach =
			1 - smooth01((d - most * (1 - SWIPE_EASE)) / (most * SWIPE_EASE));
		if (inReach <= 0) {
			return 0;
		}
		const ahead = toBody(st, p).f - arm.root.f;
		return inReach * smooth01((ahead + SWIPE_BACK) / (2 * SWIPE_BACK));
	};
	const theirs =
		ball.holder === undefined ||
		(teamOf(ball.holder) !== undefined && teamOf(ball.holder) !== st.team);
	const marks: { p: Pt3; c: number; k: number }[] = [];
	if (theirs) {
		const c = sure(ball);
		if (c > 0) {
			marks.push({ p: ball, c, k: SWIPE_BALL });
		}
	}
	for (const o of others) {
		if (
			o.st === st ||
			o.st.team === st.team ||
			Math.hypot(o.st.x - st.x, o.st.y - st.y) > SWIPE_NEAR
		) {
			continue;
		}
		for (const which of ["near", "far"] as const) {
			const h = handWorld(o.st, o.body, which);
			const c = sure(h);
			if (c > 0) {
				marks.push({ p: h, c, k: 1 });
			}
		}
	}
	if (marks.length === 0) {
		return undefined;
	}
	let sum = 0;
	let x = 0;
	let y = 0;
	let z = 0;
	let c = 0;
	for (const m of marks) {
		const k = m.k * pow(m.c, SWIPE_SHARP);
		sum += k;
		x += m.p.x * k;
		y += m.p.y * k;
		z += m.p.z * k;
		c = Math.max(c, m.c);
	}
	const at = { x: x / sum, y: y / sum, z: z / sum };
	return { at, w: w * c, rel: toBody(st, at) };
};

// A HAND UP AT A JUMPER GOES AT THE BALL. Men on a shooter don't put an arm
// straight up beside him: the hand is out over him, at where the ball leaves
// his (this season's NBA tracking, 71 games: the nearest hand 27 inches from
// the ball at the middle long two, 40 at the middle three). So, up at a shot
// out on the floor (see Act.aim), that arm is steered from his shoulder at the
// spot the ball is let go from, wherever he and the shooter really are - as far
// as his arm goes, and no lower than AIM_LEAST however far off he is: from out
// there it is a hand up in the ball's way, not one held out at the man. (In
// close to the rim he goes straight up: see rimWall.ts.) For the picture, like
// a swipe: nothing staged goes by it.
const AIMS: [number, number][] = [
	[0, 1],
	[0.66, 1],
	[0.9, 0],
];
// (Up from level at the least, and as far past the end of his arm as leaves it
// all but straight.)
const AIM_LEAST = 1.11;
const AIM_LONG = 1.22;
const AIM_WRIST = -6;
// (Radians round from straight ahead of him.)
const AIM_ROUND = 0.75;
const AIM_ACROSS = 0.9;
const AIM_GONE = 2.3;
const AIM_TURNING = 1;
// (How much of it he is doing: as much as his arms are up out of what he did
// before.)
const aiming = (st: PlayerState): number => {
	const f = st.from;
	return keyAt(AIMS, st.phase) * (1 - (f ? (f.arms ?? f.w) : 0));
};
// AND ALL OF HIM GOES WITH IT: out over his feet, the shoulder of the hand that
// is up turned in at the ball and lifted, the other one back and down (degrees;
// half the turn with both hands up).
const AIM_LEAN = 9;
const AIM_TURN = 26;
const AIM_LIFT = 10;
// (And up out of his stance for it, this much of the bend out of his legs.)
const AIM_TALL = 0.5;
const reachesUp = (p: Pose, st: PlayerState): Pose => {
	const w = st.aim === undefined || plain ? 0 : aiming(st);
	if (w <= 0) {
		return p;
	}
	const side =
		(st.mirror ? -w : w) *
		(baseOf(st.anim) === "contest" && st.anim !== "contestTwo" ? 1 : 0.5);
	const up = 1 - AIM_TALL * w;
	return {
		...p,
		hipN: p.hipN * up,
		hipF: p.hipF * up,
		kneeN: p.kneeN * up,
		kneeF: p.kneeF * up,
		lean: p.lean + AIM_LEAN * w,
		twist: p.twist + AIM_TURN * side,
		tilt: p.tilt + AIM_LIFT * side,
	};
};
// (Where each shot is let go from, worked out once for the man as he is built.)
const letGoSpots = new WeakMap<BallSeg, { body: Body; at: Pt3 }>();
const letGoSpot = (
	tl: CourtTimeline,
	release: number,
	bodyFor: (pid: number) => Body,
): Pt3 | undefined => {
	const i = ballIndexAt(tl, release);
	const seg = tl.ball[i];
	if (seg?.kind !== "fly" || !("pid" in seg.from)) {
		return undefined;
	}
	const body = bodyFor(seg.from.pid);
	let spot = letGoSpots.get(seg);
	if (spot?.body !== body) {
		spot = { body, at: thrownFrom(tl, i, seg, bodyFor, 0) };
		letGoSpots.set(seg, spot);
	}
	return spot.at;
};
export const contestOnto = (
	tl: CourtTimeline,
	st: PlayerState,
	body: Body,
	bodyFor: (pid: number) => Body,
): PlayerState["tap"] => {
	if (st.aim === undefined || st.holding || st.tap) {
		return undefined;
	}
	const up = aiming(st);
	const ball = up > 0 ? letGoSpot(tl, st.aim, bodyFor) : undefined;
	if (!ball) {
		return undefined;
	}
	const sk = skeleton(body, poseOf(st));
	const sh = (st.mirror ? sk.armL : sk.armR).root;
	const at = toBody(st, ball);
	const d = { f: at.f - sh.f, s: at.s - sh.s, u: at.u - sh.u };
	// (No farther round to that side of him than AIM_ROUND, or across him - and
	// not at all at one well round behind him: he hasn't turned to it yet.)
	const out = st.mirror ? 1 : -1;
	const round = Math.atan2(out * d.s, d.f);
	const w = up * smooth01((AIM_GONE - Math.abs(round)) / AIM_TURNING);
	if (w <= 0) {
		return undefined;
	}
	const way = Math.max(-AIM_ACROSS, Math.min(AIM_ROUND, round));
	const far = Math.hypot(d.f, d.s);
	d.f = far * Math.cos(way);
	d.s = out * far * Math.sin(way);
	d.u = Math.max(d.u, far * AIM_LEAST);
	const L = Math.hypot(far, d.u);
	const k =
		Math.min(L, (body.upper + body.fore) * AIM_LONG + TAP_SHORT) / (L || 1);
	const rel = { f: sh.f + d.f * k, s: sh.s + d.s * k, u: sh.u + d.u * k };
	return { at: ball, w, rel, wr: AIM_WRIST };
};

// HIS HAND ON IT, WHEREVER THE BALL GOES. His dribble's hand is over the
// ball by the way his arm works it (see dribbleArm in poses.ts); the ball
// goes round his legs, though, and out of his hands the first time it goes
// down from where he had it (see onDribble) - and his hand goes with it: put
// on it, over the top, as long as he has it, and no nearer his legs than the
// ball would be between. For the picture: put on him once the ball is worked
// out (see momentAt in scene.ts), as a hand going at another man's ball is -
// where the ball goes is not changed by it.
// (Onto it over the first PUSH_ONTO of its way down out of his hands - off
// the side of it, where he held it, over the top.)
const PUSH_ONTO = 0.6;
// (Less than that far, feet, he is on it.)
const PUSH_LEAST = 0.005;
// (`kept`: it is in his hand all along, whatever of its bounce he is at - see
// ballTrue.ts.)
export const pushOnto = (
	tl: CourtTimeline,
	t: number,
	st: PlayerState,
	ball: BallState,
	body: Body,
	kept = false,
): PlayerState["push"] => {
	if (
		st.dribble === undefined ||
		st.dribbleHand === undefined ||
		st.inHand === undefined ||
		ball.holder !== st.pid
	) {
		return undefined;
	}
	const [off, on] = st.inHand;
	const ph = st.dribble;
	const to = st.dribbleHand;
	const from = st.dribbleFrom ?? to;
	const move = st.dribbleBy;
	const down = move ? MOVE_BALL[move].down : DOWN;
	const across = st.dribbleFrom !== undefined;
	const goes = across ? otherHand(from) : from;
	const arms = armsDrawn(st, body);
	const onto = (hand: Hand, x: number, has: boolean): V3 | undefined => {
		const arm = hand === "R" ? arms.armR : arms.armL;
		const own = underPalm(arm, st.round?.[hand === "R" ? 0 : 1]);
		const p = bodyPoint(st, own);
		const at = toBody(
			st,
			has ? ball : offHisLegs(p, st, body, from, goes, x, down, move),
		);
		// (Taken across, less of it as he is done with it, or before he comes
		// down for it.)
		const w = !has
			? across
				? palmDown(ph, st.inHand!, hand === from)
				: 1
			: x < down
				? 1 - (1 - smooth01(x / off / PUSH_ONTO)) * (st.grip ?? 0)
				: 1;
		const by = {
			f: (at.f - own.f) * w,
			s: (at.s - own.s) * w,
			u: (at.u - own.u) * w,
		};
		if (w < 1 && has) {
			// (Coming over the top of it off the side of it, round it - his
			// palm as far from the middle of it as with the ball in it - not
			// through it.)
			const m = palmOf(arm);
			const f = m.f + by.f - at.f;
			const s = m.s + by.s - at.s;
			const u = m.u + by.u - at.u;
			const far = Math.hypot(f, s, u);
			const need = Math.hypot(own.f - m.f, own.s - m.s, own.u - m.u);
			if (far < need && far > 1e-6) {
				const k = need / far - 1;
				by.f += f * k;
				by.s += s * k;
				by.u += u * k;
			}
		}
		return Math.hypot(by.f, by.s, by.u) > PUSH_LEAST ? by : undefined;
	};
	const push: { R?: V3; L?: V3 } = {};
	if (across || ph < down) {
		const has = kept && ph < down;
		const by = onto(from, has ? ph : Math.min(ph, off), has || ph <= off);
		if (by) {
			push[from] = by;
		}
	}
	if (across || ph >= down) {
		const has = kept && ph >= down;
		const by = onto(goes, has ? ph : Math.max(ph, on), has || ph >= on);
		if (by) {
			push[goes] = by;
		}
	}
	return push.R || push.L ? push : undefined;
};
// Which hand of his it is in, dribbling: the one that puts it down, then the one it
// comes back up to.
export const dribblesWith = (st: PlayerState): Hand | undefined => {
	const to = st.dribbleHand;
	if (st.dribble === undefined || to === undefined) {
		return undefined;
	}
	const down = st.dribbleBy ? MOVE_BALL[st.dribbleBy].down : DOWN;
	return st.dribble >= down
		? st.dribbleFrom === undefined
			? to
			: otherHand(st.dribbleFrom)
		: (st.dribbleFrom ?? to);
};
// DOWN TO IT WHERE IT LIES. A ball on the floor he is about to pick up: his
// hands go to the ball itself as he gets down there - it lies a hand's width
// this side or that of where his bend would have them, by how he came in on
// it and how long his arms are - and are on it as he takes it, not closed on
// nothing beside it with the ball jumped up into them. And on it still as it
// comes up into how he holds it (see takenOver). For the picture, as pushOnto
// is.
// (Over this long before he has it, ms; as far as this, feet, and never past
// the ends of his arms.)
const DOWN_TO_MS = 220;
const DOWN_TO_MOST = 1.2;
export const downTo = (
	tl: CourtTimeline,
	t: number,
	st: PlayerState,
	ball: BallState,
	body: Body,
): Pick<PlayerState, "push" | "grip" | "withBall"> | undefined => {
	if (st.anim !== "pickup" && st.from?.anim !== "pickup") {
		return undefined;
	}
	const bi = ballIndexAt(tl, t);
	let w: number;
	if (ball.holder === undefined) {
		const next = tl.ball[bi + 1];
		if (
			next?.kind !== "hold" ||
			next.pid !== st.pid ||
			next.t0 - t >= DOWN_TO_MS
		) {
			return undefined;
		}
		w = smooth01(1 - (next.t0 - t) / DOWN_TO_MS);
	} else {
		const over = ball.holder === st.pid ? takenOver(tl, bi) : undefined;
		if (!over || t >= over.until) {
			return undefined;
		}
		w = 1;
	}
	// (His hands come to be how they hold it - one either side of it, their
	// fingers round it - as they get there, not through it.)
	const b = withBody({ ...st, grip: w, withBall: undefined }, body);
	const q = poseOf(b);
	const held = holdOf(b, body, q);
	const sk = armsDrawn(b, body, q, held);
	const at = toBody(b, ball);
	const by = {
		f: at.f - held.ball.f,
		s: at.s - held.ball.s,
		u: at.u - held.ball.u,
	};
	const far = Math.hypot(by.f, by.s, by.u);
	const k = w * Math.min(1, DOWN_TO_MOST / Math.max(far, 1e-6));
	const arm = (l: Limb): V3 => {
		const long =
			Math.hypot(l.mid.f - l.root.f, l.mid.s - l.root.s, l.mid.u - l.root.u) +
			Math.hypot(l.end.f - l.mid.f, l.end.s - l.mid.s, l.end.u - l.mid.u);
		const f = l.end.f + by.f * k - l.root.f;
		const s = l.end.s + by.s * k - l.root.s;
		const u = l.end.u + by.u * k - l.root.u;
		const m = Math.min(1, (long * 0.995) / (Math.hypot(f, s, u) || 1));
		return {
			f: l.root.f + f * m - l.end.f,
			s: l.root.s + s * m - l.end.s,
			u: l.root.u + u * m - l.end.u,
		};
	};
	return {
		grip: w,
		withBall: undefined,
		...(far > PUSH_LEAST ? { push: { R: arm(sk.armR), L: arm(sk.armL) } } : {}),
	};
};
// (His arms, that much onto it.)
export const pushedOn = (sk: Skeleton, st: PlayerState): Skeleton => {
	const p = st.push;
	return p
		? {
				...sk,
				armR: p.R ? armMoved(sk.armR, p.R) : sk.armR,
				armL: p.L ? armMoved(sk.armL, p.L) : sk.armL,
			}
		: sk;
};

// Only the hand he threw it down with on the rim: his move's way of hanging
// on it, or through it too fast for the other to get there (see the
// director's dunkTravel).
export const oneOnRim = (st: PlayerState): boolean =>
	st.dunk?.one === true || "oneArmRim" in ANIMS[st.anim];

// HIS HANDS ON THE RIM: the one he threw it down with (the left, his dunk done
// the other way round), or both - hanging on it, and as his arm comes through
// from the slam (see slammed). Over the front of the iron from outside it (see
// ironHands.ts).
export const onRim = (sk: Skeleton, st: PlayerState, body: Body): Skeleton => {
	const d = st.dunk;
	if (!d || (d.grip <= 0 && !st.slam?.lip)) {
		return st.tap ? onBall(sk, st, body) : sk;
	}
	const at = toBody(st, d.rim);
	const ring = toBody(st, ringBy(d.rim.x));
	const hand = (arm: Limb, side: 1 | -1): Limb => {
		const { hangs, lip } = ironOf(st, side);
		if (hangs <= 0 && lip <= 0) {
			return arm;
		}
		const { wrist, way } = lipOf(
			ring,
			at,
			d.grip > 0 ? bothOn(st, side) : lipSide(st, side),
		);
		// (Hung on it with only some of his weight, his hand is on it all the
		// same.)
		const k =
			Math.max(smooth01(hangs / HUNG_ON), lip * lipAhead(arm.root, wrist)) *
			lipWithin(arm.root, wrist, body.upper + body.fore);
		const on = armOff(body, sk, wrist, -30, side);
		const tip = on.tip ?? on.end;
		const long = Math.hypot(
			tip.f - on.end.f,
			tip.s - on.end.s,
			tip.u - on.end.u,
		);
		return mixLimb(
			arm,
			{
				...on,
				tip: {
					f: on.end.f + way.f * long,
					s: on.end.s + way.s * long,
					u: on.end.u + way.u * long,
				},
			},
			k,
			side,
		);
	};
	return { ...sk, armR: hand(sk.armR, -1), armL: hand(sk.armL, 1) };
};
const HUNG_ON = 0.45;
// (How much a hand of his is on the iron: hanging on it, and through the slam.)
const ironOf = (
	st: PlayerState,
	side: 1 | -1,
): { hangs: number; lip: number } => {
	const his = side === (st.mirror ? 1 : -1);
	return {
		hangs: !st.dunk || (oneOnRim(st) && !his) ? 0 : st.dunk.grip,
		lip: his || gripOf(st.anim) === "two" ? (st.slam?.lip ?? 0) : 0,
	};
};
// (Where round the front of it: one hand alone in the middle of it, two of them
// each to its own side.)
const bothOn = (st: PlayerState, side: 1 | -1): 1 | 0 | -1 =>
	oneOnRim(st) ? 0 : side;
const lipSide = (st: PlayerState, side: 1 | -1): 1 | 0 | -1 =>
	gripOf(st.anim) === "two" ? side : 0;
// THROUGH THE SLAM. The game has the ball out of his hands as he starts it down;
// his hand goes down with it into the ring, and from there onto the front of the
// iron, before his arm comes down out of it (see ironHands.ts). For the picture:
// put on him once the ball is worked out (see momentOf in scene.ts).
export const slammed = (
	tl: CourtTimeline,
	t: number,
	st: PlayerState,
	drawn: Pt3,
	bodyFor: (pid: number) => Body,
): Pick<PlayerState, "slam" | "holding" | "grip" | "withBall"> | undefined => {
	if (!st.dunk) {
		return undefined;
	}
	let i = ballIndexAt(tl, t);
	for (let k = 0; k < 3 && i > 0; k++, i--) {
		const seg = tl.ball[i]!;
		if (seg.kind === "hold") {
			return undefined;
		}
		if (seg.kind !== "fly" || !("pid" in seg.from)) {
			continue;
		}
		const ms = t - seg.t0;
		// (Not one a man of theirs has a hand on.)
		if (
			seg.from.pid !== st.pid ||
			ms < 0 ||
			ms > SLAM_MS ||
			"pid" in seg.to ||
			tl.ball[i + 1]?.kind !== "path"
		) {
			return undefined;
		}
		const { ball, lip } = slamHand(ms, Math.min(SLAM_DOWN, seg.t1 - seg.t0));
		if (ball <= 0) {
			return { slam: { lip }, grip: undefined, withBall: undefined };
		}
		const at = t < seg.t1 ? drawn : ballOn(tl, i, seg.t1 - 0.01, bodyFor, 0);
		return {
			slam: {
				ball: { x: at.x, y: at.y, z: Math.max(RIM_Z, at.z) },
				lip,
			},
			withBall: undefined,
			...(ball >= 1 ? { holding: true, grip: undefined } : { grip: ball }),
		};
	}
	return undefined;
};
const SLAM_DOWN = 40;

// NOBODY'S ARM UP THROUGH THE RING (see ironHands.ts): his arms as they are, out
// of it - but for a hand going down into it with the ball.
const RING_NEAR = 4;
const clearOfRing = (sk: Skeleton, st: PlayerState): Skeleton => {
	const at = ringBy(st.x);
	if (
		(st.holding && !st.slam) ||
		st.grip !== undefined ||
		st.slam?.ball ||
		Math.abs(st.x - at.x) > RING_NEAR ||
		Math.abs(st.y - at.y) > RING_NEAR
	) {
		return sk;
	}
	const ring = toBody(st, at);
	// (But for one on the iron, over the front of it.)
	const clear = (arm: Limb, side: 1 | -1): Limb => {
		const { hangs, lip } = ironOf(st, side);
		return outOfRing(arm, ring, 1 - Math.max(smooth01(hangs / HUNG_ON), lip));
	};
	const armR = clear(sk.armR, -1);
	const armL = clear(sk.armL, 1);
	return armR === sk.armR && armL === sk.armL ? sk : { ...sk, armR, armL };
};

// A point on his body, in world feet.
// Where he stands, and the way he faces - any sport's man.
export type Placed = { x: number; y: number; z: number; yaw: number };
export const bodyPoint = (st: Placed, v: V3): Pt3 => {
	const c = Math.cos(st.yaw);
	const s = Math.sin(st.yaw);
	// Forward is (c, s); his left is (s, -c) - the floor's y runs toward the
	// camera, so turning left from the right rim is turning away from it.
	return {
		x: st.x + v.f * c + v.s * s,
		y: st.y + v.f * s - v.s * c,
		z: st.z + v.u,
	};
};

// A hand, in world feet, from his own skeleton - so the ball sits in the hands
// the renderer draws.
export const handWorld = (
	st0: PlayerState,
	body: Body,
	which: "near" | "far" | "both" = "both",
): Pt3 => {
	const st = withBody(st0, body);
	const sk = onRim(skeleton(body, poseOf(st)), st, body);
	if (
		(st.anim === "block" ||
			st.anim === "blockTwo" ||
			st.anim === "chaseDown" ||
			st.anim === "blockSwat") &&
		which === (st.mirror ? "far" : "near")
	) {
		return bodyPoint(st, blockContact(body, st.mirror ? sk.armL : sk.armR));
	}
	const r = sk.armR.end;
	const l = sk.armL.end;
	const h =
		which === "near"
			? r
			: which === "far"
				? l
				: { f: (r.f + l.f) / 2, s: (r.s + l.s) / 2, u: (r.u + l.u) / 2 };
	// The ball rests just in front of the hands, not inside them.
	return bodyPoint(st, { f: h.f + 0.28, s: h.s, u: h.u });
};

// The ball in his hands, held the way his move holds it.
export const heldBall = (st0: PlayerState, body: Body): Pt3 => {
	const st = withBody(st0, body);
	return bodyPoint(st, holdOf(st, body, poseOf(st)).ball);
};

export type BallState = {
	x: number;
	y: number;
	z: number;
	holder?: number;
	// How far it has turned (radians, positive rolling on the way it goes):
	// backspin off a shooter's fingers or a passer's, a roll along the floor.
	roll?: number;
	// The way it goes, turning so (radians across the floor, from toward the
	// right rim - which it is if not given).
	rollWay?: number;
	// The way its printed side faces across the floor, before any roll (a
	// yaw; see facesTo). For the picture only.
	face?: number;
	// Loose off the rim: how it has turned, spinning as it really does off
	// the iron, the glass and the floor (see spunBall) - in place of roll.
	turn?: Quat;
};

// Turns a second of backspin on a ball shot (as physics.ts has it get to the
// rim), and on one passed.
export const BACKSPIN = 3;
const PASS_SPIN = 2;

// A basketball is 9.4 inches across.
export const BALL_R = 0.39;
export { GRAVITY };

// The ball's hand-overs from one move to the next - a dribble picked up, a
// ball scooped off the floor - are eased from where the last move left it,
// as his hands close on it (see takenOver), so it never jumps: from no
// farther off than this (feet).
const HANDOVER_REACH = 6;
const BEFORE = 0.5;

// IN THE AIR, A BOUNCE IS NOBODY'S: let go, the ball goes to the floor and up
// off it to where his hand has it again on its own, straight over the floor
// (going on with him as fast as his hand had it, not bending with him as he
// turns or steps) and falling as anything falls. So each bounce's flight is
// worked out once - his hand as it lets it go, where it is down, his hand as
// it has it again - and is the same whenever it is looked at.
type Flight = {
	// When it is let go, on the floor, and in his hand again.
	t: readonly [off: number, floor: number, on: number];
	at: [off?: Pt3, floor?: Pt3, on?: Pt3];
};
const flightOn = (
	flight: Flight,
	t: number,
	where: (k: 0 | 1 | 2) => Pt3,
): Pt3 => {
	const k = t < flight.t[1] ? 0 : 1;
	const a = (flight.at[k] ??= where(k));
	const b = (flight.at[k + 1] ??= where((k + 1) as 1 | 2));
	const long = (flight.t[k + 1]! - flight.t[k]!) / 1000;
	const u = long > 0 ? clamp01((t - flight.t[k]!) / 1000 / long) : 1;
	return {
		x: a.x + (b.x - a.x) * u,
		y: a.y + (b.y - a.y) * u,
		z: heightInAir(a.z, b.z, long, u),
	};
};
// (The last few asked for, of each man's: this one, and the ones either side
// of it a picture looks at.)
const FLIGHTS_KEPT = 6;
const flights = new WeakMap<
	CourtTimeline,
	WeakMap<Body, Map<number, Flight>>
>();
const flightOf = (tl: CourtTimeline, body: Body, t: Flight["t"]): Flight => {
	let byBody = flights.get(tl);
	if (!byBody) {
		byBody = new WeakMap();
		flights.set(tl, byBody);
	}
	let kept = byBody.get(body);
	if (!kept) {
		kept = new Map();
		byBody.set(body, kept);
	}
	let f = kept.get(t[1]);
	if (f?.t[0] !== t[0] || f.t[2] !== t[2]) {
		f = { t, at: [] };
		keepIn(kept, t[1], f, FLIGHTS_KEPT);
	}
	return f;
};

// The ball out of a limb of his (from a to b, so thick), across the floor:
// its height as it was.
const outOfLimb = (
	p: Pt3,
	a: Pt3,
	b: Pt3,
	thick: number,
): { x: number; y: number } => {
	const { x, y } = p;
	const dx = b.x - a.x;
	const dy = b.y - a.y;
	const dz = b.z - a.z;
	const L2 = dx * dx + dy * dy + dz * dz;
	const u =
		L2 > 1e-9
			? Math.max(
					0,
					Math.min(
						1,
						((x - a.x) * dx + (y - a.y) * dy + (p.z - a.z) * dz) / L2,
					),
				)
			: 0;
	const cx = a.x + dx * u;
	const cy = a.y + dy * u;
	const cz = a.z + dz * u;
	const need = BALL_R + thick;
	const ox = x - cx;
	const oy = y - cy;
	const oz = p.z - cz;
	if (ox * ox + oy * oy + oz * oz >= need * need || oz * oz >= need * need) {
		return { x, y };
	}
	const across = Math.hypot(ox, oy);
	if (across < 1e-6) {
		return { x, y };
	}
	const want = Math.sqrt(need * need - oz * oz);
	return { x: cx + (ox / across) * want, y: cy + (oy / across) * want };
};

// His limbs a ball goes round (from, to, how thick): his legs, thigh and
// shin - and, for a loose ball, his body and his head. (His own dribble
// goes round his shorts too, not only his legs in them: up by his hip, out
// past his thigh, it went through the shorts' legs one frame in ten walking
// it up.)
const SHORTS = 1.55;
// (Each with how thick it is dressed, too: in his shorts and his shoes.)
const limbsOf = (st0: PlayerState, body: Body, whole: boolean) => {
	const st = withBody(st0, body);
	const sk = skeleton(body, poseOf(st));
	const out: [Pt3, Pt3, number, number][] = [];
	for (const leg of [sk.legR, sk.legL]) {
		const [hip, knee, ankle] = [leg.root, leg.mid, leg.end].map((v) =>
			bodyPoint(st, v),
		);
		out.push(
			[hip!, knee!, body.thighR * 0.9, body.thighR * SHORTS],
			[knee!, ankle!, body.calfR * 0.9, body.calfR * 0.9],
		);
	}
	if (whole) {
		const head = bodyPoint(st, sk.head);
		out.push(
			[
				bodyPoint(st, sk.pelvis),
				bodyPoint(st, sk.chest),
				body.depth * 0.45,
				body.depth * 0.45,
			],
			[head, head, body.headR * 0.85, body.headR * 0.85],
		);
	}
	return out;
};

// His own legs and shoes at t: from where to where each bone of them goes, and how
// thick (see limbsOf).
export const ownLegs = (
	tl: CourtTimeline,
	pid: number,
	t: number,
	body: Body,
): (readonly [a: Pt3, b: Pt3, thick: number])[] => {
	const st = withBody(evalPlayer(tl, pid, t), body);
	const { legR, legL } = skeleton(body, poseOf(st));
	return [legR, legL].flatMap(({ root, mid, end, tip }) => {
		const [hip, knee, ankle, toe] = [root, mid, end, tip ?? end].map((v) =>
			bodyPoint(st, v),
		) as [Pt3, Pt3, Pt3, Pt3];
		return [
			[hip, knee, body.thighR] as const,
			[knee, ankle, body.calfR] as const,
			[ankle, toe, OFF_SHOE - BALL_R] as const,
		];
	});
};

// WHICH WAY ROUND HIS LEGS THE BALL ON HIS DRIBBLE GOES. In the one hand it
// is that hand's side of him, out past his leg however he steps; taken
// across, in front of him or behind him. So a leg of his in its way puts it
// further out that way, never the other - and more the further into the leg
// it would be, and a little already as it comes at it from in front or
// behind, so it swings out round the leg and back in as either of them
// moves. (Put out whichever way was nearest, it went from the one side of
// his shin to the other in a frame as he stepped through where it was going
// down: a foot and more, the ball half way to the floor.)
// (How far out from the middle of a leg `need` thick with the ball beside
// it the ball has to be, `by` past it the other way across: round it, and
// off along a slope either side, ROUND_SLOPE.)
const ROUND_SLOPE = 1.5;
const ROUND_OFF = ROUND_SLOPE / sameHypot(1, ROUND_SLOPE);
const roundLimb = (need: number, by: number): number => {
	const x = Math.abs(by);
	const off = need * ROUND_OFF;
	return x <= off
		? Math.sqrt(need * need - x * x)
		: Math.sqrt(need * need - off * off) - ROUND_SLOPE * (x - off);
};
// (Only as far as the ball is beside it, not over the top of it: all of it
// from this share of its whole thickness.)
const ROUND_BESIDE = 0.6;
// (Twice over: put out of one leg, it is by another part of the other.)
const roundLegs = (
	p: Pt3,
	yaw: number,
	limbs: ReturnType<typeof limbsOf>,
	way: readonly [f: number, s: number],
): Pt3 => {
	const c = Math.cos(yaw);
	const n = Math.sin(yaw);
	// (His left is (sin, -cos) - see bodyPoint.)
	const wx = way[0] * c + way[1] * n;
	const wy = way[0] * n - way[1] * c;
	let { x, y } = p;
	for (let pass = 0; pass < 2; pass++) {
		for (const [a, b, , thick] of limbs) {
			const dx = b.x - a.x;
			const dy = b.y - a.y;
			const dz = b.z - a.z;
			const L2 = dx * dx + dy * dy + dz * dz;
			const u =
				L2 > 1e-9
					? clamp01(((x - a.x) * dx + (y - a.y) * dy + (p.z - a.z) * dz) / L2)
					: 0;
			const need = BALL_R + thick;
			const oz = p.z - a.z - dz * u;
			if (Math.abs(oz) >= need) {
				continue;
			}
			const ox = x - a.x - dx * u;
			const oy = y - a.y - dy * u;
			const beside = Math.sqrt(need * need - oz * oz);
			const short = roundLimb(beside, ox * -wy + oy * wx) - (ox * wx + oy * wy);
			if (short > 0) {
				const by = short * smooth01(beside / need / ROUND_BESIDE);
				x += wx * by;
				y += wy * by;
			}
		}
	}
	return { x, y, z: p.z };
};
// The ball on his dribble never goes through his own legs - between them,
// across in front of them, round behind them: out from his thigh or his
// shin, across the floor (its height as it was, so it still meets the
// floor and his hand) - round them `way` (his frame, how far forward and to
// his left), or, between them, out whichever way is nearest.
// (Between them, twice round: put out of one leg into the other, it is put
// out of that one again. Round his shorts as well - and then, if that put
// it into a leg, between his legs with no room for it, out of his legs
// themselves. `touching`, his legs themselves alone: up against his shorts.)
const offLegs = (
	p: Pt3,
	st0: PlayerState,
	body: Body,
	way?: readonly [f: number, s: number],
	touching = false,
): Pt3 => {
	const limbs = limbsOf(st0, body, false);
	if (way) {
		return roundLegs(p, st0.yaw, limbs, way);
	}
	let at = p;
	for (let pass = 0; pass < 3; pass++) {
		for (const [a, b, bare, dressed] of limbs) {
			const thick = pass < 2 && !touching ? dressed : bare;
			if (thick > 0) {
				at = { ...outOfLimb(at, a, b, thick), z: p.z };
			}
		}
	}
	return at;
};
// (Taken across, `ph` through a bounce that hits the floor `down` of the way
// through it: off to the side of the hand it leaves, round in front of him -
// or behind him, `turn` -1 - and to the side of the hand it goes to, as the
// ball does.)
const roundWay = (
	from: Hand,
	to: Hand,
	ph: number,
	down: number,
	turn = 1,
): readonly [f: number, s: number] => {
	if (from === to) {
		return [0, from === "L" ? 1 : -1];
	}
	const u = ph < down ? ph / down - 1 : (ph - down) / (1 - down);
	const side = u < 0 === (from === "L") ? 1 : -1;
	const a = (Math.PI / 2) * smooth01(Math.abs(u));
	return [turn * Math.cos(a), side * Math.sin(a)];
};
// (Between his legs: round the outside of the leg on that hand's side while
// it is in the hand, and through between them from there.)
const betweenLegs = (
	p: Pt3,
	st: PlayerState,
	body: Body,
	from: Hand,
	to: Hand,
	ph: number,
	down: number,
): Pt3 => {
	const u = ph < down ? 1 - ph / down : (ph - down) / (1 - down);
	const w = smooth01(2 * u - 1);
	const at = offLegs(p, st, body);
	if (w <= 0) {
		return at;
	}
	const hand = ph < down ? from : to;
	const by = offLegs(p, st, body, roundWay(hand, hand, ph, down));
	return {
		x: at.x + (by.x - at.x) * w,
		y: at.y + (by.y - at.y) * w,
		z: p.z,
	};
};

const offHisLegs = (
	p: Pt3,
	st: PlayerState,
	body: Body,
	from: Hand,
	to: Hand,
	ph: number,
	down: number,
	move?: DribbleMove,
): Pt3 =>
	move === "legs"
		? betweenLegs(p, st, body, from, to, ph, down)
		: offLegs(
				p,
				st,
				body,
				roundWay(from, to, ph, down, move === "back" ? -1 : 1),
			);

// HE PUTS IT DOWN CLEAR OF HIS FEET. Where a bounce hits the floor, off his
// shoes as they are then, heel to toe: round them the way it goes round his
// legs. (Not off them all the way down as it comes: he aims it there.)
// (How far across the floor the ball is off the middle of a shoe on it,
// beside it - half as wide as the shoe is, up against the round of the ball
// - and how far his heel is behind his ankle, of the length of his foot.)
const OFF_SHOE = 0.52;
const HEEL_BACK = 0.35;
const offFeet = (
	p: Pt3,
	st: PlayerState,
	body: Body,
	way?: readonly [f: number, s: number],
): Pt3 => {
	const sk = skeleton(body, poseOf(st));
	const shoes: ReturnType<typeof limbsOf> = [];
	for (const { end, tip } of [sk.legR, sk.legL]) {
		const toe = tip ?? end;
		// (Up off the floor, over the ball: not in its way.)
		if (Math.min(end.u - body.ankleH, toe.u) + st.z > 2 * BALL_R) {
			continue;
		}
		const at = (k: number) => ({
			...bodyPoint(st, {
				f: end.f + (toe.f - end.f) * k,
				s: end.s + (toe.s - end.s) * k,
				u: 0,
			}),
			z: p.z,
		});
		const thick = OFF_SHOE - BALL_R;
		shoes.push([at(-HEEL_BACK), at(1), thick, thick]);
	}
	if (way) {
		return roundLegs(p, st.yaw, shoes, way);
	}
	let at = p;
	for (let pass = 0; pass < 2; pass++) {
		for (const [a, b, thick] of shoes) {
			at = { ...outOfLimb(at, a, b, thick), z: p.z };
		}
	}
	return at;
};

// The men on the floor at t within `reach` of p, across it - by where they
// stand, before any of them is worked out (see playerAt: not into the
// moments kept for the picture, which the frame's own men are in).
const menNear = (
	tl: CourtTimeline,
	t: number,
	p: { x: number; y: number },
	reach: number,
): Track[] => {
	const out: Track[] = [];
	for (const tr of tl.tracks.values()) {
		const si = lastFirst(tr.shown, t);
		if (si < 0 || !tr.shown[si]![1]) {
			continue;
		}
		const at = spotAt(tr, t, false);
		if (Math.hypot(at.x - p.x, at.y - p.y) <= reach) {
			out.push(tr);
		}
	}
	return out;
};

// (Told a man, and when, before he is worked out then.)
type LooksAt = (tl: CourtTimeline, pid: number, t: number) => void;
// Whoever is there for the ball to come off at t: a hand of his, his head, his
// body or a leg within `reach` of p. (`looks`: told each man before he is worked out -
// see ballTrue.ts asksFor.)
export const someoneAt = (
	tl: CourtTimeline,
	t: number,
	p: Pt3,
	reach: number,
	bodyFor: (pid: number) => Body,
	looks?: LooksAt,
): boolean =>
	menNear(tl, t, p, 4).some((tr) => {
		looks?.(tl, tr.pid, t);
		const body = bodyFor(tr.pid);
		const st = playerAt(tl, tr.pid, t);
		const me = withBody(st, body);
		const sk = skeleton(body, poseOf(me));
		return (
			[sk.armR, sk.armL].some((arm) => {
				const h = bodyPoint(me, arm.tip ?? arm.end);
				return Math.hypot(h.x - p.x, h.y - p.y, h.z - p.z) < reach;
			}) ||
			limbsOf(st, body, true).some(([a, b, r]) => {
				const x = outOfLimb(p, a, b, r + reach - 2 * BALL_R);
				return x.x !== p.x || x.y !== p.y;
			})
		);
	});

// How far a ball at p has to go, across the floor, to be out of whoever it is in at t:
// his body, his head, his legs. (None: in nobody - `but`, whose hands it is in, or
// comes from or goes to, not looked at.)
export const outOfMen = (
	tl: CourtTimeline,
	t: number,
	p: Pt3,
	but: (pid: number) => boolean,
	bodyFor: (pid: number) => Body,
	looks?: LooksAt,
): Pt | undefined => {
	let at: Pt3 = p;
	for (const tr of menNear(tl, t, p, IN_HIM)) {
		if (but(tr.pid)) {
			continue;
		}
		looks?.(tl, tr.pid, t);
		for (const [a, b, thick] of limbsOf(
			playerAt(tl, tr.pid, t),
			bodyFor(tr.pid),
			true,
		)) {
			at = { ...outOfLimb(at, a, b, thick), z: p.z };
		}
	}
	return at === p || (at.x === p.x && at.y === p.y)
		? undefined
		: { x: at.x - p.x, y: at.y - p.y };
};
const IN_HIM = 2.6;

// A LOOSE BALL GOES ROUND A MAN, NOT THROUGH HIM. Off the rim, bouncing
// or rolling along the floor, a leg, a body or a head that comes through
// where it is knocks it aside across the floor, and it goes on from there -
// eased back onto its own way as hands take it, or it goes off a man again
// (see knockAt). Not off the man about to take it up, coming to it; not on
// its way out of bounds (it went out off whoever the call says), nor in the
// net (that is the rim's), nor lying there; and only so far. Worked out a step at a time from its start, as
// far as it has been asked for (a few steps a frame, as it plays), and
// kept.
const KNOCK_STEP = 20;
// How near a man has to be to be looked at, and how long its knocks are
// worked out for - after that, as they were.
const KNOCK_NEAR = 3.5;
const KNOCK_MOST = 8000;
const KNOCK_EASE = 300;
const KNOCK_NET = 8.3;
const KNOCK_FAR = 1.5;
const KNOCK_TAKER = 600;
const LOOSE: ReadonlySet<BallSeg["kind"]> = new Set(["path", "bounce", "rest"]);
type Knocks = {
	dx: number[];
	dy: number[];
	n: number;
	end: number;
	// Who takes it up (and when), and whether it goes out of bounds.
	taker?: number;
	taken: number;
	out: boolean;
};
const knocksMemo = new WeakMap<CourtTimeline, Map<BallSeg, Knocks>>();
const knocksTo = (
	tl: CourtTimeline,
	i: number,
	upTo: number,
	bodyFor: (pid: number) => Body,
	looks?: LooksAt,
): Knocks => {
	const seg = tl.ball[i]!;
	let memo = knocksMemo.get(tl);
	if (!memo) {
		memo = new Map();
		knocksMemo.set(tl, memo);
	}
	let k = memo.get(seg);
	if (!k) {
		const end =
			tl.ball[i + 1]?.t0 ?? ("t1" in seg ? seg.t1 : seg.t0 + KNOCK_MOST);
		let j = i + 1;
		while (j < tl.ball.length && LOOSE.has(tl.ball[j]!.kind)) {
			j++;
		}
		const up = tl.ball[j];
		const taken = up?.t0 ?? Infinity;
		const out = tl.fx.find(
			(f) =>
				f.kind === "whistle" &&
				f.call === "out" &&
				f.t >= seg.t0 &&
				f.t <= Math.min(taken, seg.t0 + KNOCK_MOST),
		);
		k = {
			dx: [],
			dy: [],
			n: Math.max(
				1,
				Math.ceil(Math.min(end - seg.t0, KNOCK_MOST) / KNOCK_STEP) + 1,
			),
			end,
			taker:
				up?.kind === "hold"
					? up.pid
					: up?.kind === "fly" && "pid" in up.from
						? up.from.pid
						: undefined,
			taken,
			out: out !== undefined,
		};
		memo.set(seg, k);
	}
	const last = Math.min(k.n - 1, upTo);
	if (k.dx.length > last) {
		return k;
	}
	// Knocked aside already, it goes on from there.
	let ox = k.dx.at(-1);
	let oy = k.dy.at(-1);
	if (ox === undefined || oy === undefined) {
		ox = 0;
		oy = 0;
		const prev = tl.ball[i - 1];
		if (i > 0 && prev && LOOSE.has(prev.kind)) {
			const p = knocksTo(tl, i - 1, Infinity, bodyFor, looks);
			ox = p.dx.at(-1)!;
			oy = p.dy.at(-1)!;
		}
	}
	for (let j = k.dx.length; j <= last; j++) {
		const t = seg.t0 + j * KNOCK_STEP;
		const raw = ballOn(tl, i, t, bodyFor, 0);
		let q: Pt3 = { x: raw.x + ox, y: raw.y + oy, z: raw.z };
		if (seg.kind !== "rest" && !k.out && q.z < KNOCK_NET) {
			for (const tr of menNear(tl, t, q, KNOCK_NEAR)) {
				if (tr.pid === k.taker && t > k.taken - KNOCK_TAKER) {
					continue;
				}
				looks?.(tl, tr.pid, t);
				for (const [a, b, thick] of limbsOf(
					playerAt(tl, tr.pid, t),
					bodyFor(tr.pid),
					true,
				)) {
					q = { ...outOfLimb(q, a, b, thick), z: q.z };
				}
			}
		}
		ox = q.x - raw.x;
		oy = q.y - raw.y;
		const far = Math.hypot(ox, oy);
		if (far > KNOCK_FAR) {
			ox *= KNOCK_FAR / far;
			oy *= KNOCK_FAR / far;
		}
		k.dx.push(ox);
		k.dy.push(oy);
	}
	return k;
};
// (As far as t, `looks` told each man before he is worked out: left off at any of
// them, it goes on from there. See ballTrue.ts asksFor.)
export const knocksLooked = (
	tl: CourtTimeline,
	t: number,
	bodyFor: (pid: number) => Body,
	looks: LooksAt,
): void => {
	const i = ballIndexAt(tl, t);
	const seg = tl.ball[i];
	if (seg && LOOSE.has(seg.kind)) {
		const at = Math.max(0, (t - seg.t0) / KNOCK_STEP);
		knocksTo(tl, i, Math.floor(at) + 1, bodyFor, looks);
	}
};
// Where the knocks have it (see knocksTo), from where its own way has it.
const knockAt = (
	tl: CourtTimeline,
	i: number,
	t: number,
	bodyFor: (pid: number) => Body,
	ball: BallState,
): BallState => {
	const seg = tl.ball[i]!;
	const at = Math.max(0, (t - seg.t0) / KNOCK_STEP);
	const k = knocksTo(tl, i, Math.floor(at) + 1, bodyFor);
	const f = Math.min(k.n - 1, at);
	const j = Math.floor(f);
	const w = f - j;
	const j1 = Math.min(k.dx.length - 1, j + 1);
	let x = k.dx[j]! + (k.dx[j1]! - k.dx[j]!) * w;
	let y = k.dy[j]! + (k.dy[j1]! - k.dy[j]!) * w;
	const next = tl.ball[i + 1];
	if (!next || !LOOSE.has(next.kind)) {
		const ease = Math.max(0, Math.min(1, (k.end - t) / KNOCK_EASE));
		x *= ease;
		y *= ease;
	}
	return x === 0 && y === 0 ? ball : { ...ball, x: ball.x + x, y: ball.y + y };
};

// As he is, his hand at the top of its bounce - whatever he is easing out
// of with it, too (a blend carries the bounce as it was in that move:
// left as it is, his hand in it is wherever it had pushed to, and the top
// of the bounce drops by that much the frame he changes).
// A crossover has two different tops. On the way up, preserve the
// receiving hand in every outgoing pose instead of rewinding to the starting hand.
const atTop = <T extends { dribble?: number; from?: Blend }>(x: T): T => ({
	...x,
	...(x.dribble === undefined ? {} : { dribble: x.dribble >= DOWN ? 1 : 0 }),
	...(x.from ? { from: atTop(x.from) } : {}),
});
// WHERE HIS BOUNCE HITS THE FLOOR (his own frame, the ball's middle): beside
// him, out past the foot on that side - out ahead of him on the move - or,
// changing hands (`across`), between his feet.
const bounceFloor = (st: PlayerState, hand: Hand, across: boolean): V3 => {
	// (Easing from one dribble into another - setting off from where he
	// stood, say - the spot goes out ahead of him as his hand does, not a
	// foot on in a frame.)
	// (Back through each move he is easing out of: two changes in a frame
	// or two - off a drive into a backpedal, then stood - and it is still out
	// where the drive had it, coming in.)
	const blended = (
		of: (anim: AnimName) => number,
		anim: AnimName,
		f?: Blend,
		depth = 0,
	): number => {
		const a = of(anim);
		return f && f.w > 0 && depth < 3
			? a + (blended(of, f.anim, f.from, depth + 1) - a) * f.w
			: a;
	};
	const ahead = blended(dribbleAhead, st.anim, st.from) * (1 - (st.tight ?? 0));
	// (Worked in toward the middle of him on an in-and-out.)
	const inward = dribbleIn(st.anim, st.phase, hand);
	// (Where it goes down as his hand has it - see bounceSpot - and, easing
	// out of a move, where that move had it.)
	const spotOf = (x: {
		anim: AnimName;
		bounceTo?: BounceSpot;
		tight?: number;
	}): BounceSpot =>
		x.bounceTo ?? spotByMove(dribbleAhead(x.anim) * (1 - (x.tight ?? 0)));
	const spotIn = (x: PlayerState | Blend, depth = 0): BounceSpot => {
		const a = spotOf(x);
		const f = x.from;
		if (!f || f.w <= 0 || depth >= 3) {
			return a;
		}
		const b = spotIn(f, depth + 1);
		return [a[0] + (b[0] - a[0]) * f.w, a[1] + (b[1] - a[1]) * f.w];
	};
	const spot = spotIn(st);
	const out = spot[1] * (1 - IN_BY * inward);
	return {
		f: across
			? CROSS_AT + CROSS_AHEAD * ahead
			: spot[0] + inAhead(spot[0], inward),
		s: across ? 0 : hand === "L" ? out : -out,
		u: BALL_R,
	};
};
// (Where the ball is kept off the men on him, so is the floor under it -
// see keepBall.ts: across the floor only.)
const keptFloor = (p: V3, st: PlayerState): V3 =>
	st.keep
		? {
				f: p.f + st.keep[0] * KEEP_STEP,
				s: p.s + st.keep[1] * KEEP_STEP,
				u: p.u,
			}
		: p;
// The ball under a dribbling hand: just below the middle of his palm.
const underHand = (st0: PlayerState, body: Body, hand: Hand): Pt3 => {
	const st = withBody(st0, body);
	const sk = skeleton(body, poseOf(st));
	return bodyPoint(
		st,
		underPalm(
			keptHand(hand === "R" ? sk.armR : sk.armL, st, hand),
			st.round?.[hand === "R" ? 0 : 1],
		),
	);
};

export const ballSpotAt = (
	tl: CourtTimeline,
	t: number,
	bodyFor: (pid: number) => Body,
): Pt3 =>
	tl.ball.length === 0
		? { x: 47, y: 25, z: 0 }
		: ballOn(tl, ballIndexAt(tl, t), t, bodyFor, 0);
// (`turning`: only whose it is and how it is turned - on its own, where it goes is
// ballTrue.ts's, and nobody asks here whom it goes by.)
export const evalBall = (
	tl: CourtTimeline,
	t: number,
	bodyFor: (pid: number) => Body,
	turning = false,
): BallState => {
	if (tl.ball.length === 0) {
		return { x: 47, y: 25, z: 0 };
	}
	const i = ballIndexAt(tl, t);
	const ball = ballOn(tl, i, t, bodyFor, 0, turning);
	return spunBall(
		tl,
		i,
		t,
		bodyFor,
		LOOSE.has(tl.ball[i]!.kind) && !turning
			? knockAt(tl, i, t, bodyFor, ball)
			: ball,
	);
};

// Where the ball is as a man lets it go at t - only that: the very spot
// evalBall has it then, but not the man it is going to worked out, and all
// round him, for a flight it has not started on.
export const ballLetGoAt = (
	tl: CourtTimeline,
	t: number,
	bodyFor: (pid: number) => Body,
): Pt3 => {
	const i = ballIndexAt(tl, t);
	const seg = tl.ball[i];
	return seg?.kind === "fly" && "pid" in seg.from && seg.t0 === t && seg.t1 > t
		? thrownFrom(tl, i, seg, bodyFor, 0)
		: evalBall(tl, t, bodyFor);
};

// SPUN OFF THE RIM. Played at the rim (see physics.ts), the ball turns as
// it really spins - its backspin traded at the iron and the glass for a
// roll, a kick, a dead stop - and it goes on spinning so, off the rim
// through the air, and as the floor takes it: never a fresh backspin from
// nowhere as it leaves the iron. Into a man's hands, it is turned the last
// little way round to how he holds it. For the picture only.
type Spun = { q: Quat; w: Pt3 };
const spunMemo = new WeakMap<BallSeg, Spun | null>();
// (Into his hands over the last this long, ms.)
const SPUN_INTO_HANDS = 300;
const NO_SPIN: Pt3 = { x: 0, y: 0, z: 0 };
const isLooseAfter = (seg: BallSeg): boolean =>
	(seg.kind === "fly" && !("pid" in seg.from)) ||
	seg.kind === "bounce" ||
	seg.kind === "rest";
// How it has turned as piece i begins, and how it spins through it - if it
// came off a play at the rim.
const spunFrom = (
	tl: CourtTimeline,
	i: number,
	bodyFor: (pid: number) => Body,
	depth = 0,
): Spun | null => {
	const seg = tl.ball[i];
	if (!seg) {
		return null;
	}
	const had = spunMemo.get(seg);
	if (had !== undefined) {
		return had;
	}
	let out: Spun | null = null;
	if (seg.kind === "path") {
		out = seg.turns
			? { q: qRolled(seg.roll0, seg.way ?? 0), w: seg.w1 ?? NO_SPIN }
			: null;
	} else if (isLooseAfter(seg) && i > 0 && depth < 8) {
		const prev = tl.ball[i - 1]!;
		const was =
			prev.kind === "rest" ||
			(prev.kind !== "hold" && Math.abs(prev.t1 - seg.t0) < 1)
				? spunFrom(tl, i - 1, bodyFor, depth + 1)
				: null;
		if (was) {
			const q = spunTurn(tl, i - 1, seg.t0, bodyFor, was);
			let w = NO_SPIN;
			if (prev.kind === "bounce") {
				w = rolledOn(tl, i - 1, bodyFor, was).w1;
			} else if (prev.kind === "path") {
				w = prev.w1 ?? NO_SPIN;
			} else if (
				prev.kind === "fly" &&
				!("pid" in prev.from) &&
				!("pid" in prev.to)
			) {
				// Off the floor - its grip turning the spin - or off a man's
				// fingertips, spinning on as it was.
				const a = prev.from;
				const b = prev.to;
				const T = Math.max(1e-3, (prev.t1 - prev.t0) / 1000);
				w =
					b.z < 1.2
						? spinOffFloor(
								{
									x: (b.x - a.x) / T,
									y: (b.y - a.y) / T,
									z: (b.z - a.z) / T - 0.5 * GRAVITY * T,
								},
								was.w,
							)
						: was.w;
			}
			out = { q, w };
		}
	}
	spunMemo.set(seg, out);
	return out;
};
// How it has turned at t, in piece i (begun as `from` has it).
const spunTurn = (
	tl: CourtTimeline,
	i: number,
	t: number,
	bodyFor: (pid: number) => Body,
	from: Spun,
): Quat => {
	const seg = tl.ball[i]!;
	if (seg.kind === "path") {
		return seg.turns
			? qMul(
					turnAt(seg.turns, Math.min(t, seg.t1) - seg.t0, seg.impactTurns),
					from.q,
				)
			: from.q;
	}
	if (seg.kind === "fly") {
		const s = (Math.min(t, seg.t1) - seg.t0) / 1000;
		return qMul(qSpun(from.w, s), from.q);
	}
	if (seg.kind === "bounce") {
		const r = rolledOn(tl, i, bodyFor, from);
		return qMul(turnAt(r.turns, Math.min(t, seg.t1) - seg.t0), from.q);
	}
	return from.q;
};
// Bouncing and rolling on the floor (piece i, begun as `from` has it): how
// it turns as it goes, and how it spins at the end (see spinAlong).
const rolledMemo = new WeakMap<BallSeg, { turns: number[]; w1: Pt3 }>();
const rolledOn = (
	tl: CourtTimeline,
	i: number,
	bodyFor: (pid: number) => Body,
	from: Spun,
): { turns: number[]; w1: Pt3 } => {
	const seg = tl.ball[i]!;
	const had = rolledMemo.get(seg);
	if (had) {
		return had;
	}
	const t1 = "t1" in seg ? seg.t1 : seg.t0;
	const pts: number[] = [];
	for (let t = seg.t0; ; t += SAMPLE_MS) {
		const b = ballOn(tl, i, Math.min(t, t1), bodyFor, 2);
		pts.push(b.x, b.y, b.z);
		if (t >= t1) {
			break;
		}
	}
	const ws = spinAlong(pts, from.w);
	const out = {
		turns: turnsOf(ws),
		w1: { x: ws.at(-3)!, y: ws.at(-2)!, z: ws.at(-1)! },
	};
	rolledMemo.set(seg, out);
	return out;
};
const spunBall = (
	tl: CourtTimeline,
	i: number,
	t: number,
	bodyFor: (pid: number) => Body,
	ball: BallState,
): BallState => {
	const seg = tl.ball[i]!;
	if (
		ball.holder !== undefined ||
		!(seg.kind === "path" || isLooseAfter(seg))
	) {
		return ball;
	}
	const from = spunFrom(tl, i, bodyFor);
	if (!from) {
		return ball;
	}
	let turn = spunTurn(tl, i, t, bodyFor, from);
	// (Into his hands soon - off the rim, or the floor, or a man's
	// fingertips: turned on round to how he holds it as it gets there.)
	for (let j = i; j < Math.min(tl.ball.length, i + 3); j++) {
		const s = tl.ball[j]!;
		if (j > i && !isLooseAfter(s)) {
			break;
		}
		if (s.kind === "fly" && "pid" in s.to) {
			const tb = s.t1 - SPUN_INTO_HANDS;
			if (t > tb) {
				// Spinning on as it would till his hands are on it, and turned
				// besides, at a steady swell and ease, by the least turn that
				// has it as he holds it then.
				const fromJ = j === i ? from : spunFrom(tl, j, bodyFor);
				if (fromJ) {
					const back = qBack(spunTurn(tl, j, s.t1, bodyFor, fromJ));
					turn = qMul(qPart(back, smooth01((t - tb) / SPUN_INTO_HANDS)), turn);
				}
			}
			break;
		}
	}
	return { ...ball, roll: 0, turn };
};

// The way the ball faces (see facesTo), for the picture.
export const ballFaceAt = (tl: CourtTimeline, t: number): number => {
	if (tl.ball.length === 0) {
		return FIRST_FACE;
	}
	const i = ballIndexAt(tl, t);
	const seg = tl.ball[i]!;
	const f = facesTo(tl, i);
	return seg.kind === "hold"
		? f.off[i]! + evalPlayer(tl, seg.pid, t).yaw
		: f.inn[i]!;
};

// WHICH WAY IT FACES. Its printed side, across the floor: as it came to him
// - out of the last man's hands, through the air, off the floor - and on
// round with him as he turns with it in his hands; let go, as it left them.
// So it goes from hand to hand as it went, never all at once some new way
// round. For each piece of its timeline, the way it faces as the piece
// takes it, and - in a man's hands - how far round from the way he faces
// it is; worked out as far as asked, and kept as long as the pieces stand.
// (`warm`: as far as warmFaces has looked. `sure`, `in`: its pieces are the
// timeline's as far as this one, seen in this frame - see inOneFrame.)
type Faces = {
	segs: BallSeg[];
	inn: number[];
	off: number[];
	warm: number;
	sure: number;
	in: number;
};
const facesMemo = new WeakMap<CourtTimeline, Faces>();
// Before anybody has had it.
const FIRST_FACE = 0.6;
// (Just cut to: begun this many pieces back - see fromCut.)
const FACES_BACK = 4;
// The way he faces then, as playerAt has it - only that, not the rest of
// him (his arms drawn in off the men near him, his legs, where he looks):
// worked out for each time the ball changes hands since the opening tip.
// (And as he throws it or takes it, still coming round: neither the way he
// faced nor yet the way he means to - see passHands.ts.)
export const facingAt = (tl: CourtTimeline, pid: number, t: number): number => {
	const tr = tl.tracks.get(pid);
	return tr ? (spinYawAt(tl, tr, t) ?? yawAt(tl, tr, t)) : 0;
};
const facesOf = (tl: CourtTimeline): Faces => {
	let f = facesMemo.get(tl);
	if (!f) {
		f = { segs: [], inn: [], off: [], warm: 0, sure: -1, in: -1 };
		facesMemo.set(tl, f);
	}
	return f;
};
const facesTo = (tl: CourtTimeline, i: number): Faces => {
	const f = facesOf(tl);
	if (frameFrom >= 0 && !staging) {
		if (f.in === frameNo && i <= f.sure && f.segs[i] !== undefined) {
			return f;
		}
		f.sure = f.in === frameNo ? Math.max(f.sure, i) : i;
		f.in = frameNo;
	}
	// (Pieces changed since - the game staged further on: worked out again
	// from the first of them.)
	let had = f.segs.length;
	for (let j = 0; j < Math.min(had, i + 1); j++) {
		const seg = f.segs[j];
		if (seg !== undefined && seg !== tl.ball[j]) {
			had = j;
			break;
		}
	}
	f.segs.length = f.inn.length = f.off.length = had;
	if (f.segs[i] !== undefined) {
		return f;
	}
	// On from the last piece worked out before it - or, just cut to far on
	// from that, from a few pieces back, as if it had just been tipped (see
	// fromCut).
	// (Or kept with the piece as the part of the game it is in was staged:
	// from that alone - see stageStarts - or on from the last one that is.)
	const keptAt = (j: number) => (staging ? undefined : tl.ball[j]!.faces);
	let from = i;
	while (
		keptAt(from) === undefined &&
		from > 0 &&
		f.segs[from - 1] === undefined
	) {
		from--;
	}
	const fresh = cutTo && i - from > FACES_BACK ? i - FACES_BACK : -1;
	if (fresh >= 0) {
		from = fresh;
	}
	for (let j = from; j <= i; j++) {
		const seg = tl.ball[j]!;
		const prev = j === fresh ? undefined : tl.ball[j - 1];
		const inn =
			keptAt(j) ??
			(!prev
				? FIRST_FACE
				: prev.kind === "hold"
					? f.off[j - 1]! + facingAt(tl, prev.pid, seg.t0)
					: f.inn[j - 1]!);
		f.segs[j] = seg;
		f.inn[j] = inn;
		f.off[j] =
			seg.kind === "hold" ? wrapAngle(inn - facingAt(tl, seg.pid, seg.t0)) : 0;
	}
	return f;
};

// A LITTLE MORE OF IT EACH FRAME: on through the pieces after those worked
// out, for about `ms` - so a jump far on (onto the next of the key plays)
// finds them worked out already, not all of them since the last in one
// frame.
// (None of a game whose builder works them out - see stageStarts: found as
// they are asked for, from themselves alone. Nor those of a part of it whose
// own are still on their way: soon there, and till then every one of them
// goes by which way the man with the ball faces, all through the part.)
const WARM_FACES = 4;
export const warmFaces = (tl: CourtTimeline, ms: number): void => {
	if (tl.keptSteps) {
		return;
	}
	const until = performance.now() + ms;
	const n = tl.ball.length;
	const f = facesOf(tl);
	while (f.warm < n && performance.now() < until) {
		f.warm = Math.min(n, f.warm + WARM_FACES);
		facesTo(tl, f.warm - 1);
	}
};

// WORKED OUT ONCE, A PART STAGED (see starts.ts): how each man's strides
// are as each of his runs begins, which way the ball's print faces as each
// piece of it begins - straight through from the part's start, and kept
// with them - and a possession-sim man's every step. Every device then shows the same legs and the same ball from
// them, played straight through or cut to, in a clip or the whole game (see
// steppingOf, facesTo).
export const stageStarts = <T extends CourtTimeline>(tl: T): T => {
	stageStartsBy(tl)(() => true);
	return tl;
};
// (Or a little at a time - the page's own, beside its picture: see
// starts.ts's startsBy. Said back: that much more of it worked out, for as
// long as `goOn` says to - and whether that is all of it.)
export const stageStartsBy = (
	tl: CourtTimeline,
): ((goOn: () => boolean) => boolean) => {
	const more = startsIn(tl);
	return (goOn) =>
		whileStill(() => {
			staging = true;
			try {
				do {
					if (more.next().done) {
						return true;
					}
				} while (goOn());
				return false;
			} finally {
				staging = false;
			}
		});
};
// (A stretch of a man's steps planned this much of it (ms) at a time.)
const PLAN_ON = 1000;
// (A man's strides through each run of his - not one on film all through.)
function* stridesIn(tl: CourtTimeline, tr: Track): Generator<undefined, void> {
	for (let k = 0; k < runCount(tr); k++) {
		inOneFrame(() => {
			const run = runOf(tr, k);
			if (!filmedThrough(tl, tr, run)) {
				steppingOf(tl, tr, k, run);
			}
		});
		yield;
	}
}
function* startsIn(tl: CourtTimeline): Generator<undefined, void> {
	const film = filmFor(tl) !== undefined;
	const steps: KeptSteps = new Map();
	stepsReady.delete(tl);
	// (Each after whoever he finds room beside: see legsBeside.)
	const men = [...tl.tracks.values()].sort((a, b) => a.pid - b.pid);
	for (const tr of men) {
		steppings.delete(tr);
		// (Where every man is, kept the while: nobody's runs change as
		// these are worked out - see inOneFrame.)
		if (!film) {
			yield* stridesIn(tl, tr);
		}
		// (And a possession-sim man's steps, each stretch of them planned
		// through to its end - see stepsIn.)
		footPlans.delete(tr);
		const plan = footPlanOf(tl, tr);
		if (plan) {
			for (let k = 0; k < plan.spans.length; k++) {
				const span = plan.spans[k]!;
				if (film) {
					const more = filmedIn(tl, tr, plan, k);
					while (!inOneFrame(() => whileMaking(() => more.next().done))) {
						yield;
					}
					yield;
					continue;
				}
				for (let t = span.t0 + PLAN_ON; t < span.t1; t += PLAN_ON) {
					inOneFrame(() => stepsIn(tl, tr, plan, k, t));
					yield;
				}
				inOneFrame(() => stepsIn(tl, tr, plan, k, span.t1));
				yield;
			}
		}
		// (Going by film, his strides after them: by the way he faces, known now.)
		if (film) {
			yield* stridesIn(tl, tr);
		}
		// (Done with him: kept till every man was, they were half of what a
		// builder's heap grew by here - at the top of what it holds.)
		// (But for his steps: the others find room beside them.)
		forgetSteps(tr);
		if (plan) {
			plan.plans = plan.plans.map((p) => p && leanOf(p.feet));
			footPlans.set(tr, plan);
		}
		stagingBeat();
	}
	// (All of them planned: none of them on another's foot - see stepsApart.ts.)
	yield* stepsApart(
		men.flatMap((tr) => {
			const plan = footPlans.get(tr);
			return plan
				? plan.spans.map(({ t1 }, k) => ({
						who: tr.pid,
						his: {
							height: stepInchesOf(tl.gaits!.get(tr.pid)!.inches) / 12,
							steps: plan.plans[k]!.feet.flat(),
							till: t1,
						},
					}))
				: [];
		}),
	);
	for (const tr of men) {
		const plan = footPlans.get(tr);
		if (plan) {
			const a: number[] = [];
			for (const [k, span] of plan.spans.entries()) {
				const [R, L] = plan.plans[k]!.feet;
				a.push(span.t0, span.t1, R.length, L.length, 0, 0);
				const rounds = a.length - 2;
				const both = [...R, ...L];
				for (const x of both) {
					a.push(x.t0, x.t1, x.x, x.y, x.yaw);
				}
				both.forEach((x, i) => {
					if (x.round !== undefined) {
						a.push(i, x.round);
						a[rounds]! += 1;
					}
					if (x.up !== undefined) {
						a.push(KEPT_UP + i, x.up);
						a[rounds]! += 1;
					}
				});
				const films = a.length;
				for (const c of plan.films?.[k]?.chains ?? []) {
					a.push(c.from, c.to, c.t0, c.n, c.at.length);
					c.at.forEach((at, q) => {
						a.push(at * FILM_FRAMES + c.film[q]!);
					});
					a.push(...givesPacked(c), ...turnsPacked(c));
				}
				a[rounds + 1] = a.length - films;
			}
			steps.set(tr.pid, keptStepsOf(new Float64Array(a)));
			footPlans.delete(tr);
		}
		yield;
	}
	tl.keptSteps = [steps];
	stepsReady.add(tl);
	facesMemo.delete(tl);
	if (tl.ball.length > 0) {
		for (let j = 0; j < tl.ball.length; j += WARM_FACES) {
			facesTo(tl, j);
			yield;
		}
		const f = facesTo(tl, tl.ball.length - 1);
		tl.ball.forEach((seg, j) => {
			seg.faces = f.inn[j]!;
		});
	}
}

// THE SAME GAME, FURTHER ON (see parts.ts): the way the ball faced through
// all the two have alike - up to `until` - kept for the new picture of it,
// not worked out all over again from the opening tip, in one frame.
export const carryFaces = (
	from: CourtTimeline,
	to: CourtTimeline,
	until: number,
): void => {
	const f = facesMemo.get(from);
	if (!f || facesMemo.has(to)) {
		return;
	}
	let n = 0;
	while (
		n < f.segs.length &&
		f.segs[n] === to.ball[n] &&
		f.segs[n]!.t0 < until
	) {
		n++;
	}
	facesMemo.set(to, {
		segs: f.segs.slice(0, n),
		inn: f.inn.slice(0, n),
		off: f.off.slice(0, n),
		warm: n,
		sure: -1,
		in: -1,
	});
};

// A PASS GOES BY A MAN IN THE WAY, NOT THROUGH HIM. Thrown past a man
// between the passer and his man - or out of bounds past one, or dropping
// out of the net past a man under it - it bows out to the side round his
// head, his body, a hand he has out or a leg, just enough to miss him: past his ear, past his
// shoulder - most at the middle of its flight, and not at all leaving the
// passer's hands or getting to the other man's. (Not a shot, on its way
// into a play at the rim.) Worked out once a pass, as it was thrown (feet,
// the most it bows out; nothing, for a ball nobody is in the way of - or so
// far in the way it would have to swing round him).
const PASS_MARGIN = 0.12;
const TORSO_R = 0.55;
const BOW_MOST = 2.2;
const passedBys = new WeakMap<object, Pt3 | null>();
type FlySeg = Extract<CourtTimeline["ball"][number], { kind: "fly" }>;
// Each man near it, each moment of its flight: where it is then, how far
// out it bows there (for a bow of 1), and the parts of him it goes by (from,
// to, how thick): his head, the line up his body, his hands and his legs.
// (Near enough that a bow out his way could bring it to him.)
type Near = { k: number; p: Pt3; parts: [Pt3, Pt3, number][] };
// That worked out a moment at a time: the ends of its
// flight, the men at them, the men near it so far, and the next moment.
type PassWork = {
	a: Pt3;
	b: Pt3;
	ends: Set<number>;
	near: Near[];
	u: number;
};
const passWorks = new WeakMap<object, PassWork>();
const passWorkOf = (
	tl: CourtTimeline,
	seg: FlySeg,
	a: Pt3,
	b: Pt3,
	bodyFor: (pid: number) => Body,
	offRim: boolean,
): PassWork => {
	const had = passWorks.get(seg);
	if (
		had &&
		had.a.x === a.x &&
		had.a.y === a.y &&
		had.a.z === a.z &&
		had.b.x === b.x &&
		had.b.y === b.y &&
		had.b.z === b.z
	) {
		return had;
	}
	// (Not round the men throwing it and catching it - nor one whose hands
	// or head meet it at either end: a steal, a tip, a ball off him.)
	const ends = new Set<number>();
	for (const [e, at] of [
		[seg.from, seg.t0],
		[seg.to, seg.t1],
	] as const) {
		if ("pid" in e) {
			ends.add(e.pid);
			continue;
		}
		if (offRim && at === seg.t0) {
			continue;
		}
		for (const tr of menNear(tl, at, e, 4)) {
			const st = playerAt(tl, tr.pid, at);
			const body = bodyFor(tr.pid);
			const me = withBody(st, body);
			const sk = skeleton(body, poseOf(me));
			if (
				[sk.head, sk.armR.end, sk.armL.end].some((v) => {
					const w = bodyPoint(me, v);
					return Math.hypot(w.x - e.x, w.y - e.y, w.z - e.z) < 2;
				})
			) {
				ends.add(tr.pid);
			}
		}
	}
	const w: PassWork = { a, b, ends, near: [], u: 0.1 };
	passWorks.set(seg, w);
	return w;
};
// Up to `n` more moments of its flight.
const passSteps = (
	tl: CourtTimeline,
	seg: FlySeg,
	w: PassWork,
	bodyFor: (pid: number) => Body,
	n: number,
) => {
	const { a, b } = w;
	const T = Math.max(0, seg.t1 - seg.t0) / 1000;
	const vz = T > 0 ? (b.z - a.z) / T + 0.5 * GRAVITY * T : 0;
	for (; n > 0 && w.u < 0.95; n--, w.u += 0.05) {
		const u = w.u;
		const t = seg.t0 + (seg.t1 - seg.t0) * u;
		const tau = u * T;
		const p = {
			x: a.x + (b.x - a.x) * u,
			y: a.y + (b.y - a.y) * u,
			z: a.z + vz * tau - 0.5 * GRAVITY * tau * tau,
		};
		for (const tr of menNear(tl, t, p, 3 + BOW_MOST)) {
			if (w.ends.has(tr.pid)) {
				continue;
			}
			const st = playerAt(tl, tr.pid, t);
			const body = bodyFor(tr.pid);
			const me = withBody(st, body);
			const sk = skeleton(body, poseOf(me));
			const hand = (arm: Limb): [Pt3, Pt3, number] => {
				const tip = arm.tip ?? arm.end;
				const h = bodyPoint(me, {
					f: (arm.end.f + tip.f) / 2,
					s: (arm.end.s + tip.s) / 2,
					u: (arm.end.u + tip.u) / 2,
				});
				return [h, h, body.handR];
			};
			const head = bodyPoint(me, sk.head);
			const parts: [Pt3, Pt3, number][] = [
				[head, head, body.headR],
				[bodyPoint(me, sk.pelvis), bodyPoint(me, sk.chest), TORSO_R],
				hand(sk.armR),
				hand(sk.armL),
			];
			for (const leg of [sk.legR, sk.legL]) {
				const [hip, knee, ankle] = [leg.root, leg.mid, leg.end].map((v) =>
					bodyPoint(me, v),
				);
				parts.push(
					[hip!, knee!, body.thighR * 0.9],
					[knee!, ankle!, body.calfR * 0.9],
				);
			}
			w.near.push({ k: 4 * u * (1 - u), p, parts });
		}
	}
};
const passedBy = (
	tl: CourtTimeline,
	seg: FlySeg,
	a: Pt3,
	b: Pt3,
	bodyFor: (pid: number) => Body,
	// Coming off the rim: nobody's hand is on it as it starts, whoever's
	// is still up there.
	offRim = false,
): Pt3 | undefined => {
	const had = passedBys.get(seg);
	if (had !== undefined) {
		return had ?? undefined;
	}
	const work = passWorkOf(tl, seg, a, b, bodyFor, offRim);
	passSteps(tl, seg, work, bodyFor, Infinity);
	const near = work.near;
	const along = Math.hypot(b.x - a.x, b.y - a.y);
	// (Out to his side, across the way it goes.)
	const side =
		along > 1e-6
			? { x: -(b.y - a.y) / along, y: (b.x - a.x) / along }
			: { x: 0, y: 1 };
	// Where it is at one of those moments, bowed out `off` (feet): the
	// nearest of him to it - his head, or the line up his body - how far
	// it is, and how far it needs to be.
	const gaps = (n: Near, off: Pt3) => {
		const q = {
			x: n.p.x + off.x * n.k,
			y: n.p.y + off.y * n.k,
			z: n.p.z + off.z * n.k,
		};
		return n.parts
			.map(([a, b, r]) => {
				const k = clamp01(
					((q.x - a.x) * (b.x - a.x) +
						(q.y - a.y) * (b.y - a.y) +
						(q.z - a.z) * (b.z - a.z)) /
						Math.max(
							1e-6,
							(b.x - a.x) ** 2 + (b.y - a.y) ** 2 + (b.z - a.z) ** 2,
						),
				);
				return {
					c: {
						x: a.x + (b.x - a.x) * k,
						y: a.y + (b.y - a.y) * k,
						z: a.z + (b.z - a.z) * k,
					},
					r,
				};
			})
			.map(({ c, r }) => ({
				r: { x: q.x - c.x, y: q.y - c.y, z: q.z - c.z },
				d: Math.hypot(q.x - c.x, q.y - c.y, q.z - c.z),
				need: r + BALL_R + PASS_MARGIN,
			}));
	};
	// How far into anybody it goes, bowed out `off`.
	const into = (off: Pt3) =>
		Math.max(0, ...near.flatMap((n) => gaps(n, off).map((g) => g.need - g.d)));
	// Each moment it would touch him straight.
	const none = { x: 0, y: 0, z: 0 };
	const close = near.flatMap((n) =>
		gaps(n, none)
			.filter((g) => g.d < g.need)
			.map((g) => ({ ...g, k: n.k })),
	);
	// Out to the side it already is of him where it comes closest, across
	// its flight - never up or down: in the air it falls as it would - as far
	// out that way as takes it clear of him every moment it would touch him.
	// (Or, that bringing it into another man, the other way.)
	const worst = close.reduce<(typeof close)[number] | undefined>(
		(w, c) => (!w || c.need - c.d > w.need - w.d ? c : w),
		undefined,
	);
	let out: Pt3 | undefined;
	if (worst) {
		const first = worst.r.x * side.x + worst.r.y * side.y < 0 ? -1 : 1;
		let best = into(none);
		for (const way of [first, -first]) {
			const dir = { x: side.x * way, y: side.y * way, z: 0 };
			const len = Math.max(
				...close.map((c) => {
					const rd = c.r.x * dir.x + c.r.y * dir.y + c.r.z * dir.z;
					return (
						(Math.sqrt(Math.max(0, rd * rd - c.d * c.d + c.need * c.need)) -
							rd) /
						c.k
					);
				}),
			);
			if (len > BOW_MOST) {
				continue;
			}
			const off = { x: dir.x * len, y: dir.y * len, z: 0 };
			const left = into(off);
			if (left < best - 1e-6) {
				best = left;
				out = off;
			}
			if (left <= 1e-6) {
				break;
			}
		}
	}
	passedBys.set(seg, out ?? null);
	passWorks.delete(seg);
	return out;
};

// Where the ball is at t, by the i-th piece of its path.
// Where a ball he had at `then` is now, held still in his hands: along with
// him as he goes, and round with him as he turns.
export const carriedRound = (
	was: Pt,
	then: { x: number; y: number; yaw: number },
	now: { x: number; y: number; yaw: number },
): Pt => {
	const d = now.yaw - then.yaw;
	const c = Math.cos(d);
	const s = Math.sin(d);
	const rx = was.x - then.x;
	const ry = was.y - then.y;
	return { x: now.x + rx * c - ry * s, y: now.y + rx * s + ry * c };
};

// Where one end of a flight is at a moment: the ball in his hands (or the one
// hand of his it is in), or a spot of its own.
const inHands = (
	tl: CourtTimeline,
	p: FlySeg["from"] | FlySeg["to"],
	at: number,
	bodyFor: (pid: number) => Body,
): Pt3 => {
	if (!("pid" in p)) {
		return p;
	}
	const st = evalPlayer(tl, p.pid, at);
	const which = p.hand ?? "both";
	return which === "both"
		? heldBall(st, bodyFor(p.pid))
		: handWorld(st, bodyFor(p.pid), which);
};
// Where the i'th piece of its timeline, a flight, sets off from: where his
// hold on it left it, the moment before this one took over.
const thrownFrom = (
	tl: CourtTimeline,
	i: number,
	seg: FlySeg,
	bodyFor: (pid: number) => Body,
	depth: number,
): Pt3 => {
	const prev = i > 0 && depth < 2 ? tl.ball[i - 1] : undefined;
	return prev?.kind === "hold" && "pid" in seg.from && prev.pid === seg.from.pid
		? ballOn(tl, i - 1, seg.t0 - BEFORE, bodyFor, depth + 1)
		: inHands(tl, seg.from, seg.t0, bodyFor);
};
// The last moment of the dribble the piece at `i` is in.
const dribbleOverAt = (tl: CourtTimeline, i: number): number => {
	const seg = tl.ball[i]!;
	let k = i + 1;
	for (; k < tl.ball.length; k++) {
		const s = tl.ball[k]!;
		if (
			s.kind !== "hold" ||
			seg.kind !== "hold" ||
			s.pid !== seg.pid ||
			s.style === "hold"
		) {
			break;
		}
	}
	return (tl.ball[k]?.t0 ?? tl.end) - BEFORE;
};

// WHEN IT IS ON ITS OWN, of the bounce he is in at t (the i'th piece of the
// ball's timeline, a dribble or a move of his): when his hand lets it go, when
// it is on the floor, and when he has it again - or takes it up, his dribble
// over before that. And the bounce itself: from its top to the next.
export type BounceTimes = {
	pid: number;
	off: number;
	floor: number;
	on: number;
	top: number;
	next: number;
	// (His dribble's last moment: he takes it up before he has it again, maybe.)
	over: number;
	move?: DribbleMove;
	across: boolean;
};
export const bounceTimes = (
	tl: CourtTimeline,
	i: number,
	t: number,
): BounceTimes | undefined => {
	const seg = tl.ball[i];
	if (seg?.kind !== "hold" || seg.style === "hold") {
		return undefined;
	}
	const cross = seg.style === "cross" ? crossNow(tl, i, seg, t) : undefined;
	const bounce = cross ? undefined : bounceNow(tl, i, t);
	const { inHand, top, next, from, to } = cross ?? bounce!;
	const move = cross?.move;
	const own = move ? MOVE_BALL[move].down : DOWN;
	const floor = cross ? cross.impact : bounce!.floor;
	const over = dribbleOverAt(tl, i);
	return {
		pid: seg.pid,
		off: top + (inHand[0] / own) * (floor - top),
		floor,
		on: floor + ((inHand[1] - own) / (1 - own)) * (next - floor),
		top,
		next,
		over,
		move,
		across: from !== to,
	};
};

// THE BALL ON HIS DRIBBLE: under the hand that has it while it does, on its
// own between (see bounce.ts) - straight up and down beside him, or taken
// across to his other hand in front of him, between his legs, behind his
// back.
const onDribble = (
	tl: CourtTimeline,
	i: number,
	seg: Extract<BallSeg, { kind: "hold" }>,
	t: number,
	st: PlayerState,
	bodyFor: (pid: number) => Body,
	depth: number,
): BallState => {
	const body = bodyFor(seg.pid);
	const cross = seg.style === "cross" ? crossNow(tl, i, seg, t) : undefined;
	const bounce = cross ? undefined : bounceNow(tl, i, t);
	const { ph, from, to, inHand, top, next } = cross ?? bounce!;
	const move = cross?.move;
	const own = move ? MOVE_BALL[move].down : DOWN;
	const floor = cross ? cross.impact : bounce!.floor;
	// (Straight out of both hands: held till his hand has pushed it down.)
	const prev = i > 0 && depth < 2 ? tl.ball[i - 1] : undefined;
	const first = cross
		? prev?.kind === "hold" &&
			prev.pid === seg.pid &&
			prev.style === "hold" &&
			t - seg.t0 < crossMs(seg)
		: bounce!.first;
	const origin = cross ? seg.t0 : bounce!.origin;
	// (Still where he held it, so much of it, `x` through the bounce.)
	const heldBy = (x: number): number => {
		return first && x < own ? 1 - smooth01(x / inHand[0]) : 0;
	};
	// Under his hand, `x` through the bounce.
	const under = (at: PlayerState, hand: Hand, x: number): Pt3 => {
		const p = underHand(at, body, hand);
		// (His hand on it as his arms come down off holding it: pushed down
		// out of where he had it, not let drop away from under his hands.)
		const w = heldBy(x);
		if (w <= 0) {
			return p;
		}
		const start = cross ? i : bounce!.start;
		const was =
			start > 0 && depth < 2
				? ballOn(tl, start - 1, origin - BEFORE, bodyFor, depth + 1)
				: heldBall(
						{
							...at,
							anim: "hold",
							phase: 0,
							dribble: undefined,
							dribbleHand: undefined,
						},
						body,
					);
		const then = evalPlayer(tl, seg.pid, origin - BEFORE);
		const held = carriedRound(was, then, at);
		return {
			x: p.x + (held.x - p.x) * w,
			y: p.y + (held.y - p.y) * w,
			z: p.z + (was.z - p.z) * w,
		};
	};
	let p: Pt3;
	if (ph <= inHand[0]) {
		p = under(st, from, ph);
	} else if (ph >= inHand[1]) {
		p = under(st, to, ph);
	} else {
		const off = top + (inHand[0] / own) * (floor - top);
		// (His dribble over before his hand has it: to where that is as he
		// takes it up.)
		const over = dribbleOverAt(tl, i);
		const back = ((inHand[1] - own) / (1 - own)) * (next - floor);
		const on =
			over > floor + back * 0.6 ? Math.min(floor + back, over) : floor + back;
		p = flightOn(flightOf(tl, body, [off, floor, on]), t, (k) => {
			if (k === 0) {
				return under(evalPlayer(tl, seg.pid, off), from, inHand[0]);
			}
			const at = evalPlayer(tl, seg.pid, k === 1 ? floor : Math.min(on, over));
			if (k === 2) {
				return under(at, to, inHand[1]);
			}
			// It hits the floor beside him (see bounceFloor) - where the ball
			// is kept off the men on him, as his hand is (see keepBall.ts) -
			// or where the move puts it.
			return offFeet(
				bodyPoint(
					{ ...at, z: 0 },
					keptFloor(
						move
							? {
									...moveFloor(
										body,
										move,
										to,
										cross!.still,
										cross!.gap &&
											offHeld(tl, seg.pid, floor, at.yaw, cross!.gap),
									),
									u: BALL_R,
								}
							: bounceFloor(at, from, from !== to),
						at,
					),
				),
				withBody(at, body),
				body,
				move === "legs"
					? undefined
					: roundWay(from, to, own, own, move === "back" ? -1 : 1),
			);
		});
	}
	const off = offHisLegs(p, st, body, from, to, ph, own, move);
	// (Not round his legs all at once, where he held it by them or between
	// them: out of the leg itself, the nearest way, and over round it as his
	// hand pushes it down.)
	const w = heldBy(ph);
	const at =
		w > 0
			? offLegs(
					{
						x: off.x + (p.x - off.x) * w,
						y: off.y + (p.y - off.y) * w,
						z: p.z,
					},
					st,
					body,
					undefined,
					true,
				)
			: off;
	if (cross) {
		return at;
	}
	// On the move up or down the floor it turns over once a bounce, pushed
	// on ahead from its top - and so comes back up to his hand the way it
	// left it; standing, it barely turns at all.
	// Fix the axis for this bounce, including drives across the lane.
	// A full turn brings the seams back to the palm on either hand.
	const led = evalPlayer(tl, seg.pid, top);
	return dribbleAhead(led.anim) === 1
		? { ...at, roll: Math.PI * 2 * ph, rollWay: led.yaw }
		: at;
};

const ballOn = (
	tl: CourtTimeline,
	i: number,
	t: number,
	bodyFor: (pid: number) => Body,
	depth: number,
	turning = false,
): BallState => {
	const seg = tl.ball[i]!;
	const prev = i > 0 && depth < 2 ? tl.ball[i - 1] : undefined;
	// Where the piece before left it, the moment before this one took over.
	const left = () => ballOn(tl, i - 1, seg.t0 - BEFORE, bodyFor, depth + 1);
	const resolve = (p: FlySeg["from"] | FlySeg["to"], at: number): Pt3 =>
		inHands(tl, p, at, bodyFor);

	if (seg.kind === "hold") {
		const st = evalPlayer(tl, seg.pid, t);
		const body = bodyFor(seg.pid);
		if (seg.style !== "hold") {
			return {
				...onDribble(tl, i, seg, t, st, bodyFor, depth),
				holder: seg.pid,
			};
		}
		const held: BallState = { ...heldBall(st, body), holder: seg.pid };
		// Taken into both hands - up off his dribble, off the floor, out of
		// another move - it comes from where it was, as his hands close on it
		// (see takenOver): from the first of his holds straight on. (Not when
		// the picture cut to him with it: that is no hand-over.)
		const over = depth < 2 ? takenOver(tl, i) : undefined;
		if (over && t < over.until) {
			const first = tl.ball[over.k]!;
			const before = tl.ball[over.k - 1]!;
			const was = ballOn(tl, over.k - 1, first.t0 - BEFORE, bodyFor, depth + 1);
			const then = evalPlayer(tl, seg.pid, first.t0 - BEFORE);
			const at = heldBall(then, body);
			if (dist2(was, at) + (was.z - at.z) ** 2 < HANDOVER_REACH ** 2) {
				// Keep a pickup on the same side of his body through a turn.
				// A loose ball stays in world space until he gathers it.
				const start =
					before.kind === "hold" ? carriedRound(was, then, st) : was;
				const e = smooth01((t - first.t0) / (over.until - first.t0));
				// Up off his dribble, it comes in WITH HIS HANDS: on the hand
				// that had it at first, both by the time they have it - where
				// they are as they are drawn closing on it (see gripped), not
				// along a line of its own while his arms swing round to it, out
				// of both hands on the way.
				const hand = before.kind === "hold" ? then.dribbleHand : undefined;
				if (hand) {
					const on = (x: PlayerState, sk: Skeleton, w: number): Pt3 => {
						const b = withBody(x, body);
						const r = bodyPoint(b, sk.armR.end);
						const l = bodyPoint(b, sk.armL.end);
						const h = hand === "R" ? r : l;
						return {
							x: h.x + ((r.x + l.x) / 2 - h.x) * w,
							y: h.y + ((r.y + l.y) / 2 - h.y) * w,
							z: h.z + ((r.z + l.z) / 2 - h.z) * w,
						};
					};
					// (From where that hand is as he takes it up: whatever of
					// how he had it goes with his dribble, his hand is as far
					// off it, not the ball thrown over to his hand.)
					const up = evalPlayer(tl, seg.pid, first.t0);
					const a0 = on(up, armsDrawn(withBody(up, body), body), 0);
					const a0c = carriedRound(a0, up, st);
					const sw = withBody(st, body);
					const a1 = on(st, holdOf(sw, body, poseOf(sw)).sk, 1);
					const now = on(st, armsDrawn(sw, body), e);
					return {
						x: now.x + (start.x - a0c.x) * (1 - e) + (held.x - a1.x) * e,
						y: now.y + (start.y - a0c.y) * (1 - e) + (held.y - a1.y) * e,
						z: now.z + (was.z - a0.z) * (1 - e) + (held.z - a1.z) * e,
						holder: seg.pid,
					};
				}
				return {
					x: start.x + (held.x - start.x) * e,
					y: start.y + (held.y - start.y) * e,
					z: was.z + (held.z - was.z) * e,
					holder: seg.pid,
				};
			}
		}
		return held;
	}
	if (seg.kind === "fly") {
		// In flight it is a thrown ball: steady across the floor, and up and
		// down under gravity - so a three climbs to fifteen feet in the second
		// it takes, a chest pass barely rises, and a lob hangs for the dunker.
		// Out of a man's hands, it goes from wherever his last move had it.
		// Caught, it stays in his hands until the ball's next move.
		if (t >= seg.t1 && "pid" in seg.to) {
			return { ...resolve(seg.to, t), holder: seg.to.pid };
		}
		const a = thrownFrom(tl, i, seg, bodyFor, depth);
		const b = resolve(seg.to, seg.t1);
		const u = clamp01((t - seg.t0) / (seg.t1 - seg.t0));
		// (By a man in the way, not through him - see passedBy.)
		// (At either end of it, by nobody: not worked out there at all - the
		// wide berth only bows it between.)
		const by =
			turning || tl.ball[i + 1]?.kind === "path" || u <= 0 || u >= 1
				? undefined
				: passedBy(tl, seg, a, b, bodyFor, tl.ball[i - 1]?.kind === "path");
		const bow = by ? 4 * u * (1 - u) : 0;
		const T = Math.max(0, seg.t1 - seg.t0) / 1000;
		const tau = u * T;
		const vz = T > 0 ? (b.z - a.z) / T + 0.5 * GRAVITY * T : 0;
		// Into a play at the rim (see physics.ts), it comes in going just as
		// the play has it, however high his hands let it go from: bent by
		// as much as that takes - and not at all at either end.
		const next = tl.ball[i + 1];
		const bend =
			next?.kind === "path" && next.t0 === seg.t1 && T > 0
				? (u * u * u - u * u) * T
				: 0;
		const w = bend === 0 || next?.kind !== "path" ? undefined : next.v0;
		return {
			x:
				a.x +
				(b.x - a.x) * u +
				(w ? (w.x - (b.x - a.x) / T) * bend : 0) +
				(by ? by.x * bow : 0),
			y:
				a.y +
				(b.y - a.y) * u +
				(w ? (w.y - (b.y - a.y) / T) * bend : 0) +
				(by ? by.y * bow : 0),
			z:
				a.z +
				vz * tau -
				0.5 * GRAVITY * tau * tau +
				(w ? (w.z - (vz - GRAVITY * T)) * bend : 0) +
				(by ? by.z * bow : 0),
			// Spinning back the way it goes. (Caught, it has turned whole
			// times over, so it comes into his hands as it left the passer's;
			// into a play at the rim, as the play takes it on.)
			roll:
				-Math.PI *
				2 *
				("pid" in seg.to && T > 0
					? (Math.max(1, Math.round(PASS_SPIN * T)) * tau) / T
					: BACKSPIN * tau),
			rollWay:
				next?.kind === "path" && next.t0 === seg.t1 && next.way !== undefined
					? next.way
					: Math.abs(b.x - a.x) + Math.abs(b.y - a.y) > 1e-3
						? Math.atan2(b.y - a.y, b.x - a.x)
						: 0,
		};
	}
	if (seg.kind === "bounce" && seg.free) {
		// Nobody after it: on the way it came down, bouncing lower and lower,
		// then rolling to a stop (see floorRoll).
		const f = seg.free;
		const { along, z } = floorRollAt(f, (Math.min(t, seg.t1) - seg.t0) / 1000);
		return {
			x: seg.from.x + f.ux * along,
			y: seg.from.y + f.uy * along,
			z,
			roll: along / BALL_R,
			rollWay: Math.atan2(f.uy, f.ux),
		};
	}
	if (seg.kind === "bounce") {
		// A drop from where it was, then shrinking hops, then a roll. Heights
		// are of the ball's middle, which sits a radius off the floor. Lost
		// out of a man's hands, it drops from where he had it.
		// A deflected pass ends at the animated hand. Resolve it with the
		// same body and contact time as the flight, even after player edits.
		const from =
			prev?.kind === "hold"
				? left()
				: prev?.kind === "fly" && prev.t1 === seg.t0 && "pid" in prev.to
					? resolve(prev.to, prev.t1)
					: seg.from;
		const u = clamp01((t - seg.t0) / (seg.t1 - seg.t0));
		const drop = Math.max(0, from.z - BALL_R);
		// Each fall and hop takes the time gravity gives it - squeezed only
		// if the bounce has less (then it rolls the rest of the way).
		// (Off the floor already, it goes straight up into its first hop.)
		const fall = (h: number) => Math.sqrt((2 * Math.max(0.01, h)) / GRAVITY);
		const span = Math.max(0.001, ((seg.t1 - seg.t0) / 1000) * 0.85);
		// With less time than its hops take, it hops lower - it never falls
		// faster than it would (only, with no time for even the drop, is the
		// whole of it hurried).
		const dropT = drop > 0.005 ? fall(drop) : 0;
		let hopsT = 0;
		for (let i = 0; i < seg.hops; i++) {
			hopsT += 2 * fall(seg.h0 * pow(0.42, i));
		}
		const room = span - dropT;
		const low =
			dropT + hopsT <= span || hopsT <= 0
				? 1
				: room > 0.05
					? (room / hopsT) ** 2
					: 1;
		const h0 = seg.h0 * low;
		const hops = drop > 0.005 ? [dropT] : [];
		const first = hops.length;
		for (let i = 0; i < seg.hops; i++) {
			hops.push(2 * fall(h0 * pow(0.42, i)));
		}
		const real = hops.reduce((s, h) => s + h, 0);
		let w = (u * (seg.t1 - seg.t0) * Math.max(1, real / span)) / 1000;
		let z = 0;
		for (let i = 0; i < hops.length; i++) {
			if (w <= hops[i]!) {
				const v = w / hops[i]!;
				z =
					i < first
						? drop * (1 - v * v)
						: 4 * h0 * pow(0.42, i - first) * v * (1 - v);
				break;
			}
			w -= hops[i]!;
		}
		const roll = 1 - pow(1 - Math.min(1, u / 0.85), 1.5);
		const along = Math.hypot(seg.to.x - from.x, seg.to.y - from.y) * roll;
		return {
			x: from.x + (seg.to.x - from.x) * roll,
			y: from.y + (seg.to.y - from.y) * roll,
			z: BALL_R + z,
			roll: (along / BALL_R) * (Math.sign(seg.to.x - from.x) || 1),
		};
	}
	if (seg.kind === "path") {
		// Off the iron and the glass and down through the net, the way it
		// was worked out (see physics.ts), turning the way it left his
		// fingers till the iron or the glass grips it and turns it over.
		const ms = Math.min(t, seg.t1) - seg.t0;
		return {
			...playAt(seg.pts, ms, seg.impacts),
			roll: seg.roll0 + (seg.turns ? 0 : (seg.spin * ms) / 1000),
			...(seg.way !== undefined ? { rollWay: seg.way } : {}),
		};
	}
	return { ...seg.at };
};

// The most recent effect of a kind (optionally on one rim) within `windowMs` -
// in a reel of highlights, none of the clip before: another play altogether,
// its crowd long sat down again.
export const recentFx = (
	tl: CourtTimeline,
	t: number,
	kinds: FxKind[],
	windowMs: number,
	rim?: Side,
): Fx | undefined => {
	const i = lastIndex(tl.fx, t, (f) => f.t);
	const from = clipFrom(tl.clips, t);
	for (let k = i; k >= 0; k--) {
		const f = tl.fx[k]!;
		if (t - f.t > windowMs || f.t < from) {
			break;
		}
		if (kinds.includes(f.kind) && (rim === undefined || f.rim === rim)) {
			return f;
		}
	}
	return undefined;
};

// Through a fast stretch the picture runs this many times over - its speed
// never changing quicker than the eye follows: by at most QUICKEN (the rate
// its log changes, a ms of the time the viewer sees), the same few percent
// quicker or slower every moment, never a lurch.
export const FAST = 18;
// Up to speed, it gets going at that rate straight from real speed, so it
// never lurches away from what just happened: in step with the timeline a
// steady climb, up to speed this long (ms) in - about half a second of the
// viewer's time.
const FAST_IN = 2800;
const QUICKEN = (FAST - 1) / FAST_IN;
// Back down into what comes next, it is braked over the viewer's time, eased
// on and eased off (smoothstep in the log of its speed) - no quicker at its
// most than it got up to speed: about 0.7 s of the viewer's time, so the
// play it slows into comes up out of the blur and is at real speed a beat
// before it starts (Alex's pick, 2026-12-08: it was 0.18 s, the picture
// jolting from 18x to 1x). Worked out in the viewer's time once (see
// BRAKE), the speed then read by how far a moment is from the end.
const BRAKE_MS = (1.5 * sameLog(FAST)) / QUICKEN;
// The brake, laid out: the picture's speed every BRAKE_STEP ms of the
// timeline back from the end of a fast stretch, out to where it is up at
// full speed - each of BRAKE_BITS steps of the viewer's time covering as
// much of the timeline as the picture runs through in it. (Worked out with
// nothing but adding, multiplying and sameMath's sums, the same to the bit
// on every device: staging reads it too - see Director.flashes.)
const BRAKE_STEP = 5;
const BRAKE_BITS = 2000;
const BRAKE: Float64Array = (() => {
	const lnFast = sameLog(FAST);
	const dv = BRAKE_MS / BRAKE_BITS;
	const far = new Float64Array(BRAKE_BITS + 1);
	const speed = new Float64Array(BRAKE_BITS + 1);
	speed[0] = 1;
	for (let j = 1; j <= BRAKE_BITS; j++) {
		const u = j / BRAKE_BITS;
		speed[j] = sameExp(lnFast * u * u * (3 - 2 * u));
		far[j] = far[j - 1]! + ((speed[j - 1]! + speed[j]!) / 2) * dv;
	}
	const out = new Float64Array(Math.ceil(far[BRAKE_BITS]! / BRAKE_STEP) + 1);
	let j = 0;
	for (let k = 0; k < out.length; k++) {
		const d = k * BRAKE_STEP;
		while (j < BRAKE_BITS && far[j + 1]! < d) {
			j++;
		}
		out[k] =
			j < BRAKE_BITS
				? speed[j]! +
					((speed[j + 1]! - speed[j]!) * (d - far[j]!)) /
						(far[j + 1]! - far[j]!)
				: FAST;
	}
	return out;
})();
// The picture's speed this long (ms of the timeline) before the end of a
// fast stretch, braking into it.
const brakeAt = (d: number): number => {
	const x = d / BRAKE_STEP;
	const k = Math.floor(x);
	if (k >= BRAKE.length - 1) {
		return FAST;
	}
	return BRAKE[k]! + (BRAKE[k + 1]! - BRAKE[k]!) * (x - k);
};
// How fast the picture is going this long (ms of the timeline) into a fast
// stretch, getting up to speed - and how long before the end of one it is
// back down under `speed`, braking.
export const speedInto = (ms: number): number =>
	Math.min(FAST, 1 + QUICKEN * ms);
export const brakeFrom = (speed: number): number => {
	let k = 0;
	while (k < BRAKE.length - 1 && BRAKE[k + 1]! < speed) {
		k++;
	}
	if (k >= BRAKE.length - 1) {
		return k * BRAKE_STEP;
	}
	return (k + (speed - BRAKE[k]!) / (BRAKE[k + 1]! - BRAKE[k]!)) * BRAKE_STEP;
};
// Whether this device watches whole possessions (see pacing.ts): only the
// dead ball run through fast, the ball brought up and the set got going
// played at real speed. Set by the page; never where a game is staged, so
// every device stages the same game.
let whole = false;
export const showWhole = (on: boolean) => {
	whole = on;
};
// The stretches the picture runs through fast, as this device shows them.
export const shownFast = (tl: CourtTimeline): [number, number][] =>
	whole && tl.calm ? tl.calm : tl.fast;
export const fastAt = (tl: CourtTimeline, t: number): number =>
	fastAtIn(shownFast(tl), t);
// The same, in a list of stretches of its own (where a game is staged: the
// picture as it is shown by default). A stretch too short to get all the
// way up to speed and down again is run through as fast as it can be, the
// way up and the way down the same as ever: never got up or down any
// quicker for it.
export const fastAtIn = (list: [number, number][], t: number): number => {
	const i = lastFirst(list, t);
	const f = i >= 0 ? list[i] : undefined;
	if (!f || t >= f[1]) {
		return 1;
	}
	return Math.min(speedInto(t - f[0]), brakeAt(f[1] - t));
};

// The look round the building (see ArenaShot) showing at t, if any.
export const arenaShotAt = (
	tl: CourtTimeline,
	t: number,
): ArenaShot | undefined => {
	const i = lastT0(tl.shots, t);
	const s = i >= 0 ? tl.shots[i] : undefined;
	return s && t < s.t1 ? s : undefined;
};

// Every moment the picture cuts: the director's cuts, and into and out of
// each look round the building - but not out of the opening tip's: play is
// on by then, and goes on through it, the picture cut straight to the
// game's own camera (see courtFrames.ts).
const camCuts = new WeakMap<CourtTimeline, number[]>();
export const cameraCuts = (tl: CourtTimeline): number[] => {
	let out = camCuts.get(tl);
	if (!out) {
		out = [
			...new Set([
				...tl.cuts,
				...tl.shots.flatMap((s) => (s.kind === "tip" ? [s.t0] : [s.t0, s.t1])),
			]),
		].sort((a, b) => a - b);
		camCuts.set(tl, out);
	}
	return out;
};

// The last moment the picture cut, at or before t.
export const lastCut = (tl: CourtTimeline, t: number): number => {
	const cuts = cameraCuts(tl);
	const i = lastIndex(cuts, t, (c) => c);
	return i >= 0 ? cuts[i]! : -Infinity;
};
