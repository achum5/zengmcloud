// THE LEARNED POSSESSION ENGINE (see README.md): a half-court possession
// played from where the ten are to the sim's result, every man moved by the
// mover a few tenths of a second at a time, the ball by the planner a catch
// at a time, the rest of the offense laid at each catch by the formation.
// Nothing is scripted: each pick is drawn from what real NBA men did in the
// same spot. The sim's word is kept as a constraint, not a rule - moves that
// would leave the shooter unable to make his spot (or a catcher his catch)
// in time at a real top pace are dropped, and so are moves off the floor.
//
// All in the engine's own frame: attacking the rim at (5.25, 25), ft, a
// frame every tenth of a second.

import {
	limitsOf,
	OWN_QUICK,
	OWN_QUICK_AT,
	placeOnWay,
	OWN_WAY_FROM,
	OWN_WAY_HOLD,
	OWN_WAY_HURRY,
	OWN_WAY_ON,
	OWN_WAY_LAST,
	OWN_WAY_MIND,
	OWN_WAY_MOST,
	OWN_WAY_OUT,
	OWN_WAY_SET,
	OWN_WAY_SHOT,
	wayAt as wayFt,
	waySoonest,
	type Limits,
} from "./limits.ts";
import { waitIn, WAIT_KEEP, WAIT_LAST } from "./awaitScreen.ts";
import { pow } from "../sameMath.ts";
import { apart } from "../apart.ts";
import {
	asHeCan,
	LEGS_KEEP,
	STEP_KEEP,
	STEP_NEAR,
	STEP_ON,
	STEP_PUT,
	STEP_TURN,
	STEP_W,
	stepTo,
} from "./nextStep.ts";
import {
	goOdds,
	CATCH_SHOOT,
	FIRST_STEP,
	heldStep,
	ON_TWO,
	PIVOT_REACH,
	pushOff,
	PUT_SOON,
	STOOD_PACE,
	STOPS,
	stepsAt,
	tillDown,
} from "./inHand.ts";
import {
	RUN_BAND,
	RUN_ON,
	RUN_PUT,
	RUN_W,
	type CloseRun,
	closeRunTo,
	RUN_LEAST,
	shotFrame,
	stillOn,
} from "./closeRuns.ts";
import {
	BACK_BAND,
	BACK_MOST,
	BACK_ON,
	backWithin,
	goShotRun,
	onShotRun,
	SHOT_RUN_BAND,
	SHOT_RUN_ON,
	SHOT_RUN_OUT,
	STEP_BACK_OUT,
	SHOT_RUN_PUT,
	SHOT_RUN_W,
	type ShotRun,
} from "./shotRuns.ts";
import {
	CUT_BAND,
	CUT_EACH,
	CUT_FROM,
	CUT_PUT,
	type CutRun,
	cutFrom,
	cutPlace,
	cutTo,
	GOES_IN,
	isComing,
	isOffScreen,
	offFrom,
	OUT_LATE,
	OUT_ON,
	OUT_SEEN,
	clearFrom,
	OTHER_ON,
	setsOff,
} from "./cutRuns.ts";
import {
	CLOSE_BAND,
	CLOSE_GONE_BY,
	CLOSE_KEEP,
	CLOSE_TAB,
	CLOSE_W,
	closeBy,
	closeClass,
	normalCdf,
} from "./closeouts.ts";
import { withHim } from "./withHim.ts";
import { DEF_ROOM, ON_ROOM } from "./defRoom.ts";
import {
	groundGiven,
	LOOK_INSIDE,
	LOOK_FROM,
	LOOK_MOST,
	type ShotLook,
	toTheLook,
} from "./shotLook.ts";
import { BEAT_TAB, BEAT_W, CUT_TAB, beatAt, beatRank } from "./beat.ts";
import { PULL_TAB, PULL_W, pullClass } from "./pullUp.ts";
import { holdLogs } from "./rimHold.ts";
import { boardBins } from "./boardHold.ts";
import { OWN_FROM, ownBoardOf, ownBoardRow } from "./ownBoard.ts";
import {
	goLeast,
	HOLD_ABOUT,
	HOLD_PACE,
	HOLD_SET,
	HOLD_STILL,
	holdFive,
	stepAbout,
} from "./holds.ts";
import { jumpHoldLogs } from "./jumpHold.ts";
import {
	assistFirst,
	cornerThree,
	ownHoldLogs,
	ownKeep,
	comeNear,
	farFromShot,
	ownWay,
	playedOn,
	steppedFed,
} from "./ownTouch.ts";
import { caughtAtOdds, caughtOdds, reachLog } from "./catchWhere.ts";
import {
	POST_FIRST,
	backsDown,
	BACKED_KEEPS,
	LOW_KEPT,
	LOW_RIM,
	POST_FLOOR,
	POST_IN,
	postCatch,
	postComes,
	postFar,
	postFeed,
	postFloor,
	postHelp,
	postHold,
	postMan,
	postPlace,
	postWorked,
	postWay,
	type PostWork,
} from "./postUp.ts";
import { shotCatchLog } from "./shotCatch.ts";
import {
	ownCatchFar,
	type OwnRated,
	ownRate,
	RIM_CATCH_W,
	rimCatchRank,
} from "./rimCatch.ts";
import {
	LINE_FROM,
	LINE_TO,
	LINE_W,
	ON_BALL_HAD,
	ON_BALL_KEEP,
	ON_BALL_PACE,
	ON_BALL_PLACE_BAND,
	ON_BALL_ROUND_W,
	ON_BALL_SCR_BAND,
	ON_BALL_SCR_TAU,
	ON_BALL_W,
	lineBy,
	lineClass,
	offLine,
	ON_BALL_SHOT,
	onBallAir,
	onBallBy,
	onBallAt,
	onBallSpot,
	onBallScr,
} from "./onBall.ts";
import {
	FORM_ROOM,
	formClass,
	formRoom,
	inByRim,
	MATE_CAP,
	MATE_REACH,
	MATE_RIM,
	MATE_UP,
	MATE_W,
	mateClass,
	roomFloor,
	SECOND_IN,
	roomTurn,
	roomWho,
} from "./mateRoom.ts";
import {
	HELP_BAND,
	HELP_PACE,
	HELP_RIM,
	HELP_SHOT,
	HELP_SHOT_R,
	HELP_W,
	helpAt,
	helpClass,
	helpMove,
	helpPace,
	helpRank,
	helpWho,
} from "./helpRoom.ts";
import {
	IN_ARC,
	IN_BAND,
	IN_ACROSS,
	IN_CAP,
	IN_LINE,
	IN_CUT,
	IN_LOW,
	IN_OFF,
	IN_PASS,
	IN_STEER,
	IN_HELP,
	IN_KEEP,
	IN_MOST,
	IN_UP,
	IN_W,
	IN_X,
	IN_Y,
	inBy,
	inDriven,
	inHelp,
	inRoom,
	inRow,
	told,
} from "./behindHelp.ts";
import {
	ROUND_BAND,
	ROUND_FROM,
	ROUND_GO,
	ROUND_LOOSE,
	ROUND_OFF,
	ROUND_W,
	lineRoom,
	roundBy,
} from "./roundRim.ts";
import {
	WELL_WITHIN,
	breaks,
	COUNT,
	COUNT_AT_SHOT,
	countAtShot,
	goneIn,
	mayBeIn,
	staysFor,
	MOST_IN,
	offLimits,
	ON_THE_FLOOR,
	OVER_HALF,
	overIn,
	TO_CATCH,
	outOfLane,
	toLeaveLane,
	worksOn,
	HANDLER_ROOM,
	RUN_OFF,
} from "../rules.ts";
import {
	NEXT_AIR,
	NEXT_SHOOTS,
	NEXT_TO,
	NEXT_USUAL,
	nextPlace,
} from "./nextOff.ts";
import {
	CATCH_TURN,
	CATCH_TURN_W,
	GO_ON_BALL_DUE,
	GO_ON_BALL_W,
	GO_ON_DUE,
	GO_ON_HARD,
	GO_ON_KEEP,
	GO_ON_MOST_OFF,
	GO_ON_MORE,
	GO_ON_ROUND,
	GO_ON_STOP,
	GO_ON_W,
	SHOT_TURN,
	SHOT_TURN_W,
	goOnFar,
	goOnGround,
	goOnWho,
	offFloor,
	screenGives,
	SETS_FROM,
	USES_FROM,
} from "./goOn.ts";
import {
	ARC_OVER,
	STEADY_ARC,
	STEADY_ON,
	STEADY_RUN,
	STEADY_STILL,
	STEADY_W,
	atARun,
	atAStand,
	roundWith,
} from "./steady.ts";
import {
	takenIn,
	TAKES_DONE,
	TAKES_FROM,
	TAKES_SHOT_OUT,
	TAKES_SHOT_SOON,
} from "./takesIn.ts";
import { carried, carriesOf } from "./bodyCarries.ts";
import { legsOf, spared } from "../legs.ts";
import type { CourtRatings, RatingKey } from "../ratings.ts";
import {
	HIS_BAND,
	BROUGHT_UP,
	HIS_IN_PAST,
	HIS_IN_TILL,
	HIS_IN_W,
	HIS_PAST,
	HIS_SHOT,
	HIS_W,
	RUN_DONE,
	RUN_UP,
	UP_BAND,
	UP_KEEP,
	UP_LINE,
	UP_PAST,
	UP_W,
	runTo,
	slowTo,
	runWithIt,
	upCourt,
	upWithIt,
} from "./upCourt.ts";
import { HEADED, SIDE_LEAN, sideOf, sidesLean, sidesWorth } from "./balance.ts";
import { depthTilt, readTilt } from "./depth.ts";
import {
	PLACE_BAND,
	PLACE_KEEP,
	PLACE_W,
	placeBack,
	placeOut,
	placeRow,
} from "./place.ts";
import {
	DRIVE_FROM,
	DRIVE_LAST,
	DRIVE_OFF,
	DRIVE_ON,
	driveStep,
} from "./driveStep.ts";
import {
	HELP_OWN,
	goneBy,
	MINE_SOON,
	HELP_STRAY,
	HELP_TILL,
	helpStep,
	type Helping,
} from "./helpStep.ts";
import {
	lateBy,
	ORDINARY,
	ownLate,
	type Read,
	READ_FROM,
	helpsOff,
	LEFT_SHOT,
	LEFT_THREE,
	LEFT_TWO,
	type LeftFor,
	readsOf,
	whereSeen,
	witsOf,
} from "./reads.ts";
import {
	GUARD_KEEP,
	GUARD_NEAR,
	PASS_FROM,
	PASS_TILL,
	type Passing,
	GUARD_OFF,
	GUARD_OUT,
	GUARD_OWN,
	GUARD_OWN_KEEP,
	guardStep,
	SHOT_OUT,
	SHOT_SOON,
	strayAt,
} from "./guardStep.ts";
import { REC_FROM, recBy, recKind } from "./recover.ts";
import { type Frame, type MoveSums, sumsFor } from "./scoreSums.ts";
import {
	MEET_RIM_FROM,
	MEET_RIM_IN,
	MEET_RIM_OFF,
	MEET_RIM_W,
	meetRimBy,
	UP_RIM_FROM,
	UP_RIM_SHOT,
	upRimBy,
} from "./meetRim.ts";
import { ROT_HELP, ROT_KEEP, ROT_OPEN, rotBy } from "./rotate.ts";
import {
	passLenOf,
	passLenRow,
	LONG_OFF,
	nearEnough,
	throwAcross,
	boardOutOf,
	boardOutRow,
	throwFromOf,
	throwFromRow,
	THROW_HAD,
	throwHadOf,
	throwHadRow,
	screenGoneOf,
	screenGoneRow,
	throwGoneOf,
	throwGoneRow,
	throwOutOf,
	throwOutRow,
} from "./throwFrom.ts";
import { soonFar } from "./soonFar.ts";
import {
	PASS_SCREEN,
	PASS_SCR_D,
	PASS_SCR_OUT,
	PASS_SCR_TILL,
	type PassMate,
	PASS_SCR_HIS,
	PASS_SCR_SHOT,
	passScreenOdds,
	passScreenShot,
	passScreenWhen,
} from "./passScreen.ts";
import {
	UP_SCREEN,
	UP_SCR_OUT,
	UP_SCR_TILL,
	upScreenOdds,
	upScreenWhen,
} from "./upScreen.ts";
import { SCREEN_OFF_SEE, screenRate } from "./screenOff.ts";
import {
	ROLL_BACK,
	ROLL_LEAD,
	ROLL_NEAR,
	ROLL_PACE,
	rollShares,
} from "./screenWay.ts";
import { XOUT_MU, xOutBy } from "./xOut.ts";
import { SCREEN_SIDE, SIDE_LAST, sideNext, underOdds } from "./screenRoute.ts";
import { passAirMs } from "./passAir.ts";
import {
	atRate,
	keepMore,
	LETS,
	passRate,
	nextToStarters,
	patienceOf,
	shotRate,
} from "./patience.ts";
import {
	COME_KEEP,
	comeIn,
	comeZ,
	type Coming,
	dueIn,
	WALK_BAND,
	WALK_W,
	walkBy,
} from "./screenCome.ts";
import { screenTill } from "./screenTill.ts";
import {
	COVER_CALL,
	COVER_FROM,
	COVER_KEEP,
	COVER_LEAN,
	COVER_NEAR,
	COVER_OWN,
	COVER_PACE,
	COVER_TAB,
	COVER_TO,
	COVER_TRADE,
	COVER_W,
	coverPlace,
} from "./coverage.ts";
import { DRIVE_KICK_BAND, DRIVE_LATE_W, driveKick } from "./driveLate.ts";
import {
	PACE_BAND,
	PACE_K,
	PACE_W,
	paceAt,
	paceCell,
	paceToGo,
} from "./catchPace.ts";
import {
	LOOK_AHEAD,
	LOOK_BY,
	LOOK_ENDS,
	LOOK_FOR,
	LOOK_IN,
	LOOK_ON,
	LOOK_RUN,
	type Look,
	lookOdds,
	lookWhen,
} from "./offLook.ts";
import { OFF_ROOM_FAR, OFF_ROOM_W, offRoom } from "./offRoom.ts";
import {
	ONE_BY,
	FIRST_IN,
	FIRST_REACH,
	ONE_EASE,
	ONE_FAR,
	ONE_GIVES,
	ONE_LET,
	ONE_UP,
	ONE_RIM,
	ONE_W,
	oneFloor,
} from "./oneNear.ts";
import {
	SEE_BAND,
	SEE_CATCH,
	SEE_NEAR,
	SEE_NEXT,
	SEE_ON,
	SEE_RIM,
	SEE_SCREEN,
	SEE_W,
	seeRoom,
} from "./seeComing.ts";
import {
	easeOn,
	LEAD_FIRST,
	LEAD_FROM,
	LEAD_HAND,
	LEAD_WAIT,
	leadFar,
	leadShot,
} from "./leadHim.ts";
import {
	MATE_HAS,
	mateHas,
	SHOT_KEY,
	SHOT_KEY_THREE,
	shotKey,
} from "./shotKey.ts";
import {
	ACT_TRIES,
	actRoom,
	CLEAR_FAR,
	CLEAR_FIRST,
	CLEAR_KEEP,
	CLEAR_LAST,
	CLEAR_RIM,
	CLEAR_W,
	CAUGHT_ROW,
	caughtRoom,
	caughtRow,
	clearFloor,
	clearMore,
} from "./clearOut.ts";
import { OFF_CLEAR, offCall, offSoonest } from "./offCall.ts";
import {
	MAN_W,
	MEET,
	MEET_W,
	OFF_BAND,
	OFF_BY,
	OFF_LAST,
	OFF_LATE,
	OFF_LEAD,
	OFF_PACE,
	OFF_REACH,
	OFF_SEE,
	OFF_SPOTS,
	MAN_NEAR,
	OFF_IN_ON,
	OFF_IN_W,
	OFF_W,
	OFF_WP_W,
	STAND_LAST,
	STAND_W,
	meetGo,
	meetRank,
	STAND_SET,
	offCome,
	offGo,
	offHold,
	offManIn,
	offManPlace,
	offOn,
	offPlace,
	offRank,
	offRunIn,
	offSpot,
	offStand,
} from "./offScreen.ts";
import {
	BEND,
	CATCH_MISS,
	CATCH_PACE,
	goingOn,
	FORM_MISS,
	FORM_WAY,
	formMiss,
	formWay,
	holdFor,
	KEY_AFTER,
	inLine,
	KEY_W,
	keyHold,
	keyMost,
	LINE_IN,
	leftOf,
	PLACE_DRAWS,
	PLACE_NEAR,
	PLACE_ON,
	RUN_FROM,
	smoothOn,
	TO_CATCH_W,
	TO_THROW_W,
	DRIFT_W,
	SPOT_UP,
	SPOT_SOONER,
	SPOT_UP_HAS,
	toCatch,
	toSpotUp,
	toThrow,
} from "./oneWay.ts";
import {
	type AtScreen,
	screenGround,
	screenPlace,
	screenZ,
	USE_BAND,
	USE_CLOSE,
	USE_KEEP,
	USE_KG_MAX,
	USE_NEAR,
	USE_OFF_TAU,
	USE_SHOT_LAST,
	USE_TAU,
	USE_TO_BAND,
	USE_TO_KEEP,
	USE_TO_TAU,
	USE_AT_HIM,
	USE_TO_W,
	USE_W,
	wayTo,
} from "./screenUse.ts";
import {
	cellMiddles,
	cellPlaces,
	FORM_PLACE,
	outPull,
	FORM_SIDE,
	PLACE_OUT,
	SIDE_OFF,
	stepBack,
} from "./spacing.ts";
import { type TeamSystems, tiltAtLevel } from "./systems.ts";
import { backAgain, GAVE_ON, othersThen } from "./gaveIt.ts";
import { HAND_FT, handAt } from "./handoff.ts";
import {
	HAND_LATE,
	HAND_REACH,
	HAND_MAN_LEAD,
	HAND_THERE,
	HAND_TURN,
	HAND_TO_BAND,
	HAND_USE_BAND,
	HAND_NEAR,
	HAND_ON_FROM,
	HAND_ON_TAU,
	HAND_USE_FROM,
	HAND_USE_KEEP,
	HAND_USE_LEAD,
	handCall,
	handDue,
	handGo,
	handOnGo,
	handOnPlace,
	handManBy,
	handPlace,
	handTo,
} from "./handUse.ts";
import {
	type Nets,
	formLogits,
	moverLogitsMany,
	moverRoom,
	actionsApply,
	actionsHeads,
	actionsWhere,
	plannerApply,
	plannerWhere,
	screenOut,
} from "./nets.ts";

export const RIM_X = 5.25;
export const RIM_Y = 25;
const THE_RIM = { x: RIM_X, y: RIM_Y };
const MID_FLOOR = { x: 47, y: 25 };
const H = 20; // frames of history before the start (2 s)
const COMMIT = 2;
// (Tenths before the start his way goes on from: bodyCarries.ts.)
const CARRY_IN = 3;
// Two bodies are not in one place: a move that takes him nearer another man
// than this (feet, middle to middle - chest to chest in a screen) is all but
// ruled out, the nearer the more (the tracking's own middles come within a
// foot of each other a few frames in a hundred, which on our bodies is two
// men inside each other).
const BODY_GAP = 1.75;
const BODY_SIG = 0.3;
// Two mates off the ball out at the arc (one of them this far from the rim,
// ft, or more) don't stand on top of each other: NBA men out there were
// within 6 ft of each other a second or more 7.7 times a set ten minutes,
// two seconds 0.95 (21 SportVU games, set half court, not after a shot);
// ours, two in a corner, stood up the sideline from each other, 19.6 and
// 4.5. Near each other (`near` ft) this long (tenths), each moves on off
// the other - out of `room` ft by the end of his next move, the more the
// nearer (`w`, in logits a foot squared). And the formation lays them
// apart the same way, as NBA men were at the catch (FORM_OUT).
// (Fitted again, 105 games: of two within 8 ft, 37 in 100 NBA pairs were so
// still 1 s on, ours 55; from 8 to 14 ft apart 17 came inside it, ours 22. Out
// of 6 ft and to 7 it did nothing beside what else they are held to. With this
// 34 and 16, and both of them out there within 8 ft 5.8 -> 3.5% of the time,
// NBA 2.5.)
const LINGER_OUT = {
	rout: 20,
	near: 14,
	after: 2,
	room: 15,
	w: 2.5,
};
// THE THREE-SECOND COUNT. A man on offense in the lane knows how long he has
// been in there, as a real one does - three seconds and it is a whistle. The
// mover sees where every man is and was going, never how long he has stood
// where he is, so it drew each 0.4 s afresh whether he stays or goes: a stay
// in the lane went on as long as the last one had, every look the same odds
// whatever its length, and ours ran on. (NBA, 21 SportVU games, set half
// court, a man on offense in the lane - his middle in it - in one stay
// this long, per 10 minutes: 3.5 s+ 26.4, 5 s+ 7.6, 6 s+ 3.5, 8 s+ 0.68;
// the learned plays' own frames, 6 games: 30.6, 14.8, 9.3, 3.5 - and in
// whole games, camped 3.5 s+ 25.7 per 10 live minutes against NBA 19.5,
// all the extra in stays of 6 s+.)
// Now, counted from when he came in (the lane: inside the free-throw line,
// `lane` ft either side of the middle, his middle in it - before the start
// too, where he was), past `from` tenths each move that leaves him in there
// at its end is the less likely by `w` logits for each second over, by how
// far in it leaves him (all of it `edge` ft in or more) - so he steps out
// as an NBA man in there that long did. Not the man going up with it to
// his own shot: driving in to shoot, the count is off. (Fitted on the
// learned plays' frames, 6 games, 2 seeds: 24.3-25.7, 7.5-7.6, 3.1-3.2,
// 0.2-0.7; w 4 from 20 kept fewer short stays, 23.4; w 7, 10 too few long.
// Refitted with ZONE_COUNT on, which pushes the same men too: w 6 left
// 6 s+ at 1.7-2.1, w 3 4.4; w 4.5 27.3/7.9/3.1/0.35 and 25.3/6.8/2.8/0.35.)
const LANE_COUNT = { lane: 8, ftLine: 19, from: 25, w: 4.5, edge: 1 };
// HOW LONG HE HAS STOOD IN ONE PART OF THE FLOOR. The same blind spot as the
// lane's, everywhere: the mover never knows how long he has been where he
// is, and a man off the ball near the rim stayed on as if just come. Behind
// the basket (inside 4 ft of the baseline, 7 ft either side of the middle)
// NBA men went through - 2 s+ there 2.1 times per 10 set minutes, the
// chance of going on out within half a second 0.46-0.58 whatever he had
// been there; ours stood or walked through slow - 4.5-5.6, 0.34-0.45 - and
// the same in the corners on the baseline (2 s+ 13.2 vs 3.2), the short
// corners and the blocks (21 SportVU games, set half court, men on offense
// off the ball; the learned plays' own frames, 6 games, 2 seeds).
// Now every man on offense off the ball counts how long he has been in his
// part of the floor - by how far from the baseline (`depth` ft) and from
// the middle (`side` ft, each side its own), from the start's history too,
// and gone on with if he steps out and straight back in (within `back`
// tenths) - and past `from` tenths each move that leaves him in it at its
// end is the less likely by `w` (that part's) logits each second over, by
// how far in (all of it `edge` ft in or more; the lines not an edge).
// Each part's `w` fitted, a round at a time, to the NBA men's stays there
// of 2 s+ and 4 s+ (a part whose men already stay less than NBA's: 0).
// Behind the basket 2 s+ 4.5/5.6 -> 3.5/3.6, the baseline corners 13.2 ->
// ~10 (most of the rest: more men stand there, not longer), standing still
// behind it 15 -> 10% of tenths (NBA 7); turning straight back the same.
const ZONE_COUNT = {
	depth: [4, 10, 19, 28],
	side: [7, 14, 22],
	from: 5,
	edge: 1,
	back: 10,
	// (Parts by depth band, then side band, nearest the middle first.)
	w: [
		3.09, 1.24, 3.73, 4.2, 0, 1.25, 2.89, 0, 2.58, 0, 3.35, 1.14, 0.38, 0.46,
		1.85, 1.11, 0.01, 0.48, 0.6, 0,
	],
};
// (The formation's: by how far from a mate off the ball at the catch, ft,
// every `step` out to `max`, in logits - fitted, a round at a time, to the
// NBA men's at their catches, 21 games: within 6 ft 0.5% of those pairs,
// ours 1.6%.)
const FORM_OUT = {
	rout: 20,
	step: 0.5,
	max: 12,
	oo: [
		-2.891, -2.891, -2.891, -2.891, -2.891, -2.514, -1.863, -1.604, -1.604,
		-1.604, -1.46, -1.297, -1.065, -0.889, -0.75, -0.657, -0.655, -0.65, -0.571,
		-0.5, -0.467, -0.398, -0.367, -0.367, 0.0,
	],
};
// WHAT THE OFFENSE RUNS, as often as NBA teams ran it: added to the action
// planner's odds, logits, by action (1 ball screen, 2 handoff, 3 screen off
// the ball, 4 post-up, 5 isolation, 6 drive, 7 cut). It called fewer ball
// screens than they ran (40 per 100 of our plays); a third of ours just
// happened, a mate drifting onto the man on the ball and standing there.
// Kept off him as NBA mates keep off him (mateRoom.ts), those went (ball
// screens 52 -> 40 per 100 trips, NBA 71), so they are called now instead,
// as are the screens off the ball, in place of some of the cuts (68, NBA
// 58). (Those off the ball are asked for on their own now,
// by who it is for: offCall.ts; what is said of them here is from before.
// And a pass that
// is no handoff caught off the man who threw it - handoff.ts - fewer still
// just happen: 19 -> 12 per 100 plays, called instead. And a third of the ball
// screens called are called off, the man with it gone in without them -
// screenOff.ts - so more are called, and only out where they are set: at 3.5,
// 71 per 100 of the NBA's own trips played on; now that he stays out with it
// till he goes (nextStep.ts STEP_LEFT), 66 at 2.2; now that screeners set
// theirs on time (screenCome.ts), 62 at 2.2 and 64 at 2.7, NBA men 64;
// at 3 now that fewer are left on nearer in, and at 9 now that mates come to
// him one at a time - oneNear.ts - for whole games, not those trips: they start
// from places no NBA five stood in, and had 58 at 4.2, 64 at 9, NBA 70;
// 70 at 5 now that the man with it waits on them, awaitScreen.ts, and more of
// those called are set. And handoffs are called by the
// pass to come, handUse.ts handCall: at 0 a few more than NBA teams', those
// that just happen on top; -0.6 was 26 per 100 trips in whole games now that
// a pass on its way can still turn into one, NBA teams 21; and -1.6 now that
// it is asked till it goes and they no longer run past each other with it; -1.4
// now that the man who threw it seldom has it straight back, gaveIt.ts: 24 at
// -0.9. With the screens
// off the ball planned beside them, not in turn with them - scrOff - and the
// first of a trip by upScreen.ts, 5 is 64 per 100 trips in whole games, NBA
// teams 68; at 13 two mates were by the ball a fifth more of the time. 7 now
// that he is asked to come no faster than he can - askedOf - and a few more of
// them are not set: 72 of the NBA's own trips' starts to 68 at 5, NBA 70. 10 with
// both sides of the floor kept - balance.ts - which costs a few: 67 at 7, 70 now.
// With the pass led to him - leadHim.ts - 12, and a handoff -1.1: each two or
// three fewer without, as many now.)
const ACT_ODDS = [0, 12, -1.1, 0, 0, 0, 0, -1];
// (Screens off the ball: this much more than the log odds NBA teams ran them at,
// offCall.ts, by who it is for - the next to have it, a mate set one by him,
// neither, or while the man with it keeps it to shoot. Four in ten called
// still come to nothing, the most those for the man who has it next.)
const OFF_MORE = { his: 4.6, setter: 4.1, other: 2.9, kept: 3.2 };
// (How much more the two in one keep off the man who still has it as they come
// out of it than off where the next is to catch it: placeOf.)
const HAS_ROOM = 2;
// (And a ball screen called along with one off the ball starts no sooner than
// this after it, tenths: at the same moment, as often as not on the same side,
// there were two mates by the ball 5.8% of the time, 5.3 with it. NBA teams ran
// the one on the ball after the other three times in five.)
const OFF_FIRST = 6;
// A ball screen for the man about to shoot is set this long before his shot at
// the latest, tenths, or this little later: see waitFor. (7 was too soon: with
// half of his touches under 2.5 s most of his had no time left to come, and
// NBA shooters went up right as it freed them.)
const SHOT_SCREEN = 3;
const SHOT_SCREEN_LATE = 2;
// (Off the ball and this far out or farther, ft, he is still coming up the
// floor: no going in behind the help yet.)
const UP_FROM = 30;
// THE MAN WITH IT KEEPS HIS ROOM TOO. Only his mates kept off him; he went where
// he liked, and dribbled up to one who was in nothing with him 25 times in 100
// trips, NBA men 14. So he goes no nearer the one he is coming up to than NBA
// mates so far apart came to each other (mateRoom.ts roomFloor), his draw this
// many spreads up: two within 12 ft of him 4.6 -> 3.9% of the time.
const HIS_UP = 2;
// WHO SETS A BALL SCREEN: added to the planner's odds of one by how many of
// his mates on the floor are taller than the man setting it. NBA screeners
// were the tallest of the five or the next 9 times in 10 (21 SportVU games of
// 2015-16), the screeners it called 6 in 10: guards and wings, who seldom
// roll off one.
const SCR_WHO = [0.85, 0.4, -1.9, -2.9, -2.9];
// OFF HIS SCREEN: how hard the screener is kept to getting to his place 2 s
// after it on time. At 1, as other men in an action are, he ended 4.5 ft from
// it (1.6 now), and a third of the rolls drawn for him stopped short.
const SCR_OFF_W = 10;
// (And to his way there: screenWay.ts.)
const ROLL_W = 40;
// (A man with somewhere to be - the ball thrown to him, his shot - goes off one
// as any screener does with more than this left, tenths: on a way that has him
// there. He used to stay by it, however far off that was: 1.5 s after it was set
// he was 4.9 ft from it and one in seven had rolled in, of the others 7.1 ft
// and one in three. He is one screener in three.)
const SLIP_DUE = 10;
// (Which action the planner's option y > 0 is: the man with it's own, then
// each mate's with him or alone, then each two mates'.)
const actTy = (y: number): number =>
	y <= 3 ? [6, 4, 5][y - 1]! : y <= 15 ? [1, 2, 7][(y - 4) % 3]! : 3;
// (A pass is caught at least this far inside the lines, ft.)
const CATCH_IN = 1;
// He lets it go when the way to the man is open. NBA passers (21 SportVU
// games, set half court, the last 1.5 s each held it) threw a third as
// often a tenth with a defender within 1 ft of the pass's line (its ends,
// `ends` ft each, not counted) as with none within 6 ft, rising in between:
// a lane shut 0.5 s before the throw had opened by it 18% of the time, one
// open had shut 7%. Ours were thrown on the tenth planned whatever was in the
// way (9% and 8%), and 24% of them had a defender within 3 ft of the line
// (NBA 18%). Due to throw, he lets go with the chance `ok` by that distance
// (ft, every 1 out to `ok.length - 1`, always past it), else holds it a
// tenth and looks again; held `most` tenths and still shut, he looks
// elsewhere (the planner again, from there - `again` times a catch at the
// most, and never off the pass to the shooter). Never held so long the catch
// could no longer be in time. (`ok` fitted in rounds to the NBA throws'
// share by that distance. 10 whole games: within 3 ft 28% -> 24%, in
// learned plays 26.5% -> 21%; the rest are the director's passes and the
// pass to the shooter, which can't wait past the sim's shot.)
// The way read is the ball's (`flight`, see flightNear): from his hands to
// where the man it is for will catch it, FLIGHT_SUB times a tenth, each man
// as he is going - not the line between the two as they stand, which the
// men round it have moved on from by the time the ball gets there (NBA
// balls in the air, 21 games, 8 ft+: within 2 ft of a defender 5.6% of
// passes, nearly all of those up over him; ours, read along the line,
// 25%). Its ends `flightEnds` ft. `ok` refit to it; the pass to the shooter
// waits as long as `mostShooter` tenths (engine frames, 4 games: within 2
// ft 25% -> 10%, the pass to the shooter 35% -> 15%).
// The pass to the shooter can't go elsewhere, so it waits only while
// waiting opens its way: thrown `opening` tenths on instead (each man as he
// is going, the catch as many tenths later), would the ball go by the
// nearest defender any farther? If not, it goes now. Held till it opened
// or time ran out, 55% of passes to the shooter were thrown at the last
// moment anyway - a defender within 2 ft of the ball's way 66% of those -
// and a man cutting to the rim caught it in close and late, behind the
// help that had come to him (caught to shot, tenths, at the quartiles:
// 4/4/7, NBA 5/6/10 - rimHold.ts). Now 8% are thrown at the last moment;
// the rim 5/7/10 (the learned plays' own frames, 6 games, 2 seeds).
// How open a way he waits for goes by where he throws it from (`from`, 0:
// the same everywhere). In close every way is tight - half of NBA passes let
// go inside 8 ft had a defender within 2.4 ft of theirs, out past 27 ft
// within 4.4 (WAY_FROM) - and NBA men in there threw through it: caught
// inside 12 ft and passed on, held over 3 s 9% of the time. Ours waited
// for the way a man at the arc has, looked elsewhere and waited again: 14-21%,
// in whole games, and inside 6 ft held 1.5 s (median), NBA 0.7. So the way
// is read as a share of what NBA passers had from there.
// And looking elsewhere is for a man he can throw it to now, within `look`
// tenths of when the ball can first be there (0: whenever the planner has
// it): his time to the pass has come, what is asked is who. Each mate as
// likely as the planner has him to catch it then, times the chance `ok` he
// would let it go down the way to him. (Drawn whole again, each look was
// put on top of a hold already due: 24% of holds over 3 s, NBA 19%, and on
// trips of 13 s and more 4.3 s from catch to catch, NBA 3.4. With both, and
// the shooter's touches as below (EARLY_W), the learned plays' own frames, 8
// games, 3 seeds: inside 12 ft held over 3 s 29% -> 16%, everywhere 24% ->
// 22%, those long trips 3.2 s; the way at the throw about as it was, a
// defender within 2 ft of it 19 -> 18%, NBA 19%.)
const LANE_WAIT = {
	ends: 4,
	most: 4,
	again: 4,
	ok: [0, 0.01, 0.04, 0.12, 0.3, 0.5, 0.7, 0.85, 1],
	flight: 1,
	flightEnds: 2.5,
	mostShooter: 8,
	opening: 4,
	from: 1,
	look: 6,
};
// HE IS READY TO THROW IT BEFORE HE THROWS IT. The planner's time from a man's
// catch to the next one is the NBA's from ball in hand to ball in hand, the
// tenths they looked and held on to it in it. Ours began to wait for the way
// only once that time was up, so each wait came on top of it: planned as NBA
// men, a man passing to a mate not to shoot it threw it 0.25 s late (2,102
// NBA trips played on from their own starts). So he looks to throw it this
// long before, tenths, one drawn: how long the engine's men then wait
// (twenty quantiles, those trips, 1,642 such passes) - no more than half
// the time he has it. The waits as they fall, the ball gets there when the
// planner has it. (settings.readyW)
const READY = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 4, 6, 8, 13, 20];
// (How near a defender was to an NBA pass's way, its ends not counted, by
// how far from the rim it was thrown: the median, ft, every 2 ft from 1 ft
// out - 6,300 passes, 81 SportVU games, set half court.)
const WAY_FROM = [
	2.4, 2.13, 2.15, 2.35, 2.4, 2.51, 2.64, 2.75, 2.85, 3.1, 3.5, 3.8, 4.15, 4.35,
];
// (Looking elsewhere, the way to each mate as the men will be this many
// seconds on: about when the ball is on it.)
const WAY_AHEAD = 0.25;
// (And by how far from it it was caught, the same: 22,183 passes. It is the
// tighter of the two ends that says: one in to the block from out at the arc
// went by a man 1.7 ft off it, as near as any thrown in there. Read by where he
// threw it alone, a man at the arc waited to have such a pass as open as one to
// the arc: half of those he was to throw in to a mate he never did.)
const WAY_TO = [
	0.95, 1.15, 1.32, 1.53, 1.75, 1.98, 2.21, 2.49, 2.8, 3.14, 3.48, 3.8, 4.22,
	4.74,
];
const wayMid = (T: number[], r: number): number => {
	const top = T.length - 1;
	const u = Math.max(0, Math.min(top - 1e-6, (r - 1) / 2));
	const b = Math.floor(u);
	return T[b]! + (T[b + 1]! - T[b]!) * (u - b);
};
// (How many times nearer that is, thrown r ft out and caught `to` ft out,
// than out at the arc.)
const wayShare = (r: number, to: number): number =>
	WAY_FROM.at(-1)! / Math.min(wayMid(WAY_FROM, r), wayMid(WAY_TO, to));
// THE WAY TO THE SHOOTER: the pass that sets up the shot is thrown as an
// NBA one was, the way open. NBA passers (75 SportVU games, set half court)
// found it shut - a defender within 3 ft of the line, 4 ft each end not
// counted - 36% of the time 0.6 s before the throw to the man who shot it
// next, and it was open by the throw: shut 20% (rim 28%) - the passer, the
// man it was for and the defenders all moved it open (each of them held
// where he was, it stayed shut 28-33%). Ours stayed as shut as it was (35 ->
// 33%, a defender within 1 ft of it 14% vs NBA 5-8%): the lane opened and
// shut as often as NBA ones, but no one made it open for that pass, and it
// could not wait - the sim's shot is to come. Now, this many tenths before
// the throw (`lead`), the man with it and the man it is for move so the way
// is no nearer a defender than `ft`, weight `w`, as each defender is going.
// (Raw windows, 6 games x 3 seeds: shut 32% -> 23% at w 16 - w 4 28%, w 8
// 27% on half of them - within 1 ft 14% -> 3%; other passes, the shooter's
// hold, contests as they were.) Its ends `ends` ft, as the ball's flight's.
// (At w 16 the way to a jump shooter was still shut at the throw - a
// defender within 2 ft of it, the line at the throw to where he caught it -
// 27% of the time in whole games, NBA 16%: refit with CATCH_LANE, engine
// frames, 6 games: w 16 25%, w 32 22%, w 64 17%; with LANE_WAIT's
// `opening` 14%. Whole games 27% -> 17%.)
const OPEN_LANE = { lead: 8, ft: 3, w: 64, ends: 2.5 };
// THE WAY TO THE CATCH. A pass is caught where the ball can get to him: of
// the places the planner draws for the catch (see samplePlan), each is
// counted by how near a defender, as each is going, comes to the way from
// the man with it to there - the nearer than `ft`, the less likely, by `w`
// (e^(-w shut^2/2gsig^2)) - as by the room round it. The planner's places
// were fitted on NBA catches, not on the defenders round them, and drawn
// so, the pass to a man finishing at the rim had a defender within 2 ft of
// its way at the throw 52% of the time in whole games (NBA 33%, 21 SportVU
// games, passes 8 ft+), to a jump shooter 27% (NBA 16%), any other pass 14%
// (NBA 9%) - most of them held for the lane to open first, and it did not.
// With OPEN_LANE and LANE_WAIT's `opening` (engine frames, 6 games, 2
// seeds: w 4 - w 16 the same - rim 47% -> 35%, post 36% -> 23%, jumpers
// 25% -> 14%, other passes 7.7% -> 5.6%; whole games rim 52% -> 40%,
// jumpers 27% -> 17%, others 14% -> 10%; along the ball's flight, a
// defender within 2 ft of it 18.3% -> 13.7% of passes, NBA 5.6%). Its
// ends `ends` ft, as the ball's flight's; the men as they are going, half a
// second on at the most.
// (`ft` the most it asks, out at the arc. Nearer the rim NBA passes go in
// through tighter ways - the man posting up stood on his spot with his man
// on him, the way in past the passer's own man and the help: of NBA passes
// caught 10-16 ft out, 51-58% had a defender within 3 ft of it, out past
// 24 ft 13%. Held to 3 ft there too, a man sealed in the post had his catch
// drawn off his spot, out of the way of the men round him, and ran to it:
// passes to a man stood still at 10-16 ft with his man on him 0.5 a minute
// of it, NBA 2.1 (211 SportVU games) - so the post-up came deep, on the
// move, or not at all. So nearer in it asks no more than the tightest
// sixth of NBA passes caught that far out did (LANE_FT, every 2 ft from 1
// ft out: the lane at the throw, its ends not counted), out to the 3 ft it
// asks at the arc.)
const CATCH_LANE = { w: 4, ft: 3, ends: 2.5, ahead: 5 };
// prettier-ignore
const LANE_FT: number[] = [
	0.34, 0.39, 0.5, 0.64, 0.79, 1.08, 1.37, 1.6, 1.9, 2.25, 2.24, 2.48, 2.73,
	3.36, 4.26, 5.07,
];
// (How near in how far out two places are, to be weighed against each other
// by their ways: about this many ft.)
const WAY_BESIDE = 3;
// (When it is worked out how likely a man is to have a place to catch it,
// tenths on.)
const PLACE_AT = [3, 8, 15, 25, 45];
const laneFt = (r: number, most: number): number => {
	const f = Math.min(LANE_FT.length - 1, Math.max(0, (r - 1) / 2));
	const b = Math.min(LANE_FT.length - 2, Math.floor(f));
	return Math.min(
		most,
		LANE_FT[b]! + (LANE_FT[b + 1]! - LANE_FT[b]!) * (f - b),
	);
};
// THE BALL IN THE AIR. A pass goes by no man but the two it goes between:
// one it went through would have had his hands on it. Each tenth of its
// flight, a man is kept off its way through that tenth (ft, middle to ball,
// within `gap`, by `sig`) as off another man - not where it is still in the
// reach (`ends`) of the man who threw it or the man it is for. Off if gap
// 0. (Engine frames, 4 games, with the flight read: within 2 ft 18% ->
// 10% at gap 4, sig 0.3.)
const BALL_ROOM = { gap: 4, sig: 0.3, ends: 2.5 };
// (Gone by his own next step - guardStep.ts, helpStep.ts - which knows nothing
// of its way: so much out of that step for it at the most, ft.)
const BALL_ASIDE = 2;
// (A pass's way looked along this many times a tenth.)
const FLIGHT_SUB = 4;
// (How tightly a screen he is to set is kept to, ft.)
const SCREEN_SIG = 0.5;
// (A ball screen is set - the action labeller's test: a mate off the ball
// within onD ft of the defender nearest the man with it, within near ft of
// him, that defender within dNear of him, him out from the rim, the mate
// under slow ft/s, run tenths running; once a man at most every again
// tenths.)
const SCR_ON = {
	onD: 4.5,
	near: 9,
	dNear: 8,
	out: 12,
	slow: 8,
	run: 3,
	again: 30,
};
// WHERE A SCREEN IS SET. NBA screeners came up from the rim side and set
// on the defender's hip: as it was set (the trigger above), a median 1.3
// ft nearer the rim than him (20 in 100 under 0.4 ft above him) and 0.9
// ft across toward the man it was for (21 SportVU games, 1,764 screens).
// Ours, sent to within 3 ft of the defender wherever they came from, set
// 0.9 ft nearer and one in five 1.7 ft or more ABOVE him - where he was
// under it by standing still. So a planned screen is gone to there, within
// `r` ft (the NBA spread round it), the defender's way as he goes.
const SCREEN_SPOT = { in: 1.3, across: 0.9, r: 1.5 };
// (The last `last` tenths he goes into that defender himself: on him within
// `on` ft - of SCR_ON's 4.5 - no nearer than `near`, `step` ft a move, 8.5
// ft/s, and only `more` ft farther than he is going: he doesn't lurch at him.)
const SCREEN_INTO = { last: 8, on: 4, near: 1.5, step: 3.4, more: 0.8 };
// (He sets out for one once the slowest NBA screeners would have: their
// middle and this many spreads, all but 1 in 200 of them. From when 4 in 5
// would have, .8, he came late, now that he goes no faster than he can.)
const COME_FIRST_Z = 2.6;
// A BALL SCREEN IN TIME. Planned to start at a time of its own, whoever was to
// set it and wherever he was, one in two of ours for the man about to shoot was
// never set: its screener still on his way as the man was off to his next place,
// or went up. He was by the ball with nobody screened, too: most of what put two
// mates within 12 ft of it. So it starts no sooner than its screener can be
// there, as quick as NBA ones a little quicker than the middle came (`z`
// spreads), and no later than the man still has the time to use it before he is
// to be off to a place inside: `out` ft from the rim at `pace` ft/s.
const SCR_IN_TIME = { z: -0.7, out: 20, pace: 13 };
// (He lets it go once he has been at it so many times as long as it was to take
// him, and `more` tenths, if he is `off` ft or more from his spot yet: the man
// it is for went elsewhere, and he trailed him about.)
const COME_GIVE = { times: 1.2, more: 5, off: 3 };
// ASKED AGAIN. What to run is asked as he catches it and after each one run.
// With nothing said then he stood with it for the rest of his touch, however
// long: NBA men with it 4 s and more had a screen come to them all along. So
// with nothing on, `after` tenths since it was last asked and `left` left yet,
// `out` ft from the rim, it is asked again whether one comes.
const ASK_AGAIN = { after: 12, left: 8, out: [21, 36] } as const;
// (The last of the way to his shot, tenths: he is not held to going on easily.)
const SHOT_ITS_OWN = 20;
// (Off a set screen: tenths after the man it is for went by, once this many
// ft past - see screenGone.)
const SCR_GONE = 2;
const SCR_BY = 1.5;
// (How far on the screen's play looks, tenths: where he is then.)
const SCR_H = 20;
// (What the screen's play sees, and what it draws: how long he holds it,
// where he is and where the man it is for is.)
const SCR_IN = 24;
const SCR_DY = 5;
// A SCREEN IS SET. A man setting a ball screen goes to the defender on the
// man it is for; once it starts he stands where he set it till it is over
// (a moving screen is a foul) - the defender gets round him, not he round
// the defender. Kept within that many ft of the defender's way the whole
// hold, he followed every step the man on the ball took and turned back
// with him: a third of off-ball turn-backs near the ball were men holding
// screens (8% of their looks turned 90 degrees+, 1% for the mover alone).
// Now the screen is where he was when it started, and he is kept on it
// (each tenth of a move held, by SCREEN_SIG) - also the tenths of a move
// toward it past when it starts.
// ON IT, NOT STOOD STILL. The hold the screen's play draws was fitted as
// NBA screeners held it: the tenths till he was SCREEN_HOLD ft off where it
// was set (possession-structure step6, bsdata.py) - inside that he was
// still stepping into the man: at 3.5 ft/s the 0.4 s after it was set, 7 in
// 100 under 1 ft/s, from 2.6 ft off the man it was on to 1.8 at the
// nearest. Read as stood still, ours were planted where it was set - 95 in
// 100 under 1 ft/s, 2.9 ft off him and 2.3 at the nearest: the man walked
// up, stood beside him, the man went by. So a set screen is held within
// SCREEN_HOLD ft of where it was set, the defender's hip (SCREEN_SPOT, as
// it is gone to before) where he is going within SCREEN_SPOT.r of it. 8
// whole games: 3.8 ft/s, 7 in 100 under 1, 2.0 ft at the nearest; the
// labeller's screener stood waiting 0.5 s or more 27 -> 13 in 100 (NBA
// 17), stood on after the man passed 0.4 -> 0.1 s (0.2).
const SCREEN_HOLD = 2;
// (Another man's way on, past what he has decided: as he was going, this
// many tenths at the most.)
const ON_MOST = 4;
// HE GOES ON WITH WHAT HE IS INTO. The mover gives a man's next 0.4 s, and
// its odds were fitted on NBA men's moves taken at every tenth: the chance
// that he turns back somewhere in the next 0.4 s. The man with the ball and
// the defense look again every 0.2 s (they have to react that quickly), and
// each look drew a whole new move - the 0.2 s he was already into again
// with it - so every change of mind had two draws at it, and they turned
// straight back twice as often as NBA men (out and back 4 ft+ each way
// within 0.8 s, 21 SportVU games, set half court: the man with it 1.6 a
// minute vs NBA 0.74, defenders 1.0 vs 0.54 - the man on the ball 2.5 vs
// 1.65). Drawn only every 0.4 s, or the 0.2 s he was into kept whole, they
// turned back as NBA men did but closed out late (open threes 39 -> 52%).
// Now a look halfway through his move, when nothing new has happened since
// he chose it, leans to where he is going: each move counted by how near
// its first CONT_HALF tenths go where his does (CONT_SIG ft, e^(-e^2/2sig^2)
// of the farthest off), so he leaves what he is into only for a clear
// reason. Something new - another man with the ball, the ball in the air
// (where it goes changes every tenth: leaning then, catch-and-shoot threes
// went 41 -> 45% open), no one with it, or a shot to come out on - and he
// looks afresh, as before.
const CONT_SIG = 0.5;
const CONT_HALF = 2;
// NO HARDER THAN A BODY CAN. Every pull on the mover's draw - the closeout,
// the line, the ball's way, room, the catch - says where a move takes him;
// none says how hard it turns him from the way he is going. Pulled hard
// enough, he was drawn moves no man can make: 14 ft/s one way, then the
// next tenth stopped dead and off full speed the other way. (NBA, 8 SportVU
// games, live, how much a man's pace changed from one tenth to the next,
// each second: over 30 ft/s/s 1.35% of tenths, over 50 0.17%, over 80
// 0.036%. Ours, the learned plays: 2.2%, 0.60%, 0.20% - and the mover's own
// odds, before any pull, 0.75% of its draws over 50.) Now a move is the
// less likely the harder its first tenth changes his pace from his last
// one, past what all but 1 in 500 NBA tenths reached (ACCEL_FREE, ft/s/s),
// by ACCEL_SIG (e^(-e^2/2sig^2)): over 80, 0.20% -> 0.008% of tenths. (Held
// to NBA's whole spread instead - 25, 8 - the help could no longer swerve
// out of a pass's way once it was thrown, and passes thrown into a shut
// lane - see LANE_WAIT - went past defenders twice as near.)
const ACCEL_FREE = 48;
const ACCEL_SIG = 6;
// A pass caught is in his hands this long at the least (tenths) before it
// goes on again: the catch and the throw each take his hands a beat. (NBA,
// 13 games, 6,799 catches passed on: 3.6% within 0.2 s, most of those a
// pass going by a man, not touched.) Caught and thrown on the one tick, he
// was never seen to have it: the ball went from the passer back to the
// passer.
const HOLD_LEAST = 2;
// (His own touch - see ownTouch.ts: a pass to him coming no more than OWN_SLACK
// tenths before his own touch is to begin is his last - sooner, he has the time
// to play it on and have it back. The tracking's holder flag calls the ball his
// 0.13 s after the catch and lets it go 0.16 s after he does, seen the same way
// on our own games: how long he had it is as it says. Counted 0.2 s longer, no
// man who missed let a three go sooner than 0.8 s after his catch, NBA ones half
// the time, and each pass to him was thrown 0.2 s too soon.)
const OWN_SLACK = 10;
// THE SHOOTER IS ONE OF THE FIVE TILL HIS SHOT. The planner gives the man
// who will shoot it the next pass as often as NBA passers did: 43% of the
// time caught inside 12 ft with 6-10 s left to the shot, 39% out past 18 ft.
// But his only pass was the one for his shot, so what the planner gave him
// had to be held for it - or, as often, went to another: 29% and 35%. NBA
// ones had it sooner, moved it on and had it back (ownTouch.ts playedOn),
// 0.30 times on trips of 6-9 s, 0.52 on 9-13; ours 0.08 and 0.13, and a man
// who caught it by the rim stood with it till the shooter's time came. Now a
// pass to him may be one of those (weight EARLY_W, fitted to how often a
// trip). (Learned plays' own frames, 8 games, 3 seeds: early touches 0.36 and
// 0.55; passes on trips of 6-9 and 9-13 s 2.1 and 3.1, NBA 2.0 and 3.0.) And
// the pass for his shot counts as the planner has it, no more: it counted
// three times that, and in trips that end in a miss the man with the ball gave
// it straight to him 92 times in 100 with 3-5 s left (NBA 78) and 42 with 7-10
// (NBA 31), so he stood with it - caught touches over 5 s were 7.8% on the
// NBA's own 2,102 trips played on, 6.3% now, theirs 6.2%.
const EARLY_W = 0.6;
// A pass is in the air this long at the least (tenths): 0.2 s, and no
// quicker than 48 ft a second (an NBA pass at its fastest) - as the floor's
// splice draws it (see floor/inGame.ts AIR_LEAST, PASS_TOP).
const airLeast = (d: number) => Math.max(2, Math.ceil(d / 4.8 - 1e-9));
// (And this long, really, tenths: let go that much before it is caught, as
// hard as NBA passes that far were thrown - see passAir.ts. The tenths he is
// not holding it as the tracking counts it, above, begin before that: the
// ball out in front of him, on its way out.)
const airReal = (d: number) => passAirMs("straight", d, 0.5) / 100;

// A handoff called (byHand): so many NBA ones drawn; how fast the man
// coming for it and the passer can go to be there, and he from there to his
// spot, ft/s; and how long before it he goes to where the passer will be
// rather than to the spot itself (tenths).
const HAND_DRAWS = 8;
const HAND_PACE = { to: 12, from: 10, on: 8 };
const HAND_SEE = 10;

export type Kind = "rim" | "post" | "mid" | "three";
const KINDS: Kind[] = ["rim", "post", "mid", "three"];

export type LearnedStart = {
	// Ten men, offense first or not - `off` says. Position codes: 0 guard,
	// 0.5 G-F, 1 forward, 1.5 F-C, 2 center.
	// `rt`: what the nets see of his ratings (../rated/inputs.ts), where the
	// nets were fitted with them (settings.rt) and the game has them.
	men: { pid: number; off: boolean; posc: number; rt?: number[] }[];
	// Where each was over the last 2 s and now: hist[k][m] is man m, k tenths
	// before the start (k = 20 .. 0), engine frame.
	hist: [number, number][][];
	holder: number; // index into men
	// The man each defender has as it starts (index into men), -1 for the
	// offense: whom he picked up coming back (../pickUps.ts). Unsaid, or not
	// five for five, whoever is nearest where he would guard him.
	has?: number[];
	// How long he has had it (tenths), caught just before the start (less
	// than 0: still on its way to him, the director's pass): his hands
	// through that catch before it goes on (HOLD_LEAST). Unsaid, long.
	held?: number;
	// He has just come down with it off an offensive board (and holds it, not
	// on his dribble yet).
	board?: boolean;
	// He is on his dribble as it starts. Unsaid, he has it in his hands.
	dribbles?: boolean;
	// How long each has been in the lane by then with nothing to excuse him
	// (tenths; rules.ts COUNT), where it is longer than `hist` tells.
	lane?: number[];
	// Shot clock at the start (s).
	sc: number;
	// The offense's and the defense's systems of play, where the planner has
	// them (settings.sets) and the teams are known: systems.ts.
	sys?: TeamSystems;
	// How much more each man stands out at the arc than the nets have him (log
	// odds), and how much farther back the men out there stand (ft), where not
	// as in 2015-16: spacing.ts.
	out?: number[];
	back?: number;
};

export type LearnedResult = {
	shooter: number; // index into men
	ast: number; // index into men, or -1
	// The box score's word on it: a basket, or a miss (unsaid: not a shot).
	made?: boolean;
	kind: Kind;
	// How good a look he gets at it (shotLook.ts).
	look?: ShotLook;
	// He steps back for it (the game says so: shotKinds.ts) - his own work, in or
	// not, and one of theirs is his way to it (shotRuns.ts).
	stepsBack?: true;
	// (What the man who shoots it is rated, for his own touch - rimCatch.ts.)
	rated?: OwnRated;
	// A post-up, thrown to him for it (postUp.ts).
	post?: true;
	// Missed, the mate who comes down with it (index into men): where he is as
	// it goes up, ownBoard.ts.
	board?: number;
	t: number; // s from the start to the release
	// The trip's time to the release as NBA tracking has it (s), from when
	// the last of the ten came over half court - what the odds of his own
	// touch and of the pass for the shot read (ownTouch.ts). Unsaid, `t`.
	trip?: number;
	// They hold it first (holds.ts): the play begins this long before the
	// release (s), till when the man it starts with keeps it out top. Unsaid,
	// it begins at once.
	go?: number;
	spot: [number, number];
	// The shooter's last catch no later than this before the release (s):
	// his jump shot begins then, the game's way (see learned/inGame.ts) - so
	// the ball is in his hands as he dips into it, not flying in to them up
	// at his set point.
	catchBy?: number;
	// A defender who has to be on him as he lets it go - the man who blocks
	// it, or fouls him (index into men): he closes out on him as the man on
	// him does, at the near end of NBA men's (ON_U), whoever he was on.
	on?: number;
	// Whom he has to be on, if not the shooter: the man he fouls away from
	// the ball, held on his way somewhere (index into men).
	onTo?: number;
	// He fouls him on it: up on him, body to body - and at the rim, the man
	// come over to help, or still in front of him, steps in his way (ON_FRONT).
	onFoul?: true;
	// He gets a hand on it: in on him the way NBA men who did came (closeRuns.ts).
	onBlock?: true;
	// Or where he has to be, not on a man: in the lane of the pass he jumps.
	onAt?: [number, number];
};

// (The man who blocks or fouls the shot: on his way to him from this long
// before it (tenths), no farther off him at each moment than he gets to ON_GOAL
// ft off him from as it goes, from stood still (ON_ACC, ft/s a second) up to a
// run at ON_RUN ft/s - and no nearer than ON_CLOSE ft till then: help that comes
// late, as it does, not a man stood on him. Nearer where the shot goes up from
// than the man on his way there, it is there he is to be, not off after him and
// past him. Asked for at 13 ft/s from the first step, and no harder than any
// closeout (CLOSE_W), one in four was still 4 ft or more off as it went, and the
// play was staged over again, or left to the director: 1 in 100 now, 290
// plays.)
const ON_FROM = 30;
const ON_RUN = 10;
const ON_ACC = 20;
const ON_W = 64;
// (How far he goes in so long, from stood still.)
const onIn = (tau: number): number =>
	tau * ON_ACC < ON_RUN
		? (ON_ACC * tau * tau) / 2
		: ON_RUN * (tau - ON_RUN / ON_ACC / 2);
const ON_GOAL = 2.5;
// (To block it he is on his way there sooner, no farther off than one of them is as
// his run begins: so many feet for each second there is.)
const BLOCK_IN = 6;
const ON_CLOSE = 1.5;
// (In his way to foul him at the rim: this far on from where he lets it go,
// the way he comes to it from this far off or more - nearer, from him to the
// rim, ft.)
const ON_FRONT = 1.5;
const ON_FRONT_FROM = 2;
// (There, or on him to foul him, this near as he lets it go: ft.)
const ON_THERE = 0.7;
const ON_FOULS = 1.6;

// (A post-up's catch, of so many places: postUp.ts. And it was one if he had
// it this long, tenths.)
const POST_DRAWS = 60;
const POST_ROOM = 2;
const POST_LEAST = 12;
// (And help comes as he turns to go up, this long before it, tenths.)
const POST_GOES = 6;
// (His side is cleared from this long before it is thrown to him, tenths.)
const POST_CLEARS = 40;
// (The mates on it look to clear it within this many tenths of his catch. He
// is to be there by then, coming to it no faster at the end than this, ft/s:
// NBA ones 3.8 ft off it a second before, 7.5 two.)
const POST_CLEAR_BY = 8;
const POST_SEES = 50;
const POST_ABOUT = 2;
// (Nothing else he is in keeps him from it so late, tenths.)
const POST_OFF_ALL = 25;
// (Thrown him once he is this near it, ft, and as much more as he walks by when
// it lands, ft/s - with this long left to work, tenths.)
const POST_THERE = 2.5;
const POST_WALKS = 4;
const POST_WORKS = 18;
// (On him from so long before he catches it, tenths, how hard he is held to
// it, within how far, ft, and no quicker there than so, ft/s.)
const POST_BACKED = 30;
const POST_MAN_W = 32;
const POST_MAN_ABOUT = 0.6;
const POST_MAN_TOP = 15;
// (In the lane for good no longer than this before his shot, tenths.)
const POST_IN_BY = COUNT_AT_SHOT - 2;
// (Set there so long before he has it, tenths.)
const POST_BEFORE = 8;
const POST_U_OFF = Math.sqrt(1 - 0.9 * 0.9);

// (Where he steps in: see ON_FRONT.)
const inFrontOf = (
	x: number,
	y: number,
	at: readonly [number, number],
): [number, number] => {
	let dx = at[0] - x;
	let dy = at[1] - y;
	if (Math.hypot(dx, dy) < ON_FRONT_FROM) {
		dx = RIM_X - at[0];
		dy = RIM_Y - at[1];
	}
	const d = Math.hypot(dx, dy) || 1;
	return [at[0] + (dx / d) * ON_FRONT, at[1] + (dy / d) * ON_FRONT];
};

export type LearnedFrame = {
	t: number; // s from the start
	xy: Float32Array; // 10 x (x, y)
	ball: [number, number, number];
	holder: number; // index, -1 in the air
	// On his dribble, not with it still in his hands (inHand.ts).
	dribbles: boolean;
	// Whom each guards, or is guarded by (index).
	mu: Int8Array;
};

// A small fast seeded generator (mulberry32).
export const rngOf = (seed: number) => {
	let a = seed >>> 0;
	const next = () => {
		a = (a + 0x6d2b79f5) >>> 0;
		let t = a;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
	const normal = () => {
		const u = Math.max(next(), 1e-12);
		return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * next());
	};
	return { next, normal };
};
type Rng = ReturnType<typeof rngOf>;

// (A man's inches, for the steps he takes with it in his hands: inHand.ts.)
const HAND_INCHES = 79;

// (Drawn by its score; a score more than 40 below the best never is - its
// chance under 1e-17.)
let pickBuf = new Float64Array(1024);
const pickFrom = (lg: ArrayLike<number>, rng: Rng): number => {
	let mx = -Infinity;
	for (let k = 0; k < lg.length; k++) {
		mx = Math.max(mx, lg[k]!);
	}
	let s = 0;
	if (pickBuf.length < lg.length) {
		pickBuf = new Float64Array(lg.length);
	}
	const p = pickBuf;
	p.fill(0, 0, lg.length);
	for (let k = 0; k < lg.length; k++) {
		const d = lg[k]! - mx;
		if (d > -40) {
			p[k] = Math.exp(d);
			s += p[k]!;
		}
	}
	let u = rng.next() * s;
	for (let k = 0; k < lg.length; k++) {
		u -= p[k]!;
		if (u <= 0 && p[k]! > 0) {
			return k;
		}
	}
	for (let k = lg.length - 1; k >= 0; k--) {
		if (p[k]! > 0) {
			return k;
		}
	}
	return lg.length - 1;
};
// (Where in a cell, 0..1 each way: one of IN_CELL draws, by what each is worth
// - a cell is 2 ft across, and a man standing still ends up nearer than that.)
const IN_CELL = 6;
const pickIn = (
	worth: (x: number, y: number) => number,
	rng: Rng,
): [number, number] => {
	const at = Array.from({ length: IN_CELL }, (): [number, number] => [
		rng.next(),
		rng.next(),
	]);
	return at[
		pickFrom(
			at.map(([x, y]) => worth(x, y)),
			rng,
		)
	]!;
};

// Who guards whom from positions alone (after Franks et al.): each defender
// to the offensive man whose guarding point (0.62 man + 0.11 ball + 0.27 rim)
// he is nearest, one to one, kept unless another is clearly better for half
// a second.
const PERMS: number[][] = (() => {
	const out: number[][] = [];
	const go = (a: number[], rest: number[]) => {
		if (!rest.length) {
			out.push(a);
			return;
		}
		for (const [k, x] of rest.entries()) {
			go([...a, x], [...rest.slice(0, k), ...rest.slice(k + 1)]);
		}
	};
	go([], [0, 1, 2, 3, 4]);
	return out;
})();

const matchC = new Float64Array(25);
// (How long a defender goes on with the man he had as it began, coming back,
// steps of a tenth: by then all but two in a hundred are the nearest to him -
// and re-sorted at once by who was nearest whom on the way, one in four had
// another than the one he was running to.)
const BEGIN_KEPT = 25;
class Match {
	o: number[];
	d: number[];
	cur: number[] | undefined;
	better = 0;
	constructor(off: boolean[]) {
		this.o = off.flatMap((x, i) => (x ? [i] : []));
		this.d = off.flatMap((x, i) => (x ? [] : [i]));
	}
	// (Two men trading men - a switch called: whoever has the most to gain
	// otherwise, `a` has the man `i` and `b` the man `j` for so many steps.)
	traded: { a: number; i: number; b: number; j: number } | undefined;
	left = 0;
	// Coming back on a man he has: his own for so many steps, however near
	// another of them he is on his way.
	begin(has: readonly number[], steps: number): void {
		const cur = this.d.map((d) => this.o.indexOf(has[d]!));
		if (new Set(cur).size === 5 && !cur.includes(-1)) {
			this.cur = cur;
			this.kept = steps;
		}
	}
	kept = 0;
	trade(a: number, i: number, b: number, j: number, steps: number): void {
		this.traded = {
			a: this.d.indexOf(a),
			i: this.o.indexOf(i),
			b: this.d.indexOf(b),
			j: this.o.indexOf(j),
		};
		this.left = steps;
	}
	step(xy: Float32Array, bx: number, by: number): Int8Array {
		const tr = this.left > 0 ? this.traded : undefined;
		this.left = Math.max(0, this.left - 1);
		// (How far each of theirs is off each of his spots, five a row.)
		const C = matchC;
		const { o: O, d: D } = this;
		for (let k = 0; k < 5; k++) {
			const o = O[k]!;
			const gx = 0.62 * xy[2 * o]! + 0.11 * bx + 0.27 * RIM_X;
			const gy = 0.62 * xy[2 * o + 1]! + 0.11 * by + 0.27 * RIM_Y;
			for (let j = 0; j < 5; j++) {
				const d = D[j]!;
				C[5 * j + k] = Math.hypot(xy[2 * d]! - gx, xy[2 * d + 1]! - gy);
			}
		}
		let best = PERMS[0]!;
		let bc = Infinity;
		for (const p of PERMS) {
			if (tr && (p[tr.a] !== tr.i || p[tr.b] !== tr.j)) {
				continue;
			}
			let c = 0;
			for (let k = 0; k < 5; k++) {
				c += C[5 * k + p[k]!]!;
			}
			if (c < bc) {
				bc = c;
				best = p;
			}
		}
		if (
			!this.cur ||
			(tr && (this.cur[tr.a] !== tr.i || this.cur[tr.b] !== tr.j))
		) {
			this.cur = best;
		} else {
			let cc = 0;
			for (let k = 0; k < 5; k++) {
				cc += C[5 * k + this.cur[k]!]!;
			}
			let same = true;
			for (let k = 0; k < 5; k++) {
				same &&= best[k] === this.cur[k];
			}
			if (this.kept > 0 && !tr) {
				this.kept--;
			} else if (!same && cc - bc > 3.0) {
				this.better++;
				if (this.better >= 5) {
					this.cur = best;
					this.better = 0;
				}
			} else {
				this.better = 0;
			}
		}
		const mu = new Int8Array(10);
		for (let k = 0; k < 5; k++) {
			mu[this.d[k]!] = this.o[this.cur[k]!]!;
			mu[this.o[this.cur[k]!]!] = this.d[k]!;
		}
		return mu;
	}
}

// (A defender sees an action of the offense's - his place in it, its
// coverage, a man's place in it - once it is this near starting, tenths:
// about a real defender's read of it. The offense knows its own from when
// it is planned.)
const ACT_SEE = 10;
// (A call for a screen nobody planned, off once the mate has not been
// coming on the man on the ball for this long, tenths.)
const COVER_SEEN = 5;
// (An action planner option's kind, as a system tilts it - systems.ts: 1
// drive, 2 post, 3 iso, then for each mate 4 a ball screen, 5 a handoff, 6
// a cut, and 7 off-ball screens.)
const kindOfOption = (y: number): number =>
	y <= 3 ? y : y <= 15 ? 4 + ((y - 4) % 3) : 7;

// (Pace needed to cover d in dt, at most 25 ft/s.)
const need = (dx: number, dy: number, dt: number): [number, number] => {
	const t = Math.max(dt, 0.3);
	let vx = dx / t;
	let vy = dy / t;
	const n = Math.hypot(vx, vy);
	if (n > 25) {
		vx *= 25 / n;
		vy *= 25 / n;
	}
	return [vx, vy];
};

// Everything the engine keeps a frame at a time.
type State = {
	n: number;
	XY: Float32Array; // n x 10 x 2
	V: Float32Array;
	B: Float32Array; // n x 3
	BV: Float32Array; // n x 2
	HOLD: Int8Array;
	NC: Float32Array; // n x 10 x 3
	TTR: Float32Array;
	SC: Float32Array;
	TH: Float32Array; // n x 10
	MU: Int8Array; // n x 10
	TE: Int16Array;
	KXY: Float32Array; // n x 10 x 2
	// The screen plan, where the nets have one: frames until the next ball
	// screen he sets (-1 none) and where he will stand; the same for the next
	// one set for him, and where its screener will stand. (n x 10, n x 10 x 2.)
	scr: boolean;
	SDT: Int16Array;
	SXY: Float32Array;
	UDT: Int16Array;
	UXY: Float32Array;
	off: boolean[];
	posc: number[];
	// Each man's ratings as the nets see them, NR a man (NR 0: nets fitted
	// without them).
	NR: number;
	RT: Float32Array;
	// The offense's own way of moving, as its men see it (systems.ts): empty
	// where the mover was fitted without it, 0s for a team not known.
	TM: ArrayLike<number>;
	// The action plan as each man has it, where the mover was fitted with it
	// (act): the action he is in - or, in none, the team's - his place in it
	// (0 the offense's main man, 1 his partner, 2 the defender on the main
	// man, 3 the one on the partner; -1 none), its type (0 ball screen, 1
	// handoff, 2 screen off the ball, 3 post-up, 4 isolation, 5 drive, 6
	// cut; -1 none), the defense's coverage (0 switch, 1 trap, 2 show, 3
	// drop, 4 level; -1 none), tenths till it starts (below 0 started) and
	// where he is to be 1.5 s after it starts. (n x 10, the last n x 10 x 2.)
	act: boolean;
	AS: Int8Array;
	AT: Int8Array;
	AC: Int8Array;
	AD: Int16Array;
	AW: Float32Array;
	shooter: number;
	kind: number;
	spot: [number, number];
	ast: number;
};
// (x y the way he is turned, over k, as the next two numbers of a row; and
// where the row goes on.)
const turned = (
	R: Float32Array,
	n: number,
	x: number,
	y: number,
	k: number,
	c: number,
	s: number,
): number => {
	R[n] = (x * c - y * s) / k;
	R[n + 1] = (x * s + y * c) / k;
	return n + 2;
};

// What the mover sees: his own features, the other nine's (in his frame: x the
// way he is going), and for each of them 1 a mate's, 0 not - one row of numbers,
// written into R from n on (its length: nets.ts moverRoom). Where it
// ends.
// (Written straight into the row the nets read, each number at its place: as
// lists grown a number at a time, they were a good part of all a part's staging
// made. And in three functions, not one: that one alone was .7 s of a computer's
// time to compile.)
export const moverFeats = (
	S: State,
	t: number,
	i: number,
	lags: number[],
	R: Float32Array,
	n: number,
): number => {
	const th = S.TH[t * 10 + i]!;
	const c = Math.cos(-th);
	const s = Math.sin(-th);
	let at = ownFeats(S, t, i, lags, R, n, c, s);
	at = planSeen(S, t, i, R, at, c, s);
	for (let j = 0; j < 10; j++) {
		if (j !== i) {
			at = otherSeen(S, t, i, j, R, at, c, s);
		}
	}
	for (let j = 0; j < 10; j++) {
		if (j !== i) {
			R[at++] = S.off[j] === S.off[i] ? 1 : 0;
		}
	}
	return at;
};
// (Himself: where he is and how he is going, the ball, what the offense knows,
// how he got there, his man, where he will be, the lines.)
const ownFeats = (
	S: State,
	t: number,
	i: number,
	lags: number[],
	R: Float32Array,
	from: number,
	c: number,
	s: number,
): number => {
	const { XY, V } = S;
	const me = (t * 10 + i) * 2;
	const px = XY[me]!;
	const py = XY[me + 1]!;
	const vx = V[me]!;
	const vy = V[me + 1]!;
	const was = (Math.max(t - 5, 0) * 10 + i) * 2;
	const bx = S.B[t * 3]!;
	const by = S.B[t * 3 + 1]!;
	const hold = S.HOLD[t]!;
	const o = S.off[i] ? 1 : 0;
	const ttr = Math.min(24, Math.max(-1, S.TTR[t]!));
	const rrx = RIM_X - px;
	const rry = RIM_Y - py;
	const th = S.TH[t * 10 + i]!;
	let n = from;
	R[n++] = px / 47;
	R[n++] = (py - 25) / 25;
	R[n++] = Math.cos(th);
	R[n++] = Math.sin(th);
	R[n++] = Math.hypot(vx, vy) / 20;
	n = turned(R, n, vx, vy, 20, c, s);
	n = turned(R, n, V[was]!, V[was + 1]!, 20, c, s);
	n = turned(R, n, rrx, rry, 30, c, s);
	R[n++] = Math.hypot(rrx, rry) / 30;
	R[n++] = o;
	R[n++] = S.posc[i]! / 2;
	R[n++] = hold === i ? 1 : 0;
	R[n++] = hold >= 0 && S.off[hold] === S.off[i] ? 1 : 0;
	R[n++] = hold < 0 ? 1 : 0;
	n = turned(R, n, bx - px, by - py, 30, c, s);
	R[n++] = S.B[t * 3 + 2]! / 10;
	n = turned(R, n, S.BV[t * 2]!, S.BV[t * 2 + 1]!, 30, c, s);
	{
		const h = (t * 10 + hold) * 2;
		const hx = hold >= 0 ? XY[h]! : bx;
		const hy = hold >= 0 ? XY[h + 1]! : by;
		n = turned(R, n, hx - px, hy - py, 30, c, s);
	}
	R[n++] = S.SC[t]! / 24;
	// (What only the offense knows: its next catch, the shot.)
	if (o) {
		const k = (t * 10 + i) * 3;
		const mi = S.NC[k]! >= 0;
		const isSh = S.shooter === i ? 1 : 0;
		const cx = mi ? S.NC[k + 1]! - px : 0;
		const cy = mi ? S.NC[k + 2]! - py : 0;
		const sx = S.spot[0] - px;
		const sy = S.spot[1] - py;
		R[n++] = mi ? 1 : 0;
		R[n++] = mi ? S.NC[k]! / 5 : 0;
		n = turned(R, n, cx, cy, 30, c, s);
		R[n++] = isSh;
		R[n++] = ttr / 10;
		n = turned(R, n, sx, sy, 30, c, s);
		for (let q = 0; q < 4; q++) {
			R[n++] = S.kind === q ? 1 : 0;
		}
		const [nx, ny] = need(sx, sy, Math.max(ttr, 0));
		n = turned(R, n, nx * isSh, ny * isSh, 20, c, s);
		const [ux, uy] = need(cx, cy, mi ? Math.max(S.NC[k]!, 0) : 0);
		n = turned(R, n, ux, uy, 20, c, s);
	} else {
		R.fill(0, n, n + OFF_KNOWS);
		n += OFF_KNOWS;
	}
	for (const L of lags) {
		const f = (Math.max(t - L, 0) * 10 + i) * 2;
		n = turned(R, n, XY[f]! - px, XY[f + 1]! - py, 10, c, s);
	}
	const mu = (t * 10 + S.MU[t * 10 + i]!) * 2;
	const mrx = XY[mu]! - px;
	const mry = XY[mu + 1]! - py;
	n = turned(R, n, mrx, mry, 30, c, s);
	R[n++] = Math.hypot(mrx, mry) / 30;
	n = turned(R, n, V[mu]!, V[mu + 1]!, 20, c, s);
	// Keyframes: where he will be at the next ball event (a hint).
	{
		const kf = ((t + S.TE[t]!) * 10 + i) * 2;
		const kdt = S.TE[t]! * 0.1;
		const kx = o ? S.KXY[kf]! - px : 0;
		const ky = o ? S.KXY[kf + 1]! - py : 0;
		R[n++] = (kdt / 5) * o;
		n = turned(R, n, kx, ky, 30, c, s);
		const [nx, ny] = need(kx, ky, kdt);
		n = turned(R, n, nx, ny, 20, c, s);
	}
	// The floor's lines.
	{
		const side = Math.min(py, 50 - py);
		const dy = Math.abs(py - 25);
		const dr = Math.hypot(px - RIM_X, py - RIM_Y);
		const corner = px < 14;
		const arc = corner ? dy - 22 : dr - 23.75;
		const sgn = py >= 25 ? 1 : -1;
		const dd = Math.max(dr, 1e-3);
		R[n++] = Math.min(15, Math.max(-15, arc)) / 5;
		R[n++] = Math.min(25, Math.max(0, side)) / 5;
		R[n++] = Math.min(50, Math.max(0, px)) / 5;
		R[n++] = Math.min(17, Math.max(-8, dy - 8)) / 5;
		n = turned(R, n, 0, sgn, 1, c, s);
		n = turned(
			R,
			n,
			corner ? 0 : (px - RIM_X) / dd,
			corner ? sgn : (py - RIM_Y) / dd,
			1,
			c,
			s,
		);
	}
	return n;
};
// (How many numbers what only the offense knows is.)
const OFF_KNOWS = 16;
// (The plans: the next screens of his, his ratings, the action he is in, his
// team's own way.)
const SA = 40;
const planSeen = (
	S: State,
	t: number,
	i: number,
	R: Float32Array,
	from: number,
	c: number,
	s: number,
): number => {
	const k = t * 10 + i;
	const px = S.XY[k * 2]!;
	const py = S.XY[k * 2 + 1]!;
	const o = S.off[i] ? 1 : 0;
	let n = from;
	// The screen plan (a hint, the offense's): the one he sets, the one for him.
	for (let q = 0; S.scr && q < 2; q++) {
		const XY = q === 0 ? S.SXY : S.UXY;
		const d = (q === 0 ? S.SDT : S.UDT)[k]!;
		const h = d >= 0 ? o : 0;
		const dx = h ? XY[k * 2]! - px : 0;
		const dy = h ? XY[k * 2 + 1]! - py : 0;
		R[n++] = h;
		R[n++] = h ? d / SA : 0;
		n = turned(R, n, dx, dy, 30, c, s);
		const [nx, ny] = need(dx, dy, h ? d * 0.1 : 0);
		n = turned(R, n, nx, ny, 20, c, s);
	}
	// His ratings.
	for (let q = 0; q < S.NR; q++) {
		R[n++] = S.RT[i * S.NR + q]!;
	}
	// The action plan: the offense knows its own; a defender sees one as it
	// comes (ACT_SEE).
	if (S.act) {
		const ty = S.AT[k]!;
		const sl = S.AS[k]!;
		const cv = S.AC[k]!;
		const ad = S.AD[k]!;
		const see = ty >= 0 && (o === 1 || ad <= ACT_SEE);
		R.fill(0, n, n + 16);
		if (see) {
			if (sl >= 0 && sl < 4) {
				R[n + sl] = 1;
			}
			if (ty < 7) {
				R[n + 4 + ty] = 1;
			}
			if (cv >= 0 && cv < 5) {
				R[n + 11 + cv] = 1;
			}
		}
		n += 16;
		R[n++] = see ? Math.min(6, Math.max(-1.5, ad * 0.1)) / 3 : 0;
		// (Where he is to be, and the pace that asks.)
		const hw = see && sl >= 0;
		const wx = hw ? S.AW[k * 2]! - px : 0;
		const wy = hw ? S.AW[k * 2 + 1]! - py : 0;
		const tw = (ad + 15) * 0.1;
		R[n++] = hw ? 1 : 0;
		n = turned(R, n, wx, wy, 30, c, s);
		const [nx, ny] = need(wx, wy, hw ? Math.max(tw, 0) : 0);
		n = turned(R, n, nx, ny, 20, c, s);
		R[n++] = hw ? Math.min(7.5, Math.max(-1, tw)) / 3 : 0;
	}
	// (His own team's way, with the ball.)
	for (let q = 0; q < S.TM.length; q++) {
		R[n++] = S.TM[q]! * o;
	}
	return n;
};
// (One of the other nine, j.)
const otherSeen = (
	S: State,
	t: number,
	i: number,
	j: number,
	R: Float32Array,
	from: number,
	c: number,
	s: number,
): number => {
	const { XY, V } = S;
	const px = XY[(t * 10 + i) * 2]!;
	const py = XY[(t * 10 + i) * 2 + 1]!;
	const kj = t * 10 + j;
	const ox = XY[kj * 2]!;
	const oy = XY[kj * 2 + 1]!;
	const was = (Math.max(t - 4, 0) * 10 + j) * 2;
	const o = S.off[i] ? 1 : 0;
	const sm = S.off[j] === S.off[i] ? 1 : 0;
	// (A mate, and they have the ball: he knows where he will be, too.)
	const km = S.off[j] && o ? 1 : 0;
	const rx = ox - px;
	const ry = oy - py;
	const mi = S.NC[kj * 3]! >= 0 ? o : 0;
	let n = from;
	n = turned(R, n, rx, ry, 30, c, s);
	R[n++] = Math.hypot(rx, ry) / 30;
	n = turned(R, n, V[kj * 2]!, V[kj * 2 + 1]!, 20, c, s);
	n = turned(R, n, V[was]!, V[was + 1]!, 20, c, s);
	R[n++] = sm;
	R[n++] = S.HOLD[t] === j ? 1 : 0;
	R[n++] = S.posc[j]! / 2;
	R[n++] = ox / 47;
	R[n++] = (oy - 25) / 25;
	R[n++] = S.shooter === j ? o : 0;
	R[n++] = mi;
	R[n++] = mi ? S.NC[kj * 3]! / 5 : 0;
	R[n++] = S.MU[t * 10 + i] === j ? 1 : 0;
	const dth = S.TH[kj]! - S.TH[t * 10 + i]!;
	R[n++] = Math.cos(dth);
	R[n++] = Math.sin(dth);
	const kf = ((t + S.TE[t]!) * 10 + j) * 2;
	const kx = S.KXY[kf]!;
	const ky = S.KXY[kf + 1]!;
	n = turned(R, n, (kx - px) * km, (ky - py) * km, 30, c, s);
	n = turned(R, n, (kx - ox) * km, (ky - oy) * km, 30, c, s);
	R[n++] = km;
	if (S.scr) {
		const sd = S.SDT[kj]!;
		const ud = S.UDT[kj]!;
		R[n++] = sd >= 0 ? km : 0;
		R[n++] = ud >= 0 ? km : 0;
		R[n++] = sd >= 0 ? (sd / SA) * km : 0;
		R[n++] = ud >= 0 ? (ud / SA) * km : 0;
	}
	for (let q = 0; q < S.NR; q++) {
		R[n++] = S.RT[j * S.NR + q]!;
	}
	// (His place in his action, as this man sees it; a mate's place to
	// be.)
	if (S.act) {
		const so = S.AS[kj]!;
		const vo = so >= 0 && (sm === 1 || S.AD[kj]! <= ACT_SEE);
		for (let q = 0; q < 4; q++) {
			R[n++] = vo && so === q ? 1 : 0;
		}
		const mw = so >= 0 && sm === 1;
		n = turned(
			R,
			n,
			mw ? S.AW[kj * 2]! - px : 0,
			mw ? S.AW[kj * 2 + 1]! - py : 0,
			30,
			c,
			s,
		);
	}
	return n;
};

// What the planner and the formation see at a catch (the man with the
// ball's context, and each of his four mates).
export const planFeats = (
	xy: Float32Array,
	v: Float32Array,
	off: boolean[],
	posc: number[],
	holder: number,
	shooter: number,
	ast: number,
	spot: [number, number],
	kind: number,
	ttr: number,
	sc: number,
	npass: number,
	tin: number,
): { ctx: Float32Array; per: Float32Array; mates: number[] } => {
	const O = off.flatMap((x, i) => (x ? [i] : []));
	const Dd = off.flatMap((x, i) => (x ? [] : [i]));
	const px = xy[2 * holder]!;
	const py = xy[2 * holder + 1]!;
	const mates = O.filter((j) => j !== holder);
	const dd = Dd.map((d) => Math.hypot(xy[2 * d]! - px, xy[2 * d + 1]! - py));
	const order = [...Dd.keys()].sort((a, b) => dd[a]! - dd[b]!);
	const ctx: number[] = [
		px / 47,
		(py - 25) / 25,
		v[2 * holder]! / 20,
		v[2 * holder + 1]! / 20,
		Math.hypot(px - RIM_X, py - RIM_Y) / 30,
		(spot[0] - px) / 30,
		(spot[1] - py) / 30,
		holder === shooter ? 1 : 0,
		ast >= 0 ? 1 : 0,
		posc[holder]! / 2,
		Math.min(ttr, 24) / 10,
		sc / 24,
		npass / 4,
		Math.min(tin, 24) / 10,
		dd[order[0]!]! / 10,
	];
	for (let k = 0; k < 4; k++) {
		ctx.push(kind === k ? 1 : 0);
	}
	for (const k of order) {
		const d = Dd[k]!;
		ctx.push(
			(xy[2 * d]! - px) / 30,
			(xy[2 * d + 1]! - py) / 30,
			v[2 * d]! / 20,
			v[2 * d + 1]! / 20,
		);
	}
	const per: number[] = [];
	for (const j of mates) {
		const qx = xy[2 * j]!;
		const qy = xy[2 * j + 1]!;
		let k = 0;
		let nk = Infinity;
		let lane = Infinity;
		const sx = qx - px;
		const sy = qy - py;
		const L2 = Math.max(sx * sx + sy * sy, 1e-6);
		for (const [a, d] of Dd.entries()) {
			const dx = xy[2 * d]!;
			const dy = xy[2 * d + 1]!;
			const nd = Math.hypot(dx - qx, dy - qy);
			if (nd < nk) {
				nk = nd;
				k = a;
			}
			const u = Math.min(
				1,
				Math.max(0, ((dx - px) * sx + (dy - py) * sy) / L2),
			);
			lane = Math.min(lane, Math.hypot(dx - (px + u * sx), dy - (py + u * sy)));
		}
		const dk = Dd[k]!;
		per.push(
			sx / 30,
			sy / 30,
			qx / 47,
			(qy - 25) / 25,
			v[2 * j]! / 20,
			v[2 * j + 1]! / 20,
			j === shooter ? 1 : 0,
			j === ast ? 1 : 0,
			posc[j]! / 2,
			nk / 10,
			(xy[2 * dk]! - qx) / 10,
			(xy[2 * dk + 1]! - qy) / 10,
			lane / 10,
			Math.hypot(qx - RIM_X, qy - RIM_Y) / 30,
			Math.hypot(qx - spot[0], qy - spot[1]) / 30,
			(spot[0] - qx) / 30,
			(spot[1] - qy) / 30,
		);
	}
	return { ctx: new Float32Array(ctx), per: new Float32Array(per), mates };
};

// What the screen plan sees beyond the planner's: how long till the ball
// moves on and whether it is the shot, the screens so far (the possession's,
// this touch's), the man guarding the ball; for each mate, whether he catches
// it next and where that defender is from him.
export const screenFeats = (
	xy: Float32Array,
	off: boolean[],
	holder: number,
	mates: number[],
	nxt: number,
	left: number,
	nP: number,
	nT: number,
): { ctx: number[]; per: number[][] } => {
	const px = xy[2 * holder]!;
	const py = xy[2 * holder + 1]!;
	let g = -1;
	let gd = Infinity;
	for (let d = 0; d < 10; d++) {
		if (!off[d]) {
			const e = Math.hypot(xy[2 * d]! - px, xy[2 * d + 1]! - py);
			if (e < gd) {
				gd = e;
				g = d;
			}
		}
	}
	const gx = xy[2 * g]!;
	const gy = xy[2 * g + 1]!;
	return {
		ctx: [
			Math.min(left, 12) / 5,
			nxt < 0 ? 1 : 0,
			nP / 2,
			nT / 2,
			(gx - px) / 10,
			(gy - py) / 10,
		],
		per: mates.map((j) => {
			const qx = xy[2 * j]!;
			const qy = xy[2 * j + 1]!;
			return [
				j === nxt ? 1 : 0,
				(gx - qx) / 30,
				(gy - qy) / 30,
				Math.hypot(gx - qx, gy - qy) / 30,
			];
		}),
	};
};

// The mates (not the man with it) an action planner option puts in its
// action: 1-3 his own (drive, post, iso); 4 + 3k + o mate k's ball screen,
// handoff or cut; 16 + 3k + j' mate k's off-ball screen for mate j (j' = j,
// less one past k).
export const actionMen = (y: number, mates: number[]): number[] => {
	if (y < 4) {
		return [];
	}
	if (y < 16) {
		return [mates[Math.floor((y - 4) / 3)]!];
	}
	const k = Math.floor((y - 16) / 3);
	const j = (y - 16) % 3;
	return [mates[j >= k ? j + 1 : j]!, mates[k]!];
};

// Plays the possession. Frames from the start to the release, every 0.1 s.
// WHAT EACH MOVE COMES TO, for the man choosing (see playLearned): his
// net's say on each, and every count against it - all he is to keep to
// this tenth, as playLearned has it. (Its own function, of the module, not
// one made for each man each tenth: compiled once and at its quickest.)
type Scoring = {
	sums: MoveSums;
	K: number;
	l: Float32Array;
	lg: Float32Array;
	temp: number;
	C4: Float32Array;
	accelSig: number;
	ux: number;
	uy: number;
	accelFree: number;
	accelVar2: number;
	goR: number;
	goW: number;
	canR: number;
	seW: number;
	seOn: number;
	lnR: number;
	// (The way he goes on, round the bend he is in: steady.ts roundWith.)
	arX: number;
	arY: number;
	cH: number;
	cX: number;
	cY: number;
	cA: number;
	cB: number;
	cW: number;
	rdOn: boolean;
	rdX: number;
	rdY: number;
	rdA: number;
	rdB: number;
	rdW: number;
	hfOn: boolean;
	hfX: number;
	hfY: number;
	hfR: number;
	hpW: number;
	plOn: boolean;
	plX: number;
	plY: number;
	plR: number;
	plW: number;
	dpX: number;
	dpY: number;
	legs: number;
	gVar2: number;
	x0: number;
	y0: number;
	c: number;
	s: number;
	lineOn: boolean;
	AHEAD: number;
	lX: number;
	lY: number;
	lA: number;
	lB: number;
	lnW: number;
	rnOn: boolean;
	rnX: number;
	rnY: number;
	rnCos: number;
	rnSin: number;
	rnW: number;
	flOn: boolean;
	flCos: number;
	flSin: number;
	// (The screen set on him: over it or under it, and where it is.)
	sdOn: boolean;
	sdR: number;
	sdA: number;
	sdB: number;
	sdW: number;
	usOn: boolean;
	usA: number;
	usB: number;
	usW: number;
	// (Which way by a screen: the way to its screener, or off it to the rim, in
	// his frame, and the least and most of the cos of the angle off it.)
	uiW: number;
	uiX: number;
	uiY: number;
	uiA: number;
	uiB: number;
	// (The man with it, where his next step has him: nextStep.ts.)
	stW: number;
	stX: number;
	stY: number;
	// (Coming off a screen off the ball: his place as it starts, how near he
	// is to be to it, by which tenth of the move, how hard.)
	ofOn: boolean;
	ofX: number;
	ofY: number;
	ofB: number;
	ofD: number;
	ofA: number;
	ofW: number;
	// (How hard he is kept to where the plan has him.)
	wpW: number;
	olO: number;
	olD: number;
	OL: typeof OPEN_LANE;
	laneOff: (x: number, y: number) => number;
	beatM: number;
	shooter: number;
	i: number;
	rel: number;
	t: number;
	wayAt: (j: number, f: number, c: 0 | 1) => number;
	inWay: (px: number, py: number, mx: number, my: number) => number;
	beatRk: number;
	beatTab: number[][];
	beatW: number;
	pullOn: boolean;
	outOf: (x: number, y: number) => number;
	pullR: number;
	pullTab: number[][] | undefined;
	pullW: number;
	keepW: number;
	gap: number;
	bodyVar2: number;
	ballGap: number;
	ballVar2: number;
	sdi: number;
	sSet: boolean;
	sStill: number;
	sOff: number;
	sgx: number;
	sgy: number;
	// (Holding it: the hip of the man it is on, where he is by then.)
	sHip: boolean;
	sHx: number;
	sHy: number;
	screenVar2: number;
	sLeft: number;
	sPace: number;
	// (Coming to a ball screen the plan made: this near its spot by then,
	// ft - see screenCome.ts.)
	wkOn: boolean;
	wkA: number;
	wkB: number;
	wkW: number;
	// (The action plan's place for him, if it gave him one: tenths of this
	// move to it (0 none), the time left from there, where, and the pace
	// it asks of him, ft/s.)
	wpN: number;
	wpLeft: number;
	wpPace: number;
	wpAbout: number;
	wpX: number;
	wpY: number;
	kpN: number;
	kpX: number;
	kpY: number;
	kpW: number;
	cfg: Nets["settings"];
	goal: [number, number] | undefined;
	edge: boolean;
	brake: number;
	dueD: number;
	dueAt: number;
	far: boolean;
	farAt: (tau: number) => number;
	settle: number;
	inside: boolean;
	IN: number[] | undefined;
	tenthOf: (row: number[], tau: number) => number;
	left: number;
	rSpot: number;
	drive: boolean;
	driveAt: (tau: number) => number;
	spotOff: (x: number, y: number) => number;
	// (Just caught it: tenths of this move held to his NBA pace (0 none),
	// the most for each, ft/s, and how hard - see catchPace.ts.)
	paceN: number;
	paceBy: Float64Array;
	paceW: number;
};
// (A man's run off a screen off the ball: whose, when it starts, where he is
// to be off it, and how far that is from his screener.)
type OffRun = {
	sc: {
		s: number;
		g: number;
		end: number;
		on?: number;
		spot?: [number, number];
	};
	at: number;
	x: number;
	y: number;
	far: number;
	// (His draws for his place beside the screener as it starts, and the
	// side of him he comes by on - 0 not known yet.)
	along: number;
	across: number;
	side: number;
	// (And his own man's, for his place by the screener then.)
	manAlong: number;
	manAcross: number;
	// (He is off it.)
	goes?: boolean;
};
// (The rows scoreMoves works out once a call, at least as long as it asks
// for. Not cleared between calls: each tenth of a row it reads, it has
// written that call first.)
let scoreRows: Float64Array[] = [];
const rowsFor = (n: number): Float64Array[] => {
	if (scoreRows.length === 0 || scoreRows[0]!.length < n) {
		scoreRows = Array.from({ length: 5 }, () => new Float64Array(n));
	}
	return scoreRows;
};
// (How likely he makes a move, in the log a foot of it, a share more of his
// pace: such that what he covers, playing on from it, is that much more.)
const LEGS_W = 14;
// EACH MOVE HE MIGHT MAKE, SCORED: what the nets make of it, then each thing
// asked of it taken off in turn, over all K of them at a time. Each thing its
// own function, one after the other in a set order, not all in one great loop:
// that one was compiled all over again, half a second each time on a computer,
// for every one of these that came up late, as each does in a new builder.
// What the nets make of each move, and the men round him (`pairs`).
const scoreNet = (m: Scoring): void => {
	m.sums.net(m.lg, m.temp);
};
// (A move as he sees it: from where he is, no way turned.)
const HIS_FRAME: Frame = { x0: 0, y0: 0, c: 1, s: 0 };
const scoreAccel = (m: Scoring): void => {
	// (Pace changed in the tenth, ft/s, each second: off by e
	// ft in 0.1 s is a change of 10e ft/s, over 0.1 s.)
	const { ux, uy, accelFree, accelVar2 } = m;
	const free = accelFree / 100;
	m.sums.band(1, HIS_FRAME, ux, uy, -Infinity, free, 1e4, accelVar2);
};
// (No farther from where going on as he is has him than his share of NBA men:
// goOn.ts.)
const scoreGoOn = (m: Scoring): void => {
	const n = m.AHEAD;
	const { ux, uy, goR, goW, gVar2 } = m;
	m.sums.band(n, HIS_FRAME, n * ux, n * uy, -Infinity, goR, goW, gVar2);
};
// (And the farther from there the less: steady.ts.)
const scoreSteady = (m: Scoring): void => {
	const n = m.AHEAD;
	const on = n * m.seOn;
	m.sums.band(
		n,
		HIS_FRAME,
		on * m.arX,
		on * m.arY,
		-Infinity,
		0,
		m.seW,
		m.gVar2,
	);
};
// (And off the line he runs on, how far to either side of it.)
const scoreKeepsLine = (m: Scoring): void => {
	const { K, l, C4, lnR } = m;
	const pace = Math.sqrt(m.arX * m.arX + m.arY * m.arY);
	const x = m.arX / pace;
	const y = m.arY / pace;
	const w = lnR / m.gVar2;
	for (let k = 0, at = 2 * (m.AHEAD - 1); k < K; k++, at += 8) {
		const off = C4[at + 1]! * x - C4[at]! * y;
		l[k]! -= w * off * off;
	}
};
// (AS HE CAN DO IT: a man on offense is asked to be no farther from where going
// on as he is has him than his draw of goOn.ts allows. Asked for more - a place
// he should have been at by now, a way he should be on - he was kept from it by
// scoreGoOn alone, and what asked it was as strong or many times stronger: so
// he lurched, over 12 ft/s/s 11.6% of the time off the ball where NBA mates did
// 7.0, over 17 3.8% to 1.4. Now the most of it he can do is all of it, and the
// rest is asked again as he next looks. With no more than this 8.5 and 2.2.
// (KEEPING OFF somebody is not put off so - no nearer than `a`: put off, he was
// up on the man with the ball, two of them within 12 ft of it 5.4% of the time
// and not 3.7, NBA 3.3.))
const askedOf = (
	m: Scoring,
	n: number,
	x: number,
	y: number,
	a: number,
	b: number,
	w: number,
): void => {
	if (m.canR < Infinity) {
		const far = Math.hypot(
			m.x0 + n * (m.ux * m.c - m.uy * m.s) - x,
			m.y0 + n * (m.ux * m.s + m.uy * m.c) - y,
		);
		const r = (m.canR * n * n) / (m.AHEAD * m.AHEAD);
		b = Math.max(b, far - r);
	}
	m.sums.band(n, m, x, y, a, b, w, m.gVar2);
};
const scoreCushion = (m: Scoring): void => {
	askedOf(m, m.cH, m.cX, m.cY, m.cA, m.cB, m.cW);
};
const scoreHelpOff = (m: Scoring): void => {
	// (And no nearer the man with it than his share of NBA help.)
	m.sums.band(m.AHEAD, m, m.hfX, m.hfY, m.hfR, Infinity, m.hpW, m.gVar2);
};
const scorePlace = (m: Scoring): void => {
	// (And no farther out of his place off the ball than his share of
	// NBA defenders.)
	m.sums.band(m.AHEAD, m, m.plX, m.plY, -Infinity, m.plR, m.plW, m.gVar2);
};
const scoreDepth = (m: Scoring): void => {
	// (And sinking toward the rim no more than they did: so much against each
	// foot of it. (dpX, dpY) is that way, by how much, in the moves' frame.)
	m.sums.lean(m.AHEAD, m.dpX, m.dpY);
};
const scoreLegs = (m: Scoring): void => {
	// (And as hard as a man like him goes when the play does not need him: so
	// much for each foot it takes him, or against it. See ../legs.ts.)
	m.sums.legs(m.legs);
};
const scoreLine = (m: Scoring): void => {
	const { K, l, C4, gVar2, x0, y0, c, s, AHEAD, lX, lY, lA, lB, lnW } = m;
	for (let k = 0; k < K; k++) {
		const mx = C4[k * 8 + 2 * (AHEAD - 1)]!;
		const my = C4[k * 8 + 2 * (AHEAD - 1) + 1]!;
		const px = x0 + mx * c - my * s;
		const py = y0 + mx * s + my * c;
		let e = offLine(px, py, lX, lY, RIM_X, RIM_Y);
		if (!Number.isFinite(e)) {
			// (Level with him or behind: off it by as far as he is
			// from him.)
			e = Math.sqrt((px - lX) * (px - lX) + (py - lY) * (py - lY));
		}
		const miss = Math.max(0, e - lB, lA - e);
		l[k] = l[k]! - (lnW * miss * miss) / gVar2;
	}
};
const scoreRunIn = (m: Scoring): void => {
	const { K, l, C4, gVar2, x0, y0, c, s, AHEAD, rnX, rnY, rnCos, rnSin, rnW } =
		m;
	for (let k = 0; k < K; k++) {
		// (Off his share of the way in by as far as he is from the
		// nearest spot within it.)
		const mx = C4[k * 8 + 2 * (AHEAD - 1)]!;
		const my = C4[k * 8 + 2 * (AHEAD - 1) + 1]!;
		const bx = x0 + mx * c - my * s - rnX;
		const by = y0 + mx * s + my * c - rnY;
		const ax = RIM_X - rnX;
		const ay = RIM_Y - rnY;
		const ab = Math.sqrt((ax * ax + ay * ay) * (bx * bx + by * by));
		if (ab > 1e-9) {
			const cosT = (ax * bx + ay * by) / ab;
			if (cosT < rnCos) {
				const sinT = Math.abs(ax * by - ay * bx) / ab;
				const b = Math.sqrt(bx * bx + by * by);
				// (sin and cos of how much further round he is.)
				const sinO = sinT * rnCos - cosT * rnSin;
				const cosO = cosT * rnCos + sinT * rnSin;
				const miss = cosO > 0 ? b * sinO : b;
				l[k] = l[k]! - (rnW * miss * miss) / gVar2;
			}
		}
	}
};
const scoreRunRound = (m: Scoring): void => {
	const { K, l, C4, gVar2, x0, y0, c, s, AHEAD, rnX, rnY, rnW, flCos, flSin } =
		m;
	for (let k = 0; k < K; k++) {
		// (And no nearer the way in than his share of NBA men a screen
		// was set on: off it by as far as he is from the nearest spot
		// round enough.)
		const mx = C4[k * 8 + 2 * (AHEAD - 1)]!;
		const my = C4[k * 8 + 2 * (AHEAD - 1) + 1]!;
		const bx = x0 + mx * c - my * s - rnX;
		const by = y0 + mx * s + my * c - rnY;
		const ax = RIM_X - rnX;
		const ay = RIM_Y - rnY;
		const ab = Math.sqrt((ax * ax + ay * ay) * (bx * bx + by * by));
		if (ab > 1e-9) {
			const cosT = (ax * bx + ay * by) / ab;
			if (cosT > flCos) {
				const sinT = Math.abs(ax * by - ay * bx) / ab;
				const b = Math.sqrt(bx * bx + by * by);
				// (sin and cos of how far short of round enough he is.)
				const sinO = flSin * cosT - flCos * sinT;
				const cosO = flCos * cosT + flSin * sinT;
				const miss = cosO > 0 ? b * sinO : b;
				l[k] = l[k]! - (rnW * miss * miss) / gVar2;
			}
		}
	}
};
const scoreScreenSide = (m: Scoring): void => {
	// (As far past the screener at the end of the move as an NBA man going his
	// way was: that much nearer the rim.)
	const { AHEAD, sdR, sdA, sdB, sdW, gVar2 } = m;
	m.sums.band(AHEAD, m, RIM_X, RIM_Y, sdR - sdB, sdR - sdA, sdW, gVar2);
};
const scoreOpenLane = (m: Scoring): void => {
	const { K, l, C4, gVar2, x0, y0, c, s, olD, OL, laneOff } = m;
	for (let k = 0; k < K; k++) {
		const mx = C4[k * 8 + 2 * (olD - 1)]!;
		const my = C4[k * 8 + 2 * (olD - 1) + 1]!;
		const miss = Math.max(
			0,
			OL.ft - laneOff(x0 + mx * c - my * s, y0 + mx * s + my * c),
		);
		l[k] = l[k]! - (OL.w * miss * miss) / gVar2;
	}
};
const scoreBeat = (m: Scoring): void => {
	const {
		K,
		l,
		C4,
		gVar2,
		x0,
		y0,
		c,
		s,
		AHEAD,
		shooter,
		i,
		rel,
		t,
		wayAt,
		inWay,
		beatM,
		beatRk,
		beatTab,
		beatW,
	} = m;
	const beatN = Math.min(AHEAD, rel - t);
	const beatO = i === shooter ? beatM : shooter;
	const rows = rowsFor(AHEAD + 1);
	const beatOx = rows[0]!;
	const beatOy = rows[1]!;
	const beatBy = rows[2]!;
	for (let d = 1; d <= beatN; d++) {
		beatOx[d] = wayAt(beatO, t + d, 0);
		beatOy[d] = wayAt(beatO, t + d, 1);
		beatBy[d] = beatAt((rel - t - d) / 10, beatRk, beatTab);
	}
	for (let k = 0; k < K; k++) {
		// (Him no more in his man's way than his place allows,
		// each tenth of the move - nor the man, going, more in
		// his: the man in front is gone by, and chases.)
		let over = 0;
		for (let d = 1; d <= beatN; d++) {
			const bx = C4[k * 8 + 2 * (d - 1)]!;
			const by = C4[k * 8 + 2 * (d - 1) + 1]!;
			const qx = x0 + bx * c - by * s;
			const qy = y0 + bx * s + by * c;
			const ox = beatOx[d]!;
			const oy = beatOy[d]!;
			over = Math.max(
				over,
				(i === shooter ? inWay(qx, qy, ox, oy) : inWay(ox, oy, qx, qy)) -
					beatBy[d]!,
			);
		}
		if (over > 0) {
			l[k] = l[k]! - (beatW * over * over) / gVar2;
		}
	}
};
const scorePull = (m: Scoring): void => {
	const {
		K,
		l,
		C4,
		gVar2,
		x0,
		y0,
		c,
		s,
		AHEAD,
		rel,
		t,
		outOf,
		pullR,
		pullTab,
		pullW,
	} = m;
	const pullN = Math.min(AHEAD, rel - t);
	const pullBy = rowsFor(AHEAD + 1)[3]!;
	for (let d = 1; d <= pullN; d++) {
		pullBy[d] = beatAt((rel - t - d) / 10, pullR, pullTab);
	}
	for (let k = 0; k < K; k++) {
		// (Each tenth of the move, no farther out than his place
		// among them allows then.)
		let over = 0;
		for (let d = 1; d <= pullN; d++) {
			const bx = C4[k * 8 + 2 * (d - 1)]!;
			const by = C4[k * 8 + 2 * (d - 1) + 1]!;
			over = Math.max(
				over,
				outOf(x0 + bx * c - by * s, y0 + bx * s + by * c) - pullBy[d]!,
			);
		}
		if (over > 0) {
			l[k] = l[k]! - (pullW * over * over) / gVar2;
		}
	}
};
const scoreUsing = (m: Scoring): void => {
	// (Covering as much ground as his draw among NBA men using a
	// screen there did, and no more.)
	m.sums.band(m.AHEAD, HIS_FRAME, 0, 0, m.usA, m.usB, m.usW, m.gVar2);
};
// (By a screen, going at its screener, or off it in, by as much of his ground
// as his draw.)
const scoreGoingIn = (m: Scoring): void => {
	const { K, l, C4, gVar2, AHEAD, uiW, uiX, uiY, uiA, uiB } = m;
	for (let k = 0; k < K; k++) {
		const mx = C4[k * 8 + 2 * (AHEAD - 1)]!;
		const my = C4[k * 8 + 2 * (AHEAD - 1) + 1]!;
		const e = Math.sqrt(mx * mx + my * my);
		const into = mx * uiX + my * uiY;
		const off = Math.max(0, into - e * uiB, e * uiA - into);
		l[k] = l[k]! - (uiW * off * off) / gVar2;
	}
};
// (Where his own next step has him: nextStep.ts.)
const scoreStep = (m: Scoring): void => {
	m.sums.band(STEP_ON, m, m.stX, m.stY, -Infinity, STEP_NEAR, m.stW, m.gVar2);
};
const scoreOffScreen = (m: Scoring): void => {
	// (Coming to his place beside the screener, as near it by then as
	// his draw.)
	askedOf(m, m.ofD, m.ofX, m.ofY, m.ofA, m.ofB, m.ofW);
};
// (As far as he is held to where he is, and out of the men and the ball's
// way.)
const scoreNear = (m: Scoring): void => {
	m.sums.near(m.keepW, m.gVar2, m.gap, m.bodyVar2, m.ballGap, m.ballVar2);
};
const scoreScreenHeld = (m: Scoring): void => {
	const {
		K,
		l,
		C4,
		x0,
		y0,
		c,
		s,
		sStill,
		sgx,
		sgy,
		sHip,
		sHx,
		sHy,
		screenVar2,
	} = m;
	for (let k = 0; k < K; k++) {
		// (On it, each tenth he holds it: within its hold - and at the
		// end of it, on the hip of the man it is on.)
		let miss = 0;
		for (let d = 1; d <= sStill; d++) {
			const mx = C4[k * 8 + 2 * (d - 1)]!;
			const my = C4[k * 8 + 2 * (d - 1) + 1]!;
			miss = Math.max(
				miss,
				Math.hypot(x0 + mx * c - my * s - sgx, y0 + mx * s + my * c - sgy) -
					SCREEN_HOLD,
			);
		}
		l[k] = l[k]! - (miss * miss) / screenVar2;
		if (sHip) {
			const mx = C4[k * 8 + 2 * (sStill - 1)]!;
			const my = C4[k * 8 + 2 * (sStill - 1) + 1]!;
			const e = Math.max(
				0,
				Math.hypot(x0 + mx * c - my * s - sHx, y0 + mx * s + my * c - sHy) -
					SCREEN_SPOT.r,
			);
			l[k] = l[k]! - (e * e) / screenVar2;
		}
	}
};
const scoreScreenDue = (m: Scoring): void => {
	const {
		K,
		l,
		C4,
		x0,
		y0,
		c,
		s,
		sdi,
		sStill,
		sOff,
		sgx,
		sgy,
		screenVar2,
		sLeft,
		sPace,
	} = m;
	for (let k = 0; k < K; k++) {
		// (There as it starts - and stood there the rest of the
		// move.)
		const ax = C4[k * 8 + 2 * (sdi - 1)]!;
		const ay = C4[k * 8 + 2 * (sdi - 1) + 1]!;
		let still = 0;
		for (let d = sdi + 1; d <= sStill; d++) {
			still = Math.max(
				still,
				Math.hypot(
					C4[k * 8 + 2 * (d - 1)]! - ax,
					C4[k * 8 + 2 * (d - 1) + 1]! - ay,
				),
			);
		}
		l[k] = l[k]! - (still * still) / screenVar2;
		const mx = C4[k * 8 + 2 * (sdi - 1)]!;
		const my = C4[k * 8 + 2 * (sdi - 1) + 1]!;
		const miss = Math.max(
			0,
			Math.hypot(x0 + mx * c - my * s - sgx, y0 + mx * s + my * c - sgy) -
				sOff -
				sPace * sLeft,
		);
		l[k] = l[k]! - (miss * miss) / screenVar2;
	}
};
// (Or as near its spot by then as his draw among NBA men coming to one.)
const scoreScreenWalk = (m: Scoring): void => {
	askedOf(m, m.sdi, m.sgx, m.sgy, m.wkA, m.wkB, m.wkW);
};
const scorePace = (m: Scoring): void => {
	const { K, l, C4, gVar2, paceN, paceBy, paceW } = m;
	for (let k = 0; k < K; k++) {
		// (Each tenth of it no faster than his NBA pace then allows.)
		let over = 0;
		let qx = 0;
		let qy = 0;
		for (let d = 1; d <= paceN; d++) {
			const ax = C4[k * 8 + 2 * (d - 1)]!;
			const ay = C4[k * 8 + 2 * (d - 1) + 1]!;
			const dx = ax - qx;
			const dy = ay - qy;
			over = Math.max(over, Math.sqrt(dx * dx + dy * dy) * 10 - paceBy[d]!);
			qx = ax;
			qy = ay;
		}
		if (over > 0) {
			l[k] = l[k]! - (paceW * over * over) / gVar2;
		}
	}
};
const scoreDueSpot = (m: Scoring): void => {
	// (On his way there by then, at the pace it asks: a place he is
	// due at, as a catch is - not left to a sprint at the end.)
	const by = m.wpPace * m.wpLeft + m.wpAbout;
	askedOf(m, m.wpN, m.wpX, m.wpY, -Infinity, by, m.wpW);
};
const scoreBrake = (m: Scoring): void => {
	const {
		K,
		l,
		C4,
		gVar2,
		x0,
		y0,
		c,
		s,
		AHEAD,
		t,
		cfg,
		goal,
		brake,
		dueD,
		dueAt,
		far,
		farAt,
	} = m;
	if (!goal) {
		return;
	}
	const brakeBy = rowsFor(Math.max(AHEAD, dueD) + 1)[4]!;
	for (let d = 1; d <= dueD; d++) {
		const tau = (dueAt - t - d) / 10;
		brakeBy[d] = Math.min(cfg.vmax * tau, far ? farAt(tau) : Infinity);
	}
	for (let k = 0; k < K; k++) {
		// (Going as the move leaves him each tenth, can he still
		// brake, turn if he must, and be stood at it on time? A man
		// going in at the rim at a run with a second left cannot.
		// On top of getting there at all, below.)
		let miss = 0;
		let qx = x0;
		let qy = y0;
		for (let d = 1; d <= dueD; d++) {
			const gx = C4[k * 8 + 2 * (d - 1)]!;
			const gy = C4[k * 8 + 2 * (d - 1) + 1]!;
			const px2 = x0 + gx * c - gy * s;
			const py2 = y0 + gx * s + gy * c;
			const vx2 = (px2 - qx) * 10;
			const vy2 = (py2 - qy) * 10;
			qx = px2;
			qy = py2;
			const tau = (dueAt - t - d) / 10;
			const reach =
				(brake * brake * tau * tau - vx2 * vx2 - vy2 * vy2) / (4 * brake);
			const ex = px2 + (vx2 * tau) / 2 - goal[0];
			const ey = py2 + (vy2 * tau) / 2 - goal[1];
			miss = Math.max(
				miss,
				Math.sqrt(ex * ex + ey * ey) - Math.min(reach, brakeBy[d]!),
			);
		}
		l[k] = l[k]! - (SHOT_TURN_W * miss * miss) / gVar2;
	}
};
// (Where he is due on the move, his shot at the rim or a catch: going on just
// as the move leaves him, no farther from it by then than he can turn in the
// time.)
const scoreTurn = (m: Scoring): void => {
	const { K, l, C4, gVar2, x0, y0, c, s, goal, dueD, left, far } = m;
	if (!goal) {
		return;
	}
	const by = ((far ? SHOT_TURN : CATCH_TURN) * left * left) / 2;
	const w = far ? SHOT_TURN_W : CATCH_TURN_W;
	const on = 10 * left;
	for (let k = 0; k < K; k++) {
		const gx = C4[k * 8 + 2 * (dueD - 1)]!;
		const gy = C4[k * 8 + 2 * (dueD - 1) + 1]!;
		const hx = dueD > 1 ? C4[k * 8 + 2 * (dueD - 2)]! : 0;
		const hy = dueD > 1 ? C4[k * 8 + 2 * (dueD - 2) + 1]! : 0;
		const mx = gx + (gx - hx) * on;
		const my = gy + (gy - hy) * on;
		const ex = x0 + mx * c - my * s - goal[0];
		const ey = y0 + mx * s + my * c - goal[1];
		const miss = Math.sqrt(ex * ex + ey * ey) - by;
		if (miss > 0) {
			l[k] = l[k]! - (w * miss * miss) / gVar2;
		}
	}
};
const scoreSettle = (m: Scoring): void => {
	const { gVar2, t, cfg, goal, dueD, dueAt, settle } = m;
	if (!goal) {
		return;
	}
	const reach = rowsFor(dueD + 1)[4]!;
	for (let d = 1; d <= dueD; d++) {
		const tau = (dueAt - t - d) / 10;
		reach[d] =
			tau <= cfg.vmax / settle
				? (settle * tau * tau) / 2
				: cfg.vmax * tau - (cfg.vmax * cfg.vmax) / (2 * settle);
	}
	m.sums.within(dueD, m, goal[0], goal[1], reach, gVar2);
};
const scoreThere = (m: Scoring): void => {
	const {
		K,
		l,
		C4,
		gVar2,
		x0,
		y0,
		c,
		s,
		cfg,
		goal,
		dueD,
		inside,
		IN,
		tenthOf,
		left,
		rSpot,
		drive,
		driveAt,
		spotOff,
	} = m;
	if (!goal) {
		return;
	}
	const inBelow = inside ? tenthOf(IN!, Math.max(left, 0)) : 0;
	const driveNear = drive ? driveAt(Math.max(left, 0)) : 0;
	// (Getting there at all, at a top pace.)
	for (let k = 0; (inside || drive) && k < K; k++) {
		const gx = C4[k * 8 + 2 * (dueD - 1)]!;
		const gy = C4[k * 8 + 2 * (dueD - 1) + 1]!;
		const atX = x0 + gx * c - gy * s;
		const atY = y0 + gx * s + gy * c;
		if (inside) {
			const below = inBelow - (Math.hypot(atX - RIM_X, atY - RIM_Y) - rSpot);
			if (below > 0) {
				l[k] = l[k]! - ((cfg.spotInW ?? 1) * below * below) / gVar2;
			}
		}
		if (drive) {
			const near = driveNear - spotOff(atX, atY);
			if (near > 0) {
				l[k] = l[k]! - ((cfg.driveW ?? 1) * near * near) / gVar2;
			}
		}
	}
	const by = cfg.vmax * Math.max(left, 0);
	m.sums.band(dueD, m, goal[0], goal[1], -Infinity, by, 1, gVar2);
};
// ON THE FLOOR, AND ABLE TO STAY ON IT. A move ends on the floor with ground
// left to stop in: what a man in a hurry stops in from the pace he ends it at
// (GO_ON_STOP; ft, by his pace squared in ft a tenth). Held to where it ended
// alone, a man running at the line ended one move just inside it and had no
// next one but over it - the quicker the handlers off a ball screen, the more
// of them (a man 1.5 ft out or more in 2.8 plays in 100, 1.7 with this; 2,628
// replayed).
const STOP_FT = 100 / (2 * GO_ON_STOP);
const scoreInBounds = (m: Scoring): void => {
	m.sums.bounds(m, STOP_FT);
};
const scoreMoves = (m: Scoring): void => {
	const { i, shooter, sdi, goal } = m;
	scoreNet(m);
	if (m.accelSig > 0) {
		scoreAccel(m);
	}
	if (m.goW > 0) {
		scoreGoOn(m);
	}
	if (m.seW > 0) {
		scoreSteady(m);
	}
	if (m.lnR > 0) {
		scoreKeepsLine(m);
	}
	if (m.cH > 0) {
		scoreCushion(m);
	}
	if (m.rdOn) {
		// (Off a spot so far off round that way that how far it is is how far he
		// goes: roundRim.ts.)
		askedOf(m, m.AHEAD, m.rdX, m.rdY, m.rdA, m.rdB, m.rdW);
	}
	if (m.hfOn) {
		scoreHelpOff(m);
	}
	if (m.plOn) {
		scorePlace(m);
	}
	if (m.dpX !== 0 || m.dpY !== 0) {
		scoreDepth(m);
	}
	if (m.legs !== 0) {
		scoreLegs(m);
	}
	if (m.lineOn) {
		scoreLine(m);
	}
	if (m.rnOn) {
		scoreRunIn(m);
	}
	if (m.flOn) {
		scoreRunRound(m);
	}
	if (m.sdOn) {
		scoreScreenSide(m);
	}
	if (m.olO >= 0) {
		scoreOpenLane(m);
	}
	if (m.beatM >= 0 && (i === shooter || i === m.beatM)) {
		scoreBeat(m);
	}
	if (m.pullOn && i === shooter) {
		scorePull(m);
	}
	if (m.usOn) {
		scoreUsing(m);
	}
	if (m.uiW > 0) {
		scoreGoingIn(m);
	}
	if (m.stW > 0) {
		scoreStep(m);
	}
	if (m.ofOn) {
		scoreOffScreen(m);
	}
	scoreNear(m);
	if (sdi > 0) {
		if (m.sSet) {
			scoreScreenHeld(m);
		} else if (m.wkOn) {
			scoreScreenWalk(m);
		} else {
			scoreScreenDue(m);
		}
	}
	if (m.paceN > 0) {
		scorePace(m);
	}
	if (m.wpN > 0) {
		scoreDueSpot(m);
	}
	if (m.kpN > 0) {
		askedOf(m, m.kpN, m.kpX, m.kpY, -Infinity, 0, m.kpW);
	}
	if (goal && m.brake) {
		scoreBrake(m);
	} else if (goal) {
		scoreTurn(m);
	}
	if (goal && m.settle) {
		scoreSettle(m);
	} else if (goal) {
		scoreThere(m);
	}
	if (goal || m.edge) {
		scoreInBounds(m);
	}
};

export const playLearned = (
	N: Nets,
	st: LearnedStart,
	r: LearnedResult,
	seed: number,
	gap = BODY_GAP,
): {
	frames: LearnedFrame[];
	endHolder: number;
	shotMiss: number;
	// The shooter's last catch later than it may be (see lastF): there the
	// ball would be coming to him as he goes up with it.
	caughtLate: boolean;
	// (The ball screens the plan asked for: when, from the start, by whom, for
	// whom.)
	screens: { t: number; s: number; u: number }[];
	// (The actions the action plan ran: when, the type (see `ran`), the men
	// in it - offense main man, partner, their defenders - and the
	// coverage.)
	actions: {
		t: number;
		ty: number;
		men: number[];
		cov: number;
		wp: number[];
	}[];
	// (Each screen set: who, and the frames he stood on it, from the start.)
	sets: { m: number; a: number; b: number; u: number }[];
	// (The man on a run out at the shooter as it leaves, and the run:
	// closeRuns.ts.)
	out?: { m: number; run: number };
	// (The way to his shot the shooter is on as it leaves: shotRuns.ts.)
	hisRun?: number;
	// (Who did not see it coming, or saw it early, `at` from the start: reads.ts.)
	reads: Read[];
	// (It was played as a post-up: postUp.ts.)
	post: boolean;
	// (And he backed his man down in it.)
	posted: boolean;
} => {
	const cfg = N.settings;
	const AHEAD = cfg.ahead;
	// (The two teams' systems, where the planner has them: see systems.ts.)
	const sysO = st.sys?.o;
	const sysD = st.sys?.d;
	const rng = rngOf(seed);
	// (Each man's own draw among NBA men closing out on a shooter - see
	// closeouts.ts - from a stream of its own, the rest drawn as before.)
	const hustleRng = rngOf((seed ^ 0x5bd1e995) >>> 0);
	const hustle = Array.from({ length: 10 }, () => hustleRng.normal());
	// (The run the man on the shooter is on, out at him - closeRuns.ts - and what
	// it is picked by: a stream of its own.)
	const runRng = rngOf((seed ^ 0x2c1b3c6d) >>> 0);
	let runOn: CloseRun | undefined;
	// (The one to block it: his draw for the side of him he gets to it from.)
	let blockDraw: number | undefined;
	const blockSide = (): number => (blockDraw ??= runRng.next());
	// (And the shooter's, to his shot: shotRuns.ts.)
	const shotRng = rngOf((seed ^ 0x6a09e667) >>> 0);
	let shotRun: ShotRun | undefined;
	const backU = r.stepsBack ? rngOf((seed ^ 0x3956c25b) >>> 0).next() : 0;
	// (And each man's draw on the line to the rim: onBall.ts LINE_TAB.)
	const lineU = Array.from({ length: 10 }, () => hustleRng.normal());
	// (Each mate's own draw for his room from the man with it: its own
	// stream, so the rest play as they did.)
	const mateRng = rngOf((seed ^ 0x27d4eb2f) >>> 0);
	const mateU = Array.from({ length: 10 }, () => mateRng.normal());
	// (And in behind the help - behindHelp.ts IN_LOW - never less than that.)
	const behRng = rngOf((seed ^ 0x71374491) >>> 0);
	const behU = Array.from({ length: 10 }, () => behRng.normal());
	const inShare = (i: number): number => {
		const keep = cfg.closeKeep ?? CLOSE_KEEP;
		behU[i] = keep * behU[i]! + Math.sqrt(1 - keep * keep) * behRng.normal();
		return Math.max(
			cfg.inLow ?? IN_LOW,
			(cfg.inOwn ?? 1) * normalCdf(behU[i]!),
		);
	};
	// (And for his room from where it is to be caught next: clearOut.ts.)
	const clearRng = rngOf((seed ^ 0x3956c25b) >>> 0);
	const clearU = Array.from({ length: 10 }, () => clearRng.normal());
	const roomRng = rngOf((seed ^ 0x9159015a) >>> 0);
	const roomU = Array.from({ length: 100 }, () => roomRng.normal());
	const roomAt = new Int32Array(100).fill(-1);
	// (And each helper's for his from it: helpRoom.ts.)
	const helpRng = rngOf((seed ^ 0x165667b1) >>> 0);
	const helpU = Array.from({ length: 10 }, () => helpRng.normal());
	// (And each one's for taking the man the help left: rotate.ts.)
	const rotRng = rngOf((seed ^ 0x2f6b1d93) >>> 0);
	const rotU = Array.from({ length: 10 }, () => rotRng.normal());
	// (And each mate's for how he goes in behind the help: behindHelp.ts.)
	const behindRng = rngOf((seed ^ 0x1b873593) >>> 0);
	const behindU = Array.from({ length: 10 }, () => behindRng.normal());
	// (And for how far round the rim as the ball comes: roundRim.ts.)
	const ringRng = rngOf((seed ^ 0x34b0bcb5) >>> 0);
	const ringU = Array.from({ length: 10 }, () => ringRng.normal());
	// (The row of its table his place was in as he last looked.)
	const inWas = new Int32Array(10).fill(-1);
	// (The way in each mate is on - cutRuns.ts - and the tenth he last thought
	// of it, -1 none since the ball last started in or his man left him: a
	// stream of its own.)
	const cutOn: (CutRun | undefined)[] = Array.from({ length: 10 });
	const cutSeen = new Int32Array(10).fill(-1);
	// (Going in at the rim as he did.)
	const cutGoes = new Uint8Array(10);
	// (The screen, by when it was set, he last chose his way off.)
	const offSeen = new Int32Array(10).fill(-2);
	// (And how far out the man it was for looked to be going, ft.)
	const offOut = new Float64Array(10);
	// (The man who was to screen for the ball, off in at the rim ahead of the
	// drive instead: -1 none.)
	let wentIn = -1;
	const cutRng = rngOf((seed ^ 0x5bd1e995) >>> 0);
	// (And each one's for how far out of his place off the ball he is:
	// place.ts.)
	const goRng = rngOf((seed ^ 0x2f0b4c47) >>> 0);
	const goU = Array.from({ length: 10 }, () => goRng.normal());
	const outRng = rngOf((seed ^ 0x4cf5ad43) >>> 0);
	const outU = Array.from({ length: 10 }, () => outRng.normal());
	const hisW = cfg.hisW ?? HIS_W;
	const upRng = rngOf((seed ^ 0x5b1e27c9) >>> 0);
	const runHis = Array.from({ length: 10 }, () => false);
	const upU = Array.from({ length: 10 }, () => upRng.normal());
	// (Where the run he is out on is to end: ft from the baseline.)
	const runAt: number[] = Array.from({ length: 10 }, () => Infinity);
	// (How far one man is from another, and from the rim, then, ft.)
	const manApart = (t: number, a: number, b: number) =>
		Math.hypot(
			gen[(t * 10 + a) * 2]! - gen[(t * 10 + b) * 2]!,
			gen[(t * 10 + a) * 2 + 1]! - gen[(t * 10 + b) * 2 + 1]!,
		);
	// (How fast they come together, ft/s; less than none, going apart.)
	const comingBy = (t: number, a: number, b: number) =>
		t < 2 ? 0 : (manApart(t - 2, a, b) - manApart(t, a, b)) * 5;
	const rimFrom = (t: number, a: number) =>
		Math.hypot(
			gen[(t * 10 + a) * 2]! - RIM_X,
			gen[(t * 10 + a) * 2 + 1]! - RIM_Y,
		);
	// (And each man's place among NBA men on the man with it: onBall.ts
	// ON_BALL_AT.)
	const placeRng = rngOf((seed ^ 0x3c6ef372) >>> 0);
	const placeU = Array.from({ length: 10 }, () => placeRng.normal());
	// (And each man's draw for how far round the man with it he may be:
	// onBall.ts ON_BALL_ROUND.)
	const roundRng = rngOf((seed ^ 0xc2b2ae35) >>> 0);
	const roundU = Array.from({ length: 10 }, () => roundRng.normal());
	// (Each man's own draw among NBA men using a screen: THE SCREEN USED.)
	const useRng = rngOf((seed ^ 0x27d4eb2f) >>> 0);
	// (The man at one, when he last chose, his place among them then and the
	// time before, and his draw for how straight at the screener he goes.)
	const useZ = {
		who: -1,
		t: -1,
		last: [0, 0] as [number, number],
		toU: 0,
		waitU: 0,
		waitT: -9,
		hisU: 0,
		hisT: -9,
	};
	// (And his next step, with none: nextStep.ts.)
	const stepW = cfg.stepW ?? STEP_W;
	// (And in to a shot off the drive, his own share off the likeliest:
	// driveStep.ts.)
	const driveStepW = cfg.driveStepW ?? STEP_W;
	const driveRng = rngOf((seed ^ 0x71c5a3d9) >>> 0);
	let driveA = 0;
	let driveB = 0;
	// (And each defender's: guardStep.ts, helpStep.ts. How far off the likeliest
	// he is, in and across, from step to step and in his own way of it, ten men;
	// and when he last was.)
	const guardW = cfg.guardW ?? STEP_W;
	const helpStepW = cfg.helpStepW ?? STEP_W;
	const guardRng = rngOf((seed ^ 0x2e1b2138) >>> 0);
	const guardU = new Float64Array(40);
	// (Each one's own for the pass to come, or on its way - takesIn.ts - and the
	// last one caught, while anybody is still on the man who threw it.)
	const takes = (cfg.takesIn ?? 1) !== 0;
	const takeRng = rngOf((seed ^ 0x3d1f4a77) >>> 0);
	const takeDraws = (): number[] =>
		Array.from({ length: 10 }, () => takeRng.normal());
	let takeU = takeDraws();
	let caught:
		| { from: number; to: number; at: number; had: number; U: number[] }
		| undefined;
	const guardFor = new Int32Array(10).fill(-9);
	const stepRng = rngOf((seed ^ 0x5bd1e995) >>> 0);
	let stepU = 0;
	// (And his own way in, by what he can do: limits.ts.)
	const wayW = cfg.wayW ?? OWN_WAY_HOLD;
	const turnW = cfg.turnW ?? 1;
	const quickU = cfg.quickU ?? OWN_QUICK;
	const quickAt = cfg.quickAt ?? OWN_QUICK_AT;
	const wayRng = rngOf((seed ^ 0x6c44198c) >>> 0);
	const hisWay = { at: Number.NaN, out: 0, aim: Number.NaN };
	// (And for which way he goes by it.)
	const inRng = rngOf((seed ^ 0xa54ff53a) >>> 0);
	const waitRng = rngOf((seed ^ 0x71374491) >>> 0);
	// (The man coming for a handoff: handUse.ts.)
	const handURng = rngOf((seed ^ 0xcbbb9d5d) >>> 0);
	const handUse = (cfg.handoffs ?? 1) !== 0 && cfg.handUse !== 0;
	// (The pass last asked if it is one: the touch, and to whom.)
	let handAsked = { at: -1, j: -1, u: 0 };
	let handZ = { who: -1, t: -1, z: 0, to: 0 };
	// (And with it off one: his place among them, till HAND_ON_TAU.)
	let handOnZ = { at: -1, t: -1, z: 0 };
	// (And a screen that comes with a pass, settled as it is thrown:
	// passScreen.ts.)
	const passRng = rngOf((seed ^ 0x3b9acb07) >>> 0);
	// (And whether one planned is still on as he goes in: screenOff.ts.)
	const stayRng = rngOf((seed ^ 0x4cf5ad43) >>> 0);
	// (His draw for the touch, when it began, and the most likely one has been
	// where he has been since one was planned.)
	const stay = { u: 1, of: -1, rate: 0 };
	// (And a screener's among NBA men coming to one: screenCome.ts.)
	const walkRng = rngOf((seed ^ 0xbb67ae85) >>> 0);
	const walkU = Array.from({ length: 10 }, () => walkRng.normal());
	// (And, a ball screen on him, for how he goes his side of it:
	// screenRoute.ts.)
	const sideRng = rngOf((seed ^ 0x9b05688c) >>> 0);
	const sideU = Array.from({ length: 10 }, () => sideRng.normal());
	// (And the man a screen off the ball is planned for - offScreen.ts: that
	// screen, when it starts, where he is to be off it; his draws for his
	// ground and his way by the screener, and the screener's for how long he
	// is on his spot, their own stream.)
	const offRng = rngOf((seed ^ 0x6a09e667) >>> 0);
	const offOf: (OffRun | undefined)[] = Array.from({ length: 10 });
	const offU = Array.from({ length: 10 }, () => offRng.normal());
	const offRuns = (cfg.offScreen ?? 1) !== 0;
	// (The man setting one, his place among NBA screeners' pace to his spot
	// and on it, and the man it is on, his among how near NBA ones were to
	// theirs by it: kept a while, as the others are. And a man a mate's
	// defender is run into, his share, and when last.)
	const standU = Array.from({ length: 10 }, () => offRng.normal());
	const standNext = (i: number) => {
		standU[i] =
			USE_KEEP * standU[i]! +
			Math.sqrt(1 - USE_KEEP * USE_KEEP) * offRng.normal();
		return normalCdf(standU[i]!);
	};
	const meetU = new Float64Array(10);
	const meetT = new Int32Array(10).fill(-1000);
	// (Each man told one way at a time: oneWay.ts.)
	const oneWay = (cfg.oneWay ?? 1) !== 0;
	// (And how hard he is kept to his way to his key.)
	const keyW = cfg.keyW ?? KEY_W;
	const toCatchW = cfg.toCatchW ?? TO_CATCH_W;
	const toThrowW = cfg.toThrowW ?? TO_THROW_W;
	// (And the man with it for how far in he may go before his throw:
	// driveLate.ts.)
	const lateRng = rngOf((seed ^ 0x85ebca6b) >>> 0);
	const lateU = Array.from({ length: 10 }, () => lateRng.normal());
	// (And the man who has just caught it, his place among NBA catchers'
	// pace after it - see catchPace.ts: drawn at each catch, its own stream;
	// the row of the table his catch is in, -1 none.)
	const paceRng = rngOf((seed ^ 0x2545f491) >>> 0);
	const paceP = new Float64Array(10);
	const paceC = new Int32Array(10).fill(-1);
	const paceBy = new Float64Array(AHEAD + 1);
	// (As quick, at the least, as the way to where he is to be by his man's
	// catch asks: his place among NBA men's pace drawn knowing nothing of how
	// far he was to go, he got two thirds of the way there - catchPace.ts.)
	const paceForWay = (t: number): void => {
		if (!plan) {
			return;
		}
		const c = plan.c;
		paceP[holder] = paceToGo(
			paceC[holder]!,
			paceP[holder]!,
			c - t,
			Math.hypot(
				S.KXY[(c * 10 + holder) * 2]! - gen[(t * 10 + holder) * 2]!,
				S.KXY[(c * 10 + holder) * 2 + 1]! - gen[(t * 10 + holder) * 2 + 1]!,
			),
		);
	};
	const paceOn = (cfg.catchPace ?? 1) !== 0;
	const onShooter = r.on ?? -1;
	const onTo = r.onTo ?? r.shooter;
	const onAt = r.onAt;
	const C4 = N.vocab; // nVocab x 4 x 2
	const K = N.nVocab;
	// (The farthest any move takes him from where it starts, the ground to
	// stop in with it - and the farthest it is, a tenth at a time.)
	let reach = 0;
	const sums = sumsFor(C4, K);
	const reachAt = sums.reachAt;
	for (let k = 0; k < K; k++) {
		const v2 =
			(C4[k * 8 + 6]! - C4[k * 8 + 4]!) ** 2 +
			(C4[k * 8 + 7]! - C4[k * 8 + 5]!) ** 2;
		reach = Math.max(
			reach,
			Math.hypot(C4[k * 8 + 6]!, C4[k * 8 + 7]!) + STOP_FT * v2,
		);
	}
	const t0 = H;
	const rel = H + Math.max(1, Math.round(r.t * 10));
	const T = rel + 1;
	const n = T + AHEAD + 2;
	const off = st.men.map((m) => m.off);
	const S: State = {
		n,
		XY: new Float32Array(n * 20),
		V: new Float32Array(n * 20),
		B: new Float32Array(n * 3),
		BV: new Float32Array(n * 2),
		HOLD: new Int8Array(n).fill(-1),
		NC: new Float32Array(n * 30).fill(-1),
		TTR: new Float32Array(n),
		SC: new Float32Array(n),
		TH: new Float32Array(n * 10),
		MU: new Int8Array(n * 10),
		TE: new Int16Array(n),
		KXY: new Float32Array(n * 20),
		scr: N.screens !== undefined,
		SDT: new Int16Array(n * 10).fill(-1),
		SXY: new Float32Array(n * 20),
		UDT: new Int16Array(n * 10).fill(-1),
		UXY: new Float32Array(n * 20),
		off,
		posc: st.men.map((m) => m.posc),
		NR: cfg.rt ? cfg.rt.keys.length + 1 : 0,
		RT: new Float32Array(cfg.rt ? 10 * (cfg.rt.keys.length + 1) : 0),
		TM: st.sys?.m ?? new Array<number>(cfg.sets?.m?.[0]!.length ?? 0).fill(0),
		act: !!cfg.act && N.actions !== undefined,
		AS: new Int8Array(n * 10).fill(-1),
		AT: new Int8Array(n * 10).fill(-1),
		AC: new Int8Array(n * 10).fill(-1),
		AD: new Int16Array(n * 10),
		AW: new Float32Array(n * 20),
		shooter: r.shooter,
		kind: KINDS.indexOf(r.kind),
		spot: r.spot,
		ast: r.ast,
	};
	for (const [m, man] of st.men.entries()) {
		if (S.NR && man.rt?.length === S.NR) {
			S.RT.set(man.rt, m * S.NR);
		}
	}
	// WHAT EACH DEFENDER HAS SEEN SO FAR (reads.ts): by his ratings, and who does
	// not see the shot coming.
	const seeing = (cfg.reads ?? 1) !== 0;
	const wits = st.men.map((_, m) =>
		seeing && cfg.rt ? witsOf(S.RT, m, cfg.rt) : ORDINARY,
	);
	const readRng = rngOf((seed ^ 0x62e2ac2b) >>> 0);
	const lates = new Float64Array(10);
	let reads: Read[] | undefined;
	// (How late defender i sees his own man at t, and the rest of them, tenths,
	// with u on the ball or it on its way to him.)
	const lateFor = (i: number, t: number, u: number): [number, number] => {
		if (!seeing) {
			return [0, 0];
		}
		if (!reads && t >= rel - READ_FROM) {
			const his = S.MU[t * 10 + r.shooter]!;
			let help = -1;
			let near = Infinity;
			for (let d = 0; d < 10; d++) {
				const far = Math.hypot(
					gen[(t * 10 + d) * 2]! - r.spot[0],
					gen[(t * 10 + d) * 2 + 1]! - r.spot[1],
				);
				if (!off[d] && d !== his && far < near) {
					help = d;
					near = far;
				}
			}
			reads = readsOf(
				r,
				u !== r.shooter,
				rel,
				his,
				help,
				wits,
				() => readRng.next(),
				r.shooter,
			);
		}
		const own = ownLate(
			wits[i]!,
			S.MU[t * 10 + u] === i ? wits[u]! : undefined,
		);
		let mine = own;
		let rest = own;
		for (const read of reads ?? []) {
			if (read.who === i) {
				if (read.what === "help") {
					rest += lateBy(read, t);
				} else {
					mine += lateBy(read, t);
				}
			}
		}
		return [mine, rest];
	};
	// (How many of his mates on the floor are taller than him: by the height
	// rating where all five have one, else by position.)
	const hgtAt = cfg.rt ? cfg.rt.keys.indexOf("hgt") : -1;
	const tallBy =
		hgtAt >= 0 &&
		st.men.every((_, m) => !off[m] || S.RT[(m + 1) * S.NR - 1] === 1);
	const tall = st.men.map((_, m) =>
		tallBy ? S.RT[m * S.NR + hgtAt]! : S.posc[m]!,
	);
	// (His three-point rating, where he has his ratings.)
	const tpAt = cfg.rt ? cfg.rt.keys.indexOf("tp") : -1;
	const tpOf = (m: number): number | undefined =>
		tpAt >= 0 && S.RT[(m + 1) * S.NR - 1] === 1
			? cfg.rt!.mu[tpAt]! + cfg.rt!.sd[tpAt]! * S.RT[m * S.NR + tpAt]!
			: undefined;
	const taller = st.men.map((_, m) =>
		off[m]
			? st.men.filter((_, j) => off[j] && j !== m && tall[j]! > tall[m]!).length
			: -1,
	);
	// (The ball plan's, the screen plan's and the formation's inputs with the
	// ratings after them: the man with the ball's after the context, each
	// mate's after his own.)
	const ratedCtx = (ctx: Float32Array, h: number): Float32Array => {
		if (!S.NR) {
			return ctx;
		}
		const out = new Float32Array(ctx.length + S.NR);
		out.set(ctx);
		out.set(S.RT.subarray(h * S.NR, (h + 1) * S.NR), ctx.length);
		return out;
	};
	const ratedPer = (per: Float32Array, mates: number[]): Float32Array => {
		if (!S.NR) {
			return per;
		}
		const F = per.length / mates.length;
		const out = new Float32Array(per.length + mates.length * S.NR);
		for (const [k, j] of mates.entries()) {
			out.set(per.subarray(k * F, (k + 1) * F), k * (F + S.NR));
			out.set(S.RT.subarray(j * S.NR, (j + 1) * S.NR), k * (F + S.NR) + F);
		}
		return out;
	};
	// (How patient each man on offense is with the ball: patience.ts.)
	const PT = cfg.patience ?? [1, 1, 1];
	const patience = new Array<number>(10).fill(0);
	if (cfg.rt) {
		const five = st.men.map((_, m) => m).filter((m) => off[m]);
		const each = patienceOf(S.RT, five, cfg.rt.keys, cfg.rt.sd);
		for (const [k, m] of five.entries()) {
			patience[m] = each[k]!;
		}
	}
	// (What each man can do, by his own ratings: limits.ts.)
	const limits = st.men.map((_, m): Limits | undefined => {
		if (!cfg.rt || S.RT[(m + 1) * S.NR - 1] !== 1) {
			return undefined;
		}
		const { keys, mu, sd } = cfg.rt;
		const of = (key: RatingKey) => {
			const k = keys.indexOf(key);
			return mu[k]! + sd[k]! * S.RT[m * S.NR + k]!;
		};
		return limitsOf(of("hgt"), of("spd"), of("drb"));
	});
	// (How hard each defender goes off the ball, next to the four with him:
	// ../legs.ts.)
	const legsW = cfg.legsW ?? LEGS_W;
	const legs = new Array<number>(10).fill(0);
	if (cfg.rt && legsW !== 0) {
		const { keys, sd } = cfg.rt;
		const five = st.men.map((_, m) => m).filter((m) => !off[m]);
		const has = five.map((m): CourtRatings | undefined => {
			if (S.RT[(m + 1) * S.NR - 1] !== 1) {
				return undefined;
			}
			const r: CourtRatings = {};
			for (const [k, key] of keys.entries()) {
				r[key as RatingKey] = sd[k]! * S.RT[m * S.NR + k]!;
			}
			return r;
		});
		for (const [k, m] of five.entries()) {
			legs[m] = legsOf(has[k], has, "guard");
		}
	}
	const fedRate = shotRate(
		patience[r.shooter] ?? 0,
		"fed",
		KINDS.indexOf(r.kind),
		PT[1],
	);
	const gen = new Float32Array(n * 20);
	for (let k = 0; k <= H; k++) {
		const f = H - k;
		for (let m = 0; m < 10; m++) {
			const p = st.hist[k]![m]!;
			gen[(f * 10 + m) * 2] = p[0];
			gen[(f * 10 + m) * 2 + 1] = p[1];
		}
	}
	for (let f = H + 1; f < n; f++) {
		gen.copyWithin(f * 20, H * 20, H * 20 + 20);
	}
	const gball = new Float32Array(n * 3);
	const back = (a: Float32Array, w: number, f: number, k: number): number =>
		f >= 2
			? (a[f * w + k]! - a[(f - 2) * w + k]!) / 0.2
			: f === 1
				? (a[w + k]! - a[k]!) / 0.1
				: 0;
	// The history: held where he had it, his pace and heading as prep made
	// them (heading toward the ball till he first moves).
	let holder = st.holder;
	// (What the rules leave them - rules.ts. The ball over half court, how far
	// out the man with it at x may go from there; and since what tenth each has
	// been in the lane with nothing to excuse him, OUT_OF_IT not.)
	let front = gen[(H * 10 + holder) * 2]! < OVER_HALF;
	const backOf = (x: number): number =>
		front ? Math.max(OVER_HALF, x) : Infinity;
	const OUT_OF_IT = 1e6;
	// (How long each man may stay in the lane, this time in it: his side's
	// ball, his own count, see staysFor.)
	const mayStay = new Int32Array(10).fill(COUNT);
	const laneRng = rngOf((seed ^ 0x59f111f1) >>> 0);
	const comesIn = (m: number, soFar = 0): void => {
		if (off[m]) {
			mayStay[m] = staysFor(laneRng.next(), soFar);
		}
	};
	const inSince = new Int32Array(10).fill(OUT_OF_IT);
	// (How long he may stand where he is, tenths, his count in the lane being
	// what it is.)
	const mayStand = (t: number, m: number): number => {
		const since = inSince[m]!;
		const at = (t * 10 + m) * 2;
		return since + mayStay[m]! >= rel
			? Infinity
			: Math.max(
					0,
					Math.floor(
						since +
							mayStay[m]! -
							t -
							goneIn(toLeaveLane(gen[at]!, gen[at + 1]!)),
					),
				);
	};
	const wasOut = new Uint8Array(10);
	for (let f = 0; f <= H; f++) {
		gball[f * 3] = gen[(f * 10 + holder) * 2]!;
		gball[f * 3 + 1] = gen[(f * 10 + holder) * 2 + 1]!;
		gball[f * 3 + 2] = 3;
		S.HOLD[f] = holder;
	}
	S.XY.set(gen.subarray(0, (H + 1) * 20));
	const th = new Float32Array(10);
	for (let m = 0; m < 10; m++) {
		th[m] = Math.atan2(gball[1]! - gen[m * 2 + 1]!, gball[0]! - gen[m * 2]!);
	}
	for (let f = 0; f <= H; f++) {
		for (let k = 0; k < 20; k++) {
			S.V[f * 20 + k] = back(gen, 20, f, k);
		}
		for (let m = 0; m < 10; m++) {
			const vx = S.V[f * 20 + 2 * m]!;
			const vy = S.V[f * 20 + 2 * m + 1]!;
			if (Math.hypot(vx, vy) > 1) {
				th[m] = Math.atan2(vy, vx);
			}
		}
		S.TH.set(th, f * 10);
		S.B.set(gball.subarray(f * 3, f * 3 + 3), f * 3);
		S.BV[f * 2] = back(gball, 3, f, 0);
		S.BV[f * 2 + 1] = back(gball, 3, f, 1);
	}
	for (let f = 0; f < n; f++) {
		S.TTR[f] = (rel - f) / 10;
		S.SC[f] = Math.max(0, st.sc - (f - H) / 10);
	}
	const match = new Match(off);
	if (st.has) {
		match.begin(st.has, H + BEGIN_KEPT);
	}
	for (let f = 0; f <= H; f++) {
		S.MU.set(
			match.step(
				gen.subarray(f * 20, f * 20 + 20),
				gball[f * 3]!,
				gball[f * 3 + 1]!,
			),
			f * 10,
		);
	}
	S.KXY.set(gen);
	const posc = S.posc;
	const { shooter, ast, kind, spot } = S;
	const jumper =
		kind === KINDS.indexOf("mid") || kind === KINDS.indexOf("three");
	// HIS WAY IN TO HIS SHOT (cfg.driveQ): the shooter, from when the ball
	// is his, keeps the place he has among NBA men with the ball before a
	// shot of the kind - as far out from where he shoots as he was then,
	// among theirs with that long to go, so later the same share of them -
	// and is no nearer it at each moment than they were from there on. So
	// he waits and then goes at it, as they did - at the rim a second out
	// still 11 ft away, going 12 ft a second; off the dribble into a jumper
	// still 6 ft off his spot - not creeping in early to stand there; and is
	// never sent back out, his place taken from where he is. A jump
	// shooter's way counts only what is not inside his spot (the tables
	// were taken so): a man in under it is not far from it, and is not
	// held in there to keep his place.
	const DQ = cfg.driveQ?.[kind];
	const rSpot = Math.hypot(spot[0] - RIM_X, spot[1] - RIM_Y);
	// (And no later than leaves him time for his own way in from where he is, as
	// one in ten men rated as he is went so far in it: limits.ts waySoonest. A
	// slow center waited on one 30 ft out till 1.6 s before his layup, and had
	// 25 ft to run in the rest.)
	const shotScreen = (t: number): number => {
		const who = limits[shooter];
		return wayW <= 0 || !who || rSpot > OWN_WAY_SHOT
			? SHOT_SCREEN
			: Math.max(
					SHOT_SCREEN,
					Math.ceil(
						10 *
							waySoonest(
								who,
								Math.hypot(
									gen[(t * 10 + shooter) * 2]! - spot[0],
									gen[(t * 10 + shooter) * 2 + 1]! - spot[1],
								),
							),
					),
				);
	};
	// (How hard a man to shoot a three is held to his drift to it: oneWay.ts.)
	const driftW = jumper && rSpot > SHOT_KEY_THREE ? (cfg.driftW ?? DRIFT_W) : 0;
	const spotOff = (x: number, y: number): number => {
		const r = Math.sqrt((x - RIM_X) * (x - RIM_X) + (y - RIM_Y) * (y - RIM_Y));
		if (jumper && r < rSpot && r > 1e-6) {
			x = RIM_X + ((x - RIM_X) * rSpot) / r;
			y = RIM_Y + ((y - RIM_Y) * rSpot) / r;
		}
		const dx = x - spot[0];
		const dy = y - spot[1];
		return Math.sqrt(dx * dx + dy * dy);
	};
	// (And a jump shooter with the ball no farther off his spot than nearly
	// all NBA ones were that long before the shot (cfg.spotFar), nor further
	// in toward the rim than it than all but the fewest were (cfg.spotIn):
	// not wandering out with it to come back in late, nor down inside to
	// back out to shoot.)
	const tenthOf = (row: number[], tau: number): number => {
		const tf = tau * 10 - 1;
		if (tf < 0) {
			return row[0]! * Math.max(0, tau * 10);
		}
		const t0 = Math.min(row.length - 1, Math.floor(tf));
		const t1 = Math.min(row.length - 1, t0 + 1);
		return row[t0]! + (row[t1]! - row[t0]!) * Math.min(1, tf - t0);
	};
	const FAR = jumper ? cfg.spotFar?.[kind] : undefined;
	const IN = jumper ? cfg.spotIn?.[kind] : undefined;
	// (Further back than the table goes, no limit.)
	const farAt = (tau: number): number =>
		!FAR || FAR.length === 0 || tau * 10 - 1 >= FAR.length - 1
			? Infinity
			: tenthOf(FAR, tau);
	let driveRank = Number.NaN;
	// HIS MAN OUT OF HIS WAY (beat.ts): the man with it going in at the rim,
	// from 3 s out, keeps the place he has among NBA men doing it by how far
	// his own man is still in his way (goal-side of him, along his line to
	// the rim) - so he goes by him or round him, and the man chases, not
	// running on into him as the mover alone has him.
	const rimShot = kind === KINDS.indexOf("rim");
	let beatR = -1;
	let cutR = -1;
	const beatW = cfg.beatW ?? BEAT_W;
	// HIS PULL-UP (pullUp.ts): the man with it who is to shoot a two off the
	// rim - not at it, not a three - no farther out from the rim than where
	// he shoots, each tenth of the last 1.5 s, than his place among NBA
	// shooters of it allows: so he has done his going in, and stops, steps
	// aside or back into it, as they did - not running on in at the man in
	// front of him to go up over him.
	const pullW = cfg.pullW ?? PULL_W;
	const pullTab =
		!rimShot && kind !== KINDS.indexOf("three")
			? PULL_TAB[pullClass(Math.hypot(spot[0] - RIM_X, spot[1] - RIM_Y))]!
			: undefined;
	let pullR = -1;
	// (He shoots it from inside: a man near him may give ground, shotLook.ts.)
	const fromInside =
		Math.hypot(RIM_X - S.spot[0], RIM_Y - S.spot[1]) < LOOK_INSIDE;
	const inWay = (px: number, py: number, mx: number, my: number): number => {
		const ux = RIM_X - px;
		const uy = RIM_Y - py;
		const r = Math.sqrt(ux * ux + uy * uy);
		return r < 1e-6 ? 0 : ((mx - px) * ux + (my - py) * uy) / r;
	};
	const driveRow = (tau: number) =>
		DQ![Math.min(DQ!.length - 1, Math.max(0, Math.round(tau * 10) - 1))]!;
	// (Nearer than the nearest twentieth of NBA men: under 0, as a share of
	// it - he keeps his own nearness, not sent back out to theirs. See
	// rimCatch.ts ownCatchFar.)
	const below = (cfg.ownCatch ?? 1) !== 0;
	const rankOf = (tau: number, dist: number): number => {
		const row = driveRow(tau);
		if (dist <= row[0]!) {
			return below && row[0]! > 1e-6 ? dist / row[0]! - 1 : 0;
		}
		for (let q = 1; q < row.length; q++) {
			if (dist <= row[q]!) {
				return (
					q - 1 + (dist - row[q - 1]!) / Math.max(1e-6, row[q]! - row[q - 1]!)
				);
			}
		}
		return row.length - 1;
	};
	// (No nearer than this, tau s before the shot.)
	const driveAt = (tau: number): number => rankAt(tau, driveRank);
	// (How far from where he shoots the man with that place among them was,
	// tau s before it.)
	const rankAt = (tau: number, rk: number): number => {
		const q0 = Math.max(0, Math.floor(rk));
		const q1 = Math.min(DQ![0]!.length - 1, q0 + 1);
		const at = (row: number[]) =>
			rk < 0
				? row[0]! * (1 + rk)
				: row[q0]! + (row[q1]! - row[q0]!) * (rk - q0);
		const tf = tau * 10 - 1;
		if (tf < 0) {
			return at(DQ![0]!) * tau * 10;
		}
		const t0 = Math.min(DQ!.length - 1, Math.floor(tf));
		const t1 = Math.min(DQ!.length - 1, t0 + 1);
		return at(DQ![t0]!) + (at(DQ![t1]!) - at(DQ![t0]!)) * Math.min(1, tf - t0);
	};
	let flight:
		| {
				f0: number;
				go: number;
				x0: number;
				y0: number;
				to: number;
				c: number;
				from: number;
				d: number;
		  }
		| undefined;
	let plan:
		| {
				j: number;
				c: number;
				lx: number;
				ly: number;
				by: number;
				held: number;
				// (To the shooter, to play it on and have it back.)
				early: boolean;
				// (How likely each man was to be the one, of the passes, as it
				// was picked; and whether it is to one coming off a screen.)
				odds: number[];
				look?: boolean;
				// (Another place he could catch it, drawn as this one was; and
				// where he is from the man handing it to him, ft: handoff.ts.)
				again?: (r: Rng) => [number, number];
				hand?: [number, number];
		  }
		| undefined;
	let npass = 0;
	// (He brought it up, and has it still: how far in and across he goes with it
	// is his place to throw it from, laid as NBA men's who came up with it were,
	// and his own next step. What he is told once he has it in the half court -
	// how far out he may be laid and go, and how fast in - held him short of it,
	// and straight up the middle: upCourt.ts.)
	const cameUp =
		st.holder >= 0 && st.hist[0]![st.holder]![0] - RIM_X >= BROUGHT_UP;
	const broughtUp = (): boolean =>
		cameUp && npass === 0 && holder === st.holder;
	let lastPasser = -1;
	// (The shooter, given it early: he plays it on.)
	let playOn = false;
	// (When the man with it caught it - the one it starts with has had it.)
	let caughtAt = -Infinity;
	// (And how far from the rim he caught it, ft.)
	let caughtR = 0;
	// The shooter's last catch this long before the shot at the latest
	// (tenths): as soon as an NBA one ever is, or as his jumper begins.
	// (A step-back off a credited pass: in time to put it down and step back.)
	const lastF = Math.max(
		cfg.minLast,
		Math.ceil((r.catchBy ?? 0) * 10 - 1e-6),
		r.stepsBack && ast >= 0
			? Math.min(
					Math.round(10 * steppedFed(rngOf((seed ^ 0x1b56c4e9) >>> 0).next())),
					(rel - t0) >> 1,
				)
			: 0,
	);
	// HIS OWN TOUCH (ownTouch.ts): a shot the box score credits no pass with
	// - a basket he made himself, or a miss - he has the ball for it as NBA
	// shooters had it for that word, as long a trip: drawn here, from its own
	// stream (the rest drawn as before). The man who has it as the trip
	// starts may keep it all the way; else his last catch is `ownL` tenths
	// before the release, and from it he keeps it - any catch of his sooner
	// than that, he plays it on and has it back. (The planner was fitted on
	// trips where the two read alike, no assist either way: its baskets with
	// no assist came 1.0 s off a catch, NBA 3.0 s.) A shot off a credited
	// pass, the planner's way and jumpHold.ts, as before. Infinity: he keeps
	// it from the start; -1: no word.
	let ownL = -1;
	// (Where his last catch for it is: rimCatch.ts ownCatchFar, its own stream.)
	const ownCatchRng = rngOf((seed ^ 0x7f4a7c15) >>> 0);
	// (Holding it first - holds.ts: the man it starts with and his mates, the
	// tallest first, where each stands, and when the play begins, tenths before
	// the release: as asked, or as long as the shooter needs from there.)
	const holdRng = rngOf((seed ^ 0x3c6ef372) >>> 0);
	const holdOf = (go: number) => {
		const men = [
			holder,
			...st.men
				.map((_, m) => m)
				.filter((m) => off[m] && m !== holder)
				.sort((a, b) => taller[a]! - taller[b]! || a - b),
		];
		// (Those out at the arc as far back as men stand there today.)
		const five = holdFive(
			men.map((m) => st.hist[0]![m]!),
			holdRng,
		).map((at, k) => (k === 0 ? at : stepBack(at[0], at[1], st.back ?? 0)));
		const [x, y] = five[men.indexOf(shooter)]!;
		return {
			men,
			five,
			go: Math.round(
				10 *
					Math.max(
						go,
						goLeast(Math.hypot(x - spot[0], y - spot[1]), holder === shooter),
					),
			),
		};
	};
	// (When the play begins: the start, or once they have held it.)
	const hold = r.go === undefined ? undefined : holdOf(r.go);
	const goT = hold ? Math.max(t0, rel - hold.go) : t0;
	const trip = goT > t0 ? (rel - goT) / 10 : (r.trip ?? (rel - t0) / 10);
	// (Down with an offensive board as it starts: how far from the rim, ft;
	// -1 not.)
	const boardRim =
		st.board === true && (cfg.boardHold ?? 1) !== 0
			? Math.hypot(
					st.hist[0]![st.holder]![0] - RIM_X,
					st.hist[0]![st.holder]![1] - RIM_Y,
				)
			: -1;
	// (The man who has it first, next to the usual one - off a board, anybody.)
	const startPatience =
		boardRim >= 0 ? patience[st.holder]! : nextToStarters(patience[st.holder]!);
	// (A post-up: thrown to him that long before it, tenths - postUp.ts.)
	const postRng = rngOf((seed ^ 0x6a09e667) >>> 0);
	const postL =
		r.post && ast < 0 && holder !== shooter
			? Math.round(
					10 *
						(postHold(
							postRng,
							Math.min(trip, (rel - t0) / 10 - 1) - POST_FIRST,
						) ?? 0),
				)
			: 0;
	if (postL > 0) {
		ownL = Math.max(lastF, postL);
	} else if (ast < 0 && r.made !== undefined && (cfg.ownTouch ?? 1) !== 0) {
		const alone = r.made || r.stepsBack === true;
		const ownRng = rngOf((seed ^ 0x9e3779b9) >>> 0);
		const first = holder === shooter;
		if (
			first &&
			ownRng.next() <
				ownKeep(
					alone,
					trip,
					keepMore(startPatience, alone ? "alone" : "miss", PT[2]),
					kind === 3,
					kind === 3 && cornerThree(spot[0], spot[1], RIM_X, RIM_Y),
				)
		) {
			ownL = Infinity;
		} else {
			// (No later than a pass to him can come - off him and back, if he
			// has it now.)
			// (And no sooner than the two of them can be a pass apart.)
			const hi =
				rel -
				goT -
				(first
					? 2 * (HOLD_LEAST + 2)
					: HOLD_LEAST +
						2 +
						comeNear(
							Math.hypot(
								st.hist[0]![holder]![0] - st.hist[0]![shooter]![0],
								st.hist[0]![holder]![1] - st.hist[0]![shooter]![1],
							),
						));
			if (hi >= lastF) {
				const lg = new Float64Array(hi - lastF + 1);
				ownHoldLogs(
					r.made,
					kind,
					trip,
					lastF,
					lg,
					cornerThree(spot[0], spot[1], RIM_X, RIM_Y),
					shotRate(patience[shooter]!, alone ? "alone" : "miss", kind, PT[1]) *
						(jumper ? 1 : ownRate(r.rated)),
					r.stepsBack,
				);
				ownL = lastF + pickFrom(lg, ownRng);
			} else if (first) {
				ownL = Infinity;
			}
		}
	}
	// (He has it, at work on his man: his back to him, backing him down -
	// postGame.ts - whatever his way here says of his pace.)
	const posting = (t: number): boolean =>
		postL > 0 && holder === shooter && rel - t <= postL + OWN_SLACK;
	// (AND SEEN TO BE - postUp.ts backsDown - whether his shot was to be a
	// post-up or not: nobody on the floor knows more than that. Looked at once a
	// tenth.)
	let seenAt = -1;
	let seenOn = -Infinity;
	let seenBy = -1;
	const backedUp = (t: number): boolean => {
		if (posting(t)) {
			return true;
		}
		if (holder < 0 || flight || t < 2) {
			return false;
		}
		if (seenAt !== t || seenBy !== holder) {
			if (seenBy !== holder) {
				seenOn = -Infinity;
			}
			seenAt = t;
			seenBy = holder;
			const a = (t * 10 + holder) * 2;
			const b = ((t - 2) * 10 + holder) * 2;
			const m = (t * 10 + S.MU[t * 10 + holder]!) * 2;
			const x = gen[a]!;
			const y = gen[a + 1]!;
			if (
				backsDown(
					RIM_X - x,
					RIM_Y - y,
					gen[m]! - x,
					gen[m + 1]! - y,
					Math.hypot(x - gen[b]!, y - gen[b + 1]!) * 5,
				)
			) {
				seenOn = t;
			}
		}
		return t - seenOn <= BACKED_KEEPS;
	};
	// (Where the man who has it at tenth f will be then: whoever it is thrown to
	// by then, where he catches it.)
	const ballThen = (f: number): { x: number; y: number } =>
		plan && !flight && f >= plan.c - 2
			? { x: plan.lx, y: plan.ly }
			: { x: wayAt(holder, f, 0), y: wayAt(holder, f, 1) };
	// (How far across the floor the man posting up has it, or is to have it - at
	// tenth t, the next catch at tenth c: his side of it cleared for him, from
	// the last pass or two before his.)
	// (The next catch is his, to post up.)
	const postNext = (): boolean =>
		postL > 0 &&
		plan !== undefined &&
		plan.j === shooter &&
		rel - plan.c <= postL + OWN_SLACK;
	// (Where he is to be so many tenths on from tenth t, backing his man in.)
	// (And where he goes to have it thrown him, in good time: picked as he sets
	// off there.)
	let postSpot: [number, number] | undefined;
	// (THREE SECONDS: by the lane, not a foot in it, with longer left than he may
	// stay in there for the shot. Stood on the line of it, waiting for the ball or
	// at work, he had to be out again just as he was to go up.)
	const byLane = (x: number, y: number, left: number): [number, number] =>
		left > POST_IN_BY && toLeaveLane(x, y) > 0 ? outOfLane(x, y, x, y) : [x, y];
	const postSpotFrom = (t: number, x0: number, y0: number) => {
		const side = spot[1] >= RIM_Y ? 1 : -1;
		const cand = Array.from({ length: POST_DRAWS }, (): [number, number] => {
			const [x, y] = postCatch(postRng, side);
			return byLane(
				Math.max(CATCH_IN, RIM_X + x),
				RIM_Y + y,
				postL + POST_BEFORE,
			);
		});
		const far = postFar((rel - postL - t) / 10);
		const lw = Float64Array.from(
			cand,
			([x, y]) =>
				postWay(
					Math.hypot(x - spot[0], y - spot[1]),
					postL / 10,
					Math.hypot(spot[0] - RIM_X, spot[1] - RIM_Y) -
						Math.hypot(x - RIM_X, y - RIM_Y),
				) - Math.max(0, Math.hypot(x - x0, y - y0) - far),
		);
		return cand[pickFrom(lw, postRng)]!;
	};
	let postU = 0;
	let postWork: PostWork | undefined;
	const postingAt =
		(t: number) =>
		(ahead: number): { x: number; y: number } => {
			// (His work begins as he has it - or, had it early, once it is time.)
			postWork ??= {
				t,
				at: [gen[(t * 10 + holder) * 2]!, gen[(t * 10 + holder) * 2 + 1]!],
				v: [S.V[t * 20 + 2 * holder]!, S.V[t * 20 + 2 * holder + 1]!],
				to: spot,
				rel,
			};
			return postPlace(postWork, t + ahead);
		};
	const clearedAt = new Array<number>(10).fill(-1);
	// (His last catch down there, to be kept a while before he shoots it, a
	// post-up or not: LOW_KEPT.)
	const lowKept = (j: number, x: number, y: number, c: number): boolean =>
		j === shooter &&
		rel - c >= LOW_KEPT &&
		Math.hypot(x - RIM_X, y - RIM_Y) < LOW_RIM;
	const postAcross = (
		t: number,
		c: number | undefined,
		p: { j: number; lx: number; ly: number } | undefined = plan,
	): number | undefined =>
		postL <= 0
			? c === undefined
				? holder === shooter &&
					Number.isFinite(caughtAt) &&
					caughtAt >= 0 &&
					caughtAt <= t &&
					lowKept(
						holder,
						gen[(caughtAt * 10 + holder) * 2]!,
						gen[(caughtAt * 10 + holder) * 2 + 1]!,
						caughtAt,
					) &&
					rimFrom(t, holder) < LOW_RIM
					? gen[(t * 10 + holder) * 2 + 1]!
					: undefined
				: p && !(p === plan && plan.early) && lowKept(p.j, p.lx, p.ly, c)
					? p.ly
					: undefined
			: c === undefined
				? backedUp(t)
					? gen[(t * 10 + holder) * 2 + 1]!
					: undefined
				: rel - c <= postL + POST_CLEARS
					? spot[1]
					: undefined;
	// (His last catch no later than this before the shot, tenths.)
	const lastTo = Number.isFinite(ownL) ? Math.max(lastF, ownL) : lastF;
	// (He shoots it off the pass, whoever it comes from: this long after it,
	// tenths. 0: not so, or nobody knows.)
	const offPass =
		ast >= 0 && lastF <= NEXT_SHOOTS
			? Math.max(lastF, NEXT_USUAL)
			: ownL >= 0 && lastTo <= NEXT_SHOOTS
				? lastTo
				: 0;
	// (In the air to him for a three he shoots off it.)
	const threeOff = (fl: { to: number; c: number }): boolean =>
		fl.to === shooter &&
		rel - fl.c <= NEXT_SHOOTS &&
		closeClass(Math.hypot(S.spot[0] - RIM_X, S.spot[1] - RIM_Y)) === 0;
	// HIS PASS FOR THE SHOT (ownTouch.ts assistFirst): the man it starts
	// with, the one the box score credits with the pass for the basket,
	// gives it straight to the shooter as NBA ones did, as long a trip - or
	// first plays it to another and has it back to give. Drawn here, from its
	// own stream; true: his first pass is to the shooter, false: to another,
	// undefined: no such word. (Left to the planner, he looked elsewhere first
	// a fifth of the time with 3-6 s to the shot, NBA never.)
	const astFirst =
		ast >= 0 &&
		holder === ast &&
		r.made === true &&
		(cfg.assistFirst ?? 1) !== 0
			? rngOf((seed ^ 0xd3a2646c) >>> 0).next() < assistFirst(trip)
			: undefined;
	const hd = new Int8Array(n).fill(-1);
	const onIt = new Uint8Array(n);
	// (With it still in his hands - inHand.ts - since when, the steps he has
	// taken with it, and his pivot foot once it is down.)
	const ballRng = rngOf((seed ^ 0x1f83d9ab) >>> 0);
	let inHand = st.dribbles !== true;
	// (And when he set off with it, and when it is down.)
	let setOff = -Infinity;
	let downAt = inHand ? Infinity : t0;
	let gotAt = t0 - (st.held ?? 20);
	// (How far it was thrown to him, ft.)
	let thrown: number | undefined;
	let handSteps = 0;
	let steppedAt = Math.max(2, gotAt);
	let pivot: [number, number] | undefined;
	// (Over it already, whether he could pull up there or not.)
	let over = false;
	const flightFrames = (d: number) =>
		d < 6 ? 0 : Math.round((cfg.flightA + cfg.flightB * d) * 10);
	// (How long till it is thrown to man j, tenths, from t - Infinity if he is
	// not whom the plan has it going to next.)
	const throwTo = (j: number, t: number): number => {
		if (!plan || plan.j !== j || holder < 0 || j === holder || flight) {
			return Infinity;
		}
		const dP = Math.hypot(
			plan.lx - gen[(t * 10 + holder) * 2]!,
			plan.ly - gen[(t * 10 + holder) * 2 + 1]!,
		);
		return Math.max(0, plan.c - Math.max(flightFrames(dP), airLeast(dP)) - t);
	};

	// HOW LONG TILL IT IS THROWN TO EACH OF THEM, tenths, as far as it is known,
	// and what comes of it: what his man is off him by (reads.ts: helpsOff). One
	// who is to shoot a three gets it so long before he does, whoever has it now.
	const helpW = cfg.helpsOff ?? 1;
	const leftGoes = new Float64Array(10);
	const leftWhat: LeftFor[] = Array.from({ length: 10 }, () => "in");
	const leaveNow = (t: number): void => {
		if (helpW <= 0) {
			return;
		}
		if (flight) {
			// (On its way: as it was thrown.)
			for (let m = 0; m < 10; m++) {
				leftGoes[m] = m === flight.to ? 0 : Infinity;
			}
			return;
		}
		leftGoes.fill(Infinity);
		if (driftW > 0 && holder !== shooter && t < rel - LEFT_SHOT) {
			leftGoes[shooter] = rel - LEFT_SHOT - t;
			leftWhat[shooter] = "three";
		}
		if (plan && plan.j !== holder && !plan.hand) {
			const { j } = plan;
			const goes = throwTo(j, t);
			const left = j === shooter ? rel - t - goes : Infinity;
			leftGoes[j] = goes;
			leftWhat[j] =
				left <= (driftW > 0 ? LEFT_THREE : LEFT_TWO)
					? driftW > 0
						? "three"
						: "two"
					: Math.hypot(plan.lx - RIM_X, plan.ly - RIM_Y) >= SHOT_KEY_THREE
						? "out"
						: "in";
		}
	};

	// (How long the man with it still has it, s: till he throws it, as the ball
	// plan has it, or to his own shot.)
	const hisLeft = (t: number): number =>
		(plan && plan.j !== holder ? throwTo(plan.j, t) : rel - t) / 10;

	const velAt = (t: number) => {
		const v = new Float32Array(20);
		for (let k = 0; k < 20; k++) {
			v[k] = back(gen, 20, t, k);
		}
		return v;
	};

	// HIS CLOCK: the planner's when is the next catch from the man's own
	// catch (or from the start, for the man it starts with) - fitted on NBA
	// men asked as they caught it. Asked again while he still has it (he
	// looked and the way was shut, see LANE_WAIT), it is that same clock,
	// already run on: of its timing, only what is still to come - not a
	// fresh one, as if he had only now caught it. (Asked afresh, a man who
	// looked and held on was drawn a whole new hold, and again, and the
	// longer he had it the less likely he was to let it go in the next
	// second: having caught it 0-1 / 4-5 / 5-6 s before, 0.44 / 0.40 / 0.41,
	// NBA 0.41 / 0.48 / 0.52 (21 SportVU games, half court); 5.9% of touches
	// held over 6 s, NBA 4.0% - 40% of those a pass looked at and held. Now
	// 0.44 / 0.47 / 0.48 and 4.7%, 6 whole games, with the pass for the shot
	// below.) The tenth it started.
	let clockAt = t0;
	// (How long before he is to throw it he looks to: READY.)
	const readyRng = rngOf((seed ^ 0x428a2f98) >>> 0);
	const LW0 = { ...LANE_WAIT, ...cfg.laneWait };
	// (The nearest defender to the line from the man with it to man j - each
	// where he is going to be `ahead` seconds on, its ends not counted - ft.)
	const laneNear = (
		t: number,
		j: number,
		ends: number,
		ahead: number,
	): number => {
		const at = (m: number, c: 0 | 1) =>
			gen[(t * 10 + m) * 2 + c]! +
			(ahead > 0 ? back(gen, 20, t, 2 * m + c) * ahead : 0);
		const ax = gen[(t * 10 + holder) * 2]!;
		const ay = gen[(t * 10 + holder) * 2 + 1]!;
		const bx = at(j, 0);
		const by = at(j, 1);
		const L = Math.hypot(bx - ax, by - ay);
		let near = Infinity;
		for (let m = 0; L > 2 * ends && m < 10; m++) {
			if (off[m]) {
				continue;
			}
			const px = at(m, 0) - ax;
			const py = at(m, 1) - ay;
			const u = (px * (bx - ax) + py * (by - ay)) / L;
			if (u > ends && u < L - ends) {
				near = Math.min(near, Math.abs(px * (by - ay) - py * (bx - ax)) / L);
			}
		}
		return near;
	};
	// (The chance the man with it lets it go down a way this near a
	// defender, ft, from where he is to one `to` ft from the rim: see LANE_WAIT.)
	const wayOk = (t: number, near: number, to: number): number => {
		const top = LW0.ok.length - 1;
		const share = LW0.from
			? wayShare(
					Math.hypot(
						gen[(t * 10 + holder) * 2]! - RIM_X,
						gen[(t * 10 + holder) * 2 + 1]! - RIM_Y,
					),
					to,
				)
			: 1;
		const e = Math.min(top - 1e-6, near * share);
		const b = Math.floor(e);
		return LW0.ok[b]! + (LW0.ok[b + 1]! - LW0.ok[b]!) * (e - b);
	};
	// The planner: who next, when, where - within the sim's result.
	const whereOn = (cfg.catchWhere ?? 1) !== 0;
	const reachOn = (cfg.catchReach ?? 1) !== 0;
	const samplePlan = (
		t: number,
		xy: Float32Array,
		v: Float32Array,
		waited = 0,
		now = 0,
		// (Only this man, coming off a screen so - offLook.ts.)
		only = -1,
		look?: Look,
	) => {
		const rem = rel - t;
		// (Asked again after he waited `waited` tenths for the way to open:
		// that wait is part of the planner's time to the next catch - NBA
		// men's catches came when the way was open, their waits in them -
		// not added on top of it. His clock is read as run to when he was
		// due, and the wait taken off what is drawn.)
		const wc = (cfg.waitCounts ?? 1) !== 0 ? waited : 0;
		// (How long his clock has run, tenths.)
		const since =
			(cfg.holdClock ?? 1) !== 0 ? Math.max(0, t - clockAt - wc) : 0;
		const { ctx, per, mates } = planFeats(
			xy,
			v,
			off,
			posc,
			holder,
			shooter,
			ast,
			spot,
			kind,
			rem / 10,
			S.SC[t]!,
			npass,
			(t - goT) / 10,
		);
		// (His own touch begun: he keeps it from here.)
		if (holder === shooter && ownL >= 0 && rem <= ownL + OWN_SLACK) {
			return { ctx, per, mates, plan: undefined };
		}
		const { pick, dt, m } = plannerApply(
			N,
			ratedCtx(ctx, holder),
			ratedPer(per, mates),
			N.planner,
			st.sys?.p,
		);
		// OFF THE GLASS (boardHold.ts): the man down with an offensive board,
		// before his first pass, has the next man catch it when NBA rebounders'
		// did, by how far in he came down with it - not when the planner,
		// which never saw a trip begin off the glass, has a man bringing it up
		// into the set pass it. (Each mate's timing so; who gets it, the
		// planner's.)
		if (boardRim >= 0 && npass === 0 && holder === st.holder) {
			// (From his catch: the time he has had it, his waits for the way
			// to open in it - the NBA ones' are.)
			const had = Math.max(0, Math.round((st.held ?? 0) + wc));
			for (let q = 0; q < dt.length; q++) {
				dt[q] = boardBins(boardRim, had, dt[q]!.length);
			}
		} else {
			// (As long as he keeps it, who he is - patience.ts.)
			const lets =
				passRate(
					npass === 0 ? startPatience : patience[holder]!,
					npass === 0,
					PT[0],
				) * LETS;
			for (const d of dt) {
				atRate(d, lets);
			}
		}
		const lp = Float64Array.from(pick);
		const allow = [
			true,
			true,
			true,
			true,
			holder === shooter &&
				!playOn &&
				ownL < 0 &&
				(ast < 0 || lastPasser === ast),
		];
		// (Free to give it to the shooter to play on: not where the word on the
		// first pass says whose it is.)
		const ks = mates.indexOf(shooter);
		const mayEarly =
			ks >= 0 &&
			(cfg.earlyTouch ?? EARLY_W) > 0 &&
			!(astFirst !== undefined && npass === 0 && holder === ast);
		const needF = lastTo + 3;
		if (rem < needF) {
			if (holder === shooter && allow[4]) {
				return { ctx, per, mates, plan: undefined };
			}
			for (let k = 0; k < 4; k++) {
				allow[k] = mates[k] === shooter;
			}
		}
		// (The man it starts with, before his first pass, credited with the
		// one for the shot: to the shooter or not, as drawn - if any pass
		// the word leaves him is.)
		if (astFirst !== undefined && npass === 0 && holder === ast) {
			const kept = allow.map(
				(a, k) => a && k < 4 && (mates[k] === shooter) === astFirst,
			);
			if (kept.some(Boolean)) {
				allow.splice(0, 5, ...kept);
			}
		}
		// Each mate's catch: no sooner than the ball can be there (his hands
		// through the catch he made, the least air to him); no later than
		// leaves the shooter his last catch in time - after any other man's,
		// that man's hands through it and the least air on to the shooter.
		// (A pass to a man who could not have it in time is not thrown; the
		// shooter's own always may be, as soon as it can be.)
		// (Nor before the screen that came with the pass to him is set.)
		const wait = Math.max(
			0,
			caughtAt + HOLD_LEAST - t,
			withPass?.u === holder && t <= withPass.at
				? withPass.at + SCR_ON.run - t
				: 0,
		);
		const apart = (a: number, b: number) =>
			Math.hypot(xy[2 * a]! - xy[2 * b]!, xy[2 * a + 1]! - xy[2 * b + 1]!);
		// (His own touch to come: the pass to him is his last - caught within
		// OWN_SLACK of when it begins; one sooner, to be played on and had
		// back, is below.)
		// (Nor before he is over half court himself, once the ball is.)
		const soon = mates.map((j) =>
			Math.max(
				wait + airLeast(apart(holder, j)),
				front ? overIn(xy[2 * j]!, v[2 * j]!) : 0,
				j === shooter && Number.isFinite(ownL) && ownL >= 0
					? rem - lastTo - OWN_SLACK
					: 0,
			),
		);
		const late = mates.map((j) =>
			j === shooter
				? rem - lastTo
				: rem - lastTo - HOLD_LEAST - airLeast(apart(j, shooter)),
		);
		// (A shot off no credited pass: how likely a mate's catch c tenths on is
		// to be followed by the shooter's own touch when it is due, that far
		// from him - ownTouch.ts ownWay. Else, and for the shooter, all one.)
		// (Squared: fitted to how often a mate 28 ft and more from the shooter
		// had it in the second and a third before his own touch, 2,102 NBA
		// trips replayed.)
		const wayOn = (cfg.ownWay ?? 1) !== 0 && Number.isFinite(ownL) && ownL >= 0;
		const onWay = (j: number, c: number): number => {
			if (j === shooter || holder === shooter) {
				return 1;
			}
			const off = apart(j, shooter);
			const w = wayOn ? ownWay((rem - lastTo - c) / 10, off) : 1;
			return w * w * farFromShot(off);
		};
		// (Asked again with it in his hands a while: how far off a man can be
		// and catch it that soon - soonFar.ts.)
		const soonOn = (cfg.soonFar ?? 1) !== 0 && !look;
		// (And the man he had it from, as seldom straight back as NBA men gave it
		// back: gaveIt.ts.)
		const gave = !look && npass > 0 ? mates.indexOf(lastPasser) : -1;
		const others = gave >= 0 ? othersThen(pick, dt, gave) : undefined;
		const inTime = (j: number, c: number): number => {
			const far = soonOn ? soonFar(since > 0, c, apart(holder, j)) : 1;
			return others === undefined
				? far
				: far *
						(j === lastPasser
							? backAgain((since + c) / 10)
							: others[
									Math.min(others.length - 1, Math.max(0, (since + c) >> 1))
								]!);
		};
		// (Looking elsewhere, due to let it go: only a man who can have it
		// now, the ball there within `look` tenths of as soon as it can be,
		// by how open the way to him is - see LANE_WAIT.)
		if (now > 0 && LW0.ok.length > 1) {
			allow[4] = false;
			for (const [k, j] of mates.entries()) {
				late[k] = Math.min(late[k]!, wait + airLeast(apart(holder, j)) + now);
				allow[k] &&= soon[k]! <= late[k]!;
				lp[k] =
					lp[k]! +
					Math.log(
						Math.max(
							wayOk(
								t,
								laneNear(t, j, LW0.flightEnds, WAY_AHEAD),
								Math.hypot(xy[2 * j]! - RIM_X, xy[2 * j + 1]! - RIM_Y),
							),
							1e-3,
						),
					);
			}
		}
		for (let k = 0; k < 4; k++) {
			if (
				allow[k] &&
				soon[k]! > late[k]! &&
				!(mates[k] === shooter && holder !== shooter)
			) {
				allow[k] = false;
			}
		}
		// (How likely man i can be at (x, y) c tenths on, as he is going: log.)
		const reachAtLog = (i: number, x: number, y: number, c: number): number => {
			if (!reachOn) {
				return 0;
			}
			const f = goingOn(c) / 10;
			return reachLog(
				Math.hypot(
					x - xy[2 * i]! - v[2 * i]! * f,
					y - xy[2 * i + 1]! - v[2 * i + 1]! * f,
				),
				c,
			);
		};
		// (How likely, over the planner's, mate k catches it c tenths on, by all
		// the places it has for him then: that he can be there, and - no shot of
		// his to come - that NBA men caught theirs there. Who, when and where go
		// by it together: picked by himself, then timed, then placed, a man in
		// by the rim due it soon could be nowhere else. Worked out at PLACE_AT
		// for a man as he is first asked about.)
		// (And that the other mates leave him the room there that NBA ones did:
		// clearOut.ts caughtRoom - each as he is going, half a second on at the
		// most.)
		const caughtW = cfg.caughtRoom ?? 1;
		const roomRow = new Float64Array(CAUGHT_ROW);
		// (And a mate of the man who is to shoot a three, as far from where he will
		// as theirs were: shotKey.ts MATE_HAS.)
		const roomLog = (i: number, x: number, y: number, c: number): number => {
			let sum =
				driftW > 0 && i !== shooter
					? mateHas(
							cfg.mateHas ?? MATE_HAS,
							(rem - c) / 10,
							Math.hypot(x - spot[0], y - spot[1]),
						)
					: 0;
			if (
				caughtW <= 0 ||
				!caughtRow(Math.hypot(x - RIM_X, y - RIM_Y), roomRow)
			) {
				return sum;
			}
			const ahead = Math.min(c, 5) / 10;
			for (const q of mates) {
				if (q !== i) {
					const dx = x - xy[2 * q]! - v[2 * q]! * ahead;
					const dy = y - xy[2 * q + 1]! - v[2 * q + 1]! * ahead;
					sum += caughtW * caughtRoom(roomRow, Math.sqrt(dx * dx + dy * dy));
				}
			}
			return sum;
		};
		// (`plays`: the shooter, to play it on and have it back.)
		const placed: (number[] | undefined)[] = [];
		const placeOdds = (k: number, c: number, plays = false): number => {
			const i = mates[k]!;
			const rim = whereOn && (i !== shooter || plays);
			if (!reachOn && !rim) {
				return 1;
			}
			const o = (placed[plays ? 4 : k] ??= PLACE_AT.map((at) =>
				Math.max(
					1e-4,
					caughtOdds(
						plannerWhere(N, m[k]!, at / 10),
						xy[2 * i]!,
						xy[2 * i + 1]!,
						(x, y) =>
							(front && x > OVER_HALF
								? 0
								: Math.exp(reachAtLog(i, x, y, at) + roomLog(i, x, y, at))) *
							(rim
								? caughtAtOdds(Math.hypot(x - RIM_X, y - RIM_Y), cfg.catchAt)
								: 1),
					),
				),
			));
			let b = 0;
			while (b < PLACE_AT.length - 2 && c > PLACE_AT[b + 1]!) {
				b++;
			}
			const u = (c - PLACE_AT[b]!) / (PLACE_AT[b + 1]! - PLACE_AT[b]!);
			return o[b]! + (o[b + 1]! - o[b]!) * Math.max(0, Math.min(1, u));
		};
		// (Off the glass: NBA rebounders' times to the next catch have in them how
		// long a mate took to be there for it. So where the four can be by then
		// says who gets it, not when: each time stays as likely, over all of them,
		// as it was theirs. Counted in both, he had it 0.3 s too long.)
		if (boardRim >= 0 && npass === 0 && holder === st.holder) {
			const top = Math.max(...mates.map((_, q) => pick[q]!));
			const share = mates.map((_, q) =>
				allow[q] ? Math.exp(pick[q]! - top) : 0,
			);
			for (let b = 0; b < dt[0]!.length; b++) {
				const c = 2 * b + 1 - since;
				let sum = 0;
				for (const [q, j] of mates.entries()) {
					if (share[q]! > 0 && c + 1 >= soon[q]! && c <= late[q]!) {
						sum +=
							share[q]! *
							onWay(j, c) *
							inTime(j, c) *
							(j === shooter ? 1 : placeOdds(q, c));
					}
				}
				for (const d of dt) {
					d[b] = d[b]! - Math.log(Math.max(sum, 1e-3));
				}
			}
		}
		// HE HAS IT SOONER, PLAYS IT ON AND HAS IT BACK: the shooter is one of
		// the five till then. Each catch of his that leaves the time for it, as
		// likely as the planner has it (fitted on NBA passes to the man who
		// shot it next, his last or not) times how often NBA ones with that
		// long left played it on (ownTouch.ts playedOn).
		let early: Float64Array | undefined;
		let earlyLp = -Infinity;
		const eLo = ks >= 0 ? wait + airLeast(apart(holder, shooter)) : 0;
		if (mayEarly) {
			const away = 2 * (HOLD_LEAST + 2);
			let eHi = rem - lastTo - Math.max(away, ownL >= 0 ? OWN_SLACK + 1 : 0);
			if (now > 0) {
				eHi = Math.min(eHi, eLo + now);
			}
			if (eHi >= eLo) {
				const d = dt[ks]!;
				let mx = -Infinity;
				for (let b = 0; b < d.length; b++) {
					mx = Math.max(mx, d[b]!);
				}
				let all = 0;
				for (let b = 0; b < d.length; b++) {
					all += Math.exp(d[b]! - mx);
				}
				early = new Float64Array(eHi - eLo + 1).fill(-Infinity);
				let sum = 0;
				for (let c = eLo; c <= eHi; c++) {
					const b = Math.floor((c + since) / 2);
					if (b < d.length) {
						const e =
							(Math.exp(d[b]! - mx) / 2) *
							playedOn((rem - c) / 10) *
							inTime(shooter, c) *
							placeOdds(ks, c, true);
						early[c - eLo] = Math.log(Math.max(e, 1e-30));
						sum += e;
					}
				}
				if (sum > 0) {
					earlyLp =
						lp[ks]! + Math.log((sum / all) * (cfg.earlyTouch ?? EARLY_W));
				}
			}
		}
		if (!allow.some(Boolean) && earlyLp === -Infinity) {
			return { ctx, per, mates, plan: undefined };
		}
		for (let k = 0; k < 5; k++) {
			if (!allow[k]) {
				lp[k] = -Infinity;
			}
		}
		// (Each pass as likely as the planner has it, times how much of its
		// own timing for it falls between the soonest and the latest it may
		// be caught - not every pass kept as likely and its timing squeezed
		// into what is left: with little time, the ball goes where the time
		// is. The planner's 0.2 s bins, as drawn below.)
		// (The pass to the shooter for a shot off the pass - its timing his
		// NBA hold's, see rimHold.ts and jumpHold.ts: weighed as the own
		// touch's is, by the planner's timing for it times how likely NBA
		// shooters' hold is to leave his catch within OWN_SLACK of then -
		// not by the planner's timing alone, all of which fits. Weighed by
		// it alone, the man with it picked the shooter whatever the time
		// left, then held it till the shooter's hold let it go: with 8 s and
		// more to the shot, passers to the shooter kept it 5.0 s (median),
		// NBA 2.8 - mostly the man who brought it up, holding for a late
		// assist - and trips of 10-14 s had 2.6 passes, NBA 2.9.)
		const holdFit =
			(cfg.shotFit ?? 1) !== 0 &&
			ownL < 0 &&
			(rimShot || (jumper && (cfg.jumpHold ?? 1) !== 0));
		for (let q = 0; q < 4 && (cfg.planFit ?? 1) !== 0; q++) {
			if (!allow[q]) {
				continue;
			}
			const d = dt[q]!;
			if (holdFit && mates[q] === shooter) {
				// (The shooter's NBA hold, s tenths from his catch to the
				// shot, as the pass for it is timed below.)
				const hp = new Float64Array(rem + 2);
				if (rimShot) {
					holdLogs(rem, 0, hp);
					atRate(hp, fedRate);
				} else {
					const had = Number.isFinite(caughtAt)
						? Math.max(rem, rel - caughtAt)
						: rem;
					jumpHoldLogs(
						kind === KINDS.indexOf("three"),
						ast >= 0,
						had,
						0,
						hp,
						fedRate,
					);
				}
				const cum = new Float64Array(hp.length + 1);
				for (let h = 0; h < hp.length; h++) {
					cum[h + 1] = cum[h]! + Math.exp(hp[h]!);
				}
				const off = rimShot ? 1 : 0;
				let mx = -Infinity;
				for (let b = 0; b < d.length; b++) {
					mx = Math.max(mx, d[b]!);
				}
				let all = 0;
				for (let b = 0; b < d.length; b++) {
					all += Math.exp(d[b]! - mx);
				}
				let fit = 0;
				for (let c = Math.max(1, soon[q]!); c <= late[q]!; c++) {
					const b = Math.floor((c + since) / 2);
					const h = Math.min(hp.length - 1, rem - c + off);
					if (b < d.length && h >= 0) {
						const lo = Math.max(0, h - OWN_SLACK);
						fit +=
							(Math.exp(d[b]! - mx) / 2) *
							inTime(shooter, c) *
							(cum[h + 1]! - cum[lo]!);
					}
				}
				lp[q] = lp[q]! + Math.log(Math.max(fit / all, 1e-6));
				continue;
			}
			const hi = Math.max(1, Math.floor((late[q]! + since) / 2));
			const lo = Math.max(1, Math.ceil((soon[q]! + since) / 2) - 1);
			let mx = -Infinity;
			for (let b = 0; b < d.length; b++) {
				mx = Math.max(mx, d[b]!);
			}
			let all = 0;
			let fit = 0;
			for (let b = 0; b < d.length; b++) {
				const e = Math.exp(d[b]! - mx);
				all += e;
				if (b >= lo && b < hi) {
					const c = 2 * b + 1 - since;
					fit += e * onWay(mates[q]!, c) * inTime(mates[q]!, c);
				}
			}
			lp[q] = lp[q]! + Math.log(Math.max(fit / all, 1e-6));
		}
		// (And as likely as there is a place for him to, by then: over his
		// timing, in the time it may be caught - catchWhere.ts.)
		for (let q = 0; q < 4; q++) {
			if (!allow[q] || mates[q] === shooter) {
				continue;
			}
			const d = dt[q]!;
			const lo = Math.max(1, Math.ceil((soon[q]! + since) / 2) - 1);
			const hi = Math.max(lo + 1, Math.floor((late[q]! + since) / 2));
			let mx = -Infinity;
			for (let b = lo; b < Math.min(hi, d.length); b++) {
				mx = Math.max(mx, d[b]!);
			}
			let all = 0;
			let odds = 0;
			for (let b = lo; b < Math.min(hi, d.length); b++) {
				const c = 2 * b + 1 - since;
				const e =
					Math.exp(d[b]! - mx) * onWay(mates[q]!, c) * inTime(mates[q]!, c);
				all += e;
				odds += e * placeOdds(q, c);
			}
			if (all > 0) {
				lp[q] = lp[q]! + Math.log(odds / all);
			}
		}
		// (To the shooter: early, or for his shot - as likely as each.)
		let isEarly = false;
		if (earlyLp > -Infinity) {
			const m0 = Math.max(earlyLp, lp[ks]!);
			const e = Math.exp(earlyLp - m0);
			const l = Math.exp(lp[ks]! - m0);
			lp[ks] = m0 + Math.log(e + l);
			isEarly = rng.next() < e / (e + l);
		}
		// (How likely each was, of the passes.)
		const odds = new Array<number>(10).fill(0);
		let most = -Infinity;
		for (let q = 0; q < 4; q++) {
			most = Math.max(most, lp[q]!);
		}
		let sum = 0;
		for (let q = 0; q < 4; q++) {
			odds[mates[q]!] = Math.exp(lp[q]! - most);
			sum += odds[mates[q]!]!;
		}
		for (let q = 0; q < 4; q++) {
			odds[mates[q]!] = odds[mates[q]!]! / sum;
		}
		const k = only >= 0 ? mates.indexOf(only) : pickFrom(lp, rng);
		if (k === 4 || lp[k] === -Infinity) {
			return { ctx, per, mates, plan: undefined };
		}
		const j = mates[k]!;
		isEarly &&= j === shooter;
		// (When a man coming off a screen catches it, lo tenths on and after: as
		// NBA ones did - offLook.ts - as often as there is a place for him to
		// by then. By its time alone, a man still in by the rim was thrown it
		// there, before he was out to where the planner has him catch it.)
		const lookLogs = (l: Look, lo: number, out: Float64Array) => {
			lookWhen(l, since / 10, lo, lo + out.length - 1, out);
			for (const [c, o] of out.entries()) {
				out[c] = Math.log(o) + Math.log(placeOdds(k, lo + c));
			}
		};
		let dtf: number;
		let dts: number;
		// (The pass for his shot at the rim: when, by the tenth, too by how
		// long after it NBA ones let it go - see rimHold.ts.)
		const timed = j === shooter && rimShot && ownL < 0 && !isEarly;
		const jTimed =
			j === shooter &&
			jumper &&
			ownL < 0 &&
			!isEarly &&
			(cfg.jumpHold ?? 1) !== 0;
		const cLo = Math.max(2, soon[k]!);
		const cHi = late[k]!;
		const lc =
			(timed || jTimed || look) && cHi >= cLo
				? new Float64Array(cHi - cLo + 1)
				: undefined;
		if (lc && timed) {
			// (Caught c tenths on, let go rem - c + 1 tenths after - the
			// tracking counts the tenth he lets it go in.)
			const hl = new Float64Array(cHi - cLo + 1);
			holdLogs(rem, rem - cHi + 1, hl);
			atRate(hl, fedRate);
			for (let c = cLo; c <= cHi; c++) {
				lc[c - cLo] = hl[cHi - c]!;
			}
		} else if (lc && jTimed) {
			// (Caught c tenths on, let go rem - c tenths after - by how long
			// the man with it has had since he caught it, when he has looked
			// elsewhere first.)
			const hl = new Float64Array(cHi - cLo + 1);
			const had = Number.isFinite(caughtAt)
				? Math.max(rem, rel - caughtAt)
				: rem;
			jumpHoldLogs(
				kind === KINDS.indexOf("three"),
				ast >= 0,
				had,
				rem - cHi,
				hl,
				fedRate,
			);
			for (let c = cLo; c <= cHi; c++) {
				lc[c - cLo] = hl[cHi - c]!;
			}
		}
		// (And as likely as the planner's own timing for the pass has it:
		// the shooter's hold says how long before the shot he catches it, the
		// planner how long the man with it keeps it first - both NBA's, so
		// each catch counted by both. By the shooter's hold alone, the pass
		// came as late as the shot allowed: the man with it held on through
		// whatever time there was - the last pass, 5 to 8 s from his catch
		// to the shot, kept 0.70 of it, NBA 0.58; 8 s or more, 0.73, NBA
		// 0.54 - and the shooter caught it once, at the end: he had it and
		// moved it on before his shot 0.15 times a shot, NBA 0.18 (now
		// 0.18). Where the planner's timing has none of them, the shooter's
		// hold alone.)
		if (lc && look) {
			// (Off a screen: when NBA ones were caught - offLook.ts.)
			const w = new Float64Array(lc.length);
			lookLogs(look, cLo, w);
			for (let c = cLo; c <= cHi; c++) {
				lc[c - cLo] = lc[c - cLo]! + w[c - cLo]!;
			}
		} else if (lc && (cfg.shotJoin ?? 1) !== 0) {
			const d = dt[k]!;
			let mx = -Infinity;
			for (let b = 0; b < d.length; b++) {
				mx = Math.max(mx, d[b]!);
			}
			let all = 0;
			for (let b = 0; b < d.length; b++) {
				all += Math.exp(d[b]! - mx);
			}
			const norm = mx + Math.log(all) + Math.log(2);
			const lcJ = new Float64Array(lc.length);
			let any = false;
			for (let c = cLo; c <= cHi; c++) {
				const b = Math.floor((c + since) / 2);
				const add = b < d.length ? d[b]! - norm : -Infinity;
				any ||= Number.isFinite(add);
				lcJ[c - cLo] = lc[c - cLo]! + add;
			}
			if (any) {
				lc.set(lcJ);
			}
		}
		if (lc && soonOn) {
			for (let c = cLo; c <= cHi; c++) {
				lc[c - cLo] = lc[c - cLo]! + Math.log(inTime(j, c));
			}
		}
		if (isEarly) {
			if (look) {
				// (Off a screen, to play it on: when they were caught too.)
				const w = new Float64Array(early!.length);
				lookLogs(look, eLo, w);
				for (let e = 0; e < w.length; e++) {
					early![e] = w[e]! + Math.log(playedOn((rem - eLo - e) / 10));
				}
			}
			dtf = eLo + pickFrom(early!, rng);
			dts = dtf / 10;
		} else if (lc && lc.some(Number.isFinite)) {
			dtf = cLo + pickFrom(lc, rng);
			dts = dtf / 10;
		} else {
			// (When, by 0.2 s: the b-th caught 2b to 2b + 2 tenths on - within
			// the soonest and latest above, as far as the 0.2 s allow.)
			// (On his clock, as run - see clockAt.)
			const dl = Float64Array.from(dt[k]!);
			const hi = Math.max(1, Math.floor((late[k]! + since) / 2));
			for (let b = hi; b < dl.length; b++) {
				dl[b] = -Infinity;
			}
			const lo = Math.max(1, Math.ceil((soon[k]! + since) / 2) - 1);
			for (let b = 0; b < Math.min(lo, dl.length); b++) {
				dl[b] = -Infinity;
			}
			if (!dl.some(Number.isFinite)) {
				dl[Math.min(lo, dl.length - 1)] = 0;
			}
			if (j !== shooter) {
				for (const [b, d] of dl.entries()) {
					const c = 2 * b + 1 - since;
					dl[b] =
						d +
						Math.log(placeOdds(k, c)) +
						Math.log(onWay(j, c)) +
						Math.log(inTime(j, c));
				}
			}
			const b = pickFrom(dl, rng);
			const drawn = (b + rng.next()) * 0.2 - since / 10;
			// (Ready before then, to have the waits for the way in it: READY.)
			const ready =
				j !== shooter && now === 0 && waited === 0
					? Math.min(
							drawn / 2,
							((cfg.readyW ?? 1) *
								READY[Math.floor(readyRng.next() * READY.length)]!) /
								10,
						)
					: 0;
			const rest = drawn - wc / 10 - ready;
			const dtf0 = Math.max(2, Math.round(rest * 10));
			dtf = Math.max(soon[k]!, Math.min(dtf0, late[k]!), 2);
			dts = dtf === dtf0 && rest >= 0.2 ? rest : dtf / 10;
			// (His last pass, coming within OWN_SLACK of when his own touch
			// begins: caught then.)
			if (j === shooter && ownL >= 0 && rem - dtf <= lastTo + OWN_SLACK) {
				dtf = Math.max(soon[k]!, rem - lastTo, 2);
				dts = dtf / 10;
			}
		}
		const w = plannerWhere(N, m[k]!, dts);
		// (Caught on the floor: no NBA man takes a pass out of bounds.)
		const draw = (r: Rng): [number, number] => {
			const c = pickFrom(w.lw, r);
			const x =
				xy[2 * j]! + (w.mu[2 * c]! + Math.exp(w.ls[2 * c]!) * r.normal()) * 10;
			const y =
				xy[2 * j + 1]! +
				(w.mu[2 * c + 1]! + Math.exp(w.ls[2 * c + 1]!) * r.normal()) * 10;
			return [
				Math.min(farthest, Math.max(HANDLER_ROOM, x)),
				Math.min(50 - HANDLER_ROOM, Math.max(HANDLER_ROOM, y)),
			];
		};
		const farthest = front ? OVER_HALF : Infinity;
		const first = draw(rng);
		// (The shooter's catch, his jumper to follow: as far off his spot, and
		// as far out, as NBA shooters caught theirs that long before - see
		// shotCatch.ts - a few drawn, one kept as likely as each is, so.)
		const draws = cfg.catchDraws ?? 0;
		const forJumper = j === shooter && jumper && !isEarly;
		// (The shooter at the rim: as far out as his place among NBA men
		// catching theirs that long before such a shot, drawn - see
		// rimCatch.ts.)
		const rimW = cfg.rimCatchW ?? RIM_CATCH_W;
		// (And his last catch before his own touch, in the lane: as far out as
		// NBA men rated as he is caught theirs, that long before - ownCatchFar.)
		const ownAt =
			j === shooter &&
			!jumper &&
			Number.isFinite(ownL) &&
			ownL >= 0 &&
			below &&
			rem - dtf <= lastTo + OWN_SLACK;
		const rimAt =
			timed && rimW > 0 && DQ && DQ.length > 0
				? rankAt(Math.max(0, rem - dtf) / 10, rimCatchRank(rng.next()))
				: ownAt && rimW > 0
					? ownCatchFar(
							Math.max(0, rem - dtf) / 10,
							rimShot,
							r.made === true,
							ownCatchRng.next(),
							r.rated,
						)
					: undefined;
		// (His nearest other mate as it comes - not the passer - as each is
		// going, half a second on at the most.)
		const CR = cfg.catchRoom;
		const ahead = Math.min(dtf, 5) / 10;
		const roomAt = (x: number, y: number): number => {
			let best = Infinity;
			for (let m = 0; m < 10; m++) {
				if (m !== j && m !== holder && off[m]) {
					best = Math.min(
						best,
						Math.hypot(
							x - xy[2 * m]! - v[2 * m]! * ahead,
							y - xy[2 * m + 1]! - v[2 * m + 1]! * ahead,
						),
					);
				}
			}
			return best;
		};
		// (THE WAY TO THE CATCH: how near a defender comes to the way from
		// the man with it to a place, each as he is going at the throw - half
		// a second on at the most - not counting its ends, ft.)
		const CL = { ...CATCH_LANE, ...cfg.catchLane };
		const throwIn =
			Math.min(Math.max(0, dtf - airLeast(apart(holder, j))), CL.ahead) / 10;
		const hX = xy[2 * holder]! + v[2 * holder]! * throwIn;
		const hY = xy[2 * holder + 1]! + v[2 * holder + 1]! * throwIn;
		const wayOpen = (x: number, y: number): number => {
			const L = Math.hypot(x - hX, y - hY);
			let near = Infinity;
			for (let m = 0; L > 2 * CL.ends && m < 10; m++) {
				if (off[m]) {
					continue;
				}
				const px = xy[2 * m]! + v[2 * m]! * throwIn - hX;
				const py = xy[2 * m + 1]! + v[2 * m + 1]! * throwIn - hY;
				const u = (px * (x - hX) + py * (y - hY)) / L;
				if (u > CL.ends && u < L - CL.ends) {
					near = Math.min(near, Math.abs(px * (y - hY) - py * (x - hX)) / L);
				}
			}
			return near;
		};
		// (Thrown to him to post up: where NBA men were, on the side he shoots
		// it from, that he can be by then - postUp.ts.)
		const postIt =
			postL > 0 && j === shooter && rem - dtf <= lastTo + OWN_SLACK;
		const posted = (r: Rng): [number, number] => {
			const side = spot[1] >= RIM_Y ? 1 : -1;
			const cand = Array.from({ length: POST_DRAWS }, () => {
				const [x, y] = postCatch(r, side);
				return byLane(
					Math.max(CATCH_IN, RIM_X + x),
					RIM_Y + y,
					rem - dtf + POST_BEFORE,
				);
			});
			if (postSpot) {
				cand.push(postSpot);
			}
			const lw = Float64Array.from(cand, ([x, y]) => {
				const need = laneFt(Math.hypot(x - RIM_X, y - RIM_Y), CL.ft);
				const shut = Math.max(0, need - wayOpen(x, y));
				return (
					postWay(
						Math.hypot(x - spot[0], y - spot[1]),
						(rem - dtf) / 10,
						Math.hypot(spot[0] - RIM_X, spot[1] - RIM_Y) -
							Math.hypot(x - RIM_X, y - RIM_Y),
					) +
					reachAtLog(j, x, y, dtf) +
					POST_ROOM * roomLog(j, x, y, dtf) -
					(CL.w * shut * shut) / (2 * cfg.gsig * cfg.gsig) -
					// (By where he has gone for it.)
					(postSpot
						? ((x - postSpot[0]) ** 2 + (y - postSpot[1]) ** 2) /
							(2 * POST_ABOUT * POST_ABOUT)
						: 0)
				);
			});
			return cand[pickFrom(lw, r)]!;
		};
		const kept = (r: Rng, one: [number, number]): [number, number] => {
			if (postIt) {
				return posted(postRng);
			}
			if (
				draws <= 1 ||
				(!forJumper && CR === undefined && rimAt === undefined)
			) {
				return one;
			}
			const tau = Math.max(0, rem - dtf) / 10;
			const room = CR ? CR[Math.min(CR.length - 1, dtf)]! : 0;
			const kw = cfg.keepW ?? 1;
			const cand = [one];
			for (let q = 1; q < draws; q++) {
				cand.push(draw(r));
			}
			const soft = 2 * cfg.gsig * cfg.gsig;
			const outs = cand.map(([x, y]) => Math.hypot(x - RIM_X, y - RIM_Y));
			const ways = Float64Array.from(cand, ([x, y], q) => {
				const shut =
					CL.w > 0 ? Math.max(0, laneFt(outs[q]!, CL.ft) - wayOpen(x, y)) : 0;
				return (-CL.w * shut * shut) / soft;
			});
			// (How open the way is picks among the places about as far out, not
			// how far out: each beside those near it, weighed by how near. It asks
			// for less room in by the rim, where NBA ways are tight - so weighed
			// against all of them, a man thrown it out where his way was shut had
			// it in there instead: inside 12 ft 1.2 times as often as the planner
			// has it - catchWhere.ts.)
			if (whereOn && (j !== shooter || isEarly)) {
				let most = -Infinity;
				for (const w of ways) {
					most = Math.max(most, w);
				}
				const beside = outs.map((r) => {
					let sum = 0;
					let all = 0;
					for (const [q, o] of outs.entries()) {
						const k = Math.exp(-((o - r) ** 2) / (2 * WAY_BESIDE ** 2));
						sum += k * Math.exp(ways[q]! - most);
						all += k;
					}
					return most + Math.log(Math.max(sum / all, 1e-9));
				});
				for (const [q, b] of beside.entries()) {
					ways[q] = ways[q]! - b;
				}
			}
			const lw = Float64Array.from(cand, ([x, y], q) => {
				const crowd = CR ? Math.max(0, room - roomAt(x, y)) : 0;
				const off =
					rimAt === undefined
						? 0
						: Math.hypot(x - spot[0], y - spot[1]) - rimAt;
				const where =
					whereOn && (j !== shooter || isEarly)
						? Math.log(caughtAtOdds(outs[q]!, cfg.catchAt))
						: forJumper
							? shotCatchLog(
									kind === KINDS.indexOf("three"),
									tau,
									Math.hypot(x - spot[0], y - spot[1]),
									outs[q]!,
									rSpot,
								)
							: 0;
				// (... nor a mate's too far from where the shooter is going for
				// the time to his own touch: ownWay.)
				const way =
					wayOn && j !== shooter
						? Math.log(
								ownWay(
									(rem - lastTo - dtf) / 10,
									Math.hypot(
										x - xy[2 * shooter]! - v[2 * shooter]! * ahead,
										y - xy[2 * shooter + 1]! - v[2 * shooter + 1]! * ahead,
									),
								),
							)
						: 0;
				return (
					where +
					way +
					reachAtLog(j, x, y, dtf) +
					roomLog(j, x, y, dtf) +
					ways[q]! -
					(kw * crowd * crowd + rimW * off * off) / soft
				);
			});
			return cand[pickFrom(lw, r)]!;
		};
		// (Out at the arc as far back as men stand there today: spacing.ts. The
		// shooter's own by where he shoots it from.)
		const today = (at: [number, number]): [number, number] => {
			if (j === shooter) {
				return at;
			}
			const [x, y] = stepBack(at[0], at[1], st.back ?? 0);
			return [
				Math.min(farthest, Math.max(HANDLER_ROOM, x)),
				Math.min(50 - HANDLER_ROOM, Math.max(HANDLER_ROOM, y)),
			];
		};
		const [lx, ly] = today(kept(rng, first));
		// (Thrown to where he is to catch it: there no sooner than that far
		// a pass can be.)
		const dAt = Math.hypot(lx - xy[2 * holder]!, ly - xy[2 * holder + 1]!);
		return {
			ctx,
			per,
			mates,
			plan: {
				j,
				dtf: Math.max(dtf, wait + airLeast(dAt)),
				lx,
				ly,
				by: t + (isEarly ? eLo + early!.length - 1 : late[k]!),
				early: isEarly,
				odds,
				again: (r: Rng) => today(kept(r, draw(r))),
			},
		};
	};

	// The screen plan: the next ball screen for the man with it before the
	// ball moves on (at frame `until`), set down as each man's hint. Each
	// screen: who sets it (s), for whom (u), when it starts and how long he
	// holds it (as long as real ones, drawn from them).
	// (pace: how fast getting there asks him to go, ft/s - the action
	// plan's screens; else a real top pace.)
	type Screen = {
		s: number;
		u: number;
		at: number;
		end: number;
		g: number;
		pace?: number;
		// (The man it is set on goes under it - see screenRoute.ts - once
		// drawn where he is, as his side of it starts to count, at his own
		// share of the odds.)
		under?: boolean;
		routeU?: number;
		// (How the defense guards it, on the ball: coverage.ts.)
		cov?: number;
		// (One off the ball: from when he is to be on his spot, and where it
		// is, once that is known. See offScreen.ts.)
		on?: number;
		// (... and his draw of how long he stays on it.)
		holdU?: number;
		spot?: [number, number];
		// (It came with the pass to him: passScreen.ts.)
		withPass?: boolean;
		// (How late among NBA ones it comes: screenCome.ts comeZ.)
		z?: number;
		// (Not on his way to it yet.)
		stays?: boolean;
		// (Let go if he isn't there by then: COME_GIVE.)
		till?: number;
	};
	const screens: { t: number; s: number; u: number }[] = [];
	let nScrP = 0;
	let nScrT = 0;
	let scrNext: Screen | undefined; // (planned)
	let scrHeld: Screen | undefined; // (being set now)
	// THE ONE OFF THE BALL, BESIDE THE BALL'S OWN: planned or being set by two
	// mates while the man with it runs what he runs. As the one next action
	// of the five it held up all else till it began: NBA teams went into a
	// ball screen 1 to 4 s after one 13 times per 100 trips, ours 8.
	let scrOff: Screen | undefined;
	let scrUntil = 0;
	const SCR_AHEAD = 40;
	// (An action's men placed this long after it starts, tenths: as fitted.)
	const ACT_AFTER = 15;
	const planScreen = (
		t: number,
		ctx0: Float32Array,
		per0: Float32Array,
		mates: number[],
		until: number,
	) => {
		const P = N.screens;
		scrNext = undefined;
		scrUntil = until;
		if (!P) {
			return;
		}
		for (let f = t; f < n; f++) {
			S.SDT.fill(-1, f * 10, f * 10 + 10);
			S.UDT.fill(-1, f * 10, f * 10 + 10);
		}
		const xy = gen.subarray(t * 20, t * 20 + 20);
		const ex = screenFeats(
			xy,
			off,
			holder,
			mates,
			plan ? plan.j : -1,
			(until - t) / 10,
			nScrP,
			nScrT,
		);
		const F0 = per0.length / 4;
		const per = new Float32Array(4 * (F0 + 4));
		for (let k = 0; k < 4; k++) {
			per.set(per0.subarray(k * F0, (k + 1) * F0), k * (F0 + 4));
			per.set(ex.per[k]!, k * (F0 + 4) + F0);
		}
		const ctx = new Float32Array(ctx0.length + ex.ctx.length);
		ctx.set(ctx0);
		ctx.set(ex.ctx, ctx0.length);
		const { pick, dt } = plannerApply(
			N,
			ratedCtx(ctx, holder),
			ratedPer(per, mates),
			P,
		);
		const k = pickFrom(pick, rng);
		if (k === 4) {
			return;
		}
		// (Set before the ball moves on.)
		const dl = Float64Array.from(dt[k]!);
		const hi = Math.max(1, Math.ceil((until - t) / 2));
		for (let b = hi; b < dl.length; b++) {
			dl[b] = -Infinity;
		}
		const b = pickFrom(dl, rng);
		const fs = Math.min(until - 1, t + Math.round((b + rng.next()) * 2));
		if (fs < t) {
			return;
		}
		const s = mates[k]!;
		for (let f = Math.max(t, fs - SCR_AHEAD); f <= fs; f++) {
			S.SDT[f * 10 + s] = fs - f;
			S.UDT[f * 10 + holder] = fs - f;
		}
		const hold = cfg.screenHold;
		scrNext = {
			s,
			u: holder,
			at: fs,
			end: fs + hold[Math.floor(rng.next() * hold.length)]!,
			g: -1,
			routeU: routeRng.next(),
		};
		screens.push({ t: (fs - t0) / 10, s, u: holder });
	};
	// The action plan, where the nets have one (in place of the screen plan):
	// what the offense runs next before the ball moves on - a ball screen, a
	// handoff, a screen off the ball, a cut, a drive, a post-up, an
	// isolation, or none - who is in it, when it starts, the defense's
	// coverage of a ball screen or handoff, and where each man in it (the
	// two on offense, the defender nearest each) is 1.5 s after it starts:
	// each of them kept able to be there (see wpN). A screen in it is set the
	// screen plan's way. Every number in it fitted (actionsApply).
	const WPX = new Float64Array(10);
	const WPY = new Float64Array(10);
	const WPD = new Int32Array(10).fill(-1);
	const WPA = new Int32Array(10).fill(-1);
	const WPP = new Float64Array(10);
	// (And the next one of a man still in the play of a screen he set,
	// from when that play is over: see planAction.)
	const PWX = new Float64Array(10);
	const PWY = new Float64Array(10);
	const PWD = new Int32Array(10).fill(-1);
	const PWA = new Int32Array(10).fill(-1);
	// THE SCREEN PLAYED OUT (screenOut): a ball screen, planned or not, is
	// set when a mate off the ball has been on the defender nearest the man
	// with it 3 tenths running, near him and slow - the action labeller's
	// geometry (SCR_ON). From there he stands on it, then goes where NBA
	// screeners set just so went - how long and where drawn together, from
	// what he sees as it is set, as is where the man it is for takes the ball
	// off it - till the time it looks to is up (SCR_H) or the shot. Each
	// man's count of tenths on, the tenth he last set one, the tenth he holds
	// it from, to, and the play's end.
	const scrRun = new Int32Array(10);
	const scrLast = new Int32Array(10).fill(-1000);
	// (And whom he was on it for: the man with it uses any screen set for
	// him, the shooter's or a catcher's too, that no play of its own is
	// drawn for.)
	const scrFor = new Int8Array(10).fill(-1);
	const setFrom = new Int32Array(10).fill(-1);
	const setEnd = new Int32Array(10).fill(-1);
	const setTo = new Int32Array(10).fill(-1);
	// (The tenths he stays on it before he is off, as his way from it has them:
	// screenWay.ts.)
	const setStay = new Int32Array(10).fill(-1);
	const scrRng = rngOf((seed ^ 0x3c6ef372) >>> 0);
	const scrX = new Float32Array(SCR_IN);
	// (Whom each set his screen for; till when the man with it has the
	// screen's way to go off it.)
	const setFor = new Int32Array(10).fill(-1);
	// (And on whom: the defender nearest the man with it as it was set; and
	// whether he goes under it - see screenRoute.ts - or over it.)
	const setOn = new Int32Array(10).fill(-1);
	const setUnder = new Uint8Array(10);
	// (A man coming up on the man on the ball unplanned: over it or under
	// it as drawn then, when last, for whom.)
	const comeU = new Uint8Array(10);
	const comeT = new Int32Array(10).fill(-1000);
	const comeFor = new Int32Array(10).fill(-1);
	const routeRng = rngOf((seed ^ 0x5be0cd19) >>> 0);
	// (Whether the man g on u goes under a screen by k, his share of the
	// odds `p`, tau tenths from the trigger: from where they are at t.)
	const routeOf = (
		p: number,
		u: number,
		g: number,
		k: number,
		t: number,
		tau: number,
	): boolean => {
		const r = (m: number) =>
			Math.hypot(
				gen[(t * 10 + m) * 2]! - RIM_X,
				gen[(t * 10 + m) * 2 + 1]! - RIM_Y,
			);
		return p < underOdds(tpOf(u), r(u), r(k) - r(g), tau);
	};
	// THE COVERAGE CALLED, PLAYED (coverage.ts): each screen on the ball, by
	// who sets it - whom for, the call, the tenth it is from (the trigger's,
	// once it is set; a handoff's catch; else when it is due), its two men
	// (the one on the ball, the screener's), the side of the way to the rim
	// the screener is on, and each man's own draws among NBA men.
	type Cover = {
		u: number;
		cov: number;
		at: number;
		set: boolean;
		seen: number;
		hd: number;
		sd: number;
		side: number;
		z: number[];
	};
	const covers: (Cover | undefined)[] = Array.from({ length: 10 });
	const coverRng = rngOf((seed ^ 0x1f83d9ab) >>> 0);
	const coverW = cfg.coverW ?? COVER_W;
	const coverOn = coverW > 0 && N.actions !== undefined;
	const coverXY = new Float64Array(2);
	// (The last plan's options, for a screen nobody planned: how the defense
	// would guard one by that mate.)
	let covE: Float32Array[] | undefined;
	let covMates: number[] = [];
	// (A call's odds: the planner's and the team's system, such that what is
	// played is the team's mix - COVER_CALL.)
	const covLogits = (cov: Float32Array): Float64Array => {
		const l = Float64Array.from(cov);
		for (let c = 0; c < l.length; c++) {
			l[c] =
				l[c]! +
				(coverOn ? COVER_CALL[c]! : 0) +
				(sysD ? (coverOn ? COVER_LEAN : 1) * sysD[c]! : 0);
		}
		return l;
	};
	const covDrawn = (k: number): number => {
		const m = covMates.indexOf(k);
		return covE && m >= 0
			? pickFrom(covLogits(actionsHeads(N, covE[3 + 3 * m]!).cov), coverRng)
			: -1;
	};
	const coverNew = (
		k: number,
		u: number,
		cov: number,
		at: number,
		set: boolean,
		t: number,
	) => {
		covers[k] =
			cov < 0
				? undefined
				: {
						u,
						cov,
						at,
						set,
						seen: t,
						hd: S.MU[t * 10 + u]!,
						sd: S.MU[t * 10 + k]!,
						side: 1,
						z: [0, 0, 0, 0].map(() => coverRng.normal()),
					};
	};
	// (A tenth on: the ones coming, the ones over.)
	const coverNow = (t: number) => {
		if (!coverOn || holder < 0) {
			return;
		}
		for (let k = 0; k < 10; k++) {
			const c = covers[k];
			if (
				c &&
				(c.u !== holder ||
					t > c.at + COVER_TO ||
					(!c.set && t > c.seen + COVER_SEEN))
			) {
				covers[k] = undefined;
			}
		}
		for (const sc of [scrNext, scrHeld]) {
			if (
				sc &&
				sc.cov !== undefined &&
				sc.u === holder &&
				t >= sc.at - COVER_FROM &&
				t < sc.end
			) {
				const c = covers[sc.s];
				if (!c) {
					coverNew(sc.s, holder, sc.cov, sc.at, false, t);
				} else if (!c.set) {
					c.at = sc.at;
					c.seen = t;
				}
			}
		}
		// (A handoff: from the catch, by the man who handed it off.)
		for (const p of plansA) {
			const k = p.men[0]!;
			if (
				p.ty === 1 &&
				p.men[1] === holder &&
				caughtAt >= p.at &&
				caughtAt < p.at + ACT_AFTER &&
				t === caughtAt
			) {
				coverNew(k, holder, p.cov, t, true, t);
			}
		}
		// (A mate coming up on the man on the ball, near the man with it.)
		const hx = gen[(t * 10 + holder) * 2]!;
		const hy = gen[(t * 10 + holder) * 2 + 1]!;
		const g = S.MU[t * 10 + holder]!;
		const out = Math.hypot(hx - RIM_X, hy - RIM_Y) >= SCR_ON.out;
		for (let k = 0; out && k < 10; k++) {
			if (!off[k] || k === holder) {
				continue;
			}
			const kx = gen[(t * 10 + k) * 2]!;
			const ky = gen[(t * 10 + k) * 2 + 1]!;
			const d = Math.hypot(
				kx - gen[(t * 10 + g) * 2]!,
				ky - gen[(t * 10 + g) * 2 + 1]!,
			);
			if (d < SCREEN_SIDE.near && Math.hypot(kx - hx, ky - hy) < SCR_ON.near) {
				const c = covers[k];
				if (!c) {
					coverNew(k, holder, covDrawn(k), t + Math.round(d), false, t);
				} else if (!c.set) {
					c.seen = t;
					c.at = Math.min(c.at, t + Math.round(d));
				}
			}
		}
		for (let k = 0; k < 10; k++) {
			const c = covers[k];
			if (c && c.set && c.cov === 0 && t === c.at + COVER_TRADE) {
				// (A switch: each has the other's man from here on.)
				match.trade(c.sd, c.u, c.hd, k, COVER_TO - COVER_TRADE);
			}
			if (c && (!c.set || c.at === t)) {
				const kx = gen[(t * 10 + k) * 2]! - hx;
				const ky = gen[(t * 10 + k) * 2 + 1]! - hy;
				c.side = (RIM_X - hx) * ky - (RIM_Y - hy) * kx >= 0 ? 1 : -1;
				if (!c.set) {
					c.hd = g;
					c.sd = S.MU[t * 10 + k]!;
				}
			}
		}
	};
	const offAt = new Int32Array(10).fill(-1);
	const sets: { m: number; a: number; b: number; u: number }[] = [];
	// (In a screen's play together: the screener and the man it is for.)
	const inPlay = (a: number, b: number, t: number) =>
		(setFrom[a]! >= 0 &&
			setFrom[a]! <= t &&
			t < setTo[a]! &&
			setFor[a] === b) ||
		(offOf[b] !== undefined &&
			offOf[b]!.sc.s === a &&
			t >= offOf[b]!.at - OFF_LEAD &&
			t < offOf[b]!.at + OFF_LEAD);
	// (Still in the play of a screen he set, off the ball.)
	const inScreen = (i: number, t: number) =>
		i !== holder && setFrom[i]! >= 0 && setFrom[i]! <= t && t < setTo[i]!;
	// (What has been run: when each planned action starts, and its type - 1
	// ball screen, 2 handoff, 3 off-ball screen, 4 post, 5 iso, 6 drive, 7
	// cut.)
	// (And who was in each: its main man, his partner - -1 none.)
	const ran: { at: number; ty: number; m0: number; m1: number }[] = [];
	let actAt = -1;
	// (It, till it starts: the planner's option, how a ball screen is guarded,
	// its men, what the planner was asked, the man with the ball.)
	let actNow:
		| { y: number; cov: number; men: number[]; until: number; holder: number }
		| undefined;
	let ranTy = 0;
	// (And who is in it.)
	let ranMen: number[] | undefined;
	// (The same of scrOff, till it starts, and what was noted of it.)
	let offNow:
		| {
				now: NonNullable<typeof actNow>;
				ran: (typeof ran)[number];
				plan: (typeof plansA)[number];
		  }
		| undefined;
	const dropOn = (cfg.dropPlans ?? 1) !== 0;
	let touchAt = 0;
	const actions: {
		t: number;
		ty: number;
		men: number[];
		cov: number;
		wp: number[];
	}[] = [];
	// (Every plan made, as each man is told it - none, at < 0 - and from
	// it what each man has of the plan, every tenth from t on: the action
	// still to start (the latest plan's, if it has not started), those that
	// have started under ACT_AFTER ago; his own, the one started latest
	// first, else the team's - as it was fitted.)
	const plansA: {
		made: number;
		at: number;
		ty: number;
		cov: number;
		men: number[];
		wx: number[];
		wy: number[];
		// (Off the ball, beside the ball's own.)
		off?: boolean;
	}[] = [];
	// (From t on, or to tenth `to`, past which nothing has changed.)
	const actFill = (t: number, to = n - 1) => {
		if (!S.act) {
			return;
		}
		for (let f = t; f <= Math.min(to, n - 1); f++) {
			let pend: (typeof plansA)[number] | undefined;
			let pendOff: (typeof plansA)[number] | undefined;
			for (const p of plansA) {
				if (p.made <= f) {
					if (!p.off) {
						pend = p;
					} else if (p.at >= f) {
						pendOff = p;
					}
				}
			}
			if (pend && pend.at < f) {
				pend = undefined;
			}
			const byAt = new Map<number, (typeof plansA)[number]>();
			for (const p of plansA) {
				if (p.at >= 0 && p.at <= f && f < p.at + ACT_AFTER) {
					byAt.set(p.off ? p.at + 0.5 : p.at, p);
				}
			}
			const live = [...byAt.values()].sort((a, b) => a.at - b.at);
			const cur = live.length ? live.at(-1) : (pend ?? pendOff);
			const about = pend ? [pend, ...live] : live;
			if (pendOff) {
				about.unshift(pendOff);
			}
			for (let m = 0; m < 10; m++) {
				let mine: (typeof plansA)[number] | undefined;
				for (const p of about) {
					if (p.men.includes(m)) {
						mine = p;
					}
				}
				const use = mine ?? cur;
				const k = f * 10 + m;
				if (!use) {
					S.AS[k] = -1;
					S.AT[k] = -1;
					S.AC[k] = -1;
					S.AD[k] = 0;
					continue;
				}
				S.AT[k] = use.ty;
				S.AC[k] = use.cov;
				S.AD[k] = use.at - f;
				const r = mine ? use.men.indexOf(m) : -1;
				S.AS[k] = r;
				S.AW[k * 2] = r >= 0 ? use.wx[r]! : 0;
				S.AW[k * 2 + 1] = r >= 0 ? use.wy[r]! : 0;
			}
		}
	};
	// A HANDOFF CALLED IS THE NEXT PASS (handoff.ts): the ball plan's catch and
	// where the man with it is then, both where an NBA handoff had them - of
	// a few drawn, the one the two can best be at in time, the shooter's with
	// time left to get to his spot. And with none called as he gets it, the
	// pass is no handoff: caught past an arm's length from where he is laid
	// to be then.
	const handOn = (cfg.handoffs ?? 1) !== 0;
	const handRng = rngOf((seed ^ 0x71374491) >>> 0);
	// (His place among NBA men the pass leads, one a catch: leadHim.ts.)
	const leadRng = rngOf((seed ^ 0x4cc5d4be) >>> 0);
	let leadZ = { at: -1, j: -1, z: 0 };
	const keysTo = (m: number, x: number, y: number) => {
		S.KXY[(keysAt * 10 + m) * 2] = x;
		S.KXY[(keysAt * 10 + m) * 2 + 1] = y;
	};
	// (The latest the shooter can be at a handoff, ft from his spot, and still
	// get there after it no faster than men come for one.)
	const handBy = (ft: number) =>
		rel - Math.ceil((10 * Math.max(0, ft)) / HAND_PACE.to);
	// (The fewest tenths till the two of them are at arm's length.)
	const handNeed = (t: number) => {
		const to = manApart(t, plan!.j, holder) - HAND_FT;
		return to <= 0 ? 0 : HAND_TURN + Math.ceil((10 * to) / HAND_PACE.to);
	};
	// (Whether the pass to go to his next man is one: handUse.ts handCall. Not
	// to the shooter, or by him, with his spot too far from here by then.)
	// (One draw a pass, held against the odds as they are now: nearer each
	// other as it comes due, the likelier it is one.)
	const handAsk = (t: number): boolean => {
		if (handAsked.at !== touchAt || handAsked.j !== plan!.j) {
			handAsked = { at: touchAt, j: plan!.j, u: handURng.next() };
		}
		if (
			(plan!.j === shooter || holder === shooter) &&
			plan!.c >
				handBy(
					Math.hypot(
						gen[(t * 10 + holder) * 2]! - spot[0],
						gen[(t * 10 + holder) * 2 + 1]! - spot[1],
					) - HAND_FT,
				)
		) {
			return false;
		}
		// (Nor when he can't be there by the latest it can go.)
		if (t + handNeed(t) > plan!.by) {
			return false;
		}
		const odds =
			handCall(
				plan!.c - t,
				manApart(t, plan!.j, holder),
				comingBy(t, plan!.j, holder),
				taller[holder]!,
				taller[plan!.j]!,
			) +
			(sysO ? sysO[kindOfOption(5)]! : 0) +
			(cfg.actOdds ?? ACT_ODDS)[2]!;
		return handAsked.u < 1 / (1 + Math.exp(-odds));
	};
	const byHand = (t: number) => {
		const p = plan!;
		const at = (m: number): [number, number] => [
			gen[(t * 10 + m) * 2]!,
			gen[(t * 10 + m) * 2 + 1]!,
		];
		const from = at(holder);
		const to = at(p.j);
		const s = Math.max(1, p.c - t) / 10;
		let best = Infinity;
		let got: [number, number, number, number] | undefined;
		for (let k = 0; k < HAND_DRAWS; k++) {
			const h = handAt(p.c - t, handRng.next(), from, to, [RIM_X, RIM_Y]);
			for (let q = 0; q < 4; q++) {
				h[q] = Math.min(q % 2 ? 50 - CATCH_IN : 46, Math.max(CATCH_IN, h[q]!));
			}
			const over = (d: number, by: number, pace: number) =>
				Math.max(0, d - by * pace);
			const miss =
				over(Math.hypot(h[0] - to[0], h[1] - to[1]), s, HAND_PACE.to) +
				over(Math.hypot(h[2] - from[0], h[3] - from[1]), s, HAND_PACE.from) +
				(p.j === shooter
					? over(
							Math.hypot(h[0] - spot[0], h[1] - spot[1]),
							Math.max(0, rel - p.c) / 10,
							HAND_PACE.on,
						)
					: 0);
			if (miss < best) {
				best = miss;
				got = h;
			}
			if (miss === 0) {
				break;
			}
		}
		const [x, y, hx, hy] = got!;
		plan = { ...p, lx: x, ly: y, hand: [x - hx, y - hy] };
		keysTo(p.j, x, y);
		keysTo(holder, hx, hy);
	};
	const notHands = () => {
		if (!plan?.again) {
			return;
		}
		const hx = S.KXY[(keysAt * 10 + holder) * 2]!;
		const hy = S.KXY[(keysAt * 10 + holder) * 2 + 1]!;
		let { lx, ly } = plan;
		for (
			let k = 0;
			k < HAND_DRAWS && Math.hypot(lx - hx, ly - hy) < HAND_FT;
			k++
		) {
			[lx, ly] = plan.again(handRng);
		}
		plan = { ...plan, lx, ly };
		keysTo(plan.j, lx, ly);
	};
	// (The man coming for it goes to where the passer is going to be, as he
	// gets near it: he comes to the ball, not to a spot on the floor. And one
	// whose catch is no handoff not that near him.)
	const handWhere = (t: number) => {
		if (!handOn || !plan || flight || holder < 0 || plan.c - t > HAND_SEE) {
			return;
		}
		const f = Math.max(0, plan.c - t) / 10;
		const w = 1 - Math.max(0, plan.c - t - 2) / HAND_SEE;
		const hx = gen[(t * 10 + holder) * 2]! + back(gen, 20, t, 2 * holder) * f;
		const hy =
			gen[(t * 10 + holder) * 2 + 1]! + back(gen, 20, t, 2 * holder + 1) * f;
		// (None called yet, and it is about to go: asked still, a tenth at a
		// time, and if it is one he comes for it as for any.)
		if (handUse && !plan.hand && plan.c > t + 2 && plan.c - t <= HAND_SEE) {
			if (handAsk(t)) {
				byHand(t);
				actions.push({
					t: (plan.c - t0) / 10,
					ty: 2,
					men: [holder, plan.j],
					cov: 0,
					wp: [hx, hy, plan.lx, plan.ly],
				});
			}
		}
		let [dx, dy] = plan.hand ?? [plan.lx - hx, plan.ly - hy];
		if (!plan.hand) {
			// (No handoff called: an arm's length and more from him.)
			const d = Math.hypot(dx, dy);
			if (d >= HAND_FT + 1 || d < 0.1) {
				return;
			}
			dx *= (HAND_FT + 1) / d;
			dy *= (HAND_FT + 1) / d;
		}
		const x = Math.min(46, Math.max(CATCH_IN, hx + dx));
		const y = Math.min(50 - CATCH_IN, Math.max(CATCH_IN, hy + dy));
		// (The shooter no further from his spot than he can get to it from.)
		const left = (px: number, py: number) =>
			Math.hypot(px - spot[0], py - spot[1]);
		if (
			plan.j === shooter &&
			left(x, y) >
				Math.max(
					left(plan.lx, plan.ly),
					(Math.max(0, rel - plan.c) / 10) * HAND_PACE.on,
				)
		) {
			return;
		}
		plan.lx += (x - plan.lx) * w;
		plan.ly += (y - plan.ly) * w;
	};
	// (The catch comes to where he is easing on to, as the pass leads him:
	// leadHim.ts. No handoff's: that is by the man handing it to him.)
	// (How far off that his catch is at c, and how far NBA men's were at most
	// at his place among them.)
	const leadOff = (t: number, c: number) => {
		const { j } = plan!;
		if (leadZ.at !== touchAt || leadZ.j !== j) {
			leadZ = { at: touchAt, j, z: leadRng.normal() };
		}
		const T = (c - t) / 10;
		const vx = back(gen, 20, t, 2 * j);
		const vy = back(gen, 20, t, 2 * j + 1);
		const f = easeOn(T);
		const ex = gen[(t * 10 + j) * 2]! + vx * f;
		const ey = gen[(t * 10 + j) * 2 + 1]! + vy * f;
		const dx = plan!.lx - ex;
		const dy = plan!.ly - ey;
		const d = Math.hypot(dx, dy);
		const far = leadFar(T, Math.hypot(vx, vy), leadZ.z);
		return { ex, ey, dx, dy, d, far };
	};
	// (Not one that may be a handoff yet, nor to a man still to come off a
	// screen, or to set one: that has the two of them go there.)
	const leads = (t: number) =>
		(holder < 0 || manApart(t, plan!.j, holder) >= LEAD_HAND) &&
		![scrNext, scrHeld, scrOff].some(
			(sc) => sc && sc.end > t && (sc.s === plan!.j || sc.u === plan!.j),
		);
	const leadHim = (t: number) => {
		if (
			!plan ||
			plan.hand ||
			cfg.lead === 0 ||
			plan.c <= t ||
			plan.c - t > LEAD_FROM ||
			!leads(t)
		) {
			return;
		}
		const { j } = plan;
		const { ex, ey, dx, dy, d, far: by } = leadOff(t, plan.c);
		const far =
			by *
			// (Before it is thrown, no more than keeps it near enough: the man with
			// it waits on the rest of the way - laneWait.)
			(flight || j === shooter ? 1 : LEAD_FIRST);
		if (d <= far) {
			return;
		}
		let x = Math.min(46, Math.max(CATCH_IN, ex + (dx * far) / d));
		let y = Math.min(50 - CATCH_IN, Math.max(CATCH_IN, ey + (dy * far) / d));
		if (j === shooter) {
			// (Not off where he can get to his shot from.)
			const most = Math.max(
				leadShot(Math.max(0, rel - plan.c) / 10, rSpot > SHOT_KEY_THREE),
				Math.hypot(plan.lx - spot[0], plan.ly - spot[1]),
			);
			const o = Math.hypot(x - spot[0], y - spot[1]);
			if (o > most) {
				x = spot[0] + ((x - spot[0]) * most) / o;
				y = spot[1] + ((y - spot[1]) * most) / o;
			}
		}
		plan.lx = x;
		plan.ly = y;
		if (keysAt === plan.c) {
			keysTo(j, x, y);
		}
	};
	// (Not there by then: it waits on him, and the five's keys and the action
	// with it.)
	const handWait = (t: number) => {
		if (
			!handUse ||
			!plan?.hand ||
			flight ||
			holder < 0 ||
			plan.c - t > HAND_SEE
		) {
			return;
		}
		// (There, or within reach and as near as he is going to be: he has it.)
		const near = manApart(t, plan.j, holder);
		const soon = Math.hypot(
			wayAt(plan.j, t + 1, 0) - wayAt(holder, t + 1, 0),
			wayAt(plan.j, t + 1, 1) - wayAt(holder, t + 1, 1),
		);
		if (near <= HAND_THERE || (near <= HAND_FT && soon >= near)) {
			const c = t + airLeast(0);
			if (c < plan.c) {
				plan.c = c;
				plan.lx = wayAt(plan.j, c, 0);
				plan.ly = wayAt(plan.j, c, 1);
			}
			return;
		}
		// (Still out of his reach: not yet.)
		const d = Math.hypot(
			plan.lx - gen[(t * 10 + holder) * 2]!,
			plan.ly - gen[(t * 10 + holder) * 2 + 1]!,
		);
		const due = Math.max(
			manApart(t, plan.j, holder) > HAND_REACH
				? Math.max(flightFrames(d), airLeast(d)) + 1
				: 0,
			handDue(
				Math.hypot(
					plan.lx - gen[(t * 10 + plan.j) * 2]!,
					plan.ly - gen[(t * 10 + plan.j) * 2 + 1]!,
				),
			),
		);
		const to = Math.min(
			t + due,
			plan.c + HAND_LATE - plan.held,
			plan.by,
			// (All five wait with it, the shooter among them.)
			handBy(
				Math.hypot(
					S.KXY[(keysAt * 10 + shooter) * 2]! - spot[0],
					S.KXY[(keysAt * 10 + shooter) * 2 + 1]! - spot[1],
				),
			),
			n - 1,
		);
		const late = to - plan.c;
		if (late > 0) {
			for (const p of plansA) {
				if (p.ty === 1 && p.men[1] === plan.j && p.at >= t) {
					p.at += late;
				}
			}
			if (actAt >= t && ranTy === 2) {
				actAt += late;
			}
			plan.c = to;
			plan.held += late;
			if (to > keysAt) {
				S.KXY.copyWithin(to * 20, keysAt * 20, keysAt * 20 + 20);
				for (let f = t; f <= to; f++) {
					S.TE[f] = to - f;
				}
				keysAt = to;
			}
		}
	};
	// (A SCREEN OFF THE BALL GOES ON WHEN THE BALL MOVES: one on its way or being
	// set, by and for men the ball has not come to and is not to before it is
	// set, is still run by them whatever the man who has it now runs himself.)
	const carryOn = (t: number) => {
		scrHeld = undefined;
		const sc = scrOff;
		if (
			sc &&
			(sc.s === holder ||
				sc.u === holder ||
				sc.at >= rel ||
				[sc.s, sc.u].some(
					(i) =>
						Math.hypot(
							gen[(t * 10 + i) * 2]! - gen[(t * 10 + holder) * 2]!,
							gen[(t * 10 + i) * 2 + 1]! - gen[(t * 10 + holder) * 2 + 1]!,
						) < OFF_CLEAR,
				) ||
				(plan && (plan.j === sc.s || plan.j === sc.u) && plan.c <= sc.at))
		) {
			dropOff(t);
		}
	};
	// (Man i to set it, still to start.)
	const setsNext = (i: number, t: number) =>
		scrOff !== undefined && scrOff.s === i && scrOff.at >= t;
	// (It let go: one still to start with every man in it.)
	const dropOff = (t: number) => {
		const sc = scrOff;
		scrOff = undefined;
		if (!sc || sc.at <= t || !offNow) {
			return;
		}
		for (const i of offNow.now.men) {
			if (i >= 0 && PWA[i] === sc.at) {
				PWA[i] = -1;
			} else if (i >= 0 && WPA[i] === sc.at && !inScreen(i, t)) {
				WPA[i] = -1;
				WPD[i] = -1;
			}
		}
		for (let f = t; f <= sc.at && f < n; f++) {
			S.SDT[f * 10 + sc.s] = -1;
		}
		offOf[sc.u] = undefined;
		ran.splice(ran.indexOf(offNow.ran), 1);
		plansA.splice(plansA.indexOf(offNow.plan), 1);
		offNow = undefined;
	};
	const planNone = (t: number) => {
		plansA.push({ made: t, at: -1, ty: -1, cov: -1, men: [], wx: [], wy: [] });
		actFill(t);
	};
	// (The action still to start let go: the ball has moved on, or is to,
	// without it - and every man in it with it. One of them left with his
	// place in it went to it all the same: the next man to have the ball,
	// looked to as he came off a screen, still off to set the one planned.)
	const dropNext = (t: number) => {
		scrNext = undefined;
		for (let i = 0; i < 10; i++) {
			if (offOf[i] && offOf[i]!.at > t && offOf[i]!.sc !== scrOff) {
				offOf[i] = undefined;
			}
		}
		for (let f = t; f < n; f++) {
			S.SDT.fill(-1, f * 10, f * 10 + 10);
			S.UDT.fill(-1, f * 10, f * 10 + 10);
		}
		if (scrOff && scrOff.at > t) {
			for (let f = t; f <= scrOff.at && f < n; f++) {
				S.SDT[f * 10 + scrOff.s] = scrOff.at - f;
			}
		}
		if (dropOn && actAt > t && ranMen) {
			for (const i of ranMen) {
				if (i < 0) {
					continue;
				}
				if (PWA[i]! > t) {
					PWA[i] = -1;
				} else if (WPA[i]! > t && !inScreen(i, t)) {
					WPA[i] = -1;
					WPD[i] = -1;
				}
			}
			ran.pop();
			const p = plansA.findLastIndex((q) => q.at === actAt && !q.off);
			if (p >= 0) {
				plansA.splice(p, 1);
			}
		}
		actAt = -1;
		actNow = undefined;
	};
	// (Where man i, in place r of an action that starts dts tenths / 10 s on, is
	// 1.5 s after that: a place drawn from it, on the floor. Where the ball plan
	// has him catch it, or the game his shot, one of a few that goes with it -
	// see oneWay.ts.)
	// (How likely NBA mates in the last action placed were to leave the next
	// catch the room these do, over the likeliest.)
	let actLeft = 1;
	// (Where the man with it is on his way to be at tenth f, asked at t.)
	const holderBy = (
		f: number,
		t: number,
		xy: Float32Array,
	): [number, number] => {
		const a = Math.min(1, (f - t) / Math.max(1, keysAt - t));
		const x = xy[2 * holder]!;
		const y = xy[2 * holder + 1]!;
		return [
			x + (S.KXY[(keysAt * 10 + holder) * 2]! - x) * a,
			y + (S.KXY[(keysAt * 10 + holder) * 2 + 1]! - y) * a,
		];
	};
	const placeOf = (
		e: ReturnType<typeof actionsApply>["E"][number],
		dts: number,
		r: number,
		cov: number,
		i: number,
		xy: Float32Array,
		fs: number,
		offBall = false,
	): [number, number] => {
		const w = actionsWhere(N, e, dts, r, cov);
		const draw = (): [number, number] => {
			const kk = pickFrom(w.lw, rng);
			const ex = 10 * (w.mu[2 * kk]! + Math.exp(w.ls[2 * kk]!) * rng.normal());
			const ey =
				10 * (w.mu[2 * kk + 1]! + Math.exp(w.ls[2 * kk + 1]!) * rng.normal());
			return [
				Math.min(46, Math.max(1, xy[2 * i]! + ex)),
				Math.min(49, Math.max(1, xy[2 * i + 1]! + ey)),
			];
		};
		const due = !oneWay
			? undefined
			: plan && i === plan.j
				? { x: plan.lx, y: plan.ly, at: plan.c }
				: !plan && i === shooter && i === holder
					? { x: spot[0], y: spot[1], at: rel }
					: undefined;
		if (!due) {
			// (A mate's off where the ball is to be caught next, as NBA ones were:
			// clearOut.ts actRoom - where he will be by then, on his way there.)
			// (And off a man posting up, his side of the floor too: postUp.ts.)
			// (Twice what it was beside as many screens again off the ball.)
			const roomW = cfg.actRoom ?? 2;
			const his = postAcross(fs, plan?.c);
			const to = plan
				? { x: plan.lx, y: plan.ly, c: plan.c }
				: his === undefined
					? undefined
					: { x: xy[2 * holder]!, y: xy[2 * holder + 1]!, c: fs + ACT_AFTER };
			// (In a screen off the ball, off the man who still has it then too,
			// where he is on his way to.)
			const has =
				offBall && keysAt >= fs + ACT_AFTER
					? holderBy(fs + ACT_AFTER, fs - Math.round(dts * 10), xy)
					: undefined;
			if (
				(!to && !has) ||
				roomW <= 0 ||
				!off[i] ||
				i === holder ||
				(to && to.c <= fs)
			) {
				return draw();
			}
			const a = to ? Math.min(1, (to.c - fs) / ACT_AFTER) : 0;
			const r = to ? Math.hypot(to.x - RIM_X, to.y - RIM_Y) : 0;
			const hasR = has ? Math.hypot(has[0] - RIM_X, has[1] - RIM_Y) : 0;
			const floor = cfg.postFloor ?? POST_FLOOR;
			let at = draw();
			let sum = 0;
			for (let z = 0; z < PLACE_DRAWS; z++) {
				const p = z === 0 ? at : draw();
				const px = xy[2 * i]! + (p[0] - xy[2 * i]!) * a;
				const py = xy[2 * i + 1]! + (p[1] - xy[2 * i + 1]!) * a;
				const cleared =
					his === undefined
						? 0
						: Math.min(
								0,
								postFloor(
									floor[plan ? 0 : 1]!,
									px - RIM_X,
									(py - RIM_Y) * (his >= RIM_Y ? 1 : -1),
								),
							);
				const w = Math.exp(
					roomW *
						((to ? actRoom(r, Math.hypot(px - to.x, py - to.y)) : 0) +
							(has
								? HAS_ROOM *
									actRoom(hasR, Math.hypot(p[0] - has[0], p[1] - has[1]))
								: 0)) +
						cleared,
				);
				sum += w;
				if (rng.next() * sum < w) {
					at = p;
				}
			}
			actLeft *= sum / PLACE_DRAWS;
			return at;
		}
		const a = Math.min(1, Math.max(0, (due.at - fs) / ACT_AFTER));
		const near =
			PLACE_NEAR + (PLACE_ON * Math.max(0, due.at - fs - ACT_AFTER)) / 10;
		let at = draw();
		let sum = 0;
		for (let z = 0; z < PLACE_DRAWS; z++) {
			const p = z === 0 ? at : draw();
			const miss = Math.hypot(
				xy[2 * i]! + (p[0] - xy[2 * i]!) * a - due.x,
				xy[2 * i + 1]! + (p[1] - xy[2 * i + 1]!) * a - due.y,
			);
			const odds = Math.max(
				1e-30,
				Math.exp(-(miss * miss) / (2 * near * near)),
			);
			sum += odds;
			if (rng.next() * sum < odds) {
				at = p;
			}
		}
		return at;
	};
	// (The actions' net asked, from where the ten are at t.)
	const askActions = (
		t: number,
		ctx0: Float32Array,
		per0: Float32Array,
		mates: number[],
		until: number,
	) => {
		const xy = gen.subarray(t * 20, t * 20 + 20);
		let nP = 0;
		let nT = 0;
		let prev = 0;
		for (const r of ran) {
			if (r.at < t) {
				nP++;
				nT += r.at >= touchAt ? 1 : 0;
				prev = r.ty;
			}
		}
		const ex = screenFeats(
			xy,
			off,
			holder,
			mates,
			plan ? plan.j : -1,
			(until - t) / 10,
			nP,
			nT,
		);
		// (Where the planner was fitted with more of what has been run - its
		// rows `.ws`: the action before the last and how long since the last
		// began; each mate's part in the last two, main man or partner. A
		// set's actions follow on from the ones before, the same men in them:
		// a screen for the man just off one, the roller's man screened.)
		const wide = N.actions!.c1.nin === ctx0.length + ex.ctx.length + 8 + 8 + 1;
		const F0 = per0.length / 4;
		const FS = F0 + 4 + (wide ? 4 : 0);
		const per = new Float32Array(4 * FS);
		for (let k = 0; k < 4; k++) {
			per.set(per0.subarray(k * F0, (k + 1) * F0), k * FS);
			per.set(ex.per[k]!, k * FS + F0);
		}
		const ctx = new Float32Array(
			ctx0.length + ex.ctx.length + 8 + (wide ? 8 + 1 : 0),
		);
		ctx.set(ctx0);
		ctx.set(ex.ctx, ctx0.length);
		ctx[ctx0.length + ex.ctx.length + prev] = 1;
		if (wide) {
			let last: (typeof ran)[number] | undefined;
			let last2: (typeof ran)[number] | undefined;
			for (const r of ran) {
				if (r.at < t && (!last || r.at >= last.at)) {
					last2 = last;
					last = r;
				} else if (r.at < t && (!last2 || r.at >= last2.at)) {
					last2 = r;
				}
			}
			let q = ctx0.length + ex.ctx.length + 8;
			ctx[q + (last2?.ty ?? 0)] = 1;
			q += 8;
			ctx[q] = Math.min(last ? (t - last.at) / 10 : 6, 6) / 5;
			for (let k = 0; k < 4; k++) {
				const j = mates[k]!;
				const o = k * FS + F0 + 4;
				per[o] = last?.m0 === j ? 1 : 0;
				per[o + 1] = last?.m1 === j ? 1 : 0;
				per[o + 2] = last2?.m0 === j ? 1 : 0;
				per[o + 3] = last2?.m1 === j ? 1 : 0;
			}
		}
		const nearD = (j: number) => {
			let g = -1;
			let gd = Infinity;
			for (let d = 0; d < 10; d++) {
				if (!off[d]) {
					const e = Math.hypot(
						xy[2 * d]! - xy[2 * j]!,
						xy[2 * d + 1]! - xy[2 * j + 1]!,
					);
					if (e < gd) {
						gd = e;
						g = d;
					}
				}
			}
			return g;
		};
		const pair = new Float32Array(12 * 4);
		let q = 0;
		for (let k = 0; k < 4; k++) {
			for (let j = 0; j < 4; j++) {
				if (j === k) {
					continue;
				}
				const sx = xy[2 * mates[k]!]!;
				const sy = xy[2 * mates[k]! + 1]!;
				const qx = xy[2 * mates[j]!]!;
				const qy = xy[2 * mates[j]! + 1]!;
				const g = nearD(mates[j]!);
				const gx = xy[2 * g]!;
				const gy = xy[2 * g + 1]!;
				pair[4 * q] = Math.hypot(gx - sx, gy - sy) / 30;
				pair[4 * q + 1] = (gx - sx) / 30;
				pair[4 * q + 2] = (gy - sy) / 30;
				pair[4 * q + 3] = Math.hypot(qx - sx, qy - sy) / 30;
				q++;
			}
		}
		const { logit, E } = actionsApply(N, ctx, per, pair);
		return { xy, nearD, logit, E };
	};
	// THE SCREEN THAT COMES WITH THE PASS (passScreen.ts): as it is thrown to
	// the man it is for, who sets it if anyone does and when, he on his way
	// from then; it is the first action of that touch.
	const passScr = cfg.passScreen ?? PASS_SCREEN;
	let withPass: { s: number; u: number; at: number } | undefined;
	const screenWithPass = (
		t: number,
		from: number,
		p: { to: number; c: number; x: number; y: number; hand: boolean },
	) => {
		withPass = undefined;
		const out = Math.hypot(p.x - RIM_X, p.y - RIM_Y);
		if (
			passScr <= 0 ||
			!N.actions ||
			out < PASS_SCR_OUT[0] ||
			out >= PASS_SCR_OUT[1] ||
			// (Nor for one thrown it to post up: he works on his man alone.)
			(p.to === shooter &&
				(rel <= p.c || (postL > 0 && rel - p.c <= postL + OWN_SLACK)))
		) {
			return;
		}
		const who: number[] = [];
		const lg = [0];
		const is: PassMate[] = [];
		for (let k = 0; k < 10; k++) {
			if (
				!off[k] ||
				k === p.to ||
				// (Still in the play of one he has set, or on his way to his shot.)
				(setFrom[k]! >= 0 && setFrom[k]! <= t && setTo[k]! > p.c) ||
				(k === shooter &&
					rel - p.c - PASS_SCR_TILL <= USE_SHOT_LAST + SCR_ON.run)
			) {
				continue;
			}
			const x = gen[(t * 10 + k) * 2]!;
			const y = gen[(t * 10 + k) * 2 + 1]!;
			const f = Math.max(0, t - 3);
			const ft = Math.hypot(x - p.x, y - p.y);
			const was = Math.hypot(
				gen[(f * 10 + k) * 2]! - p.x,
				gen[(f * 10 + k) * 2 + 1]! - p.y,
			);
			const mate: PassMate = {
				kind: k === from ? (p.hand ? 0 : 1) : 2,
				ft,
				toward: t > f ? ((was - ft) * 10) / (t - f) : 0,
				taller: taller[k]!,
			};
			who.push(k);
			is.push(mate);
			lg.push(
				Math.log(passScr) +
					screenTill(rel - p.c - 5) +
					// (Its system: one more ball screen.)
					(sysO ? sysO[4]! : 0) +
					(p.to === shooter ? passScreenShot((rel - p.c) / 10) : 0) +
					passScreenOdds(mate, out, Math.abs(p.y - RIM_Y), taller[p.to]!),
			);
		}
		const y = pickFrom(lg, passRng) - 1;
		const u = passRng.next();
		if (y < 0) {
			return;
		}
		const s = who[y]!;
		// (No sooner than he could be there.)
		const g = S.MU[Math.max(t0, t - 1) * 10 + p.to]!;
		hipOf(g, p.to, t, true);
		const at = Math.max(
			p.c + passScreenWhen(is[y]!.kind, is[y]!.ft, u),
			t +
				dueIn(
					Math.hypot(
						hipX - gen[(t * 10 + s) * 2]!,
						hipY - gen[(t * 10 + s) * 2 + 1]!,
					),
				),
		);
		// (And the ball in his hands till it is set and he is off it, with time
		// left to get it to the man who shoots it.)
		if (
			rel - at <
			SCR_ON.run + (p.to === shooter ? PASS_SCR_HIS : PASS_SCR_SHOT)
		) {
			return;
		}
		withPass = { s, u: p.to, at };
		if (scrNext || actAt > p.c) {
			dropNext(t);
		}
		// (One off the ball goes on, but not with him in it.)
		if (scrOff && scrOff.at > t && (scrOff.s === s || scrOff.u === s)) {
			dropOff(t);
		}
		WPA[s] = -1;
		PWA[s] = -1;
		const hold = cfg.screenHold;
		scrNext = {
			s,
			u: p.to,
			at,
			end: at + hold[Math.floor(passRng.next() * hold.length)]!,
			g,
			routeU: passRng.next(),
			withPass: true,
		};
		for (let f = t; f <= at; f++) {
			S.SDT[f * 10 + s] = at - f;
			S.UDT[f * 10 + p.to] = at - f;
		}
		// (His key at the catch on his way there.)
		if (keysAt > t && keysAt <= at) {
			hipOf(g, p.to, t, true);
			const a = (keysAt - t) / Math.max(1, at - t);
			const x = gen[(t * 10 + s) * 2]!;
			const y = gen[(t * 10 + s) * 2 + 1]!;
			S.KXY[(keysAt * 10 + s) * 2] = x + (hipX - x) * a;
			S.KXY[(keysAt * 10 + s) * 2 + 1] = y + (hipY - y) * a;
		}
	};
	// THE SCREEN THAT COMES AS HE BRINGS IT UP (upScreen.ts): as it begins with
	// the ball coming up in his hands, who sets it if anyone does and when; it
	// is the first action, as after a pass.
	const screenComingUp = (t: number) => {
		const upScr = cfg.upScreen ?? UP_SCREEN;
		const r = rimFrom(t, holder);
		if (
			upScr <= 0 ||
			!N.actions ||
			!st.dribbles ||
			st.board ||
			t < 3 ||
			r < UP_SCR_OUT[0] ||
			r >= UP_SCR_OUT[1]
		) {
			return;
		}
		const f = t - 3;
		const man = {
			out: r,
			going: (rimFrom(f, holder) - r) / 0.3,
			left: rel - t,
			shoots: holder === shooter,
		};
		const who: number[] = [];
		const lg = [0];
		for (let k = 0; k < 10; k++) {
			if (
				!off[k] ||
				k === holder ||
				// (On his way to his shot by then.)
				(k === shooter && rel - t - UP_SCR_TILL <= USE_SHOT_LAST + SCR_ON.run)
			) {
				continue;
			}
			const ft = manApart(t, k, holder);
			who.push(k);
			lg.push(
				Math.log(upScr) +
					screenTill(rel - t - 12) +
					// (Its system: one more ball screen.)
					(sysO ? sysO[4]! : 0) +
					upScreenOdds(man, {
						ft,
						closing: (manApart(f, k, holder) - ft) / 0.3,
						behind: rimFrom(t, k) - r,
						taller: taller[k]!,
					}),
			);
		}
		const s = who[pickFrom(lg, passRng) - 1];
		const u = passRng.next();
		if (s === undefined) {
			return;
		}
		const at = t + Math.max(1, upScreenWhen(manApart(t, s, holder), u));
		// (And the ball in his hands till it is set and he is off it, with time
		// left to get it to the man who shoots it.)
		if (rel - at < SCR_ON.run + (holder === shooter ? 0 : PASS_SCR_SHOT)) {
			return;
		}
		withPass = { s, u: holder, at };
	};
	// (How a screener is coming, before any screen of his is laid: off the
	// defender it is to be set on, for off its spot.)
	const cameFrom = (s: number, u: number, g: number, t: number): Coming => {
		const f = Math.max(0, t - 2);
		const spot = Math.max(0, manApart(t, s, g) - SCREEN_SPOT.r);
		const man = manApart(t, s, u);
		return {
			spot,
			man,
			nearSpot: Math.max(0, manApart(f, s, g) - SCREEN_SPOT.r) - spot,
			nearMan: manApart(f, s, u) - man,
		};
	};
	// (When it was last asked what to run, and whether only for a ball screen:
	// ASK_AGAIN.)
	let askedAt = -1;
	let askMore = false;
	const planAction = (
		t: number,
		ctx0: Float32Array,
		per0: Float32Array,
		mates: number[],
		until: number,
	) => {
		// (The first of a touch: the screen that came with the pass, if one did;
		// if not, no ball screen as soon as that.)
		const came =
			t === touchAt && withPass?.u === holder && mates.includes(withPass.s)
				? withPass
				: undefined;
		if (t === touchAt) {
			withPass = undefined;
		}
		askedAt = t;
		dropNext(t);
		scrUntil = until;
		const { xy, nearD, logit, E } = askActions(t, ctx0, per0, mates, until);
		covE = E;
		covMates = mates;
		// (The offense's system: how much more or less than the league it
		// runs each kind of action - see systems.ts.)
		if (sysO) {
			for (let y = 1; y < logit.length; y++) {
				logit[y] = logit[y]! + sysO[kindOfOption(y)]!;
			}
		}
		// (A handoff only to the man the ball plan has it go to next - and one or
		// not by how soon that is and how far off he is now, asked once a pass:
		// handUse.ts handCall.)
		let handY = -1;
		// (Nor to a man to post up: thrown to him down there.)
		if (handUse && plan && plan.j !== holder && !came && !postNext()) {
			const y5 = 4 + 3 * mates.indexOf(plan.j) + 1;
			if (y5 > 4 && !plan.hand && handAsk(t)) {
				handY = y5;
			}
		}
		for (let k = 0; k < 4; k++) {
			if (handUse || !plan || plan.j !== mates[k]) {
				logit[4 + 3 * k + 1] = -Infinity;
			}
		}
		// (What is run as often as NBA teams ran it: ACT_ODDS.)
		const AO = cfg.actOdds ?? ACT_ODDS;
		// (Out where ball screens are set, and none called off here already.)
		const rate = (cfg.screenOff ?? 1) > 0 ? screenRate(rimFrom(t, holder)) : 1;
		const gone = stay.of === touchAt && stay.u * stay.rate > rate;
		for (let y = 1; y < logit.length; y++) {
			logit[y] =
				actTy(y) === 1
					? gone
						? -Infinity
						: logit[y]! + AO[1]! * rate
					: logit[y]! + AO[actTy(y)]!;
		}
		for (let y = 1; askMore && y < logit.length; y++) {
			if (actTy(y) !== 1) {
				logit[y] = -Infinity;
			}
		}
		// (A ball screen by who sets it: SCR_WHO.)
		const who = cfg.scrWho ?? SCR_WHO;
		for (const [k, j] of mates.entries()) {
			logit[4 + 3 * k] = logit[4 + 3 * k]! + who[taller[j]!]!;
		}
		// (A team's own way with ball screens is so many times the league's: its
		// tilt, fitted on the net's own odds, says how many times, and that holds
		// at ACT_ODDS too, where a tilt of the odds themselves is all but lost.)
		if (sysO && !gone) {
			let bs = 0;
			let rest = 0;
			let top = -Infinity;
			for (const l of logit) {
				top = Math.max(top, l);
			}
			for (let y = 0; y < logit.length; y++) {
				const w = Math.exp(logit[y]! - top);
				if (actTy(y) === 1) {
					bs += w;
				} else {
					rest += w;
				}
			}
			const add = tiltAtLevel(bs, rest, sysO[4]!, AO[1]! * rate);
			for (let y = 0; y < logit.length; y++) {
				if (actTy(y) === 1) {
					logit[y] = logit[y]! + add;
				}
			}
		}
		// (A SCREEN OFF THE BALL, by how the ten stand and where the five are off
		// to, against all else they might run: offCall.ts.)
		const muAt = Math.max(t0, t - 1) * 10;
		{
			let most = -Infinity;
			for (let y = 0; y < 16; y++) {
				most = Math.max(most, logit[y]!);
			}
			let rest = 0;
			for (let y = 0; y < 16; y++) {
				rest += Math.exp(logit[y]! - most);
			}
			const all = most + Math.log(rest);
			const more = { ...OFF_MORE, ...cfg.offMore };
			const how = {
				xy,
				ends: keysAt > t ? S.KXY.subarray(keysAt * 20, keysAt * 20 + 20) : xy,
				ball: holder,
				next: plan ? plan.j : -1,
				until: (until - t) / 10,
				ran: ran.filter((r) => r.at < t && r.at >= touchAt).length,
				since: (t - t0) / 10,
				rimX: RIM_X,
				rimY: RIM_Y,
			};
			for (let y = 16; y < logit.length && !askMore; y++) {
				const [u, s] = actionMen(y, mates);
				logit[y] =
					all +
					(!plan
						? more.kept
						: u === plan.j
							? more.his
							: s === plan.j
								? more.setter
								: more.other) +
					offCall(how, u!, s!, S.MU[muAt + u!]!, S.MU[muAt + s!]!) +
					(sysO ? sysO[kindOfOption(y)]! : 0);
			}
		}
		// (Started before the ball moves on - and with no man in it who is
		// still in the play of a screen he has set till that play is over.
		// Its start head says when each would start: each option weighed by
		// its own chance of starting then, before the ball moves on. Asked
		// just after his screen was set, the net - fitted on states where NBA
		// screeners were in the next action within 1.5 s 5 in 100 times, and
		// in another screen of their own 2 in 100, the soonest 2 s on - put
		// 15 in 100 on another screen of his on ours, 38 on any action of his:
		// so he went back to set it, and an asked roll (made 95 in 100 times
		// left alone) was made 23 in 100.)
		// (Nor, set by the man who has it next, later than he can be off it by
		// the throw to him.)
		const besideNo = (y: number) =>
			y >= 16 ||
			actionMen(y, mates).some((i) => i === scrOff!.s || i === scrOff!.u);
		const hi = Math.max(1, Math.ceil((until - t) / 2));
		const hiHis =
			dropOn && plan && plan.j !== holder
				? Math.min(hi, Math.ceil((throwTo(plan.j, t) - SCR_ON.run) / 2))
				: hi;
		// (How likely option y starts from `from` on, of when it would from `of` on.)
		const startsIn = (y: number, from: number, of: number): number => {
			const dt = actionsHeads(N, E[y - 1]!).dt;
			let mx = -Infinity;
			for (let b = 0; b < hi && b < dt.length; b++) {
				mx = Math.max(mx, dt[b]!);
			}
			let all = 0;
			let after = 0;
			const ball = actTy(y) === 1;
			for (let b = of; b < hi && b < dt.length; b++) {
				const p = Math.exp(dt[b]! - mx);
				all += p;
				after +=
					b >= from && b < top[y]!
						? ball
							? p * Math.exp(screenTill(rel - t - 2 * b - 1))
							: p
						: 0;
			}
			return all > 0 ? after / all : 0;
		};
		// (The latest a ball screen can start for him to use it: SCR_IN_TIME.)
		let used = until;
		if (keysAt > t) {
			const k = (keysAt * 10 + holder) * 2;
			const to = Math.hypot(S.KXY[k]! - RIM_X, S.KXY[k + 1]! - RIM_Y);
			used = Math.min(
				used,
				keysAt - (10 * Math.max(0, SCR_IN_TIME.out - to)) / SCR_IN_TIME.pace,
			);
		}
		if (holder === shooter && !(plan && plan.j !== holder)) {
			used = Math.min(used, rel - shotScreen(t));
		}
		const screenBy = Math.floor((used - t) / 2) + 1;
		const lo = new Int32Array(logit.length);
		const top = new Int32Array(logit.length).fill(hi);
		for (let y = 4; y < logit.length; y++) {
			if (logit[y] === -Infinity) {
				continue;
			}
			// (The two in one off the ball still to start run that, and it is the
			// only one till it does.)
			if (scrOff && scrOff.at > t && besideNo(y)) {
				logit[y] = -Infinity;
				continue;
			}
			let free = t;
			for (const i of actionMen(y, mates)) {
				if (inScreen(i, t)) {
					free = Math.max(free, setTo[i]!);
				}
			}
			const ty = actTy(y);
			if (
				(ty === 1 || ty === 3) &&
				plan &&
				actionMen(y, mates).at(-1) === plan.j
			) {
				top[y] = hiHis;
			}
			let least = 0;
			// (A ball screen while there is still time to use it, and no sooner
			// than its screener can be there, going as he is: SCR_IN_TIME.)
			if (ty === 1) {
				top[y] = Math.min(top[y]!, screenBy);
				const s = actionMen(y, mates)[0]!;
				const come = cameFrom(s, holder, nearD(holder), t);
				least = comeIn(come, SCR_IN_TIME.z) / 2;
			}
			// (One off the ball no sooner than the three of them can be there.)
			if (ty === 3) {
				const [u, v] = actionMen(y, mates);
				least = offSoonest(xy, u!, v!, S.MU[muAt + u!]!) / 2;
			}
			if (free <= t && top[y] === hi && least === 0 && ty !== 1) {
				continue;
			}
			lo[y] = Math.max(least, Math.ceil((free - t) / 2));
			if (lo[y]! >= top[y]!) {
				logit[y] = -Infinity;
				continue;
			}
			logit[y] = logit[y]! + Math.log(startsIn(y, lo[y]!, 0));
		}
		// (One called: when it starts, who is in it, how it is guarded and where
		// each of them is 1.5 s on.)
		const called = (y: number, hands: boolean) => {
			const e = E[y - 1]!;
			const hd = actionsHeads(N, e);
			const dl = Float64Array.from(hd.dt);
			for (let b = 0; b < dl.length; b++) {
				if (!came && (b < lo[y]! || b >= top[y]!)) {
					dl[b] = -Infinity;
				}
				if (actTy(y) === 1) {
					dl[b] = dl[b]! + screenTill(rel - t - 2 * b - 1);
				}
			}
			const b = pickFrom(dl, rng);
			let fs = Math.min(until - 1, t + Math.round((b + rng.next()) * 2));
			if (came) {
				fs = Math.min(until - 1, Math.max(t, came.at));
			}
			if (hands) {
				// (The very pass: it starts as he lets it go.)
				byHand(t);
				fs = Math.min(until - 1, Math.max(t, plan!.c - 2));
			}
			if (fs < t) {
				return;
			}
			// (Who: the offense's main man and his partner.)
			const ty = actTy(y);
			let m0: number;
			let m1 = -1;
			if (y <= 3) {
				m0 = holder;
			} else if (y <= 15) {
				const k = Math.floor((y - 4) / 3);
				const o = (y - 4) % 3;
				m0 = o === 2 ? mates[k]! : holder;
				m1 = o === 2 ? -1 : mates[k]!;
			} else {
				const k = Math.floor((y - 16) / 3);
				let j = (y - 16) % 3;
				j = j >= k ? j + 1 : j;
				m0 = mates[j]!;
				m1 = mates[k]!;
			}
			// (... and the defense's, how it guards ball screens and handoffs.)
			const cov = ty <= 2 ? pickFrom(covLogits(hd.cov), rng) : -1;
			// (WHOSE MAN A SCREEN OFF THE BALL IS SET ON: his own, as the matchup
			// has it - as the net was fitted, and as the labeller sees one. Set on
			// whichever defender was nearest him, half the ones that came to
			// nothing were on another man's: the screener's own, 45 in 100 of
			// those, come out with him. NBA, the nearest is his own 86 in 100 times
			// 1.5 s before; ours 65.)
			const ownMan = (j: number) => (ty === 3 ? S.MU[muAt + j]! : nearD(j));
			const d0 = ownMan(m0);
			const d1 = m1 >= 0 ? ownMan(m1) : -1;
			const men = [m0, m1, d0, d1 === d0 ? -1 : d1];
			const dts = (fs - t) / 10;
			actLeft = 1;
			const at = men.map((i, r) =>
				i < 0 ? undefined : placeOf(e, dts, r, cov, i, xy, fs, ty === 3),
			);
			return { fs, ty, m0, m1, cov, ownMan, men, at, left: actLeft };
		};
		// (It set down: who goes where and when, a screen set the screen plan's way.)
		const begin = (act: NonNullable<ReturnType<typeof called>>, y: number) => {
			const { fs, ty, m0, m1, cov, ownMan, men } = act;
			const wp = [
				Number.NaN,
				Number.NaN,
				Number.NaN,
				Number.NaN,
				Number.NaN,
				Number.NaN,
				Number.NaN,
				Number.NaN,
			];
			for (let r = 0; r < 4; r++) {
				const i = men[r]!;
				if (i < 0) {
					continue;
				}
				const [px, py] = act.at[r]!;
				// (From the time it starts: see wayFrom. His screen's play, if he
				// is still in one, kept till it is over.)
				if (inScreen(i, t)) {
					PWX[i] = px;
					PWY[i] = py;
					PWA[i] = fs;
					PWD[i] = fs + ACT_AFTER;
				} else {
					WPX[i] = px;
					WPY[i] = py;
					WPA[i] = fs;
					WPD[i] = fs + ACT_AFTER;
					PWA[i] = -1;
				}
				wp[2 * r] = px;
				wp[2 * r + 1] = py;
			}
			const now = { y, cov, men, until, holder };
			const offBall = ty === 3;
			const row = { at: fs, ty, m0, m1 };
			ran.push(row);
			actions.push({ t: (fs - t0) / 10, ty, men, cov, wp });
			const made = {
				made: t,
				at: fs,
				ty: ty - 1,
				cov,
				men,
				wx: men.map((i, r) => (i >= 0 ? wp[2 * r]! : 0)),
				wy: men.map((i, r) => (i >= 0 ? wp[2 * r + 1]! : 0)),
				off: offBall,
			};
			plansA.push(made);
			if (offBall) {
				offNow = { now, ran: row, plan: made };
			} else {
				ranMen = men;
				actAt = fs;
				actNow = now;
				ranTy = ty;
			}
			if (ty === 1 || ty === 3) {
				// (A screen: set the screen plan's way.)
				const sc = m1;
				const u = m0;
				// (On his way to it once he is free: see above.)
				const free = inScreen(sc, t) ? setTo[sc]! : t;
				for (let f = Math.max(free, fs - SCR_AHEAD); f <= fs; f++) {
					S.SDT[f * 10 + sc] = fs - f;
					if (u === holder) {
						S.UDT[f * 10 + u] = fs - f;
					}
				}
				const hold = cfg.screenHold;
				const next: Screen = {
					s: sc,
					u,
					at: fs,
					end: fs + hold[Math.floor(rng.next() * hold.length)]!,
					g: -1,
					...(ty === 1 ? { routeU: routeRng.next(), cov } : {}),
					...(came ? { withPass: true } : {}),
				};
				// (On his way to it at the pace it asks: from where he is to the
				// man he screens by then, straight, no faster than a man can run.)
				const g = ownMan(u);
				next.pace = Math.min(
					cfg.vmax,
					Math.max(
						0,
						Math.hypot(
							xy[2 * g]! - xy[2 * sc]!,
							xy[2 * g + 1]! - xy[2 * sc + 1]!,
						) - cfg.screenAt,
					) / Math.max(0.1, (fs - free) / 10),
				);
				if (offBall && offRuns) {
					// (Off the ball: on his spot from a drawn while before it starts
					// to a drawn while after, then to his place; and the man it is
					// for run off it - offScreen.ts.)
					next.on = Math.max(t, fs - offOn(offRng.next()));
					next.holdU = offRng.next();
					next.end = fs + Math.max(1, offHold(next.holdU));
					if (WPA[sc] === fs) {
						WPA[sc] = Math.min(next.end, fs + ACT_AFTER - 1);
					}
					offOf[u] = {
						sc: next,
						at: fs,
						x: wp[0]!,
						y: wp[1]!,
						far: -1,
						along: offRng.next(),
						across: offRng.next(),
						manAlong: offRng.next(),
						manAcross: offRng.next(),
						side: 0,
					};
				}
				if (offBall) {
					// (One still being set is, till it is over.)
					if (scrOff && t < scrOff.end && !scrHeld) {
						scrHeld = scrOff;
					}
					scrOff = next;
				} else {
					scrNext = next;
				}
				screens.push({ t: (fs - t0) / 10, s: sc, u });
			}
		};
		// (And as likely as the men in it leave the next catch its room: called
		// again without it as often as NBA ones there were fewer.)
		let y = came
			? 4 + 3 * mates.indexOf(came.s)
			: handY >= 0
				? handY
				: pickFrom(logit, rng);
		const hands = handOn && actTy(y) === 2;
		if (handOn && !hands && t === touchAt) {
			notHands();
		}
		// (One off the ball, and beside it what the ball's own men run.)
		for (let more = true; more;) {
			let act = y > 0 ? called(y, hands) : undefined;
			for (
				let z = 1;
				act && !came && !hands && act.left < 1 && rng.next() >= act.left;
				z++
			) {
				logit[y] = -Infinity;
				y = z < ACT_TRIES ? pickFrom(logit, rng) : 0;
				act = y > 0 ? called(y, false) : undefined;
			}
			if (act) {
				begin(act, y);
			}
			more = act?.ty === 3;
			if (more) {
				for (let z = 4; z < logit.length; z++) {
					if (besideNo(z)) {
						logit[z] = -Infinity;
					} else if (actTy(z) === 1) {
						// (The ball screen after it.)
						const from = Math.max(
							lo[z]!,
							Math.ceil((scrOff!.at + OFF_FIRST - t) / 2),
						);
						logit[z] = logit[z]! + Math.log(startsIn(z, from, lo[z]!));
						lo[z] = from;
					}
				}
				y = pickFrom(logit, rng);
			} else if (act) {
				actFill(t);
			} else {
				planNone(t);
			}
		}
	};
	// (A screen off the ball coming up: where it is set, from where the man it
	// is for is and is to be off it - see offScreen.ts - and the side of it he
	// comes by on, his own man on the other. And set where the screener is
	// once he is in that man's way.)
	// (Kept to where he can be by then, `left` tenths on: BEND, oneWay.ts.)
	const inReach = (
		at: [number, number],
		s: number,
		t: number,
		left: number,
	) => {
		const x = gen[(t * 10 + s) * 2]!;
		const y = gen[(t * 10 + s) * 2 + 1]!;
		const f = goingOn(left);
		const cx = x + (x - gen[((t - 1) * 10 + s) * 2]!) * f;
		const cy = y + (y - gen[((t - 1) * 10 + s) * 2 + 1]!) * f;
		const d = Math.hypot(at[0] - cx, at[1] - cy);
		const most = BEND * left * left;
		if (oneWay && d > most) {
			at[0] = cx + ((at[0] - cx) * most) / d;
			at[1] = cy + ((at[1] - cy) * most) / d;
		}
	};
	const offWhere = (t: number) => {
		for (let i = 0; i < 10; i++) {
			const run = offOf[i];
			if (!run || t < run.at - OFF_LEAD || run.sc.g < 0) {
				continue;
			}
			// (He can't be there by then: let go, and called again when he can.)
			if (run.sc === scrOff && run.at > t && run.sc.spot) {
				const [sx, sy] = run.sc.spot;
				const d = Math.hypot(
					gen[(t * 10 + i) * 2]! - sx,
					gen[(t * 10 + i) * 2 + 1]! - sy,
				);
				if (d > OFF_LATE.by + OFF_LATE.pace * (run.at - t)) {
					dropOff(t);
					continue;
				}
			}
			const { s, g, spot } = run.sc;
			if (spot) {
				const left = run.at - t;
				if (left <= 0) {
					continue;
				}
				// (The man it is on, where he is going to be as it starts.)
				const f = Math.min(left, OFF_SEE);
				const gx = gen[(t * 10 + g) * 2]!;
				const gy = gen[(t * 10 + g) * 2 + 1]!;
				const px = gx + (gx - gen[((t - 1) * 10 + g) * 2]!) * f;
				const py = gy + (gy - gen[((t - 1) * 10 + g) * 2 + 1]!) * f;
				const hx = gen[(t * 10 + s) * 2]!;
				const hy = gen[(t * 10 + s) * 2 + 1]!;
				if (t < run.sc.on! && Math.hypot(px - hx, py - hy) < OFF_REACH) {
					run.sc.on = t;
					run.sc.spot = [hx, hy];
					run.far = -1;
				}
				if (t < run.sc.on!) {
					inReach(spot, s, t, left);
				}
				continue;
			}
			const x0 = gen[(t * 10 + i) * 2]!;
			const y0 = gen[(t * 10 + i) * 2 + 1]!;
			const sx = gen[(t * 10 + s) * 2]!;
			const sy = gen[(t * 10 + s) * 2 + 1]!;
			const r = Math.max(1e-3, Math.hypot(run.x - x0, run.y - y0));
			const ex = (run.x - x0) / r;
			const ey = (run.y - y0) / r;
			const his =
				(gen[(t * 10 + g) * 2 + 1]! - y0) * ex -
					(gen[(t * 10 + g) * 2]! - x0) * ey >=
				0
					? 1
					: -1;
			let near = Infinity;
			for (let q = 0; q < OFF_SPOTS; q++) {
				const [a, b] = offSpot(t - run.at, offRng.next(), offRng.next());
				const px = Math.min(46, Math.max(1, x0 + a * r * ex - his * b * ey));
				const py = Math.min(49, Math.max(1, y0 + a * r * ey + his * b * ex));
				const d = Math.hypot(px - sx, py - sy);
				if (d < near) {
					near = d;
					run.sc.spot = [px, py];
				}
			}
			if (oneWay) {
				const at = run.sc.spot!;
				inReach(at, s, t, Math.max(0, run.at - t));
				near = Math.hypot(at[0] - sx, at[1] - sy);
			}
			run.side = -his;
			run.sc.on = Math.min(
				run.at,
				Math.max(run.sc.on!, t + Math.ceil((near / OFF_PACE) * 10)),
			);
			keysFrom(t);
		}
	};
	// (As an action starts, each man in it is set off to his place at the
	// pace it asks: from where he is then to there by then, straight - what
	// the real men it was fitted on covered in that time - no faster than a
	// man can run.)
	const wayFrom = (t: number) => {
		if (oneWay && actNow && actAt === t) {
			placesNow(t, actNow);
			actNow = undefined;
		}
		if (offNow && scrOff && scrOff.at <= t) {
			if (oneWay) {
				placesNow(t, offNow.now);
			}
			offNow = undefined;
		}
		for (let i = 0; i < 10; i++) {
			if (PWA[i]! >= 0 && t >= setTo[i]!) {
				WPX[i] = PWX[i]!;
				WPY[i] = PWY[i]!;
				WPA[i] = PWA[i]!;
				WPD[i] = PWD[i]!;
				PWA[i] = -1;
			}
			if (WPA[i] === t) {
				WPP[i] = Math.min(
					cfg.vmax,
					Math.hypot(
						WPX[i]! - gen[(t * 10 + i) * 2]!,
						WPY[i]! - gen[(t * 10 + i) * 2 + 1]!,
					) /
						((WPD[i]! - t) / 10),
				);
			}
		}
	};
	// (A handoff to him planned or under way: he comes for the ball, he
	// sets no screen.)
	const handsOff = (k: number, t: number) =>
		plansA.some(
			(p) => p.ty === 1 && p.men[1] === k && p.at >= 0 && t < p.at + ACT_AFTER,
		);
	// (A planned screen set sooner than planned: the plan starts now.)
	const retime = (was: number, t: number, k: number) => {
		for (const p of plansA) {
			if (p.at === was && p.men[1] === k) {
				p.at = t;
				for (const i of p.men) {
					if (i >= 0 && WPA[i] === was) {
						WPA[i] = t;
						WPD[i] = t + ACT_AFTER;
					}
				}
			}
		}
		for (const r of ran) {
			if (r.at === was) {
				r.at = t;
			}
		}
		if (actAt === was) {
			actAt = t;
		}
		for (let f = t; f <= was && f < n; f++) {
			for (const m of [k, holder]) {
				if (S.SDT[f * 10 + m]! >= 0) {
					S.SDT[f * 10 + m] = f === t ? 0 : -1;
				}
				if (S.UDT[f * 10 + m]! >= 0) {
					S.UDT[f * 10 + m] = f === t ? 0 : -1;
				}
			}
		}
		actFill(t);
	};
	// (A ball screen planned, the man with it going in without it, is called off: by how far out
	// he would be as it is set, going as he is - screenOff.ts.)
	const calledOff = (t: number): boolean => {
		const sc = scrNext ?? scrHeld;
		if (
			(cfg.screenOff ?? 1) <= 0 ||
			!sc ||
			// (One that comes with the pass is as many as NBA teams set: none too
			// many called.)
			(sc.withPass && (cfg.passStay ?? 1) > 0) ||
			sc.u !== holder ||
			sc.routeU === undefined ||
			t >= sc.end ||
			(setFor[sc.s] === holder && setFrom[sc.s]! > touchAt)
		) {
			return false;
		}
		const r = rimFrom(t, holder);
		const f = Math.max(touchAt, t - 3);
		const v = t > f ? (rimFrom(f, holder) - r) / (t - f) : 0;
		const rate = screenRate(
			r - Math.max(0, v) * Math.min(SCREEN_OFF_SEE, Math.max(0, sc.at - t)),
		);
		if (stay.of !== touchAt) {
			stay.of = touchAt;
			stay.u = stayRng.next();
			stay.rate = 0;
		}
		stay.rate = Math.max(stay.rate, rate);
		if (stay.u * stay.rate <= rate) {
			return false;
		}
		if (sc === scrHeld) {
			scrHeld = undefined;
			for (const i of [sc.s, sc.u]) {
				if (WPA[i]! >= sc.at) {
					WPA[i] = -1;
					WPD[i] = -1;
				}
			}
		} else {
			dropNext(t);
		}
		planNone(t);
		keysFrom(t);
		return true;
	};
	// (Where the screener s is on his way to the one he is to set on g for u:
	// ft off its spot and off u, and how much nearer each than 0.2 s ago.)
	const comingTo = (
		s: number,
		u: number,
		g: number,
		t: number,
		withPass = false,
	): Coming => {
		const offSpot = (f: number): number => {
			hipOf(g, u, f, withPass);
			return Math.hypot(
				hipX - gen[(f * 10 + s) * 2]!,
				hipY - gen[(f * 10 + s) * 2 + 1]!,
			);
		};
		const f = Math.max(0, t - 2);
		const was = offSpot(f);
		const spot = offSpot(t);
		const man = manApart(t, s, u);
		return {
			spot,
			man,
			nearSpot: was - spot,
			nearMan: manApart(f, s, u) - man,
		};
	};
	// THE SCREEN'S TIME IS THE TWO MEN'S. A ball screen planned for the man with
	// it starts when NBA ones did with its screener and the man it is for so far
	// off and coming so (screenCome.ts comeIn), looked up again every tenth: the
	// plan and all in it put back, or brought on, with it, for as long as the
	// ball stays.
	const waitFor = (t: number) => {
		// (The screener gone in at the rim ahead of the drive: nor is it set.)
		const gone = wentIn >= 0 && scrNext?.s === wentIn;
		wentIn = -1;
		if (gone) {
			dropNext(t);
			planNone(t);
			keysFrom(t);
			return;
		}
		if (calledOff(t)) {
			return;
		}
		const sc = scrNext;
		if (
			!sc ||
			// (Set already: it is under way.)
			t > sc.at ||
			sc.g < 0 ||
			sc.u !== holder ||
			sc.spot ||
			sc.routeU === undefined
		) {
			return;
		}
		const was = sc.at;
		const coming = comingTo(sc.s, sc.u, sc.g, t, sc.withPass);
		// (He is where he would be anyway till it is time to go: with longer
		// left than all but the slowest NBA screeners took from there, he is
		// still one of the mates with room to give. He was drawn to the man
		// with it from when it was planned, up to 4 s before.)
		sc.stays = sc.stays !== false && was - t > comeIn(coming, COME_FIRST_Z);
		let due = was;
		if (!sc.stays) {
			sc.z = (sc.z ?? comeZ(coming, was - t)) * COME_KEEP;
			due = t + Math.max(1, Math.round(comeIn(coming, sc.z)));
			// (He has gone after him long enough and is no nearer: he lets it
			// go. COME_GIVE.)
			sc.till ??= t + (due - t) * COME_GIVE.times + COME_GIVE.more;
			if (t > sc.till && coming.spot > COME_GIVE.off) {
				dropNext(t);
				planNone(t);
				keysFrom(t);
				return;
			}
		}
		// (And in time for it to be used before he is to throw it or shoot, if
		// the screener can be there by then: not come up to him for nothing.)
		const shoots = !(plan && plan.j !== holder) && holder === shooter;
		if (shoots || (plan && plan.j !== holder)) {
			const last = shoots
				? rel - shotScreen(t)
				: t + throwTo(plan!.j, t) - SCR_ON.run - 1;
			if (due > last) {
				due = Math.min(due, Math.max(t + 1, last, t + dueIn(coming.spot)));
			}
			// (There too late for his shot all the same: not set. Put back and
			// put back, one trip in eight had its screener get there as it went
			// up, NBA one in a hundred.)
			if (shoots && due > last + SHOT_SCREEN_LATE) {
				dropNext(t);
				planNone(t);
				keysFrom(t);
				return;
			}
		}
		// (Not the next pass with it: the planner timed that by NBA men with
		// screens coming as late as theirs came, and put back with each late
		// one it was thrown a second and more after they threw it, one touch
		// in ten. He has a tenth of a second less to use it, and as many are
		// set.)
		// (Set by the man who has it next, and he can't be there and off it by
		// the throw to him: not set.)
		if (
			dropOn &&
			plan?.j === sc.s &&
			t < plan.c &&
			due > t + throwTo(sc.s, t) - SCR_ON.run
		) {
			dropNext(t);
			planNone(t);
			keysFrom(t);
			return;
		}
		const at = Math.min(scrUntil - 1, due);
		if (at === was || at < t) {
			return;
		}
		for (const p of plansA) {
			if (p.at === was && p.men[1] === sc.s) {
				p.at = at;
				for (const i of p.men) {
					if (i >= 0 && WPA[i] === was) {
						WPA[i] = at;
						WPD[i] = at + ACT_AFTER;
					}
					if (i >= 0 && PWA[i] === was) {
						PWA[i] = at;
						PWD[i] = at + ACT_AFTER;
					}
				}
			}
		}
		for (const r of ran) {
			if (r.at === was) {
				r.at = at;
			}
		}
		if (actAt === was) {
			actAt = at;
		}
		sc.at = at;
		sc.end += at - was;
		for (let f = Math.max(t, at - SCR_AHEAD); f <= Math.max(at, was); f++) {
			if (f < n) {
				S.SDT[f * 10 + sc.s] = f <= at ? at - f : -1;
				S.UDT[f * 10 + sc.u] = f <= at ? at - f : -1;
			}
		}
		actFill(t, Math.max(at, was) + ACT_AFTER);
	};
	// (Is one set, by this tenth: for each mate off the ball, the action
	// labeller's test - see SCR_ON. The man with it as the count runs.)
	let scrHolder = -1;
	// OFF IT ONCE HE HAS GONE BY. The hold a screen's play draws is from
	// as it is set; NBA screeners were going 0.1 s after the man it was for
	// passed them at the median (0.5 s eight times in ten), ours, held the
	// whole draw while the man with it came late, 0.2 s and 1 s - stood
	// there, arms folded, with him gone. So a set is over SCR_GONE tenths
	// after the man it is for came nearest its screener, once he is SCR_BY
	// ft past that.
	// (His place at tenth f kept within SCREEN_HOLD of where his screen
	// was set, x y.)
	const onHold = (f: number, k: number, x: number, y: number) => {
		const ex = gen[(f * 10 + k) * 2]! - x;
		const ey = gen[(f * 10 + k) * 2 + 1]! - y;
		const e = Math.hypot(ex, ey);
		if (e > SCREEN_HOLD) {
			gen[(f * 10 + k) * 2] = x + (ex * SCREEN_HOLD) / e;
			gen[(f * 10 + k) * 2 + 1] = y + (ey * SCREEN_HOLD) / e;
		}
	};
	const setNear = new Float64Array(10).fill(Infinity);
	const setNearT = new Int32Array(10).fill(-1);
	const screenGone = (t: number) => {
		for (let k = 0; k < 10; k++) {
			const u = setFor[k]!;
			if (u < 0 || setFrom[k]! < 0 || t < setFrom[k]! || t >= setEnd[k]!) {
				continue;
			}
			if (setNearT[k]! < setFrom[k]!) {
				setNear[k] = Infinity;
			}
			const d = Math.hypot(
				gen[(t * 10 + k) * 2]! - gen[(t * 10 + u) * 2]!,
				gen[(t * 10 + k) * 2 + 1]! - gen[(t * 10 + u) * 2 + 1]!,
			);
			if (d < setNear[k]!) {
				setNear[k] = d;
				setNearT[k] = t;
			} else if (d >= setNear[k]! + SCR_BY && t >= setNearT[k]! + SCR_GONE) {
				setEnd[k] = t;
				setStay[k] = Math.min(setStay[k]!, t - setFrom[k]! + ROLL_LEAD);
				for (const sc of [scrNext, scrHeld, scrOff]) {
					if (sc && sc.s === k && sc.end > t) {
						sc.end = t;
					}
				}
			}
		}
	};
	const screenSet = (t: number) => {
		const hx = gen[(t * 10 + Math.max(0, holder)) * 2]!;
		const hy = gen[(t * 10 + Math.max(0, holder)) * 2 + 1]!;
		const out = Math.hypot(hx - RIM_X, hy - RIM_Y) >= SCR_ON.out;
		if (holder < 0 || flight || holder !== scrHolder || !out) {
			scrRun.fill(0);
			scrHolder = flight ? -1 : holder;
			if (holder < 0 || flight || !out) {
				return;
			}
		}
		// (The defender nearest a spot, but one.)
		const nearD = (x: number, y: number, but: number) => {
			let g = -1;
			let gd = Infinity;
			for (let d = 0; d < 10; d++) {
				if (!off[d] && d !== but) {
					const e = Math.hypot(
						gen[(t * 10 + d) * 2]! - x,
						gen[(t * 10 + d) * 2 + 1]! - y,
					);
					if (e < gd) {
						gd = e;
						g = d;
					}
				}
			}
			return g;
		};
		const g = nearD(hx, hy, -1);
		const gx = gen[(t * 10 + g) * 2]!;
		const gy = gen[(t * 10 + g) * 2 + 1]!;
		const gd = Math.hypot(gx - hx, gy - hy);
		for (let k = 0; k < 10; k++) {
			if (!off[k] || k === holder) {
				continue;
			}
			const kx = gen[(t * 10 + k) * 2]!;
			const ky = gen[(t * 10 + k) * 2 + 1]!;
			const sp =
				Math.hypot(
					kx - gen[((t - 1) * 10 + k) * 2]!,
					ky - gen[((t - 1) * 10 + k) * 2 + 1]!,
				) * 10;
			const on =
				Math.hypot(kx - gx, ky - gy) < SCR_ON.onD &&
				Math.hypot(kx - hx, ky - hy) < SCR_ON.near &&
				gd < SCR_ON.dNear &&
				sp < SCR_ON.slow;
			scrRun[k] = on ? scrRun[k]! + 1 : 0;
			if (scrRun[k] !== SCR_ON.run || t - scrLast[k]! < SCR_ON.again) {
				continue;
			}
			scrLast[k] = t;
			scrFor[k] = holder;
			if (coverOn) {
				// (Set, whatever he does then: the call he came on, or one drawn now.)
				if (covers[k]?.u !== holder) {
					coverNew(k, holder, covDrawn(k), t, true, t);
				} else if (!covers[k]!.set) {
					covers[k]!.at = t;
					covers[k]!.set = true;
				}
			}
			const Hz = Math.min(SCR_H, rel - t);
			// (Not a man the play has somewhere else to be: the shot, a catch
			// too soon to set one first or a handoff he comes for, an action
			// of his still to start - unless it is this screen. A screener the
			// next pass goes to sets it and takes the pass off it, as NBA ones
			// did: off the screen, the catch the formation laid for him was
			// out where he stood, and 25 in 100 of them popped, NBA 9.)
			const mine = scrNext?.s === k || scrHeld?.s === k || scrOff?.s === k;
			// (The shooter sets one too, till the last of his way to his shot.)
			const Hs = rel - t - USE_SHOT_LAST;
			if (
				Hz < SCR_ON.run ||
				(k === shooter && Hs < SCR_ON.run) ||
				(plan &&
					plan.j === k &&
					t < plan.c &&
					(plan.c - t <= SCR_ON.run || handsOff(k, t))) ||
				(WPA[k]! > t && !mine)
			) {
				continue;
			}
			// (How long the ball stays in the hands of the man it is for: till
			// his shot, or his throw as the ball plan has it.)
			let Hh = Hz;
			if (plan && plan.j !== holder && t < plan.c) {
				const d = Math.hypot(plan.lx - hx, plan.ly - hy);
				Hh = Math.min(
					Hz,
					Math.max(1, plan.c - Math.max(flightFrames(d), airLeast(d)) - t),
				);
			}
			// (What he sees, in his own frame to the rim - along, across: where
			// he is and how he is going, the man with it, the defender on him
			// and his own; who the two are, and the time left.)
			const sd = nearD(kx, ky, g);
			const rk = Math.max(1e-3, Math.hypot(RIM_X - kx, RIM_Y - ky));
			const ux = (RIM_X - kx) / rk;
			const uy = (RIM_Y - ky) / rk;
			const wx = -uy;
			const wy = ux;
			const x = scrX;
			let q = 0;
			const at = (m: number) => {
				const px = gen[(t * 10 + m) * 2]! - kx;
				const py = gen[(t * 10 + m) * 2 + 1]! - ky;
				x[q++] = (px * ux + py * uy) / 10;
				x[q++] = (px * wx + py * wy) / 10;
			};
			const going = (m: number) => {
				const vx =
					(gen[(t * 10 + m) * 2]! - gen[((t - 2) * 10 + m) * 2]!) / 0.2;
				const vy =
					(gen[(t * 10 + m) * 2 + 1]! - gen[((t - 2) * 10 + m) * 2 + 1]!) / 0.2;
				x[q++] = (vx * ux + vy * uy) / 10;
				x[q++] = (vx * wx + vy * wy) / 10;
			};
			x[q++] = rk / 30;
			x[q++] = (kx - RIM_X) / rk;
			x[q++] = (ky - RIM_Y) / rk;
			going(k);
			at(holder);
			going(holder);
			at(g);
			going(g);
			at(sd);
			going(sd);
			x[q++] = posc[k]! / 2;
			x[q++] = posc[holder]! / 2;
			x[q++] = Hz / SCR_H;
			x[q++] = S.SC[t]! / 24;
			x[q++] = Hh / SCR_H;
			// (And whether he is the tallest of the five, or the next: NBA
			// screeners the tallest on the floor rolled 6 in 10 times whatever
			// their size, the others 4 in 10 or fewer - more than the head's
			// positions alone told it. Fitted on 81 SportVU games as rows of
			// their own, the head as it was.)
			x[q++] = taller[k] === 0 ? 1 : 0;
			x[q++] = taller[k] === 1 ? 1 : 0;
			const o = screenOut(N, x);
			const c = pickFrom(o.lw, scrRng);
			const y = new Float64Array(SCR_DY);
			for (let j = 0; j < SCR_DY; j++) {
				y[j] =
					o.mu[SCR_DY * c + j]! +
					Math.exp(o.ls[SCR_DY * c + j]!) * scrRng.normal();
			}
			// (Stands on it this long, planted on the spot it is set on, then
			// goes - the next pass his, off it in time to take it.)
			const catcher = !!plan && plan.j === k && t < plan.c;
			const hold = Math.min(
				Hz,
				k === shooter ? Hs : Infinity,
				catcher ? plan!.c - t - SCR_ON.run : Infinity,
				mayStand(t, k),
				Math.max(0, Math.round(Math.exp(y[0]!) - 1)),
			);
			setFrom[k] = t;
			setEnd[k] = t + hold;
			setTo[k] = t + Hz;
			setStay[k] = hold;
			setFor[k] = holder;
			setOn[k] = g;
			// (Over it or under it: as the plan had it, if it was the plan's,
			// or as drawn as he came up on him.)
			const planned = [scrNext, scrHeld].find(
				(sc) => sc?.s === k && sc.u === holder && sc.routeU !== undefined,
			);
			if (planned && planned.under === undefined) {
				planned.under = routeOf(planned.routeU!, holder, g, k, t, 0);
			}
			setUnder[k] = (
				planned
					? planned.under
					: comeFor[k] === holder && comeT[k]! >= t - SCREEN_SIDE.lead
						? comeU[k] === 1
						: routeOf(routeRng.next(), holder, g, k, t, 0)
			)
				? 1
				: 0;
			sets.push({ m: k, a: t - t0, b: t + hold - t0, u: holder });
			for (const sc of [scrNext, scrHeld, scrOff]) {
				if (sc && sc.s === k) {
					if (sc.at > t) {
						retime(sc.at, t, k);
					}
					sc.at = Math.min(sc.at, t);
					sc.end = t + hold;
				}
			}
			for (let f = t + 1; f <= Math.min(upto[k]!, t + hold); f++) {
				onHold(f, k, kx, ky);
			}
			// (Then to his place off it - the shooter's is the game's.)
			if (k !== shooter) {
				WPX[k] = Math.min(46, Math.max(1, kx + 10 * (y[1]! * ux + y[2]! * wx)));
				WPY[k] = Math.min(49, Math.max(1, ky + 10 * (y[1]! * uy + y[2]! * wy)));
				WPA[k] = t + hold;
				WPD[k] = t + Hz;
			}
			// (And his key at the next ball event where the screen's play has
			// him then - planted, then on his way there - as the mover sees
			// it: the formation laid it not knowing of the screen. His catch
			// there, if the next pass is his.)
			if (keysAt > t && k !== shooter) {
				const a = Math.min(
					1,
					Math.max(0, (keysAt - t - hold) / Math.max(1, Hz - hold)),
				);
				const qx = kx + (WPX[k]! - kx) * a;
				const qy = ky + (WPY[k]! - ky) * a;
				S.KXY[(keysAt * 10 + k) * 2] = qx;
				S.KXY[(keysAt * 10 + k) * 2 + 1] = qy;
				if (catcher) {
					plan!.lx = qx;
					plan!.ly = qy;
				}
			}
			// (And the man it is for, off it with the ball till it leaves his
			// hands - not the shooter: his spot is the game's.)
			if (holder !== shooter && Hh >= SCR_ON.run && !(WPA[holder]! > t)) {
				WPX[holder] = Math.min(
					46,
					Math.max(1, hx + 10 * (y[3]! * ux + y[4]! * wx)),
				);
				WPY[holder] = Math.min(
					49,
					Math.max(1, hy + 10 * (y[3]! * uy + y[4]! * wy)),
				);
				WPA[holder] = t;
				WPD[holder] = t + Hh;
				offAt[holder] = t + Hh;
				// (His key where he is to throw it from.)
				if (plan && keysAt > t) {
					S.KXY[(keysAt * 10 + holder) * 2] = WPX[holder]!;
					S.KXY[(keysAt * 10 + holder) * 2 + 1] = WPY[holder]!;
				}
			} else if (holder !== shooter) {
				layHim(t);
			}
		}
	};
	const planNext = (
		t: number,
		ctx0: Float32Array,
		per0: Float32Array,
		mates: number[],
		until: number,
	) => {
		if (N.actions) {
			planAction(t, ctx0, per0, mates, until);
		} else {
			planScreen(t, ctx0, per0, mates, until);
		}
	};
	// (Where the man with it is to let it go, laid again alone, the rest kept: a
	// screen has just been set for him - throwFrom.ts SCREEN_GONE.)
	const layHim = (t: number): void => {
		if (!plan || plan.hand || plan.j === holder || keysAt <= t) {
			return;
		}
		const pf = planFeats(
			gen.subarray(t * 20, t * 20 + 20),
			velAt(t),
			off,
			posc,
			holder,
			shooter,
			ast,
			spot,
			kind,
			(rel - t) / 10,
			S.SC[t]!,
			npass,
			(t - goT) / 10,
		);
		const kept = new Float32Array(10);
		for (const [q, m] of [holder, ...pf.mates].entries()) {
			kept[2 * q] = S.KXY[(keysAt * 10 + m) * 2]!;
			kept[2 * q + 1] = S.KXY[(keysAt * 10 + m) * 2 + 1]!;
		}
		const { endk } = lay(
			pf.ctx,
			pf.per,
			pf.mates,
			gen.subarray(t * 20, t * 20 + 20),
			velAt(t),
			{ ...plan, dtf: keysAt - t },
			rel - t,
			kept,
			0,
			(keysAt - t) / 10,
		);
		keysTo(holder, endk[0]!, endk[1]!);
	};
	// (A ball screen set for him since he got it.)
	const hadScreen = (): boolean =>
		setFor.some((u, k) => u === holder && setFrom[k]! >= touchAt);
	// (Where the two of them see it now: the screener, the man he will
	// screen - the defender nearest the man it is for; that man, his screener.)
	const screenNow = (t: number) => {
		if (scrHeld && t >= scrHeld.end) {
			scrHeld = undefined;
		}
		if (scrOff && t >= scrOff.end) {
			scrOff = undefined;
		}
		for (const sc of [scrNext, scrHeld, scrOff]) {
			if (!sc) {
				continue;
			}
			const { s, u } = sc;
			let gd = Infinity;
			// (Off the ball, on his own man - the matchup's, as the action
			// labeller has it: see ownMan.)
			if (u !== holder) {
				sc.g = S.MU[t * 10 + u]!;
			}
			for (let d = 0; d < 10 && u === holder; d++) {
				if (!off[d]) {
					const e = Math.hypot(
						gen[(t * 10 + d) * 2]! - gen[(t * 10 + u) * 2]!,
						gen[(t * 10 + d) * 2 + 1]! - gen[(t * 10 + u) * 2 + 1]!,
					);
					if (e < gd) {
						gd = e;
						sc.g = d;
					}
				}
			}
			if (S.SDT[t * 10 + s]! >= 0) {
				S.SXY[(t * 10 + s) * 2] = gen[(t * 10 + sc.g) * 2]!;
				S.SXY[(t * 10 + s) * 2 + 1] = gen[(t * 10 + sc.g) * 2 + 1]!;
				S.UXY[(t * 10 + u) * 2] = gen[(t * 10 + s) * 2]!;
				S.UXY[(t * 10 + u) * 2 + 1] = gen[(t * 10 + s) * 2 + 1]!;
			}
		}
	};

	// (How far out the nearest in of man i's other mates off the ball will be
	// OTHER_ON s on, going in as he is: cutRuns.ts.)
	const othersIn = (t: number, i: number): number => {
		let least = 99;
		for (let m = 0; m < 10; m++) {
			if (off[m] && m !== i && m !== holder) {
				const r = rimFrom(t, m);
				const pace = (rimFrom(Math.max(0, t - 2), m) - r) / 0.2;
				least = Math.min(least, Math.max(0, r - OTHER_ON * Math.max(0, pace)));
			}
		}
		return least;
	};
	// (Which part of the floor across man m is on his way to: his catch, his
	// shot, his place in what is run - or where he is. And how many of man i's
	// mates are on each side of it so, and in the middle.)
	const headed = (t: number, m: number): number =>
		plan && m === plan.j && plan.c > t && plan.c - t <= HEADED
			? plan.ly
			: m === shooter && rel - t <= HEADED
				? spot[1]
				: WPA[m]! <= t && t < WPD[m]!
					? WPY[m]!
					: gen[(t * 10 + m) * 2 + 1]!;
	const matesOn = (t: number, i: number): [number, number, number] => {
		const on: [number, number, number] = [0, 0, 0];
		for (let m = 0; m < 10; m++) {
			if (off[m] && m !== i) {
				on[sideOf(headed(t, m))] += 1;
			}
		}
		return on;
	};

	// The formation: where the five will be at that next ball event.
	const lay = (
		ctx: Float32Array,
		per: Float32Array,
		mates: number[],
		xy: Float32Array,
		v: Float32Array,
		p: { j: number; dtf: number; lx: number; ly: number } | undefined,
		rem: number,
		kept?: Float32Array,
		only = 0,
		// (A screen set for him on the way, and he has it so long after, s.)
		screened?: number,
	) => {
		const slots = [holder, ...mates];
		const pos0 = new Float32Array(10);
		const vel0 = new Float32Array(10);
		for (const [s, m] of slots.entries()) {
			pos0[2 * s] = xy[2 * m]!;
			pos0[2 * s + 1] = xy[2 * m + 1]!;
			vel0[2 * s] = v[2 * m]!;
			vel0[2 * s + 1] = v[2 * m + 1]!;
		}
		const endk = Float32Array.from(pos0);
		const placed = [0, 0, 0, 0, 0];
		let pre: number;
		let dt: number;
		if (p) {
			pre = 1 + mates.indexOf(p.j);
			endk[2 * pre] = p.lx;
			endk[2 * pre + 1] = p.ly;
			dt = p.dtf / 10;
		} else {
			pre = 0;
			if (holder === shooter) {
				endk[0] = spot[0];
				endk[1] = spot[1];
			}
			dt = rem / 10;
		}
		placed[pre] = 1;
		// (Laid again for him alone, the rest kept where they were laid.)
		if (kept) {
			for (let q = 0; q < 5; q++) {
				if (q !== pre && q !== only) {
					endk[2 * q] = kept[2 * q]!;
					endk[2 * q + 1] = kept[2 * q + 1]!;
					placed[q] = 1;
				}
			}
		}
		const todo = [0, 1, 2, 3, 4].filter((q) => !placed[q]);
		for (let a = todo.length - 1; a > 0; a--) {
			const b = Math.floor(rng.next() * (a + 1));
			[todo[a], todo[b]] = [todo[b]!, todo[a]!];
		}
		// (The man throwing it first, by where it is to be caught, the rest
		// round the two of them: laid after them, he was kept off each mate
		// already down, and so away from the catch.)
		if (pre > 0 && todo.includes(0)) {
			todo.splice(todo.indexOf(0), 1);
			todo.unshift(0);
		}
		const [, ny, gw] = cfg.formGrid;
		const fctx = ratedCtx(ctx, holder);
		const fper = ratedPer(per, mates);
		// (A post-up - postUp.ts: how far across the floor the man is.)
		const posted = postAcross(rel - rem, p && rel - rem + p.dtf, p);
		for (const q of todo) {
			const lg = formLogits(
				N,
				fctx,
				fper,
				pos0,
				vel0,
				dt,
				endk,
				placed,
				q,
				pre,
				st.sys?.f,
			);
			const { x: CX, y: CY } = cellMiddles(lg.length, ny, gw);
			// (Off the man it is for, the man throwing it, the shooter, by where
			// he has it: FORM_ROOM, mateRoom.ts.)
			const FR = cfg.formRoom ?? FORM_ROOM;
			// (The man throwing it, by how long a pass that makes it, how far out he
			// throws it from and how far off that is: throwFrom.ts.)
			// (Into the post from no nearer than NBA ones were: postUp.ts.)
			if (q === 0 && pre > 0 && p) {
				const into =
					posted !== undefined &&
					p.j === shooter &&
					rem - p.dtf <= lastTo + OWN_SLACK;
				const toShoot = p.j === shooter && jumper && rem - p.dtf <= 10;
				const long = passLenRow(dt, toShoot);
				const from = throwFromRow(dt, toShoot);
				const gone = throwGoneRow(dt, toShoot);
				const from0 = Math.max(gotAt, t0);
				const had = throwHadRow(
					rimFrom(from0, holder),
					(rel - rem - from0) / 10 + dt,
					THROW_HAD[
						toShoot ? 2 : screened !== undefined || hadScreen() ? 1 : 0
					]!,
				);
				// (Brought up, how far in he throws it is right as laid, and how far
				// across is ACROSS's below.)
				const out = broughtUp() ? undefined : throwOutRow(pos0[0]!);
				for (let cell = 0; cell < lg.length; cell++) {
					const cx = CX[cell]!;
					const cy = CY[cell]!;
					const len = Math.hypot(cx - endk[2 * pre]!, cy - endk[2 * pre + 1]!);
					lg[cell] =
						lg[cell]! +
						passLenOf(long, len) * (screened === undefined ? 1 : LONG_OFF) +
						(into ? postFeed(len) : 0) +
						throwFromOf(from, Math.hypot(cx - RIM_X, cy - RIM_Y)) +
						throwGoneOf(gone, Math.hypot(cx - pos0[0]!, cy - pos0[1]!)) +
						throwHadOf(had, Math.hypot(cx - RIM_X, cy - RIM_Y)) +
						(out ? throwOutOf(out, cx - pos0[0]!) : 0);
				}
			}
			// (And how far across, by where he is and how he is going: ACROSS.)
			if (q === 0 && pre > 0 && broughtUp() && (cfg.throwAcross ?? 1) !== 0) {
				const across = throwAcross(dt, pos0[1]! - RIM_Y, vel0[1]!);
				for (let cell = 0; cell < lg.length; cell++) {
					lg[cell] = lg[cell]! + across(CY[cell]! - RIM_Y);
				}
			}
			// (Off an offensive board, out from the rim: throwFrom.ts BOARD_OUT.)
			if (
				q === 0 &&
				pre > 0 &&
				boardRim >= 0 &&
				npass === 0 &&
				holder === st.holder
			) {
				const row = boardOutRow(dt);
				const r0 = Math.hypot(pos0[0]! - RIM_X, pos0[1]! - RIM_Y);
				for (let cell = 0; cell < lg.length; cell++) {
					lg[cell] =
						lg[cell]! +
						boardOutOf(
							row,
							Math.hypot(CX[cell]! - RIM_X, CY[cell]! - RIM_Y) - r0,
						);
				}
			}
			if (q === 0 && pre > 0 && screened !== undefined) {
				const row = screenGoneRow(screened);
				for (let cell = 0; cell < lg.length; cell++) {
					lg[cell] =
						lg[cell]! +
						screenGoneOf(
							row,
							Math.hypot(CX[cell]! - pos0[0]!, CY[cell]! - pos0[1]!),
						);
				}
			}
			for (let o = 0; o < 5; o++) {
				if (!placed[o] || (q === 0 && o === pre)) {
					continue;
				}
				const kind =
					o === pre ? (pre === 0 ? 2 : 0) : q === 0 || o === 0 ? 1 : -1;
				if (kind < 0) {
					continue;
				}
				const [rx, ry] =
					kind === 1
						? [pos0[0]!, pos0[1]!]
						: [endk[2 * pre]!, endk[2 * pre + 1]!];
				// (Round a man posting up as round one thrown it down there, not
				// one at the rim: postUp.ts.)
				const row =
					pre === 0 &&
					kind === 2 &&
					(posting(rel - rem) || (postL <= 0 && posted !== undefined))
						? FR[0]![1]!
						: FR[kind]![formClass(Math.hypot(rx - RIM_X, ry - RIM_Y))]!;
				const ox = endk[2 * o]!;
				const oy = endk[2 * o + 1]!;
				for (let cell = 0; cell < lg.length; cell++) {
					const cx = CX[cell]!;
					const cy = CY[cell]!;
					lg[cell] = lg[cell]! + formRoom(row, Math.hypot(cx - ox, cy - oy));
				}
			}
			// (For a shot, once one of them is laid in by the rim the rest stay out of
			// there: SECOND_IN, mateRoom.ts.)
			if (pre === 0 && holder === shooter && posted === undefined) {
				let by = Infinity;
				for (let o = 1; o < 5; o++) {
					if (placed[o]) {
						by = Math.min(
							by,
							Math.hypot(endk[2 * o]! - RIM_X, endk[2 * o + 1]! - RIM_Y),
						);
					}
				}
				const much = inByRim(by) * SECOND_IN;
				for (let cell = 0; much !== 0 && cell < lg.length; cell++) {
					lg[cell] =
						lg[cell]! +
						much * inByRim(Math.hypot(CX[cell]! - RIM_X, CY[cell]! - RIM_Y));
				}
			}
			// (The man who comes down with the miss, in by the rim as often as NBA
			// ones who did: ownBoard.ts.)
			const before = rem / 10 - dt;
			if (slots[q] === r.board && q !== pre && before < OWN_FROM) {
				const row = ownBoardRow(before);
				const much = cfg.ownBoard ?? 1;
				for (let cell = 0; much !== 0 && cell < lg.length; cell++) {
					lg[cell] =
						lg[cell]! +
						much *
							ownBoardOf(row, Math.hypot(CX[cell]! - RIM_X, CY[cell]! - RIM_Y));
				}
			}
			// (On a post-up, by where that is to the man it is thrown to, or who
			// has it, there: his side of the floor his. Not the man throwing it.)
			if (
				posted !== undefined &&
				!(q === 0 && pre > 0) &&
				slots[q] !== shooter
			) {
				const tab = (cfg.postFloor ?? POST_FLOOR)[pre > 0 ? 0 : 1]!;
				for (let cell = 0; cell < lg.length; cell++) {
					lg[cell] =
						lg[cell]! +
						postFloor(
							tab,
							CX[cell]! - RIM_X,
							(CY[cell]! - RIM_Y) * (posted >= RIM_Y ? 1 : -1),
						);
				}
			}
			// (Out at the arc, not laid on top of a mate who will be off the
			// ball then too.)
			const FO = cfg.formOut ?? FORM_OUT;
			if (FO.oo.length > 1) {
				const top = FO.oo.length - 1;
				for (let o = 0; o < 5; o++) {
					if (!placed[o] || o === pre) {
						continue;
					}
					const ox = endk[2 * o]!;
					const oy = endk[2 * o + 1]!;
					const ro = Math.hypot(ox - RIM_X, oy - RIM_Y);
					for (let cell = 0; cell < lg.length; cell++) {
						const cx = CX[cell]!;
						const cy = CY[cell]!;
						const e = Math.hypot(cx - ox, cy - oy);
						if (
							e < FO.max &&
							Math.max(ro, Math.hypot(cx - RIM_X, cy - RIM_Y)) >= FO.rout
						) {
							const u = Math.min(top - 1e-6, e / FO.step);
							const b = Math.floor(u);
							lg[cell] =
								lg[cell]! + FO.oo[b]! + (FO.oo[b + 1]! - FO.oo[b]!) * (u - b);
						}
					}
				}
			}
			// (On from the way he is going: FORM_WAY, oneWay.ts.)
			const pace = Math.hypot(vel0[2 * q]!, vel0[2 * q + 1]!);
			if (oneWay && keyW > 0 && q > 0 && q !== pre && pace >= RUN_FROM) {
				const ux = vel0[2 * q]! / pace;
				const uy = vel0[2 * q + 1]! / pace;
				const at = pos0[2 * q]! * ux + pos0[2 * q + 1]! * uy;
				const row = formWay(cfg.formWay ?? FORM_WAY, dt, pace);
				// (The man who gave it up, further on: gaveIt.ts.)
				const on =
					npass > 0 && slots[q] === lastPasser
						? formWay(GAVE_ON, dt, 0)
						: undefined;
				for (let cell = 0; cell < lg.length; cell++) {
					const cx = CX[cell]!;
					const cy = CY[cell]!;
					const ahead = cx * ux + cy * uy - at;
					lg[cell] = lg[cell]! + row(ahead) + (on ? on(ahead) : 0);
				}
			}
			// (And as far from where he is going now as NBA men: FORM_MISS.)
			const miss =
				oneWay && keyW > 0 && q > 0 && q !== pre
					? formMiss(
							cfg.formMiss ?? FORM_MISS,
							dt,
							pos0[2 * q]!,
							pos0[2 * q + 1]!,
							vel0[2 * q]!,
							vel0[2 * q + 1]!,
						)
					: undefined;
			for (let cell = 0; miss && cell < lg.length; cell++) {
				lg[cell] = lg[cell]! + miss(CX[cell]!, CY[cell]!);
			}
			// (The man who is to shoot, as near where he does as NBA men were that long
			// before: shotKey.ts.)
			if (slots[q] === shooter && pre > 0 && q !== pre) {
				const near = shotKey(
					cfg.shotKey ?? SHOT_KEY,
					rSpot > SHOT_KEY_THREE,
					rem / 10 - dt,
				);
				for (let cell = 0; cell < lg.length; cell++) {
					lg[cell] =
						lg[cell]! +
						near(Math.hypot(CX[cell]! - spot[0], CY[cell]! - spot[1]));
				}
			}
			// (Each place on the floor as often as NBA men are in it by then:
			// FORM_PLACE, spacing.ts.)
			// (And today's men, who shoot more threes, out at the arc more.)
			if (q > 0) {
				const FP = (cfg.formPlace ?? FORM_PLACE)[pre === 0 ? 1 : 0]!;
				const more = st.out ? outPull(st.out[slots[q]!]!) : 0;
				const at = cellPlaces(lg.length, ny, gw);
				for (let cell = 0; cell < lg.length; cell++) {
					const p = at[cell]!;
					lg[cell] = lg[cell]! + FP[p]! + (PLACE_OUT[p] ? more : 0);
				}
				// (And the side of the floor the ball is not on: FORM_SIDE.)
				const by = endk[2 * pre + 1]! - RIM_Y;
				const side = cfg.formSide ?? FORM_SIDE;
				if (placed[pre] && Math.abs(by) >= SIDE_OFF) {
					for (let cell = 0; cell < lg.length; cell++) {
						lg[cell] =
							lg[cell]! + ((CY[cell]! - RIM_Y) * by > 0 ? -side : side);
					}
				}
				// (And each side by how many of the rest will be there: those laid
				// already, the others where they are headed - balance.ts. Not with a
				// man to post up: his side is cleared for him.)
				const on: [number, number, number] = [0, 0, 0];
				for (let o = 0; o < 5; o++) {
					if (o !== q) {
						on[
							sideOf(
								placed[o] ? endk[2 * o + 1]! : headed(rel - rem, slots[o]!),
							)
						] += 1;
					}
				}
				if (posted === undefined) {
					const worth = sidesWorth(on, cfg.balance);
					for (let cell = 0; cell < lg.length; cell++) {
						lg[cell] = lg[cell]! + worth[sideOf(CY[cell]!)];
					}
				}
			}
			const cell = pickFrom(lg, rng);
			const col = Math.floor(cell / ny);
			const line = cell % ny;
			const [ax, ay] = miss
				? pickIn((u, w) => miss((col + u) * gw, (line + w) * gw), rng)
				: [rng.next(), rng.next()];
			const [kx, ky] = stepBack(
				(col + ax) * gw,
				(line + ay) * gw,
				st.back ?? 0,
			);
			endk[2 * q] = Math.min(46.5, inLine(kx));
			endk[2 * q + 1] = 50 - inLine(50 - inLine(ky));
			placed[q] = 1;
		}
		return { slots, endk };
	};

	// (The frame the five's keys are laid for: the next catch, or the shot.)
	let keysAt = 0;
	// ONE WAY AT A TIME (oneWay.ts): each man with a place to be in an action,
	// his key laid from there - once for each place he is given.
	const laid: (readonly number[] | undefined)[] = Array.from({ length: 10 });
	const keysFrom = (t: number) => {
		if (!oneWay || keysAt <= t) {
			return;
		}
		const kt = keysAt;
		for (let i = 0; i < 10; i++) {
			const by = WPD[i]!;
			if (
				!off[i] ||
				WPA[i]! < 0 ||
				by <= t ||
				// (Where he throws it from, or shoots it, is his for as long as he
				// has it. Laid again after each screen, on another part of the
				// floor each time, ours set off three ways in one hold.)
				i === holder
			) {
				continue;
			}
			// (A screener goes there from where he sets it, once off it.)
			const sc = offOf.find(
				(run) => run && run.sc.s === i && run.sc.spot && run.sc.end > t,
			)?.sc;
			const now = [WPX[i]!, WPY[i]!, kt, touchAt, sc ? sc.end : 0];
			if (laid[i]?.every((v, k) => v === now[k])) {
				continue;
			}
			laid[i] = now;
			const from = Math.max(t, WPA[i]!, sc ? Math.min(sc.end, by) : 0);
			// (Till it starts he is on his way to where he was laid. Taken as stood
			// where he is now till then, a man to set a screen 3 s on was told to
			// stay out by half court for it.)
			const on = Math.min(1, (from - t) / (kt - t));
			const now0 = gen[(t * 10 + i) * 2]!;
			const now1 = gen[(t * 10 + i) * 2 + 1]!;
			const x = sc
				? sc.spot![0]
				: now0 + (S.KXY[(kt * 10 + i) * 2]! - now0) * on;
			const y = sc
				? sc.spot![1]
				: now1 + (S.KXY[(kt * 10 + i) * 2 + 1]! - now1) * on;
			// (Where he is by the catch, on his way to his place.)
			const a = Math.min(1, Math.max(0, (kt - from) / Math.max(1, by - from)));
			const ax = x + (WPX[i]! - x) * a;
			const ay = y + (WPY[i]! - y) * a;
			if (plan && i === plan.j) {
				// (His catch is the ball plan's: his place goes with it.)
				if (
					Math.hypot(ax - plan.lx, ay - plan.ly) >
					CATCH_MISS + (CATCH_PACE * Math.max(0, kt - by)) / 10
				) {
					placeAt(i, plan.lx, plan.ly, t);
				}
				continue;
			}
			const [kx, ky] =
				kt - by < KEY_AFTER ? [ax, ay] : keyAfter(t, i, x, y, from);
			S.KXY[(kt * 10 + i) * 2] = kx;
			S.KXY[(kt * 10 + i) * 2 + 1] = ky;
		}
	};
	// (And a mate who sets off in behind the help - behindHelp.ts - his laid
	// again from there, once a touch: it was laid before anyone knew he would,
	// most often back where he came from. When that touch began, by man.)
	const inLaid: number[] = Array.from({ length: 10 }, () => -Infinity);
	const keyIn = (t: number, i: number): void => {
		if (
			!oneWay ||
			keyW <= 0 ||
			keysAt - t < KEY_AFTER ||
			inLaid[i] === touchAt ||
			(plan && i === plan.j) ||
			(WPA[i]! >= 0 && t < WPD[i]!)
		) {
			return;
		}
		// (How fast he is going in at the spot beside the rim, ft/s.)
		const py = inSideOf(t, gen[(t * 10 + i) * 2 + 1]!);
		const from = (f: number): number =>
			Math.hypot(
				gen[(f * 10 + i) * 2]! - RIM_X - IN_X,
				gen[(f * 10 + i) * 2 + 1]! - py,
			);
		if ((from(Math.max(0, t - 2)) - from(t)) / 0.2 < RUN_FROM) {
			return;
		}
		inLaid[i] = touchAt;
		const [kx, ky] = keyLaid(i, t, gen.subarray(t * 20, t * 20 + 20), velAt(t));
		S.KXY[(keysAt * 10 + i) * 2] = kx;
		S.KXY[(keysAt * 10 + i) * 2 + 1] = ky;
	};
	// (Man i's key laid for him alone from when he is at his place, going there
	// from x, y at `from`: the ten as they would be by then, each mate on his
	// way to his own key, each defender with the man nearest him now.)
	const keyAfter = (
		t: number,
		i: number,
		x: number,
		y: number,
		from: number,
	): [number, number] => {
		const kt = keysAt;
		const by = WPD[i]!;
		const xy = gen.slice(t * 20, t * 20 + 20);
		const v = new Float32Array(20);
		// (His pace: over 0.8 s at least, held on his screen till just before.)
		const go = (m: number, dx: number, dy: number) => {
			const s = Math.max(m === i ? 8 : 1, by - (m === i ? from : t)) / 10;
			xy[2 * m] = xy[2 * m]! + dx;
			xy[2 * m + 1] = xy[2 * m + 1]! + dy;
			v[2 * m] = dx / s;
			v[2 * m + 1] = dy / s;
		};
		const f = (by - t) / (kt - t);
		const way = (m: number): [number, number] =>
			m === i
				? [WPX[i]! - x, WPY[i]! - y]
				: [
						(S.KXY[(kt * 10 + m) * 2]! - gen[(t * 10 + m) * 2]!) * f,
						(S.KXY[(kt * 10 + m) * 2 + 1]! - gen[(t * 10 + m) * 2 + 1]!) * f,
					];
		for (let m = 0; m < 10; m++) {
			let who = m;
			if (!off[m]) {
				let near = Infinity;
				for (let j = 0; j < 10; j++) {
					const d = Math.hypot(
						gen[(t * 10 + j) * 2]! - gen[(t * 10 + m) * 2]!,
						gen[(t * 10 + j) * 2 + 1]! - gen[(t * 10 + m) * 2 + 1]!,
					);
					if (off[j] && d < near) {
						near = d;
						who = j;
					}
				}
			}
			if (m === i) {
				xy[2 * m] = x;
				xy[2 * m + 1] = y;
			}
			go(m, ...way(who));
		}
		return keyLaid(i, by, xy, v);
	};
	// (Man i's key for him alone from tenth `by`, the ten then at xy going v.)
	const keyLaid = (
		i: number,
		by: number,
		xy: Float32Array,
		v: Float32Array,
	): [number, number] => {
		const kt = keysAt;
		const pf = planFeats(
			xy,
			v,
			off,
			posc,
			holder,
			shooter,
			ast,
			spot,
			kind,
			(rel - by) / 10,
			S.SC[Math.min(by, n - 1)]!,
			npass,
			(by - t0) / 10,
		);
		const slots = [holder, ...pf.mates];
		const kept = new Float32Array(10);
		for (const [q, m] of slots.entries()) {
			kept[2 * q] = S.KXY[(kt * 10 + m) * 2]!;
			kept[2 * q + 1] = S.KXY[(kt * 10 + m) * 2 + 1]!;
		}
		const only = slots.indexOf(i);
		const { endk } = lay(
			pf.ctx,
			pf.per,
			pf.mates,
			xy,
			v,
			plan ? { j: plan.j, dtf: kt - by, lx: plan.lx, ly: plan.ly } : undefined,
			rel - by,
			kept,
			only,
		);
		return [endk[2 * only]!, endk[2 * only + 1]!];
	};
	// (An action as it starts: where each man in it is 1.5 s on, drawn from
	// where they all are now; a screener off the ball stays on it as long as
	// goes with that.)
	const placesNow = (
		t: number,
		{ y: opt, cov, men, until, holder: h }: NonNullable<typeof actNow>,
	) => {
		if (holder !== h || flight) {
			return;
		}
		const pf = planFeats(
			gen.subarray(t * 20, t * 20 + 20),
			velAt(t),
			off,
			posc,
			holder,
			shooter,
			ast,
			spot,
			kind,
			(rel - t) / 10,
			S.SC[t]!,
			npass,
			(t - goT) / 10,
		);
		const { xy, E } = askActions(t, pf.ctx, pf.per, pf.mates, until);
		for (const [r, i] of men.entries()) {
			// (Not one in the play of a screen set already.)
			if (
				i < 0 ||
				inScreen(i, t) ||
				(i === holder &&
					(WPA[i] !== t || setFor.some((u, k) => u === i && setFrom[k] === t)))
			) {
				continue;
			}
			const [x, y] = placeOf(E[opt - 1]!, 0, r, cov, i, xy, t, opt >= 16);
			if (r === 1 && opt >= 16 && scrOff?.holdU !== undefined) {
				const far = Math.hypot(x - xy[2 * i]!, y - xy[2 * i + 1]!);
				scrOff.end = t + holdFor(far, scrOff.holdU);
				WPA[i] = Math.min(scrOff.end, t + ACT_AFTER - 1);
			}
			placeAt(i, x, y, t);
		}
		keysFrom(t);
	};
	// (Man i's place in the action he is in moved, as he is told it.)
	const placeAt = (i: number, x: number, y: number, t: number) => {
		WPX[i] = x;
		WPY[i] = y;
		WPP[i] = Math.min(
			cfg.vmax,
			Math.hypot(x - gen[(t * 10 + i) * 2]!, y - gen[(t * 10 + i) * 2 + 1]!) /
				(Math.max(1, WPD[i]! - Math.max(t, WPA[i]!)) / 10),
		);
		for (const p of plansA) {
			const r = p.at >= 0 && t < p.at + ACT_AFTER ? p.men.indexOf(i) : -1;
			if (r >= 0) {
				p.wx[r] = x;
				p.wy[r] = y;
			}
		}
		actFill(t);
	};
	const newPlan = (t: number) => {
		const xy = gen.subarray(t * 20, t * 20 + 20);
		const v = velAt(t);
		clockAt = t;
		const got = samplePlan(t, xy, v);
		const { slots, endk } = lay(
			got.ctx,
			got.per,
			got.mates,
			xy,
			v,
			got.plan,
			rel - t,
		);
		const tef = got.plan ? Math.min(t + got.plan.dtf, n - 1) : rel;
		keysAt = tef;
		for (const [s, m] of slots.entries()) {
			S.KXY[(tef * 10 + m) * 2] = endk[2 * s]!;
			S.KXY[(tef * 10 + m) * 2 + 1] = endk[2 * s + 1]!;
		}
		for (let f = t; f <= tef; f++) {
			S.TE[f] = tef - f;
		}
		plan = got.plan
			? {
					j: got.plan.j,
					c: t + got.plan.dtf,
					lx: got.plan.lx,
					ly: got.plan.ly,
					by: got.plan.by,
					early: got.plan.early,
					held: 0,
					odds: got.plan.odds,
					again: got.plan.again,
				}
			: undefined;
		nScrT = 0;
		touchAt = t;
		carryOn(t);
		planNext(t, got.ctx, got.per, got.mates, tef);
		keysFrom(t);
	};

	// (Due to throw: whether he holds it a tenth more for the way to open.)
	// (How many times he has looked elsewhere since he caught it.)
	let replans = 0;
	// (How near the ball's way, thrown at tenth t and caught at tenth c,
	// comes to a defender as each is going - a tenth at a time, the ball
	// from his hands to where the man it is for is to catch it; not where it
	// is still in either man's reach - ft. Thrown later than now, from where
	// he is going.)
	const flightNear = (t: number, c: number): number => {
		const bx = plan!.lx;
		const by = plan!.ly;
		const go = Math.max(
			t,
			c -
				airReal(Math.hypot(bx - wayAt(holder, t, 0), by - wayAt(holder, t, 1))),
		);
		const ax = wayBetween(holder, go, 0);
		const ay = wayBetween(holder, go, 1);
		const ends = LW0.flightEnds;
		// (Where man m is going, between tenths.)
		const wayIn = (m: number, f: number, w: number, k: 0 | 1) =>
			wayAt(m, f, k) + (wayAt(m, f + 1, k) - wayAt(m, f, k)) * w;
		let near = Infinity;
		for (let f = Math.floor(go); f < c; f++) {
			for (let q = 0; q < FLIGHT_SUB; q++) {
				const w = q / FLIGHT_SUB;
				const u = (f + w - go) / (c - go);
				if (u <= 0) {
					continue;
				}
				const px = ax + (bx - ax) * u;
				const py = ay + (by - ay) * u;
				if (
					Math.hypot(px - wayIn(holder, f, w, 0), py - wayIn(holder, f, w, 1)) <
						ends ||
					Math.hypot(
						px - wayIn(plan!.j, f, w, 0),
						py - wayIn(plan!.j, f, w, 1),
					) < ends
				) {
					continue;
				}
				for (let m = 0; m < 10; m++) {
					if (!off[m]) {
						near = Math.min(
							near,
							Math.hypot(px - wayIn(m, f, w, 0), py - wayIn(m, f, w, 1)),
						);
					}
				}
			}
		}
		return near;
	};
	// (Looking elsewhere: the planner's who and where again from here, now -
	// the rest of the five keep the spots they were laid, to be there at
	// this catch instead. Not the whole formation laid again mid-hold: it
	// was fitted at catches, and laid from here bunched them - only the man
	// with it, see below.)
	const rePick = (
		t: number,
		waited: number,
		now: number,
		only = -1,
		look?: Look,
	): boolean => {
		const got = samplePlan(
			t,
			gen.subarray(t * 20, t * 20 + 20),
			velAt(t),
			waited,
			now,
			only,
			look,
		);
		if (!got.plan) {
			return false;
		}
		const p = got.plan;
		const kt = Math.min(t + p.dtf, n - 1);
		if (kt !== keysAt) {
			S.KXY.copyWithin(kt * 20, keysAt * 20, keysAt * 20 + 20);
		}
		S.KXY[(kt * 10 + p.j) * 2] = p.lx;
		S.KXY[(kt * 10 + p.j) * 2 + 1] = p.ly;
		// (And his own place at it laid again, the rest kept - he goes on
		// to where an NBA man with it goes in that long, not stood where
		// he was to have thrown it.)
		if ((cfg.lookLay ?? 1) !== 0) {
			const sl = [holder, ...got.mates];
			const kept = new Float32Array(10);
			for (const [q, m] of sl.entries()) {
				kept[2 * q] = S.KXY[(kt * 10 + m) * 2]!;
				kept[2 * q + 1] = S.KXY[(kt * 10 + m) * 2 + 1]!;
			}
			const { endk } = lay(
				got.ctx,
				got.per,
				got.mates,
				gen.subarray(t * 20, t * 20 + 20),
				velAt(t),
				p,
				rel - t,
				kept,
				0,
			);
			S.KXY[(kt * 10 + holder) * 2] = endk[0]!;
			S.KXY[(kt * 10 + holder) * 2 + 1] = endk[1]!;
		}
		for (let f = t; f <= kt; f++) {
			S.TE[f] = kt - f;
		}
		keysAt = kt;
		plan = {
			j: p.j,
			c: t + p.dtf,
			lx: p.lx,
			ly: p.ly,
			by: p.by,
			held: 0,
			early: p.early,
			odds: p.odds,
			look: look !== undefined,
		};
		keysFrom(t);
		return true;
	};
	// (What the offense runs next, from tenth t, till the ball moves on.)
	const runNext = (t: number) => {
		const pf = planFeats(
			gen.subarray(t * 20, t * 20 + 20),
			velAt(t),
			off,
			posc,
			holder,
			shooter,
			ast,
			spot,
			kind,
			(rel - t) / 10,
			S.SC[t]!,
			npass,
			(t - goT) / 10,
		);
		planNext(t, pf.ctx, pf.per, pf.mates, scrUntil);
		keysFrom(t);
	};
	// (The ball to go to another man, or at another time, than what the
	// offense was to run was planned round: he is off the screen he is setting
	// in time for it, and what was still to start with him in it, or not till
	// it is thrown, is planned again round this.)
	const ballMoved = (t: number) => {
		scrUntil = Math.min(plan!.c, n - 1);
		if (!dropOn) {
			return;
		}
		const j = plan!.j;
		const thrown = t + throwTo(j, t);
		if (scrHeld?.s === j) {
			scrHeld.end = Math.min(scrHeld.end, Math.max(t + 1, thrown - SCR_ON.run));
		}
		// (A screen off the ball for the very man it goes to, set by then, is what
		// frees him for it.)
		if (
			scrOff &&
			scrOff.at > t &&
			(scrOff.s === j || (scrOff.u === j && scrOff.at >= thrown))
		) {
			dropOff(t);
		} else if (scrOff?.s === j) {
			scrOff.end = Math.min(scrOff.end, Math.max(t + 1, thrown - SCR_ON.run));
		}
		if (actAt > t && (actAt >= thrown || ranMen!.indexOf(j) >= 0)) {
			if (N.actions && t < scrUntil - 5) {
				runNext(t);
			} else {
				dropNext(t);
				planNone(t);
				keysFrom(t);
			}
		}
	};
	// (A mate coming off a screen, seen by the man with it: offLook.ts. How
	// long each pair has been in one, by the man coming off it and the one
	// setting it; once a touch for each man.)
	const lookOn = (cfg.offLook ?? 1) !== 0;
	const lookRng = rngOf((seed ^ 0x1f83d9ab) >>> 0);
	const lookRun = new Int8Array(100);
	const looked = new Uint8Array(10);
	let lookBy = -1;
	// (Tenth t: whether man u is just now seen to come off one.)
	const comesOff = (t: number, u: number): boolean => {
		const at = t * 20;
		const ux = gen[at + 2 * u]!;
		const uy = gen[at + 2 * u + 1]!;
		let g = -1;
		let gd = LOOK_BY;
		for (let d = 0; d < 10; d++) {
			if (!off[d]) {
				const e = Math.hypot(gen[at + 2 * d]! - ux, gen[at + 2 * d + 1]! - uy);
				if (e < gd) {
					gd = e;
					g = d;
				}
			}
		}
		const near = g >= 0 && Math.hypot(ux - RIM_X, uy - RIM_Y) < LOOK_IN;
		let on = false;
		for (let s = 0; s < 10; s++) {
			if (!off[s] || s === u) {
				continue;
			}
			const sx = gen[at + 2 * s]!;
			const sy = gen[at + 2 * s + 1]!;
			const set =
				near &&
				s !== holder &&
				Math.hypot(gen[at + 2 * g]! - sx, gen[at + 2 * g + 1]! - sy) <
					LOOK_ON &&
				Math.hypot(ux - sx, uy - sy) < LOOK_BY;
			const k = u * 10 + s;
			lookRun[k] = set ? Math.min(LOOK_FOR, lookRun[k]! + 1) : 0;
			on ||= lookRun[k] === LOOK_FOR;
		}
		return (
			on &&
			looked[u] === 0 &&
			Math.hypot(back(gen, 20, t, 2 * u), back(gen, 20, t, 2 * u + 1)) >=
				LOOK_RUN
		);
	};
	const lookAt = (t: number, u: number): Look => {
		const at = t * 20;
		const ux = gen[at + 2 * u]!;
		const uy = gen[at + 2 * u + 1]!;
		const hx = gen[at + 2 * holder]!;
		const hy = gen[at + 2 * holder + 1]!;
		const vx = back(gen, 20, t, 2 * u);
		const vy = back(gen, 20, t, 2 * u + 1);
		const apart = Math.max(1, Math.hypot(hx - ux, hy - uy));
		const rim = Math.max(1, Math.hypot(RIM_X - ux, RIM_Y - uy));
		const px = ux + vx * LOOK_AHEAD;
		const py = uy + vy * LOOK_AHEAD;
		const qx = hx + back(gen, 20, t, 2 * holder) * LOOK_AHEAD;
		const qy = hy + back(gen, 20, t, 2 * holder + 1) * LOOK_AHEAD;
		const L = Math.hypot(px - qx, py - qy);
		let open = Infinity;
		let lane = Infinity;
		for (let d = 0; d < 10; d++) {
			if (off[d]) {
				continue;
			}
			const dx = gen[at + 2 * d]! + back(gen, 20, t, 2 * d) * LOOK_AHEAD;
			const dy =
				gen[at + 2 * d + 1]! + back(gen, 20, t, 2 * d + 1) * LOOK_AHEAD;
			open = Math.min(open, Math.hypot(dx - px, dy - py));
			if (L > 2 * LOOK_ENDS) {
				const w = ((dx - qx) * (px - qx) + (dy - qy) * (py - qy)) / L;
				if (w > LOOK_ENDS && w < L - LOOK_ENDS) {
					lane = Math.min(
						lane,
						Math.abs((dx - qx) * (py - qy) - (dy - qy) * (px - qx)) / L,
					);
				}
			}
		}
		return {
			toBall: (vx * (hx - ux) + vy * (hy - uy)) / apart,
			toRim: (vx * (RIM_X - ux) + vy * (RIM_Y - uy)) / rim,
			pace: Math.hypot(vx, vy),
			open,
			lane,
			rim: Math.hypot(px - RIM_X, py - RIM_Y),
			ballRim: Math.hypot(hx - RIM_X, hy - RIM_Y),
			apart,
			shooter: u === shooter,
			other: holder !== shooter && u !== shooter,
			assist: u === ast,
			left: (rel - t) / 10,
		};
	};
	const lookOff = (t: number) => {
		if (holder !== lookBy) {
			lookBy = holder;
			lookRun.fill(0);
			looked.fill(0);
		}
		for (let u = 0; u < 10; u++) {
			if (!off[u] || u === holder || !comesOff(t, u)) {
				continue;
			}
			looked[u] = 1;
			if (!plan) {
				continue;
			}
			// (As often as NBA men looked to him: his already, or for what
			// the plan gave him less than that.)
			const l = lookAt(t, u);
			const had = plan.odds[u]!;
			if (
				(plan.j === u || lookRng.next() * (1 - had) < lookOdds(l) - had) &&
				rePick(t, 0, 0, u, l)
			) {
				ballMoved(t);
				return;
			}
		}
	};
	// (The next catch put back to tenth c, the five's keys with it.)
	const keysBack = (t: number, c: number) => {
		const kt = Math.min(c, n - 1);
		if (kt > keysAt) {
			S.KXY.copyWithin(kt * 20, keysAt * 20, keysAt * 20 + 20);
			for (let f = t; f <= kt; f++) {
				S.TE[f] = kt - f;
			}
			keysAt = kt;
		}
	};
	const laneWait = (t: number, d: number): boolean => {
		if (!plan || LW0.ok.length < 2) {
			return false;
		}
		// (The man down with a board, his first pass: its NBA timing is
		// when NBA rebounders' were caught, their waits for the way in it -
		// not held a tenth more for it on top of that. See boardHold.ts.)
		if (boardRim >= 0 && npass === 0 && holder === st.holder) {
			return false;
		}
		// (The man it is for, to post up, not down there yet: thrown him once
		// he is, while there is time for him to work.)
		const cP = Math.max(plan.c, t + airLeast(d)) + 1;
		if (
			postNext() &&
			rel - cP >= POST_WORKS &&
			Math.hypot(
				plan.lx - gen[(t * 10 + shooter) * 2]!,
				plan.ly - gen[(t * 10 + shooter) * 2 + 1]!,
			) >
				POST_THERE + (POST_WALKS * (cP - t)) / 10
		) {
			keysBack(t, cP);
			return true;
		}
		// (The pass for his shot can't go elsewhere; one to play on can.)
		const shot = plan.j === shooter && !plan.early;
		if (plan.held >= (shot || plan.look ? LW0.mostShooter : LW0.most)) {
			if (replans < LW0.again && !shot && rePick(t, plan.held, LW0.look)) {
				replans++;
				if (dropOn) {
					ballMoved(t);
				}
				return true;
			}
			return false;
		}
		const c = Math.max(plan.c, t + airLeast(d)) + 1;
		if (c > plan.by) {
			return false;
		}
		// (Nor so far off where he is easing on to yet: leadHim.ts.)
		if (cfg.lead !== 0 && !shot && plan.held < LEAD_WAIT && leads(t)) {
			const { d: o, far } = leadOff(t, c - 1);
			if (o > far) {
				plan.held++;
				keysBack(t, c);
				return true;
			}
		}
		const top = LW0.ok.length - 1;
		const e = Math.min(
			top - 1e-6,
			LW0.flight ? flightNear(t, c - 1) : laneNear(t, plan.j, LW0.ends, 0),
		);
		// (Still on his way to where he throws it from: throwFrom.ts.)
		const near = nearEnough(
			d -
				Math.hypot(
					plan.lx - S.KXY[(keysAt * 10 + holder) * 2]!,
					plan.ly - S.KXY[(keysAt * 10 + holder) * 2 + 1]!,
				),
		);
		const ok = wayOk(t, e, Math.hypot(plan.lx - RIM_X, plan.ly - RIM_Y)) * near;
		if (ok >= 1 || rng.next() < ok) {
			return false;
		}
		// (The pass to the shooter: only while waiting opens it.)
		if (shot && near >= 1 && LW0.flight) {
			const L = Math.min(LW0.opening, plan.by - c);
			if (L < 1 || Math.min(top - 1e-6, flightNear(t + L, c - 1 + L)) <= e) {
				return false;
			}
		}
		// (The man it is for is not told it is a tenth later each tenth -
		// always about to come, he stood waiting and the others came in on
		// him: off-ball mates within 6 ft 2 s, learned plays, 6.1 -> 9.0 a
		// set ten minutes, NBA 7.3. He keeps on as he was going; the five's
		// keys go back with the catch, not run out of time.)
		plan.held++;
		keysBack(t, c);
		return true;
	};

	// HOLDING IT (holds.ts): till the play begins the man with it goes to his
	// place out top and keeps it there, his mates to theirs, nothing run.
	const holdTill = (t: number) => {
		const { men, five } = hold!;
		// (There first, and then stood there.)
		const to = goT - t < 2 * HOLD_SET ? goT : t + HOLD_SET;
		keysAt = to;
		for (const [k, m] of men.entries()) {
			const [x, y] = k === 0 ? stepAbout(five[0]!, holdRng) : five[k]!;
			S.KXY[(to * 10 + m) * 2] = x;
			S.KXY[(to * 10 + m) * 2 + 1] = y;
			if (k === 0) {
				const way = Math.hypot(
					x - gen[(t * 10 + m) * 2]!,
					y - gen[(t * 10 + m) * 2 + 1]!,
				);
				WPX[m] = x;
				WPY[m] = y;
				WPA[m] = t;
				WPD[m] = Math.min(to, t + Math.ceil((10 * way) / HOLD_PACE));
				WPP[m] = Math.min(cfg.vmax, way / Math.max(0.1, (WPD[m]! - t) / 10));
			}
		}
		for (let f = t; f <= to; f++) {
			S.TE[f] = to - f;
		}
		touchAt = t;
	};
	if (goT > t0) {
		holdTill(t0);
	} else {
		screenComingUp(t0);
		newPlan(t0);
	}
	const lags = cfg.lags;
	// The last frame each man's way is decided to.
	const upto = new Int32Array(10).fill(t0);
	// (HE GOES ON WITH WHAT HE IS INTO: who looks halfway through his move
	// this tenth, and where the rest of it has him, in his frame.)
	const halfway = new Uint8Array(10);
	const contAt = new Float64Array(2 * CONT_HALF);
	// (Who had the ball as each man last chose his way, -1 no one.)
	const contSeen = new Int8Array(10).fill(-1);
	// (And the screen he saw as he chose: whose, and planned, coming or
	// set - 0 none.)
	const contScr = new Int8Array(10);
	const wayAt = (j: number, f: number, c: 0 | 1) => {
		const u = upto[j]!;
		if (f <= u) {
			return gen[(f * 10 + j) * 2 + c]!;
		}
		const a = gen[(u * 10 + j) * 2 + c]!;
		return (
			a + (a - gen[((u - 1) * 10 + j) * 2 + c]!) * Math.min(f - u, ON_MOST)
		);
	};
	// (Between tenths.)
	const wayBetween = (j: number, at: number, c: 0 | 1) => {
		const f = Math.floor(at);
		const a = wayAt(j, f, c);
		return at === f ? a : a + (wayAt(j, f + 1, c) - a) * (at - f);
	};
	// (Where a screen on g for u is set at tenth f, as he goes: on g's rim
	// side, toward u - SCREEN_SPOT. Into hipX, hipY.)
	let hipX = 0;
	let hipY = 0;
	// (One that comes with a pass, the man it is on still on his way up to the
	// catcher: set as near him as NBA ones were, for that man to run into.)
	const hipOf = (g: number, u: number, f: number, withPass = false) => {
		let gx = wayAt(g, f, 0);
		let gy = wayAt(g, f, 1);
		if (withPass) {
			const fly = flight && flight.to === u && plan;
			const bx = fly ? plan!.lx : wayAt(u, f, 0);
			const by = fly ? plan!.ly : wayAt(u, f, 1);
			const d = Math.hypot(gx - bx, gy - by);
			if (d > PASS_SCR_D) {
				gx = bx + ((gx - bx) * PASS_SCR_D) / d;
				gy = by + ((gy - by) * PASS_SCR_D) / d;
			}
		}
		const ur = Math.hypot(RIM_X - gx, RIM_Y - gy) || 1;
		const ux = (RIM_X - gx) / ur;
		const uy = (RIM_Y - gy) / ur;
		const side =
			(wayAt(u, f, 0) - gx) * -uy + (wayAt(u, f, 1) - gy) * ux >= 0 ? 1 : -1;
		hipX = gx + SCREEN_SPOT.in * ux - side * SCREEN_SPOT.across * uy;
		hipY = gy + SCREEN_SPOT.in * uy + side * SCREEN_SPOT.across * ux;
	};
	// (Each move's score - and what the men round him make of it, its nearest to
	// another man and to the ball in the air, squared, and how far it is out of
	// where he is held: see scoreSums.ts.)
	const { l, pairs, near2, ballNear2, keep } = sums;
	const BR = { ...BALL_ROOM, ...cfg.ballRoom };
	// (THE WAY TO THE SHOOTER: the other end and the defenders as they are
	// going, at the tenth looked at; how near the way from a place to that
	// end the nearest of them is, its ends not counted - ft.)
	let olAx = 0;
	let olAy = 0;
	let olN = 0;
	const olDx = new Float64Array(5);
	const olDy = new Float64Array(5);
	const laneOff = (px: number, py: number): number => {
		const ends = OL0.ends;
		const L = Math.hypot(olAx - px, olAy - py);
		if (L <= 2 * ends) {
			return Infinity;
		}
		let near = Infinity;
		for (let q = 0; q < olN; q++) {
			const dx = olDx[q]! - px;
			const dy = olDy[q]! - py;
			const u = (dx * (olAx - px) + dy * (olAy - py)) / L;
			if (u > ends && u < L - ends) {
				near = Math.min(
					near,
					Math.abs(dx * (olAy - py) - dy * (olAx - px)) / L,
				);
			}
		}
		return near;
	};
	const OL0 = { ...OPEN_LANE, ...cfg.openLane };
	const PR = cfg.pairRoom;
	const defRoom = cfg.defRoom ?? DEF_ROOM;
	const onRoom = defRoom.map((v) => v * ON_ROOM);
	const LO = { ...LINGER_OUT, ...cfg.lingerOut };
	const LW = LO.w;
	// (Since what tenth each two mates off the ball, one out at the arc,
	// have been near each other; -1 not.)
	const closeSince = new Int32Array(100).fill(-1);
	// (Since what tenth each man on offense has been in the lane, every
	// tenth since; -1 not in it. From the start's history: see LANE_COUNT.)
	const LC = { ...LANE_COUNT, ...cfg.laneCount };
	const laneIn = (x: number, y: number): number =>
		Math.min(LC.ftLine - x, LC.lane - Math.abs(y - RIM_Y));
	const laneSince = new Int32Array(10).fill(-1);
	for (let m = 0; m < 10; m++) {
		for (let f = t0; f >= 0 && off[m]; f--) {
			if (laneIn(gen[(f * 10 + m) * 2]!, gen[(f * 10 + m) * 2 + 1]!) <= 0) {
				break;
			}
			laneSince[m] = f;
		}
	}
	// (The part of the floor each man on offense is in, and since what
	// tenth, every tenth since; from the start's history: see ZONE_COUNT.)
	const ZC = { ...ZONE_COUNT, ...cfg.zoneCount };
	const zoneOf = (x: number, y: number): number => {
		let d = 0;
		while (d < ZC.depth.length && x >= ZC.depth[d]!) {
			d++;
		}
		const ay = Math.abs(y - RIM_Y);
		let b = 0;
		while (b < ZC.side.length && ay >= ZC.side[b]!) {
			b++;
		}
		return (d * (ZC.side.length + 1) + b) * 2 + (b > 0 && y < RIM_Y ? 1 : 0);
	};
	// (By how far inside part z of the floor each move ends, ft - its outer
	// edges, the lines, not counted - up to ZC.edge, w off it.)
	const stillIn = (z: number, f: Frame, w: number): void => {
		const cell = z >> 1;
		const d = Math.floor(cell / (ZC.side.length + 1));
		const b = cell % (ZC.side.length + 1);
		// (Off the middle, only the side of it he is on.)
		const left = b > 0 && (z & 1) === 1;
		const right = b > 0 && !left;
		sums.zone(
			f,
			ZC.depth[d - 1] ?? -Infinity,
			ZC.depth[d] ?? Infinity,
			RIM_Y,
			ZC.side[b - 1] ?? -Infinity,
			ZC.side[b] ?? Infinity,
			right ? RIM_Y : -Infinity,
			left ? RIM_Y : Infinity,
			ZC.edge,
			w,
		);
	};
	// (THE COUNT: since when each has been in the lane with nothing to excuse
	// him - the man on the ball, nearest it, may stand off him anywhere. Out of
	// it for two tenths running, a new one.)
	const countIn = (t: number): void => {
		const h = S.HOLD[t]!;
		let ob = -1;
		for (let m = 0; h >= 0 && m < 10; m++) {
			if (!off[m] && (ob < 0 || manApart(t, m, h) < manApart(t, ob, h))) {
				ob = m;
			}
		}
		for (let m = 0; m < 10; m++) {
			const x = gen[(t * 10 + m) * 2]!;
			const y = gen[(t * 10 + m) * 2 + 1]!;
			let out = toLeaveLane(x, y) === 0 || m === ob;
			for (let a = 0; !out && !off[m] && a < 10; a++) {
				out = !!off[a] && manApart(t, a, m) < WELL_WITHIN;
			}
			if (!out) {
				if (inSince[m] === OUT_OF_IT) {
					comesIn(m);
				}
				inSince[m] = Math.min(inSince[m]!, t);
			} else if (wasOut[m]) {
				inSince[m] = OUT_OF_IT;
			}
			wasOut[m] = out ? 1 : 0;
		}
	};
	for (let f = 0; f < t0; f++) {
		countIn(f);
	}
	for (let m = 0; m < 10; m++) {
		if (st.lane && inSince[m] !== OUT_OF_IT) {
			inSince[m] = t0 - st.lane[m]!;
			comesIn(m, st.lane[m]!);
		}
	}
	// (Each move he might make, taken off by how far it leaves him from legal:
	// with it, or it on its way to him, over a line; without it, off the floor;
	// his count in the lane run on, too far in to be out of it in time. Not when
	// the shot is up by then.)
	const keepRules = (
		t: number,
		i: number,
		x0: number,
		y0: number,
		c: number,
		s: number,
	): void => {
		const { l } = sums;
		const e = AHEAD - 1;
		const reach = reachAt[e]!;
		if (off[i]) {
			const has =
				i === holder ||
				(plan && plan.j === i && t < plan.c && plan.c - t <= TO_CATCH);
			const back = !has
				? Infinity
				: i === shooter
					? Math.max(spot[0], backOf(x0))
					: backOf(x0);
			const room = !has
				? ON_THE_FLOOR
				: i === shooter
					? spotRoom
					: HANDLER_ROOM;
			const stop = has ? room : RUN_OFF;
			if (
				Math.min(x0, y0, 50 - y0) < reach + room + 2 ||
				x0 > back - reach - 2
			) {
				for (let k = 0; k < K; k++) {
					const o = k * 8 + 2 * e;
					const ax = C4[o]!;
					const ay = C4[o + 1]!;
					const bx = ax - C4[o - 2]!;
					const by = ay - C4[o - 1]!;
					const off = offLimits(
						x0 + ax * c - ay * s,
						y0 + ax * s + ay * c,
						bx * c - by * s,
						bx * s + by * c,
						room,
						stop,
						back,
					);
					if (off > 0) {
						l[k] = l[k]! - breaks(off);
					}
				}
			}
		}
		// (In his hands, his pivot foot down: over it.)
		if (i === holder && inHand && pivot) {
			for (let k = 0; k < K; k++) {
				const ax = C4[k * 8 + 2 * e]!;
				const ay = C4[k * 8 + 2 * e + 1]!;
				const dx = x0 + ax * c - ay * s - pivot[0];
				const dy = y0 + ax * s + ay * c - pivot[1];
				l[k] = l[k]! - breaks(Math.sqrt(dx * dx + dy * dy) - PIVOT_REACH);
			}
		}
		const since = inSince[i]!;
		if (since + countAtShot(mayStay[i]!) >= rel) {
			return;
		}
		const left = since + mayStay[i]! - t - AHEAD;
		// (The least of what he may be, whichever way he goes.)
		const least = mayBeIn(left);
		if (least >= MOST_IN) {
			return;
		}
		// (Out of it away from a mate with it down there, or about to have it.)
		const by = plan ? plan.j : holder;
		const his =
			!off[i] || by < 0 || by === i
				? 0
				: plan
					? worksOn(plan.lx, plan.ly)
					: worksOn(gen[(t * 10 + by) * 2]!, gen[(t * 10 + by) * 2 + 1]!);
		let near = 0;
		for (let a = 0; !off[i] && a < 10; a++) {
			if (off[a]) {
				guardX[near] = wayAt(a, t + AHEAD, 0);
				guardY[near] = wayAt(a, t + AHEAD, 1);
				near++;
			}
		}
		for (let k = 0; k < K; k++) {
			const ax = C4[k * 8 + 2 * e]!;
			const ay = C4[k * 8 + 2 * e + 1]!;
			const x = x0 + ax * c - ay * s;
			const y = y0 + ax * s + ay * c;
			const deep = toLeaveLane(x, y, his);
			if (deep <= least) {
				continue;
			}
			// (As he goes at the end of it, out.)
			const gx = ax - C4[k * 8 + 2 * e - 2]!;
			const gy = ay - C4[k * 8 + 2 * e - 1]!;
			const may = mayBeIn(
				left,
				10 *
					(deep - toLeaveLane(x + gx * c - gy * s, y + gx * s + gy * c, his)),
			);
			let to = deep - may;
			for (let a = 0; a < near && to > 0; a++) {
				const dx = guardX[a]! - x;
				const dy = guardY[a]! - y;
				to = Math.min(to, Math.sqrt(dx * dx + dy * dy) - WELL_WITHIN - may);
			}
			if (to > 0) {
				l[k] = l[k]! - breaks(to);
			}
		}
	};
	const guardX = new Float64Array(5);
	const guardY = new Float64Array(5);
	const spotRoom = Math.max(
		0.5,
		Math.min(HANDLER_ROOM, spot[0], spot[1], 50 - spot[1]),
	);
	const zoneNow = new Int32Array(10).fill(-1);
	const zoneSince = new Int32Array(10).fill(-1);
	const zoneWas = new Int32Array(10).fill(-1);
	const zoneLeft = new Int32Array(10).fill(-1);
	const zoneSinceWas = new Int32Array(10).fill(-1);
	for (let m = 0; m < 10; m++) {
		if (!off[m]) {
			continue;
		}
		zoneNow[m] = zoneOf(gen[(t0 * 10 + m) * 2]!, gen[(t0 * 10 + m) * 2 + 1]!);
		for (let f = t0; f >= 0; f--) {
			if (
				zoneOf(gen[(f * 10 + m) * 2]!, gen[(f * 10 + m) * 2 + 1]!) !==
				zoneNow[m]
			) {
				break;
			}
			zoneSince[m] = f;
		}
	}
	// (The farthest out each keeps a man, ft.)
	const spotKeepMax = Math.max(0, ...(cfg.spotKeep?.[kind] ?? []));
	const catchKeepMax = Math.max(0, ...(cfg.catchKeep ?? []));
	// (The row of behindHelp.ts's table a mate is in at tenth t: -1 none.)
	const inNow = new Int32Array(10).fill(-1);
	// (The spot beside the rim a man goes in to is on the side he is on - and,
	// with a man posting up, on the other side of it from him: postUp.ts.)
	const inSideOf = (t: number, y: number): number => {
		const at = backedUp(t) ? 2 * RIM_Y - gen[(t * 10 + holder) * 2 + 1]! : y;
		return RIM_Y + (at >= RIM_Y ? IN_Y : -IN_Y);
	};
	// (And no nearer him than a mate of a man standing with it: mateRoom.ts.)
	const roomInPost = (t: number, i: number, d: number): number =>
		backedUp(t) ? roomFloor(0, 0, d, normalCdf(mateU[i]!)) : 0;
	const inRowOf = (t: number, i: number): number => {
		if (holder < 0 || i === holder) {
			return -1;
		}
		const r = rimFrom(t, holder);
		// (Backing his man down is no drive.)
		return inRow(
			manApart(t, S.MU[t * 10 + i]!, holder),
			r,
			backedUp(t) ? 0 : (rimFrom(t - 2, holder) - r) / 0.2,
			rimShot && holder === shooter && rel - t <= IN_UP,
		);
	};
	// HOW FAR OUT THE MAN WITH IT WILL BE, OUT_ON tenths on or as he lets it go
	// (ft): on the smoothest way to where he is by then.
	const outSoon = (t: number): number => {
		const T = S.TE[t]! / 10;
		if (holder < 0 || T <= 0 || posting(t)) {
			return holder < 0 ? Infinity : rimFrom(t, holder);
		}
		const h = Math.min(OUT_ON / 10, T);
		const on = smoothOn(T, h);
		const was = Math.max(0, t - 2) * 10 + holder;
		const now = t * 10 + holder;
		const key = (t + S.TE[t]!) * 10 + holder;
		const at = (c: 0 | 1): number => {
			const x = gen[now * 2 + c]!;
			const v = (x - gen[was * 2 + c]!) / 0.2;
			return x + v * h + (S.KXY[key * 2 + c]! - x - v * T) * on;
		};
		return Math.hypot(at(0) - RIM_X, at(1) - RIM_Y);
	};
	// Where he lets it go, from where he is (ft): his spot, his key at the next
	// catch, his place out top while they hold it.
	const letGo = (t: number, i: number): [number, number] => {
		const x = gen[(t * 10 + i) * 2]!;
		const y = gen[(t * 10 + i) * 2 + 1]!;
		if (t < goT) {
			return [WPX[i]! - x, WPY[i]! - y];
		}
		if (i === shooter && !(plan && plan.j !== i)) {
			return [spot[0] - x, spot[1] - y];
		}
		const key = (keysAt * 10 + i) * 2;
		return plan && keysAt > t ? [S.KXY[key]! - x, S.KXY[key + 1]! - y] : [0, 0];
	};
	// HE HAS IT IN HIS HANDS, OR HE PUTS IT ON THE FLOOR (inHand.ts), asked each
	// tenth he has it and has not bounced it yet.
	const withIt = (t: number): void => {
		const i = holder;
		if (!inHand || (i === shooter && rel - gotAt <= CATCH_SHOOT)) {
			return;
		}
		const paceAt = (f: number) =>
			5 *
			Math.hypot(
				gen[(f * 10 + i) * 2]! - gen[((f - 2) * 10 + i) * 2]!,
				gen[(f * 10 + i) * 2 + 1]! - gen[((f - 2) * 10 + i) * 2 + 1]!,
			);
		const pace = paceAt(t);
		const left = t < goT ? (goT - t) / 10 : hisLeft(t);
		const to = letGo(t, i);
		const go = Math.hypot(to[0], to[1]);
		// (From when he has it, before this begins or not.)
		for (; !pivot && steppedAt < t;) {
			steppedAt++;
			const v = paceAt(steppedAt);
			handSteps += stepsAt(v, HAND_INCHES);
			if (v < STOOD_PACE || handSteps >= FIRST_STEP) {
				const at = (steppedAt * 10 + i) * 2;
				pivot = [gen[at]!, gen[at + 1]!];
			}
		}
		// (Going on past it, whatever he does: down as he steps off it.)
		let past = false;
		if (pivot && !over) {
			const at = (t * 10 + i) * 2;
			const on = Math.hypot(gen[at]! - pivot[0], gen[at + 1]! - pivot[1]);
			over = true;
			past =
				left >= ON_TWO &&
				pace * pace > 2 * STOPS * Math.max(0, PIVOT_REACH - on);
		}
		let room = Infinity;
		for (let m = 0; m < 10; m++) {
			room = off[m] ? room : Math.min(room, manApart(t, m, i));
		}
		const screen = [scrNext, scrHeld, scrOff].find(
			(sc) => sc?.u === i && sc.g >= 0 && t < sc.end,
		);
		// (His count in the lane nearly run: off with it, while he can still be
		// out of there in time.)
		const down = past || mayStand(t, i) <= AHEAD;
		const u = ballRng.next();
		if (
			down ||
			// (A spot of his own he can only just get to now.)
			(i === shooter && go > PIVOT_REACH && left <= go / 10 + 0.5) ||
			u <
				goOdds({
					since: (t - gotAt) / 10,
					left,
					pace,
					was: paceAt(t - 2),
					rim: rimFrom(t, i),
					room,
					go,
					shot: i === shooter && !(plan && plan.j !== i),
					screen: screen ? screen.at - t : undefined,
					thrown,
					board: boardRim >= 0 && npass === 0 && i === st.holder,
				})
		) {
			inHand = false;
			setOff = t;
			const u2 = ballRng.next();
			downAt = t + (past ? PUT_SOON : tillDown(t - gotAt, u2));
		}
	};
	// (HIS BODY CARRIES HIM, once the trip is played: bodyCarries.ts. The ball
	// goes with the man who has it, and in the air from where he now throws it to
	// where it is now caught.)
	const carryBodies = (): void => {
		const from = t0 - CARRY_IN;
		const m = T - from;
		const xs = new Float64Array(m);
		const ys = new Float64Array(m);
		const by = new Float64Array(m);
		const whose = new Int8Array(m).fill(st.holder);
		for (let f = t0; f < T; f++) {
			// (In the air, whose it was.)
			whose[f - from] =
				hd[f]! >= 0 ? hd[f]! : f > t0 ? whose[f - from - 1]! : st.holder;
		}
		const was = gen.slice(0, T * 20);
		for (let i = 0; i < 10; i++) {
			for (let k = 0; k < m; k++) {
				const at = ((from + k) * 10 + i) * 2;
				xs[k] = was[at]!;
				ys[k] = was[at + 1]!;
				const b = ((from + k) * 10 + whose[k]!) * 2;
				by[k] = carriesOf(
					off[i]!,
					whose[k] === i,
					Math.hypot(xs[k]! - was[b]!, ys[k]! - was[b + 1]!),
					cfg.carries,
				);
			}
			carried(xs, ys, by, m, [CARRY_IN + 1, 1]);
			for (let f = t0 + 1; f < T - 1; f++) {
				gen[(f * 10 + i) * 2] = xs[f - from]!;
				gen[(f * 10 + i) * 2 + 1] = ys[f - from]!;
			}
		}
		for (let c = 0; c < 2; c++) {
			const moved = (f: number, i: number) =>
				gen[(f * 10 + i) * 2 + c]! - was[(f * 10 + i) * 2 + c]!;
			for (let f = t0; f < T; f++) {
				if (hd[f]! >= 0) {
					gball[f * 3 + c]! += moved(f, hd[f]!);
					continue;
				}
				let e = f;
				while (e < T && hd[e]! < 0) {
					e++;
				}
				const a = f > t0 ? moved(f - 1, hd[f - 1]!) : 0;
				const b = e < T ? moved(e, hd[e]!) : 0;
				for (let k = f; k < e; k++) {
					gball[k * 3 + c]! += a + ((b - a) * (k - f + 1)) / (e - f + 1);
				}
				f = e - 1;
			}
		}
	};
	for (let t = t0; t < T; t++) {
		// The ball.
		if (flight && t >= flight.c) {
			holder = flight.to;
			caught = {
				from: flight.from,
				to: flight.to,
				at: flight.f0,
				had: Math.max(caughtAt, 0),
				U: takeU,
			};
			takeU = takeDraws();
			caughtAt = t;
			inHand = true;
			gotAt = t;
			thrown = flight.d;
			downAt = Infinity;
			handSteps = 0;
			steppedAt = t;
			pivot = undefined;
			over = false;
			caughtR = Math.hypot(
				gen[(t * 10 + holder) * 2]! - RIM_X,
				gen[(t * 10 + holder) * 2 + 1]! - RIM_Y,
			);
			lateU[holder] = lateRng.normal();
			lastPasser = flight.from;
			playOn = !!plan?.early && holder === shooter;
			npass++;
			replans = 0;
			flight = undefined;
			newPlan(t);
			// (His catch as the table has it: where, how fast he came to it,
			// and how long it is his till his throw as the plan has it. One
			// who is to shoot it goes in to his shot as that has him.)
			paceC[holder] = -1;
			if (paceOn && plan && plan.j !== holder) {
				const v0 =
					t > t0
						? Math.hypot(
								gen[(t * 10 + holder) * 2]! - gen[((t - 1) * 10 + holder) * 2]!,
								gen[(t * 10 + holder) * 2 + 1]! -
									gen[((t - 1) * 10 + holder) * 2 + 1]!,
							) * 10
						: 0;
				const d = Math.hypot(
					plan.lx - gen[(t * 10 + holder) * 2]!,
					plan.ly - gen[(t * 10 + holder) * 2 + 1]!,
				);
				const next = Math.max(
					HOLD_LEAST,
					plan.c - Math.max(flightFrames(d), airLeast(d)) - t,
				);
				paceC[holder] = paceCell(caughtR, v0, next);
				paceP[holder] = paceRng.next();
				paceForWay(t);
			}
		}
		front ||= holder >= 0 && gen[(t * 10 + holder) * 2]! < OVER_HALF;
		if (t > t0 && t <= goT && t === keysAt && holder >= 0) {
			if (t === goT) {
				newPlan(t);
			} else {
				holdTill(t);
			}
		}
		waitFor(t);
		leaveNow(t);
		if (
			scrNext &&
			t > scrNext.at &&
			!(scrHeld && scrHeld.at >= t && scrNext.end > t)
		) {
			scrHeld = scrNext;
			scrNext = undefined;
		}
		// (And beside what the ball's men are still to run, no more.)
		if (
			(N.actions
				? (actAt >= 0 && t === actAt + 1) ||
					(scrOff && t === scrOff.at + 1 && actAt < t)
				: scrHeld && t === scrHeld.at + 1) &&
			!flight &&
			holder >= 0 &&
			t < scrUntil - 5
		) {
			nScrP++;
			nScrT++;
			runNext(t);
		}
		// (Still his, out there, and nothing on: asked again whether one comes to
		// screen for him - ASK_AGAIN.)
		if (
			N.actions &&
			!flight &&
			holder >= 0 &&
			!scrNext &&
			!(scrHeld && t < scrHeld.end) &&
			t >= actAt + ACT_AFTER &&
			t - askedAt >= ASK_AGAIN.after &&
			t < scrUntil - ASK_AGAIN.left &&
			!plan?.hand &&
			!posting(t) &&
			rimFrom(t, holder) >= ASK_AGAIN.out[0] &&
			rimFrom(t, holder) < ASK_AGAIN.out[1]
		) {
			askMore = true;
			runNext(t);
			askMore = false;
		}
		// (Off a screen: not when a handoff to his next man is to come.)
		if (lookOn && !flight && holder >= 0 && (actAt < t || ranTy !== 2)) {
			lookOff(t);
		}
		handWhere(t);
		handWait(t);
		leadHim(t);
		if (!flight && plan && holder >= 0) {
			const d = Math.hypot(
				plan.lx - gen[(t * 10 + holder) * 2]!,
				plan.ly - gen[(t * 10 + holder) * 2 + 1]!,
			);
			// (Let go as long before the catch as a pass that far flies - and
			// no sooner than his hands are through his own catch of it - to
			// get there as soon as it can after that.)
			const air = airLeast(d);
			// (And, due, not into a defender, as an NBA passer waits for it:
			// see LANE_WAIT.)
			if (
				t >= plan.c - Math.max(flightFrames(d), air) &&
				t >= Math.max(caughtAt, t0 - (st.held ?? Infinity)) + HOLD_LEAST &&
				(plan.hand !== undefined || !laneWait(t, d)) &&
				// (Nor to a man still behind half court.)
				!(front && wayAt(plan.j, Math.min(t + air, t + AHEAD), 0) > OVER_HALF)
			) {
				const c = Math.max(plan.c, t + air);
				flight = {
					f0: t,
					go: Math.max(t, c - airReal(d)),
					x0: gen[(t * 10 + holder) * 2]!,
					y0: gen[(t * 10 + holder) * 2 + 1]!,
					to: plan.j,
					c,
					from: holder,
					d,
				};
				screenWithPass(t, holder, {
					to: plan.j,
					c,
					x: plan.lx,
					y: plan.ly,
					hand: plan.hand !== undefined,
				});
				holder = -1;
				plan = { ...plan, c };
			}
		}
		for (let f = t; f <= t + COMMIT; f++) {
			if (holder >= 0) {
				gball[f * 3] = gen[(f * 10 + holder) * 2]!;
				gball[f * 3 + 1] = gen[(f * 10 + holder) * 2 + 1]!;
				gball[f * 3 + 2] = 3;
			} else if (flight) {
				const u = Math.min(
					1,
					(f - flight.f0) / Math.max(flight.c - flight.f0, 1),
				);
				const tf = Math.min(flight.c, t + COMMIT);
				const tx = gen[(tf * 10 + flight.to) * 2]!;
				const ty = gen[(tf * 10 + flight.to) * 2 + 1]!;
				gball[f * 3] = flight.x0 + (tx - flight.x0) * u;
				gball[f * 3 + 1] = flight.y0 + (ty - flight.y0) * u;
				gball[f * 3 + 2] = 4 + (2 + flight.d / 12) * 4 * u * (1 - u);
			}
		}
		S.B.set(gball.subarray((t + 1) * 3, (t + COMMIT + 1) * 3), (t + 1) * 3);
		hd[t] = holder;
		S.HOLD[t] = holder;
		if (holder >= 0) {
			withIt(t);
		}
		onIt[t] = t >= downAt ? 1 : 0;
		S.NC.fill(-1, t * 30, t * 30 + 30);
		if (plan && t < plan.c) {
			S.NC[(t * 10 + plan.j) * 3] = (plan.c - t) / 10;
			S.NC[(t * 10 + plan.j) * 3 + 1] = plan.lx;
			S.NC[(t * 10 + plan.j) * 3 + 2] = plan.ly;
		}
		for (let m = 0; m < 10; m++) {
			const vx = back(gen, 20, t, 2 * m);
			const vy = back(gen, 20, t, 2 * m + 1);
			S.V[t * 20 + 2 * m] = vx;
			S.V[t * 20 + 2 * m + 1] = vy;
			if (Math.hypot(vx, vy) > 1) {
				th[m] = Math.atan2(vy, vx);
			}
		}
		S.XY.set(gen.subarray(t * 20, (t + AHEAD + 1) * 20), t * 20);
		for (let a = 0; LW > 0 && a < 10; a++) {
			for (let b = a + 1; b < 10; b++) {
				const ax = gen[(t * 10 + a) * 2]!;
				const ay = gen[(t * 10 + a) * 2 + 1]!;
				const bx = gen[(t * 10 + b) * 2]!;
				const by = gen[(t * 10 + b) * 2 + 1]!;
				const on =
					off[a] &&
					off[b] &&
					a !== holder &&
					b !== holder &&
					Math.hypot(ax - bx, ay - by) < LO.near &&
					Math.max(
						Math.hypot(ax - RIM_X, ay - RIM_Y),
						Math.hypot(bx - RIM_X, by - RIM_Y),
					) >= LO.rout;
				const was = closeSince[a * 10 + b]!;
				const now = on ? (was < 0 ? t : was) : -1;
				closeSince[a * 10 + b] = now;
				closeSince[b * 10 + a] = now;
			}
		}
		for (let m = 0; t > t0 && m < 10; m++) {
			if (off[m]) {
				const z = zoneOf(gen[(t * 10 + m) * 2]!, gen[(t * 10 + m) * 2 + 1]!);
				if (z !== zoneNow[m]) {
					// (Back where he just was: the count goes on.)
					const back = z === zoneWas[m] && t - zoneLeft[m]! <= ZC.back;
					zoneWas[m] = zoneNow[m]!;
					zoneLeft[m] = t;
					const was = zoneSinceWas[m]!;
					zoneSinceWas[m] = zoneSince[m]!;
					zoneNow[m] = z;
					zoneSince[m] = back ? was : t;
				}
			}
		}
		for (let m = 0; t > t0 && m < 10; m++) {
			laneSince[m] =
				off[m] && laneIn(gen[(t * 10 + m) * 2]!, gen[(t * 10 + m) * 2 + 1]!) > 0
					? laneSince[m]! < 0
						? t
						: laneSince[m]!
					: -1;
		}
		S.B.set(gball.subarray(t * 3, t * 3 + 3), t * 3);
		S.BV[t * 2] = back(gball, 3, t, 0);
		S.BV[t * 2 + 1] = back(gball, 3, t, 1);
		S.TH.set(th, t * 10);
		S.MU.set(
			match.step(
				gen.subarray(t * 20, t * 20 + 20),
				gball[t * 3]!,
				gball[t * 3 + 1]!,
			),
			t * 10,
		);
		countIn(t);
		if (N.screenNet) {
			screenSet(t);
			screenGone(t);
			coverNow(t);
		}
		screenNow(t);
		offWhere(t);
		wayFrom(t);
		// (The man on him while he goes in with it, and his place among NBA
		// men doing it, from when it counts.)
		// (Or, coming in for it - cutting, dumped off to - his place among
		// NBA men not yet with it: see CUT_TAB.)
		const cutting = holder !== shooter;
		const beatTab = cutting ? CUT_TAB : BEAT_TAB;
		const beatM =
			beatW > 0 && rimShot && rel - t >= 1 && rel - t <= beatTab.length
				? S.MU[t * 10 + shooter]!
				: -1;
		if (beatM >= 0 && (cutting ? cutR : beatR) < 0) {
			const r = beatRank(
				rel - t,
				inWay(
					gen[(t * 10 + shooter) * 2]!,
					gen[(t * 10 + shooter) * 2 + 1]!,
					gen[(t * 10 + beatM) * 2]!,
					gen[(t * 10 + beatM) * 2 + 1]!,
				),
				beatTab,
			);
			if (cutting) {
				cutR = r;
			} else {
				beatR = r;
			}
		}
		const beatRk = cutting ? cutR : beatR;
		// (How much farther from the rim (x, y) is than his spot.)
		const spotOut = Math.hypot(spot[0] - RIM_X, spot[1] - RIM_Y);
		const outOf = (x: number, y: number): number =>
			Math.sqrt((x - RIM_X) * (x - RIM_X) + (y - RIM_Y) * (y - RIM_Y)) -
			spotOut;
		const pullOn =
			pullTab !== undefined &&
			pullW > 0 &&
			holder === shooter &&
			rel - t >= 1 &&
			rel - t <= pullTab.length;
		if (pullOn && pullR < 0) {
			pullR = beatRank(
				rel - t,
				outOf(gen[(t * 10 + shooter) * 2]!, gen[(t * 10 + shooter) * 2 + 1]!),
				pullTab,
			);
		}
		// (The screener within a second of the ball screen he comes to: as
		// often as the man with it, whose pace he is to meet.)
		const toSet = (i: number, t: number) =>
			scrNext !== undefined &&
			scrNext.s === i &&
			scrNext.u === holder &&
			t >= scrNext.at - 10;
		// Who decides now: the offense every 0.4 s, the defense every 0.2 s,
		// each on his own beat (all ten at the start, none left standing).
		// (And a mate off the ball at once when his defender goes to the man
		// with it, or the ball starts in - behindHelp.ts - not up to 0.3 s
		// after. Within IN_ARC of the rim: a look costs as much as any, and one
		// farther out is a while from it anyway.)
		const due: number[] = [];
		const ballOut = outSoon(t);
		const coming = holder >= 0 && isComing(rimFrom(t, holder), ballOut);
		// (The mate laid nearest the rim for the shot, by it: his to go in, and
		// the others' to make room for him - FIRST_IN, oneNear.ts.)
		let inFirst = -1;
		if (!plan && holder === shooter && keysAt === rel) {
			let least = FIRST_IN;
			for (let m = 0; m < 10; m++) {
				if (off[m] && m !== holder) {
					const k = (rel * 10 + m) * 2;
					const r = Math.hypot(S.KXY[k]! - RIM_X, S.KXY[k + 1]! - RIM_Y);
					if (r < least) {
						least = r;
						inFirst = m;
					}
				}
			}
		}
		for (let i = 0; i < 10; i++) {
			inNow[i] = off[i] ? inRowOf(t, i) : -1;
			if (inNow[i]! < 0 && !coming) {
				cutSeen[i] = -1;
			}
			if (inNow[i]! >= 0 && (cfg.behindW ?? IN_W) > 0) {
				keyIn(t, i);
			}
			const per =
				(i === holder || toSet(i, t)) && cfg.hper
					? cfg.hper
					: off[i]
						? cfg.oper
						: cfg.dper;
			if (t === t0 || (t - t0 + i) % per === 0) {
				due.push(i);
				halfway[i] = per === CONT_HALF && upto[i]! - t === CONT_HALF ? 1 : 0;
			} else if (
				inNow[i]! >= 0 &&
				(inWas[i]! < 0 || inHelp(inNow[i]!) < inHelp(inWas[i]!)) &&
				upto[i]! - t >= 2 &&
				rimFrom(t, i) < IN_ARC &&
				(cfg.behindW ?? IN_W) > 0
			) {
				due.push(i);
				halfway[i] = 0;
			} else {
				continue;
			}
			inWas[i] = inNow[i]!;
		}
		// (Halfway through the move he chose, CONT_HALF tenths of it to go:
		// the man looking every 0.2 s - see CONT_SIG.)
		const contSig = cfg.contSig ?? CONT_SIG;
		const accelFree = cfg.accelFree ?? ACCEL_FREE;
		const accelSig = cfg.accelSig ?? ACCEL_SIG;
		const { rows, row } = moverRoom(N);
		for (let q = 0; q < due.length; q++) {
			moverFeats(S, t, due[q]!, lags, rows, q * row);
		}
		// (What each of them makes of it, all at once: see moverLogitsMany.)
		const logits = moverLogitsMany(N, due.length);
		// (Each man's choice worked out in a function of its own, and each
		// pass over the moves in one of its own in it. All in the one function,
		// it was too long for the phone's script engine (Safari's) to take in
		// quickly: a second and more to compile, over again each time it found
		// it running long, and slow while it did. Small, each is compiled once,
		// at once, and runs as quick as it can - the very same sums.)
		const decide = (q: number, i: number): void => {
			const lg = logits[q]!;
			const temp = off[i] ? cfg.tempO : cfg.tempD;
			const c = Math.cos(th[i]!);
			const s = Math.sin(th[i]!);
			const x0 = gen[(t * 10 + i) * 2]!;
			const y0 = gen[(t * 10 + i) * 2 + 1]!;
			let goal: [number, number] | undefined;
			let left = 0;
			// (The tenth he is due there: the catch's, the shot's.)
			let dueAt = 0;
			let settle = 0;
			let brake = 0;
			if (t < goT && i === holder) {
				// (Holding it: at his place out top, and there from then on.)
				goal = [WPX[i]!, WPY[i]!];
				dueAt = Math.max(WPD[i]!, t + HOLD_STILL);
				settle = cfg.stopC ?? 0;
			} else if (plan && i === plan.j && t < plan.c) {
				goal = [plan.lx, plan.ly];
				dueAt = plan.c;
				// (Not the man going up at the rim: NBA ones took it on the
				// move, 8-9 ft a second, and went on in - see rimCatch.ts. Nor the
				// one it is for a jumper: 5 to 8, and his way to the shot is
				// already the one he is on - see shotRuns.ts. Told to be able to
				// stop where he catches it, he was there early and stood on it.)
				const onIn =
					i === shooter &&
					(rimShot || (jumper && !plan.early && rSpot >= SHOT_RUN_OUT));
				settle = onIn ? 0 : (cfg.stopC ?? 0);
			} else if (i === shooter && t < rel) {
				goal = spot;
				dueAt = rel;
				brake = jumper && holder === i && cfg.brakeA ? SHOT_TURN : 0;
			}
			const drive = (DQ?.length ?? 0) > 0 && goal === spot && holder === i;
			const inside = (IN?.length ?? 0) > 0 && goal === spot && holder === i;
			const far = goal === spot && holder === i;
			if (drive && Number.isNaN(driveRank)) {
				driveRank = rankOf((rel - t) / 10, spotOff(x0, y0));
			}
			// (Where the move has him then, if it is over by then - not where
			// it ends after it: he was let pass through the spot a beat late,
			// still going as he shot; else where it ends, and the time left
			// from there.)
			const dueD = Math.min(AHEAD, dueAt - t);
			left = (dueAt - t - dueD) / 10;
			// (A screen he is to set kept reachable the same way: as it starts,
			// this near the man he screens, where that man is going.)
			let sdi = 0;
			let sLeft = 0;
			let sPace = cfg.vmax;
			let sgx = 0;
			let sgy = 0;
			// (Set: on the spot it was set at. And to the tenth of this move
			// it ends, or the move's last.)
			let sSet = false;
			let sStill = 0;
			let sOff = cfg.screenAt;
			let sTo = 0;
			let wkOn = false;
			let wkA = 0;
			let wkB = 0;
			const wkW = cfg.walkW ?? WALK_W;
			let sHip = false;
			let sHx = 0;
			let sHy = 0;
			apart(() => {
				for (let q = 0; q < 3; q++) {
					const sc = q === 0 ? scrNext : q === 1 ? scrHeld : scrOff;
					if (
						sc &&
						sc.s === i &&
						sc.g >= 0 &&
						t < sc.end &&
						!(sc.stays && t < sc.at)
					) {
						// (Getting there by when it starts, or holding it once
						// it is set - and if it is due and not set yet, the man
						// it is on not come to it, still going with him, not
						// stood waiting: NBA screeners were still coming at 3.5
						// ft/s as it was set, and gone 0.2 s after; ours, planted
						// on the spot from when it was due, 0.5 ft/s and 0.6 s.)
						if (sc.spot) {
							sgx = sc.spot[0];
							sgy = sc.spot[1];
							if (t < sc.at) {
								// (On his way to it as NBA screeners came to theirs; on
								// it, their pace: below.)
								sdi = Math.min(AHEAD, sc.at - t);
								sStill = sdi;
								const d = Math.hypot(sgx - x0, sgy - y0);
								const u = standNext(i);
								const b = cfg.walkBand ?? WALK_BAND;
								const by = (v: number) => offCome(sc.at - t, d, v);
								wkA = d - by(Math.min(1, u + b));
								wkB = Math.max(0.5, d - by(Math.max(0, u - b)));
								sTo = sc.at - t;
								wkOn = true;
							}
							break;
						}
						const set = setFrom[i]! >= sc.at && setFrom[i]! <= t;
						const due = t >= sc.at && !set;
						sdi = Math.max(
							1,
							Math.min(AHEAD, t < sc.at ? sc.at - t : sc.end - t),
						);
						sLeft = t < sc.at ? (sc.at - t - sdi) / 10 : 0;
						sPace = sc.pace ?? cfg.vmax;
						sStill = due ? sdi : Math.min(AHEAD, sc.end - t);
						if (set) {
							sSet = true;
							sgx = gen[(setFrom[i]! * 10 + i) * 2]!;
							sgy = gen[(setFrom[i]! * 10 + i) * 2 + 1]!;
						} else {
							// (On the defender's rim side, toward the man it is
							// for: SCREEN_SPOT.)
							hipOf(sc.g, sc.u, t + sdi, sc.withPass);
							sgx = hipX;
							sgy = hipY;
							sOff = SCREEN_SPOT.r;
							if (wkW > 0 && (sc.u === holder || sc.u === flight?.to)) {
								// (THE SCREENER GETS THERE, screenCome.ts: as much
								// nearer it as his draw among NBA men with as long
								// left and as far to go. Due and not there yet, he
								// is still coming.)
								hipOf(sc.g, sc.u, t, sc.withPass);
								const d = Math.hypot(hipX - x0, hipY - y0);
								sgx = hipX;
								sgy = hipY;
								walkU[i] =
									USE_KEEP * walkU[i]! +
									Math.sqrt(1 - USE_KEEP * USE_KEEP) * walkRng.normal();
								const u = normalCdf(walkU[i]!);
								const b = cfg.walkBand ?? WALK_BAND;
								const ts = due ? AHEAD : sc.at - t;
								wkA = d - walkBy(ts, d, Math.min(1, u + b));
								wkB = Math.max(0.5, d - walkBy(ts, d, Math.max(0, u - b)));
								// (INTO THE MAN: the last steps are to the defender
								// himself, where he will be, till he is on him. The
								// spot goes with the defender, and one still told how
								// much nearer that spot stopped a foot short of him in
								// 4 of 10, and the screen was never set.)
								if (ts <= SCREEN_INTO.last) {
									const gx = wayAt(sc.g, t + AHEAD, 0);
									const gy = wayAt(sc.g, t + AHEAD, 1);
									const dm = Math.hypot(gx - x0, gy - y0);
									if (dm > SCREEN_INTO.on) {
										sgx = gx;
										sgy = gy;
										wkA = SCREEN_INTO.near;
										const l = (Math.max(0, t - 1) * 10 + i) * 2;
										const go = 4 * Math.hypot(x0 - gen[l]!, y0 - gen[l + 1]!);
										wkB = Math.max(
											SCREEN_INTO.on,
											dm - Math.min(SCREEN_INTO.step, go + SCREEN_INTO.more),
										);
									}
								}
								sTo = sc.at - t;
								wkOn = true;
							}
						}
						break;
					}
				}
			});
			// (A screen set and no plan's: on it as long as it holds.)
			if (sdi === 0 && setFrom[i]! <= t && t < setEnd[i]!) {
				sdi = Math.max(1, Math.min(AHEAD, setEnd[i]! - t));
				sStill = sdi;
				sSet = true;
				sgx = gen[(setFrom[i]! * 10 + i) * 2]!;
				sgy = gen[(setFrom[i]! * 10 + i) * 2 + 1]!;
			}
			// OFF HIS SCREEN (screenWay.ts): from just before he is off it, where
			// NBA screeners who stayed as long and went as far were 0.4 s on, on
			// the way he is going to his place.
			let owX = 0;
			let owY = 0;
			let owW = 0;
			let rollIn = false;
			const owN = Math.min(AHEAD, setTo[i]! - t);
			apart(() => {
				const a = setFrom[i]!;
				// (Off it with the ball driven in, he goes as a mate in behind
				// the drive does, on from the pace he has: behindHelp.ts. The
				// place was drawn before anyone knew of the drive.)
				if (
					(cfg.scrWayW ?? ROLL_W) > 0 &&
					(cfg.behindW ?? IN_W) > 0 &&
					a >= 0 &&
					t > a + setStay[i]! + 1 &&
					t < setTo[i]! &&
					i !== shooter &&
					i !== holder &&
					!(scrNext && scrNext.s === i) &&
					!setsNext(i, t) &&
					inDriven(inNow[i]!)
				) {
					rollIn = true;
					sdi = 0;
					sSet = false;
					return;
				}
				if (
					(cfg.scrWayW ?? ROLL_W) > 0 &&
					a >= 0 &&
					a <= t &&
					i !== shooter &&
					i !== holder &&
					WPD[i] === setTo[i] &&
					t < setTo[i]! &&
					t + AHEAD > a + setStay[i]! - ROLL_LEAD
				) {
					const x = gen[(a * 10 + i) * 2]!;
					const y = gen[(a * 10 + i) * 2 + 1]!;
					const wx = WPX[i]! - x;
					const wy = WPY[i]! - y;
					const was = Math.max(a, t - 2);
					const at = rollShares(
						Math.hypot(wx, wy),
						setStay[i]!,
						setTo[i]! - a,
						[was - a, t - a, t - a + owN],
					);
					if (at) {
						const h = (t - was) / 10;
						const off = (w: number, from: number, c: number): number => {
							const now = gen[(t * 10 + i) * 2 + c]!;
							const pace =
								h > 0
									? (now - gen[(was * 10 + i) * 2 + c]!) / h -
										((at[1]! - at[0]!) * w) / h
									: 0;
							return (
								now +
								(at[2]! - at[1]!) * w +
								ROLL_BACK * (from + at[1]! * w - now) +
								(owN / AHEAD) * ROLL_PACE * pace
							);
						};
						owX = off(wx, x, 0);
						owY = off(wy, y, 1);
						owW = cfg.scrWayW ?? ROLL_W;
						sdi = 0;
						sSet = false;
					}
				}
			});
			// (Holding one he set: the hip of the man it is on, where that
			// man is by the end of the stretch held.)
			if (
				sSet &&
				setFrom[i]! >= 0 &&
				setFrom[i]! <= t &&
				t < setEnd[i]! &&
				setOn[i]! >= 0 &&
				setFor[i]! >= 0
			) {
				hipOf(setOn[i]!, setFor[i]!, t + Math.max(1, sStill));
				sHip = true;
				sHx = hipX;
				sHy = hipY;
			}
			// (Off the floor only from this near a line; into another man only
			// from this near him.)
			const edge = Math.min(x0, y0, 50 - y0) < reach + 0.3;
			// (Out of the way: a mate kept off where the pass is to be caught,
			// and off where the shot goes up, as NBA mates were that long
			// before - the most any of his next tenths comes inside.)
			keep.fill(0);
			const keepOf = (
				px: number,
				py: number,
				from: number,
				R: (tf: number) => number,
			) => {
				const rx = px - x0;
				const ry = py - y0;
				const ax = rx * c + ry * s;
				const ay = -rx * s + ry * c;
				for (let d = 1; d <= AHEAD; d++) {
					const tf = from - t - d;
					if (tf >= 0) {
						sums.held(d, ax, ay, R(tf));
					}
				}
			};
			const SK = cfg.spotKeep?.[kind];
			if (
				SK &&
				SK.length > 0 &&
				off[i] &&
				i !== shooter &&
				rel - t <= SK.length &&
				Math.hypot(x0 - spot[0], y0 - spot[1]) <
					spotKeepMax + reachAt[AHEAD - 1]!
			) {
				keepOf(spot[0], spot[1], rel, (tf) => (tf < SK.length ? SK[tf]! : 0));
			}
			const CK = cfg.catchKeep;
			if (
				CK &&
				plan &&
				t < plan.c &&
				off[i] &&
				i !== plan.j &&
				i !== holder &&
				!(holder < 0 && i === lastPasser) &&
				!(scrNext?.s === i && scrNext.u === flight?.to && !scrNext.stays) &&
				!(setsNext(i, t) && scrOff!.u === flight?.to) &&
				Math.hypot(x0 - plan.lx, y0 - plan.ly) <
					catchKeepMax + reachAt[AHEAD - 1]!
			) {
				keepOf(
					plan.lx,
					plan.ly,
					plan.c,
					(tf) => CK[Math.min(CK.length - 1, tf)]!,
				);
			}
			// (Room from each man near: for every tenth of the move, by how
			// near it takes him to where the other is going.)
			// (Each pass over the moves worked out in a function of its own - see
			// decide.)
			const roomFrom = (): void => {
				pairs.fill(0);
				const has = holder >= 0 ? holder : flight ? flight.to : -1;
				const onBall = has >= 0 ? S.MU[t * 10 + has]! : -1;
				for (let j = 0; PR && j < 10; j++) {
					const tab =
						j === i || off[i] !== off[j] || inPlay(i, j, t) || inPlay(j, i, t)
							? undefined
							: !off[i]
								? i === onBall
									? onRoom
									: defRoom
								: i === holder || j === holder
									? PR.oh
									: PR.oo;
					if (!tab) {
						continue;
					}
					const max = off[i] ? PR.max : (tab.length - 1) * PR.step;
					for (let d = 0; d < AHEAD; d++) {
						const rx = wayAt(j, t + d + 1, 0) - x0;
						const ry = wayAt(j, t + d + 1, 1) - y0;
						if (Math.hypot(rx, ry) >= reachAt[d]! + max) {
							continue;
						}
						const ax = rx * c + ry * s;
						const ay = -rx * s + ry * c;
						// (Only the moves that end up near him.)
						sums.pairsNear(d + 1, ax, ay, max, PR.step, tab);
					}
				}
				// (Out at the arc, stood on top of a mate off the ball a while: he
				// moves on off him.)
				if (LW > 0 && off[i] && i !== holder) {
					for (let j = 0; j < 10; j++) {
						const since = closeSince[i * 10 + j]!;
						if (j === i || since < 0 || t - since < LO.after) {
							continue;
						}
						const jx = wayAt(j, t + AHEAD, 0);
						const jy = wayAt(j, t + AHEAD, 1);
						sums.apart(AHEAD, { x0, y0, c, s }, jx, jy, LO.room, LW / 2);
					}
				}
				// (In the lane a while: out of it before his count runs on - see
				// LANE_COUNT.)
				const lcOver =
					LC.w > 0 &&
					off[i] &&
					laneSince[i]! >= 0 &&
					!(i === holder && i === shooter)
						? (t + AHEAD - laneSince[i]! - LC.from) / 10
						: 0;
				if (lcOver > 0) {
					const e = AHEAD - 1;
					for (let k = 0; k < K; k++) {
						const ax = C4[k * 8 + 2 * e]!;
						const ay = C4[k * 8 + 2 * e + 1]!;
						const inside = Math.min(
							1,
							laneIn(x0 + ax * c - ay * s, y0 + ax * s + ay * c) / LC.edge,
						);
						if (inside > 0) {
							pairs[k] = pairs[k]! - LC.w * lcOver * inside;
						}
					}
				}
				// (Stood in one part of the floor a while, off the ball: on out of
				// it as an NBA man there that long went - see ZONE_COUNT.)
				const zw = off[i] && i !== holder ? (ZC.w[zoneNow[i]! >> 1] ?? 0) : 0;
				const zcOver =
					zw > 0 && zoneSince[i]! >= 0
						? (t + AHEAD - zoneSince[i]! - ZC.from) / 10
						: 0;
				if (zcOver > 0) {
					stillIn(zoneNow[i]!, { x0, y0, c, s }, zw * zcOver);
				}
			};
			roomFrom();
			const bodiesNear = (): void => {
				near2.fill(Infinity);
				for (let d = 0; d < AHEAD; d++) {
					for (let j = 0; gap > 0 && j < 10; j++) {
						const rx = wayAt(j, t + d + 1, 0) - x0;
						const ry = wayAt(j, t + d + 1, 1) - y0;
						if (j === i || Math.hypot(rx, ry) >= reachAt[d]! + gap) {
							continue;
						}
						// (Where he is in the mover's frame.)
						const ax = rx * c + ry * s;
						const ay = -rx * s + ry * c;
						sums.bodies(d + 1, ax, ay);
					}
				}
			};
			bodiesNear();
			// (Would he be in its way, going anywhere he might?)
			let ballBy = false;
			const ballNear = (): void => {
				// THE BALL IN THE AIR (BALL_ROOM): no man but the two it goes
				// between steps into its way - each tenth of his move, kept off
				// where it is then as off another man.
				ballBy = false;
				ballNear2.fill(Infinity);
				if (BR.gap > 0 && flight && i !== flight.from && i !== flight.to) {
					const fl = flight;
					const cx = wayAt(fl.to, fl.c, 0);
					const cy = wayAt(fl.to, fl.c, 1);
					// (Where it is between tenths, from his hands to the catch.)
					const span = fl.c - fl.go;
					const hx = wayBetween(fl.from, fl.go, 0);
					const hy = wayBetween(fl.from, fl.go, 1);
					for (let d = 0; d < AHEAD; d++) {
						const f = t + d + 1;
						if (f >= fl.c) {
							break;
						}
						// (Its way the half tenth either side - not past either
						// man's hands - and him there at the tenth.)
						const u0 = Math.max(0, f - 0.5 - fl.go) / span;
						const u1 = Math.min(span, f + 0.5 - fl.go) / span;
						if (u1 <= 0) {
							continue;
						}
						const px = hx + (cx - hx) * u0;
						const py = hy + (cy - hy) * u0;
						const qx = hx + (cx - hx) * u1;
						const qy = hy + (cy - hy) * u1;
						const mx = (px + qx) / 2;
						const my = (py + qy) / 2;
						if (
							Math.hypot(mx - x0, my - y0) >=
								reachAt[d]! + BR.gap + Math.hypot(qx - px, qy - py) / 2 ||
							Math.hypot(mx - wayAt(fl.from, f, 0), my - wayAt(fl.from, f, 1)) <
								BR.ends ||
							Math.hypot(mx - wayAt(fl.to, f, 0), my - wayAt(fl.to, f, 1)) <
								BR.ends
						) {
							continue;
						}
						// (That piece in the mover's frame.)
						const ax = (px - x0) * c + (py - y0) * s;
						const ay = -(px - x0) * s + (py - y0) * c;
						const vx = (qx - x0) * c + (qy - y0) * s - ax;
						const vy = -(qx - x0) * s + (qy - y0) * c - ay;
						const e = sums.ball(d + 1, ax, ay, vx, vy);
						ballBy ||= e < BR.gap * BR.gap;
					}
				}
			};
			ballNear();
			// (One of theirs whose every step is his own, learned from NBA men in
			// his place - see EACH HIS OWN STEP, below: with the ball as far out as
			// they learned it, and the man on it as near him.)
			let byOwn = false;
			apart(() => {
				const u = holder >= 0 ? holder : flight ? flight.to : -1;
				if (off[i] || u < 0 || t < 6) {
					return;
				}
				const onIt = i === S.MU[t * 10 + u];
				const r = rimFrom(t, u);
				byOwn =
					(onIt ? guardW : helpStepW) > 0 &&
					r >= 4 &&
					r <= GUARD_OUT &&
					!(onIt && manApart(t, i, u) > GUARD_NEAR);
			});
			// THE CLOSEOUT (closeouts.ts): the man on the shooter, from 1.7 s
			// before the shot, as far from him cH tenths on as NBA men in his
			// place were (that far off, coming that fast; his own draw among
			// them). The mover never knows a shot is coming - the sim's word
			// is the offense's - so on its own he closes out as on any catch,
			// at 2-3 ft/s; NBA men on a man about to shoot came at 7-9.
			// How far off is all that says, and by itself it has him pull up
			// where he is to be: on a jumper he is after the way one of them
			// went, at the shooter and past him, from 1.6 s before (closeRuns.ts).
			const toRel = rel - t;
			const closeW = cfg.closeW ?? CLOSE_W;
			let cH = 0;
			let cB = 0;
			let cA = 0;
			let cX = 0;
			let cY = 0;
			// (A shot coming, and he is to be out on the man who takes it.)
			let shotOn = false;
			// (On one man's run out at him: closeRuns.ts.)
			let onRun = false;
			// (A man who has his own steps leaves them for one only from so far off
			// him, and then stays on it.)
			const runsOut = (): boolean =>
				!byOwn ||
				(runOn?.i === i && runOn.rel === rel) ||
				Math.hypot(
					x0 - gen[(t * 10 + shooter) * 2]!,
					y0 - gen[(t * 10 + shooter) * 2 + 1]!,
				) >= RUN_LEAST;
			apart(() => {
				if (
					closeW > 0 &&
					!off[i] &&
					toRel >= 1 &&
					((runsOut() &&
						i === S.MU[t * 10 + shooter] &&
						toRel <= CLOSE_TAB[0]!.length) ||
						(i === onShooter && toRel <= ON_FROM))
				) {
					cH = Math.min(AHEAD, toRel);
					shotOn = true;
					// (On the shooter - or, the man in on it, on whom he has to be.)
					const to = i === onShooter ? onTo : shooter;
					let spot = i === onShooter ? onAt : undefined;
					const apart = (f: number) =>
						Math.hypot(
							gen[(f * 10 + i) * 2]! - (spot?.[0] ?? gen[(f * 10 + to) * 2]!),
							gen[(f * 10 + i) * 2 + 1]! -
								(spot?.[1] ?? gen[(f * 10 + to) * 2 + 1]!),
						);
					let d0 = apart(t);
					const vc = (apart(t - 2) - d0) / 0.2;
					const band = cfg.closeBand ?? CLOSE_BAND;
					// (His draw wanders, as theirs did: kept CLOSE_KEEP of itself
					// each decision.)
					const keepU = cfg.closeKeep ?? CLOSE_KEEP;
					hustle[i] =
						keepU * hustle[i]! +
						Math.sqrt(1 - keepU * keepU) * hustleRng.normal();
					const u = normalCdf(hustle[i]!);
					const cls = closeClass(
						Math.hypot(S.spot[0] - RIM_X, S.spot[1] - RIM_Y),
					);
					// (At the rim, a man gone by - behind him on his way in -
					// by how far behind: NBA ones dropped back as they chased.)
					const g =
						cls === 1
							? inWay(
									gen[(t * 10 + shooter) * 2]!,
									gen[(t * 10 + shooter) * 2 + 1]!,
									gen[(t * 10 + i) * 2]!,
									gen[(t * 10 + i) * 2 + 1]!,
								)
							: 0;
					const tab = g < 0 ? CLOSE_GONE_BY : cls;
					const col = g < 0 ? g : vc;
					const land =
						flight?.to === shooter
							? flight.c
							: plan?.j === shooter && holder !== shooter
								? plan.c
								: caughtAt;
					const blocks = i === onShooter && r.onBlock === true;
					const run =
						(blocks || (!r.onBlock && i !== onShooter && cls !== 1)) &&
						toRel <= RUN_ON
							? closeRunTo(
									runOn,
									i,
									t,
									AHEAD,
									rel,
									shotFrame({ x: S.spot[0], y: S.spot[1] }, THE_RIM, MID_FLOOR),
									{ x: x0, y: y0 },
									{
										x: S.V[t * 20 + 2 * i]!,
										y: S.V[t * 20 + 2 * i + 1]!,
									},
									// (As long as the tracking had theirs with it.)
									(rel - land) / 10,
									(f) => ({ x: wayAt(shooter, f, 0), y: wayAt(shooter, f, 1) }),
									() => runRng.next(),
									blocks ? blockSide() : undefined,
									blocks || !r.look
										? undefined
										: Math.min(
												r.look.off,
												Math.hypot(x0 - S.spot[0], y0 - S.spot[1]),
											),
								)
							: undefined;
					if (run) {
						runOn = run.on;
						onRun = true;
						cH = AHEAD;
						cX = run.to.x;
						cY = run.to.y;
						cA = 0;
						cB = RUN_BAND;
						return;
					}
					// (Nor is he told how near to be: his own steps have that.)
					if (byOwn && i !== onShooter) {
						cH = 0;
						shotOn = false;
						return;
					}
					let front = false;
					if (i === onShooter) {
						if (
							r.onFoul &&
							cls === 1 &&
							(g >= 0 || i !== S.MU[t * 10 + shooter])
						) {
							const [fx, fy] = inFrontOf(
								gen[(t * 10 + shooter) * 2]!,
								gen[(t * 10 + shooter) * 2 + 1]!,
								S.spot,
							);
							spot = [fx, fy];
							front = true;
							d0 = apart(t);
						}
						// (On to a spot, he may get right on it.)
						cA = spot ? 0 : ON_CLOSE;
						const toShot = Math.hypot(x0 - S.spot[0], y0 - S.spot[1]);
						if (!spot && to === shooter && toShot < d0) {
							spot = [S.spot[0], S.spot[1]];
							d0 = toShot;
						}
						cB = Math.max(
							cA,
							Math.min(
								d0 + 1,
								(front ? ON_THERE : r.onFoul ? ON_FOULS : ON_GOAL) +
									(blocks
										? (BLOCK_IN * (toRel - cH)) / 10
										: onIn((toRel - cH) / 10)),
							),
						);
					} else if (
						holder < 0 &&
						flight &&
						flight.to === to &&
						(cfg.onBallAir ?? 1) > 0
					) {
						// (The pass still in the air to him: as the man on any
						// catcher, by when it lands: onBall.ts ON_BALL_AIR.)
						const tx = gen[(t * 10 + to) * 2]!;
						const ty = gen[(t * 10 + to) * 2 + 1]!;
						const sp = threeOff(flight)
							? ON_BALL_SHOT
							: onBallSpot(
									Math.hypot(tx - RIM_X, ty - RIM_Y),
									cornerThree(tx, ty, RIM_X, RIM_Y),
								);
						cA = d0 + onBallAir(sp, flight.c - t, d0, u - band);
						cB = d0 + onBallAir(sp, flight.c - t, d0, u + band);
					} else {
						cA = d0 + closeBy(toRel, d0, col, u - band, tab);
						cB = d0 + closeBy(toRel, d0, col, u + band, tab);
					}
					cX = spot ? spot[0] : wayAt(to, t + cH, 0);
					cY = spot ? spot[1] : wayAt(to, t + cH, 1);
				}
			});
			// (In on the shot, that is all he is there for: nothing else asked of
			// him that would have him elsewhere.)
			const inOnIt = i === onShooter && shotOn;
			let cW = inOnIt ? ON_W : onRun ? RUN_W : closeW;
			// THE ROTATION (xOut.ts): a three about to go up with the man on
			// the shooter still far off him, the next nearest comes out at him
			// as NBA help did.
			const xoW = cfg.xOutW ?? closeW;
			apart(() => {
				if (
					cH === 0 &&
					xoW > 0 &&
					!off[i] &&
					toRel >= 1 &&
					toRel <= CLOSE_TAB[0]!.length &&
					i !== onShooter &&
					closeClass(Math.hypot(S.spot[0] - RIM_X, S.spot[1] - RIM_Y)) === 0
				) {
					const m = S.MU[t * 10 + shooter]!;
					const sx = gen[(t * 10 + shooter) * 2]!;
					const sy = gen[(t * 10 + shooter) * 2 + 1]!;
					const from = (j: number, f = t) =>
						Math.hypot(
							gen[(f * 10 + j) * 2]! - gen[(f * 10 + shooter) * 2]!,
							gen[(f * 10 + j) * 2 + 1]! - gen[(f * 10 + shooter) * 2 + 1]!,
						);
					let near = -1;
					for (let j = 0; j < 10; j++) {
						if (!off[j] && j !== m && (near < 0 || from(j) < from(near))) {
							near = j;
						}
					}
					if (
						i !== m &&
						near === i &&
						Math.hypot(
							gen[(t * 10 + m) * 2]! - sx,
							gen[(t * 10 + m) * 2 + 1]! - sy,
						) >= XOUT_MU
					) {
						cH = Math.min(AHEAD, toRel);
						cW = xoW;
						shotOn = true;
						const d0 = from(i);
						const keepU = cfg.closeKeep ?? CLOSE_KEEP;
						hustle[i] =
							keepU * hustle[i]! +
							Math.sqrt(1 - keepU * keepU) * hustleRng.normal();
						const u = normalCdf(hustle[i]!);
						const band = cfg.closeBand ?? CLOSE_BAND;
						cA = d0 + xOutBy(toRel, d0, u - band, cH);
						cB = d0 + xOutBy(toRel, d0, u + band, cH);
						cX = wayAt(shooter, t + cH, 0);
						cY = wayAt(shooter, t + cH, 1);
					}
				}
			});
			// WITH HIS MAN TO A HANDOFF (handUse.ts): as far off him 0.4 s on as
			// NBA men on one coming for it.
			apart(() => {
				if (
					cH === 0 &&
					handUse &&
					closeW > 0 &&
					!off[i] &&
					!flight &&
					holder >= 0 &&
					plan?.hand &&
					i === S.MU[t * 10 + plan.j] &&
					plan.c > t &&
					plan.c - t <= HAND_MAN_LEAD
				) {
					const d0 = manApart(t, i, plan.j);
					const keepU = cfg.closeKeep ?? CLOSE_KEEP;
					hustle[i] =
						keepU * hustle[i]! +
						Math.sqrt(1 - keepU * keepU) * hustleRng.normal();
					const u = normalCdf(hustle[i]!);
					const band = cfg.closeBand ?? CLOSE_BAND;
					const till = plan.c - t;
					cH = AHEAD;
					cW = closeW;
					// (Something new to him: not on with the move he was in.)
					shotOn = true;
					cA = Math.max(0, d0 + handManBy(till, d0, Math.max(0, u - band)));
					cB = Math.max(cA, d0 + handManBy(till, d0, Math.min(1, u + band)));
					cX = wayAt(plan.j, t + cH, 0);
					cY = wayAt(plan.j, t + cH, 1);
				}
			});
			// BACK TO HIS MAN BEFORE THE THROW (recover.ts): the man on the
			// one it goes to next, in the last 0.4 s before it is thrown, as
			// NBA men went back at theirs (or, one about to shoot a three off
			// it, came off him).
			const rcW = cfg.recoverW ?? closeW;
			apart(() => {
				if (
					rcW > 0 &&
					!off[i] &&
					i !== onShooter &&
					!flight &&
					holder >= 0 &&
					plan &&
					plan.j !== holder &&
					i === S.MU[t * 10 + plan.j]
				) {
					const hx = gen[(t * 10 + holder) * 2]!;
					const hy = gen[(t * 10 + holder) * 2 + 1]!;
					const dP = Math.hypot(plan.lx - hx, plan.ly - hy);
					const toThrow = plan.c - Math.max(flightFrames(dP), airLeast(dP)) - t;
					const shoots = plan.j === shooter && rel - plan.c <= NEXT_SHOOTS;
					// (One who goes up with it nearer in: closeouts.ts has him.)
					if (
						toThrow <= REC_FROM &&
						(!shoots ||
							closeClass(Math.hypot(S.spot[0] - RIM_X, S.spot[1] - RIM_Y)) ===
								0)
					) {
						const tx = gen[(t * 10 + plan.j) * 2]!;
						const ty = gen[(t * 10 + plan.j) * 2 + 1]!;
						const d0 = Math.hypot(x0 - tx, y0 - ty);
						if (!shotOn) {
							const keepU = cfg.closeKeep ?? CLOSE_KEEP;
							hustle[i] =
								keepU * hustle[i]! +
								Math.sqrt(1 - keepU * keepU) * hustleRng.normal();
						}
						const u = normalCdf(hustle[i]!);
						const band = cfg.closeBand ?? CLOSE_BAND;
						const cls = recKind(
							shoots,
							Math.hypot(tx - RIM_X, ty - RIM_Y),
							Math.hypot(hx - RIM_X, hy - RIM_Y),
						);
						// (Something new to him: not on with the move he was in.)
						shotOn = true;
						cH = AHEAD;
						cW = rcW;
						cA = Math.max(0, d0 + recBy(cls, toThrow, d0, u - band, cH));
						cB = Math.max(cA, d0 + recBy(cls, toThrow, d0, u + band, cH));
						cX = wayAt(plan.j, t + cH, 0);
						cY = wayAt(plan.j, t + cH, 1);
					}
				}
			});
			// ON THE MAN POSTING UP (postUp.ts): his man on his back as it is
			// thrown him, and between him and the rim, against him, as he works.
			apart(() => {
				if (
					off[i] ||
					postL <= 0 ||
					i === onShooter ||
					i !== S.MU[t * 10 + shooter] ||
					toRel <= POST_GOES ||
					!(
						posting(t) ||
						(flight?.to === shooter && rel - flight.c <= postL + OWN_SLACK) ||
						(postNext() && plan!.c - t <= POST_BACKED)
					)
				) {
					return;
				}
				postU = 0.9 * postU + POST_U_OFF * postRng.normal();
				const px = wayAt(shooter, t + AHEAD, 0);
				const py = wayAt(shooter, t + AHEAD, 1);
				const r = Math.max(0.1, Math.hypot(RIM_X - px, RIM_Y - py));
				const by = Math.min(0.8 * r, postMan(normalCdf(postU)));
				shotOn = false;
				cH = AHEAD;
				cW = POST_MAN_W;
				cX = px + ((RIM_X - px) / r) * by;
				cY = py + ((RIM_Y - py) / r) * by;
				cA = 0;
				// (No quicker to it than a man can.)
				cB = Math.max(
					POST_MAN_ABOUT,
					Math.hypot(cX - x0, cY - y0) - 0.4 * POST_MAN_TOP,
				);
			});
			// THE COVERAGE CALLED, PLAYED (coverage.ts): the screener's man in
			// his place in it - and, on a switch or a trap, the man who was on
			// the ball in his.
			let cvK = -1;
			if (coverOn && cH === 0 && !off[i] && holder >= 0 && !flight) {
				let at = -Infinity;
				for (let k = 0; k < 10; k++) {
					const c = covers[k];
					if (
						c &&
						c.u === holder &&
						(c.sd === i || (c.hd === i && c.cov + 5 < COVER_TAB.length)) &&
						c.at > at &&
						t >= c.at - COVER_FROM
					) {
						at = c.at;
						cvK = k;
					}
				}
			}
			apart(() => {
				if (cvK >= 0) {
					const c = covers[cvK]!;
					const role = c.sd === i ? 0 : 1;
					for (let q = 2 * role; q < 2 * role + 2; q++) {
						c.z[q] =
							COVER_KEEP * c.z[q]! +
							Math.sqrt(1 - COVER_KEEP * COVER_KEEP) * coverRng.normal();
					}
					const f = t + AHEAD;
					const pace = (m: number, a: 0 | 1) =>
						(wayAt(m, f, a) - wayAt(m, f - 2, a)) / 0.2;
					const own = cfg.coverOwn ?? COVER_OWN;
					coverPlace(
						coverXY,
						c.cov + 5 * role,
						c.set ? f - c.at : Math.min(AHEAD, f - c.at),
						wayAt(holder, f, 0),
						wayAt(holder, f, 1),
						pace(holder, 0),
						pace(holder, 1),
						wayAt(cvK, f, 0),
						wayAt(cvK, f, 1),
						pace(cvK, 0),
						pace(cvK, 1),
						RIM_X,
						RIM_Y,
						c.side,
						own * c.z[2 * role]!,
						own * c.z[2 * role + 1]!,
					);
					// (No faster there than nearly all of them went.)
					const dx = coverXY[0]! - x0;
					const dy = coverXY[1]! - y0;
					const go = Math.min(
						1,
						(COVER_PACE[role]! * AHEAD) /
							10 /
							Math.max(1e-6, Math.hypot(dx, dy)),
					);
					cH = AHEAD;
					cW = coverW;
					cX = x0 + dx * go;
					cY = y0 + dy * go;
					cA = 0;
					cB = COVER_NEAR;
				}
			});
			// THE MAN ON THE BALL (onBall.ts): not closing out on a shot, the
			// man on the one with it - or on the one it is flying to - as far
			// from him 0.4 s on as NBA men in his place were.
			const obW = cfg.onBallW ?? ON_BALL_W;
			// (And no further round him than they were: ON_BALL_ROUND.)
			const rnW = cfg.onBallRoundW ?? ON_BALL_ROUND_W;
			let rnOn = false;
			let rnX = 0;
			let rnY = 0;
			let rnCos = 1;
			let rnSin = 0;
			let flOn = false;
			let flCos = 1;
			let flSin = 0;
			let sdOn = false;
			let sdR = 0;
			let sdA = 0;
			let sdB = 0;
			const ob = holder >= 0 ? holder : flight ? flight.to : -1;
			apart(() => {
				if (
					cH === 0 &&
					obW > 0 &&
					!byOwn &&
					!off[i] &&
					ob >= 0 &&
					i === S.MU[t * 10 + ob]
				) {
					cH = AHEAD;
					cW = obW;
					const apart = (f: number) =>
						Math.hypot(
							gen[(f * 10 + i) * 2]! - gen[(f * 10 + ob) * 2]!,
							gen[(f * 10 + i) * 2 + 1]! - gen[(f * 10 + ob) * 2 + 1]!,
						);
					const d0 = apart(t);
					const vc = (apart(Math.max(0, t - 2)) - d0) / 0.2;
					const keepU = cfg.closeKeep ?? CLOSE_KEEP;
					hustle[i] =
						keepU * hustle[i]! +
						Math.sqrt(1 - keepU * keepU) * hustleRng.normal();
					const u = normalCdf(hustle[i]!);
					const band = cfg.onBallBand ?? cfg.closeBand ?? CLOSE_BAND;
					const obX = gen[(t * 10 + ob) * 2]!;
					const obY = gen[(t * 10 + ob) * 2 + 1]!;
					// (And for the tables that tell it: the corner.)
					const spotC = onBallSpot(
						Math.hypot(obX - RIM_X, obY - RIM_Y),
						cornerThree(obX, obY, RIM_X, RIM_Y),
					);
					const had = t - caughtAt < ON_BALL_HAD ? 0 : 1;
					if (holder < 0 && flight && (cfg.onBallAir ?? 1) > 0) {
						// (In the air to him: by when it lands, not his pace.)
						const sp = threeOff(flight) ? ON_BALL_SHOT : spotC;
						cA = d0 + onBallAir(sp, flight.c - t, d0, u - band);
						cB = d0 + onBallAir(sp, flight.c - t, d0, u + band);
					} else {
						cA = d0 + onBallBy(spotC, had, d0, vc, u - band);
						cB = d0 + onBallBy(spotC, had, d0, vc, u + band);
					}
					// (And at his own place among NBA men on the ball, as he has
					// been: kept out to it from nearer, or in to it from farther,
					// no quicker than they backed off or closed.)
					const pb = cfg.onBallPlace ?? ON_BALL_PLACE_BAND;
					if (holder >= 0 && pb > 0) {
						placeU[i] =
							ON_BALL_KEEP * placeU[i]! +
							Math.sqrt(1 - ON_BALL_KEEP * ON_BALL_KEEP) * placeRng.normal();
						const v = normalCdf(placeU[i]!);
						// (Nobody nearer the man with it: he is the one on him.)
						let on = (cfg.onBallOn ?? 1) > 0;
						for (let k = 0; on && k < 10; k++) {
							on =
								off[k]! ||
								k === i ||
								Math.hypot(
									gen[(t * 10 + k) * 2]! - obX,
									gen[(t * 10 + k) * 2 + 1]! - obY,
								) >= d0;
						}
						const held = t - caughtAt;
						const pA = onBallAt(spotC, held, Math.max(0, v - pb), on);
						const pB = onBallAt(spotC, held, Math.min(1, v + pb), on);
						if (cB < pA) {
							cA = cB = Math.max(
								cB,
								Math.min(pA, d0 + onBallBy(spotC, had, d0, vc, ON_BALL_PACE)),
							);
						} else if (cA > pB) {
							cA = cB = Math.min(
								cA,
								Math.max(
									pB,
									d0 + onBallBy(spotC, had, d0, vc, 1 - ON_BALL_PACE),
								),
							);
						} else {
							cA = Math.max(cA, pA);
							cB = Math.min(cB, pB);
						}
					}
					cX = wayAt(ob, t + cH, 0);
					cY = wayAt(ob, t + cH, 1);
					// (Round him: no further than his own draw among NBA men on
					// the ball, by how fast the man with it is going in - not
					// the man on a driver to the rim, whom beat.ts has.)
					// (A screen set on him in play: since when, at the tenth scored.)
					let scrTau = 0;
					let scrK = -1;
					if (holder >= 0) {
						for (let k = 0; k < 10; k++) {
							const tau = t + cH - setFrom[k]!;
							if (
								setFrom[k]! >= 0 &&
								setFor[k] === holder &&
								setOn[k] === i &&
								t < setTo[k]! &&
								tau > 0 &&
								tau <= ON_BALL_SCR_TAU.at(-1)! &&
								(scrTau === 0 || tau < scrTau)
							) {
								scrTau = tau;
								scrK = k;
							}
						}
					}
					if (
						holder >= 0 &&
						rnW > 0 &&
						!(beatM >= 0 && i === beatM) &&
						scrTau > 0
					) {
						// (The screen on him: round him between his draw less and
						// more ON_BALL_SCR_BAND among NBA men it was set on.)
						roundU[i] =
							ON_BALL_KEEP * roundU[i]! +
							Math.sqrt(1 - ON_BALL_KEEP * ON_BALL_KEEP) * roundRng.normal();
						const u = normalCdf(roundU[i]!);
						const b = cfg.onBallScrBand ?? ON_BALL_SCR_BAND;
						const toRad = (deg: number) =>
							(Math.min(180, Math.max(0, deg)) * Math.PI) / 180;
						const und = setUnder[scrK] === 1;
						const hi = toRad(onBallScr(scrTau, d0, Math.min(1, u + b), und));
						const lo = toRad(onBallScr(scrTau, d0, Math.max(0, u - b), und));
						rnOn = true;
						rnX = cX;
						rnY = cY;
						rnCos = Math.cos(hi);
						rnSin = Math.sin(hi);
						flOn = true;
						flCos = Math.cos(lo);
						flSin = Math.sin(lo);
					}
				}
			});
			// THE NEAREST GOES TO MEET HIM (meetRim.ts): the man with it coming in
			// at the rim and nobody on him, the defender nearest to him - his own
			// man or not - as near him 0.4 s on as NBA ones in his place came. And
			// once he is going up there, all five.
			const mrW = cfg.meetRimW ?? MEET_RIM_W;
			apart(() => {
				if (mrW <= 0 || off[i] || holder < 0 || i === onShooter) {
					return;
				}
				const up =
					holder === shooter &&
					toRel >= 1 &&
					toRel <= UP_RIM_FROM &&
					Math.hypot(S.spot[0] - RIM_X, S.spot[1] - RIM_Y) < UP_RIM_SHOT;
				const d0 = manApart(t, i, holder);
				const r = rimFrom(t, holder);
				const t2 = Math.max(0, t - 2);
				const vin = (rimFrom(t2, holder) - r) / 0.2;
				if (
					!up &&
					(cvK >= 0 ||
						r >= MEET_RIM_FROM ||
						vin < MEET_RIM_IN ||
						d0 < MEET_RIM_OFF)
				) {
					return;
				}
				let nearer = 0;
				let mine = -1;
				for (let j = 0; j < 10; j++) {
					if (!off[j] && j !== i && manApart(t, j, holder) < d0) {
						nearer++;
					} else if (off[j] && S.MU[t * 10 + j] === i) {
						mine = j;
					}
				}
				if (!up && nearer > 0) {
					return;
				}
				if (cH === 0 || cvK >= 0) {
					const keepU = cfg.closeKeep ?? CLOSE_KEEP;
					hustle[i] =
						keepU * hustle[i]! +
						Math.sqrt(1 - keepU * keepU) * hustleRng.normal();
				}
				cH = up ? Math.min(AHEAD, toRel) : AHEAD;
				const u = normalCdf(hustle[i]!);
				const band = cfg.closeBand ?? CLOSE_BAND;
				const vc = (manApart(t2, i, holder) - d0) / 0.2;
				const rd = rimFrom(t, i);
				const om = mine < 0 ? 16 : manApart(t, i, mine);
				const mr = mine < 0 ? 16 : rimFrom(t, mine);
				const by = (at: number) =>
					Math.max(
						0,
						d0 +
							(up
								? upRimBy(
										toRel,
										d0,
										vc,
										rd,
										r,
										vin,
										mine === holder,
										nearer,
										om,
										mr,
										at,
										cH,
									)
								: meetRimBy(d0, vc, rd, r, vin, mine === holder, at, cH)),
					);
				cW = mrW;
				cA = by(u - band);
				cB = by(u + band);
				cX = wayAt(holder, t + cH, 0);
				cY = wayAt(holder, t + cH, 1);
				// (Something new to him: off his own man, not on with the move he
				// was in.)
				shotOn = true;
			});
			// OVER IT OR UNDER IT (screenRoute.ts): the man a ball screen is
			// set on - or is coming for, from SCREEN_SIDE.lead tenths before it
			// is to be set - kept to his side of the screener while near him.
			const sdW = cfg.screenSideW ?? SCREEN_SIDE.w;
			apart(() => {
				if (!off[i] && holder >= 0 && sdW > 0 && cvK < 0 && !inOnIt) {
					let sk = -1;
					let und = false;
					let tau = 0;
					for (let k = 0; k < 10; k++) {
						if (
							setFrom[k]! >= 0 &&
							setFrom[k]! <= t &&
							t < setTo[k]! &&
							setFor[k] === holder &&
							setOn[k] === i
						) {
							sk = k;
							und = setUnder[k] === 1;
							tau = t - setFrom[k]!;
						}
					}
					for (const sc of [scrNext, scrHeld, scrOff]) {
						if (
							sk < 0 &&
							sc &&
							sc.u === holder &&
							sc.g === i &&
							t >= sc.at - SCREEN_SIDE.lead &&
							t < sc.end
						) {
							sk = sc.s;
							tau = t - sc.at;
							if (sc.under === undefined && sc.routeU !== undefined) {
								sc.under = routeOf(sc.routeU, holder, i, sk, t, tau);
							}
							und = sc.under === true;
						}
					}
					// (Or not planned: a mate off the ball coming up on him near the
					// man with it - over it or under it drawn as he comes, the
					// screen as far off in time as he is in feet, NBA defenders
					// meeting the screener about a foot a tenth, 5.5 ft off him 0.6
					// s before.)
					if (sk < 0) {
						const hx = gen[(t * 10 + holder) * 2]!;
						const hy = gen[(t * 10 + holder) * 2 + 1]!;
						let kd = SCREEN_SIDE.near;
						for (let k = 0; k < 10; k++) {
							if (!off[k] || k === holder) {
								continue;
							}
							const kx = gen[(t * 10 + k) * 2]!;
							const ky = gen[(t * 10 + k) * 2 + 1]!;
							const d = Math.hypot(kx - x0, ky - y0);
							if (d < kd && Math.hypot(kx - hx, ky - hy) < SCR_ON.near) {
								kd = d;
								sk = k;
							}
						}
						if (sk >= 0) {
							tau = -Math.round(kd);
							if (comeT[sk]! < t - SCREEN_SIDE.lead || comeFor[sk] !== holder) {
								comeU[sk] = routeOf(routeRng.next(), holder, i, sk, t, tau)
									? 1
									: 0;
								comeFor[sk] = holder;
							}
							comeT[sk] = t;
							und = comeU[sk] === 1;
						}
					}
					// (Gone under it already, he is done with it: the round of the
					// man with it has him - ON_BALL_SCR_UNDER.)
					let done = false;
					for (let f = Math.max(t0, t - tau - 3); und && f <= t; f++) {
						const kx = gen[(f * 10 + sk) * 2]!;
						const ky = gen[(f * 10 + sk) * 2 + 1]!;
						const gx = gen[(f * 10 + i) * 2]!;
						const gy = gen[(f * 10 + i) * 2 + 1]!;
						done ||=
							Math.hypot(kx - gx, ky - gy) < SCREEN_SIDE.near &&
							Math.hypot(RIM_X - kx, RIM_Y - ky) -
								Math.hypot(RIM_X - gx, RIM_Y - gy) >
								SCREEN_SIDE.under;
					}
					if (sk >= 0 && !done && tau <= SIDE_LAST) {
						const kx = gen[(t * 10 + sk) * 2]!;
						const ky = gen[(t * 10 + sk) * 2 + 1]!;
						const nx = wayAt(sk, t + AHEAD, 0);
						const ny = wayAt(sk, t + AHEAD, 1);
						if (
							Math.min(
								Math.hypot(kx - x0, ky - y0),
								Math.hypot(nx - x0, ny - y0),
							) < SCREEN_SIDE.near
						) {
							sideU[i] =
								SCREEN_SIDE.keep * sideU[i]! +
								Math.sqrt(1 - SCREEN_SIDE.keep * SCREEN_SIDE.keep) *
									sideRng.normal();
							const u = normalCdf(sideU[i]!);
							const b = SCREEN_SIDE.band;
							const d0 =
								Math.hypot(RIM_X - kx, RIM_Y - ky) -
								Math.hypot(RIM_X - x0, RIM_Y - y0);
							sdOn = true;
							sdR = Math.hypot(RIM_X - nx, RIM_Y - ny);
							sdA = sideNext(und, tau, d0, Math.max(0, u - b));
							sdB = sideNext(und, tau, d0, Math.min(1, u + b));
						}
					}
				}
			});
			const scr =
				(scrNext && scrNext.s === i && !scrNext.stays) ||
				(scrHeld && scrHeld.s === i) ||
				(scrOff && scrOff.s === i) ||
				(setFrom[i]! >= 0 && setFrom[i]! <= t && t < setTo[i]!);
			let hfOn = false;
			let hisIn = false;
			let hfX = 0;
			let hfY = 0;
			let hfR = 0;
			// IN BEHIND THE HELP (behindHelp.ts): his own defender gone to the
			// man with it, or the ball driven in, he is as much nearer the spot
			// beside the rim 0.4 s on as NBA mates in his place were.
			const inW = cfg.behindW ?? IN_W;
			// (Where the action plan has him goes by the board once his man
			// has left him for the ball: he goes in, as they did.)
			const helped = inNow[i]! >= 0 && inHelp(inNow[i]!) < IN_HELP.length;
			const planned = WPA[i]! <= t && t < WPD[i]!;
			let wayOff = false;
			// (THE PLACE HE IS LAID FOR THE SHOT, once the man who takes it has it:
			// laid with the room from him, and from each other, that NBA mates had
			// as it went up. So none of the room asked for him from here on holds
			// him farther off than that is, as a man with a catch to get to is let
			// get there: at the rate of MATE_REACH. Not let, he was kept off the
			// driver from by the rim: .63 mates laid within 8 ft of it for a shot
			// there, .19 of them there, NBA .56.)
			const toShot =
				off[i] && !plan && holder === shooter && i !== holder && keysAt === rel
					? (rel * 10 + i) * 2
					: -1;
			const letIn = (room: number, x: number, y: number): number =>
				toShot < 0
					? room
					: Math.min(
							room,
							Math.hypot(S.KXY[toShot]! - x, S.KXY[toShot + 1]! - y) +
								((i === inFirst ? FIRST_REACH : MATE_REACH) *
									Math.max(0, rel - t - AHEAD)) /
									10,
						);
			// IN AT THE RIM, ALL OF IT (cutRuns.ts): as likely to set off as NBA
			// mates placed and going as he is, his man where he is; and once he
			// has, on the way one of them went, till he is through with it -
			// thrown on, or up at the rim, whatever comes of the ball.
			// (The man who set the screen among them, from when it is set: one in
			// five of NBA ones was off within 0.4 s of it, one in seven of the
			// rest within the next.)
			let cutting = false;
			const setAt = setFrom[i]!;
			// (To screen for the man with it, who is off in before he is there: he
			// may go in ahead of him instead, as they did.)
			const freed =
				coming &&
				scrNext !== undefined &&
				scrNext.s === i &&
				scrNext.u === holder &&
				scrNext.at > t + AHEAD &&
				(setAt < 0 || t >= setTo[i]!) &&
				!setsNext(i, t);
			const slips =
				setAt >= 0 &&
				setAt <= t &&
				t < setTo[i]! &&
				setFor[i] === holder &&
				(!goal || dueAt - t > (cfg.slipDue ?? SLIP_DUE)) &&
				i !== holder &&
				!(scrNext && scrNext.s === i && scrNext.at > t) &&
				!(setsNext(i, t) && scrOff!.at > t);
			apart(() => {
				if (
					inW <= 0 ||
					cfg.cutRuns === 0 ||
					!off[i] ||
					i === holder ||
					(goal && !slips) ||
					(offOf[i] && offRuns) ||
					((scr || sdi !== 0) &&
						!rollIn &&
						!slips &&
						!freed &&
						!(cutOn[i] && scrNext?.s !== i && !setsNext(i, t)))
				) {
					cutOn[i] = undefined;
					return;
				}
				const P = { x: x0, y: y0 };
				const was = (Math.max(0, t - 2) * 10 + i) * 2;
				const vx = (x0 - gen[was]!) / 0.2;
				const vy = (y0 - gen[was + 1]!) / 0.2;
				let on = cutOn[i];
				// (A man has it to post up on his side of the floor: he clears it.)
				if (
					posting(t) &&
					t - caughtAt < POST_CLEAR_BY &&
					clearedAt[i] !== caughtAt
				) {
					clearedAt[i] = caughtAt;
					const at = wayAt(holder, t, 1);
					if (
						(y0 - RIM_Y) * (at >= RIM_Y ? 1 : -1) > -4 &&
						rimFrom(t, i) >= 8
					) {
						on = clearFrom(
							t,
							P,
							{ x: vx, y: vy },
							postingAt(t),
							rel - t,
							THE_RIM,
							cutRng.next(),
						);
					}
				}
				// (The man who set the screen, as soon as it is set: all of his way
				// off it, and how long he stays with it.)
				// (And again if that man turns out to go somewhere else with it.)
				const again =
					on !== undefined &&
					isOffScreen(on) &&
					setFor[i] === holder &&
					t - setAt < OUT_LATE &&
					Math.abs(ballOut - offOut[i]!) >= OUT_SEEN;
				if (
					(cfg.scrWayW ?? ROLL_W) > 0 &&
					((slips && offSeen[i] !== setAt) || again)
				) {
					offSeen[i] = setAt;
					offOut[i] = ballOut;
					const at = (j: number, f: number) => ({
						x: wayAt(j, f, 0),
						y: wayAt(j, f, 1),
					});
					const from = at(holder, Math.max(0, setAt - 2));
					const to = at(holder, setAt + 2);
					const way = offFrom(
						t,
						t - setAt,
						P,
						{ x: vx, y: vy },
						at(i, setAt),
						at(holder, setAt),
						{ x: (to.x - from.x) / 0.4, y: (to.y - from.y) / 0.4 },
						ballOut,
						(ahead) => ballThen(t + ahead),
						THE_RIM,
						cutRng.next(),
						goal && { x: goal[0], y: goal[1], due: dueAt - t },
					);
					if (way) {
						on = way;
					}
					if (way && slips) {
						setEnd[i] = Math.max(
							t,
							Math.min(setTo[i]!, setAt + way.stay, t + mayStand(t, i)),
						);
						setStay[i] = setEnd[i]! - setAt;
					}
				}
				// (By the man he screened for as he sets it: nothing to hold up for.)
				const his =
					holder >= 0 && !(slips && t < setAt + 8)
						? {
								x: wayAt(holder, t + AHEAD, 0),
								y: wayAt(holder, t + AHEAD, 1),
							}
						: undefined;
				let to = on && cutTo(on, t, AHEAD, P, THE_RIM, his);
				const r = rimFrom(t, i);
				if (
					to === "over" ||
					(to === "lost" && (r < CUT_FROM || offSeen[i] === setAt))
				) {
					on = undefined;
				} else if (
					(to === undefined || to === "lost") &&
					holder >= 0 &&
					r >= CUT_FROM &&
					(to === "lost" ||
						coming ||
						(inNow[i]! >= 0 && (!planned || helped || inDriven(inNow[i]!))))
				) {
					const hx = gen[(t * 10 + holder) * 2]!;
					const hy = gen[(t * 10 + holder) * 2 + 1]!;
					let go = to === "lost";
					if (!go) {
						const rx = x0 - RIM_X;
						const ry = y0 - RIM_Y;
						const bx = hx - RIM_X;
						const by = hy - RIM_Y;
						const round = Math.sign(bx * ry - by * rx) || 1;
						const rh = rimFrom(t, holder);
						const g = S.MU[t * 10 + i]!;
						// (He starts in of himself: an NBA man was on his way by then, or
						// was never on one - asked as the ball starting in is.)
						const vin = -(vx * rx + vy * ry) / r;
						const goes = vin >= GOES_IN;
						const first = cutSeen[i]! < 0 || (goes && cutGoes[i] === 0);
						cutGoes[i] = goes ? 1 : 0;
						const p = setsOff(
							{
								r,
								wa: (Math.atan2(Math.abs(ry), rx) * 180) / Math.PI,
								vin,
								vt: (round * (vy * rx - vx * ry)) / r,
								rh,
								hv: (rimFrom(t - 2, holder) - rh) / 0.2,
								rt: ballOut,
								left: rel - t,
								ang:
									(Math.abs(Math.atan2(bx * ry - by * rx, bx * rx + by * ry)) *
										180) /
									Math.PI,
								dh: Math.hypot(rx - bx, ry - by),
								do: manApart(t, g, i),
								db: manApart(t, g, holder),
								scr:
									setFrom[i]! >= 0 && setFor[i] === holder
										? t - setFrom[i]!
										: 99,
								oth: othersIn(t, i),
								end:
									toShot < 0
										? undefined
										: Math.hypot(
												S.KXY[toShot]! - RIM_X,
												S.KXY[toShot + 1]! - RIM_Y,
											),
							},
							first,
						);
						const each = first ? 1 : Math.min(1, (t - cutSeen[i]!) / CUT_EACH);
						go = cutRng.next() < 1 - pow(1 - p, each);
						cutSeen[i] = t;
					}
					on = go
						? cutFrom(
								t,
								P,
								{ x: vx, y: vy },
								(ahead) => ballThen(t + ahead),
								THE_RIM,
								cutRng.next(),
							)
						: undefined;
					to = on && cutTo(on, t, AHEAD, P, THE_RIM, his);
				}
				cutOn[i] = on;
				if (!on || typeof to !== "object") {
					return;
				}
				if (freed) {
					wentIn = i;
				}
				cutting = true;
				wayOff = planned;
				// (Off the screen he was holding: it is over.)
				if (slips && offSeen[i] !== setAt && t < setEnd[i]!) {
					setEnd[i] = t;
					setStay[i] = Math.min(setStay[i]!, t - setAt + ROLL_LEAD);
				}
				sdi = 0;
				sSet = false;
				sHip = false;
				wkOn = false;
				owW = 0;
				cX = to.x;
				cY = to.y;
				cH = AHEAD;
				cW = inW;
				cA = 0;
				cB = CUT_BAND;
				// (And off the man with it as they were: inRoom.)
				if (holder >= 0 && inNow[i]! >= 0) {
					const d = manApart(t, i, holder);
					hfOn = true;
					hfX = wayAt(holder, t + AHEAD, 0);
					hfY = wayAt(holder, t + AHEAD, 1);
					hfR = Math.min(
						IN_CAP,
						Math.max(
							0,
							d + inRoom(inNow[i]!, r, d, IN_CUT),
							roomInPost(t, i, d),
						),
					);
				}
			});
			// (Still coming up the floor: past where NBA mates were as they went in
			// behind the help or didn't, on his way to where he is going whatever
			// the ball does.)
			const comesUp = rimFrom(t, i) >= UP_FROM;
			// (Where he would be 0.4 s on, on the smoothest way to his key, and how
			// long he has to get there: what he does as the ball is driven goes
			// with it - told.)
			const keyT =
				oneWay && keyW > 0 && (cfg.toldW ?? 1) > 0 && S.TE[t]! > 0
					? Math.max(0.5, S.TE[t]! / 10)
					: 0;
			const keyOn = (k: 0 | 1): number => {
				const at = k === 0 ? x0 : y0;
				const v = ((at - gen[(Math.max(0, t - 2) * 10 + i) * 2 + k]!) / 2) * 10;
				return (
					v * 0.4 +
					(S.KXY[((t + S.TE[t]!) * 10 + i) * 2 + k]! - at - v * keyT) *
						smoothOn(keyT, 0.4)
				);
			};
			// ROUND THE RIM AS THE BALL COMES (roundRim.ts): a mate off the
			// ball goes as far round the rim in the next 0.4 s as his own draw
			// among NBA mates placed as he is to the man with it, going as he
			// goes - and not on over a line.
			const rdW = cfg.roundW ?? ROUND_W;
			let rdOn = false;
			let rdX = 0;
			let rdY = 0;
			let rdA = 0;
			let rdB = 0;
			// (Where it has him then, going in or out as he is.)
			let rdToX = 0;
			let rdToY = 0;
			apart(() => {
				if (
					rdW > 0 &&
					!cutting &&
					off[i] &&
					holder >= 0 &&
					i !== holder &&
					t >= 2 &&
					!goal &&
					sdi === 0 &&
					!(offOf[i] && offRuns) &&
					(!planned || helped) &&
					!scr &&
					rimFrom(t, i) >= ROUND_FROM &&
					rimFrom(t, holder) < IN_MOST
				) {
					const at = t * 20;
					const was = at - 40;
					const hx = gen[at + 2 * holder]! - RIM_X;
					const hy = gen[at + 2 * holder + 1]! - RIM_Y;
					const hr = Math.max(0.1, Math.hypot(hx, hy));
					const hvx = (hx + RIM_X - gen[was + 2 * holder]!) / 0.2;
					const hvy = (hy + RIM_Y - gen[was + 2 * holder + 1]!) / 0.2;
					const rx = x0 - RIM_X;
					const ry = y0 - RIM_Y;
					const r = Math.hypot(rx, ry);
					// (The side of the man with it he is on, and the way round
					// the rim off him there.)
					const side = hx * ry - hy * rx >= 0 ? 1 : -1;
					const ux = (-ry / r) * side;
					const uy = (rx / r) * side;
					const vx = (x0 - gen[was + 2 * i]!) / 0.2;
					const vy = (y0 - gen[was + 2 * i + 1]!) / 0.2;
					const vin = (rimFrom(t - 2, holder) - hr) / 0.2;
					const way = (side * (hx * hvy - hy * hvx)) / hr;
					const place = (side * Math.atan2(ry, rx) * 180) / Math.PI;
					const gap =
						(Math.atan2(side * (hx * ry - hy * rx), hx * rx + hy * ry) * 180) /
						Math.PI;
					const v = vx * ux + vy * uy;
					ringU[i] =
						IN_KEEP * ringU[i]! +
						Math.sqrt(1 - IN_KEEP * IN_KEEP) * ringRng.normal();
					const u = normalCdf(
						keyT > 0
							? told(
									ringU[i]!,
									keyOn(0) * ux +
										keyOn(1) * uy -
										roundBy(vin, way, place, gap, v, 0.5),
									keyT,
								)
							: ringU[i]!,
					);
					const most = lineRoom(x0, y0, ux, uy, LINE_IN);
					const least = -lineRoom(x0, y0, -ux, -uy, LINE_IN);
					const by = (q: number): number =>
						Math.min(
							most,
							Math.max(least, roundBy(vin, way, place, gap, v, q)),
						);
					rdOn = true;
					rdX = x0 + ROUND_OFF * ux;
					rdY = y0 + ROUND_OFF * uy;
					// (To it as his man leaves him or the ball is driven in; till
					// then to somewhere near it, his key saying where.)
					const band = inNow[i]! >= 0 && !comesUp ? ROUND_BAND : ROUND_LOOSE;
					rdA = ROUND_OFF - by(u + band);
					rdB = ROUND_OFF - by(u - band);
					const on = by(u);
					const out = (ROUND_GO * (vx * rx + vy * ry)) / r / r;
					rdToX = x0 + ux * on + rx * out;
					rdToY = y0 + uy * on + ry * out;
				}
			});
			apart(() => {
				if (
					cH === 0 &&
					inW > 0 &&
					inNow[i]! >= 0 &&
					!comesUp &&
					!goal &&
					sdi === 0 &&
					!(offOf[i] && offRuns) &&
					(!planned || helped || rollIn) &&
					(!scr || rollIn)
				) {
					wayOff = planned;
					const row = inNow[i]!;
					// (To the spot beside the rim, on the side he is on.)
					cX = RIM_X + IN_X;
					cY = inSideOf(t, y0);
					const r = Math.hypot(x0 - cX, y0 - cY);
					cH = AHEAD;
					cW = inW;
					// (How fast he is going in at it already.)
					const was = Math.max(0, t - 2) * 10 + i;
					const v =
						(Math.hypot(gen[was * 2]! - cX, gen[was * 2 + 1]! - cY) - r) / 0.2;
					behindU[i] =
						IN_KEEP * behindU[i]! +
						Math.sqrt(1 - IN_KEEP * IN_KEEP) * behindRng.normal();
					const ex = (cX - x0) / Math.max(r, 0.1);
					const ey = (cY - y0) / Math.max(r, 0.1);
					const u = normalCdf(
						keyT > 0
							? told(
									behindU[i]!,
									-keyOn(0) * ex - keyOn(1) * ey - inBy(row, r, v, 0.5),
									keyT,
								)
							: behindU[i]!,
					);
					// (Stepping out from it, no farther than the lines.)
					const most = r + lineRoom(x0, y0, -ex, -ey, LINE_IN);
					cA = Math.min(most, r + inBy(row, r, v, u - IN_BAND));
					cB = Math.min(most, r + inBy(row, r, v, u + IN_BAND));
					const hx = x0 - gen[(t * 10 + holder) * 2]!;
					const hy = y0 - gen[(t * 10 + holder) * 2 + 1]!;
					const d = Math.hypot(hx, hy);
					// (In a straight line, unless he has the man with it to get
					// round: across it only as his pace has him, as NBA men on
					// their way in went. Farther out, round the rim as the ball has
					// him go: above.)
					if (!rdOn && rdW > 0 && r > 0.1 && d > IN_PASS) {
						const side = (RIM_Y - y0) * ex - (RIM_X - x0) * ey >= 0 ? 1 : -1;
						const ux = -ey * side;
						const uy = ex * side;
						const va =
							((x0 - gen[was * 2]!) * ux + (y0 - gen[was * 2 + 1]!) * uy) / 0.2;
						ringU[i] =
							IN_KEEP * ringU[i]! +
							Math.sqrt(1 - IN_KEEP * IN_KEEP) * ringRng.normal();
						const over = Math.min(
							lineRoom(x0, y0, ux, uy, LINE_IN),
							Math.max(
								-lineRoom(x0, y0, -ux, -uy, LINE_IN),
								IN_ACROSS * va +
									IN_STEER * (r - (cA + cB) / 2) +
									IN_OFF *
										(keyT > 0
											? told(
													ringU[i]!,
													keyOn(0) * ux +
														keyOn(1) * uy -
														IN_ACROSS * va -
														IN_STEER * (r - (cA + cB) / 2),
													keyT,
												)
											: ringU[i]!),
							),
						);
						rdOn = true;
						rdX = x0 + ROUND_OFF * ux;
						rdY = y0 + ROUND_OFF * uy;
						rdA = ROUND_OFF - over - IN_LINE;
						rdB = ROUND_OFF - over + IN_LINE;
					}
					// (And he keeps the room off the man with it that NBA mates cutting
					// in did, letting him come: inRoom.)
					hfOn = true;
					hfX = wayAt(holder, t + AHEAD, 0);
					hfY = wayAt(holder, t + AHEAD, 1);
					hfR = letIn(
						Math.min(
							IN_CAP,
							Math.max(
								0,
								d + inRoom(row, rimFrom(t, i), d, inShare(i)),
								roomInPost(t, i, d),
							),
						),
						hfX,
						hfY,
					);
				}
			});
			// ROOM FOR THE MAN WITH IT (mateRoom.ts): a mate off the ball no
			// nearer him - or the man a pass is flying to - 0.4 s on than his
			// own share of NBA mates who stood as far from him were. Not one in
			// a screen; one with a catch or his shot to get to still gets there.
			const mtW = cfg.mateW ?? MATE_W;
			let mateOn = false;
			const mx = holder >= 0 ? holder : flight ? flight.to : -1;
			apart(() => {
				if (cH === 0 && mtW > 0 && off[i] && mx >= 0 && i !== mx && !scr) {
					const hx = gen[(t * 10 + mx) * 2]!;
					const hy = gen[(t * 10 + mx) * 2 + 1]!;
					const hr = Math.hypot(hx - RIM_X, hy - RIM_Y);
					const posts = mx === holder && backedUp(t);
					if (hr >= (posts ? POST_IN : MATE_RIM[0]!) && hr < MATE_RIM.at(-1)!) {
						const keepU = cfg.closeKeep ?? CLOSE_KEEP;
						mateU[i] =
							keepU * mateU[i]! +
							Math.sqrt(1 - keepU * keepU) * mateRng.normal();
						const b = Math.max(0, t - 2) * 10 + mx;
						const hx2 = gen[b * 2]!;
						const hy2 = gen[b * 2 + 1]!;
						let toThrow = Infinity;
						if (plan && i === plan.j && !flight) {
							const dP = Math.hypot(plan.lx - hx, plan.ly - hy);
							toThrow = Math.max(
								0,
								plan.c - Math.max(flightFrames(dP), airLeast(dP)) - t,
							);
						}
						const d0 = Math.hypot(x0 - hx, y0 - hy);
						cX = wayAt(mx, t + AHEAD, 0);
						cY = wayAt(mx, t + AHEAD, 1);
						let fl = Math.min(
							MATE_CAP[mateClass(hr)]!,
							roomFloor(
								roomWho(
									posts
										? 0
										: helpPace(
												(Math.hypot(hx2 - RIM_X, hy2 - RIM_Y) - hr) / 0.2,
												Math.hypot(hx - hx2, hy - hy2) / 0.2,
											),
									toThrow,
									holder < 0,
									flight?.from === i,
								),
								mateClass(hr),
								d0,
								normalCdf(mateU[i]! + MATE_UP),
							),
						);
						// (No quicker about than NBA mates went: ROOM_TURN.)
						const w = Math.max(0, t - 2) * 10 + i;
						fl = Math.min(
							fl,
							d0 +
								roomTurn(
									(d0 - Math.hypot(gen[w * 2]! - hx2, gen[w * 2 + 1]! - hy2)) /
										0.2,
								),
						);
						if (goal) {
							fl = Math.min(
								fl,
								Math.hypot(goal[0] - cX, goal[1] - cY) +
									(MATE_REACH * Math.max(0, dueAt - t - AHEAD)) / 10,
							);
						}
						fl = letIn(fl, cX, cY);
						// (Nor sent round the rim from him: roundRim.ts.)
						if (rdOn) {
							fl = Math.min(fl, Math.hypot(rdToX - cX, rdToY - cY));
						}
						// (Only if he could be inside it by then.)
						if (d0 < fl + cfg.vmax * 0.4) {
							mateOn = true;
							cH = AHEAD;
							cW = mtW;
							cA = fl;
							cB = Infinity;
						}
					}
				}
			});
			// ONE AT A TIME ROUND HIM (oneNear.ts): and with another mate by him,
			// whatever else he is at, as his own share of NBA mates were then.
			const onW = cfg.oneW ?? ONE_W;
			apart(() => {
				if (
					onW <= 0 ||
					!off[i] ||
					holder < 0 ||
					i === holder ||
					scr ||
					posting(t) ||
					(hfOn && inNow[i]! < 0) ||
					(plan && i === plan.j && plan.c - t < (cfg.oneNext ?? 15))
				) {
					return;
				}
				const hr = rimFrom(t, holder);
				const d0 = manApart(t, i, holder);
				if (hr < ONE_RIM[0]! || hr >= ONE_RIM[1]! || d0 >= ONE_FAR) {
					return;
				}
				let by = Infinity;
				let one = -1;
				for (let j = 0; j < 10; j++) {
					if (
						off[j] &&
						j !== i &&
						j !== holder &&
						manApart(t, j, holder) < by
					) {
						by = manApart(t, j, holder);
						one = j;
					}
				}
				if (by >= ONE_BY) {
					return;
				}
				if (!mateOn) {
					const keepU = cfg.closeKeep ?? CLOSE_KEEP;
					mateU[i] =
						keepU * mateU[i]! + Math.sqrt(1 - keepU * keepU) * mateRng.normal();
				}
				const b = Math.max(0, t - 2);
				const px = wayAt(holder, t + AHEAD, 0);
				const py = wayAt(holder, t + AHEAD, 1);
				const pace = helpPace(
					(rimFrom(b, holder) - hr) / 0.2,
					Math.hypot(
						gen[(t * 10 + holder) * 2]! - gen[(b * 10 + holder) * 2]!,
						gen[(t * 10 + holder) * 2 + 1]! - gen[(b * 10 + holder) * 2 + 1]!,
					) / 0.2,
				);
				let fl = Math.min(
					oneFloor(pace, by, d0, normalCdf(mateU[i]! + ONE_UP)),
					d0 + roomTurn((d0 - manApart(b, i, holder)) / 0.2),
				);
				if (goal) {
					fl = Math.min(
						fl,
						Math.hypot(goal[0] - px, goal[1] - py) +
							(MATE_REACH * Math.max(0, dueAt - t - AHEAD)) / 10,
					);
				}
				if (hr < ONE_LET || i === inFirst) {
					fl = letIn(fl, px, py);
				}
				if (d0 >= fl + cfg.vmax * 0.4) {
					return;
				}
				// (And the more so by a man on his way in or off a screen: ONE_GIVES.)
				const gives =
					!cutting && (cutOn[one] || one === inFirst) ? ONE_GIVES : 1;
				// (Eased in as the other one comes: all at once it jerked him.)
				const near = Math.min(1, (ONE_BY - by) / ONE_EASE);
				if (mateOn) {
					cA += near * Math.max(0, fl - cA);
					cW *= gives;
				} else if (cH === 0) {
					mateOn = true;
					cH = AHEAD;
					cW = onW * near * gives;
					cX = px;
					cY = py;
					cA = fl;
					cB = Infinity;
				} else if (hfOn) {
					hfR = Math.max(hfR, fl);
				} else {
					hfOn = true;
					hfX = px;
					hfY = py;
					hfR = fl;
				}
			});
			// HE SEES IT COMING (seeComing.ts): on his way to where he and another
			// of them will be by the ball, or by its next catch as it is caught, he
			// eases off now.
			apart(() => {
				if (
					(cfg.seeW ?? SEE_W) <= 0 ||
					!off[i] ||
					i === holder ||
					scr ||
					goal ||
					cutOn[i] ||
					(cH !== 0 && !mateOn) ||
					(holder >= 0 && posting(t))
				) {
					return;
				}
				const was = Math.max(0, t - 2);
				// (Where man m is `on` tenths on, going as he is.)
				const goes = (m: number, on: number, c: 0 | 1): number => {
					const a = gen[(t * 10 + m) * 2 + c]!;
					return a + ((a - gen[(was * 10 + m) * 2 + c]!) / 2) * on;
				};
				const offAt = (x: number, y: number, m: number, on: number) =>
					Math.hypot(goes(m, on, 0) - x, goes(m, on, 1) - y);
				// (How much farther off x, y, where man `who` has it then.)
				const room = (who: number, on: number, x: number, y: number) => {
					if (Math.hypot(x - RIM_X, y - RIM_Y) < SEE_RIM) {
						return 0;
					}
					const mine = offAt(x, y, i, on);
					if (mine >= SEE_NEAR) {
						return 0;
					}
					let most = 0;
					for (let j = 0; j < 10 && most === 0; j++) {
						if (off[j] && j !== i && j !== who) {
							const comes =
								scrNext?.s === j &&
								!scrNext.stays &&
								scrNext.u === who &&
								scrNext.at - t <= on + SEE_SCREEN;
							most = seeRoom(
								mine,
								comes ? 0 : offAt(x, y, j, on),
								comes || j === holder || inScreen(j, t) || !!cutOn[j],
								on,
								AHEAD,
							);
						}
					}
					return most;
				};
				let more = 0;
				let px = 0;
				let py = 0;
				if (
					holder >= 0 &&
					rimFrom(t, holder) < ONE_RIM[1]! &&
					!(plan && i === plan.j && plan.c - t < SEE_NEXT)
				) {
					more = room(
						holder,
						SEE_ON,
						goes(holder, SEE_ON, 0),
						goes(holder, SEE_ON, 1),
					);
					px = wayAt(holder, t + AHEAD, 0);
					py = wayAt(holder, t + AHEAD, 1);
				}
				if (
					plan &&
					i !== plan.j &&
					plan.c > t &&
					plan.c - t <= SEE_CATCH &&
					plan.lx - RIM_X < ONE_RIM[1]!
				) {
					const m = room(plan.j, plan.c - t, plan.lx, plan.ly);
					if (m > more) {
						more = m;
						px = plan.lx;
						py = plan.ly;
					}
				}
				if (more <= 0) {
					return;
				}
				// (Of this and his room now, the one that asks more of him.)
				const on = (x: number, y: number) => offAt(x, y, i, AHEAD);
				const w = cfg.seeW ?? SEE_W;
				if (!mateOn || more > cA - on(cX, cY)) {
					cX = px;
					cY = py;
					cA = on(px, py) + more;
					cB = cA + SEE_BAND;
				}
				cW = mateOn ? Math.max(cW, w) : w;
				mateOn = true;
				cH = AHEAD;
			});
			// ROOM WHERE IT IS GOING (clearOut.ts): nor any nearer the place it
			// is to be caught next than his own share of NBA mates who stood as
			// far from that, that long before. Of the two, the one he would
			// otherwise come farther inside.
			const clW = cfg.clearW ?? CLEAR_W;
			let clearOn = false;
			apart(() => {
				if (
					clW <= 0 ||
					!off[i] ||
					!plan ||
					(flight && (i === flight.from || plan.j !== flight.to)) ||
					i === holder ||
					i === plan.j
				) {
					return;
				}
				const soon = plan.c - t;
				const px = plan.lx;
				const py = plan.ly;
				const pr = Math.hypot(px - RIM_X, py - RIM_Y);
				const d0 = Math.hypot(x0 - px, y0 - py);
				// (All the more for one who keeps it down there - and then a man
				// with a screen to set does too.)
				const more =
					plan.j === shooter && !plan.early
						? clearMore(pr, rel - plan.c, d0)
						: 0;
				if (
					(scr && more <= 0) ||
					soon < CLEAR_FIRST ||
					soon > CLEAR_LAST ||
					pr < CLEAR_RIM[0]! ||
					pr >= CLEAR_RIM.at(-1)! ||
					d0 >= CLEAR_FAR
				) {
					return;
				}
				clearU[i] =
					CLEAR_KEEP * clearU[i]! +
					Math.sqrt(1 - CLEAR_KEEP * CLEAR_KEEP) * clearRng.normal();
				const w = Math.max(0, t - 2) * 10 + i;
				const wx = gen[w * 2]!;
				const wy = gen[w * 2 + 1]!;
				// (Farther round the rim than the man with it has him go
				// (roundRim.ts), too: NBA mates did.)
				let fl = clearFloor(
					soon,
					d0,
					(d0 - Math.hypot(wx - px, wy - py)) / 0.2,
					normalCdf(clearU[i]! + more),
				);
				if (goal) {
					fl = Math.min(
						fl,
						Math.hypot(goal[0] - px, goal[1] - py) +
							(MATE_REACH * Math.max(0, dueAt - t - AHEAD)) / 10,
					);
				}
				const gx = x0 + (x0 - wx) * (AHEAD / 2);
				const gy = y0 + (y0 - wy) * (AHEAD / 2);
				const inside = fl - Math.hypot(gx - px, gy - py);
				// (Nor in behind the help, by where it is to be caught.)
				const back = Math.hypot(x0 - cX, y0 - cY);
				const on = (cA + cB) / 2 / Math.max(back, 0.1);
				const shut =
					cH > 0 &&
					!mateOn &&
					!cutting &&
					inNow[i]! >= 0 &&
					Math.hypot(cX + (x0 - cX) * on - px, cY + (y0 - cY) * on - py) < fl;
				if (
					cH === 0 ||
					shut ||
					(mateOn && inside > cA - Math.hypot(gx - cX, gy - cY))
				) {
					if (d0 < fl + cfg.vmax * 0.4) {
						cH = AHEAD;
						cW = clW;
						cX = px;
						cY = py;
						cA = fl;
						cB = Infinity;
					}
				} else if (
					!mateOn &&
					inside > 0 &&
					(!hfOn || inside > hfR - Math.hypot(gx - hfX, gy - hfY))
				) {
					clearOn = true;
					hfOn = true;
					hfX = px;
					hfY = py;
					hfR = fl;
				}
			});
			// ROOM OFF THE BALL (offRoom.ts): no nearer a mate who hasn't it
			// either than the draw for the two of them among NBA pairs - not in
			// a screen together, called or on; of them all, the one he would
			// otherwise come farthest inside.
			const orW = cfg.offRoomW ?? OFF_ROOM_W;
			let roomOn = false;
			apart(() => {
				if (
					!hfOn &&
					orW > 0 &&
					off[i] &&
					mx >= 0 &&
					i !== mx &&
					inNow[i]! < 0 &&
					!scr &&
					t >= 2
				) {
					const at = t * 20;
					const was = at - 40;
					const gx = x0 + (x0 - gen[was + 2 * i]!) * (AHEAD / 2);
					const gy = y0 + (y0 - gen[was + 2 * i + 1]!) * (AHEAD / 2);
					let most = 0;
					for (let j = 0; j < 10; j++) {
						if (
							!off[j] ||
							j === i ||
							j === mx ||
							inNow[j]! >= 0 ||
							offOf[i]?.sc.s === j ||
							offOf[j]?.sc.s === i
						) {
							continue;
						}
						const d = Math.hypot(
							x0 - gen[at + 2 * j]!,
							y0 - gen[at + 2 * j + 1]!,
						);
						if (d >= OFF_ROOM_FAR) {
							continue;
						}
						const pair = Math.min(i, j) * 10 + Math.max(i, j);
						if (roomAt[pair] !== t) {
							const keepU = cfg.closeKeep ?? CLOSE_KEEP;
							roomU[pair] =
								keepU * roomU[pair]! +
								Math.sqrt(1 - keepU * keepU) * roomRng.normal();
							roomAt[pair] = t;
						}
						const opens =
							(d -
								Math.hypot(
									gen[was + 2 * i]! - gen[was + 2 * j]!,
									gen[was + 2 * i + 1]! - gen[was + 2 * j + 1]!,
								)) /
							0.2;
						const jx = wayAt(j, t + AHEAD, 0);
						const jy = wayAt(j, t + AHEAD, 1);
						let fl = offRoom(d, opens, normalCdf(roomU[pair]!));
						if (goal) {
							fl = Math.min(
								fl,
								Math.hypot(goal[0] - jx, goal[1] - jy) +
									(MATE_REACH * Math.max(0, dueAt - t - AHEAD)) / 10,
							);
						}
						fl = letIn(fl, jx, jy);
						const inside = fl - Math.hypot(gx - jx, gy - jy);
						if (inside > most) {
							most = inside;
							roomOn = true;
							hfOn = true;
							hfX = jx;
							hfY = jy;
							hfR = fl;
						}
					}
				}
			});
			// THE ROTATION BEHIND THE HELP (rotate.ts): a man whose own
			// defender has gone to help is taken by the nearest other one
			// (not his, not the man on the ball) as NBA defenders in his
			// place took him.
			const rtW = cfg.rotateW ?? HELP_W;
			let rotating = false;
			apart(() => {
				if (cH === 0 && rtW > 0 && !off[i] && holder >= 0 && !flight) {
					const onB = S.MU[t * 10 + holder]!;
					let open = -1;
					let openD = Infinity;
					if (i !== onB && rimFrom(t, holder) < HELP_RIM.at(-1)!) {
						for (let o = 0; o < 10; o++) {
							if (!off[o] || o === holder) {
								continue;
							}
							const m = S.MU[t * 10 + o]!;
							if (
								m === i ||
								m === onB ||
								manApart(t, m, holder) >= ROT_HELP ||
								manApart(t, m, o) < ROT_OPEN
							) {
								continue;
							}
							// (He is the nearest of the rest to him.)
							const d = manApart(t, i, o);
							let nearest = true;
							for (let j = 0; j < 10; j++) {
								if (
									!off[j] &&
									j !== i &&
									j !== m &&
									j !== onB &&
									manApart(t, j, o) < d
								) {
									nearest = false;
									break;
								}
							}
							if (nearest && d < openD) {
								open = o;
								openD = d;
							}
						}
					}
					if (open >= 0) {
						rotU[i] =
							ROT_KEEP * rotU[i]! +
							Math.sqrt(1 - ROT_KEEP * ROT_KEEP) * rotRng.normal();
						const u = normalCdf(rotU[i]!);
						const band = cfg.helpBand ?? HELP_BAND;
						// (His own man: whom the matchup has him on.)
						let own = -1;
						for (let o = 0; o < 10; o++) {
							if (off[o] && S.MU[t * 10 + o] === i) {
								own = o;
							}
						}
						const oFt = own >= 0 ? manApart(t, i, own) : Infinity;
						const rFt = rimFrom(t, open);
						cH = AHEAD;
						cW = rtW;
						cA = Math.max(
							0,
							openD + rotBy(oFt, rFt, openD, Math.max(0, u - band), cH),
						);
						cB = Math.max(
							cA,
							openD + rotBy(oFt, rFt, openD, Math.min(1, u + band), cH),
						);
						cX = wayAt(open, t + cH, 0);
						cY = wayAt(open, t + cH, 1);
						rotating = true;
					}
				}
			});
			// HELP STAYS HOME (helpRoom.ts): a defender off the ball no nearer
			// the man with it 0.4 s on than his own share of NBA help were,
			// for how far his own man is from him and whether the man with it
			// is still, on the move or coming in - till he goes up in close.
			// (One rotating too: at the man left open, that far off the ball.)
			const hpW = cfg.helpW ?? HELP_W;
			apart(() => {
				if (
					(cH === 0 || rotating) &&
					hpW > 0 &&
					!off[i] &&
					holder >= 0 &&
					i !== S.MU[t * 10 + holder] &&
					!(
						holder === shooter &&
						toRel <= (posting(t) ? POST_GOES : HELP_SHOT) &&
						Math.hypot(S.spot[0] - RIM_X, S.spot[1] - RIM_Y) < HELP_SHOT_R
					)
				) {
					const hx = gen[(t * 10 + holder) * 2]!;
					const hy = gen[(t * 10 + holder) * 2 + 1]!;
					const hr = Math.hypot(hx - RIM_X, hy - RIM_Y);
					const posts = backedUp(t);
					if (hr >= (posts ? POST_IN : HELP_RIM[0]!) && hr < HELP_RIM.at(-1)!) {
						const keepU = cfg.closeKeep ?? CLOSE_KEEP;
						helpU[i] =
							keepU * helpU[i]! +
							Math.sqrt(1 - keepU * keepU) * helpRng.normal();
						const m = S.MU[t * 10 + i]!;
						const hx2 = gen[(Math.max(0, t - 2) * 10 + holder) * 2]!;
						const hy2 = gen[(Math.max(0, t - 2) * 10 + holder) * 2 + 1]!;
						const vin = (Math.hypot(hx2 - RIM_X, hy2 - RIM_Y) - hr) / 0.2;
						// (Still, on the move or coming in at the rim.)
						const pace = posts
							? 0
							: helpPace(vin, Math.hypot(hx - hx2, hy - hy2) / 0.2);
						const mFrom = Math.hypot(
							gen[(t * 10 + m) * 2]! - hx,
							gen[(t * 10 + m) * 2 + 1]! - hy,
						);
						// (By who the ball goes to next: his own man, and when it
						// is to be thrown him.)
						const w = helpWho(throwTo(m, t));
						const own = normalCdf(helpU[i]!);
						const u = posts ? postHelp(own, hr) : own;
						const band = cfg.helpBand ?? HELP_BAND;
						const cls = helpClass(hr);
						const bx = wayAt(holder, t + AHEAD, 0);
						const by = wayAt(holder, t + AHEAD, 1);
						// (From where he is (helpMove): as far from where the man
						// with it will be as he would be if he stood, and how fast
						// he has been going off him - coming in, less than 0.)
						const stand = Math.hypot(x0 - bx, y0 - by);
						const t2 = Math.max(0, t - 2);
						const goOut =
							t - t2 < 1
								? 0
								: (Math.hypot(x0 - hx, y0 - hy) -
										Math.hypot(
											gen[(t2 * 10 + i) * 2]! - hx,
											gen[(t2 * 10 + i) * 2 + 1]! - hy,
										)) /
									((t - t2) / 10);
						const z = helpRank(w, cls, pace, mFrom, stand);
						// (No nearer him than his own place among NBA help in his
						// place - and from nearer, back out to it no faster than
						// NBA help so placed backed off.)
						const fl = helpAt(w, cls, pace, mFrom, Math.max(0, u - band));
						const back = Math.min(
							fl,
							stand + helpMove(w, cls, pace, z, goOut, HELP_PACE),
						);
						if (rotating) {
							hfOn = true;
							hfX = bx;
							hfY = by;
							hfR = back;
						} else {
							cH = AHEAD;
							cW = hpW;
							cX = bx;
							cY = by;
							cA = Math.max(
								0,
								stand + helpMove(w, cls, pace, z, goOut, Math.max(0, u - band)),
							);
							cB = Math.max(
								cA,
								stand + helpMove(w, cls, pace, z, goOut, Math.min(1, u + band)),
							);
							if (cB < fl) {
								cA = cB = Math.max(cB, back);
							} else {
								cA = Math.max(cA, fl);
							}
						}
					}
				}
			});
			// (On the shooter, and the pass he shoots off near enough to come,
			// whoever has it till then: off him for it before the ball plan has
			// got to it - nextOff.ts.)
			const shotDue = rel - offPass - NEXT_AIR;
			const toLast =
				offPass > 0 &&
				holder >= 0 &&
				holder !== shooter &&
				plan?.j !== shooter &&
				i === S.MU[t * 10 + shooter]! &&
				shotDue > t &&
				shotDue - t <= NEXT_TO.at(-1)!;
			// HIS PLACE OFF THE BALL (place.ts): a defender on a man without it
			// no farther out of his place between his man, the ball and the rim
			// 0.4 s on than his own share of NBA defenders were - not one with
			// another man to go to (a shot, the open man of a rotation), nor
			// one going back to his own for the pass to him, nor one in a
			// screen's coverage (his place is there).
			const plW = cfg.placeW ?? PLACE_W;
			let plOn = false;
			let plX = 0;
			let plY = 0;
			let plR = 0;
			// (How hard, for a man on offense.)
			let plOffW = 0;
			// HOW DEEP OFF IT (depth.ts): the mover's lean toward the rim taken
			// out of him (and, the ball coming in at it, put back).
			let dpX = 0;
			let dpY = 0;
			apart(() => {
				if (
					plW > 0 &&
					!off[i] &&
					holder >= 0 &&
					!shotOn &&
					!rotating &&
					cvK < 0 &&
					i !== S.MU[t * 10 + holder]
				) {
					const own = S.MU[t * 10 + i]!;
					if (own >= 0 && own !== holder) {
						outU[i] =
							PLACE_KEEP * outU[i]! +
							Math.sqrt(1 - PLACE_KEEP * PLACE_KEEP) * outRng.normal();
						const px = gen[(t * 10 + own) * 2]! - RIM_X;
						const py = gen[(t * 10 + own) * 2 + 1]! - RIM_Y;
						const bx = gen[(t * 10 + holder) * 2]! - RIM_X;
						const by = gen[(t * 10 + holder) * 2 + 1]! - RIM_Y;
						const row = placeRow(px, py, bx, by);
						const a = row[0]! / 100;
						const b = row[1]! / 100;
						const now = Math.hypot(
							x0 - RIM_X - a * px - b * bx,
							y0 - RIM_Y - a * py - b * by,
						);
						plOn = true;
						plX =
							(1 - a - b) * RIM_X +
							a * wayAt(own, t + AHEAD, 0) +
							b * wayAt(holder, t + AHEAD, 0);
						plY =
							(1 - a - b) * RIM_Y +
							a * wayAt(own, t + AHEAD, 1) +
							b * wayAt(holder, t + AHEAD, 1);
						// (Farther out of it when his man is the one it goes to next:
						// the ball went where the help had come from.)
						plR = Math.max(
							nextPlace(
								toLast ||
									(own === shooter && !!plan && rel - plan.c <= NEXT_SHOOTS),
								toLast ? shotDue - t : throwTo(own, t),
							) *
								placeOut(
									row,
									normalCdf(outU[i]!) + (cfg.placeBand ?? PLACE_BAND),
								),
							placeBack(now),
						);
						const rB = Math.hypot(bx, by);
						const rK = Math.hypot(x0 - RIM_X, y0 - RIM_Y);
						const h2 = (Math.max(0, t - 2) * 10 + holder) * 2;
						const tilt =
							(own === shooter ? 0 : (cfg.readW ?? 1) * readTilt(rel - t, rB)) +
							(cfg.depthW ?? 1) *
								depthTilt(
									(Math.hypot(gen[h2]! - RIM_X, gen[h2 + 1]! - RIM_Y) - rB) /
										0.2,
									rB,
									rK,
									Math.hypot(px, py),
									manApart(t, own, holder),
									cfg.depthTilt,
									cfg.depthLow,
								);
						if (tilt !== 0 && rK > 1) {
							// (Toward the rim from where he stands, in his own frame.)
							const ux = ((RIM_X - x0) / rK) * tilt;
							const uy = ((RIM_Y - y0) / rK) * tilt;
							dpX = ux * c + uy * s;
							dpY = uy * c - ux * s;
						}
					}
				}
			});
			// ALONG WITH HIS MAN (withHim.ts): off the ball, where his man is off
			// to, as he goes. (Not with a pass on its way to that man, nor in a
			// rotation or a screen's coverage: another place to be.)
			apart(() => {
				const own = S.MU[t * 10 + i]!;
				if (
					!off[i] &&
					own >= 0 &&
					own !== holder &&
					own !== flight?.to &&
					!rotating &&
					cvK < 0
				) {
					const mx = gen[(t * 10 + own) * 2]!;
					const my = gen[(t * 10 + own) * 2 + 1]!;
					const was = ((t - 1) * 10 + i) * 2;
					const [wx, wy] = withHim(
						mx - x0,
						my - y0,
						wayAt(own, t + AHEAD, 0) - mx,
						wayAt(own, t + AHEAD, 1) - my,
						t > 0 ? (x0 - gen[was]!) * AHEAD : 0,
						t > 0 ? (y0 - gen[was + 1]!) * AHEAD : 0,
						cfg.withHim,
					);
					dpX -= wx * c + wy * s;
					dpY -= wy * c - wx * s;
				}
			});
			// BOTH SIDES OF THE FLOOR KEPT (balance.ts): the offense, by how many of
			// his mates are on each, or on their way there. (Not a man on his way in at
			// the rim: that is an NBA man's own, all of it. Nor round a man posting
			// up: his side is cleared for him.)
			apart(() => {
				if (
					off[i] &&
					!cutting &&
					(postL <= 0 || postAcross(t, plan?.c) === undefined)
				) {
					const lean =
						SIDE_LEAN * sidesLean(y0, sidesWorth(matesOn(t, i), cfg.balance));
					dpX -= lean * s;
					dpY -= lean * c;
				}
			});
			// (The ball his man's, or near him: all he has.)
			const gLegs =
				legs[i] === 0 || off[i]
					? 0
					: legsW *
						legs[i]! *
						spared(Math.hypot(x0 - gball[t * 3]!, y0 - gball[t * 3 + 1]!));
			// NOT BACK UP THE FLOOR (upCourt.ts), whatever else he is at: a mate, or
			// the man with it, no farther up it 0.4 s on than his own draw among NBA
			// men as far out and going as he is, and out on a run, stopping where one
			// of theirs took one of them. (Not one keeping it out top for the last
			// shot, till they play.)
			apart(() => {
				const his = i === holder;
				const w = his ? hisW : (cfg.upW ?? UP_W);
				if (his !== runHis[i]) {
					runHis[i] = his;
					runAt[i] = Infinity;
				}
				if (
					w <= 0 ||
					!off[i] ||
					t < 2 ||
					x0 <= (his ? HIS_PAST : UP_PAST) ||
					(his &&
						(t < goT || broughtUp() || (i === shooter && rel - t <= HIS_SHOT)))
				) {
					runAt[i] = Infinity;
					return;
				}
				upU[i] =
					UP_KEEP * upU[i]! + Math.sqrt(1 - UP_KEEP * UP_KEEP) * upRng.normal();
				const pace = (x0 - gen[((t - 2) * 10 + i) * 2]!) / 0.2;
				let on = (his ? upWithIt : upCourt)(
					x0,
					pace,
					normalCdf(upU[i]!) + (his ? HIS_BAND : UP_BAND),
				);
				if (pace < RUN_DONE) {
					runAt[i] = Infinity;
				} else if (pace >= RUN_UP && runAt[i] === Infinity) {
					runAt[i] = x0 + (his ? runWithIt : runTo)(x0, pace, upRng.next());
				}
				if (runAt[i] !== Infinity) {
					on = Math.min(on, slowTo(pace, runAt[i]! - x0));
				}
				plOn = true;
				plX = x0 - UP_LINE;
				plY = y0;
				plR = UP_LINE + on;
				plOffW = w;
			});
			// (How he is going: his last tenth.)
			const tx = gen[(t * 10 + i) * 2]! - gen[((t - 1) * 10 + i) * 2]!;
			const ty = gen[(t * 10 + i) * 2 + 1]! - gen[((t - 1) * 10 + i) * 2 + 1]!;
			// THE DRIVE AND THE KICK (driveLate.ts): the man with it who is
			// to pass it, his move done, as far in from his catch as his own
			// share of NBA passers of his kind were that long before the
			// throw - the one whose pass the shooter is to catch and shoot (the
			// plan's next catch the shooter's, the shot a jumper within a
			// second of it) gone in as far as theirs, no further; any other no
			// further in. Never pushed back out from where he is.
			const dlW = cfg.driveLateW ?? DRIVE_LATE_W;
			apart(() => {
				if (
					cH === 0 &&
					dlW > 0 &&
					off[i] &&
					i === holder &&
					plan &&
					plan.j !== i &&
					!flight &&
					!(t < offAt[i]!) &&
					Number.isFinite(caughtAt)
				) {
					const dP = Math.hypot(
						plan.lx - gen[(t * 10 + i) * 2]!,
						plan.ly - gen[(t * 10 + i) * 2 + 1]!,
					);
					const tThrow = plan.c - Math.max(flightFrames(dP), airLeast(dP));
					const inNow =
						caughtR -
						Math.hypot(
							gen[(t * 10 + i) * 2]! - RIM_X,
							gen[(t * 10 + i) * 2 + 1]! - RIM_Y,
						);
					const tau = Math.max(0, tThrow - t - AHEAD);
					const held = t + AHEAD - caughtAt;
					const u = normalCdf(lateU[i]!);
					if (plan.j === shooter && jumper && rel - plan.c <= 10) {
						const b = cfg.driveKickBand ?? DRIVE_KICK_BAND;
						cA =
							caughtR -
							Math.max(
								inNow,
								driveKick(0, caughtR, tau, held, Math.min(1, u + b)),
							);
						cB = caughtR - driveKick(0, caughtR, tau, held, Math.max(0, u - b));
					} else {
						cA = caughtR - Math.max(inNow, driveKick(1, caughtR, tau, held, u));
						cB = Infinity;
					}
					cH = AHEAD;
					cW = dlW;
					cX = RIM_X;
					cY = RIM_Y;
				}
			});
			// THE WAY TO THE SHOOTER (OPEN_LANE): the man with it and the
			// shooter it is to go to, as the throw comes, each keeping the way
			// between them clear of the defenders as they are going.
			const OL = OL0;
			let olD = 0;
			let olO = -1;
			apart(() => {
				if (
					OL.w > 0 &&
					plan &&
					plan.j === shooter &&
					holder >= 0 &&
					holder !== shooter &&
					!flight &&
					(i === holder || i === shooter)
				) {
					const dP = Math.hypot(
						plan.lx - gen[(t * 10 + holder) * 2]!,
						plan.ly - gen[(t * 10 + holder) * 2 + 1]!,
					);
					const tThrow = plan.c - Math.max(flightFrames(dP), airLeast(dP));
					if (tThrow - t <= OL.lead) {
						olD = Math.max(1, Math.min(AHEAD, tThrow - t));
						olO = i === holder ? shooter : holder;
						const f = t + olD;
						olAx = wayAt(olO, f, 0);
						olAy = wayAt(olO, f, 1);
						let q = 0;
						for (let m = 0; m < 10; m++) {
							if (!off[m]) {
								olDx[q] = wayAt(m, f, 0);
								olDy[q] = wayAt(m, f, 1);
								q++;
							}
						}
						olN = q;
					}
				}
			});
			// THE LINE (onBall.ts): the defender nearest the way from the man
			// with it to the rim as far off it 0.4 s on as the nearest NBA man
			// to it was.
			const lnW = cfg.lineW ?? LINE_W;
			let lineOn = false;
			let lA = 0;
			let lB = 0;
			let lX = 0;
			let lY = 0;
			apart(() => {
				// (Not one on a run at a shooter: which side of him he comes by is
				// the run's.)
				if (lnW > 0 && !off[i] && !onRun && holder >= 0 && cvK < 0) {
					const hx = gen[(t * 10 + holder) * 2]!;
					const hy = gen[(t * 10 + holder) * 2 + 1]!;
					const r = Math.hypot(hx - RIM_X, hy - RIM_Y);
					if (r >= LINE_FROM && r <= LINE_TO) {
						// (The nearest to it at tenth f, and who.)
						let who = -1;
						const coverAt = (f: number) => {
							const ax = gen[(f * 10 + holder) * 2]!;
							const ay = gen[(f * 10 + holder) * 2 + 1]!;
							let best = Infinity;
							for (let j = 0; j < 10; j++) {
								if (!off[j]) {
									const e = offLine(
										gen[(f * 10 + j) * 2]!,
										gen[(f * 10 + j) * 2 + 1]!,
										ax,
										ay,
										RIM_X,
										RIM_Y,
									);
									if (e < best) {
										best = e;
										who = j;
									}
								}
							}
							return best;
						};
						const c0 = coverAt(t);
						if (who === i && Number.isFinite(c0)) {
							const c2 = coverAt(Math.max(0, t - 2));
							const vc = Number.isFinite(c2) ? (c2 - c0) / 0.2 : 0;
							const keepU = cfg.closeKeep ?? CLOSE_KEEP;
							lineU[i] =
								keepU * lineU[i]! +
								Math.sqrt(1 - keepU * keepU) * hustleRng.normal();
							const u = normalCdf(lineU[i]!);
							const band = cfg.lineBand ?? cfg.closeBand ?? CLOSE_BAND;
							const rc = lineClass(r);
							lA = c0 + lineBy(rc, c0, vc, u - band);
							lB = c0 + lineBy(rc, c0, vc, u + band);
							lX = wayAt(holder, t + AHEAD, 0);
							lY = wayAt(holder, t + AHEAD, 1);
							lineOn = true;
						}
					}
				}
			});
			// THE SCREEN USED (screenUse.ts): the man with it, a screen for him
			// coming or set and in play, as quick in the next 0.4 s as his own
			// place among NBA men where he is in it has him, and going at the
			// screener, then in off him, as straight as his draw among those as
			// quick. With none planned for him, a mate closing on his man is one
			// coming. The shooter too, till the last of his way to his shot
			// (USE_SHOT_LAST): that is the shot's (beat.ts, pullUp.ts), his spot
			// the game's - kept to a pace there, he missed it.
			const farthest = i === holder ? backOf(x0) : Infinity;
			let usW = cfg.useW ?? USE_W;
			let usOn = false;
			let usA = 0;
			let usB = 0;
			let usKey = 0;
			// (At a screen of his own.)
			let atScr = false;
			// (And how far the mate setting it is from the man it is on, ft.)
			let scrGap = Infinity;
			// (By one set for him: how far he goes in the next 0.4 s, ft.)
			let offGround = -1;
			let ofOn = false;
			let ofX = 0;
			let ofY = 0;
			let ofB = 0;
			let ofD = AHEAD;
			let ofA = -Infinity;
			let ofW = 0;
			let uiW = 0;
			let uiX = 0;
			let uiY = 0;
			let uiA = 0;
			let uiB = 0;
			apart(() => {
				if (
					usW > 0 &&
					off[i] &&
					i === holder &&
					!inHand &&
					(i !== shooter || rel - t > USE_SHOT_LAST) &&
					!flight
				) {
					let tau = -1;
					// (And whose it is.)
					let usK = -1;
					for (let k = 0; k < 10; k++) {
						const f = t - scrLast[k]!;
						if (scrFor[k] === i && f < USE_TAU && (tau < 0 || f < tau)) {
							tau = f;
							usK = k;
						}
					}
					let kg = Infinity;
					// (And how long till the one planned for him.)
					let ts = 0;
					const next =
						tau < 0
							? [scrNext, scrHeld].find(
									(sc) =>
										sc?.u === i &&
										sc.g >= 0 &&
										sc.routeU !== undefined &&
										t < sc.end &&
										!(setFor[sc.s] === i && setFrom[sc.s]! >= sc.at),
								)
							: undefined;
					if (next) {
						kg = manApart(t, next.s, next.g);
						usK = next.s;
						ts = Math.max(1, next.at - t);
					}
					// (None planned for him: the mate nearest the defender nearest
					// him, if closing on that defender.)
					if (tau < 0 && kg === Infinity) {
						const ix = gen[(t * 10 + i) * 2]!;
						const iy = gen[(t * 10 + i) * 2 + 1]!;
						let g = -1;
						let gd = Infinity;
						for (let d = 0; d < 10; d++) {
							if (!off[d]) {
								const e = Math.hypot(
									gen[(t * 10 + d) * 2]! - ix,
									gen[(t * 10 + d) * 2 + 1]! - iy,
								);
								if (e < gd) {
									gd = e;
									g = d;
								}
							}
						}
						const gap = (f: number, k: number) =>
							Math.hypot(
								gen[(f * 10 + k) * 2]! - gen[(f * 10 + g) * 2]!,
								gen[(f * 10 + k) * 2 + 1]! - gen[(f * 10 + g) * 2 + 1]!,
							);
						let kb = Infinity;
						let was = Infinity;
						let kn = -1;
						for (let k = 0; k < 10; k++) {
							if (off[k] && k !== i) {
								const e = gap(t, k);
								if (e < kb) {
									kb = e;
									was = gap(t - 2, k);
									kn = k;
								}
							}
						}
						if (kb < USE_KG_MAX && was - kb >= USE_CLOSE) {
							kg = kb;
							usK = kn;
						}
					}
					const hk = usK >= 0 ? manApart(t, usK, i) : 0;
					const closing = usK >= 0 ? manApart(t - 2, usK, i) - hk : 0;
					// (Set, and he is by it: his next step has the way he goes from there.)
					const by = tau >= 0 && !(tau <= USE_TO_TAU && closing > 0.1);
					if (tau >= 0 || kg < USE_KG_MAX) {
						const at: AtScreen = {
							since: tau,
							till: ts,
							mate: kg,
							screener: hk,
							closing,
						};
						// (His place by how he has been going, his next 0.4 s from
						// each 0.2 s gone reckoned at that pace.)
						const going = (back: number): number => {
							const f = t - back;
							return screenPlace(
								at,
								back + 3,
								2 *
									Math.hypot(
										gen[(f * 10 + i) * 2]! - gen[((f - 2) * 10 + i) * 2]!,
										gen[(f * 10 + i) * 2 + 1]! -
											gen[((f - 2) * 10 + i) * 2 + 1]!,
									),
							);
						};
						const goingOn = useZ.who === i && t - useZ.t <= 2;
						const z = screenZ(
							goingOn ? useZ.last : undefined,
							[going(0), going(2)],
							useRng.normal(),
							t - setOff,
						);
						useZ.last = [z, goingOn ? useZ.last[0] : going(0)];
						useZ.toU = goingOn
							? USE_TO_KEEP * useZ.toU +
								Math.sqrt(1 - USE_TO_KEEP * USE_TO_KEEP) * inRng.normal()
							: inRng.normal();
						useZ.who = i;
						useZ.t = t;
						// (And quicker or slower than that by who he is: limits.ts.)
						const zq = z + quickAt * (limits[i]?.quick ?? 0);
						const to = screenGround(at, zq);
						// (By him, or none planned for him, his next step has the way.)
						if (by || (tau < 0 && ts === 0)) {
							if (tau <= USE_OFF_TAU) {
								offGround = to;
							}
						} else {
							const b = cfg.useBand ?? USE_BAND;
							usA = (screenGround(at, zq - b) * AHEAD) / 4;
							usB = (screenGround(at, zq + b) * AHEAD) / 4;
							// (That quick the way he is going he would be off the floor: he
							// may slow for the line.)
							const now = Math.hypot(tx, ty);
							const up = now > 0.05 ? Math.max(1, to / 4 / now) : 1;
							if (offFloor(x0, y0, tx * up, ty * up, farthest)) {
								usA = 0;
							}
							usOn = true;
							atScr = true;
							scrGap = tau >= 0 ? 0 : kg;
							const toW = cfg.useToW ?? USE_TO_W;
							if (toW > 0 && (ts > 0 || tau >= 0)) {
								const v = normalCdf(useZ.toU);
								uiA = wayTo(at, to, Math.max(0, v - USE_TO_BAND));
								uiB = wayTo(at, to, Math.min(1, v + USE_TO_BAND));
								const x = gen[(t * 10 + usK) * 2]! - x0;
								const y = gen[(t * 10 + usK) * 2 + 1]! - y0;
								const d = Math.max(1e-6, Math.hypot(x, y));
								uiX = (x * c + y * s) / d;
								uiY = (-x * s + y * c) / d;
								uiW = tau < 0 ? toW * USE_AT_HIM : toW;
							}
							usKey = 1 + usK + (tau >= 0 ? 20 : ts > 0 ? 0 : 10);
						}
					}
				}
			});
			// (And while it is on its way, no nearer the rim than his place among
			// NBA men a screen was coming for: awaitScreen.ts.)
			apart(() => {
				const next = scrNext;
				if (
					!next ||
					next.u !== i ||
					i !== holder ||
					next.at <= t ||
					next.at - t > WAIT_LAST ||
					flight ||
					(i === shooter && rel - t <= USE_SHOT_LAST) ||
					hfOn
				) {
					return;
				}
				useZ.waitU =
					useZ.waitT >= t - 2
						? WAIT_KEEP * useZ.waitU +
							Math.sqrt(1 - WAIT_KEEP * WAIT_KEEP) * waitRng.normal()
						: waitRng.normal();
				useZ.waitT = t;
				const r = Math.hypot(x0 - RIM_X, y0 - RIM_Y);
				const b = Math.max(0, t - 2);
				const pace =
					(Math.hypot(
						gen[(b * 10 + i) * 2]! - RIM_X,
						gen[(b * 10 + i) * 2 + 1]! - RIM_Y,
					) -
						r) *
					5;
				hfOn = true;
				hfX = RIM_X;
				hfY = RIM_Y;
				const wu = normalCdf(useZ.waitU);
				hfR = r - waitIn(next.at - t, r, pace, wu);
				// (Nor much farther out than that: told the one alone, and to the
				// other side by the rest, he backed off as he waited.)
				if (hisW > 0 && !broughtUp()) {
					plOn = true;
					plX = RIM_X;
					plY = RIM_Y;
					plR = r - waitIn(next.at - t, r, pace, Math.max(0, wu - HIS_BAND));
					plOffW = hisW;
				}
			});
			// (And with it out there he comes in no faster than his draw, not only
			// out: upCourt.ts.)
			apart(() => {
				if (
					hisW <= 0 ||
					i !== holder ||
					broughtUp() ||
					t < goT ||
					hfOn ||
					t < 2 ||
					x0 < HIS_IN_PAST ||
					flight ||
					(i === shooter && rel - t <= HIS_IN_TILL)
				) {
					return;
				}
				const pace = (x0 - gen[((t - 2) * 10 + i) * 2]!) / 0.2;
				hfOn = true;
				hisIn = true;
				hfX = x0 - UP_LINE;
				hfY = y0;
				hfR = UP_LINE + upWithIt(x0, pace, normalCdf(upU[i]!));
			});
			// (Nor does the man with it go any nearer a mate who is in nothing
			// with him than NBA men so far off each other came: mateRoom.ts.)
			apart(() => {
				if (
					i !== holder ||
					hfOn ||
					flight ||
					goal ||
					(i === shooter && rel - t <= USE_SHOT_LAST) ||
					posting(t)
				) {
					return;
				}
				const hr = rimFrom(t, i);
				if (hr < MATE_RIM[0]! || hr >= MATE_RIM.at(-1)!) {
					return;
				}
				const b = Math.max(0, t - 2);
				let who = -1;
				let least = Infinity;
				for (let j = 0; j < 10; j++) {
					if (
						off[j] &&
						j !== i &&
						!(
							scrNext &&
							scrNext.s === j &&
							scrNext.u === i &&
							!scrNext.stays
						) &&
						!inScreen(j, t) &&
						!(plan?.j === j && plan.c - t < 15)
					) {
						const e = Math.hypot(
							wayAt(j, t + AHEAD, 0) - wayAt(i, t + AHEAD, 0),
							wayAt(j, t + AHEAD, 1) - wayAt(i, t + AHEAD, 1),
						);
						if (e < least) {
							least = e;
							who = j;
						}
					}
				}
				if (who < 0) {
					return;
				}
				useZ.hisU =
					useZ.hisT >= t - 2
						? WAIT_KEEP * useZ.hisU +
							Math.sqrt(1 - WAIT_KEEP * WAIT_KEEP) * waitRng.normal()
						: waitRng.normal();
				useZ.hisT = t;
				const d0 = manApart(t, i, who);
				const fl = Math.min(
					MATE_CAP[mateClass(hr)]!,
					roomFloor(
						roomWho(
							helpPace(
								(rimFrom(b, i) - hr) / 0.2,
								Math.hypot(
									x0 - gen[(b * 10 + i) * 2]!,
									y0 - gen[(b * 10 + i) * 2 + 1]!,
								) / 0.2,
							),
							Infinity,
							false,
							false,
						),
						mateClass(hr),
						d0,
						normalCdf(useZ.hisU + HIS_UP),
					),
					d0 + roomTurn((d0 - manApart(b, i, who)) / 0.2),
				);
				if (least < fl + 3) {
					hfOn = true;
					hfX = wayAt(who, t + AHEAD, 0);
					hfY = wayAt(who, t + AHEAD, 1);
					hfR = fl;
				}
			});
			// THE SCREEN OFF THE BALL, RUN OFF (offScreen.ts): the man one is
			// planned for, from 1.5 s before it starts to 1.5 s after, covering
			// as much ground in the next 0.4 s as his own draw among NBA men
			// then who went as far off it, and as he comes no farther from his
			// place beside the screener than his draw. (Not once he has the
			// ball; nor the shooter in the last of his way to his shot, as on
			// the ball.)
			const run = offOf[i];
			apart(() => {
				if (
					run?.sc.spot &&
					i !== holder &&
					t < run.at + OFF_LAST &&
					(i !== shooter || rel - t > USE_SHOT_LAST)
				) {
					const tau = t - run.at;
					const [sx, sy] = run.sc.spot!;
					if (run.far < 0) {
						run.far = Math.hypot(run.x - sx, run.y - sy);
					}
					offU[i] =
						USE_KEEP * offU[i]! +
						Math.sqrt(1 - USE_KEEP * USE_KEEP) * offRng.normal();
					const u = normalCdf(offU[i]!);
					if (tau >= 0) {
						// (On from the pace he comes to it at.)
						if (!run.goes) {
							run.goes = true;
							const was = Math.max(0, t - 2);
							const pace =
								Math.hypot(
									x0 - gen[(was * 10 + i) * 2]!,
									y0 - gen[(was * 10 + i) * 2 + 1]!,
								) / Math.max(1, t - was);
							offU[i] = offRank(run.far, 4 * pace);
						}
						const u = normalCdf(offU[i]!);
						usA = (offGo(run.far, tau, Math.max(0, u - OFF_BAND)) * AHEAD) / 4;
						usB = (offGo(run.far, tau, Math.min(1, u + OFF_BAND)) * AHEAD) / 4;
						usOn = true;
						usW = cfg.offW ?? OFF_W;
					} else {
						// (Where he starts it from: past the spot it is set on, on his
						// way off it, his own man on the other side of him.)
						const r = Math.max(1e-3, run.far);
						const ex = (run.x - sx) / r;
						const ey = (run.y - sy) / r;
						const [al, ac] = offPlace(run.far, run.along, run.across);
						ofOn = true;
						ofX = sx + al * ex - run.side * ac * ey;
						ofY = sy + al * ey + run.side * ac * ex;
						ofW = cfg.offInW ?? OFF_IN_W;
						const d = Math.hypot(ofX - x0, ofY - y0);
						ofD = Math.min(AHEAD, -tau);
						ofA = d - offRunIn(-tau, d, Math.min(1, u + OFF_BAND));
						ofB = Math.max(
							OFF_BY,
							d - offRunIn(-tau, d, Math.max(0, u - OFF_BAND)),
						);
					}
				}
			});
			// (And the two others in it: the man setting it, from when it
			// starts, covering as much ground as his draw among NBA
			// screeners; and the man it is on, while he is with his man, till
			// then as near his place by the screener as his among theirs.)
			apart(() => {
				for (let k = 0; k < 10 && !usOn && !ofOn && i !== holder; k++) {
					const o = offOf[k];
					if (!o?.sc.spot || k === i || k === holder) {
						continue;
					}
					const tau = t - o.at;
					const his = Math.hypot(
						x0 - gen[(t * 10 + k) * 2]!,
						y0 - gen[(t * 10 + k) * 2 + 1]!,
					);
					if (
						o.sc.s === i &&
						tau >= 0 &&
						tau < STAND_LAST &&
						(i !== shooter || rel - t > USE_SHOT_LAST)
					) {
						const u = standNext(i) * STAND_SET;
						usA = (offStand(tau, Math.max(0, u - OFF_BAND)) * AHEAD) / 4;
						usB = (offStand(tau, Math.min(1, u + OFF_BAND)) * AHEAD) / 4;
						usOn = true;
						usW = cfg.standW ?? STAND_W;
					} else if (
						o.sc.g === i &&
						o.side !== 0 &&
						tau < 0 &&
						tau >= -OFF_LEAD &&
						his < MAN_NEAR
					) {
						const [sx, sy] = o.sc.spot;
						const r = Math.max(1e-3, Math.hypot(o.x - sx, o.y - sy));
						const ex = (o.x - sx) / r;
						const ey = (o.y - sy) / r;
						const [al, ac] = offManPlace(r, o.manAlong, o.manAcross);
						ofOn = true;
						ofX = sx + al * ex - o.side * ac * ey;
						ofY = sy + al * ey + o.side * ac * ex;
						ofW =
							(cfg.offManW ?? MAN_W) *
							Math.min(
								1,
								(tau + OFF_LEAD + 1) / OFF_IN_ON,
								(MAN_NEAR - his) / (MAN_NEAR - MEET.his),
							);
						const u = standNext(i);
						const d = Math.hypot(ofX - x0, ofY - y0);
						ofD = Math.min(AHEAD, -tau);
						ofA = d - offManIn(-tau, d, Math.min(1, u + OFF_BAND));
						ofB = Math.max(
							OFF_BY,
							d - offManIn(-tau, d, Math.max(0, u - OFF_BAND)),
						);
					}
				}
			});
			// (COMING FOR A HANDOFF, handUse.ts: the ground he covers and how
			// straight at the giver he goes, at his own place among NBA men as
			// far off it and as long before.)
			apart(() => {
				if (
					plan?.hand &&
					plan.j === i &&
					holder >= 0 &&
					!flight &&
					handUse &&
					plan.c > t &&
					plan.c - t <= HAND_USE_LEAD &&
					(i !== shooter || rel - t > USE_SHOT_LAST)
				) {
					const till = plan.c - t;
					const x = plan.lx - x0;
					const y = plan.ly - y0;
					const d = Math.max(1e-6, Math.hypot(x, y));
					const now = 4 * Math.hypot(tx, ty);
					const goingOn = handZ.who === i && t - handZ.t <= 2;
					const keep = goingOn ? HAND_USE_KEEP : HAND_USE_FROM;
					const rest = Math.sqrt(1 - keep * keep);
					handZ = {
						who: i,
						t,
						z:
							keep * (goingOn ? handZ.z : handPlace(till + 3, d, now)) +
							rest * handURng.normal(),
						to:
							(goingOn ? keep * handZ.to : 0) +
							(goingOn ? rest : 1) * handURng.normal(),
					};
					const { z } = handZ;
					const to = handGo(till, d, z);
					usA = (handGo(till, d, z - HAND_USE_BAND) * AHEAD) / 4;
					usB = (handGo(till, d, z + HAND_USE_BAND) * AHEAD) / 4;
					usOn = true;
					usW = cfg.useW ?? USE_W;
					atScr = true;
					ofOn = false;
					uiA = handTo(till, d, to, handZ.to - HAND_TO_BAND);
					uiB = handTo(till, d, to, handZ.to + HAND_TO_BAND);
					uiX = (x * c + y * s) / d;
					uiY = (-x * s + y * c) / d;
					uiW = cfg.useToW ?? USE_TO_W;
				}
			});
			// (OFF ONE WITH THE BALL, handUse.ts: on at the pace he came with. A
			// screen for him has his pace itself.)
			apart(() => {
				if (
					i === holder &&
					!flight &&
					!inHand &&
					handUse &&
					!usOn &&
					offGround < 0 &&
					thrown !== undefined &&
					thrown <= HAND_NEAR &&
					t - gotAt <= HAND_ON_TAU &&
					(i !== shooter || rel - t > USE_SHOT_LAST)
				) {
					const since = t - gotAt;
					const goingOn = handOnZ.at === gotAt && t - handOnZ.t <= 2;
					const keep = goingOn ? HAND_USE_KEEP : HAND_ON_FROM;
					handOnZ = {
						at: gotAt,
						t,
						z:
							keep *
								(goingOn
									? handOnZ.z
									: handOnPlace(since, 4 * Math.hypot(tx, ty))) +
							Math.sqrt(1 - keep * keep) * handURng.normal(),
					};
					offGround = handOnGo(
						since,
						handOnZ.z + quickAt * (limits[i]?.quick ?? 0),
					);
				}
			});
			// (A MATE'S MAN RUN INTO HIM, offScreen.ts: off the ball and no
			// screen's yet, he slows for it as NBA men did - but his own man
			// gone to help, he goes in behind him: behindHelp.ts.)
			apart(() => {
				if (
					off[i] &&
					!helped &&
					!usOn &&
					sdi === 0 &&
					holder >= 0 &&
					i !== holder &&
					!flight &&
					t >= t0 + 2 &&
					(i !== shooter || rel - t > USE_SHOT_LAST) &&
					!(plan && plan.j === i && plan.c - t < MEET.soon)
				) {
					const px = (m: number, f: number) => gen[(f * 10 + m) * 2]!;
					const py = (m: number, f: number) => gen[(f * 10 + m) * 2 + 1]!;
					let near = MEET.near;
					let at = 0;
					for (let k = 0; k < 10; k++) {
						if (!off[k] || k === i || k === holder) {
							continue;
						}
						const kx = px(k, t);
						const ky = py(k, t);
						const g = S.MU[t * 10 + k]!;
						const gx = px(g, t);
						const gy = py(g, t);
						const d = Math.hypot(x0 - gx, y0 - gy);
						if (
							d < near &&
							Math.hypot(kx - px(k, t - 2), ky - py(k, t - 2)) * 5 >=
								MEET.pace &&
							Math.hypot(gx - kx, gy - ky) < MEET.his &&
							Math.hypot(x0 - kx, y0 - ky) < MEET.mate &&
							Math.hypot(kx - RIM_X, ky - RIM_Y) < MEET.rim
						) {
							near = d;
							at =
								(5 *
									((x0 - gx) * (gx - px(g, t - 2)) +
										(y0 - gy) * (gy - py(g, t - 2)))) /
								Math.max(0.1, d);
						}
					}
					if (near < MEET.near) {
						if (t - meetT[i]! > MEET.again) {
							const was = Math.hypot(x0 - px(i, t - 2), y0 - py(i, t - 2)) * 5;
							meetU[i] = Math.min(meetRank(near, at, was), offRng.next());
						}
						meetT[i] = t;
						const u = meetU[i]!;
						usA = (meetGo(near, at, Math.max(0, u - OFF_BAND)) * AHEAD) / 4;
						usB = (meetGo(near, at, Math.min(1, u + OFF_BAND)) * AHEAD) / 4;
						usOn = true;
						usW = cfg.meetW ?? MEET_W;
					}
				}
			});
			// THE POST-UP (postUp.ts): there in good time to be thrown it, his man
			// on his back - and once he has it, in to where he shoots it from as
			// NBA ones backed theirs down, a little at a time. That is all he is
			// at then: no way of its own to the shot, no step of his dribble.
			let onPost = false;
			apart(() => {
				if (i !== shooter || postL <= 0 || flight?.from === i || t < goT) {
					return;
				}
				if (posting(t) && caughtAt >= 0) {
					const to = postingAt(t)(AHEAD);
					[cX, cY] = byLane(to.x, to.y, rel - t - AHEAD);
				} else if (
					holder !== i &&
					(plan?.j !== i || postNext()) &&
					rel - postL - t <= POST_SEES &&
					((!scr && sdi === 0) || rel - postL - t <= POST_OFF_ALL)
				) {
					// (There as NBA men were: no more than so far off it that long
					// before it came, and set there for the last of it.)
					const due = (plan?.j === i ? plan.c : Math.max(t, rel - postL)) - t;
					postSpot ??= postSpotFrom(t, x0, y0);
					const [lx, ly] = plan?.j === i ? [plan.lx, plan.ly] : postSpot;
					const to = postComes(
						{ x: x0, y: y0 },
						{ x: tx * AHEAD, y: ty * AHEAD },
						{ x: lx, y: ly },
						due / 10,
						AHEAD / 10,
					);
					if (!to) {
						return;
					}
					cX = to.x;
					cY = to.y;
				} else {
					return;
				}
				onPost = true;
				sdi = 0;
				sSet = false;
				sHip = false;
				wkOn = false;
				owW = 0;
				usOn = false;
				hfOn = false;
				cutting = false;
				cutOn[i] = undefined;
				olO = -1;
				cH = AHEAD;
				cA = 0;
				cB = SHOT_RUN_BAND;
				cW = SHOT_RUN_W;
			});
			// HIS WAY TO HIS SHOT (shotRuns.ts): a jump shooter, his shot no more
			// than 2.4 s off and nothing else to do first with the ball or for
			// it, goes the way one of theirs went - catching it on the way, or
			// off his dribble - and where he is due and when is in that.
			let onShot = false;
			apart(() => {
				const mine = !flight && holder === i && (!plan || plan.j === i);
				const comes =
					!mine && plan !== undefined && plan.j === i && !plan.early;
				if (
					i !== shooter ||
					onPost ||
					!jumper ||
					rSpot < (r.stepsBack ? STEP_BACK_OUT : SHOT_RUN_OUT) ||
					usOn ||
					ofOn ||
					toRel < 1 ||
					!(mine || comes)
				) {
					return;
				}
				// (Not yet: about to step back, he keeps by where he will.)
				if (toRel > SHOT_RUN_ON) {
					const far = Math.hypot(x0 - spot[0]!, y0 - spot[1]!);
					const near = backWithin(backU, toRel - AHEAD);
					if (r.stepsBack && mine && toRel <= BACK_ON && far > near) {
						const k = Math.max(near, far - BACK_MOST * AHEAD) / far;
						onShot = true;
						cH = AHEAD;
						cX = spot[0]! + (x0 - spot[0]!) * k;
						cY = spot[1]! + (y0 - spot[1]!) * k;
						cA = 0;
						cB = BACK_BAND;
						cW = SHOT_RUN_W;
					}
					return;
				}
				const land = mine ? caughtAt : plan!.c;
				const run = goShotRun(
					shotRun,
					t,
					AHEAD,
					rel,
					shotFrame({ x: spot[0], y: spot[1] }, THE_RIM, MID_FLOOR),
					{ x: x0, y: y0 },
					{ x: S.V[t * 20 + 2 * i]!, y: S.V[t * 20 + 2 * i + 1]! },
					Number.isFinite(land) ? (rel - land) / 10 : Infinity,
					comes ? { at: { x: plan!.lx, y: plan!.ly }, t: land } : undefined,
					() => shotRng.next(),
					r.stepsBack,
				);
				if (run) {
					shotRun = run.on;
					onShot = true;
					cutting = false;
					cutOn[i] = undefined;
					cH = AHEAD;
					cX = run.to.x;
					cY = run.to.y;
					cA = 0;
					cB = SHOT_RUN_BAND;
					cW = SHOT_RUN_W;
				}
			});
			// HIS NEXT STEP (nextStep.ts): the man with it, no screen coming for
			// him, or by the last one, goes as far and the way his own draw among NBA
			// men going and changing as he is has him. (Not holding it out top, nor
			// in the last of his way to his shot, as above.)
			let stW = 0;
			let stX = 0;
			let stY = 0;
			// (What it asks of him: how far off going on as he is, ft.)
			let stTurn = 0;
			apart(() => {
				if (
					stepW > 0 &&
					!usOn &&
					!onShot &&
					!onPost &&
					i === holder &&
					!flight &&
					t >= goT &&
					(i !== shooter || rel - t > USE_SHOT_LAST)
				) {
					const xOf = (m: number, f: number) => gen[(f * 10 + m) * 2]!;
					const yOf = (m: number, f: number) => gen[(f * 10 + m) * 2 + 1]!;
					const r = Math.max(0.1, rimFrom(t, i));
					const ex = (RIM_X - x0) / r;
					const ey = (RIM_Y - y0) / r;
					// (The nearest of theirs, and the mate nearest that man.)
					let g = -1;
					let far = Infinity;
					for (let m = 0; m < 10; m++) {
						const d = off[m] ? Infinity : manApart(t, m, i);
						if (d < far) {
							far = d;
							g = m;
						}
					}
					let mate = Infinity;
					for (let m = 0; m < 10; m++) {
						if (off[m] && m !== i) {
							mate = Math.min(mate, manApart(t, m, g));
						}
					}
					const went = [0, 2, 4, 6].map((k): [number, number] => {
						const wx = (xOf(i, t - k) - xOf(i, t - k - 2)) * 5;
						const wy = (yOf(i, t - k) - yOf(i, t - k - 2)) * 5;
						return inHand || t - setOff < STEP_ON
							? [wx, wy]
							: [wy * ex - wx * ey, wx * ex + wy * ey];
					});
					// (In his hands: on his feet where he gathered it. Or off with it.)
					if (inHand || t - setOff < STEP_ON) {
						const left = hisLeft(t);
						const to = letGo(t, i);
						const u = stepRng.next();
						const v = stepRng.next();
						const [vx, vy] = inHand
							? heldStep({ went, since: t - gotAt, left, to }, u, v)
							: pushOff(went[0]!, left, to, setOff === gotAt, u, v);
						stW = stepW;
						stX = x0 + (vx * STEP_ON) / 10;
						stY = y0 + (vy * STEP_ON) / 10;
						if (inHand && pivot) {
							const px = stX - pivot[0];
							const py = stY - pivot[1];
							const far =
								PIVOT_REACH / Math.max(PIVOT_REACH, Math.hypot(px, py));
							stX = pivot[0] + px * far;
							stY = pivot[1] + py * far;
						}
						stTurn =
							STEP_TURN *
							Math.hypot(stX - x0 - STEP_ON * tx, stY - y0 - STEP_ON * ty);
						return;
					}
					stepU =
						STEP_KEEP * stepU +
						Math.sqrt(1 - STEP_KEEP * STEP_KEEP) * stepRng.normal();
					// (Where he lets it go: his spot, or his key at the next catch.)
					const key = (keysAt * 10 + i) * 2;
					const throws = i !== shooter || (plan !== undefined && plan.j !== i);
					const to = !throws
						? spot
						: plan && keysAt > t
							? [S.KXY[key]!, S.KXY[key + 1]!]
							: undefined;
					const [a, b] = stepTo(
						{
							went,
							r,
							far,
							mate,
							left: hisLeft(t),
							throws,
							off: t - setOff,
							man: [
								(yOf(g, t) - y0) * ex - (xOf(g, t) - x0) * ey,
								(xOf(g, t) - x0) * ex + (yOf(g, t) - y0) * ey,
							],
							...(to
								? {
										to: [
											(to[1]! - y0) * ex - (to[0]! - x0) * ey,
											(to[0]! - x0) * ex + (to[1]! - y0) * ey,
										],
									}
								: {}),
						},
						normalCdf(stepU + quickU * (limits[i]?.quick ?? 0)),
						normalCdf(stepRng.normal()),
					);
					// (Just off a screen, or a handoff, as quick as men are off one:
					// USE_OFF_TAU, HAND_ON_TAU.)
					const go = Math.hypot(a, b);
					let quick = offGround >= 0 && go > 0.5 ? offGround / 0.4 / go : 1;
					if (quick > 1) {
						// (Going on as he is. One who turns on it slows for the turn.)
						const [wa, wb] = went[0]!;
						const on =
							(a * wa + b * wb) / (go * Math.max(1, Math.hypot(wa, wb)));
						quick = 1 + (quick - 1) * Math.max(0, on);
					}
					const [sa, sb] = asHeCan(went[0]!, [quick * a, quick * b]);
					// (Out over a line he may not go: he stops for it.)
					let sx = (sb * ex - sa * ey) / 10;
					let sy = (sb * ey + sa * ex) / 10;
					if (offFloor(x0, y0, sx, 0, farthest)) {
						sx = 0;
					}
					if (offFloor(x0, y0, 0, sy)) {
						sy = 0;
					}
					stW = stepW;
					stX = x0 + STEP_ON * sx;
					stY = y0 + STEP_ON * sy;
					stTurn = STEP_TURN * STEP_ON * Math.hypot(sx - tx, sy - ty);
				}
			});
			// THE LAST OF HIS WAY TO HIS SHOT (driveStep.ts), in near the rim: his own
			// step among NBA men on theirs, round the man in it.
			apart(() => {
				if (
					driveStepW <= 0 ||
					i !== holder ||
					i !== shooter ||
					flight ||
					inHand ||
					onShot ||
					rel - t > DRIVE_LAST ||
					usOn ||
					t >= rel ||
					t < 6 ||
					rSpot > DRIVE_FROM ||
					posting(t)
				) {
					return;
				}
				const goesAt = (m: number, f: number): [number, number] => [
					(gen[(f * 10 + m) * 2]! - gen[((f - 2) * 10 + m) * 2]!) * 5,
					(gen[(f * 10 + m) * 2 + 1]! - gen[((f - 2) * 10 + m) * 2 + 1]!) * 5,
				];
				const from = (m: number): [number, number] => [
					gen[(t * 10 + m) * 2]! - x0,
					gen[(t * 10 + m) * 2 + 1]! - y0,
				];
				let g = -1;
				let n = -1;
				for (let m = 0; m < 10; m++) {
					if (off[m]) {
						continue;
					}
					const d = manApart(t, m, i);
					if (g < 0 || d < manApart(t, g, i)) {
						n = g;
						g = m;
					} else if (n < 0 || d < manApart(t, n, i)) {
						n = m;
					}
				}
				driveA = DRIVE_ON * driveA + DRIVE_OFF * driveRng.normal();
				driveB = DRIVE_ON * driveB + DRIVE_OFF * driveRng.normal();
				const [vx, vy] = driveStep(
					{
						toRim: [RIM_X - x0, RIM_Y - y0],
						to: [spot[0] - x0, spot[1] - y0],
						left: (rel - t) / 10,
						went: [goesAt(i, t), goesAt(i, t - 2), goesAt(i, t - 4)],
						man: from(g),
						manWent: goesAt(g, t),
						next: from(n),
					},
					driveA,
					driveB,
				);
				stW = driveStepW;
				stX = x0 + (vx * STEP_ON) / 10;
				stY = y0 + (vy * STEP_ON) / 10;
				stTurn =
					STEP_TURN *
					Math.hypot(stX - x0 - STEP_ON * tx, stY - y0 - STEP_ON * ty);
			});
			// HIS OWN WAY IN (limits.ts): that step, put toward where a man who can do
			// what he can has himself by then.
			apart(() => {
				if (i !== holder || flight) {
					return;
				}
				if (hisWay.at !== gotAt) {
					hisWay.at = gotAt;
					hisWay.out = 0;
					hisWay.aim = Number.NaN;
				}
				hisWay.out = Math.max(hisWay.out, rimFrom(t, i));
				const who = limits[i];
				const left = (rel - t) / 10;
				if (
					wayW <= 0 ||
					!who ||
					stW <= 0 ||
					i !== shooter ||
					(plan && plan.j !== i) ||
					inHand ||
					usOn ||
					onShot ||
					onPost ||
					posting(t) ||
					rSpot > OWN_WAY_SHOT ||
					hisWay.out < OWN_WAY_OUT ||
					left > OWN_WAY_FROM ||
					left <= OWN_WAY_LAST
				) {
					return;
				}
				const now = Math.max(
					-3,
					Math.min(
						3,
						placeOnWay(who, left, Math.hypot(spot[0] - x0, spot[1] - y0)),
					),
				);
				// (By the next OWN_WAY_ON s, or till it is his layup's.)
				const by = Math.min(OWN_WAY_ON, left - OWN_WAY_LAST);
				const chance = wayRng.normal();
				if (Number.isNaN(hisWay.aim)) {
					hisWay.aim =
						OWN_WAY_MIND * now +
						Math.sqrt(1 - OWN_WAY_MIND * OWN_WAY_MIND) * chance;
				}
				// (Farther out than most his like already, he waits no farther out.)
				const aim = now > 0 ? Math.min(hisWay.aim, now) : hisWay.aim;
				const place =
					left > OWN_WAY_SET
						? now + ((aim - now) * by) / (left - OWN_WAY_SET + by)
						: now;
				// (So fast in at it from here to there, next to his step's.)
				const d0 = Math.hypot(spot[0] - x0, spot[1] - y0);
				const x = stX - spot[0];
				const y = stY - spot[1];
				const ft = Math.max(0.1, Math.hypot(x, y));
				const step = STEP_ON / 10;
				const off = Math.max(
					-OWN_WAY_HURRY,
					Math.min(
						OWN_WAY_MOST,
						wayW *
							(d0 - ft - ((d0 - wayFt(who, left - by, place)) * step) / by),
					),
				);
				stX += (x / ft) * off;
				stY += (y / ft) * off;
				// (No harder a change than a man can make: nextStep.ts asHeCan.)
				const was = (t - 2) * 10 + i;
				const [vx, vy] = asHeCan(
					[(x0 - gen[was * 2]!) * 5, (y0 - gen[was * 2 + 1]!) * 5],
					[(stX - x0) / step, (stY - y0) / step],
				);
				stX = x0 + vx * step;
				stY = y0 + vy * step;
				stTurn =
					STEP_TURN *
					Math.hypot(stX - x0 - STEP_ON * tx, stY - y0 - STEP_ON * ty);
			});
			// HOW SHARPLY HE CHANGES IT (limits.ts turn): on as he was going, but for
			// so much of what that step asks of him. (Not one that holds it, nor
			// over a line.)
			apart(() => {
				const turn = 1 + turnW * ((limits[i]?.turn ?? 1) - 1);
				if (
					i !== holder ||
					flight ||
					inHand ||
					stW <= 0 ||
					turn === 1 ||
					t < 2
				) {
					return;
				}
				const was = (t - 2) * 10 + i;
				const step = STEP_ON / 10;
				const wx = (x0 - gen[was * 2]!) * 5;
				const wy = (y0 - gen[was * 2 + 1]!) * 5;
				const vx = wx + turn * ((stX - x0) / step - wx);
				const vy = wy + turn * ((stY - y0) / step - wy);
				if (offFloor(x0, y0, vx / 10, 0) || offFloor(x0, y0, 0, vy / 10)) {
					return;
				}
				stX = x0 + vx * step;
				stY = y0 + vy * step;
				stTurn =
					STEP_TURN *
					Math.hypot(stX - x0 - STEP_ON * tx, stY - y0 - STEP_ON * ty);
			});
			// (With the ball in the air, not into its way: as far off what is left
			// of it, to where it is caught, as BALL_ROOM keeps the moves - and no
			// farther out of his step for it than he can go.)
			const offItsWay = (x: number, y: number): [number, number] => {
				const fl = flight;
				if (!fl || BR.gap <= 0 || i === fl.from || i === fl.to) {
					return [x, y];
				}
				const cx = wayAt(fl.to, fl.c, 0);
				const cy = wayAt(fl.to, fl.c, 1);
				const gone = Math.max(0, (t - fl.go) / (fl.c - fl.go));
				const hx = wayBetween(fl.from, fl.go, 0);
				const hy = wayBetween(fl.from, fl.go, 1);
				const bx = hx + (cx - hx) * gone;
				const by = hy + (cy - hy) * gone;
				const long = Math.hypot(cx - bx, cy - by);
				if (long <= 2 * BR.ends) {
					return [x, y];
				}
				const ux = (cx - bx) / long;
				const uy = (cy - by) / long;
				const along = (x - bx) * ux + (y - by) * uy;
				if (along < BR.ends || along > long - BR.ends) {
					return [x, y];
				}
				const aside = (y - by) * ux - (x - bx) * uy;
				// (To the side of it he is on.)
				const side = (y0 - by) * ux - (x0 - bx) * uy >= 0 ? 1 : -1;
				const more = Math.min(BALL_ASIDE, Math.max(0, BR.gap - aside * side));
				return [x - uy * side * more, y + ux * side * more];
			};
			// THEIRS, EACH HIS OWN STEP among NBA men in his place: the man on the
			// ball, or on the one it is in the air to (guardStep.ts), and the rest off
			// it (helpStep.ts). (Not a man on a closeout: he runs one an NBA man ran.)
			//
			// (With the ball `u`'s: it has been his so long, or is in so long, s;
			// `pass`, what he knows of one about to go or just gone.
			// `strays`: how far off the likeliest he is, see below.)
			const stepOn = (
				u: number,
				held: number,
				air: number,
				strays: ArrayLike<number>,
				pass: Passing & { mine: boolean },
			): [number, number] | undefined => {
				const g = S.MU[t * 10 + u]!;
				const onIt = i === g;
				const w = onIt ? guardW : helpStepW;
				const r = rimFrom(t, u);
				if (
					w <= 0 ||
					t + (onIt ? STEP_ON : HELP_TILL) > rel ||
					(onIt && flOn) ||
					r < 4 ||
					r > GUARD_OUT ||
					(onIt && manApart(t, i, u) > GUARD_NEAR)
				) {
					return;
				}
				// (Where m is at tenth f, for all he has seen of it.)
				const [late, lateRest] = lateFor(i, t, u);
				let ownMan = -1;
				for (let m = 0; m < 10; m++) {
					if (off[m] && S.MU[t * 10 + m] === i) {
						ownMan = m;
					}
					lates[m] = m === i || !off[m] ? 0 : m === ownMan ? late : lateRest;
				}
				// (And off the man it goes to next he helps: that much nearer him
				// than he is, he takes himself to be - reads.ts helpsOff.)
				let sagX = 0;
				let sagY = 0;
				if (
					helpW > 0 &&
					!onIt &&
					ownMan >= 0 &&
					ownMan !== u &&
					leftGoes[ownMan]! < 30
				) {
					const sag =
						helpW *
						helpsOff(
							wits[i]!,
							tpOf(ownMan),
							leftWhat[ownMan]!,
							leftGoes[ownMan]!,
							cfg.left,
						);
					const hx = (gen[(t * 10 + u) * 2]! + RIM_X) / 2;
					const hy = (gen[(t * 10 + u) * 2 + 1]! + RIM_Y) / 2;
					const dx = hx - gen[(t * 10 + ownMan) * 2]!;
					const dy = hy - gen[(t * 10 + ownMan) * 2 + 1]!;
					const d = Math.max(1, Math.hypot(dx, dy));
					// (Not all the way there, and past it.)
					const by = Math.min(sag, Math.max(0, d - 6));
					sagX = (dx * by) / d;
					sagY = (dy * by) / d;
				}
				const seen = (m: number, f: number, c: 0 | 1): number =>
					whereSeen(gen, m, f, c, lates[m]!) -
					(m === i ? (c === 0 ? sagX : sagY) : 0);
				const from = (m: number, k: number, f = t): [number, number] => [
					seen(m, f, 0) - seen(k, f, 0),
					seen(m, f, 1) - seen(k, f, 1),
				];
				const toRim = (f = t): [number, number] => [
					RIM_X - seen(u, f, 0),
					RIM_Y - seen(u, f, 1),
				];
				// (How m has gone over the 0.2 s to tenth f. Ahead of it, as he goes
				// now: how he will go next, guessed too, shook the man who guessed.)
				const went = (m: number, f = t): [number, number] => {
					const by = Math.max(0, lates[m]!);
					return [
						(whereSeen(gen, m, f, 0, by) - whereSeen(gen, m, f - 2, 0, by)) * 5,
						(whereSeen(gen, m, f, 1, by) - whereSeen(gen, m, f - 2, 1, by)) * 5,
					];
				};
				const ball = [went(u), went(u, t - 2)];
				const loose = strayAt(Math.hypot(ball[0]![0], ball[0]![1]));
				const offBy = (k: 0 | 1): number =>
					loose *
					((onIt ? GUARD_OFF : HELP_STRAY) * strays[k]! +
						(onIt ? GUARD_OWN[k]! : HELP_OWN) * strays[k + 2]!);
				const offIn = offBy(0);
				const offAcross = offBy(1);
				// (Who has it shoots it off this hold, so soon.)
				const soon =
					u === shooter && !(holder === u && plan && plan.j !== u)
						? Math.max(0, SHOT_SOON - (rel - t + (onIt ? late : lateRest)) / 10)
						: 0;
				const far = rSpot >= SHOT_OUT;
				const jumps = far ? soon : 0;
				const inside = far ? 0 : soon;
				if (onIt) {
					return guardStep(
						{
							toRim: toRim(),
							at: from(i, u),
							ball,
							went: [went(i), went(i, t - 2), went(i, t - 4)],
							held,
							air,
							wide: gen[(t * 10 + u) * 2 + 1]! - RIM_Y,
							jumps,
							inside,
							pass,
						},
						offIn,
						offAcross,
					);
				}
				let mine = -1;
				const others: [number, number][] = [];
				const mates: Helping["mates"] = [];
				for (let m = 0; m < 10; m++) {
					if (off[m] && S.MU[t * 10 + m] === i) {
						mine = m;
					} else if (!off[m] && m !== i) {
						mates.push({ at: from(m, i), went: went(m) });
						if (m !== g) {
							others.push(from(m, u));
						}
					}
				}
				if (mine < 0) {
					return;
				}
				// (His man is to catch it and shoot, so soon.)
				const his =
					mine === shooter ? Math.max(0, MINE_SOON - (rel - t) / 10) : 0;
				// (Since when the man on it has been off the line, tenths.)
				let since = 0;
				while (
					since < 16 &&
					since < t &&
					goneBy(toRim(t - since), from(g, u, t - since))
				) {
					since++;
				}
				return helpStep(
					{
						toRim: toRim(),
						on: from(g, u),
						at: from(i, u),
						others,
						mates,
						ball,
						went: [went(i), went(i, t - 2)],
						onWent: went(g),
						man: from(mine, i),
						manWent: went(mine),
						since: since / 10,
						held,
						air,
						jumps,
						inside,
						mineJumps: far ? his : 0,
						mineInside: far ? 0 : his,
						pass,
						...(far && rel - t < MINE_SOON * 10
							? {
									shot: {
										soon: MINE_SOON - (rel - t) / 10,
										at: [spot[0] - x0, spot[1] - y0] as [number, number],
									},
								}
							: undefined),
					},
					offIn,
					offAcross,
				);
			};
			apart(() => {
				const u = holder >= 0 ? holder : flight ? flight.to : -1;
				if (off[i] || u < 0 || inOnIt || t < 6 || onRun) {
					return;
				}
				const w = i === S.MU[t * 10 + u] ? guardW : helpStepW;
				const air = holder < 0 && flight ? Math.max(0, flight.c - t) / 10 : 0;
				const held = holder < 0 ? 0 : (t - Math.max(caughtAt, 0)) / 10;
				// (Off the likeliest: from step to step, and his own way of it.)
				const on = guardFor[i] === t - 2;
				const keep = on ? GUARD_OWN_KEEP : 0;
				guardFor[i] = t;
				for (let at = i * 4; at < i * 4 + 2; at++) {
					guardU[at] = (on ? GUARD_KEEP : 0) * guardU[at]! + guardRng.normal();
					guardU[at + 2] =
						keep * guardU[at + 2]! +
						Math.sqrt(1 - keep * keep) * guardRng.normal();
				}
				const strays = guardU.subarray(i * 4, i * 4 + 4);
				// (He takes a pass in at a moment of his own: takesIn.ts. The last
				// one, on its way or caught; and the next, if one is about to go.)
				const late = seeing ? (ownLate(wits[i]!) - ownLate(ORDINARY)) / 10 : 0;
				const last = takes ? (flight ?? caught) : undefined;
				const from = last && last.from !== u ? last.from : -1;
				const gone =
					from < 0 ? Infinity : (t - (flight ? flight.f0 : caught!.at)) / 10;
				const next =
					takes && !flight && plan && plan.j !== u ? plan : undefined;
				let goes = Infinity;
				if (next) {
					const d = Math.hypot(
						next.lx - gen[(t * 10 + u) * 2]!,
						next.ly - gen[(t * 10 + u) * 2 + 1]!,
					);
					goes =
						Math.max(0, next.c - Math.max(flightFrames(d), airLeast(d)) - t) /
						10;
				}
				const tell = {
					soon: Math.max(0, 1 - goes / PASS_FROM),
					just: Math.max(0, 1 - gone / PASS_TILL),
					mine: next !== undefined && i === S.MU[t * 10 + next.j],
				};
				const share = (
					to: number,
					of: number,
					since: number,
					caughtBy: number,
					U: number[],
				) =>
					takenIn(
						since,
						i === S.MU[t * 10 + to]
							? to === shooter &&
								rSpot >= TAKES_SHOT_OUT &&
								rel - caughtBy < TAKES_SHOT_SOON
								? "shoots"
								: "his"
							: i === S.MU[t * 10 + of]
								? "passer"
								: "rest",
						U[i]!,
						late,
					);
				const over = (
					one: [number, number] | undefined,
					two: [number, number] | undefined,
					by: number,
				): [number, number] | undefined =>
					one && two
						? [one[0] + (two[0] - one[0]) * by, one[1] + (two[1] - one[1]) * by]
						: by >= 0.5
							? two
							: one;
				let v = stepOn(u, held, air, strays, { ...tell, from: false });
				if (gone < TAKES_DONE) {
					const by = share(
						u,
						from,
						gone,
						flight ? flight.c : caughtAt,
						flight ? takeU : caught!.U,
					);
					if (by < 1) {
						const had = flight ? Math.max(caughtAt, 0) : caught!.had;
						v = over(
							stepOn(from, (t - had) / 10, 0, strays, { ...tell, from: true }),
							v,
							by,
						);
					}
				}
				if (next && goes < TAKES_FROM) {
					const by = share(next.j, u, -goes, next.c, takeU);
					if (by > 0) {
						v = over(
							v,
							stepOn(next.j, 0, Math.max(0, next.c - t) / 10, strays, {
								...tell,
								from: false,
							}),
							by,
						);
					}
				}
				if (!v) {
					return;
				}
				const onX = (x0 - gen[((t - 2) * 10 + i) * 2]!) * 5;
				const onY = (y0 - gen[((t - 2) * 10 + i) * 2 + 1]!) * 5;
				v = [v[0] + (onX - v[0]) * LEGS_KEEP, v[1] + (onY - v[1]) * LEGS_KEEP];
				// (And as near the man about to shoot it as the look he is to have of
				// it: shotLook.ts.)
				if (r.look && i !== onShooter && toRel <= LOOK_FROM) {
					const by = toTheLook(
						r.look.off,
						x0 - spot[0],
						y0 - spot[1],
						v[0],
						v[1],
						toRel,
						i === S.MU[t * 10 + shooter],
						holder === shooter && fromInside
							? groundGiven(
									inWay(
										gen[(t * 10 + shooter) * 2]!,
										gen[(t * 10 + shooter) * 2 + 1]!,
										x0,
										y0,
									),
								)
							: 0,
						cfg.lookMost ?? LOOK_MOST,
					);
					v = [v[0] + by[0], v[1] + by[1]];
				}
				stW = w;
				[stX, stY] = offItsWay(
					x0 + (v[0] * STEP_ON) / 10,
					y0 + (v[1] * STEP_ON) / 10,
				);
				stTurn =
					STEP_TURN *
					Math.hypot(stX - x0 - STEP_ON * tx, stY - y0 - STEP_ON * ty);
			});
			// (A coverage new to him: not on with the move he was in.)
			if (cvK >= 0) {
				usKey = 40 + 2 * cvK + (covers[cvK]!.set ? 1 : 0);
			}
			// (His last tenth, in his frame, a tenth's worth: how far each
			// move's first tenth is off going on as he was.)
			const ux = tx * c + ty * s;
			const uy = -tx * s + ty * c;
			// ON HIS WAY (oneWay.ts): a mate with nothing else to do goes to his
			// key by the smoothest way there from how he is going, the nearer it
			// the sooner he is due. (Not the man who has just thrown it, till it
			// is caught: what he does then goes by where it went.)
			let kpN = 0;
			let kpX = 0;
			let kpY = 0;
			let kpW = 0;
			apart(() => {
				if (
					driftW > 0 &&
					i === shooter &&
					i !== holder &&
					goal === spot &&
					rel - t > SPOT_UP_HAS &&
					!scr &&
					sdi === 0 &&
					!ofOn &&
					!cutting &&
					!(WPA[i]! <= t && t < WPD[i]!) &&
					!(holder < 0 && i === lastPasser)
				) {
					// (Off to where he will shoot his three from: DRIFT_W, oneWay.ts.)
					kpN = Math.min(AHEAD, rel - SPOT_UP_HAS - t);
					const [a, b, miss] = toSpotUp(
						Math.max(0.4, (rel - SPOT_UP_HAS - SPOT_SOONER - t) / 10),
						Math.hypot(spot[0] - x0, spot[1] - y0),
					);
					kpX = x0 + (spot[0] - x0) * a + tx * AHEAD * b;
					kpY = y0 + (spot[1] - y0) * a + ty * AHEAD * b;
					kpW = driftW / (miss * miss);
				} else if (
					oneWay &&
					keyW > 0 &&
					off[i] &&
					i !== holder &&
					!goal &&
					!scr &&
					sdi === 0 &&
					S.TE[t]! > 0 &&
					!(WPA[i]! <= t && t < WPD[i]!) &&
					!(holder < 0 && i === lastPasser)
				) {
					kpN = Math.min(AHEAD, S.TE[t]!);
					const T = S.TE[t]! / 10;
					const h = kpN / 10;
					const at = ((t + S.TE[t]!) * 10 + i) * 2;
					// (What is left to make up, and as much of it as he should.)
					const mx = S.KXY[at]! - x0 - tx * 10 * T;
					const my = S.KXY[at + 1]! - y0 - ty * 10 * T;
					const behind =
						Math.sqrt(mx * mx + my * my) / keyMost(T, mx * tx + my * ty < 0);
					const g = smoothOn(T, h) / Math.max(1, behind);
					kpX = tx * 10 * h + mx * g;
					kpY = ty * 10 * h + my * g;
					// (No farther than he can go.)
					const cap = Math.min(1, (cfg.vmax * h) / Math.hypot(kpX, kpY, 1e-6));
					kpX = x0 + kpX * cap;
					kpY = y0 + kpY * cap;
					kpW = keyW * keyHold(T);
					// (Nor on a way round over the line.)
					kpX = Math.max(LINE_IN, kpX);
					kpY = Math.min(50 - LINE_IN, Math.max(LINE_IN, kpY));
					// (Not out of where he is going in to behind the help: that goes.)
					// (And round the rim, once his man has left him or the ball is
					// driven in, it is where that has him that he goes.)
					if (
						cutting ||
						(rdOn && inNow[i]! >= 0 && !comesUp) ||
						(hfOn && Math.hypot(kpX - cX, kpY - cY) > cB)
					) {
						kpN = 0;
					}
				} else if (toCatchW > 0 && plan && goal && i === plan.j && t < plan.c) {
					// (To his catch as NBA men went to theirs: toCatch, oneWay.ts.)
					kpN = Math.min(AHEAD, plan.c - t);
					// (To shoot a three off it, as they spotted up: toSpotUp.)
					const up =
						i === shooter &&
						jumper &&
						rSpot > SHOT_KEY_THREE &&
						rel - plan.c <= SPOT_UP &&
						cfg.spotUp !== 0;
					const [a, b, miss] = up
						? toSpotUp(
								Math.max(0.4, (plan.c - SPOT_SOONER - t) / 10),
								Math.hypot(goal[0] - x0, goal[1] - y0),
							)
						: toCatch((plan.c - t) / 10);
					kpX = x0 + (goal[0] - x0) * a + tx * AHEAD * b;
					kpY = y0 + (goal[1] - y0) * a + ty * AHEAD * b;
					kpW = toCatchW / (miss * miss);
				} else if (
					toThrowW > 0 &&
					i === holder &&
					plan &&
					!plan.hand &&
					t >= goT &&
					scrGap >= USE_NEAR &&
					S.TE[t]! > 0 &&
					!(WPA[i]! <= t && t < WPD[i]!)
				) {
					// (To where he throws it from as NBA men went there: toThrow. With a
					// screen on his man he goes as men do off one: screenUse.ts.)
					kpN = Math.min(AHEAD, S.TE[t]!);
					const [a, b, miss] = toThrow(S.TE[t]! / 10);
					const at = ((t + S.TE[t]!) * 10 + i) * 2;
					const h = kpN / AHEAD;
					kpX = x0 + (S.KXY[at]! - x0) * a * h + tx * kpN * b;
					kpY = y0 + (S.KXY[at + 1]! - y0) * a * h + ty * kpN * b;
					kpW = toThrowW / (miss * miss);
				}
			});
			// (What the scoring below divides by - the same for every move:
			// worked out once, as it was each time.)
			const accelVar2 = 2 * accelSig * accelSig;
			const gVar2 = 2 * cfg.gsig * cfg.gsig;
			const bodyVar2 = 2 * BODY_SIG * BODY_SIG;
			const ballGap = BR.gap;
			const ballVar2 = 2 * BR.sig * BR.sig;
			const keepW = cfg.keepW ?? 1;
			const screenVar2 = 2 * SCREEN_SIG * SCREEN_SIG;
			const contVar2 = 2 * contSig * contSig;
			// (Just caught it: his pace held to his place among NBA men's
			// after a catch like his, each tenth of the move still inside
			// the first PACE_K of it.)
			let paceN = 0;
			if (i === holder && paceC[i]! >= 0) {
				for (let d = 1; d <= AHEAD; d++) {
					const k = t - caughtAt + d;
					if (k > PACE_K) {
						break;
					}
					paceBy[d] = paceAt(paceC[i]!, k, paceP[i]!) + PACE_BAND;
					paceN = d;
				}
			}
			// (Due at his place by the smoothest way there: oneWay.ts.)
			// (Holding it: straight there, and there from then on - off nobody's
			// screen, and not away from the man coming up to him.)
			const holding = i === holder && t < goT;
			usOn &&= !holding;
			let wpPace = WPP[i]!;
			if (oneWay && !holding && WPA[i]! <= t && t < WPD[i]! - AHEAD) {
				const T = (WPD[i]! - t) / 10;
				const h = AHEAD / 10;
				wpPace =
					leftOf(WPX[i]! - x0, WPY[i]! - y0, tx * 10, ty * 10, T, h) / (T - h);
			}
			// HE GOES ON THE WAY HE IS GOING (goOn.ts): no farther off it than
			// his own draw among NBA men at his pace, whatever he is told -
			// due at a catch or his shot, going out at a man who is, or making
			// the way for the pass to the shooter, no farther than any of them.
			// (With no floor left to go on over, or a pass coming by him, he
			// turns as hard as he can: scoreAccel. The man with it is held
			// harder, and near a line no farther than any of them.)
			const has = i === holder;
			const line = offFloor(x0, y0, tx, ty, farthest);
			const goW =
				ballBy || (line && !has) || cfg.goOnW === 0
					? 0
					: has
						? GO_ON_BALL_W
						: (cfg.goOnW ?? GO_ON_W);
			// (In a screen, farther: screenGives.)
			const gives =
				off[i] && !has
					? Math.max(
							wkOn ? screenGives(-sTo, SETS_FROM) : 1,
							setFrom[i]! >= 0 && setFrom[i]! <= t
								? screenGives(t - setFrom[i]!, SETS_FROM)
								: 1,
							run?.sc.spot ? screenGives(t - run.at, USES_FROM) : 1,
						)
					: 1;
			let goR = 0;
			apart(() => {
				if (goW > 0) {
					const on = off[i] ? i === ob : ob >= 0 && i === S.MU[t * 10 + ob];
					const keep2 = off[i] && i !== holder ? GO_ON_KEEP ** 2 : GO_ON_KEEP;
					goU[i] =
						keep2 * goU[i]! + Math.sqrt(1 - keep2 * keep2) * goRng.normal();
					goR = goOnFar(
						goOnWho(!!off[i], on),
						10 * Math.hypot(tx, ty),
						normalCdf(goU[i]!),
						off[i]
							? (has ? line || holding : olO >= 0) ||
									(goal !== undefined &&
										dueAt - t <= (has ? GO_ON_BALL_DUE : GO_ON_DUE))
							: shotOn || i === beatM || (on && holder < 0),
						off[i] && !has ? GO_ON_MOST_OFF : undefined,
					);
					goR *= gives;
					if (stW > 0) {
						goR = Math.max(
							goR,
							Math.min(
								stTurn + GO_ON_MORE,
								goOnFar(goOnWho(true, on), 10 * Math.hypot(tx, ty), 1, true),
							),
						);
					}
					// (On a whole way in or off a screen, as hard as it goes there: an
					// NBA man's own.)
					if (cutting) {
						const asks = Math.hypot(cX - x0 - cH * tx, cY - y0 - cH * ty);
						goR = Math.max(
							goR,
							Math.min(
								asks + GO_ON_MORE,
								goOnFar(goOnWho(true, on), 10 * Math.hypot(tx, ty), 1, true),
							),
						);
					}
					if (atScr) {
						// (What his screen asks of him, as he can do it from here. How
						// far off going on its pace takes him, and coming round to the
						// way it has him go, half of it now and the rest as he looks
						// next: he may go as much farther off it than his draw, no
						// harder than NBA men in a hurry.)
						const ground = 4 * Math.hypot(tx, ty);
						const turn =
							uiW > 0 && ground > 0.1
								? Math.acos(
										Math.max(
											-1,
											Math.min(1, (4 * (ux * uiX + uy * uiY)) / ground),
										),
									)
								: 0;
						const by =
							GO_ON_ROUND * Math.max(0, turn - Math.acos(Math.max(-1, uiA)));
						const to = Math.max(usA, Math.min(usB, ground));
						const takes = Math.sqrt(
							Math.max(
								0,
								ground * ground + to * to - 2 * ground * to * Math.cos(by),
							),
						);
						goR = Math.max(
							goR,
							Math.min(
								takes + GO_ON_MORE,
								goOnFar(goOnWho(true, on), 2.5 * ground, GO_ON_HARD, false),
							),
						);
						// (And no more ground, nor less, than any way he can go has, nor
						// nearer that way than he can turn.)
						const [least, most] = goOnGround(ground, goR);
						usA = Math.min(usA, most);
						usB = Math.max(usB, least);
						if (goR < ground) {
							const reach = Math.asin(goR / ground);
							uiA = Math.min(uiA, Math.cos(Math.max(0, turn - reach)));
							uiB = Math.max(uiB, Math.cos(Math.min(Math.PI, turn + reach)));
						}
					}
				}
			});
			// A MAN SETTLES (steady.ts): he goes on much as he is going, the
			// harder the change the less likely. (Not with a pass coming by him, nor
			// on his run out at a shooter: that is an NBA man's own, starts and
			// stops and all. In a screen, by what it gives. And the shooter's last way
			// to his shot is the shot's: held then, twice as many plays missed its
			// spot and had to be played over.)
			const seOf = off[i]
				? has
					? 3
					: 2
				: ob >= 0 && i === S.MU[t * 10 + ob]
					? 1
					: 0;
			// (Coming to set a screen he runs to where it is and stops dead there:
			// none of what keeps other men on a run or at a stand.)
			const more = wkOn || sdi > 0 ? 0 : 1;
			const going = 10 * Math.hypot(tx, ty);
			const seBy =
				ballBy ||
				onRun ||
				onPost ||
				cutting ||
				(i === shooter && rel - t < SHOT_ITS_OWN)
					? 0
					: ((cfg.steadyW ?? STEADY_W)[i === shooter ? 3 : seOf] ?? 0) /
						(gives * gives);
			const seW =
				seBy *
				(1 + more * atAStand(going, (cfg.steadyStill ?? STEADY_STILL)[seOf]!));
			const lnR =
				seBy * more * atARun(going, (cfg.steadyRun ?? STEADY_RUN)[seOf]!);
			const seOn = (cfg.steadyOn ?? STEADY_ON)[seOf]!;
			const way = (k: number, xy: number) =>
				gen[(k * 10 + i) * 2 + xy]! - gen[((k - 2) * 10 + i) * 2 + xy]!;
			const [arX, arY] =
				t < ARC_OVER + 2
					? [ux, uy]
					: roundWith(
							ux,
							uy,
							way(t - ARC_OVER, 0) / 2,
							way(t - ARC_OVER, 1) / 2,
							way(t, 0) / 2,
							way(t, 1) / 2,
							(cfg.steadyArc ?? STEADY_ARC)[seOf]!,
						);
			scoreMoves({
				sums,
				K,
				l,
				lg,
				temp,
				C4,
				accelSig,
				ux,
				uy,
				accelFree,
				accelVar2,
				goR,
				goW,
				canR: off[i] && goW > 0 && cfg.asCan !== 0 ? goR : Infinity,
				seW,
				seOn,
				lnR,
				arX,
				arY,
				cH,
				cX,
				cY,
				cA,
				cB,
				cW,
				rdOn,
				rdX,
				rdY,
				rdA,
				rdB,
				rdW,
				hfOn,
				hfX,
				hfY,
				hfR,
				hpW: hisIn
					? HIS_IN_W
					: off[i]
						? roomOn
							? orW
							: clearOn
								? clW
								: inW
						: hpW,
				plOn,
				plX,
				plY,
				plR,
				plW: off[i] ? plOffW : plW,
				dpX,
				dpY,
				legs: gLegs,
				gVar2,
				x0,
				y0,
				c,
				s,
				lineOn,
				AHEAD,
				lX,
				lY,
				lA,
				lB,
				lnW,
				rnOn,
				rnX,
				rnY,
				rnCos,
				rnSin,
				rnW,
				flOn,
				flCos,
				flSin,
				sdOn,
				sdR,
				sdA,
				sdB,
				sdW,
				usOn,
				usA,
				usB,
				usW,
				uiW,
				uiX,
				uiY,
				uiA,
				uiB,
				stW,
				stX,
				stY,
				ofOn,
				ofA,
				ofX,
				ofY,
				ofB,
				ofD,
				ofW,
				wpW:
					owW > 0
						? owW
						: run && t >= run.at && usOn
							? (cfg.offWpW ?? OFF_WP_W)
							: off[i] && setFor[i]! >= 0 && t >= setEnd[i]! && t < setTo[i]!
								? (cfg.scrOffW ?? SCR_OFF_W)
								: 1,
				olO,
				olD,
				OL,
				laneOff,
				beatM,
				shooter,
				i,
				rel,
				t,
				wayAt,
				inWay,
				beatRk,
				beatTab,
				beatW,
				pullOn: pullOn && !onShot && !onPost,
				outOf,
				pullR,
				pullTab,
				pullW,
				keepW,
				gap,
				bodyVar2,
				ballGap,
				ballVar2,
				sdi,
				sSet,
				sStill,
				sOff,
				sgx,
				sgy,
				sHip,
				sHx,
				sHy,
				screenVar2,
				sLeft,
				sPace,
				wkOn,
				wkA,
				wkB,
				wkW,
				// (Not a man in a coverage: his place is there.)
				wpN:
					owW > 0
						? owN
						: cvK < 0 && !inOnIt && !wayOff && WPA[i]! <= t && t < WPD[i]!
							? Math.min(AHEAD, WPD[i]! - t)
							: 0,
				wpLeft:
					owW === 0 && t < WPD[i]!
						? (WPD[i]! - t - Math.min(AHEAD, WPD[i]! - t)) / 10
						: 0,
				wpPace,
				wpAbout: owW > 0 ? ROLL_NEAR : holding ? HOLD_ABOUT : 0,
				wpX: owW > 0 ? owX : WPX[i]!,
				wpY: owW > 0 ? owY : WPY[i]!,
				kpN,
				kpX,
				kpY,
				kpW,
				cfg,
				goal: onShot || onPost ? undefined : goal,
				edge: edge || onShot || onPost,
				brake,
				dueD,
				dueAt,
				far,
				farAt,
				settle,
				inside,
				IN,
				tenthOf,
				left,
				rSpot,
				drive,
				driveAt,
				spotOff,
				paceN: onShot || onPost ? 0 : paceN,
				paceBy,
				paceW: cfg.catchPaceW ?? PACE_W,
			});
			// (Nothing new since he chose it: the ball in the same man's
			// hands, no shot to come out on, no screen come up or set for
			// him.)
			const into =
				contSig > 0 &&
				t > t0 &&
				halfway[i] === 1 &&
				!shotOn &&
				holder >= 0 &&
				contSeen[i] === holder &&
				(usKey === 0 || contScr[i] === usKey);
			if (into) {
				const goingOn = (): void => {
					// (Where the rest of his move has him, in his frame now - and
					// each move by how near its start goes there.)
					for (let h = 0; h < CONT_HALF; h++) {
						const rx = gen[((t + h + 1) * 10 + i) * 2]! - x0;
						const ry = gen[((t + h + 1) * 10 + i) * 2 + 1]! - y0;
						contAt[2 * h] = rx * c + ry * s;
						contAt[2 * h + 1] = -rx * s + ry * c;
					}
					sums.going(contAt, contVar2);
				};
				goingOn();
			}
			keepRules(t, i, x0, y0, c, s);
			const k = sums.pick(rng.next());
			// (The move he knows nearest where he is to be `putN` tenths on, put
			// right to it: his next step, or the run he is on out at a shooter.)
			let putN = 0;
			let toX = 0;
			let toY = 0;
			let most = 0;
			if (stW > 0) {
				putN = STEP_ON;
				toX = stX;
				toY = stY;
				most = STEP_PUT;
			} else if (onRun) {
				putN = cH;
				toX = cX;
				toY = cY;
				most = RUN_PUT;
			} else if (onShot || onPost) {
				putN = cH;
				toX = cX;
				toY = cY;
				most = SHOT_RUN_PUT;
			} else if (cutting) {
				putN = cH;
				toX = cX;
				toY = cY;
				most = CUT_PUT;
			}
			let putX = 0;
			let putY = 0;
			if (putN > 0) {
				const mx = C4[k * 8 + 2 * (putN - 1)]!;
				const my = C4[k * 8 + 2 * (putN - 1) + 1]!;
				const ex = toX - (x0 + mx * c - my * s);
				const ey = toY - (y0 + mx * s + my * c);
				const e = Math.max(1e-6, Math.hypot(ex, ey));
				const share = Math.min(most, e) / e;
				putX = ex * share;
				putY = ey * share;
			}
			let heldX = 0;
			let heldY = 0;
			for (let d = 1; d <= AHEAD; d++) {
				const mx = C4[k * 8 + 2 * (d - 1)]!;
				const my = C4[k * 8 + 2 * (d - 1) + 1]!;
				const put = putN > 0 ? Math.min(1, d / putN) : 0;
				const at = ((t + d) * 10 + i) * 2;
				const gx = x0 + mx * c - my * s + putX * put;
				const gy = y0 + mx * s + my * c + putY * put;
				// (Off it, the rest of the move from where it held him - not from
				// where he would have been without it: 4 ft on in a tenth.)
				gen[at] = gx + heldX;
				gen[at + 1] = gy + heldY;
				// (On a whole way in, on it every tenth, from where he is to where
				// this move ends: the moves he knows end where it has him, and
				// started and stopped him every 0.4 s getting there.)
				if (cutting) {
					const on = cutOn[i]!;
					const now = cutPlace(on, THE_RIM, t);
					const to = cutPlace(on, THE_RIM, t + d);
					const by = cutPlace(on, THE_RIM, t + AHEAD);
					const w = d / AHEAD;
					const e = k * 8 + 2 * (AHEAD - 1);
					const ex = x0 + C4[e]! * c - C4[e + 1]! * s + putX;
					const ey = y0 + C4[e]! * s + C4[e + 1]! * c + putY;
					gen[at] = to.x + (x0 - now.x) * (1 - w) + (ex - by.x) * w;
					gen[at + 1] = to.y + (y0 - now.y) * (1 - w) + (ey - by.y) * w;
				}
				// (Within his screen's hold while he holds it: a screen is
				// set where it was set. One on a whole way off it is held by that:
				// kept to a circle and let go, he jolted.)
				if (
					!cutting &&
					setFrom[i]! >= 0 &&
					t + d > setFrom[i]! &&
					t + d <= setEnd[i]!
				) {
					gen[at] = gx;
					gen[at + 1] = gy;
					onHold(
						t + d,
						i,
						gen[(setFrom[i]! * 10 + i) * 2]!,
						gen[(setFrom[i]! * 10 + i) * 2 + 1]!,
					);
					heldX = gen[at]! - gx;
					heldY = gen[at + 1]! - gy;
				}
			}
			upto[i] = t + AHEAD;
			contSeen[i] = holder;
			contScr[i] = usKey;
		};
		for (const [q, i] of due.entries()) {
			decide(q, i);
		}
	}
	carryBodies();
	const frames: LearnedFrame[] = [];
	for (let f = t0; f < T; f++) {
		frames.push({
			t: (f - t0) / 10,
			xy: gen.slice(f * 20, f * 20 + 20),
			ball: [gball[f * 3]!, gball[f * 3 + 1]!, gball[f * 3 + 2]!],
			holder: hd[f]!,
			dribbles: hd[f]! >= 0 && onIt[f] === 1,
			mu: S.MU.slice(f * 10, f * 10 + 10),
		});
	}
	const shotMiss =
		holder === shooter
			? Math.hypot(
					gen[(rel * 10 + shooter) * 2]! - spot[0],
					gen[(rel * 10 + shooter) * 2 + 1]! - spot[1],
				)
			: Infinity;
	const out =
		runOn &&
		runOn.rel === rel &&
		stillOn(runOn, rel, {
			x: gen[(rel * 10 + runOn.i) * 2]!,
			y: gen[(rel * 10 + runOn.i) * 2 + 1]!,
		})
			? { m: runOn.i, run: runOn.run }
			: undefined;
	// (He did back his man down: postUp.ts.)
	const backedIn = (): boolean => {
		const row = (m: number) =>
			Array.from({ length: rel - caughtAt + 1 }, (_, k): [number, number] => {
				const at = ((caughtAt + k) * 10 + m) * 2;
				return [gen[at]! - RIM_X, gen[at + 1]! - RIM_Y];
			});
		return postWorked(
			row(shooter),
			off.flatMap((o, m) => (o ? [] : [row(m)])),
		);
	};
	const hisRun =
		shotRun?.rel === rel &&
		holder === shooter &&
		onShotRun(shotRun, rel, {
			x: gen[(rel * 10 + shooter) * 2]!,
			y: gen[(rel * 10 + shooter) * 2 + 1]!,
		})
			? shotRun.run
			: undefined;
	return {
		frames,
		endHolder: holder,
		shotMiss,
		caughtLate: holder === shooter && caughtAt > rel - lastF,
		screens,
		actions,
		sets,
		...(out ? { out } : {}),
		...(hisRun === undefined ? {} : { hisRun }),
		reads: (reads ?? []).map((q) => ({ ...q, at: Math.max(0, q.at - t0) })),
		post: postL > 0 && holder === shooter && rel - caughtAt >= POST_LEAST,
		posted: postL > 0 && holder === shooter && backedIn(),
	};
};
