import type { TeamDay } from "../../../../../common/teamDay.ts";
import type { TeamDayMode, TestScene } from "./setting.ts";

// WHERE THE TEAM IS SEEN TODAY (see common/teamDay.ts for what it is doing):
// each day's place, built so far - none for a day with no place of its own
// yet (nothing shows). A place to look at, on every day, if it is asked for
// (see setting.ts).
export type SceneId = TestScene;

// THE PLACES OF ITS TIME: before 1980 its locker room is an old one (tile,
// wood stalls, a bench, home or away - see lockerScene.ts); before 1990 no
// team flew its own plane or had a practice facility of its own, and those
// days are their line alone, till what they looked like is built.
export const OLD_ROOM_BEFORE = 1980;
export const OWN_PLANE_FROM = 1990;
export const OWN_GYM_FROM = 1990;
// (A coach as it is now - see bus.py - from when they were.)
export const BUS_FROM = 1990;
const before = (day: TeamDay, year: number) =>
	day.season !== undefined && day.season < year;
const gym = (day: TeamDay) => (before(day, OWN_GYM_FROM) ? undefined : "gym");
// A game day on the road, one in three: on the bus to the building (one
// game the shootaround, one the locker room, one the bus - each seen over a
// season).
const onTheBus = (day: TeamDay) =>
	day.road === true &&
	day.game !== undefined &&
	day.game.gid % 3 === 2 &&
	!before(day, BUS_FROM);

const lockerOf = (day: TeamDay) =>
	before(day, OLD_ROOM_BEFORE) ? "oldLocker" : "locker";
// A day off: in its training room for treatment and to get loose - one in
// three, hanging out in its locker room instead (Alex 2026-12-02: "training
// room/locker room hangout on off chill days"). Over the All-Star break,
// the training room ("getting stretched in the training rooms"). Before
// its own facility, its locker room.
const offDay = (day: TeamDay) =>
	before(day, OWN_GYM_FROM) ||
	(day.game !== undefined && day.game.gid % 3 === 0)
		? lockerOf(day)
		: "training";
const allStar = (day: TeamDay) =>
	before(day, OWN_GYM_FROM) ? lockerOf(day) : "training";

const SCENE_OF: Partial<
	Record<TeamDay["kind"], (day: TeamDay) => SceneId | undefined>
> = {
	// (Every day flying out on its plane - the hotel's lobby only a place to
	// look at: see setting.ts.)
	plane: (day) => (before(day, OWN_PLANE_FROM) ? undefined : "plane"),
	// (Its own, at home; the visitors' room in somebody else's building.)
	lockerRoom: (day) =>
		onTheBus(day)
			? "bus"
			: before(day, OLD_ROOM_BEFORE)
				? "oldLocker"
				: !day.game || day.game.homeTid === day.tid
					? "locker"
					: "visitors",
	// After its game: the same room, its game over (see lockerScene.ts).
	postgame: (day) =>
		before(day, OLD_ROOM_BEFORE)
			? "oldLocker"
			: !day.game || day.game.homeTid === day.tid
				? "locker"
				: "visitors",
	shootaround: (day) => (onTheBus(day) ? "bus" : "shootaround"),
	// A day off between games (the first of two or more), and the All-Star
	// break (see offDay).
	recovery: offDay,
	allStarBreak: allStar,
	// Its own gym: at practice, at camp; a few of them working out in the
	// offseason; nobody, its season over (see gymScene.ts gymDayOf).
	// (On the road, a college's - see roadGymScene.ts.)
	practice: (day) => (gym(day) && day.road ? "roadGym" : gym(day)),
	trainingCamp: gym,
	workouts: gym,
	seasonOver: gym,
	// Its front office in its war room, the days its work is done there
	// (see warRoomScene.ts warDayOf).
	tradeDeadline: () => "warRoom",
	draftLottery: () => "warRoom",
	draft: () => "warRoom",
	freeAgency: () => "warRoom",
	// Its players, its general manager and head coach in the press room the
	// morning after its season is over (see podiumScene.ts).
	exitInterviews: () => "podium",
};

export const sceneOf = (day: TeamDay, mode: TeamDayMode): SceneId | undefined =>
	mode === "on" ? SCENE_OF[day.kind]?.(day) : mode;
