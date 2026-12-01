import type { TeamDay } from "../../../../../common/teamDay.ts";
import type { TeamDayMode, TestScene } from "./setting.ts";

// WHERE THE TEAM IS SEEN TODAY (see common/teamDay.ts for what it is doing):
// each day's place, built so far - none for a day with no place of its own
// yet (its line alone shows). A place to look at, on every day, if it is
// asked for (Global Settings).
export type SceneId = TestScene;

const SCENE_OF: Partial<
	Record<TeamDay["kind"], (day: TeamDay) => SceneId | undefined>
> = {
	plane: () => "plane",
	// (Its own, at home; the visitors' room in somebody else's building.)
	lockerRoom: (day) =>
		!day.game || day.game.homeTid === day.tid ? "locker" : "visitors",
	shootaround: () => "shootaround",
	// Its own gym: at practice, at camp; a few of them working out in the
	// offseason and over the All-Star break; nobody, its season over (see
	// gymScene.ts gymDayOf).
	practice: () => "gym",
	trainingCamp: () => "gym",
	workouts: () => "gym",
	allStarBreak: () => "gym",
	seasonOver: () => "gym",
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
	mode === "off" ? undefined : mode === "on" ? SCENE_OF[day.kind]?.(day) : mode;
