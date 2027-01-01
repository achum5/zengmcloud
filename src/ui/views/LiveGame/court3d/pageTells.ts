import type { ClockGame } from "../../../../common/clockGame.ts";
import type { RealBall } from "../../../../common/realBall.ts";
import type { ArenaLooks, CourtStyle } from "../../../../common/types.ts";
import type { RosterPlayer } from "./courtInput.ts";
import type { RecapPick } from "./recapPlays.ts";
import type { TrophyShape } from "./trophyShape.ts";

// WHAT THE PAGE TELLS THE COURT OF A GAME (see wall.ts), and whether it has
// changed since it last did. Of a file with nothing else in it: the court on a
// thread of its own, the page tells it this and has no more to do with how it is
// drawn - what the court makes of it (see courtGame.ts, courtLooks.ts), and all
// that is loaded with that, it is to be without.

const sameList = (a: readonly unknown[], b: readonly unknown[]) =>
	a.length === b.length && a.every((x, i) => x === b[i]);

// THE GAME, as the page has it: its box score's gid, its play-by-play and
// who is dressed (both fixed for the game), and how it is watched - a look
// at the court or a scene of the page's own (no game), a scrimmage in a
// practice gym, a clip to a line (`until`) or a recap's plays, its periods,
// how many fouls till the bonus, the spread and whether on a neutral floor
// (for the key plays), each side's starters and key man (the pregame
// show's lead-in), and this build (for whoever plays along with it - see
// follow.ts); and how much hangs on it, should each side win it (see mood.ts
// stakesFelt).
export type GameOf = {
	gid: number | undefined;
	events: any[] | undefined;
	roster: RosterPlayer[];
	preview: boolean;
	scene: boolean;
	gym: boolean;
	until: number | undefined;
	picks: RecapPick[] | undefined;
	numPeriods: number | undefined;
	gender: "male" | "female";
	foulsUntilBonus: number[] | undefined;
	spread: number | undefined;
	neutralSite: boolean;
	starters: [number[], number[]];
	keys: [number | undefined, number | undefined];
	stake: readonly [number, number];
	// Skipped to its tip already, before the court was on the page (see
	// Court3D.tsx): no pregame show.
	straight: boolean;
	// A clip built before anything of its picture is drawn (see
	// stageCourt.ts A CLIP FIRST).
	clipFirst: boolean;
	// Its lead-in's running order: its starters called out one by one, a
	// brief one (see leadIn.ts LeadInPace).
	calls: boolean;
	brief: boolean;
	// Where across the picture each side's starters' graphic leaves it clear
	// (see leadIn.ts startersClear).
	clear: [number, number];
	build: string;
	// On the league's clock (see clockReel.ts): what it plays by.
	clock: ClockGame | undefined;
};

// (Anything of the game changed since it was last told the court.)
export const sameGame = (a: GameOf | undefined, b: GameOf): boolean =>
	!!a &&
	a.gid === b.gid &&
	a.events === b.events &&
	a.roster === b.roster &&
	a.preview === b.preview &&
	a.scene === b.scene &&
	a.gym === b.gym &&
	a.until === b.until &&
	a.picks === b.picks &&
	a.numPeriods === b.numPeriods &&
	a.gender === b.gender &&
	a.foulsUntilBonus === b.foulsUntilBonus &&
	a.spread === b.spread &&
	a.neutralSite === b.neutralSite &&
	sameList(a.starters[0], b.starters[0]) &&
	sameList(a.starters[1], b.starters[1]) &&
	sameList(a.keys, b.keys) &&
	sameList(a.stake, b.stake) &&
	a.straight === b.straight &&
	a.clipFirst === b.clipFirst &&
	a.calls === b.calls &&
	a.brief === b.brief &&
	sameList(a.clear, b.clear) &&
	a.build === b.build &&
	a.clock === b.clock;

// The home team's color, if it has none.
export const DEFAULT_PAD = "#8c1d40";

// HOW THE GAME LOOKS, as the page has it: its box score's gid and season,
// its teams [home, away] with that night's looks laid over each (see
// courtInput.ts courtTeamsOf), the jersey pictures the box score's own
// teams have now [visitors' away, home's home] (see kitArt.ts
// kitSkinChoices), the home building that night (its looks, the gate, a
// playoff game or not), the ball (see gameBall.ts), the practice gym it is
// played in, whether it is a look at the court or a scene of the page's own,
// who is dressed and each side's starters.
export type LooksOf = {
	gid: number | undefined;
	season: number | undefined;
	teams: any[];
	skinsNow: [unknown, unknown];
	arena: ArenaLooks | undefined;
	att: number | undefined;
	playoffs: boolean;
	ball: RealBall | undefined;
	practiceGym: unknown;
	// The sponsors on its boards that night, if not the home team's own (a
	// national network's game: see NationalBroadcast.arenaAds).
	boardAds: CourtStyle["arenaAds"] | undefined;
	ownScene: boolean;
	roster: RosterPlayer[];
	starters: [number[], number[]];
	// A title can be won tonight, the trophy to be presented on the floor
	// (see titleStage.ts).
	title: boolean;
	// The league's own trophy that season, if it has one.
	trophy: TrophyShape | undefined;
};

// (Anything of how the game looks changed since it was last told the
// court.)
export const sameLooks = (a: LooksOf | undefined, b: LooksOf): boolean =>
	!!a &&
	a.gid === b.gid &&
	a.season === b.season &&
	a.teams === b.teams &&
	sameList(a.skinsNow, b.skinsNow) &&
	a.arena === b.arena &&
	a.att === b.att &&
	a.playoffs === b.playoffs &&
	a.ball === b.ball &&
	a.practiceGym === b.practiceGym &&
	a.boardAds === b.boardAds &&
	a.ownScene === b.ownScene &&
	a.roster === b.roster &&
	a.title === b.title &&
	a.trophy === b.trophy &&
	sameList(a.starters[0], b.starters[0]) &&
	sameList(a.starters[1], b.starters[1]);
