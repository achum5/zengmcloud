import { applyRealTeamInfo } from "../../common/applyRealTeamInfo.ts";
import { realBallOf, type RealBall } from "../../common/realBall.ts";
import {
	gearMarksFor,
	realGearFor,
	realGearOf,
} from "../../common/realGear.ts";
import { realShoesOf, shoeWornIn } from "../../common/realShoes.ts";
import {
	localBroadcasts,
	scoreBugForGame,
	type LocalBroadcasts,
} from "../../common/scoreBug.ts";
import { stockCourt } from "../../common/stockCourts.ts";
import { realTeamLooks } from "../../common/realTeamLooks.ts";
import type { TeamGear } from "../../common/playerGear.ts";
import type {
	ArenaLooks,
	CourtStyle,
	JerseySkinIds,
	Player,
	ScoreBugStyle,
	Team,
	TeamSeason,
} from "../../common/types.ts";
import type { CollegeConf, School } from "../../common/collegeTypes.ts";
import { venueName } from "../core/game/replayLooks.ts";
import getRealTeamPlayerData from "../core/league/create/getRealTeamPlayerData.ts";
import { applyRealPlayerPhotos } from "../core/league/processPlayerNewLeague.ts";
import { putRealHand } from "../core/league/realHand.ts";
import { connectLeague } from "../db/index.ts";
import { getMetaAttribute } from "../db/metaAttributes.ts";
import {
	resolveCourt,
	resolveScoreBug,
	withDecals,
	type PictureReader,
} from "./courtPictures.ts";
import { confMarksOn } from "./confMarks.ts";
import { generateFace } from "./face.ts";
import { teamLookThen } from "./realLooksThen.ts";

// AN EXHIBITION GAME'S TEAMS AND PLAYERS LOOK AS THEY DO WHERE THEY ARE FROM:
// a league's as in that league, that season; a real historical team's as a
// new real players league would have it - Global Settings' Team Info and
// Player Photos put on. (No league is open to look any of it up in, so it is
// all taken from there and goes with the game.)

type LookedUp = {
	court?: CourtStyle;
	jerseySkins?: JerseySkinIds;
	gear?: TeamGear;
	scoreBug?: ScoreBugStyle;
	ball?: RealBall;
	arena: ArenaLooks;
};

export type ExhibitionSource = {
	tid: number;
	season: number;
	// The league it is from - none, a real historical team.
	lid?: number;
	srID?: string;
	stadiumCapacity?: number;
} & Partial<
	Pick<Team, "region" | "name" | "colors" | "imgURL" | "imgURLSmall">
>;

// Real historical teams as they load, in place: named as Team Info has them,
// each player with his photo or face, his real shoes and gear.
export const dressRealTeams = async (
	teams: (Parameters<typeof applyRealTeamInfo>[0] & { players: Player[] })[],
	season: number,
) => {
	const { realPlayerPhotos, realTeamInfo } = await getRealTeamPlayerData(
		{ fileHasPlayers: true, fileHasTeams: true },
		undefined,
	);
	const shoes = await getMetaAttribute("realShoes");
	const gear = await getMetaAttribute("realGear");
	for (const t of teams) {
		if (realTeamInfo) {
			applyRealTeamInfo(t, realTeamInfo, season);
		}
		for (const p of t.players) {
			applyRealPlayerPhotos(realPlayerPhotos, p);
			putRealHand(p);
			p.face ??= generateFace({ age: season - p.born.year, pid: p.pid });
			// (All he wears is on him: there is no league to keep what everybody
			// wore that season.)
			const realShoes = shoes && realShoesOf(shoes, p.srID);
			const shoe = shoes && shoeWornIn(shoes, realShoes, p.pid, season);
			if (shoe !== undefined) {
				p.realShoes = { [season]: shoe };
			}
			const own = gear && realGearFor(realGearOf(gear, p.srID), season);
			const marks = gearMarksFor(gear?.marks, season);
			if (own || marks !== undefined) {
				p.realGear = {
					[season]: { ...(marks === undefined ? {} : { marks }), ...own },
				};
			}
		}
	}
};

const realLook = async (t: ExhibitionSource): Promise<LookedUp> => {
	const { srID, season } = t;
	const info = await getMetaAttribute("realTeamInfo");
	const looks = realTeamLooks(info, srID, season);
	const named: Pick<Team, "venue"> = {};
	if (info && srID !== undefined) {
		applyRealTeamInfo(named, info, season, { srIDOverride: srID });
	}
	return {
		...looks,
		court: looks?.court ?? stockCourt(t),
		ball: realBallOf(await getMetaAttribute("realBall"), season),
		arena: {
			capacity: t.stadiumCapacity,
			titles: [],
			retired: [],
			...(named.venue ? { named: venueName(named.venue) } : {}),
		},
	};
};

const leagueLook = async (
	{ tid, season }: ExhibitionSource,
	lid: number,
): Promise<LookedUp> => {
	const league = await connectLeague(lid);
	try {
		const attribute = async (key: "season" | "realBalls" | "collegeConfs") =>
			(await league.get("gameAttributes", key))?.value as any;
		const currentSeason: number = await attribute("season");
		const team = await league.get("teams", tid);
		const rows: TeamSeason[] = await league.getAllFromIndex(
			"teamSeasons",
			"tid, season",
			IDBKeyRange.bound([tid], [tid, []]),
		);
		const row = rows.find((ts) => ts.season === season);
		const { court, jerseySkins, gear } = teamLookThen({
			team,
			row,
			rows,
			season,
			currentSeason,
		});

		const read: PictureReader = (id) => league.get("jerseySkins", id);
		const skins: JerseySkinIds = {};
		for (const side of ["home", "away"] as const) {
			const id = jerseySkins?.[side];
			const url =
				id === undefined ||
				id.startsWith("https://") ||
				id.startsWith("http://")
					? id
					: (await read(id))?.url;
			if (url !== undefined) {
				skins[side] = url;
			}
		}
		// (Apply Team Info's for that season, or else its own now.)
		const then = season < currentSeason ? row?.realLooks : undefined;
		const scoreBug = then?.teamInfo ? then.scoreBug : team?.scoreBug;
		const venue = then?.venue ?? team?.venue;
		let floor = await resolveCourt(court, read);
		if (floor?.confSlots?.length) {
			// (A school's conference that season: see confMarks.ts.)
			const confs: CollegeConf[] = (await attribute("collegeConfs")) ?? [];
			const cid = row?.cid ?? team?.cid;
			floor = withDecals(
				floor,
				await confMarksOn(
					floor,
					confs.find((c) => c.cid === cid && !c.retired),
				),
			);
		}
		const own = (team as School | undefined)?.arena;
		return {
			court: floor,
			jerseySkins: skins,
			...(gear ? { gear } : {}),
			...(scoreBug
				? { scoreBug: (await resolveScoreBug(scoreBug, read)) ?? undefined }
				: {}),
			ball: realBallOf(await attribute("realBalls"), season),
			arena: {
				capacity: row?.stadiumCapacity,
				...(typeof row?.hype === "number" ? { hype: row.hype } : {}),
				titles: [],
				retired: [],
				...(venue ? { named: venueName(venue) } : {}),
				// (A school's building.)
				...(own ? { own } : {}),
			},
		};
	} finally {
		league.close();
	}
};

const NO_LOOK: LookedUp = { arena: { titles: [], retired: [] } };

export const exhibitionLook = async (
	t: ExhibitionSource,
): Promise<LookedUp> => {
	if (__SPORT !== "basketball") {
		return NO_LOOK;
	}
	try {
		return t.lid === undefined ? await realLook(t) : await leagueLook(t, t.lid);
	} catch (error) {
		// Cosmetic: the game's own defaults.
		console.error("Failed to load an exhibition team's look", error);
		return NO_LOOK;
	}
};

// What of it goes with the team in the box score (see TeamSeasonOverride).
export const onCourt = ({ court, jerseySkins, gear }: LookedUp) => ({
	court,
	jerseySkins,
	gear,
});

// Its broadcast (see scoreBugForGame): the teams' own score bugs, home first.
export const exhibitionBroadcast = (
	looks: readonly LookedUp[],
): { scoreBug: ScoreBugStyle | null; localBroadcasts?: LocalBroadcasts } => {
	const bugs = looks.map(({ scoreBug }, tid) => ({
		tid,
		...(scoreBug ? { scoreBug } : {}),
	}));
	return {
		scoreBug: scoreBugForGame(undefined, bugs, undefined),
		localBroadcasts: localBroadcasts(undefined, bugs, undefined),
	};
};
