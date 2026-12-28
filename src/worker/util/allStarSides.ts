import type {
	AllStarPlayer,
	AllStars,
	AllStarSide,
} from "../../common/types.ts";
import { ALL_STAR_COLORS, isAllStarGame } from "../../common/specialGames.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import g from "./g.ts";
import { getLiveShown } from "./liveGameShown.ts";

// THE ALL-STAR GAME'S TWO SIDES AS TEAMS: a name, an abbrev, a logo and
// colors like anybody's, so its cards, scores and box score are the ones every
// other game has. Home's first, as in AllStars.teams.
export const allStarSides = (
	allStars: Pick<AllStars, "teamNames" | "type"> | undefined,
): [AllStarSide, AllStarSide] => {
	const imgURL = Object.hasOwn(g, "leagueLogo") ? g.get("leagueLogo") : "";
	// (Not picked yet: numbered, as with no captains or conferences.)
	const numbered = !allStars || allStars.type === "top";
	const names = allStars?.teamNames ?? ["All-Stars 2", "All-Stars 1"];
	const sides = ([0, 1] as const).map((i): AllStarSide => {
		// (No type: from when drafting them was the only way.)
		const drafted = !numbered && allStars.type !== "byConf";
		const name = drafted ? names[i].replace("Team ", "") : names[i];
		return {
			region: drafted ? "Team" : "",
			// (Short, as a card has room for: "Western".)
			name: name.replace(/ Conference$/, ""),
			abbrev: numbered
				? `AS${i === 0 ? 2 : 1}`
				: name.slice(0, 3).toUpperCase(),
			imgURL,
			colors: ALL_STAR_COLORS[i],
		};
	}) as [AllStarSide, AllStarSide];
	if (sides[0].abbrev === sides[1].abbrev) {
		sides[1].abbrev = `${sides[1].abbrev.slice(0, 2)}2`;
	}
	return sides;
};

type Row = { season?: number; teams: readonly { tid: number }[] };

export const isAllStarRow = ({ teams }: Row) =>
	isAllStarGame(teams[0]!.tid, teams[1]!.tid);

// These games, an All-Star Game among them with its sides' names on it (and
// none of the record or rating a team has).
export const withAllStarSides = async <T extends Row>(
	games: readonly T[],
): Promise<T[]> =>
	Promise.all(
		games.map(async (game) => {
			if (!isAllStarRow(game)) {
				return game;
			}
			const sides = allStarSides(
				await idb.merged.allStars.get(game.season ?? g.get("season")),
			);
			return {
				...game,
				teams: game.teams.map((t, i) => ({
					...t,
					ovr: undefined,
					won: undefined,
					lost: undefined,
					tied: undefined,
					otl: undefined,
					branding: sides[i],
				})),
			};
		}),
	);

// Each side's man to watch, home's first: its first pick who can play.
export const allStarsToWatch = async (season: number): Promise<[any, any]> => {
	const allStars = await idb.merged.allStars.get(season);
	const liveShown = await getLiveShown();
	const best = async (side: AllStarPlayer[] | undefined) => {
		const pick = side?.find(({ injured }) => !injured);
		const p = pick && (await idb.merged.players.get(pick.pid));
		return (
			p &&
			player.format(p, {
				attrs: ["pid", "name", "injury", "abbrev", "tid"],
				ratings: ["ovr", "pos"],
				season,
				stats: ["pts", "trb", "ast"],
				showNoStats: true,
				mergeStats: "totOnly",
				fuzz: true,
				liveShown,
			})
		);
	};
	return [await best(allStars?.teams[0]), await best(allStars?.teams[1])];
};
