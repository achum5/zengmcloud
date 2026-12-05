import type {
	MenuItemHeader,
	MenuItemLink,
	MenuItemText,
} from "../../common/types.ts";
import { GAME_NAME } from "../../common/constants.ts";
import type { LeagueUrlParts } from "../router/types.ts";

type RemovePrefix<T, Prefix> = T extends [Prefix, ...infer Rest] ? Rest : never;

export type Category =
	| "Draft"
	| "Player Bios"
	| "Teams"
	| "Trades"
	| "Player Rankings";

type FrivolityInfo = {
	urlParts: RemovePrefix<LeagueUrlParts, "frivolities">;
	name: string;
	description: string;
};

export const frivolities: Record<Category, FrivolityInfo[]> = {
	Draft: [
		{
			urlParts: ["draft_position"],
			name: "Best Player at Every Pick",
			description:
				"The best player ever drafted at each position in the draft.",
		},
		{
			urlParts: ["most", "busts"],
			name: "Biggest Busts",
			description: "Top 5 picks with the worst careers.",
		},
		{
			urlParts: ["most", "steals"],
			name: "Biggest Steals",
			description: "Late picks or undrafted players with the best careers.",
		},
		{
			urlParts: ["draft_classes"],
			name: "Draft Class Rankings",
			description: "All draft classes, ranked from best to worst.",
		},
	],
	"Player Bios": [
		{
			urlParts: ["colleges"],
			name: "Colleges",
			description:
				"See which colleges have had the most successful pro players.",
		},
		{
			urlParts: ["countries"],
			name: "Countries",
			description:
				"See which countries have had the most successful pro players.",
		},
		{
			urlParts: ["jersey_numbers"],
			name: "Jersey Numbers",
			description:
				"See which jersey numbers have been used by the most successful pro players.",
		},
		{
			urlParts: ["relatives"],
			name: "Relatives",
			description: "See the family relationships between players.",
		},
		{
			urlParts: ["tragic_deaths"],
			name: "Tragic Deaths",
			description:
				"View all the tragic deaths that have occurred in your league.",
		},
	],
	Teams: [
		{
			urlParts: ["roster_continuity"],
			name: "Roster Continuity",
			description:
				"Color-coded visualization of year-to-year changes in roster.",
		},
		{
			urlParts: ["teams", "best"],
			name: "Best Teams",
			description: "The greatest seasons of all time.",
		},
		{
			urlParts: ["teams", "worst"],
			name: "Worst Teams",
			description: "The worst seasons of all time.",
		},
		{
			urlParts: ["teams", "best_non_playoff"],
			name: "Best Non-Playoff Teams",
			description: "The best seasons from teams that missed the playoffs.",
		},
		{
			urlParts: ["teams", "worst_playoff"],
			name: "Worst Playoff Teams",
			description: "The worst seasons from teams that made the playoffs.",
		},
		{
			urlParts: ["teams", "worst_finals"],
			name: "Worst Finals Teams",
			description: "The worst seasons from teams that made the finals.",
		},
		{
			urlParts: ["teams", "worst_champ"],
			name: "Worst Championship Teams",
			description: "The worst seasons from teams that won the title.",
		},
		{
			urlParts: ["teams", "old_champ"],
			name: "Oldest Championship Teams",
			description: "The oldest teams that won the title.",
		},
		{
			urlParts: ["teams", "young_champ"],
			name: "Youngest Championship Teams",
			description: "The youngest teams that won the title.",
		},
	],
	Trades: [
		{
			urlParts: ["trades", "biggest"],
			name: "Biggest Trades",
			description: "Trades involving the best players and prospects.",
		},
		{
			urlParts: ["trades", "lopsided"],
			name: "Most Lopsided Trades",
			description:
				"Trades where one team's assets produced a lot more value than the other.",
		},
	],
	"Player Rankings": [
		{
			urlParts: ["most", "no_ring"],
			name: "Best Players Without a Ring",
			description: "The best players who never won a title.",
		},
		{
			urlParts: ["most", "no_mvp"],
			name: "Best Players Without an MVP",
			description: "The best players who never won an MVP award.",
		},
		{
			urlParts: ["most", "progs"],
			name: "Best Progs",
			description: "Largest single season ovr increases.",
		},
		{
			urlParts: ["most", "rookies"],
			name: "Best Rookies",
			description: "The best rookie seasons.",
		},
		{
			urlParts: ["most", "earnings"],
			name: "Career Earnings",
			description: "Players who made the most money.",
		},
		{
			urlParts: ["most", "progs_career"],
			name: "Career Progs",
			description: "The biggest improvements from draft prospect to peak.",
		},
		{
			urlParts: ["most", "goat"],
			name: "GOAT Lab",
			description:
				"Define your own formula to rank the greatest players of all time.",
		},
		{
			urlParts: ["most", "goat_season"],
			name: "GOAT Season",
			description:
				"Define your own formula to rank the greatest seasons of all time.",
		},
		{
			urlParts: ["most", "hall_of_good"],
			name: "Hall of Good",
			description: "The best retired players who didn't make the Hall of Fame.",
		},
		...(__SPORT === "basketball"
			? [
					{
						urlParts: ["most", "hall_of_shame"],
						name: "Hall of Shame",
						description:
							"Worst players who actually got some playing time to show how bad they are.",
					} as FrivolityInfo,
				]
			: []),
		{
			urlParts: ["most", "games_injured"],
			name: "Most Games Injured",
			description: "Players with the most total games missed due to injury.",
		},
		{
			urlParts: ["most", "games_no_playoffs"],
			name: "Most Games, No Playoffs",
			description:
				"See the most accomplished players who never made the playoffs.",
		},
		{
			urlParts: ["most", "retired_jersey_numbers"],
			name: "Most Retired Jersey Numbers",
			description:
				"See the players who have the most different jerseys retired.",
		},
		{
			urlParts: ["most", "teams"],
			name: "Most Teams",
			description:
				"See the players who played for the largest number of teams.",
		},
		{
			urlParts: ["most", "traded"],
			name: "Most Times Traded",
			description:
				"Players who were passed around like... you fill in the blank.",
		},
		{
			urlParts: ["most", "one_team"],
			name: "Most Years on One Team",
			description: "Players who were loyal to one team for the longest.",
		},
		{
			urlParts: ["most", "oldest_former_players"],
			name: "Oldest Former Players",
			description: `As in reality, players die in ${GAME_NAME}, even after their careers end. See who made it the longest.`,
		},
		{
			urlParts: ["most", "oldest"],
			name: "Oldest to Play in a Game",
			description: "The oldest players who actually played.",
		},
		{
			urlParts: ["most", "oldest_mvp"],
			name: "Oldest MVPs",
			description: "The oldest players who won an MVP award.",
		},
		{
			urlParts: ["most", "oldest_peaks"],
			name: "Oldest Peaks",
			description: "The players who were the oldest when they peaked in ovr.",
		},
		{
			urlParts: ["most", "youngest_mvp"],
			name: "Youngest MVPs",
			description: "The youngest players who won an MVP award.",
		},
		{
			urlParts: ["most", "youngest_peaks"],
			name: "Youngest Peaks",
			description: "The players who were the youngest when they peaked in ovr.",
		},
		{
			urlParts: ["most", "worst_injuries"],
			name: "Worst Injuries",
			description:
				"Players who experienced the largest ovr declines due to injuries.",
		},
	],
};

const children: (MenuItemLink | MenuItemText)[] = [];
for (const [name, array] of Object.entries(frivolities)) {
	children.push({
		type: "text",
		text: name,
	});

	for (const frivolitiy of array) {
		children.push({
			type: "link",
			league: true,
			path: ["frivolities", ...frivolitiy.urlParts],
			text: frivolitiy.name,
		});
	}
}

// The college level's (frivolities/college): school seasons and Roster
// Continuity, as the pros' Teams list; BBGM's Player Rankings that mean
// something in college (worker most.ts COLLEGE_WORDS); recruiting's busts and
// steals where the pros have the draft's.
export type CollegeCategory =
	| "Recruiting"
	| "Player Bios"
	| "Teams"
	| "Player Rankings";

const collegeMost = (
	type: string,
	name: string,
	description: string,
): FrivolityInfo => ({
	urlParts: ["most", type, "college"] as FrivolityInfo["urlParts"],
	name,
	description,
});

export const collegeFrivolities: Partial<
	Record<CollegeCategory, FrivolityInfo[]>
> = {
	"Player Bios": [
		{
			urlParts: ["countries", "college"],
			name: "Countries",
			description:
				"See which countries have had the most successful college players.",
		},
	],
	Recruiting: [
		collegeMost(
			"recruit_busts",
			"Biggest Recruiting Busts",
			"Five-star recruits with the worst college careers.",
		),
		collegeMost(
			"recruit_steals",
			"Biggest Recruiting Steals",
			"One- and two-star recruits with the best college careers.",
		),
	],
	"Player Rankings": [
		collegeMost(
			"no_ring",
			"Best Players Without a Title",
			"The best players who never won a national title.",
		),
		collegeMost(
			"no_mvp",
			"Best Players Without a Player of the Year",
			"The best players who never won a Player of the Year award.",
		),
		collegeMost(
			"progs",
			"Best Progs",
			"Largest single season ovr increases in college.",
		),
		collegeMost("rookies", "Best Freshmen", "The best freshman seasons."),
		collegeMost(
			"progs_career",
			"Career Progs",
			"The biggest improvements from first college season to peak.",
		),
		collegeMost(
			"hall_of_good",
			"Hall of Good",
			"The best players who didn't make the College Hall of Fame.",
		),
		collegeMost(
			"hall_of_shame",
			"Hall of Shame",
			"Worst players who actually got some playing time to show how bad they are.",
		),
		collegeMost(
			"games_no_playoffs",
			"Most Games, No Tournament",
			"The most games played by players who never made the national tournament.",
		),
		collegeMost(
			"teams",
			"Most Schools",
			"The players who played for the most schools.",
		),
		collegeMost(
			"one_team",
			"Most Years at One School",
			"Players who stayed at one school the longest.",
		),
		collegeMost(
			"oldest",
			"Oldest to Play in a Game",
			"The oldest players who actually played.",
		),
		collegeMost(
			"oldest_mvp",
			"Oldest Players of the Year",
			"The oldest players who won a Player of the Year award.",
		),
		collegeMost(
			"youngest_mvp",
			"Youngest Players of the Year",
			"The youngest players who won a Player of the Year award.",
		),
	],
	Teams: frivolities.Teams.map((info) => {
		const [page, type] = info.urlParts as string[];
		const college = (text: string) =>
			text
				.replace("Non-Playoff", "Non-Tournament")
				.replace("missed the playoffs", "missed the national tournament")
				.replace("made the playoffs", "made the national tournament")
				.replace("Playoff Teams", "Tournament Teams")
				.replace("Finals Teams", "Title Game Teams")
				.replace("made the finals", "made the title game");
		return {
			...info,
			urlParts: (page === "roster_continuity"
				? ["roster_continuity", "college"]
				: ["teams", type, "college"]) as FrivolityInfo["urlParts"],
			name: college(info.name),
			description: college(info.description),
		};
	}),
};

export const frivolitiesMenu: MenuItemHeader = {
	type: "header",
	long: "Frivolities",
	short: "Frivolities",
	league: true,
	children,
};
