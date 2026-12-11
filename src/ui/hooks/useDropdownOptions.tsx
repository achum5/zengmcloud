import {
	TEAM_STATS_TABLES,
	POSITIONS,
	REMAINING_PLAYOFF_TEAMS_PHASES,
} from "../../common/constants.ts";
import { useLocal } from "../util/local.ts";
import type { LocalStateUI } from "../../common/types.ts";
import { orderBy } from "../../common/utils.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { makeResponsiveDropdownOption } from "../../common/makeResponsiveDropdownOption.tsx";
import { dropdownKeys } from "../../common/dropdownKeys.ts";
import {
	firstCollegeSeasonOf,
	isSchoolTid,
	schoolTid,
} from "../../common/college.ts";
import {
	getFirstUpcomingFreeAgentsSeason,
	hasCurrentSeasonDraftHappened,
	isCurrentSeasonComplete,
} from "../../common/seasons.ts";

export type ResponsiveOption = {
	minWidth: number;
	text: string;
};

export type DropdownLabel = string | ResponsiveOption[];

export type DropdownOption = {
	key: number | string;
	label: DropdownLabel;

	// What goes in the URL when this option is selected, if it's different than key. Team options have the tid as their key and `${abbrev}_${tid}` in the URL.
	urlPart?: string;

	// Spelled out whenever there's room: a title bar dropdown shows `full`
	// when it fits on the bar's lines, `short` only when it doesn't (in
	// place of label's width breakpoints). The list shows `full`.
	fit?: {
		short: string;
		full: string;
	};
};

type TeamsSource = {
	type: "teams";
	allStarGame?: boolean;
	all?: boolean;
	remainingPlayoffTeams?: boolean;
	watch?: boolean;
	yourTeams?: boolean;
};

type SeasonsSource = {
	type: "seasons";
	current?: boolean;
	career?: boolean;
	all?: boolean;
	peak?: boolean;

	// Include seasons before startingSeason that have draft classes, and exclude the current season until its draft happens
	pastDrafts?: boolean;

	// Exclude the current season until the playoffs end
	completedOnly?: boolean;
};

type UpcomingSeasonsSource = {
	type: "upcomingSeasons";
};

// A label spelled out whenever there's room (DropdownOption.fit).
export const fitOption = (short: string, full: string) => ({
	label: makeResponsiveDropdownOption(short, full),
	fit: { short, full },
});

// Options that depend on the current league state, so they can't be a static list
export type DynamicDropdownSource =
	| TeamsSource
	| SeasonsSource
	| UpcomingSeasonsSource;

export type DropdownOptionsSource = DropdownOption[] | DynamicDropdownSource;

export const dropdownOptionsStateKeys = [
	"collegeDraftFrom",
	"collegeFirstSeason",
	"hideDisabledTeams",
	"schoolInfoCache",
	"nextPhase",
	"phase",
	"season",
	"startingSeason",
	"teamInfoCache",
] as const;

export type DropdownOptionsState = Pick<
	LocalStateUI,
	(typeof dropdownOptionsStateKeys)[number]
>;

const ALL_SCHOOLS_OPTION: DropdownOption = {
	key: "college",
	label: "All schools",
};

// The watched players, on the college side (player_stats/college_watch).
const COLLEGE_WATCH_OPTION: DropdownOption = {
	key: "college_watch",
	...fitOption("Watch", "Watch List"),
};

// A school's pages list the other schools where a team's list the teams.
// Named in words on every width: "Kentucky Wildcats" whenever it fits,
// "Kentucky" when it doesn't (a school's abbrev means little to most). Two
// schools of one town (the made-up names' Oxford, Tallahassee) keep their
// nicknames.
const getSchoolOptions = (state: DropdownOptionsState): DropdownOption[] => {
	const schools = state.schoolInfoCache.map((s, sid) => ({
		...s,
		tid: schoolTid(sid),
	}));
	const regionCounts = new Map<string, number>();
	for (const s of schools) {
		regionCounts.set(s.region, (regionCounts.get(s.region) ?? 0) + 1);
	}
	return orderBy(schools, ["region", "name"]).map((s) => {
		const full = `${s.region} ${s.name}`;
		const short = regionCounts.get(s.region)! > 1 ? full : s.region;
		return {
			key: s.tid,
			label: makeResponsiveDropdownOption(short, full),
			urlPart: `${s.abbrev}_${s.tid}`,
			fit: { short, full },
		};
	});
};

const getTeamOptions = (
	source: TeamsSource,
	state: DropdownOptionsState,
	value?: number | string,
): DropdownOption[] => {
	if (
		(typeof value === "number" && isSchoolTid(value)) ||
		value === "college" ||
		value === "college_watch" ||
		value === "college_your_teams"
	) {
		return [
			...(source.all || (typeof value !== "number" && !source.yourTeams)
				? [ALL_SCHOOLS_OPTION]
				: []),
			...(source.watch ? [COLLEGE_WATCH_OPTION] : []),
			...(source.yourTeams
				? [{ key: "college_your_teams", label: "Your Teams" }]
				: []),
			...getSchoolOptions(state),
		];
	}

	const options: DropdownOption[] = [];

	if (source.allStarGame) {
		options.push({ key: "special", label: "All-Star Game" });
	}
	if (source.all) {
		options.push({
			key: "all",
			...fitOption("All", "All Teams"),
		});
	}
	if (
		source.remainingPlayoffTeams &&
		REMAINING_PLAYOFF_TEAMS_PHASES.has(state.phase)
	) {
		options.push({
			key: "playoffs",
			...fitOption("Playoffs", "Remaining Playoff Teams"),
		});
	}
	if (source.watch) {
		options.push({
			key: "watch",
			...fitOption("Watch", "Watch List"),
		});
	}
	if (source.yourTeams) {
		options.push({ key: "your_teams", label: "Your Teams" });
	}

	const teams = state.teamInfoCache.map((t, tid) => ({ ...t, tid }));
	const sortedTeams = [
		...orderBy(
			teams.filter((t) => !t.disabled),
			["region", "name"],
		),
		...(state.hideDisabledTeams
			? []
			: orderBy(
					teams.filter((t) => t.disabled),
					["region", "name"],
				)),
	];

	// Spelled out whenever there's room ("Boston Celtics"), the abbrev when
	// the full name won't fit.
	for (const t of sortedTeams) {
		const inactiveText = t.disabled ? " (inactive)" : "";
		const short = `${t.abbrev}${inactiveText}`;
		const full = `${t.region} ${t.name}${inactiveText}`;
		options.push({
			key: t.tid,
			label: makeResponsiveDropdownOption(short, full),
			urlPart: `${t.abbrev}_${t.tid}`,
			fit: { short, full },
		});
	}

	return options;
};

// Keep synced with league/create.js
const NUM_PAST_SEASONS = 20;

const getSeasonOptions = (
	source: SeasonsSource,
	state: DropdownOptionsState,
	college: boolean,
): DropdownOption[] => {
	// A college page's: the seasons the schools have played (from the season
	// they arrived, or the first College History played).
	const firstSeason = college
		? firstCollegeSeasonOf(state)
		: state.startingSeason;
	const seasons: number[] = [];
	for (let season = state.season; season >= firstSeason; season--) {
		seasons.push(season);
	}

	if (source.pastDrafts && !college) {
		for (
			let season = state.startingSeason - 1;
			season >= state.startingSeason - NUM_PAST_SEASONS;
			season--
		) {
			seasons.push(season);
		}

		if (!hasCurrentSeasonDraftHappened(state)) {
			seasons.shift();
		}
	}

	if (source.completedOnly && !isCurrentSeasonComplete(state)) {
		seasons.shift();
	}

	const options: DropdownOption[] = [];

	if (source.current) {
		options.push({ key: "current", label: "Current" });
	}
	if (source.career) {
		options.push({ key: "career", label: "Career" });
	}
	if (source.all) {
		options.push({
			key: "all",
			label: makeResponsiveDropdownOption("All", "All Seasons"),
		});
	}
	if (source.peak) {
		options.push({
			key: "peak",
			label: makeResponsiveDropdownOption("Peak", "Peak Season"),
		});
	}

	for (const season of seasons) {
		options.push({ key: season, label: String(season) });
	}

	return options;
};

const getUpcomingSeasonOptions = (
	state: DropdownOptionsState,
): DropdownOption[] => {
	const firstSeason = getFirstUpcomingFreeAgentsSeason(state);

	const options: DropdownOption[] = [];
	for (let season = firstSeason + 4; season >= firstSeason; season--) {
		options.push({ key: season, label: String(season) });
	}

	return options;
};

export const getDropdownOptions = (
	source: DropdownOptionsSource,
	state: DropdownOptionsState,
	// The field's value: a school's shows the schools instead of the teams.
	value?: number | string,
	// A college page (isCollegeDropdown): its seasons are the college's.
	college = false,
): DropdownOption[] => {
	if (Array.isArray(source)) {
		return source;
	}

	if (source.type === "teams") {
		return getTeamOptions(source, state, value);
	}

	if (source.type === "seasons") {
		return getSeasonOptions(source, state, college);
	}

	return getUpcomingSeasonOptions(state);
};

// A page of the college level: a team field showing a school or every
// school, or another field set to "college" (the standings' type...).
export const isCollegeDropdown = (
	fields: readonly {
		options: DropdownOptionsSource;
		value: number | string;
		college?: boolean;
	}[],
) =>
	fields.some(
		(field) =>
			field.college ||
			field.value === "college" ||
			field.value === "college_watch" ||
			field.value === "college_your_teams" ||
			(typeof field.value === "number" &&
				!Array.isArray(field.options) &&
				field.options.type === "teams" &&
				isSchoolTid(field.value)),
	);

// Compares as strings, like <select> does, so a value read from a <select> matches a numeric key
export const findDropdownOption = (
	options: DropdownOption[],
	value: number | string,
) => {
	return options.find((option) => String(option.key) === String(value));
};

// Value that goes in the URL for the option with key value, or value itself if it's not one of the options (like a disabled team that is hidden from the dropdown, which the worker can still look up by tid)
export const getDropdownUrlPart = (
	options: DropdownOption[],
	value: number | string,
) => {
	const option = findDropdownOption(options, value);
	if (option) {
		return option.urlPart ?? option.key;
	}

	return value;
};

// college: a college page's options (its seasons from the schools' first).
const useDropdownOptions = (source: DynamicDropdownSource, college = false) => {
	const state = useLocal([...dropdownOptionsStateKeys]);
	return getDropdownOptions(source, state, undefined, college);
};

export default useDropdownOptions;

// For the shared dropdown keys, so the UI shows the same options that the worker accepts
const makeOptions = (
	keys: readonly string[],
	labels: Record<string, DropdownLabel | undefined>,
): DropdownOption[] => {
	return keys.map((key) => {
		const label = labels[key];
		if (label === undefined) {
			throw new Error(`Missing dropdown label for "${key}"`);
		}
		return { key, label };
	});
};

const playoffsLabels = {
	regularSeason: makeResponsiveDropdownOption("Reg Seas", "Regular Season"),
	playoffs: "Playoffs",
	combined: "Combined",
};

const statTypeLabels: Record<string, DropdownLabel | undefined> = {
	// Basketball
	perGame: makeResponsiveDropdownOption("Per G", "Per Game"),
	per36: makeResponsiveDropdownOption("Per 36", "Per 36 Minutes"),
	totals: "Totals",
	shotLocations: "Shot Locations and Feats",

	// Baseball
	batting: "Batting",
	pitching: "Pitching",
	fielding: "Fielding",

	// Football
	passing: "Passing",
	rushingReceiving: "Rushing and Receiving",
	blocking: "Blocking",
	defense: "Defense",
	kicking: "Kicking",
	punting: "Punting",
	returns: "Returns",

	// Hockey
	skater: "Skaters",
	goalie: "Goalies",

	advanced: "Advanced",
	gameHighs: "Game Highs",
};

const teamStatsLabelOverrides: Record<string, DropdownLabel> = {
	opponent: makeResponsiveDropdownOption("Opp", "Opponent"),
	oppBatting: makeResponsiveDropdownOption("Opp Batting", "Opponent Batting"),
	oppPitching: makeResponsiveDropdownOption(
		"Opp Pitching",
		"Opponent Pitching",
	),
	oppFielding: makeResponsiveDropdownOption(
		"Opp Fielding",
		"Opponent Fielding",
	),
};

// Team stats tables with the same key as a player stats type (like "returns" in FBGM) get the same label, so the player and team stats dropdowns match
const teamStatsLabels = Object.fromEntries(
	Object.entries(TEAM_STATS_TABLES).map(([key, table]) => [
		key,
		teamStatsLabelOverrides[key] ?? statTypeLabels[key] ?? table.name,
	]),
);

// Static option lists, for dropdowns whose options don't depend on league state
export const dropdownOptions = {
	depth: bySport<DropdownOption[]>({
		baseball: [],
		hockey: [
			{ key: "F", label: "Forwards" },
			{ key: "D", label: "Defense" },
			{ key: "G", label: "Goalies" },
		],
		default: POSITIONS.map((pos: string) => ({ key: pos, label: pos })),
	}),
	eventType: [
		{ key: "all", label: makeResponsiveDropdownOption("All", "All Types") },
		{ key: "draft", label: "Draft" },
		{ key: "freeAgent", label: "FA Signed" },
		{ key: "reSigned", label: "Re-signed" },
		{ key: "release", label: "Released" },
		{ key: "trade", label: "Trades" },
	],
	// A school's moves: the pros' types (recruits, transfers and walk-ons are
	// its signings, returning players' NIL deals its re-signings), the
	// transfer portal, and conference moves.
	collegeEventType: [
		{ key: "all", label: makeResponsiveDropdownOption("All", "All Types") },
		{ key: "draft", label: "Draft" },
		{ key: "freeAgent", label: "Signed" },
		{ key: "reSigned", label: "Re-signed" },
		{ key: "collegePortal", label: "Transfer Portal" },
		{ key: "release", label: "Released" },
		{ key: "collegeRealign", label: "Conference Moves" },
	],
	newestOldestFirst: [
		{ key: "newest", label: "Newest First" },
		{ key: "oldest", label: "Oldest First" },
	],
	newsLevels: [
		{ key: "big", label: "Only Big News" },
		{ key: "normal", label: "Normal" },
		{ key: "all", label: makeResponsiveDropdownOption("All", "All Stories") },
	],
	notesType: [
		{ key: "draftPick", label: "Draft Picks" },
		{ key: "game", label: "Games" },
		{ key: "player", label: "Players" },
		{ key: "teamSeason", label: "Teams" },
	],
	playerProfile: [
		{ key: "overview", label: "Overview" },
		{ key: "gameLog", label: "Game Log" },
	],
	playoffs: makeOptions(dropdownKeys.playoffs, playoffsLabels),
	playoffsCombined: makeOptions(dropdownKeys.playoffsCombined, playoffsLabels),
	// The college level's: its postseason is conference tournaments too.
	collegePlayoffs: makeOptions(dropdownKeys.playoffs, {
		...playoffsLabels,
		playoffs: "Postseason",
	}),
	collegePlayoffsCombined: makeOptions(dropdownKeys.playoffsCombined, {
		...playoffsLabels,
		playoffs: "Postseason",
	}),
	shows: makeOptions(dropdownKeys.shows, {
		10: "Past 10 Seasons",
		all: makeResponsiveDropdownOption("All", "All Seasons"),
	}),
	standingsType: [
		{ key: "league", label: makeResponsiveDropdownOption("Leag", "League") },
		{ key: "conf", label: makeResponsiveDropdownOption("Conf", "Conference") },
		{ key: "div", label: makeResponsiveDropdownOption("Div", "Division") },
	],
	statTypesAdv: makeOptions(dropdownKeys.statTypesAdv, statTypeLabels),
	statTypesDists: makeOptions(dropdownKeys.statTypesDists, statTypeLabels),
	statTypesStrict: makeOptions(dropdownKeys.statTypesStrict, statTypeLabels),
	teamAdvanced: makeOptions(dropdownKeys.teamAdvanced, teamStatsLabels),
	teamOpponentAdvanced: makeOptions(
		dropdownKeys.teamOpponentAdvanced,
		teamStatsLabels,
	),
	teamRecordsFilter: [
		{ key: "all", label: makeResponsiveDropdownOption("All", "All Teams") },
		{ key: "your_teams", label: "Your Teams" },
	],
	teamRecordType: [
		{ key: "by_team", label: "By Team" },
		{
			key: "by_conf",
			label: makeResponsiveDropdownOption("By Conf", "By Conference"),
		},
		{
			key: "by_div",
			label: makeResponsiveDropdownOption("By Div", "By Division"),
		},
	],
	typeFreeAgents: [
		{ key: "available", label: "Available" },
		{ key: "signed", label: "Signed" },
		{ key: "both", label: "Both" },
	],
} satisfies Record<string, DropdownOption[]>;
