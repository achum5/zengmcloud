import { getLiveShown } from "../util/liveGameShown.ts";
import { schoolLogo } from "../../common/collegeLogo.ts";
import { g } from "../util/index.ts";
import type { EventBBGM, LogEventType, Player } from "../../common/types.ts";
import { defineView } from "../util/defineView.ts";
import { TRADING_CARDS_SHOWN } from "../../common/tradingCardsShown.ts";
import { PHASE } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { playerLook } from "../util/playerLook.ts";
import type { FaceConfig } from "facesjs";
import type { NewsFilter } from "../../common/newsFilters.ts";
import type { NewsKind } from "../util/leagueNews.ts";
import { newsFeed, type NewsStory } from "../util/newsFeed.ts";
import { pickHeadlines, topNews } from "../util/topNews.ts";
import { shownSchoolSid } from "../core/collegeLevel/shownSchool.ts";
import { formatEventText } from "../util/formatEventText.ts";
import { feedAboutLeagueEvents } from "../util/socialFeed.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { validateTeam } from "../util/processInputs.ts";
import { validateSeason } from "../util/processInputs.ts";
import { team } from "../core/index.ts";
import { getLiveGate } from "../util/liveGameGate.ts";
import { pressTidsOf } from "../util/pressConference.ts";
import {
	isCollegeEvent,
	isSchoolTid,
	schoolTid,
} from "../../common/college.ts";
import { getSchools } from "../core/collegeLevel/read.ts";

// The schools as the page's teams (by "tid", like a team's array).
export const schoolTeams = async () => {
	const teams: Record<
		number,
		{
			abbrev: string;
			colors: [string, string, string];
			jersey: string;
			imgURL: string | undefined;
			imgURLSmall: string | undefined;
			region: string;
		}
	> = {};
	for (const s of (await getSchools()).values()) {
		teams[schoolTid(s.sid)] = {
			abbrev: s.abbrev,
			colors: s.colors,
			jersey: "jersey",
			imgURL: schoolLogo(s),
			imgURLSmall: undefined,
			region: s.region,
		};
	}
	return teams as unknown as {
		abbrev: string;
		colors: [string, string, string];
		jersey: string;
		imgURL: string | undefined;
		imgURLSmall: string | undefined;
		region: string;
	}[];
};

// The page's one row of filters: each the kinds of story it has.
const KINDS: Record<Exclude<NewsFilter, "all">, NewsKind[]> = {
	games: ["game", "player", "streak", "return", "playoffs"],
	moves: ["trade", "signing"],
	rumors: ["rumor"],
	injuries: ["injury", "return"],
	standings: ["standings", "streak", "playoffs"],
	awards: ["award", "race", "retired"],
	draft: ["draft"],
	league: ["league", "team"],
};

const processInputs = (params: RouteParams<"news">) => {
	// (An old link's level of news, "normal" or "big", is every kind.)
	const filter: NewsFilter =
		params.level !== undefined && Object.hasOwn(KINDS, params.level)
			? (params.level as NewsFilter)
			: "all";

	return {
		filter,
		season: validateSeason(params.season),
		team: validateTeam(
			params.team,
			["all", "watch", "college", "college_watch"],
			g.get("collegeLevel"),
		),
	};
};

const IGNORE_EVENT_TYPES = ["retiredList", "newTeam"];

const getTid = (event: { tids?: number[]; type: LogEventType }) => {
	if (!event.tids || event.tids.length === 0 || event.tids[0]! < 0) {
		return;
	}

	if (event.type === "playoffs") {
		// First team is winning team
		return event.tids[0];
	}

	if (event.tids.length !== 1) {
		return;
	}

	return event.tids[0];
};

export const getWatchPids = async () => {
	const watchPlayers = await idb.merged.players.getAll({ watch: true });
	return new Set(watchPlayers.map((p) => p.pid));
};

export const processEvents = async (
	eventsAll: EventBBGM[],
	{
		// Matches the News page's default. The dashboard's Headlines block relies
		// on this one, so the two feeds show the same threshold.
		college = false,
		level = "normal",
		limit = Infinity,
		tid,
		userTid = g.get("userTid"),
		watchOnly,
	}: {
		// The college level's news (a school's, or every school's) instead of
		// the league's.
		college?: boolean;
		level?: "all" | "big" | "normal";
		limit?: number;
		tid?: number;
		// Whose news is worth more (the user's team, or a school's dashboard's
		// school).
		userTid?: number;
		watchOnly?: boolean;
	} = {},
) => {
	const watchPids = watchOnly ? await getWatchPids() : undefined;

	let numKept = 0;
	const events = eventsAll
		.filter((event) => {
			if (isCollegeEvent(event) !== college) {
				return false;
			}

			if (event.type === "tradingCard" && !TRADING_CARDS_SHOWN) {
				return false;
			}

			if (tid !== undefined && event.tids && !event.tids.includes(tid)) {
				return false;
			}

			if (
				watchPids &&
				(!event.pids || !event.pids.some((pid) => watchPids.has(pid)))
			) {
				return false;
			}

			return !IGNORE_EVENT_TYPES.includes(event.type);
		})
		.map((event) => {
			if (
				event.score !== undefined &&
				event.tids &&
				event.tids.includes(userTid)
			) {
				const bonus =
					event.type === "madePlayoffs" || event.type === "draft" ? 20 : 10;
				return {
					...event,
					score: event.score + bonus,
				};
			}

			return event;
		})
		.filter((event) => {
			let keep = true;
			if (level === "big") {
				if (event.score === undefined || event.score < 20) {
					keep = false;
				}
			} else if (level === "normal") {
				if (event.score === undefined || event.score < 10) {
					keep = false;
				}
			}

			if (numKept >= limit) {
				keep = false;
			}

			if (keep) {
				numKept += 1;
			}

			return keep;
		});

	const events2 = [];
	for (const event of events) {
		events2.push({
			eid: event.eid,
			type: event.type,
			text: await formatEventText(event),
			pids: event.pids,
			tids: event.tids,
			season: event.season,
			date: event.date,
			score: event.score,
			// (A rumor's heat and who is after whom - see smartCpu/rumors.ts.)
			rumor: event.rumor,
			// (A school's walk-on, its badge.)
			...(event.type === "freeAgent" && event.college?.walkOn
				? { walkOn: true as const }
				: {}),
			// (The teams that held a press conference for it - see
			// pressConference.ts.)
			pressTids: isCollegeEvent(event) ? undefined : await pressTidsOf(event),
		});
	}

	const eventsWithPlayers = events2.map((event) => {
		let p:
			| undefined
			| {
					imgURL?: string;
					face?: FaceConfig;
			  };
		const tid = getTid(event);
		return {
			...event,
			tid,
			// The team whose jersey the face wears: a rumor's player wears his
			// own team's, never the one after him (owner, 2026-12-02).
			faceTid:
				event.type === "rumor"
					? (event.rumor?.seller ?? event.rumor?.from?.[0])
					: tid,
			p,
		};
	});

	const shown = new Map<object, Player>();
	for (const event of eventsWithPlayers) {
		if (event.pids && event.pids.length > 0) {
			const players = [];
			for (const pid of event.pids) {
				players.push(await idb.merged.players.get(pid));
				if (event.type !== "rumor") {
					break;
				}
			}
			const player = players[0];
			if (player) {
				shown.set(event, player);
				event.p = {
					imgURL: player.imgURL,
					face: player.imgURL ? undefined : player.face,
				};
			}
			// A team's calls told before rumors kept where the players it names
			// played: where they play now.
			const rumor = event.rumor;
			if (rumor?.team !== undefined && rumor.from === undefined) {
				const from = [
					...new Set(players.flatMap((p) => (p && p.tid >= 0 ? [p.tid] : []))),
				];
				if (from.length > 0) {
					event.rumor = { ...rumor, from };
					event.faceTid =
						players[0] && players[0].tid >= 0 ? players[0].tid : undefined;
				}
			}
		}
	}

	// Each face in its team's uniform, as he wore it (see playerLook.ts).
	return Promise.all(
		eventsWithPlayers.map(async (told) => {
			const { faceTid, ...event } = told;
			const player = shown.get(told);
			return {
				...event,
				faceLook: player
					? await playerLook(player, faceTid, event.season)
					: undefined,
			};
		}),
	);
};

// A story as the page has it. (Its weight is the feed's own business, and
// moves a hair with every game its people play.)
export type NewsItem = Omit<NewsStory, "weight">;
const toItem = ({ weight, ...story }: NewsStory): NewsItem => story;

const isCollegeNews = (team: ReturnType<typeof processInputs>["team"]) =>
	team === "college" ||
	team === "college_watch" ||
	(typeof team === "number" && isSchoolTid(team));

// A page of the feed (newsFeed.ts), from its newest day or on back from one
// it has: the page's first, and each "Earlier" after it.
export const newsPage = async (
	{ filter, season, team }: ReturnType<typeof processInputs>,
	before?: number,
) => {
	const college = isCollegeNews(team);
	const sid = shownSchoolSid();
	// (Nothing that gives away a game still being played live - see
	// liveGameGate.ts - nor an injury picked up in one.)
	const current = season === g.get("season");
	const gate = current ? await getLiveGate() : undefined;
	const { days, next } = await newsFeed({
		season,
		college,
		tid: typeof team === "number" ? team : undefined,
		watchPids:
			team === "watch" || team === "college_watch"
				? await getWatchPids()
				: undefined,
		userTid: college
			? sid === undefined
				? undefined
				: schoolTid(sid)
			: g.get("userTid"),
		before,
		gate,
		liveShown: current ? await getLiveShown() : undefined,
		kinds: filter === "all" ? undefined : new Set(KINDS[filter]),
	});

	// The chatter under each story, when the feed is on: what the league's
	// accounts said about that trade, that award.
	let social;
	if (g.get("socialFeed") && !college) {
		const eids = new Set(
			days.flatMap((day) => day.stories.flatMap((s) => s.eid ?? [])),
		);
		const textByEid = new Map<number, string>();
		for (const event of await idb.merged.events.getAll({ season })) {
			if (eids.has(event.eid)) {
				const text = await formatEventText(event);
				textByEid.set(event.eid, text.replaceAll(/<[^>]*>/g, ""));
			}
		}
		social = await feedAboutLeagueEvents({
			textByEid,
			season,
			eids: [...textByEid.keys()],
		});
	}
	return {
		days: days.map((day) => ({ ...day, stories: day.stories.map(toItem) })),
		next,
		social,
	};
};

// The dashboard's: the league's headlines, its games' among them.
const NUM_LATEST = 8;
export const latestHeadlines = async ({
	college,
	userTid,
}: {
	college: boolean;
	userTid: number | undefined;
}) => {
	const season = g.get("season");
	const phase = g.get("phase");
	const common = { college, games: true, most: NUM_LATEST, userTid };
	const out = await topNews({
		...common,
		season,
		gate: await getLiveGate(),
		liveShown: await getLiveShown(),
		upToDate: true,
	});
	// (Last season's only until this one has news enough of its own.)
	if (
		phase === PHASE.PRESEASON ||
		(phase === PHASE.REGULAR_SEASON && !out.some((x) => x.game))
	) {
		out.push(
			...(await topNews({ ...common, season: season - 1, upToDate: false })),
		);
	}
	return pickHeadlines(out, NUM_LATEST).map(
		({ weight, ...story }): NewsItem & { season: number } => story,
	);
};

export default defineView({
	id: "news",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		const { filter, season } = inputs;
		if (
			updateEvents.has("firstRun") ||
			updateEvents.has("playerMovement") ||
			updateEvents.has("gameSim") ||
			updateEvents.has("newPhase") ||
			updateEvents.has("liveGames") ||
			prevInputs?.season !== season ||
			prevInputs?.filter !== filter ||
			prevInputs?.team !== inputs.team
		) {
			const college = isCollegeNews(inputs.team);
			const teams = college
				? await schoolTeams()
				: (
						await team.getFormattedAll({
							seasonAttrs: [
								"abbrev",
								"colors",
								"jersey",
								"imgURL",
								"imgURLSmall",
								"name",
								"region",
							],
							season,
							addDummySeason: true,
						})
					).map((t) => t.seasonAttrs);

			return {
				...(await newsPage(inputs)),
				college,
				filter,
				season,
				team: inputs.team,
				teams,
			};
		}
	},
});
