import { Fragment, useContext } from "react";
import { EmbeddedView } from "./EmbeddedView.tsx";
import {
	NO_LOTTERY_DRAFT_TYPES,
	REAL_PLAYERS_INFO,
} from "../../common/constants.ts";
import type { DraftType, PlayerStatType } from "../../common/types.ts";
import { helpers } from "../util/helpers.ts";
import { useLocal } from "../util/local.ts";
import { useLeagueWord } from "../hooks/useLeagueWord.ts";
import { withLeagueWord } from "../../common/leagueWord.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { isSchoolTid } from "../../common/college.ts";
import type { LeagueUrlParts } from "../router/types.ts";

// (Drawn inside another page - see EmbeddedView - none: that page has its
// own.)
export const MoreLinks = (props: Parameters<typeof MoreLinksShown>[0]) =>
	useContext(EmbeddedView) ? null : <MoreLinksShown {...props} />;

const MoreLinksShown = (
	props: (
		| {
				type: "team";
				tid: number;
				season?: number;
		  }
		| {
				type: "draft";
				draftType: DraftType | "dummy" | undefined;
				tid?: number;
				season?: number;
		  }
		| {
				type: "playerRatings";
				season?: number;
				// The college level's versions.
				college?: boolean;
		  }
		| {
				type: "playerStats";
				season?: number;
				statType?: string;
				college?: boolean;
		  }
		| {
				type: "teamStats";
				season?: number;
				college?: boolean;
		  }
		| {
				type: "freeAgents";
		  }
		| {
				type: "recruiting";
		  }
		| {
				type: "league";
				// The college level's versions of the history pages.
				college?: boolean;
		  }
		| {
				type: "importExport";
				// The college side's exports (no importing pros there).
				college?: boolean;
		  }
		| {
				type: "awards";
				season?: number;
				// The college level's awards (no Award Settings there).
				college?: boolean;
		  }
		| {
				type: "season";
				season: number;
				// Its awards are given.
				over: boolean;
		  }
		| {
				type: "schedule";
				// The college Daily Schedule: the coach's school's schedule (-1:
				// none, no links).
				schoolTid?: number;
		  }
		| {
				type: "globalSettings";
		  }
		| {
				type: "leaders";
				// The college level's leader pages.
				college?: boolean;
				playoffs: "playoffs" | "regularSeason" | "combined";
				season: number | "career" | "all";
				statType: PlayerStatType;
		  }
		| {
				type: "playerNotes";
				// The college side's notes and Watch List.
				college?: boolean;
		  }
	) & {
		page: string;
		keepSelfLink?: boolean;
	},
) => {
	const { keepSelfLink, page } = props;

	const {
		college,
		godMode,
		rotationPlans,
		season: currentSeason,
	} = useLocal(["college", "godMode", "rotationPlans", "season"]);
	// (The league's own name for "League": NBA Stats, NCAA History.)
	const word = useLeagueWord(
		"college" in props && props.college !== undefined
			? props.college
			: undefined,
	);

	let links: {
		url: string | Readonly<LeagueUrlParts>;
		name: string;
		className?: string;
	}[];
	if (props.type === "team" && isSchoolTid(props.tid)) {
		// A school: only the team pages the college level has.
		const { season, tid } = props;
		const team = helpers.getTeamUrlPart(tid);
		links = [
			{ url: ["roster", team, season], name: "Roster" },
			{ url: ["team_finances", team], name: "Finances" },
			{ url: ["game_log", team, season], name: "Game Log" },
			{ url: ["lineups", team, season], name: "Lineups" },
			{ url: ["team_history", team], name: "History" },
			{
				url:
					season !== undefined && season !== currentSeason
						? ["head2head", team, season]
						: ["head2head", team],
				name: "Head-to-Head",
			},
			{ url: ["schedule", team, season], name: "Schedule" },
			{ url: ["transactions", team, season], name: "Transactions" },
			// (Its recruiting now: the players it's after and its commits.)
			{ url: ["free_agents", "college", team], name: "Recruiting" },
			{ url: ["news", team, season], name: "News Feed" },
			{ url: ["draft_team_history", team], name: "Draft History" },
		];
		if (__SPORT === "basketball" && rotationPlans) {
			links.unshift({ url: ["rotation", team], name: "Rotation" });
		}
	} else if (props.type === "team") {
		const { season, tid } = props;
		const team = helpers.getTeamUrlPart(tid);

		links = [
			{
				url: ["roster", team, season],
				name: "Roster",
			},
			...(college
				? []
				: [
						{
							url: ["team_finances", team] as const,
							name: "Finances",
						},
					]),
			{
				url: ["game_log", team, season],
				name: "Game Log",
			},
			...(college
				? []
				: [{ url: ["draft_picks", team] as const, name: "Draft Picks" }]),
			{
				url: ["team_history", team],
				name: "History",
			},
			{
				url:
					season !== undefined && season !== currentSeason
						? ["head2head", team, season]
						: ["head2head", team],
				name: "Head-to-Head",
			},
			{
				url: ["schedule", team, season],
				name: "Schedule",
			},
			{
				url: ["transactions", team, season],
				name: "Transactions",
			},
			{
				url: ["news", team, season],
				name: "News Feed",
			},
			{
				url: ["intrasquad", team],
				name: "Intrasquad",
			},
		];

		if (__SPORT === "basketball") {
			links.splice(links.findIndex((link) => link.name === "Game Log") + 1, 0, {
				url: ["lineups", team, season],
				name: "Lineups",
			});
		}

		// The rotation page is basketball's depth chart, and only exists in a
		// league that has turned rotation plans on.
		if (__SPORT === "basketball" && rotationPlans) {
			links.unshift({
				url: ["rotation", team],
				name: "Rotation",
			});
		}

		if (
			bySport({
				baseball: true,
				basketball: false,
				football: true,
				hockey: true,
			})
		) {
			if (__SPORT === "baseball") {
				links.unshift(
					{
						url: ["depth", "L", team],
						name: "Batting Order",
					},
					{
						url: ["depth", "D", team],
						name: "Defense",
					},
					{
						url: ["depth", "P", team],
						name: "Pitching",
					},
				);
			} else {
				links.unshift({
					url: [
						"depth",
						bySport({
							baseball: "",
							basketball: "",
							football: "QB",
							hockey: "F",
						}),
						team,
					],
					name: bySport({
						baseball: "",
						basketball: "",
						football: "Depth Chart",
						hockey: "Lines",
					}),
				});
			}
		}

		// (What everybody on the team wears in the 3D game: its Team Gear page.)
		if (
			__SPORT === "basketball" &&
			page === "roster" &&
			tid >= 0 &&
			(season === undefined || season === currentSeason)
		) {
			links.push({
				url: ["edit_team_gear", tid],
				name: "Gear",
			});
		}

		if (page === "team_history") {
			links.push({
				url: [
					"player_stats",
					team,
					"career",
					bySport({
						baseball: "batting",
						football: "passing",
						basketball: "totals",
						hockey: "skater",
					}),
				],
				name: "Franchise Leaders",
			});
		}
	} else if (props.type === "draft") {
		const { draftType, season, tid } = props;
		const team = tid === undefined ? undefined : helpers.getTeamUrlPart(tid);

		links = [
			// { url: ["draft"], name: "Draft", },
			{
				url: ["draft_scouting"],
				name:
					draftType === "freeAgents" ? "Upcoming Prospects" : "Draft Scouting",
			},
			{
				url: team === undefined ? ["draft_picks"] : ["draft_picks", team],
				name: "Draft Picks",
			},
			{
				url: ["draft_lottery", season],
				name: NO_LOTTERY_DRAFT_TYPES.has(draftType as any)
					? "Draft Order"
					: "Draft Lottery",
			},
			{
				url: ["draft_history", season],
				name:
					draftType === "freeAgents" ? "Prospects History" : "Draft History",
			},
			{
				url:
					team === undefined
						? ["draft_team_history"]
						: ["draft_team_history", team],
				name: "Team History",
			},
			{
				url: ["notes", "draftPick"],
				name: "Draft Pick Notes",
			},
		];
	} else if (props.type === "awards") {
		const { college, season } = props;

		links = [
			{
				url: college
					? ["award_races", season ?? currentSeason, "college"]
					: ["award_races", season],
				name: "Award Races",
			},
		];
		if (!college) {
			links.push({
				url: ["award_settings"],
				name: "Award Settings",
			});
		}

		if (godMode) {
			links.push({
				url: college
					? ["edit_award_winners", season ?? currentSeason, "college"]
					: ["edit_award_winners", season],
				name: "Edit Award Winners",
				className: "god-mode",
			});
		}
	} else if (props.type === "playerRatings" && props.college) {
		const season = props.season ?? currentSeason;
		links = [
			{
				url: ["player_ratings", "college", season],
				name: "Main Ratings",
			},
			{
				url: ["player_rating_dists", season, "college"],
				name: "Rating Distributions",
			},
		];
	} else if (props.type === "playerStats" && props.college) {
		const season = props.season ?? currentSeason;
		links = [
			{
				url: ["player_stats", "college", season],
				name: "Main Stats",
			},
			{
				url: ["player_stat_dists", season, "perGame", "college"],
				name: "Stat Distributions",
			},
		];
	} else if (props.type === "teamStats" && props.college) {
		const season = props.season ?? currentSeason;
		links = [
			{
				url: ["team_stats", season, "team", "college"],
				name: "Main Stats",
			},
			{
				url: ["team_stat_dists", season, "college"],
				name: "Stat Distributions",
			},
			{ url: ["league_stats", "college"], name: "League Stats" },
		];
	} else if (props.type === "playerRatings") {
		const { season } = props;

		links = [
			{
				url: ["player_ratings", season],
				name: "Main Ratings",
			},
			{
				url: ["player_rating_dists", season],
				name: "Rating Distributions",
			},
		];
	} else if (props.type === "playerStats") {
		const { season, statType } = props;
		links = [
			{
				url: ["player_stat_dists", season],
				name: "Stat Distributions",
			},
		];

		if (season === undefined || page !== "player_stats") {
			links.unshift({
				url: ["player_stats", season],
				name: page === "player_stats" ? "Per Game" : "Main Stats",
			});
		} else {
			links.unshift({
				url: [
					"player_stats",
					"all",
					"career",
					__SPORT === "basketball" || statType === undefined
						? "totals"
						: statType,
				],
				name: "Career Totals",
			});
		}
	} else if (props.type === "teamStats") {
		const { season } = props;

		links = [
			{
				url: ["team_stats", season],
				name: "Main Stats",
			},
			{
				url: ["team_stat_dists", season],
				name: "Stat Distributions",
			},
			{ url: ["league_stats"], name: "League Stats" },
		];
	} else if (props.type === "freeAgents") {
		links = [
			{
				url: ["free_agents"],
				name: "Current Free Agents",
			},
			{
				url: ["upcoming_free_agents"],
				name: "Upcoming Free Agents",
			},
		];
	} else if (props.type === "recruiting") {
		// The college level's player moves, as Free Agents' links are the
		// pro ones.
		links = [
			{ url: ["free_agents", "college"], name: "Recruiting" },
			{ url: ["recruiting_classes"], name: "Class Rankings" },
			{ url: ["negotiation", "college"], name: "Stay or Leave" },
		];
	} else if (props.type === "league" && props.college) {
		links = [
			{ url: ["league_stats", "college"], name: "League Stats" },
			{
				url: ["head2head_all", "all", "combined", "college"],
				name: "Head-to-Head",
			},
			{ url: ["history_all", "college"], name: "League History" },
			{
				url: ["team_records", "by_team", "all", "college"],
				name: "Team Records",
			},
			{
				url: ["awards_records", "champion", "college"],
				name: "Awards Records",
			},
			{
				url: ["season_preview", "current", "college"],
				name: "Season Previews",
			},
			{ url: ["notes", "teamSeason", "college"], name: "Team Notes" },
		];
		if (godMode) {
			links.push({
				url: ["edit_award_winners", currentSeason, "college"],
				name: "Edit Award Winners",
				className: "god-mode",
			});
		}
	} else if (props.type === "league") {
		links = [
			{ url: ["league_stats"], name: "League Stats" },
			{ url: ["head2head_all"], name: "Head-to-Head" },
			{ url: ["history_all"], name: "League History" },
			{ url: ["team_records"], name: "Team Records" },
			{ url: ["awards_records"], name: "Awards Records" },
			{
				url: ["all_star", "history"],
				name: "All-Star History",
			},
			{ url: ["season_preview"], name: "Season Previews" },
			{ url: ["notes", "teamSeason"], name: "Team Notes" },
		];
	} else if (props.type === "importExport" && props.college) {
		links = [
			{
				url: ["export_players", currentSeason, "college"],
				name: "Export Players",
			},
			{ url: ["export_stats", "college"], name: "Export Stats" },
			{ url: ["export_league"], name: "Export League" },
		];
	} else if (props.type === "importExport") {
		links = [
			{ url: ["import_players"], name: "Import Players" },
			...(REAL_PLAYERS_INFO
				? [
						{
							url: ["import_players_real"] as const,
							name: "Import Real Players",
						},
					]
				: []),
			{ url: ["export_players"], name: "Export Players" },
			{ url: ["export_league"], name: "Export League" },
		];
	} else if (props.type === "season") {
		const { over, season } = props;
		links = [
			{ url: ["season_preview", season], name: "Season Preview" },
			{ url: ["award_races", season], name: "Award Races" },
			{ url: ["news", "all", season], name: "News Feed" },
			...(over
				? [{ url: ["history", season] as const, name: "Season Summary" }]
				: []),
		];
	} else if (props.type === "schedule") {
		links =
			props.schoolTid === undefined
				? [{ url: ["schedule"], name: "Team Schedule" }]
				: props.schoolTid < 0
					? []
					: [
							{
								url: ["schedule", helpers.getTeamUrlPart(props.schoolTid)],
								name: "School Schedule",
							},
						];
	} else if (props.type === "globalSettings") {
		links = [
			{ url: "/settings", name: "Global Settings" },
			{ url: "/settings/default", name: "Default New League Settings" },
			...(window.mobile
				? []
				: [{ url: "/settings/keyboard", name: "Keyboard Shortcuts" }]),
		];
	} else if (props.type === "leaders") {
		const { playoffs, season, statType } = props;

		const defaultStat = bySport({
			baseball: "ba",
			basketball: "pts",
			football: "pssYds",
			hockey: "g",
		});

		links = props.college
			? [
					{
						url: [
							"leaders",
							typeof season === "number" ? season : currentSeason,
							statType,
							"college",
						],
						name: "League Leaders",
					},
					{
						url: ["leaders_years", defaultStat, statType, "college"],
						name: "Yearly Leaders",
					},
					{
						url: ["leaders_progressive", defaultStat, statType, "college"],
						name: "Progressive Leaders",
					},
					{
						url: [
							"player_stats",
							"college",
							typeof season === "number" ? season : currentSeason,
						],
						name: "Player Stats",
					},
				]
			: [
					{
						url: ["leaders", season, statType, playoffs],
						name: "League Leaders",
					},
					{
						url: ["leaders_years", defaultStat, statType, playoffs],
						name: "Yearly Leaders",
					},
					{
						url: ["leaders_progressive", defaultStat, statType, playoffs],
						name: "Progressive Leaders",
					},
					{
						url: [
							"player_stats",
							"all",
							season,
							bySport({
								baseball: "batting",
								football: "passing",
								basketball: statType,
								hockey: "skater",
							}),
							playoffs,
						],
						name: "Player Stats",
					},
				];
	} else if (props.type === "playerNotes" && props.college) {
		links = [
			{ url: ["notes", "player", "college"], name: "Player Notes" },
			{ url: ["watch_list", "perGame", "college"], name: "Watch List" },
		];
	} else if (props.type === "playerNotes") {
		links = [
			{ url: ["notes", "player"], name: "Player Notes" },
			{ url: ["watch_list"], name: "Watch List" },
		];
	} else {
		throw new Error("Invalid MoreLinks type");
	}

	if (links.length === 0) {
		return null;
	}

	return (
		<p>
			More:{" "}
			{links
				.filter(({ url }) => {
					if (keepSelfLink) {
						return true;
					}
					const key = typeof url === "string" ? url : url[0];
					return key !== page;
				})
				.map(({ className, url, name }, i) => {
					return (
						<Fragment key={url[0] + String(i)}>
							{i > 0 ? " | " : null}
							<a
								className={className}
								href={typeof url === "string" ? url : helpers.leagueUrl(url)}
							>
								{name.startsWith("League ") ? withLeagueWord(name, word) : name}
							</a>
						</Fragment>
					);
				})}
		</p>
	);
};
