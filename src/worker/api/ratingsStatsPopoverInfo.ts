import { PLAYER, RATINGS } from "../../common/constants.ts";
import { bySport } from "../../common/sportFunctions.ts";
import {
	isCollegeTid,
	isSchoolTid,
	type StatsLevel,
	statsRowsAt,
} from "../../common/college.ts";
import {
	coarseRowFacts,
	seasonShownCoarse,
} from "../../common/coarsenRating.ts";
import { last, maxBy } from "../../common/utils.ts";
import type { PlayerWithoutKey } from "../../common/types.ts";
import { player } from "../core/index.ts";
import { idb } from "../db/index.ts";
import {
	exhibitionPlayer,
	exhibitionRatingsCoarse,
	isExhibitionPid,
} from "../util/exhibitionPlayers.ts";
import { g, local } from "../util/index.ts";
import { coarseRules } from "../util/proCollege.ts";
import { getLiveShown } from "../util/liveGameShown.ts";

// THE RATINGS/STATS POPOVER'S PLAYER (components/RatingsStatsPopover), also
// what a player link's quick look shows (linkPreview.ts).

export const getEightyTwoZeroDraftPlayer = (pid: number) => {
	const draft = local.eightyTwoZeroDraft;
	if (!draft) {
		return;
	}

	const hasPid = ({ p }: { p: PlayerWithoutKey }) => {
		return p.pid === pid;
	};

	return (
		draft.currentTeam?.players.find(hasPid)?.p ?? draft.picks.find(hasPid)?.p
	);
};

// Which level's lines the ratings/stats popover shows: a player at school (or
// a draft prospect who played there) his college lines, a pro his pro ones,
// a pro who went to college the side he was hovered on.
export const popoverLevel = (
	p: { tid: number; stats: { tid: number }[] },
	side: StatsLevel | undefined,
): StatsLevel => {
	if (!g.get("collegeLevel")) {
		return "pro";
	}
	if (isCollegeTid(p.tid)) {
		return "college";
	}
	if (!p.stats.some((row) => isSchoolTid(row.tid))) {
		return "pro";
	}
	// (A draft prospect's only lines are his college ones, on the pros' Draft
	// pages too.)
	if (p.tid === PLAYER.UNDRAFTED) {
		return "college";
	}
	return side ?? "pro";
};

export const ratingsStatsPopoverInfo = async ({
	pid,
	season,
	level: side,
}: {
	pid: number;
	season?: number;
	level?: StatsLevel;
}) => {
	const blankObj = {
		abbrev: undefined,
		age: undefined,
		jerseyNumber: undefined,
		name: undefined,
		note: undefined,
		ratings: undefined,
		stats: undefined,
		tid: undefined,
		type: undefined,
		coarseRatings: undefined,
	};

	if (Number.isNaN(pid) || typeof pid !== "number") {
		return blankObj;
	}

	let p;
	let eightyTwoZeroDraftPlayer = false;
	const exhibition = isExhibitionPid(pid);
	if (exhibition) {
		p = exhibitionPlayer(pid);
		if (!p) {
			return blankObj;
		}
	} else if (local.liveSimRatingsStatsPopoverPlayers) {
		p = local.liveSimRatingsStatsPopoverPlayers[pid];
	} else {
		p = getEightyTwoZeroDraftPlayer(pid);
		eightyTwoZeroDraftPlayer = p !== undefined;
	}

	if (!p) {
		p = await idb.merged.players.get(pid);
	}

	if (!p) {
		return blankObj;
	}

	const currentSeason = g.get("season");

	// (An exhibition's man has that season's line alone.)
	const level = exhibition
		? isSchoolTid(p.stats.at(-1)?.tid ?? PLAYER.FREE_AGENT)
			? "college"
			: "pro"
		: eightyTwoZeroDraftPlayer
			? "pro"
			: popoverLevel(p, side);

	let actualSeason: number | undefined;
	let draftProspect = false;
	if ((exhibition || eightyTwoZeroDraftPlayer) && p.stats.length > 0) {
		actualSeason = p.stats.at(-1)!.season;
	} else if (level === "college") {
		// His college lines, as the pros': the season asked for (or this one)
		// when he was at school then, else his college career. (Not BBGM's
		// "draft prospect" view below: a college player's draft year is his
		// last season of eligibility, and his lines are right here.)
		const wanted = season ?? currentSeason;
		const atSchool =
			statsRowsAt(p.stats, "college").some((row) => row.season === wanted) ||
			(isCollegeTid(p.tid) && wanted === currentSeason);
		actualSeason =
			atSchool && p.ratings.some((row) => row.season === wanted)
				? wanted
				: undefined;
	} else {
		if (season !== undefined) {
			// For draft prospects, show their draft season, otherwise they will be skipped due to not having ratings in g.get("season")
			actualSeason = p.draft.year > season ? p.draft.year : season;
		} else {
			actualSeason =
				p.draft.year > currentSeason ? p.draft.year : currentSeason;
		}

		// If player has no stats that season and is not a draft prospect, show career stats
		if (
			p.draft.year < actualSeason &&
			!p.ratings.some((row) => row.season === actualSeason)
		) {
			actualSeason = undefined;
		}

		if (p.draft.year === actualSeason) {
			draftProspect = true;
			actualSeason = undefined;
		}
	}

	const stats = bySport({
		baseball: ["keyStats"],
		basketball: [
			"pts",
			"trb",
			"ast",
			"blk",
			"stl",
			"tov",
			"min",
			"per",
			"ewa",
			"tsp",
			"tpar",
			"ftr",
			"fgp",
			"tpp",
			"ftp",
		],
		football: ["keyStats"],
		hockey: ["keyStatsWithGoalieGP"],
	} as const);

	// No "note" - the popover used to print the player's whole career writeup
	// under his ratings, which is a lot of prose to hang off a hover. Season
	// writeups are read from their own row in the stats table now.
	const includeAbbrev = !exhibition && !eightyTwoZeroDraftPlayer;
	const attrs = [
		"name",
		"jerseyNumber",
		"tid",
		"age",
		...(includeAbbrev ? (["abbrev"] as const) : []),
	] as const;
	const ratings = [
		"pos",
		"ovr",
		"pot",
		"season",
		"tid",
		...RATINGS,
		...(includeAbbrev ? (["abbrev"] as const) : []),
	] as const;

	// (An exhibition's man goes by the league he is from.)
	const exhibitionCoarse = exhibition && exhibitionRatingsCoarse(pid);

	const formatOptions = {
		attrs,
		ratings,
		stats: ["tid", "season", "playoffs", ...stats],
		showNoStats: true,
		showRetired: true,
		oldStats: true,
		fuzz: true,
		coarsenRatings: exhibition ? (exhibitionCoarse ? "always" : false) : true,
		// (A game still being played live on somebody's screen isn't in his
		// line yet - liveGameShown.ts. Not for the exhibition and 82-0 players,
		// who aren't in the league's games.)
		liveShown: includeAbbrev ? await getLiveShown() : undefined,
		level,
	} as const;

	let info;
	if (actualSeason === undefined) {
		// Career stats
		const p2 = await player.format(p, formatOptions);
		if (!p2) {
			return blankObj;
		}

		const { careerStats, ratings: allRatings, stats: allStats, ...rest } = p2;

		// Draft prospect ratings, or peak ratings. Which season peaked is decided
		// from the TRUE ratings - a coarsened ovr ties a whole decade together, so
		// picking the max off the processed rows would pick an arbitrary one - but
		// the row that gets DISPLAYED is the processed one. Reading it straight
		// off `p` showed raw ratings: no fuzz, and no coarsening either.
		// (A college career: his ratings in his last season at school.)
		const lastCollegeSeason =
			level === "college"
				? statsRowsAt(p.stats, "college").at(-1)?.season
				: undefined;
		const peakSeason =
			lastCollegeSeason ?? maxBy(p.ratings, (row) => row.ovr)?.season;
		const ratingsRow = draftProspect
			? // (As the draft took him, like draftRatingsFromRows: his first row is
				// his first season of college, if he played any.)
				(allRatings.findLast((row) => row.season <= p.draft.year) ??
				allRatings[0])
			: (allRatings.find((row) => row.season === peakSeason) ??
				last(allRatings));

		info = {
			...rest,
			age: ratingsRow.season - p.born.year,
			ratingsRow,
			statsRow: careerStats,
		};
	} else {
		const p2 = await player.format(p, {
			...formatOptions,
			season: actualSeason,
		});
		if (!p2) {
			return blankObj;
		}

		const { ratings: ratingsRow, stats: statsRow, ...rest } = p2;
		info = {
			...rest,
			ratingsRow,
			statsRow,
		};
	}

	// abbrev and tid in ratings/stats are only used to determine the team for past seasons, so remove them from the output
	const {
		abbrev: ratingsAbbrev,
		tid: ratingsTid,
		...ratingsOutput
	} = info.ratingsRow;
	const {
		playoffs: statsPlayoffs,
		season: statsSeason,
		tid: statsTid,
		...statsOutput
	} = info.statsRow;
	const {
		ratingsRow,
		statsRow,
		abbrev: currentAbbrev,
		tid: currentTid,
		...rest
	} = info;

	let abbrev: string | undefined = currentAbbrev;
	let tid: number | undefined = currentTid;
	if (
		!eightyTwoZeroDraftPlayer &&
		(actualSeason === undefined || actualSeason < currentSeason)
	) {
		abbrev = ratingsAbbrev;
		tid = ratingsTid;
	}

	let type: "career" | "current" | "draft" | number;
	// (A college career is shown with his last school season's ratings, not
	// his peak: "Ratings" over "Career Stats", as a draft prospect's.)
	if (draftProspect || (level === "college" && actualSeason === undefined)) {
		type = "draft";
	} else if (actualSeason === undefined) {
		type = "career";
	} else if (actualSeason >= currentSeason) {
		type = "current";
	} else {
		type = actualSeason;
	}

	// Whether the row above actually came back coarsened, decided here because
	// this is where it was (or wasn't) done. The UI colours ratings on a 0-10 or
	// a 0-100 gradient depending on this, and it used to re-derive it from `tid`
	// alone - which got it wrong the moment a drafted player's prospect season
	// came back at full resolution, painting every number green. One source of
	// truth so the two can't drift again.
	// (format's own rule for the row, seasonShownCoarse.)
	const rules = coarseRules();
	const coarseRatings = exhibition
		? exhibitionCoarse
		: seasonShownCoarse(
				!!g.get("hideRatingsOnesDigit"),
				coarseRowFacts(p, rules),
				ratingsRow?.season,
				rules,
			);

	return {
		...rest,
		abbrev,
		tid,
		ratings: ratingsOutput,
		stats: statsOutput,
		type,
		coarseRatings,
	};
};
