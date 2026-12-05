import clsx from "clsx";
import { useEffect } from "react";
import { isSchoolTid, schoolTid } from "../../../common/college.ts";
import { helpers } from "../../util/helpers.ts";
import { useLocal } from "../../util/local.ts";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";
import { useViewData } from "../../util/viewManager.tsx";

// A pro league running its college level: the same pages show either, and
// this flips between them - a team page to the same page for a school, the
// standings to the college conferences, and back.

// Team pages that have a school version, by view id.
const TEAM_PAGES: Record<string, string> = {
	roster: "roster",
	schedule: "schedule",
	gameLog: "game_log",
};

let lastSchoolTid: number | undefined;

// The stats pages, which show every team or every school.
const statsPageUrl = (
	idLoaded: string | undefined,
	toCollege: boolean,
	season: number,
) => {
	if (idLoaded === "playerStats") {
		return helpers.leagueUrl([
			"player_stats",
			toCollege ? "college" : "all",
			season,
		]);
	}
	if (idLoaded === "leaders") {
		return toCollege
			? helpers.leagueUrl(["leaders", season, "perGame", "college"])
			: helpers.leagueUrl(["leaders", season]);
	}
	if (idLoaded === "playoffs") {
		return toCollege
			? helpers.leagueUrl(["playoffs", season, "college"])
			: helpers.leagueUrl(["playoffs", season]);
	}
	if (idLoaded === "teamStats") {
		return toCollege
			? helpers.leagueUrl(["team_stats", season, "team", "college"])
			: helpers.leagueUrl(["team_stats", season]);
	}
};

export const LevelSwitch = () => {
	const { collegeLevel, schoolInfoCache, schoolPolls, season, userTid } =
		useLocal([
			"collegeLevel",
			"schoolInfoCache",
			"schoolPolls",
			"season",
			"userTid",
		]);
	const { idLoaded, data } = useViewData();

	const tid = typeof data.tid === "number" ? data.tid : undefined;
	useEffect(() => {
		if (tid !== undefined && isSchoolTid(tid)) {
			lastSchoolTid = tid;
		}
	}, [tid]);

	if (!collegeLevel || schoolInfoCache.length === 0) {
		return null;
	}

	const pageSeason = typeof data.season === "number" ? data.season : season;
	const college =
		idLoaded === "top25" ||
		data.type === "college" ||
		data.college === true ||
		(tid !== undefined && isSchoolTid(tid));

	const teamPage = idLoaded ? TEAM_PAGES[idLoaded] : undefined;

	const go = (toCollege: boolean) => {
		if (toCollege === college) {
			return;
		}
		let url;
		const statsUrl = statsPageUrl(idLoaded, toCollege, pageSeason);
		if (statsUrl) {
			url = statsUrl;
		} else if (toCollege) {
			const school =
				lastSchoolTid ??
				(schoolPolls?.weeks.at(-1)?.sids[0] !== undefined
					? schoolTid(schoolPolls.weeks.at(-1)!.sids[0]!)
					: schoolTid(0));
			url = teamPage
				? helpers.leagueUrl([
						teamPage as "roster",
						helpers.getTeamUrlPart(school),
						pageSeason,
					])
				: helpers.leagueUrl(["standings", pageSeason, "college"]);
		} else {
			url =
				teamPage && tid !== undefined
					? helpers.leagueUrl([
							teamPage as "roster",
							helpers.getTeamUrlPart(userTid),
							pageSeason,
						])
					: helpers.leagueUrl(["standings", pageSeason]);
		}
		realtimeUpdate([], url);
	};

	return (
		<div className="btn-group btn-group-sm mx-1 flex-shrink-0" role="group">
			<button
				type="button"
				className={clsx("btn", college ? "btn-light-bordered" : "btn-primary")}
				onClick={() => go(false)}
			>
				Pro
			</button>
			<button
				type="button"
				className={clsx("btn", college ? "btn-primary" : "btn-light-bordered")}
				onClick={() => go(true)}
			>
				College
			</button>
		</div>
	);
};
