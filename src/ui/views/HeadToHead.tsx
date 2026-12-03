import useTitleBar from "../hooks/useTitleBar.tsx";
import { dropdownOptions } from "../hooks/useDropdownOptions.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import type { View } from "../../common/types.ts";
import { wrappedMovOrDiff } from "../components/MovOrDiff.tsx";
import { wrappedTeamLogoAndName } from "../components/TeamLogoAndName.tsx";
import { useLocal } from "../util/local.ts";
import type { LeagueUrlParts } from "../router/types.ts";
import { schoolTid, sidOfTid } from "../../common/college.ts";

const HeadToHead = ({
	college,
	season,
	teams,
	tid,
	ties,
	type,
	otl,
	totals,
}: View<"headToHead">) => {
	useTitleBar({
		title: "Head-to-Head",
		dropdown: {
			fields: [
				{ key: "team", options: { type: "teams" }, value: tid },
				{
					key: "season",
					options: { type: "seasons", all: true },
					value: season,
				},
				{
					key: "type",
					label: "Regular season or playoffs",
					options: college
						? dropdownOptions.collegePlayoffsCombined
						: dropdownOptions.playoffsCombined,
					value: type,
				},
			],
			view: "headToHead",
		},
	});
	const { schoolInfoCache, teamInfoCache, schoolSid, userTid } = useLocal([
		"schoolInfoCache",
		"teamInfoCache",
		"schoolSid",
		"userTid",
	]);
	// The college level: the coach's school.
	const highlightTid = college
		? schoolSid === undefined
			? undefined
			: schoolTid(schoolSid)
		: userTid;

	const cols = getCols([
		"Team",
		"stat:gp",
		"W",
		"L",
		...(otl ? ["OTL"] : []),
		...(ties ? ["T"] : []),
		"%",
		"PS",
		"PA",
		"Diff",
		"PS/g",
		"PA/g",
		"Diff",
		...(type === "regularSeason"
			? []
			: ["Rounds Won", "Rounds Lost", "Finals Won", "Finals Lost"]),
	]);
	if (college) {
		cols[0] = { ...cols[0]!, title: "School" };
	}
	if (college && type !== "regularSeason") {
		// (Each postseason game is a round.)
		const n = cols.length;
		const titles = [
			["Rounds Won", "Postseason Games Won"],
			["Rounds Lost", "Postseason Games Lost"],
			["Title Games Won", "Title Games Won"],
			["Title Games Lost", "Title Games Lost"],
		] as const;
		for (const [i, [title, desc]] of titles.entries()) {
			cols[n - 4 + i] = { ...cols[n - 4 + i]!, title, desc };
		}
	}

	const makeRow = (t: typeof totals) => {
		const gp = t.won + t.lost + t.otl + t.tied;

		const movOrDiffStats = {
			pts: t.pts,
			oppPts: t.oppPts,
			gp,
		};

		return [
			t.won + t.lost + t.tied + t.otl,
			t.won,
			t.lost,
			...(otl ? [t.otl] : []),
			...(ties ? [t.tied] : []),
			helpers.roundWinp(t.winp),
			helpers.roundStat(t.pts, "pts", true),
			helpers.roundStat(t.oppPts, "pts", true),
			wrappedMovOrDiff(movOrDiffStats, "diff"),
			helpers.roundStat(t.pts / gp, "pts"),
			helpers.roundStat(t.oppPts / gp, "pts"),
			wrappedMovOrDiff(movOrDiffStats, "mov"),
			...(type === "regularSeason"
				? []
				: [t.seriesWon, t.seriesLost, t.finalsWon, t.finalsLost]),
		];
	};

	// Each opponent goes to the two teams' page (two schools' too).
	const rows = teams.map((t) => {
		const urlParts: LeagueUrlParts = [
			"rivalry",
			college
				? `${schoolInfoCache[sidOfTid(tid)]?.abbrev ?? ""}_${tid}`
				: `${teamInfoCache[tid]?.abbrev ?? ""}_${tid}`,
			`${t.seasonAttrs.abbrev}_${t.tid}`,
		];

		return {
			key: t.tid,
			data: [
				wrappedTeamLogoAndName(t, helpers.leagueUrl(urlParts)),
				...makeRow(t),
			],
			classNames: {
				"table-info": t.tid === highlightTid,
			},
		};
	});

	const footer = {
		data: ["Total", ...makeRow(totals)],
	};

	return (
		<>
			<MoreLinks
				type="team"
				page="head2head"
				tid={tid}
				season={season === "all" ? undefined : season}
			/>

			{college ? null : (
				<p>
					View{" "}
					<a href={helpers.leagueUrl(["head2head_all", season, type])}>
						head-to-head results for all teams
					</a>{" "}
					in one giant table.
				</p>
			)}

			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={1}
				name="HeadToHead"
				nonfluid
				rows={rows}
				footer={footer}
			/>
		</>
	);
};

export default HeadToHead;
