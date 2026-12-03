import { useState } from "react";
import { dropdownOptions } from "../hooks/useDropdownOptions.tsx";
import { DataTable } from "../components/DataTable/index.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";
import TeamLogoAndName from "../components/TeamLogoAndName.tsx";
import { useLocal } from "../util/local.ts";
import { schoolTid } from "../../common/college.ts";

// The college level: schools, by school or by
// conference, the national tournament for the playoffs.
const COLLEGE_TYPE = [{ key: "college", label: "College" }];
const COLLEGE_TITLES = {
	Team: { title: "School" },
	PlayoffAppearances: {
		title: "Tourney",
		desc: "National Tournament Appearances",
	},
	Finals: { title: "Title Games", desc: "National Title Game Appearances" },
	Titles: { desc: "National Championships Won" },
	BR: { desc: "Best Record in the Country" },
};

const teamLink = (t: View<"teamRecords">["teams"][number]) => {
	return {
		value: t.root ? (
			<TeamLogoAndName
				t={{ ...t, seasonAttrs: t }}
				url={helpers.leagueUrl(["team_history", `${t.abbrev}_${t.tid}`])}
			/>
		) : (
			<span className="ms-2">
				{t.region} {t.name}
			</span>
		),
		searchValue: `${t.region} ${t.name}`,
		sortValue: t.sortValue,
	};
};

const isHistorical = (t: { root: boolean; disabled?: boolean }) =>
	!t.root || t.disabled;

const blankIfZero = (x: number) => (x === 0 ? undefined : x);

const TeamRecords = ({
	awardTypes,
	byType,
	college,
	filter,
	teams,
	ties,
	otl,
	usePts,
}: View<"teamRecords">) => {
	const [showHistorical, setShowHistorical] = useState(true);

	useTitleBar({
		title: "Team Records",
		dropdown: {
			fields: [
				{
					key: "byType",
					label: "Group by",
					options: college
						? dropdownOptions.teamRecordType.filter(
								(option) => option.key !== "by_div",
							)
						: dropdownOptions.teamRecordType,
					value: byType,
				},
				{
					key: "filter",
					label: "Teams",
					options: dropdownOptions.teamRecordsFilter,
					value: filter,
				},
				...(college
					? [
							{
								key: "type",
								label: "Pro or college",
								options: COLLEGE_TYPE,
								value: "college",
							} as const,
						]
					: []),
			],
			view: "teamRecords",
		},
	});
	const local = useLocal(["schoolSid", "userTid"]);
	const userTid = college
		? local.schoolSid === undefined
			? -1
			: schoolTid(local.schoolSid)
		: local.userTid;

	let displayName: string;
	if (byType === "by_conf") {
		displayName = "Conference";
	} else if (byType === "by_div") {
		displayName = "Division";
	} else {
		displayName = "Team";
	}

	const cols = getCols(
		[
			...(displayName === "Division" ? ["Conference"] : []),
			displayName,
			"Start",
			"End",
			"# Seasons",
			"W",
			"L",
			...(otl ? ["OTL"] : []),
			...(ties ? ["T"] : []),
			...(usePts ? ["PTS", "PTS%"] : ["%"]),
			"PlayoffAppearances",
			"Last",
			"Finals",
			"Last",
			"Titles",
			"Last",
			"BR",
			"BRC",
			...(college ? [] : ["BRD"]),
			...awardTypes.map((award) => {
				return {
					desc: award.name,
					title: award.shortName,
					sortSequence: ["desc", "asc"] as const,
					sortType: "number" as const,
				};
			}),
			...(college ? [] : ["AS", "ASMVP"]),
		],
		college ? COLLEGE_TITLES : {},
	);

	const lasts = cols.filter((col) => col.title === "Last");
	lasts[0]!.desc = college
		? "Last National Tournament Appearance"
		: "Last Playoffs Appearance";
	lasts[1]!.desc = college
		? "Last National Title Game"
		: "Last Finals Appearance";
	lasts[2]!.desc = college ? "Last National Championship" : "Last Championship";

	const rows = teams
		.filter((t) => showHistorical || !isHistorical(t))
		.map((t, i) => {
			return {
				key: i,
				data: [
					...(displayName === "Division" ? [t.confName] : []),
					byType === "by_team" ? teamLink(t) : t.name,
					t.start,
					t.end,
					t.numSeasons,
					t.won,
					t.lost,
					...(otl ? [t.otl] : []),
					...(ties ? [t.tied] : []),
					...(usePts
						? [t.pts, helpers.roundWinp(t.ptsPct)]
						: [helpers.roundWinp(t.winp)]),
					blankIfZero(t.playoffs),
					t.lastPlayoffs,
					blankIfZero(t.finals),
					t.lastFinals,
					blankIfZero(t.titles),
					t.lastTitle,
					blankIfZero(t.bestRecord),
					blankIfZero(t.bestRecordConf),
					...(college ? [] : [blankIfZero(t.bestRecordDiv)]),
					...awardTypes.map((award) => {
						return t.custom[award.shortName];
					}),
					...(college
						? []
						: [blankIfZero(t.allStar), blankIfZero(t.allStarMVP)]),
				],
				classNames: {
					"text-body-secondary": !t.root,
					"table-info": byType === "by_team" && t.root && t.tid === userTid,
				},
			};
		});

	const hasHistoricalTeams = byType === "by_team" && teams.some(isHistorical);

	return (
		<>
			<MoreLinks type="league" page="team_records" college={college} />

			{hasHistoricalTeams ? (
				<button
					className="btn btn-secondary"
					onClick={() => {
						setShowHistorical((show) => !show);
					}}
				>
					{showHistorical ? "Hide historical teams" : "Show historical teams"}
				</button>
			) : null}

			<DataTable
				className="align-middle"
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={1}
				name="TeamRecords"
				nonfluid
				rows={rows}
			/>
		</>
	);
};

export default TeamRecords;
