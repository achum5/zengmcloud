import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import { useLocal } from "../util/local.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { View } from "../../common/types.ts";
import { frivolitiesMenu } from "../util/frivolities.ts";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { wrappedTeamAbbrevLink } from "../components/TeamAbbrevLink.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { CountryFlag } from "../components/CountryFlag.tsx";
import { schoolTid, sidOfTid } from "../../common/college.ts";

export const genView = (
	type: "college" | "country" | "draftPosition" | "jerseyNumbers",
) => {
	return ({
		college,
		infos,
		stats,
		displayStat,
	}: View<"colleges"> & { college?: boolean }) => {
		useTitleBar({
			title:
				type === "college"
					? "Colleges"
					: type === "country"
						? "Countries"
						: type === "draftPosition"
							? "Best Player at Every Pick"
							: "Jersey Numbers",
			customMenu: frivolitiesMenu,
		});

		const local = useLocal([
			"challengeNoRatings",
			"schoolInfoCache",
			"teamInfoCache",
			"schoolSid",
			"userTid",
		]);
		const { challengeNoRatings, teamInfoCache } = local;
		// The college side's Countries: schools where a pro list has teams.
		const userTid = college
			? local.schoolSid !== undefined
				? schoolTid(local.schoolSid)
				: undefined
			: local.userTid;
		const abbrevOf = (tid: number) =>
			college
				? local.schoolInfoCache[sidOfTid(tid)]?.abbrev
				: teamInfoCache[tid]?.abbrev;

		const groupCols = getCols([
			type === "college"
				? "College"
				: type === "country"
					? "Country"
					: type === "draftPosition"
						? "Pick"
						: "stat:jerseyNumber",
			"# Players",
			"Active",
			...(type === "jerseyNumbers"
				? [
						{
							...getCols(["Retired"])[0]!,
							desc: "Number of teams that retired this jersey number",
						},
					]
				: []),
			"HoF",
			"stat:gp",
			"stat:gpPerPlayer",
			`stat:${displayStat}`,
			`stat:${displayStat}PerPlayer`,
		]);
		const bestPlayerCols = getCols(
			[
				"Name",
				"Pos",
				"Drafted",
				"Retired",
				"Pick",
				"Peak Ovr",
				"Team",
				...stats.map((stat) => `stat:${stat}`),
			],
			// The college level: college careers, as its Player Rankings.
			college
				? {
						Retired: { title: "Left", desc: "Last College Season" },
						Team: { title: "School" },
					}
				: undefined,
		);

		const superCols = [
			{
				title: "",
				colspan: groupCols.length,
			},
			{
				title: "Best Player",
				colspan: bestPlayerCols.length,
			},
		];

		const cols = [...groupCols, ...bestPlayerCols];

		const rows: DataTableRow<"player">[] = infos.map((c) => {
			const p = c.p;

			const abbrev = abbrevOf(p.legacyTid);

			const showRatings = !challengeNoRatings || p.retiredYear !== Infinity;

			const nameText =
				type === "draftPosition" && c.name === "undrafted" ? "none" : c.name;

			return {
				key: c.name,
				metadata: {
					type: "player",
					pid: p.pid,
					season: "career",
					playoffs: "regularSeason",
				},
				data: [
					{
						value: (
							<a
								href={
									college
										? helpers.leagueUrl([
												"frivolities",
												"most",
												"country",
												window.encodeURIComponent(c.name),
												"college",
											])
										: helpers.leagueUrl([
												"frivolities",
												"most",
												type === "college"
													? "college"
													: type === "country"
														? "country"
														: type === "draftPosition"
															? "at_pick"
															: "jersey_number",
												window.encodeURIComponent(c.name),
											])
								}
							>
								{type === "country" ? (
									<CountryFlag className="me-1" country={c.name} />
								) : null}
								{nameText}
							</a>
						),
						searchValue: nameText,
						sortValue: nameText,
					},
					c.numPlayers,
					c.numActivePlayers,
					...(type === "jerseyNumbers" ? [c.numRetired] : []),
					c.numHof,
					helpers.roundStat(c.gp, "gp"),
					(c.gp / c.numPlayers).toFixed(1),
					helpers.roundStat(c.displayStat, displayStat),
					(c.displayStat / c.numPlayers).toFixed(1),
					{
						...wrappedPlayerNameLabels({
							pid: p.pid,
							jerseyNumber: p.jerseyNumber,
							firstName: p.firstName,
							firstNameShort: p.firstNameShort,
							lastName: p.lastName,
						}),
						classNames: {
							"table-danger": p.hof,
							"table-success": p.retiredYear === Infinity,
							"table-info":
								userTid !== undefined && p.statsTids.includes(userTid),
						},
					},
					p.bestPos,
					college && p.draft.round === 0 ? null : p.draft.year,
					p.retiredYear === Infinity ? null : p.retiredYear,
					p.draft.round > 0 ? `${p.draft.round}-${p.draft.pick}` : "",
					showRatings ? p.peakOvr : null,
					{
						...wrappedTeamAbbrevLink({
							tid: p.legacyTid,
							abbrev,
							page: "team_history",
						}),
						classNames: {
							"table-info": p.legacyTid === userTid,
						},
					},
					...stats.map((stat) => helpers.roundStat(p.careerStats[stat], stat)),
				],
			};
		});

		return (
			<>
				{college ? (
					<p>
						Players who have played for your school are{" "}
						<span className="text-info">highlighted in blue</span>. Players
						still in college are{" "}
						<span className="text-success">highlighted in green</span>. College
						Hall of Famers are{" "}
						<span className="text-danger">highlighted in red</span>.
					</p>
				) : (
					<p>
						Players who have played for your team are{" "}
						<span className="text-info">highlighted in blue</span>. Active
						players are{" "}
						<span className="text-success">highlighted in green</span>. Hall of
						Famers are <span className="text-danger">highlighted in red</span>.
					</p>
				)}
				<DataTable
					cols={cols}
					defaultSort={[type === "jerseyNumbers" ? 7 : 6, "desc"]}
					defaultStickyCols={window.mobile ? 0 : 1}
					name={
						type === "college"
							? "Colleges"
							: college
								? "CollegeCountries"
								: "Countries"
					}
					rows={rows}
					superCols={superCols}
				/>
			</>
		);
	};
};

export default genView("college");
