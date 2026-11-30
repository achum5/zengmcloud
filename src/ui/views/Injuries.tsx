import { DataTable } from "../components/DataTable/index.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";
import { PLAYER } from "../../common/constants.ts";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { wrappedTeamAbbrevLink } from "../components/TeamAbbrevLink.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedCheckmarkOrCross } from "../components/CheckmarkOrCross.tsx";
import { useLocal } from "../util/local.ts";
import { injuryDropCell } from "../util/injuryDropCell.ts";
import { gamesOutCellData } from "../util/gamesOutCellData.ts";
import { schoolTid } from "../../common/college.ts";

const Injuries = ({
	college,
	inDays,
	injuries,
	season,
	stats,
	team,
}: View<"injuries">) => {
	useTitleBar({
		title: "Injuries",
		dropdown: {
			fields: [
				{
					key: "team",
					options: {
						type: "teams",
						all: true,
						remainingPlayoffTeams: true,
						watch: true,
					},
					value: team,
				},
				{
					key: "season",
					options: { type: "seasons", current: true },
					value: season,
				},
			],
			view: "injuries",
		},
	});

	const {
		challengeNoRatings,
		season: currentSeason,
		schoolSid,
		userTid: proUserTid,
	} = useLocal([
		"challengeNoRatings",
		"godMode",
		"season",
		"schoolSid",
		"userTid",
	]);
	// The college level: the school this user coaches.
	const userTid = college
		? schoolSid === undefined
			? undefined
			: schoolTid(schoolSid)
		: proUserTid;

	const cols = getCols(
		[
			"Name",
			"Pos",
			"Team",
			"Age",
			"Ovr",
			"Pot",
			...stats.map((stat) => `stat:${stat}`),
			"TypeInjury",
			"Games",
			// On the NBA calendar: days, then the games they take in.
			...(inDays ? ["Games Out"] : []),
			"Playing Through?",
			"Ovr Drop",
			"Pot Drop",
		],
		{
			...(inDays ? { Games: { title: "Days", desc: "Days Out" } } : {}),
			...(college ? { Team: { title: "School" } } : {}),
		},
	);

	const numericSeason = typeof season === "number" ? season : currentSeason;

	const rows: DataTableRow<"player">[] = injuries.map((p, i) => {
		const showRatings = !challengeNoRatings || p.tid === PLAYER.RETIRED;

		return {
			key: season === "current" ? p.pid : i,
			metadata: {
				type: "player",
				pid: p.pid,
				season: numericSeason,
				playoffs: "regularSeason",
			},
			data: [
				wrappedPlayerNameLabels({
					pid: p.pid,
					season: typeof season === "number" ? season : undefined,
					skills: p.ratings.skills,
					defaultWatch: p.watch,
					firstName: p.firstName,
					firstNameShort: p.firstNameShort,
					lastName: p.lastName,
					awards: p.awards,
					awardsSeason: numericSeason,
				}),
				p.ratings.pos,
				wrappedTeamAbbrevLink({
					tid: p.stats.tid,
					abbrev: p.stats.abbrev,
					season: typeof season === "number" ? season : undefined,
				}),
				p.age,
				showRatings ? p.ratings.ovr : null,
				showRatings ? p.ratings.pot : null,
				...stats.map((stat) => helpers.roundStat(p.stats[stat], stat)),
				p.type,
				inDays ? (p.days ?? p.games) : p.games,
				...(inDays ? [gamesOutCellData(p.gamesOut)] : []),
				wrappedCheckmarkOrCross({ hideCross: true, success: p.playingThrough }),
				showRatings ? injuryDropCell(p.ovrDrop) : null,
				showRatings ? injuryDropCell(p.potDrop) : null,
			],
			classNames: {
				"table-danger": p.hof,
				"table-info": p.stats.tid === userTid,
			},
		};
	});

	return (
		<>
			<p>
				Players {college ? "at your school" : "on your team"} are{" "}
				<span className="text-info">highlighted in blue</span>. Players in the
				Hall of Fame are <span className="text-danger">highlighted in red</span>
				.
			</p>

			{rows.length > 0 ? (
				<DataTable
					cols={cols}
					defaultSort={[cols.length - 3, "asc"]}
					defaultStickyCols={window.mobile ? 0 : 1}
					name="Injuries"
					pagination
					rows={rows}
				/>
			) : (
				<p>No injured players found.</p>
			)}
		</>
	);
};

export default Injuries;
