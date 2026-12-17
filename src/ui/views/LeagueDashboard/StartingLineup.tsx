import { wrappedPlayerNameLabels } from "../../components/PlayerNameLabels.tsx";
import { helpers } from "../../util/helpers.ts";
import { getCols } from "../../../common/getCols.ts";
import type { View } from "../../../common/types.ts";
import {
	DEPTH_CHART_DEFAULT_POS,
	DEPTH_CHART_NAME,
} from "../../../common/constants.ts";
import { wrappedContract } from "../../components/contract.tsx";
import { DataTable } from "../../components/DataTable/index.tsx";
import {
	ratingWithChangeCol,
	wrappedRatingWithChange,
} from "../../components/RatingWithChange.tsx";
import { useLocal } from "../../util/local.ts";
import { collegeClassLabel } from "../../../common/college.ts";
import { lineupSlotOrder } from "../../../common/lineupSlots.ts";

const StartingLineup = ({
	numPlayersOnCourt,
	rosterHref = helpers.leagueUrl(["roster"]),
	school,
	starters,
	startersStats,
	teamUrlPart,
}: Pick<
	View<"leagueDashboard">,
	"numPlayersOnCourt" | "starters" | "startersStats"
> & {
	rosterHref?: string;
	teamUrlPart?: string;
	// The college level's dashboard: Class and NIL.
	school?: boolean;
}) => {
	const {
		challengeNoRatings,
		college: collegeMode,
		season,
	} = useLocal(["challengeNoRatings", "college", "season"]);
	const college = collegeMode || school;

	const cols = getCols(
		[
			"Name",
			"Pos",
			"Age",
			college ? { title: "Class" } : "stat:yearsWithTeam",
			"Ovr",
			"Pot",
			college ? { title: "NIL", sortType: "number" as const } : "Contract",
			...startersStats.map((stat) => `stat:${stat}`),
		],
		{
			Ovr: ratingWithChangeCol,
			Pot: ratingWithChangeCol,
		},
	);

	const isLineup =
		(__SPORT === "basketball" && numPlayersOnCourt >= starters.length) ||
		(__SPORT === "hockey" && numPlayersOnCourt === starters.length);

	// (A basketball five 1 to 5, the point guard's end to the center's.)
	const shown =
		__SPORT === "basketball" && isLineup
			? lineupSlotOrder(starters, (p) => p.ratings.pos)
			: starters;

	const rows = shown.map((p) => {
		return {
			key: p.pid,
			data: [
				wrappedPlayerNameLabels({
					injury: p.injury,
					jerseyNumber: p.jerseyNumber,
					pid: p.pid,
					skills: p.ratings.skills,
					defaultWatch: p.watch,
					firstName: p.firstName,
					firstNameShort: p.firstNameShort,
					lastName: p.lastName,
					awards: p.awards,
				}),
				p.ratings.pos,
				p.age,
				college ? collegeClassLabel(p, season) : p.stats.yearsWithTeam,
				!challengeNoRatings
					? wrappedRatingWithChange(p.ratings.ovr, p.ratings.dovr)
					: null,
				!challengeNoRatings
					? wrappedRatingWithChange(p.ratings.pot, p.ratings.dpot)
					: null,
				school
					? (p as { nil?: number }).nil === undefined
						? null
						: {
								value: helpers.formatCurrency(
									(p as { nil?: number }).nil! / 1000,
									"M",
								),
								sortValue: (p as { nil?: number }).nil,
							}
					: wrappedContract(p),
				...startersStats.map((stat) => helpers.roundStat(p.stats[stat], stat)),
			],
		};
	});

	return (
		<>
			<DataTable
				className="mb-0"
				cols={cols}
				controls="menu"
				// Keep the lineup order
				defaultSort="disableSort"
				defaultStickyCols={1}
				name="LeagueDashboard:StartingLineup"
				rows={rows}
				title={<h2>{isLineup ? "Starting Lineup" : "Top Players"}</h2>}
			/>
			<div />
			{DEPTH_CHART_NAME ? (
				<a
					href={helpers.leagueUrl(
						teamUrlPart === undefined
							? ["depth"]
							: ["depth", DEPTH_CHART_DEFAULT_POS, teamUrlPart],
					)}
				>
					» {DEPTH_CHART_NAME}
				</a>
			) : (
				<a href={rosterHref}>» Full Roster</a>
			)}
		</>
	);
};

export default StartingLineup;
