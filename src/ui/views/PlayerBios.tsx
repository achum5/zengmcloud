import { DataTable } from "../components/DataTable/index.tsx";
import { useLevelSide } from "../components/Controller/LevelSwitch.tsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { helpers } from "../util/helpers.ts";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";
import { PLAYER } from "../../common/constants.ts";
import { wrappedMood } from "../components/Mood.tsx";
import { wrappedHeight } from "../components/Height.tsx";
import { wrappedWeight } from "../components/Weight.tsx";
import {
	wrappedContractAmount,
	wrappedContractExp,
} from "../components/contract.tsx";
import { wrappedPlayerNameLabels } from "../components/PlayerNameLabels.tsx";
import { wrappedTeamAbbrevLink } from "../components/TeamAbbrevLink.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { CountryFlag } from "../components/CountryFlag.tsx";
import { useLocal } from "../util/local.ts";
import { exemptFromCoarseRatings } from "../../common/coarsenRating.ts";
import { schoolTid } from "../../common/college.ts";

const PlayerBios = ({
	college,
	players,
	season,
	stats,
	team,
}: View<"playerBios">) => {
	// (Links to the players of a country: on the college side, its own.)
	const collegeSide = useLevelSide() === "college";
	useTitleBar({
		title: "Player Bios",
		jumpTo: true,
		jumpToSeason: season,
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
				{ key: "season", options: { type: "seasons" }, value: season },
			],
			view: "playerBios",
		},
	});

	const {
		challengeNoRatings,
		hideRatingsOnesDigitExceptProspects,
		season: currentSeason,
		schoolSid,
		userTid: proUserTid,
	} = useLocal([
		"challengeNoRatings",
		"hideRatingsOnesDigitExceptProspects",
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

	// A college player has a school, a class and an NIL deal where a pro has
	// a team, a contract, a mood and a draft.
	const cols = getCols(
		college
			? [
					"Name",
					"Pos",
					"Team",
					"Age",
					"Height",
					"Weight",
					"Class",
					"Contract",
					"Country",
					"Ovr",
					"Pot",
					...stats.map((stat) => `stat:${stat}`),
				]
			: [
					"Name",
					"Pos",
					"stat:jerseyNumber",
					"Team",
					"Age",
					"Height",
					"Weight",
					"Mood",
					"Contract",
					"Exp",
					"Country",
					"College",
					"Draft Year",
					"Pick",
					"Experience",
					"Ovr",
					"Pot",
					...stats.map((stat) => `stat:${stat}`),
				],
		college
			? {
					Contract: { title: "NIL", desc: "NIL deal this season" },
					Team: { title: "School" },
				}
			: {},
	);

	const rows: DataTableRow<"player">[] = players.map((p) => {
		const showRatings = !challengeNoRatings || p.tid === PLAYER.RETIRED;
		const collegeName = p.college && p.college !== "" ? p.college : "None";
		const name = wrappedPlayerNameLabels({
			pid: p.pid,
			injury: p.injury,
			season,
			skills: p.ratings.skills,
			defaultWatch: p.watch,
			firstName: p.firstName,
			firstNameShort: p.firstNameShort,
			lastName: p.lastName,
			awards: p.awards,
			awardsSeason: season,
			neverShowCountry: true,
		});
		const teamLink = wrappedTeamAbbrevLink({
			tid: p.stats.tid,
			abbrev: p.stats.abbrev,
			season,
		});
		const country = {
			value: (
				<a
					href={helpers.leagueUrl(
						// (On the college side, its players from there.)
						collegeSide
							? [
									"frivolities",
									"most",
									"country",
									window.encodeURIComponent(helpers.getCountry(p.born.loc)),
									"college",
								]
							: [
									"frivolities",
									"most",
									"country",
									window.encodeURIComponent(helpers.getCountry(p.born.loc)),
								],
					)}
				>
					<CountryFlag className="me-1" country={p.born.loc} />
					{p.born.loc}
				</a>
			),
			sortValue: p.born.loc,
			searchValue: p.born.loc,
		};
		const statCells = stats.map((stat) =>
			helpers.roundStat(p.stats[stat], stat),
		);

		return {
			key: p.pid,
			metadata: {
				type: "player",
				pid: p.pid,
				season,
				playoffs: "regularSeason",
			},
			// Same mix as Player Ratings: undrafted prospects keep their exact Ovr
			// and Pot while everyone else shows a tens digit.
			// (The page's level decides the rest: the table is coarse or not.)
			coarseExempt: exemptFromCoarseRatings(
				p.tid,
				hideRatingsOnesDigitExceptProspects,
				"both",
			),
			data: college
				? [
						name,
						p.ratings.pos,
						teamLink,
						p.age,
						wrappedHeight(p.hgt),
						wrappedWeight(p.weight),
						(p as any).classLabel,
						{
							value:
								(p as any).nil === undefined
									? null
									: helpers.formatCurrency((p as any).nil / 1000, "M"),
							sortValue: (p as any).nil ?? 0,
						},
						country,
						showRatings ? p.ratings.ovr : null,
						showRatings ? p.ratings.pot : null,
						...statCells,
					]
				: [
						name,
						p.ratings.pos,
						{
							value: (
								<a
									href={helpers.leagueUrl([
										"frivolities",
										"most",
										"jersey_number",
										p.stats.jerseyNumber,
									])}
								>
									{p.stats.jerseyNumber}
								</a>
							),
							searchValue: p.stats.jerseyNumber,
							sortValue: p.stats.jerseyNumber,
						},
						teamLink,
						p.age,
						wrappedHeight(p.hgt),
						wrappedWeight(p.weight),
						wrappedMood({
							defaultType:
								p.tid === PLAYER.FREE_AGENT || p.tid === PLAYER.UNDRAFTED
									? "user"
									: "current",
							maxWidth: true,
							p,
						}),
						p.contract.amount > 0 ? wrappedContractAmount(p) : null,
						p.contract.amount > 0 && season === currentSeason
							? wrappedContractExp(p)
							: null,
						country,
						{
							value: (
								<a
									href={helpers.leagueUrl([
										"frivolities",
										"most",
										"college",
										window.encodeURIComponent(collegeName),
									])}
								>
									{collegeName}
								</a>
							),
							searchValue: collegeName,
							sortValue: collegeName,
						},
						p.draft.year,
						p.draft.round > 0 ? `${p.draft.round}-${p.draft.pick}` : null,
						p.experience,
						showRatings ? p.ratings.ovr : null,
						showRatings ? p.ratings.pot : null,
						...statCells,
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

			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={window.mobile ? 0 : 1}
				name="PlayerBios"
				pagination
				rows={rows}
			/>
		</>
	);
};

export default PlayerBios;
