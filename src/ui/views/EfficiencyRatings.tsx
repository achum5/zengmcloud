import useTitleBar from "../hooks/useTitleBar.tsx";
import {
	CollegeBrandLogo,
	useCollegeBrand,
} from "../components/CollegeBrand.tsx";
import { helpers } from "../util/helpers.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { wrappedTeamLogoAndName } from "../components/TeamLogoAndName.tsx";
import { getCols } from "../../common/getCols.ts";
import type { Col, View } from "../../common/types.ts";

// The college level's efficiency ratings (collegeLevel/efficiency.ts), each
// number with its rank beside it.

type Stat = "em" | "o" | "d" | "t" | "luck" | "sos" | "oppO" | "oppD" | "ncsos";

const col = (title: string, desc: string, lowBest = false): Col => ({
	title,
	desc,
	sortSequence: lowBest ? ["asc", "desc"] : ["desc", "asc"],
	sortType: "number",
});

const signed = (x: number, digits: number) => {
	const text = x.toFixed(digits);
	return x > 0 ? `+${text}` : text;
};

// Luck as a share of a win a game, the way it's printed: +.045, -.012.
const luckText = (x: number) => signed(x, 3).replace(/^([+-]?)0\./, "$1.");

const EfficiencyRatings = (props: View<"efficiencyRatings">) => {
	const brand = useCollegeBrand("efficiencyRatings");
	useTitleBar({
		title: brand.name,
		dropdown: {
			view: "efficiencyRatings",
			fields: [
				{
					key: "season",
					options: { type: "seasons" },
					value: props.collegeLevel ? props.season : 0,
				},
			],
		},
	});

	if (!props.collegeLevel) {
		return <p>Efficiency ratings are only for the college level.</p>;
	}
	if (props.teams.length === 0) {
		return <p>No ratings for this season.</p>;
	}

	const cols = getCols([
		"#",
		"Team",
		"Conference",
		"W",
		"L",
		col(
			"AdjEM",
			"Adjusted efficiency margin: points per 100 possessions better than an average team on a neutral floor",
		),
		col(
			"AdjO",
			"Adjusted offense: points scored per 100 possessions against an average defense",
		),
		col(
			"AdjD",
			"Adjusted defense: points allowed per 100 possessions against an average offense",
			true,
		),
		col(
			"AdjT",
			"Adjusted tempo: possessions per 40 minutes against an average opponent",
		),
		// (Nothing played yet: no luck or schedule.)
		...(props.preseason
			? []
			: [
					col(
						"Luck",
						"Wins per game above what each game's efficiencies would give",
					),
					col("SOS", "Strength of schedule: opponents' average AdjEM"),
					col("OppO", "Opponents' average AdjO"),
					col("OppD", "Opponents' average AdjD", true),
					col(
						"NCSOS",
						"Non-conference strength of schedule: non-conference opponents' average AdjEM",
					),
				]),
	]);

	const cell = (t: (typeof props.teams)[number], stat: Stat, text: string) => ({
		value: (
			<span className="text-nowrap">
				{text}
				<span className="text-body-secondary small ms-1">{t.ranks[stat]}</span>
			</span>
		),
		sortValue: t.stats[stat],
		searchValue: text,
	});

	const rows: DataTableRow[] = props.teams.map((t) => ({
		key: t.tid,
		classNames: { "table-info": t.tid === props.userTid },
		data: [
			t.ranks.em,
			wrappedTeamLogoAndName(
				{
					tid: t.tid,
					seasonAttrs: {
						abbrev: t.abbrev,
						region: t.region,
						name: t.name,
						imgURL: t.imgURL,
					},
				},
				helpers.leagueUrl(["roster", `${t.abbrev}_${t.tid}`, props.season]),
			),
			t.conf,
			t.won,
			t.lost,
			{
				value: signed(t.stats.em, 2),
				sortValue: t.stats.em,
			},
			cell(t, "o", t.stats.o.toFixed(1)),
			cell(t, "d", t.stats.d.toFixed(1)),
			cell(t, "t", t.stats.t.toFixed(1)),
			...(props.preseason
				? []
				: [
						cell(t, "luck", luckText(t.stats.luck)),
						cell(t, "sos", signed(t.stats.sos, 2)),
						cell(t, "oppO", t.stats.oppO.toFixed(1)),
						cell(t, "oppD", t.stats.oppD.toFixed(1)),
						cell(t, "ncsos", signed(t.stats.ncsos, 2)),
					]),
		],
	}));

	return (
		<>
			<CollegeBrandLogo brand={brand} />
			{props.preseason ? <p>Preseason ratings</p> : null}
			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={window.mobile ? 1 : 2}
				name={
					props.preseason ? "EfficiencyRatingsPreseason" : "EfficiencyRatings"
				}
				rows={rows}
				superCols={
					props.preseason
						? undefined
						: [
								{ title: "", colspan: 10 },
								{ title: "Strength of Schedule", colspan: 4 },
							]
				}
			/>
		</>
	);
};

export default EfficiencyRatings;
