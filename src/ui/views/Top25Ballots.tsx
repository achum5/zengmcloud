import useTitleBar from "../hooks/useTitleBar.tsx";
import { useCollegeBrand } from "../components/CollegeBrand.tsx";
import { helpers } from "../util/helpers.ts";
import { DataTable } from "../components/DataTable/index.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { TeamLogoInline } from "../components/TeamLogoInline.tsx";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";

// Every ballot of a week's Top 25, as the real poll publishes them: all of
// them side by side, or where each voter put one school.
const Top25Ballots = ({
	season,
	team,
	teams,
	userTid,
	voters,
	week,
	weeks,
}: View<"top25Ballots">) => {
	const teamPart = (t: { abbrev: string; tid: number }) =>
		`${t.abbrev}_${t.tid}`;
	const brand = useCollegeBrand("top25", "Ballots");
	useTitleBar({
		title: `${brand.name} Ballots`,
		titleLogo: brand.titleLogo,
		dropdown: {
			fields: [
				{
					key: "week",
					label: "Week",
					options: weeks,
					value: week,
					buttons: "forward",
					alwaysShow: true,
				},
				{
					key: "team",
					label: "Ballot",
					options: [
						{ key: "all", label: "All ballots" },
						...teams.map((t) => ({
							key: teamPart(t),
							label:
								t.rank !== undefined && t.rank <= 25
									? `${t.rank}. ${t.region}`
									: t.region,
						})),
					],
					value:
						team === "all"
							? "all"
							: teamPart(
									teams.find((t) => t.tid === team) ?? {
										abbrev: "",
										tid: team,
									},
								),
					alwaysShow: true,
				},
			],
			urlOverride: ({ week, team }) => ["top_25_ballots", week, team],
		},
	});

	if (voters.length === 0) {
		return <p>No ballots for this poll.</p>;
	}

	const byTid = new Map(teams.map((t) => [t.tid, t]));
	const from = (v: (typeof voters)[number]) => `${v.town}, ${v.state}`;

	if (team === "all") {
		const cols = getCols([
			{ title: "Voter", sortSequence: ["asc", "desc"], sortType: "string" },
			...Array.from({ length: 25 }, (_, i) => ({
				title: String(i + 1),
				desc: `Ranked ${helpers.ordinal(i + 1)}`,
				sortSequence: ["asc", "desc"] as ("asc" | "desc")[],
				sortType: "string" as const,
			})),
			{ title: "Outlet", sortSequence: ["asc", "desc"], sortType: "string" },
		]);
		const rows: DataTableRow[] = voters.map((v) => ({
			key: v.vid,
			data: [
				{
					value: <span className="text-nowrap">{v.name}</span>,
					searchValue: v.name,
					sortValue: v.name,
				},
				...v.ballot.map((tid) => {
					const t = byTid.get(tid);
					return {
						value: t ? (
							<a
								className="text-nowrap"
								href={helpers.leagueUrl(["top_25_ballots", week, teamPart(t)])}
								title={t.region}
							>
								{t.abbrev}
							</a>
						) : null,
						searchValue: t?.abbrev ?? "",
						sortValue: t?.abbrev ?? "",
						classNames: { "table-info": tid === userTid },
					};
				}),
				{
					value: (
						<span className="text-nowrap">
							{v.medium}, {from(v)}
						</span>
					),
					searchValue: `${v.medium}, ${from(v)}`,
					sortValue: `${v.medium} ${from(v)}`,
				},
			],
		}));
		return (
			<DataTable
				cols={cols}
				defaultSort={"disableSort"}
				defaultStickyCols={1}
				name="Top25Ballots"
				rows={rows}
			/>
		);
	}

	const t = byTid.get(team);
	const placeOf = (v: (typeof voters)[number]) => {
		const i = v.ballot.indexOf(team);
		return i >= 0 ? i + 1 : undefined;
	};
	const places = voters.map(placeOf);
	const on = places.filter((p) => p !== undefined).length;
	const firsts = places.filter((p) => p === 1).length;

	const cols = getCols([
		{
			title: "Ballot",
			desc: "Where the voter ranked them",
			sortSequence: ["asc", "desc"],
			sortType: "number",
		},
		{ title: "Voter", sortSequence: ["asc", "desc"], sortType: "string" },
		{ title: "Outlet", sortSequence: ["asc", "desc"], sortType: "string" },
		{ title: "From", sortSequence: ["asc", "desc"], sortType: "string" },
		{
			title: "Pts",
			desc: "Points from this ballot",
			sortSequence: ["desc", "asc"],
			sortType: "number",
		},
	]);
	const rows: DataTableRow[] = voters.map((v, i) => {
		const place = places[i];
		return {
			key: v.vid,
			data: [
				{ value: place ?? "–", sortValue: place },
				v.name,
				v.medium,
				from(v),
				{
					value: place === undefined ? null : 26 - place,
					sortValue: place === undefined ? 0 : 26 - place,
				},
			],
		};
	});

	return (
		<>
			{t ? (
				<div className="mb-3">
					<div className="d-flex align-items-center gap-1">
						<TeamLogoInline imgURL={t.imgURL} />
						<a href={helpers.leagueUrl(["roster", teamPart(t), season])}>
							{t.region} {t.name}
						</a>
					</div>
					<div>
						{[
							t.rank !== undefined && t.rank <= 25 ? `#${t.rank}` : undefined,
							`${helpers.numberWithCommas(t.points)} pts`,
							firsts > 0 ? `${firsts} first-place` : undefined,
							`on ${on} of ${voters.length} ballots`,
						]
							.filter((part) => part !== undefined)
							.join(" · ")}
					</div>
				</div>
			) : null}
			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={window.mobile ? 0 : 1}
				name="Top25BallotsTeam"
				rows={rows}
			/>
		</>
	);
};

export default Top25Ballots;
