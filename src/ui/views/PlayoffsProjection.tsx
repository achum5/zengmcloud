import { Fragment } from "react";
import { DataTable } from "../components/DataTable/index.tsx";
import type { DataTableRow } from "../components/DataTable/index.tsx";
import { ResponsiveTableWrapper } from "../components/ResponsiveTableWrapper.tsx";
import { wrappedTeamLogoAndName } from "../components/TeamLogoAndName.tsx";
import { getCols } from "../../common/getCols.ts";
import type { View } from "../../common/types.ts";
import { helpers } from "../util/helpers.ts";
import { Movement } from "./Top25.tsx";

// The national tournament page's tabs before the field is picked
// (worker/core/collegeLevel/bracketology.ts bracketologyPage), after the
// projected bracket's own: the seed list, the bubble and bids by conference,
// in BBGM's tables.

export type Projection = NonNullable<
	Extract<View<"playoffs">, { college: true }>["projection"]
>;
type Props = Projection & { season: number; userTid: number };

export const SEED_LIST = "Seed List";
export const BUBBLE = "Bubble";
export const CONFERENCES = "Conferences";

const rosterUrl = (t: { abbrev: string; tid: number }, season: number) =>
	helpers.leagueUrl(["roster", `${t.abbrev}_${t.tid}`, season]);

const record = ([won, lost]: [number, number]) => `${won}-${lost}`;

export const SeedList = ({ props }: { props: Props }) => {
	const showPrev = props.seedList.some((r) => r.prevSeed !== undefined);
	const cols = getCols([
		{
			title: "#",
			desc: "Overall seed",
			sortSequence: ["asc", "desc"],
			sortType: "number",
		},
		"Team",
		"Seed",
		{ title: "Region", sortSequence: ["asc", "desc"] },
		{ title: "Conf", desc: "Conference", sortSequence: ["asc", "desc"] },
		"W",
		"L",
		{
			title: "Rk",
			desc: "Power rating rank (results and margins, for opponents and home floor)",
			sortSequence: ["asc", "desc"],
			sortType: "number",
		},
		{
			title: "Eff",
			desc: "Efficiency Ratings rank",
			sortSequence: ["asc", "desc"],
			sortType: "number",
		},
		...[1, 2, 3, 4].map(
			(q) =>
				({
					title: `Q${q}`,
					desc: `Quadrant ${q} record (by opponent's rank and where the game was)`,
					sortSequence: ["desc", "asc"],
					sortType: "number",
				}) as const,
		),
		{
			title: "Bid",
			desc: "Projected automatic bid (conference leader or champion)",
			sortSequence: ["asc", "desc"],
		},
		...(showPrev
			? [
					{
						title: "Prev",
						desc: "Seed in the projection before",
						sortSequence: ["asc", "desc"],
						sortType: "number",
					} as const,
				]
			: []),
	]);

	const rows: DataTableRow[] = props.seedList.map((r) => ({
		key: r.tid,
		classNames: { "table-info": r.tid === props.userTid },
		data: [
			r.overall,
			wrappedTeamLogoAndName(
				{
					tid: r.tid,
					seasonAttrs: {
						abbrev: r.abbrev,
						region: r.region,
						name: r.name,
						imgURL: r.imgURL,
					},
				},
				rosterUrl(r, props.season),
			),
			{ value: r.opening ? `${r.seed}*` : r.seed, sortValue: r.seed },
			r.regionName,
			r.conf,
			r.won,
			r.lost,
			{ value: r.rank ?? null, sortValue: r.rank ?? 999 },
			{ value: r.effRank ?? null, sortValue: r.effRank ?? 999 },
			...r.quadrants.map((q) => ({ value: record(q), sortValue: q[0] })),
			r.auto ? "Auto" : null,
			...(showPrev
				? [
						{
							value: (
								<span className="text-nowrap">
									{r.prevSeed ?? ""}{" "}
									<Movement rank={r.seed} prevRank={r.prevSeed} />
								</span>
							),
							searchValue: r.prevSeed ?? "",
							sortValue: r.prevSeed ?? 99,
						},
					]
				: []),
		],
	}));

	return (
		<>
			<DataTable
				cols={cols}
				defaultSort={[0, "asc"]}
				defaultStickyCols={window.mobile ? 1 : 2}
				name="ProjectedBracket"
				rows={rows}
			/>
			{props.seedList.some((r) => r.opening) ? (
				<p className="text-body-secondary small">* Opening round</p>
			) : null}
		</>
	);
};

const BubbleTable = ({
	title,
	teams,
	season,
	userTid,
}: Props["bubble"][number] & { season: number; userTid: number }) => (
	<div className="col-12 col-md-6 col-xl-3">
		<h3>{title}</h3>
		<ResponsiveTableWrapper>
			<table className="table table-striped table-borderless table-sm table-hover">
				<thead>
					<tr>
						<th>Team</th>
						<th title="Record">W-L</th>
						<th title="Power rating rank">Rk</th>
						<th title="Quadrant 1 record">Q1</th>
						<th title="Seed in this projection and the one before">Seed</th>
					</tr>
				</thead>
				<tbody>
					{teams.map((t) => (
						<tr
							key={t.tid}
							className={t.tid === userTid ? "table-info" : undefined}
						>
							<td className="text-nowrap">
								<a href={rosterUrl(t, season)}>{t.region}</a>{" "}
								<span className="text-body-secondary small">{t.conf}</span>
							</td>
							<td>
								{t.won}-{t.lost}
							</td>
							<td>{t.rank ?? ""}</td>
							<td>{record(t.quadrants[0]!)}</td>
							<td className="text-nowrap">
								{t.seed !== undefined ? (
									<>
										{t.seed} <Movement rank={t.seed} prevRank={t.prevSeed} />
									</>
								) : typeof t.prevSeed === "number" ? (
									<span className="text-danger">Out</span>
								) : null}
							</td>
						</tr>
					))}
				</tbody>
			</table>
		</ResponsiveTableWrapper>
	</div>
);

// A list of schools: "Durham, Raleigh".
const SchoolNames = ({
	schools,
	season,
}: {
	schools: { tid: number; abbrev: string; region: string }[];
	season: number;
}) => (
	<>
		{schools.map((t, i) => (
			<span key={t.tid}>
				{i > 0 ? ", " : null}
				<a href={rosterUrl(t, season)}>{t.region}</a>
			</span>
		))}
	</>
);

export const Conferences = ({ props }: { props: Props }) => (
	<div style={{ maxWidth: 900 }}>
		<ResponsiveTableWrapper>
			<table className="table table-striped table-borderless table-sm table-hover">
				<thead>
					<tr>
						<th>Conference</th>
						<th>Bids</th>
						<th>Teams</th>
					</tr>
				</thead>
				<tbody>
					{props.conferences.map((conf) => (
						<tr key={conf.cid}>
							<td className="text-nowrap">{conf.name}</td>
							<td>{conf.teams.length}</td>
							<td className="text-wrap">
								{conf.teams.map((t, i) => (
									<Fragment key={t.tid}>
										{i > 0 ? ", " : null}
										<span className="text-nowrap">
											<a
												href={rosterUrl(t, props.season)}
												className={
													t.tid === props.userTid ? "fw-bold" : undefined
												}
											>
												{t.region}
											</a>{" "}
											({t.seed})
										</span>
									</Fragment>
								))}
							</td>
						</tr>
					))}
				</tbody>
			</table>
		</ResponsiveTableWrapper>
	</div>
);

export const Bubble = ({ props }: { props: Props }) => {
	const { season, userTid } = props;
	return (
		<>
			<div className="row">
				{props.bubble.map((group) => (
					<BubbleTable
						key={group.title}
						{...group}
						season={season}
						userTid={userTid}
					/>
				))}
			</div>
			{props.movingIn.length > 0 ? (
				<p>
					<b>Moving in:</b>{" "}
					<SchoolNames schools={props.movingIn} season={season} />
				</p>
			) : null}
			{props.movingOut.length > 0 ? (
				<p>
					<b>Moving out:</b>{" "}
					<SchoolNames schools={props.movingOut} season={season} />
				</p>
			) : null}
		</>
	);
};
