import { useState } from "react";
import clsx from "clsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { ResponsiveTableWrapper } from "../components/ResponsiveTableWrapper.tsx";
import { PlayoffMatchup } from "../components/PlayoffMatchup.tsx";
import { helpers } from "../util/helpers.ts";
import type { View } from "../../common/types.ts";

// The college level's national tournament: the pro playoffs page's bracket,
// a region at a time (a 64-team bracket is far too wide for a phone), with
// the opening round and the Final Four on tabs of their own, and the
// season's conference tournament and early-season event champions.

type Props = Extract<View<"playoffs">, { college: true }>;
type Series = Props["finalFour"][number][number];

// Cells of a two-sided bracket of `numRounds` rounds, as the pro page lays
// them out (worker/views/playoffs.ts): each round's first half of games on
// the left, its second half on the right, the final in the middle.
const bracketCells = (numRounds: number) => {
	const rows: { rowspan: number; matchup: [number, number] }[][] = [];
	for (let i = 0; i < 2 ** Math.max(0, numRounds - 2); i++) {
		rows[i] = [];
	}
	for (let i = 0; i < numRounds; i++) {
		const numGamesInSide = Math.max(1, 2 ** (numRounds - i - 2));
		const rowspan = 2 ** i;
		for (let j = 0; j < numGamesInSide; j++) {
			rows[j * rowspan]!.splice(i, 0, { rowspan, matchup: [i, j] });
			if (numRounds !== i + 1) {
				rows[j * rowspan]!.splice(i, 0, {
					rowspan,
					matchup: [i, numGamesInSide + j],
				});
			}
		}
	}
	return rows;
};

const Bracket = ({
	rounds,
	season,
	userTid,
}: {
	rounds: (Series | undefined)[][];
	season: number;
	userTid: number;
}) => {
	const numRounds = rounds.length;
	// The pro layout puts each round's second half of games on the left: swap
	// the halves, so the top of the bracket (the 1 seed) is top left.
	const series = rounds.map((games) =>
		games.length > 1
			? [...games.slice(games.length / 2), ...games.slice(0, games.length / 2)]
			: games,
	);
	const tdStyle = { width: `${100 / (numRounds * 2 - 1)}%` };
	return (
		<div style={{ maxWidth: 210 * (2 * numRounds - 1) }}>
			<ResponsiveTableWrapper className="mb-3">
				<table className="table-sm w-100">
					<tbody>
						{bracketCells(numRounds).map((row, i) => (
							<tr key={i}>
								{row.map((m, j) => (
									<td key={j} rowSpan={m.rowspan} style={tdStyle}>
										<PlayoffMatchup
											numGamesToWinSeries={1}
											season={season}
											series={series[m.matchup[0]]?.[m.matchup[1]]}
											userTid={userTid}
										/>
									</td>
								))}
							</tr>
						))}
					</tbody>
				</table>
			</ResponsiveTableWrapper>
		</div>
	);
};

const ChampionsTable = ({
	title,
	rows,
}: {
	title: string;
	rows: Props["events"];
}) => {
	if (rows.length === 0) {
		return null;
	}
	const showMvp = rows.some((row) => row.mvp);
	return (
		<div className="mb-3" style={{ maxWidth: 700 }}>
			<h2>{title}</h2>
			<ResponsiveTableWrapper>
				<table className="table table-striped table-borderless table-sm table-hover">
					<thead>
						<tr>
							<th />
							<th>Champion</th>
							{showMvp ? <th>MVP</th> : null}
						</tr>
					</thead>
					<tbody>
						{rows.map((row) => (
							<tr key={row.name}>
								<td>{row.name}</td>
								<td>
									{row.champion ? (
										<a
											href={helpers.leagueUrl([
												"roster",
												`${row.champion.abbrev}_${row.champion.tid}`,
											])}
										>
											{row.champion.name}
										</a>
									) : (
										"-"
									)}
								</td>
								{showMvp ? (
									<td>
										{row.mvp ? (
											<a href={helpers.leagueUrl(["player", row.mvp.pid])}>
												{row.mvp.name}
											</a>
										) : null}
									</td>
								) : null}
							</tr>
						))}
					</tbody>
				</table>
			</ResponsiveTableWrapper>
		</div>
	);
};

export const CollegeTournament = (props: Props) => {
	const {
		champion,
		confTourneys,
		events,
		finalFour,
		hasNational,
		mvp,
		name,
		opening,
		regionNames,
		regions,
		season,
		second,
		userTid,
	} = props;

	useTitleBar({
		title: name,
		jumpTo: true,
		jumpToSeason: season,
		dropdown: {
			fields: [
				{ key: "season", options: { type: "seasons" }, value: season },
				{
					key: "type",
					options: [
						{ key: "pro", label: "Pro" },
						{ key: "college", label: "College" },
					],
					value: "college",
				},
			],
			view: "playoffs",
		},
	});

	const tabs = [
		...(opening.length > 0 ? ["Opening Round"] : []),
		...regionNames,
		"Final Four",
		...(second ? [second.name] : []),
	];
	const regionDone = regions.every((rounds) => rounds[3]?.[0]?.home.won);
	const openingDone = opening.every(
		({ series }) => series && (series.home.won || series.away?.won),
	);
	const [tab, setTab] = useState(
		champion || regionDone
			? "Final Four"
			: !openingDone
				? tabs[0]!
				: regionNames[0]!,
	);

	return (
		<>
			{hasNational ? (
				<>
					{champion ? (
						<p>
							Champion:{" "}
							<a
								href={helpers.leagueUrl([
									"roster",
									`${champion.abbrev}_${champion.tid}`,
									season,
								])}
							>
								{champion.name}
							</a>
							{mvp ? (
								<>
									<br />
									Most Outstanding Player:{" "}
									<a href={helpers.leagueUrl(["player", mvp.pid])}>
										{mvp.name}
									</a>
								</>
							) : null}
						</p>
					) : null}
					<ul className="nav nav-tabs mb-3 flex-nowrap overflow-x-auto text-nowrap">
						{tabs.map((t) => (
							<li className="nav-item" key={t}>
								<button
									type="button"
									className={clsx("nav-link", { active: tab === t })}
									onClick={() => {
										setTab(t);
									}}
								>
									{t}
								</button>
							</li>
						))}
					</ul>
					{tab === "Opening Round" ? (
						<div className="row g-3 mb-3" style={{ maxWidth: 900 }}>
							{opening.map(({ region, series }, i) => (
								<div className="col-12 col-sm-6 col-lg-3" key={i}>
									<div className="text-body-secondary small">{region}</div>
									<PlayoffMatchup
										expandTeamNames
										numGamesToWinSeries={1}
										season={season}
										series={series}
										userTid={userTid}
									/>
								</div>
							))}
						</div>
					) : tab === "Final Four" ? (
						<Bracket rounds={finalFour} season={season} userTid={userTid} />
					) : second && tab === second.name ? (
						<>
							{second.champion ? (
								<p>
									Champion:{" "}
									<a
										href={helpers.leagueUrl([
											"roster",
											`${second.champion.abbrev}_${second.champion.tid}`,
											season,
										])}
									>
										{second.champion.name}
									</a>
									{second.mvp ? (
										<>
											<br />
											MVP:{" "}
											<a href={helpers.leagueUrl(["player", second.mvp.pid])}>
												{second.mvp.name}
											</a>
										</>
									) : null}
								</p>
							) : null}
							<Bracket
								rounds={second.rounds}
								season={season}
								userTid={userTid}
							/>
						</>
					) : (
						<Bracket
							rounds={regions[regionNames.indexOf(tab)] ?? []}
							season={season}
							userTid={userTid}
						/>
					)}
				</>
			) : (
				<p>The field is picked after the conference tournaments.</p>
			)}
			<ChampionsTable title="Conference Tournaments" rows={confTourneys} />
			<ChampionsTable title="Early-Season Events" rows={events} />
		</>
	);
};
