import { useState } from "react";
import clsx from "clsx";
import useTitleBar from "../hooks/useTitleBar.tsx";
import { ResponsiveTableWrapper } from "../components/ResponsiveTableWrapper.tsx";
import { PlayoffMatchup } from "../components/PlayoffMatchup.tsx";
import { helpers } from "../util/helpers.ts";
import type { View } from "../../common/types.ts";

// The college level's national tournament: the pro playoffs page's bracket,
// a region at a time (a 64-team bracket is far too wide for a phone), with
// the opening round and the national semifinals on tabs of their own, and the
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

// (Not the NCAA's trademarked name for it.)
const SEMIFINALS = "Semifinals";
const CONFERENCES = "Conferences";
const EARLY_SEASON = "Early Season";

const ChampionLine = ({
	champion,
	mvp,
	mvpLabel,
	season,
}: {
	champion: Props["champion"];
	mvp: Props["mvp"];
	mvpLabel: string;
	season: number;
}) =>
	champion ? (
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
					{mvpLabel}:{" "}
					<a href={helpers.leagueUrl(["player", mvp.pid])}>{mvp.name}</a>
				</>
			) : null}
		</p>
	) : null;

const ChampionsTable = ({
	title,
	rows,
}: {
	title?: string;
	rows: Props["events"];
}) => {
	if (rows.length === 0) {
		return null;
	}
	const showMvp = rows.some((row) => row.mvp);
	return (
		<div className="mb-3" style={{ maxWidth: 700 }}>
			{title ? <h2>{title}</h2> : null}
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
		confBrackets,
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
		userCid,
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
		...(hasNational
			? [
					...(opening.length > 0 ? ["Opening Round"] : []),
					...regionNames,
					SEMIFINALS,
					...(second ? [second.name] : []),
				]
			: []),
		...(confBrackets.length > 0 || confTourneys.length > 0
			? [CONFERENCES]
			: []),
		...(events.length > 0 ? [EARLY_SEASON] : []),
	];
	const regionDone = regions.every((rounds) => rounds[3]?.[0]?.home.won);
	const openingDone = opening.every(
		({ series }) => series && (series.home.won || series.away?.won),
	);
	const [tab, setTab] = useState(
		!hasNational
			? confBrackets.length > 0 || confTourneys.length > 0
				? CONFERENCES
				: EARLY_SEASON
			: champion || regionDone
				? SEMIFINALS
				: !openingDone
					? tabs[0]!
					: regionNames[0]!,
	);
	const [cid, setCid] = useState(
		confBrackets.find((b) => b.cid === userCid)?.cid ?? confBrackets[0]?.cid,
	);
	const conf = confBrackets.find((b) => b.cid === cid) ?? confBrackets[0];

	return (
		<>
			{tab !== CONFERENCES && tab !== EARLY_SEASON ? (
				<ChampionLine
					champion={champion}
					mvp={mvp}
					mvpLabel="Most Outstanding Player"
					season={season}
				/>
			) : null}
			{tabs.length > 0 ? (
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
			) : null}
			{tabs.length === 0 ||
			(!hasNational && tab !== CONFERENCES && tab !== EARLY_SEASON) ? (
				<p>The field is picked after the conference tournaments.</p>
			) : tab === EARLY_SEASON ? (
				<ChampionsTable rows={events} />
			) : tab === CONFERENCES ? (
				<>
					{conf ? (
						<>
							<select
								className="form-select mb-3"
								style={{ maxWidth: 400 }}
								value={conf.cid}
								onChange={(event) => {
									setCid(Number(event.target.value));
								}}
							>
								{confBrackets.map((b) => (
									<option key={b.cid} value={b.cid}>
										{b.name}
									</option>
								))}
							</select>
							<ChampionLine
								champion={conf.champion}
								mvp={conf.mvp}
								mvpLabel="MVP"
								season={season}
							/>
							<Bracket rounds={conf.rounds} season={season} userTid={userTid} />
						</>
					) : null}
					<ChampionsTable title="Champions" rows={confTourneys} />
				</>
			) : tab === "Opening Round" ? (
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
			) : tab === SEMIFINALS ? (
				<Bracket rounds={finalFour} season={season} userTid={userTid} />
			) : second && tab === second.name ? (
				<>
					<ChampionLine
						champion={second.champion}
						mvp={second.mvp}
						mvpLabel="MVP"
						season={season}
					/>
					<Bracket rounds={second.rounds} season={season} userTid={userTid} />
				</>
			) : (
				<Bracket
					rounds={regions[regionNames.indexOf(tab)] ?? []}
					season={season}
					userTid={userTid}
				/>
			)}
		</>
	);
};
