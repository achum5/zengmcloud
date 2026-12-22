// THE LIVE GAME AS A GAMECAST: the court on top with the score by quarter and
// the ten men on the floor beside it, the latest play right under the
// picture, and tabs under that - Gamecast (a bit of everything, scrolling
// down), the box score, every play, the team stats and the game flow.
// (Basketball, and only on a device that has turned the layout on - see
// local.gamecastLayout.)
//
// Laid out the way the rest of the game is: a heading and what it heads,
// tables and dividers - no boxes round everything, no colored stripes or
// pill badges to say what the words already say.

import clsx from "clsx";
import {
	createContext,
	Fragment,
	memo,
	useContext,
	useDeferredValue,
	useEffect,
	useInsertionEffect,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
	type ComponentProps,
	type CSSProperties,
	type ReactNode,
	type RefObject,
} from "react";
import { headerHeight } from "../../../hooks/useHeaderHeight.ts";
import { helpers } from "../../../util/helpers.ts";
import { local, useLocal } from "../../../util/local.ts";
import { useUserTeamFirst } from "../../../util/liveBoxScoreLayout.ts";
import type { BoxPeriods } from "../../../components/PeriodPicker.tsx";
import { usePlayerFace } from "../../../util/playerFaces.ts";
import { PlayerPicture } from "../../../components/PlayerPicture.tsx";
import { TeamLogoInline } from "../../../components/TeamLogoInline.tsx";
import { RatingsStatsPopover } from "../../../components/RatingsStatsPopover/index.tsx";
import { sideColors } from "../../../components/GameCharts.basketball.tsx";
import { TEAM_NUMS_DISPLAY_ORDER } from "../../../util/boxScoreDisplayOrder.ts";
import {
	feedRows,
	periodLabel,
	type FeedEntry,
	type FeedRow,
} from "./playFeed.ts";
import type { GamecastInfo } from "../../../../worker/views/liveGameInfo.ts";
import { recordText, seriesWins } from "./seriesLine.ts";
import { FlowCharts } from "./FlowCharts.tsx";
import { playSentence } from "./sentence.ts";
import { ShotChart } from "./ShotChart.tsx";
import { HighlightClip, type ClipGame } from "./HighlightClip.tsx";
import type { ShotSpot } from "./shots.ts";
import { CourtFrame } from "./CourtFrame.tsx";
import { feedBegins, feedEnds, renderLong } from "../court3d/renderTime.ts";
import { logLine } from "../court3d/runLog.ts";
import {
	DOCK_ICONS,
	foldSections,
	jumpToSection,
	RecapSections,
	type DockSection,
} from "./RecapDock.tsx";
import { BoxScorePhone, useIsPhone, useIsWide } from "./BoxScorePhone.tsx";
import { Lineups, OnOff, Rotations, WithStints } from "./LineupViews.tsx";
import { daysAndGamesText } from "../../../../common/gamesOut.ts";
import {
	collegeStandingsUrlParts,
	isSchoolTid,
	sidOfTid,
} from "../../../../common/college.ts";

type Tab = "gamecast" | "box" | "plays" | "stats" | "flow";

const TABS: [Tab, string][] = [
	["gamecast", "Gamecast"],
	["box", "Box Score"],
	["plays", "Play-by-Play"],
	["stats", "Team Stats"],
	["flow", "Game Flow"],
];

const shortName = (name: string | undefined) => {
	if (!name) {
		return "";
	}
	const parts = name.split(" ");
	return parts.length > 1
		? `${parts[0]![0]}. ${parts.slice(1).join(" ")}`
		: name;
};

const playerUrl = (pid: number) => helpers.leagueUrl(["player", pid]);

// A college game's standings and bracket are the college level's (its
// standings: the home school's conference's).
const levelUrl = (page: "standings" | "playoffs", boxScore: any) => {
	const tid = boxScore.teams[0].tid;
	if (!isSchoolTid(tid)) {
		return helpers.leagueUrl([page, boxScore.season]);
	}
	return helpers.leagueUrl(
		page === "standings"
			? collegeStandingsUrlParts(
					boxScore.season,
					local.getState().schoolInfoCache[sidOfTid(tid)]?.cid,
				)
			: [page, boxScore.season, "college"],
	);
};

export const Logo = ({ t, size = 24 }: { t: any; size?: number }) => (
	<TeamLogoInline
		alt={t.abbrev}
		className="flex-shrink-0"
		imgURL={t.imgURL}
		imgURLSmall={t.imgURLSmall}
		includePlaceholderIfNoLogo
		size={size}
	/>
);

// His face in a circle, head and shoulders, as a broadcast's graphics show a
// player (loaded on demand and cached - see usePlayerFace). A drawn face is
// 400 x 600 with his head from about 100 down to 505 (his hair from 55) and
// his shirt from 300: the circle takes a window FACE_WINDOW across from
// FACE_TOP down, centered - all of his head, a little of his shoulders. A
// photo fills the circle from its top.
const FACE_TOP = 32;
const FACE_WINDOW = 548;
export const Headshot = ({
	pid,
	season,
	size = 36,
}: {
	pid: number;
	season: number;
	size?: number;
}) => {
	const { lid } = useLocal(["lid"]);
	const face = usePlayerFace(pid, season, lid);
	const k = size / FACE_WINDOW;
	const photo = !!face?.imgURL;
	return (
		<div
			className={clsx("gamecast-headshot flex-shrink-0", {
				"gamecast-headshot-photo": photo,
			})}
			style={{ width: size, height: size }}
		>
			{face && (face.face || face.imgURL) ? (
				<div
					style={
						photo
							? { width: size, height: size }
							: {
									width: 400 * k,
									height: 600 * k,
									marginTop: -FACE_TOP * k,
									marginLeft: ((FACE_WINDOW - 400) / 2) * k,
								}
					}
				>
					<PlayerPicture
						face={face.face}
						imgURL={face.imgURL}
						colors={face.colors}
						jersey={face.jersey}
						tid={face.tid}
						lazy
					/>
				</div>
			) : null}
		</div>
	);
};

// A heading and what it heads.
export const Section = ({
	title,
	action,
	children,
	className,
}: {
	title?: string;
	action?: ReactNode;
	children: ReactNode;
	className?: string;
}) => (
	<section className={clsx("gamecast-section", className)}>
		{title !== undefined || action ? (
			<div className="gamecast-section-head">
				{title !== undefined ? <h2>{title}</h2> : null}
				{action ? <div className="ms-auto">{action}</div> : null}
			</div>
		) : null}
		{children}
	</section>
);

export const LinkButton = ({
	children,
	onClick,
}: {
	children: ReactNode;
	onClick: () => void;
}) => (
	<button type="button" className="btn btn-link p-0" onClick={onClick}>
		{children}
	</button>
);

// Bootstrap's button group, as the game's own switches are (see GameCharts).
export const Switch = <T extends string | number>({
	options,
	value,
	onChange,
}: {
	options: [T, string][];
	value: T;
	onChange: (value: T) => void;
}) => (
	<div className="btn-group btn-group-sm flex-wrap" role="group">
		{options.map(([option, label]) => (
			<button
				key={option}
				type="button"
				className={`btn ${option === value ? "btn-secondary" : "btn-light-bordered"}`}
				onClick={() => onChange(option)}
			>
				{label}
			</button>
		))}
	</div>
);

// --- Plays -------------------------------------------------------------------

const textOf = (texts: unknown[]) =>
	texts.map((text, i) => {
		const prev = texts[i - 1];
		const sep =
			i === 0
				? null
				: typeof prev === "string" && !/[!).?]$/.test(prev.trim())
					? ". "
					: " ";
		return (
			<Fragment key={i}>
				{sep}
				{text as ReactNode}
			</Fragment>
		);
	});

const Score = ({ row }: { row: FeedRow }) => {
	if (!row.pts) {
		return null;
	}
	return (
		<span className="gamecast-play-score text-nowrap">
			{TEAM_NUMS_DISPLAY_ORDER.map((t, i) => (
				<Fragment key={t}>
					{i > 0 ? <span className="gamecast-score-gap" /> : null}
					<span
						className={
							row.scored !== undefined && row.t === t
								? "gamecast-scorer"
								: undefined
						}
					>
						{row.pts![t]}
					</span>
				</Fragment>
			))}
		</span>
	);
};

// Whose play it is: his face, his team's logo on its corner - or, for a
// play that is nobody's (a timeout), the team's logo alone.
export const PlayPicture = ({
	pid,
	team,
	season,
	size,
}: {
	pid: number | undefined;
	team: any;
	season: number;
	size: number;
}) => {
	if (pid === undefined) {
		return team ? <Logo t={team} size={Math.round(size * 0.8)} /> : null;
	}
	return (
		<div className="gamecast-play-face" style={{ width: size, height: size }}>
			<Headshot pid={pid} season={season} size={size} />
			{team ? (
				<div className="gamecast-play-badge">
					<Logo t={team} size={Math.round(size * 0.42)} />
				</div>
			) : null}
		</div>
	);
};

// How the plays listed are said (see sentence.ts) and what tapping one
// does (shows it again on the court, or opens the replay at it) - or the
// play itself, to be opened under its row (`clip`, see HighlightClip) - set
// by the page listing them.
export const FeedContext = createContext<{
	say?: (row: FeedRow) => string | undefined;
	open?: (row: FeedRow) => void;
	clip?: (row: FeedRow) => ReactNode;
}>({});

// Lines with no play of their own to show.
const UNWATCHED = new Set([
	"sub",
	"timeout",
	"injury",
	"foulOut",
	"elamActive",
	"shootoutStart",
	"shootoutTie",
	"shootoutTeam",
	"gameOver",
	"period",
	"overtime",
	"endOfPeriod",
]);
const watchable = (row: FeedRow) =>
	row.cursor !== undefined &&
	!row.pending &&
	!row.textOnly &&
	!UNWATCHED.has(row.type ?? "");

// Down, or turned up while its play is open under it.
const Chevron = ({ open }: { open: boolean }) => (
	<span
		className={clsx("glyphicon glyphicon-menu-down gamecast-chevron", {
			open,
		})}
	/>
);

export const PlayRow = memo(
	({
		row,
		teams,
		season,
		numPeriods,
		latest,
		opened,
		onOpen,
	}: {
		row: FeedRow;
		teams: [any, any];
		season: number;
		numPeriods: number;
		// The one under the court: bigger, and two lines of text at most.
		latest?: boolean;
		// In a list, its play open under it (see PlayList).
		opened?: boolean;
		onOpen?: (key: number | undefined) => void;
	}) => {
		const { say, open, clip } = useContext(FeedContext);
		if (row.textOnly) {
			return <div className="gamecast-divider">{textOf(row.texts)}</div>;
		}
		const team = row.t !== undefined ? teams[row.t] : undefined;
		const sentence = say?.(row);
		const watch = clip !== undefined && onOpen !== undefined && watchable(row);
		const opens =
			watch || (open !== undefined && row.cursor !== undefined && !row.pending);
		const act = () => {
			if (watch) {
				onOpen(opened ? undefined : row.key);
			} else {
				open?.(row);
			}
		};
		const when = [
			row.time,
			periodLabel(row.period, numPeriods, helpers.ordinal),
		]
			.filter(Boolean)
			.join(" - ");
		const head = (
			<div
				className={clsx("gamecast-play", {
					"gamecast-play-latest": latest,
					"gamecast-play-opens": opens,
				})}
				{...(opens
					? {
							role: "button",
							tabIndex: 0,
							title: watch && opened ? "Close" : "Watch it",
							...(watch ? { "aria-expanded": !!opened } : {}),
							onClick: act,
							onKeyDown: (e: { key: string }) => {
								if (e.key === "Enter") {
									act();
								}
							},
						}
					: {})}
			>
				<div className="gamecast-play-picture">
					<PlayPicture
						pid={row.pid}
						team={team}
						season={season}
						size={latest ? 44 : 38}
					/>
				</div>
				<div className="flex-grow-1" style={{ minWidth: 0 }}>
					<div className="d-flex align-items-baseline">
						<div className="gamecast-play-title">
							{row.title || "Play"}
							{when ? <span className="gamecast-play-when">{when}</span> : null}
						</div>
						<div className="ms-auto ps-3">
							<Score row={row} />
						</div>
					</div>
					<div
						className={clsx("gamecast-play-text", {
							"gamecast-clamp": latest,
						})}
					>
						{sentence ?? textOf(row.texts)}
					</div>
				</div>
				{watch ? (
					<Chevron open={!!opened} />
				) : clip !== undefined && onOpen !== undefined ? (
					// (No replay of this one: its room kept, so its score lines up
					// with the rest.)
					<span
						className="glyphicon glyphicon-menu-down gamecast-chevron"
						style={{ visibility: "hidden" }}
						aria-hidden
					/>
				) : null}
			</div>
		);
		if (!watch) {
			return head;
		}
		return (
			<div className="gamecast-unit">
				{head}
				{opened ? <div className="gamecast-clip">{clip(row)}</div> : null}
			</div>
		);
	},
	(a, b) =>
		a.row.key === b.row.key &&
		a.row.title === b.row.title &&
		a.row.texts.length === b.row.texts.length &&
		a.latest === b.latest &&
		a.opened === b.opened &&
		a.onOpen === b.onOpen,
);

export const PlayList = ({
	rows,
	teams,
	season,
	numPeriods,
}: {
	rows: FeedRow[];
	teams: [any, any];
	season: number;
	numPeriods: number;
}) => {
	// (One play open at a time.)
	const [opened, setOpened] = useState<number | undefined>();
	return (
		<div className="gamecast-plays">
			{rows.map((row) => (
				<PlayRow
					key={row.key}
					row={row}
					teams={teams}
					season={season}
					numPeriods={numPeriods}
					opened={opened === row.key}
					onOpen={setOpened}
				/>
			))}
			{rows.length === 0 ? (
				<div className="text-body-secondary py-3">No plays yet.</div>
			) : null}
		</div>
	);
};

export const AllPlays = ({
	rows,
	teams,
	season,
	numPeriods,
}: {
	rows: FeedRow[];
	teams: [any, any];
	season: number;
	numPeriods: number;
}) => {
	const periods = useMemo(() => {
		const set = new Set<number>();
		for (const row of rows) {
			if (row.period !== undefined && row.period > 0) {
				set.add(row.period);
			}
		}
		return [...set].sort((a, b) => a - b);
	}, [rows]);
	const [period, setPeriod] = useState<number | "all">("all");
	const [scoring, setScoring] = useState<"all" | "scoring">("all");
	const shown = rows.filter(
		(row) =>
			(period === "all" || row.period === period) &&
			(scoring === "all" || row.scored !== undefined),
	);
	return (
		<Section title="Play-by-Play">
			<div className="d-flex flex-wrap gap-2 mb-2">
				{periods.length > 1 ? (
					<Switch
						options={[
							["all", "All"] as [number | "all", string],
							...periods.map(
								(p) =>
									[p, periodLabel(p, numPeriods, helpers.ordinal) ?? ""] as [
										number | "all",
										string,
									],
							),
						]}
						value={period}
						onChange={setPeriod}
					/>
				) : null}
				<Switch
					options={[
						["all", "All plays"],
						["scoring", "Scoring plays"],
					]}
					value={scoring}
					onChange={setScoring}
				/>
			</div>
			<PlayList
				rows={shown}
				teams={teams}
				season={season}
				numPeriods={numPeriods}
			/>
		</Section>
	);
};

// --- Score and players -------------------------------------------------------

// The teams whose devices are watching this device's live sim, small, in
// the linescore's empty corner (see liveWatchers.ts in the worker). Nothing
// when nobody is, or when this device is not the one simming.
const WATCHERS_SHOWN = 4;
const LiveWatchers = () => {
	const { mpLiveWatchers } = useLocal(["mpLiveWatchers"]);
	if (mpLiveWatchers.length === 0) {
		return null;
	}
	const shown = mpLiveWatchers.slice(
		0,
		mpLiveWatchers.length > WATCHERS_SHOWN
			? WATCHERS_SHOWN - 1
			: WATCHERS_SHOWN,
	);
	const more = mpLiveWatchers.length - shown.length;
	return (
		<div
			className="gamecast-watchers"
			title={`Watching: ${mpLiveWatchers.map((t) => t.name).join(", ")}`}
		>
			{shown.map((t) => (
				<Logo key={t.tid} t={t} size={18} />
			))}
			{more > 0 ? <span>+{more}</span> : null}
		</div>
	);
};

export const Linescore = ({
	boxScore,
	watchers,
}: {
	boxScore: any;
	// Show who is watching this device's live sim (the live page only).
	watchers?: boolean;
}) => {
	const regulation = boxScore.numPeriods ?? 4;
	const numPeriods = Math.max(
		boxScore.teams[0].ptsQtrs?.length ?? 0,
		boxScore.teams[1].ptsQtrs?.length ?? 0,
		regulation,
	);
	const labels = Array.from({ length: numPeriods }, (_, i) =>
		i < regulation
			? String(i + 1)
			: i - regulation === 0
				? "OT"
				: `${i - regulation + 1}OT`,
	);
	const current = (boxScore.teams[0].ptsQtrs?.length ?? 0) - 1;
	return (
		<table className="table table-sm gamecast-table gamecast-linescore">
			<thead>
				<tr>
					<th>{watchers ? <LiveWatchers /> : null}</th>
					{labels.map((label, i) => (
						<th key={i} className={clsx({ current: i === current })}>
							{label}
						</th>
					))}
					<th className="total">T</th>
				</tr>
			</thead>
			<tbody>
				{TEAM_NUMS_DISPLAY_ORDER.map((ti) => {
					const t = boxScore.teams[ti];
					return (
						<tr key={ti}>
							<th>
								<div className="d-flex align-items-center gap-2">
									<Logo t={t} size={24} />
									{t.abbrev}
								</div>
							</th>
							{labels.map((_, i) => (
								<td key={i} className={clsx({ current: i === current })}>
									{t.ptsQtrs?.[i] ?? "-"}
								</td>
							))}
							<td className="total">{t.pts}</td>
						</tr>
					);
				})}
			</tbody>
		</table>
	);
};

// Point guard (0) to center (4), as the roster's depth chart lines them up
// (see posValue in the worker's pos.basketball.ts, which names them).
const POS_ORDER: Record<string, number> = {
	PG: 0,
	G: 0.5,
	SG: 1,
	GF: 1.5,
	SF: 2,
	F: 2.5,
	PF: 3,
	FC: 3.5,
	C: 4,
};

// The five on the floor, 1 to 5: point guard down to center.
const onFloor = (t: any): any[] => {
	const players: any[] = t.players ?? [];
	const on = players.filter((p) => p.inGame);
	// (Before the tip: the starters, who are listed first.)
	const five = on.length > 0 ? on : players.slice(0, 5);
	return [...five].sort(
		(a, b) => (POS_ORDER[a.pos] ?? 2) - (POS_ORDER[b.pos] ?? 2),
	);
};

export const OnCourt = ({ boxScore }: { boxScore: any }) => {
	// (This device's team on top - see useUserTeamFirst.)
	const teams = useUserTeamFirst(boxScore.teams as [any, any]);
	return (
		<div className="table-responsive">
			<table className="table table-sm table-striped gamecast-table gamecast-oncourt">
				{teams.map((t: any) => {
					const ti = boxScore.teams.indexOf(t);
					return (
						<tbody key={ti}>
							<tr className="gamecast-team-head">
								<th>
									<div className="d-flex align-items-center gap-2">
										<Logo t={t} size={18} />
										{t.abbrev}
									</div>
								</th>
								<th title="Game score">GmSc</th>
								<th title="Minutes played">MP</th>
								<th title="Points">PTS</th>
								<th title="Rebounds">REB</th>
								<th title="Assists">AST</th>
								<th title="Field goals">FG</th>
								<th title="Personal fouls">PF</th>
							</tr>
							{onFloor(t).map((p) => (
								<tr key={p.pid}>
									<td>
										<div className="d-flex align-items-center gap-2">
											<Headshot
												pid={p.pid}
												season={boxScore.season}
												size={22}
											/>
											<div
												style={{ minWidth: 0 }}
												className="d-flex align-items-center"
											>
												{/* (Short of room, his position is cut
											    before his name.) */}
												<span className="text-truncate gamecast-oncourt-name">
													<a href={playerUrl(p.pid)}>{shortName(p.name)}</a>
												</span>
												<span className="text-body-secondary gamecast-oncourt-pos">
													{p.pos}
												</span>
												<span className="flex-shrink-0">
													<RatingsStatsPopover
														pid={p.pid}
														season={boxScore.season}
													/>
												</span>
											</div>
										</div>
									</td>
									<td>{helpers.gameScore(p).toFixed(1)}</td>
									<td>{helpers.formatNumber(p.min, "minutes")}</td>
									<td className="fw-bold">{p.pts}</td>
									<td>{p.orb + p.drb}</td>
									<td>{p.ast}</td>
									<td className="text-nowrap">
										{p.fg}-{p.fga}
									</td>
									<td className={clsx({ "text-danger": p.pf >= 5 })}>{p.pf}</td>
								</tr>
							))}
						</tbody>
					);
				})}
			</table>
		</div>
	);
};

const LEADER_STATS = [
	{
		label: "Points",
		value: (p: any) => p.pts,
		line: (p: any) => `${p.fg}/${p.fga} FG, ${p.ft}/${p.fta} FT`,
	},
	{
		label: "Rebounds",
		value: (p: any) => p.orb + p.drb,
		line: (p: any) => `${p.drb} DREB, ${p.orb} OREB`,
	},
	{
		label: "Assists",
		value: (p: any) => p.ast,
		line: (p: any) => `${p.tov} TO, ${Math.round(p.min)} MIN`,
	},
];

export const TeamsLine = ({ boxScore }: { boxScore: any }) => (
	<div className="gamecast-teams-line">
		{TEAM_NUMS_DISPLAY_ORDER.map((ti, i) => (
			<div
				key={ti}
				className={clsx("d-flex align-items-center gap-2", {
					"flex-row-reverse": i === 1,
				})}
			>
				<Logo t={boxScore.teams[ti]} size={24} />
				<span className="fw-bold">{boxScore.teams[ti].abbrev}</span>
			</div>
		))}
	</div>
);

export const Leaders = ({ boxScore }: { boxScore: any }) => (
	<div className="gl">
		<TeamsLine boxScore={boxScore} />
		{LEADER_STATS.map((stat) => {
			const best = TEAM_NUMS_DISPLAY_ORDER.map((ti) => {
				let top: any;
				for (const p of boxScore.teams[ti].players ?? []) {
					if (stat.value(p) > 0 && (!top || stat.value(p) > stat.value(top))) {
						top = p;
					}
				}
				return top;
			});
			return (
				<div key={stat.label} className="gl-row">
					<div className="gl-line">
						{best.map((p, i) => (
							<Fragment key={i}>
								{i === 1 ? <div className="gl-label">{stat.label}</div> : null}
								<div className={clsx("gl-side", { "gl-right": i === 1 })}>
									{p ? (
										<>
											<Headshot
												pid={p.pid}
												season={boxScore.season}
												size={40}
											/>
											<span className="gl-value">{stat.value(p)}</span>
										</>
									) : (
										<span className="text-body-secondary">-</span>
									)}
								</div>
							</Fragment>
						))}
					</div>
					<div className="gl-line">
						{best.map((p, i) => (
							<div key={i} className={clsx("gl-who", { "text-end": i === 1 })}>
								{p ? (
									<>
										<div className="text-truncate">
											<a href={playerUrl(p.pid)}>{shortName(p.name)}</a>
											{p.jerseyNumber ? (
												<span className="text-body-secondary">
													{" "}
													#{p.jerseyNumber}
												</span>
											) : null}
										</div>
										<div className="gl-stat">
											{/* (Each part kept whole, wrapping between them.) */}
											{stat
												.line(p)
												.split(", ")
												.map((part, j) => (
													<Fragment key={j}>
														{j > 0 ? ", " : null}
														<span className="text-nowrap">{part}</span>
													</Fragment>
												))}
										</div>
									</>
								) : null}
							</div>
						))}
					</div>
				</div>
			);
		})}
	</div>
);

// --- Team stats ----------------------------------------------------------------

// Leads over the game so far, from the live score line (see LiveFlow): the
// biggest each team has had, the share of the time it was ahead, and how
// often the lead changed hands. Box score order.
export const leadsOf = (
	flow: { scores: [number, number, number][]; now: number } | undefined,
) => {
	const largest: [number, number] = [0, 0];
	const ahead: [number, number] = [0, 0];
	let changes = 0;
	if (!flow) {
		return { largest, share: [0, 0] as [number, number], changes };
	}
	let leader: 0 | 1 | undefined;
	const scores = flow.scores;
	for (let i = 0; i < scores.length; i++) {
		const [time, a, b] = scores[i]!;
		const next = i + 1 < scores.length ? scores[i + 1]![0] : flow.now;
		const margin = a - b;
		if (margin > largest[0]) {
			largest[0] = margin;
		}
		if (-margin > largest[1]) {
			largest[1] = -margin;
		}
		const now = margin > 0 ? 0 : margin < 0 ? 1 : undefined;
		if (now !== undefined) {
			ahead[now] += Math.max(0, next - time);
			if (leader !== undefined && leader !== now) {
				changes += 1;
			}
			leader = now;
		}
	}
	const total = Math.max(1, flow.now);
	return {
		largest,
		share: [ahead[0] / total, ahead[1] / total] as [number, number],
		changes,
	};
};

const pct = (made: number, att: number) =>
	att > 0 ? `${Math.round((100 * made) / att)}%` : "-";

type StatRow = {
	label: string;
	// Box score order.
	values: [number, number];
	shown: [ReactNode, ReactNode];
	sub?: [ReactNode, ReactNode];
	// Fewer is better (turnovers, fouls).
	lowWins?: boolean;
};

const statRows = (boxScore: any, full: boolean): StatRow[] => {
	const [t0, t1] = boxScore.teams;
	const both = (f: (t: any) => number): [number, number] => [f(t0), f(t1)];
	const count = (
		label: string,
		f: (t: any) => number,
		lowWins?: boolean,
	): StatRow => {
		const values = both(f);
		return { label, values, shown: values, lowWins };
	};
	const shooting = (label: string, m: string, a: string): StatRow => ({
		label,
		values: both((t) => (t[a] > 0 ? t[m] / t[a] : 0)),
		shown: [pct(t0[m], t0[a]), pct(t1[m], t1[a])],
		sub: [`${t0[m]}-${t0[a]}`, `${t1[m]}-${t1[a]}`],
	});
	// (Live, the score line so far; a finished game's, all of it.)
	const leads = leadsOf(
		boxScore.liveFlow ??
			(boxScore.charts
				? { scores: boxScore.charts.scores, now: boxScore.charts.total }
				: undefined),
	);
	return [
		shooting("Field Goal %", "fg", "fga"),
		shooting("Three Point %", "tp", "tpa"),
		shooting("Free Throw %", "ft", "fta"),
		count("Rebounds", (t) => t.orb + t.drb),
		...(full
			? [
					count("Offensive Rebounds", (t) => t.orb),
					count("Defensive Rebounds", (t) => t.drb),
					count("Assists", (t) => t.ast),
					count("Steals", (t) => t.stl),
					count("Blocks", (t) => t.blk),
				]
			: []),
		count("Turnovers", (t) => t.tov, true),
		...(full ? [count("Fouls", (t) => t.pf, true)] : []),
		{
			label: "Percent Led",
			values: leads.share,
			shown: [
				`${Math.round(100 * leads.share[0])}%`,
				`${Math.round(100 * leads.share[1])}%`,
			],
		},
		{ label: "Largest Lead", values: leads.largest, shown: leads.largest },
	];
};

export const TeamStatBars = ({
	boxScore,
	colors,
	full,
}: {
	boxScore: any;
	colors: [string, string];
	full?: boolean;
}) => {
	const rows = statRows(boxScore, !!full);
	const [l, r] = TEAM_NUMS_DISPLAY_ORDER;
	return (
		<div>
			<TeamsLine boxScore={boxScore} />
			<div className="gamecast-bars">
				{rows.map((row) => {
					const max = Math.max(row.values[0], row.values[1]);
					// Whose number is better: that bar in the team's color, the other
					// greyed back.
					const better = (ti: 0 | 1) => {
						const mine = row.values[ti];
						const theirs = row.values[ti === 0 ? 1 : 0];
						return row.lowWins ? mine <= theirs : mine >= theirs;
					};
					return (
						<div key={row.label} className="gamecast-bar-row">
							<div className="gamecast-bar-values">
								<div>
									<span className="gamecast-bar-value">{row.shown[l]}</span>
									{row.sub ? (
										<span className="text-body-secondary ms-1">
											({row.sub[l]})
										</span>
									) : null}
								</div>
								<div className="gamecast-bar-label">{row.label}</div>
								<div className="text-end">
									{row.sub ? (
										<span className="text-body-secondary me-1">
											({row.sub[r]})
										</span>
									) : null}
									<span className="gamecast-bar-value">{row.shown[r]}</span>
								</div>
							</div>
							<div className="gamecast-bar-tracks">
								{TEAM_NUMS_DISPLAY_ORDER.map((ti, i) => (
									<div
										key={ti}
										className={clsx("gamecast-bar", { flip: i === 0 })}
									>
										<div
											style={{
												width: `${max > 0 ? (100 * row.values[ti]) / max : 0}%`,
												background: colors[ti],
												opacity: better(ti) ? 1 : 0.35,
											}}
										/>
									</div>
								))}
							</div>
						</div>
					);
				})}
			</div>
		</div>
	);
};

// --- Around the game -----------------------------------------------------------

const injuryText = (injury: any) => {
	if (!injury || injury.type === "Healthy") {
		return undefined;
	}
	if (injury.gamesRemaining < 0) {
		return "Hurt this game";
	}
	if (injury.playingThrough) {
		return "Playing through it";
	}
	if (injury.daysRemaining > 0) {
		// On the NBA calendar: "Out 9 days (5 games)".
		return `Out ${daysAndGamesText(injury.daysRemaining, injury.gamesOut)}`;
	}
	return injury.gamesRemaining > 0
		? `Out ${injury.gamesRemaining} ${helpers.plural("game", injury.gamesRemaining)}`
		: undefined;
};

export const Injuries = ({ boxScore }: { boxScore: any }) => {
	const lists = TEAM_NUMS_DISPLAY_ORDER.map((ti) => ({
		t: boxScore.teams[ti],
		hurt: (boxScore.teams[ti].players ?? []).filter(
			(p: any) => injuryText(p.injury) !== undefined,
		),
	}));
	if (lists.every((x) => x.hurt.length === 0)) {
		return null;
	}
	return (
		<Section title="Injuries">
			<table className="table table-sm gamecast-table">
				{lists.map(({ t, hurt }) =>
					hurt.length > 0 ? (
						<tbody key={t.abbrev}>
							<tr className="gamecast-team-head">
								<th colSpan={3}>
									<div className="d-flex align-items-center gap-2">
										<Logo t={t} size={22} />
										{t.region} {t.name}
									</div>
								</th>
							</tr>
							{hurt.map((p: any) => (
								<tr key={p.pid}>
									<td>
										<div className="d-flex align-items-center gap-2">
											<Headshot
												pid={p.pid}
												season={boxScore.season}
												size={28}
											/>
											<div className="text-truncate">
												<a href={playerUrl(p.pid)}>{p.name}</a>{" "}
												<span className="text-body-secondary">{p.pos}</span>
											</div>
										</div>
									</td>
									<td>{p.injury.type}</td>
									<td
										className={clsx({
											"text-danger": p.injury.gamesRemaining !== 0,
										})}
									>
										{injuryText(p.injury)}
									</td>
								</tr>
							))}
						</tbody>
					) : null,
				)}
			</table>
		</Section>
	);
};

const teamByTid = (boxScore: any, tid: number) =>
	boxScore.teams.find((t: any) => t.tid === tid);

const boxScoreUrl = (t: any, season: number, gid: number) =>
	helpers.leagueUrl(["game_log", `${t.abbrev}_${t.tid}`, season, gid]);

export const Series = ({
	boxScore,
	info,
}: {
	boxScore: any;
	info: GamecastInfo;
}) => {
	if (info.series.length === 0) {
		return null;
	}
	// The record so far, away team first as everywhere here.
	const [away, home] = TEAM_NUMS_DISPLAY_ORDER.map((ti) => boxScore.teams[ti]);
	// (A college tournament game is one game: its meetings with this team
	// this season are a season series.)
	const playoffSeries = boxScore.playoffs && !boxScore.tourney;
	const summary = recordText(
		seriesWins(info, away.tid, home.tid),
		[away, home],
		playoffSeries
			? info.bracket?.find((r) => r.series.some((x) => x.now))?.toWin
			: undefined,
	);
	return (
		<Section
			title={playoffSeries ? "Series" : "Season Series"}
			action={<span className="text-body-secondary">{summary}</span>}
		>
			<table className="table table-sm gamecast-table gamecast-series">
				<tbody>
					{info.series.map((s, i) => {
						const homeT = teamByTid(boxScore, s.tids[0]);
						const awayT = teamByTid(boxScore, s.tids[1]);
						const won = (side: 0 | 1) =>
							s.pts !== undefined && s.pts[side] > s.pts[side === 0 ? 1 : 0];
						const score = s.pts ? (
							<>
								<span className={clsx({ "fw-bold": won(1) })}>{s.pts[1]}</span>
								{" - "}
								<span className={clsx({ "fw-bold": won(0) })}>{s.pts[0]}</span>
							</>
						) : null;
						return (
							<tr key={s.gid} className={clsx({ "table-warning": s.now })}>
								<td className="text-nowrap">
									Game {i + 1}
									{s.day !== undefined ? (
										<span className="text-body-secondary d-none d-sm-inline">
											{" "}
											(day {s.day})
										</span>
									) : null}
								</td>
								<td>
									<div className="d-flex align-items-center justify-content-center gap-2">
										{awayT ? <Logo t={awayT} size={20} /> : null}
										<span className={clsx({ "fw-bold": won(1) })}>
											{awayT?.abbrev}
										</span>
										<span className="text-body-secondary">@</span>
										<span className={clsx({ "fw-bold": won(0) })}>
											{homeT?.abbrev}
										</span>
										{homeT ? <Logo t={homeT} size={20} /> : null}
									</div>
								</td>
								<td className="text-nowrap">
									{s.now && !s.pts ? (
										<span className="fw-bold">Now</span>
									) : s.pts && homeT ? (
										// (Its box score.)
										<a href={boxScoreUrl(homeT, boxScore.season, s.gid)}>
											{score}
										</a>
									) : (
										<span className="text-body-secondary">Upcoming</span>
									)}
								</td>
							</tr>
						);
					})}
				</tbody>
			</table>
		</Section>
	);
};

const streakText = (streak: number) =>
	streak > 0 ? `W${streak}` : streak < 0 ? `L${-streak}` : "-";

export const Standings = ({
	boxScore,
	info,
	final,
}: {
	boxScore: any;
	info: GamecastInfo;
	// Its box score: the standings that night (otherwise at the tip).
	final?: boolean;
}) => {
	if (info.standings.length === 0) {
		return null;
	}
	const playing = new Set(boxScore.teams.map((t: any) => t.tid));
	return (
		<Section
			title="Standings"
			action={
				<span className="text-body-secondary">
					{final ? "After this game" : "Before this game"}
				</span>
			}
		>
			<table className="table table-sm gamecast-table gamecast-standings">
				{info.standings.map((conf) => (
					<tbody key={conf.name}>
						<tr className="gamecast-team-head">
							<th>{conf.name}</th>
							<th>W</th>
							<th>L</th>
							<th>PCT</th>
							<th>GB</th>
							<th>STRK</th>
						</tr>
						{conf.teams.map((t) => {
							const gp = t.won + t.lost + t.tied + t.otl;
							return (
								<tr
									key={t.tid}
									className={clsx({ "table-warning": playing.has(t.tid) })}
								>
									<td>
										<a
											className="d-flex align-items-center gap-2 text-reset text-decoration-none"
											href={helpers.leagueUrl([
												"roster",
												`${t.abbrev}_${t.tid}`,
												boxScore.season,
											])}
										>
											<span className="gamecast-rank">{t.rank}</span>
											<Logo t={t} size={20} />
											<span className="text-truncate">{t.region}</span>
										</a>
									</td>
									<td>{t.won}</td>
									<td>{t.lost}</td>
									<td>
										{gp > 0
											? helpers.roundWinp((t.won + 0.5 * t.tied) / gp)
											: "-"}
									</td>
									<td>{t.gb === 0 ? "-" : t.gb}</td>
									<td>{streakText(t.streak)}</td>
								</tr>
							);
						})}
					</tbody>
				))}
			</table>
			<div className="text-center">
				<a href={levelUrl("standings", boxScore)}>Full standings</a>
			</div>
		</Section>
	);
};

// A playoff game's bracket, as it stood (by the tip, or that night on its
// box score): each round's series, the two conferences side by side, each
// team's seed and wins - the series won in bold, the side out of it faded,
// and this game's series picked out.
export const Bracket = ({
	boxScore,
	info,
	final,
}: {
	boxScore: any;
	info: GamecastInfo;
	final?: boolean;
}) => {
	const rounds = info.bracket;
	if (!rounds || rounds.length === 0) {
		return null;
	}
	return (
		<Section
			title="Playoffs"
			action={
				<span className="text-body-secondary">
					{final ? "After this game" : "Before this game"}
				</span>
			}
		>
			{rounds.map((r) => (
				<div key={r.name} className="gamecast-bracket-round">
					<div className="gamecast-bracket-name">{r.name}</div>
					<div
						className={clsx("gamecast-bracket-grid", {
							"gamecast-bracket-one": r.series.length === 1,
						})}
						style={{
							gridTemplateRows: `repeat(${Math.ceil(r.series.length / 2)}, auto)`,
						}}
					>
						{r.series.map((s, i) => {
							const done = s.teams.some((t) => t && t.won >= r.toWin);
							return (
								<div
									key={i}
									className={clsx("gamecast-bracket-series", {
										"table-warning": s.now,
									})}
								>
									{s.teams.map((t, k) =>
										t ? (
											<div
												key={k}
												className={clsx("gamecast-bracket-team", {
													"fw-bold": t.won >= r.toWin,
													"text-body-secondary": done && t.won < r.toWin,
												})}
											>
												<span className="gamecast-rank">{t.seed}</span>
												<Logo t={t} size={18} />
												<span className="flex-grow-1 text-truncate">
													{t.abbrev}
												</span>
												<span>{t.won}</span>
											</div>
										) : (
											<div
												key={k}
												className="gamecast-bracket-team text-body-secondary"
											>
												TBD
											</div>
										),
									)}
								</div>
							);
						})}
					</div>
				</div>
			))}
			<div className="text-center">
				<a href={levelUrl("playoffs", boxScore)}>Full bracket</a>
			</div>
		</Section>
	);
};

// Each team's last few games: who against, the result, each a link to its
// box score.
export const RecentGames = ({
	boxScore,
	info,
}: {
	boxScore: any;
	info: GamecastInfo;
}) => {
	const lists = TEAM_NUMS_DISPLAY_ORDER.map((ti) => {
		const t = boxScore.teams[ti];
		return { t, games: info.recent?.find((r) => r.tid === t.tid)?.games ?? [] };
	}).filter((x) => x.games.length > 0);
	if (lists.length === 0) {
		return null;
	}

	return (
		<Section title="Recent Games">
			<table className="table table-sm gamecast-table">
				{lists.map(({ t, games }) => (
					<tbody key={t.tid}>
						<tr className="gamecast-team-head">
							<th colSpan={3}>
								<div className="d-flex align-items-center gap-2">
									<Logo t={t} size={20} />
									{t.region} {t.name}
								</div>
							</th>
						</tr>
						{games.map((gm) => {
							const result =
								gm.pts[0] > gm.pts[1] ? "W" : gm.pts[0] < gm.pts[1] ? "L" : "T";
							return (
								<tr key={gm.gid} className={clsx({ "table-warning": gm.now })}>
									<td>
										{gm.home ? "vs" : "@"}{" "}
										{teamByTid(boxScore, gm.opp)?.abbrev ?? gm.oppAbbrev}
									</td>
									<td
										className={clsx("fw-bold", {
											"text-success": result === "W",
											"text-danger": result === "L",
										})}
									>
										{result}
									</td>
									<td>
										<a href={boxScoreUrl(t, boxScore.season, gm.gid)}>
											{gm.pts[0]}-{gm.pts[1]}
										</a>
									</td>
								</tr>
							);
						})}
					</tbody>
				))}
			</table>
		</Section>
	);
};

// --- The page ------------------------------------------------------------------

// THE LIVE GAME IN THE REFRESHED LOOK: the court as ever (its score bug the
// score), and under it the page in sections, the menu at the foot of the
// window as the box score page has it.

// How far down the window the court reaches where it is pinned over the page
// (a phone, a tablet): the sections are scrolled to under it.
const usePinnedTo = (ref: RefObject<HTMLElement | null>, on: boolean) => {
	const [px, setPx] = useState(0);
	useEffect(() => {
		const el = ref.current;
		if (!on || !el) {
			return;
		}
		const measure = () => {
			const style = getComputedStyle(el);
			setPx(
				style.position === "sticky"
					? Math.round(
							el.getBoundingClientRect().height +
								(Number.parseFloat(style.top) || 0),
						)
					: 0,
			);
		};
		measure();
		const observer =
			typeof ResizeObserver === "undefined"
				? undefined
				: new ResizeObserver(measure);
		observer?.observe(el);
		window.addEventListener("resize", measure);
		return () => {
			observer?.disconnect();
			window.removeEventListener("resize", measure);
		};
	}, [ref, on]);
	return px;
};

// THE PAGE UNDER A LIVE GAME'S COURT, AS A FEED: drawn again only once what
// it shows has changed (`shown`, React's deferred value of it - see
// useDeferredValue), and then as work the page can set down: in slices, a
// frame of the picture in between, started over if the next play comes in
// first. The court and what is pinned with it (the latest play, the score
// bug) go on at once with each play; this follows a frame or two behind.
const AsFeed = memo(
	({ draw }: { shown: string; draw: () => ReactNode }) => {
		// (How long it took to put in, for the 3D game's log - see
		// renderTime.ts.)
		useLayoutEffect(() => {
			const ms = feedEnds();
			if (renderLong(ms)) {
				logLine(`page feed put in ${Math.round(ms)} ms`);
			}
		});
		return (
			<>
				<FeedStart />
				{draw()}
			</>
		);
	},
	(a, b) => a.shown === b.shown,
);

// (Its first part put in: the page's changes under the court from here on.)
const FeedStart = () => {
	useInsertionEffect(() => {
		feedBegins();
	});
	return null;
};

export const LiveGamecast = ({
	boxScore,
	entries,
	court,
	controls,
	paused,
	fullSize,
	boxScoreTab,
	header,
	onReplay,
	clipGame,
	shots,
	cursor,
	periodBox,
	quarter,
	periods,
	feedKey,
	games,
	frame,
}: {
	// The Live Games page's (AllLive.tsx): the night's games, beside the
	// picture on a wide screen and right under it on any other - and what goes
	// for its picture.
	games?: ReactNode;
	frame?: Pick<
		ComponentProps<typeof CourtFrame>,
		"onBig" | "over" | "startBig" | "under"
	>;
	// Each team's box score by the quarter (see PeriodPicker).
	periods?: BoxPeriods;
	// What the page under the court shows has changed since this last
	// changed: a play in, a quarter picked (see AsFeed).
	feedKey?: string;
	boxScore: any;
	entries: readonly FeedEntry[];
	// The refreshed look's: the box score of the quarter picked (a phone's
	// table), and the quarter picker for the menu at the foot.
	periodBox?: any;
	quarter?: ReactNode;
	// The 3D court, and the play / pause / speed controls laid over it -
	// out of sight till it is hovered or touched, but while it is paused
	// (see CourtFrame), and with a full size button where it can be.
	court: ReactNode;
	controls: ReactNode;
	paused?: boolean;
	fullSize?: boolean;
	// The full box score, for its tab.
	boxScoreTab: ReactNode;
	// Anything over the court (the replay label).
	header?: ReactNode;
	// Show a play again on the court (a highlight tapped) - where the court
	// can.
	onReplay?: (cursor: number) => void;
	// The game, for a highlight played right there under its row (see
	// HighlightClip).
	clipGame?: ClipGame;
	// The game's shots where the 3D court staged them, and how far into the
	// game it is (only those already shown).
	shots?: ShotSpot[];
	cursor?: number;
}) => {
	const [tab, setTab] = useState<Tab>("gamecast");
	const teams = boxScore.teams as [any, any];
	const season: number = boxScore.season;
	const numPeriods = boxScore.numPeriods ?? 4;
	// (Rebuilt every play: a few hundred rows at most.)
	const rows = feedRows(entries);
	const latest = rows.find((row) => !row.textOnly) ?? rows[0];
	const info: GamecastInfo | undefined = boxScore.gamecast;
	const colorKey = `${teams[0]?.colors?.join()}|${teams[1]?.colors?.join()}`;
	// eslint-disable-next-line react-hooks/exhaustive-deps
	const colors = useMemo(() => sideColors(teams), [colorKey]);

	const wrapRef = useRef<HTMLDivElement>(null);
	const tabsRef = useRef<HTMLDivElement>(null);
	// A new tab starts at its top: scrolled down a long Gamecast, the box
	// score would otherwise open at its foot.
	const toTab = (next: Tab) => {
		setTab(next);
		const wrap = wrapRef.current;
		const tabs = tabsRef.current;
		if (!wrap || !tabs) {
			return;
		}
		const NAVBAR = headerHeight();
		const pinned =
			wrap.firstElementChild &&
			getComputedStyle(wrap.firstElementChild).position === "sticky";
		if (pinned) {
			const top = wrap.getBoundingClientRect().top + window.scrollY - NAVBAR;
			if (window.scrollY > top) {
				window.scrollTo({ top });
			}
		} else if (tabs.getBoundingClientRect().top < NAVBAR) {
			window.scrollTo({
				top: tabs.getBoundingClientRect().top + window.scrollY - NAVBAR - 8,
			});
		}
	};

	// The plays said as a broadcast says them, and each one, tapped, shown
	// again on the court (where it can be).
	const onReplayRef = useRef(onReplay);
	onReplayRef.current = onReplay;
	const canReplay = onReplay !== undefined;
	// A play opened under its row (see HighlightClip): the game as far as it
	// has got when it is opened.
	const clipRef = useRef({ clipGame, cursor, entries, shots });
	clipRef.current = { clipGame, cursor, entries, shots };
	const canClip = clipGame !== undefined;
	const names = useMemo(() => {
		const m = new Map<number, string>();
		for (const t of teams) {
			for (const p of t.players ?? []) {
				m.set(p.pid, p.name);
			}
		}
		return m;
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [boxScore.gid]);
	const feed = useMemo(
		() => ({
			say: (row: FeedRow) =>
				playSentence({
					events: row.events as any[],
					finish: row.finish,
					name: (pid) => (pid === undefined ? undefined : names.get(pid)),
					teamName: (t) =>
						teams[t] ? `${teams[t].region} ${teams[t].name}` : undefined,
				}),
			open: !canReplay
				? undefined
				: (row: FeedRow) => {
						if (row.cursor === undefined) {
							return;
						}
						const wrap = wrapRef.current;
						const pin = wrap?.firstElementChild;
						if (
							wrap &&
							pin &&
							getComputedStyle(pin).position !== "sticky" &&
							wrap.getBoundingClientRect().top < 0
						) {
							window.scrollTo({
								top: wrap.getBoundingClientRect().top + window.scrollY - 60,
								behavior: "smooth",
							});
						}
						onReplayRef.current?.(row.cursor);
					},
			clip: !canClip
				? undefined
				: (row: FeedRow) => {
						const {
							clipGame: game,
							cursor: upTo,
							entries: lines,
							shots: spots,
						} = clipRef.current;
						return game ? (
							<HighlightClip
								game={{ ...game, upTo, shots: spots }}
								first={lines.find((e) => e.key === row.key - 1)?.cursor ?? 0}
								last={row.cursor!}
							/>
						) : null;
					},
		}),
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[names, canReplay, canClip],
	);

	const { refreshedLook } = useLocal(["refreshedLook"]);
	const isPhone = useIsPhone();
	const wide = useIsWide();
	// Who has been on the floor so far (rotations, lineups, on/off): worked
	// out only once one of them is shown (see WithStints).
	const stints =
		refreshedLook && clipGame && cursor !== undefined ? clipGame : undefined;
	const pinRef = useRef<HTMLDivElement>(null);
	const pinnedTo = usePinnedTo(pinRef, refreshedLook);

	const shotChartOf = () => {
		const shown =
			shots && cursor !== undefined
				? shots.filter((x) => x.cursor <= cursor)
				: undefined;
		return shown && shown.length > 0 ? (
			<Section title="Shot Chart">
				<ShotChart
					spots={shown}
					teams={teams}
					colors={colors}
					names={names}
					plays={entries}
					numPeriods={numPeriods}
					clip={feed.clip}
				/>
			</Section>
		) : null;
	};

	// The page under the court, drawn as a feed (see AsFeed): once the court
	// has its next play, in the page's spare moments - never in the way of
	// the picture's next frame.
	const feedNow = `${boxScore.gid}|${feedKey ?? ""}|${cursor ?? ""}|${entries.length}|${shots?.length ?? 0}|${isPhone}|${wide}|${pinnedTo}|${info === undefined}|${stints === undefined}|${canReplay}|${canClip}`;
	const feedShown = useDeferredValue(feedNow);

	if (refreshedLook) {
		const sectionsOf = () => {
			const shotChart = shotChartOf();
			const toSection = jumpToSection;
			const sections: (DockSection & {
				title?: string | null;
				body: ReactNode;
			})[] = [
				{
					id: "live",
					label: "Live",
					icon: DOCK_ICONS.live,
					// (To the very top: the court, the score and all.)
					toTop: true,
					// (Its parts have their own headings.)
					title: null,
					body: (
						<div className="gamecast-grid">
							<div>
								<Section className="d-lg-none">
									<Linescore boxScore={boxScore} watchers />
									<OnCourt boxScore={boxScore} />
								</Section>
								{games && wide ? (
									<Section>
										<OnCourt boxScore={boxScore} />
									</Section>
								) : null}
								<Section
									title="Plays"
									action={
										<LinkButton onClick={() => toSection("plays")}>
											Full play-by-play
										</LinkButton>
									}
								>
									<PlayList
										rows={rows.slice(0, 6)}
										teams={teams}
										season={season}
										numPeriods={numPeriods}
									/>
								</Section>
							</div>
							<div>
								<Section title="Game Leaders">
									<Leaders boxScore={boxScore} />
								</Section>
								<Injuries boxScore={boxScore} />
							</div>
						</div>
					),
				},
				{
					id: "box",
					label: "Box Score",
					icon: DOCK_ICONS.box,
					// (A phone: its heading drawn by the box score, the tabs beside it.)
					title: isPhone ? null : undefined,
					body: isPhone ? (
						<BoxScorePhone
							boxScore={periodBox ?? boxScore}
							periods={periods}
							live
							extraViews={stints ? [["rot", "Rotations"]] : undefined}
							extra={(v) =>
								v === "rot" && stints ? (
									<WithStints
										events={stints.events}
										initialBoxScore={stints.initialBoxScore}
										cursor={cursor}
									>
										{(s) => <Rotations boxScore={boxScore} stints={s} />}
									</WithStints>
								) : null
							}
						/>
					) : (
						boxScoreTab
					),
				},
				{
					id: "stats",
					label: "Team Stats",
					icon: DOCK_ICONS.stats,
					body: (
						<div className="gamecast-narrow">
							<TeamStatBars boxScore={boxScore} colors={colors} full />
						</div>
					),
				},
				{
					id: "flow",
					label: "Game Flow",
					icon: DOCK_ICONS.flow,
					body: (
						<FlowCharts
							boxScore={boxScore}
							colors={colors}
							live
							plays={rows}
							say={feed.say}
						/>
					),
				},
				...(shotChart
					? [
							{
								id: "shots",
								label: "Shot Chart",
								title: null,
								icon: DOCK_ICONS.shots,
								body: shotChart,
							},
						]
					: []),
				{
					id: "plays",
					label: "Plays",
					title: null,
					icon: DOCK_ICONS.plays,
					body: (
						<div className="gamecast-narrow">
							<AllPlays
								rows={rows}
								teams={teams}
								season={season}
								numPeriods={numPeriods}
							/>
						</div>
					),
				},
				...(stints
					? [
							{
								id: "lineups",
								label: "Lineups",
								icon: DOCK_ICONS.lineups,
								body: (
									<WithStints
										events={stints.events}
										initialBoxScore={stints.initialBoxScore}
										cursor={cursor}
									>
										{(s) => <Lineups boxScore={boxScore} stints={s} />}
									</WithStints>
								),
							},
							{
								id: "onoff",
								label: "On/Off",
								title: "On/Off Impact",
								icon: DOCK_ICONS.onoff,
								body: (
									<WithStints
										events={stints.events}
										initialBoxScore={stints.initialBoxScore}
										cursor={cursor}
									>
										{(s) => <OnOff boxScore={boxScore} stints={s} />}
									</WithStints>
								),
							},
						]
					: []),
				...(info
					? [
							{
								id: "info",
								label: "More",
								icon: DOCK_ICONS.info,
								body: (
									<div className="recap-two">
										<div>
											<Series boxScore={boxScore} info={info} />
										</div>
										<div>
											{info.bracket ? (
												<Bracket boxScore={boxScore} info={info} />
											) : (
												<Standings boxScore={boxScore} info={info} />
											)}
										</div>
									</div>
								),
							},
						]
					: []),
			];
			return (
				<RecapSections
					sections={foldSections(
						sections,
						[
							["lineups", "onoff", "On/Off Impact"],
							["live", "info", null],
							// (The shot chart under the game flow, its button's.)
							["flow", "shots", null],
						],
						{ stats: "Stats", shots: "Shots" },
					)}
					quarter={quarter}
					topPx={pinnedTo}
				/>
			);
		};
		return (
			<FeedContext.Provider value={feed}>
				<div
					className="gamecast recap live-refreshed"
					ref={wrapRef}
					style={{ "--pinned-to": `${pinnedTo}px` } as CSSProperties}
				>
					<div className="gamecast-pin" ref={pinRef}>
						{header}
						<div className="row g-3">
							<div className="col-lg-8">
								<CourtFrame
									court={court}
									controls={controls}
									paused={paused}
									fullSize={fullSize}
									{...frame}
								/>
								<div className="gamecast-latest">
									{latest ? (
										<PlayRow
											row={latest}
											teams={teams}
											season={season}
											numPeriods={numPeriods}
											latest
										/>
									) : null}
								</div>
							</div>
							{games && !wide ? null : (
								<div className="col-lg-4 d-none d-lg-block">
									{games}
									<Linescore boxScore={boxScore} watchers />
									{games ? null : <OnCourt boxScore={boxScore} />}
								</div>
							)}
						</div>
					</div>
					{wide ? null : games}
					<AsFeed shown={feedShown} draw={sectionsOf} />
				</div>
			</FeedContext.Provider>
		);
	}

	const shotChart = shotChartOf();

	return (
		<FeedContext.Provider value={feed}>
			<div className="gamecast" ref={wrapRef}>
				<div className="gamecast-pin">
					{header}
					<div className="row g-3">
						<div className="col-lg-8">
							<CourtFrame
								court={court}
								controls={controls}
								paused={paused}
								fullSize={fullSize}
							/>
							<div className="gamecast-latest">
								{latest ? (
									<PlayRow
										row={latest}
										teams={teams}
										season={season}
										numPeriods={numPeriods}
										latest
									/>
								) : null}
							</div>
						</div>
						<div className="col-lg-4 d-none d-lg-block">
							<Linescore boxScore={boxScore} watchers />
							<OnCourt boxScore={boxScore} />
						</div>
					</div>
					<div className="gamecast-tabs" role="tablist" ref={tabsRef}>
						{TABS.map(([key, label]) => (
							<button
								key={key}
								type="button"
								role="tab"
								aria-selected={tab === key}
								className={clsx({ active: tab === key })}
								onClick={() => toTab(key)}
							>
								{label}
							</button>
						))}
					</div>
				</div>
				<div className="gamecast-content">
					{tab === "gamecast" ? (
						<div className="gamecast-grid">
							<div>
								{/* (On a phone, up top: its size never changes, so the plays coming in
								    below it never push it out of sight. No heading: straight under
								    the tabs.) */}
								<Section className="d-lg-none">
									<Linescore boxScore={boxScore} watchers />
									<OnCourt boxScore={boxScore} />
								</Section>
								<Section
									title="Plays"
									action={
										<LinkButton onClick={() => toTab("plays")}>
											Full play-by-play
										</LinkButton>
									}
								>
									<PlayList
										rows={rows.slice(0, 6)}
										teams={teams}
										season={season}
										numPeriods={numPeriods}
									/>
								</Section>
								<Section title="Game Leaders">
									<Leaders boxScore={boxScore} />
								</Section>
								<Injuries boxScore={boxScore} />
							</div>
							<div>
								<Section title="Game Flow">
									<FlowCharts
										boxScore={boxScore}
										colors={colors}
										live
										plays={rows}
										say={feed.say}
									/>
								</Section>
								{shotChart}
								<Section
									title="Team Stats"
									action={
										<LinkButton onClick={() => toTab("stats")}>
											Full team stats
										</LinkButton>
									}
								>
									<TeamStatBars boxScore={boxScore} colors={colors} />
								</Section>
								{info ? (
									<>
										<Series boxScore={boxScore} info={info} />
										{info.bracket ? (
											<Bracket boxScore={boxScore} info={info} />
										) : (
											<Standings boxScore={boxScore} info={info} />
										)}
									</>
								) : null}
							</div>
						</div>
					) : tab === "box" ? (
						boxScoreTab
					) : tab === "plays" ? (
						<div className="gamecast-narrow">
							{shotChart}
							<AllPlays
								rows={rows}
								teams={teams}
								season={season}
								numPeriods={numPeriods}
							/>
						</div>
					) : tab === "stats" ? (
						<div className="gamecast-narrow">
							<Section title="Team Stats">
								<TeamStatBars boxScore={boxScore} colors={colors} full />
							</Section>
						</div>
					) : (
						<Section title="Game Flow">
							<FlowCharts
								boxScore={boxScore}
								colors={colors}
								live
								plays={rows}
								say={feed.say}
							/>
						</Section>
					)}
				</div>
			</div>
		</FeedContext.Provider>
	);
};
