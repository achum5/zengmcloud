import clsx from "clsx";
import type {
	ByConf,
	PlayoffSeriesTeamAugmented,
	View,
} from "../../common/types.ts";
import { helpers } from "../util/helpers.ts";
import { useLayoutEffect, type ReactNode } from "react";
import { ChampionshipBanner } from "./ChampionshipBanner.tsx";
import {
	BannerPicture,
	firstOfSeveral,
	honorBanner,
	useTeamBanners,
} from "./TeamBanners.tsx";
import { useLocal } from "../util/local.ts";
import { collegeSeedLine } from "../../common/college.ts";

type SeriesTeam = PlayoffSeriesTeamAugmented;

type TeamToEdit = Exclude<
	View<"playoffs">,
	{ college: true }
>["teamsToEdit"][number];

type Editing = {
	byConf: ByConf;
	onChange: (prevTeam: TeamToEdit, newTeam: TeamToEdit) => void;
	teams: TeamToEdit[];
};

const faded = {
	opacity: 0.3,
	padding: 2,
};
const notFaded = {
	padding: 2,
};

const TeamLogo = ({
	lost,
	team,
}: {
	lost?: boolean;
	team: {
		imgURL?: string;
		imgURLSmall?: string;
		pendingPlayIn?: boolean;
	};
}) => {
	return (
		<div className="playoff-matchup-logo d-flex align-items-center justify-content-center flex-shrink-0">
			{!team.pendingPlayIn && (team.imgURL || team.imgURLSmall) ? (
				<img
					className="mw-100 mh-100"
					style={lost ? faded : notFaded}
					src={team.imgURLSmall ?? team.imgURL}
					alt=""
				/>
			) : null}
		</div>
	);
};

const Team = ({
	editing,
	expandTeamName,
	extraHighlight,
	team,
	season,
	showPts,
	showWon,
	userTid,
	won,
	lost,
	gid,
	seriesUrl,
}: {
	editing?: Editing;
	expandTeamName: boolean;
	extraHighlight?: boolean;
	team?: SeriesTeam;
	season: number;
	showPts: boolean;
	showWon: boolean;
	userTid: number;
	won: boolean;
	lost: boolean;
	gid?: number;
	// The series page, for the games won.
	seriesUrl?: string;
}) => {
	// Before any early return, because it is a hook.
	const { college } = useLocal(["college"]);

	if (!team) {
		return null;
	}

	if (!team.pendingPlayIn && editing) {
		const { teams, byConf } = editing;

		// If byConf, we need to find the seed in the same conference, cause multiple teams will have this seed. Otherwise, can just check seed.
		const teamEdited = teams.find(
			(t) => team.seed === t.seed && (!byConf || team.cid === t.cid),
		);

		if (teamEdited) {
			const highlightUser = teamEdited.tid === userTid;

			let teamsFiltered = teams;
			if (byConf) {
				teamsFiltered = teams.filter((t) => t.cid === teamEdited.cid);
			}

			return (
				<li
					className={clsx("border border-bottom-0", {
						"table-info": highlightUser,
					})}
				>
					<TeamLogo team={teamEdited} />
					<select
						className="form-select god-mode"
						onChange={(event) => {
							const tid = Number.parseInt(event.target.value);
							const newTeam = teams.find((t) => t.tid === tid);
							if (newTeam) {
								editing.onChange(teamEdited, newTeam);
							}
						}}
						value={teamEdited.tid}
					>
						{teamsFiltered.map((t) => {
							return (
								<option key={t.tid} value={t.tid}>
									{t.seed !== undefined ? `${t.seed}.` : null} {t.region}{" "}
									{t.name} ({t.record})
								</option>
							);
						})}
					</select>
				</li>
			);
		}
	}

	const wonPtsLink = (value: ReactNode) => {
		if (gid === undefined && seriesUrl === undefined) {
			return <div className="ms-auto pe-2">{value}</div>;
		}

		return (
			<a
				className="ms-auto pe-2 h-100 d-flex align-items-center"
				href={
					seriesUrl ??
					helpers.leagueUrl([
						"game_log",
						`${team.abbrev}_${team.tid}`,
						season,
						gid!,
					])
				}
			>
				{value}
			</a>
		);
	};

	const highlightUser = team.tid === userTid && !team.pendingPlayIn;

	return (
		<li
			className={clsx("border border-bottom-0", {
				"fw-bold": won,
				"table-info": highlightUser,
				"table-warning": won && extraHighlight && !highlightUser,
				"text-body-secondary": lost,
			})}
		>
			<TeamLogo team={team} lost={lost} />
			<div className="mx-1 align-self-start">
				{college && team.seed !== undefined
					? collegeSeedLine(team.seed)
					: team.seed}
				.
			</div>
			{team.pendingPlayIn ? (
				<div className="align-self-start">
					{expandTeamName ? (
						"Play-In Team"
					) : (
						<>
							<span
								className="d-xxl-none"
								title="Play-in team, to be determined"
							>
								TBD
							</span>
							<span className="d-none d-xxl-inline">Play-In Team</span>
						</>
					)}
				</div>
			) : (
				<div className="me-1 overflow-hidden">
					{/* (One line: a long name cut short, not over the record.) */}
					<div className="text-truncate">
						<a
							className={clsx({
								"text-body-secondary": lost,
							})}
							href={helpers.leagueUrl([
								"roster",
								`${team.abbrev}_${team.tid}`,
								season,
							])}
							title={team.region}
						>
							{expandTeamName ? (
								team.region
							) : (
								<>
									<span className="d-xxl-none">{team.abbrev}</span>
									<span className="d-none d-xxl-inline">{team.region}</span>
								</>
							)}
						</a>
					</div>
					<span className="text-body-secondary">
						{helpers.formatRecord(team.regularSeason)}
						{team.confRecord
							? ` (${helpers.formatRecord(team.confRecord)})`
							: null}
					</span>
				</div>
			)}
			{showWon && typeof team.won === "number" ? wonPtsLink(team.won) : null}
			{!showWon && showPts && typeof team.pts === "number"
				? wonPtsLink(
						<>
							{team.pts}
							{team.sPts !== undefined ? (
								<span className="fw-normal">&nbsp;({team.sPts})</span>
							) : null}
						</>,
					)
				: null}
		</li>
	);
};

// The champion's banner: in its own style, if Team Info gives it one.
export const WinnerBanner = ({
	season,
	t,
	inline,
}: {
	season: number;
	t: SeriesTeam;
	inline?: boolean;
}) => {
	const banners = useTeamBanners(t.tid, String(season));
	const face = honorBanner(banners, "title", season);
	// (It comes in after the bracket is measured: measure again.)
	useLayoutEffect(() => {
		if (banners !== undefined) {
			window.dispatchEvent(new CustomEvent("optimizedResize"));
		}
	}, [banners]);
	if (banners === undefined) {
		return null;
	}
	return banners && face ? (
		<div
			className="d-flex justify-content-center w-100"
			style={
				inline
					? undefined
					: { position: "absolute", top: "100%", left: 0, paddingTop: 12 }
			}
		>
			<BannerPicture
				b={banners}
				// (About as tall as the game's own.)
				cut={firstOfSeveral(banners, "title")}
				face={face}
				height={150}
			/>
		</div>
	) : (
		<ChampionshipBanner
			className={inline ? undefined : "w-100"}
			season={season}
			style={
				inline
					? undefined
					: {
							position: "absolute",
							top: "100%",
							left: 0,
						}
			}
			t={t}
		/>
	);
};

export const PlayoffMatchup = ({
	bannerForWinner,
	editing,
	expandTeamNames = false,
	extraHighlight,
	fullWidth,
	numGamesToWinSeries = 7,
	season,
	series,
	seriesLinks,
	userTid,
}: {
	bannerForWinner?: boolean;
	editing?: Editing;
	expandTeamNames?: boolean;
	extraHighlight?: boolean;
	// As wide as where it is, not the bracket's 200px.
	fullWidth?: boolean;
	numGamesToWinSeries?: number;
	season: number;
	series?: {
		away?: SeriesTeam;
		home: SeriesTeam;
		gids?: number[];
	};
	// The games won open the series page (a bracket of series really played).
	seriesLinks?: boolean;
	userTid: number;
}) => {
	if (
		series === undefined ||
		series.home === undefined ||
		series.home.tid === undefined
	) {
		return null;
	}

	const homeWon = !series.away || series.home.won === numGamesToWinSeries;
	const awayWon = series.away?.won === numGamesToWinSeries;
	const showPts =
		!!series.away &&
		series.away.pts !== undefined &&
		series.home.pts !== undefined &&
		numGamesToWinSeries === 1;
	const showWon = !!series.away && numGamesToWinSeries > 1;

	const gid =
		series.gids && series.gids.length > 0 ? series.gids.at(-1) : undefined;

	const seriesUrl =
		seriesLinks && showWon && series.away && !series.away.pendingPlayIn
			? helpers.leagueUrl([
					"playoff_series",
					season,
					`${series.home.abbrev}_${series.home.tid}`,
					`${series.away.abbrev}_${series.away.tid}`,
				])
			: undefined;

	const bannerTeam = bannerForWinner
		? homeWon
			? series.home
			: awayWon
				? series.away
				: undefined
		: undefined;

	return (
		<div className="position-relative">
			<ul
				className="playoff-matchup border-bottom"
				style={fullWidth ? { maxWidth: "none" } : undefined}
			>
				<Team
					expandTeamName={expandTeamNames}
					extraHighlight={extraHighlight}
					team={series.home}
					season={season}
					showPts={showPts}
					showWon={showWon}
					userTid={userTid}
					won={homeWon}
					lost={awayWon}
					gid={gid}
					seriesUrl={seriesUrl}
					editing={editing}
				/>
				<Team
					expandTeamName={expandTeamNames}
					extraHighlight={extraHighlight}
					team={series.away}
					season={season}
					showPts={showPts}
					showWon={showWon}
					userTid={userTid}
					won={awayWon}
					lost={homeWon}
					gid={gid}
					seriesUrl={seriesUrl}
					editing={editing}
				/>
			</ul>
			{bannerTeam ? <WinnerBanner season={season} t={bannerTeam} /> : null}
		</div>
	);
};
