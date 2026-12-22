import clsx from "clsx";
import { PHASE } from "../../../common/constants.ts";
import { useLivePts } from "../../hooks/useLiveGames.ts";
import { helpers } from "../../util/helpers.ts";
import { local, useLocal } from "../../util/local.ts";
import {
	displaySeed,
	isSchoolTid,
	pollRank,
	schoolTid,
} from "../../../common/college.ts";
import { RankTag } from "../SchoolRank.tsx";
import React, { memo, type ReactNode } from "react";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { getGameSpread } from "../../../common/getGameSpread.ts";
import { PlayerNameLabels } from "../PlayerNameLabels.tsx";
import getWinner from "../../../common/getWinner.ts";
import { getCol } from "../../../common/getCol.ts";
import { getBestPlayerBoxScore } from "../../../common/getBestPlayerBoxScore.ts";
import { bySport } from "../../../common/sportFunctions.ts";
import { showNotification } from "../../util/showNotification.ts";
import { NationalTag } from "../NationalTag.tsx";
import type { NationalTag as NationalTagType } from "../../../common/types.ts";
import {
	isAllStarGame,
	isTradeDeadline,
} from "../../../common/specialGames.ts";

type Team = {
	// pts/players are undefined for upcoming games. Others are undefined only for legacy objects
	ovr?: number;
	tid: number;
	won?: number;
	lost?: number;
	tied?: number;
	otl?: number;
	players?: unknown[];
	playoffs?: {
		seed: number;
		won: number;
		lost: number;
	};

	// A school's Top 25 rank (going into the game, for one played), on the
	// college level, and its conference record.
	rank?: number;
	// Its seed in a college tournament game, shown in the rank's place.
	seed?: number;
	wonConf?: number;
	lostConf?: number;

	// Not needed for current season, just use the ones in teamInfoCache. But for past seasons (like on Daily Schedule), this is nice
	branding?: {
		region: string;
		name: string;
		abbrev: string;
		imgURL?: string;
		imgURLSmall?: string;
	};
} & (
	| {
			pts: number;
			sPts?: number;
	  }
	| {
			pts?: undefined;
			sPts?: undefined;
	  }
);

const getRecord = (t: Team) => {
	if (t.playoffs) {
		return <b>{t.playoffs.won}</b>;
	}

	if (t.won === undefined || t.lost === undefined) {
		return "";
	}

	return helpers.formatTeamRecord({ ...t, won: t.won, lost: t.lost });
};

// How much wider a box's teams' column is with a network's logo at its end
// (see NationalTag) - and how much wider its page lets it be, so the players'
// column keeps its room.
export const NATIONAL_ROOM = 60;

const smallStyle = {
	display: "inline-block",
};

// memo is to prevent completed games from re-rendering in LeagueTopBar
export const ScoreBox = memo(
	({
		actions = [],
		boxScoreTeamOverride,
		className,
		game,
		live,
		nationalRoom,
		playersUpcoming,
		playersUpcomingAbbrev,
		small,
	}: {
		actions?: {
			disabled?: boolean;
			highlight?: boolean;
			href?: string;
			onClick?: () => void;
			text: ReactNode;
			// Why a disabled action is disabled. A greyed-out button that cannot
			// say what would re-enable it is just a dead end.
			title?: string;
		}[];
		boxScoreTeamOverride?: string;
		className?: string;
		game: {
			finals?: boolean;
			forceWin?: number;
			gid: number;
			// An upcoming game on a national network.
			national?: NationalTagType;
			neutralSite?: boolean;
			season?: number;
			// The displayed spread: for an upcoming game, worked out in the worker
			// (see getUpcoming); for a finished one, the line it was quoted at,
			// saved when it was played (Game.spread). Preferred over recomputing
			// it here: the team overalls a given page happens to be holding are not
			// always the ones the schedule was built from, which is how the top bar
			// and the Daily Schedule ended up quoting the same game differently.
			spread?: number;
			teams: [Team, Team];
			numPeriods?: number;
			overtimes?: number;
		};
		// Its score as it stands, if it's being played live.
		live?: boolean;
		// Room for a network's logo (see NationalTag) though not on one, to line
		// up with the boxes of games that are.
		nationalRoom?: boolean;
		playersUpcoming?: [any, any];
		playersUpcomingAbbrev?: boolean;
		small?: boolean;
	}) => {
		const {
			challengeNoRatings,
			collegePolls,
			hideTeamRatings,
			homeCourtAdvantage,
			neutralSite,
			numPeriods,
			phase,
			quarterLength,
			season,
			teamInfoCache,
			schoolSid,
			userTid,
		} = useLocal([
			"challengeNoRatings",
			"collegePolls",
			"hideTeamRatings",
			"homeCourtAdvantage",
			"neutralSite",
			"numPeriods",
			"phase",
			"quarterLength",
			"season",
			"teamInfoCache",
			"schoolSid",
			"userTid",
		]);

		// The user's team, or on the college level the school they coach.
		const isUser = (tid: number) =>
			tid === userTid ||
			(schoolSid !== undefined && tid === schoolTid(schoolSid));

		const winner = getWinner(game.teams);

		const final = winner !== undefined;

		// The player beside each team: an upcoming game's top player, or a
		// played one's best line.
		const rowPlayers = ([0, 1] as const).map((i) => {
			const upcomingPlayer = playersUpcoming?.[i];
			if (upcomingPlayer) {
				return { p: upcomingPlayer, best: undefined };
			}
			const players = game.teams[i].players;
			if (final && players) {
				const best = getBestPlayerBoxScore(players);
				if (best) {
					return { p: best.p, best };
				}
			}
			return undefined;
		});
		// A players' column keeps its width (.score-box-player) and the teams'
		// column takes what's left, so a box squeezed by its page shortens
		// the team names before it cuts off a player's line.
		const playersColumn =
			!small && (rowPlayers[0] !== undefined || rowPlayers[1] !== undefined);

		const national = !final ? game.national : undefined;
		// (Big, at the end of the teams' column, where the scores go once it's
		// played - till it's under way.)
		const livePts = useLivePts(live ? game.gid : undefined);
		const nationalBig = !small && !livePts ? national : undefined;
		// (The teams' column that much wider - keep in step with
		// .score-box-national. Beside a players' column it's wider by whatever
		// its box has left over, up to that much where its page makes room.)
		const room = nationalBig || (nationalRoom && !small) ? NATIONAL_ROOM : 0;

		const hasOvrs =
			!small &&
			!challengeNoRatings &&
			!hideTeamRatings &&
			// (Schools' ratings are on their own scale, not a team ovr.)
			!isSchoolTid(game.teams[0].tid) &&
			game.teams[0].ovr !== undefined &&
			game.teams[1].ovr !== undefined;

		const userInGame = isUser(game.teams[0].tid) || isUser(game.teams[1].tid);

		let spreads: [string | undefined, string | undefined] | undefined;
		if (
			// (A school's game to come: its line from the efficiency ratings,
			// with no ovr.)
			((game.teams[0].ovr !== undefined && game.teams[1].ovr !== undefined) ||
				(!final &&
					game.spread !== undefined &&
					isSchoolTid(game.teams[0].tid))) &&
			(!small || (!final && !livePts))
		) {
			// Neutral site drops home-court advantage: a completed neutral game, or an
			// upcoming finals/playoff game the settings mark neutral.
			const neutralSiteResolved =
				!!game.neutralSite ||
				(neutralSite === "finals" && !!game.finals) ||
				(neutralSite === "playoffs" && phase === PHASE.PLAYOFFS);

			// The worker decides an upcoming game's spread (see getUpcoming) so that
			// every page showing this game shows the same number - and a finished
			// game carries the one it was quoted at before tipoff, saved as it was
			// played (Game.spread), which is what ATS records grade it against.
			// Re-deriving it here from the stored team overalls alone - no lineup
			// synergy, no form correction, the regular-season model in the
			// playoffs - changed the line the moment the game ended (-9.5 before,
			// -18.5 after). Only games from before spreads were saved fall back to
			// that.
			const spread =
				game.spread !== undefined
					? game.spread
					: getGameSpread({
							ovr0: game.teams[0].ovr,
							ovr1: game.teams[1].ovr,
							homeCourtAdvantage,
							neutralSite: neutralSiteResolved,
							numPeriods,
							quarterLength,
						})!;

			if (spread > 0) {
				spreads = [
					(-spread).toLocaleString("en-US", {
						maximumFractionDigits: 1,
					}),
					undefined,
				];
			} else if (spread < 0) {
				spreads = [
					undefined,
					spread.toLocaleString("en-US", {
						maximumFractionDigits: 1,
					}),
				];
			} else {
				spreads = [undefined, "PK"];
			}
		}

		const overtimes = helpers.overtimeText(game.overtimes, game.numPeriods);

		const gameSeason = game.season ?? season;

		const allStarGame = isAllStarGame(game.teams[0].tid, game.teams[1].tid);
		const tradeDeadline = isTradeDeadline(game.teams[0].tid, game.teams[1].tid);

		if (actions.length === 0 && final && !small) {
			actions = [
				{
					text: "Box score",
					href: helpers.leagueUrl([
						"game_log",
						allStarGame
							? "special"
							: boxScoreTeamOverride !== undefined
								? boxScoreTeamOverride
								: `${game.teams[0].branding?.abbrev ?? teamInfoCache[game.teams[0].tid]?.abbrev}_${
										game.teams[0].tid
									}`,
						gameSeason,
						game.gid,
					]),
				},
			];
		}

		const scoreBox = (
			<div
				className={clsx("flex-grow-1 w-100", small ? "d-flex" : undefined)}
				style={small ? smallStyle : undefined}
			>
				<div
					className={clsx(
						"border-light",
						actions.length > 0 || (small && national)
							? "border-end-0"
							: undefined,
						nationalBig && "position-relative",
					)}
				>
					{nationalBig ? (
						<NationalTag
							className={
								playersColumn
									? "score-box-national score-box-national-beside-players"
									: "score-box-national"
							}
							tag={nationalBig}
						/>
					) : null}
					{tradeDeadline ? (
						<div
							className={`${
								small ? "score-box-deadline-small" : "score-box-deadline"
							} p-1 d-flex align-items-center ms-1`}
						>
							{small ? (
								"Trade Deadline"
							) : (
								<h2 className="mb-0">Trade Deadline</h2>
							)}
						</div>
					) : allStarGame && !final ? (
						[1, 2].map((i) => (
							<div
								className={clsx("d-flex align-items-center", {
									"score-box-all-star": !small,
								})}
								key={i}
							>
								<div className={clsx("p-1", { "pe-5": small })}>
									<a
										href={helpers.leagueUrl(["all_star", "teams"])}
										className={!small ? "fw-bold" : undefined}
									>
										{small ? `AS${i}` : `All-Stars ${i}`}
									</a>
								</div>
							</div>
						))
					) : (
						([1, 0] as const).map((i) => {
							const t = game.teams[i];
							let scoreClass;
							let scoreClassForceWin;
							if (winner !== undefined) {
								if (winner === i) {
									if (userInGame) {
										if (isUser(t.tid)) {
											scoreClass = "alert-success";
										} else {
											scoreClass = "alert-danger";
										}
									}

									if (game.forceWin !== undefined) {
										scoreClassForceWin = "alert-god-mode";
									}
								} else if (winner === -1 && userInGame && isUser(t.tid)) {
									// Tie
									scoreClass = "alert-warning";

									if (game.forceWin !== undefined) {
										scoreClassForceWin = "alert-god-mode";
									}
								}
							}
							if (!scoreClassForceWin) {
								scoreClassForceWin = scoreClass;
							}

							const rank = t.rank ?? pollRank(collegePolls, season, t.tid);
							let imgURL;
							let teamName;
							let rosterURL;
							if (allStarGame) {
								imgURL = `https://zengm.com/files/logo-${__SPORT}.svg`;
								teamName = small
									? `AS${i === 0 ? 2 : 1}`
									: `All-Stars ${i === 0 ? 2 : 1}`;
								rosterURL = helpers.leagueUrl(["all_star", "history"]);
							} else {
								const branding = t.branding ?? teamInfoCache[t.tid];
								if (branding) {
									imgURL = branding.imgURLSmall ?? branding.imgURL;
									teamName = small
										? branding.abbrev
										: `${branding.region} ${branding.name}`;
									// (Not an opponent still to be decided.)
									rosterURL =
										t.tid < 0
											? undefined
											: helpers.leagueUrl([
													"roster",
													`${branding.abbrev}_${t.tid}`,
													gameSeason,
												]);
								}
							}

							// For @MikeHoudini on Discord
							const userTeamClass =
								isUser(t.tid) && final ? "user-team" : undefined;

							const rowPlayer = rowPlayers[i];
							const p = rowPlayer?.p;
							let playerStatText;
							if (rowPlayer && !rowPlayer.best) {
								playerStatText = (
									<>
										{playersUpcomingAbbrev ? (
											<>
												<a href={rosterURL}>{p.abbrev}</a>,{" "}
											</>
										) : null}
										{!challengeNoRatings ? `${p.ratings.ovr} ovr` : null}
										{bySport({
											baseball: `${!challengeNoRatings && p.stats.keyStatsShort ? ", " : ""}${
												p.stats.keyStatsShort
											}`,
											basketball: `${
												!challengeNoRatings ? ", " : ""
											}${(p.stats.pts ?? 0).toFixed(1)} / ${(
												p.stats.trb ?? 0
											).toFixed(1)} / ${(p.stats.ast ?? 0).toFixed(1)}`,
											football: null,
											hockey: `${!challengeNoRatings && p.stats.keyStats ? ", " : ""}${
												p.stats.keyStats
											}`,
										})}
									</>
								);
							} else if (rowPlayer?.best) {
								const best = rowPlayer.best;
								playerStatText = best.statTexts.map((stat, i) => {
									const col = getCol(`stat:${stat}`);

									let title = col.title;
									// Add back in prefix for some football ones
									if (__SPORT === "football") {
										if (!stat.startsWith("def")) {
											title = helpers.upperCaseFirstLetter(stat);
										}
									}

									return (
										<React.Fragment key={stat}>
											{i > 0 ? ", " : null}
											<span title={col.desc}>
												{best.processedStats[stat]} {title}
											</span>
										</React.Fragment>
									);
								});
							}

							const WINNER_ARROW_WIDTH = 6;

							return (
								<div
									key={i}
									className={clsx(
										"d-flex align-items-center alert-bg-color",
										scoreClassForceWin,
										userTeamClass,
									)}
								>
									{imgURL ? (
										// Hidden from screen readers and keyboard navigation because it duplicates the team name link next to it
										<a href={rosterURL} aria-hidden tabIndex={-1}>
											<TeamLogoInline
												imgURL={imgURL}
												includePlaceholderIfNoLogo
												size={small ? 24 : 36}
												className="ms-1"
											/>
										</a>
									) : null}
									<div
										className={clsx(
											"d-flex align-items-center score-box-left-wrapper",
											{
												"flex-grow-1": small,
												"score-box-teams-flex": playersColumn,
											},
										)}
										style={
											!small
												? {
														width: playersColumn ? 210 : 210 + room,
													}
												: undefined
										}
									>
										<div
											className={clsx(
												"flex-grow-1 text-truncate p-1",
												nationalBig && "score-box-national-room",
											)}
										>
											{t.playoffs ? (
												<span className="text-dark">
													{displaySeed(
														t.playoffs.seed,
														local.getState().college,
													)}
													.{" "}
												</span>
											) : (
												<RankTag rank={rank} seed={t.seed} />
											)}
											{t.tid < 0 ? (
												// (An event opponent still to be decided.)
												<span className={!small ? "fw-bold" : undefined}>
													{teamName}
												</span>
											) : (
												<a
													href={rosterURL}
													className={!small ? "fw-bold" : undefined}
												>
													{teamName}
												</a>
											)}
											{!small && t.tid >= 0 ? (
												<div className="text-body-secondary text-truncate">
													{getRecord(t)}
													{hasOvrs ? (
														<>
															,{" "}
															<span title="Team overall rating">
																{t.ovr} ovr
															</span>
														</>
													) : null}
													{spreads?.[i] ? (
														<>
															,{" "}
															<span title="Point spread or betting line">
																<span
																	className={
																		!final ? "text-success" : undefined
																	}
																>
																	{spreads[i]}
																</span>{" "}
																spread
															</span>
														</>
													) : null}
												</div>
											) : null}
										</div>
										{spreads && small ? (
											<div className="text-end score-box-score me-2">
												{spreads[i]}
											</div>
										) : null}
										{final ? (
											<div
												className={clsx(
													"text-body text-end align-self-stretch d-flex align-items-center alert-bg-color",
													scoreClass,
													userTeamClass,
													{
														"fw-bold score-box-score": small,
														"ps-2": !small,
														"pe-1": small,
													},
												)}
												style={!small ? { fontSize: 16 } : undefined}
											>
												{small ? (
													<a
														href={helpers.leagueUrl([
															"game_log",
															allStarGame
																? "special"
																: `${t.branding?.abbrev ?? teamInfoCache[t.tid]?.abbrev}_${t.tid}`,
															gameSeason,
															game.gid,
														])}
														className="d-block w-100 h-100"
														style={{
															// Vertical center
															paddingTop: 4,
														}}
													>
														{t.pts}
														{t.sPts !== undefined ? (
															<span className="fw-normal">
																&nbsp;({t.sPts})
															</span>
														) : null}
													</a>
												) : (
													<>
														<span
															className={
																winner !== i && winner !== -1
																	? "text-body-secondary"
																	: undefined
															}
														>
															{t.pts}
														</span>
														{t.sPts !== undefined ? (
															<span className="text-body-secondary">
																&nbsp;({t.sPts})
															</span>
														) : null}
														<div className="ms-1">
															{winner === i ? (
																<svg
																	viewBox="0 0 50 100"
																	xmlns="http://www.w3.org/2000/svg"
																	width={WINNER_ARROW_WIDTH}
																	height={WINNER_ARROW_WIDTH * 2}
																	className="align-baseline"
																	style={{ fill: "var(--bs-gray-600)" }}
																>
																	<polygon points="0,50 50,0 50,100 0,50" />
																</svg>
															) : (
																<div style={{ width: WINNER_ARROW_WIDTH }} />
															)}
														</div>
													</>
												)}
											</div>
										) : livePts ? (
											<div
												className={clsx(
													"text-body text-end align-self-stretch d-flex align-items-center",
													{
														"fw-bold score-box-score": small,
														"ps-2 pe-2": !small,
														"pe-1": small,
													},
												)}
												style={!small ? { fontSize: 16 } : undefined}
											>
												{livePts[i]}
											</div>
										) : null}
									</div>
									{p ? (
										<div
											className={clsx(
												"score-box-player align-self-stretch border-start ps-2 text-body-secondary d-none d-sm-flex align-items-center overflow-hidden text-nowrap",
												small ? "flex-grow-1" : "score-box-player-fixed pe-2",
											)}
											style={{
												backgroundColor: "var(--bs-white)",
												width: small ? 200 : undefined,
											}}
										>
											<div className="score-box-player-lines">
												<div className="text-truncate">
													<PlayerNameLabels
														pid={p.pid}
														injury={p.injury}
														pos={p.ratings?.pos ?? p.pos}
														season={season}
														legacyName={p.name}
													/>
												</div>
												<div className="text-truncate">{playerStatText}</div>
											</div>
										</div>
									) : playersColumn ? (
										// (Its column kept, empty, to line up with the other
										// team's.)
										<div
											className="score-box-player score-box-player-fixed align-self-stretch border-start d-none d-sm-block"
											style={{ backgroundColor: "var(--bs-white)" }}
										/>
									) : null}
								</div>
							);
						})
					)}
				</div>
				{small && national ? (
					<NationalTag className="score-box-national-small" tag={national} />
				) : null}
				{small && overtimes ? (
					<div
						className="text-end text-body-secondary px-1 d-flex align-items-center"
						style={{ height: 28 }}
					>
						{overtimes}
					</div>
				) : null}
			</div>
		);

		if (actions.length > 0) {
			return (
				<div className={className}>
					<div className="d-flex">
						{scoreBox}
						<div className="btn-group-vertical score-box-action">
							{actions.map((action, i) => {
								const classNameAction = clsx(
									"btn",
									action.highlight ? "btn-success" : "btn-light-bordered-2",
								);

								// (Greyed out for a reason: a tap says it - a phone has no
								// tooltip to hover.)
								const explain =
									action.disabled === true && action.title !== undefined;
								return action.onClick ? (
									<button
										key={i}
										className={clsx(
											classNameAction,
											explain && "score-box-action-off",
										)}
										disabled={action.disabled && !explain}
										aria-disabled={action.disabled || undefined}
										title={action.title}
										onClick={
											explain
												? () => {
														showNotification({
															type: "info",
															text: action.title,
														});
													}
												: action.onClick
										}
									>
										{action.text}
									</button>
								) : (
									<a
										key={i}
										className={`${classNameAction} d-flex align-items-center`}
										href={action.href}
										title={action.title}
									>
										{action.text}
									</a>
								);
							})}
						</div>
					</div>
					{!small && overtimes ? (
						<div className="text-body-secondary p-1">{overtimes}</div>
					) : null}
				</div>
			);
		}

		return <div className={className}>{scoreBox}</div>;
	},
);
