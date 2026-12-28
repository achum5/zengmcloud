import { Fragment, useState } from "react";
import { PHASE } from "../../common/constants.ts";
import { SeasonStrip } from "../components/SeasonStrip.tsx";
import { MoreLinks } from "../components/MoreLinks.tsx";
import { useWhosLive } from "../hooks/useLiveGames.ts";
import useTitleBar from "../hooks/useTitleBar.tsx";
import type { View } from "../../common/types.ts";
import { toWorker } from "../util/toWorker.ts";
import { useLocal } from "../util/local.ts";
import { useSimAuthorityLocked } from "../util/useSimAuthorityLocked.ts";
import allowForceTie from "../../common/allowForceTie.ts";
import { Dropdown } from "react-bootstrap";
import { ForceWin } from "../components/ForceWin.tsx";
import { NATIONAL_ROOM, ScoreBox } from "../components/ScoreBox/index.tsx";
import { helpers } from "../util/helpers.ts";
import { isTradeDeadline } from "../../common/specialGames.ts";
import { GameDate } from "../components/GameDate.tsx";
import { NoGamesMessage } from "./GameLog.tsx";
import { MonthCalendar } from "../components/MonthCalendar.tsx";
import { LiveGameStatus, watchLiveAction } from "../components/LiveGames.tsx";
import { LiveCard } from "../components/LeagueHub/LiveCard.tsx";

const Schedule = ({
	calendar,
	canLiveSimFirstGame,
	completed,
	elam,
	elamASG,
	season,
	tid,
	ties,
	topPlayers,
	upcoming,
}: View<"schedule">) => {
	useTitleBar({
		title: "Schedule",
		dropdown: {
			fields: [
				{ key: "team", options: { type: "teams" }, value: tid },
				{ key: "season", options: { type: "seasons" }, value: season },
			],
			view: "schedule",
		},
	});

	const {
		gameSimInProgress,
		godMode,
		phase,
		season: currentSeason,
		userTid,
	} = useLocal(["gameSimInProgress", "godMode", "phase", "season", "userTid"]);
	// A past season has only its finished games.
	const past = season !== currentSeason;

	// Games being played live: LIVE, the score as it stands, Watch live. The
	// first game that can be watched or simmed is the first one that isn't.
	const whosLive = useWhosLive();
	const isLive = (game: (typeof upcoming)[number]) =>
		!!game.live || whosLive.has(game.gid);
	const firstPlayable = upcoming.findIndex((game) => !isLive(game));
	// (Room for a network's logo in every box, so they line up, if any's on one.)
	const nationalRoom = upcoming.some((game) => game.national);

	// Can't sim/watch games from here unless this device is in charge of simming.
	const { locked: simAuthorityLocked } = useSimAuthorityLocked();

	const [forcingAll, setForcingAll] = useState(false);
	const [forceWinKey, setForceWinKey] = useState(0);

	const handleForceAll =
		(type: "win" | "lose" | "tie" | "none") => async () => {
			setForcingAll(true);
			try {
				await toWorker("main", "setForceWinAll", { tid, type });
				setForceWinKey((key) => key + 1);
			} finally {
				setForcingAll(false);
			}
		};

	return (
		<>
			<MoreLinks type="team" page="schedule" tid={tid} season={season} />
			<SeasonStrip
				games={completed}
				upcoming={upcoming}
				upcomingPlayoffs={!past && phase === PHASE.PLAYOFFS}
				tid={tid}
				season={season}
			/>
			{godMode && !past ? (
				<Dropdown className="mb-3">
					<Dropdown.Toggle
						variant="god-mode"
						id="dropdown-basic"
						disabled={forcingAll}
					>
						Force all
					</Dropdown.Toggle>

					<Dropdown.Menu>
						<Dropdown.Item onClick={handleForceAll("win")}>Win</Dropdown.Item>
						<Dropdown.Item onClick={handleForceAll("lose")}>Lose</Dropdown.Item>
						{allowForceTie({
							// Doesn't matter what team, we're just checking in general
							homeTid: 0,
							awayTid: 0,
							elam,
							elamASG,
							phase,
							ties,
						}) ? (
							<Dropdown.Item onClick={handleForceAll("tie")}>Tie</Dropdown.Item>
						) : null}
						<Dropdown.Item onClick={handleForceAll("none")}>
							Reset
						</Dropdown.Item>
					</Dropdown.Menu>
				</Dropdown>
			) : null}
			{calendar ? (
				<MonthCalendar
					className="mb-4"
					college={calendar.college}
					games={calendar.games}
					keyDates={calendar.keyDates}
					nightDays={calendar.nightDays}
					monthChips
					season={season}
					teams={calendar.teams}
					tid={tid}
					today={calendar.today}
				/>
			) : null}
			{past && completed.length === 0 ? (
				<NoGamesMessage warnAboutDelete={false} />
			) : null}
			<div className="d-flex flex-wrap" style={{ gap: "2rem" }}>
				{past ? null : (
					<div
						style={{ maxWidth: 510 + (nationalRoom ? NATIONAL_ROOM : 0) }}
						className="flex-grow-1"
					>
						<h2>Upcoming Games</h2>
						<ul className="list-group">
							{upcoming.map((game, i) => {
								const tradeDeadline = isTradeDeadline(
									game.teams[0].tid,
									game.teams[1].tid,
								);
								const canWatch =
									game.teams[0].playoffs ||
									(canLiveSimFirstGame && i === firstPlayable);
								const live = isLive(game);
								// (On the game cards in its teams' colors, as on the
								// Daily Schedule.)
								const liveCard =
									live &&
									__SPORT === "basketball" &&
									game.teams[0].tid >= 0 &&
									game.teams[1].tid >= 0;

								// (An event game whose opponent isn't decided yet has no
								// gid of its own.)
								const tbd = game.gid < 0;
								const actions = live
									? [watchLiveAction(game.gid, whosLive.get(game.gid))]
									: (canWatch && tradeDeadline) || tbd
										? undefined
										: [
												canWatch
													? {
															disabled: gameSimInProgress || simAuthorityLocked,
															highlight:
																tid !== userTid &&
																(game.teams[0].tid === userTid ||
																	game.teams[1].tid === userTid),
															text: (
																<>
																	Watch
																	<br />
																	game
																</>
															),
															onClick: () =>
																toWorker("actions", "liveGame", game.gid),
														}
													: {
															disabled: gameSimInProgress || simAuthorityLocked,
															highlight:
																tid !== userTid &&
																(game.teams[0].tid === userTid ||
																	game.teams[1].tid === userTid),
															text: (
																<>
																	Sim
																	<br />
																	to
																	<br />
																	game
																</>
															),
															onClick: () => {
																toWorker("actions", "simToGame", game.gid);
															},
														},
											];

								const allowTie = allowForceTie({
									homeTid: game.teams[0].tid,
									awayTid: game.teams[1].tid,
									elam,
									elamASG,
									phase,
									ties,
								});

								const otherTid =
									game.teams[0].tid === tid
										? game.teams[1].tid
										: game.teams[0].tid;

								return (
									<Fragment key={game.gid}>
										<GameDate
											date={game.date}
											tip={game.tip}
											tourney={(game as { tourney?: string }).tourney}
										/>
										{liveCard ? (
											<div className="mb-3">
												<LiveCard
													game={game}
													players={
														topPlayers.type === "byGid"
															? topPlayers.playersByGid[game.gid]
															: undefined
													}
													action={watchLiveAction(
														game.gid,
														whosLive.get(game.gid),
													)}
													own={game.teams.some((t) => t.tid === userTid)}
												/>
											</div>
										) : (
											<ScoreBox
												game={{
													// Leave out forceTie, since ScoreBox wants the value for finished games
													finals: game.finals,
													gid: game.gid,
													national: game.national,
													season: game.season,
													spread: game.spread,
													teams: game.teams,
												}}
												playersUpcoming={
													topPlayers.type === "byTid"
														? topPlayers.playersByTid[otherTid]
														: topPlayers.playersByGid[game.gid]
												}
												playersUpcomingAbbrev={topPlayers.type === "byTid"}
												live={live}
												actions={actions}
												nationalRoom={nationalRoom}
											/>
										)}
										{liveCard ? null : live ? (
											<LiveGameStatus className="mt-1 mb-3" gid={game.gid} />
										) : tbd ? (
											<div className="mb-3" />
										) : (
											<ForceWin
												key={forceWinKey}
												allowTie={allowTie}
												className="mb-3"
												game={game}
											/>
										)}
									</Fragment>
								);
							})}
						</ul>
					</div>
				)}
				{past && completed.length === 0 ? null : (
					<div style={{ maxWidth: 510 }} className="flex-grow-1">
						<h2>Completed Games</h2>
						{completed.map((game) => (
							<Fragment key={game.gid}>
								<GameDate
									date={game.date}
									tip={game.tip}
									tourney={(game as { tourney?: string }).tourney}
								/>
								<ScoreBox
									boxScoreTeamOverride={helpers.getTeamUrlPart(tid)}
									className="mb-3"
									game={game}
								/>
							</Fragment>
						))}
					</div>
				)}
			</div>
		</>
	);
};

export default Schedule;
