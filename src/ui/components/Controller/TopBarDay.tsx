import clsx from "clsx";
import { memo, type ReactNode } from "react";
import { useLiveGame, useLiveGoingIn } from "../../hooks/useLiveGames.ts";
import { useLocal } from "../../util/local.ts";
import { useSimTimes } from "../../util/simTimes.ts";
import { helpers } from "../../util/helpers.ts";
import { TeamLogoInline } from "../TeamLogoInline.tsx";
import { NationalTag } from "../NationalTag.tsx";
import { statusLines } from "../../../common/liveGameStatus.ts";
import getWinner from "../../../common/getWinner.ts";
import {
	isAllStarGame,
	isTradeDeadline,
} from "../../../common/specialGames.ts";
import { formatGameDate, weekdayOf } from "../../../common/calendarDates.ts";
import type { LocalStateUI } from "../../../common/types.ts";
import { RankTag } from "../SchoolRank.tsx";
import { bannerColors, brandVars } from "../TeamBanner.tsx";

// ONE DAY OF THE SCORES BAR on the NBA calendar: the strip is the team's
// calendar laid out in a single row, every day, bye days too. Each game is a
// scoreboard cell like the networks': the day and where the game stands on
// top ("SAT 11/15", the quarter and clock while it's live, the network on a
// national game), then both teams on their own rows, away over home, logo,
// abbreviation, score. A game being played live has each in its colors. One played is green if the team won it, red if it
// lost; one still to come plain; today outlined red.

type BarGame = LocalStateUI["games"][number];

const WEEKDAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

// The favorite's line, "-4.5", for its row.
const lineText = (spread: number) =>
	`-${Math.abs(spread).toLocaleString("en-US", {
		maximumFractionDigits: 1,
	})}`;

export const TopBarDay = memo(
	({
		date,
		game,
		teamTid,
		today,
	}: {
		date: string;
		game: BarGame | undefined;
		// The bar's team, if not the user's: on the college side, a school.
		teamTid?: number;
		today: string | undefined;
	}) => {
		const {
			season,
			teamInfoCache,
			userTid: userTidLocal,
		} = useLocal(["season", "teamInfoCache", "userTid"]);
		const userTid = teamTid ?? userTidLocal;
		// (Being played live: as it stands.)
		const live = useLiveGame(
			game?.teams[0].pts === undefined ? game?.gid : undefined,
		);
		const liveColors = useLiveGoingIn(live?.gid)?.colors;
		// When auto play sims the day, on this device's clock.
		const simTimes = useSimTimes();

		const isToday = date === today;
		const past = today !== undefined && date < today;
		const weekday = WEEKDAYS[weekdayOf(date)];
		const dayNum = `${Number(date.slice(5, 7))}/${Number(date.slice(8))}`;
		const title = `${isToday ? "Today, " : ""}${formatGameDate(date, "full")}`;

		// A day off: a slim faded column, the weekday over the date.
		if (!game) {
			const simTime = past ? undefined : simTimes.date(date);
			return (
				<div
					className={clsx(
						"tbd tbd-off",
						isToday && "tbd-today",
						past && "tbd-past",
						simTime && "sim-time-day",
					)}
					title={`${title}, no game`}
					data-sim-time={simTime}
				>
					<span className="tbd-off-weekday">{weekday}</span>
					<span className="tbd-off-num">{Number(date.slice(8))}</span>
				</div>
			);
		}

		// A team's name and logo: a school's come with the game (the college
		// side's bar, collegeLevel/topBar.ts), a pro team's from the cache.
		const brandingOf = (t: BarGame["teams"][number]) =>
			t.branding ?? teamInfoCache[t.tid];
		const abbrevOf = (tid: number) => {
			const t = game.teams.find((t2) => t2.tid === tid);
			return (t ? brandingOf(t) : teamInfoCache[tid])?.abbrev ?? "";
		};
		const allStar = isAllStarGame(game.teams[0].tid, game.teams[1].tid);
		const deadline = isTradeDeadline(game.teams[0].tid, game.teams[1].tid);
		const userIndex = game.teams[1].tid === userTid ? 1 : 0;
		const home = !allStar && !deadline && userIndex === 0;
		const opp = game.teams[userIndex === 0 ? 1 : 0];
		const winner = getWinner(game.teams);
		const final = winner !== undefined;
		const simTime = final || past ? undefined : simTimes.date(date);
		const livePts = !final ? live?.score?.pts : undefined;

		const href = final
			? helpers.leagueUrl([
					"game_log",
					allStar
						? "special"
						: `${abbrevOf(game.teams[userIndex].tid)}_${game.teams[userIndex].tid}`,
					season,
					game.gid,
				])
			: helpers.leagueUrl(
					teamTid === undefined
						? ["schedule"]
						: ["schedule", `${abbrevOf(teamTid)}_${teamTid}`],
				);

		// The result, for the user's team: the whole day green on a win, red
		// on a loss.
		const wl =
			!final || allStar
				? undefined
				: winner === -1
					? "T"
					: winner === userIndex
						? "W"
						: "L";

		// On the right of the day's head: the network on a national game (live,
		// the clock takes the date's place - it's tonight - as on the networks'
		// scoreboards), and OT on a game that went to overtime.
		const overtimes = final
			? helpers.overtimeText(game.overtimes, game.numPeriods)
			: "";
		const status = (
			<>
				{overtimes ? <span className="tbd-ot">{overtimes}</span> : null}
				{!final && game.ifNecessary ? (
					<span className="tbd-note">If nec.</span>
				) : game.national ? (
					<NationalTag className="tbd-national" tag={game.national} />
				) : null}
			</>
		);

		let body: ReactNode;
		if (allStar || deadline) {
			body = (
				<div className="tbd-special">
					<span>{allStar ? "All-Star" : "Deadline"}</span>
					{final && allStar ? (
						<span className="tbd-special-score">
							{game.teams[1].pts}-{game.teams[0].pts}
						</span>
					) : null}
				</div>
			);
		} else {
			// Away over home, as on a scoreboard. (The logo and abbreviation
			// open the team's roster; the rest of the day, its game.)
			body = ([1, 0] as const).map((i) => {
				const t = game.teams[i];
				const other = game.teams[i === 0 ? 1 : 0];
				const branding: {
					region: string;
					name: string;
					abbrev: string;
					imgURL?: string;
					imgURLSmall?: string;
				} = brandingOf(t) ?? { region: "", name: "", abbrev: "" };
				const pts = final ? t.pts : livePts?.[i];
				const otherPts = final ? other.pts : livePts?.[i === 0 ? 1 : 0];
				const trailing =
					pts !== undefined && otherPts !== undefined && pts < otherPts;
				// (Before tip-off, the favorite's line where its score will be.)
				const spread = game.spread;
				const line =
					!final &&
					livePts === undefined &&
					spread !== undefined &&
					spread !== 0 &&
					spread > 0 === (i === 0)
						? lineText(spread)
						: undefined;
				return (
					<div
						key={i}
						className={clsx("tbd-row", trailing && "tbd-row-trailing")}
						style={livePts ? brandVars(liveColors?.[i]) : undefined}
					>
						<a
							className="tbd-team lift-link"
							href={helpers.leagueUrl([
								"roster",
								`${abbrevOf(t.tid)}_${t.tid}`,
								season,
							])}
							title={`${branding.region} ${branding.name} roster`}
						>
							<TeamLogoInline
								imgURL={branding.imgURL}
								imgURLSmall={branding.imgURLSmall}
								includePlaceholderIfNoLogo
								on={livePts ? bannerColors(liveColors?.[i]).bg : undefined}
								size={16}
								className="tbd-logo"
							/>
							<span className="tbd-abbrev">
								<RankTag className="tbd-rank" rank={t.rank} />
								{branding.abbrev}
							</span>
						</a>
						{pts !== undefined ? (
							<span className="tbd-pts">{pts}</span>
						) : line ? (
							<span className="tbd-line" title="Point spread">
								{line}
							</span>
						) : null}
					</div>
				);
			});
		}

		const label = `${title}${
			allStar || deadline
				? ""
				: `, ${home ? "vs" : "@"} ${brandingOf(opp)?.region ?? ""} ${
						brandingOf(opp)?.name ?? ""
					}`
		}${game.ifNecessary ? " (if necessary)" : ""}${
			wl
				? `, ${wl === "W" ? "won" : wl === "L" ? "lost" : "tied"} ${game.teams[userIndex].pts}-${game.teams[userIndex === 0 ? 1 : 0].pts}`
				: ""
		}${game.national ? `, on ${game.national.network}` : ""}`;

		// The whole day is the game's link, laid over it, under the teams'.
		return (
			<div
				className={clsx(
					"tbd tbd-link",
					wl === "W" && "tbd-won",
					wl === "L" && "tbd-lost",
					isToday && "tbd-today",
					past && "tbd-past",
					livePts !== undefined && "tbd-is-live",
					game.ifNecessary && "tbd-maybe",
					simTime && "sim-time-day",
				)}
				data-sim-time={simTime}
			>
				<a
					className="tbd-cover"
					href={href}
					title={label}
					aria-label={label}
					// (A game to come opens the schedule: its card is the game's.)
					data-preview-game={
						!final && !allStar && !deadline && game.gid >= 0
							? game.gid
							: undefined
					}
				/>
				<div className="tbd-head">
					{live && !final ? (
						<span className="tbd-live">{statusLines(live).join(" · ")}</span>
					) : (
						<>
							<span className="tbd-weekday">{weekday}</span>
							<span className="tbd-num">{dayNum}</span>
						</>
					)}
					<span className="tbd-status">{status}</span>
				</div>
				<div className="tbd-body">{body}</div>
			</div>
		);
	},
);
