import clsx from "clsx";
import { memo, useState, type CSSProperties } from "react";
import { teamInfoByTid } from "../../common/college.ts";
import { statusLines } from "../../common/liveGameStatus.ts";
import type { LiveGameFacts, MpLiveGame } from "../../common/types.ts";
import { useLiveGame } from "../hooks/useLiveGames.ts";
import { useWheelScrollsSideways } from "../hooks/useWheelScrollsSideways.ts";
import { helpers } from "../util/helpers.ts";
import { local, useLocal } from "../util/local.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { toWorker } from "../util/toWorker.ts";
import { NationalTag } from "./NationalTag.tsx";
import { bannerColors } from "./TeamBanner.tsx";
import { TeamLogoInline } from "./TeamLogoInline.tsx";

// Games being played live, as every page shows them: LIVE, the score and the
// clock as they stand on the screen playing it (or, for one on the league's
// clock, by that), and a way in.

// Into a game being played live, at the moment it's at. A league mate's goes
// through the room; this device's own is already on its live game page.
export const watchLiveGame = (gid: number) => {
	if (local.getState().mpLiveGames.some((game) => game.gid === gid)) {
		void toWorker("main", "watchLiveBroadcast", gid);
	} else {
		void realtimeUpdate([], helpers.leagueUrl(["live_game"]));
	}
};

const clockText = (game: MpLiveGame | undefined) => {
	if (!game) {
		return "";
	}
	if (game.stalled) {
		return "Delayed";
	}
	if (game.paused) {
		return "Paused";
	}
	const score = game.score;
	if (!score) {
		return "";
	}
	return `${score.q} ${score.clock}`.trim();
};

// Who's likelier to win from here, and how likely (0 is home).
export const favoriteOf = (facts: LiveGameFacts | undefined) => {
	const home = facts?.homeChance;
	return home === undefined
		? undefined
		: home >= 50
			? { side: 0 as const, chance: home }
			: { side: 1 as const, chance: 100 - home };
};

// Under a game on a schedule: LIVE and where it's at.
export const LiveGameStatus = ({
	className,
	gid,
}: {
	className?: string;
	gid: number;
}) => {
	const game = useLiveGame(gid);
	const text = clockText(game);
	return (
		<div className={clsx("d-flex align-items-center gap-2", className)}>
			<span className="badge text-bg-danger">LIVE</span>
			{text ? (
				<span className="small text-body-secondary text-nowrap">{text}</span>
			) : null}
		</div>
	);
};

// The action on a game's score box.
export const watchLiveAction = (gid: number, byName?: string) => ({
	highlight: true,
	title: byName ? `${byName} is simming this game live` : undefined,
	text: (
		<>
			Watch
			<br />
			live
		</>
	),
	onClick: () => {
		watchLiveGame(gid);
	},
});

// A man's name as a scoreboard has it: his last.
const lastName = (name: string) => {
	const space = name.indexOf(" ");
	return space > 0 ? name.slice(space + 1) : name;
};

// One team's side of a game in the header, on its own color. (Drawn again
// only when something on it changes, not with every second of the clock.)
const LiveScoreTeam = memo(
	({
		abbrev,
		bg,
		fg,
		accent,
		imgURL,
		imgURLSmall,
		leaderName,
		leaderPts,
		pts,
		record,
		trailing,
	}: {
		abbrev: string;
		bg: string;
		fg: string;
		accent: string;
		imgURL: string | undefined;
		imgURLSmall: string | undefined;
		// Its top scorer so far.
		leaderName: string | undefined;
		leaderPts: number | undefined;
		pts: number;
		record: string | undefined;
		trailing: boolean;
	}) => (
		<span
			className={clsx("live-score-team", trailing && "live-score-trailing")}
			style={
				{
					"--live-bg": bg,
					"--live-fg": fg,
					"--live-accent": accent,
				} as CSSProperties
			}
		>
			<TeamLogoInline
				imgURL={imgURL}
				imgURLSmall={imgURLSmall}
				includePlaceholderIfNoLogo
				on={bg}
				size={18}
			/>
			<span className="live-score-abbrev">{abbrev}</span>
			{record ? <span className="live-score-record">{record}</span> : null}
			<span className="live-score-leader">
				{leaderName ? (
					<>
						<span className="text-truncate">{leaderName}</span> {leaderPts}
					</>
				) : null}
			</span>
			<span className="live-score-pts">{pts}</span>
		</span>
	),
);

// In the header: every game being played live, each on a scoreboard of its
// own: both teams in their colors, with their records, top scorers and
// scores; beside them the clock, the network, and who's likely to win. Tap
// one to watch. A college game's the same, its schools by their own logos
// and abbrevs. There only while something is live: in the top bar on a wide
// screen if it's the only one, and otherwise in a row of its own under it
// (see NavBar).
export const LiveScoresStrip = ({ className }: { className?: string }) => {
	const {
		mpLiveGames,
		mpLiveGamesGoingIn,
		ownLiveSim,
		schoolInfoCache,
		teamInfoCache,
	} = useLocal([
		"mpLiveGames",
		"mpLiveGamesGoingIn",
		"ownLiveSim",
		"schoolInfoCache",
		"teamInfoCache",
	]);
	const [strip, setStrip] = useState<HTMLDivElement | null>(null);
	useWheelScrollsSideways(strip);

	if (mpLiveGames.length === 0) {
		return null;
	}

	return (
		<div className={clsx("live-scores-strip", className)} ref={setStrip}>
			{mpLiveGames.map((game) => {
				const { facts, tids } = game;
				const goingIn = mpLiveGamesGoingIn[game.gid];
				const pts = game.score?.pts ?? [0, 0];
				const lines = statusLines(game);
				const quiet = game.paused || !!game.stalled;
				const infos = tids?.map((tid) =>
					teamInfoByTid(tid, { schoolInfoCache, teamInfoCache }),
				);
				// (Not while playing your own live: leaving it would end it.)
				const title = ownLiveSim
					? "Finish your game first"
					: game.byName === undefined
						? `Watch ${game.label || "this game"} live`
						: `${game.byName} is simming ${
								game.label || "this game"
							} live${game.stalled ? " (not heard from)" : game.paused ? " (paused)" : ""}`;
				const favorite = favoriteOf(facts);
				return (
					<button
						key={game.gid}
						type="button"
						className={clsx(
							"live-score",
							game.watching && "live-score-watching",
						)}
						title={title}
						disabled={ownLiveSim}
						onClick={() => {
							watchLiveGame(game.gid);
						}}
					>
						{infos ? (
							<span className="live-score-teams">
								{([1, 0] as const).map((i) => {
									const t = infos[i];
									const leader = facts?.leaders[i][0];
									return (
										<LiveScoreTeam
											key={i}
											{...bannerColors(goingIn?.colors?.[i])}
											abbrev={t?.abbrev ?? ""}
											imgURL={t?.imgURL}
											imgURLSmall={t?.imgURLSmall}
											leaderName={leader && lastName(leader.name)}
											leaderPts={leader?.pts}
											pts={pts[i]}
											record={goingIn?.records?.[i]}
											trailing={pts[i] < pts[i === 1 ? 0 : 1]}
										/>
									);
								})}
							</span>
						) : (
							<span className="live-score-label">
								{game.label || "Live game"}
							</span>
						)}
						<span
							className={clsx(
								"live-score-status",
								(quiet || game.gameOver) && "live-score-status-quiet",
							)}
						>
							{(quiet ? lines : [lines.join(" ")]).map((line) => (
								<span key={line}>{line}</span>
							))}
							{goingIn?.national ? (
								<NationalTag tag={goingIn.national} />
							) : null}
							{favorite && infos && !quiet && !game.gameOver ? (
								<span className="live-score-chance" title="Chance to win">
									{infos[favorite.side]?.abbrev} {favorite.chance}%
								</span>
							) : null}
						</span>
					</button>
				);
			})}
		</div>
	);
};
