import clsx from "clsx";
import { memo, useState } from "react";
import { teamInfoByTid } from "../../common/college.ts";
import { statusLines } from "../../common/liveGameStatus.ts";
import type { MpLiveGame } from "../../common/types.ts";
import { useLiveGame } from "../hooks/useLiveGames.ts";
import { useWheelScrollsSideways } from "../hooks/useWheelScrollsSideways.ts";
import { helpers } from "../util/helpers.ts";
import { local, useLocal } from "../util/local.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { toWorker } from "../util/toWorker.ts";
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

// One team's line of a game in the header. (Drawn again only when something
// on it changes, not with every second of the clock.)
const LiveScoreTeam = memo(
	({
		abbrev,
		imgURL,
		imgURLSmall,
		pts,
		record,
		trailing,
	}: {
		abbrev: string;
		imgURL: string | undefined;
		imgURLSmall: string | undefined;
		pts: number;
		record: string | undefined;
		trailing: boolean;
	}) => (
		<span
			className={clsx("live-score-team", trailing && "live-score-trailing")}
		>
			<TeamLogoInline
				imgURL={imgURL}
				imgURLSmall={imgURLSmall}
				includePlaceholderIfNoLogo
				size={14}
			/>
			<span className="live-score-abbrev">{abbrev}</span>
			<span className="live-score-record">{record}</span>
			<span className="live-score-pts">{pts}</span>
		</span>
	),
);

// In the header: every game being played live, as a scoreboard row like the
// networks' (each game a small cell: both teams with logo, record and score,
// what period and how long left), tap one to watch, hold it (or hover) for its
// box score so far (see util/linkPreview.ts). A college game's the
// same, its schools by their own logos and abbrevs. There only while
// something is live: in the top bar on a wide screen if they're few, and
// otherwise in a row of its own under it (see NavBar).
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
				const { tids } = game;
				const records = mpLiveGamesGoingIn[game.gid]?.records;
				const pts = game.score?.pts ?? [0, 0];
				// (Not while playing your own live: leaving it would end it.)
				const title = ownLiveSim
					? "Finish your game first"
					: game.byName === undefined
						? `Watch ${game.label || "this game"} live`
						: `${game.byName} is simming ${
								game.label || "this game"
							} live${game.stalled ? " (not heard from)" : game.paused ? " (paused)" : ""}`;
				return (
					<button
						key={game.gid}
						type="button"
						className={clsx(
							"live-score",
							game.watching && "live-score-watching",
						)}
						title={title}
						data-preview-game={game.gid}
						aria-disabled={ownLiveSim}
						onClick={() => {
							if (!ownLiveSim) {
								watchLiveGame(game.gid);
							}
						}}
					>
						{tids ? (
							<span className="live-score-teams">
								{([1, 0] as const).map((i) => {
									const t = teamInfoByTid(tids[i], {
										schoolInfoCache,
										teamInfoCache,
									});
									return (
										<LiveScoreTeam
											key={i}
											abbrev={t?.abbrev ?? ""}
											imgURL={t?.imgURL}
											imgURLSmall={t?.imgURLSmall}
											pts={pts[i]}
											record={records?.[i]}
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
								(game.paused || game.stalled || game.gameOver) &&
									"live-score-status-quiet",
							)}
						>
							{statusLines(game).map((line) => (
								<span key={line}>{line}</span>
							))}
						</span>
					</button>
				);
			})}
		</div>
	);
};
