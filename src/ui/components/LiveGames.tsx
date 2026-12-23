import clsx from "clsx";
import { memo, useState } from "react";
import { teamInfoByTid } from "../../common/college.ts";
import { statusLines } from "../../common/liveGameStatus.ts";
import type { MpLiveGame } from "../../common/types.ts";
import {
	inLiveOrder,
	LIVE_LIST,
	liveOfLevel,
	useLiveGame,
	useLiveOrder,
} from "../hooks/useLiveGames.ts";
import { useWheelScrollsSideways } from "../hooks/useWheelScrollsSideways.ts";
import { helpers } from "../util/helpers.ts";
import { local, useLocal } from "../util/local.ts";
import { realtimeUpdate } from "../util/realtimeUpdate.ts";
import { toWorker } from "../util/toWorker.ts";
import { getLevelSideNow } from "../util/levelSideNow.ts";
import { watchHere, watchHereUrl } from "../util/watchedHere.ts";
import { Excitement } from "./Excitement.tsx";
import { BetCoin } from "./Sportsbook/BetLink.tsx";
import { TeamLogoInline } from "./TeamLogoInline.tsx";
import { Watchers } from "./Watchers.tsx";

// Games being played live, as every page shows them: LIVE, the score and the
// clock as they stand on the screen playing it (or, for one on the league's
// clock, by that), and a way in.

// Into a game being played live, at the moment it's at: today's page, with it
// playing over the night and the other live games beside it (and from there, to
// its own page). This device's own is already on its live game page.
export const watchLiveGame = (gid: number) => {
	if (local.getState().mpLiveGames.some((game) => game.gid === gid)) {
		if (__SPORT === "basketball") {
			watchHere(gid);
		} else {
			void toWorker("main", "watchLiveBroadcast", gid);
		}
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
export const LiveScoreTeam = memo(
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
		// (None yet: a game still to come, in the night's list.)
		pts?: number;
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

// One game as a scoreboard has it: both teams with logo, record and score,
// what period and how long left, how exciting it is. With a `story`, a line
// under them of what there is to say of it, and room for who's watching and
// the way to bet on it (not in the header: Alex).
export const LiveScoreButton = ({
	game,
	on = game.watching,
	onClick,
	story,
}: {
	game: MpLiveGame;
	on?: boolean;
	onClick: (() => void) | undefined;
	story?: string;
}) => {
	const { mpLiveGamesGoingIn, ownLiveSim, schoolInfoCache, teamInfoCache } =
		useLocal([
			"mpLiveGamesGoingIn",
			"ownLiveSim",
			"schoolInfoCache",
			"teamInfoCache",
		]);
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
			type="button"
			className={clsx("live-score", on && "live-score-watching")}
			title={title}
			data-preview-game={game.gid}
			aria-disabled={ownLiveSim}
			onClick={() => {
				if (!ownLiveSim) {
					onClick?.();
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
				<span className="live-score-label">{game.label || "Live game"}</span>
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
				{story === undefined || game.gameOver || ownLiveSim ? null : (
					<BetCoin gid={game.gid} />
				)}
			</span>
			{story === undefined ? null : <Watchers gid={game.gid} max={2} />}
			<Excitement gid={game.gid} />
			{story === undefined ? null : (
				<span className="live-score-story">{story}</span>
			)}
		</button>
	);
};

// In the header: every game being played live, as a scoreboard row like the
// networks' (each game a small cell: see LiveScoreButton), tap one to watch,
// hold it (or hover) for its box score so far (see util/linkPreview.ts). A
// college game's the same, its schools by their own logos and abbrevs. There
// only while something is live, and always in a row of its own under the top
// bar, one game or fifteen (see NavBar). First, with
// more than one of them, the way to all of them: today's page with one of them
// playing (LiveGame/AllLive.tsx).
export const LiveScoresStrip = ({ className }: { className?: string }) => {
	const { mpLiveGames, ownLiveSim } = useLocal(["mpLiveGames", "ownLiveSim"]);
	const order = useLiveOrder();
	const [strip, setStrip] = useState<HTMLDivElement | null>(null);
	useWheelScrollsSideways(strip);

	if (mpLiveGames.length === 0) {
		return null;
	}
	// (The side the screen is on, if it has any.)
	const college = getLevelSideNow() === "college";
	const allCollege =
		liveOfLevel(mpLiveGames, college).length > 0 ? college : !college;

	return (
		<div
			className={clsx("live-scores-strip", className)}
			ref={setStrip}
			{...LIVE_LIST}
		>
			{__SPORT === "basketball" && mpLiveGames.length > 1 && !ownLiveSim ? (
				<a
					className="live-score live-score-all"
					href={watchHereUrl(true, allCollege)}
				>
					<span>Live</span>
					<span>Games</span>
				</a>
			) : null}
			{inLiveOrder(mpLiveGames, order).map((game) => (
				<LiveScoreButton
					key={game.gid}
					game={game}
					onClick={() => {
						watchLiveGame(game.gid);
					}}
				/>
			))}
		</div>
	);
};
