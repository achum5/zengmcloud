import { useEffect, useRef } from "react";
import { teamInfoByTid } from "../../../common/college.ts";
import { statusLines } from "../../../common/liveGameStatus.ts";
import {
	useLiveGame,
	useLiveGoingIn,
	useLiveOfLevel,
} from "../../hooks/useLiveGames.ts";
import { useLocal } from "../../util/local.ts";
import type { AllLive } from "../../views/LiveGame/AllLive.tsx";
import { LivePicture } from "../../views/LiveGame/index.tsx";
import {
	LayoutButtons,
	MultiViewBox,
	MultiViewButton,
	SideGames,
	useMultiView,
} from "../../views/LiveGame/SideGames.tsx";
import { Excitement } from "../Excitement.tsx";
import { LiveScoreTeam } from "../LiveGames.tsx";
import { PlayIcon } from "./UpcomingCard.tsx";

// THE NIGHT'S LIVE GAMES, over today's page: the one most worth watching, in
// the window it plays in, going on from game to game
// (views/LiveGame/AllLive.tsx). Not playing, one row: its score as it stands,
// and Start 3D.

// The score, its clock over it or beside it.
const Score = ({ gid }: { gid: number }) => {
	const game = useLiveGame(gid);
	const goingIn = useLiveGoingIn(gid);
	const caches = useLocal(["schoolInfoCache", "teamInfoCache"]);
	const { tids } = game ?? {};
	if (!game || !tids) {
		return null;
	}
	const pts = game.score?.pts ?? [0, 0];
	return (
		<span className="hub-live-score">
			<span className="hub-live-clock">{statusLines(game).join(" ")}</span>
			{([1, 0] as const).map((i) => {
				const t = teamInfoByTid(tids[i], caches);
				return (
					<LiveScoreTeam
						key={i}
						abbrev={t?.abbrev ?? ""}
						imgURL={t?.imgURL}
						imgURLSmall={t?.imgURLSmall}
						pts={pts[i]}
						record={goingIn?.records?.[i]}
						trailing={pts[i] < pts[i === 1 ? 0 : 1]}
					/>
				);
			})}
			<Excitement gid={gid} />
		</span>
	);
};

const Row = ({
	gid,
	onFull,
	onStart,
}: {
	gid: number;
	onFull: () => void;
	onStart: () => void;
}) => (
	<div className="hub-live-row">
		<button
			type="button"
			className="hub-live-open"
			data-preview-game={gid}
			title="Box score, plays and leaders"
			onClick={onFull}
		>
			<Score gid={gid} />
		</button>
		<button
			type="button"
			className="btn btn-secondary btn-sm d-none d-md-block"
			title="Box score, plays and leaders"
			onClick={onFull}
		>
			Full game
		</button>
		<button
			type="button"
			className="btn btn-primary btn-sm hub-live-start"
			onClick={onStart}
		>
			<PlayIcon /> Start 3D
		</button>
	</div>
);

// On a phone with its list under it, over the page's tabs; on a wider screen,
// playing, each at the top of its own column.
export const LiveNow = ({
	all,
	onStart,
	onStop,
	watching,
}: {
	all: AllLive;
	onStart: () => void;
	onStop: () => void;
	watching: boolean;
}) => {
	const { game, gid, sides } = all;
	const { quad } = sides;
	const view = useMultiView(sides, all.big);
	const ref = useRef<HTMLElement>(null);
	const numLive = useLiveOfLevel(all.college).length;

	// (Tapped further down the page: up to it. In the quad box: right there.)
	const watched = useRef(gid);
	useEffect(() => {
		if (!all.auto && watched.current !== gid) {
			ref.current?.scrollIntoView({ behavior: "smooth", block: "center" });
		}
		watched.current = gid;
	}, [all.auto, gid]);

	if (gid === undefined || (numLive === 0 && !game && !quad)) {
		return null;
	}
	const toPage = () => {
		all.toPage(gid);
	};
	if (!watching) {
		return (
			<section className="hub-live" ref={ref}>
				<Row gid={gid} onFull={toPage} onStart={onStart} />
			</section>
		);
	}
	return (
		<section className="hub-live" ref={ref}>
			<MultiViewBox
				view={view}
				picture={
					quad ? null : game ? (
						<LivePicture all={all} game={game} />
					) : (
						<div className="hub-live-wait">
							<Score gid={gid} />
							<span className="hub-live-said">Loading...</span>
						</div>
					)
				}
			>
				<SideGames
					chosen={gid}
					view={view}
					onPick={
						quad
							? (to) => {
									watched.current = to;
									all.pick(to);
								}
							: all.pick
					}
				/>
			</MultiViewBox>
			<div className="hub-live-under">
				<button
					type="button"
					className="btn btn-primary btn-sm"
					title="Box score, plays and leaders"
					onClick={toPage}
				>
					Full game
				</button>
				<div className="d-flex gap-2">
					<LayoutButtons side={sides} />
					<MultiViewButton view={view} />
				</div>
				<button
					type="button"
					className="btn btn-secondary btn-sm"
					onClick={onStop}
				>
					Stop watching
				</button>
			</div>
		</section>
	);
};
