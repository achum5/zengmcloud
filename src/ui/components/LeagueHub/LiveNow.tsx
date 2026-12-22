import { useEffect, useRef, type CSSProperties } from "react";
import { statusLines } from "../../../common/liveGameStatus.ts";
import { liveStory } from "../../../common/liveDirector.ts";
import { teamInfoByTid } from "../../../common/college.ts";
import {
	useLiveFacts,
	useLiveGame,
	useLiveGoingIn,
	useNumLiveGames,
} from "../../hooks/useLiveGames.ts";
import { useLocal } from "../../util/local.ts";
import { realtimeUpdate } from "../../util/realtimeUpdate.ts";
import { watchHereUrl } from "../../util/watchedHere.ts";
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
import { Watchers } from "../Watchers.tsx";
import {
	lastName,
	PicLogo,
	Picture,
	teamVars,
	useColorsOf,
} from "./FrontPage.tsx";
import { Logo } from "./GameCard.tsx";
import { spreadLine } from "./spreadLine.ts";
import { PlayIcon } from "./UpcomingCard.tsx";

// THE NIGHT'S LIVE GAMES, over today's page: the one most worth watching, in
// its teams' colors with its score as it stands, in the window it plays in.
// Start 3D plays it right there and goes on from game to game
// (views/LiveGame/AllLive.tsx); till then the page is the same, and no picture
// is loaded.

type Man = { pid: number; name: string };

const Half = ({
	gid,
	i,
	season,
	tid,
	toWatch,
}: {
	gid: number;
	i: 0 | 1;
	season: number;
	tid: number;
	toWatch: Man | undefined;
}) => {
	const caches = useLocal(["schoolInfoCache", "teamInfoCache"]);
	const team = teamInfoByTid(tid, caches);
	const goingIn = useLiveGoingIn(gid);
	const colorsOf = useColorsOf();
	const pts = useLiveGame(gid)?.score?.pts;
	const leader = useLiveFacts(gid, (facts) => facts.leaders[i][0]);
	const man = leader ?? toWatch;
	return (
		<span
			className={i === 0 ? "hub-live-half hub-live-home" : "hub-live-half"}
			style={teamVars(goingIn?.colors?.[i] ?? colorsOf(tid)) as CSSProperties}
		>
			<PicLogo url={team?.imgURL} />
			<span className={man ? "hub-pic-man" : "hub-pic-logo"}>
				{man ? (
					<Picture pid={man.pid} season={season} tid={tid} />
				) : (
					<Logo url={team?.imgURL} size={72} />
				)}
			</span>
			<span className="hub-live-words">
				<span className="hub-live-team">
					<b>{team?.abbrev}</b> {goingIn?.records?.[i]}
				</span>
				<span className="hub-live-pts">{pts?.[i] ?? 0}</span>
				{leader ? (
					<span className="hub-live-man">
						{lastName(leader.name)} <b>{leader.pts}</b> PTS
						{leader.trb !== undefined && leader.ast !== undefined ? (
							<span className="hub-live-more">
								{leader.trb} REB, {leader.ast} AST
							</span>
						) : null}
					</span>
				) : null}
			</span>
		</span>
	);
};

const Poster = ({
	gid,
	loading,
	onWatch,
	playersOf,
	season,
}: {
	gid: number;
	loading: boolean;
	onWatch: () => void;
	playersOf: (gid: number) => [Man | undefined, Man | undefined];
	season: number;
}) => {
	const game = useLiveGame(gid);
	const caches = useLocal(["schoolInfoCache", "teamInfoCache"]);
	if (!game?.tids) {
		return null;
	}
	const [home, away] = game.tids;
	const abbrevs: [string, string] = [
		teamInfoByTid(home, caches)?.abbrev ?? "",
		teamInfoByTid(away, caches)?.abbrev ?? "",
	];
	// (A man's points are over it already: then the line, as it is now.)
	const said = liveStory(game, abbrevs);
	const story =
		said === undefined || / points$/.test(said)
			? spreadLine(game.facts?.spread, ...abbrevs)
			: said;
	const players = playersOf(gid);
	return (
		<button
			type="button"
			className="hub-live-poster"
			data-preview-game={gid}
			disabled={loading}
			onClick={onWatch}
		>
			<Half gid={gid} i={1} season={season} tid={away} toWatch={players[1]} />
			<Half gid={gid} i={0} season={season} tid={home} toWatch={players[0]} />
			<span className="hub-live-mid">
				{statusLines(game).map((line) => (
					<span key={line}>{line}</span>
				))}
				<Excitement gid={gid} />
			</span>
			<Watchers className="watchers-over" gid={gid} size={18} />
			<span className="hub-live-foot">
				<span>{story}</span>
				<span className="hub-live-watch">
					{loading ? null : <PlayIcon />}
					{loading ? "Loading..." : "Start 3D"}
				</span>
			</span>
		</button>
	);
};

// The picture (its poster, till Watch) - on a phone with its list under it,
// over the page's tabs; on a wider screen each at the top of its own column.
export const LiveNow = ({
	all,
	college,
	playersOf,
	season,
	watching,
}: {
	all: AllLive;
	college: boolean;
	// Each side's best going in, home first: till it has a leader.
	playersOf: (gid: number) => [Man | undefined, Man | undefined];
	season: number;
	watching: boolean;
}) => {
	const { game, gid, sides } = all;
	const { quad } = sides;
	const view = useMultiView(sides, all.big);
	const ref = useRef<HTMLElement>(null);
	const numLive = useNumLiveGames();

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
	return (
		<section className="hub-live" ref={ref}>
			<MultiViewBox
				view={view}
				picture={
					quad ? null : watching && game ? (
						<LivePicture all={all} game={game} />
					) : (
						<Poster
							gid={gid}
							loading={watching}
							onWatch={() => {
								void realtimeUpdate([], watchHereUrl(true, college));
							}}
							playersOf={playersOf}
							season={season}
						/>
					)
				}
			>
				{watching ? (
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
				) : null}
			</MultiViewBox>
			<div className="hub-live-under">
				<button
					type="button"
					className="btn btn-primary btn-sm"
					title="Box score, plays and leaders"
					onClick={() => all.toPage(gid)}
				>
					Full game
				</button>
				{watching ? (
					<div className="d-flex gap-2">
						<LayoutButtons side={sides} />
						<MultiViewButton view={view} />
					</div>
				) : null}
				{watching ? (
					<a
						className="btn btn-secondary btn-sm"
						href={watchHereUrl(false, college)}
					>
						Stop watching
					</a>
				) : null}
			</div>
		</section>
	);
};
